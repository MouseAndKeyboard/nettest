/* eslint-disable no-console */
const path = require("path");
const http = require("http");
const express = require("express");
const { WebSocketServer } = require("ws");
const { v4: uuidv4 } = require("uuid");

let wrtc = null;
try {
  // wrtc is optional if you only want WebSocket mode,
  // but we try to load it so WebRTC mode works.
  wrtc = require("wrtc");
} catch (e) {
  console.warn("[WARN] Failed to load 'wrtc'. WebRTC mode will be disabled.");
}

const PORT = parseInt(process.env.PORT || "8080", 10);
const REGION = process.env.REGION || "local";

// Comma-separated list; each entry can be stun:... or turn:...
// Example:
// ICE_URLS=stun:stun.l.google.com:19302
// ICE_URLS=turn:turn.example.com:3478?transport=udp
const ICE_URLS = (process.env.ICE_URLS || "stun:stun.l.google.com:19302")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

// Optional TURN credentials (if your ICE_URLS includes turn:)
const TURN_USERNAME = process.env.TURN_USERNAME || "";
const TURN_CREDENTIAL = process.env.TURN_CREDENTIAL || "";

// Limits
const MAX_JSON_BYTES = 64 * 1024;
const MAX_ACTIVE_SESSIONS = parseInt(process.env.MAX_ACTIVE_SESSIONS || "200", 10);

// Pacing defaults
const DEFAULT_CHUNK_BYTES = 1200; // approximate UDP payload size
const MAX_SEND_BUFFER_BYTES = 8 * 1024 * 1024;

function nowMs() {
  return Date.now();
}

function clamp(n, lo, hi) {
  return Math.max(lo, Math.min(hi, n));
}

function safeJsonParse(str) {
  try {
    return { ok: true, value: JSON.parse(str) };
  } catch (e) {
    return { ok: false, error: e };
  }
}

function sendJson(ws, obj) {
  if (ws.readyState !== ws.OPEN) return;
  ws.send(JSON.stringify(obj));
}

function iceServersConfig() {
  const server = { urls: ICE_URLS };
  if (TURN_USERNAME && TURN_CREDENTIAL) {
    server.username = TURN_USERNAME;
    server.credential = TURN_CREDENTIAL;
  }
  return [server];
}

function computeSeqLossStats(uplink) {
  const { firstSeq, lastSeq, seen } = uplink;
  if (firstSeq == null || lastSeq == null) {
    return { expectedPackets: 0, receivedPackets: 0, lossFraction: 0 };
  }
  const expected = (lastSeq - firstSeq + 1) >>> 0;
  const received = seen.size;
  const loss = expected > 0 ? (expected - received) / expected : 0;
  return {
    expectedPackets: expected,
    receivedPackets: received,
    lossFraction: clamp(loss, 0, 1),
  };
}

function resetUplink(uplink) {
  uplink.bytes = 0;
  uplink.packets = 0;
  uplink.firstSeq = null;
  uplink.lastSeq = null;
  uplink.seen = new Set();
  uplink.startMs = nowMs();
}

function parseSeqFromBuffer(buf) {
  // Expect first 4 bytes = big-endian uint32 seq
  if (!Buffer.isBuffer(buf) || buf.length < 4) return null;
  return buf.readUInt32BE(0);
}

/**
 * Server load sender that can send:
 * - on WebRTC datachannel (session.webrtc.load)
 * - on WebSocket (session.ws)
 */
function startServerLoad(session, transportKind, opts) {
  stopServerLoad(session);

  const rateMbps = Number(opts.rateMbps || 0);
  const mode = opts.mode === "burst" ? "burst" : "constant";
  const chunkBytes = clamp(parseInt(opts.chunkBytes || DEFAULT_CHUNK_BYTES, 10), 64, 64 * 1024);

  if (!Number.isFinite(rateMbps) || rateMbps <= 0) return;

  const bytesPerSec = (rateMbps * 1_000_000) / 8;
  const epochMs = 100;
  const burstMs = 20;

  let seq = 0;
  let budget = 0;
  let lastTick = process.hrtime.bigint();

  const sendPacket = () => {
    const buf = Buffer.alloc(chunkBytes);
    // 0..3 seq, 4..7 server send time (ms low 32 bits)
    buf.writeUInt32BE(seq >>> 0, 0);
    buf.writeUInt32BE(nowMs() >>> 0, 4);
    return buf;
  };

  const getBufferedAmount = () => {
    if (transportKind === "webrtc") {
      const ch = session.webrtc?.load;
      if (!ch || ch.readyState !== "open") return Infinity;
      return ch.bufferedAmount || 0;
    }
    // ws
    if (session.ws.readyState !== session.ws.OPEN) return Infinity;
    return session.ws.bufferedAmount || 0;
  };

  const doSend = (buf) => {
    if (transportKind === "webrtc") {
      const ch = session.webrtc?.load;
      if (!ch || ch.readyState !== "open") return false;
      try {
        ch.send(buf);
        return true;
      } catch {
        return false;
      }
    } else {
      // WebSocket binary send
      if (session.ws.readyState !== session.ws.OPEN) return false;
      try {
        session.ws.send(buf, { binary: true });
        return true;
      } catch {
        return false;
      }
    }
  };

  const intervalId = setInterval(() => {
    // guard
    if (transportKind === "webrtc") {
      if (!session.webrtc?.load || session.webrtc.load.readyState !== "open") return;
    } else {
      if (session.ws.readyState !== session.ws.OPEN) return;
    }

    const now = process.hrtime.bigint();
    const dtNs = now - lastTick;
    lastTick = now;

    const dtSec = Number(dtNs) / 1e9;
    if (!Number.isFinite(dtSec) || dtSec <= 0) return;

    // burst mode changes instantaneous rate inside each 100ms epoch.
    let effectiveBytesPerSec = bytesPerSec;
    if (mode === "burst") {
      const t = nowMs() % epochMs;
      if (t < burstMs) {
        // Keep average ~ bytesPerSec; concentrate into burstMs window.
        effectiveBytesPerSec = bytesPerSec * (epochMs / burstMs);
      } else {
        effectiveBytesPerSec = 0;
      }
    }

    budget += effectiveBytesPerSec * dtSec;

    // backpressure
    if (getBufferedAmount() > MAX_SEND_BUFFER_BYTES) return;

    while (budget >= chunkBytes) {
      if (getBufferedAmount() > MAX_SEND_BUFFER_BYTES) break;

      const buf = sendPacket();
      const ok = doSend(buf);
      if (!ok) break;

      seq = (seq + 1) >>> 0;
      budget -= chunkBytes;
    }
  }, 5);

  session.serverLoad = {
    transportKind,
    mode,
    rateMbps,
    chunkBytes,
    intervalId,
    startedMs: nowMs(),
  };
}

function stopServerLoad(session) {
  if (!session.serverLoad) return;
  clearInterval(session.serverLoad.intervalId);
  session.serverLoad = null;
}

function createSession(ws) {
  const session = {
    id: uuidv4(),
    ws,
    createdMs: nowMs(),

    // WebRTC state
    webrtc: null, // { pc, control, load }

    // Server->client load generator
    serverLoad: null,

    // Upload stats (client->server)
    uplink: {
      bytes: 0,
      packets: 0,
      firstSeq: null,
      lastSeq: null,
      seen: new Set(),
      startMs: nowMs(),
    },

    // Separate stats for WS-only upload
    wsUplink: {
      bytes: 0,
      packets: 0,
      firstSeq: null,
      lastSeq: null,
      seen: new Set(),
      startMs: nowMs(),
    },
  };
  resetUplink(session.uplink);
  resetUplink(session.wsUplink);
  return session;
}

function destroyWebRtc(session) {
  if (!session.webrtc) return;
  try {
    session.webrtc.control?.close?.();
  } catch {}
  try {
    session.webrtc.load?.close?.();
  } catch {}
  try {
    session.webrtc.pc?.close?.();
  } catch {}
  session.webrtc = null;
}

function handleWsControlMessage(session, msg) {
  // WebSocket-mode control channel (JSON)
  const t = msg.t;
  if (t === "ws_ping") {
    sendJson(session.ws, { t: "ws_pong", id: msg.id, ts: msg.ts });
    return;
  }

  if (t === "ws_server_load_start") {
    startServerLoad(session, "ws", {
      mode: msg.mode,
      rateMbps: msg.rateMbps,
      chunkBytes: msg.chunkBytes,
    });
    sendJson(session.ws, { t: "ws_server_load_started", mode: msg.mode, rateMbps: msg.rateMbps });
    return;
  }

  if (t === "ws_server_load_stop") {
    stopServerLoad(session);
    sendJson(session.ws, { t: "ws_server_load_stopped" });
    return;
  }

  if (t === "ws_uplink_reset") {
    resetUplink(session.wsUplink);
    sendJson(session.ws, { t: "ws_uplink_reset_ok" });
    return;
  }

  if (t === "ws_uplink_stats_request") {
    const stats = computeSeqLossStats(session.wsUplink);
    sendJson(session.ws, {
      t: "ws_uplink_stats",
      bytesReceived: session.wsUplink.bytes,
      packetsReceived: session.wsUplink.packets,
      durationMs: nowMs() - session.wsUplink.startMs,
      ...stats,
    });
    return;
  }

  if (t === "webrtc_close") {
    destroyWebRtc(session);
    sendJson(session.ws, { t: "webrtc_closed" });
    return;
  }

  sendJson(session.ws, { t: "error", message: `Unknown ws control message: ${String(t)}` });
}

function handleWebRtcControlMessage(session, obj) {
  const ch = session.webrtc?.control;
  if (!ch || ch.readyState !== "open") return;

  const t = obj.t;

  if (t === "ping") {
    // app-level ping for RTT
    ch.send(JSON.stringify({ t: "pong", id: obj.id, ts: obj.ts }));
    return;
  }

  if (t === "server_load_start") {
    startServerLoad(session, "webrtc", {
      mode: obj.mode,
      rateMbps: obj.rateMbps,
      chunkBytes: obj.chunkBytes,
    });
    ch.send(JSON.stringify({ t: "server_load_started", mode: obj.mode, rateMbps: obj.rateMbps }));
    return;
  }

  if (t === "server_load_stop") {
    stopServerLoad(session);
    ch.send(JSON.stringify({ t: "server_load_stopped" }));
    return;
  }

  if (t === "uplink_reset") {
    resetUplink(session.uplink);
    ch.send(JSON.stringify({ t: "uplink_reset_ok" }));
    return;
  }

  if (t === "uplink_stats_request") {
    const stats = computeSeqLossStats(session.uplink);
    ch.send(
      JSON.stringify({
        t: "uplink_stats",
        bytesReceived: session.uplink.bytes,
        packetsReceived: session.uplink.packets,
        durationMs: nowMs() - session.uplink.startMs,
        ...stats,
      })
    );
    return;
  }

  ch.send(JSON.stringify({ t: "error", message: `Unknown webrtc control message: ${String(t)}` }));
}

async function handleWsJson(session, jsonStr) {
  if (jsonStr.length > MAX_JSON_BYTES) {
    sendJson(session.ws, { t: "error", message: "Message too large" });
    return;
  }

  const parsed = safeJsonParse(jsonStr);
  if (!parsed.ok) {
    sendJson(session.ws, { t: "error", message: "Invalid JSON" });
    return;
  }

  const msg = parsed.value;

  // --- WebRTC signaling messages ---
  if (msg.type === "webrtc-offer") {
    if (!wrtc) {
      sendJson(session.ws, { type: "webrtc-error", message: "Server WebRTC disabled (wrtc missing)" });
      return;
    }
    if (session.webrtc) {
      destroyWebRtc(session);
    }

    const pc = new wrtc.RTCPeerConnection({
      iceServers: iceServersConfig(),
      // We want real network behavior; do not force relay.
      iceTransportPolicy: "all",
    });

    session.webrtc = { pc, control: null, load: null };

    pc.onicecandidate = (ev) => {
      if (ev.candidate) {
        sendJson(session.ws, { type: "webrtc-ice", candidate: ev.candidate });
      }
    };

    pc.onconnectionstatechange = () => {
      sendJson(session.ws, { type: "webrtc-connstate", state: pc.connectionState });
      if (pc.connectionState === "failed" || pc.connectionState === "closed" || pc.connectionState === "disconnected") {
        stopServerLoad(session);
      }
    };

    pc.ondatachannel = (ev) => {
      const dc = ev.channel;
      if (dc.label === "control") {
        session.webrtc.control = dc;
        dc.onmessage = (e) => {
          const text = typeof e.data === "string" ? e.data : e.data.toString();
          const p = safeJsonParse(text);
          if (!p.ok) return;
          handleWebRtcControlMessage(session, p.value);
        };
        dc.onopen = () => {
          dc.send(JSON.stringify({ t: "hello", region: REGION, sessionId: session.id, serverTimeMs: nowMs() }));
        };
      } else if (dc.label === "load") {
        session.webrtc.load = dc;
        dc.onmessage = (e) => {
          // uplink traffic: binary
          const buf = Buffer.isBuffer(e.data) ? e.data : Buffer.from(e.data);
          const seq = parseSeqFromBuffer(buf);
          if (seq == null) return;

          const up = session.uplink;
          up.bytes += buf.length;
          up.packets += 1;
          if (up.firstSeq == null) up.firstSeq = seq;
          up.lastSeq = seq;
          up.seen.add(seq);
        };
        dc.onclose = () => {
          stopServerLoad(session);
        };
      }
    };

    try {
      await pc.setRemoteDescription(new wrtc.RTCSessionDescription(msg.sdp));
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      sendJson(session.ws, { type: "webrtc-answer", sdp: pc.localDescription });
    } catch (e) {
      sendJson(session.ws, { type: "webrtc-error", message: String(e && e.message ? e.message : e) });
      destroyWebRtc(session);
    }
    return;
  }

  if (msg.type === "webrtc-ice") {
    const pc = session.webrtc?.pc;
    if (!pc) return;
    try {
      await pc.addIceCandidate(new wrtc.RTCIceCandidate(msg.candidate));
    } catch (e) {
      // ignore, usually happens during teardown
    }
    return;
  }

  // --- WS-mode test messages ---
  if (msg && typeof msg.t === "string") {
    handleWsControlMessage(session, msg);
    return;
  }

  sendJson(session.ws, { t: "error", message: "Unrecognized message" });
}

function handleWsBinary(session, data) {
  // WebSocket-mode upload (binary data sent from client)
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const seq = parseSeqFromBuffer(buf);
  if (seq == null) return;

  const up = session.wsUplink;
  up.bytes += buf.length;
  up.packets += 1;
  if (up.firstSeq == null) up.firstSeq = seq;
  up.lastSeq = seq;
  up.seen.add(seq);
}

function main() {
  const app = express();
  app.use(express.json({ limit: "1mb" }));

  app.get("/healthz", (_req, res) => res.json({ ok: true, region: REGION, timeMs: nowMs() }));

  app.get("/config", (_req, res) => {
    res.json({
      region: REGION,
      serverTimeMs: nowMs(),
      webrtcEnabled: !!wrtc,
      iceServers: iceServersConfig(),
      defaults: {
        chunkBytes: DEFAULT_CHUNK_BYTES,
      },
    });
  });

  // Optional: ingest results for analytics (prints to stdout).
  app.post("/results", (req, res) => {
    // Do NOT log full bodies in production without thinking about PII.
    const payload = req.body || {};
    console.log("[RESULTS]", JSON.stringify(payload).slice(0, 5000));
    res.json({ ok: true });
  });

  app.use(express.static(path.join(__dirname, "public")));

  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: "/ws" });

  const sessions = new Map(); // ws -> session

  wss.on("connection", (ws) => {
    if (sessions.size >= MAX_ACTIVE_SESSIONS) {
      sendJson(ws, { t: "error", message: "Server busy" });
      ws.close();
      return;
    }

    const session = createSession(ws);
    sessions.set(ws, session);

    sendJson(ws, { t: "hello", sessionId: session.id, region: REGION, webrtcEnabled: !!wrtc });

    ws.on("message", (data, isBinary) => {
      if (isBinary) {
        handleWsBinary(session, data);
        return;
      }
      const text = data.toString("utf8");
      handleWsJson(session, text);
    });

    ws.on("close", () => {
      stopServerLoad(session);
      destroyWebRtc(session);
      sessions.delete(ws);
    });

    ws.on("error", () => {
      stopServerLoad(session);
      destroyWebRtc(session);
      sessions.delete(ws);
    });
  });

  server.listen(PORT, () => {
    console.log(`[nettest] listening on :${PORT} region=${REGION} webrtc=${!!wrtc}`);
    console.log(`[nettest] ICE_URLS=${ICE_URLS.join(",")}`);
  });
}

main();

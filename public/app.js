function qs(id) {
  const el = document.getElementById(id);
  if (!el) throw new Error(`missing element #${id}`);
  return el;
}

function nowMs() {
  return performance.now();
}

function sleep(ms, abortSignal) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(resolve, ms);
    if (!abortSignal) return;
    abortSignal.addEventListener(
      "abort",
      () => {
        clearTimeout(t);
        reject(new Error("aborted"));
      },
      { once: true }
    );
  });
}

function clamp01(x) {
  return Math.max(0, Math.min(1, x));
}

function clamp(x, lo, hi) {
  return Math.max(lo, Math.min(hi, x));
}

function percentile(arr, p) {
  if (!arr.length) return null;
  const a = arr.slice().sort((x, y) => x - y);
  const idx = (a.length - 1) * p;
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  if (lo === hi) return a[lo];
  const w = idx - lo;
  return a[lo] * (1 - w) + a[hi] * w;
}

function fmtMs(x) {
  if (x == null) return "n/a";
  return `${x.toFixed(1)} ms`;
}

function fmtPct(x) {
  if (x == null) return "n/a";
  return `${(x * 100).toFixed(2)}%`;
}

function fmtMbps(x) {
  if (x == null) return "n/a";
  return `${x.toFixed(1)} Mbps`;
}

function logLine(s) {
  const log = qs("log");
  log.textContent += `${s}\n`;
  log.scrollTop = log.scrollHeight;
}

function setStatus(s) {
  qs("status").textContent = s;
}

function setProgress(p01) {
  qs("progressInner").style.width = `${Math.round(p01 * 100)}%`;
}

function wsUrl() {
  const scheme = location.protocol === "https:" ? "wss" : "ws";
  return `${scheme}://${location.host}/ws`;
}

function makePacket(seq, chunkBytes) {
  const buf = new ArrayBuffer(chunkBytes);
  const dv = new DataView(buf);
  dv.setUint32(0, seq >>> 0, false); // big-endian
  dv.setUint32(4, (Date.now() >>> 0), false);
  // rest can be 0
  return buf;
}

function parseSeqFromPacket(data) {
  // data can be ArrayBuffer, Blob, or string (should be binary)
  if (data instanceof ArrayBuffer) {
    if (data.byteLength < 4) return null;
    const dv = new DataView(data);
    return dv.getUint32(0, false);
  }
  if (ArrayBuffer.isView(data)) {
    const b = data.buffer;
    if (b.byteLength < 4) return null;
    const dv = new DataView(b, data.byteOffset, data.byteLength);
    return dv.getUint32(0, false);
  }
  return null;
}

class WebSocketTransport {
  constructor() {
    this.kind = "websocket";
    this.ws = null;
    this.onControlCb = () => {};
    this.onLoadCb = () => {};
  }

  async connect(abortSignal) {
    const url = wsUrl();
    setStatus(`Connecting (WebSocket) to ${url} ...`);
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(url);
      ws.binaryType = "arraybuffer";
      this.ws = ws;

      ws.onopen = () => resolve();
      ws.onerror = () => reject(new Error("WebSocket connect failed"));
      ws.onmessage = (ev) => {
        if (typeof ev.data === "string") {
          const obj = JSON.parse(ev.data);
          this.onControlCb(obj);
        } else {
          this.onLoadCb(ev.data);
        }
      };
      ws.onclose = () => {
        // ignore
      };

      if (abortSignal) {
        abortSignal.addEventListener(
          "abort",
          () => {
            try { ws.close(); } catch {}
            reject(new Error("aborted"));
          },
          { once: true }
        );
      }
    });

    setStatus("WebSocket connected.");
  }

  onControl(cb) { this.onControlCb = cb; }
  onLoad(cb) { this.onLoadCb = cb; }

  sendControl(obj) {
    this.ws.send(JSON.stringify(obj));
  }

  sendLoad(buf) {
    this.ws.send(buf);
  }

  getBufferedAmount() {
    return this.ws?.bufferedAmount || 0;
  }

  close() {
    try { this.ws?.close(); } catch {}
  }
}

class WebRTCTransport {
  constructor(iceServers) {
    this.kind = "webrtc";
    this.iceServers = iceServers;
    this.ws = null; // signaling
    this.pc = null;
    this.control = null;
    this.load = null;

    this.onControlCb = () => {};
    this.onLoadCb = () => {};

    this._connected = false;
  }

  async connect(abortSignal) {
    if (!("RTCPeerConnection" in window)) {
      throw new Error("WebRTC not supported by this browser");
    }

    const url = wsUrl();
    setStatus(`Connecting (WebRTC) signaling via ${url} ...`);

    const ws = new WebSocket(url);
    this.ws = ws;

    const wsReady = new Promise((resolve, reject) => {
      ws.onopen = () => resolve();
      ws.onerror = () => reject(new Error("signaling WebSocket failed"));
      if (abortSignal) {
        abortSignal.addEventListener(
          "abort",
          () => {
            try { ws.close(); } catch {}
            reject(new Error("aborted"));
          },
          { once: true }
        );
      }
    });
    await wsReady;

    const pc = new RTCPeerConnection({ iceServers: this.iceServers });
    this.pc = pc;

    const control = pc.createDataChannel("control", { ordered: true });
    const load = pc.createDataChannel("load", { ordered: false, maxRetransmits: 0 });

    this.control = control;
    this.load = load;

    control.onmessage = (ev) => {
      if (typeof ev.data !== "string") return;
      try {
        this.onControlCb(JSON.parse(ev.data));
      } catch {}
    };

    load.binaryType = "arraybuffer";
    load.onmessage = (ev) => {
      this.onLoadCb(ev.data);
    };

    ws.onmessage = async (ev) => {
      if (typeof ev.data !== "string") return;
      const msg = JSON.parse(ev.data);

      if (msg.type === "webrtc-answer") {
        await pc.setRemoteDescription(msg.sdp);
        return;
      }

      if (msg.type === "webrtc-ice" && msg.candidate) {
        try {
          await pc.addIceCandidate(msg.candidate);
        } catch {}
        return;
      }

      if (msg.type === "webrtc-error") {
        throw new Error(msg.message || "webrtc error");
      }

      // ignore other ws messages
    };

    pc.onicecandidate = (ev) => {
      if (!ev.candidate) return;
      ws.send(JSON.stringify({ type: "webrtc-ice", candidate: ev.candidate }));
    };

    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    ws.send(JSON.stringify({ type: "webrtc-offer", sdp: pc.localDescription }));

    // Wait for both channels open, with a timeout
    const openPromise = new Promise((resolve, reject) => {
      const t0 = nowMs();
      const tick = () => {
        if (abortSignal?.aborted) return reject(new Error("aborted"));

        const ok = control.readyState === "open" && load.readyState === "open";
        if (ok) return resolve();

        if (nowMs() - t0 > 8000) return reject(new Error("WebRTC datachannels timed out"));
        setTimeout(tick, 50);
      };
      tick();
    });

    await openPromise;
    this._connected = true;
    setStatus("WebRTC connected (control+load channels open).");
  }

  onControl(cb) { this.onControlCb = cb; }
  onLoad(cb) { this.onLoadCb = cb; }

  sendControl(obj) {
    this.control.send(JSON.stringify(obj));
  }

  sendLoad(buf) {
    this.load.send(buf);
  }

  getBufferedAmount() {
    return this.load?.bufferedAmount || 0;
  }

  close() {
    try { this.ws?.send(JSON.stringify({ t: "webrtc_close" })); } catch {}
    try { this.control?.close(); } catch {}
    try { this.load?.close(); } catch {}
    try { this.pc?.close(); } catch {}
    try { this.ws?.close(); } catch {}
  }
}

function defaultTargetsFromAnswers(answers) {
  // conservative defaults; probes will adjust
  if (answers.connType === "cellular") return { dlProbeMbps: 6, ulProbeMbps: 3 };
  if (answers.connType === "ethernet") return { dlProbeMbps: 12, ulProbeMbps: 8 };
  return { dlProbeMbps: 10, ulProbeMbps: 5 };
}

function startPacer({ rateMbps, chunkBytes, sendFn, getBufferedAmountFn, abortSignal }) {
  const bytesPerSec = (rateMbps * 1_000_000) / 8;
  let seq = 0;
  let budget = 0;
  let last = nowMs();
  const maxBuffered = 8 * 1024 * 1024;

  const timer = setInterval(() => {
    if (abortSignal?.aborted) return;
    const now = nowMs();
    const dt = (now - last) / 1000;
    last = now;
    if (!Number.isFinite(dt) || dt <= 0) return;

    budget += bytesPerSec * dt;

    if (getBufferedAmountFn() > maxBuffered) return;

    while (budget >= chunkBytes) {
      if (getBufferedAmountFn() > maxBuffered) break;
      sendFn(makePacket(seq, chunkBytes));
      seq = (seq + 1) >>> 0;
      budget -= chunkBytes;
    }
  }, 10);

  return () => clearInterval(timer);
}

function makePhaseMetrics() {
  return {
    rtts: [],
    loadRxBytes: 0,
    loadRxPackets: 0,
    loadSeqFirst: null,
    loadSeqLast: null,
    loadSeqSeen: new Set(),
    loadInterArrivalMs: [],
    _lastArrivalMs: null,

    uplinkStats: null, // server-provided (upload phases)
  };
}

function computeLoadLoss(phase) {
  if (phase.loadSeqFirst == null || phase.loadSeqLast == null) return null;
  const expected = (phase.loadSeqLast - phase.loadSeqFirst + 1) >>> 0;
  const received = phase.loadSeqSeen.size;
  if (expected <= 0) return null;
  return clamp01((expected - received) / expected);
}

function computeExperienceAndCauses(summary, answers) {
  const idle = summary.idle;
  const dl = summary.download;
  const ul = summary.upload;
  const burst = summary.burst;
  const recovery = summary.recovery;

  const rttIdleP50 = idle.rttP50;
  const rttIdleP95 = idle.rttP95;
  const jitterIdle = (idle.rttP95 != null && idle.rttP50 != null) ? (idle.rttP95 - idle.rttP50) : null;

  const inflationDl = (dl.rttP95 != null && rttIdleP95 != null) ? (dl.rttP95 - rttIdleP95) : null;
  const inflationUl = (ul.rttP95 != null && rttIdleP95 != null) ? (ul.rttP95 - rttIdleP95) : null;
  const recoveryDelta = (recovery.rttP95 != null && rttIdleP95 != null) ? (recovery.rttP95 - rttIdleP95) : null;

  const lossDl = dl.loss;
  const lossUl = ul.loss;
  const lossBurst = burst.loss;
  const lossAny = Math.max(lossDl ?? 0, lossUl ?? 0, lossBurst ?? 0);

  // Experience score
  let score = 100;

  // Distance / baseline RTT
  if (rttIdleP50 != null && rttIdleP50 > 35) score -= Math.min(25, (rttIdleP50 - 35) * 0.5);
  if (rttIdleP50 != null && rttIdleP50 > 60) score -= 10;

  // Jitter
  if (jitterIdle != null && jitterIdle > 5) score -= Math.min(20, (jitterIdle - 5) * 2);
  if (jitterIdle != null && jitterIdle > 15) score -= 10;

  // Bufferbloat: uplink dominates in home networks
  if (inflationUl != null && inflationUl > 30) score -= Math.min(25, (inflationUl - 30) * 0.5);
  if (inflationDl != null && inflationDl > 30) score -= Math.min(15, (inflationDl - 30) * 0.3);
  if (recoveryDelta != null && recoveryDelta > 20) score -= 10;

  // Loss
  // In WebSocket mode, "loss" is not real; lower weighting.
  const lossWeight = summary.transportKind === "websocket" ? 0.2 : 1.0;
  if (lossAny > 0.002) score -= Math.min(30, (lossAny * 100) * 1.0) * lossWeight;
  if (lossBurst != null && lossBurst > 0.002) score -= 10 * lossWeight;

  score = Math.round(clamp01(score / 100) * 100);

  let verdict = "Not recommended";
  if (score >= 85) verdict = "Great";
  else if (score >= 70) verdict = "OK";
  else if (score >= 50) verdict = "Risky";

  // Cause scores (0..100)
  const sDistRaw = rttIdleP50 == null ? 0 : clamp01((rttIdleP50 - 30) / 60) * 100;
  const inflationMax = Math.max(inflationUl ?? 0, inflationDl ?? 0);
  const distDownweight = clamp01(1 - inflationMax / 200);
  const S_dist = Math.round(sDistRaw * distDownweight);

  let S_bloat = 0;
  if (inflationMax > 0) {
    S_bloat = clamp01(inflationMax / 150) * 100;
    if ((recoveryDelta ?? 0) > 0) S_bloat += 20 * clamp01((recoveryDelta ?? 0) / 100);
  }
  S_bloat = Math.round(clamp01(S_bloat / 100) * 100);

  const burstJitter = burst.interArrivalJitter;
  let S_wifi =
    50 * clamp01(((jitterIdle ?? 0) / 15)) +
    30 * clamp01(((burstJitter ?? 0) / 20)) +
    20 * clamp01((lossAny / 0.01));

  const prior = answers.connType === "wifi" ? 1.2 : answers.connType === "ethernet" ? 0.6 : answers.connType === "cellular" ? 0.8 : 1.0;
  S_wifi = Math.round(clamp01((S_wifi * prior) / 100) * 100);

  const targetUp = ul.targetMbps ?? null;
  const upAchieved = ul.throughputMbps ?? null;
  let S_up = 0;
  if (inflationUl != null && inflationDl != null) {
    S_up += 60 * clamp01((inflationUl - inflationDl) / 150);
  }
  if (targetUp != null && upAchieved != null && targetUp > 0) {
    S_up += 40 * clamp01((targetUp - upAchieved) / targetUp);
  }
  if (answers.busyNet === "yes") S_up *= 1.15;
  S_up = Math.round(clamp01(S_up / 100) * 100);

  let S_isp = 0;
  const jitterLoad = dl.jitterMs ?? 0;
  const lossLoad = dl.loss ?? 0;
  S_isp = 50 * clamp01(lossLoad / 0.01) + 50 * clamp01(jitterLoad / 20);
  if (answers.connType === "cellular") S_isp *= 1.2;
  S_isp = Math.round(clamp01(S_isp / 100) * 100);

  const causes = [
    { key: "bufferbloat", score: S_bloat, title: "Router bufferbloat / queueing under load" },
    { key: "wifi", score: S_wifi, title: "Wi‑Fi instability" },
    { key: "distance", score: S_dist, title: "Distance / routing latency" },
    { key: "uplink", score: S_up, title: "Uplink bottleneck" },
    { key: "isp", score: S_isp, title: "ISP congestion / variability" },
  ].sort((a, b) => b.score - a.score);

  // Simple recommended tier
  let tier = "720p30";
  if (score >= 85) tier = "1080p60";
  else if (score >= 70) tier = "1080p60 (lower bitrate) or 720p60";
  else if (score >= 50) tier = "720p60 (conservative)";
  else tier = "720p30 (or avoid streaming)";

  return {
    score,
    verdict,
    tier,
    causes,
    derived: { rttIdleP50, rttIdleP95, jitterIdle, inflationDl, inflationUl, recoveryDelta, lossAny },
  };
}

function explainTopCauses(result, summary, answers) {
  const top = result.causes.slice(0, 2);
  const lines = [];

  for (const c of top) {
    if (c.score < 35) continue;

    if (c.key === "bufferbloat") {
      lines.push(`Cause: ${c.title} (score ${c.score}/100)`);
      lines.push(`  Evidence: upload-load RTT inflation ~ ${fmtMs(result.derived.inflationUl)} (p95 minus idle p95).`);
      lines.push(`  Fixes: enable SQM (CAKE/fq_codel) on router; use Ethernet; avoid uploads while playing.`);
    } else if (c.key === "wifi") {
      lines.push(`Cause: ${c.title} (score ${c.score}/100)`);
      lines.push(`  Evidence: idle jitter ~ ${fmtMs(result.derived.jitterIdle)} (p95-p50). Burst instability ~ ${fmtMs(summary.burst.interArrivalJitter)}.`);
      lines.push(`  Fixes: move closer; use 5/6 GHz; avoid mesh hops; prefer Ethernet.`);
    } else if (c.key === "distance") {
      lines.push(`Cause: ${c.title} (score ${c.score}/100)`);
      lines.push(`  Evidence: idle RTT p50 ~ ${fmtMs(result.derived.rttIdleP50)}.`);
      lines.push(`  Fixes: choose a closer region; add nearer POPs if this is common.`);
    } else if (c.key === "uplink") {
      lines.push(`Cause: ${c.title} (score ${c.score}/100)`);
      lines.push(`  Evidence: uplink throughput ~ ${fmtMbps(summary.upload.throughputMbps)}; upload inflation ~ ${fmtMs(result.derived.inflationUl)}.`);
      lines.push(`  Fixes: stop backups/uploads; SQM; higher uplink plan.`);
    } else if (c.key === "isp") {
      lines.push(`Cause: ${c.title} (score ${c.score}/100)`);
      lines.push(`  Evidence: jitter under load ~ ${fmtMs(summary.download.jitterMs)}; loss (if UDP) ~ ${fmtPct(summary.download.loss)}.`);
      lines.push(`  Fixes: test off-peak; try wired; if persistent, consider ISP change.`);
    }
  }

  if (!lines.length) {
    lines.push("No dominant single cause. Results are borderline or mixed.");
  }

  // Transport caveat
  if (summary.transportKind === "websocket") {
    lines.push("");
    lines.push("Note: This run used WebSocket (TCP) mode because WebRTC (UDP) failed.");
    lines.push("TCP can hide loss via retransmits; treat loss-related conclusions as lower confidence.");
  }

  // Simple user-facing “what to try next”
  lines.push("");
  if (answers.connType === "wifi") {
    lines.push("Next test to isolate router/Wi‑Fi: run again on Ethernet (same device) and compare idle jitter + inflation.");
  } else {
    lines.push("Next test to isolate ISP vs local: run again at a different time-of-day and compare idle RTT + load inflation.");
  }

  return lines.join("\n");
}

async function run() {
  const startBtn = qs("startBtn");
  const stopBtn = qs("stopBtn");

  const connType = qs("connType").value;
  const wifiBand = qs("wifiBand").value;
  const busyNet = qs("busyNet").value;

  const answers = { connType, wifiBand, busyNet };

  // Reset UI
  qs("resultSummary").textContent = "Running...";
  qs("resultDetails").textContent = "";
  qs("transportInfo").textContent = "";
  qs("log").textContent = "";

  startBtn.disabled = true;
  stopBtn.disabled = false;

  const abortCtrl = new AbortController();
  stopBtn.onclick = () => abortCtrl.abort();

  // Fetch config
  setStatus("Fetching config...");
  const cfg = await (await fetch("/config")).json();
  logLine(`Server region: ${cfg.region}`);
  logLine(`WebRTC enabled on server: ${cfg.webrtcEnabled}`);
  qs("transportInfo").textContent = `Region: ${cfg.region}`;

  // Choose transport: try WebRTC first, fall back to WS.
  let transport = null;

  if (cfg.webrtcEnabled) {
    try {
      transport = new WebRTCTransport(cfg.iceServers);
      transport.onControl((obj) => onControl(obj));
      transport.onLoad((data) => onLoad(data));
      await transport.connect(abortCtrl.signal);
      logLine("Transport: WebRTC (UDP-like)");
      qs("transportInfo").textContent = `Region: ${cfg.region} | Transport: WebRTC`;
    } catch (e) {
      logLine(`WebRTC failed: ${String(e.message || e)}. Falling back to WebSocket.`);
      try { transport?.close(); } catch {}
      transport = null;
    }
  }

  if (!transport) {
    transport = new WebSocketTransport();
    transport.onControl((obj) => onControl(obj));
    transport.onLoad((data) => onLoad(data));
    await transport.connect(abortCtrl.signal);
    logLine("Transport: WebSocket (TCP)");
    qs("transportInfo").textContent = `Region: ${cfg.region} | Transport: WebSocket`;
  }

  // Test runner state
  const metrics = new Map(); // phaseName -> metrics
  let currentPhase = null;

  const ensurePhase = (name) => {
    if (!metrics.has(name)) metrics.set(name, makePhaseMetrics());
    return metrics.get(name);
  };

  // Ping loop (continuous; assigns RTTs into currentPhase)
  let pingId = 1;
  const pendingPings = new Map();

  function sendPing() {
    const id = pingId++;
    const ts = nowMs();
    pendingPings.set(id, ts);

    if (transport.kind === "webrtc") {
      transport.sendControl({ t: "ping", id, ts });
    } else {
      transport.sendControl({ t: "ws_ping", id, ts });
    }
  }

  const pingTimer = setInterval(() => {
    if (abortCtrl.signal.aborted) return;
    sendPing();
  }, 50);

  // Control message handler (both modes)
  function onControl(obj) {
    if (!currentPhase) return;

    if (transport.kind === "webrtc") {
      if (obj.t === "pong") {
        const sent = pendingPings.get(obj.id);
        if (sent == null) return;
        pendingPings.delete(obj.id);
        const rtt = nowMs() - sent;
        ensurePhase(currentPhase).rtts.push(rtt);
      }
      if (obj.t === "uplink_stats") {
        ensurePhase(currentPhase).uplinkStats = obj;
      }
    } else {
      if (obj.t === "ws_pong") {
        const sent = pendingPings.get(obj.id);
        if (sent == null) return;
        pendingPings.delete(obj.id);
        const rtt = nowMs() - sent;
        ensurePhase(currentPhase).rtts.push(rtt);
      }
      if (obj.t === "ws_uplink_stats") {
        ensurePhase(currentPhase).uplinkStats = obj;
      }
    }
  }

  // Load receive handler (download/burst phases)
  function onLoad(data) {
    if (!currentPhase) return;
    const phase = ensurePhase(currentPhase);

    // only track load in phases where server is sending load
    if (!["dl_probe", "download", "burst"].includes(currentPhase)) return;

    let len = 0;
    let seq = null;

    if (data instanceof ArrayBuffer) {
      len = data.byteLength;
      seq = parseSeqFromPacket(data);
    } else if (ArrayBuffer.isView(data)) {
      len = data.byteLength;
      seq = parseSeqFromPacket(data);
    } else {
      // ignore
      return;
    }

    phase.loadRxBytes += len;
    phase.loadRxPackets += 1;

    if (seq != null) {
      if (phase.loadSeqFirst == null) phase.loadSeqFirst = seq;
      phase.loadSeqLast = seq;
      phase.loadSeqSeen.add(seq);
    }

    const t = nowMs();
    if (phase._lastArrivalMs != null) {
      const ia = t - phase._lastArrivalMs;
      // sample to keep memory bounded
      if ((phase.loadRxPackets % 10) === 0) phase.loadInterArrivalMs.push(ia);
    }
    phase._lastArrivalMs = t;
  }

  // Utility to wait for uplink stats response
  async function waitForUplinkStats(phaseName, timeoutMs) {
    const t0 = nowMs();
    while (nowMs() - t0 < timeoutMs) {
      if (abortCtrl.signal.aborted) throw new Error("aborted");
      const m = ensurePhase(phaseName);
      if (m.uplinkStats) return m.uplinkStats;
      await sleep(50, abortCtrl.signal);
    }
    throw new Error("uplink stats timeout");
  }

  function startServerLoad(mode, rateMbps, chunkBytes) {
    if (transport.kind === "webrtc") {
      transport.sendControl({ t: "server_load_start", mode, rateMbps, chunkBytes });
    } else {
      transport.sendControl({ t: "ws_server_load_start", mode, rateMbps, chunkBytes });
    }
  }

  function stopServerLoad() {
    if (transport.kind === "webrtc") {
      transport.sendControl({ t: "server_load_stop" });
    } else {
      transport.sendControl({ t: "ws_server_load_stop" });
    }
  }

  function resetUplink() {
    if (transport.kind === "webrtc") {
      transport.sendControl({ t: "uplink_reset" });
    } else {
      transport.sendControl({ t: "ws_uplink_reset" });
    }
  }

  function requestUplinkStats() {
    if (transport.kind === "webrtc") {
      transport.sendControl({ t: "uplink_stats_request" });
    } else {
      transport.sendControl({ t: "ws_uplink_stats_request" });
    }
  }

  // Phases
  const { dlProbeMbps, ulProbeMbps } = defaultTargetsFromAnswers(answers);
  const chunkBytes = cfg.defaults?.chunkBytes ?? 1200;

  const phases = [
    { name: "idle", durationMs: 10_000 },
    { name: "dl_probe", durationMs: 8_000, serverLoad: { mode: "constant", rateMbps: dlProbeMbps } },
    // download target will be decided after dl_probe
    { name: "download", durationMs: 20_000, serverLoad: { mode: "constant", rateMbps: null } },
    { name: "ul_probe", durationMs: 8_000, clientLoad: { rateMbps: ulProbeMbps } },
    // upload target will be decided after ul_probe
    { name: "upload", durationMs: 20_000, clientLoad: { rateMbps: null } },
    { name: "burst", durationMs: 15_000, serverLoad: { mode: "burst", rateMbps: null } },
    { name: "recovery", durationMs: 10_000 },
  ];

  // Determine totals for progress
  const totalMs = phases.reduce((a, p) => a + p.durationMs, 0);
  let elapsedMs = 0;

  // Run phases sequentially
  let downTarget = null;
  let upTarget = null;

  for (const ph of phases) {
    currentPhase = ph.name;
    ensurePhase(ph.name); // init

    setStatus(`Phase: ${ph.name} (${Math.round(ph.durationMs / 1000)}s)`);
    logLine(`--- ${ph.name} ---`);

    if (ph.serverLoad) {
      const rate = ph.serverLoad.rateMbps ?? downTarget ?? dlProbeMbps;
      startServerLoad(ph.serverLoad.mode, rate, chunkBytes);
      logLine(`Server load start: mode=${ph.serverLoad.mode} rate=${rate}Mbps chunk=${chunkBytes}`);
    }

    let stopPacer = null;
    if (ph.clientLoad) {
      const rate = ph.clientLoad.rateMbps ?? upTarget ?? ulProbeMbps;
      resetUplink();
      logLine(`Uplink reset; client load start: rate=${rate}Mbps chunk=${chunkBytes}`);

      stopPacer = startPacer({
        rateMbps: rate,
        chunkBytes,
        sendFn: (buf) => transport.sendLoad(buf),
        getBufferedAmountFn: () => transport.getBufferedAmount(),
        abortSignal: abortCtrl.signal,
      });
    }

    const tStart = nowMs();
    while (nowMs() - tStart < ph.durationMs) {
      if (abortCtrl.signal.aborted) throw new Error("aborted");
      const dt = 100;
      await sleep(dt, abortCtrl.signal);
      elapsedMs += dt;
      setProgress(clamp01(elapsedMs / totalMs));
    }

    if (stopPacer) stopPacer();
    if (ph.serverLoad) stopServerLoad();

    // For upload phases, request server stats
    if (ph.clientLoad) {
      requestUplinkStats();
      await waitForUplinkStats(ph.name, 3000);
      logLine("Uplink stats received.");
    }

    // Compute targets after probe phases
    if (ph.name === "dl_probe") {
      const m = ensurePhase("dl_probe");
      const mbps = (m.loadRxBytes * 8) / (ph.durationMs / 1000) / 1_000_000;
      // Target = 80% of achieved, clamped
      downTarget = clamp(Math.floor(mbps * 0.8), 5, 30);
      logLine(`Downlink probe achieved: ${fmtMbps(mbps)} -> downTarget=${downTarget} Mbps`);
    }

    if (ph.name === "ul_probe") {
      const m = ensurePhase("ul_probe");
      const up = m.uplinkStats;
      const mbps = up ? (up.bytesReceived * 8) / (ph.durationMs / 1000) / 1_000_000 : null;
      upTarget = mbps == null ? 8 : clamp(Math.floor(mbps * 0.8), 2, 20);
      logLine(`Uplink probe achieved: ${mbps == null ? "n/a" : fmtMbps(mbps)} -> upTarget=${upTarget} Mbps`);
    }
  }

  clearInterval(pingTimer);

  // Summarize metrics per phase
  function summarizePhase(name, durationMs, extra = {}) {
    const m = ensurePhase(name);
    const rttP50 = percentile(m.rtts, 0.50);
    const rttP95 = percentile(m.rtts, 0.95);
    const rttP99 = percentile(m.rtts, 0.99);
    const jitterMs = (rttP95 != null && rttP50 != null) ? (rttP95 - rttP50) : null;

    const throughputMbps = (m.loadRxBytes > 0)
      ? (m.loadRxBytes * 8) / (durationMs / 1000) / 1_000_000
      : null;

    const loss = computeLoadLoss(m);

    const interArrivalJitter = m.loadInterArrivalMs.length
      ? (percentile(m.loadInterArrivalMs, 0.95) - percentile(m.loadInterArrivalMs, 0.50))
      : null;

    // For upload phases, prefer server-reported throughput and loss
    let uplinkThroughput = null;
    let uplinkLoss = null;
    if (m.uplinkStats) {
      uplinkThroughput = (m.uplinkStats.bytesReceived * 8) / (durationMs / 1000) / 1_000_000;
      uplinkLoss = m.uplinkStats.lossFraction ?? null;
    }

    return {
      rttP50, rttP95, rttP99,
      jitterMs,
      throughputMbps,
      loss,
      interArrivalJitter,
      uplinkThroughput,
      uplinkLoss,
      ...extra,
    };
  }

  const durationMap = Object.fromEntries(phases.map((p) => [p.name, p.durationMs]));

  const summary = {
    transportKind: transport.kind,
    region: cfg.region,
    targets: { downTargetMbps: downTarget, upTargetMbps: upTarget },
    idle: summarizePhase("idle", durationMap.idle),
    download: {
      ...summarizePhase("download", durationMap.download),
      targetMbps: downTarget,
    },
    upload: {
      ...summarizePhase("upload", durationMap.upload),
      targetMbps: upTarget,
      throughputMbps: ensurePhase("upload").uplinkStats
        ? (ensurePhase("upload").uplinkStats.bytesReceived * 8) / (durationMap.upload / 1000) / 1_000_000
        : null,
      loss: ensurePhase("upload").uplinkStats?.lossFraction ?? null,
    },
    burst: summarizePhase("burst", durationMap.burst),
    recovery: summarizePhase("recovery", durationMap.recovery),
  };

  // Patch download/burst loss for WS mode (TCP) to null-ish (but keep 0 for math)
  if (transport.kind === "websocket") {
    summary.download.loss = 0;
    summary.burst.loss = 0;
    summary.upload.loss = 0;
  } else {
    // If WebRTC mode, use server stats for upload loss
    summary.upload.loss = summary.upload.loss ?? 0;
  }

  const result = computeExperienceAndCauses(summary, answers);
  const explanation = explainTopCauses(result, summary, answers);

  // UI output
  qs("resultSummary").textContent =
    `Verdict: ${result.verdict}\n` +
    `Experience score: ${result.score}/100\n` +
    `Suggested max tier: ${result.tier}\n` +
    `Region: ${summary.region}\n` +
    `Transport: ${summary.transportKind}\n` +
    `Idle RTT p50/p95: ${fmtMs(result.derived.rttIdleP50)} / ${fmtMs(result.derived.rttIdleP95)}\n` +
    `Idle jitter (p95-p50): ${fmtMs(result.derived.jitterIdle)}\n` +
    `Upload inflation (p95): ${fmtMs(result.derived.inflationUl)}\n` +
    `Download inflation (p95): ${fmtMs(result.derived.inflationDl)}\n`;

  const lines = [];
  lines.push("Phase metrics:");
  for (const k of ["idle", "download", "upload", "burst", "recovery"]) {
    const s = summary[k];
    lines.push(
      `  ${k}: RTT p50=${fmtMs(s.rttP50)} p95=${fmtMs(s.rttP95)} jitter=${fmtMs(s.jitterMs)}`
    );
    if (k === "download" || k === "burst") {
      lines.push(
        `    down: throughput=${fmtMbps(s.throughputMbps)} loss=${fmtPct(s.loss)} interArrivalJitter=${fmtMs(s.interArrivalJitter)}`
      );
    }
    if (k === "upload") {
      lines.push(
        `    up: target=${fmtMbps(summary.upload.targetMbps)} achieved=${fmtMbps(summary.upload.throughputMbps)} loss=${fmtPct(summary.upload.loss)}`
      );
    }
  }
  lines.push("");
  lines.push("Top causes:");
  for (const c of result.causes.slice(0, 5)) {
    lines.push(`  ${c.title}: ${c.score}/100`);
  }
  lines.push("");
  lines.push(explanation);

  qs("resultDetails").textContent = lines.join("\n");

  // Optional: send to server for analytics
  try {
    await fetch("/results", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ answers, summary, result, ts: Date.now() }),
    });
  } catch {}

  setStatus("Done.");
  setProgress(1);

  // Cleanup
  try { transport.close(); } catch {}
  startBtn.disabled = false;
  stopBtn.disabled = true;
}

qs("startBtn").onclick = () => {
  run().catch((e) => {
    logLine(`ERROR: ${String(e && e.message ? e.message : e)}`);
    setStatus("Failed.");
    qs("startBtn").disabled = false;
    qs("stopBtn").disabled = true;
  });
};

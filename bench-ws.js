// bench-ws.js
// Usage:
//   node bench-ws.js <wss_url> [clients=50] [seconds=30] [rampSeconds=0] [closeGraceMs=8000]
//
// Examples:
//   node bench-ws.js wss://quote.testjy.org/feed/ETH-USD 200 30
//   node bench-ws.js wss://poc-b-edge-aggregator.../ws/ETH-USD 500 30 0 8000   (burst)
//   node bench-ws.js wss://poc-b-edge-aggregator.../ws/ETH-USD 500 30 10 8000  (ramp over 10s)

const WebSocket = require("ws");

const url = process.argv[2];
const clients = Number(process.argv[3] || 50);
const seconds = Number(process.argv[4] || 30);
const rampSeconds = Number(process.argv[5] || 0);
const closeGraceMs = Number(process.argv[6] || 8000);

if (!url) {
  console.log("Usage: node bench-ws.js <wss_url> [clients=50] [seconds=30] [rampSeconds=0] [closeGraceMs=8000]");
  process.exit(1);
}

const nowMs = () => Number(process.hrtime.bigint() / 1000000n);

let ok = 0;
let fail = 0;
let closed = 0;
let msgs = 0;

const hsTimes = [];
const firstMsgTimes = [];
const latencyMs = []; // rough: Date.now() - msg.ts (clock skew possible)

const sockets = [];

/** percentile helper */
function percentile(arr, q) {
  if (!arr.length) return null;
  const s = [...arr].sort((a, b) => a - b);
  const idx = Math.floor((s.length - 1) * q);
  return s[idx];
}

/** Create one client WS and attach listeners */
function createClient(i) {
  const t0 = nowMs();
  const ws = new WebSocket(url, { handshakeTimeout: 15000 });
  ws.__t0 = t0;
  ws.__gotFirst = false;

  ws.on("open", () => {
    ok++;
    hsTimes.push(nowMs() - t0);
  });

  ws.on("message", (buf) => {
    msgs++;
    if (!ws.__gotFirst) {
      ws.__gotFirst = true;
      firstMsgTimes.push(nowMs() - t0);
    }

    // Rough latency if "ts" exists
    try {
      const m = JSON.parse(buf.toString());
      if (typeof m.ts === "number") {
        const l = Date.now() - m.ts;
        // Filter extreme skew
        if (l > -60000 && l < 60000) latencyMs.push(l);
      }
    } catch {}
  });

  ws.on("close", () => {
    closed++;
  });

  ws.on("error", () => {
    fail++;
  });

  sockets.push(ws);
}

/** Start clients: burst or ramp */
function startClients() {
  if (rampSeconds <= 0) {
    // burst
    for (let i = 0; i < clients; i++) createClient(i);
    return;
  }

  // ramp evenly over rampSeconds
  const totalMs = rampSeconds * 1000;
  for (let i = 0; i < clients; i++) {
    const delay = Math.floor((i / clients) * totalMs);
    setTimeout(() => createClient(i), delay);
  }
}

startClients();

// End test after `seconds`, then close connections with grace window, then force terminate leftovers
setTimeout(() => {
  // 1) request graceful close
  for (const ws of sockets) {
    try {
      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
        ws.close();
      }
    } catch {}
  }

  // 2) after closeGraceMs, force terminate anything still hanging
  setTimeout(() => {
    for (const ws of sockets) {
      try {
        if (ws.readyState !== WebSocket.CLOSED) {
          ws.terminate();
        }
      } catch {}
    }

    // 3) small extra wait to flush close events, then print results
    setTimeout(() => {
      console.log("==== WS Bench Result ====");
      console.log("URL:", url);
      console.log("Clients:", clients, "Duration(s):", seconds, "Ramp(s):", rampSeconds, "CloseGrace(ms):", closeGraceMs);
      console.log("Open OK:", ok, "Open Fail:", fail, "Closed:", closed);
      console.log("Total Messages:", msgs, "Msgs/sec:", (msgs / seconds).toFixed(2));

      console.log("Handshake ms: p50", percentile(hsTimes, 0.5), "p95", percentile(hsTimes, 0.95));
      console.log("FirstMsg ms:  p50", percentile(firstMsgTimes, 0.5), "p95", percentile(firstMsgTimes, 0.95));

      if (latencyMs.length) {
        console.log("Rough latency ms (clientNow - msg.ts): p50", percentile(latencyMs, 0.5), "p95", percentile(latencyMs, 0.95));
        console.log("(Note: rough; depends on clock sync)");
      }

      process.exit(0);
    }, 1000);
  }, closeGraceMs);
}, seconds * 1000);

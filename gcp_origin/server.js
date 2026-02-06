const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const SUPPORTED = new Set(["BTC-USD", "ETH-USD"]);

function parsePair(pathname) {
  const m = pathname.match(/^\/feed\/([^/]+)$/);
  if (!m) return null;
  return decodeURIComponent(m[1]).toUpperCase();
}

async function fetchSpot(pair) {
  const url = `https://api.coinbase.com/v2/prices/${encodeURIComponent(pair)}/spot`;
  const res = await fetch(url, { headers: { Accept: "application/json" } });
  if (!res.ok) throw new Error(`Coinbase HTTP ${res.status}`);
  const json = await res.json();
  const price = Number(json?.data?.amount);
  const currency = String(json?.data?.currency ?? "USD");
  return { price: Number.isFinite(price) ? price : null, currency };
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain" });
  res.end("OK. Connect WebSocket at /feed/BTC-USD or /feed/ETH-USD\n");
});

const wss = new WebSocketServer({ noServer: true });

// pair -> { sessions:Set<ws>, timer, lastMsg }
const rooms = new Map();

function ensureRoom(pair) {
  let room = rooms.get(pair);
  if (room) return room;

  room = { sessions: new Set(), timer: null, lastMsg: null };
  rooms.set(pair, room);

  // one poll per pair
  room.timer = setInterval(async () => {
    if (room.sessions.size === 0) return;
    try {
      const { price, currency } = await fetchSpot(pair);
      const msg = JSON.stringify({
        type: "quote",
        pair,
        price,
        currency,
        source: "coinbase_spot",
        ts: Date.now(),
      });
      room.lastMsg = msg;
      for (const s of room.sessions) {
        try { s.send(msg); } catch {}
      }
    } catch (e) {
      const err = JSON.stringify({ type: "error", pair, msg: String(e.message || e), ts: Date.now() });
      for (const s of room.sessions) {
        try { s.send(err); } catch {}
      }
    }
  }, 2000);

  return room;
}

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pair = parsePair(url.pathname);
  if (!pair || !SUPPORTED.has(pair)) {
    socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.pair = pair;
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws) => {
  const pair = ws.pair;
  const room = ensureRoom(pair);
  room.sessions.add(ws);

  console.log(`[OPEN] pair=${pair} active=${room.sessions.size}`);

  ws.send(JSON.stringify({ type: "info", pair, msg: "subscribed", ts: Date.now() }));
  if (room.lastMsg) ws.send(room.lastMsg);

  ws.on("close", () => {
    room.sessions.delete(ws);
    console.log(`[CLOSE] pair=${pair} active=${room.sessions.size}`);

    // optional cleanup if room empty
    if (room.sessions.size === 0) {
      // keep timer if you want; or stop it to reduce background work
      // clearInterval(room.timer); rooms.delete(pair);
    }
  });
});

server.listen(PORT, () => {
  console.log(`WS origin listening on :${PORT}`);
});




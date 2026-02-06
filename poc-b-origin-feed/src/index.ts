const SUPPORTED = new Set(["BTC-USD", "ETH-USD"]);

export default {
  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/feed\/([^/]+)$/);
    if (!m) return new Response("Use /feed/BTC-USD or /feed/ETH-USD", { status: 200 });

    const pair = decodeURIComponent(m[1]).toUpperCase();
    if (!SUPPORTED.has(pair)) return new Response("Unsupported pair", { status: 400 });

    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected Upgrade: websocket", { status: 426 });
    }

    const wsPair = new WebSocketPair();
    const [client, server] = Object.values(wsPair);
    server.accept();

    console.log("ORIGIN_WS_OPEN", pair);

    const tick = async () => {
      const api = `https://api.coinbase.com/v2/prices/${encodeURIComponent(pair)}/spot`;
      const res = await fetch(api, { headers: { Accept: "application/json" } });

      if (!res.ok) {
        server.send(JSON.stringify({ type: "error", pair, status: res.status, ts: Date.now() }));
        return;
      }

      const json: any = await res.json();
      const price = Number(json?.data?.amount);
      const currency = String(json?.data?.currency ?? "USD");

      server.send(JSON.stringify({
        type: "quote",
        pair,
        price: Number.isFinite(price) ? price : null,
        currency,
        source: "coinbase_spot",
        ts: Date.now(),
      }));
    };

    const timer = setInterval(() => tick().catch(() => {}), 2000);

    server.addEventListener("close", () => {
      console.log("ORIGIN_WS_CLOSE", pair);
      clearInterval(timer);
    });

    // Send first quote immediately
    tick().catch(() => {});

    return new Response(null, { status: 101, webSocket: client });
  },
};

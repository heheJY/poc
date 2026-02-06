export interface Env {
  QUOTE: DurableObjectNamespace;
}

const SUPPORTED = new Set(["BTC-USD", "ETH-USD"]);

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/ws\/([^/]+)$/);
    if (!m) return new Response("Use /ws/BTC-USD or /ws/ETH-USD", { status: 200 });

    const pair = decodeURIComponent(m[1]).toUpperCase();
    if (!SUPPORTED.has(pair)) return new Response("Unsupported pair", { status: 400 });

    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected Upgrade: websocket", { status: 426 });
    }

    // One DO per pair => one “room” per pair
    const id = env.QUOTE.idFromName(pair);
    return env.QUOTE.get(id).fetch(req);
  },
};

export class QuoteRoom {
  private state: DurableObjectState;
  private sessions = new Set<WebSocket>();
  private pair: string | null = null;
  private timer: number | null = null;

  // ✅ cache last quote so new clients can get it immediately (no broadcast storm)
  private lastMsg: string | null = null;

  // ✅ ensure only one fetch runs at a time
  private fetching = false;

  constructor(state: DurableObjectState, _env: Env) {
    this.state = state;

    // Restore sockets after hibernation
    const restored = this.state.getWebSockets();
    for (const ws of restored) {
      this.sessions.add(ws);
      const a = ws.deserializeAttachment() as any;
      if (!this.pair && a?.pair) this.pair = String(a.pair);
    }

    // If we still have clients after restore, resume loop
    if (this.sessions.size > 0 && this.pair) {
      this.startLoop();
    }
  }

  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/ws\/([^/]+)$/);
    const pair = decodeURIComponent(m?.[1] ?? "").toUpperCase();

    const wsPair = new WebSocketPair();
    const [client, server] = Object.values(wsPair);

    // Accept WS via hibernation API
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ pair });

    this.sessions.add(server);
    this.pair = pair;

    // Start loop on first client only
    if (this.sessions.size === 1) this.startLoop();

    // Send info
    server.send(JSON.stringify({ type: "info", pair, msg: "subscribed" }));

    // ✅ Send last quote ONLY to this client (not broadcast)
    if (this.lastMsg) {
      server.send(this.lastMsg);
    } else {
      // no cached quote yet -> trigger one fetch (safe: guarded by this.fetching)
      this.tick().catch(() => {});
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  private startLoop() {
    if (this.timer !== null) return;

    // ✅ do one immediate tick when loop starts (only once for first client)
    this.tick().catch(() => {});

    this.timer = setInterval(() => {
      this.tick().catch(() => {});
    }, 2000) as unknown as number;
  }

  private stopLoop() {
    if (this.timer === null) return;
    clearInterval(this.timer);
    this.timer = null;
  }

  private async tick() {
    if (!this.pair) return;
    if (this.sessions.size === 0) return;

    // ✅ prevent concurrent fetches (connect storms won't multiply)
    if (this.fetching) return;
    this.fetching = true;

    try {
      const msg = await this.fetchQuoteMessage(this.pair);
      if (!msg) return;

      this.lastMsg = msg;
      this.broadcastRaw(msg);
    } finally {
      this.fetching = false;
    }
  }

  private async fetchQuoteMessage(pair: string): Promise<string | null> {
    const api = `https://api.coinbase.com/v2/prices/${encodeURIComponent(pair)}/spot`;
    const res = await fetch(api, { headers: { Accept: "application/json" } });

    if (!res.ok) {
      return JSON.stringify({ type: "error", pair, status: res.status, ts: Date.now() });
    }

    const json: any = await res.json();
    const priceStr = json?.data?.amount;
    const currency = String(json?.data?.currency ?? "USD");
    const price = Number(priceStr);

    return JSON.stringify({
      type: "quote",
      pair,
      price: Number.isFinite(price) ? price : null,
      currency,
      source: "coinbase_spot",
      ts: Date.now(),
    });
  }

  private broadcastRaw(msg: string) {
    for (const ws of this.sessions) {
      try { ws.send(msg); } catch {}
    }
  }

  webSocketClose(ws: WebSocket) {
    this.sessions.delete(ws);
    if (this.sessions.size === 0) this.stopLoop();
  }

  webSocketError(ws: WebSocket) {
    this.sessions.delete(ws);
    if (this.sessions.size === 0) this.stopLoop();
  }
}

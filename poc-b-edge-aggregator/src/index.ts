export interface Env {
  HUB: DurableObjectNamespace;
  ORIGIN_BASE: string;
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

    // One DO per pair => ONE upstream WS per pair
    const id = env.HUB.idFromName(pair);
    return env.HUB.get(id).fetch(req);
  },
};

export class Hub {
  private state: DurableObjectState;
  private env: Env;

  private sessions = new Set<WebSocket>();
  private pair: string | null = null;

  // upstream connection state
  private upstream: WebSocket | null = null;
  private upstreamConnecting = false;

  // reconnect
  private reconnectTimer: number | null = null;
  private backoffMs = 500;

  // last seen quote (optional)
  private lastMsg: string | null = null;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;

    // Restore client sockets after hibernation
    const restored = this.state.getWebSockets();
    for (const ws of restored) {
      this.sessions.add(ws);
      const a = ws.deserializeAttachment() as any;
      if (!this.pair && a?.pair) this.pair = String(a.pair);
    }

    // If we still have clients, ensure upstream (deferred)
    if (this.sessions.size > 0 && this.pair) {
      this.deferEnsureUpstream(this.pair);
    }
  }

  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/ws\/([^/]+)$/);
    const pair = decodeURIComponent(m?.[1] ?? "").toUpperCase();

    // Create WS pair
    const wsPair = new WebSocketPair();
    const [client, server] = Object.values(wsPair);

    // Accept client WS via Hibernation API
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ pair });

    this.sessions.add(server);
    this.pair = pair;

    // Send info + last cached quote (only to this client)
    server.send(JSON.stringify({ type: "info", pair, msg: "subscribed" }));
    if (this.lastMsg) server.send(this.lastMsg);

    // ✅ Important: do NOT block handshake. Connect upstream asynchronously.
    this.deferEnsureUpstream(pair);

    return new Response(null, { status: 101, webSocket: client });
  }

  /** Defer upstream connect so parallel handshakes are fast */
  private deferEnsureUpstream(pair: string) {
    // Avoid scheduling multiple times in the same tick
    if (
      this.upstream &&
      (this.upstream.readyState === WebSocket.OPEN ||
        this.upstream.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }
    if (this.upstreamConnecting) return;

    setTimeout(() => {
      if (this.sessions.size > 0) this.ensureUpstream(pair);
    }, 0);
  }

  /**
   * Ensure at most ONE upstream WS exists.
   * Key: treat CONNECTING as “already in progress”, plus lock.
   */
  private ensureUpstream(pair: string) {
    // If upstream exists and is OPEN or CONNECTING, do nothing
    if (
      this.upstream &&
      (this.upstream.readyState === WebSocket.OPEN ||
        this.upstream.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }

    if (this.upstreamConnecting) return;
    this.upstreamConnecting = true;

    // cancel pending reconnect
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const originUrl = `${this.env.ORIGIN_BASE}/feed/${encodeURIComponent(pair)}`;
    const ws = new WebSocket(originUrl);
    this.upstream = ws;

    console.log("UPSTREAM_CONNECT", pair, originUrl);

    ws.addEventListener("open", () => {
      console.log("UPSTREAM_OPEN", pair);
      this.upstreamConnecting = false;
      this.backoffMs = 500; // reset on success
    });

    ws.addEventListener("message", (e) => {
      const msg = String(e.data);
      this.lastMsg = msg;
      for (const s of this.sessions) {
        try { s.send(msg); } catch {}
      }
    });

    const teardown = (label: string) => {
      console.log(label, pair);
      this.upstreamConnecting = false;

      try { this.upstream?.close(); } catch {}
      this.upstream = null;

      // reconnect only if clients remain
      if (this.sessions.size > 0) this.scheduleReconnect(pair);
    };

    ws.addEventListener("close", () => teardown("UPSTREAM_CLOSE"));
    ws.addEventListener("error", () => teardown("UPSTREAM_ERROR"));
  }

  private scheduleReconnect(pair: string) {
    if (this.reconnectTimer !== null) return;

    const wait = Math.min(this.backoffMs, 30_000);
    const jitter = Math.floor(Math.random() * 250);

    console.log("UPSTREAM_RECONNECT_IN_MS", pair, wait + jitter);

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.backoffMs = Math.min(this.backoffMs * 2, 30_000);

      if (this.sessions.size > 0) this.ensureUpstream(pair);
    }, wait + jitter) as unknown as number;
  }

  webSocketClose(ws: WebSocket) {
    this.sessions.delete(ws);

    // If no clients, tear down upstream to save resources
    if (this.sessions.size === 0) {
      if (this.reconnectTimer !== null) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }

      this.upstreamConnecting = false;
      try { this.upstream?.close(); } catch {}
      this.upstream = null;
    }
  }

  webSocketError(ws: WebSocket) {
    this.sessions.delete(ws);
  }
}
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

// Active sockets: Map<zeroChatId, WebSocket>
const clients = new Map();
// Temporary in-memory offline queue: Map<zeroChatId, Array<string>>
// Holds ONLY E2E-encrypted ciphertext until the recipient reconnects.
const pending = new Map();
const MAX_PENDING_PER_USER = 200;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, online: clients.size }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("ZEROCHAT blind relay is running.");
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const id = (url.searchParams.get("id") || "").trim().toUpperCase();

  if (!id || !id.startsWith("ZC-")) {
    ws.close(1008, "Invalid ZEROCHAT ID");
    return;
  }

  // Replace stale socket if reconnecting
  const existing = clients.get(id);
  if (existing && existing.readyState === 1) {
    existing.close(1000, "Replaced by new connection");
  }
  clients.set(id, ws);

  // Flush any encrypted messages queued while this user was offline
  const queued = pending.get(id);
  if (queued && queued.length > 0) {
    for (const raw of queued) {
      if (ws.readyState === 1) ws.send(raw);
    }
    pending.delete(id);
  }

  ws.on("message", (data) => {
    const raw = data.toString();
    let pkt;
    try {
      pkt = JSON.parse(raw);
    } catch {
      return;
    }
    const to = (pkt.to || "").trim().toUpperCase();
    if (!to) return;

    const target = clients.get(to);
    if (target && target.readyState === 1) {
      target.send(raw);
    } else {
      const list = pending.get(to) || [];
      if (list.length >= MAX_PENDING_PER_USER) list.shift();
      list.push(raw);
      pending.set(to, list);
    }
  });

  ws.on("close", () => {
    if (clients.get(id) === ws) {
      clients.delete(id);
    }
  });

  ws.on("error", () => {
    if (clients.get(id) === ws) {
      clients.delete(id);
    }
  });
});

server.listen(PORT, () => {
  console.log(`ZEROCHAT blind relay listening on port ${PORT}`);
});
```[cite: 49]

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

const clients = new Map();       // id -> WebSocket
const directory = new Map();     // usernameLower -> { username, displayName, id, pubSign, pubEnc, lastSeen }
const pending = new Map();       // id -> Array<string>
const MAX_PENDING_PER_USER = 200;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, online: clients.size, users: directory.size }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("ZEROCHAT v4 blind relay is running.");
});

const wss = new WebSocketServer({ server });

function broadcastPresence(id, online) {
  const payload = JSON.stringify({
    type: "ZC_PRESENCE",
    id,
    online,
    ts: Date.now()
  });
  for (const [, socket] of clients.entries()) {
    if (socket.readyState === 1) socket.send(payload);
  }
}

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const id = (url.searchParams.get("id") || "").trim().toUpperCase();

  if (!id || !id.startsWith("ZC-")) {
    ws.close(1008, "Invalid ZEROCHAT ID");
    return;
  }

  const existing = clients.get(id);
  if (existing && existing.readyState === 1) {
    existing.close(1000, "Replaced by new connection");
  }
  clients.set(id, ws);
  broadcastPresence(id, true);

  // Flush queued encrypted packets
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

    // 1. Register public profile for @username search (public keys only, never private keys)
    if (pkt.type === "ZC_REGISTER" && pkt.username && pkt.id) {
      const key = pkt.username.replace(/^@/, "").trim().toLowerCase();
      directory.set(key, {
        username: key,
        displayName: pkt.displayName || key,
        id: pkt.id.trim().toUpperCase(),
        pubSign: pkt.pubSign,
        pubEnc: pkt.pubEnc,
        lastSeen: Date.now()
      });
      return;
    }

    // 2. Lookup user by @username
    if (pkt.type === "ZC_SEARCH" && pkt.query) {
      const q = pkt.query.replace(/^@/, "").trim().toLowerCase();
      const matches = [];
      for (const [k, user] of directory.entries()) {
        if (k.includes(q) && user.id !== id) {
          matches.push({
            ...user,
            online: clients.has(user.id)
          });
        }
      }
      ws.send(JSON.stringify({ type: "ZC_SEARCH_RESULT", query: q, results: matches }));
      return;
    }

    // 3. Query presence for a list of peer IDs
    if (pkt.type === "ZC_PRESENCE_QUERY" && Array.isArray(pkt.ids)) {
      const statuses = {};
      for (const peerId of pkt.ids) {
        const up = String(peerId).toUpperCase();
        statuses[up] = clients.has(up);
      }
      ws.send(JSON.stringify({ type: "ZC_PRESENCE_BATCH", statuses, ts: Date.now() }));
      return;
    }

    // 4. Route all encrypted packets (ZC_MSG, ZC_ACK, ZC_READ, ZC_REQ, ZC_ACCEPT)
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
      broadcastPresence(id, false);
    }
  });

  ws.on("error", () => {
    if (clients.get(id) === ws) {
      clients.delete(id);
      broadcastPresence(id, false);
    }
  });
});

server.listen(PORT, () => {
  console.log(`ZEROCHAT v4 blind relay listening on port ${PORT}`);
});

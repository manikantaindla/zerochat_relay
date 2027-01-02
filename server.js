// ZEROCHAT relay: forwards sealed envelopes between connected phones.
// It stores nothing, logs nothing and cannot read messages.
// It does see IP addresses, who sends to whom, when and how much.
import { createServer } from 'node:http';
import { createHash, randomBytes } from 'node:crypto';
import { WebSocketServer } from 'ws';
import nacl from 'tweetnacl';

export function startRelay(port) {
  const online = new Map();
  // Username directory, in memory only: public keys and names, no messages.
  // A restart empties it; each app registers again when it reconnects.
  const names = new Map(); // username -> { id, card }
  const http = createServer((req, res) => res.end('ZEROCHAT relay is running\n'));
  const wss = new WebSocketServer({ server: http, maxPayload: 64 * 1024 });
  const send = (ws, value) => ws.readyState === 1 && ws.send(JSON.stringify(value));

  wss.on('connection', (ws) => {
    const challenge = randomBytes(32).toString('base64');
    let id = null, count = 0, windowStart = Date.now();
    const timer = setTimeout(() => !id && ws.close(), 10000);
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('error', () => {});
    send(ws, { t: 'challenge', c: challenge });
    ws.on('message', (raw) => {
      if (Date.now() - windowStart > 10000) { count = 0; windowStart = Date.now(); }
      if (++count > 300) return ws.close();
      try {
        const m = JSON.parse(raw);
        if (m.t === 'auth' && !id) {
          const sk = Buffer.from(m.sk, 'base64'), bk = Buffer.from(m.bk, 'base64');
          const ok = sk.length === 32 && bk.length === 32 && nacl.sign.detached.verify(
            Buffer.from('zerochat-auth:' + challenge), Buffer.from(m.sig, 'base64'), sk);
          if (!ok) return ws.close();
          id = createHash('sha256').update(sk).update(bk).digest('hex').toUpperCase();
          online.get(id)?.close();
          online.set(id, ws);
          send(ws, { t: 'ready' });
        } else if (m.t === 'register' && id) {
          const { n, sk, bk, r, s } = m.card;
          const owner = createHash('sha256').update(Buffer.from(sk, 'base64')).update(Buffer.from(bk, 'base64')).digest('hex').toUpperCase();
          const ok = owner === id && /^[a-z0-9_.]{3,20}$/.test(n) && r === '' && nacl.sign.detached.verify(
            Buffer.from(JSON.stringify(['zerochat-card-v2', n, sk, bk, r])), Buffer.from(s, 'base64'), Buffer.from(sk, 'base64'));
          const holder = names.get(n);
          if (!ok || (holder && holder.id !== id) || (!holder && names.size >= 10000)) return send(ws, { t: 'name', ok: false });
          for (const [name, entry] of names) if (entry.id === id) names.delete(name);
          names.set(n, { id, card: { n, sk, bk, r, s } });
          send(ws, { t: 'name', ok: true });
        } else if (m.t === 'unregister' && id) {
          for (const [name, entry] of names) {
            if (entry.id === id) names.delete(name);
          }
          send(ws, { t: 'unregistered', ok: true });
        } else if (m.t === 'search' && id && typeof m.q === 'string') {
          const q = m.q.trim().replace(/^@/, '').toLowerCase();
          const list = q.length < 3 ? [] : [...names].filter(([name, e]) => e.id !== id && name.includes(q))
            .sort((a, b) => (a[0].startsWith(q) ? 0 : 1) - (b[0].startsWith(q) ? 0 : 1) || a[0].length - b[0].length)
            .slice(0, 10)
            .map(([, e]) => ({ card: e.card, online: online.has(e.id) }));
          send(ws, { t: 'results', q: m.q, list });
        } else if (m.t === 'send' && id && typeof m.to === 'string' && typeof m.box === 'object') {
          const peer = online.get(m.to);
          if (peer) send(peer, { t: 'msg', from: id, box: m.box });
          else send(ws, { t: 'offline', to: m.to });
        }
      } catch { ws.close(); }
    });
    ws.on('close', () => { clearTimeout(timer); if (online.get(id) === ws) online.delete(id); });
  });

  const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
      if (!ws.isAlive) ws.terminate();
      else { ws.isAlive = false; ws.ping(); }
    }
  }, 25000);
  http.listen(port);
  return { http, close: () => { clearInterval(heartbeat); for (const ws of wss.clients) ws.terminate(); http.close(); } };
}

if (process.argv[1]?.endsWith('server.js')) startRelay(process.env.PORT || 8787);

// SH2 Online relay server. Players join a session by code; every message a player sends is
// forwarded to the other players in the same session. Runs on Render (HTTP + WebSocket on $PORT).
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 4;
const sessions = new Map(); // code -> Map(id -> ws)
let nextId = 1;

function newCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let c;
  do { c = ''; for (let i = 0; i < 5; i++) c += A[Math.floor(Math.random() * A.length)]; } while (sessions.has(c));
  return c;
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    let players = 0; for (const s of sessions.values()) players += s.size;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, name: 'SH2 Online relay', sessions: sessions.size, players }));
    return;
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

function sendJson(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcast(code, fromId, data, isBinary) {
  const s = sessions.get(code); if (!s) return;
  for (const [id, peer] of s) if (id !== fromId && peer.readyState === 1) peer.send(data, { binary: isBinary });
}
function roster(code) {
  const s = sessions.get(code); if (!s) return [];
  return [...s.values()].map(p => ({ id: p.pid, name: p.pname, host: p.host, color: p.pcolor }));
}

wss.on('connection', (ws) => {
  ws.pid = nextId++; ws.alive = true; ws.code = null;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (data, isBinary) => {
    ws.alive = true;
    if (isBinary) { if (ws.code) { // binary = game state; prefix sender id (u16) so peers know who it is
        const out = Buffer.alloc(data.length + 2); out.writeUInt16LE(ws.pid & 0xffff, 0); data.copy(out, 2);
        broadcast(ws.code, ws.pid, out, true); }
      return; }
    let m; try { m = JSON.parse(data.toString()); } catch { return; }
    if (m.t === 'host') {
      const code = newCode(); sessions.set(code, new Map());
      join(ws, code, m.name, true, m.color);
    } else if (m.t === 'join') {
      const code = String(m.code || '').toUpperCase().trim();
      const s = sessions.get(code);
      if (!s) return sendJson(ws, { t: 'error', msg: 'No session with code ' + code });
      if (s.size >= MAX_PLAYERS) return sendJson(ws, { t: 'error', msg: 'Session is full' });
      join(ws, code, m.name, false, m.color);
    } else if (ws.code) {
      // anything else (chat, door/room changes, etc.) is forwarded with the sender id
      m.from = ws.pid; broadcast(ws.code, ws.pid, JSON.stringify(m), false);
    }
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

function join(ws, code, name, host, color) {
  ws.code = code; ws.pname = String(name || 'P').slice(0, 5); ws.host = host; ws.pcolor = String(color || 'Red').slice(0, 12);
  sessions.get(code).set(ws.pid, ws);
  sendJson(ws, { t: 'joined', code, id: ws.pid, host, players: roster(code) });
  broadcast(code, ws.pid, JSON.stringify({ t: 'player', id: ws.pid, name: ws.pname, host, color: ws.pcolor, joined: true }), false);
}
function leave(ws) {
  if (!ws.code) return; const code = ws.code; ws.code = null;
  const s = sessions.get(code); if (!s) return;
  s.delete(ws.pid);
  broadcast(code, ws.pid, JSON.stringify({ t: 'player', id: ws.pid, name: ws.pname, left: true }), false);
  if (s.size === 0) sessions.delete(code);
}

// keepalive: also keeps Render's free instance awake while anyone is connected
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch {} }
}, 20000);

server.listen(PORT, () => console.log('SH2 Online relay listening on ' + PORT));

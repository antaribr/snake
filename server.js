// Tiny relay for the snake arena: every player sends their own state,
// the server passes it to everyone else. It also serves the game page.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 40;
const MAX_BYTES = 4096;

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (req.url === '/qrcode.js') {
    res.writeHead(200, { 'content-type': 'text/javascript; charset=utf-8', 'cache-control': 'public, max-age=86400' });
    return fs.createReadStream(path.join(__dirname, 'qrcode.js')).pipe(res);
  }
  fs.readFile(path.join(__dirname, 'index.html'), (err, buf) => {
    if (err) { res.writeHead(500); return res.end('error'); }
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    // tell the page that this server is also its relay
    res.end(buf.toString().replace('<meta charset="utf-8">', '<meta charset="utf-8"><meta name="arena-same-origin" content="1">'));
  });
});

const wss = new WebSocketServer({ server, maxPayload: MAX_BYTES });
const rooms = new Map(); // secret game code -> Map(id -> {ws, pr})
const MAX_ROOMS = 300;
const CODE_RE = /^[A-Za-z0-9]{6,24}$/;
let seq = 0;

function broadcast(clients, msg, exceptId) {
  for (const [id, c] of clients) {
    if (id !== exceptId && c.ws.readyState === 1 && c.ws.bufferedAmount < 262144) c.ws.send(msg);
  }
}

wss.on('connection', (ws, req) => {
  // players only meet inside the game whose secret code their invite link carries
  let code = '';
  try { code = new URL(req.url, 'http://x').searchParams.get('room') || ''; } catch (e) {}
  if (!CODE_RE.test(code)) return ws.close(1008, 'invite code needed');
  let clients = rooms.get(code);
  if (!clients) {
    if (rooms.size >= MAX_ROOMS) return ws.close(1013, 'busy');
    clients = new Map(); rooms.set(code, clients);
  }
  if (clients.size >= MAX_PLAYERS) return ws.close(1013, 'full');
  const id = 'p' + (++seq).toString(36) + Math.random().toString(36).slice(2, 6);
  const me = { ws, pr: null, n: 0, t: Date.now() };
  const peers = {};
  for (const [pid, c] of clients) if (c.pr) peers[pid] = c.pr;
  clients.set(id, me);
  ws.send(JSON.stringify({ t: 'hi', id, peers }));
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', data => {
    const now = Date.now();
    if (now - me.t > 1000) { me.t = now; me.n = 0; }
    if (++me.n > 40) return;                       // at most 40 updates a second
    let pr;
    try { pr = JSON.parse(data.toString()); } catch (e) { return; }
    if (!pr || typeof pr !== 'object' || Array.isArray(pr)) return;
    me.pr = pr;
    broadcast(clients, JSON.stringify({ t: 'p', id, pr }), id);
  });
  ws.on('close', () => {
    clients.delete(id);
    if (!clients.size) rooms.delete(code); else broadcast(clients, JSON.stringify({ t: 'bye', id }));
  });
  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log('snake arena on :' + PORT));

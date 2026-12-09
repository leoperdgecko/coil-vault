// Coil Vault server: serves the game page and relays messages between players.
// No packages needed. Runs on Node 18 or newer.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const MAX_PER_ROOM = 40;
const MAX_MSG = 8192;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const PAGE = path.join(__dirname, 'index.html');

const rooms = new Map(); // room name -> Map(peerId -> client)

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    fs.readFile(PAGE, (err, buf) => {
      if (err) { res.writeHead(500); return res.end('Missing index.html'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(buf);
    });
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('Not found');
});

/* ---- minimal WebSocket (RFC 6455) ---- */
function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}
function sendText(c, str) {
  if (c.dead || c.socket.destroyed) return;
  try { c.socket.write(frame(1, Buffer.from(str))); } catch (e) { /* ignore */ }
}

server.on('upgrade', (req, socket) => {
  const u = new URL(req.url, 'http://x');
  const key = req.headers['sec-websocket-key'];
  if (u.pathname !== '/ws' || !key) { socket.destroy(); return; }
  const roomName = (u.searchParams.get('room') || 'main').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 24) || 'main';
  const peer = (u.searchParams.get('id') || '').replace(/[^a-zA-Z0-9]/g, '').slice(0, 24) || crypto.randomBytes(8).toString('hex');
  let room = rooms.get(roomName);
  if (!room) { room = new Map(); rooms.set(roomName, room); }
  if (room.size >= MAX_PER_ROOM && !room.has(peer)) { socket.write('HTTP/1.1 503 Full\r\n\r\n'); socket.destroy(); return; }

  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);

  const old = room.get(peer);
  if (old) { old.replaced = true; leave(old, false); try { old.socket.destroy(); } catch (e) {} }

  const c = { socket, peer, room, roomName, pr: {}, buf: Buffer.alloc(0), frag: null, dead: false, tokens: 240, last: Date.now(), alive: true };
  room.set(peer, c);

  // tell the newcomer who is here
  const list = [];
  for (const o of room.values()) list.push({ peer: o.peer, pr: o.pr });
  sendText(c, JSON.stringify({ t: 'hi', peer, peers: list }));
  broadcast(room, JSON.stringify({ t: 'p', peer, pr: c.pr }), c);

  socket.on('data', (d) => {
    c.alive = true;
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > MAX_MSG * 4) return kill(c);
    try { parse(c); } catch (e) { kill(c); }
  });
  socket.on('close', () => leave(c, true));
  socket.on('error', () => leave(c, true));
});

function kill(c) { try { c.socket.destroy(); } catch (e) {} leave(c, true); }

function parse(c) {
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(MAX_MSG)) return kill(c); len = Number(big); off = 10; }
    if (len > MAX_MSG) return kill(c);
    if (!masked) return kill(c);
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const data = Buffer.alloc(len);
    for (let i = 0; i < len; i++) data[i] = b[off + 4 + i] ^ mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 8) { try { c.socket.write(frame(8, Buffer.alloc(0))); } catch (e) {} return kill(c); }
    if (op === 9) { try { c.socket.write(frame(10, data)); } catch (e) {} continue; }
    if (op === 10) { c.alive = true; continue; }
    let payload = data, complete = fin;
    if (op === 0) { if (!c.frag) return kill(c); c.frag = Buffer.concat([c.frag, data]); payload = c.frag; if (fin) c.frag = null; else if (c.frag.length > MAX_MSG) return kill(c); }
    else if (op === 1) { if (!fin) { c.frag = data; complete = false; } }
    else continue;
    if (complete) handle(c, payload.toString('utf8'));
  }
}

function broadcast(room, str, except) {
  for (const o of room.values()) if (o !== except) sendText(o, str);
}

function handle(c, str) {
  const now = Date.now();
  c.tokens = Math.min(240, c.tokens + (now - c.last) * 0.12); // about 120 messages a second
  c.last = now;
  if (c.tokens < 1) return;
  c.tokens -= 1;
  let m;
  try { m = JSON.parse(str); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'e') {
    if (typeof m.topic !== 'string' || !/^[a-z][a-z0-9_.-]{0,47}$/.test(m.topic)) return;
    const out = JSON.stringify({ t: 'e', topic: m.topic, data: m.data, peer: c.peer });
    if (Buffer.byteLength(JSON.stringify(m.data === undefined ? null : m.data)) > 4096) return;
    broadcast(c.room, out, null); // everyone, sender included
  } else if (m.t === 'p') {
    if (!m.pr || typeof m.pr !== 'object' || Array.isArray(m.pr)) return;
    const next = Object.assign({}, c.pr);
    for (const k of Object.keys(m.pr)) {
      if (!/^[A-Za-z_][A-Za-z0-9_-]{0,63}$/.test(k) || k === '__proto__' || k === 'constructor' || k === 'prototype') continue;
      if (m.pr[k] === null) delete next[k]; else next[k] = m.pr[k];
    }
    if (Buffer.byteLength(JSON.stringify(next)) > 4096) return;
    c.pr = next;
    broadcast(c.room, JSON.stringify({ t: 'p', peer: c.peer, pr: c.pr }), c);
  }
}

function leave(c, announce) {
  if (c.dead) return;
  c.dead = true;
  if (c.room.get(c.peer) === c) c.room.delete(c.peer);
  if (announce && !c.replaced) broadcast(c.room, JSON.stringify({ t: 'l', peer: c.peer }), c);
  if (c.room.size === 0 && rooms.get(c.roomName) === c.room) rooms.delete(c.roomName);
}

// keep connections healthy and drop dead ones
setInterval(() => {
  for (const room of rooms.values()) for (const c of room.values()) {
    if (!c.alive) { kill(c); continue; }
    c.alive = false;
    try { c.socket.write(frame(9, Buffer.alloc(0))); } catch (e) {}
  }
}, 25000).unref();

server.listen(PORT, () => console.log('Coil Vault server listening on port ' + PORT));

// Server Lorong 02.00: menyajikan index.html + multiplayer WebSocket (tanpa dependensi).
// Jalankan: node server.js   (port default 3000, atau set PORT)
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), crypto = require('crypto');
const PORT = process.env.PORT || 3000, FILE = path.join(__dirname, 'index.html');
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11', MAXP = 1 << 20, MAXROOM = 4;

let cache = null;
function page(cb) {
  fs.stat(FILE, (e, st) => {
    if (e) return cb(e);
    if (cache && cache.m === st.mtimeMs) return cb(null, cache);
    fs.readFile(FILE, (e2, raw) => {
      if (e2) return cb(e2);
      zlib.gzip(raw, (e3, gz) => { if (e3) return cb(e3); cache = { m: st.mtimeMs, raw, gz }; cb(null, cache); });
    });
  });
}
const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/health') { res.writeHead(200); return res.end('ok'); }
  if (u !== '/' && u !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
  page((e, c) => {
    if (e) { res.writeHead(500); return res.end('index.html tidak ditemukan di folder yang sama dengan server.js'); }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ...(gz ? { 'Content-Encoding': 'gzip' } : {}) });
    res.end(gz ? c.gz : c.raw);
  });
});

const peers = new Set(), rooms = new Map();
let seq = 0;
const CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const newCode = () => { for (;;) { let c = ''; for (let i = 0; i < 4; i++) c += CH[crypto.randomInt(CH.length)]; if (!rooms.has(c)) return c; } };

class Peer {
  constructor(sock) { this.sock = sock; this.id = crypto.randomBytes(4).toString('hex'); this.name = 'Pemain ' + (++seq); this.buf = Buffer.alloc(0); this.frag = null; this.room = null; }
  send(o) { this.raw(typeof o === 'string' ? o : JSON.stringify(o)); }
  raw(str) {
    if (this.sock.destroyed || !this.sock.writable) return;
    const p = Buffer.from(str); let h;
    if (p.length < 126) h = Buffer.from([0x81, p.length]);
    else if (p.length < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(p.length, 2) }
    else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2) }
    this.sock.write(Buffer.concat([h, p]));
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1], fin = b0 & 128, op = b0 & 15, masked = b1 & 128;
      let len = b1 & 127, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4 }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10 }
      if (len > MAXP) { this.sock.destroy(); return }
      const need = off + (masked ? 4 : 0) + len;
      if (this.buf.length < need) return;
      let pl = this.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const m = this.buf.subarray(off, off + 4); pl = Buffer.from(pl); for (let i = 0; i < pl.length; i++) pl[i] ^= m[i & 3] }
      this.buf = this.buf.subarray(need);
      if (op === 8) { this.sock.end(); return }
      if (op === 9) { if (pl.length < 126 && this.sock.writable) this.sock.write(Buffer.concat([Buffer.from([0x8A, pl.length]), pl])) }
      else if (op === 1 || op === 0) {
        if (op === 1) this.frag = [pl]; else if (this.frag) this.frag.push(pl);
        if (fin && this.frag) { const t = Buffer.concat(this.frag).toString(); this.frag = null; this.onMsg(t) }
      }
    }
  }
  onMsg(t) {
    const c = t[0], r = this.room;
    if (c === '*') { if (r) for (const p of r.peers) if (p !== this) p.send(t.slice(1)); return }
    if (c === '>') {
      if (!r) return;
      const i = t.indexOf('|'), id = t.slice(1, i), p = r.peers.find(x => x.id === id);
      if (p && i > 0) p.send(t.slice(i + 1)); return;
    }
    let m; try { m = JSON.parse(t) } catch { return }
    switch (m.t) {
      case 'create': {
        this.leave();
        const code = newCode(), room = { id: code, code, host: this, peers: [this], started: false };
        rooms.set(code, room); this.room = room;
        this.send({ t: 'joined', host: true, code }); sendPlayers(room); sendRooms(); break;
      }
      case 'join': {
        const code = String(m.code || m.room || '').toUpperCase(), room = rooms.get(code);
        if (!room) return this.send({ t: 'err', msg: 'Room tidak ditemukan.' });
        if (room === this.room) return;
        if (room.started) return this.send({ t: 'err', msg: 'Game di room ini sudah berjalan.' });
        if (room.peers.length >= MAXROOM) return this.send({ t: 'err', msg: 'Room penuh (maks. ' + MAXROOM + ' pemain).' });
        this.leave(); room.peers.push(this); this.room = room;
        this.send({ t: 'joined', host: false, code: room.code }); sendPlayers(room); sendRooms(); break;
      }
      case 'leave': this.leave(); break;
      case 'start': if (r && r.host === this) { r.started = true; sendRooms() } break;
      default: break; // ping dll.
    }
  }
  leave() {
    const r = this.room; if (!r) return;
    this.room = null;
    if (r.host === this) { rooms.delete(r.id); for (const p of r.peers) if (p !== this) { p.room = null; p.send({ t: 'end' }) } }
    else { r.peers = r.peers.filter(p => p !== this); sendPlayers(r) }
    sendRooms();
  }
}
function sendPlayers(room) { const list = room.peers.map(p => ({ id: p.id, name: p.name, host: p === room.host })); for (const p of room.peers) p.send({ t: 'players', list }) }
function sendRooms() {
  const list = [...rooms.values()].map(r => ({ id: r.id, code: r.code, name: 'Room ' + r.host.name, n: r.peers.length, started: r.started }));
  for (const p of peers) if (!p.room) p.send({ t: 'rooms', rooms: list });
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' +
    crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  sock.setNoDelay(true);
  const p = new Peer(sock); peers.add(p);
  sock.on('data', d => { try { p.onData(d) } catch (e) { sock.destroy() } });
  const gone = () => { if (!peers.has(p)) return; peers.delete(p); p.leave() };
  sock.on('close', gone); sock.on('error', gone);
  p.send({ t: 'hi', id: p.id });
  p.send({ t: 'rooms', rooms: [...rooms.values()].map(r => ({ id: r.id, code: r.code, name: 'Room ' + r.host.name, n: r.peers.length, started: r.started })) });
});

server.listen(PORT, '0.0.0.0', () => console.log('Lorong 02.00 berjalan di http://localhost:' + PORT));

// 5판 승부 온라인 서버 (추가 설치 없이 Node만으로 동작)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const rooms = new Map(); // 방 코드 -> [방장, 손님]

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') return res.end('ok');
  if (req.url.split('?')[0] !== '/') { res.statusCode = 404; return res.end('not found'); }
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.setHeader('Cache-Control', 'no-cache');
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});

function frame(op, data) {
  const n = data.length;
  const h = n < 126 ? Buffer.from([0x80 | op, n])
    : n < 65536 ? Buffer.from([0x80 | op, 126, n >> 8, n & 255])
    : (() => { const b = Buffer.alloc(10); b[0] = 0x80 | op; b[1] = 127; b.writeBigUInt64BE(BigInt(n), 2); return b; })();
  return Buffer.concat([h, data]);
}
const send = (s, obj) => s && !s.destroyed && s.write(frame(1, Buffer.from(JSON.stringify(obj))));

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  sock.setTimeout(60000, () => sock.destroy());

  let buf = Buffer.alloc(0), code = null, me = -1;
  const other = () => rooms.get(code)?.[1 - me];

  function onMessage(text) {
    let m; try { m = JSON.parse(text); } catch { return; }
    if (!m) return;
    if (m.t === 'create' && !code) {
      if (rooms.size >= 500) return send(sock, { t: 'err', msg: '서버가 붐벼요. 잠시 후 다시 해주세요' });
      do { code = String(crypto.randomInt(1000, 10000)); } while (rooms.has(code));
      me = 0; rooms.set(code, [sock, null]); send(sock, { t: 'room', code });
    } else if (m.t === 'join' && !code) {
      const r = rooms.get(String(m.code));
      if (!r) return send(sock, { t: 'err', msg: '그런 방이 없어요. 코드를 확인하세요' });
      if (r[1]) return send(sock, { t: 'err', msg: '방이 가득 찼어요' });
      code = String(m.code); me = 1; r[1] = sock;
      send(sock, { t: 'start', me: 1 }); send(r[0], { t: 'start', me: 0 });
    } else if (code && (m.t === 's' ? me === 0 : m.t === 'i' && me === 1)) {
      const o = other();
      if (o && !o.destroyed && (m.t === 'i' || o.writableLength < 60000)) o.write(frame(1, Buffer.from(text)));
    }
  }

  sock.on('data', d => {
    buf = Buffer.concat([buf, d]);
    while (buf.length >= 2) {
      const op = buf[0] & 15; let n = buf[1] & 127, p = 2;
      if (!(buf[1] & 128)) return sock.destroy();
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); p = 4; }
      else if (n === 127) return sock.destroy();
      if (buf.length < p + 4 + n) return;
      const mask = buf.subarray(p, p + 4), data = Buffer.from(buf.subarray(p + 4, p + 4 + n));
      for (let i = 0; i < n; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(p + 4 + n);
      if (op === 8) return sock.end(frame(8, Buffer.alloc(0)));
      if (op === 9) sock.write(frame(10, data));
      if (op === 1) onMessage(data.toString());
    }
  });
  sock.on('error', () => {});
  sock.on('close', () => {
    const r = rooms.get(code);
    if (!r || r[me] !== sock) return;
    const o = other(); rooms.delete(code);
    if (o) { send(o, { t: 'left' }); o.end(); }
  });
});

// 연결이 끊기지 않게 주기적으로 신호 보내기
setInterval(() => { for (const r of rooms.values()) for (const s of r) if (s && !s.destroyed) s.write(frame(9, Buffer.alloc(0))); }, 25000);
server.listen(PORT, () => console.log('listening on ' + PORT));

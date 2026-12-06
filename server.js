// Paper Tycoon server - no npm packages needed. Run: node server.js
const http = require('http'), fs = require('fs'), path = require('path');
const PORT = process.env.PORT || 3000;
const DIR = __dirname;
const SNAP_FILE = path.join(DIR, 'snaps.json');
const SNAP_TTL = 24 * 3600 * 1000;

function gameFile() {
  if (process.env.GAME_FILE) return path.join(DIR, process.env.GAME_FILE);
  const f = fs.readdirSync(DIR).filter(n => /^(index|PAPER_TYCOON.*)\.html$/i.test(n));
  f.sort((a, b) => (a.toLowerCase() === 'index.html' ? -1 : b.toLowerCase() === 'index.html' ? 1 : b.localeCompare(a, 'en', { numeric: true })));
  return f.length ? path.join(DIR, f[0]) : null;
}

const rooms = new Map(); // name -> { peers: Map(id -> {res, presence, timer}), snap, t }
let snaps = {};
try { snaps = JSON.parse(fs.readFileSync(SNAP_FILE, 'utf8')); } catch (e) {}
let saveTimer = null;
function saveSnaps() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    const now = Date.now();
    for (const k in snaps) if (now - snaps[k].t > SNAP_TTL) delete snaps[k];
    fs.writeFile(SNAP_FILE, JSON.stringify(snaps), () => {});
  }, 3000);
}

const norm = s => String(s || '').toLowerCase().slice(0, 60);
const room = name => { let r = rooms.get(name); if (!r) { r = { peers: new Map() }; rooms.set(name, r); } return r; };
const sse = (res, ev, data) => { try { res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {} };
const broadcastPeers = r => {
  const list = [...r.peers].map(([id, p]) => ({ id, presence: p.presence || {} }));
  r.peers.forEach(p => p.res && sse(p.res, 'peers', list));
};

function drop(name, id, res) {
  const r = rooms.get(name); if (!r) return;
  const p = r.peers.get(id); if (!p || p.res !== res) return;
  p.res = null;
  // short grace period so an automatic reconnect does not look like leaving
  p.timer = setTimeout(() => {
    const q = r.peers.get(id);
    if (q && !q.res) { r.peers.delete(id); broadcastPeers(r); if (!r.peers.size) rooms.delete(name); }
  }, 4000);
}

function readBody(req, cb) {
  let b = '', n = 0;
  req.on('data', c => { n += c.length; if (n > 2e6) req.destroy(); else b += c; });
  req.on('end', () => { try { cb(JSON.parse(b)); } catch (e) { cb(null); } });
}

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');

  if (req.method === 'GET' && u.pathname === '/events') {
    const name = norm(u.searchParams.get('room')), id = String(u.searchParams.get('id') || '').slice(0, 40);
    if (!name || !id) { res.writeHead(400); return res.end(); }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 1500\n\n');
    const r = room(name), old = r.peers.get(id);
    if (old) { clearTimeout(old.timer); if (old.res && old.res !== res) try { old.res.end(); } catch (e) {} }
    r.peers.set(id, { res, presence: old ? old.presence : {} });
    const hb = setInterval(() => { try { res.write(': hb\n\n'); } catch (e) {} }, 15000);
    req.on('close', () => { clearInterval(hb); drop(name, id, res); });
    return broadcastPeers(r);
  }

  if (req.method === 'POST' && u.pathname === '/msg') {
    return readBody(req, m => {
      if (!m) { res.writeHead(400); return res.end(); }
      const name = norm(m.room), r = rooms.get(name), id = String(m.id || '');
      if (!r || !r.peers.has(id)) { res.writeHead(403); return res.end(); }
      if (m.type === 'presence') {
        r.peers.get(id).presence = m.data && typeof m.data === 'object' ? m.data : {};
        broadcastPeers(r);
      } else if (m.type === 'emit' && m.data && typeof m.data.topic === 'string') {
        const { topic, data } = m.data;
        // only the first-ordered host can legitimately publish state; keep latest snapshot for restore
        if (topic === 'mono' && data && data.s && data.s.phase === 'play') {
          snaps[name] = { s: data.s, t: Date.now() }; saveSnaps();
        }
        r.peers.forEach(p => p.res && sse(p.res, 'msg', { topic, data, from: id }));
      }
      res.writeHead(204); res.end();
    });
  }

  if (req.method === 'GET' && u.pathname === '/snap') {
    const s = snaps[norm(u.searchParams.get('room'))];
    if (!s || Date.now() - s.t > SNAP_TTL) { res.writeHead(404); return res.end(); }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ s: s.s }));
  }

  if (req.method === 'GET' && (u.pathname === '/' || u.pathname === '/index.html')) {
    const f = gameFile();
    if (!f) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('Put PAPER_TYCOON_*.html next to server.js'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return fs.createReadStream(f).pipe(res);
  }

  res.writeHead(404); res.end();
}).listen(PORT, '0.0.0.0', () => console.log('Paper Tycoon on http://localhost:' + PORT + '  (game: ' + path.basename(gameFile() || 'none') + ')'));

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const rooms = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Server Cacing Doyan MBG jalan. Room aktif: ' + rooms.size);
});
const wss = new WebSocketServer({ server });

function roomOf(code) {
  if (!rooms.has(code)) rooms.set(code, { host: null, guests: new Map() });
  return rooms.get(code);
}
function cleanup(code) {
  const r = rooms.get(code);
  if (r && !r.host && r.guests.size === 0) rooms.delete(code);
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  let code = null, role = null, id = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }

    if (!code) {
      if (!msg.wsJoin || !/^([0-9]{4}|PUB[0-9]+)$/.test(msg.wsJoin)) { ws.close(); return; }
      code = msg.wsJoin; role = msg.role === 'host' ? 'host' : (msg.role === 'public' ? 'public' : 'guest'); id = String(msg.id || '');
      const r = roomOf(code);
      if (role === 'host') {
        if (r.host && r.host !== ws && r.host.readyState === 1) {
          ws.send(JSON.stringify({ wsError: 'collision' }));
          ws.close(); code = null; return;
        }
        r.host = ws;
      } else if (role === 'public') {
        r.guests.set(id, ws);
      } else {
        if (!r.host || r.host.readyState !== 1) {
          ws.send(JSON.stringify({ wsError: 'notfound' }));
          ws.close(); code = null; return;
        }
        r.guests.set(id, ws);
      }
      ws.send(JSON.stringify({ wsOk: true, role }));
      return;
    }

    if (msg.wsPing) { ws.send(JSON.stringify({ wsPong: msg.wsPing })); return; }
    const r = rooms.get(code);
    if (!r) return;
    const data = JSON.stringify(msg);
    if (role === 'host') {
      if (msg.wsTo) {
        const g = r.guests.get(String(msg.wsTo));
        if (g && g.readyState === 1) g.send(JSON.stringify(msg.msg));
      } else {
        r.guests.forEach((g) => { if (g.readyState === 1) g.send(data); });
      }
    } else if (role === 'public') {
      if (msg.wsTo) {
        const g = r.guests.get(String(msg.wsTo));
        if (g && g.readyState === 1) g.send(JSON.stringify(msg.msg));
      } else {
        r.guests.forEach((g, gid) => { if (gid !== id && g.readyState === 1) g.send(data); });
      }
    } else {
      if (r.host && r.host.readyState === 1) r.host.send(data);
    }
  });

  ws.on('close', () => {
    if (!code) return;
    const r = rooms.get(code);
    if (!r) return;
    if (role === 'host' && r.host === ws) {
      r.host = null;
      r.guests.forEach((g) => { try { g.send(JSON.stringify({ wsHostGone: true })); } catch (e) {} });
    }
    if ((role === 'guest' || role === 'public') && r.guests.get(id) === ws) r.guests.delete(id);
    cleanup(code);
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) { ws.terminate(); return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);

server.listen(PORT, () => console.log('Server MBG jalan di port ' + PORT));

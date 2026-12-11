'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const MAX_CLIENTS_PER_ROOM = 3;
const EVENT_TTL_MS = 3000;
const MAX_MESSAGE_BYTES = 4096;
const MAX_EVENTS_PER_SECOND = 10;
const ROOM_RE = /^[A-Z0-9]{6,12}$/;
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ service: 'Dizel Vision relay', status: 'ok', protocol: 'websocket', maxClientsPerRoom: MAX_CLIENTS_PER_ROOM }));
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_MESSAGE_BYTES,
  perMessageDeflate: false
});

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function getRoom(code) {
  let room = rooms.get(code);
  if (!room) {
    room = new Set();
    rooms.set(code, room);
  }
  return room;
}
function cleanRoom(code) {
  const room = rooms.get(code);
  if (room && room.size === 0) rooms.delete(code);
}
function validCoord(n) {
  return typeof n === 'number' && Number.isFinite(n) && Math.abs(n) <= 1_000_000;
}
function validDetection(msg) {
  return msg && msg.type === 'detection' &&
    typeof msg.eventId === 'string' && msg.eventId.length <= 80 &&
    typeof msg.objectId === 'string' && msg.objectId.length <= 80 &&
    msg.position && validCoord(msg.position.x) && validCoord(msg.position.y) && validCoord(msg.position.z) &&
    (msg.confidence === undefined || (typeof msg.confidence === 'number' && msg.confidence >= 0 && msg.confidence <= 1));
}

server.on('upgrade', (req, socket, head) => {
  let url;
  try { url = new URL(req.url, 'http://localhost'); } catch { socket.destroy(); return; }
  if (url.pathname !== '/ws') { socket.destroy(); return; }
  const roomCode = (url.searchParams.get('room') || '').toUpperCase();
  const clientName = (url.searchParams.get('name') || 'client').slice(0, 24);
  if (!ROOM_RE.test(roomCode)) { socket.write('HTTP/1.1 400 Bad Request\r\n\r\nInvalid room code'); socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.roomCode = roomCode;
    ws.clientId = crypto.randomUUID();
    ws.clientName = clientName;
    wss.emit('connection', ws);
  });
});

wss.on('connection', (ws) => {
  const room = getRoom(ws.roomCode);
  if (room.size >= MAX_CLIENTS_PER_ROOM) {
    send(ws, { type: 'error', code: 'ROOM_FULL', message: 'Room already has three connected clients.' });
    ws.close(1008, 'Room full');
    return;
  }
  room.add(ws);
  ws.lastRateWindow = Date.now();
  ws.rateCount = 0;
  ws.isAlive = true;
  send(ws, { type: 'welcome', clientId: ws.clientId, room: ws.roomCode, clients: room.size, maxClients: MAX_CLIENTS_PER_ROOM, markerTtlMs: EVENT_TTL_MS });
  for (const peer of room) {
    if (peer !== ws) send(peer, { type: 'peer_joined', clientId: ws.clientId, name: ws.clientName, clients: room.size });
  }

  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    const now = Date.now();
    if (now - ws.lastRateWindow >= 1000) { ws.lastRateWindow = now; ws.rateCount = 0; }
    ws.rateCount += 1;
    if (ws.rateCount > MAX_EVENTS_PER_SECOND) {
      send(ws, { type: 'error', code: 'RATE_LIMIT', message: 'Maximum 10 events per second.' });
      return;
    }

    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { send(ws, { type: 'error', code: 'BAD_JSON' }); return; }
    if (!validDetection(msg)) { send(ws, { type: 'error', code: 'BAD_EVENT', message: 'Expected detection with eventId, objectId and finite 3D position x/y/z.' }); return; }

    const event = {
      type: 'remote_marker',
      eventId: msg.eventId,
      objectId: msg.objectId,
      position: { x: msg.position.x, y: msg.position.y, z: msg.position.z },
      confidence: msg.confidence,
      ttlMs: EVENT_TTL_MS,
      sourceClientId: ws.clientId,
      createdAt: Date.now()
    };
    // Deliberately exclude the detecting client. The receiver must project the
    // shared COLMAP/map-space position into its own camera view locally.
    for (const peer of room) if (peer !== ws) send(peer, event);
    send(ws, { type: 'event_accepted', eventId: msg.eventId, recipients: Math.max(0, room.size - 1) });
  });

  ws.on('close', () => {
    room.delete(ws);
    for (const peer of room) send(peer, { type: 'peer_left', clientId: ws.clientId, clients: room.size });
    cleanRoom(ws.roomCode);
  });
  ws.on('error', () => {});
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Dizel Vision relay listening on ${PORT}`);
});
server.on('close', () => clearInterval(heartbeat));

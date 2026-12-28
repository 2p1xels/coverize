const http = require('http');
const crypto = require('crypto');
const { WebSocket, WebSocketServer } = require('ws');

const port = Number(process.env.PORT || 10000);
const roomLimit = 2;
const rooms = new Map();

function cleanRoom(value) {
  return String(value || 'main').replace(/[^a-z0-9_-]/gi, '').slice(0, 24) || 'main';
}

function send(ws, message) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
}

const httpServer = http.createServer((request, response) => {
  if (request.url === '/health' || request.url === '/') {
    response.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'access-control-allow-origin': '*',
      'cache-control': 'no-store'
    });
    response.end(JSON.stringify({ ok: true, service: 'breachline-online' }));
    return;
  }
  response.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  response.end('Not found');
});

const websocketServer = new WebSocketServer({ noServer: true, maxPayload: 256 * 1024 });

httpServer.on('upgrade', (request, socket, head) => {
  let url;
  try {
    url = new URL(request.url, 'http://localhost');
  } catch {
    socket.destroy();
    return;
  }
  const roomId = cleanRoom(url.searchParams.get('room'));
  websocketServer.handleUpgrade(request, socket, head, ws => {
    ws.roomId = roomId;
    ws.id = crypto.randomUUID();
    ws.presence = {};
    websocketServer.emit('connection', ws, request);
  });
});

websocketServer.on('connection', ws => {
  let room = rooms.get(ws.roomId);
  if (!room) rooms.set(ws.roomId, room = new Set());
  if (room.size >= roomLimit) {
    send(ws, { type: 'error', message: 'This room already has two players.' });
    ws.close(1008, 'Room full');
    return;
  }

  const existing = [...room].map(peer => ({ id: peer.id, presence: peer.presence }));
  room.add(ws);
  send(ws, { type: 'welcome', id: ws.id, peers: existing });
  for (const peer of room) if (peer !== ws) send(peer, { type: 'peer', id: ws.id, presence: ws.presence });

  ws.on('message', raw => {
    let message;
    try { message = JSON.parse(raw.toString()); } catch { return; }
    if (message.type !== 'presence' || !message.presence || typeof message.presence !== 'object') return;
    ws.presence = message.presence;
    if (message.presence.j == null) {
      ws.presence = {};
      for (const peer of room) if (peer !== ws) send(peer, { type: 'leave', id: ws.id });
      return;
    }
    for (const peer of room) send(peer, { type: 'peer', id: ws.id, presence: ws.presence });
  });

  ws.on('close', () => {
    if (!room.has(ws)) return;
    room.delete(ws);
    for (const peer of room) send(peer, { type: 'leave', id: ws.id });
    if (!room.size) rooms.delete(ws.roomId);
  });
});

httpServer.listen(port, '0.0.0.0', () => {
  console.log(`Breachline online server listening on ${port}`);
});

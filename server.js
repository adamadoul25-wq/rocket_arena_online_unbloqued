'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { Server } = require('socket.io');

const PORT = Number(process.env.PORT) || 3000;
const SITE_DIR = __dirname;
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, service: 'rocket-arena-online' }));
    return;
  }

  let pathname;
  try { pathname = decodeURIComponent(url.pathname); }
  catch { res.writeHead(400); res.end('Bad request'); return; }
  if (pathname === '/') pathname = '/index.html';

  // Only serve the two public HTML pages. Server and configuration files stay private.
  if (!['/index.html', '/juego.html'].includes(pathname)) {
    res.writeHead(404); res.end('Not found'); return;
  }
  const filePath = path.join(SITE_DIR, pathname.slice(1));

  fs.readFile(filePath, (error, data) => {
    if (error) { res.writeHead(error.code === 'ENOENT' ? 404 : 500); res.end('Not found'); return; }
    res.writeHead(200, {
      'content-type': MIME[path.extname(filePath).toLowerCase()] || 'application/octet-stream',
      'x-content-type-options': 'nosniff',
      'cache-control': 'no-cache',
    });
    res.end(data);
  });
});

const io = new Server(server, {
  serveClient: true,
  transports: ['websocket', 'polling'],
  cors: { origin: true, methods: ['GET', 'POST'] },
  pingInterval: 25000,
  pingTimeout: 20000,
});

const rooms = new Map();
const queue = [];
const clamp = (n, min, max, fallback = 0) => Number.isFinite(Number(n)) ? Math.max(min, Math.min(max, Number(n))) : fallback;

function removeFromQueue(id) {
  for (let i = queue.length - 1; i >= 0; i--) if (queue[i] === id) queue.splice(i, 1);
}

function leaveRoom(socket, tellPeer = true) {
  const roomId = socket.data.roomId;
  if (!roomId) return;
  const room = rooms.get(roomId);
  socket.data.roomId = null;
  socket.data.team = null;
  socket.data.host = false;
  if (!room) return;
  const otherId = room.players.find(id => id !== socket.id);
  if (tellPeer && otherId) io.to(otherId).emit('opponent_left');
  rooms.delete(roomId);
  if (otherId) {
    const other = io.sockets.sockets.get(otherId);
    if (other) {
      other.data.roomId = null;
      other.data.team = null;
      other.data.host = false;
    }
  }
}

function validRoomSocket(socket, roomId) {
  return typeof roomId === 'string' && socket.data.roomId === roomId && rooms.has(roomId);
}

io.on('connection', (socket) => {
  socket.emit('queue_status', { message: 'Conectado. Busca una partida 1 contra 1.' });

  socket.on('find_match', () => {
    if (socket.data.roomId) return;
    removeFromQueue(socket.id);

    let opponentId = null;
    while (queue.length && !opponentId) {
      const candidateId = queue.shift();
      const candidate = io.sockets.sockets.get(candidateId);
      if (candidate && candidate.connected && !candidate.data.roomId) opponentId = candidateId;
    }

    if (!opponentId) {
      queue.push(socket.id);
      socket.emit('queue_status', { message: 'Buscando rival... deja esta página abierta.' });
      return;
    }

    const roomId = Math.random().toString(36).slice(2, 8).toUpperCase();
    const room = { id: roomId, players: [opponentId, socket.id], ready: new Set(), hostId: opponentId };
    rooms.set(roomId, room);

    const host = io.sockets.sockets.get(opponentId);
    host.data.roomId = roomId; host.data.team = 'blue'; host.data.host = true;
    socket.data.roomId = roomId; socket.data.team = 'orange'; socket.data.host = false;

    host.emit('match_found', { roomId, team: 'blue', host: true });
    socket.emit('match_found', { roomId, team: 'orange', host: false });
  });

  socket.on('match_ready', (data = {}) => {
    const roomId = data.roomId;
    if (!validRoomSocket(socket, roomId)) return;
    const room = rooms.get(roomId);
    room.ready.add(socket.id);
    if (room.ready.size === 2) {
      for (const id of room.players) {
        const player = io.sockets.sockets.get(id);
        if (player) player.emit('match_start', { roomId, team: player.data.team, host: player.data.host });
      }
    }
  });

  socket.on('player_state', (data = {}) => {
    if (!validRoomSocket(socket, data.roomId)) return;
    const room = rooms.get(data.roomId);
    const otherId = room.players.find(id => id !== socket.id);
    const s = data.state || {};
    const state = {
      x: clamp(s.x, -41, 41), y: clamp(s.y, 0, 15), z: clamp(s.z, -56, 56),
      yaw: clamp(s.yaw, -1000, 1000), pitch: clamp(s.pitch, -1.5, 1.5), roll: clamp(s.roll, -1.5, 1.5),
      vx: clamp(s.vx, -40, 40), vy: clamp(s.vy, -30, 30), vz: clamp(s.vz, -40, 40),
      boost: clamp(s.boost, 0, 100),
    };
    if (otherId) io.to(otherId).emit('player_state', { state });
  });

  socket.on('finish_match', (data = {}) => {
    if (!validRoomSocket(socket, data.roomId) || !socket.data.host) return;
    const room = rooms.get(data.roomId);
    rooms.delete(data.roomId);
    for (const id of room.players) {
      const player = io.sockets.sockets.get(id);
      if (player) { player.data.roomId = null; player.data.team = null; player.data.host = false; }
    }
    const otherId = room.players.find(id => id !== socket.id);
    if (otherId) io.to(otherId).emit('match_finished');
  });

  socket.on('world_state', (data = {}) => {
    if (!validRoomSocket(socket, data.roomId) || !socket.data.host) return;
    const room = rooms.get(data.roomId);
    const otherId = room.players.find(id => id !== socket.id);
    const ball = data.ball || {};
    const v = ball.v || {};
    const state = {
      blueScore: Math.round(clamp(data.blueScore, 0, 99)),
      orangeScore: Math.round(clamp(data.orangeScore, 0, 99)),
      timeLeft: clamp(data.timeLeft, 0, 180),
      ended: !!data.ended,
      reset: !!data.reset,
      ball: {
        x: clamp(ball.x, -45, 45), y: clamp(ball.y, 0, 18), z: clamp(ball.z, -62, 62),
        v: { x: clamp(v.x, -40, 40), y: clamp(v.y, -40, 40), z: clamp(v.z, -40, 40) },
      },
    };
    if (otherId) io.to(otherId).emit('world_state', state);
  });

  socket.on('disconnect', () => {
    removeFromQueue(socket.id);
    leaveRoom(socket, true);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Rocket Arena Online running on port ${PORT}`);
});

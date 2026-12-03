import express from 'express';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomInt } from 'node:crypto';
import { Server } from 'socket.io';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const PORT = Number(process.env.PORT) || 3000;
const app = express();
const httpServer = http.createServer(app);

app.disable('x-powered-by');
app.get('/health', (_req, res) => res.json({ ok: true, service: 'NUR STRIKE rooms' }));
app.use(express.static(path.join(__dirname, 'public'), { extensions: ['html'] }));
app.get('/', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'nur_strike.html')));

const io = new Server(httpServer, {
  cors: { origin: true, methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 32 * 1024,
});

// One process stores active rooms in memory. Render is configured as a single instance.
const rooms = new Map();
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const ALLOWED_MODES = new Set(['bomb', 'tdm', 'dm']);

function makeCode() {
  for (let tries = 0; tries < 100; tries++) {
    let code = 'NUR';
    for (let i = 0; i < 6; i++) code += CODE_ALPHABET[randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(code)) return code;
  }
  throw new Error('Could not reserve a unique room code');
}

function cleanConfig(raw = {}) {
  const cfg = raw && typeof raw === 'object' ? raw : {};
  const mode = ALLOWED_MODES.has(cfg.mode) ? cfg.mode : 'bomb';
  const map = ['0', '1', '2', '3'].includes(String(cfg.map)) ? String(cfg.map) : '0';
  const day = cfg.day === 'night' ? 'night' : 'day';
  const wx = ['clear', 'rain', 'snow', 'storm'].includes(cfg.wx) ? cfg.wx : 'clear';
  return { mode, map, day, wx };
}

function finiteNumber(value, fallback = 0, min = -300, max = 300) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
}

function cleanPlayerState(raw) {
  const p = raw && typeof raw === 'object' ? raw : {};
  return {
    x: finiteNumber(p.x), y: finiteNumber(p.y, 0, -10, 30), z: finiteNumber(p.z),
    yaw: finiteNumber(p.yaw, 0, -100, 100), pitch: finiteNumber(p.pitch, 0, -10, 10),
    anim: finiteNumber(p.anim, 0, -100000, 100000), moving: finiteNumber(p.moving, 0, 0, 1),
    flashT: finiteNumber(p.flashT, 0, 0, 20), crouch: !!p.crouch,
  };
}

function getSocketRoom(socket) {
  const code = socket.data.roomCode;
  if (!code) return null;
  const room = rooms.get(code);
  if (!room || (room.hostId !== socket.id && room.guestId !== socket.id)) return null;
  return room;
}

function leaveCurrentRoom(socket, reason = 'left') {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  socket.data.roomCode = null;
  socket.data.role = null;
  socket.leave(code);
  if (!room) return;

  if (room.hostId === socket.id) {
    if (room.guestId) io.to(room.guestId).emit('room:closed', { reason });
    rooms.delete(code);
    return;
  }

  if (room.guestId === socket.id) {
    room.guestId = null;
    room.started = false;
    io.to(room.hostId).emit('room:peer-left', { reason });
  }
}

io.on('connection', (socket) => {
  socket.data.roomCode = null;
  socket.data.role = null;
  socket.data.lastStateAt = 0;
  socket.data.failedJoins = 0;

  socket.on('room:create', (rawConfig, ack) => {
    if (socket.data.roomCode) leaveCurrentRoom(socket, 'replaced');
    let code;
    try { code = makeCode(); }
    catch { if (typeof ack === 'function') ack({ ok: false, error: 'Не удалось создать код. Попробуй ещё раз.' }); return; }

    const room = {
      code,
      hostId: socket.id,
      guestId: null,
      config: cleanConfig(rawConfig),
      started: false,
    };
    rooms.set(code, room);
    socket.data.roomCode = code;
    socket.data.role = 'host';
    socket.join(code);
    if (typeof ack === 'function') ack({ ok: true, code, role: 'host', config: room.config });
  });

  socket.on('room:join', (payload, ack) => {
    const code = String(payload?.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
    const fail = (error) => { socket.data.failedJoins++; if (typeof ack === 'function') ack({ ok: false, error }); };
    if (socket.data.failedJoins > 12) return fail('Слишком много попыток. Перезагрузи игру и попробуй позже.');
    const room = rooms.get(code);
    if (!room) return fail('Комната не найдена. Проверь код и адрес сервера.');
    if (room.hostId === socket.id) return fail('Нельзя присоединиться к собственной комнате с этого же подключения.');
    if (room.guestId && room.guestId !== socket.id) return fail('В этой комнате уже есть второй игрок.');
    if (socket.data.roomCode && socket.data.roomCode !== code) leaveCurrentRoom(socket, 'joined-another-room');

    room.guestId = socket.id;
    room.started = true;
    socket.data.roomCode = code;
    socket.data.role = 'guest';
    socket.join(code);
    if (typeof ack === 'function') ack({ ok: true, code, config: room.config });
    io.to(room.hostId).emit('room:player-joined', { code });
    io.to(room.hostId).emit('game:start', { code, role: 'host', team: 0, config: room.config });
    io.to(room.guestId).emit('game:start', { code, role: 'guest', team: 1, config: room.config });
  });

  socket.on('player:state', (payload) => {
    const room = getSocketRoom(socket);
    if (!room || !room.started || !room.guestId) return;
    const now = Date.now();
    if (now - socket.data.lastStateAt < 35) return;
    socket.data.lastStateAt = now;
    socket.to(room.code).emit('opponent:state', { p: cleanPlayerState(payload?.p) });
  });



  socket.on('room:leave', () => leaveCurrentRoom(socket));
  socket.on('disconnect', (reason) => leaveCurrentRoom(socket, reason));
});

httpServer.listen(PORT, '0.0.0.0', () => {
  console.log(`NUR STRIKE online server listening on ${PORT}`);
});

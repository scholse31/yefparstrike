'use strict';

const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = Math.min(10, Math.max(2, Number(process.env.MAX_PLAYERS || 10)));
const MAX_MESSAGE_BYTES = 64 * 1024;
const MAX_MESSAGES_PER_SECOND = 45;
const ROOM_TTL_MS = 30 * 60 * 1000;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '')
  .split(',').map((x) => x.trim()).filter(Boolean);

const rooms = new Map();
const clientMeta = new WeakMap();
const adminEvents = [];
const httpServer = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/health')) {
    const body = JSON.stringify({
      service: 'yefparstrike-room-server',
      status: 'ok',
      websocket: 'available',
      rooms: rooms.size,
      uptimeSeconds: Math.floor(process.uptime()),
      timestamp: new Date().toISOString(),
    });
    res.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'access-control-allow-origin': '*',
    });
    res.end(body);
    return;
  }
  res.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ error: 'not_found' }));
});

const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MESSAGE_BYTES, perMessageDeflate: false });

httpServer.on('upgrade', (req, socket, head) => {
  const origin = req.headers.origin;
  if (ALLOWED_ORIGINS.length && origin && !ALLOWED_ORIGINS.includes(origin)) {
    socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

function send(ws, message) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
}

function sendError(ws, message) {
  send(ws, { type: 'error', message });
}

function cleanName(value) {
  return String(value || '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 14);
}

function cleanRoomCode(value) {
  return String(value || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
}

function safeEqual(a, b) {
  const left = Buffer.from(String(a));
  const right = Buffer.from(String(b));
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

function playerCount(room, team) {
  let count = 0;
  for (const p of room.players.values()) if (p.team === team) count++;
  return count;
}

function roomSnapshot(room) {
  return {
    type: 'room_state',
    code: room.code,
    host: room.host,
    maxPlayers: room.maxPlayers,
    game: room.game,
    phase: room.phase,
    teamSizes: [...room.teamSizes],
    players: [...room.players.values()].map(({ id, name, team }) => ({ id, name, team })),
  };
}

function broadcastRoom(room) {
  const state = roomSnapshot(room);
  for (const player of room.players.values()) send(player.ws, state);
}

function makeRoomCode() {
  const alphabet = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = '';
    for (let i = 0; i < 6; i++) code += alphabet[crypto.randomInt(alphabet.length)];
    if (!rooms.has(code)) return code;
  }
  throw new Error('Could not allocate a unique room code');
}

function addPlayer(room, ws, name) {
  const id = crypto.randomUUID();
  const team = playerCount(room, 0) <= playerCount(room, 1) ? 0 : 1;
  const player = { id, name, team, ws, joinedAt: Date.now() };
  room.players.set(id, player);
  clientMeta.set(ws, { id, roomCode: room.code, adminToken: null, rateSecond: 0, rateCount: 0, lastHeartbeat: Date.now() });
  send(ws, { type: 'joined', id });
  broadcastRoom(room);
  return player;
}

function getClientRoom(ws) {
  const meta = clientMeta.get(ws);
  if (!meta || !meta.roomCode) return { meta, room: null, player: null };
  const room = rooms.get(meta.roomCode);
  return { meta, room, player: room && room.players.get(meta.id) };
}

function leaveRoom(ws, tellClient = true) {
  const { meta, room, player } = getClientRoom(ws);
  if (!meta || !room || !player) return;
  room.players.delete(player.id);
  meta.roomCode = null;
  meta.adminToken = null;
  if (tellClient) send(ws, { type: 'left' });
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.host === player.id) room.host = room.players.keys().next().value;
  if (room.phase === 'playing' && room.players.size < 2) room.phase = 'lobby';
  broadcastRoom(room);
}

function broadcastRelay(room, from, data, to) {
  if (to !== undefined && to !== null) {
    const target = room.players.get(String(to));
    if (target && target.id !== from) send(target.ws, { type: 'relay', from, data });
    return;
  }
  for (const player of room.players.values()) {
    if (player.id !== from) send(player.ws, { type: 'relay', from, data });
  }
}

function recordAdmin(room, actor, action) {
  const entry = { time: new Date().toISOString(), room: room.code, actor, action };
  adminEvents.push(entry);
  if (adminEvents.length > 200) adminEvents.shift();
  for (const p of room.players.values()) {
    const meta = clientMeta.get(p.ws);
    if (meta && meta.adminToken) send(p.ws, { type: 'admin_audit', entries: adminEvents.filter((e) => e.room === room.code).slice(-50) });
  }
}

function handleAdmin(ws, msg) {
  const { meta, room, player } = getClientRoom(ws);
  if (!meta || !room || !player) return sendError(ws, 'Yönetici işlemi için önce odaya katıl.');

  if (msg.action === 'admin_auth') {
    const username = String(msg.username || '');
    const password = String(msg.password || '');
    const expectedUser = process.env.ADMIN_USERNAME;
    const expectedPass = process.env.ADMIN_PASSWORD;
    if (meta.authLockedUntil && meta.authLockedUntil > Date.now()) {
      return send(ws, { type: 'admin_auth_result', ok: false, message: 'Çok sayıda başarısız deneme. Birkaç dakika bekle.' });
    }
    if (!expectedUser || !expectedPass) {
      return send(ws, { type: 'admin_auth_result', ok: false, message: 'Sunucuda yönetici bilgileri ayarlanmamış.' });
    }
    if (!safeEqual(username, expectedUser) || !safeEqual(password, expectedPass)) {
      meta.authFails = (meta.authFails || 0) + 1;
      if (meta.authFails >= 5) meta.authLockedUntil = Date.now() + 5 * 60 * 1000;
      return send(ws, { type: 'admin_auth_result', ok: false, message: 'Kullanıcı adı veya şifre hatalı.' });
    }
    meta.authFails = 0;
    meta.authLockedUntil = 0;
    meta.adminToken = crypto.randomBytes(32).toString('hex');
    recordAdmin(room, player.name, 'Yönetici paneline giriş yaptı');
    return send(ws, { type: 'admin_auth_result', ok: true, token: meta.adminToken,
      entries: adminEvents.filter((e) => e.room === room.code).slice(-50) });
  }

  if (!meta.adminToken || msg.token !== meta.adminToken) {
    return sendError(ws, 'Yönetici yetkisi doğrulanamadı.');
  }
  const op = String(msg.op || '');
  if (op === 'audit') {
    return send(ws, { type: 'admin_audit', entries: adminEvents.filter((e) => e.room === room.code).slice(-50) });
  }
  if (op === 'kick') {
    const target = room.players.get(String(msg.target || ''));
    if (!target || target.id === player.id) return sendError(ws, 'Atılacak oyuncu odada bulunamadı.');
    recordAdmin(room, player.name, 'Oyuncuyu odadan attı: ' + target.name);
    send(target.ws, { type: 'error', message: 'Yönetici tarafından odadan çıkarıldın.' });
    leaveRoom(target.ws, true);
    return send(ws, { type: 'admin_result', ok: true, op, target: target.id });
  }
  if (op === 'return_lobby') {
    if (room.host !== player.id) return sendError(ws, 'Lobiye dönme yetkisi yalnızca oda sahibinde.');
    room.phase = 'lobby';
    recordAdmin(room, player.name, 'Maçı bitirip lobiye döndü');
    broadcastRoom(room);
    return send(ws, { type: 'admin_result', ok: true, op });
  }
  if (op === 'map_select') {
    recordAdmin(room, player.name, 'Harita seçimine döndü');
    broadcastRelay(room, player.id, { k: 'admMapSelect' });
    return send(ws, { type: 'admin_result', ok: true, op });
  }
  if (op === 'feature') {
    const feature = String(msg.feature || '').slice(0, 40);
    const enabled = Boolean(msg.enabled);
    recordAdmin(room, player.name, feature + (enabled ? ' açtı' : ' kapattı'));
    return send(ws, { type: 'admin_result', ok: true, op, feature, enabled });
  }
  return sendError(ws, 'Bilinmeyen yönetici işlemi.');
}

function handleMessage(ws, msg) {
  if (!msg || typeof msg !== 'object' || Array.isArray(msg)) return;
  const { meta, room, player } = getClientRoom(ws);
  if (meta) {
    const second = Math.floor(Date.now() / 1000);
    if (meta.rateSecond !== second) { meta.rateSecond = second; meta.rateCount = 0; }
    if (++meta.rateCount > MAX_MESSAGES_PER_SECOND) return sendError(ws, 'Çok sık mesaj gönderiliyor.');
  }

  switch (msg.action) {
    case 'ping':
      return send(ws, { type: 'pong', id: msg.id, clientTime: msg.clientTime, serverTime: Date.now() });
    case 'create': {
      if (meta && meta.roomCode) return sendError(ws, 'Önce mevcut odadan çık.');
      const name = cleanName(msg.name);
      if (!name) return sendError(ws, 'Oyuncu adını yaz.');
      const code = makeRoomCode();
      const room = {
        code, host: null, maxPlayers: MAX_PLAYERS, game: null, phase: 'lobby',
        teamSizes: [1, 1], players: new Map(), createdAt: Date.now(), lastActivity: Date.now(),
      };
      rooms.set(code, room);
      const player = addPlayer(room, ws, name);
      room.host = player.id;
      broadcastRoom(room);
      return;
    }
    case 'join': {
      if (meta && meta.roomCode) return sendError(ws, 'Önce mevcut odadan çık.');
      const code = cleanRoomCode(msg.code);
      const room = rooms.get(code);
      if (!room) return sendError(ws, 'Oda bulunamadı.');
      if (room.players.size >= room.maxPlayers) return sendError(ws, 'Oda dolu.');
      const name = cleanName(msg.name);
      if (!name) return sendError(ws, 'Oyuncu adını yaz.');
      if (room.phase === 'playing') return sendError(ws, 'Oyun başladı; yeni oyuncu için lobiye dönülmesini bekle.');
      room.lastActivity = Date.now();
      addPlayer(room, ws, name);
      return;
    }
    case 'leave':
      return leaveRoom(ws, true);
    case 'heartbeat':
      if (meta) meta.lastHeartbeat = Date.now();
      return;
    case 'admin_auth':
    case 'admin_action':
      return handleAdmin(ws, msg);
  }

  if (!room || !player) return sendError(ws, 'Önce bir odaya katıl.');
  room.lastActivity = Date.now();

  switch (msg.action) {
    case 'switch_team': {
      const next = player.team === 0 ? 1 : 0;
      if (playerCount(room, next) >= room.teamSizes[next]) return sendError(ws, 'Diğer takımda boş yer yok.');
      player.team = next;
      return broadcastRoom(room);
    }
    case 'set_team_size': {
      if (room.host !== player.id) return sendError(ws, 'Takım boyutunu yalnızca oda sahibi değiştirebilir.');
      const team = Number(msg.team), delta = Math.sign(Number(msg.delta));
      if ((team !== 0 && team !== 1) || !delta) return;
      room.teamSizes[team] = Math.min(5, Math.max(1, room.teamSizes[team] + delta));
      return broadcastRoom(room);
    }
    case 'select_game':
      if (room.host !== player.id) return sendError(ws, 'Oyunu yalnızca oda sahibi seçebilir.');
      room.game = String(msg.game || '') === 'fps' ? 'fps' : null;
      return broadcastRoom(room);
    case 'start_game':
      if (room.host !== player.id) return sendError(ws, 'Oyunu yalnızca oda sahibi başlatabilir.');
      if (!room.game) return sendError(ws, 'Önce bir oyun seç.');
      if (room.players.size < 2) return sendError(ws, 'Oyunu başlatmak için en az iki oyuncu gerekli.');
      room.phase = 'playing';
      return broadcastRoom(room);
    case 'return_lobby':
      if (room.host !== player.id) return sendError(ws, 'Lobiye yalnızca oda sahibi dönebilir.');
      room.phase = 'lobby';
      return broadcastRoom(room);
    case 'relay': {
      if (!msg.data || typeof msg.data !== 'object') return;
      const to = msg.to === undefined ? undefined : String(msg.to);
      if (to && !room.players.has(to)) return;
      return broadcastRelay(room, player.id, msg.data, to);
    }
    case 'signal': {
      const target = room.players.get(String(msg.to || ''));
      if (!target || !msg.signal || typeof msg.signal !== 'object') return;
      return send(target.ws, { type: 'signal', from: player.id, signal: msg.signal });
    }
    case 'chat': {
      const text = String(msg.text || '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 300);
      if (!text) return;
      for (const p of room.players.values()) send(p.ws, { type: 'chat', from: player.name, text, team: player.team });
      return;
    }
    case 'fps_new_round':
      if (room.host !== player.id) return;
      for (const p of room.players.values()) send(p.ws, { type: 'countdown', round: Number(msg.round) || 0 });
      return;
    default:
      return sendError(ws, 'Bilinmeyen sunucu komutu.');
  }
}

wss.on('connection', (ws) => {
  clientMeta.set(ws, { id: null, roomCode: null, adminToken: null, rateSecond: 0, rateCount: 0, lastHeartbeat: Date.now() });
  ws.on('message', (buffer, isBinary) => {
    if (isBinary) return sendError(ws, 'Yalnızca metin mesajları desteklenir.');
    let msg;
    try { msg = JSON.parse(buffer.toString('utf8')); }
    catch { return sendError(ws, 'Mesaj biçimi geçersiz.'); }
    try { handleMessage(ws, msg); }
    catch (err) {
      console.error('message handler failed:', err);
      sendError(ws, 'Sunucu isteği işleyemedi.');
    }
  });
  ws.on('close', () => leaveRoom(ws, false));
  ws.on('error', (err) => console.warn('websocket error:', err.message));
});

const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    if (ws.readyState === WebSocket.OPEN) ws.ping();
  }
}, 25000);
wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
});

const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (!room.players.size || (now - room.lastActivity > ROOM_TTL_MS && room.phase !== 'playing')) rooms.delete(code);
  }
}, 60000);

httpServer.listen(PORT, '0.0.0.0', () => {
  console.log(`YefparStrike room server listening on ${PORT}`);
});

function shutdown(signal) {
  console.log(`${signal}: closing server`);
  clearInterval(heartbeatTimer);
  clearInterval(cleanupTimer);
  for (const ws of wss.clients) ws.close(1001, 'Server restarting');
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 8000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

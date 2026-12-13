/**
 * Puente TikTok LIVE -> Roblox
 *
 * Roblox no puede recibir peticiones entrantes, así que el flujo es:
 *   1. Roblox:  POST /link   { serverId, tiktokUser }   -> la API se conecta al live
 *   2. Roblox:  GET  /events?serverId=xxxxx  (cada ~2s) -> recibe los regalos pendientes
 *   3. Roblox:  POST /unlink { serverId }               -> se desvincula
 *
 * Variables de entorno:
 *   API_KEY       (obligatoria) clave compartida con el script de Roblox
 *   SIGN_API_KEY  (opcional)    clave de firma para tiktok-live-connector, si TikTok la pide
 *   ALLOW_TEST    (opcional)    "false" para desactivar el modo prueba (!link test / !testgift)
 *   DEBUG         (opcional)    "true" para imprimir el objeto crudo de cada regalo
 */

const express = require('express');
const { TikTokLiveConnection, WebcastEvent } = require('tiktok-live-connector');

const PORT = process.env.PORT || 3000;
const API_KEY = process.env.API_KEY;
const SIGN_API_KEY = process.env.SIGN_API_KEY || undefined;
const ALLOW_TEST = process.env.ALLOW_TEST !== 'false';
const DEBUG = process.env.DEBUG === 'true';

const IDLE_TIMEOUT_MS = 60_000; // si un server de Roblox no consulta en 60s, se desvincula solo
const MAX_QUEUE = 50;           // máximo de eventos pendientes por server

if (!API_KEY) {
  console.error('Falta la variable de entorno API_KEY');
  process.exit(1);
}

const SERVER_ID_RE = /^[A-Za-z0-9_-]{1,20}$/;
const TIKTOK_USER_RE = /^[a-z0-9_.]{1,24}$/;

// ---------------------------------------------------------------- estado
const links = new Map();  // serverId   -> { tiktokUser, lastSeen }
const rooms = new Map();  // tiktokUser -> { connection, servers:Set, ready:Promise }
const queues = new Map(); // serverId   -> eventos pendientes

function push(serverId, event) {
  const q = queues.get(serverId) ?? [];
  q.push(event);
  if (q.length > MAX_QUEUE) q.shift();
  queues.set(serverId, q);
}

// ---------------------------------------------------------------- TikTok
// Respaldo por si TikTok no manda el nombre. Agrega los giftId que veas en los logs (DEBUG=true).
const KNOWN_GIFTS = {
  5655: 'Rose',
};

function resolveGiftName(d) {
  const ext = d.extendedGiftInfo;
  const describe = (d.giftDetails?.describe || d.describe || '').replace(/^Sent\s+/i, '').trim();
  return (
    ext?.name ||
    ext?.giftName ||
    d.giftDetails?.giftName ||
    d.giftName ||
    describe ||
    KNOWN_GIFTS[d.giftId] ||
    `Gift #${d.giftId ?? '?'}`
  );
}

function onGift(user, d) {
  if (DEBUG) console.log(`[${user}] gift raw:`, JSON.stringify(d));
  const room = rooms.get(user);
  if (!room) return;

  const ext = d.extendedGiftInfo; // viene de la lista de regalos del live (enableExtendedGiftInfo)

  // Regalos con racha (giftType 1) llegan muchas veces; solo contamos el final de la racha.
  const giftType = ext?.type ?? d.giftDetails?.giftType ?? d.giftType;
  if (giftType === 1 && !d.repeatEnd) return;

  const count = d.repeatCount ?? 1;
  const event = {
    type: 'gift',
    nickname: d.user?.nickname ?? d.nickname ?? '',
    uniqueId: d.user?.uniqueId ?? d.uniqueId ?? '',
    giftName: resolveGiftName(d),
    count,
    diamonds:
      (ext?.diamond_count ?? ext?.diamondCount ?? d.giftDetails?.diamondCount ?? d.diamondCount ?? 0) * count,
  };
  for (const serverId of room.servers) push(serverId, event);
}

function getRoom(user) {
  let room = rooms.get(user);
  if (room) return room;

  // Modo prueba: sala falsa, sin conexión a TikTok
  if (ALLOW_TEST && user === 'test') {
    room = { connection: null, servers: new Set(), ready: Promise.resolve() };
    rooms.set(user, room);
    return room;
  }

  const connection = new TikTokLiveConnection(user, {
    enableExtendedGiftInfo: true, // carga la lista de regalos para saber el nombre de cada uno
    ...(SIGN_API_KEY ? { signApiKey: SIGN_API_KEY } : {}),
  });
  room = { connection, servers: new Set(), ready: null };
  rooms.set(user, room);

  connection.on(WebcastEvent.GIFT, (data) => onGift(user, data));
  connection.on('streamEnd', () => endRoom(user, 'ended'));
  connection.on('disconnected', () => endRoom(user, 'disconnected'));
  connection.on('error', (err) => console.error(`[${user}] error:`, err?.message ?? err));

  room.ready = connection.connect();
  room.ready.catch(() => {}); // el error real se maneja en /link
  return room;
}

// Cierra la sala. Si se pasa `type`, avisa a los servers vinculados antes de soltarlos.
function endRoom(user, type) {
  const room = rooms.get(user);
  if (!room) return;
  rooms.delete(user);
  for (const serverId of room.servers) {
    if (type) push(serverId, { type, tiktokUser: user });
    links.delete(serverId);
  }
  room.servers.clear();
  try { room.connection?.disconnect(); } catch { /* ya estaba cerrada */ }
}

function unlinkServer(serverId) {
  const link = links.get(serverId);
  links.delete(serverId);
  if (!link) return false;
  const room = rooms.get(link.tiktokUser);
  if (room) {
    room.servers.delete(serverId);
    if (room.servers.size === 0) endRoom(link.tiktokUser); // nadie más escucha: cerrar conexión
  }
  return true;
}

// ---------------------------------------------------------------- HTTP
const app = express();
app.use(express.json({ limit: '10kb' }));

// Sin auth: para health check / mantener despierto el servicio
app.get('/health', (_req, res) => res.json({ ok: true, links: links.size, rooms: rooms.size }));

app.use((req, res, next) => {
  if (req.get('x-api-key') !== API_KEY) {
    return res.status(401).json({ ok: false, error: 'API key inválida.' });
  }
  next();
});

app.post('/link', async (req, res) => {
  const serverId = String(req.body?.serverId ?? '');
  const tiktokUser = String(req.body?.tiktokUser ?? '').replace(/^@/, '').toLowerCase();

  if (!SERVER_ID_RE.test(serverId)) {
    return res.status(400).json({ ok: false, error: 'serverId inválido.' });
  }
  if (!TIKTOK_USER_RE.test(tiktokUser)) {
    return res.status(400).json({ ok: false, error: 'Usuario de TikTok inválido.' });
  }

  unlinkServer(serverId); // si ya tenía otra cuenta, se reemplaza

  const room = getRoom(tiktokUser);
  room.servers.add(serverId);
  links.set(serverId, { tiktokUser, lastSeen: Date.now() });

  try {
    await room.ready;
  } catch (err) {
    unlinkServer(serverId);
    console.error(`[${tiktokUser}] no se pudo conectar:`, err?.message ?? err);
    return res.status(502).json({
      ok: false,
      error: `No pude conectar con @${tiktokUser}. ¿Está en live?`,
    });
  }

  console.log(`[link] ${serverId} -> @${tiktokUser}`);
  res.json({ ok: true, tiktokUser });
});

app.post('/unlink', (req, res) => {
  const serverId = String(req.body?.serverId ?? '');
  if (!SERVER_ID_RE.test(serverId)) {
    return res.status(400).json({ ok: false, error: 'serverId inválido.' });
  }
  const was = unlinkServer(serverId);
  queues.delete(serverId);
  console.log(`[unlink] ${serverId}`);
  res.json({ ok: true, wasLinked: was });
});

app.get('/events', (req, res) => {
  const serverId = String(req.query.serverId ?? '');
  if (!SERVER_ID_RE.test(serverId)) {
    return res.status(400).json({ ok: false, error: 'serverId inválido.' });
  }
  const link = links.get(serverId);
  if (link) link.lastSeen = Date.now();

  const events = queues.get(serverId) ?? [];
  queues.delete(serverId);
  res.json({ ok: true, linked: !!link, tiktokUser: link?.tiktokUser ?? null, events });
});

// Regalo falso para probar sin live (funciona con cualquier server ya vinculado)
app.post('/test', (req, res) => {
  if (!ALLOW_TEST) return res.status(403).json({ ok: false, error: 'Modo prueba desactivado.' });
  const serverId = String(req.body?.serverId ?? '');
  if (!links.has(serverId)) {
    return res.status(404).json({ ok: false, error: 'Ese server no está vinculado.' });
  }
  push(serverId, {
    type: 'gift',
    nickname: String(req.body?.nickname ?? 'TestUser').slice(0, 30),
    uniqueId: 'testuser',
    giftName: String(req.body?.giftName ?? 'Rose').slice(0, 30),
    count: Math.min(Math.max(parseInt(req.body?.count, 10) || 1, 1), 999),
    diamonds: 1,
  });
  res.json({ ok: true });
});

// Limpieza: servers de Roblox que cerraron sin hacer !unlink
setInterval(() => {
  const now = Date.now();
  for (const [serverId, link] of links) {
    if (now - link.lastSeen > IDLE_TIMEOUT_MS) {
      console.log(`[idle] ${serverId} sin consultar, desvinculando`);
      unlinkServer(serverId);
      queues.delete(serverId);
    }
  }
}, 15_000).unref();

app.listen(PORT, () => console.log(`API escuchando en :${PORT}`));

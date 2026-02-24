import { createServer } from 'node:http';
import { parse as parseUrl } from 'node:url';
import { WebSocketServer, type WebSocket } from 'ws';
import { RoomManager } from './Room.js';

const PORT = Number(process.env.PORT) || 3001;
const MAX_ROOM_SIZE = 4;
const HEARTBEAT_INTERVAL_MS = 15_000;
const STALE_TIMEOUT_MS = 45_000;

const rooms = new RoomManager();

const httpServer = createServer((_req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ status: 'ok', rooms: rooms.roomCount }));
});

const wss = new WebSocketServer({ server: httpServer });

interface ClientMeta {
  roomId: string;
  playerId: string;
}

const clientMeta = new WeakMap<WebSocket, ClientMeta>();

function serverMessage(type: string, payload: Record<string, unknown>): string {
  return JSON.stringify({ _server: true, type, ...payload });
}

wss.on('connection', (ws: WebSocket, req) => {
  const url = parseUrl(req.url ?? '', true);
  const roomId = ((url.query.room as string) ?? '').trim().toUpperCase();
  const playerId = ((url.query.player as string) ?? '').trim();

  if (!roomId || !playerId) {
    ws.close(4400, 'Missing room or player query param');
    return;
  }

  const room = rooms.getOrCreate(roomId);

  if (room.hasMember(playerId)) {
    ws.close(4409, 'Player ID already in room');
    return;
  }

  if (room.size >= MAX_ROOM_SIZE) {
    ws.close(4403, 'Room is full');
    return;
  }

  room.addMember(playerId, ws);
  clientMeta.set(ws, { roomId, playerId });

  console.log(`[+] ${playerId} joined room ${roomId} (${room.size} members, host=${room.hostId})`);

  ws.send(serverMessage('room-info', {
    hostId: room.hostId,
    members: room.getMemberIds(),
    you: playerId,
  }));

  room.broadcast(
    serverMessage('player-joined', { playerId }),
    playerId,
  );

  ws.on('message', (raw) => {
    const meta = clientMeta.get(ws);
    if (!meta) return;

    room.updatePing(meta.playerId);

    const data = typeof raw === 'string' ? raw : raw.toString('utf-8');

    if (data === 'ping') {
      ws.send('pong');
      return;
    }

    room.broadcast(data, meta.playerId);
  });

  ws.on('close', () => {
    const meta = clientMeta.get(ws);
    if (!meta) return;

    const newHostId = room.removeMember(meta.playerId);

    console.log(`[-] ${meta.playerId} left room ${meta.roomId} (${room.size} remaining)`);

    room.broadcast(serverMessage('player-left', { playerId: meta.playerId }));

    if (newHostId) {
      console.log(`[*] Host changed in room ${meta.roomId}: ${newHostId}`);
      room.broadcast(serverMessage('host-changed', { newHostId }));
    }

    if (room.isEmpty) {
      rooms.remove(meta.roomId);
      console.log(`[x] Room ${meta.roomId} destroyed (empty)`);
    }

    clientMeta.delete(ws);
  });

  ws.on('error', (err) => {
    console.error(`[!] WebSocket error for ${playerId}@${roomId}:`, err.message);
  });
});

setInterval(() => {
  const actions = rooms.pruneAll(STALE_TIMEOUT_MS);
  for (const { room, removed, newHostId } of actions) {
    for (const id of removed) {
      console.log(`[~] Pruned stale member ${id} from room ${room.id}`);
      room.broadcast(serverMessage('player-left', { playerId: id }));
    }
    if (newHostId) {
      console.log(`[*] Host changed in room ${room.id}: ${newHostId}`);
      room.broadcast(serverMessage('host-changed', { newHostId }));
    }
    if (room.isEmpty) {
      rooms.remove(room.id);
      console.log(`[x] Room ${room.id} destroyed (stale)`);
    }
  }
}, HEARTBEAT_INTERVAL_MS);

httpServer.listen(PORT, '0.0.0.0', () => {
  console.log(`WebSocket relay server listening on 0.0.0.0:${PORT}`);
});

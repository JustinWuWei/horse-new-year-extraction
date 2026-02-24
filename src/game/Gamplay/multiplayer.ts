import type { RoomRosterMember } from './types';

export interface MultiplayerStateSnapshot {
  id: string;
  name: string;
  levelIndex: number;
  classId?: string;
  mode?: 'brawl' | 'duo';
  teamId?: 'free' | 'red' | 'blue';
  ready?: boolean;
  livesLeft?: number;
  score?: number;
  pvpKills?: number;
  pvpDeaths?: number;
  pvpAssists?: number;
  cultivationStage?: number;
  redPacketAmount?: number;
  stealthActive?: boolean;
  position: [number, number, number];
  velocity: [number, number, number];
  rotationY: number;
  hp: number;
  maxHp: number;
  shield: number;
  alive: boolean;
  updatedAt: number;
  gameState?: 'menu' | 'running' | 'levelComplete' | 'gameOver' | 'campaignComplete';

  // 房主权威同步数据
  isPaused?: boolean;
  enemies?: Array<{
    typeId: string;
    position: [number, number, number];
    hp: number;
    maxHp: number;
    isBoss: boolean;
    name: string;
  }>;
  pickups?: Array<{
    kind: string;
    position: [number, number, number];
    collected: boolean;
    label: string;
    value: number;
    tacticalSkill?: string;
  }>;
  redPackets?: Array<{
    position: [number, number, number];
    collected: boolean;
  }>;
  sanctuary?: {
    position: [number, number, number];
    radius: number;
    life: number;
  };

  // 房主权威：全员名册同步
  roster?: RoomRosterMember[];
}

export interface MultiplayerDamageEvent {
  id: string;
  attackerId: string;
  targetId: string;
  amount: number;
  levelIndex: number;
  attackerClassId?: string;
  attackerTeamId?: 'free' | 'red' | 'blue';
  mode?: 'brawl' | 'duo';
  sentAt: number;
}

export interface MultiplayerLevelSyncEvent {
  fromPlayerId: string;
  levelIndex: number;
  worldSeed?: number;
  levelStartTime?: number;
}

export interface MultiplayerEliminationEvent {
  id: string;
  victimId: string;
  killerId?: string;
  assistantIds?: string[];
  levelIndex: number;
  sentAt: number;
}

export interface RoomSyncHandlers {
  onState: (snapshot: MultiplayerStateSnapshot) => void;
  onDamage: (event: MultiplayerDamageEvent) => void;
  onLevelSync: (event: MultiplayerLevelSyncEvent) => void;
  onElimination: (event: MultiplayerEliminationEvent) => void;
  onLeave: (playerId: string) => void;
  onReset: (fromPlayerId: string) => void;
  onHostChanged?: (newHostId: string) => void;
}

interface MessageBase {
  roomId: string;
  playerId: string;
  sentAt: number;
}

type RoomMessageData =
  | { type: 'hello'; snapshot: MultiplayerStateSnapshot }
  | { type: 'state'; snapshot: MultiplayerStateSnapshot }
  | { type: 'damage'; payload: MultiplayerDamageEvent }
  | { type: 'level-sync'; levelIndex: number; worldSeed?: number; levelStartTime?: number }
  | { type: 'elimination'; payload: MultiplayerEliminationEvent }
  | { type: 'reset' }
  | { type: 'leave' };

type RoomMessage = MessageBase & RoomMessageData;

/**
 * Resolve the WebSocket server URL.
 * Priority: explicit argument > import.meta.env.VITE_WS_URL > same-origin fallback.
 */
export function resolveWsUrl(explicit?: string): string {
  if (explicit) return explicit;

  const envUrl = (import.meta as any).env?.VITE_WS_URL as string | undefined;
  if (envUrl) return envUrl;

  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${location.host}/ws`;
}

export class RoomSyncClient {
  private readonly roomId: string;
  private readonly localPlayerId: string;
  private readonly handlers: RoomSyncHandlers;
  private readonly serverUrl: string;
  private ws: WebSocket | null = null;
  public isHost: boolean = false;
  private lastLocalSnapshot: MultiplayerStateSnapshot | null = null;
  private disposed: boolean = false;
  private reconnectAttempt: number = 0;
  private readonly maxReconnects: number = 12;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private connected: boolean = false;

  public constructor(
    roomId: string,
    localPlayerId: string,
    handlers: RoomSyncHandlers,
    serverUrl?: string,
  ) {
    this.roomId = roomId;
    this.localPlayerId = localPlayerId;
    this.handlers = handlers;
    this.serverUrl = resolveWsUrl(serverUrl);
    this.connect();
  }

  /* ------------------------------------------------------------------ */
  /*  Connection lifecycle                                               */
  /* ------------------------------------------------------------------ */

  private connect(): void {
    if (this.disposed) return;

    const url = `${this.serverUrl}?room=${encodeURIComponent(this.roomId)}&player=${encodeURIComponent(this.localPlayerId)}`;
    console.log('[WS] 正在连接:', url);

    try {
      this.ws = new WebSocket(url);
    } catch (err) {
      console.error('[WS] 无法创建 WebSocket:', err);
      this.scheduleReconnect();
      return;
    }

    this.ws.onopen = () => {
      this.connected = true;
      this.reconnectAttempt = 0;
      console.log('[WS] 连接成功');
      this.startPing();

      if (this.lastLocalSnapshot) {
        this.announce(this.lastLocalSnapshot);
      }
    };

    this.ws.onmessage = (event) => {
      const raw = event.data as string;
      if (raw === 'pong') return;

      try {
        const msg = JSON.parse(raw);
        if (msg._server) {
          this.handleServerMessage(msg);
        } else {
          this.handleGameMessage(msg as RoomMessage);
        }
      } catch {
        console.warn('[WS] 无法解析消息:', raw);
      }
    };

    this.ws.onclose = (ev) => {
      this.connected = false;
      this.stopPing();
      console.log('[WS] 连接关闭:', ev.code, ev.reason);
      if (!this.disposed) {
        this.scheduleReconnect();
      }
    };

    this.ws.onerror = () => {
      // onclose will fire after onerror, reconnection handled there
    };
  }

  private scheduleReconnect(): void {
    if (this.disposed || this.reconnectTimer) return;

    this.reconnectAttempt += 1;
    if (this.reconnectAttempt > this.maxReconnects) {
      console.error('[WS] 已达最大重连次数，放弃重连。请刷新页面。');
      return;
    }

    const delay = Math.min(1000 * Math.pow(1.6, this.reconnectAttempt - 1), 10000);
    console.log(`[WS] ${(delay / 1000).toFixed(1)}s 后尝试第 ${this.reconnectAttempt} 次重连...`);

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  private startPing(): void {
    this.stopPing();
    this.pingTimer = setInterval(() => {
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send('ping');
      }
    }, 12_000);
  }

  private stopPing(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  /* ------------------------------------------------------------------ */
  /*  Server-control messages                                            */
  /* ------------------------------------------------------------------ */

  private handleServerMessage(msg: any): void {
    switch (msg.type) {
      case 'room-info':
        this.isHost = msg.hostId === this.localPlayerId;
        console.log('[WS] 房间信息:', { host: msg.hostId, members: msg.members, isHost: this.isHost });
        this.handlers.onHostChanged?.(msg.hostId);
        break;

      case 'player-joined':
        console.log('[WS] 玩家加入:', msg.playerId);
        break;

      case 'player-left':
        if (msg.playerId && msg.playerId !== this.localPlayerId) {
          console.log('[WS] 玩家离开:', msg.playerId);
          this.handlers.onLeave(msg.playerId);
        }
        break;

      case 'host-changed':
        this.isHost = msg.newHostId === this.localPlayerId;
        console.log('[WS] 房主变更:', msg.newHostId, this.isHost ? '(你成为房主)' : '');
        this.handlers.onHostChanged?.(msg.newHostId);
        break;
    }
  }

  /* ------------------------------------------------------------------ */
  /*  Game messages (relayed by server)                                  */
  /* ------------------------------------------------------------------ */

  private handleGameMessage(message: RoomMessage): void {
    if (message.playerId === this.localPlayerId) return;

    switch (message.type) {
      case 'hello':
      case 'state':
        if (message.snapshot) {
          this.handlers.onState(message.snapshot);
        }
        break;

      case 'damage':
        if (message.payload) {
          this.handlers.onDamage(message.payload as MultiplayerDamageEvent);
        }
        break;

      case 'level-sync':
        this.handlers.onLevelSync({
          fromPlayerId: message.playerId,
          levelIndex: message.levelIndex,
          worldSeed: message.worldSeed,
          levelStartTime: (message as { levelStartTime?: number }).levelStartTime,
        });
        break;

      case 'elimination':
        if (message.payload) {
          this.handlers.onElimination(message.payload);
        }
        break;

      case 'reset':
        this.handlers.onReset(message.playerId);
        break;

      case 'leave':
        this.handlers.onLeave(message.playerId);
        break;
    }
  }

  /* ------------------------------------------------------------------ */
  /*  Public API (unchanged)                                             */
  /* ------------------------------------------------------------------ */

  public isEnabled(): boolean {
    return true;
  }

  public announce(snapshot: MultiplayerStateSnapshot): void {
    this.lastLocalSnapshot = snapshot;
    this.send({
      type: 'hello',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
      snapshot,
    });
  }

  public sendState(snapshot: MultiplayerStateSnapshot): void {
    this.lastLocalSnapshot = snapshot;
    this.send({
      type: 'state',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
      snapshot,
    });
  }

  public sendDamage(payload: MultiplayerDamageEvent): void {
    this.send({
      type: 'damage',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
      payload,
    });
  }

  public sendLevelSync(levelIndex: number, worldSeed?: number, levelStartTime?: number): void {
    this.send({
      type: 'level-sync',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
      levelIndex,
      worldSeed,
      levelStartTime,
    });
  }

  public sendElimination(payload: MultiplayerEliminationEvent): void {
    this.send({
      type: 'elimination',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
      payload,
    });
  }

  public sendReset(): void {
    this.send({
      type: 'reset',
      roomId: this.roomId,
      playerId: this.localPlayerId,
      sentAt: Date.now(),
    });
  }

  public dispose(sendLeave = true): void {
    this.disposed = true;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.stopPing();

    if (sendLeave) {
      this.send({
        type: 'leave',
        roomId: this.roomId,
        playerId: this.localPlayerId,
        sentAt: Date.now(),
      });
    }

    try { this.ws?.close(); } catch { /* ignore */ }
    this.ws = null;
  }

  /* ------------------------------------------------------------------ */
  /*  Internal                                                           */
  /* ------------------------------------------------------------------ */

  private send(message: RoomMessage): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(message));
    }
  }
}

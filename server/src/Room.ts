import type { WebSocket } from 'ws';

export interface RoomMember {
  playerId: string;
  ws: WebSocket;
  lastPingAt: number;
}

export class Room {
  readonly id: string;
  hostId: string | null = null;
  private members: Map<string, RoomMember> = new Map();

  constructor(id: string) {
    this.id = id;
  }

  get size(): number {
    return this.members.size;
  }

  get isEmpty(): boolean {
    return this.members.size === 0;
  }

  getMemberIds(): string[] {
    return Array.from(this.members.keys());
  }

  hasMember(playerId: string): boolean {
    return this.members.has(playerId);
  }

  addMember(playerId: string, ws: WebSocket): void {
    this.members.set(playerId, { playerId, ws, lastPingAt: Date.now() });

    if (!this.hostId) {
      this.hostId = playerId;
    }
  }

  removeMember(playerId: string): string | null {
    this.members.delete(playerId);

    if (this.hostId === playerId) {
      const nextHost = this.members.keys().next().value as string | undefined;
      this.hostId = nextHost ?? null;
      return this.hostId;
    }

    return null;
  }

  updatePing(playerId: string): void {
    const member = this.members.get(playerId);
    if (member) member.lastPingAt = Date.now();
  }

  /** Broadcast raw string data to all members except `excludeId`. */
  broadcast(data: string, excludeId?: string): void {
    for (const [id, member] of this.members) {
      if (id === excludeId) continue;
      if (member.ws.readyState === member.ws.OPEN) {
        member.ws.send(data);
      }
    }
  }

  /** Send raw string data to one member. */
  sendTo(playerId: string, data: string): void {
    const member = this.members.get(playerId);
    if (member && member.ws.readyState === member.ws.OPEN) {
      member.ws.send(data);
    }
  }

  /** Remove members whose last ping exceeds `timeoutMs`. Returns removed ids and possible new host. */
  pruneStale(timeoutMs: number): { removed: string[]; newHostId: string | null } {
    const now = Date.now();
    const removed: string[] = [];
    let newHostId: string | null = null;

    for (const [id, member] of this.members) {
      if (now - member.lastPingAt > timeoutMs) {
        removed.push(id);
      }
    }

    for (const id of removed) {
      const hostChange = this.removeMember(id);
      if (hostChange !== null) {
        newHostId = hostChange;
      }
    }

    return { removed, newHostId };
  }
}

export class RoomManager {
  private rooms: Map<string, Room> = new Map();

  getOrCreate(roomId: string): Room {
    let room = this.rooms.get(roomId);
    if (!room) {
      room = new Room(roomId);
      this.rooms.set(roomId, room);
    }
    return room;
  }

  get(roomId: string): Room | undefined {
    return this.rooms.get(roomId);
  }

  remove(roomId: string): void {
    this.rooms.delete(roomId);
  }

  /** Prune stale connections across all rooms. Returns a list of actions to broadcast. */
  pruneAll(timeoutMs: number): Array<{ room: Room; removed: string[]; newHostId: string | null }> {
    const actions: Array<{ room: Room; removed: string[]; newHostId: string | null }> = [];

    for (const [roomId, room] of this.rooms) {
      const result = room.pruneStale(timeoutMs);
      if (result.removed.length > 0) {
        actions.push({ room, ...result });
      }
      if (room.isEmpty) {
        this.rooms.delete(roomId);
      }
    }

    return actions;
  }

  get roomCount(): number {
    return this.rooms.size;
  }
}

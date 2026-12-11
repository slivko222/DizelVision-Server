import { DurableObject } from 'cloudflare:workers';

const MAX_CLIENTS_PER_ROOM = 3;
const EVENT_TTL_MS = 3000;
const MAX_MESSAGE_BYTES = 4096;
const MAX_EVENTS_PER_SECOND = 10;
const ROOM_RE = /^[A-Z0-9]{6,12}$/;

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8' },
  });
}

function validCoord(value) {
  return typeof value === 'number' && Number.isFinite(value) && Math.abs(value) <= 1_000_000;
}

function validDetection(message) {
  return message && message.type === 'detection' &&
    typeof message.eventId === 'string' && message.eventId.length > 0 && message.eventId.length <= 80 &&
    typeof message.objectId === 'string' && message.objectId.length > 0 && message.objectId.length <= 80 &&
    message.position &&
    validCoord(message.position.x) && validCoord(message.position.y) && validCoord(message.position.z) &&
    (message.confidence === undefined ||
      (typeof message.confidence === 'number' && Number.isFinite(message.confidence) && message.confidence >= 0 && message.confidence <= 1));
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === '/' || url.pathname === '/health') {
      return json({
        service: 'Dizel Vision Cloudflare relay',
        status: 'ok',
        protocol: 'websocket',
        maxClientsPerRoom: MAX_CLIENTS_PER_ROOM,
        markerTtlMs: EVENT_TTL_MS,
      });
    }

    if (url.pathname !== '/ws') return new Response('Not found', { status: 404 });
    if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') {
      return json({ error: 'WebSocket upgrade required' }, 426);
    }

    const room = (url.searchParams.get('room') || '').toUpperCase();
    const name = (url.searchParams.get('name') || 'client').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24) || 'client';
    if (!ROOM_RE.test(room)) return json({ error: 'Room code must be 6-12 letters A-Z or digits 0-9' }, 400);

    const id = env.ROOMS.idFromName(room);
    return env.ROOMS.get(id).fetch(request, {
      // The DO reads these from the URL too; keeping metadata in query parameters
      // makes the same URL usable by standard WebSocket clients.
    });
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') {
      return json({ error: 'WebSocket upgrade required' }, 426);
    }

    const url = new URL(request.url);
    const room = (url.searchParams.get('room') || '').toUpperCase();
    const name = (url.searchParams.get('name') || 'client').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24) || 'client';
    if (!ROOM_RE.test(room)) return json({ error: 'Invalid room code' }, 400);

    const existing = this.ctx.getWebSockets();
    if (existing.length >= MAX_CLIENTS_PER_ROOM) {
      return json({ error: 'ROOM_FULL', message: 'Room already has three connected clients.' }, 429);
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    const clientId = crypto.randomUUID();

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({
      clientId,
      name,
      room,
      rateWindowStart: Date.now(),
      rateCount: 0,
    });

    const peersBeforeJoin = this.ctx.getWebSockets().filter((socket) => socket !== server);
    server.send(JSON.stringify({
      type: 'welcome',
      clientId,
      room,
      clients: peersBeforeJoin.length + 1,
      maxClients: MAX_CLIENTS_PER_ROOM,
      markerTtlMs: EVENT_TTL_MS,
    }));

    for (const peer of peersBeforeJoin) {
      try {
        peer.send(JSON.stringify({
          type: 'peer_joined',
          clientId,
          name,
          clients: peersBeforeJoin.length + 1,
        }));
      } catch {}
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, rawMessage) {
    const attachment = ws.deserializeAttachment() || {};
    const now = Date.now();
    if (now - (attachment.rateWindowStart || 0) >= 1000) {
      attachment.rateWindowStart = now;
      attachment.rateCount = 0;
    }
    attachment.rateCount = (attachment.rateCount || 0) + 1;
    ws.serializeAttachment(attachment);

    if (attachment.rateCount > MAX_EVENTS_PER_SECOND) {
      this.safeSend(ws, { type: 'error', code: 'RATE_LIMIT', message: 'Maximum 10 events per second.' });
      return;
    }

    let text;
    if (typeof rawMessage === 'string') {
      text = rawMessage;
    } else if (rawMessage instanceof ArrayBuffer) {
      text = new TextDecoder().decode(rawMessage);
    } else {
      this.safeSend(ws, { type: 'error', code: 'BAD_MESSAGE' });
      return;
    }

    if (new TextEncoder().encode(text).byteLength > MAX_MESSAGE_BYTES) {
      this.safeSend(ws, { type: 'error', code: 'MESSAGE_TOO_LARGE' });
      return;
    }

    let message;
    try { message = JSON.parse(text); }
    catch {
      this.safeSend(ws, { type: 'error', code: 'BAD_JSON' });
      return;
    }

    if (!validDetection(message)) {
      this.safeSend(ws, {
        type: 'error',
        code: 'BAD_EVENT',
        message: 'Expected detection with eventId, objectId and finite 3D position x/y/z.',
      });
      return;
    }

    const event = {
      type: 'remote_marker',
      eventId: message.eventId,
      objectId: message.objectId,
      position: {
        x: message.position.x,
        y: message.position.y,
        z: message.position.z,
      },
      ...(message.confidence === undefined ? {} : { confidence: message.confidence }),
      ttlMs: EVENT_TTL_MS,
      sourceClientId: attachment.clientId,
      createdAt: now,
    };

    let recipients = 0;
    for (const peer of this.ctx.getWebSockets()) {
      if (peer === ws) continue; // Never send a client its own detection marker.
      if (this.safeSend(peer, event)) recipients += 1;
    }
    this.safeSend(ws, { type: 'event_accepted', eventId: message.eventId, recipients });
  }

  webSocketClose(ws, code, reason) {
    const attachment = ws.deserializeAttachment() || {};
    for (const peer of this.ctx.getWebSockets()) {
      if (peer === ws) continue;
      this.safeSend(peer, {
        type: 'peer_left',
        clientId: attachment.clientId || 'unknown',
        clients: Math.max(0, this.ctx.getWebSockets().length - 1),
      });
    }
    try { ws.close(code, reason); } catch {}
  }

  webSocketError(ws) {
    try { ws.close(1011, 'WebSocket error'); } catch {}
  }

  safeSend(ws, payload) {
    try {
      ws.send(JSON.stringify(payload));
      return true;
    } catch {
      return false;
    }
  }
}

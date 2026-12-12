import fs from 'node:fs/promises';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import dotenv from 'dotenv';
import express, { type Request, type Response } from 'express';
import { WebSocketServer, WebSocket } from 'ws';
import { extractSessionToken, requireAuth, type AuthRequest, type DbUser } from './src/middleware/auth.ts';
import {
  AppError,
  assertConversationMember,
  authenticateUserWithPassword,
  countUserUploadsBytes,
  createGroupConversation,
  createMessage,
  createSession,
  deleteMessage,
  deleteSessionByToken,
  editMessage,
  getConversationMemberIds,
  getConversationMessages,
  getConversationTitleForUser,
  getImageUpload,
  getOrCreateDmConversation,
  getRelatedUserIds,
  getUserById,
  getUserBySessionToken,
  getUserGamesState,
  getUserMoviesState,
  getUserSettings,
  listConversationsForUser,
  listFriends,
  markConversationRead,
  registerUserWithPassword,
  removeFriendship,
  respondFriendRequest,
  saveImageUpload,
  searchUsersByUsername,
  sendFriendRequestByUsername,
  touchUserLastSeen,
  updateUserProfile,
  updateUserSettings,
  upsertUserGameState,
  upsertUserMovieState,
} from './src/db/queries.ts';

dotenv.config();

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env['PORT'] || 3000);
const IS_PROD = process.env['NODE_ENV'] === 'production';

interface CallParticipantState {
  userId: number;
  username: string;
  displayName: string;
  avatarUrl: string | null;
  muted: boolean;
  videoEnabled: boolean;
  speaking: boolean;
}

interface CallRoom {
  conversationId: number;
  callType: 'voice' | 'video';
  startedBy: number;
  startedAt: string;
  participants: Map<number, CallParticipantState>;
}

const userSockets = new Map<number, Set<WebSocket>>();
const activeCalls = new Map<number, CallRoom>();

function isUserConnected(userId: number): boolean {
  const set = userSockets.get(userId);
  return Boolean(set && set.size > 0);
}

function effectiveStatusFor(userId: number, savedStatus: string): string {
  if (!isUserConnected(userId)) return 'offline';
  return savedStatus === 'offline' ? 'offline' : savedStatus;
}

function sendJson(ws: WebSocket, payload: unknown) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function emitToUser(userId: number, payload: unknown) {
  const sockets = userSockets.get(userId);
  if (!sockets) return;
  const serialized = JSON.stringify(payload);
  for (const ws of sockets) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(serialized);
    }
  }
}

function emitToUsers(userIds: number[], payload: unknown, excludeUserId?: number) {
  for (const uid of userIds) {
    if (excludeUserId !== undefined && uid === excludeUserId) continue;
    emitToUser(uid, payload);
  }
}

function serializeCall(room: CallRoom) {
  return {
    conversationId: room.conversationId,
    callType: room.callType,
    startedBy: room.startedBy,
    startedAt: room.startedAt,
    participants: Array.from(room.participants.values()),
  };
}

async function handleLeaveCall(userId: number, conversationId: number) {
  const room = activeCalls.get(conversationId);
  if (!room || !room.participants.has(userId)) return;
  room.participants.delete(userId);
  const memberIds = await getConversationMemberIds(conversationId).catch(() => []);
  emitToUsers(memberIds, { type: 'call:participant_left', conversationId, userId }, userId);
  if (room.participants.size === 0) {
    activeCalls.delete(conversationId);
    emitToUsers(memberIds, { type: 'call:ended', conversationId });
  } else {
    emitToUsers(memberIds, { type: 'call:state', call: serializeCall(room) });
  }
}

function handleRouteError(res: Response, error: unknown, fallback = 'Request failed') {
  if (error instanceof AppError) {
    res.status(error.statusCode).json({ error: error.message });
    return;
  }
  console.error(fallback, error);
  res.status(500).json({ error: fallback });
}

async function resolveCurrentUser(req: AuthRequest): Promise<DbUser> {
  return req.dbUser!;
}

function setSessionCookie(req: Request, res: Response, rawToken: string) {
  const isSecure = req.secure || req.headers['x-forwarded-proto'] === 'https';
  const parts = [
    `lumen_session=${encodeURIComponent(rawToken)}`,
    'Path=/',
    'HttpOnly',
    `Max-Age=${60 * 60 * 24 * 30}`,
  ];
  if (isSecure) {
    parts.push('SameSite=None', 'Secure', 'Partitioned');
  } else {
    parts.push('SameSite=Lax');
  }
  res.setHeader('Set-Cookie', parts.join('; '));
}

function clearSessionCookie(req: Request, res: Response) {
  const isSecure = req.secure || req.headers['x-forwarded-proto'] === 'https';
  const parts = ['lumen_session=', 'Path=/', 'HttpOnly', 'Max-Age=0'];
  if (isSecure) {
    parts.push('SameSite=None', 'Secure', 'Partitioned');
  } else {
    parts.push('SameSite=Lax');
  }
  res.setHeader('Set-Cookie', parts.join('; '));
}

async function buildAccountPayload(user: DbUser) {
  const [settings, uploadBytes] = await Promise.all([
    getUserSettings(user.id),
    countUserUploadsBytes(user.id),
  ]);
  return {
    user: enrichUser({
      id: user.id,
      uid: user.uid,
      email: user.email,
      username: user.username,
      displayName: user.displayName,
      avatarUrl: user.avatarUrl,
      bio: user.bio,
      status: user.status,
      lastSeenAt: user.lastSeenAt.toISOString(),
      createdAt: user.createdAt.toISOString(),
    }),
    settings: {
      theme: settings.theme,
      accentColor: settings.accentColor,
      wallpaperId: settings.wallpaperId,
      customWallpaperUrl: settings.customWallpaperUrl,
      volume: settings.volume,
      muted: settings.muted,
      soundEffects: settings.soundEffects,
      notificationSounds: settings.notificationSounds,
      uiScale: settings.uiScale,
      transparency: settings.transparency,
      showDesktopIcons: settings.showDesktopIcons,
      iconSize: settings.iconSize,
      taskbarAlignment: settings.taskbarAlignment,
    },
    storageUsedBytes: uploadBytes,
  };
}

function enrichUser<T extends { id: number; status: string }>(u: T) {
  return {
    ...u,
    isConnected: isUserConnected(u.id),
    effectiveStatus: effectiveStatusFor(u.id, u.status),
  };
}

async function bootstrap() {
  const app = express();
  app.set('trust proxy', 1);
  app.use(express.json({ limit: '7mb' }));

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
  });

  // Publicly fetchable immutable uploaded images (UUID v4 IDs, magic-byte validated on upload)
  app.get('/api/uploads/:id', async (req, res) => {
    try {
      const record = await getImageUpload(req.params.id);
      if (!record) {
        res.status(404).json({ error: 'Image not found' });
        return;
      }
      const buffer = Buffer.from(record.dataBase64, 'base64');
      res.setHeader('Content-Type', record.mimeType);
      res.setHeader('X-Content-Type-Options', 'nosniff');
      res.setHeader('Content-Security-Policy', "default-src 'none'");
      res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
      res.send(buffer);
    } catch (error) {
      handleRouteError(res, error, 'Failed to serve upload');
    }
  });

  app.post('/api/uploads', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const { fileName, mimeType, dataBase64 } = req.body ?? {};
      if (typeof mimeType !== 'string' || typeof dataBase64 !== 'string') {
        res.status(400).json({ error: 'Missing image payload.' });
        return;
      }
      const saved = await saveImageUpload(
        user.id,
        typeof fileName === 'string' ? fileName : 'upload.png',
        mimeType,
        dataBase64,
      );
      res.status(201).json(saved);
    } catch (error) {
      handleRouteError(res, error, 'Failed to upload image');
    }
  });

  // Email & password authentication
  app.post('/api/auth/signup', async (req, res) => {
    try {
      const name = typeof req.body?.name === 'string' ? req.body.name : '';
      const email = typeof req.body?.email === 'string' ? req.body.email : '';
      const password = typeof req.body?.password === 'string' ? req.body.password : '';
      const user = await registerUserWithPassword({ name, email, password });
      const session = await createSession(user.id);
      setSessionCookie(req, res, session.token);
      const payload = await buildAccountPayload(user);
      res.status(201).json({ token: session.token, ...payload });
    } catch (error) {
      handleRouteError(res, error, 'Could not create account');
    }
  });

  app.post('/api/auth/login', async (req, res) => {
    try {
      const email = typeof req.body?.email === 'string' ? req.body.email : '';
      const password = typeof req.body?.password === 'string' ? req.body.password : '';
      const user = await authenticateUserWithPassword({ email, password });
      const session = await createSession(user.id);
      setSessionCookie(req, res, session.token);
      const payload = await buildAccountPayload(user);
      res.json({ token: session.token, ...payload });
    } catch (error) {
      handleRouteError(res, error, 'Could not log in');
    }
  });

  app.post('/api/auth/logout', async (req, res) => {
    try {
      const { token } = extractSessionToken(req);
      if (token) await deleteSessionByToken(token);
      clearSessionCookie(req, res);
      res.json({ ok: true });
    } catch (error) {
      handleRouteError(res, error, 'Could not log out');
    }
  });

  app.get('/api/auth/ws-token', requireAuth, (req: AuthRequest, res) => {
    res.json({ token: req.sessionToken });
  });

  // Auth & Profile bootstrap
  app.get('/api/me', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const payload = await buildAccountPayload(user);
      res.json({ token: req.sessionToken, ...payload });
    } catch (error) {
      handleRouteError(res, error, 'Failed to load profile');
    }
  });

  app.patch('/api/me', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const updated = await updateUserProfile(user.id, req.body ?? {});
      const enriched = enrichUser({
        id: updated.id,
        uid: updated.uid,
        email: updated.email,
        username: updated.username,
        displayName: updated.displayName,
        avatarUrl: updated.avatarUrl,
        bio: updated.bio,
        status: updated.status,
        lastSeenAt: updated.lastSeenAt.toISOString(),
        createdAt: updated.createdAt.toISOString(),
      });
      const peers = await getRelatedUserIds(user.id);
      emitToUsers(peers, { type: 'profile:updated', user: enriched });
      res.json({ user: enriched });
    } catch (error) {
      handleRouteError(res, error, 'Failed to update profile');
    }
  });

  // Desktop Settings
  app.patch('/api/settings', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const updated = await updateUserSettings(user.id, req.body ?? {});
      res.json({
        settings: {
          theme: updated.theme,
          accentColor: updated.accentColor,
          wallpaperId: updated.wallpaperId,
          customWallpaperUrl: updated.customWallpaperUrl,
          volume: updated.volume,
          muted: updated.muted,
          soundEffects: updated.soundEffects,
          notificationSounds: updated.notificationSounds,
          uiScale: updated.uiScale,
          transparency: updated.transparency,
          showDesktopIcons: updated.showDesktopIcons,
          iconSize: updated.iconSize,
          taskbarAlignment: updated.taskbarAlignment,
        },
      });
    } catch (error) {
      handleRouteError(res, error, 'Failed to save settings');
    }
  });

  // Friends & user search
  app.get('/api/users/search', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const q = typeof req.query.q === 'string' ? req.query.q : '';
      const results = await searchUsersByUsername(user.id, q);
      res.json({ users: results.map(enrichUser) });
    } catch (error) {
      handleRouteError(res, error, 'Failed to search users');
    }
  });

  app.get('/api/friends', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const rows = await listFriends(user.id);
      res.json({
        friends: rows.map((r) => ({ ...r, user: enrichUser(r.user) })),
      });
    } catch (error) {
      handleRouteError(res, error, 'Failed to fetch friends');
    }
  });

  app.post('/api/friends/request', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const username = typeof req.body?.username === 'string' ? req.body.username : '';
      const result = await sendFriendRequestByUsername(user.id, username);
      emitToUsers([user.id, result.targetUserId], {
        type: 'friend:updated',
        fromUser: { id: user.id, displayName: user.displayName, username: user.username },
        status: result.status,
      });
      res.status(201).json(result);
    } catch (error) {
      handleRouteError(res, error, 'Failed to send friend request');
    }
  });

  app.post('/api/friends/:id/respond', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const friendshipId = Number(req.params.id);
      const action = req.body?.action;
      if (!Number.isInteger(friendshipId) || (action !== 'accept' && action !== 'decline')) {
        res.status(400).json({ error: 'Invalid friend request response.' });
        return;
      }
      const result = await respondFriendRequest(user.id, friendshipId, action);
      emitToUsers([user.id, result.peerUserId], {
        type: 'friend:updated',
        fromUser: { id: user.id, displayName: user.displayName, username: user.username },
        status: result.status,
      });
      res.json(result);
    } catch (error) {
      handleRouteError(res, error, 'Failed to update friend request');
    }
  });

  app.delete('/api/friends/:id', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const friendshipId = Number(req.params.id);
      if (!Number.isInteger(friendshipId)) {
        res.status(400).json({ error: 'Invalid friendship ID.' });
        return;
      }
      const result = await removeFriendship(user.id, friendshipId);
      emitToUsers([user.id, result.peerUserId], { type: 'friend:updated' });
      res.json({ ok: true });
    } catch (error) {
      handleRouteError(res, error, 'Failed to remove friend');
    }
  });

  // Conversations & Messages
  app.get('/api/conversations', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const list = await listConversationsForUser(user.id);
      const enriched = list.map((c) => ({
        ...c,
        members: c.members.map((m) => ({ ...m, user: enrichUser(m.user) })),
      }));
      const calls = list
        .map((c) => activeCalls.get(c.id))
        .filter((room): room is CallRoom => Boolean(room))
        .map(serializeCall);
      res.json({ conversations: enriched, activeCalls: calls });
    } catch (error) {
      handleRouteError(res, error, 'Failed to load conversations');
    }
  });

  app.post('/api/conversations/dm', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const targetUserId = Number(req.body?.userId);
      if (!Number.isInteger(targetUserId)) {
        res.status(400).json({ error: 'Invalid target user.' });
        return;
      }
      const result = await getOrCreateDmConversation(user.id, targetUserId);
      if (result.created) {
        emitToUsers(result.memberIds, {
          type: 'conversation:created',
          conversationId: result.conversationId,
        });
      }
      res.status(result.created ? 201 : 200).json({ conversationId: result.conversationId });
    } catch (error) {
      handleRouteError(res, error, 'Failed to open direct message');
    }
  });

  app.post('/api/conversations/group', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const name = typeof req.body?.name === 'string' ? req.body.name : '';
      const memberIdsInput = Array.isArray(req.body?.memberIds)
        ? req.body.memberIds.map(Number)
        : [];
      const result = await createGroupConversation(user.id, name, memberIdsInput);
      emitToUsers(result.memberIds, {
        type: 'conversation:created',
        conversationId: result.conversationId,
      });
      res.status(201).json({ conversationId: result.conversationId });
    } catch (error) {
      handleRouteError(res, error, 'Failed to create group conversation');
    }
  });

  app.get('/api/conversations/:id/messages', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const conversationId = Number(req.params.id);
      if (!Number.isInteger(conversationId)) {
        res.status(400).json({ error: 'Invalid conversation ID.' });
        return;
      }
      const list = await getConversationMessages(conversationId, user.id);
      res.json({ messages: list });
    } catch (error) {
      handleRouteError(res, error, 'Failed to load messages');
    }
  });

  app.post('/api/conversations/:id/messages', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const conversationId = Number(req.params.id);
      if (!Number.isInteger(conversationId)) {
        res.status(400).json({ error: 'Invalid conversation ID.' });
        return;
      }
      const content = typeof req.body?.content === 'string' ? req.body.content : '';
      const imageUrl = typeof req.body?.imageUrl === 'string' ? req.body.imageUrl : null;
      const created = await createMessage(conversationId, user.id, content, imageUrl);
      const memberIds = await getConversationMemberIds(conversationId);
      emitToUsers(memberIds, { type: 'message:created', message: created });
      res.status(201).json({ message: created });
    } catch (error) {
      handleRouteError(res, error, 'Failed to send message');
    }
  });

  app.post('/api/conversations/:id/read', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const conversationId = Number(req.params.id);
      const messageId =
        typeof req.body?.messageId === 'number' ? req.body.messageId : undefined;
      if (!Number.isInteger(conversationId)) {
        res.status(400).json({ error: 'Invalid conversation ID.' });
        return;
      }
      const lastReadMessageId = await markConversationRead(conversationId, user.id, messageId);
      if (lastReadMessageId) {
        const memberIds = await getConversationMemberIds(conversationId);
        emitToUsers(memberIds, {
          type: 'message:read',
          conversationId,
          userId: user.id,
          lastReadMessageId,
        });
      }
      res.json({ lastReadMessageId });
    } catch (error) {
      handleRouteError(res, error, 'Failed to update read receipt');
    }
  });

  app.patch('/api/messages/:id', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const messageId = Number(req.params.id);
      const content = typeof req.body?.content === 'string' ? req.body.content : '';
      if (!Number.isInteger(messageId)) {
        res.status(400).json({ error: 'Invalid message ID.' });
        return;
      }
      const updated = await editMessage(messageId, user.id, content);
      const memberIds = await getConversationMemberIds(updated.conversationId);
      emitToUsers(memberIds, { type: 'message:updated', ...updated });
      res.json({ message: updated });
    } catch (error) {
      handleRouteError(res, error, 'Failed to edit message');
    }
  });

  app.delete('/api/messages/:id', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const messageId = Number(req.params.id);
      if (!Number.isInteger(messageId)) {
        res.status(400).json({ error: 'Invalid message ID.' });
        return;
      }
      const removed = await deleteMessage(messageId, user.id);
      const memberIds = await getConversationMemberIds(removed.conversationId);
      emitToUsers(memberIds, { type: 'message:deleted', ...removed });
      res.json({ ok: true });
    } catch (error) {
      handleRouteError(res, error, 'Failed to delete message');
    }
  });

  // Games library user state
  app.get('/api/games/state', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const games = await getUserGamesState(user.id);
      res.json({ games });
    } catch (error) {
      handleRouteError(res, error, 'Failed to load game library state');
    }
  });

  app.put('/api/games/:gameId', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const gameId = req.params.gameId.slice(0, 48);
      const saved = await upsertUserGameState(user.id, gameId, req.body ?? {});
      res.json({ game: saved });
    } catch (error) {
      handleRouteError(res, error, 'Failed to save game progress');
    }
  });

  // Movies library user state
  app.get('/api/movies/state', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const movies = await getUserMoviesState(user.id);
      res.json({ movies });
    } catch (error) {
      handleRouteError(res, error, 'Failed to load movie library state');
    }
  });

  app.put('/api/movies/:movieId', requireAuth, async (req: AuthRequest, res) => {
    try {
      const user = await resolveCurrentUser(req);
      const movieId = req.params.movieId.slice(0, 48);
      const saved = await upsertUserMovieState(user.id, movieId, req.body ?? {});
      res.json({ movie: saved });
    } catch (error) {
      handleRouteError(res, error, 'Failed to save movie progress');
    }
  });

  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true });

  server.on('upgrade', (request, socket, head) => {
    const pathname = new URL(request.url || '/', 'http://localhost').pathname;
    if (pathname !== '/ws') {
      return;
    }
    wss.handleUpgrade(request, socket, head, (ws) => {
      wss.emit('connection', ws, request);
    });
  });

  wss.on('connection', (ws) => {
    let authedUserId: number | null = null;
    const authTimer = setTimeout(() => {
      if (authedUserId === null) {
        ws.close(4001, 'Authentication timeout');
      }
    }, 10000);

    ws.on('message', async (raw) => {
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      const type = typeof msg.type === 'string' ? msg.type : '';

      if (type === 'ping') {
        sendJson(ws, { type: 'pong' });
        return;
      }

      if (type === 'auth') {
        const token = typeof msg.token === 'string' ? msg.token : '';
        if (!token) {
          ws.close(4001, 'Missing token');
          return;
        }
        try {
          const dbUser = await getUserBySessionToken(token);
          if (!dbUser) {
            ws.close(4003, 'Invalid session');
            return;
          }
          clearTimeout(authTimer);
          authedUserId = dbUser.id;
          let set = userSockets.get(dbUser.id);
          if (!set) {
            set = new Set();
            userSockets.set(dbUser.id, set);
          }
          set.add(ws);

          const peers = await getRelatedUserIds(dbUser.id);
          const onlinePeers = peers.filter((pid) => isUserConnected(pid));
          sendJson(ws, { type: 'auth:ok', userId: dbUser.id, onlineUserIds: onlinePeers });

          emitToUsers(peers, {
            type: 'presence:update',
            userId: dbUser.id,
            status: dbUser.status,
            effectiveStatus: effectiveStatusFor(dbUser.id, dbUser.status),
            isConnected: true,
          });
        } catch (err) {
          console.error('WS auth failed:', err);
          ws.close(4003, 'Invalid token');
        }
        return;
      }

      if (authedUserId === null) return;
      const userId = authedUserId;

      if (type === 'typing:start' || type === 'typing:stop') {
        const conversationId = Number(msg.conversationId);
        if (!Number.isInteger(conversationId)) return;
        try {
          await assertConversationMember(conversationId, userId);
          const memberIds = await getConversationMemberIds(conversationId);
          emitToUsers(memberIds, { type, conversationId, userId }, userId);
        } catch {
          return;
        }
        return;
      }

      if (type === 'call:start' || type === 'call:join') {
        const conversationId = Number(msg.conversationId);
        const callType = msg.callType === 'video' ? 'video' : 'voice';
        const muted = Boolean(msg.muted);
        const videoEnabled =
          typeof msg.videoEnabled === 'boolean' ? msg.videoEnabled : callType === 'video';
        if (!Number.isInteger(conversationId)) return;

        try {
          await assertConversationMember(conversationId, userId);
          const me = await getUserById(userId);
          if (!me) return;
          const memberIds = await getConversationMemberIds(conversationId);
          const conv = await getConversationTitleForUser(conversationId);

          let room = activeCalls.get(conversationId);
          const isNewCall = !room;
          if (!room) {
            room = {
              conversationId,
              callType,
              startedBy: userId,
              startedAt: new Date().toISOString(),
              participants: new Map(),
            };
            activeCalls.set(conversationId, room);
          }

          const existingPeers = Array.from(room.participants.values()).filter(
            (p) => p.userId !== userId,
          );

          const participant: CallParticipantState = {
            userId: me.id,
            username: me.username,
            displayName: me.displayName,
            avatarUrl: me.avatarUrl,
            muted,
            videoEnabled,
            speaking: false,
          };
          room.participants.set(me.id, participant);

          sendJson(ws, {
            type: 'call:joined',
            call: serializeCall(room),
            existingPeerIds: existingPeers.map((p) => p.userId),
          });

          emitToUsers(memberIds, { type: 'call:state', call: serializeCall(room) });

          if (isNewCall) {
            emitToUsers(
              memberIds,
              {
                type: 'call:incoming',
                conversationId,
                conversationName: conv?.type === 'group' ? (conv.name || 'Group Call') : me.displayName,
                conversationType: conv?.type === 'group' ? 'group' : 'dm',
                callType: room.callType,
                caller: {
                  id: me.id,
                  username: me.username,
                  displayName: me.displayName,
                  avatarUrl: me.avatarUrl,
                },
              },
              userId,
            );
          } else {
            emitToUsers(
              Array.from(room.participants.keys()),
              { type: 'call:participant_joined', conversationId, participant },
              userId,
            );
          }
        } catch {
          return;
        }
        return;
      }

      if (type === 'call:decline') {
        const conversationId = Number(msg.conversationId);
        if (!Number.isInteger(conversationId)) return;
        const room = activeCalls.get(conversationId);
        if (!room) return;
        const conv = await getConversationTitleForUser(conversationId).catch(() => null);
        const participantIds = Array.from(room.participants.keys());
        emitToUsers(participantIds, { type: 'call:declined', conversationId, userId });
        if (conv?.type === 'dm' && room.participants.size <= 1) {
          const memberIds = await getConversationMemberIds(conversationId).catch(() => []);
          activeCalls.delete(conversationId);
          emitToUsers(memberIds, { type: 'call:ended', conversationId });
        }
        return;
      }

      if (type === 'call:leave') {
        const conversationId = Number(msg.conversationId);
        if (!Number.isInteger(conversationId)) return;
        await handleLeaveCall(userId, conversationId);
        return;
      }

      if (type === 'call:media_state') {
        const conversationId = Number(msg.conversationId);
        if (!Number.isInteger(conversationId)) return;
        const room = activeCalls.get(conversationId);
        const participant = room?.participants.get(userId);
        if (!room || !participant) return;
        if (typeof msg.muted === 'boolean') participant.muted = msg.muted;
        if (typeof msg.videoEnabled === 'boolean') participant.videoEnabled = msg.videoEnabled;
        if (typeof msg.speaking === 'boolean') participant.speaking = msg.speaking;
        emitToUsers(Array.from(room.participants.keys()), {
          type: 'call:state',
          call: serializeCall(room),
        });
        return;
      }

      if (type === 'webrtc:offer' || type === 'webrtc:answer' || type === 'webrtc:ice') {
        const conversationId = Number(msg.conversationId);
        const targetUserId = Number(msg.targetUserId);
        if (!Number.isInteger(conversationId) || !Number.isInteger(targetUserId)) return;
        const room = activeCalls.get(conversationId);
        if (!room || !room.participants.has(userId) || !room.participants.has(targetUserId)) {
          return;
        }
        emitToUser(targetUserId, {
          type,
          conversationId,
          fromUserId: userId,
          sdp: msg.sdp,
          candidate: msg.candidate,
        });
      }
    });

    ws.on('close', async () => {
      clearTimeout(authTimer);
      if (authedUserId === null) return;
      const userId = authedUserId;
      const set = userSockets.get(userId);
      if (set) {
        set.delete(ws);
        if (set.size > 0) return;
        userSockets.delete(userId);
      }
      await touchUserLastSeen(userId);
      for (const [convId, room] of activeCalls.entries()) {
        if (room.participants.has(userId)) {
          await handleLeaveCall(userId, convId);
        }
      }
      const peers = await getRelatedUserIds(userId);
      emitToUsers(peers, {
        type: 'presence:update',
        userId,
        effectiveStatus: 'offline',
        isConnected: false,
      });
    });
  });

  // Read-only proxy for public soccer match results, upcoming fixtures, and league standings
  const ALLOWED_SOCCER_LEAGUES = new Map<string, string>([
    ['eng.1', 'Premier League'],
    ['esp.1', 'La Liga'],
    ['uefa.champions', 'UEFA Champions League'],
    ['ita.1', 'Serie A'],
    ['ger.1', 'Bundesliga'],
    ['fra.1', 'Ligue 1'],
    ['usa.1', 'MLS'],
  ]);
  const SOCCER_CACHE_TTL_MS = 3 * 60 * 1000;
  const soccerCache = new Map<string, { expiresAt: number; payload: unknown }>();

  const getSoccerCached = <T,>(key: string): T | null => {
    const hit = soccerCache.get(key);
    if (!hit) return null;
    if (Date.now() > hit.expiresAt) {
      soccerCache.delete(key);
      return null;
    }
    return hit.payload as T;
  };

  const setSoccerCached = (key: string, payload: unknown) => {
    if (soccerCache.size >= 120) {
      const oldest = soccerCache.keys().next().value;
      if (oldest !== undefined) soccerCache.delete(oldest);
    }
    soccerCache.set(key, { expiresAt: Date.now() + SOCCER_CACHE_TTL_MS, payload });
  };

  const safeHttpsUrl = (raw: unknown): string | null => {
    if (typeof raw !== 'string') return null;
    try {
      const parsed = new URL(raw);
      return parsed.protocol === 'https:' ? parsed.toString() : null;
    } catch {
      return null;
    }
  };

  const fetchEspnJson = async (url: string): Promise<any> => {
    const upstream = await fetch(url, {
      headers: { Accept: 'application/json', 'User-Agent': 'LumenOS/1.0' },
      signal: AbortSignal.timeout(10_000),
    });
    if (!upstream.ok) {
      throw new AppError(502, `Upstream soccer feed returned ${upstream.status}.`);
    }
    return upstream.json();
  };

  const normalizeEspnEvent = (ev: any) => {
    const comp = Array.isArray(ev?.competitions) ? ev.competitions[0] : null;
    const competitors: any[] = Array.isArray(comp?.competitors) ? comp.competitors : [];
    const homeRaw = competitors.find((c) => c?.homeAway === 'home') ?? competitors[0];
    const awayRaw = competitors.find((c) => c?.homeAway === 'away') ?? competitors[1];
    const mapTeam = (c: any) => ({
      id: String(c?.team?.id ?? ''),
      name: String(c?.team?.displayName ?? c?.team?.shortDisplayName ?? 'TBD'),
      shortName: String(c?.team?.shortDisplayName ?? c?.team?.abbreviation ?? 'TBD'),
      abbreviation: String(c?.team?.abbreviation ?? ''),
      logo: safeHttpsUrl(c?.team?.logo),
      score: c?.score !== undefined && c?.score !== null ? String(c.score) : '0',
      winner: Boolean(c?.winner),
    });

    const details: any[] = Array.isArray(comp?.details) ? comp.details : [];
    const events = details
      .filter((d) => Boolean(d?.scoringPlay) || Boolean(d?.redCard))
      .map((d) => ({
        clock: String(d?.clock?.displayValue ?? ''),
        teamId: String(d?.team?.id ?? ''),
        player: String(d?.athletesInvolved?.[0]?.displayName ?? d?.type?.text ?? ''),
        kind: d?.redCard ? ('red' as const) : ('goal' as const),
        penalty: Boolean(d?.penaltyKick),
        ownGoal: Boolean(d?.ownGoal),
      }));

    const venueParts = [comp?.venue?.fullName, comp?.venue?.address?.city].filter(
      (v): v is string => typeof v === 'string' && v.trim().length > 0,
    );

    const links: any[] = Array.isArray(ev?.links) ? ev.links : [];
    const preferredLink =
      links.find((l) => Array.isArray(l?.rel) && (l.rel.includes('recap') || l.rel.includes('summary'))) ??
      links[0];

    return {
      id: String(ev?.id ?? ''),
      date: String(ev?.date ?? ''),
      state: String(ev?.status?.type?.state ?? 'pre') as 'pre' | 'in' | 'post',
      completed: Boolean(ev?.status?.type?.completed),
      statusDetail: String(ev?.status?.type?.shortDetail ?? ev?.status?.type?.description ?? ''),
      venue: venueParts.join(', '),
      home: mapTeam(homeRaw),
      away: mapTeam(awayRaw),
      keyEvents: events,
      matchUrl: safeHttpsUrl(preferredLink?.href),
    };
  };

  app.get('/api/soccer/matches', async (req, res) => {
    try {
      const league = typeof req.query.league === 'string' ? req.query.league : 'eng.1';
      if (!ALLOWED_SOCCER_LEAGUES.has(league)) {
        res.status(400).json({ error: 'Unsupported league selection.' });
        return;
      }
      const mode = typeof req.query.mode === 'string' ? req.query.mode : 'recent';
      if (mode !== 'recent' && mode !== 'upcoming' && mode !== 'date') {
        res.status(400).json({ error: 'Invalid mode.' });
        return;
      }
      const dateParam = typeof req.query.date === 'string' ? req.query.date : '';
      if (mode === 'date' && !/^\d{8}$/.test(dateParam)) {
        res.status(400).json({ error: 'Date must use YYYYMMDD format.' });
        return;
      }

      const cacheKey = `matches:${league}:${mode}:${mode === 'date' ? dateParam : new Date().toISOString().slice(0, 10)}`;
      const cached = getSoccerCached(cacheKey);
      if (cached) {
        res.json(cached);
        return;
      }

      const baseUrl = `https://site.api.espn.com/apis/site/v2/sports/soccer/${league}/scoreboard`;
      if (mode === 'date') {
        const data = await fetchEspnJson(`${baseUrl}?dates=${dateParam}`);
        const calendarDates: string[] = Array.isArray(data?.leagues?.[0]?.calendar)
          ? data.leagues[0].calendar
              .filter((s: unknown): s is string => typeof s === 'string')
              .map((iso: string) => iso.slice(0, 10).replace(/-/g, ''))
          : [];
        const matches = (Array.isArray(data?.events) ? data.events : []).map(normalizeEspnEvent);
        const payload = {
          league,
          leagueName: String(data?.leagues?.[0]?.name ?? ALLOWED_SOCCER_LEAGUES.get(league)),
          mode,
          date: dateParam,
          matchdays: Array.from(new Set(calendarDates)).sort(),
          matches,
        };
        setSoccerCached(cacheKey, payload);
        res.json(payload);
        return;
      }

      const root = await fetchEspnJson(baseUrl);
      const calendarDates: string[] = Array.isArray(root?.leagues?.[0]?.calendar)
        ? Array.from(
            new Set<string>(
              root.leagues[0].calendar
                .filter((s: unknown): s is string => typeof s === 'string')
                .map((iso: string) => iso.slice(0, 10).replace(/-/g, '')),
            ),
          ).sort()
        : [];

      const todayStamp = new Date().toISOString().slice(0, 10).replace(/-/g, '');
      const targetDates =
        mode === 'recent'
          ? calendarDates.filter((d) => d <= todayStamp).slice(-5).reverse()
          : calendarDates.filter((d) => d >= todayStamp).slice(0, 5);

      const dayResults = await Promise.allSettled(
        targetDates.map((stamp) => fetchEspnJson(`${baseUrl}?dates=${stamp}`)),
      );

      const byId = new Map<string, ReturnType<typeof normalizeEspnEvent>>();
      for (const r of dayResults) {
        if (r.status !== 'fulfilled') continue;
        const list = Array.isArray(r.value?.events) ? r.value.events : [];
        for (const ev of list) {
          const normalized = normalizeEspnEvent(ev);
          if (normalized.id) byId.set(normalized.id, normalized);
        }
      }
      // Include default scoreboard matches if calendar dates returned nothing
      if (byId.size === 0 && Array.isArray(root?.events)) {
        for (const ev of root.events) {
          const normalized = normalizeEspnEvent(ev);
          if (normalized.id) byId.set(normalized.id, normalized);
        }
      }

      let matches = Array.from(byId.values());
      if (mode === 'recent') {
        const played = matches.filter((m) => m.state === 'post' || m.state === 'in');
        if (played.length > 0) matches = played;
        matches.sort((a, b) => new Date(b.date).getTime() - new Date(a.date).getTime());
      } else {
        const scheduled = matches.filter((m) => m.state === 'pre' || m.state === 'in');
        if (scheduled.length > 0) matches = scheduled;
        matches.sort((a, b) => new Date(a.date).getTime() - new Date(b.date).getTime());
      }

      const payload = {
        league,
        leagueName: String(root?.leagues?.[0]?.name ?? ALLOWED_SOCCER_LEAGUES.get(league)),
        mode,
        matchdays: calendarDates,
        matches,
      };
      setSoccerCached(cacheKey, payload);
      res.json(payload);
    } catch (error) {
      handleRouteError(res, error, 'Failed to load soccer matches');
    }
  });

  app.get('/api/soccer/standings', async (req, res) => {
    try {
      const league = typeof req.query.league === 'string' ? req.query.league : 'eng.1';
      if (!ALLOWED_SOCCER_LEAGUES.has(league)) {
        res.status(400).json({ error: 'Unsupported league selection.' });
        return;
      }
      const cacheKey = `standings:${league}`;
      const cached = getSoccerCached(cacheKey);
      if (cached) {
        res.json(cached);
        return;
      }
      const url = `https://site.api.espn.com/apis/v2/sports/soccer/${league}/standings`;
      const data = await fetchEspnJson(url);
      const children: any[] = Array.isArray(data?.children) ? data.children : [];

      const groups = children.map((group) => {
        const entries: any[] = Array.isArray(group?.standings?.entries)
          ? group.standings.entries
          : [];
        const rows = entries.map((entry, idx) => {
          const stats: any[] = Array.isArray(entry?.stats) ? entry.stats : [];
          const statVal = (name: string) => {
            const found = stats.find((s) => s?.name === name);
            return found?.displayValue ?? String(found?.value ?? '0');
          };
          const rankFound = stats.find((s) => s?.name === 'rank');
          return {
            rank: Number(rankFound?.value ?? idx + 1),
            teamId: String(entry?.team?.id ?? idx),
            name: String(entry?.team?.displayName ?? 'Team'),
            shortName: String(entry?.team?.shortDisplayName ?? entry?.team?.displayName ?? 'Team'),
            logo: safeHttpsUrl(entry?.team?.logos?.[0]?.href ?? entry?.team?.logo),
            played: statVal('gamesPlayed'),
            wins: statVal('wins'),
            draws: statVal('ties'),
            losses: statVal('losses'),
            gf: statVal('pointsFor'),
            ga: statVal('pointsAgainst'),
            gd: statVal('pointDifferential'),
            points: statVal('points'),
          };
        });
        rows.sort((a, b) => a.rank - b.rank);
        return {
          name: String(group?.name ?? ALLOWED_SOCCER_LEAGUES.get(league)),
          rows,
        };
      });

      const payload = {
        league,
        leagueName: String(data?.name ?? ALLOWED_SOCCER_LEAGUES.get(league)),
        groups,
      };
      setSoccerCached(cacheKey, payload);
      res.json(payload);
    } catch (error) {
      handleRouteError(res, error, 'Failed to load league standings');
    }
  });

  // Serve uploaded HTML game files inside a strict opaque-origin CSP sandbox
  // with an in-memory cookie/localStorage shim so embedded games do not crash
  // when reading document.cookie or localStorage without allow-same-origin.
  const embeddedGameDir = path.resolve(
    __dirname,
    IS_PROD ? 'dist' : 'public',
    'assets',
    'aistudio',
  );
  const embeddedHtmlCache = new Map<string, string>();
  const SANDBOX_STORAGE_SHIM = `<script>
(function () {
  var cookieMap = new Map();
  try {
    void document.cookie;
  } catch (_err) {
    var cookieDesc = {
      configurable: true,
      get: function () {
        var parts = [];
        cookieMap.forEach(function (v, k) { parts.push(k + '=' + v); });
        return parts.join('; ');
      },
      set: function (raw) {
        var str = String(raw || '');
        var segs = str.split(';');
        var pair = segs[0] || '';
        var eq = pair.indexOf('=');
        if (eq < 0) return;
        var key = pair.slice(0, eq).trim();
        var val = pair.slice(eq + 1).trim();
        if (!key) return;
        var expired = false;
        for (var i = 1; i < segs.length; i++) {
          var attr = segs[i].trim().toLowerCase();
          if (attr.indexOf('max-age=0') === 0 || attr.indexOf('expires=thu, 01 jan 1970') === 0) {
            expired = true;
          }
        }
        if (expired) cookieMap.delete(key);
        else cookieMap.set(key, val);
      }
    };
    try { Object.defineProperty(Document.prototype, 'cookie', cookieDesc); }
    catch (_e2) { try { Object.defineProperty(document, 'cookie', cookieDesc); } catch (_e3) {} }
  }

  var storeMap = new Map();
  var needsStorageShim = false;
  try {
    void window.localStorage;
  } catch (_err) {
    needsStorageShim = true;
  }
  if (needsStorageShim) {
    var notifyParent = function (key, value) {
      try {
        if (window.parent && window.parent !== window) {
          window.parent.postMessage({ type: 'lumen-game-save', key: key, value: value }, '*');
        }
      } catch (_e) {}
    };
    var memStorage = {
      get length() { return storeMap.size; },
      key: function (index) {
        var keys = Array.from(storeMap.keys());
        return index >= 0 && index < keys.length ? keys[index] : null;
      },
      getItem: function (key) {
        var k = String(key);
        return storeMap.has(k) ? storeMap.get(k) : null;
      },
      setItem: function (key, value) {
        var k = String(key);
        var v = String(value);
        storeMap.set(k, v);
        notifyParent(k, v);
      },
      removeItem: function (key) {
        var k = String(key);
        storeMap.delete(k);
        notifyParent(k, null);
      },
      clear: function () {
        storeMap.forEach(function (_v, k) { notifyParent(k, null); });
        storeMap.clear();
      }
    };
    try {
      Object.defineProperty(window, 'localStorage', { configurable: true, value: memStorage });
    } catch (_e4) {}

    var hydrated = false;
    window.addEventListener('message', function (event) {
      if (event.source !== window.parent) return;
      var data = event.data;
      if (!data || data.type !== 'lumen-game-hydrate' || typeof data.saves !== 'object' || !data.saves) return;
      var hasEntries = false;
      Object.keys(data.saves).forEach(function (k) {
        if (typeof data.saves[k] === 'string') {
          storeMap.set(k, data.saves[k]);
          hasEntries = true;
        }
      });
      if (hasEntries && !hydrated) {
        hydrated = true;
        try {
          if (window.Game && typeof window.Game.LoadSave === 'function' && !window.Game.cookiesEarned && !window.Game.cookieClicks) {
            window.Game.LoadSave();
          }
        } catch (_e5) {}
      }
    });

    window.addEventListener('load', function () {
      try {
        if (window.parent && window.parent !== window) {
          window.parent.postMessage({ type: 'lumen-game-ready' }, '*');
        }
      } catch (_e6) {}
    });
  }
})();
</script>`;

  app.get('/assets/aistudio/:filename', async (req, res, next) => {
    const filename = String(req.params.filename || '');
    if (!/^[a-zA-Z0-9._-]+\.(?:htm|html)$/i.test(filename)) {
      next();
      return;
    }
    const resolvedPath = path.resolve(embeddedGameDir, filename);
    if (!resolvedPath.startsWith(embeddedGameDir + path.sep)) {
      res.status(403).send('Forbidden');
      return;
    }
    try {
      let html = embeddedHtmlCache.get(resolvedPath);
      if (html === undefined) {
        const raw = await fs.readFile(resolvedPath, 'utf8');
        html = /<head[^>]*>/i.test(raw)
          ? raw.replace(/<head[^>]*>/i, (match) => `${match}\n${SANDBOX_STORAGE_SHIM}`)
          : `${SANDBOX_STORAGE_SHIM}\n${raw}`;
        embeddedHtmlCache.set(resolvedPath, html);
      }
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.setHeader('X-Content-Type-Options', 'nosniff');
      res.setHeader('Referrer-Policy', 'no-referrer');
      res.setHeader(
        'Content-Security-Policy',
        'sandbox allow-scripts allow-pointer-lock allow-forms allow-modals;',
      );
      res.send(html);
    } catch {
      next();
    }
  });

  if (IS_PROD) {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  } else {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`LumenOS server running at http://0.0.0.0:${PORT}`);
  });
}

bootstrap().catch((err) => {
  console.error('Failed to start LumenOS server:', err);
  process.exit(1);
});

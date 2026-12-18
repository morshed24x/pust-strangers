import 'dotenv/config';
import express from 'express';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';

interface ClientState {
  partner: WebSocket | null;
  waiting: boolean;
  isAlive: boolean;
}

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT) || 3000;
const IS_PROD = process.env.NODE_ENV === 'production';

async function startServer() {
  const app = express();
  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true, maxPayload: 4096 });

  const clients = new Map<WebSocket, ClientState>();
  const waitingQueue: WebSocket[] = [];

  function sendJson(ws: WebSocket, payload: Record<string, unknown>) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(payload));
    }
  }

  function broadcastOnline() {
    const count = wss.clients.size;
    const msg = JSON.stringify({ type: 'online', count });
    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(msg);
      }
    }
  }

  function removeFromQueue(ws: WebSocket) {
    const state = clients.get(ws);
    if (state) {
      state.waiting = false;
    }
    const idx = waitingQueue.indexOf(ws);
    if (idx !== -1) {
      waitingQueue.splice(idx, 1);
    }
  }

  function leavePartner(ws: WebSocket) {
    const state = clients.get(ws);
    if (!state || !state.partner) {
      return;
    }
    const partner = state.partner;
    state.partner = null;

    const partnerState = clients.get(partner);
    if (partnerState) {
      partnerState.partner = null;
    }
    sendJson(partner, { type: 'left' });
  }

  function findMatch(ws: WebSocket) {
    const state = clients.get(ws);
    if (!state) {
      return;
    }

    leavePartner(ws);
    removeFromQueue(ws);

    let partner: WebSocket | null = null;
    while (waitingQueue.length > 0) {
      const candidate = waitingQueue.shift();
      if (!candidate || candidate === ws) {
        continue;
      }
      const candidateState = clients.get(candidate);
      if (
        candidateState &&
        !candidateState.partner &&
        candidate.readyState === WebSocket.OPEN
      ) {
        candidateState.waiting = false;
        partner = candidate;
        break;
      }
    }

    if (partner) {
      const partnerState = clients.get(partner);
      if (partnerState) {
        state.partner = partner;
        partnerState.partner = ws;
        sendJson(ws, { type: 'matched' });
        sendJson(partner, { type: 'matched' });
        return;
      }
    }

    state.waiting = true;
    waitingQueue.push(ws);
    sendJson(ws, { type: 'waiting' });
  }

  server.on('upgrade', (req, socket, head) => {
    const protocol = req.headers['sec-websocket-protocol'];
    if (protocol === 'vite-hmr') {
      socket.destroy();
      return;
    }

    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    if (reqUrl.pathname !== '/') {
      socket.destroy();
      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req);
    });
  });

  wss.on('connection', (ws) => {
    clients.set(ws, { partner: null, waiting: false, isAlive: true });
    broadcastOnline();

    ws.on('pong', () => {
      const state = clients.get(ws);
      if (state) {
        state.isAlive = true;
      }
    });

    ws.on('message', (raw) => {
      let msg: { type?: unknown; text?: unknown; on?: unknown };
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }
      if (!msg || typeof msg !== 'object') {
        return;
      }

      const state = clients.get(ws);
      if (!state) {
        return;
      }

      if (msg.type === 'find') {
        findMatch(ws);
      } else if (msg.type === 'message') {
        if (!state.partner || typeof msg.text !== 'string') {
          return;
        }
        const text = msg.text.trim().slice(0, 500);
        if (text.length > 0) {
          sendJson(state.partner, { type: 'message', text });
        }
      } else if (msg.type === 'typing') {
        if (!state.partner) {
          return;
        }
        sendJson(state.partner, { type: 'typing', on: Boolean(msg.on) });
      }
    });

    const cleanup = () => {
      removeFromQueue(ws);
      leavePartner(ws);
      clients.delete(ws);
      broadcastOnline();
    };

    ws.on('close', cleanup);
    ws.on('error', cleanup);
  });

  const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
      const state = clients.get(ws);
      if (!state) {
        ws.terminate();
        continue;
      }
      if (!state.isAlive) {
        ws.terminate();
        continue;
      }
      state.isAlive = false;
      ws.ping();
    }
  }, 30000);

  wss.on('close', () => {
    clearInterval(heartbeat);
  });

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, online: wss.clients.size });
  });

  app.get('/chat', (req, res) => {
    const query = req.url.includes('?') ? req.url.slice(req.url.indexOf('?')) : '';
    res.redirect(302, `/chat.html${query}`);
  });

  if (!IS_PROD) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'mpa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('/', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Twostranger server listening on http://0.0.0.0:${PORT}`);
  });
}

startServer();

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");
const { Redis } = require("@upstash/redis");

const redis = new Redis({
  url: process.env.UPSTASH_REDIS_REST_URL,
  token: process.env.UPSTASH_REDIS_REST_TOKEN
});

const TTL = 300;
const MAX_MESSAGE = 8192;
const POLL_INTERVAL = 700;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "application/json" });
  res.end(JSON.stringify({
    name: "BARA REMOTE RELAY",
    status: "online",
    websocket: "/api/ws"
  }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_MESSAGE,
  perMessageDeflate: false
});

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function parse(value) {
  if (!value) return null;
  if (typeof value === "object") return value;
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

function roomKey(code) {
  return `bara:room:${code}`;
}

function queueKey(id) {
  return `bara:queue:${id}`;
}

async function deliver(id, payload) {
  if (!id) return;
  const key = queueKey(id);
  await redis.rpush(key, JSON.stringify(payload));
  await redis.expire(key, 30);
}

async function getRoom(code) {
  return parse(await redis.get(roomKey(code)));
}

async function saveRoom(room) {
  await redis.set(roomKey(room.code), JSON.stringify(room), {
    ex: TTL
  });
}

async function createRoom(id) {
  for (let i = 0; i < 20; i++) {
    const code = String(
      crypto.randomInt(100000, 1000000)
    );

    const room = {
      code,
      pcId: id,
      phoneId: null,
      approved: false,
      createdAt: Date.now()
    };

    const result = await redis.set(
      roomKey(code),
      JSON.stringify(room),
      { nx: true, ex: TTL }
    );

    if (result === "OK") return room;
  }

  return null;
}

async function rateLimit(ip) {
  const key = `bara:limit:${ip}`;
  const count = await redis.incr(key);

  if (count === 1) {
    await redis.expire(key, 60);
  }

  return count <= 20;
}

wss.on("connection", (ws, req) => {
  const id = crypto.randomUUID();
  const ip = (
    req.headers["x-forwarded-for"] || "unknown"
  ).split(",")[0].trim();

  let role = null;
  let code = null;
  let polling = false;

  send(ws, { type: "connected", id });

  const pollTimer = setInterval(async () => {
    if (polling || ws.readyState !== WebSocket.OPEN) return;

    polling = true;

    try {
      const key = queueKey(id);

      for (let i = 0; i < 20; i++) {
        const item = await redis.lpop(key);
        if (!item) break;

        send(ws, parse(item) || { type: "invalid_message" });
      }
    } catch (err) {
      console.error("Queue polling:", err.message);
    } finally {
      polling = false;
    }
  }, POLL_INTERVAL);

  ws.on("message", async (raw) => {
    try {
      if (raw.length > MAX_MESSAGE) {
        send(ws, { type: "message_too_large" });
        return;
      }

      const data = JSON.parse(raw.toString());
      const action = data.type;

      // PC CREATE ROOM
      if (action === "create" && data.role === "pc") {
        if (role) return;

        const room = await createRoom(id);

        if (!room) {
          send(ws, { type: "server_busy" });
          return;
        }

        role = "pc";
        code = room.code;

        send(ws, {
          type: "room_created",
          room: code,
          expiresIn: TTL
        });

        return;
      }

      // PHONE JOIN ROOM
      if (action === "join" && data.role === "phone") {
        if (role) return;

        if (!(await rateLimit(ip))) {
          send(ws, { type: "rate_limited" });
          return;
        }

        const target = String(data.room || "");

        if (!/^\d{6}$/.test(target)) {
          send(ws, { type: "invalid_room" });
          return;
        }

        const room = await getRoom(target);

        if (!room || room.phoneId) {
          send(ws, { type: "room_unavailable" });
          return;
        }

        room.phoneId = id;
        room.approved = false;

        await saveRoom(room);

        role = "phone";
        code = target;

        await deliver(room.pcId, {
          type: "phone_joined"
        });

        send(ws, {
          type: "waiting_for_approval"
        });

        return;
      }

      // PHONE APPROVES
      if (action === "approved" && role === "phone") {
        const room = await getRoom(code);

        if (!room || room.phoneId !== id) return;

        room.approved = true;
        await saveRoom(room);

        await deliver(room.pcId, {
          type: "approved"
        });

        send(ws, { type: "approved" });
        return;
      }

      // PHONE REJECTS
      if (action === "rejected" && role === "phone") {
        const room = await getRoom(code);

        if (!room || room.phoneId !== id) return;

        await deliver(room.pcId, {
          type: "rejected"
        });

        await redis.del(roomKey(code));
        send(ws, { type: "rejected" });
        ws.close();
        return;
      }

      // PC CONTROL MESSAGES
      if (action === "input" && role === "pc") {
        const room = await getRoom(code);

        if (!room || room.pcId !== id || !room.approved) {
          return;
        }

        // Only forward recognized input event types.
        if (!["mouse", "key"].includes(data.event)) return;

        await deliver(room.phoneId, {
          type: "input",
          event: data.event,
          action: String(data.action || "").slice(0, 30),
          key: String(data.key || "").slice(0, 40),
          x: Number.isFinite(data.x) ? Math.max(0, Math.min(1, data.x)) : null,
          y: Number.isFinite(data.y) ? Math.max(0, Math.min(1, data.y)) : null,
          button: Number.isInteger(data.button) ? data.button : 0
        });

        return;
      }

      // DISCONNECT
      if (action === "disconnect") {
        ws.close();
        return;
      }

      send(ws, { type: "unsupported_action" });

    } catch (err) {
      console.error("Message error:", err.message);
      send(ws, { type: "server_error" });
    }
  });

  ws.on("close", async () => {
    clearInterval(pollTimer);

    if (!code || !role) return;

    try {
      const room = await getRoom(code);
      if (!room) return;

      if (role === "pc" && room.pcId === id) {
        if (room.phoneId) {
          await deliver(room.phoneId, {
            type: "pc_disconnected"
          });
        }

        await redis.del(roomKey(code));
        return;
      }

      if (role === "phone" && room.phoneId === id) {
        room.phoneId = null;
        room.approved = false;

        await saveRoom(room);

        await deliver(room.pcId, {
          type: "phone_disconnected"
        });
      }
    } catch (err) {
      console.error("Disconnect error:", err.message);
    }
  });
});

module.exports = server;

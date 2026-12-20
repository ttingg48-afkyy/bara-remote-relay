
"use strict";

const crypto = require("crypto");
const { Redis } = require("@upstash/redis");

const redis = Redis.fromEnv();

const CONFIG = {
  prefix: "bara:v3:",
  roomTTL: 300,
  rejectedTTL: 60,
  maxBody: 256 * 1024,
  maxMessage: 180 * 1024,
  maxQueue: 30,
  maxPoll: 20
};

const CHANNELS = ["screen", "input", "control", "status"];

const json = (res, status, data) => {
  return res.status(status).json(data);
};

const randomToken = () => crypto.randomBytes(32).toString("hex");

const randomRoom = () => {
  return String(crypto.randomInt(100000, 1000000));
};

const roomKey = code => CONFIG.prefix + "room:" + code;
const queueKey = (code, role) =>
  CONFIG.prefix + "queue:" + code + ":" + role;

function validRoom(code) {
  return /^\d{6}$/.test(String(code || ""));
}

function validToken(token) {
  return typeof token === "string" &&
    /^[a-f0-9]{64}$/.test(token);
}

function parseRoom(value) {
  if (!value) return null;

  try {
    return typeof value === "string"
      ? JSON.parse(value)
      : value;
  } catch {
    return null;
  }
}

async function getRoom(code) {
  return parseRoom(await redis.get(roomKey(code)));
}

async function saveRoom(code, room, ttl = CONFIG.roomTTL) {
  await redis.set(roomKey(code), JSON.stringify(room), {
    ex: ttl
  });
}

function identify(room, token) {
  if (token === room.pcToken) return "pc";
  if (token === room.phoneToken) return "phone";
  return null;
}

function safeData(data) {
  if (data === undefined || data === null) return false;

  try {
    const serialized = JSON.stringify(data);
    return Buffer.byteLength(serialized, "utf8") <= CONFIG.maxMessage;
  } catch {
    return false;
  }
}

async function authenticate(body) {
  const code = String(body.room || "");

  if (!validRoom(code)) {
    return { error: "Invalid room code", status: 400 };
  }

  const room = await getRoom(code);

  if (!room) {
    return { error: "Room not found or expired", status: 404 };
  }

  const role = identify(room, body.token);

  if (!role) {
    return { error: "Invalid authentication token", status: 403 };
  }

  return { code, room, role };
}

async function createRoom() {
  for (let i = 0; i < 20; i++) {
    const code = randomRoom();

    const room = {
      version: 3,
      status: "waiting",
      pcToken: randomToken(),
      phoneToken: null,
      createdAt: Date.now(),
      updatedAt: Date.now()
    };

    const result = await redis.set(
      roomKey(code),
      JSON.stringify(room),
      { nx: true, ex: CONFIG.roomTTL }
    );

    if (result === "OK") {
      return {
        success: true,
        room: code,
        token: room.pcToken,
        status: room.status,
        expiresIn: CONFIG.roomTTL
      };
    }
  }

  throw new Error("Unable to allocate room");
}

async function joinRoom(body) {
  const code = String(body.room || "");

  if (!validRoom(code)) {
    return { status: 400, data: { error: "Invalid room code" } };
  }

  const room = await getRoom(code);

  if (!room || room.status !== "waiting") {
    return {
      status: 404,
      data: { error: "Room unavailable" }
    };
  }

  if (room.phoneToken) {
    return {
      status: 409,
      data: { error: "Phone already joined" }
    };
  }

  room.phoneToken = randomToken();
  room.status = "approval_pending";
  room.updatedAt = Date.now();

  await saveRoom(code, room);

  return {
    status: 200,
    data: {
      success: true,
      status: room.status,
      room: code,
      token: room.phoneToken,
      message: "Waiting for phone approval"
    }
  };
}

async function approval(body, action) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  const { code, room, role } = auth;

  if (role !== "phone") {
    return {
      status: 403,
      data: { error: "Only phone can approve" }
    };
  }

  if (room.status !== "approval_pending") {
    return {
      status: 409,
      data: { error: "No pending approval" }
    };
  }

  room.status = action === "approve" ? "approved" : "rejected";
  room.updatedAt = Date.now();

  await saveRoom(
    code,
    room,
    action === "reject"
      ? CONFIG.rejectedTTL
      : CONFIG.roomTTL
  );

  return {
    status: 200,
    data: {
      success: true,
      status: room.status
    }
  };
}

async function sendMessage(body) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  const { code, room, role } = auth;

  if (room.status !== "approved") {
    return {
      status: 403,
      data: { error: "Connection not approved" }
    };
  }

  if (!CHANNELS.includes(body.channel)) {
    return {
      status: 400,
      data: { error: "Invalid channel" }
    };
  }

  if (!safeData(body.data)) {
    return {
      status: 413,
      data: { error: "Invalid or oversized message" }
    };
  }

  const recipient = role === "pc" ? "phone" : "pc";
  const key = queueKey(code, recipient);

  const message = {
    id: crypto.randomUUID(),
    channel: body.channel,
    from: role,
    data: body.data,
    timestamp: Date.now()
  };

  await redis.rpush(key, JSON.stringify(message));
  await redis.ltrim(key, -CONFIG.maxQueue, -1);
  await redis.expire(key, CONFIG.roomTTL);

  room.updatedAt = Date.now();
  await saveRoom(code, room);

  return {
    status: 200,
    data: {
      success: true,
      messageId: message.id
    }
  };
}

async function pollMessages(body) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  const { code, room, role } = auth;

  if (room.status !== "approved") {
    return {
      status: 200,
      data: {
        success: true,
        status: room.status,
        messages: []
      }
    };
  }

  const key = queueKey(code, role);

  const result = await redis.lpop(key, CONFIG.maxPoll);
  const rawMessages = Array.isArray(result)
    ? result
    : result
      ? [result]
      : [];

  const messages = rawMessages
    .map(parseRoom)
    .filter(Boolean);

  room.updatedAt = Date.now();
  await saveRoom(code, room);
  await redis.expire(key, CONFIG.roomTTL);

  return {
    status: 200,
    data: {
      success: true,
      status: room.status,
      messages
    }
  };
}

async function roomStatus(body) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  return {
    status: 200,
    data: {
      success: true,
      status: auth.room.status,
      role: auth.role,
      createdAt: auth.room.createdAt,
      updatedAt: auth.room.updatedAt
    }
  };
}

async function heartbeat(body) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  auth.room.updatedAt = Date.now();
  await saveRoom(auth.code, auth.room);

  return {
    status: 200,
    data: {
      success: true,
      status: auth.room.status,
      timestamp: Date.now()
    }
  };
}

async function disconnect(body) {
  const auth = await authenticate(body);

  if (auth.error) {
    return {
      status: auth.status,
      data: { error: auth.error }
    };
  }

  const { code, role } = auth;

  // PC closes the entire room.
  // Phone can only disconnect its own session.
  if (role === "pc") {
    await redis.del(roomKey(code));
    await redis.del(queueKey(code, "pc"));
    await redis.del(queueKey(code, "phone"));
  } else {
    const room = auth.room;
    room.phoneToken = null;
    room.status = "waiting";
    room.updatedAt = Date.now();

    await redis.del(queueKey(code, "phone"));
    await saveRoom(code, room);
  }

  return {
    status: 200,
    data: {
      success: true,
      status: "disconnected"
    }
  };
}

module.exports = async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader(
    "Access-Control-Allow-Methods",
    "GET, POST, OPTIONS"
  );
  res.setHeader(
    "Access-Control-Allow-Headers",
    "Content-Type"
  );

  if (req.method === "OPTIONS") {
    return res.status(204).end();
  }

  if (req.method === "GET") {
    try {
      await redis.ping();

      return json(res, 200, {
        service: "BARA REMOTE RELAY",
        status: "online",
        version: "3.0.0",
        mode: "HTTP polling",
        redis: "connected",
        features: [
          "create",
          "join",
          "approve",
          "reject",
          "send",
          "poll",
          "status",
          "heartbeat",
          "disconnect"
        ]
      });
    } catch {
      return json(res, 503, {
        service: "BARA REMOTE RELAY",
        status: "redis_unavailable"
      });
    }
  }

  if (req.method !== "POST") {
    return json(res, 405, {
      error: "Method not allowed"
    });
  }

  try {
    const body = req.body || {};

    if (
      Buffer.byteLength(JSON.stringify(body), "utf8") >
      CONFIG.maxBody
    ) {
      return json(res, 413, {
        error: "Request too large"
      });
    }

    if (!body || typeof body.action !== "string") {
      return json(res, 400, {
        error: "Missing action"
      });
    }

    let result;

    switch (body.action) {
      case "create":
        result = {
          status: 200,
          data: await createRoom()
        };
        break;

      case "join":
        result = await joinRoom(body);
        break;

      case "approve":
      case "reject":
        result = await approval(body, body.action);
        break;

      case "send":
        result = await sendMessage(body);
        break;

      case "poll":
        result = await pollMessages(body);
        break;

      case "status":
        result = await roomStatus(body);
        break;

      case "heartbeat":
        result = await heartbeat(body);
        break;

      case "disconnect":
        result = await disconnect(body);
        break;

      default:
        return json(res, 400, {
          error: "Unknown action"
        });
    }

    return json(res, result.status, result.data);

  } catch (error) {
    console.error("BARA REMOTE RELAY:", error);

    return json(res, 500, {
      error: "Internal server error"
    });
  }
};

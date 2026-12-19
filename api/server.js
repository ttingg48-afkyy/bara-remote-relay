
"use strict";

const { Redis } = require("@upstash/redis");
const crypto = require("crypto");

const redis = new Redis({
  url: process.env.UPSTASH_REDIS_REST_URL,
  token: process.env.UPSTASH_REDIS_REST_TOKEN
});

const PREFIX = "bara:room:";
const ROOM_TTL = 300;
const MAX_BODY = 16 * 1024;

function response(res, status, data) {
  res.status(status).json(data);
}

function makeCode() {
  return String(crypto.randomInt(100000, 1000000));
}

function getRoomKey(code) {
  return PREFIX + code;
}

module.exports = async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    return res.status(204).end();
  }

  if (req.method === "GET") {
    return response(res, 200, {
      service: "BARA REMOTE RELAY",
      status: "online",
      version: "2.0.0",
      mode: "HTTP API",
      websocket: false
    });
  }

  if (req.method !== "POST") {
    return response(res, 405, {
      error: "Method not allowed"
    });
  }

  try {
    const body = req.body || {};

    if (Buffer.byteLength(JSON.stringify(body)) > MAX_BODY) {
      return response(res, 413, { error: "Payload too large" });
    }

    const action = body.action;

    // CREATE ROOM
    if (action === "create") {
      let code;
      let key;
      let exists;

      for (let i = 0; i < 10; i++) {
        code = makeCode();
        key = getRoomKey(code);
        exists = await redis.exists(key);

        if (!exists) break;
        code = null;
      }

      if (!code) {
        return response(res, 503, { error: "Room unavailable" });
      }

      const pcToken = crypto.randomBytes(24).toString("hex");

      await redis.set(key, {
        status: "waiting",
        pcToken,
        phoneToken: null,
        messages: [],
        createdAt: Date.now()
      }, { ex: ROOM_TTL });

      return response(res, 200, {
        success: true,
        room: code,
        token: pcToken,
        expiresIn: ROOM_TTL
      });
    }

    // JOIN ROOM
    if (action === "join") {
      const code = String(body.room || "");

      if (!/^\d{6}$/.test(code)) {
        return response(res, 400, { error: "Invalid room code" });
      }

      const key = getRoomKey(code);
      const room = await redis.get(key);

      if (!room || room.status !== "waiting" || room.phoneToken) {
        return response(res, 404, { error: "Room unavailable" });
      }

      const phoneToken = crypto.randomBytes(24).toString("hex");

      room.phoneToken = phoneToken;
      room.status = "approval_pending";

      await redis.set(key, room, { ex: ROOM_TTL });

      return response(res, 200, {
        success: true,
        status: "approval_pending",
        phoneToken
      });
    }

    // APPROVE / REJECT
    if (action === "approve" || action === "reject") {
      const code = String(body.room || "");
      const key = getRoomKey(code);
      const room = await redis.get(key);

      if (!room || body.token !== room.phoneToken) {
        return response(res, 403, { error: "Unauthorized" });
      }

      room.status = action === "approve" ? "approved" : "rejected";

      await redis.set(key, room, { ex: ROOM_TTL });

      return response(res, 200, {
        success: true,
        status: room.status
      });
    }

    // SEND MESSAGE
    if (action === "send") {
      const code = String(body.room || "");
      const key = getRoomKey(code);
      const room = await redis.get(key);

      if (!room || room.status !== "approved") {
        return response(res, 403, { error: "Room not approved" });
      }

      const authorized =
        body.token === room.pcToken ||
        body.token === room.phoneToken;

      if (!authorized) {
        return response(res, 403, { error: "Unauthorized" });
      }

      const message = {
        id: crypto.randomUUID(),
        from: body.token === room.pcToken ? "pc" : "phone",
        data: body.data,
        time: Date.now()
      };

      room.messages.push(message);
      room.messages = room.messages.slice(-50);

      await redis.set(key, room, { ex: ROOM_TTL });

      return response(res, 200, {
        success: true,
        id: message.id
      });
    }

    // POLL MESSAGES
    if (action === "poll") {
      const code = String(body.room || "");
      const key = getRoomKey(code);
      const room = await redis.get(key);

      if (!room) {
        return response(res, 404, { error: "Room expired" });
      }

      const authorized =
        body.token === room.pcToken ||
        body.token === room.phoneToken;

      if (!authorized) {
        return response(res, 403, { error: "Unauthorized" });
      }

      const role = body.token === room.pcToken ? "pc" : "phone";

      const messages = room.messages.filter(
        message => message.from !== role
      );

      room.messages = room.messages.filter(
        message => message.from === role
      );

      await redis.set(key, room, { ex: ROOM_TTL });

      return response(res, 200, {
        success: true,
        status: room.status,
        messages
      });
    }

    // DISCONNECT
    if (action === "disconnect") {
      const code = String(body.room || "");
      const key = getRoomKey(code);
      const room = await redis.get(key);

      if (!room) {
        return response(res, 404, { error: "Room not found" });
      }

      if (
        body.token !== room.pcToken &&
        body.token !== room.phoneToken
      ) {
        return response(res, 403, { error: "Unauthorized" });
      }

      await redis.del(key);

      return response(res, 200, {
        success: true,
        status: "disconnected"
      });
    }

    return response(res, 400, {
      error: "Unknown action"
    });

  } catch (error) {
    console.error("BARA REMOTE:", error);

    return response(res, 500, {
      error: "Internal server error"
    });
  }
};

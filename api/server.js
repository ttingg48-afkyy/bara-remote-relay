
"use strict";

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");
const { Redis } = require("@upstash/redis");

const PORT = Number(process.env.PORT || 3000);
const ROOM_TTL = 300;
const MAX_MESSAGE = 64 * 1024;

const redis = process.env.UPSTASH_REDIS_REST_URL &&
              process.env.UPSTASH_REDIS_REST_TOKEN
  ? new Redis({
      url: process.env.UPSTASH_REDIS_REST_URL,
      token: process.env.UPSTASH_REDIS_REST_TOKEN
    })
  : null;

const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({
      service: "BARA REMOTE",
      status: "online",
      redis: Boolean(redis)
    }));
  }

  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_MESSAGE
});

server.on("upgrade", (req, socket, head) => {
  if (req.url !== "/api/server") {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit("connection", ws, req);
  });
});

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function newCode() {
  return String(crypto.randomInt(100000, 1000000));
}

function closeRoom(code) {
  const room = rooms.get(code);
  if (!room) return;

  for (const ws of [room.pc, room.phone]) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.close(1000, "Room closed");
    }
  }

  rooms.delete(code);
}

wss.on("connection", ws => {
  ws.role = null;
  ws.room = null;
  ws.approved = false;

  send(ws, {
    type: "connected",
    service: "BARA REMOTE"
  });

  ws.on("message", async raw => {
    try {
      if (raw.length > MAX_MESSAGE) {
        ws.close(1009, "Message too large");
        return;
      }

      const msg = JSON.parse(raw.toString());

      if (!msg || typeof msg.type !== "string") {
        return send(ws, { type: "error", message: "Invalid message" });
      }

      if (msg.type === "create" && msg.role === "pc") {
        if (ws.role) return;

        let code;
        do {
          code = newCode();
        } while (rooms.has(code));

        rooms.set(code, {
          pc: ws,
          phone: null,
          approved: false,
          created: Date.now()
        });

        ws.role = "pc";
        ws.room = code;

        send(ws, {
          type: "room_created",
          room: code,
          expires_in: ROOM_TTL
        });

        return;
      }

      if (msg.type === "join" && msg.role === "phone") {
        if (ws.role) return;

        const code = String(msg.room || "");
        if (!/^\d{6}$/.test(code)) {
          return send(ws, { type: "error", message: "Invalid room code" });
        }

        const room = rooms.get(code);
        if (!room || room.phone) {
          return send(ws, { type: "error", message: "Room unavailable" });
        }

        room.phone = ws;
        ws.role = "phone";
        ws.room = code;

        send(ws, { type: "approval_required", room: code });
        send(room.pc, { type: "phone_waiting" });
        return;
      }

      const room = rooms.get(ws.room);
      if (!room) {
        return send(ws, { type: "error", message: "Room expired" });
      }

      if (msg.type === "approved" && ws.role === "phone") {
        room.approved = true;
        send(ws, { type: "approved" });
        send(room.pc, { type: "approved" });
        return;
      }

      if (msg.type === "rejected" && ws.role === "phone") {
        send(room.pc, { type: "rejected" });
        send(ws, { type: "rejected" });
        closeRoom(ws.room);
        return;
      }

      if (msg.type === "disconnect") {
        closeRoom(ws.room);
        return;
      }

      if (!room.approved) {
        return send(ws, {
          type: "error",
          message: "Connection not approved"
        });
      }

      if (msg.type === "input" && ws.role === "pc") {
        const event = msg.event;
        if (!["mouse", "key"].includes(event)) return;

        send(room.phone, {
          type: "input",
          event,
          data: msg.data || {}
        });
        return;
      }

      if (msg.type === "frame" && ws.role === "phone") {
        if (typeof msg.data !== "string" ||
            msg.data.length > MAX_MESSAGE / 2) return;

        send(room.pc, {
          type: "frame",
          data: msg.data
        });
      }
    } catch {
      send(ws, { type: "error", message: "Invalid request" });
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.room);
    if (!room) return;

    if (room.pc === ws) {
      send(room.phone, { type: "pc_disconnected" });
      rooms.delete(ws.room);
    } else if (room.phone === ws) {
      room.phone = null;
      room.approved = false;
      send(room.pc, { type: "phone_disconnected" });
    }
  });
});

setInterval(() => {
  const now = Date.now();

  for (const [code, room] of rooms) {
    if (now - room.created > ROOM_TTL * 1000) {
      closeRoom(code);
    }
  }
}, 15000);

server.listen(PORT, () => {
  console.log(`BARA REMOTE listening on ${PORT}`);
});


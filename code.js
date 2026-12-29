const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

// HTTP server for Render /health wake-up check
const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ status: "online", rooms: Object.keys(rooms).length }));
    return;
  }
  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocket.Server({ server });

// rooms[code] = { host: ws, clients: Map<peerId, ws> }
const rooms = {};

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

wss.on("connection", (ws) => {
  ws.roomCode = null;
  ws.peerId = null;
  ws.isHost = false;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (e) {
      return;
    }

    const type = msg.type;

    // 1. Host creates or regenerates a TEAMCODE room
    if (type === "host") {
      const code = String(msg.code || "").trim().toUpperCase();
      if (!code) return;

      // Agar pehle se kisi room ka host tha, to purane code ko move kar do
      if (ws.roomCode && rooms[ws.roomCode] && rooms[ws.roomCode].host === ws) {
        const oldRoom = rooms[ws.roomCode];
        delete rooms[ws.roomCode];
        rooms[code] = oldRoom;
      } else {
        rooms[code] = { host: ws, clients: new Map() };
      }

      ws.roomCode = code;
      ws.peerId = 1;
      ws.isHost = true;
      sendJson(ws, { type: "hosted", code });
      return;
    }

    // 2. Client joins a TEAMCODE room
    if (type === "join") {
      const code = String(msg.code || "").trim().toUpperCase();
      const room = rooms[code];
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        sendJson(ws, { type: "error", message: "TEAMCODE not found!" });
        return;
      }

      const peerId = Math.floor(100000 + Math.random() * 899999);
      ws.roomCode = code;
      ws.peerId = peerId;
      ws.isHost = false;
      room.clients.set(peerId, ws);

      sendJson(ws, { type: "joined", code, peerId });
      sendJson(room.host, { type: "peer_joined", peerId, name: msg.name || "Player" });
      return;
    }

    // 3. Relay game data (names, map, start, positions, shoot, kills, kick)
    if (type === "relay") {
      const room = rooms[ws.roomCode];
      if (!room) return;
      const targetId = msg.to || 0; // 0 = broadcast to everyone else

      const payload = {
        type: "relay",
        from: ws.peerId,
        data: msg.data,
      };

      if (targetId === 0) {
        if (!ws.isHost) sendJson(room.host, payload);
        for (const [id, clientWs] of room.clients.entries()) {
          if (id !== ws.peerId) sendJson(clientWs, payload);
        }
      } else if (targetId === 1) {
        sendJson(room.host, payload);
      } else {
        const target = room.clients.get(targetId);
        if (target) sendJson(target, payload);
      }
      return;
    }

    // 4. Kick a player (Leader only)
    if (type === "kick" && ws.isHost) {
      const room = rooms[ws.roomCode];
      if (!room) return;
      const target = room.clients.get(msg.targetId);
      if (target) {
        sendJson(target, { type: "kicked" });
        target.close();
        room.clients.delete(msg.targetId);
      }
      return;
    }
  });

  ws.on("close", () => {
    const code = ws.roomCode;
    if (!code || !rooms[code]) return;
    const room = rooms[code];

    if (ws.isHost) {
      for (const clientWs of room.clients.values()) {
        sendJson(clientWs, { type: "host_left" });
        clientWs.close();
      }
      delete rooms[code];
    } else {
      room.clients.delete(ws.peerId);
      sendJson(room.host, { type: "peer_left", peerId: ws.peerId });
    }
  });
});

server.listen(PORT, () => {
  console.log(`TDM Relay Server running on port ${PORT}`);
});

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC_ROOM_CODE = "ONLINE_PUBLIC";

// rooms[code] = { host: ws, clients: Map<peerId, ws> }
const rooms = {};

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

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function leaveCurrentRoom(ws) {
  const code = ws.roomCode;
  if (!code || !rooms[code]) return;
  const room = rooms[code];

  if (ws.isHost && room.host === ws) {
    for (const clientWs of room.clients.values()) {
      sendJson(clientWs, { type: "host_left" });
      clientWs.roomCode = null;
      clientWs.peerId = null;
      clientWs.isHost = false;
    }
    delete rooms[code];
    console.log(`[ROOM CLOSED] ${code}`);
  } else if (room.clients.has(ws.peerId)) {
    room.clients.delete(ws.peerId);
    sendJson(room.host, { type: "peer_left", peerId: ws.peerId });
    console.log(`[PEER LEFT] peerId=${ws.peerId} from ${code}`);
  }

  ws.roomCode = null;
  ws.peerId = null;
  ws.isHost = false;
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

    // 1. Host creates or re-registers a private TEAMCODE room
    if (type === "host") {
      const code = String(msg.code || "").trim().toUpperCase();
      if (!code) return;

      leaveCurrentRoom(ws);

      const existing = rooms[code];
      if (existing && existing.clients && existing.clients.size > 0) {
        existing.host = ws;
      } else {
        rooms[code] = { host: ws, clients: new Map() };
      }

      ws.roomCode = code;
      ws.peerId = 1;
      ws.isHost = true;
      sendJson(ws, { type: "hosted", code });
      console.log(`[HOSTED] code=${code}`);
      return;
    }

    // 2. Quick Join (bina code ke) -> Auto ONLINE_PUBLIC room
    if (type === "quick_join") {
      leaveCurrentRoom(ws);

      if (!rooms[PUBLIC_ROOM_CODE] || !rooms[PUBLIC_ROOM_CODE].host || rooms[PUBLIC_ROOM_CODE].host.readyState !== WebSocket.OPEN) {
        rooms[PUBLIC_ROOM_CODE] = { host: ws, clients: new Map() };
        ws.roomCode = PUBLIC_ROOM_CODE;
        ws.peerId = 1;
        ws.isHost = true;
        sendJson(ws, { type: "hosted", code: PUBLIC_ROOM_CODE, isPublic: true });
        console.log(`[PUBLIC HOSTED]`);
      } else {
        const room = rooms[PUBLIC_ROOM_CODE];
        const peerId = Math.floor(100000 + Math.random() * 899999);
        ws.roomCode = PUBLIC_ROOM_CODE;
        ws.peerId = peerId;
        ws.isHost = false;
        room.clients.set(peerId, ws);

        sendJson(ws, { type: "joined", code: PUBLIC_ROOM_CODE, peerId, isPublic: true });
        sendJson(room.host, { type: "peer_joined", peerId, name: msg.name || "Player" });
        console.log(`[PUBLIC JOINED] peerId=${peerId}`);
      }
      return;
    }

    // 3. Join by specific TEAMCODE
    if (type === "join") {
      const code = String(msg.code || "").trim().toUpperCase();
      const room = rooms[code];
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        sendJson(ws, { type: "error", message: "TEAMCODE not found!" });
        console.log(`[JOIN FAILED] code=${code} (not found or host offline)`);
        return;
      }

      leaveCurrentRoom(ws);

      const peerId = Math.floor(100000 + Math.random() * 899999);
      ws.roomCode = code;
      ws.peerId = peerId;
      ws.isHost = false;
      room.clients.set(peerId, ws);

      sendJson(ws, { type: "joined", code, peerId, isPublic: false });
      sendJson(room.host, { type: "peer_joined", peerId, name: msg.name || "Player" });
      console.log(`[JOINED] code=${code} peerId=${peerId}`);
      return;
    }

    // 4. Relay game data
    if (type === "relay") {
      const room = rooms[ws.roomCode];
      if (!room) return;
      const targetId = msg.to || 0;
      const kind = msg.data && msg.data.kind ? msg.data.kind : "unknown";

      const payload = {
        type: "relay",
        from: ws.peerId,
        data: msg.data,
      };

      if (kind === "start") {
        console.log(`[RELAY START] room=${ws.roomCode} from=${ws.peerId} map=${msg.data.map} clients=${room.clients.size}`);
      }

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

    // 5. Kick a player (Leader only)
    if (type === "kick" && ws.isHost) {
      const room = rooms[ws.roomCode];
      if (!room) return;
      const target = room.clients.get(msg.targetId);
      if (target) {
        sendJson(target, { type: "kicked" });
        target.roomCode = null;
        target.peerId = null;
        target.isHost = false;
        room.clients.delete(msg.targetId);
      }
      return;
    }
  });

  ws.on("close", () => {
    leaveCurrentRoom(ws);
  });
});

server.listen(PORT, () => {
  console.log(`TDM Relay Server running on port ${PORT}`);
});

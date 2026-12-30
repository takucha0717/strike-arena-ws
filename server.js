// STRIKE ARENA online battle server
// Rooms with 4-character codes; relays player state / shots / hits between friends.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 10;
const CODE_CHARS = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";

const rooms = new Map(); // code -> { code, map, started, hostId, players: Map<id, player> }
let nextId = 1;

function makeCode() {
  for (let tries = 0; tries < 100; tries++) {
    let code = "";
    for (let i = 0; i < 4; i++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!rooms.has(code)) return code;
  }
  return null;
}

function cleanName(name) {
  const n = String(name || "").trim().slice(0, 12);
  return n || "プレイヤー";
}

function playerList(room) {
  return [...room.players.values()].map((p) => ({
    id: p.id,
    name: p.name,
    character: p.character,
    host: p.id === room.hostId,
  }));
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function broadcast(room, obj, exceptId) {
  for (const p of room.players.values()) {
    if (p.id !== exceptId) send(p.ws, obj);
  }
}

function broadcastPlayers(room) {
  broadcast(room, { type: "players", players: playerList(room), map: room.map });
}

function leaveRoom(player) {
  const room = player.room;
  if (!room) return;
  room.players.delete(player.id);
  player.room = null;
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === player.id) {
    room.hostId = room.players.keys().next().value;
  }
  broadcast(room, { type: "left", id: player.id });
  broadcastPlayers(room);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("STRIKE ARENA online server OK\n");
});

const wss = new WebSocketServer({ server, path: "/ws" });

wss.on("connection", (ws) => {
  const player = { id: nextId++, ws, name: "プレイヤー", character: null, room: null };
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;

    switch (msg.type) {
      case "create": {
        leaveRoom(player);
        const code = makeCode();
        if (!code) { send(ws, { type: "error", message: "部屋を作れませんでした" }); return; }
        const room = {
          code,
          map: typeof msg.map === "string" ? msg.map : null,
          started: false,
          hostId: player.id,
          players: new Map(),
        };
        player.name = cleanName(msg.name);
        player.character = msg.character || null;
        player.room = room;
        room.players.set(player.id, player);
        rooms.set(code, room);
        send(ws, { type: "created", code, id: player.id });
        broadcastPlayers(room);
        break;
      }
      case "join": {
        const code = String(msg.code || "").trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) { send(ws, { type: "error", message: "そのコードの部屋が見つかりません" }); return; }
        if (room.players.size >= MAX_PLAYERS) { send(ws, { type: "error", message: "部屋が満員です" }); return; }
        leaveRoom(player);
        player.name = cleanName(msg.name);
        player.character = msg.character || null;
        player.room = room;
        room.players.set(player.id, player);
        send(ws, { type: "joined", code, id: player.id, map: room.map, players: playerList(room) });
        broadcastPlayers(room);
        if (room.started) {
          // Late joiner drops straight into the running match.
          send(ws, { type: "start", map: room.map, players: playerList(room), startsAt: Date.now() });
        }
        break;
      }
      case "setMap": {
        const room = player.room;
        if (room && room.hostId === player.id && typeof msg.map === "string") {
          room.map = msg.map;
          broadcastPlayers(room);
        }
        break;
      }
      case "setCharacter": {
        const room = player.room;
        if (room) {
          player.character = msg.character || player.character;
          broadcastPlayers(room);
        }
        break;
      }
      case "start": {
        const room = player.room;
        if (room && room.hostId === player.id) {
          room.started = true;
          broadcast(room, {
            type: "start",
            map: room.map,
            players: playerList(room),
            startsAt: Date.now() + 3000,
          });
        }
        break;
      }
      case "state": {
        const room = player.room;
        if (!room) return;
        broadcast(room, {
          type: "state", id: player.id,
          pos: msg.pos, yaw: msg.yaw, pitch: msg.pitch,
          weapon: msg.weapon, view: msg.view, hp: msg.hp, shield: msg.shield, pose: msg.pose, moving: !!msg.moving,
        }, player.id);
        break;
      }
      case "emote": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "emote", id: player.id, emote: msg.emote }, player.id);
        break;
      }
      case "ready": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "ready", id: player.id, ready: !!msg.ready });
        break;
      }
      case "shoot": {
        const room = player.room;
        if (!room) return;
        broadcast(room, {
          type: "shoot", id: player.id,
          weapon: msg.weapon, origin: msg.origin, dir: msg.dir,
        }, player.id);
        break;
      }
      case "skill": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "skill", id: player.id, skill: msg.skill, pos: msg.pos }, player.id);
        break;
      }
      case "hit": {
        const room = player.room;
        if (!room) return;
        const target = room.players.get(msg.targetId);
        if (target && target.id !== player.id) {
          send(target.ws, {
            type: "hit", fromId: player.id,
            damage: msg.damage, weapon: msg.weapon, headshot: !!msg.headshot,
          });
        }
        break;
      }
      case "died": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "died", id: player.id, killerId: msg.killerId || null });
        break;
      }
      case "leave": {
        leaveRoom(player);
        break;
      }
      default:
        break;
    }
  });

  ws.on("close", () => leaveRoom(player));
  ws.on("error", () => leaveRoom(player));
});

// Drop dead connections so rooms do not fill with ghosts.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => {
  console.log(`STRIKE ARENA ws server listening on ${PORT}`);
});

// STRIKE ARENA online battle server
// Rooms with 4-character codes; relays player state / shots / hits between friends.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 10;
const MAX_SPECTATORS = 50;
const CODE_CHARS = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";

const rooms = new Map(); // code -> { code, map, started, hostId, players: Map<id, player> }
const presence = new Map(); // username -> Set<player> currently connected (lobby or room)
let nextId = 1;

function setPresence(player, name) {
  if (player.presenceName && presence.has(player.presenceName)) {
    presence.get(player.presenceName).delete(player);
    if (presence.get(player.presenceName).size === 0) presence.delete(player.presenceName);
  }
  player.presenceName = cleanName(name);
  if (!presence.has(player.presenceName)) presence.set(player.presenceName, new Set());
  presence.get(player.presenceName).add(player);
}

function clearPresence(player) {
  if (player.presenceName && presence.has(player.presenceName)) {
    presence.get(player.presenceName).delete(player);
    if (presence.get(player.presenceName).size === 0) presence.delete(player.presenceName);
  }
  player.presenceName = null;
}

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
    skin: p.skin || null,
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
  if (room.spectators) {
    for (const sp of room.spectators.values()) {
      if (sp.id !== exceptId) send(sp.ws, obj);
    }
  }
}

function globalStats() {
  let inMatch = 0;
  const list = [];
  for (const room of rooms.values()) {
    if (room.started) inMatch += room.players.size;
    if (room.private) continue;
    list.push({
      code: room.code, map: room.map, mode: room.mode || "solo",
      players: room.players.size, spectators: room.spectators ? room.spectators.size : 0,
      started: !!room.started,
      names: [...room.players.values()].map((p) => p.name),
    });
  }
  list.sort((a, b) => (b.started - a.started) || (b.players - a.players));
  return { type: "globalStats", online: wss.clients.size, inMatch, rooms: list.slice(0, 30) };
}

function leaveSpectate(player) {
  const room = player.spectating;
  if (!room) return;
  if (room.spectators) room.spectators.delete(player.id);
  player.spectating = null;
}

function broadcastPlayers(room) {
  broadcast(room, {
    type: "players", players: playerList(room), map: room.map,
    matches: room.matches || 1, mode: room.mode || "solo",
    prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
  });
}

function leaveRoom(player) {
  const room = player.room;
  if (!room) return;
  room.players.delete(player.id);
  player.room = null;
  if (room.players.size === 0) {
    if (room.spectators) {
      for (const sp of room.spectators.values()) { send(sp.ws, { type: "spectateEnded" }); sp.spectating = null; }
      room.spectators.clear();
    }
    rooms.delete(room.code);
    return;
  }
  if (room.hostId === player.id) {
    room.hostId = room.players.keys().next().value;
  }
  broadcast(room, { type: "left", id: player.id });
  broadcastPlayers(room);
}

const leaderboard = new Map(); // name -> {name,kills,wins,matches,xp,level,at}
const reports = []; // {id, at, type, target, reason, detail, reporter, version}
let nextReportId = 1;
const reportRate = new Map(); // ip -> [timestamps]

const server = http.createServer((req, res) => {
  const cors = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
  };
  if (req.method === "OPTIONS") { res.writeHead(204, cors); res.end(); return; }
  if (req.url === "/report" && req.method === "POST") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 20000) req.destroy(); });
    req.on("end", () => {
      let msg;
      try { msg = JSON.parse(body); } catch { res.writeHead(400, cors); res.end('{"ok":false}'); return; }
      const ip = req.socket.remoteAddress || "?";
      const now = Date.now();
      const hits = (reportRate.get(ip) || []).filter((t) => now - t < 3600000);
      if (hits.length >= 20) { res.writeHead(429, { ...cors, "Content-Type": "application/json" }); res.end('{"ok":false,"error":"rate"}'); return; }
      hits.push(now); reportRate.set(ip, hits);
      const type = ["player", "bug", "request"].includes(msg.type) ? msg.type : null;
      const detail = String(msg.detail || "").slice(0, 1000).trim();
      if (!type || !detail) { res.writeHead(400, { ...cors, "Content-Type": "application/json" }); res.end('{"ok":false}'); return; }
      const report = {
        id: nextReportId++, at: new Date().toISOString(), type,
        target: String(msg.target || "").slice(0, 40),
        reason: String(msg.reason || "").slice(0, 60),
        detail,
        reporter: cleanName(msg.reporter),
        version: String(msg.version || "").slice(0, 40),
      };
      reports.push(report);
      if (reports.length > 500) reports.shift();
      console.log("REPORT", JSON.stringify(report));
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, id: report.id }));
    });
    return;
  }
  if (req.url === "/reports" && req.method === "GET") {
    res.writeHead(200, { ...cors, "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, count: reports.length, reports: reports.slice(-200) }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("STRIKE ARENA online server OK\n");
});

const wss = new WebSocketServer({ server, path: "/ws" });

wss.on("connection", (ws) => {
  const player = { id: nextId++, ws, name: "プレイヤー", character: null, room: null, spectating: null, presenceName: null };
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;

    switch (msg.type) {
      case "presence": {
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        break;
      }
      case "friendStatus": {
        const names = Array.isArray(msg.names) ? msg.names.slice(0, 50) : [];
        const friends = names.map((raw) => {
          const name = cleanName(raw);
          const set = presence.get(name);
          let roomCode = null;
          if (set) {
            for (const p of set) {
              if (p !== player && p.room) { roomCode = p.room.code; break; }
            }
          }
          const online = !!set && [...set].some((p) => p !== player);
          return { name, online, roomCode };
        });
        send(ws, { type: "friendStatus", friends });
        break;
      }
      case "settings": {
        const room = player.room;
        if (room && room.hostId === player.id) {
          if (typeof msg.map === "string") room.map = msg.map;
          if (Number.isFinite(msg.matches)) room.matches = Math.max(1, Math.min(10, Math.round(msg.matches)));
          if (msg.mode === "solo" || msg.mode === "team") room.mode = msg.mode;
          if (Number.isFinite(msg.prepSec)) room.prepSec = Math.max(5, Math.min(99, Math.round(msg.prepSec)));
          if (Number.isFinite(msg.matchMin)) room.matchMin = Math.max(5, Math.min(99, Math.round(msg.matchMin)));
          broadcastPlayers(room);
        }
        break;
      }
      case "create": {
        leaveRoom(player);
        const code = makeCode();
        if (!code) { send(ws, { type: "error", message: "部屋を作れませんでした" }); return; }
        const room = {
          code,
          map: typeof msg.map === "string" ? msg.map : null,
          matches: Number.isFinite(msg.matches) ? Math.max(1, Math.min(10, Math.round(msg.matches))) : 1,
          mode: msg.mode === "team" ? "team" : "solo",
          prepSec: Number.isFinite(msg.prepSec) ? Math.max(5, Math.min(99, Math.round(msg.prepSec))) : 30,
          matchMin: Number.isFinite(msg.matchMin) ? Math.max(5, Math.min(99, Math.round(msg.matchMin))) : 5,
          started: false,
          private: !!msg.private,
          password: typeof msg.password === "string" ? msg.password.slice(0, 20) : "",
          hostId: player.id,
          players: new Map(),
          spectators: new Map(),
        };
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        player.character = msg.character || null;
        player.skin = msg.skin || null;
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
        if (room.password && String(msg.password || "") !== room.password) { send(ws, { type: "error", message: "パスワードが違います" }); return; }
        leaveRoom(player);
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        player.character = msg.character || null;
        player.skin = msg.skin || null;
        player.room = room;
        room.players.set(player.id, player);
        send(ws, {
          type: "joined", code, id: player.id, map: room.map,
          matches: room.matches || 1, mode: room.mode || "solo",
          prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
          players: playerList(room),
        });
        broadcastPlayers(room);
        if (room.started) {
          // Late joiner drops straight into the running match.
          send(ws, {
            type: "start", map: room.map, matches: room.matches || 1,
            mode: room.mode || "solo", prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
            players: playerList(room), startsAt: Date.now(),
          });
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
          if (msg.skin !== undefined) player.skin = msg.skin;
          broadcastPlayers(room);
        }
        break;
      }
      case "start": {
        const room = player.room;
        if (room && room.hostId === player.id) {
          if (Number.isFinite(msg.matches)) room.matches = Math.max(1, Math.min(10, Math.round(msg.matches)));
          if (msg.mode === "solo" || msg.mode === "team") room.mode = msg.mode;
          if (typeof msg.map === "string") room.map = msg.map;
          if (Number.isFinite(msg.prepSec)) room.prepSec = Math.max(5, Math.min(99, Math.round(msg.prepSec)));
          if (Number.isFinite(msg.matchMin)) room.matchMin = Math.max(5, Math.min(99, Math.round(msg.matchMin)));
          room.started = true;
          broadcast(room, {
            type: "start",
            map: room.map,
            matches: room.matches || 1,
            mode: room.mode || "solo",
            prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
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
          weapon: msg.weapon, view: msg.view, hp: msg.hp, shield: msg.shield, pose: msg.pose, skin: msg.skin, weaponSkin: msg.weaponSkin, team: msg.team, moving: !!msg.moving,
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
      case "chat": {
        const room = player.room;
        const text = String(msg.text || "").slice(0, 200);
        if (!text) return;
        if (room) broadcast(room, { type: "chat", id: player.id, name: player.name, text });
        else send(ws, { type: "chat", id: player.id, name: player.name, text });
        break;
      }
      case "vote": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "vote", id: player.id, map: msg.map });
        break;
      }
      case "pingMark": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { type: "pingMark", id: player.id, pos: msg.pos }, player.id);
        break;
      }
      case "signal": {
        const room = player.room;
        if (!room) return;
        const target = room.players.get(msg.targetId);
        if (target && target.id !== player.id) {
          send(target.ws, { type: "signal", fromId: player.id, data: msg.data });
        }
        break;
      }
      case "quickMatch": {
        // Join a public waiting room with space, or create one.
        let room = null;
        for (const r of rooms.values()) {
          if (!r.private && !r.password && !r.started && r.players.size < MAX_PLAYERS) { room = r; break; }
        }
        leaveRoom(player); leaveSpectate(player);
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        player.character = msg.character || null;
        player.skin = msg.skin || null;
        if (!room) {
          const code = makeCode();
          if (!code) { send(ws, { type: "error", message: "部屋を作れませんでした" }); return; }
          room = {
            code, map: typeof msg.map === "string" ? msg.map : null,
            matches: 1, mode: msg.mode === "team" ? "team" : "solo",
            prepSec: 30, matchMin: 5, started: false, private: false, password: "",
            hostId: player.id, players: new Map(), spectators: new Map(), quick: true,
          };
          rooms.set(code, room);
        }
        player.room = room;
        room.players.set(player.id, player);
        send(ws, {
          type: "joined", code: room.code, id: player.id, map: room.map,
          matches: room.matches || 1, mode: room.mode || "solo",
          prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
          players: playerList(room), quick: true, host: room.hostId === player.id,
        });
        broadcastPlayers(room);
        break;
      }
      case "submitScore": {
        const name = cleanName(msg.name);
        const cur = leaderboard.get(name) || { name, kills: 0, wins: 0, matches: 0, xp: 0 };
        cur.kills += Math.max(0, Math.min(200, Math.round(msg.kills || 0)));
        cur.wins += msg.win ? 1 : 0;
        cur.matches += 1;
        cur.xp += Math.max(0, Math.min(10000, Math.round(msg.xp || 0)));
        cur.level = Math.floor(Math.sqrt(cur.xp / 100)) + 1;
        cur.at = new Date().toISOString();
        leaderboard.set(name, cur);
        send(ws, { type: "scoreSaved", entry: cur });
        break;
      }
      case "leaderboard": {
        const top = [...leaderboard.values()].sort((a, b) => b.xp - a.xp || b.kills - a.kills).slice(0, 50);
        send(ws, { type: "leaderboard", entries: top });
        break;
      }
      case "globalStats": {
        send(ws, globalStats());
        break;
      }
      case "spectate": {
        const code = String(msg.code || "").trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) { send(ws, { type: "error", message: "その試合が見つかりません" }); return; }
        if (!room.spectators) room.spectators = new Map();
        if (room.spectators.size >= MAX_SPECTATORS) { send(ws, { type: "error", message: "観戦が満員です" }); return; }
        leaveRoom(player);
        leaveSpectate(player);
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        player.spectating = room;
        room.spectators.set(player.id, player);
        send(ws, {
          type: "spectating", code, id: player.id, map: room.map,
          matches: room.matches || 1, mode: room.mode || "solo",
          prepSec: room.prepSec || 30, matchMin: room.matchMin || 5,
          started: !!room.started, players: playerList(room),
        });
        break;
      }
      case "stopSpectate": {
        leaveSpectate(player);
        break;
      }
      case "pingMsg": {
        send(ws, { type: "pongMsg", t: msg.t });
        break;
      }
      case "leave": {
        leaveRoom(player);
        leaveSpectate(player);
        break;
      }
      default:
        break;
    }
  });

  ws.on("close", () => { leaveRoom(player); leaveSpectate(player); clearPresence(player); });
  ws.on("error", () => { leaveRoom(player); leaveSpectate(player); clearPresence(player); });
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

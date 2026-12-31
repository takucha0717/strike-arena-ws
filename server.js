// STRIKE ARENA online battle server
// Rooms with 4-character codes; relays player state / shots / hits between friends.
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 10000;
const SERVER_VERSION = "v19-" + Date.now();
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
  const n = String(name || "").trim().slice(0, 16);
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

function globalStats(includePrivate) {
  let inMatch = 0;
  const list = [];
  for (const room of rooms.values()) {
    if (room.started) inMatch += room.players.size;
    if (room.private && !includePrivate) continue;
    list.push({
      code: room.code, map: room.map, mode: room.mode || "solo",
      players: room.players.size, spectators: room.spectators ? room.spectators.size : 0,
      started: !!room.started, lateJoin: room.lateJoin !== false, private: !!room.private,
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

const bans = new Map(); // key(ip:/name:) -> {until, reason}
const BAN_MS = 24 * 3600 * 1000;
function banKeyCheck(ip, name) {
  const now = Date.now();
  for (const k of ["ip:" + ip, name ? "name:" + name : null]) {
    if (!k) continue;
    const b = bans.get(k);
    if (b && b.until > now) return b;
    if (b) bans.delete(k);
  }
  return null;
}
const accounts = new Map(); // name -> {name, salt, hash, createdAt}
const sessions = new Map(); // tokenHash -> {name, exp}
const leaderboard = new Map(); // name -> {name,kills,wins,matches,xp,level,at}
const reports = []; // {id, at, type, target, reason, detail, reporter, version}
let nextReportId = 1;
const reportRate = new Map(); // ip -> [timestamps]

// --- Persistence (optional): bans / reports / leaderboard survive restarts ---
// Set PERSIST_URL (base URL of the strike-arena-persist Worker) and
// PERSIST_SECRET in the environment. Without them the server runs
// memory-only exactly as before.
const PERSIST_URL = (process.env.PERSIST_URL || "").replace(/\/$/, "");
const PERSIST_SECRET = process.env.PERSIST_SECRET || "";
const persistEnabled = !!(PERSIST_URL && PERSIST_SECRET);
let persistReady = false; // true only after a successful initial load
let persistTimer = null;
let persistSaving = false;
let persistDirty = false;

function serializeState() {
  const now = Date.now();
  return JSON.stringify({
    v: 1,
    savedAt: new Date().toISOString(),
    bans: [...bans.entries()].filter(([, b]) => b && b.until > now),
    reports: reports.slice(-500),
    leaderboard: [...leaderboard.values()],
    accounts: [...accounts.values()],
    sessions: [...sessions.entries()].filter(([, v]) => v && v.exp > now),
    nextReportId,
  });
}

async function persistSaveNow() {
  if (!persistEnabled || !persistReady) return;
  if (persistSaving) { persistDirty = true; return; }
  persistSaving = true;
  try {
    const res = await fetch(PERSIST_URL + "/state", {
      method: "PUT",
      headers: { "content-type": "application/json", "x-secret": PERSIST_SECRET, "user-agent": "strike-arena-server/1.0" },
      body: serializeState(),
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) console.log("PERSIST save failed:", res.status);
  } catch (e) {
    console.log("PERSIST save error:", e && e.message);
  } finally {
    persistSaving = false;
    if (persistDirty) { persistDirty = false; schedulePersistSave(); }
  }
}

function schedulePersistSave() {
  if (!persistEnabled || !persistReady) return;
  if (persistTimer) return;
  persistTimer = setTimeout(() => { persistTimer = null; persistSaveNow(); }, 2000);
  if (persistTimer.unref) persistTimer.unref();
}

async function persistLoad() {
  if (!persistEnabled) { console.log("PERSIST disabled (no PERSIST_URL/PERSIST_SECRET); memory-only mode"); return; }
  try {
    const res = await fetch(PERSIST_URL + "/state", {
      headers: { "x-secret": PERSIST_SECRET, "user-agent": "strike-arena-server/1.0" },
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) throw new Error("HTTP " + res.status);
    const data = await res.json();
    const now = Date.now();
    if (Array.isArray(data.bans)) {
      for (const [k, b] of data.bans) {
        if (typeof k === "string" && b && Number.isFinite(b.until) && b.until > now) {
          bans.set(k, { until: b.until, reason: String(b.reason || "") });
        }
      }
    }
    if (Array.isArray(data.reports)) {
      for (const r of data.reports.slice(-500)) if (r && typeof r === "object") reports.push(r);
    }
    if (Array.isArray(data.leaderboard)) {
      for (const e of data.leaderboard) {
        if (e && typeof e.name === "string") leaderboard.set(e.name, e);
      }
    }
    if (Array.isArray(data.accounts)) {
      for (const a of data.accounts) {
        if (a && typeof a.name === "string" && a.salt && a.hash) accounts.set(a.name, a);
      }
    }
    if (Array.isArray(data.sessions)) {
      for (const [k, v] of data.sessions) {
        if (typeof k === "string" && v && v.exp > now) sessions.set(k, v);
      }
    }
    if (Number.isFinite(data.nextReportId) && data.nextReportId > nextReportId) {
      nextReportId = Math.floor(data.nextReportId);
    }
    persistReady = true;
    console.log(`PERSIST loaded: bans=${bans.size} reports=${reports.length} leaderboard=${leaderboard.size} accounts=${accounts.size}`);
  } catch (e) {
    // Do not save this session: overwriting stored state with an empty
    // in-memory copy would wipe bans/reports/leaderboard.
    console.log("PERSIST load failed (saving disabled this session):", e && e.message);
  }
}

for (const sig of ["SIGTERM", "SIGINT"]) {
  process.on(sig, async () => {
    if (persistTimer) { clearTimeout(persistTimer); persistTimer = null; }
    try { await persistSaveNow(); } catch {}
    process.exit(0);
  });
}

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password), salt, 64).toString("hex");
}
function tokenHash(token) {
  return crypto.createHash("sha256").update(String(token)).digest("hex");
}
function issueToken(name) {
  const token = crypto.randomBytes(32).toString("hex");
  sessions.set(tokenHash(token), { name, exp: Date.now() + 30 * 24 * 3600 * 1000 });
  schedulePersistSave();
  return token;
}
function authName(token) {
  if (!token) return null;
  const sess = sessions.get(tokenHash(token));
  if (!sess || sess.exp <= Date.now()) return null;
  return sess.name;
}
const authRate = new Map();
function authRateOk(ip) {
  const now = Date.now();
  const hits = (authRate.get(ip) || []).filter((t) => now - t < 3600000);
  if (hits.length >= 30) return false;
  hits.push(now); authRate.set(ip, hits);
  return true;
}
function playersOnline() {
  let n = 0;
  for (const set of presence.values()) n += set.size;
  return n;
}
const server = http.createServer((req, res) => {
  if (req.method === "POST" && req.url === "/admin/unban") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 10000) req.destroy(); });
    req.on("end", () => {
      let msg = {};
      try { msg = JSON.parse(body || "{}"); } catch (e) {}
      const secret = process.env.PERSIST_SECRET || "";
      if (!secret || msg.secret !== secret) { res.writeHead(401, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false })); }
      const cleared = bans.size;
      bans.clear();
      schedulePersistSave();
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, cleared }));
    });
    return;
  }
  if (req.method === "POST" && req.url === "/admin/users") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 10000) req.destroy(); });
    req.on("end", () => {
      let msg = {};
      try { msg = JSON.parse(body || "{}"); } catch (e) {}
      const secret = process.env.PERSIST_SECRET || "";
      if (!secret || msg.secret !== secret) { res.writeHead(401, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false })); }
      const users = [...accounts.values()].map(a => a.name).sort((x, y) => x.toLowerCase().localeCompare(y.toLowerCase()));
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, count: users.length, users }));
    });
    return;
  }
  if (req.method === "POST" && req.url === "/admin/reset-password") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 10000) req.destroy(); });
    req.on("end", () => {
      let msg = {};
      try { msg = JSON.parse(body || "{}"); } catch (e) {}
      const secret = process.env.PERSIST_SECRET || "";
      if (!secret || msg.secret !== secret) { res.writeHead(401, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false })); }
      const name = String(msg.name || "");
      const acc = accounts.get(name);
      if (!acc) { res.writeHead(404, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false, error: "not_found" })); }
      const newPassword = crypto.randomBytes(6).toString("base64url");
      acc.salt = crypto.randomBytes(16).toString("hex");
      acc.hash = hashPassword(newPassword, acc.salt);
      for (const [th, sess] of sessions) if (sess.name === name) sessions.delete(th);
      schedulePersistSave();
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, name, newPassword }));
    });
    return;
  }
  if (req.method === "POST" && req.url === "/admin/rename-user") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 10000) req.destroy(); });
    req.on("end", () => {
      let msg = {};
      try { msg = JSON.parse(body || "{}"); } catch (e) {}
      const secret = process.env.PERSIST_SECRET || "";
      if (!secret || msg.secret !== secret) { res.writeHead(401, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false })); }
      const oldName = String(msg.oldName || "");
      const newName = String(msg.newName || "");
      const acc = accounts.get(oldName);
      if (!acc) { res.writeHead(404, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false, error: "not_found" })); }
      for (const existing of accounts.keys()) { if (existing !== oldName && existing.toLowerCase() === newName.toLowerCase()) { res.writeHead(409, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false, error: "exists" })); } }
      accounts.delete(oldName);
      acc.name = newName;
      acc.renamedAt = new Date().toISOString();
      accounts.set(newName, acc);
      for (const v of sessions.values()) if (v.name === oldName) v.name = newName;
      const lb = leaderboard.get(oldName);
      if (lb) { leaderboard.delete(oldName); lb.name = newName; leaderboard.set(newName, lb); }
      schedulePersistSave();
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, name: newName }));
    });
    return;
  }
  if (req.method === "POST" && req.url === "/admin/reload") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 10000) req.destroy(); });
    req.on("end", () => {
      let msg = {};
      try { msg = JSON.parse(body || "{}"); } catch (e) {}
      const secret = process.env.PERSIST_SECRET || "";
      if (!secret || msg.secret !== secret) { res.writeHead(401, { "content-type": "application/json" }); return res.end(JSON.stringify({ ok: false })); }
      let count = 0;
      wss.clients.forEach((client) => { if (client.readyState === 1) { client.send(JSON.stringify({ type: "forceReload" })); count++; } });
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, sent: count }));
    });
    return;
  }
  const cors = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
  };
  if (req.method === "OPTIONS") { res.writeHead(204, cors); res.end(); return; }
  if (["/register", "/login", "/logout", "/me", "/account/delete", "/account/data", "/account/data/get", "/account/rename"].includes(req.url) && req.method === "POST") {
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 20000) req.destroy(); });
    req.on("end", () => {
      let msg;
      try { msg = JSON.parse(body); } catch { res.writeHead(400, { ...cors, "Content-Type": "application/json" }); res.end('{"ok":false,"error":"bad"}'); return; }
      const ip = req.socket.remoteAddress || "?";
      const reply = (code, obj) => { res.writeHead(code, { ...cors, "Content-Type": "application/json; charset=utf-8" }); res.end(JSON.stringify(obj)); };
      if (req.url === "/me") {
        const name = authName(msg.token);
        if (!name) return reply(401, { ok: false, error: "not_logged_in" });
        const acc0 = accounts.get(name);
        return reply(200, { ok: true, name, entry: leaderboard.get(name) || null, data: (acc0 && acc0.data) || null });
      }
      if (req.url === "/account/data") {
        const myName = authName(msg.token);
        if (!myName) return reply(401, { ok: false, error: "not_logged_in" });
        const acc = accounts.get(myName);
        if (!acc) return reply(404, { ok: false, error: "not_found" });
        const data = msg.data;
        if (!data || typeof data !== "object" || JSON.stringify(data).length > 200000) return reply(400, { ok: false, error: "data" });
        acc.data = data;
        acc.dataUpdatedAt = new Date().toISOString();
        schedulePersistSave();
        return reply(200, { ok: true, updatedAt: acc.dataUpdatedAt });
      }
      if (req.url === "/account/data/get") {
        const myName = authName(msg.token);
        if (!myName) return reply(401, { ok: false, error: "not_logged_in" });
        const acc = accounts.get(myName);
        return reply(200, { ok: true, data: (acc && acc.data) || null, updatedAt: (acc && acc.dataUpdatedAt) || null });
      }
      if (req.url === "/logout") {
        if (msg.token) { sessions.delete(tokenHash(msg.token)); schedulePersistSave(); }
        return reply(200, { ok: true });
      }
      if (!authRateOk(ip)) return reply(429, { ok: false, error: "rate" });
      const name = cleanName(msg.name);
      const password = String(msg.password || "");
      if (req.url === "/register") {
        if (!name || name.length < 2 || name.length > 16 || !/^[A-Za-z0-9_\-•.]+$/.test(name)) return reply(400, { ok: false, error: "name" });
        if (password.length < 6 || password.length > 72) return reply(400, { ok: false, error: "password" });
        const lowerName = name.toLowerCase();
        for (const existing of accounts.keys()) { if (existing.toLowerCase() === lowerName) return reply(409, { ok: false, error: "exists" }); }
        const salt = crypto.randomBytes(16).toString("hex");
        accounts.set(name, { name, salt, hash: hashPassword(password, salt), createdAt: new Date().toISOString() });
        const token = issueToken(name);
        schedulePersistSave();
        return reply(200, { ok: true, name, token });
      }
      if (req.url === "/login") {
        const acc = accounts.get(name);
        if (!acc) return reply(401, { ok: false, error: "not_found" });
        const hash = hashPassword(password, acc.salt);
        if (!crypto.timingSafeEqual(Buffer.from(hash), Buffer.from(acc.hash))) return reply(401, { ok: false, error: "wrong_password" });
        const token = issueToken(name);
        return reply(200, { ok: true, name, token, entry: leaderboard.get(name) || null, data: acc.data || null });
      }
      if (req.url === "/account/rename") {
        const myName = authName(msg.token);
        if (!myName) return reply(401, { ok: false, error: "not_logged_in" });
        const newName = String(msg.newName || "").trim();
        if (!/^[A-Za-z0-9_\-•.]{2,16}$/.test(newName)) return reply(400, { ok: false, error: "name" });
        const lowerNew = newName.toLowerCase();
        for (const existing of accounts.keys()) { if (existing !== myName && existing.toLowerCase() === lowerNew) return reply(409, { ok: false, error: "exists" }); }
        const acc = accounts.get(myName);
        if (!acc) return reply(404, { ok: false, error: "not_found" });
        const forced = !/^[A-Za-z0-9_\-•.]+$/.test(myName);
        if (!forced && acc.renamedAt && Date.now() - Date.parse(acc.renamedAt) < 30 * 24 * 3600 * 1000) {
          return reply(429, { ok: false, error: "rename_cooldown", nextRenameAt: new Date(Date.parse(acc.renamedAt) + 30 * 24 * 3600 * 1000).toISOString() });
        }
        acc.renamedAt = new Date().toISOString();
        accounts.delete(myName);
        acc.name = newName;
        accounts.set(newName, acc);
        for (const v of sessions.values()) if (v.name === myName) v.name = newName;
        const lb = leaderboard.get(myName);
        if (lb) { leaderboard.delete(myName); lb.name = newName; leaderboard.set(newName, lb); }
        schedulePersistSave();
        return reply(200, { ok: true, name: newName });
      }
      if (req.url === "/account/delete") {
        const myName = authName(msg.token);
        if (!myName) return reply(401, { ok: false, error: "not_logged_in" });
        const acc = accounts.get(myName);
        if (!acc || hashPassword(password, acc.salt) !== acc.hash) return reply(401, { ok: false, error: "wrong_password" });
        accounts.delete(myName);
        for (const [k, v] of sessions) if (v.name === myName) sessions.delete(k);
        schedulePersistSave();
        return reply(200, { ok: true });
      }
      return reply(404, { ok: false });
    });
    return;
  }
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
      const detail = String(msg.detail || "").trim();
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
      schedulePersistSave();
      console.log("REPORT", JSON.stringify(report));
      res.writeHead(200, { ...cors, "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, id: report.id }));
    });
    return;
  }
  if (req.url === "/status" && req.method === "GET") {
    res.writeHead(200, { ...cors, "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, maintenance: false, version: SERVER_VERSION, online: playersOnline(), inMatch: globalStats().inMatch, rooms: rooms.size, at: new Date().toISOString() }));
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

wss.on("connection", (ws, req) => {
  const ip = (req && req.socket && req.socket.remoteAddress) || "?";
  const player = { id: nextId++, ws, name: "プレイヤー", character: null, room: null, spectating: null, presenceName: null, ip,
    ac: { strikes: [], lastPos: null, lastT: 0, shots: [], totalShots: 0, hits: 0, headshots: 0 } };
  function banPlayer(reason) {
    const until = Date.now() + BAN_MS;
    bans.set("ip:" + player.ip, { until, reason });
    if (player.name) bans.set("name:" + player.name, { until, reason });
    schedulePersistSave();
    console.log("BAN", player.name, player.ip, reason);
    if (player.room) broadcast(player.room, { type: "banned", id: player.id, name: player.name, reason });
    send(ws, { type: "banned", reason, until });
    leaveRoom(player); leaveSpectate(player);
    try { ws.close(4001, "banned"); } catch {}
  }
  function strike(reason, weight = 1) {
    const now = Date.now();
    player.ac.strikes = player.ac.strikes.filter((t) => now - t.at < 30000);
    for (let i = 0; i < weight; i++) player.ac.strikes.push({ at: now, reason });
    if (player.ac.strikes.length >= 5) { banPlayer(reason); return true; }
    return false;
  }
  function requireLogin(msg) {
    const name = authName(msg && msg.token);
    if (!name) { send(ws, { type: "error", message: "ログインが必要です", code: "login_required" }); return null; }
    if (!/^[A-Za-z0-9_\-•.]+$/.test(name)) { send(ws, { type: "error", message: "ユーザーネームを半角英数字に変更してください", code: "rename_required" }); return null; }
    return name;
  }
  function checkBanned(name) {
    const b = banKeyCheck(player.ip, name || player.name);
    if (b) { send(ws, { type: "banned", reason: b.reason, until: b.until }); try { ws.close(4001, "banned"); } catch {} return true; }
    return false;
  }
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
      case "friendNotify": {
        const target = cleanName(msg.to);
        const set = presence.get(target);
        if (set) {
          for (const p of set) {
            if (p !== player) send(p.ws, { type: "friendAdded", from: player.name || cleanName(msg.from) });
          }
        }
        break;
      }
      case "homeInvite":
      case "homeInviteAccept":
      case "homeInviteDecline":
      case "friendRequest":
      case "friendAccept":
      case "friendDecline": {
        const target = cleanName(msg.to);
        const set = presence.get(target);
        if (set) {
          for (const p of set) {
            if (p !== player) send(p.ws, { type: msg.type, from: player.name || cleanName(msg.from) });
          }
        }
        break;
      }
      case "globalChat": {
        const text = String(msg.text || "").slice(0, 200).trim();
        if (!text) return;
        const now = Date.now();
        if (now - (player.ac.lastGlobalChat || 0) < 1000) return;
        player.ac.lastGlobalChat = now;
        const out = JSON.stringify({ type: "globalChat", from: player.name || cleanName(msg.from), text, at: now });
        for (const set of presence.values()) {
          for (const p of set) { try { p.ws.send(out); } catch {} }
        }
        break;
      }
      case "settings": {
        const room = player.room;
        if (room && room.hostId === player.id) {
          if (typeof msg.map === "string") room.map = msg.map;
          if (Number.isFinite(msg.matches)) room.matches = Math.max(1, Math.min(10, Math.round(msg.matches)));
          if (msg.mode === "solo" || msg.mode === "team" || msg.mode === "bomb" || msg.mode === "car") room.mode = msg.mode;
          if (Number.isFinite(msg.prepSec)) room.prepSec = Math.max(5, Math.min(99, Math.round(msg.prepSec)));
          if (Number.isFinite(msg.matchMin)) room.matchMin = Math.max(5, Math.min(99, Math.round(msg.matchMin)));
          if (typeof msg.lateJoin === "boolean") room.lateJoin = msg.lateJoin;
          if (typeof msg.allowMidJoin === "boolean") room.lateJoin = msg.allowMidJoin;
          broadcastPlayers(room);
        }
        break;
      }
      case "create": {
        const accountName = requireLogin(msg); if (!accountName) return;
        msg.name = accountName;
        if (checkBanned(cleanName(msg.name))) return;
        leaveRoom(player);
        let code = String(msg.code || "").trim().toUpperCase();
        if (!/^[A-Z0-9]{4}$/.test(code) || rooms.has(code)) code = makeCode();
        if (!code) { send(ws, { type: "error", message: "部屋を作れませんでした" }); return; }
        const room = {
          code,
          map: typeof msg.map === "string" ? msg.map : null,
          matches: Number.isFinite(msg.matches) ? Math.max(1, Math.min(10, Math.round(msg.matches))) : 1,
          mode: (msg.mode === "team" || msg.mode === "bomb" || msg.mode === "car") ? msg.mode : "solo",
          prepSec: Number.isFinite(msg.prepSec) ? Math.max(5, Math.min(99, Math.round(msg.prepSec))) : 30,
          matchMin: Number.isFinite(msg.matchMin) ? Math.max(5, Math.min(99, Math.round(msg.matchMin))) : 5,
          started: false,
          lateJoin: msg.lateJoin !== false && msg.allowMidJoin !== false,
          home: !!msg.home,
          maxPlayers: Number.isFinite(msg.maxPlayers) ? Math.max(2, Math.min(MAX_PLAYERS, Math.round(msg.maxPlayers))) : MAX_PLAYERS,
          private: !!msg.private || msg.public === false,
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
        const accountName = requireLogin(msg); if (!accountName) return;
        msg.name = accountName;
        if (checkBanned(cleanName(msg.name))) return;
        const code = String(msg.code || "").trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) { send(ws, { type: "error", message: "そのコードの部屋が見つかりません" }); return; }
        if (room.players.size >= (room.maxPlayers || MAX_PLAYERS)) { send(ws, { type: "error", message: "部屋が満員です" }); return; }
        if (room.password && String(msg.password || "") !== room.password) { send(ws, { type: "error", message: "パスワードが違います" }); return; }
        if (room.started && room.lateJoin === false) { send(ws, { type: "error", message: "この部屋は途中参戦できません（観戦はできます）", code: "late_join_off" }); return; }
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
          if (msg.mode === "solo" || msg.mode === "team" || msg.mode === "bomb" || msg.mode === "car") room.mode = msg.mode;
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
        // Anti-cheat: impossible HP/shield, flight, sustained teleport-speed.
        if ((Number.isFinite(msg.hp) && msg.hp > 200) || (Number.isFinite(msg.shield) && msg.shield > 100)) {
          if (strike("不正なHP/シールド値", 3)) return;
        }
        const p = Array.isArray(msg.pos) ? { x: msg.pos[0], y: msg.pos[1], z: msg.pos[2] }
          : (msg.pos && typeof msg.pos === "object" ? msg.pos : null);
        if (p && [p.x, p.y, p.z].every(Number.isFinite)) {
          const now = Date.now();
          if (p.y > 220) { if (strike("飛行（異常な高度）")) return; }
          if (player.ac.lastPos && now - player.ac.lastT > 50) {
            const d = Math.hypot(p.x - player.ac.lastPos.x, p.z - player.ac.lastPos.z);
            const speed = d / ((now - player.ac.lastT) / 1000);
            // Normal sprint/slide/portal/respawn can spike once; repeated
            // sustained impossible speed is treated as a speed hack.
            if (speed > 45 && d > 10 && now > (player.ac.teleportGraceUntil || 0)) {
              // Portal/dash/respawn teleports are exempt; only sustained
              // repeated impossible speed counts as a speed hack.
              player.ac.speedViolations = (player.ac.speedViolations || 0) + 1;
              if (player.ac.speedViolations >= 3) { player.ac.speedViolations = 0; if (strike("スピードハック（異常な移動速度）")) return; }
            } else if (speed <= 45) {
              player.ac.speedViolations = 0;
            }
          }
          player.ac.lastPos = { x: p.x, y: p.y, z: p.z };
          player.ac.lastT = now;
        }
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
        const nowS = Date.now();
        player.ac.shots = player.ac.shots.filter((t) => nowS - t < 1000);
        player.ac.shots.push(nowS);
        player.ac.totalShots++;
        if (player.ac.shots.length > 30) { if (strike("連射ハック（異常な発射速度）")) return; }
        broadcast(room, {
          type: "shoot", id: player.id,
          weapon: msg.weapon, origin: msg.origin, dir: msg.dir,
        }, player.id);
        break;
      }
      case "skill": {
        const room = player.room;
        if (!room) return;
        player.ac.teleportGraceUntil = Date.now() + 3000;
        player.ac.lastPos = null;
        broadcast(room, { type: "skill", id: player.id, skill: msg.skill, pos: msg.pos }, player.id);
        break;
      }
      case "bombState":
      case "carState":
      case "bombPlant":
      case "bombDefuse":
      case "bombChan":
      case "bombRound":
      case "homeEmote":
      case "potionPickup":
      case "weaponDrop":
      case "weaponPickup":
      case "customSkin":
      case "resume": {
        const room = player.room;
        if (!room) return;
        broadcast(room, { ...msg, id: player.id }, player.id);
        break;
      }
      case "hit": {
        const room = player.room;
        if (!room) return;
        if (!Number.isFinite(msg.damage) || msg.damage <= 0 || msg.damage > 150) {
          if (strike("不正なダメージ値", 2)) return;
          return;
        }
        // AI aimbot heuristics: near-perfect accuracy / headshot ratio
        // over a large sample is not humanly plausible.
        player.ac.hits++;
        if (msg.headshot) player.ac.headshots++;
        if (player.ac.hits >= 25 && player.ac.headshots / player.ac.hits >= 0.92) {
          banPlayer("AIエイム（異常なヘッドショット率）"); return;
        }
        if (player.ac.totalShots >= 40 && player.ac.hits / player.ac.totalShots >= 0.97) {
          banPlayer("AIエイム（異常な命中率）"); return;
        }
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
        const accountName = requireLogin(msg); if (!accountName) return;
        msg.name = accountName;
        if (checkBanned(cleanName(msg.name))) return;
        // Join a public waiting room with space, or create one.
        let room = null;
        const wantRanked = !!msg.ranked;
        const myRank = Number.isFinite(msg.rank) ? msg.rank : 0;
        let bestDiff = 99;
        for (const r of rooms.values()) {
          if (r.private || r.password || r.started || r.players.size >= MAX_PLAYERS) continue;
          if (!!r.ranked !== wantRanked) continue;
          if (wantRanked) {
            const diff = Math.abs((r.rank || 0) - myRank);
            if (diff < bestDiff) { bestDiff = diff; room = r; }
          } else { room = r; break; }
        }
        leaveRoom(player); leaveSpectate(player);
        player.name = cleanName(msg.name);
        setPresence(player, player.name);
        player.character = msg.character || null;
        player.skin = msg.skin || null;
        if (!room) {
          let code = String(msg.code || "").trim().toUpperCase();
        if (!/^[A-Z0-9]{4}$/.test(code) || rooms.has(code)) code = makeCode();
          if (!code) { send(ws, { type: "error", message: "部屋を作れませんでした" }); return; }
          room = {
            code, map: typeof msg.map === "string" ? msg.map : null,
            matches: 1, mode: (msg.mode === "team" || msg.mode === "bomb" || msg.mode === "car") ? msg.mode : "solo",
            prepSec: 30, matchMin: 5, started: false, private: false, password: "",
            hostId: player.id, players: new Map(), spectators: new Map(), quick: true, ranked: wantRanked, rank: myRank,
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
        schedulePersistSave();
        send(ws, { type: "scoreSaved", entry: cur });
        break;
      }
      case "leaderboard": {
        const top = [...leaderboard.values()].sort((a, b) => b.xp - a.xp || b.kills - a.kills).slice(0, 50);
        send(ws, { type: "leaderboard", entries: top });
        break;
      }
      case "globalStats": {
        const gsName = msg.token ? authName(msg.token) : null;
        send(ws, globalStats(gsName === "Official_Taku"));
        break;
      }
      case "spectate": {
        if (!requireLogin(msg)) return;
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

persistLoad().finally(() => {
  server.listen(PORT, () => {
    console.log(`STRIKE ARENA ws server listening on ${PORT}`);
  });
});

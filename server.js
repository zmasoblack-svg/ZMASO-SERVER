// خادم الإشارة: يربط اللاعبين داخل الغروبات (الصوت نفسه يمر مباشرة بين الأجهزة)
const http = require("http");
const { WebSocketServer } = require("ws");
const fs = require("fs"), path = require("path");
const PUB = __dirname;
const ALLOWED = new Set(["/index.html", "/manifest.json", "/icon-192.png", "/icon-512.png"]);
const MIME = { ".html": "text/html; charset=utf-8", ".json": "application/json", ".png": "image/png" };
const srv = http.createServer((q, r) => {
  let p = "/";
  try { p = decodeURIComponent((q.url || "/").split("?")[0]); } catch (e) {}
  if (p === "/") p = "/index.html";
  if (!ALLOWED.has(p)) { r.statusCode = 404; return r.end("not found"); }
  const f = path.normalize(path.join(PUB, p));
  if (!f.startsWith(PUB)) { r.statusCode = 403; return r.end(); }
  fs.readFile(f, (e, d) => {
    if (e) { r.statusCode = 404; return r.end("not found"); }
    r.setHeader("Content-Type", MIME[path.extname(f)] || "application/octet-stream");
    r.end(d);
  });
});
const wss = new WebSocketServer({ server: srv });
const rooms = new Map(); // code -> Map(id -> ws)
let n = 0;
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const newCode = () => {
  let c;
  do { c = String(Math.floor(Math.random() * 1e6)).padStart(6, "0"); } while (rooms.has(c));
  return c;
};
function leave(ws) {
  const room = rooms.get(ws.code);
  if (!room) return;
  room.delete(ws.id);
  room.forEach(p => send(p, { t: "peer-left", id: ws.id }));
  if (!room.size) rooms.delete(ws.code);
  ws.code = null;
}
wss.on("connection", ws => {
  ws.id = "p" + (++n);
  ws.code = null;
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "join" && !ws.code) {
      const code = m.create ? newCode() : String(m.code || "");
      if (!/^\d{6}$/.test(code)) return send(ws, { t: "error", msg: "الكود غير صحيح" });
      if (!m.create && !rooms.has(code)) return send(ws, { t: "error", msg: "هذا القروب غير موجود" });
      if (!rooms.has(code)) rooms.set(code, new Map());
      const room = rooms.get(code);
      if (room.size >= 8) return send(ws, { t: "error", msg: "القروب ممتلئ (8 كحد أقصى)" });
      ws.name = String(m.name || "لاعب").slice(0, 20);
      ws.photo = /^data:image\/jpeg;base64,[A-Za-z0-9+\/=]+$/.test(m.photo || "") && m.photo.length < 6000 ? m.photo : "";
      ws.code = code;
      const peers = [...room.values()].map(p => ({ id: p.id, name: p.name, photo: p.photo }));
      room.set(ws.id, ws);
      send(ws, { t: "joined", id: ws.id, code, peers });
      peers.forEach(p => send(room.get(p.id), { t: "peer-joined", id: ws.id, name: ws.name, photo: ws.photo }));
    } else if (m.t === "sig" && ws.code) {
      const to = rooms.get(ws.code)?.get(m.to);
      if (to) send(to, { t: "sig", from: ws.id, data: m.data });
    } else if (m.t === "leave") leave(ws);
  });
  ws.on("close", () => leave(ws));
});
srv.listen(process.env.PORT || 8080, () => console.log("listening"));

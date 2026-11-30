#!/usr/bin/env node
// iOS Cloud Phone server — zero dependencies, runs on a GitHub macOS runner.
// Serves the web UI, streams iOS Simulator screenshots (JPEG frames over WebSocket)
// and forwards touch / keyboard / button input to the simulator through idb.
import http from 'node:http';
import { spawn, execFile } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const PORT = +process.env.PORT || 8787;
const KEY = process.env.ACCESS_KEY || crypto.randomBytes(18).toString('base64url');
const UDID = process.env.SIM_UDID || 'booted';
const IDB = process.env.IDB_BIN || path.join(process.env.HOME || '/Users/runner', '.local/bin', 'idb');
const MAX_EDGE = +process.env.MAX_EDGE || 0;            // 0 = full resolution
const FPS_TARGET = Math.min(12, Math.max(1, +process.env.FPS_TARGET || 6));
const WORK = process.env.WORK_DIR || '/tmp/ioscloud';
const SHOT = path.join(WORK, `shot-${process.pid}.jpg`);
const SHOT_SMALL = path.join(WORK, `shot-${process.pid}-s.jpg`);
const PUBLIC_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), 'public');
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---------- helpers ----------
function run(cmd, args, timeoutMs = 15000) {
  return new Promise((resolve, reject) => {
    execFile(cmd, args, { timeout: timeoutMs, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) reject(new Error(`${path.basename(cmd)} ${args.slice(0, 3).join(' ')} -> ${(stderr || err.message || '').toString().trim().slice(0, 200)}`));
      else resolve(stdout.toString());
    });
  });
}

async function deviceInfo() {
  const info = { udid: UDID, name: 'iPhone', runtime: 'iOS', points: [402, 874], pixels: [1206, 2622] };
  try {
    const j = JSON.parse(await run('xcrun', ['simctl', 'list', 'devices', '-j']));
    for (const [rt, devices] of Object.entries(j.devices)) {
      const d = devices.find(x => x.udid === UDID || (UDID === 'booted' && x.state === 'Booted'));
      if (d) { info.name = d.name; info.udid = d.udid; info.runtime = rt.split('.').pop(); info.type = d.deviceTypeIdentifier; break; }
    }
    const types = JSON.parse(await run('xcrun', ['simctl', 'list', 'devicetypes', '-j'])).devicetypes;
    const t = types.find(x => x.identifier === info.type);
    if (t) info.model = t.name;
  } catch (e) { log('device info:', e.message); }
  return info;
}

// ---------- minimal WebSocket (server side) ----------
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const wsAccept = key => crypto.createHash('sha1').update(key + GUID).digest('base64');
function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) header = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { header = Buffer.alloc(4); header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([header, payload]);
}
class WSConn {
  constructor(socket) {
    this.socket = socket; this.buf = Buffer.alloc(0); this.alive = true;
    socket.setNoDelay(true);
    socket.on('data', d => this.onData(d));
    socket.on('close', () => { this.alive = false; this.onclose?.(); });
    socket.on('error', () => {});
  }
  raw(op, payload) { if (this.alive && this.socket.writable) this.socket.write(encodeFrame(op, payload)); }
  sendText(obj) { this.raw(1, Buffer.from(JSON.stringify(obj))); }
  sendBinary(buf) { this.raw(2, buf); }
  get buffered() { return this.socket.writableLength; }
  close(code = 1000, reason = '') {
    const p = Buffer.alloc(2 + Buffer.byteLength(reason)); p.writeUInt16BE(code, 0); p.write(reason, 2);
    this.raw(8, p); setTimeout(() => this.socket.destroy(), 300);
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1];
      const opcode = b0 & 0x0f, masked = !!(b1 & 0x80);
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > (1 << 20)) { this.close(1009, 'too big'); return; }
      const mask = masked ? this.buf.subarray(off, off + 4) : null; if (masked) off += 4;
      if (this.buf.length < off + len) return;
      const payload = Buffer.from(this.buf.subarray(off, off + len));
      this.buf = this.buf.subarray(off + len);
      if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      if (opcode === 8) { this.close(1000); return; }
      if (opcode === 9) { this.raw(10, payload); continue; }
      if (opcode === 10) { this.alive = true; continue; }
      if (opcode === 1 || opcode === 2) this.onmessage?.(payload, opcode === 2);
    }
  }
}

// ---------- state ----------
const clients = new Set();
let lastFrame = null, lastFrameTs = 0, seq = 0, fpsEMA = 0, shotMs = 0;
const info = await deviceInfo();
const KEYS = { enter: 40, backspace: 42, space: 44, escape: 41, delete: 46, tab: 43, up: 82, down: 81, left: 80, right: 79 };
const BUTTONS = { home: 'HOME', lock: 'LOCK', volumeup: 'VOLUME_UP', volumedown: 'VOLUME_DOWN' };
const APPS = {
  safari: 'com.apple.mobilesafari', settings: 'com.apple.Preferences', photos: 'com.apple.mobileslideshow', camera: 'com.apple.camera',
  mail: 'com.apple.mobilemail', maps: 'com.apple.Maps', music: 'com.apple.Music', messages: 'com.apple.MobileSMS', calendar: 'com.apple.MobileCal',
  calculator: 'com.apple.calculator', appstore: 'com.apple.AppStore', clock: 'com.apple.mobiletimer', notes: 'com.apple.mobilenotes',
  reminders: 'com.apple.reminders', weather: 'com.apple.weather', news: 'com.apple.news', health: 'com.apple.Health', files: 'com.apple.DocumentsApp',
  facetime: 'com.apple.avconferences', phone: 'com.apple.mobilephone', contacts: 'com.apple.MobileAddressBook', wallet: 'com.apple.Passbook',
  books: 'com.apple.iBooks', podcasts: 'com.apple.podcasts', tv: 'com.apple.tv', stocks: 'com.apple.stocks', home: 'com.apple.Home',
  memos: 'com.apple.VoiceMemos', translate: 'com.apple.Translate', freeform: 'com.apple.freeform', journal: 'com.apple.Journal'
};

let idbQueue = Promise.resolve();
function idb(args, timeoutMs = 30000) {
  const job = idbQueue.then(() => run(IDB, [...args, '--udid', info.udid], timeoutMs));
  idbQueue = job.catch(() => {});
  return job;
}
const SHOT_PNG = SHOT.replace(/\.jpg$/, '.png');
// fast path: screenshot via the persistent idb companion (registered by the workflow) —
// avoids simctl's per-call cold IMConnection which can take 5-14s on these runners.
async function captureShot() {
  try {
    await run(IDB, ['screenshot', SHOT_PNG, '--udid', info.udid], 45000);
    await run('sips', ['-s', 'format', 'jpeg', '-Z', String(MAX_EDGE || 1206), SHOT_PNG, '--out', MAX_EDGE ? SHOT_SMALL : SHOT], 20000);
    return MAX_EDGE ? SHOT_SMALL : SHOT;
  } catch { /* companion route not available — fall back to simctl */ }
  await run('xcrun', ['simctl', 'io', info.udid, 'screenshot', '--type=jpeg', SHOT], 60000);
  let out = SHOT;
  if (MAX_EDGE) { await run('sips', ['-Z', String(MAX_EDGE), SHOT, '--out', SHOT_SMALL], 20000); out = SHOT_SMALL; }
  return out;
}
const [PW, PH] = info.points;
const px = v => Math.round(Math.min(1, Math.max(0, +v || 0)) * (PW - 1));
const py = v => Math.round(Math.min(1, Math.max(0, +v || 0)) * (PH - 1));

async function handleControl(conn, m) {
  switch (m.type) {
    case 'ping': conn.sendText({ type: 'pong', t: m.t }); return;
    case 'tap': await idb(['ui', 'tap', String(px(m.x)), String(py(m.y))]); conn.sendText({ type: 'ack', op: 'tap' }); return;
    case 'swipe': {
      const dur = Math.min(3, Math.max(0.05, +m.duration || 0.3));
      await idb(['ui', 'swipe', String(px(m.x1)), String(py(m.y1)), String(px(m.x2)), String(py(m.y2)), '--duration', String(dur)]);
      conn.sendText({ type: 'ack', op: 'swipe' }); return;
    }
    case 'text': {
      const v = String(m.value ?? '').slice(0, 500); if (!v) return;
      await idb(['ui', 'text', v]); conn.sendText({ type: 'ack', op: 'text' }); return;
    }
    case 'key': {
      const code = KEYS[String(m.key || '').toLowerCase()]; if (!code) return;
      await idb(['ui', 'key', String(code)]); conn.sendText({ type: 'ack', op: 'key' }); return;
    }
    case 'button': {
      const b = BUTTONS[String(m.name || '').toLowerCase()]; if (!b) return;
      await idb(['ui', 'button', b]); conn.sendText({ type: 'ack', op: 'button', name: b }); return;
    }
    case 'fps': { conn.fps = Math.min(12, Math.max(1, +m.value || FPS_TARGET)); return; }
    default: return;
  }
}

function onConnect(conn, req) {
  const url = new URL(req.url, 'http://x');
  if (url.searchParams.get('key') !== KEY) { conn.close(4003, 'bad key'); return; }
  clients.add(conn);
  conn.fps = FPS_TARGET;
  log(`[ws] CONNECT ${clients.size} client(s) from ${(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim()}`);
  conn.sendText({ type: 'hello', device: info.model || info.name, ios: info.runtime, udid: info.udid, points: [PW, PH], pixels: info.pixels, fps: FPS_TARGET, server: Date.now() });
  if (lastFrame) conn.sendBinary(lastFrame);
  conn.onmessage = (payload, binary) => {
    if (binary) return;
    let m; try { m = JSON.parse(payload.toString()); } catch { return; }
    handleControl(conn, m).catch(e => { log('[control]', e.message); conn.sendText({ type: 'error', message: e.message.slice(0, 160) }); });
  };
  conn.onclose = () => { clients.delete(conn); log(`[ws] CLOSE ${clients.size} client(s) left`); };
}

// ---------- capture loop ----------
let targetFps = FPS_TARGET;
function framePacket(jpg, s, ts) {
  const h = Buffer.alloc(16); h.write('CXI1', 0, 'ascii'); h.writeUInt32BE(s, 4); h.writeDoubleBE(ts, 8);
  return Buffer.concat([h, jpg]);
}
async function captureLoop() {
  for (;;) {
    if (clients.size === 0) { await sleep(150); continue; }
    const t0 = Date.now();
    try {
      targetFps = Math.max(...[...clients].map(c => c.fps || FPS_TARGET));
      const out = await captureShot();
      const jpg = await fs.promises.readFile(out);
      if (!info.pixels[0]) { try { const o = await run('sips', ['-g', 'pixelWidth', '-g', 'pixelHeight', SHOT]); const w = +(/pixelWidth: (\d+)/.exec(o)?.[1]); const h = +(/pixelHeight: (\d+)/.exec(o)?.[1]); if (w && h) { info.pixels = [w, h]; } } catch {} }
      lastFrame = jpg; lastFrameTs = Date.now(); seq++;
      const packet = framePacket(jpg, seq, lastFrameTs);
      shotMs = Date.now() - t0;
      for (const c of clients) {
        if (c.buffered > 2 * 1024 * 1024) { c.dropped = (c.dropped || 0) + 1; continue; } // slow consumer: skip, never kick
        c.sendBinary(packet);
      }
      fpsEMA = fpsEMA ? fpsEMA * 0.85 + (1000 / Math.max(1, Date.now() - t0)) * 0.15 : 1000 / Math.max(1, Date.now() - t0);
    } catch (e) {
      log('shot fail:', e.message); await sleep(2500);
    }
    const budget = 1000 / targetFps - (Date.now() - t0);
    if (budget > 0) await sleep(budget);
  }
}

// ---------- HTTP ----------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.png': 'image/png', '.jpg': 'image/jpeg', '.ico': 'image/x-icon', '.svg': 'image/svg+xml' };
function json(res, status, data) { res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(data)); }
function serveFile(res, file) {
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); res.end('not found'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' }); res.end(data);
  });
}
async function handler(req, res) {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;
  if (p === '/' || p === '/index.html') return serveFile(res, path.join(PUBLIC_DIR, 'index.html'));
  if (p === '/favicon.ico') { res.writeHead(204); res.end(); return; }
  if (p.startsWith('/public/')) return serveFile(res, path.join(PUBLIC_DIR, path.normalize(p.slice(8))));
  if (p === '/api/status') return json(res, 200, { ok: true, device: info.model || info.name, ios: info.runtime, udid: info.udid, points: [PW, PH], pixels: info.pixels, clients: clients.size, fps: Math.round(fpsEMA * 10) / 10, shotMs, frames: seq, lastFrameAgoMs: lastFrameTs ? Date.now() - lastFrameTs : null, hasFrame: !!lastFrame, uptime: Math.round(process.uptime()), version: 'ios-cloudohone/1.0' });
  if (p === '/api/shot.jpg') { if (!lastFrame) return json(res, 404, { error: 'no frame yet' }); res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'no-store' }); return res.end(lastFrame); }
  if (p === '/api/frame-now.jpg') { await run('xcrun', ['simctl', 'io', info.udid, 'screenshot', '--type=jpeg', SHOT], 60000); const jpg = await fs.promises.readFile(SHOT); res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'no-store' }); return res.end(jpg); }
  if (p === '/api/open') {
    const u = url.searchParams.get('url') || '';
    if (!/^(https?|tel|mailto|maps|sms):/.test(u) || u.length > 2000) return json(res, 400, { error: 'invalid url' });
    try { await run('xcrun', ['simctl', 'openurl', info.udid, u], 8000); return json(res, 200, { ok: true }); } catch (e) { return json(res, 500, { error: e.message.slice(0, 160) }); }
  }
  if (p === '/api/launch') {
    const b = APPS[url.searchParams.get('app') || ''] || '';
    if (!b) return json(res, 400, { error: 'unknown app' });
    try { const out = await run('xcrun', ['simctl', 'launch', info.udid, b], 15000); return json(res, 200, { ok: true, out: out.trim() }); } catch (e) { return json(res, 500, { error: e.message.slice(0, 160) }); }
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('not found');
}

fs.mkdirSync(WORK, { recursive: true });
const server = http.createServer((req, res) => { handler(req, res).catch(e => { log('http:', e.message); if (!res.headersSent) json(res, 500, { error: e.message }); else res.end(); }); });
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ws') { socket.destroy(); return; }
  if (url.searchParams.get('key') !== KEY) { socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n'); socket.destroy(); log('[ws] REJECT bad key'); return; }
  const wsKey = req.headers['sec-websocket-key'];
  if (!wsKey || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + wsAccept(wsKey) + '\r\n\r\n');
  const conn = new WSConn(socket);
  if (head && head.length) conn.onData(head);
  onConnect(conn, req);
});
server.listen(PORT, '127.0.0.1', () => log(`[server] iOS Cloud Phone on http://127.0.0.1:${PORT} device=${info.model || info.name} ${info.runtime} udid=${info.udid} points=${PW}x${PH} fps=${FPS_TARGET} maxEdge=${MAX_EDGE || 'full'}`));
captureLoop();
setInterval(() => { for (const c of clients) c.raw(9, Buffer.alloc(0)); }, 20000).unref();
process.on('SIGTERM', () => { for (const c of clients) c.close(1001, 'server shutdown'); server.close(); process.exit(0); });
process.on('SIGINT', () => process.emit('SIGTERM'));

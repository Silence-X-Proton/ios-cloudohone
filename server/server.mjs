#!/usr/bin/env node
// iOS Cloud Phone server v2 — zero npm dependencies, runs on a GitHub macOS runner.
//   * video : `idb video-stream` (raw H.264) -> WebSocket -> WebCodecs in the browser
//   * input : bridge.py (one long-lived fb-idb gRPC client) -> ~50 ms taps / swipes / keys
//   * stills : companion screenshot (JPEG, scaled) for MJPEG fallback + /api/shot.jpg
import http from 'node:http';
import { spawn, execFile } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const PORT = +process.env.PORT || 8787;
const KEY = process.env.ACCESS_KEY || crypto.randomBytes(18).toString('base64url');
const UDID = process.env.SIM_UDID || 'booted';
const HOME = process.env.HOME || '/Users/runner';
const IDB = process.env.IDB_BIN || path.join(HOME, '.local/bin/idb');
const PY = process.env.IDB_PYTHON || path.join(HOME, '.local/pipx/venvs/fb-idb/bin/python');
const IDB_PORT = +process.env.IDB_PORT || 10882;
const MAX_EDGE = +process.env.MAX_EDGE || 900;              // MJPEG fallback + stills height
const FPS_TARGET = Math.min(12, Math.max(1, +process.env.FPS_TARGET || 4));
const V_QUALITY = process.env.VIDEO_QUALITY || '0.8';
const V_SCALE = process.env.VIDEO_SCALE || '0.75';
const V_FPS = process.env.VIDEO_FPS || '30';
const ISLAND = process.env.ISLAND_OVERLAY === '1';   // draw a Dynamic Island pill in the page (set if the simulator screenshot has none)
const WORK = process.env.WORK_DIR || '/tmp/ioscloud';
const SHOT = path.join(WORK, `shot-${process.pid}.jpg`);
const PUBLIC_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), 'public');
const HERE = path.dirname(fileURLToPath(import.meta.url));
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const clamp = (v, a, b) => Math.min(b, Math.max(a, +v || 0));

process.on('unhandledRejection', e => log('unhandled:', e?.message || e));
process.on('uncaughtException', e => log('uncaught:', e?.message || e));

// ---------- helpers ----------
function run(cmd, args, timeoutMs = 15000) {
  return new Promise((resolve, reject) => {
    execFile(cmd, args, { timeout: timeoutMs, maxBuffer: 16 * 1024 * 1024 }, (err, stdout, stderr) => {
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
    if (t) info.model = t.name.replace(/ Simulator$/, '');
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
    this.socket = socket; this.buf = Buffer.alloc(0); this.alive = true; this.lastPong = Date.now();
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
      if (opcode === 10) { this.lastPong = Date.now(); continue; }
      if (opcode === 1 || opcode === 2) this.onmessage?.(payload, opcode === 2);
    }
  }
}

// ---------- state ----------
const clients = new Set();
let seq = 0, lastJpeg = null, mjpegMs = 0, startedAt = Date.now();
const info = await deviceInfo();
const [PW, PH] = info.points;
const px = v => Math.round(clamp(v, 0, 1) * (PW - 1));
const py = v => Math.round(clamp(v, 0, 1) * (PH - 1));
const KEYS = { enter: 40, backspace: 42, space: 44, escape: 41, delete: 46, tab: 43, up: 82, down: 81, left: 80, right: 79 };
const BUTTONS = { home: 'HOME', lock: 'LOCK', volumeup: 'VOLUME_UP', volumedown: 'VOLUME_DOWN', side: 'SIDE_BUTTON', siri: 'SIRI' };
const APPS = {
  safari: 'com.apple.mobilesafari', settings: 'com.apple.Preferences', photos: 'com.apple.mobileslideshow', camera: 'com.apple.camera',
  mail: 'com.apple.mobilemail', maps: 'com.apple.Maps', music: 'com.apple.Music', messages: 'com.apple.MobileSMS', calendar: 'com.apple.MobileCal',
  calculator: 'com.apple.calculator', appstore: 'com.apple.AppStore', clock: 'com.apple.mobiletimer', notes: 'com.apple.mobilenotes',
  reminders: 'com.apple.reminders', weather: 'com.apple.weather', news: 'com.apple.news', health: 'com.apple.Health', files: 'com.apple.DocumentsApp',
  facetime: 'com.apple.avconferences', phone: 'com.apple.mobilephone', contacts: 'com.apple.MobileAddressBook', wallet: 'com.apple.Passbook',
  books: 'com.apple.iBooks', podcasts: 'com.apple.podcasts', tv: 'com.apple.tv', stocks: 'com.apple.stocks', home: 'com.apple.Home',
  memos: 'com.apple.VoiceMemos', translate: 'com.apple.Translate', freeform: 'com.apple.freeform', journal: 'com.apple.Journal'
};

// frame packet: 'C','X', version=1, kind (1=jpeg 2=h264), seq u32, server ms f64, payload
function packet(kind, payload) {
  const h = Buffer.alloc(16); h[0] = 0x43; h[1] = 0x58; h[2] = 1; h[3] = kind; h.writeUInt32BE(++seq & 0xffffffff, 4); h.writeDoubleBE(Date.now(), 8);
  return Buffer.concat([h, payload]);
}
function sendJpeg(conn, jpg) { if (conn.alive) conn.sendBinary(packet(1, jpg)); }
function sendGop(conn, gop) { for (let o = 0; o < gop.length; o += 512 * 1024) { if (!conn.alive) return; conn.sendBinary(packet(2, gop.subarray(o, o + 512 * 1024))); } }
function broadcastJpeg(jpg) { for (const c of clients) if (c.mode === 'mjpeg' && c.alive) sendJpeg(c, jpg); }
function broadcastVideo(chunk) { for (const c of clients) if (c.mode === 'h264' && c.alive && c.buffered < 4 << 20) c.sendBinary(packet(2, chunk)); }

// ---------- bridge.py client ----------
class Bridge {
  constructor() { this.proc = null; this.pending = new Map(); this.nextId = 1; this.buf = ''; this.ready = false; this.readyWaiters = []; }
  start() {
    if (this.proc) return;
    let p;
    try { p = spawn(PY, [path.join(HERE, 'bridge.py'), String(IDB_PORT)], { stdio: ['pipe', 'pipe', 'pipe'] }); }
    catch (e) { log('[bridge] spawn failed:', e.message); setTimeout(() => this.start(), 3000); return; }
    this.proc = p; this.ready = false;
    p.stdout.setEncoding('utf8');
    p.stdout.on('data', d => {
      this.buf += d; let i;
      while ((i = this.buf.indexOf('\n')) >= 0) { const line = this.buf.slice(0, i); this.buf = this.buf.slice(i + 1); this.onLine(line); }
    });
    p.stderr.setEncoding('utf8');
    p.stderr.on('data', d => { for (const l of d.split('\n')) if (l.trim()) log('[bridge]', l.trim().slice(0, 220)); });
    p.on('error', e => log('[bridge] error', e.message));
    p.on('exit', (code, sig) => {
      log(`[bridge] exited code=${code} sig=${sig}`); this.proc = null; this.ready = false;
      for (const [, pend] of this.pending) { clearTimeout(pend.t); pend.rej(new Error('bridge restarted')); }
      this.pending.clear(); setTimeout(() => this.start(), 1500);
    });
    log('[bridge] spawned pid', p.pid, 'python', PY);
  }
  onLine(line) {
    let m; try { m = JSON.parse(line); } catch { return; }
    if (m.event === 'ready') { this.ready = true; log('[bridge] ready'); for (const w of this.readyWaiters) w(); this.readyWaiters = []; return; }
    if (m.event) { log('[bridge]', m.event, m.err || ''); return; }
    if (m.id == null) return;
    const pend = this.pending.get(m.id); if (!pend) return;
    this.pending.delete(m.id); clearTimeout(pend.t);
    if (m.ok) pend.res(m); else pend.rej(new Error(m.err || 'bridge error'));
  }
  call(obj, timeoutMs = 8000) {
    if (!this.proc || !this.ready) return Promise.reject(new Error('bridge not ready'));
    const id = this.nextId++;
    return new Promise((res, rej) => {
      const t = setTimeout(() => { this.pending.delete(id); rej(new Error(`${obj.op} timeout (${timeoutMs}ms)`)); }, timeoutMs);
      this.pending.set(id, { res, rej, t });
      this.proc.stdin.write(JSON.stringify({ id, ...obj }) + '\n');
    });
  }
  // fire-and-forget write for streaming ops (touch move) — latency matters more than the reply
  send(obj) {
    if (!this.proc || !this.ready) return;
    try { this.proc.stdin.write(JSON.stringify(obj) + '\n'); } catch {}
  }
  waitReady(ms = 30000) {
    if (this.ready) return Promise.resolve();
    return new Promise((res, rej) => { const t = setTimeout(() => rej(new Error('bridge ready timeout')), ms); this.readyWaiters.push(() => { clearTimeout(t); res(); }); });
  }
}
const bridge = new Bridge();

// ---------- H.264 video stream (idb video-stream -> stdout) ----------
const EMPTY = Buffer.alloc(0);
class VideoStream {
  constructor() {
    this.proc = null; this.gop = EMPTY; this.carry = EMPTY; this.sps = null; this.pps = null;
    this.nalBuf = EMPTY; this.nalOpen = false;
    this.bytes = 0; this.idrs = 0; this.lastAt = 0; this.starts = 0; this.lastErr = '';
    this.q = V_QUALITY; this.s = V_SCALE; this.f = V_FPS;
  }
  setParams(q, s, f) {
    if (q != null) this.q = String(Math.min(1, Math.max(0.1, +q || 0.8)));
    if (s != null) this.s = String(Math.min(1, Math.max(0.25, +s || 0.75)));
    if (f != null) this.f = String(Math.min(60, Math.max(5, Math.round(+f || 30))));
    log(`[video] params -> quality=${this.q} scale=${this.s} fps=${this.f}`);
    if (this.proc) { try { this.proc.kill('SIGTERM'); } catch {} } else this.start();
  }
  start() {
    if (this.proc) return;
    this.gop = EMPTY; this.carry = EMPTY; this.sps = null; this.pps = null; this.nalBuf = EMPTY; this.nalOpen = false;
    const p = spawn(IDB, ['video-stream', '--compression-quality', this.q, '--scale-factor', this.s, '--fps', this.f, '--udid', info.udid], { stdio: ['ignore', 'pipe', 'pipe'] });
    this.proc = p; this.starts++;
    p.stdout.on('data', chunk => this.feed(chunk));
    let err = '';
    p.stderr.setEncoding('utf8');
    p.stderr.on('data', d => { err = (err + d).slice(-800); });
    p.on('error', e => { log('[video] spawn error', e.message); this.proc = null; setTimeout(() => this.start(), 3000); });
    p.on('exit', (code, sig) => {
      log(`[video] exited code=${code} sig=${sig} after ${this.bytes} bytes / ${this.idrs} keyframes :: ${err.replace(/\s+/g, ' ').slice(-300)}`);
      this.lastErr = err.replace(/\s+/g, ' ').slice(-300);
      this.proc = null; this.gop = EMPTY; this.carry = EMPTY;
      setTimeout(() => this.start(), 2500);
    });
    log('[video] spawned pid', p.pid, `quality=${this.q} scale=${this.s} fps=${this.f}`);
  }
  endNal(nal) {
    let k = 0; while (k < nal.length && nal[k] === 0) k++;
    if (k + 1 >= nal.length) return;
    const type = nal[k + 1] & 0x1f;
    if (type === 7) this.sps = Buffer.from(nal); else if (type === 8) this.pps = Buffer.from(nal);
  }
  // Annex-B scanner: remembers SPS/PPS, restarts the GOP cache at every IDR (SPS+PPS prepended).
  feed(chunk) {
    const buf = this.carry.length ? Buffer.concat([this.carry, chunk]) : chunk;
    let nalFrom = this.nalOpen ? 0 : -1, keyStart = -1;
    for (let p = 0; p + 3 < buf.length; p++) {
      if (buf[p] === 0 && buf[p + 1] === 0 && buf[p + 2] === 1) {
        let st = p; if (st > 0 && buf[st - 1] === 0) st--;
        if (nalFrom >= 0 && st > nalFrom) this.endNal(Buffer.concat([this.nalBuf, buf.subarray(nalFrom, st)]));
        this.nalBuf = EMPTY; nalFrom = st; this.nalOpen = true;
        if ((buf[p + 3] & 0x1f) === 5 && keyStart < 0) keyStart = st;
        p += 2;
      }
    }
    if (nalFrom >= 0) {
      const end = Math.max(nalFrom, buf.length - 3);
      const tail = buf.subarray(nalFrom, end);
      this.nalBuf = this.nalBuf.length ? Buffer.concat([this.nalBuf, tail]) : Buffer.from(tail);
    }
    if (keyStart >= 0) {
      this.gop = Buffer.concat([this.sps || EMPTY, this.pps || EMPTY, buf.subarray(keyStart)]); this.idrs++;
    } else if (this.gop.length && this.gop.length + chunk.length < (8 << 20)) this.gop = Buffer.concat([this.gop, chunk]);
    this.carry = Buffer.from(buf.subarray(Math.max(0, buf.length - 3)));
    this.bytes += chunk.length; this.lastAt = Date.now();
    broadcastVideo(chunk);
  }
}
const video = new VideoStream();

// ---------- MJPEG fallback loop (companion screenshots) ----------
async function mjpegLoop() {
  for (;;) {
    const want = [...clients].some(c => c.mode === 'mjpeg');
    if (!want || !bridge.ready) { await sleep(250); continue; }
    const t0 = Date.now();
    try {
      const r = await bridge.call({ op: 'screenshot', format: 'jpeg', quality: 0.82, max_height: MAX_EDGE }, 30000);
      lastJpeg = Buffer.from(r.data || '', 'base64'); mjpegMs = Date.now() - t0;
      broadcastJpeg(lastJpeg);
    } catch (e) {
      log('mjpeg fail:', e.message); await sleep(1500);
    }
    const budget = 1000 / FPS_TARGET - (Date.now() - t0);
    if (budget > 0) await sleep(budget);
  }
}

// ---------- control messages ----------
async function handleControl(conn, m) {
  switch (m.type) {
    case 'vq': {
      video.setParams(m.quality, m.scale, m.fps);
      conn.sendText({ type: 'ack', op: 'vq', quality: video.q, scale: video.s, fps: video.f }); return;
    }
    case 'ping': conn.sendText({ type: 'pong', t: m.t }); return;
    case 'mode': {
      const v = String(m.value || '');
      if (v === 'h264' || v === 'mjpeg') {
        conn.mode = v;
        if (v === 'h264' && video.gop.length) sendGop(conn, video.gop);
        if (v === 'mjpeg' && lastJpeg) sendJpeg(conn, lastJpeg);
      }
      return;
    }
    case 'tap': {
      const t0 = Date.now();
      await bridge.call({ op: 'tap', x: px(m.x), y: py(m.y), duration: m.duration ? clamp(m.duration, 0.05, 3) : null }, 8000);
      conn.sendText({ type: 'ack', op: 'tap', id: m.id, ms: Date.now() - t0 }); return;
    }
    case 'swipe': {
      const t0 = Date.now();
      // distance-based step size: the companion interpolates a swipe into ~10px touch-downs,
      // so pass delta = 10 (fine) and a duration proportional to how long the finger moved
      await bridge.call({ op: 'swipe', x1: px(m.x1), y1: py(m.y1), x2: px(m.x2), y2: py(m.y2), delta: 10, duration: clamp(m.duration || 0.3, 0.05, 3) }, 12000);
      conn.sendText({ type: 'ack', op: 'swipe', id: m.id, ms: Date.now() - t0 }); return;
    }
    case 'touch': {
      // raw finger streaming from the page: down/move/up, fire-and-forget (no await, no ack)
      if (!bridge.ready) return;
      const t = { op: 'touch', phase: m.phase, x: px(m.x), y: py(m.y) };
      bridge.send(t);
      if (m.phase === 'up') conn.sendText({ type: 'ack', op: 'touch', id: m.id });
      return;
    }
    case 'text': {
      const v = String(m.value ?? '').slice(0, 500); if (!v) return;
      await bridge.call({ op: 'text', value: v }, 15000);
      conn.sendText({ type: 'ack', op: 'text' }); return;
    }
    case 'key': {
      const code = KEYS[String(m.key || '').toLowerCase()]; if (!code) return;
      await bridge.call({ op: 'key', keycode: code }); conn.sendText({ type: 'ack', op: 'key', key: m.key }); return;
    }
    case 'button': {
      const b = BUTTONS[String(m.name || '').toLowerCase()]; if (!b) return;
      const presses = b === 'HOME' ? clamp(m.presses | 0 || 1, 1, 2) : 1;  // presses=2 -> app switcher
      const t0 = Date.now();
      await bridge.call({ op: 'button', name: b, presses }, 8000);
      conn.sendText({ type: 'ack', op: 'button', name: b + (presses === 2 ? '-2' : ''), id: m.id, ms: Date.now() - t0 }); return;
    }
    default: return;
  }
}

function onConnect(conn, req) {
  const url = new URL(req.url, 'http://x');
  if (url.searchParams.get('key') !== KEY) { conn.close(4003, 'bad key'); return; }
  const c = conn;
  c.mode = 'h264'; c.fps = FPS_TARGET;
  clients.add(c);
  log(`[ws] CONNECT ${clients.size} client(s) from ${(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim()}`);
  c.sendText({ type: 'hello', device: info.model || info.name, ios: info.runtime, udid: info.udid, points: [PW, PH], pixels: info.pixels, island: ISLAND,
    video: { codec: 'h264', quality: +video.q, scale: +video.s, fps: +video.f, live: !!video.proc, bytes: video.bytes, keyframes: video.idrs } });
  c.onmessage = (payload, binary) => {
    if (binary) return;
    let m; try { m = JSON.parse(payload.toString()); } catch { return; }
    handleControl(c, m).catch(e => c.alive && c.sendText({ type: 'error', op: m.type, id: m.id, message: String(e.message).slice(0, 200) }));
  };
  c.onclose = () => { clients.delete(c); log(`[ws] CLOSE ${clients.size} left`); };
}

// server-side WS keepalive: drop stale/half-open connections through the tunnel
setInterval(() => {
  const now = Date.now();
  for (const c of [...clients]) {
    if (!c.alive) { clients.delete(c); continue; }
    if (now - c.lastPong > 45000) { log('[ws] stale client, closing'); c.close(1001, 'stale'); clients.delete(c); continue; }
    c.raw(9, Buffer.alloc(0));
  }
}, 10000);

// ---------- HTTP ----------
const INDEX = path.join(PUBLIC_DIR, 'index.html');
function json(res, code, obj) { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); }
async function still(maxHeight) {
  try {
    const r = await bridge.call({ op: 'screenshot', format: 'jpeg', quality: 0.85, max_height: maxHeight }, 30000);
    return Buffer.from(r.data || '', 'base64');
  } catch (e) {
    log('still fallback:', e.message);
    await run('xcrun', ['simctl', 'io', info.udid, 'screenshot', '--type=jpeg', SHOT], 60000);
    return fs.promises.readFile(SHOT);
  }
}
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;
  const authed = () => url.searchParams.get('key') === KEY;
  try {
    if (p === '/' || p === '/index.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(await fs.promises.readFile(INDEX));
    }
    if (p === '/api/status') {
      return json(res, 200, { device: info.model || info.name, ios: info.runtime, udid: info.udid, points: [PW, PH], pixels: info.pixels,
        clients: clients.size, video: { live: !!video.proc, bytes: video.bytes, keyframes: video.idrs, starts: video.starts, lastAgoMs: video.lastAt ? Date.now() - video.lastAt : -1, lastErr: video.lastErr, quality: +video.q, scale: +video.s, fps: +video.f },
        bridge: { ready: bridge.ready }, mjpegMs, uptime: Math.round((Date.now() - startedAt) / 1000), version: 'ios-cloudohone/2.0' });
    }
    if (p === '/api/apps') return json(res, 200, { apps: Object.keys(APPS), points: [PW, PH] });
    if (!authed()) return json(res, 403, { error: 'bad key' });
    if (p === '/api/shot.jpg') {
      const jpg = await still(MAX_EDGE);
      res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'no-store' }); return res.end(jpg);
    }
    if (p === '/api/open') {
      const u = String(url.searchParams.get('url') || '').slice(0, 2000);
      if (!/^(https?|tel|mailto|maps|sms|facetime|calshow|shortcuts|app-settings):/i.test(u)) return json(res, 400, { error: 'unsupported url scheme' });
      await run('xcrun', ['simctl', 'openurl', info.udid, u], 20000); return json(res, 200, { ok: true });
    }
    if (p === '/api/launch') {
      const app = APPS[String(url.searchParams.get('app') || '')]; if (!app) return json(res, 400, { error: 'unknown app' });
      const out = await run('xcrun', ['simctl', 'launch', info.udid, app], 30000); return json(res, 200, { ok: true, out: out.trim().slice(0, 120) });
    }
    json(res, 404, { error: 'not found' });
  } catch (e) { log('http:', p, e.message); json(res, 500, { error: e.message.slice(0, 200) }); }
});
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ws' || (req.headers.upgrade || '').toLowerCase() !== 'websocket' || !req.headers['sec-websocket-key']) { socket.destroy(); return; }
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + wsAccept(req.headers['sec-websocket-key']) + '\r\n\r\n');
  const conn = new WSConn(socket);
  if (head?.length) conn.onData(head);
  onConnect(conn, req);
});
server.keepAliveTimeout = 65000;
server.headersTimeout = 70000;

bridge.start();
video.start();
mjpegLoop();
server.listen(PORT, '127.0.0.1', () => {
  log(`[server] iOS Cloud Phone v2 on http://127.0.0.1:${PORT} device=${info.model || info.name} ${info.runtime} udid=${info.udid} points=${PW}x${PH} video=q${V_QUALITY}/s${V_SCALE}/${V_FPS}fps`);
});

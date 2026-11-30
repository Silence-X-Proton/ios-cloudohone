// iOS Cloud Phone self-test v2: hello -> H.264 stream (Annex-B NAL stats) -> tap/home acks -> MJPEG fallback frames.
const [, , base, key] = process.argv;
if (!base || !key) { console.error('usage: node selftest.mjs 127.0.0.1:8787 KEY'); process.exit(2); }
const t0 = Date.now();
const el = () => `${((Date.now() - t0) / 1000).toFixed(1)}s`;
const ws = new WebSocket(`ws://${base}/ws?key=${encodeURIComponent(key)}`);
ws.binaryType = 'arraybuffer';
const st = { hello: null, h264pk: 0, h264Bytes: 0, nal: {}, idrs: 0, sps: false, pps: false, firstH264: 0, jpeg: 0, jpegBytes: 0, firstJpeg: 0, acks: {}, errors: [], rtt: null, pingAt: 0, vmode: 'h264', mjpegAt: 0, done: false, videoOK: false };

const finish = (code, msg) => {
  if (st.done) return; st.done = true;
  console.log(`SELFTEST ${code === 0 ? 'PASS' : 'FAIL'}: ${msg}`);
  try { ws.close(); } catch {}
  setTimeout(() => process.exit(code), 200);
};
const report = () => `hello=${st.hello ? `${st.hello.device} iOS ${st.hello.ios}` : 'none'} h264=${st.h264pk}pk/${(st.h264Bytes / 1024).toFixed(0)}KB idr=${st.idrs} sps=${st.sps} pps=${st.pps} nal=${JSON.stringify(st.nal)} jpeg=${st.jpeg} acks=${JSON.stringify(st.acks)} rtt=${st.rtt}ms errors=${st.errors.length}`;

// scan an Annex-B chunk for NAL types (same 3-byte carry trick as the server)
let carry = new Uint8Array(0);
function scan(u8) {
  const buf = carry.length ? Buffer.concat([carry, u8]) : u8;
  for (let p = 0; p + 3 < buf.length; p++) {
    if (buf[p] === 0 && buf[p + 1] === 0 && buf[p + 2] === 1) {
      const t = buf[p + 3] & 0x1f; st.nal[t] = (st.nal[t] || 0) + 1;
      if (t === 5) st.idrs++; if (t === 7) st.sps = true; if (t === 8) st.pps = true;
      p += 2;
    }
  }
  carry = buf.subarray(Math.max(0, buf.length - 3));
}

const timer = setTimeout(() => finish(5, `timeout ${el()} ${report()}`), 240000);
const ping = () => { st.pingAt = Date.now(); ws.send(JSON.stringify({ type: 'ping' })); };
const inputs = () => {
  ws.send(JSON.stringify({ type: 'tap', x: 0.5, y: 0.5, id: 't1' }));
  ws.send(JSON.stringify({ type: 'button', name: 'home' }));
};
const inputs2 = () => {
  // raw finger: down -> a few moves -> up (must not error), then Back gesture + Tabs (home x2)
  ws.send(JSON.stringify({ type: 'touch', phase: 'down', x: 0.5, y: 0.5 }));
  for (let i = 1; i <= 5; i++) ws.send(JSON.stringify({ type: 'touch', phase: 'move', x: 0.5 + i * 0.04, y: 0.5 + i * 0.02 }));
  ws.send(JSON.stringify({ type: 'touch', phase: 'up', x: 0.7, y: 0.6 }));
  ws.send(JSON.stringify({ type: 'swipe', x1: 0.02, y1: 0.5, x2: 0.65, y2: 0.5, duration: 0.25, id: 's1' })); // Back
  ws.send(JSON.stringify({ type: 'button', name: 'home', presses: 2 })); // Tabs (app switcher)
};
setInterval(() => { if (st.hello && !st.done) { if (!st.acks.tap || !st.acks.button) inputs(); if (!(st.acks.touch === true && st.acks.swipe && st.acks['button-2'])) inputs2(); ping(); } }, 15000).unref?.();

ws.onmessage = ev => {
  if (typeof ev.data === 'string') {
    const m = JSON.parse(ev.data);
    if (m.type === 'hello') {
      st.hello = m; console.log(`HELLO ${el()}`, JSON.stringify(m)); inputs(); setTimeout(inputs2, 1500); ping();
      ws.send(JSON.stringify({ type: 'mode', value: 'h264' }));
    } else if (m.type === 'pong') { st.rtt = Date.now() - st.pingAt; }
    else if (m.type === 'ack') { const k = m.op === 'button' && m.name ? (m.name.endsWith('-2') ? 'button-2' : 'button') : m.op; st.acks[k] = m.ms ?? true; console.log(`ACK ${el()} ${k} ${m.ms ?? ''}ms`); }
    else if (m.type === 'error') { st.errors.push(m.message); console.log('SERVER ERROR', m.message); }
    check(); return;
  }
  const u8 = new Uint8Array(ev.data);
  if (u8.length < 16 || u8[0] !== 0x43 || u8[1] !== 0x58) return;
  if (u8[3] === 2) { st.h264pk++; st.h264Bytes += u8.length - 16; if (!st.firstH264) { st.firstH264 = Date.now(); console.log(`FIRST H264 ${el()} ${u8.length - 16} bytes`); } scan(u8.subarray(16)); }
  else if (u8[3] === 1) { st.jpeg++; st.jpegBytes += u8.length - 16; if (!st.firstJpeg) { st.firstJpeg = Date.now(); console.log(`FIRST JPEG ${el()} ${u8.length - 16} bytes magic=${u8[16]?.toString(16)}${u8[17]?.toString(16)}`); } }
  check();
};

function check() {
  if (st.done || !st.hello) return;
  st.videoOK = (st.idrs >= 1 && st.sps && st.pps && st.h264Bytes > 150000) || (st.jpeg >= 3 && st.jpegBytes > 30000);
  const inputOK = !!st.acks.tap && !!st.acks.button && st.acks.touch === true && !!st.acks.swipe && !!st.acks['button-2'];
  // phase 1: H.264 must produce an IDR + SPS/PPS within 60s, otherwise fall back to MJPEG for 45s

  if (st.vmode === 'h264' && st.jpeg === 0 && (st.idrs >= 2 && st.h264Bytes > 300000)) { st.vmode = 'mjpeg'; st.mjpegAt = Date.now(); ws.send(JSON.stringify({ type: 'mode', value: 'mjpeg' })); console.log(`H264 OK ${el()} -> testing MJPEG fallback`); }
  if (st.vmode === 'h264' && Date.now() - t0 > 60000) { st.vmode = 'mjpeg'; st.mjpegAt = Date.now(); ws.send(JSON.stringify({ type: 'mode', value: 'mjpeg' })); console.log(`H264 not usable ${el()} -> MJPEG only`); }
  if (st.vmode === 'mjpeg' && st.jpeg >= 3) {
    if (!inputOK) { if (Date.now() - t0 > 90000) { clearTimeout(timer); finish(6, `${el()} video ok but inputs missing ${JSON.stringify(st.acks)}`); } return; }
    clearTimeout(timer);
    const ms = Date.now() - t0;
    console.log(`STREAM — h264 ${st.h264pk} packets ${(st.h264Bytes / 1024).toFixed(0)} KB in ${((st.mjpegAt - (st.firstH264 || st.mjpegAt)) / 1000).toFixed(1)}s (${(st.h264Bytes / 1024 / Math.max(0.1, (st.mjpegAt - (st.firstH264 || st.mjpegAt)) / 1000)).toFixed(0)} KB/s), jpeg ${st.jpeg} frames, input ${JSON.stringify(st.acks)}`);
    finish(inputOK ? 0 : 6, `${el()} video=${st.idrs ? 'H264+MJPEG' : 'MJPEG'} (idr=${st.idrs} keyframes, ${(st.h264Bytes / 1024).toFixed(0)} KB, jpeg=${st.jpeg}) input=${inputOK ? 'OK' : 'NO ACKS ' + JSON.stringify(st.acks)} rtt=${st.rtt}ms`);
  }
  if (!inputOK && Date.now() - t0 > 150000) { clearTimeout(timer); finish(6, `input not acked ${el()} ${report()}`); }
}
ws.onerror = () => { clearTimeout(timer); finish(4, `websocket error ${el()} (key or server?)`); };
ws.onclose = ev => { if (!st.done) { clearTimeout(timer); finish(3, `closed early ${el()} code=${ev.code} ${report()}`); } };

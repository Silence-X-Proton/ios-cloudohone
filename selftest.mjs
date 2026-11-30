// iOS Cloud Phone self-test: connects with the access key, expects hello + JPEG frames,
// then exercises the input pipeline (tap + home button) and waits for acks.
const [, , base, key] = process.argv;
if (!base || !key) { console.error('usage: node selftest.mjs 127.0.0.1:8787 KEY'); process.exit(2); }
const t0 = Date.now();
const ws = new WebSocket(`ws://${base}/ws?key=${encodeURIComponent(key)}`);
ws.binaryType = 'arraybuffer';
let frames = 0, hello = null, acks = 0, done = false;
const finish = (code, msg) => { if (done) return; done = true; console.log(`SELFTEST ${code === 0 ? 'PASS' : 'FAIL'}: ${msg}`); try { ws.close(); } catch {} setTimeout(() => process.exit(code), 200); };
const timer = setTimeout(() => finish(5, `timeout frames=${frames} hello=${!!hello} acks=${acks}`), 150000);
// screenshots can take 5-14s cold on these runners — re-send input every 25s until acked
setInterval(() => { if (hello && acks < 2 && !done) { ws.send(JSON.stringify({ type: 'tap', x: 0.5, y: 0.5 })); ws.send(JSON.stringify({ type: 'button', name: 'home' })); } }, 25000).unref?.();
ws.onmessage = ev => {
  if (typeof ev.data === 'string') {
    const m = JSON.parse(ev.data);
    if (m.type === 'hello') { hello = m; console.log('HELLO', JSON.stringify(m)); ws.send(JSON.stringify({ type: 'tap', x: 0.5, y: 0.5 })); ws.send(JSON.stringify({ type: 'button', name: 'home' })); }
    else if (m.type === 'ack') { acks++; console.log('ACK', m.op, m.name || ''); }
    else if (m.type === 'error') console.log('SERVER ERROR', m.message);
    return;
  }
  frames++;
  if (frames === 1 || frames % 5 === 0) console.log(`FRAME #${frames} ${ev.data.byteLength} bytes`);
  if (frames >= 5 && hello && acks >= 2) {
    clearTimeout(timer);
    const ms = Date.now() - t0;
    console.log(`STREAM OK — ${frames} frames in ${ms}ms (${(frames * 1000 / ms).toFixed(1)} fps), input acks=${acks}`);
    finish(0, `${frames} frames @ ${(frames * 1000 / ms).toFixed(1)} fps, ${acks} input acks`);
  }
};
ws.onerror = () => { clearTimeout(timer); finish(4, 'websocket error (key or server?)'); };
ws.onclose = ev => { if (!done) { clearTimeout(timer); finish(3, `closed early code=${ev.code}`); } };

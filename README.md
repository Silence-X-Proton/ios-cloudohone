# iOS Cloud Phone (ios-cloudohone) — v2

A real **iPhone 17 Pro · iOS 26.5** running on GitHub's free macOS (Apple Silicon) runners, streamed to any browser as an H.264 video stream decoded by WebCodecs. This repo holds the platform code; pair it with the workflow in [`ios-testing`](https://github.com/Silence-X-Proton/ios-testing) (`.github/workflows/ios-cloudphone.yml`) which boots the phone and publishes a live URL.

```
GitHub macOS runner (M1 Virtual, 3 cores, 7GB)
  └─ CoreSimulator: iPhone 17 Pro · iOS 26.5 (real Safari, Settings, Photos, Camera, Mail…)
       ├─ idb video-stream  ── raw H.264 (scale 0.75, 30 fps) ──► GOP cache in server.mjs
       ├─ bridge.py         ── one long-lived fb-idb gRPC client: tap / swipe / text / key / button (~50 ms)
       │                        + JPEG screenshots for the MJPEG fallback and /api/shot.jpg
       └─ server.mjs (this repo) ── WebSocket: binary H.264 packets + JSON control
            └─ cloudflared quick tunnel ──  https://<random>.trycloudflare.com/?run=ID#key=<ACCESS_KEY>
                 └─ browser: Annex-B → AVCC → VideoDecoder (WebCodecs), JPEG fallback
```

## What's here

| Path | What it is |
|---|---|
| `server/server.mjs` | Zero-dependency Node server: `idb video-stream` → Annex-B scanner (SPS/PPS capture, GOP reset at every IDR) → WebSocket binary packets; spawns `bridge.py` for input; MJPEG screenshot loop as fallback; key-guarded HTTP APIs |
| `server/bridge.py` | Runs inside the fb-idb venv python. One `idb.grpc.client.Client` for the whole session, JSON-lines over stdin/stdout. HID ops are serialized so touches stay ordered |
| `server/public/index.html` | iPhone 17 Pro viewer: titanium frame with side buttons, **Fit / Max / Fullscreen** sizes, **Fast / HD / Ultra** stream quality, WebCodecs H.264 decoder with MJPEG fallback, tap/swipe/long-press, keyboard sheet, app launcher, open-URL, fast auto-reconnect with GOP resend |
| `selftest.mjs` | CI self-test: hello → H.264 packets (IDR + SPS/PPS counted) → tap/Home acks → MJPEG frames; prints timings |

## How a session works

1. **Boot** — `simctl create` + `boot` an iPhone 17 Pro on the iOS 26.5 runtime; status bar set to the classic 9:41.
2. **Serve** — `idb_companion` is started once on gRPC port 10882, then `node server.mjs` on `127.0.0.1:8787` with a fresh 28-char `ACCESS_KEY`. The server launches `bridge.py` and `idb video-stream` and restarts both if they die.
3. **Tunnel** — `cloudflared` quick tunnel publishes the server with no setup; the URL is never stable across runs, which is fine — each deploy is a fresh phone.
4. **Prove** — the self-test opens the WebSocket, waits for an IDR + SPS/PPS and ≥300 KB of H.264, checks tap/Home acks, then switches to MJPEG and counts frames. A proof screenshot (`proof.jpg`) and the server log are uploaded as the `ios-proof-*` artifact.
5. **Publish** — commit status `ios-live` (and the run summary) carry `https://…trycloudflare.com/?run=ID#key=KEY`. Open it on phone or desktop; the key in the fragment goes to the WebSocket, not to GitHub logs.
6. **Keep alive** — a 5.5h auto-heal loop restarts the simulator / server / companion / tunnel if anything dies and re-publishes if the tunnel URL changes.

## Wire protocol

Binary WebSocket packets carry a 16-byte header: `C X`, version `1`, kind (`1` = JPEG, `2` = H.264 Annex-B chunk), `seq` (u32 BE), server time (f64 ms), then the payload. Text frames are JSON: server → `hello`, `pong`, `ack`, `error`; client → `mode` (`h264` | `mjpeg`), `tap`, `swipe`, `text`, `key`, `button`, `vq` (quality / scale / fps), `ping`. On every (re)connect the server resends the cached GOP starting at the last IDR with SPS/PPS prepended, so the picture returns within one round trip.

## Controls (from the browser)

- **Tap / swipe / long-press** directly on the screen; coordinates are normalized 0–1 and mapped to the 402×874 pt display.
- **Sizes**: Fit (whole phone with frame), Max (screen only), Full (browser fullscreen) — button in the dock or key `F`.
- **Quality**: Fast (0.5×), HD (0.75×), Ultra (1.0×) — restarts the encoder with new `idb video-stream` parameters.
- **Keyboard**: type in the sheet (`idb text`), Backspace / Return / arrows, or just type on the physical keyboard.
- **Buttons**: Home, Lock, Volume up/down; the side buttons on the frame are clickable too.
- **Apps**: launch Safari, Settings, Photos, Camera, Mail, Maps, Music, App Store, and more (`simctl launch <bundle>`).
- **Open URL**: push any URL into Safari.

## Security model

- The WebSocket and all input/status APIs require the run's `ACCESS_KEY` (query `?key=` or `#key=`).
- The key lives in the URL fragment — browsers don't send fragments to the server, so it never lands in tunnel or GitHub logs; it travels only inside the WebSocket handshake.
- Tunnel URLs are random per run; a new deploy is a new URL and a new key.

## Notes & limits

- If `idb video-stream` is unavailable on a runtime the viewer falls back to JPEG screenshots (~4 fps) automatically; the status pill shows `MJPEG`.
- Free macOS arm64 runners are capacity-constrained; a deploy may sit in queue and needs a re-dispatch (the deployer UI handles monitoring; `requeue.py` in the tooling repo does auto-requeue).
- Sessions last ~5.5h (GitHub job cap is 6h); redeploy for a fresh phone.
- `hv_support=0` on these runners means nested virtualization (real iOS VMs) is impossible — CoreSimulator + idb is the only real-iOS route here, and it is a genuine iOS userspace.

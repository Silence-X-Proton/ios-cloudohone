# iOS Cloud Phone (ios-cloudohone)

A real **iPhone 17 Pro · iOS 26.5** running on GitHub's free macOS (Apple Silicon) runners, streamed to any browser. This repo holds the platform code; pair it with the workflow in [`ios-testing`](https://github.com/Silence-X-Proton/ios-testing) (`.github/workflows/ios-cloudphone.yml`) which boots the phone and publishes a live URL.

```
GitHub macOS runner (M1 Virtual, 7GB)
  └─ CoreSimulator: iPhone 17 Pro · iOS 26.5 (real Safari, Settings, Photos, Camera, Mail…)
       └─ server.mjs  (this repo)  ── JPEG frames over WebSocket + idb input
            └─ cloudflared quick tunnel  ──  https://<random>.trycloudflare.com/?run=ID#key=<ACCESS_KEY>
```

## What's here

| Path | What it is |
|---|---|
| `server/server.mjs` | Zero-dependency Node server: serves the UI, captures simulator screenshots (`xcrun simctl io … screenshot --type=jpeg`), streams JPEG frames over a hand-rolled WebSocket, forwards tap/swipe/text/buttons to the phone via `idb` |
| `server/public/index.html` | Apple-style web UI: iPhone frame with Dynamic Island, tap/swipe/long-press, keyboard sender, Home/Lock/Volume buttons, app launcher, open-URL-in-Safari |
| `selftest.mjs` | CI self-test: connects with the access key, expects hello + JPEG frames, exercises tap + Home button, waits for acks |

## How a session works

1. **Boot** — `simctl create` + `boot` an iPhone 17 Pro on the iOS 26.5 runtime; status bar set to the classic 9:41.
2. **Serve** — `node server.mjs` starts on `127.0.0.1:8787`. A fresh 28-char `ACCESS_KEY` is generated every run.
3. **Tunnel** — `cloudflared` quick tunnel publishes the server with no setup; the URL is never stable across runs, which is fine — each deploy is a fresh phone.
4. **Prove** — the workflow's self-test opens the WebSocket, counts ≥12 frames, and confirms input acks before publishing.
5. **Publish** — commit status `ios-live` (and the run summary) carry `https://…trycloudflare.com/?run=ID#key=KEY`. Open it on phone or desktop; the key in the fragment goes to the WebSocket, not to GitHub logs.
6. **Keep alive** — a 5.5h auto-heal loop restarts the simulator / server / tunnel if anything dies and re-publishes if the tunnel URL changes.

## Controls (from the browser)

- **Tap / swipe / long-press** directly on the screen (pointer events → `idb ui tap/swipe`).
- **Keyboard**: type in the sheet, send as text (`idb ui text`), or send Backspace / Return.
- **Buttons**: Home, Lock, Volume up/down.
- **Apps**: launch Safari, Settings, Photos, Camera, Mail, Maps, Music, App Store, and more (`simctl launch <bundle>`).
- **Open URL**: push any URL into Safari.

## Security model

- The WebSocket and all input/status APIs require the run's `ACCESS_KEY` (query `?key=` or `#key=`).
- The key lives in the URL fragment — browsers don't send fragments to the server, so it never lands in tunnel or GitHub logs; it travels only inside the WebSocket handshake.
- Tunnel URLs are random per run; a new deploy is a new URL and a new key.

## Notes & limits

- Stream is JPEG at ~4–6 fps (screenshot-capture based, not H264) — fine for UI and light browsing, not for video.
- Free macOS arm64 runners are capacity-constrained; a deploy may sit in queue and needs a re-dispatch (the deployer UI handles monitoring; `requeue.py` in the tooling repo does auto-requeue).
- Sessions last ~5.5h (GitHub job cap is 6h); redeploy for a fresh phone.
- `hv_support=0` on these runners means nested virtualization (real iOS VMs / vphone-style) is impossible — CoreSimulator + idb is the only real-iOS route here, and it is a genuine iOS userspace.

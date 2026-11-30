#!/usr/bin/env python3
"""idb bridge — one long-lived gRPC client for the idb companion.

Node spawns this once with the fb-idb venv python and talks JSON-lines over
stdin/stdout, so a tap costs one gRPC round trip (~50 ms) instead of a fresh
`idb` CLI process (~1 s) per touch.

    {"id": 1, "op": "tap", "x": 201, "y": 437, "duration": null}
    {"id": 1, "ok": true}
    {"id": 2, "op": "screenshot", "format": "jpeg", "quality": 0.8, "max_height": 900}
    {"id": 2, "ok": true, "format": "jpeg", "width": 414, "height": 900, "data": "<base64>"}

Events (no id): {"event": "starting"} / {"event": "ready"} / {"event": "crashed", "err": "..."}
"""
import asyncio
import base64
import json
import logging
import sys

from idb.common.hid import button_press_to_events, key_press_to_events
from idb.common.types import (
    HIDButton,
    HIDButtonType,
    HIDDelay,
    HIDDirection,
    HIDEvent,
    HIDPress,
    HIDTouch,
    Point,
    ScreenshotFormat,
    ScreenshotOptions,
    TCPAddress,
)
from idb.grpc.client import Client


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 10882
    logger = logging.getLogger("idb-bridge")
    logger.addHandler(logging.StreamHandler(sys.stderr))
    logger.setLevel(logging.WARNING)
    out = sys.stdout

    def reply(obj) -> None:
        out.write(json.dumps(obj) + "\n")
        out.flush()

    reply({"event": "starting", "port": port})

    async def run() -> None:
        address = TCPAddress(host="localhost", port=port)
        async with Client.build(address=address, logger=logger) as client:
            reply({"event": "ready"})
            loop = asyncio.get_running_loop()
            reader = asyncio.StreamReader()
            protocol = asyncio.StreamReaderProtocol(reader)
            await loop.connect_read_pipe(lambda: protocol, sys.stdin)
            hid_lock = asyncio.Lock()  # HID events must stay ordered

            async def handle(req: dict) -> None:
                op = req.get("op")
                rid = req.get("id")
                try:
                    if op == "tap":
                        async with hid_lock:
                            await client.tap(float(req["x"]), float(req["y"]), req.get("duration"))
                    elif op == "swipe":
                        async with hid_lock:
                            await client.swipe(
                                (int(req["x1"]), int(req["y1"])),
                                (int(req["x2"]), int(req["y2"])),
                                req.get("duration"),
                            )
                    elif op == "touch":
                        # raw finger: {"op":"touch","phase":"down|move|up","x":0..1->points,"y":...}
                        # The gRPC HIDDirection enum has no MOVE — the companion renders a drag
                        # as interpolated touch-DOWNs (see SimulatorHIDEventRenderingTests), so
                        # moves are sent as repeated DOWNs at the new point; UP lifts the finger.
                        phase = req["phase"]
                        pt = Point(x=float(req["x"]), y=float(req["y"]))
                        if phase == "down":
                            ev: list[HIDEvent] = [HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN)]
                        elif phase == "move":
                            ev = [
                                HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN),
                                HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN),
                            ]
                        elif phase == "up":
                            ev = [HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.UP)]
                        else:
                            raise ValueError(f"bad phase {phase!r}")
                        async with hid_lock:
                            await client.send_events(ev)
                    elif op == "text":
                        async with hid_lock:
                            await client.text(str(req.get("value", "")))
                    elif op == "key":
                        async with hid_lock:
                            await client.key(int(req["keycode"]))
                    elif op == "button":
                        name = str(req["name"]).upper()
                        presses = int(req.get("presses") or 1)
                        if name == "HOME" and presses == 2:
                            # app switcher (Android "recents/tabs"): double-press home
                            evs: list[HIDEvent] = []
                            for _ in range(presses):
                                evs.extend(button_press_to_events(HIDButtonType.HOME))
                            async with hid_lock:
                                await client.send_events(evs)
                        else:
                            async with hid_lock:
                                for _ in range(max(1, presses)):
                                    await client.button(HIDButtonType[name])
                    elif op == "screenshot":
                        fmt = ScreenshotFormat.JPEG if req.get("format", "jpeg") == "jpeg" else ScreenshotFormat.PNG
                        opts = ScreenshotOptions(
                            format=fmt,
                            compression_quality=req.get("quality"),
                            max_width=req.get("max_width") or None,
                            max_height=req.get("max_height") or None,
                        )
                        shot = await client.screenshot(opts)
                        shot_fmt = getattr(shot, "format", None)
                        reply({
                            "id": rid, "ok": True,
                            "format": shot_fmt.name.lower() if shot_fmt is not None else fmt.name.lower(),
                            "width": getattr(shot, "width", None),
                            "height": getattr(shot, "height", None),
                            "data": base64.b64encode(bytes(shot)).decode(),
                        })
                        return
                    elif op == "ping":
                        pass
                    else:
                        raise ValueError(f"unknown op {op!r}")
                    reply({"id": rid, "ok": True})
                except Exception as e:  # noqa: BLE001 — report every failure to Node
                    reply({"id": rid, "ok": False, "err": str(e)[:300]})

            while True:
                line = await reader.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    req = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                asyncio.create_task(handle(req))

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
    except Exception as e:  # noqa: BLE001
        reply({"event": "crashed", "err": str(e)[:300]})
        sys.exit(1)


if __name__ == "__main__":
    main()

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
import queue
import sys
import threading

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
from idb.grpc.hid import event_to_grpc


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

    # ---- one persistent HID stream --------------------------------------------
    # Every client.send_events() opens a NEW gRPC stream (first one costs ~1 s) and the
    # asyncio lock serialises them, which turned a swipe into multi-second waits. Instead
    # we keep a single stream open and feed it from a queue; taps/moves cost ~2-5 ms.
    hid_q: "asyncio.Queue[list[HIDEvent]]" = asyncio.Queue(maxsize=512)

    async def hid_pump(client: Client) -> None:
        while True:
            evs = await hid_q.get()
            stream = await client.stub.hid.open()
            for ev in evs:
                await stream.send_message(event_to_grpc(ev))
            await stream.end()
            try:
                await asyncio.wait_for(stream.recv_message(), timeout=2)
            except Exception:  # noqa: BLE001 — the companion replies empty; ignore
                pass

    def enqueue(evs: list[HIDEvent]) -> None:
        try:
            hid_q.put_nowait(evs)
        except asyncio.QueueFull:  # noqa: BLE001 — drop the oldest, keep latency low
            try:
                hid_q.get_nowait()
            except asyncio.QueueEmpty:
                pass
            hid_q.put_nowait(evs)

    def interpolate(x1: float, y1: float, x2: float, y2: float, duration: float) -> list[HIDEvent]:
        """Drag as interpolated touch-DOWNs + final UP, exactly how the companion renders
        its own swipe: ~10 px steps, one delay per step. We do it client-side so the
        pacing matches the requested duration instead of the companion's fixed cadence."""
        import math
        dist = math.hypot(x2 - x1, y2 - y1)
        steps = max(1, min(60, int(dist / 10)))
        step = duration / (steps + 1) if duration else 0.016
        evs: list[HIDEvent] = [HIDPress(action=HIDTouch(point=Point(x=x1, y=y1)), direction=HIDDirection.DOWN)]
        for i in range(1, steps + 1):
            t = i / steps
            evs.append(HIDPress(action=HIDTouch(point=Point(x=x1 + (x2 - x1) * t, y=y1 + (y2 - y1) * t)), direction=HIDDirection.DOWN))
            evs.append(HIDDelay(duration=step))
        evs.append(HIDPress(action=HIDTouch(point=Point(x=x2, y=y2)), direction=HIDDirection.UP))
        return evs

    def _tap_events(x: float, y: float, duration) -> list[HIDEvent]:
        evs = [HIDPress(action=HIDTouch(point=Point(x=x, y=y)), direction=HIDDirection.DOWN)]
        if duration:
            evs.append(HIDDelay(duration=float(duration)))
        evs.append(HIDPress(action=HIDTouch(point=Point(x=x, y=y)), direction=HIDDirection.UP))
        return evs

    async def run() -> None:
        address = TCPAddress(host="localhost", port=port)
        async with Client.build(address=address, logger=logger) as client:
            reply({"event": "ready"})
            pump = asyncio.create_task(hid_pump(client))
            loop = asyncio.get_running_loop()
            reader = asyncio.StreamReader()
            protocol = asyncio.StreamReaderProtocol(reader)
            await loop.connect_read_pipe(lambda: protocol, sys.stdin)
            fast = ("tap", "touch", "swipe", "button", "key")  # low-latency ops go through the queue

            async def handle(req: dict) -> None:
                op = req.get("op")
                rid = req.get("id")
                try:
                    if op == "tap":
                        enqueue(_tap_events(float(req["x"]), float(req["y"]), req.get("duration")))
                    elif op == "swipe":
                        enqueue(interpolate(float(req["x1"]), float(req["y1"]), float(req["x2"]), float(req["y2"]), float(req.get("duration") or 0.25)))
                    elif op == "touch":
                        # raw finger: {"op":"touch","phase":"down|move|up","x":points,"y":points}
                        # gRPC HIDDirection has no MOVE — the companion renders a drag as
                        # interpolated touch-DOWNs, so a move is two DOWNs at the new point.
                        phase = req["phase"]
                        pt = Point(x=float(req["x"]), y=float(req["y"]))
                        if phase == "down":
                            enqueue([HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN)])
                        elif phase == "move":
                            enqueue([
                                HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN),
                                HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.DOWN),
                            ])
                        elif phase == "up":
                            enqueue([HIDPress(action=HIDTouch(point=pt), direction=HIDDirection.UP)])
                        else:
                            raise ValueError(f"bad phase {phase!r}")
                    elif op == "text":
                        await client.text(str(req.get("value", "")))
                    elif op == "key":
                        enqueue(key_press_to_events(int(req["keycode"])))
                    elif op == "button":
                        name = str(req["name"]).upper()
                        presses = int(req.get("presses") or 1)
                        evs: list[HIDEvent] = []
                        for i in range(max(1, presses)):
                            if i > 0:
                                # iOS needs the two presses separated in time to read a double press
                                evs.append(HIDDelay(duration=0.15))
                            evs.extend(button_press_to_events(HIDButtonType[name]))
                        enqueue(evs)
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
                    elif op == "hidstat":
                        reply({"id": rid, "ok": True, "q": hid_q.qsize(), "pump": not pump.done()})
                        return
                    else:
                        raise ValueError(f"unknown op {op!r}")
                    # ack fast ops immediately — the event is already ordered in the queue
                    if op in fast or op == "ping":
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

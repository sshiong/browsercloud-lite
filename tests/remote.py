"""Measure actual WSS input-to-JPEG latency through A and B on loopback."""

import asyncio
import base64
import http.server
import io
import json
import os
import pathlib
import statistics
import tempfile
import threading
import time

import fleet
from PIL import Image
from websockets.asyncio.client import connect


class Site(fleet.Site):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(
            b"""<title>ready</title><style>body{margin:0;background:blue}button{width:160px;height:80px}i{position:absolute;background:orange;width:40px;height:40px;animation:slide 1s linear infinite alternate}@keyframes slide{to{transform:translateX(400px)}}</style><button id=b>Press</button><i></i><script>let n=0;b.onclick=()=>{document.body.style.background=++n%2?'lime':'blue';document.title='hits-'+n}</script>"""
        )


def stats(a):
    return dict(median=round(statistics.median(a), 2), maximum=round(max(a), 2))


async def test(c):
    old = bool(os.getenv("REMOTE_BASE"))
    sid = c.call(
        fleet.API,
        dict(start_url=c.origin, allowed_private_hosts=c.policy, interactive=True),
        status=201,
    )["session"]["sessionId"]
    path = f"{fleet.API}/{sid}"
    tree = c.wait(sid, "ready")
    button = next(
        t["element_id"] for t in tree["summary"]["targets"] if t["role"] == "button"
    )

    def stream(query="", queue=16):
        return connect(
            f"wss://127.0.0.1:{c.ports['A']}{path}/screen" + query,
            additional_headers=c.headers("A"),
            max_queue=queue,
            proxy=None,
            ssl=fleet.context(c.env["A"]["LITE_FLEET_A_CERT"]),
        )

    def frame(data):
        if isinstance(data, bytes):
            return data
        msg = json.loads(data)
        return base64.b64decode(msg["jpeg"]) if "jpeg" in msg else None

    async def receive(ws):
        return await asyncio.wait_for(ws.recv(), 4)

    async def send(ws, op, success=True, **args):
        await ws.send(json.dumps(dict(op=op, **args)))
        while True:
            data = await receive(ws)
            if frame(data) is None:
                result = json.loads(data)
                assert result["ok"] == success, (op, result)
                return result

    results = {}
    binary = not old and not os.getenv("REMOTE_JSON")
    async with stream("?format=jpeg" if binary else "") as ws:
        first = await receive(ws)
        assert frame(first) and isinstance(first, bytes) == binary
        await send(ws, "takeover")
        await send(ws, "move", x=40, y=30)
        start = time.monotonic()
        sizes = []
        while time.monotonic() - start < 1.5:
            sizes.append(len(await receive(ws)))
        results["fps"] = round(len(sizes) / (time.monotonic() - start), 1)
        results["frame_bytes"] = statistics.median(sizes)
        pixel = []
        ack = []
        for i in range(20):
            t = time.monotonic()
            await ws.send('{"op":"click"}')
            seen = False
            got = False
            while not (seen and got):
                data = await receive(ws)
                delta = 1000 * (time.monotonic() - t)
                assert delta < 2000
                raw = frame(data)
                if raw is None:
                    assert json.loads(data)["ok"]
                    ack.append(delta)
                    got = True
                elif (
                    not seen
                    and Image.open(io.BytesIO(raw)).getpixel((50, 170))[1 + i % 2] > 200
                ):
                    seen = True
                    pixel.append(delta)
        results.update(clicks=len(pixel), pixel_ms=stats(pixel), ack_ms=stats(ack))
        results["pixel_samples"] = [round(x, 2) for x in pixel]
        assert c.wait(sid, "hits-20")["summary"]["title"] == "hits-20"
        if not old:
            async with stream("?fps=5", queue=1) as paused:
                assert frame(await receive(paused))
                # Stop consuming this viewer. The active viewer should keep updating.
                start = time.monotonic()
                frames = 0
                while time.monotonic() - start < 1:
                    assert frame(await receive(ws))
                    frames += 1
                assert frames >= 12
                results["frames_with_paused_viewer"] = frames
                await send(ws, "up", button=0, success=False)
                await send(ws, "move", x=180, y=170)
                await send(ws, "down", button=0)
                await send(ws, "down", button=0, success=False)
                await send(ws, "click", success=False)
                await send(ws, "move", x=190, y=190)
                await send(ws, "up", button=0)
                results["drag_guard"] = True
                # Drain queued frames before closing the paused reader.
                for _ in range(5):
                    assert frame(await receive(paused))
            async with stream("?fps=5") as spectator:
                assert frame(await receive(spectator))
                start = time.monotonic()
                for _ in range(3):
                    assert frame(await receive(spectator))
                span = time.monotonic() - start
                assert span >= 0.48, span
                results["spectator_fps"] = round(3 / span, 2)
                await send(spectator, "click", False)
                await send(ws, "click", x=60, y=40, seq=1)
                duplicate = await send(ws, "click", x=60, y=40, seq=1, success=False)
                assert duplicate["seq"] == 1 and duplicate["error"] == "STALE_SEQUENCE"
                await send(ws, "click", x=-1, y=40, seq=2, success=False)
                await send(ws, "release")
                await send(spectator, "takeover")
                c.call(path + "/act", dict(action="click", target=button), status=409)
                await send(spectator, "release")
            await send(ws, "takeover")
            await send(ws, "click", x=70, y=40)
            await send(ws, "release")
            c.wait(sid, "hits-22")
            results["shared_and_handoff"] = True
        else:
            await send(ws, "release")
        times = []
        for i in range(10):
            t = time.monotonic()
            c.call(path + "/act", dict(action="click", target=button, duration_ms=0))
            times.append(1000 * (time.monotonic() - t))
        expected = "hits-30" if old else "hits-32"
        assert c.wait(sid, expected)["summary"]["title"] == expected
        if not old:
            # Start a real task, then interrupt its wait. Even if the human
            # satisfies the predicate, the old final click must never run.
            click = dict(action="click", target=button, duration_ms=0)
            request = dict(
                idempotency_key="interrupt",
                steps=[
                    click,
                    dict(action="wait", wait=dict(mode="app_condition",
                         title_contains="hits-34", timeout_ms=10000)),
                    click,
                ],
            )
            task = asyncio.create_task(asyncio.to_thread(
                c.call, path + "/turn-once", request
            ))
            await asyncio.to_thread(c.wait, sid, "hits-33")
            assert (await send(ws, "takeover"))["control"]
            await send(ws, "click", x=70, y=40)
            assert not (await send(ws, "release"))["control"]
            interrupted = await asyncio.wait_for(task, 4)
            assert interrupted["completed"] == 1
            assert interrupted["failed"]["index"] == 1
            assert interrupted["failed"]["code"] in ("CONTROL_BUSY", "CONTROL_CHANGED")
            assert c.call(path + "/turn-once", request) == interrupted
            fresh = c.call(path + "/turn", {})
            assert fresh["view"]["title"] == "hits-34"
            assert fresh["view"]["mode"] == "full"
            results["handoff"] = [interrupted["failed"]["code"], fresh["view"]["title"]]
        results["agent_ms"] = stats(times)
        results["agent_samples"] = [round(x, 2) for x in times]
        results["ack_samples"] = [round(x, 2) for x in ack]
    print(json.dumps(results), flush=True)


if __name__ == "__main__":
    if os.getenv("REMOTE_BASE"):
        fleet.BIN = pathlib.Path(os.environ["REMOTE_BASE"])
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Site) as site,
    ):
        threading.Thread(target=site.serve_forever, daemon=True).start()
        c = fleet.Cluster(pathlib.Path(d), site)
        try:
            for node in "BA":
                c.launch(node)
            asyncio.run(test(c))
        finally:
            for node in "AB":
                c.stop(node)
            site.shutdown()

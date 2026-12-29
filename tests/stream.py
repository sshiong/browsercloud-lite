"""Measure a textured page over A -> B and check two simultaneous output sizes."""

import asyncio
import http.server
import io
import json
import os
import pathlib
import statistics
import tempfile
import threading
import time
import urllib.request

import fleet
from PIL import Image
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus


class Site(fleet.Site):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(b"""<style>body{margin:0}i{position:absolute;top:1px;background:red;width:50px;height:50px;animation:a 1s linear infinite alternate}@keyframes a{to{transform:translateX(300px)}}</style>
<canvas id=c width=1920 height=1200></canvas><i></i><script>
let g=c.getContext('2d'), seed=1
for(let i=0;i<22000;i++){
seed=(Math.imul(seed,1664525)+1013904223)>>>0
g.fillStyle='hsl('+seed%360+' 40% 55%)'
g.fillRect(seed%1920,(seed>>>12)%1200,22,9)
}
document.title="textured"
</script>""")


async def test(c):
    sid = c.call(
        fleet.API,
        {"start_url": c.origin, "interactive": True, "allowed_private_hosts": c.policy},
        status=201,
    )["session"]["sessionId"]
    c.wait(sid, "textured")

    # Shape encrypted downlink bytes only. No TLS termination or application parsing.
    async def relay(reader, writer):
        upstream, sender = await asyncio.open_connection("127.0.0.1", c.ports["A"])

        async def pump(src, dst, limited):
            try:
                while data := await src.read(16384):
                    if limited:
                        await asyncio.sleep(len(data) / 2_000_000)
                    dst.write(data)
                    await dst.drain()
            except ConnectionError:
                pass
            finally:
                dst.close()

        await asyncio.gather(pump(reader, sender, False), pump(upstream, writer, True))

    def stream(params, port=None, fps=60):
        return connect(
            f"wss://127.0.0.1:{port or c.ports['A']}{fleet.API}/{sid}/screen?format=jpeg&fps={fps}"
            + params,
            additional_headers=c.headers("A"),
            ssl=fleet.context(c.env["A"]["LITE_FLEET_A_CERT"]),
            proxy=None,
            close_timeout=0.25,
        )

    def counters():
        req = urllib.request.Request(
            f"https://127.0.0.1:{c.ports['B']}/metrics", headers=c.headers("B")
        )
        with c.clients["B"].open(req, timeout=4) as r:
            return {
                k.removeprefix("browsercloud_lite_"): int(v)
                for line in r.read().decode().splitlines()
                if line.startswith("browsercloud_lite_frame")
                for k, v in [line.split()]
            }

    async def measure(ws):
        async def receive():
            while True:
                m = await asyncio.wait_for(ws.recv(), 4)
                if isinstance(m, bytes):
                    return m

        for _ in range(4):
            await receive()
        before = counters() if os.getenv("FPS_MATRIX") else {}
        start = time.monotonic()
        sizes = []
        while time.monotonic() - start < 1.5:
            data = await receive()
            sizes.append(len(data))
        elapsed = time.monotonic() - start
        return {
            "rates": {
                k: round((v - before[k]) / elapsed, 2) for k, v in counters().items()
            }
            if before
            else {},
            "fps": round(len(sizes) / elapsed, 1),
            "bytes": statistics.median(sizes),
            "jpeg_Bps": round(sum(sizes) / elapsed),
            "size": Image.open(io.BytesIO(data)).size,
        }

    if os.getenv("FPS_MATRIX"):
        for fps in (5, 15, 30, 60):
            async with stream("", fps=fps) as ws:
                print(json.dumps(dict(requested=fps, **await measure(ws))), flush=True)
            await asyncio.sleep(0.25)
        return
    if os.getenv("LIMIT_LINK"):
        async with await asyncio.start_server(relay, "127.0.0.1", 0) as proxy:
            port = proxy.sockets[0].getsockname()[1]
            for query in ("&quality=40", "&quality=40&max_width=480&max_height=360"):
                samples = []
                for _ in range(5):
                    async with stream(query, port) as ws:
                        start = time.monotonic()
                        data = await asyncio.wait_for(ws.recv(), 4)
                        samples.append(round(1000 * (time.monotonic() - start), 2))
                        assert isinstance(data, bytes)
                    await asyncio.sleep(0.1)
                print(
                    json.dumps(
                        {
                            "query": query,
                            "first_jpeg_ms": samples,
                            "median": statistics.median(samples),
                            "bytes": len(data),
                        }
                    ),
                    flush=True,
                )
        return
    async with stream("") as native:
        initial = await measure(native)
        async with stream("&quality=40&max_width=480&max_height=360") as small:
            a, b = await asyncio.gather(measure(native), measure(small))
            if not os.getenv("REMOTE_BASE"):
                async with stream("&max_width=400") as second:
                    assert isinstance(await asyncio.wait_for(second.recv(), 4), bytes)
                    try:
                        async with stream("&max_width=350"):
                            raise AssertionError("third scaled feed admitted")
                    except InvalidStatus as e:
                        assert e.response.status_code in (429, 502)
                    async with stream("&max_width=400") as shared:
                        assert isinstance(
                            await asyncio.wait_for(shared.recv(), 4), bytes
                        )

        print(json.dumps({"initial": initial, "full": a, "scaled": b}), flush=True)
        if not os.getenv("REMOTE_BASE"):
            assert a["size"] == initial["size"] and a["size"][0] > 480
            assert (
                b["size"][0] <= 480 and b["size"][1] <= 360 and b["bytes"] < a["bytes"]
            )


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
            for n in "BA":
                c.launch(n)
            asyncio.run(test(c))
        finally:
            for n in "AB":
                c.stop(n)
            site.shutdown()

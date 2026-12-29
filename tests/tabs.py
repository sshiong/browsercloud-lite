"""Separate Chromium sessions, shared tab state and input fencing over the real A/B relay."""

import asyncio
import base64
import http.server
import json
import io
import os
from PIL import Image
import pathlib
import tempfile
import threading
import time

import fleet
from websockets.asyncio.client import connect


class Site(fleet.Site):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(b"""<title>initial</title><style>body{margin:0;background:#6cf}button{width:160px;height:80px}</style>
<button onclick="document.title='clicked-'+location.pathname.slice(1)">click</button>
<input aria-label="Editor">
<script>
document.body.style.background=location.pathname=='/one'?'red':'blue';
if(location.pathname=='/one'){localStorage.demo='yes';document.cookie='demo=yes; Path=/'}
document.title=location.pathname.slice(1)+(localStorage.demo&&document.cookie.includes('demo=yes')?'-shared':'-empty')
</script>""")


async def test(c):
    def create(page):
        return c.call(
            fleet.API,
            dict(
                start_url=c.origin + "/" + page,
                allowed_private_hosts=c.policy,
                interactive=True,
                isolation_mode="context" if os.getenv("TEST_CONTEXT") == "1" else "process",
            ),
            status=201,
        )["session"]["sessionId"]

    a, b = await asyncio.gather(
        *(asyncio.to_thread(create, p) for p in ("one", "other"))
    )
    assert a != b
    for sid, title in ((a, "one-shared"), (b, "other-empty")):
        summary = c.wait(sid, title)["summary"]
        assert len(summary["tabs"]) == 1
        assert {"textbox", "button"} <= {v["role"] for v in summary["targets"]}

    origin = f"https://127.0.0.1:{c.ports['A']}"

    def stream(sid):
        return connect(
            f"wss://127.0.0.1:{c.ports['A']}{fleet.API}/{sid}/screen?format=jpeg",
            origin=origin,
            subprotocols=[
                "lite-v1",
                base64.urlsafe_b64encode(c.env["A"]["LITE_FLEET_A_TOKEN"].encode())
                .decode()
                .rstrip("="),
            ],
            ssl=fleet.context(c.env["A"]["LITE_FLEET_A_CERT"]),
            proxy=None,
        )

    seq = 0

    async def send(ws, op, expected=None, error=None, **kw):
        nonlocal seq
        seq += 1
        if expected:
            kw["expected_tab"] = expected
        await ws.send(json.dumps(dict(op=op, seq=seq, **kw)))
        while True:
            msg = await asyncio.wait_for(ws.recv(), 5)
            if isinstance(msg, bytes):
                continue
            r = json.loads(msg)
            if r.get("seq") != seq:
                continue
            assert r.get("error") == error and r["ok"] == (error is None), (
                op,
                r.get("error"),
            )
            return r

    async def frame(ws, channel=None):
        while True:
            msg = await asyncio.wait_for(ws.recv(), 5)
            if isinstance(msg, bytes) and msg.startswith(b"\xff\xd8"):
                if channel is not None:
                    pixel = Image.open(io.BytesIO(msg)).getpixel((50, 180))
                    assert pixel[channel] > 200 and pixel[2 - channel] < 50, pixel
                return

    async with stream(a) as x, stream(b) as y:
        t1 = (await send(x, "tabs"))["activeTabId"]
        t3 = (await send(y, "tabs"))["activeTabId"]
        await send(x, "open_tab", t1, "TAKEOVER_REQUIRED")
        await send(x, "takeover", t1)
        await send(y, "takeover", t3)
        await send(x, "close_tab", t1, "LAST_TAB", tab_id=t1)
        start = time.monotonic()
        r = await send(x, "open_tab", t1, url=c.origin + "/two")
        t2 = r["activeTabId"]
        assert t1 != t2 and r["control"] and len(r["tabs"]) == 2 and r["switched"]
        await frame(x)
        opened = round(1000 * (time.monotonic() - start), 1)
        c.wait(a, "two-shared")
        await send(x, "switch_tab", t2, "TAB_ACTION_FAILED", tab_id=t3)
        await send(x, "resize", t1, "STALE_TAB", width=500, height=360)
        await send(x, "click", t1, "STALE_TAB", x=40, y=30)
        await send(x, "click", t2, x=40, y=30)
        await send(y, "click", t3, x=40, y=30)
        c.wait(a, "clicked-two")
        c.wait(b, "clicked-other")
        times = []
        for old, new in [(t2, t1), (t1, t2)] * 4:
            start = time.monotonic()
            r = await send(x, "switch_tab", old, tab_id=new)
            assert r["activeTabId"] == new and r["control"] and r["switched"]
            await frame(x, 0 if new == t1 else 2)
            times.append(round(1000 * (time.monotonic() - start), 1))
        r = await send(x, "close_tab", t2, tab_id=t2)
        assert r["activeTabId"] == t1 and len(r["tabs"]) == 1
        await frame(x)
        await send(x, "navigate", t1, url=c.origin + "/next")
        c.wait(a, "next-shared")
        await send(x, "history", t1, delta=-1)
        c.wait(a, "one-shared")
        await send(x, "history", t1, delta=1)
        c.wait(a, "next-shared")
        await send(x, "history", t1, delta=-1)
        c.wait(a, "one-shared")
        await send(x, "release")
        await send(y, "release")
        c.wait(a, "one-shared")
        c.wait(b, "clicked-other")

        async def changed(active):
            while True:
                msg = await asyncio.wait_for(x.recv(), 3)
                if isinstance(msg, str):
                    data = json.loads(msg)
                    if data.get("activeTabId") == active and data.get("switched"):
                        assert not data["control"]
                        await frame(x)
                        return

        c.mcp("act", session_id=a, action="open_tab", tab_url=c.origin + "/agent")
        info = c.mcp("observe", session_id=a, mode="tabs")
        t4 = info["activeTabId"]
        assert t4 != t1 and len(info["tabs"]) == 2 and "summary" not in info
        await changed(t4)
        c.wait(a, "agent-shared")
        c.mcp("act", session_id=a, action="switch_tab", tab_id=t1)
        await changed(t1)
        c.mcp("act", session_id=a, action="close_tab", tab_id=t4)
        c.wait(a, "one-shared")
        assert len(c.call(fleet.API)["sessions"]) == 2
        print(
            json.dumps(
                dict(
                    sessions=2,
                    tabs=[2, 1],
                    shared=True,
                    isolated=True,
                    stale_rejected=True,
                    history=True,
                    agent_push=True,
                    open_ms=opened,
                    switch_frame_ms=times,
                )
            )
        )


if __name__ == "__main__":
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Site) as site,
    ):
        threading.Thread(target=site.serve_forever, daemon=True).start()
        c = fleet.Cluster(pathlib.Path(d), site)
        c.config.write_text(c.config.read_text().replace("capacity=1", "capacity=2"))
        try:
            for n in "BA":
                c.launch(n)
            asyncio.run(test(c))
        finally:
            for n in "AB":
                c.stop(n)
            site.shutdown()

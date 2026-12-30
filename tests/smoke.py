"""Local acceptance only. Python 3 + websockets, no runtime dependency."""

import base64
import http.server as http
import json
import os
import pathlib
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request as u

from websockets.sync.client import connect

stage = sys.argv[1]
page = b"""<title>fixture</title><style>body{height:2400px;margin:0}button{width:120px;height:60px}i{position:absolute;width:40px;height:40px;background:red;animation:go 1s linear infinite alternate}@keyframes go{to{transform:translateY(250px)}}</style><button id=b>Press</button><input aria-label=editor><i></i><script>
if(document.cookie.includes('fixture=on')&&localStorage.fixture=='yes')document.title='restored'
b.onclick=()=>{document.cookie='fixture=on; max-age=86400';localStorage.fixture='yes';document.body.style.background=document.body.style.background=='blue'?'lime':'blue'}
let log=[];for(let k of ['keydown','keyup','mousedown','mouseup','click','mousemove'])addEventListener(k,e=>{if(k=='mousemove'&&!e.buttons)return;log.push(k+':'+(e.key||[e.clientX,e.clientY]));document.title=log.join('|')})
</script><input aria-label=upload type=file onchange="this.files[0].text().then(t=>document.title=t)"><a download="sample.txt" href="/fixture">Fetch</a><a download="large.bin" href="/large">Large</a>"""


class Handler(http.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/drop":
            self.close_connection = True
            return
        if self.path == "/large":
            self.send_response(200)
            self.send_header("Content-Disposition", "attachment; filename=large.bin")
            self.send_header("Content-Length", str(9 << 20))
            self.end_headers()
            try:
                for _ in range(144):
                    self.wfile.write(bytes(65536))
            except OSError:
                pass
            return
        if self.path == "/fixture":
            self.send_response(200)
            self.send_header(
                "Content-Disposition", 'attachment; filename="../sample.txt"'
            )
            self.end_headers()
            self.wfile.write(b"synthetic-download")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(page)


srv = http.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=srv.serve_forever, daemon=True).start()
origin = "http://127.0.0.1:" + str(srv.server_port)
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
addr = "127.0.0.1:" + str(port)
root = "http://" + addr
api = "/api/v1/lite/sessions"
headers = {
    "Authorization": "Bearer " + secrets.token_urlsafe(40),
    "Content-Type": "application/json",
}
results = dict(
    stage=stage,
    build=os.getenv("BUILD", "debug"),
    headed=os.getenv("LITE_HEADED") == "true",
)
opener = u.build_opener(u.ProxyHandler({}))


def call(path, data=None, status=200, auth=None, method=None):
    req = u.Request(
        root + path,
        None if data is None else json.dumps(data).encode(),
        auth or headers,
        method=method,
    )
    try:
        r = opener.open(req, timeout=320 if stage == "waits" else 60)
    except urllib.error.HTTPError as e:
        r = e
    raw = r.read()
    if r.code != status:
        raise AssertionError(
            (path, r.code, raw[:200] if "tokens" not in path else "token error")
        )
    return json.loads(raw)


def create(**params):
    if stage == "hot":
        params["isolation_mode"] = os.getenv("TEST_ISOLATION", "process")
    if stage in ("context", "context_crash", "context_idle"):
        params["isolation_mode"] = "context"
    t = time.monotonic()
    r = call(
        api, dict(start_url=origin, allowed_private_hosts=["127.0.0.1"], **params), 201
    )["session"]
    assert r["state"] == "RUNNING"
    results.setdefault("create_ms", []).append(round(1000 * (time.monotonic() - t), 1))
    return api + "/" + r["sessionId"]


def observe(s):
    for _ in range(20):
        v = call(s + "/observe", {})
        if {"button", "textbox"} <= {a["role"] for a in v["summary"]["targets"]}:
            return v
        time.sleep(0.1)
    raise AssertionError(str(v)[:350])


def target(v, role):
    return next(a["element_id"] for a in v["summary"]["targets"] if a["role"] == role)


def click(s, status=200):
    return call(s + "/act", dict(action="click", target=button), status)


def mcp(name, s, **params):
    r = call(
        "/mcp",
        dict(
            jsonrpc="2.0",
            id=1,
            method="tools/call",
            params=dict(
                name=name, arguments=dict(session_id=s.split("/")[-1], **params)
            ),
        ),
    )["result"]
    assert not r.get("isError"), r
    return json.loads(r["content"][0]["text"])


def test():
    global button, p
    for i in range(100):
        try:
            results["health"] = call("/healthz")["status"]
            break
        except OSError:
            time.sleep(0.05)
    assert results["health"] == "UP"
    if stage == "context_idle":
        a = create()
        b = create()
        observe(a)
        begin = time.monotonic()
        while time.monotonic() - begin < 55:
            observe(b)
            if call(api)["count"] == 1:
                break
            time.sleep(1)
        assert call(api)["count"] == 1
        assert observe(b)["summary"]["title"] == "fixture"
        call(a + "/observe", {}, 422)
        results["idle_expired_s"] = round(time.monotonic() - begin, 2)
        p.terminate()
        p.wait(20)
        assert not list((pathlib.Path(data) / "contexts").glob("ses_ctx_*"))
        p = subprocess.Popen(
            ["target/" + os.getenv("BUILD", "debug") + "/browsercloud-lite"],
            env=env,
            stdout=subprocess.DEVNULL,
        )
        for _ in range(100):
            try:
                if call("/healthz")["status"] == "UP":
                    break
            except OSError:
                time.sleep(0.05)
        assert call(api)["count"] == 0
        assert call("/api/v1/lite/profiles")["profiles"] == []
        results["closed_after_restart"] = True
        return
    if stage == "context_crash":

        def parents():
            return {
                int(row.split()[0])
                for row in subprocess.check_output(
                    ["ps", "-axo", "pid=,ppid=,command="], text=True
                ).splitlines()
                if len(row.split()) > 2
                and row.split()[1] == str(p.pid)
                and "--user-data-dir=" + data + "/contexts/" in row
            }

        a = create()
        (first,) = parents()
        b = create()
        assert parents() == {first}
        c = create()
        assert len(parents()) == 2
        os.kill(first, signal.SIGKILL)
        time.sleep(0.4)
        for closed in [a, b]:
            call(closed + "/observe", {}, 422)
        assert observe(c)["summary"]["title"] == "fixture"
        d = create()
        assert len(parents()) == 1 and observe(d)["summary"]["title"] == "fixture"
        assert call(api)["count"] == 2
        call(d + "/close", dict(hibernate=False))
        call(c + "/close", dict(hibernate=False))
        assert not parents()
        results.update(survived=True, reallocated=True)
        return
    if stage == "tokens":
        subprocess.run(
            [sys.executable, "tests/turn_cost.py", str(port), "50"],
            input=headers["Authorization"][7:] + "\n",
            text=True,
            check=True,
        )
        return
    if stage in (
        "failure",
        "context",
        "churn",
        "soak",
        "turns",
        "multi",
        "waits",
        "hot",
    ):
        import statistics

        def counters():
            with opener.open(
                u.Request(root + "/metrics", headers=headers), timeout=3
            ) as r:
                return {
                    k.removeprefix("browsercloud_lite_"): int(v)
                    for line in r.read().decode().splitlines()
                    if line.startswith("browsercloud_lite_")
                    for k, v in [line.split()]
                }

        def usage():
            rows = subprocess.check_output(
                ["ps", "-axo", "pid=,ppid=,rss=,%cpu="], text=True
            )
            tree = {
                int(a): (int(b), int(c), float(d))
                for a, b, c, d in (r.split() for r in rows.splitlines())
            }
            ids = {p.pid}
            while more := {k for k, v in tree.items() if v[0] in ids} - ids:
                ids.update(more)
            ids.remove(p.pid)
            pss = None
            if sys.platform == "linux":
                try:
                    pss = sum(
                        int(line.split()[1])
                        for i in ids
                        for line in pathlib.Path(f"/proc/{i}/smaps_rollup")
                        .read_text()
                        .splitlines()
                        if line.startswith("Pss:")
                    )
                except OSError:
                    pass
            cache = pathlib.Path(data) / "cache"
            sizes = []
            for directory in cache.glob("ses_*"):
                try:
                    sizes.append(
                        sum(
                            f.stat().st_size
                            for f in directory.rglob("*")
                            if f.is_file() and not f.is_symlink()
                        )
                    )
                except FileNotFoundError:
                    pass
            results.setdefault("storage", []).append(
                dict(
                    pss_kib=pss,
                    caches_bytes=sorted(sizes),
                    tasks=counters().get("async_tasks"),
                )
            )
            return [
                tree[p.pid][1],
                tree[p.pid][2],
                len(ids),
                sum(tree[i][1] for i in ids),
                sum(tree[i][2] for i in ids),
            ]

        if stage == "failure":
            for i in range(int(os.getenv("COUNT", 100))):
                call(
                    api,
                    dict(
                        start_url=origin + "/drop", allowed_private_hosts=["127.0.0.1"]
                    ),
                    422,
                )
                assert call(api)["count"] == 0
            results["failures"] = i + 1
            results["after"] = usage()
            assert results["after"][2] == 0
            req = dict(
                idempotency_key="create1",
                start_url=origin,
                allowed_private_hosts=["127.0.0.1"],
            )
            r = call(api, req, 201)
            assert call(api, req, 201) == r
            call(api, dict(req, name="different"), 409)
            observe(api + "/" + r["session"]["sessionId"])
            return
        if stage == "churn":
            for i in range(int(os.getenv("COUNT", 500))):
                s = create()
                call(s + "/close", {"hibernate": False})
                if (i + 1) % 50 == 0:
                    results[i + 1] = usage()
            assert call(api)["count"] == 0 and usage()[2] == 0
            results["create_ms"] = statistics.median(results["create_ms"])
            return
        s = create()
        observe(s)
        results["initial"] = usage()
        if stage == "context":
            sessions = [s]
            for i in range(2, 9):
                sessions.append(create())
                assert len(observe(sessions[-1])["summary"]["tabs"]) == 1
                if i in (2, 4, 8):
                    results[i] = usage()
            assert len(list((pathlib.Path(data) / "contexts").glob("ses_ctx_*"))) == 2
            for a in sessions[::2]:
                call(
                    a + "/act",
                    dict(
                        action="click",
                        target=target(observe(a), "button"),
                        duration_ms=0,
                    ),
                )
            for i, a in enumerate(sessions):
                call(a + "/navigate", dict(url=origin + "/verify"))
                assert observe(a)["summary"]["title"] == (
                    "fixture" if i % 2 else "restored"
                )
            a, b = sessions[:2]
            other = call(b + "/observe", dict(mode="tabs"))["activeTabId"]
            call(a + "/act", dict(action="open_tab", tab_url=origin + "/new"))
            tabs = call(a + "/observe", dict(mode="tabs"))
            assert len(tabs["tabs"]) == 2 and len(observe(b)["summary"]["tabs"]) == 1
            assert observe(a)["summary"]["title"] == "restored"
            call(a + "/act", dict(action="switch_tab", tab_id=other), 422)
            call(a + "/act", dict(action="close_tab", tab_id=other), 422)
            call(a + "/act", dict(action="close_tab", tab_id=tabs["activeTabId"]))
            assert len(observe(a)["summary"]["tabs"]) == 1
            call(a + "/files", dict(op="list"), 422)
            call(a + "/profile", dict(action="save"), 422)
            call(a + "/close", dict(hibernate=True), 422)
            results["storage_isolation"] = results["foreign_tab_rejected"] = True
            for a in sessions[:-1]:
                call(a + "/close", dict(hibernate=False))
            assert observe(sessions[-1])["summary"]["title"] == "fixture"
            call(sessions[-1] + "/close", dict(hibernate=False))
            results["after"] = usage()
            assert not results["after"][2]
            assert not list((pathlib.Path(data) / "contexts").glob("ses_ctx_*"))
            untrusted = call(api, dict(isolation_mode="context"), 201)["session"]
            limited = api + "/" + untrusted["sessionId"]
            allowed = create()
            call(limited + "/navigate", dict(url=origin), 403)
            call(
                limited + "/network-policy/authorize",
                dict(host="127.0.0.1", mode="once"),
            )
            call(limited + "/navigate", dict(url=origin))
            assert observe(allowed)["summary"]["title"] == "fixture"
            for item in (limited, allowed):
                call(item + "/close", dict(hibernate=False))
            results["policy_isolation"] = True
            return
        if stage == "multi":
            for i in range(2, 9):
                observe(create())
                if i in (2, 4, 8):
                    results[i] = usage()
        elif stage == "hot":
            results["mode"] = os.getenv("TEST_ISOLATION", "process")
            for _ in range(4):
                call(s + "/turn", {})
            before = counters()
            samples = []
            for _ in range(300):
                t = time.perf_counter()
                reply = call(s + "/turn", {"brief": True})
                samples.append(1000 * (time.perf_counter() - t))
                assert reply["title"] == "fixture" and reply["full"]
            change = {
                key: value - before[key]
                for key, value in counters().items()
                if key.endswith("_total") and key in before
            }
            results["ms"] = [round(sorted(samples)[i], 3) for i in (149, 284, 296)]
            results["cdp_calls"] = change["snapshot_cdp_total"]
            results["probe_bytes"] = change.get("probe_request_bytes_total")
            results["collect_us"] = change["collect_us_total"]
            assert change["full_collect_total"] == 300
            if results["probe_bytes"] is not None:
                assert 0 < results["probe_bytes"] < 300 * 512
            # The handle must not retain an old document or the input geometry.
            call(
                s + "/act",
                dict(
                    action="click", target=target(observe(s), "button"), duration_ms=0
                ),
            )
            assert "click:" in call(s + "/turn", {"brief": True})["title"]
            call(s + "/navigate", dict(url=origin + "/fresh"))
            for _ in range(4):
                assert call(s + "/turn", {"brief": True})["title"] == "restored"
            results["after"] = usage()
        elif stage == "turns":
            ms = []
            before = counters()
            begin = time.monotonic()
            for _ in range(100):
                t = time.monotonic()
                call(s + "/turn", {})
                ms.append(1000 * (time.monotonic() - t))
            elapsed = time.monotonic() - begin
            diff = {
                k: v - before[k]
                for k, v in counters().items()
                if k.endswith("_total") and k in before
            }
            results["counter_deltas"] = diff
            results["elapsed"] = round(elapsed, 3)
            results["ms"] = [round(sorted(ms)[i], 2) for i in (49, 94, 98)]
        elif stage == "soak":
            for i in range(31):
                time.sleep(60)
                results[i] = usage()
                print(json.dumps(dict(minute=i + 1, resources=results[i])), flush=True)
                assert call("/healthz")["status"] == "UP"
            observe(s)
        else:
            for seconds in (30, 60, 300):
                t = time.monotonic()
                reply = call(
                    s + "/wait",
                    dict(
                        mode="app_condition",
                        title_contains="never-here",
                        timeout_ms=seconds * 1000,
                    ),
                )
                assert (
                    reply["reason"] == "WAIT_TIMEOUT"
                    and call("/healthz")["runningSessions"] == 1
                )
                results[seconds] = round(time.monotonic() - t, 2)
        results["after"] = usage()
        return
    global page
    if stage == "passive":
        import io
        from PIL import Image

        page = b"""<body style="background:blue"><button>fixture</button><input><script>
        const start=performance.now()
        function paint(t){
          if(t-start>1550){document.body.style.background='lime';return}
          document.body.style.background='rgb('+Math.floor(t%255)+',0,190)'
          requestAnimationFrame(paint)
        }requestAnimationFrame(paint)
        </script></body>"""
        s = create()
        observe(s)
        with connect(
            "ws://" + addr + s + "/screen?format=jpeg&fps=5",
            additional_headers=headers,
            proxy=None,
            close_timeout=1,
        ) as ws:
            passive_start = time.monotonic()
            received = 0
            while time.monotonic() - passive_start < 5:
                raw = ws.recv(timeout=2)
                if not isinstance(raw, bytes):
                    continue
                received += 1
                if Image.open(io.BytesIO(raw)).getpixel((120, 130))[1] > 200:
                    break
            else:
                raise AssertionError("static tail missing")
            results["frames_through_tail"] = received
            while (
                time.monotonic() - passive_start < 50
                and call("/healthz")["runningSessions"]
            ):
                time.sleep(0.5)
            assert call(api)["sessions"][0]["state"] == "HIBERNATED"
            results["passive_idle_s"] = round(time.monotonic() - passive_start, 1)
        assert observe(s)["summary"]["targets"]
        return
    if stage == "focus":
        page = b"""<button>test</button><input aria-label=editor onfocus="document.querySelector('textarea').focus()"><textarea></textarea>"""
        s = create()
        editor = target(observe(s), "textbox")
        r = call(
            s + "/act-batch",
            dict(steps=[dict(action="type", target=editor, value="fixture")]),
        )
        assert not r["succeeded"] and "FOCUS_CHANGED" in r["steps"][0]["error"], r
        assert "fixture" not in json.dumps(observe(s))
        page = b"""<title>ready</title><button onmouseenter="this.after(this.cloneNode(true))" onclick="document.title='wrong'">choice</button><input>"""
        call(s + "/navigate", dict(url=origin + "/hover"))
        item = target(observe(s), "button")
        batch = call(
            s + "/act-batch",
            dict(steps=[dict(action="click", target=item, duration_ms=0)]),
        )
        assert not batch["succeeded"] and observe(s)["summary"]["title"] == "ready"
        results["hover_ambiguous"] = True
        return
    if stage == "region":
        page = b'<section id="box"><button>test</button></section><input aria-label=editor>'
        s = create()
        before = observe(s)
        reg = call(
            s + "/observe",
            dict(mode="region", query="#box", since_cursor=before["stateCursor"]),
        )
        assert reg["mode"] == "region", reg["mode"]
        for _ in range(3):
            reg = call(
                s + "/observe",
                dict(mode="region", query="#box", since_cursor=reg["stateCursor"]),
            )
            assert reg["mode"] == "region"
        first = call(s + "/turn", dict(brief=True))
        second = call(
            s + "/turn",
            dict(
                brief=True,
                visible_only=True,
                omit_values=True,
                since_cursor=first["cursor"],
            ),
        )
        assert second["reset"]
        for fmt in ("text", "structured"):
            reply = call(
                "/mcp",
                dict(
                    jsonrpc="2.0",
                    id=101,
                    method="tools/call",
                    params={
                        "name": "browser_turn",
                        "arguments": {"session_id": s.split("/")[-1], "brief": True},
                        "_meta": {"browsercloud.dev/result": fmt},
                    },
                ),
            )["result"]
            assert bool(reply["content"]) == (fmt == "text") and (
                "structuredContent" in reply
            ) == (fmt == "structured")
        assert (
            call(
                s + "/observe",
                dict(mode="region", query="#box", since_cursor="expired"),
            )["mode"]
            == "tree"
        )
        page = b"<input aria-label=editor>" + b"".join(
            f'<button onclick="document.title=this.textContent">choice{i}</button>'.encode()
            for i in range(500)
        )
        call(s + "/navigate", dict(url=origin + "/dense"))
        r = call(
            s + "/observe",
            dict(mode="deep_find", query="choice499", include_hidden=True),
        )
        assert len(r["targets"]) == 1
        call(s + "/act", dict(action="click", target=r["targets"][0]["action_target"]))
        assert observe(s)["summary"]["title"] == "choice499"
        return
    if stage == "dense":
        import statistics

        for n in [50, 200, 500, 1000, 3000]:
            page = b"<input aria-label=editor>" + b"".join(
                f"<button>test{i}</button>".encode() for i in range(n - 1)
            )
            s = create()
            observe(s)
            values = []
            for _ in range(9):
                t = time.monotonic()
                r = observe(s)
                values.append(1000 * (time.monotonic() - t))
                assert len(r["summary"]["targets"]) == min(n, 200)
            results[n] = round(statistics.median(values), 2)
            call(s + "/close", {"hibernate": False})
        return
    if stage == "warm":
        for _ in range(100):
            if call("/healthz")["warmPoolReady"] == 1:
                break
            time.sleep(0.1)
        else:
            raise AssertionError(call("/healthz"))
        results["ready_ms"] = round(1000 * (time.monotonic() - start), 1)
    a = create()
    v = observe(a)
    button = target(v, "button")
    assert button and target(v, "textbox")
    results["observe"] = True
    if stage == "warm":
        assert call("/healthz")["warmPoolReady"] == 0
        results["warm_ms"] = results["create_ms"][0]
        observe(create())
        results["cold_ms"] = results["create_ms"][1]
        call(api, {}, 429)
    if stage == "proxy":
        from proxies import Proxy

        call(a + "/close", {})
        call(api, dict(proxy_url="socks5://u:p@127.0.0.1:1"), 400)
        for scheme in ["socks5", "https"]:
            fixture = Proxy(scheme, srv.server_port, page)

            def register(config):
                return call("/api/v1/lite/proxies", config, 201)["proxyRef"]

            ref = register(fixture.config())
            b = create(proxy_url=ref)
            for i in range(3):
                path = "/exit/" + str(i)
                call(b + "/navigate", dict(url=origin + path))
                assert (
                    observe(b)["summary"]["title"] == scheme
                    and path.encode() in fixture.hits
                )
            call(b + "/close", {})
            call(b + "/navigate", dict(url=origin + "/resume"))
            assert observe(b)["summary"]["title"] == scheme
            call(b + "/close", {})
            results[scheme] = True
            assert all(
                fixture.password.encode() not in f.read_bytes()
                for f in pathlib.Path(data).glob("lite.sqlite3*")
            )
            if scheme == "https":
                count = fixture.authorized
                ref = register({**fixture.config(), "sha256": "0" * 64})
                bad = call(
                    api, dict(proxy_url=ref, allowed_private_hosts=["127.0.0.1"]), 201
                )["session"]
                sid = api + "/" + bad["sessionId"]
                try:
                    call(sid + "/navigate", dict(url=origin))
                except AssertionError as err:
                    assert err.args[0][1] == 422
                assert (
                    fixture.authorized == count
                    and call(sid + "/observe", {})["summary"]["title"] != scheme
                )
                results["bad_pin_rejected"] = True
            fixture.shutdown()
            fixture.server_close()
    if stage == "grants":

        def issue(agent):
            token = call(
                "/api/v1/lite/tokens",
                dict(agentId=agent, label=agent, maxSessions=1),
                201,
            )["bearerToken"]
            return {**headers, "Authorization": "Bearer " + token}

        x = issue("one")
        y = issue("two")
        call(a + "/close", {})
        record = call(api, {}, 201, x)["session"]
        b = api + "/" + record["sessionId"]
        prof = "/api/v1/lite/profiles/" + record["profileId"]
        call(api, {}, 429, x)
        call(b + "/observe", {}, 403, y)
        assert call(prof + "/open", {})["collaborating"]
        call(b + "/navigate", dict(url=origin), 403, x)
        grant = b + "/network-policy/authorize"
        call(grant, dict(host="127.0.0.1", mode="once"), 403, x)
        call(grant, dict(host="127.0.0.1", mode="once"))
        call(b + "/navigate", dict(url=origin), 200, x)
        call(b + "/close", {}, 200, x)
        call(b + "/navigate", dict(url=origin), 403, x)
        call(grant, dict(host="127.0.0.1", mode="permanent"))
        call(b + "/navigate", dict(url=origin), 200, x)
        call(
            b + "/act",
            dict(action="click", target=target(observe(b), "button")),
            200,
            x,
        )
        call(b + "/close", {}, 200, x)
        call(prof + "/grants/one", method="DELETE")
        call(prof + "/grants", dict(agentId="two"))
        call(b + "/observe", {}, 403, x)
        c = api + "/" + call(prof + "/open", {}, 200, y)["session"]["sessionId"]
        call(c + "/navigate", dict(url=origin), 200, y)
        assert call(c + "/observe", {}, 200, y)["summary"]["title"] == "restored"
        results.update(quota=True, once=True, permanent=True, regrant=True)
    if stage == "idle":
        click(a)
        t = time.monotonic()
        r = call(
            a + "/wait",
            dict(mode="app_condition", title_contains="not-yet", timeout_ms=42000),
        )
        results["wait_seconds"] = round(time.monotonic() - t, 2)
        assert (
            r["reason"] == "WAIT_TIMEOUT" and call("/healthz")["runningSessions"] == 1
        )
        t = time.monotonic()
        while call("/healthz")["runningSessions"] and time.monotonic() - t < 50:
            time.sleep(1)
        assert call(api)["sessions"][0]["state"] == "HIBERNATED"
        results["idle_seconds"] = round(time.monotonic() - t, 2)
        assert observe(a)["summary"]["title"] == "restored"
        results["wake"] = True
    if stage == "profile":
        import concurrent.futures

        profile = call(api)["sessions"][0]["profileId"]
        click(a)
        b = create()
        observe(b)
        call(a + "/act", dict(action="open_tab", tab_url=origin), 429)

        def concurrent_op(**params):
            with concurrent.futures.ThreadPoolExecutor() as pool:
                task = pool.submit(call, a + "/profile", params)
                # Synchronize on Chromium shutdown or relaunch instead of
                # assuming a fast checkpoint always takes at least 100 ms.
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if task.done():
                        task.result()
                        raise AssertionError("missed profile transition")
                    if any(
                        item["profileId"] == profile
                        and item["state"] in ("HIBERNATED", "RESTORING")
                        for item in call(api)["sessions"]
                    ):
                        break
                    time.sleep(0.005)
                else:
                    raise AssertionError("profile transition timeout")
                observe(b)
                assert not task.done()
                return task.result()

        saved = concurrent_op(action="save")["checkpoint"]["checkpointId"]
        assert observe(a)["summary"]["title"] == "restored"
        assert concurrent_op(action="restore", checkpoint_id=saved)["restored"]
        assert observe(a)["summary"]["title"] == "restored"
        results.update(login=True, parallel=True, tab_limit=True)
        listing = subprocess.check_output(
            ["ps", "-axo", "pid=,ppid=,command="], text=True
        )
        (pid,) = [
            int(line.split()[0])
            for line in listing.splitlines()
            if len(line.split()) > 2
            and line.split()[1] == str(p.pid)
            and "--user-data-dir=" + data + "/profiles/" + profile in line
        ]
        os.kill(pid, signal.SIGKILL)
        time.sleep(0.4)
        t = time.monotonic()
        r = observe(a)
        results["recovery_ms"] = round(1000 * (time.monotonic() - t), 1)
        assert r["summary"]["title"] == "restored"
        results["crash"] = True
        p.terminate()
        p.wait(20)
        assert not (pathlib.Path(data) / "bootstrap-token").exists()
        assert not list(pathlib.Path(data).glob("transfer-*"))
        p = subprocess.Popen(
            p.args,
            env={k: v for k, v in env.items() if k != "LITE_BOOTSTRAP_TOKEN"},
            stdout=subprocess.DEVNULL,
        )
        for _ in range(100):
            try:
                if call("/healthz")["status"] == "UP":
                    break
            except OSError:
                time.sleep(0.05)
        assert observe(a)["summary"]["title"] == "restored"
        results["server_restart"] = True
    if stage == "batch":
        editor = target(v, "textbox")
        steps = [
            dict(action="click", target=button),
            dict(action="type", target=editor, value="batched"),
            dict(
                action="wait",
                wait=dict(mode="app_condition", text="batched", timeout_ms=2000),
            ),
            dict(action="scroll", delta_y=360),
        ]
        r = mcp("browser_act_batch", a, steps=steps)
        assert r["succeeded"] and len(r["steps"]) == 4, r
        results["step_ms"] = [x["durationMs"] for x in r["steps"]]
        bad = call(
            a + "/act-batch",
            dict(
                steps=[
                    dict(action="scroll", delta_y=-360),
                    dict(action="click", target="missing"),
                    steps[0],
                ]
            ),
        )
        assert (
            not bad["succeeded"]
            and len(bad["steps"]) == 2
            and bad["steps"][-1]["error"]
            and bad["steps"][-1]["index"] == 1
        )
        limit = call(
            a + "/act-batch",
            dict(
                steps=[
                    dict(
                        action="wait",
                        wait=dict(mode="app_condition", title_contains="never"),
                    )
                ],
                max_duration_ms=350,
            ),
        )
        assert (
            limit["steps"][0]["status"] == "TIMED_OUT" and limit["durationMs"] < 1000
        ), limit
        results.update(failed_index=1, timeout_ms=limit["durationMs"])
    if stage == "diff":
        editor = target(v, "textbox")
        mcp("browser_act", a, action="fill", target=editor, value="delta")
        d = mcp("browser_observe", a, mode="diff", since_cursor=v["stateCursor"])
        assert not d["fullRequired"] and any(
            x["element_id"] == editor and x["value"] == "delta"
            for x in d["diff"]["upserted_targets"]
        ), str(d)[:400]
        for _ in range(5):
            click(a)
        expired = call(a + "/observe", dict(mode="diff", since_cursor=v["stateCursor"]))
        assert expired["fullRequired"] and target(expired, "textbox") == editor
        assert not call(
            a + "/observe",
            dict(mode="diff", since_state_version=expired["stateVersion"]),
        )["fullRequired"]
        assert call(a + "/observe", dict(mode="diff", since_cursor="stale"))[
            "fullRequired"
        ]
        results.update(diff=True, stable_id=True, expired=True)
    if stage == "files":
        folder = pathlib.Path(data) / "inbox" / a.split("/")[-1]
        folder.mkdir(parents=True)
        (folder / "ok.txt").write_text("synthetic-upload")
        (folder / "sym").symlink_to(folder / "ok.txt")
        dest = next(
            x["element_id"]
            for x in v["summary"]["targets"]
            if x.get("control_type") == "file"
        )

        def upload(name, status=200):
            return call(a + "/files", dict(op="upload", name=name, target=dest), status)

        upload("../ok.txt", 400)
        upload("sym", 422)
        with open(folder / "large", "wb") as f:
            f.truncate(9 << 20)
        upload("large", 429)
        upload("ok.txt")
        assert observe(a)["summary"]["title"] == "synthetic-upload"
        call(a + "/act", dict(action="click", target=target(v, "link")))
        for _ in range(40):
            items = call(a + "/files", dict(op="list"))["downloads"]
            if items:
                break
            time.sleep(0.1)
        item = next(iter(items))
        b = create()
        call(b + "/files", dict(op="read", id=item), 404)
        assert (
            base64.b64decode(
                call(a + "/files", dict(op="read", id=item))["bytesBase64"]
            )
            == b"synthetic-download"
        )
        call(a + "/files", dict(op="read", id=item), 404)
        call(
            a + "/act",
            dict(
                action="click",
                target=next(
                    x["element_id"]
                    for x in v["summary"]["targets"]
                    if x["name"] == "Large"
                ),
            ),
        )
        time.sleep(1)
        assert not call(a + "/files", dict(op="list"))["downloads"]
        assert all(
            not list(d.iterdir())
            for d in pathlib.Path(data).glob("transfer-*/downloads")
        )
        results.update(
            upload=True, download=True, quota=True, isolated=True, download_quota=True
        )
    if stage == "motion":
        t = time.monotonic()
        click(a)
        results["click_ms"] = round(1000 * (time.monotonic() - t), 2)
        r = call(
            a + "/act",
            dict(
                action="drag", target=button, delta_x=137, delta_y=81, duration_ms=240
            ),
        )
        title = observe(a)["summary"]["title"]
        assert (
            title.startswith(
                "mousedown:60,30|mouseup:60,30|click:60,30|mousedown:60,30|mousemove:"
            )
            and "mousemove:197,111|mouseup:197,111" in title
        ), title
        moves = [
            int(x.split(":")[1].split(",")[0])
            for x in title.split("|")
            if x.startswith("mousemove")
        ]
        assert len(moves) > 3 and moves == sorted(moves)
        results.update(drag_ms=r["durationMs"], moves=len(moves), error_px=0)
    if stage == "screen":
        b = create()
        other = target(observe(b), "button")
        click(a)
        frames = []
        delays = []
        actions = []

        def read():
            j = json.loads(ws.recv(timeout=4))
            if "jpeg" in j:
                assert base64.b64decode(j["jpeg"])[:2] == b"\xff\xd8"
                frames.append(time.monotonic())
            return j

        def cmd(op, **kw):
            t = time.monotonic()
            ws.send(json.dumps(dict(op=op, **kw)))
            while "ok" not in (j := read()):
                pass
            assert j["ok"], j
            actions.append(round(1000 * (time.monotonic() - t), 2))

        with connect(
            "ws://" + addr + a + "/screen", additional_headers=headers, proxy=None
        ) as ws:
            while len(frames) < 2 or frames[-1] - frames[0] < 2:
                read()
            import io

            from PIL import Image

            results["fps"] = round((len(frames) - 1) / (frames[-1] - frames[0]), 2)
            cmd("takeover")
            click(a, 409)
            call(b + "/act", dict(action="click", target=other))
            cmd("move", x=30, y=25)
            for c in [1, 2, 1, 2, 1]:
                t = time.monotonic()
                cmd("click")
                while time.monotonic() - t < 2:
                    j = read()
                    if (
                        "jpeg" in j
                        and Image.open(
                            io.BytesIO(base64.b64decode(j["jpeg"]))
                        ).getpixel((30, 150))[c]
                        > 200
                    ):
                        break
                else:
                    raise AssertionError("visual response timeout")
                delays.append(round(1000 * (time.monotonic() - t), 2))
            cmd("key_down", key="Shift")
            cmd("release")
            click(a)
            cmd("takeover")
            cmd("key_down", key="Alt")
        time.sleep(0.15)
        click(a)
        title = observe(a)["summary"]["title"]
        assert (
            "click:60,30|"
            + "mousedown:30,25|mouseup:30,25|click:30,25|" * 5
            + "keydown:Shift|keyup:Shift|mousedown:60,30"
            in title
            and "keyup:Alt|mousedown:60,30" in title
        ), title
        results.update(
            click_to_pixel_ms=delays, ws_ack_ms=actions, order=True, independent=True
        )


with tempfile.TemporaryDirectory() as data:
    env = dict(
        os.environ,
        LITE_DATA_DIR=data,
        LITE_BOOTSTRAP_TOKEN=headers["Authorization"][7:],
        CHROMIUM_PATH=os.getenv(
            "CHROMIUM_PATH",
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        ),
        LITE_BIND_ADDR=addr,
        LITE_PORT=str(port),
        LITE_MAX_SESSIONS="8" if stage in ("multi", "context") else "2",
        LITE_WARM_POOL_SIZE="0",
        LITE_IDLE_TIMEOUT_SECONDS="30",
    )
    start = time.monotonic()
    env["LITE_UPLOAD_ROOT"] = data + "/inbox"
    if pathlib.Path(env["CHROMIUM_PATH"]).name in (
        "chrome-headless-shell",
        "headless_shell",
        "chromium-headless-shell",
    ):
        env["LITE_SHELL_RESTORE_ORIGINS"] = origin
        results["shell_restore"] = "allowlisted GET"
    if stage in ("context", "context_crash", "context_idle"):
        env["LITE_CONTEXTS_PER_BROWSER"] = "4" if stage == "context" else "2"
        env["LITE_MAX_SESSIONS"] = "8"
    if stage == "warm":
        env["LITE_WARM_POOL_SIZE"] = "1"
    if stage == "profile":
        env["LITE_TAB_LIMIT"] = "1"
    p = subprocess.Popen(
        ["target/" + os.getenv("BUILD", "debug") + "/browsercloud-lite"],
        env=env,
        stdout=subprocess.DEVNULL,
    )
    try:
        test()
        results["passed"] = True
    except Exception as exc:
        import traceback

        results["failure_line"] = traceback.extract_tb(exc.__traceback__)[-1].lineno
        results["failure_type"] = type(exc).__name__
        results["passed"] = False
        raise
    finally:
        p.send_signal(signal.SIGTERM)
        p.wait(20)
        results["seconds"] = round(time.monotonic() - start, 2)
        print(json.dumps(results), flush=True)

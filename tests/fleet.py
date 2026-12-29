"""Loopback integration test for the release binary. All secrets are ephemeral."""

import asyncio
import base64
import concurrent.futures
import http.client
import http.server
import json
import os
import pathlib
import secrets
import signal
import socket
import sqlite3
import ssl
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

BIN = pathlib.Path("target") / os.getenv("BUILD", "release") / "browsercloud-lite"
BROWSER = os.getenv(
    "CHROMIUM_PATH",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if os.uname().sysname == "Darwin"
    else "/usr/bin/chromium",
)
API = "/api/v1/lite/sessions"
barrier = threading.Barrier(2, timeout=8)
fixture = secrets.token_hex(16)
actions = set()


class Site(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        text = ""
        self.send_response(200)
        if self.path.startswith("/parallel/"):
            tag = self.path.split("/")[-1]
            actions.add(tag)
            barrier.wait()
            text = tag
        if self.path == "/grant":
            self.send_header(
                "Set-Cookie", f"proof={fixture}; Path=/; HttpOnly; SameSite=Lax"
            )
            text = fixture
        if self.path.startswith("/work/"):
            label = self.path.split("/")[-1]
            text = f"""<title>{label}</title><button onclick="fetch('/parallel/{label}').then(r=>r.text()).then(x=>document.title='done-'+x)">Go</button>
        <button onclick="fetch('/grant').then(r=>r.text()).then(x=>{{localStorage.setItem('proof',x);location.href='/account'}})">Login</button>
        <input aria-label=Editor><div style="height:1800px"></div>"""
        if self.path == "/account":
            text = "<title>signed-out</title>"
            if self.headers.get("Cookie") == f"proof={fixture}":
                text += f"""<button hidden id="resume" onclick="document.title='continued'">Continue</button>
            <script>if(localStorage.proof=='{fixture}'){{document.title='signed-in';document.getElementById('resume').hidden=false}}</script>"""
        self.send_header("Content-Type", "text/html")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(text.encode())


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def encoded(b):
    return base64.b64encode(b).decode()


def material():
    key = subprocess.check_output(
        [
            "openssl",
            "genpkey",
            "-algorithm",
            "EC",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
        ]
    )
    cert = subprocess.check_output(
        [
            "openssl",
            "req",
            "-new",
            "-x509",
            "-key",
            "/dev/stdin",
            "-subj",
            "/CN=fixture",
            "-days",
            "1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-outform",
            "DER",
        ],
        input=key,
    )
    der = subprocess.check_output(
        ["openssl", "pkcs8", "-topk8", "-nocrypt", "-outform", "DER"], input=key
    )
    return encoded(cert), encoded(der), secrets.token_urlsafe(40)


def context(cert):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(cadata=ssl.DER_cert_to_PEM_cert(base64.b64decode(cert)))
    return ctx


class Cluster:
    def __init__(self, data, site):
        self.data = data
        self.procs = {}
        self.env = {}
        self.clients = {}
        self.config = data / "fleet.toml"
        self.ports = {k: port() for k in "ABC"}
        self.origin = f"http://127.0.0.1:{site.server_port}"
        self.policy = [f"127.0.0.1:{site.server_port}"]
        self.config.write_text(
            'role="A"\ntransfer_key_env="LITE_FLEET_TRANSFER"\nprobe_ms=800\n'
            + "".join(
                ("[agent]" if n == "A" else "[[nodes]]")
                + f"""
name="{n}"
address="127.0.0.1"
port={self.ports[n]}
region="{"local" if n != "C" else "remote"}"
token_env="LITE_FLEET_{n}_TOKEN"
cert_env="LITE_FLEET_{n}_CERT"
key_env="LITE_FLEET_{n}_KEY"
"""
                + (
                    ""
                    if n == "A"
                    else f"""
tags=["web","{n.lower()}"]
capacity={1 if n == "B" else 2}
warm_pool={1 if n == "B" else 0}
import_private_hosts={json.dumps(self.policy)}
"""
                )
                for n in "ABC"
            )
        )
        self.transfer = encoded(secrets.token_bytes(32))
        for k in "ABC":
            cert, key, token = material()
            self.env[k] = {
                f"LITE_FLEET_{k}_CERT": cert,
                f"LITE_FLEET_{k}_KEY": key,
                f"LITE_FLEET_{k}_TOKEN": token,
            }
            self.clients[k] = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                urllib.request.HTTPSHandler(context=context(cert)),
            )

    def headers(self, n):
        return {
            "Authorization": "Bearer " + self.env[n][f"LITE_FLEET_{n}_TOKEN"],
            "Content-Type": "application/json",
        }

    def call(self, path, body=None, n="A", status=200, wrong=False):
        h = self.headers(n)
        if wrong:
            h["Authorization"] = "Bearer invalid"
        r = urllib.request.Request(
            f"https://127.0.0.1:{self.ports[n]}" + path,
            None if body is None else json.dumps(body).encode(),
            h,
        )
        try:
            res = self.clients[n].open(r, timeout=45)
        except urllib.error.HTTPError as e:
            res = e
        raw = res.read()
        if res.code != status:
            try:
                code = json.loads(raw).get("error", "unexpected")
            except Exception:
                code = "unexpected"
            raise AssertionError((n, path, res.code, code))
        if status >= 400:
            return json.loads(raw) if raw else {}
        return json.loads(raw)

    def mcp(self, tool, **args):
        r = self.call(
            "/mcp",
            dict(
                jsonrpc="2.0",
                id=1,
                method="tools/call",
                params=dict(name="browser_" + tool, arguments=args),
            ),
        )["result"]
        assert not r.get("isError"), r["structuredContent"].get("error")
        return r["structuredContent"]

    def launch(self, n):
        env = {k: v for k, v in os.environ.items() if not k.startswith("LITE_")}
        env.update(
            self.env[n],
            LITE_FLEET_CONFIG=str(self.config),
            LITE_FLEET_ROLE=n,
            CHROMIUM_PATH=getattr(self, "slow_browser", BROWSER)
            if n == "B"
            else BROWSER,
            LITE_DATA_DIR=str(self.data / n),
        )
        if n == "A":
            for p in "BC":
                env.update(
                    {k: v for k, v in self.env[p].items() if not k.endswith("KEY")}
                )
        else:
            env["LITE_FLEET_TRANSFER"] = self.transfer
        self.procs[n] = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL)
        for _ in range(150):
            assert self.procs[n].poll() is None, f"{n} startup failed"
            try:
                if self.call("/healthz", n=n)["status"] == "UP":
                    subprocess.run(
                        [BIN, "--healthcheck"], env=env, check=True, timeout=8
                    )
                    return
            except OSError:
                time.sleep(0.05)
        raise AssertionError(f"{n} not ready")

    def stop(self, n):
        p = self.procs.pop(n, None)
        if p is not None:
            p.terminate()
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def wait(self, sid, title):
        r = self.mcp(
            "wait",
            session_id=sid,
            mode="app_condition",
            title_contains=title,
            timeout_ms=10000,
        )
        assert r["satisfied"], title
        return self.call(f"{API}/{sid}/observe", {})

    def create(self, n):
        body = dict(
            tags=["web", n.lower()],
            start_url=self.origin + "/work/" + n,
            allowed_private_hosts=self.policy,
            interactive=n == "B",
        )
        v = self.call(API, body, status=201) if n == "B" else self.mcp("create", **body)
        assert v["node"] == n
        sid = v["session"]["sessionId"]
        tree = self.wait(sid, n)
        assert tree["node"] == n
        return sid, tree

    def click(self, sid, tree, name):
        t = next(t for t in tree["summary"]["targets"] if t.get("name") == name)
        return self.call(
            f"{API}/{sid}/act", dict(action="click", target=t["element_id"])
        )


def run(c, report):
    for n in "BCA":
        c.launch(n)
    c.call("/fleet/status", n="B", wrong=True, status=401)
    c.call("/healthz", wrong=True, status=401)
    for _ in range(120):
        if c.call("/fleet/status", n="B")["warm"] == 1:
            break
        time.sleep(0.1)
    else:
        raise AssertionError("warm pool did not fill")
    report["warm_ready"] = True
    with concurrent.futures.ThreadPoolExecutor(2) as workers:
        start = time.monotonic()
        (b, tb), (other, tc) = workers.map(c.create, "BC")
        for f in [
            workers.submit(c.click, b, tb, "Go"),
            workers.submit(c.click, other, tc, "Go"),
        ]:
            f.result()
        tb = c.wait(b, "done-B")
        tc = c.wait(other, "done-C")
        assert actions == {"B", "C"}
        report["parallel"] = dict(
            nodes=sorted(actions),
            barrier=True,
            elapsed_ms=round(1000 * (time.monotonic() - start)),
        )
    full = c.call(API, dict(tags=["b"]), status=503)
    assert full["skipped"] == [dict(node="B", reason="CAPACITY_FULL")]
    c.call(API, dict(tags=["c"], interactive=True), status=503)
    report["capacity_and_region"] = True
    old_profile = next(
        s["profileId"] for s in c.call(API)["sessions"] if s["sessionId"] == b
    )
    # The bridge has no private key, B/C bearer tokens or transfer key.
    bridge_env = {
        k: v for k, v in os.environ.items() if not k.startswith(("MCP_", "LITE_"))
    }
    bridge_env.update({k: v for k, v in c.env["A"].items() if not k.endswith("_KEY")})
    bridge_env["LITE_FLEET_CONFIG"] = str(c.config)
    listing = subprocess.check_output(
        [BIN.with_name("browsercloud-mcp-bridge")],
        env=bridge_env,
        timeout=8,
        input=json.dumps(
            dict(
                jsonrpc="2.0",
                id=1,
                method="tools/call",
                params=dict(name="browser_list", arguments={}),
            )
        )
        + "\n",
        text=True,
    )
    assert {
        s["node"]
        for s in json.loads(listing)["result"]["structuredContent"]["sessions"]
    } == {"B", "C"}
    report["stdio_bridge"] = True
    assert (
        c.mcp("turn", session_id=b, query="Login")["view"]["items"][0]["name"]
        == "Login"
    )
    report["mcp_turn"] = True
    if os.getenv("SDK_TEST"):
        subprocess.run(
            ["sdk/rust/target/release/examples/agent"],
            env=dict(bridge_env, TEST_SESSION_B=b, TEST_SESSION_C=other),
            check=True,
            timeout=20,
        )
        report["rust_sdk_parallel"] = True
    # Measure full round trips via A with a live TLS connection and no navigation.
    conn = http.client.HTTPSConnection(
        "127.0.0.1",
        c.ports["A"],
        timeout=5,
        context=context(c.env["A"]["LITE_FLEET_A_CERT"]),
    )
    target = next(
        t["element_id"] for t in tb["summary"]["targets"] if t.get("name") == "Go"
    )
    try:
        conn.connect()
        assert conn.sock.version() == "TLSv1.3"
        assert conn.sock.cipher()[0] == "TLS_AES_256_GCM_SHA384"
        report["transport"] = conn.sock.cipher()[0]
        report["loopback_ms"] = {}
        for op, body in [
            ("observe", dict(mode="diff", since_cursor=tb["stateCursor"])),
            ("act", dict(action="hover", target=target, duration_ms=50)),
        ]:
            timings = []
            for i in range(11):
                start = time.monotonic()
                conn.request(
                    "POST", f"{API}/{b}/{op}", json.dumps(body), c.headers("A")
                )
                response = conn.getresponse()
                assert (
                    response.status == 200
                    and json.loads(response.read())["node"] == "B"
                )
                if i:
                    timings.append((time.monotonic() - start) * 1000)
            report["loopback_ms"][op] = dict(
                samples=len(timings),
                median=round(statistics.median(timings), 1),
                max=round(max(timings), 1),
            )
    finally:
        conn.close()

    async def stream():
        try:
            async with connect(
                f"wss://127.0.0.1:{c.ports['A']}{API}/{other}/screen",
                additional_headers=c.headers("A"),
                proxy=None,
                ssl=context(c.env["A"]["LITE_FLEET_A_CERT"]),
            ):
                raise AssertionError("remote stream permitted")
        except InvalidStatus as exc:
            assert exc.response.status_code == 403
        async with connect(
            f"wss://127.0.0.1:{c.ports['A']}{API}/{b}/screen",
            additional_headers=c.headers("A"),
            proxy=None,
            ssl=context(c.env["A"]["LITE_FLEET_A_CERT"]),
        ) as ws:
            assert "jpeg" in json.loads(await asyncio.wait_for(ws.recv(), 5))
            for cmd in ["takeover", "release"]:
                await ws.send(json.dumps({"op": cmd}))
                async with asyncio.timeout(5):
                    while "ok" not in (result := json.loads(await ws.recv())):
                        pass
                assert result == dict(
                    ok=True, control=cmd == "takeover", occupied=cmd == "takeover"
                )
                if cmd == "takeover":
                    paused = c.call(
                        f"{API}/{b}/act",
                        dict(action="hover", target=target),
                        status=409,
                    )
                    assert paused["error"] == "CONTROL_BUSY"

    asyncio.run(stream())
    time.sleep(0.15)
    report["screen"] = dict(
        near_takeover=True, agent_paused=True, release=True, remote_denied=True
    )
    delta = c.mcp(
        "observe", session_id=other, mode="diff", since_cursor=tc["stateCursor"]
    )
    assert delta["node"] == "C" and not delta["fullRequired"] and "summary" not in delta
    r = c.mcp(
        "act_batch",
        session_id=other,
        steps=[
            {"action": "scroll", "delta_y": 160},
            {
                "action": "wait",
                "wait": {"mode": "app_condition", "title_contains": "done-C"},
            },
        ],
    )
    assert r["succeeded"] and len(r["steps"]) == 2, r["steps"]
    report["diff_batch"] = True
    c.click(b, tb, "Login")
    c.wait(b, "signed-in")
    start = time.monotonic()
    moved = c.call(f"{API}/{b}/migrate", dict(destination="C"))
    assert (
        moved["checkpointVerified"] and moved["sourceClosed"] and moved["node"] == "C"
    )
    assert (
        moved["cookiesMatched"] == moved["cookiesExpected"] == 1
        and moved["localStorageKeys"] == 1
        and moved["localStorageMatched"]
    )
    assert (
        moved["loginStatus"] == "UNVERIFIED" and "127.0.0.1" in moved["domainsAtRisk"]
    )
    new = moved["sessionId"]
    tree = c.wait(new, "signed-in")
    assert c.call("/fleet/status", n="B")["running"] == 0
    assert c.call(f"{API}/{b}/observe", {}, status=409)["sessionId"] == new
    assert (
        c.call(f"{API}/{b}/observe", {}, n="B", status=422)["error"] == "SESSION_CLOSED"
    )
    assert (
        c.call(API, dict(profile_id=old_profile), n="B", status=422)["error"]
        == "PROFILE_MOVED"
    )
    c.click(new, tree, "Continue")
    c.wait(new, "continued")
    report["migration"] = dict(
        source="B",
        dest="C",
        source_running=0,
        api_login_status=moved["loginStatus"],
        domains_at_risk=moved["domainsAtRisk"],
        cookies_matched=moved["cookiesMatched"],
        local_keys=moved["localStorageKeys"],
        http_only=True,
        local_storage=True,
        checkpoint_files=moved["checkpointFiles"],
        login="confirmed_by_fixture",
        continued=True,
        elapsed_ms=round(1000 * (time.monotonic() - start)),
    )
    # Simulate A losing its placement commit after C has imported the bundle.
    c.stop("A")
    db = sqlite3.connect(c.data / "A" / "placements.sqlite3")
    with db:
        db.execute("UPDATE routes SET successor=NULL WHERE sid=?", (b,))
        db.execute("DELETE FROM routes WHERE sid=?", (new,))
    db.close()
    c.launch("A")
    assert c.mcp("migrate", session_id=b, destination="C")["sessionId"] == new
    assert c.call("/fleet/status", n="C")["running"] == 2
    report["receipt_recovery_at_capacity"] = True
    c.call(f"{API}/{other}/close", {"hibernate": False})
    c.stop("A")
    c.launch("A")
    c.wait(new, "continued")
    c.procs["B"].send_signal(signal.SIGSTOP)
    try:
        began = time.monotonic()
        fast = c.mcp("create", tags=["web"])
        elapsed = round(1000 * (time.monotonic() - began))
        assert fast["node"] == "C" and fast["skipped"] == [
            dict(node="B", reason="PROBE_WINDOW_ELAPSED")
        ], fast.get("skipped")
        report["fast_window_ms"] = elapsed
        c.call(f"{API}/{fast['session']['sessionId']}/close", {"hibernate": False})
        retry = c.mcp("create", tags=["web"], prefer_node="B")
        assert retry["node"] == "C" and retry["skipped"] == [
            dict(node="B", reason="TIMEOUT")
        ]
        report["timeout"] = retry["skipped"]
    finally:
        c.procs["B"].send_signal(signal.SIGCONT)
    c.call(f"{API}/{retry['session']['sessionId']}/close", {"hibernate": False})
    pinned = c.mcp("create", tags=["b"])
    pinned_id = pinned["session"]["sessionId"]
    c.stop("B")
    unavailable = c.call(f"{API}/{pinned_id}/observe", {}, status=502)
    assert unavailable["node"] == "B" and not unavailable["replayed"]
    report["pinned_no_replay"] = True
    v = c.mcp(
        "create",
        tags=["web"],
        prefer_node="B",
        start_url=c.origin + "/work/fallback",
        allowed_private_hosts=c.policy,
    )
    assert v["node"] == "C" and any(
        item["node"] == "B" and item["reason"] == "CONNECT_OR_TLS_FAILED"
        for item in v["skipped"]
    )
    c.wait(v["session"]["sessionId"], "fallback")
    report["failover"] = dict(
        selected=v["node"], skipped=v["skipped"], agent_restart=True
    )
    for f in [c.config, *c.data.glob("*/*.sqlite3*")]:
        raw = f.read_bytes()
        assert (
            all(
                val.encode() not in raw
                for env in c.env.values()
                for val in env.values()
            )
            and c.transfer.encode() not in raw
            and fixture.encode() not in raw
        )
    report["no_plaintext_in_config_or_service_db"] = True


def late_allocation(c, report):
    # Pause only the new Chromium after B starts it. The node and TLS
    # endpoint stay healthy, so the failure is after placement, not probing.
    c.config.write_text(
        c.config.read_text()
        .replace("probe_ms=800", "probe_ms=800\ncreate_ms=800")
        .replace("warm_pool=1", "warm_pool=0")
    )
    import shlex

    wrapper = c.data / pathlib.Path(BROWSER).name
    wrapper.write_text(
        "#!/bin/sh\nsleep 2\nexec " + shlex.quote(str(BROWSER)) + ' "$@"\n'
    )
    wrapper.chmod(0o700)
    c.slow_browser = str(wrapper)
    for name in "BCA":
        c.launch(name)
    result = c.call(API, dict(tags=["web"], prefer_node="B"), status=201)
    assert result["node"] == "C" and result["skipped"] == [
        dict(node="B", reason="ALLOCATE_TIMEOUT")
    ], result.get("skipped")
    assert c.call("/fleet/status", n="B")["running"] == 1
    for _ in range(100):
        if c.call("/fleet/status", n="B")["running"] == 0:
            break
        time.sleep(0.1)
    assert c.call("/fleet/status", n="B")["running"] == 0
    assert c.call(API, n="B")["count"] == 0
    report["late_cleanup"] = True


if __name__ == "__main__":
    assert os.geteuid() != 0
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Site) as site,
    ):
        threading.Thread(target=site.serve_forever, daemon=True).start()
        report = {"build": os.getenv("BUILD", "release")}
        c = Cluster(pathlib.Path(d), site)
        try:
            (late_allocation if os.getenv("LATE_ALLOC") else run)(c, report)
            report["passed"] = True
        finally:
            for n in "ABC":
                c.stop(n)
            site.shutdown()
            print(json.dumps(report), flush=True)

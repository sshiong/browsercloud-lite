"""Controlled Chrome benchmark and Agent SDK end-to-end test."""

import http.client
import http.server
import json
import math
import os
import pathlib
import secrets
import socket
import statistics
import subprocess
import tempfile
import threading
import time

BUILD = os.getenv("BUILD", "release")
ROOT = pathlib.Path("target") / BUILD
BIN = os.getenv("AGENT_SERVER", ROOT / "browsercloud-lite")
API = "/api/v1/lite/sessions"
N = int(os.getenv("SAMPLES", "20"))
CHROME = os.getenv(
    "CHROMIUM_PATH",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if os.uname().sysname == "Darwin"
    else "/usr/bin/chromium",
)
PAGE = b"""<title>ready</title>
<input id=editor aria-label=Editor>
<button id=go>Submit</button><button id=other>Other</button><input type=password value="fixture-private">
<script>
let count=0;
go.onclick=()=>{
  let value=editor.value; editor.value=""; document.title="pending";
  setTimeout(()=>{document.title="done-"+value+"-"+(++count)},45);
};
other.onclick=()=>document.title="wrong";
</script>""" + b"".join(
    f"<button>Option {min(i, 46)}</button>".encode()
    for i in range(int(os.getenv("BENCH_OPTIONS", "48")))
)


if os.getenv("SYNC_FIXTURE") == "1":
    PAGE = PAGE.replace(
        b"setTimeout(()=>{document.title", b"(()=>{document.title"
    ).replace(b"},45);", b"})();")
    assert b"setTimeout" not in PAGE


class Site(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(PAGE)


def run(host, site, token, pid):
    def cpu_ms():
        # Darwin time= is process CPU time with 10 ms resolution.
        if os.uname().sysname != "Darwin":
            return None
        stamp = subprocess.check_output(
            ["ps", "-p", str(pid), "-o", "time="], text=True
        ).strip()
        minutes, seconds = stamp.split(":")
        return round((int(minutes) * 60 + float(seconds)) * 1000)

    conn = http.client.HTTPConnection(host, timeout=15)
    counters = [0, 0]

    def call(path, body=None):
        conn.request(
            "GET" if body is None else "POST",
            path,
            None if body is None else json.dumps(body),
            {"Content-Type": "application/json", "Authorization": "Bearer " + token},
        )
        resp = conn.getresponse()
        payload = resp.read()
        counters[0] += 1
        counters[1] += len(payload)
        assert resp.status in (200, 201), (
            path,
            resp.status,
            json.loads(payload).get("error")
            if payload.startswith(b"{")
            else "non-json",
        )
        return json.loads(payload)

    for _ in range(150):
        try:
            assert call("/healthz")["status"] == "UP"
            break
        except OSError:
            conn.close()
            time.sleep(0.05)
    origin = f"http://127.0.0.1:{site.server_port}"

    def create():
        data = call(API, dict(start_url=origin, allowed_private_hosts=["127.0.0.1"]))
        assert data["session"]["state"] == "RUNNING"
        return API + "/" + data["session"]["sessionId"]

    report = {}
    if os.uname().sysname == "Darwin":
        report["idle_rss_kib"] = int(
            subprocess.check_output(["ps", "-p", str(pid), "-o", "rss="])
        )

    def benchmark(mode):
        path = create()
        times = []
        sizes = []
        cursor = None
        for i in range(N + 1):
            counters[:] = [0, 0]
            start = time.monotonic()
            text = f"v{i}"
            title = f"done-{text}-{i + 1}"
            wait = dict(
                action="wait",
                wait=dict(mode="app_condition", title_contains=title, timeout_ms=1500),
            )
            if mode == "tree_batch":
                targets = call(path + "/observe", {})["summary"]["targets"]
                by_name = {t.get("name"): t["element_id"] for t in targets}
                steps = [
                    dict(action="type", target=by_name["Editor"], value=text),
                    dict(action="click", target=by_name["Submit"], duration_ms=0),
                    wait,
                ]
                batch = call(path + "/act-batch", dict(steps=steps))
                assert batch["succeeded"], batch["steps"]
                assert call(path + "/observe", {})["summary"]["title"] == title
            else:
                steps = [
                    dict(
                        action="type",
                        locator=dict(role="textbox", name="Editor"),
                        value=text,
                    ),
                    dict(
                        action="click",
                        locator=dict(role="button", name="Submit"),
                        duration_ms=0,
                    ),
                    wait,
                ]
                out = call(path + "/turn", dict(steps=steps, since_cursor=cursor))
                assert out["succeeded"] and out["view"]["title"] == title, out.get(
                    "failed"
                )
                cursor = out["view"]["cursor"]
                if i:
                    assert out["view"]["mode"] == "diff"
            if i == 0:
                initial = counters[1]
                cpu_start = cpu_ms()
            if i:
                times.append((time.monotonic() - start) * 1000)
                sizes.append(counters[1])
        report[mode] = dict(
            samples=N,
            initial_response_bytes=initial,
            p50_ms=round(statistics.median(times), 2),
            p95_ms=round(sorted(times)[math.ceil(0.95 * N) - 1], 2),
            response_bytes_median=statistics.median(sizes),
            requests=counters[0],
        )
        if cpu_start is not None:
            report[mode]["server_cpu_ms_per_turn"] = round(
                (cpu_ms() - cpu_start) / N, 2
            )
            report[mode]["server_rss_kib"] = int(
                subprocess.check_output(["ps", "-p", str(pid), "-o", "rss="])
            )
        call(path + "/close", {"hibernate": False})

    if not os.getenv("SDK_ONLY"):
        benchmark("tree_batch")
    if not os.getenv("BASELINE"):
        if not os.getenv("SDK_ONLY"):
            benchmark("turn")
        if os.getenv("PERF_ONLY"):
            print(json.dumps(report), flush=True)
            conn.close()
            return
        env = {k: v for k, v in os.environ.items() if not k.startswith("LITE_")}
        env.update(
            BROWSER_URL="http://" + host, LITE_BOOTSTRAP_TOKEN=token, TEST_PAGE=origin
        )
        report["rust_sdk"] = json.loads(
            subprocess.check_output(
                ["sdk/rust/target/release/examples/agent"], env=env, timeout=60
            )
        )
        path = create()
        sid = path.split("/")[-1]
        mcp = call(
            "/mcp",
            dict(
                jsonrpc="2.0",
                id=1,
                method="tools/call",
                params=dict(
                    name="browser_turn", arguments=dict(session_id=sid, limit=100)
                ),
            ),
        )["result"]["structuredContent"]
        assert mcp["succeeded"] and "fixture-private" not in json.dumps(mcp)
        assert any(
            e.get("sensitive") and not e.get("value") for e in mcp["view"]["items"]
        )
        compact = call(
            "/mcp",
            dict(
                jsonrpc="2.0",
                id=2,
                method="tools/call",
                params=dict(
                    name="browser_turn",
                    arguments=dict(
                        session_id=sid, brief=True, limit=100, since_cursor="expired"
                    ),
                ),
            ),
        )["result"]["structuredContent"]
        assert (
            compact["reset"]
            and compact["full"]
            and "fixture-private" not in json.dumps(compact)
        )
        assert any(
            len(item) == 4 and item[2] is None and item[3].get("sensitive")
            for item in compact["full"]
        )
        change = call(
            path + "/turn", dict(brief=True, limit=100, since_cursor=compact["cursor"])
        )
        assert "full" not in change and "diff" not in change and change["succeeded"]
        failure = call(
            path + "/turn",
            dict(
                brief=True,
                steps=[
                    dict(action="click", locator=dict(role="button", name="Missing"))
                ],
            ),
        )
        assert (
            not failure["succeeded"]
            and failure["failed"]["code"] == "LOCATOR_NOT_FOUND"
        )
        report["brief"] = True
        reset = call(path + "/turn", dict(since_cursor="expired"))
        assert reset["view"]["mode"] == "full" and reset["view"]["reset"]
        dup = call(
            path + "/turn",
            dict(
                steps=[
                    dict(action="click", locator=dict(role="button", name="Option 46"))
                ]
            ),
        )
        assert not dup["succeeded"] and dup["failed"]["code"] == "LOCATOR_AMBIGUOUS", (
            dup.get("failed")
        )
        fail = call(
            path + "/turn",
            dict(
                steps=[
                    dict(
                        action="click",
                        locator=dict(role="button", name="Submit"),
                        duration_ms=0,
                    ),
                    dict(
                        action="wait",
                        wait=dict(
                            mode="app_condition", title_contains="never", timeout_ms=140
                        ),
                    ),
                    dict(action="click", locator=dict(role="button", name="Other")),
                ]
            ),
        )
        assert (
            fail["failed"]["code"] == "WAIT_TIMEOUT"
            and fail["failed"]["index"] == 1
            and fail["view"]["title"] == "done--1"
        ), fail.get("failed")
        report["checks"] = dict(
            ambiguous=True, timeout_fresh=True, masked=True, cursor_reset=True, mcp=True
        )
        call(path + "/close", {"hibernate": False})
    print(json.dumps(report), flush=True)
    conn.close()


if __name__ == "__main__":
    assert os.geteuid() != 0 and N > 0
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Site) as site,
    ):
        threading.Thread(target=site.serve_forever, daemon=True).start()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            host = "127.0.0.1:" + str(sock.getsockname()[1])
        token = secrets.token_urlsafe(40)
        env = {k: v for k, v in os.environ.items() if not k.startswith("LITE_")}
        env.update(
            CHROMIUM_PATH=CHROME,
            LITE_DATA_DIR=d,
            LITE_BIND_ADDR=host,
            LITE_BOOTSTRAP_TOKEN=token,
        )
        p = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL)
        try:
            run(host, site, token, p.pid)
        finally:
            p.terminate()
            p.wait(timeout=20)
            site.shutdown()

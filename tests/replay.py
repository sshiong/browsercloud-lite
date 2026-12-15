"""Real Chrome side-effect count through the TLS fleet router and node restart."""

import concurrent.futures
import http.server
import json
import pathlib
import sqlite3
import tempfile
import threading
import time

import fleet


class Page(fleet.Site):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(b"""<title>hits-0</title><button onclick="document.title='hits-'+(++n)">Submit</button>
        <script>let n=0</script>""")


def test(c):
    sid = c.call(
        fleet.API,
        dict(start_url=c.origin, allowed_private_hosts=c.policy, interactive=True),
        status=201,
    )["session"]["sessionId"]
    path = f"{fleet.API}/{sid}"
    tree = c.wait(sid, "hits-0")
    button = next(
        t["element_id"] for t in tree["summary"]["targets"] if t["role"] == "button"
    )
    click = dict(action="click", target=button, duration_ms=0)
    req = dict(
        idempotency_key="one",
        steps=[
            click,
            dict(
                action="wait",
                wait=dict(
                    mode="app_condition", title_contains="absent", timeout_ms=700
                ),
            ),
        ],
    )
    db = c.data / "B" / "lite.sqlite3"
    with concurrent.futures.ThreadPoolExecutor() as pool:
        first = pool.submit(c.call, path + "/turn", req)
        with sqlite3.connect(db) as conn:
            for _ in range(150):
                if conn.execute("SELECT count(*) FROM action_receipts").fetchone()[0]:
                    break
                time.sleep(0.005)
        assert (
            c.call(path + "/turn", req, status=409)["error"]
            == "IDEMPOTENCY_RESULT_UNKNOWN"
        )
        reply = first.result()
    assert reply["failed"]["index"] == 1 and reply["view"]["title"] == "hits-1"
    assert c.mcp("turn", session_id=sid, **req) == reply
    assert c.call(path + "/turn-once", req) == reply
    assert (
        c.call(path + "/turn-once", dict(steps=[click]), status=400)["error"]
        == "IDEMPOTENCY_KEY_REQUIRED"
    )
    assert (
        c.call(path + "/turn", dict(req, steps=[click]), status=409)["error"]
        == "IDEMPOTENCY_CONFLICT"
    )
    assert (
        c.call(path + "/act", dict(click, idempotency_key="one"), status=409)["error"]
        == "IDEMPOTENCY_CONFLICT"
    )
    assert (
        c.call(path + "/act", dict(click, idempotency_key=" "), status=400)["error"]
        == "IDEMPOTENCY_KEY_INVALID"
    )
    action = dict(click, idempotency_key="single")
    single = c.call(path + "/act", action)
    assert c.call(path + "/act", action) == single
    batch = dict(idempotency_key="batch", steps=[click])
    b = c.mcp("act_batch", session_id=sid, **batch)
    assert b["succeeded"] and c.call(path + "/act-batch", batch) == b
    assert c.wait(sid, "hits-3")["summary"]["title"] == "hits-3"
    c.stop("B")
    with sqlite3.connect(db) as conn:
        rows = conn.execute(
            "SELECT request,reply FROM action_receipts ORDER BY id"
        ).fetchall()
        assert len(rows) == 3 and all(r and p and "hits-" not in p for r, p in rows)
        conn.execute(
            "UPDATE action_receipts SET reply=NULL WHERE id=(SELECT min(id) FROM action_receipts)"
        )
    c.launch("B")
    assert c.call(path + "/act", action) == single
    assert (
        c.call(path + "/turn", req, status=409)["error"] == "IDEMPOTENCY_RESULT_UNKNOWN"
    )
    print(
        json.dumps(
            dict(
                clicks=3,
                concurrent=True,
                partial=True,
                conflict=True,
                restart=True,
                missing_reply=True,
            )
        )
    )


if __name__ == "__main__":
    with (
        tempfile.TemporaryDirectory() as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Page) as site,
    ):
        threading.Thread(target=site.serve_forever, daemon=True).start()
        c = fleet.Cluster(pathlib.Path(d), site)
        try:
            for n in "BA":
                c.launch(n)
            test(c)
        finally:
            for n in "AB":
                c.stop(n)
            site.shutdown()

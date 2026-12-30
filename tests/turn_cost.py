"""Run against a dedicated local server. Read a test admin token only from stdin."""

import http.client
import http.server
import json
import math
import os
import statistics
import sys
import threading
import time

import agent
import tiktoken


def main():
    port = int(sys.argv[1])
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 20
    enc = tiktoken.get_encoding("o200k_base")
    token = sys.stdin.readline().strip()
    assert token and count > 0
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=35)

    def call(path, body=None):
        start = time.perf_counter()
        conn.request(
            "GET" if body is None else "POST",
            path,
            None if body is None else json.dumps(body),
            {"Content-Type": "application/json", "Authorization": "Bearer " + token},
        )
        response = conn.getresponse()
        raw = response.read()
        ms = 1000 * (time.perf_counter() - start)
        if response.status not in (200, 201):
            raise RuntimeError((response.status, path.split("/")[-1]))
        return json.loads(raw), ms, len(enc.encode_ordinary(raw.decode()))

    def stats(a):
        return [
            round(statistics.median(a), 2),
            round(sorted(a)[math.ceil(0.95 * len(a)) - 1], 2),
        ]

    assert call("/healthz")[0]["status"] == "UP"
    report = dict(health_ms=stats([call("/healthz")[1] for _ in range(count)]), n=count)
    report["page_delay_ms"] = 0 if os.getenv("SYNC_FIXTURE") == "1" else 45
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), agent.Site) as site:
        threading.Thread(target=site.serve_forever, daemon=True).start()
        try:
            session, ms, _ = call(
                agent.API,
                dict(
                    isolation_mode=os.getenv("TEST_ISOLATION", "process"),
                    start_url=f"http://127.0.0.1:{site.server_port}",
                    allowed_private_hosts=["127.0.0.1"],
                ),
            )
            report["create_ms"] = round(ms, 2)
            path = agent.API + "/" + session["session"]["sessionId"]
            try:
                tree, _, report["tree_tokens"] = call(path + "/observe", {})
                assert len(tree["summary"]["targets"]) >= 50
                standard, _, report["full_tokens"] = call(path + "/turn", {})
                brief, _, report["brief_tokens"] = call(
                    path + "/turn", dict(brief=True)
                )
                if "full" in brief:
                    decoded = []
                    for row in brief["full"]:
                        obj = dict(id=row[0], role=row[1])
                        if len(row) > 2 and row[2] is not None:
                            obj["name"] = row[2]
                        if len(row) > 3:
                            obj.update(row[3])
                        decoded.append(obj)
                    assert decoded == standard["view"]["items"]
                    assert "fixture-private" not in json.dumps(brief)
                else:
                    del report["brief_tokens"]
                focused, _, report["filtered_tokens"] = call(
                    path + "/turn", dict(brief=True, query="Submit")
                )
                if "full" in focused:
                    assert (
                        len(focused["full"]) == 1 and focused["full"][0][2] == "Submit"
                    )
                cursor = standard["view"]["cursor"]
                times = [[], []]
                tokens = [[], []]
                for i in range(2 * (count + 1)):
                    use_brief = i % 2
                    text = f"a{i}"
                    title = f"done-{text}-{i + 1}"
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
                        dict(
                            action="wait",
                            wait=dict(
                                mode="app_condition",
                                title_contains=title,
                                timeout_ms=2000,
                            ),
                        ),
                    ]
                    reply, ms, cost = call(
                        path + "/turn",
                        dict(steps=steps, brief=bool(use_brief), since_cursor=cursor),
                    )
                    view = reply.get("view", reply)
                    assert (
                        reply["succeeded"]
                        and reply["completed"] == 3
                        and view["title"] == title
                    )
                    if i >= 2:
                        assert "full" not in view and view.get("mode", "diff") == "diff"
                        times[use_brief].append(ms)
                        tokens[use_brief].append(cost)
                    cursor = view["cursor"]
                for j, name in enumerate(("normal", "brief")):
                    if j and "brief_tokens" not in report:
                        continue
                    report[name + "_ms"] = stats(times[j])
                    report[name + "_diff_tokens"] = stats(tokens[j])
                print(json.dumps(report), flush=True)
            finally:
                call(path + "/close", {"hibernate": False})
        finally:
            site.shutdown()
            conn.close()


if __name__ == "__main__":
    main()

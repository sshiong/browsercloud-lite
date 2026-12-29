use super::*;
use axum::{
    extract::ws::{Message, WebSocketUpgrade},
    http::HeaderValue,
};
use futures_util::{future::join_all, SinkExt, StreamExt};
use reqwest::{Client, RequestBuilder};
use rusqlite::{params, Connection};
use std::{
    sync::atomic::{AtomicU32, Ordering},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio_tungstenite::{
    tungstenite::{client::IntoClientRequest, Message as Wire},
    Connector,
};

const ROOT: &str = "/api/v1/lite/sessions";
type ProbeResult = std::result::Result<(u32, u128), &'static str>;
struct Peer {
    recent: tokio::sync::Mutex<Option<(Instant, ProbeResult)>>,
    config: Node,
    client: Client,
    token: String,
    tls: Arc<rustls::ClientConfig>,
    pending: Arc<AtomicU32>,
    near: bool,
}
struct Fleet {
    peers: Vec<Peer>,
    routes: Mutex<Connection>,
    probe: Duration,
    create: Duration,
}
type Api = std::result::Result<Value, (StatusCode, Json<Value>)>;
fn err(status: StatusCode, code: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({"error":code})))
}
fn failure(code: &str) -> (StatusCode, Json<Value>) {
    err(StatusCode::BAD_GATEWAY, code)
}
fn reason(e: &reqwest::Error) -> &'static str {
    if e.is_timeout() {
        "TIMEOUT"
    } else if e.is_connect() {
        "CONNECT_OR_TLS_FAILED"
    } else {
        "TRANSPORT_FAILED"
    }
}
impl Peer {
    fn name(&self) -> &str {
        &self.config.endpoint.name
    }
    fn url(&self, path: &str) -> String {
        format!("https://{}{path}", self.config.endpoint.authority())
    }
    fn post(&self, path: &str) -> RequestBuilder {
        self.client.post(self.url(path)).bearer_auth(&self.token)
    }
    // Only allocation hints are cached. Migration always requires a fresh
    // identity and policy check before the source can be stopped.
    async fn placement_hint(&self, deadline: Duration, allow_cooldown: bool) -> ProbeResult {
        let mut cached = self.recent.lock().await;
        if let Some((at, result)) = *cached {
            if at.elapsed() < Duration::from_secs(1) && (result.is_ok() || allow_cooldown) {
                return result;
            }
        }
        let result = self.status(deadline).await;
        *cached = match result {
            Ok(_) | Err("CONNECT_OR_TLS_FAILED" | "TIMEOUT") => Some((Instant::now(), result)),
            _ => None,
        };
        result
    }
    async fn status(&self, deadline: Duration) -> std::result::Result<(u32, u128), &'static str> {
        let t = Instant::now();
        let r = self
            .client
            .get(self.url("/fleet/status"))
            .bearer_auth(&self.token)
            .timeout(deadline)
            .send()
            .await
            .map_err(|e| reason(&e))?;
        if !r.status().is_success() {
            return Err("NODE_AUTH_OR_STATUS_FAILED");
        }
        let value = r.json::<Value>().await.map_err(|e| reason(&e))?;
        if value["node"] != self.name()
            || value["proxyRef"] != json!(self.config.proxy_ref)
            || value["importHosts"] != json!(self.config.import_private_hosts)
        {
            return Err("CONFIG_MISMATCH");
        }
        if value["available"] != true {
            return Err("BACKPRESSURE");
        }
        let cap = (self.config.capacity as u64).min(value["capacity"].as_u64().unwrap_or(0));
        let free = cap.saturating_sub(value["running"].as_u64().unwrap_or(cap)) as u32;
        if free == 0 {
            return Err("CAPACITY_FULL");
        }
        Ok((free, t.elapsed().as_micros()))
    }
}
struct Reservation(Arc<AtomicU32>);
impl Drop for Reservation {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(super) fn router(config: Config, data: &std::path::Path) -> Result<Router> {
    let mut peers = Vec::new();
    for node in config.nodes {
        let tls = transport::client(&node.endpoint)?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(5))
            .use_preconfigured_tls(tls.clone())
            .build()?;
        let near = !node.automation_only && node.endpoint.region == config.agent.region;
        peers.push(Peer {
            recent: Default::default(),
            token: node.endpoint.token()?,
            config: node,
            near,
            tls: Arc::new(tls),
            client,
            pending: Arc::default(),
        });
    }
    let db = Connection::open(data.join("placements.sqlite3"))?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         PRAGMA busy_timeout=5000;
         PRAGMA temp_store=MEMORY;
         CREATE TABLE IF NOT EXISTS routes(sid TEXT PRIMARY KEY,node TEXT NOT NULL,endpoint TEXT NOT NULL,proxy TEXT,successor TEXT)",
    )?;
    let fleet = Arc::new(Fleet {
        peers,
        routes: Mutex::new(db),
        probe: Duration::from_millis(config.probe_ms),
        create: Duration::from_millis(config.create_ms),
    });
    Ok(Router::new()
        .route(
            "/healthz",
            get(|| async { Json(json!({"status":"UP","role":"agent"})) }),
        )
        .route(ROOT, post(create).get(list))
        .route("/api/v1/lite/sessions/:id/screen", get(screen))
        .route("/api/v1/lite/sessions/:id/:op", post(action))
        .route("/mcp", post(mcp))
        .with_state(fleet))
}

async fn decode(req: RequestBuilder) -> Api {
    let response = req.send().await.map_err(|e| failure(reason(&e)))?;
    let status = response.status();
    let value = response
        .json::<Value>()
        .await
        .map_err(|e| failure(reason(&e)))?;
    if status.is_success() {
        Ok(value)
    } else {
        Err((status, Json(value)))
    }
}
impl Fleet {
    fn find(&self, name: &str) -> Option<&Peer> {
        self.peers.iter().find(|p| p.name() == name)
    }
    fn lookup(&self, id: &str) -> std::result::Result<&Peer, (StatusCode, Json<Value>)> {
        let (node, endpoint, proxy, next): (String, String, Option<String>, Option<String>) = self
            .routes
            .lock()
            .unwrap()
            .query_row(
                "SELECT node,endpoint,proxy,successor FROM routes WHERE sid=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|_| err(StatusCode::NOT_FOUND, "ROUTE_NOT_FOUND"))?;
        if let Some(new) = next {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({"error":"SESSION_MOVED","sessionId":new})),
            ));
        }
        self.find(&node)
            .filter(|p| p.config.proxy_ref == proxy && p.config.endpoint.authority() == endpoint)
            .ok_or_else(|| failure("PINNED_NODE_CONFIG_CHANGED"))
    }
    fn pin(&self, id: &str, p: &Peer, previous: Option<&str>) -> Result<()> {
        crate::security::validate_identifier(id, "ses_")?;
        let mut db = self.routes.lock().unwrap();
        let tx = db.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO routes(sid,node,proxy,endpoint) VALUES(?1,?2,?3,?4)",
            params![
                id,
                p.name(),
                p.config.proxy_ref,
                p.config.endpoint.authority()
            ],
        )?;
        let actual: String =
            tx.query_row("SELECT node FROM routes WHERE sid=?1", [id], |r| r.get(0))?;
        ensure!(actual == p.name(), "ROUTE_COLLISION");
        if let Some(old) = previous {
            tx.execute(
                "UPDATE routes SET successor=?2 WHERE sid=?1",
                params![old, id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    async fn place(self: &Arc<Self>, args: Value) -> Api {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let fleet = self.clone();
        tokio::spawn(async move {
            let result = fleet.place_inner(args).await;
            if let Err(Ok(created)) = tx.send(result) {
                if let Some(id) = created["session"]["sessionId"].as_str() {
                    if fleet
                        .forward(id, "close", json!({"hibernate":false}))
                        .await
                        .is_err()
                    {
                        tracing::warn!("Undelivered fleet session cleanup failed");
                    }
                }
            }
        });
        rx.await.map_err(|_| failure("PLACEMENT_INTERRUPTED"))?
    }

    async fn place_inner(self: &Arc<Self>, mut args: Value) -> Api {
        if args.get("idempotency_key").is_some() {
            return Err(err(StatusCode::BAD_REQUEST, "FLEET_CREATE_KEY_UNSUPPORTED"));
        }
        let invalid = || err(StatusCode::BAD_REQUEST, "PLACEMENT_INVALID");
        let obj = args.as_object_mut().ok_or_else(invalid)?;
        if obj.contains_key("proxy_url")
            || obj.contains_key("profile_id")
            || obj.get("start") == Some(&Value::Bool(false))
        {
            return Err(invalid());
        }
        let tags: Vec<String> = serde_json::from_value(obj.remove("tags").unwrap_or(json!([])))
            .map_err(|_| invalid())?;
        let interactive: bool =
            serde_json::from_value(obj.remove("interactive").unwrap_or(json!(false)))
                .map_err(|_| invalid())?;
        let preferred: Option<String> =
            serde_json::from_value(obj.remove("prefer_node").unwrap_or(Value::Null))
                .map_err(|_| invalid())?;
        let start = obj.remove("start_url");
        if start.as_ref().is_some_and(|v| !v.is_string()) {
            return Err(invalid());
        }
        let selected = self
            .peers
            .iter()
            .filter(|p| (!interactive || p.near) && tags.iter().all(|t| p.config.tags.contains(t)));
        let mut remaining = selected
            .clone()
            .map(|p| p.name())
            .collect::<std::collections::BTreeSet<_>>();
        let cooldown = remaining.len() > 1;
        let mut probes = selected
            .map(|p| async move { (p, p.placement_hint(self.probe, cooldown).await) })
            .collect::<futures_util::stream::FuturesUnordered<_>>();
        let mut skipped = Vec::new();
        while !probes.is_empty() {
            let mut candidates = Vec::new();
            let mut cutoff = None;
            loop {
                let next = if let Some(until) = cutoff {
                    match tokio::time::timeout_at(until, probes.next()).await {
                        Ok(v) => v,
                        Err(_) => break,
                    }
                } else {
                    probes.next().await
                };
                let Some((p, probe)) = next else { break };
                remaining.remove(p.name());
                match probe {
                    Err(code) => skipped.push(json!({"node":p.name(),"reason":code})),
                    Ok((free, rtt)) => {
                        let avail = free.saturating_sub(p.pending.load(Ordering::SeqCst));
                        if avail > 0 && preferred.is_none() && cutoff.is_none() {
                            cutoff = Some(tokio::time::Instant::now() + Duration::from_millis(35));
                        }
                        candidates.push((p, free, avail, rtt));
                    }
                }
            }
            candidates.sort_by_key(|(p, _, avail, rtt)| {
                (
                    preferred.as_deref() != Some(p.name()),
                    if interactive { *rtt } else { 0 },
                    std::cmp::Reverse(*avail),
                    *rtt,
                )
            });
            for (p, free, _, _) in candidates {
                if p.pending
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                        (n < free).then_some(n + 1)
                    })
                    .is_err()
                {
                    skipped.push(json!({"node":p.name(),"reason":"CAPACITY_RESERVED"}));
                    continue;
                }
                let reservation = Reservation(p.pending.clone());
                // Only allocate a fresh blank browser until we have durably pinned its identity.
                args["proxy_url"] = json!(p.config.proxy_ref);
                // Keep receiving late allocations for a bounded grace period. No
                // navigation is sent unless this node wins and its route commits.
                let req = p
                    .post(ROOT)
                    .timeout(self.create + Duration::from_secs(30))
                    .json(&args);
                let mut pending = tokio::spawn(decode(req));
                let allocated = match tokio::time::timeout(self.create, &mut pending).await {
                    Ok(reply) => reply.map_err(|_| failure("PLACEMENT_INTERRUPTED"))?,
                    Err(_) => {
                        let fleet = self.clone();
                        let name = p.name().to_owned();
                        skipped.push(json!({"node":name,"reason":"ALLOCATE_TIMEOUT"}));
                        *p.recent.lock().await = None;
                        tokio::spawn(async move {
                            let _reserved = reservation;
                            let Ok(Ok(v)) = pending.await else { return };
                            let Some(id) = v["session"]["sessionId"].as_str() else {
                                return;
                            };
                            let Some(node) = fleet.find(&name) else {
                                return;
                            };
                            if crate::security::validate_identifier(id, "ses_").is_err()
                                || decode(
                                    node.post(&format!("{ROOT}/{id}/close"))
                                        .json(&json!({"hibernate":false}))
                                        .timeout(Duration::from_secs(15)),
                                )
                                .await
                                .is_err()
                            {
                                tracing::warn!("Late fleet allocation cleanup failed");
                            }
                        });
                        continue;
                    }
                };
                *p.recent.lock().await = None;
                let mut v = match allocated {
                    Ok(v) => v,
                    Err((code, Json(v)))
                        if code.is_server_error()
                            || code == StatusCode::TOO_MANY_REQUESTS
                            || code == StatusCode::UNPROCESSABLE_ENTITY =>
                    {
                        let reason = match v["error"].as_str() {
                            Some("TIMEOUT") => "ALLOCATE_TIMEOUT",
                            Some("CONNECT_OR_TLS_FAILED") => "CONNECT_OR_TLS_FAILED",
                            _ if code == StatusCode::TOO_MANY_REQUESTS => "CAPACITY_OR_PRESSURE",
                            _ => "ALLOCATE_FAILED",
                        };
                        skipped.push(json!({"node":p.name(),"reason":reason}));
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let id = v["session"]["sessionId"]
                    .as_str()
                    .ok_or_else(|| failure("INVALID_NODE_REPLY"))?
                    .to_owned();
                if self.pin(&id, p, None).is_err() {
                    let _ = p
                        .post(&format!("{ROOT}/{id}/close"))
                        .json(&json!({"hibernate":false}))
                        .timeout(Duration::from_secs(15))
                        .send()
                        .await;
                    return Err(failure("ROUTE_SAVE_FAILED"));
                }
                drop(reservation);
                if !v.is_object() {
                    return Err(failure("INVALID_NODE_REPLY"));
                }
                v["node"] = json!(p.name());
                skipped.extend(
                    remaining
                        .iter()
                        .map(|n| json!({"node":n,"reason":"PROBE_WINDOW_ELAPSED"})),
                );
                v["skipped"] = json!(skipped);
                if let Some(url) = &start {
                    match self.forward(&id, "navigate", json!({"url":url})).await {
                        Ok(nav) => {
                            if v.get("session").is_some_and(Value::is_object) {
                                v["session"]["currentUrl"] = nav["url"].clone();
                            }
                        }
                        Err((status, Json(e))) => {
                            let cleanup =
                                self.forward(&id, "close", json!({"hibernate":false})).await;
                            return Err((
                                status,
                                Json(
                                    json!({"error":e["error"],"sessionId":id,"cleanupPending":cleanup.is_err(),"sessionPreserved":cleanup.is_err()}),
                                ),
                            ));
                        }
                    }
                }
                return Ok(v);
            }
        }
        Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"NO_ELIGIBLE_NODE","skipped":skipped})),
        ))
    }

    async fn forward(&self, id: &str, op: &str, body: Value) -> Api {
        let p = self.lookup(id)?;
        if !matches!(
            op,
            "navigate"
                | "act"
                | "act-batch"
                | "turn"
                | "turn-once"
                | "wait"
                | "observe"
                | "screenshot"
                | "profile"
                | "close"
                | "files"
        ) {
            return Err(err(StatusCode::BAD_REQUEST, "OPERATION_INVALID"));
        }
        let seconds = match op {
            "wait" => 3610,
            "act-batch" | "turn" | "turn-once" => 200,
            "profile" => 180,
            _ => 50,
        };
        let mut r = decode(
            p.post(&format!("{ROOT}/{id}/{op}"))
                .timeout(Duration::from_secs(seconds))
                .json(&body),
        )
        .await;
        let v = match &mut r {
            Ok(v) => v,
            Err((_, Json(v))) => v,
        };
        if v.is_object() {
            v["node"] = json!(p.name());
        }
        if let Err((_, Json(e))) = &mut r {
            if e.is_object() {
                e["sessionId"] = json!(id);
                e["replayed"] = json!(false);
            }
        }
        r
    }

    async fn migrate(&self, id: &str, args: Value) -> Api {
        let src = self.lookup(id)?;
        let dst = args["destination"]
            .as_str()
            .and_then(|name| self.find(name))
            .filter(|p| p.name() != src.name())
            .ok_or_else(|| err(StatusCode::BAD_REQUEST, "DESTINATION_INVALID"))?;
        // An import whose reply was lost may itself occupy the final slot.
        let dest = dst.name();
        let source = src.name();
        let status = dst.status(self.probe).await;
        if matches!(status, Ok(_) | Err("CAPACITY_FULL" | "BACKPRESSURE")) {
            let saved = decode(
                dst.client
                    .get(dst.url(&format!("/fleet/receipt/{source}/{id}")))
                    .bearer_auth(&dst.token)
                    .timeout(self.probe),
            )
            .await?;
            if saved.is_object() {
                return self.finish_move(id, src, dst, saved).await;
            }
        }
        if let Err(code) = status {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"node":dest,"error":code,"phase":"preflight"})),
            ));
        }
        let wait = Duration::from_secs(180);
        let export = src
            .post(&format!("/fleet/export/{id}/{dest}"))
            .timeout(wait)
            .send()
            .await
            .map_err(|e| failure(reason(&e)))?;
        if !export.status().is_success() {
            let mut v = export
                .json::<Value>()
                .await
                .unwrap_or(json!({"error":"EXPORT_FAILED"}));
            v["phase"] = json!("export");
            return Err((StatusCode::CONFLICT, Json(v)));
        }
        let bytes = export
            .bytes()
            .await
            .map_err(|_| failure("EXPORT_INTERRUPTED"))?;
        let reply = decode(
            dst.post(&format!("/fleet/import/{source}/{id}"))
                .timeout(wait)
                .body(bytes),
        )
        .await
        .map_err(|(status, Json(mut e))| {
            e["phase"] = json!("import");
            e["sourceClosed"] = json!(true);
            e["destination"] = json!(dest);
            (status, Json(e))
        })?;
        self.finish_move(id, src, dst, reply).await
    }
    async fn finish_move(&self, id: &str, src: &Peer, dst: &Peer, mut reply: Value) -> Api {
        let dest = dst.name();
        let source = src.name();
        let new = reply["sessionId"]
            .as_str()
            .ok_or_else(|| failure("INVALID_IMPORT_REPLY"))?;
        self.pin(new, dst, Some(id))
            .map_err(|_| failure("ROUTE_SAVE_FAILED"))?;
        if !reply.is_object() {
            return Err(failure("INVALID_IMPORT_REPLY"));
        }
        reply["sourceNode"] = json!(source);
        reply["node"] = json!(dest);
        reply["acknowledged"] = json!(src
            .post(&format!("/fleet/ack/{id}/{dest}"))
            .timeout(self.probe)
            .send()
            .await
            .is_ok_and(|r| r.status().is_success()));
        Ok(reply)
    }
    async fn sessions(&self, include_closed: bool) -> Api {
        let mut sessions = Vec::new();
        let mut unavailable = Vec::new();
        let (results, owners) = tokio::join!(
            join_all(self.peers.iter().map(|p| async move {
                (
                    p,
                    decode(
                        p.client
                            .get(p.url(ROOT))
                            .query(&[("include_closed", include_closed)])
                            .bearer_auth(&p.token)
                            .timeout(self.probe),
                    )
                    .await,
                )
            })),
            async {
                let mut map = std::collections::HashMap::<String, String>::new();
                let db = self.routes.lock().unwrap_or_else(|e| e.into_inner());
                if let Ok(mut stmt) = db.prepare("SELECT sid, node FROM routes") {
                    if let Ok(rows) =
                        stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                    {
                        for row in rows.flatten() {
                            map.insert(row.0, row.1);
                        }
                    }
                }
                map
            }
        );
        for (p, result) in results {
            match result {
                Ok(mut v) => {
                    if let Value::Array(arr) = v["sessions"].take() {
                        for mut s in arr {
                            let matched = s["sessionId"]
                                .as_str()
                                .and_then(|id| owners.get(id))
                                .is_some_and(|owner| owner == p.name());
                            if matched {
                                if s.is_object() {
                                    s["node"] = json!(p.name());
                                }
                                sessions.push(s);
                            }
                        }
                    }
                }
                Err(_) => unavailable.push(p.name()),
            }
        }
        Ok(json!({"sessions":sessions,"count":sessions.len(),"unavailable":unavailable}))
    }
}

#[derive(Deserialize)]
struct ListFilter {
    #[serde(default)]
    include_closed: bool,
}
async fn list(
    State(f): State<Arc<Fleet>>,
    axum::extract::Query(query): axum::extract::Query<ListFilter>,
) -> Response {
    f.sessions(query.include_closed)
        .await
        .map(Json)
        .into_response()
}
async fn create(State(f): State<Arc<Fleet>>, Json(args): Json<Value>) -> Response {
    f.place(args)
        .await
        .map(|v| (StatusCode::CREATED, Json(v)))
        .into_response()
}
async fn action(
    State(f): State<Arc<Fleet>>,
    Path((id, op)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    if op == "migrate" {
        f.migrate(&id, body).await
    } else {
        f.forward(&id, &op, body).await
    }
    .map(Json)
    .into_response()
}
async fn mcp(State(f): State<Arc<Fleet>>, Json(req): Json<Value>) -> Response {
    let id = &req["id"];
    let value = match req["method"].as_str().unwrap_or_default() {
        "initialize" => {
            json!({"protocolVersion":crate::mcp::MCP_PROTOCOL_VERSION,"capabilities":{"tools":{}},"serverInfo":{"name":"browsercloud-agent","version":env!("CARGO_PKG_VERSION")}})
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "ping" => json!({}),
        "tools/list" => {
            let mut catalog = crate::mcp::mcp_tool_catalog();
            for tool in &mut catalog {
                if tool["name"] == "browser_create" {
                    tool["description"]=json!("Allocate a new browser by tags and free capacity. Use interactive for local screen access. The node fixes the proxy.");
                    let props = tool["inputSchema"]["properties"].as_object_mut().unwrap();
                    for key in ["proxy_url", "profile_id", "start", "idempotency_key"] {
                        props.remove(key);
                    }
                    props.insert(
                        "tags".into(),
                        json!({"type":"array","items":{"type":"string"}}),
                    );
                    props.insert("interactive".into(), json!({"type":"boolean"}));
                    props.insert("prefer_node".into(), json!({"type":"string"}));
                }
                if tool["name"] == "browser_profile" {
                    tool["description"] =
                        json!("List, save or restore a checkpoint on the pinned node.");
                    tool["inputSchema"] = json!({"type":"object","required":["session_id","action"],"properties":{"session_id":{"type":"string"},"action":{"enum":["save","restore","list"]},"checkpoint_id":{"type":"string"}}});
                }
            }
            catalog.push(json!({"name":"browser_migrate","description":"Stop source and transfer to destination. Use the returned sessionId. Verify login independently.","inputSchema":{"type":"object","required":["session_id","destination"],"properties":{"session_id":{"type":"string"},"destination":{"type":"string"}}}}));
            json!({"tools":catalog})
        }
        "tools/call" => {
            let name = req["params"]["name"].as_str().unwrap_or_default();
            let args = req["params"].get("arguments").cloned().unwrap_or(json!({}));
            let sid = args["session_id"].as_str().unwrap_or_default().to_string();
            let result = match name {
                "browser_create" => f.place(args).await,
                "browser_migrate" => f.migrate(&sid, args).await,
                "browser_list" => {
                    f.sessions(args["include_closed"].as_bool().unwrap_or(false))
                        .await
                }
                _ => {
                    f.forward(
                        &sid,
                        &name
                            .strip_prefix("browser_")
                            .unwrap_or(name)
                            .replace('_', "-"),
                        args,
                    )
                    .await
                }
            };
            let (failed, v) = match result {
                Ok(v) => (false, v),
                Err((_, Json(e))) => (true, e),
            };
            if name == "browser_screenshot" && !failed {
                json!({"content":[{"type":"image","mimeType":"image/png","data":v["pngBase64"]}],"structuredContent":v["meta"]})
            } else if !failed {
                let mut reply = crate::mcp::tool_payload(v, &req["params"]["_meta"]);
                reply["isError"] = json!(false);
                reply
            } else {
                json!({"isError":failed,"content":[{"type":"text","text":v.to_string()}],"structuredContent":v})
            }
        }
        _ => return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}}),
        )
        .into_response(),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":value})).into_response()
}

async fn screen(
    State(f): State<Arc<Fleet>>,
    Path(id): Path<String>,
    axum::extract::Query(options): axum::extract::Query<crate::runtime::screen::Options>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let p = match f.lookup(&id) {
        Ok(p) if p.near => p,
        Ok(_) => return StatusCode::FORBIDDEN.into_response(),
        Err(e) => return e.into_response(),
    };
    if !options.valid() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut url = format!(
        "wss://{}{ROOT}/{id}/screen?format={}",
        p.config.endpoint.authority(),
        options.format
    );
    if let Some(fps) = options.fps {
        url.push_str(&format!("&fps={fps}"));
    }
    if let Some(q) = options.quality {
        url.push_str(&format!("&quality={q}"));
    }
    if let Some(w) = options.max_width {
        url.push_str(&format!("&max_width={w}"));
    }
    if let Some(h) = options.max_height {
        url.push_str(&format!("&max_height={h}"));
    }
    let Ok(mut request) = url.into_client_request() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(mut auth) = HeaderValue::from_str(&format!("Bearer {}", p.token)) else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    auth.set_sensitive(true);
    request.headers_mut().insert("Authorization", auth);
    let Ok(Ok((server, _))) = tokio::time::timeout(
        Duration::from_secs(6),
        tokio_tungstenite::connect_async_tls_with_config(
            request,
            None,
            true,
            Some(Connector::Rustls(p.tls.clone())),
        ),
    )
    .await
    else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    upgrade
        .max_message_size(16384)
        .max_frame_size(16384)
        .on_upgrade(move |client| async move {
            let (mut viewer_tx, mut viewer_rx) = client.split();
            let (mut node_tx, mut node_rx) = server.split();
            let deadline = Duration::from_millis(500);
            // Keep both directions live even while a large JPEG is being flushed.
            // Only inbound viewer traffic (including pongs) renews the input lease.
            let input = async {
                while let Ok(Some(Ok(msg))) =
                    tokio::time::timeout(Duration::from_secs(20), viewer_rx.next()).await
                {
                    match msg {
                        Message::Text(text) => {
                            if !matches!(
                                tokio::time::timeout(deadline, node_tx.send(Wire::Text(text)))
                                    .await,
                                Ok(Ok(()))
                            ) {
                                break;
                            }
                        }
                        Message::Pong(_) | Message::Ping(_) => continue,
                        _ => break,
                    }
                }
            };
            let output = async {
                while let Ok(Some(Ok(msg))) =
                    tokio::time::timeout(Duration::from_secs(30), node_rx.next()).await
                {
                    let out = match msg {
                        Wire::Text(text) => Message::Text(text),
                        Wire::Binary(bytes) => Message::Binary(bytes),
                        Wire::Ping(data) => Message::Ping(data),
                        Wire::Pong(_) => continue,
                        _ => break,
                    };
                    if !matches!(
                        tokio::time::timeout(deadline, viewer_tx.send(out)).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = input => (),
                _ = output => (),
            }
        })
}

//! Optional static fleet. Only A keeps placement information; nodes never elect a leader.
mod agent;
mod transport;
use crate::{build_router, LiteConfig, LiteRuntime, LiteStore};
use anyhow::{ensure, Context, Result};
use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashSet, path::PathBuf, sync::Arc};

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    name: String,
    address: String,
    port: u16,
    region: String,
    token_env: String,
    cert_env: String,
    key_env: String,
}
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Node {
    #[serde(flatten)]
    endpoint: Endpoint,
    tags: Vec<String>,
    capacity: u32,
    #[serde(default)]
    warm_pool: usize,
    #[serde(default)]
    proxy_ref: Option<String>,
    #[serde(default)]
    automation_only: bool,
    #[serde(default)]
    import_private_hosts: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    role: String,
    agent: Endpoint,
    nodes: Vec<Node>,
    transfer_key_env: String,
    #[serde(default = "probe_default")]
    probe_ms: u64,
    #[serde(default = "create_default")]
    create_ms: u64,
}
fn probe_default() -> u64 {
    1000
}
fn create_default() -> u64 {
    20000
}
fn check_env(name: &str) -> Result<()> {
    ensure!(
        name.starts_with("LITE_FLEET_")
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "FLEET_ENV_NAME_INVALID"
    );
    Ok(())
}
fn secret(name: &str) -> Result<String> {
    check_env(name)?;
    std::env::var(name).map_err(|_| anyhow::anyhow!("FLEET_SECRET_MISSING"))
}
impl Endpoint {
    fn token(&self) -> Result<String> {
        let token = secret(&self.token_env)?;
        ensure!(
            token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic()),
            "FLEET_TOKEN_INVALID"
        );
        Ok(token)
    }
    fn authority(&self) -> String {
        format!("{}:{}", self.address, self.port)
    }
    fn cert(&self) -> Result<rustls::pki_types::CertificateDer<'static>> {
        Ok(STANDARD
            .decode(secret(&self.cert_env)?)
            .context("FLEET_CERT_INVALID")?
            .into())
    }
}
impl Config {
    fn parse(s: &str) -> Result<Self> {
        let mut c: Self = toml::from_str(s).map_err(|_| anyhow::anyhow!("FLEET_TOML_INVALID"))?;
        let mut names = HashSet::new();
        let mut hosts = HashSet::new();
        check_env(&c.transfer_key_env)?;
        ensure!(
            !c.nodes.is_empty()
                && c.nodes.len() <= 128
                && (50..=30000).contains(&c.probe_ms)
                && (100..=120000).contains(&c.create_ms),
            "FLEET_LIMIT_INVALID"
        );
        for e in std::iter::once(&c.agent).chain(c.nodes.iter().map(|n| &n.endpoint)) {
            for name in [&e.token_env, &e.cert_env, &e.key_env] {
                check_env(name)?;
            }
            ensure!(
                names.insert(&e.name)
                    && hosts.insert(e.authority())
                    && !e.name.is_empty()
                    && e.name.len() <= 64
                    && e.name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)),
                "FLEET_DUPLICATE_OR_INVALID_NODE"
            );
            ensure!(
                !e.region.is_empty()
                    && e.port > 0
                    && !e.address.is_empty()
                    && e.address
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b)),
                "FLEET_ENDPOINT_INVALID"
            );
        }
        for n in &mut c.nodes {
            n.import_private_hosts =
                crate::security::normalize_private_host_rules(&n.import_private_hosts)?;
            ensure!(
                (1..=64).contains(&n.capacity)
                    && n.warm_pool <= 4
                    && n.warm_pool <= n.capacity as usize,
                "FLEET_CAPACITY_INVALID"
            );
            if let Some(id) = &n.proxy_ref {
                crate::security::validate_identifier(id, "cred_")?;
            }
        }
        Ok(c)
    }
}

/// The stdio bridge only needs A's public certificate and A's shared token.
pub fn bridge(
    path: PathBuf,
    timeout: std::time::Duration,
) -> Result<(reqwest::Client, String, String)> {
    let ep = Config::parse(&std::fs::read_to_string(path)?)?.agent;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .use_preconfigured_tls(transport::client(&ep)?)
        .timeout(timeout)
        .build()?;
    Ok((
        client,
        format!("https://{}/mcp", ep.authority()),
        ep.token()?,
    ))
}

pub async fn serve(path: PathBuf, shutdown: impl std::future::Future<Output = ()>) -> Result<()> {
    let config = Config::parse(&std::fs::read_to_string(path)?)?;
    let role = std::env::var("LITE_FLEET_ROLE").unwrap_or_else(|_| config.role.clone());
    if std::env::args().nth(1).as_deref() == Some("--healthcheck") {
        let endpoint = std::iter::once(&config.agent)
            .chain(config.nodes.iter().map(|n| &n.endpoint))
            .find(|ep| ep.name == role)
            .context("FLEET_ROLE_UNKNOWN")?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .use_preconfigured_tls(transport::client(endpoint)?)
            .timeout(std::time::Duration::from_secs(4))
            .build()?;
        let response = client
            .get(format!("https://{}/healthz", endpoint.authority()))
            .bearer_auth(endpoint.token()?)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        ensure!(response["status"] == "UP", "HEALTH_CHECK_FAILED");
        return Ok(());
    }
    let data = PathBuf::from(std::env::var_os("LITE_DATA_DIR").context("LITE_DATA_DIR_REQUIRED")?);
    std::fs::create_dir_all(&data)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(data.join("fleet.lock"))?;
    lock.try_lock().context("FLEET_DATA_DIR_BUSY")?;
    let (ep, router, rt) = if role == config.agent.name {
        (config.agent.clone(), agent::router(config, &data)?, None)
    } else {
        let node = config
            .nodes
            .iter()
            .find(|n| n.endpoint.name == role)
            .context("FLEET_ROLE_UNKNOWN")?
            .clone();
        let ep = node.endpoint.clone();
        let store = Arc::new(LiteStore::open(&data.join("lite.sqlite3"))?);
        store.enable_durable_transfers()?;
        let token = ep.token()?;
        store.ensure_bootstrap_token(Some(&token), node.capacity)?;
        let admin = store
            .authenticate(&token)?
            .filter(|a| a.has_scope("admin"))
            .context("FLEET_NODE_TOKEN_INVALID")?;
        if admin.max_sessions != node.capacity {
            store.update_token_quota(&admin.token_id, node.capacity)?;
        }
        let rt = Arc::new(LiteRuntime::new(
            LiteConfig {
                data_dir: data,
                chromium_path: std::env::var_os("CHROMIUM_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| "/usr/bin/chromium".into()),
                max_sessions: node.capacity,
                warm_pool_size: if node.proxy_ref.is_some() {
                    0
                } else {
                    node.warm_pool
                },
                allowed_hosts: if ep.port == 443 {
                    vec![ep.authority(), ep.address.clone()]
                } else {
                    vec![ep.authority()]
                },
                allowed_origins: vec![],
                default_idle_timeout_seconds: std::env::var("LITE_IDLE_TIMEOUT_SECONDS")
                    .ok()
                    .and_then(|x| x.parse().ok())
                    .unwrap_or(900)
                    .clamp(30, 86400),
                allow_private_network: false,
            },
            store,
        )?);
        if let Some(reference) = &node.proxy_ref {
            rt.proxy_config(&admin.agent_id, reference)
                .map_err(|_| anyhow::anyhow!("FLEET_PROXY_UNAVAILABLE"))?;
        }
        let key = STANDARD
            .decode(secret(&config.transfer_key_env)?)
            .context("TRANSFER_KEY_INVALID")?;
        let state = Arc::new(NodeState {
            rt: rt.clone(),
            node,
            admin,
            key: key
                .try_into()
                .map_err(|_| anyhow::anyhow!("TRANSFER_KEY_INVALID"))?,
            peers: config.nodes,
        });
        let mut api = build_router(rt.clone());
        if state.node.automation_only || ep.region != config.agent.region {
            api = api.layer(axum::middleware::from_fn(block_screen));
        }
        let internal = Router::new()
            .route("/fleet/status", get(status))
            .route("/fleet/export/:id/:dest", post(export))
            .route("/fleet/import/:source/:id", post(import))
            .route("/fleet/receipt/:source/:id", get(receipt))
            .route("/fleet/ack/:id/:dest", post(ack))
            .layer(DefaultBodyLimit::max(crate::runtime::migration::MAX_WIRE))
            .with_state(state);
        (ep, api.merge(internal), Some(rt))
    };
    let maintenance = rt.clone().map(|runtime| {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;
                runtime.maintenance_tick().await;
            }
        })
    });
    let result = transport::listen(ep, router, shutdown).await;
    if let Some(task) = maintenance {
        task.abort();
    }
    if let Some(rt) = rt {
        rt.shutdown().await;
    }
    result
}

async fn block_screen(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if req.uri().path().ends_with("/screen") || req.uri().path().ends_with("/cdp") {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(req).await
}

struct NodeState {
    rt: Arc<LiteRuntime>,
    node: Node,
    admin: crate::store::AgentTokenRecord,
    key: [u8; 32],
    peers: Vec<Node>,
}
async fn status(State(s): State<Arc<NodeState>>) -> Json<Value> {
    let bp = s.rt.backpressure_snapshot().await;
    Json(
        json!({"node":s.node.endpoint.name,"capacity":s.node.capacity,"running":s.rt.store.count_running_sessions_total().unwrap_or(s.node.capacity),"available":bp.accepts_new_sessions,"warm":s.rt.warm_pool_len().await,"proxyRef":s.node.proxy_ref,"importHosts":s.node.import_private_hosts}),
    )
}
fn transfer_error(e: anyhow::Error) -> Response {
    let text = e.to_string();
    let code = if text.len() < 80 && text.bytes().all(|b| b.is_ascii_uppercase() || b == b'_') {
        text.as_str()
    } else {
        "TRANSFER_FAILED"
    };
    (StatusCode::CONFLICT, Json(json!({"error":code}))).into_response()
}
async fn export(
    State(s): State<Arc<NodeState>>,
    Path((id, dest)): Path<(String, String)>,
) -> Response {
    let Some(peer) = s
        .peers
        .iter()
        .find(|p| p.endpoint.name == dest && dest != s.node.endpoint.name)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let hosts = peer.import_private_hosts.clone();
    match tokio::spawn(async move {
        s.rt.export_session(&s.admin, &id, &s.node.endpoint.name, &dest, &s.key, &hosts)
            .await
    })
    .await
    {
        Ok(Ok(bytes)) => bytes.into_response(),
        Ok(Err(e)) => transfer_error(e),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
async fn ack(
    State(s): State<Arc<NodeState>>,
    Path((id, dest)): Path<(String, String)>,
) -> Response {
    match s.rt.store.finish_export(&id, &dest) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => transfer_error(e),
    }
}
async fn receipt(
    State(s): State<Arc<NodeState>>,
    Path((source, session)): Path<(String, String)>,
) -> Response {
    let binding = crate::runtime::migration::Binding {
        source,
        session,
        destination: s.node.endpoint.name.clone(),
    };
    match binding
        .transfer_id()
        .and_then(|id| s.rt.store.import_receipt(&id))
    {
        Ok(Some(saved)) => (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            saved,
        )
            .into_response(),
        Ok(None) => Json(Value::Null).into_response(),
        Err(e) => transfer_error(e),
    }
}
async fn import(
    State(s): State<Arc<NodeState>>,
    Path((source, id)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> Response {
    if source == s.node.endpoint.name || !s.peers.iter().any(|p| p.endpoint.name == source) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match tokio::spawn(async move {
        let binding = crate::runtime::migration::Binding {
            source,
            session: id,
            destination: s.node.endpoint.name.clone(),
        };
        s.rt.import_session(
            &s.admin,
            binding,
            &s.key,
            body.to_vec(),
            s.node.proxy_ref.clone(),
            s.node.import_private_hosts.clone(),
        )
        .await
    })
    .await
    {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => transfer_error(e),
        _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::Config;

    #[test]
    fn documented_config_rejects_unknown_fields_inline_secrets_and_bad_limits() {
        let sample = include_str!("../../../../examples/fleet.toml");
        let cfg = Config::parse(sample).unwrap();
        assert_eq!(cfg.nodes.len(), 2);
        assert_eq!(cfg.nodes[0].tags[1], "英国出口");
        for bad in [
            format!("{sample}\npassword = \"synthetic\""),
            format!("{sample}\nproxy_ref = \"http://invalid\""),
            sample.replace("8132", "8131"),
            sample.replace("capacity = 2", "capacity = 0"),
            sample.replace("LITE_FLEET_C_TOKEN", "literal"),
        ] {
            assert!(Config::parse(&bad).is_err());
        }
    }
}

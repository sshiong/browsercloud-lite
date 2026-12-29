//! Session-local, ephemeral delivery. Never pass a caller-selected path to Chromium.
use super::*;
use crate::rest::{authorize, map_runtime_error};
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Json,
};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use rustix::fs::{open, openat, Mode, OFlags};
use std::{io::Read, os::unix::fs::MetadataExt, path::Path as FsPath};
use tokio_tungstenite::tungstenite::Message;

const MAX: u64 = 8 << 20;
const COUNT: usize = 4;
type Ready = Arc<Mutex<HashMap<String, u64>>>;
pub(super) struct Transfers {
    dir: tempfile::TempDir,
    ready: Ready,
    monitor: tokio::task::JoinHandle<()>,
}
impl Drop for Transfers {
    fn drop(&mut self) {
        self.monitor.abort();
    }
}

fn bounded_read(root: &FsPath, sub: &str, name: &str) -> Result<Vec<u8>> {
    ensure!(
        name.len() <= 128
            && !name.is_empty()
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
        "FILE_NAME_INVALID"
    );
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let root = open(root, flags | OFlags::DIRECTORY, Mode::empty())?;
    let parent = openat(root, sub, flags | OFlags::DIRECTORY, Mode::empty())?;
    let f = std::fs::File::from(openat(parent, name, flags, Mode::empty())?);
    let m = f.metadata()?;
    ensure!(m.is_file() && m.nlink() == 1, "FILE_ACCESS_DENIED");
    ensure!(m.len() <= MAX, "FILE_QUOTA");
    let mut bytes = Vec::new();
    f.take(MAX + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= MAX, "FILE_QUOTA");
    Ok(bytes)
}
fn cdp_http_client() -> Result<&'static reqwest::Client> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(c) = CLIENT.get() {
        return Ok(c);
    }
    let built = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(3))
        // Each Chromium generation gets a new loopback port. Bound idle
        // HTTP channels retained for dead endpoints without losing hot reuse.
        .pool_idle_timeout(std::time::Duration::from_secs(3))
        .pool_max_idle_per_host(4)
        .build()?;
    let _ = CLIENT.set(built);
    Ok(CLIENT.get().expect("initialized cdp http client"))
}

impl Transfers {
    pub(super) async fn start(data: &FsPath, endpoint: &str) -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("transfer-")
            .tempdir_in(data.canonicalize()?)?;
        let path = dir.path().join("downloads");
        std::fs::create_dir(&path)?;
        let client = cdp_http_client()?;
        let version_url = format!("{endpoint}/json/version");
        let mut info: Option<Value> = None;
        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 0..3 {
            match client.get(&version_url).send().await {
                Ok(resp) => match resp.json::<Value>().await {
                    Ok(v) => {
                        info = Some(v);
                        break;
                    }
                    Err(e) => last_err = Some(e.into()),
                },
                Err(e) => last_err = Some(e.into()),
            }
            if attempt < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }
        let info: Value = match info {
            Some(v) => v,
            None => {
                return Err(
                    last_err.unwrap_or_else(|| anyhow::anyhow!("CDP version request failed"))
                )
            }
        };
        let url = info["webSocketDebuggerUrl"]
            .as_str()
            .context("NO_BROWSER_WS")?;
        ensure!(
            url.starts_with(&format!(
                "{}/devtools/browser/",
                endpoint.replacen("http:", "ws:", 1)
            )),
            "BROWSER_WS_INVALID"
        );
        let (mut ws, _) = tokio::time::timeout(
            Duration::from_secs(3),
            tokio_tungstenite::connect_async_with_config(url, None, true),
        )
        .await??;
        let setup_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        tokio::time::timeout_at(
            setup_deadline,
            ws.send(Message::Text(json!({"id":1,"method":"Browser.setDownloadBehavior","params":{"behavior":"allowAndName","downloadPath":path,"eventsEnabled":true}}).to_string())),
        )
        .await??;
        let mut acked = false;
        while let Some(reply) = tokio::time::timeout_at(setup_deadline, ws.next()).await? {
            let raw = match reply? {
                Message::Text(s) => s,
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                _ => continue,
            };
            let ack: Value = serde_json::from_str(&raw)?;
            if ack["id"] == 1 {
                ensure!(ack.get("result").is_some(), "DOWNLOAD_SETUP");
                acked = true;
                break;
            }
        }
        ensure!(acked, "DOWNLOAD_SETUP");
        let ready = Ready::default();
        let finished = ready.clone();
        let monitor = tokio::spawn(async move {
            let mut active = std::collections::HashSet::<String>::new();
            while let Some(msg) = ws.next().await {
                let raw = match msg {
                    Ok(Message::Text(s)) => s,
                    Ok(Message::Ping(_) | Message::Pong(_)) => continue,
                    _ => break,
                };
                let Ok(v) = serde_json::from_str::<Value>(&raw) else {
                    break;
                };
                let p = &v["params"];
                let Some(id) = p["guid"].as_str().filter(|x| Uuid::parse_str(x).is_ok()) else {
                    continue;
                };
                let mut complete = finished.lock().await;
                if v["method"] == "Browser.downloadWillBegin"
                    && active.len() + complete.len() < COUNT
                {
                    active.insert(id.into());
                    continue;
                }
                let bytes = p["receivedBytes"].as_f64().unwrap_or_default();
                if !active.contains(id)
                    || bytes > MAX as f64
                    || p["totalBytes"].as_f64().unwrap_or_default() > MAX as f64
                    || p["state"] == "canceled"
                {
                    active.remove(id);
                    drop(complete);
                    if p["state"] != "canceled" {
                        let _=ws.send(Message::Text(json!({"id":2,"method":"Browser.cancelDownload","params":{"guid":id}}).to_string())).await;
                    }
                    for file in [path.join(id), path.join(format!("{id}.crdownload"))] {
                        let _ = tokio::fs::remove_file(file).await;
                    }
                } else if p["state"] == "completed" {
                    active.remove(id);
                    complete.insert(id.into(), bytes as u64);
                }
            }
        });
        Ok(Self {
            dir,
            ready,
            monitor,
        })
    }
}
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Request {
    Upload { name: String, target: String },
    List,
    Read { id: String },
}

pub(crate) async fn handle(
    State(rt): State<Arc<LiteRuntime>>,
    Path(s): Path<String>,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> Response {
    let caller = match authorize(&rt, &headers, "sessions") {
        Ok(c) => c,
        Err(r) => return r.into_response(),
    };
    let run = async {
        let record = rt.require_owned_session(&caller, &s)?;
        ensure!(
            caller.has_scope("admin") || record.owner_token_id == caller.token_id,
            "FILE_ACCESS_DENIED"
        );
        let _active = rt.begin_active_op(&s);
        let _permit = rt.agent_permit(&s).await?;
        let files = rt
            .live
            .lock()
            .await
            .get(&s)
            .context("SESSION_NOT_RUNNING")?
            .files
            .clone()
            .context("CONTEXT_FILES_DISABLED")?;
        rt.store.touch_session_activity(&s, None)?;
        match req {
            Request::List => Ok(json!({"downloads":*files.ready.lock().await})),
            Request::Read { id } => {
                let mut ready = files.ready.lock().await;
                let size = *ready.get(&id).context("DOWNLOAD_NOT_FOUND")?;
                let data = bounded_read(files.dir.path(), "downloads", &id)?;
                ensure!(data.len() as u64 == size, "DOWNLOAD_SIZE_INVALID");
                tokio::fs::remove_file(files.dir.path().join("downloads").join(&id)).await?;
                ready.remove(&id);
                Ok(json!({"bytesBase64":base64::engine::general_purpose::STANDARD.encode(data)}))
            }
            Request::Upload { name, target } => {
                let root = PathBuf::from(
                    std::env::var_os("LITE_UPLOAD_ROOT").context("UPLOAD_ROOT_REQUIRED")?,
                );
                ensure!(root.is_absolute(), "UPLOAD_ROOT_INVALID");
                let session = s.clone();
                let filename = name.clone();
                let bytes =
                    tokio::task::spawn_blocking(move || bounded_read(&root, &session, &filename))
                        .await??;
                ensure!(
                    std::fs::read_dir(files.dir.path())?.count() <= COUNT,
                    "UPLOAD_QUOTA"
                );
                let folder = files.dir.path().join(Uuid::new_v4().to_string());
                tokio::fs::create_dir(&folder).await?;
                let staged = folder.join(name);
                let result = async {
                    tokio::fs::write(&staged, &bytes).await?;
                    let state = rt.refresh_state(&s).await?;
                    rt.collector
                        .set_file_input_files(&s, &target, state.target_revision, &staged)
                        .await
                }
                .await;
                if let Err(e) = result {
                    let _ = tokio::fs::remove_dir_all(folder).await;
                    return Err(e);
                }
                Ok(json!({"size":bytes.len()}))
            }
        }
    };
    match run.await {
        Ok(v) => Json(v).into_response(),
        Err(e) => map_runtime_error(e).into_response(),
    }
}

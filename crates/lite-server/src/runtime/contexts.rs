//! Ephemeral contexts. Only sessions of one token share a process.
//! Keep the creating WebSocket alive: Chrome disposes the context on detach.
use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};
type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
struct Lease {
    id: String,
    socket: Socket,
}
pub(super) struct Group {
    owner: (String, String),
    key: String,
    endpoint: String,
    root: PathBuf,
    _guard: EgressGuardHandle,
    leases: HashMap<String, Lease>,
}

async fn command(ws: &mut Socket, id: u64, method: &str, params: Value) -> Result<Value> {
    ws.send(Message::Text(
        json!({"id":id,"method":method,"params":params}).to_string(),
    ))
    .await?;
    while let Some(msg) = ws.next().await {
        if let Message::Text(text) = msg? {
            let mut value: Value = serde_json::from_str(&text)?;
            if value["id"] == id {
                ensure!(
                    value["result"].is_object(),
                    "CONTEXT_COMMAND_FAILED {method}"
                );
                return Ok(value["result"].take());
            }
        }
    }
    bail!("CONTEXT_DISCONNECTED")
}

async fn lease(endpoint: &str, proxy: &str) -> Result<Lease> {
    let version: Value = reqwest::Client::builder()
        .no_proxy()
        .build()?
        .get(format!("{endpoint}/json/version"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let url = version["webSocketDebuggerUrl"]
        .as_str()
        .context("NO_BROWSER_WS")?;
    ensure!(
        url.starts_with(&format!(
            "{}/devtools/browser/",
            endpoint.replacen("http:", "ws:", 1)
        )),
        "BROWSER_WS_INVALID"
    );
    let (mut socket, _) = tokio_tungstenite::connect_async_with_config(url, None, true).await?;
    let result = command(
        &mut socket,
        1,
        "Target.createBrowserContext",
        json!({"disposeOnDetach":true,"proxyServer":proxy,"proxyBypassList":"<-loopback>"}),
    )
    .await?;
    let id = result["browserContextId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("NO_CONTEXT")?
        .to_owned();
    command(
        &mut socket,
        2,
        "Browser.setDownloadBehavior",
        json!({"browserContextId":id,"behavior":"deny"}),
    )
    .await?;
    command(
        &mut socket,
        3,
        "Target.createTarget",
        json!({"browserContextId":id,"url":"about:blank"}),
    )
    .await?;
    Ok(Lease { id, socket })
}

impl LiteRuntime {
    pub(super) async fn allocate_context(
        &self,
        record: &SessionRecord,
        proxy: &str,
    ) -> Result<(String, String)> {
        let owner = (record.owner_agent_id.clone(), record.owner_token_id.clone());
        let cap = std::env::var("LITE_CONTEXTS_PER_BROWSER")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(4)
            .clamp(1, 16);
        let mut groups = self.contexts.lock().await;
        let mut index = None;
        for (i, g) in groups.iter().enumerate() {
            if g.owner == owner
                && g.leases.len() < cap
                && matches!(
                    self.supervisor.health(&g.key).await,
                    Ok(RuntimeHealth::Healthy)
                )
            {
                index = Some(i);
                break;
            }
        }
        let i = if let Some(i) = index {
            i
        } else {
            let key = format!("ses_ctx_{}", &Uuid::new_v4().simple().to_string()[..16]);
            let root = self.config.data_dir.join("contexts").join(&key);
            let guard = EgressGuardHandle::spawn(false, vec![], vec![]).await?;
            let spec = RuntimeSpec {
                session_id: key.clone(),
                runtime_build_id: "lite-context-v1".into(),
                profile_dir: root.join("profile"),
                cache_dir: root.join("cache"),
                proxy_server: Some(guard.proxy_url.clone()),
                display: String::new(),
                cdp_port: 0,
                vnc_port: None,
                extension_dirs: vec![],
                resource_limits: self.limits.clone(),
                browser_identity: BrowserIdentitySpec::default(),
            };
            tokio::fs::create_dir_all(&spec.profile_dir).await?;
            tokio::fs::create_dir_all(&spec.cache_dir).await?;
            let handle = match self.supervisor.start(spec).await {
                Ok(h) => h,
                Err(e) => {
                    if self.supervisor.stop(&key).await.is_ok() {
                        let _ = tokio::fs::remove_dir_all(root).await;
                    }
                    return Err(e);
                }
            };
            groups.push(Group {
                key,
                owner,
                root,
                endpoint: handle.cdp_endpoint,
                _guard: guard,
                leases: Default::default(),
            });
            groups.len() - 1
        };
        let g = &mut groups[i];
        let result = tokio::time::timeout(Duration::from_secs(5), lease(&g.endpoint, proxy))
            .await
            .context("CONTEXT_TIMEOUT")
            .and_then(|x| x);
        match result {
            Ok(l) => {
                let endpoint = format!("{}#{}", g.endpoint, l.id);
                g.leases.insert(record.session_id.clone(), l);
                Ok((g.key.clone(), endpoint))
            }
            Err(e) => {
                if g.leases.is_empty() {
                    self.supervisor.stop(&g.key).await?;
                    self.supervisor.forget_retired(&g.key).await;
                    let _ = tokio::fs::remove_dir_all(groups.swap_remove(i).root).await;
                }
                Err(e)
            }
        }
    }

    pub(super) async fn release_context(&self, session: &str) -> Result<()> {
        let mut groups = self.contexts.lock().await;
        let Some(i) = groups.iter().position(|g| g.leases.contains_key(session)) else {
            return Ok(());
        };
        let g = &mut groups[i];
        if g.leases.len() == 1 {
            self.supervisor.stop(&g.key).await?;
            self.supervisor.forget_retired(&g.key).await;
            let _ = tokio::fs::remove_dir_all(groups.swap_remove(i).root).await;
        } else if let Some(mut l) = g.leases.remove(session) {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                command(
                    &mut l.socket,
                    4,
                    "Target.disposeBrowserContext",
                    json!({"browserContextId":l.id}),
                ),
            )
            .await;
        }
        Ok(())
    }
}

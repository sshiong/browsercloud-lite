//! BrowserCloud Agent. Reuse a Client across tasks. Keep one mutable Session
//! per task so requests in that task stay ordered. No automatic input replay.
use base64::{engine::general_purpose::STANDARD, Engine};
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Url,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fmt, path::Path, time::Duration};

#[derive(Debug)]
pub enum Error {
    Config,
    InvalidSession,
    Transport,
    Timeout,
    Protocol,
    Server {
        status: u16,
        code: String,
        session_id: Option<String>,
        skipped: Vec<Skipped>,
    },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server { status, code, .. } => write!(f, "BrowserCloud HTTP {status} {code}"),
            _ => write!(f, "BrowserCloud {self:?}"),
        }
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    endpoint: String,
    auth: HeaderValue,
}
#[derive(Default, Serialize)]
pub struct Open {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_url: Option<String>,
    pub tags: Vec<String>,
    pub interactive: bool,
    pub prefer_node: Option<String>,
    pub allowed_private_hosts: Vec<String>,
    pub idle_timeout_seconds: Option<u64>,
}
#[derive(Debug, Deserialize)]
pub struct Skipped {
    pub node: String,
    pub reason: String,
}

pub struct Session {
    client: Client,
    id: String,
    node: Option<String>,
    skipped: Vec<Skipped>,
    cursor: Option<String>,
    elements: BTreeMap<String, Element>,
}
#[derive(Deserialize, Serialize, Clone)]
pub struct Element {
    pub id: String,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected: Option<bool>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocked: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sensitive: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub offscreen: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub focused: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clipped: bool,
}
#[derive(Deserialize)]
pub struct Tab {
    pub tab_id: String,
    pub title: String,
    pub url: String,
    pub active: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TabList {
    pub active_tab_id: String,
    pub tabs: Vec<Tab>,
    pub tab_limit: usize,
}
#[derive(Deserialize)]
pub struct View {
    pub cursor: String,
    pub mode: String,
    pub title: String,
    pub origin: Option<String>,
    pub more: bool,
    pub items: Vec<Element>,
    #[serde(default)]
    pub removed: Vec<String>,
    #[serde(default)]
    pub reset: bool,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailedStep {
    pub index: usize,
    pub code: String,
    pub duration_ms: u64,
}
#[must_use = "Check succeeded and failed before planning another action"]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reply {
    pub succeeded: bool,
    pub completed: usize,
    pub duration_ms: u64,
    pub failed: Option<FailedStep>,
    pub view: View,
    pub node: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Migration {
    pub session_id: String,
    pub node: String,
    pub domains_at_risk: Vec<String>,
    pub login_status: String,
    pub checkpoint_verified: bool,
    pub cookies_matched: usize,
    pub cookies_expected: usize,
    pub local_storage_matched: bool,
    pub acknowledged: bool,
}

impl Reply {
    /// The completed prefix must not be replayed. Inspect a fresh observation
    /// after release before deciding which remaining actions still apply.
    pub fn interrupted_by_control(&self) -> bool {
        self.failed
            .as_ref()
            .is_some_and(|step| matches!(step.code.as_str(), "CONTROL_BUSY" | "CONTROL_CHANGED"))
    }

    /// Compact model payload. Cursor, routing, credentials and timing stay with the caller.
    /// Treat all page-supplied text as untrusted.
    pub fn for_model(&self) -> Value {
        let mut v = json!({"title":self.view.title,"origin":self.view.origin,"mode":self.view.mode,"items":self.view.items});
        if self.view.more {
            v["more"] = json!(true);
        }
        if !self.view.removed.is_empty() {
            v["removed"] = json!(self.view.removed);
        }
        if let Some(f) = &self.failed {
            v["failed"] = json!({"index":f.index,"code":f.code});
        }
        v
    }
}

/// A selector must match exactly one visible or scrollable non-sensitive control.
pub enum Target {
    Id(String),
    Named { role: String, name: String },
}
impl Target {
    pub fn named(role: &str, name: &str) -> Self {
        Self::Named {
            role: role.into(),
            name: name.into(),
        }
    }
    pub fn id(id: &str) -> Self {
        Self::Id(id.into())
    }
}

/// Steps intentionally do not implement Debug. Use credential references for secrets.
#[derive(Serialize)]
#[serde(transparent)]
pub struct Step(Value);
impl Step {
    fn on(action: &str, target: Target) -> Self {
        let mut v = json!({"action":action});
        match target {
            Target::Id(id) => v["target"] = json!(id),
            Target::Named { role, name } => v["locator"] = json!({"role":role,"name":name}),
        }
        Self(v)
    }
    /// Direct click with no artificial cursor delay. Use motion_ms to request a glide.
    pub fn click(target: Target) -> Self {
        Self::on("click", target).motion_ms(0)
    }
    pub fn hover(target: Target) -> Self {
        Self::on("hover", target).motion_ms(0)
    }
    pub fn motion_ms(mut self, ms: u32) -> Self {
        self.0["duration_ms"] = json!(ms);
        self
    }
    pub fn drag(target: Target, dx: i32, dy: i32) -> Self {
        let mut s = Self::on("drag", target);
        s.0["delta_x"] = json!(dx);
        s.0["delta_y"] = json!(dy);
        s
    }
    pub fn fill(target: Target, text: &str) -> Self {
        let mut s = Self::on("fill", target);
        s.0["value"] = json!(text);
        s
    }
    pub fn type_text(target: Target, text: &str) -> Self {
        let mut s = Self::on("type", target);
        s.0["value"] = json!(text);
        s
    }
    pub fn credential(target: Target, reference: &str) -> Self {
        let mut s = Self::on("fill", target);
        s.0["value_ref"] = json!(reference);
        s
    }
    pub fn clear(target: Target) -> Self {
        Self::on("clear", target)
    }
    pub fn press(target: Target, key: &str) -> Self {
        let mut s = Self::on("press_key", target);
        s.0["key"] = json!(key);
        s
    }
    pub fn open_tab(url: &str) -> Self {
        Self(json!({"action":"open_tab","tab_url":url}))
    }
    pub fn switch_tab(id: &str) -> Self {
        Self(json!({"action":"switch_tab","tab_id":id}))
    }
    pub fn close_tab(id: &str) -> Self {
        Self(json!({"action":"close_tab","tab_id":id}))
    }
    pub fn scroll(dy: i32) -> Self {
        Self(json!({"action":"scroll","delta_y":dy}))
    }
    pub fn wait_title(title: &str, timeout_ms: u64) -> Self {
        Self(
            json!({"action":"wait","wait":{"mode":"app_condition","title_contains":title,"timeout_ms":timeout_ms}}),
        )
    }
    pub fn wait_text(text: &str, timeout_ms: u64) -> Self {
        Self(
            json!({"action":"wait","wait":{"mode":"app_condition","text":text,"timeout_ms":timeout_ms}}),
        )
    }
    pub fn wait_element(id: &str, timeout_ms: u64) -> Self {
        Self(
            json!({"action":"wait","wait":{"mode":"element_ready","target":id,"timeout_ms":timeout_ms}}),
        )
    }
    /// An existing browser_act_batch step with the same server-side checks.
    pub fn action(step: Value) -> Self {
        Self(step)
    }
}

impl Client {
    /// Plain HTTP is accepted only for an explicit literal loopback address.
    pub fn new(endpoint: &str, token: &str) -> Result<Self> {
        Self::build(endpoint, token, None)
    }
    pub fn from_fleet(path: impl AsRef<Path>) -> Result<Self> {
        #[derive(Deserialize)]
        struct Config {
            agent: Endpoint,
        }
        #[derive(Deserialize)]
        struct Endpoint {
            address: String,
            port: u16,
            token_env: String,
            cert_env: String,
        }
        let data = std::fs::read_to_string(path).map_err(|_| Error::Config)?;
        let a = toml::from_str::<Config>(&data)
            .map_err(|_| Error::Config)?
            .agent;
        let get = |key: &str| {
            if !key.starts_with("LITE_FLEET_") {
                return Err(Error::Config);
            }
            std::env::var(key).map_err(|_| Error::Config)
        };
        let der = STANDARD
            .decode(get(&a.cert_env)?)
            .map_err(|_| Error::Config)?;
        Self::build(
            &format!("https://{}:{}", a.address, a.port),
            &get(&a.token_env)?,
            Some(&der),
        )
    }
    fn build(endpoint: &str, token: &str, cert: Option<&[u8]>) -> Result<Self> {
        let u = Url::parse(endpoint).map_err(|_| Error::Config)?;
        let local = u.host_str().is_some_and(|h| {
            h.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        });
        if !(u.scheme() == "https" || (u.scheme() == "http" && local))
            || u.path() != "/"
            || u.query().is_some()
            || u.fragment().is_some()
            || !u.username().is_empty()
            || u.password().is_some()
            || token.trim().is_empty()
        {
            return Err(Error::Config);
        }
        let mut auth =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Config)?;
        auth.set_sensitive(true);
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(5));
        if let Some(der) = cert {
            builder = builder.tls_built_in_root_certs(false).add_root_certificate(
                reqwest::Certificate::from_der(der).map_err(|_| Error::Config)?,
            );
        }
        Ok(Self {
            http: builder.build().map_err(|_| Error::Config)?,
            endpoint: format!("{}/api/v1/lite/sessions", u.origin().ascii_serialization()),
            auth,
        })
    }
    async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &impl Serialize,
        seconds: u64,
    ) -> Result<T> {
        let transport = |e: reqwest::Error| {
            if e.is_timeout() {
                Error::Timeout
            } else {
                Error::Transport
            }
        };
        let response = self
            .http
            .post(format!("{}{path}", self.endpoint))
            .header(AUTHORIZATION, self.auth.clone())
            .timeout(Duration::from_secs(seconds))
            .json(body)
            .send()
            .await
            .map_err(transport)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(transport)?;
        if !status.is_success() {
            let v: Value = serde_json::from_slice(&bytes).unwrap_or_default();
            let code = v["error"]
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() < 80
                        && s.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
                })
                .unwrap_or("REQUEST_FAILED");
            let session_id = v["sessionId"]
                .as_str()
                .or(v["session"]["sessionId"].as_str())
                .map(str::to_owned);
            return Err(Error::Server {
                status: status.as_u16(),
                code: code.into(),
                session_id,
                skipped: serde_json::from_value(v["skipped"].clone()).unwrap_or_default(),
            });
        }
        serde_json::from_slice(&bytes).map_err(|_| Error::Protocol)
    }
    pub async fn open(&self, options: Open) -> Result<Session> {
        self.open_request(&options).await
    }
    /// Open a disposable, headless BrowserContext. Closing discards all browser data.
    pub async fn open_context(&self, options: Open) -> Result<Session> {
        #[derive(Serialize)]
        struct Request {
            #[serde(flatten)]
            options: Open,
            isolation_mode: &'static str,
        }
        self.open_request(&Request {
            options,
            isolation_mode: "context",
        })
        .await
    }
    async fn open_request(&self, request: &impl Serialize) -> Result<Session> {
        let mut result: Value = self.post("", request, 100).await?;
        let mut s = self.attach(
            result["session"]["sessionId"]
                .as_str()
                .ok_or(Error::Protocol)?,
        )?;
        s.node = result["node"].as_str().map(str::to_owned);
        s.skipped = serde_json::from_value(result["skipped"].take()).unwrap_or_default();
        Ok(s)
    }
    pub fn attach(&self, id: &str) -> Result<Session> {
        if !id.starts_with("ses_")
            || !(5..=64).contains(&id.len())
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err(Error::InvalidSession);
        }
        Ok(Session {
            client: self.clone(),
            id: id.into(),
            node: None,
            skipped: vec![],
            cursor: None,
            elements: BTreeMap::new(),
        })
    }
}

#[derive(Default, Serialize)]
pub struct Options<'a> {
    pub query: Option<&'a str>,
    pub limit: Option<usize>,
    pub max_duration_ms: Option<u64>,
}

impl Session {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn node(&self) -> Option<&str> {
        self.node.as_deref()
    }
    pub fn skipped(&self) -> &[Skipped] {
        &self.skipped
    }
    /// Elements in the latest filtered, bounded view. No I/O.
    pub fn elements(&self) -> impl Iterator<Item = &Element> {
        self.elements.values()
    }
    pub fn reset_view(&mut self) {
        self.cursor = None;
        self.elements.clear();
    }
    /// Read only this session's tab metadata, without collecting DOM or changing the view cursor.
    pub async fn tabs(&self) -> Result<TabList> {
        self.client
            .post(
                &format!("/{}/observe", self.id),
                &json!({"mode":"tabs"}),
                30,
            )
            .await
    }
    pub async fn observe(&mut self) -> Result<Reply> {
        self.run(&[]).await
    }
    /// Call after the viewer has returned control. Discard any baseline
    /// (including a cached idempotent reply) and read the actual page.
    pub async fn observe_after_handoff(&mut self) -> Result<Reply> {
        self.reset_view();
        self.observe().await
    }
    pub async fn run(&mut self, steps: &[Step]) -> Result<Reply> {
        self.turn(steps, Options::default()).await
    }
    pub async fn turn(&mut self, steps: &[Step], options: Options<'_>) -> Result<Reply> {
        self.send_turn(steps, options, None).await
    }

    /// Use a fresh key per logical operation. Retries omit the moving diff
    /// cursor so they send the same request and receive a self-contained view.
    /// Requires a server supporting idempotency_key. No automatic retries.
    pub async fn run_once(&mut self, key: &str, steps: &[Step]) -> Result<Reply> {
        self.send_turn(steps, Options::default(), Some(key)).await
    }

    async fn send_turn(
        &mut self,
        steps: &[Step],
        options: Options<'_>,
        key: Option<&str>,
    ) -> Result<Reply> {
        #[derive(Serialize)]
        struct Request<'a> {
            steps: &'a [Step],
            #[serde(skip_serializing_if = "Option::is_none")]
            idempotency_key: Option<&'a str>,
            since_cursor: Option<&'a str>,
            #[serde(flatten)]
            options: Options<'a>,
        }
        let req = Request {
            steps,
            idempotency_key: key,
            since_cursor: if key.is_some() {
                None
            } else {
                self.cursor.as_deref()
            },
            options,
        };
        let endpoint = if key.is_some() { "turn-once" } else { "turn" };
        let result = self
            .client
            .post::<Reply>(&format!("/{}/{endpoint}", self.id), &req, 200)
            .await;
        let reply = match result {
            Ok(r) => r,
            Err(e) => {
                self.reset_view();
                return Err(e);
            }
        };
        if reply.interrupted_by_control() {
            self.reset_view();
            return Ok(reply);
        }
        if let Some(node) = &reply.node {
            self.node = Some(node.clone());
        }
        match reply.view.mode.as_str() {
            "full" => self.elements.clear(),
            "diff" if self.cursor.is_some() => {}
            _ => {
                self.reset_view();
                return Err(Error::Protocol);
            }
        }
        for id in &reply.view.removed {
            self.elements.remove(id);
        }
        for item in &reply.view.items {
            self.elements.insert(item.id.clone(), item.clone());
        }
        self.cursor = Some(reply.view.cursor.clone());
        Ok(reply)
    }
    pub async fn navigate(&mut self, url: &str) -> Result<()> {
        self.reset_view();
        self.client
            .post::<Value>(&format!("/{}/navigate", self.id), &json!({"url":url}), 60)
            .await?;
        Ok(())
    }
    pub async fn migrate(&mut self, destination: &str) -> Result<Migration> {
        self.reset_view();
        let m: Migration = self
            .client
            .post(
                &format!("/{}/migrate", self.id),
                &json!({"destination":destination}),
                380,
            )
            .await?;
        let next = self.client.attach(&m.session_id)?;
        self.id = next.id;
        self.node = Some(m.node.clone());
        self.skipped.clear();
        Ok(m)
    }
    pub async fn hibernate(&mut self) -> Result<()> {
        self.stop(true).await
    }
    pub async fn close(mut self) -> Result<()> {
        self.stop(false).await
    }
    async fn stop(&mut self, hibernate: bool) -> Result<()> {
        self.reset_view();
        self.client
            .post::<Value>(
                &format!("/{}/close", self.id),
                &json!({"hibernate":hibernate}),
                60,
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_nonlocal_plaintext_and_path_injection() {
        assert!(Client::new("http://example.org", "synthetic").is_err());
        let client = Client::new("http://127.0.0.1:8130", "synthetic").unwrap();
        assert!(client.attach("ses_../../other").is_err());
        assert!(client.attach("ses_a").is_ok());
    }
}

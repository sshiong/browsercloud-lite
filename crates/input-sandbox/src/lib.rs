//! Input Sandbox。
//!
//! 负责管理桌面输入，包括鼠标、键盘和触控。

use async_trait::async_trait;
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{Mutex, RwLock};
use tokio::time::{timeout, Duration};
use tokio_tungstenite::tungstenite::Message;

/// 输入键。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum InputKey {
    Shift,
    Control,
    Alt,
    Meta,
    Enter,
    Tab,
    Escape,
    Backspace,
    Delete,
    ArrowUp,
    ArrowDown,
    ArrowLeft,
    ArrowRight,
    Home,
    End,
    PageUp,
    PageDown,
    Insert,
    F1,
    F2,
    F3,
    F4,
    F5,
    F6,
    F7,
    F8,
    F9,
    F10,
    F11,
    F12,
    Character(String),
}

/// 输入账本。
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct InputLedger {
    pub pressed_keys: HashSet<InputKey>,
    pub pressed_buttons: HashSet<u8>,
    pub active_drag: bool,
    pub last_sequence: u64,
    pub pointer_x: i32,
    pub pointer_y: i32,
    pub active_touch: bool,
    pub touch_x: i32,
    pub touch_y: i32,
}

impl InputLedger {
    pub fn press_key(&mut self, key: InputKey) {
        self.pressed_keys.insert(key);
    }

    pub fn release_key(&mut self, key: &InputKey) {
        self.pressed_keys.remove(key);
    }

    pub fn press_button(&mut self, button: u8) {
        self.pressed_buttons.insert(button);
    }

    pub fn release_button(&mut self, button: u8) {
        self.pressed_buttons.remove(&button);
    }

    pub fn start_drag(&mut self) {
        self.active_drag = true;
    }

    pub fn end_drag(&mut self) {
        self.active_drag = false;
    }

    pub fn release_all(&mut self) {
        self.pressed_keys.clear();
        self.pressed_buttons.clear();
        self.active_drag = false;
        self.active_touch = false;
    }

    pub fn is_key_pressed(&self, key: &InputKey) -> bool {
        self.pressed_keys.contains(key)
    }

    pub fn has_any_input(&self) -> bool {
        !self.pressed_keys.is_empty()
            || !self.pressed_buttons.is_empty()
            || self.active_drag
            || self.active_touch
    }
}

/// 桌面输入 trait。
#[async_trait]
pub trait DesktopInput: Send + Sync {
    async fn mouse_move(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()>;
    async fn mouse_down(&self, button: u8, sequence: u64) -> anyhow::Result<()>;
    async fn mouse_up(&self, button: u8, sequence: u64) -> anyhow::Result<()>;
    async fn key_down(&self, key: InputKey, sequence: u64) -> anyhow::Result<()>;
    async fn key_up(&self, key: InputKey, sequence: u64) -> anyhow::Result<()>;
    async fn insert_text(&self, text: &str, sequence: u64) -> anyhow::Result<()>;
    async fn mouse_wheel(&self, delta_x: i32, delta_y: i32, sequence: u64) -> anyhow::Result<()>;
    async fn touch_start(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()>;
    async fn touch_move(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()>;
    async fn touch_end(&self, sequence: u64) -> anyhow::Result<()>;
    async fn release_all(&self) -> anyhow::Result<()>;
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CdpTarget {
    #[serde(rename = "type")]
    target_type: String,
    web_socket_debugger_url: Option<String>,
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct CdpSocket {
    url: String,
    stream: WsStream,
    next_id: i64,
}

/// 通过 Browser Node 内部 CDP 连接执行真实输入。
///
/// 所有输入都按 sequence 串行，旧 sequence 被拒绝，重复 sequence 幂等忽略。
#[derive(Clone)]
pub struct CdpDesktopInput {
    websocket_url: Arc<RwLock<String>>,
    connection: Arc<Mutex<Option<CdpSocket>>>,
    ledger: Arc<Mutex<InputLedger>>,
    last_activity: Arc<Mutex<Instant>>,
}

impl CdpDesktopInput {
    fn loopback_http_client() -> anyhow::Result<&'static reqwest::Client> {
        static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
        if let Some(client) = CLIENT.get() {
            return Ok(client);
        }
        let built = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            // Each Chromium generation gets a new loopback port. Bound idle
            // HTTP channels retained for dead endpoints without losing hot reuse.
            .pool_idle_timeout(std::time::Duration::from_secs(3))
            .pool_max_idle_per_host(4)
            .no_proxy()
            .build()?;
        let _ = CLIENT.set(built);
        CLIENT
            .get()
            .ok_or_else(|| anyhow::anyhow!("loopback HTTP client unavailable"))
    }

    pub async fn connect(cdp_endpoint: &str) -> anyhow::Result<Self> {
        let parsed = reqwest::Url::parse(cdp_endpoint)
            .map_err(|_| anyhow::anyhow!("CDP endpoint URL is invalid"))?;
        anyhow::ensure!(
            parsed.scheme() == "http"
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.host_str().is_some_and(Self::is_loopback_host),
            "CDP endpoint must use the Browser Node loopback interface"
        );
        let endpoint = cdp_endpoint.trim_end_matches('/');
        let client = Self::loopback_http_client()?;
        let list_url = format!("{endpoint}/json/list");
        let mut websocket_url = None;
        let mut last_err = None;
        for attempt in 0..5 {
            match client.get(&list_url).send().await {
                Ok(resp) => match resp.error_for_status() {
                    Ok(ok_resp) => match ok_resp.json::<Vec<CdpTarget>>().await {
                        Ok(targets) => {
                            if let Some(ws) = targets.into_iter().find_map(|target| {
                                (target.target_type == "page")
                                    .then_some(target.web_socket_debugger_url)
                                    .flatten()
                            }) {
                                websocket_url = Some(ws);
                                break;
                            }
                            last_err = Some(anyhow::anyhow!("CDP has no page target"));
                        }
                        Err(e) => last_err = Some(e.into()),
                    },
                    Err(e) => last_err = Some(e.into()),
                },
                Err(e) => last_err = Some(e.into()),
            }
            if attempt < 4 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }
        let websocket_url = match websocket_url {
            Some(ws) => ws,
            None => {
                return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("CDP has no page target")))
            }
        };
        Self::from_page(websocket_url)
    }

    pub fn from_page(websocket_url: String) -> anyhow::Result<Self> {
        Self::require_loopback_websocket(&websocket_url)?;
        Ok(Self {
            websocket_url: Arc::new(RwLock::new(websocket_url)),
            connection: Arc::new(Mutex::new(None)),
            ledger: Arc::new(Mutex::new(InputLedger::default())),
            last_activity: Arc::new(Mutex::new(Instant::now())),
        })
    }

    pub async fn rebind(&self, websocket_url: &str) -> anyhow::Result<()> {
        Self::require_loopback_websocket(websocket_url)?;
        let mut ledger = self.ledger.lock().await;
        if self.websocket_url.read().await.as_str() == websocket_url {
            return Ok(());
        }
        if let Err(err) = self.release_locked(&mut ledger).await {
            tracing::warn!(error = %err, "Failed to release input on previous tab during rebind; resetting ledger");
            ledger.release_all();
        }
        *self.connection.lock().await = None;
        *self.websocket_url.write().await = websocket_url.to_owned();
        Ok(())
    }

    /// Refreshes activity timestamp while an intentional bounded hold gesture is active so
    /// the idle watchdog does not prematurely release a held button.
    pub async fn keep_alive(&self) {
        self.mark_activity().await;
    }

    fn is_loopback_host(host: &str) -> bool {
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        bare.eq_ignore_ascii_case("localhost")
            || bare
                .parse::<std::net::IpAddr>()
                .map(|address| address.is_loopback())
                .unwrap_or(false)
    }

    fn require_loopback_websocket(websocket_url: &str) -> anyhow::Result<()> {
        let url = reqwest::Url::parse(websocket_url)?;
        anyhow::ensure!(url.scheme() == "ws", "CDP websocket must use ws");
        let host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("CDP websocket host is unavailable"))?;
        anyhow::ensure!(
            Self::is_loopback_host(host),
            "CDP websocket must use the Browser Node loopback"
        );
        Ok(())
    }

    pub async fn ledger_snapshot(&self) -> InputLedger {
        self.ledger.lock().await.clone()
    }

    /// Dispatch one atomic Chromium mouse click with an explicit click count.
    ///
    /// Ordinary DesktopInput down/up calls retain clickCount=1 for VNC compatibility. Structured
    /// Agent actions use this bounded helper for real double-click and right-click semantics while
    /// guaranteeing that no pressed button remains in the ledger.
    pub async fn mouse_click(
        &self,
        button: u8,
        click_count: u8,
        sequence: u64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(matches!(click_count, 1 | 2), "click count must be 1 or 2");
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        let button_name = Self::button_name(button)?;
        let button_mask = Self::button_mask(button)?;
        let pressed_buttons = Self::pressed_button_mask(&ledger)? | button_mask;
        let modifiers = Self::modifiers(&ledger);
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mousePressed",
                "x": ledger.pointer_x,
                "y": ledger.pointer_y,
                "button": button_name,
                "buttons": pressed_buttons,
                "clickCount": click_count,
                "modifiers": modifiers
            }),
        )
        .await?;
        ledger.press_button(button);
        ledger.active_drag = true;
        let remaining_buttons = Self::pressed_button_mask(&ledger)? & !button_mask;
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mouseReleased",
                "x": ledger.pointer_x,
                "y": ledger.pointer_y,
                "button": button_name,
                "buttons": remaining_buttons,
                "clickCount": click_count,
                "modifiers": modifiers
            }),
        )
        .await?;
        ledger.release_button(button);
        if ledger.pressed_buttons.is_empty() {
            ledger.active_drag = false;
        }
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    /// Use the Chromium editor command directly. Synthetic Ctrl+A without
    /// a physical key code can insert "a" or leave the old selection unchanged.
    pub async fn select_all(&self, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        let modifiers = if cfg!(target_os = "macos") { 4 } else { 2 };
        let key = InputKey::Character("a".to_owned());
        self.send(
            "Input.dispatchKeyEvent",
            serde_json::json!({
                "type":"rawKeyDown","key":"a","code":"KeyA","windowsVirtualKeyCode":65,
                "modifiers":modifiers,"commands":["selectAll"]
            }),
        )
        .await?;
        ledger.press_key(key.clone());
        self.send("Input.dispatchKeyEvent",serde_json::json!({
            "type":"keyUp","key":"a","code":"KeyA","windowsVirtualKeyCode":65,"modifiers":modifiers
        })).await?;
        ledger.release_key(&key);
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    fn input_key_name(key: &InputKey) -> anyhow::Result<String> {
        match key {
            InputKey::Shift => Ok("Shift".into()),
            InputKey::Control => Ok("Control".into()),
            InputKey::Alt => Ok("Alt".into()),
            InputKey::Meta => Ok("Meta".into()),
            InputKey::Enter => Ok("Enter".into()),
            InputKey::Tab => Ok("Tab".into()),
            InputKey::Escape => Ok("Escape".into()),
            InputKey::Backspace => Ok("Backspace".into()),
            InputKey::Delete => Ok("Delete".into()),
            InputKey::ArrowUp => Ok("ArrowUp".into()),
            InputKey::ArrowDown => Ok("ArrowDown".into()),
            InputKey::ArrowLeft => Ok("ArrowLeft".into()),
            InputKey::ArrowRight => Ok("ArrowRight".into()),
            InputKey::Home => Ok("Home".into()),
            InputKey::End => Ok("End".into()),
            InputKey::PageUp => Ok("PageUp".into()),
            InputKey::PageDown => Ok("PageDown".into()),
            InputKey::Insert => Ok("Insert".into()),
            InputKey::F1 => Ok("F1".into()),
            InputKey::F2 => Ok("F2".into()),
            InputKey::F3 => Ok("F3".into()),
            InputKey::F4 => Ok("F4".into()),
            InputKey::F5 => Ok("F5".into()),
            InputKey::F6 => Ok("F6".into()),
            InputKey::F7 => Ok("F7".into()),
            InputKey::F8 => Ok("F8".into()),
            InputKey::F9 => Ok("F9".into()),
            InputKey::F10 => Ok("F10".into()),
            InputKey::F11 => Ok("F11".into()),
            InputKey::F12 => Ok("F12".into()),
            InputKey::Character(value) => {
                anyhow::ensure!(
                    !value.is_empty() && value.chars().count() <= 32,
                    "character key must contain 1 to 32 characters"
                );
                Ok(value.clone())
            }
        }
    }

    fn key_event_params(
        key: &InputKey,
        event_type: &str,
        modifiers: u8,
    ) -> anyhow::Result<serde_json::Value> {
        let mut params = serde_json::json!({
            "type": event_type,
            "key": Self::input_key_name(key)?,
            "modifiers": modifiers,
        });
        let physical_key = match key {
            InputKey::Shift => Some(("ShiftLeft", 16)),
            InputKey::Control => Some(("ControlLeft", 17)),
            InputKey::Alt => Some(("AltLeft", 18)),
            InputKey::Meta => Some(("MetaLeft", 91)),
            InputKey::Enter => Some(("Enter", 13)),
            InputKey::Tab => Some(("Tab", 9)),
            InputKey::Escape => Some(("Escape", 27)),
            InputKey::Backspace => Some(("Backspace", 8)),
            InputKey::Delete => Some(("Delete", 46)),
            InputKey::ArrowUp => Some(("ArrowUp", 38)),
            InputKey::ArrowDown => Some(("ArrowDown", 40)),
            InputKey::ArrowLeft => Some(("ArrowLeft", 37)),
            InputKey::ArrowRight => Some(("ArrowRight", 39)),
            InputKey::Home => Some(("Home", 36)),
            InputKey::End => Some(("End", 35)),
            InputKey::PageUp => Some(("PageUp", 33)),
            InputKey::PageDown => Some(("PageDown", 34)),
            InputKey::Insert => Some(("Insert", 45)),
            InputKey::F1 => Some(("F1", 112)),
            InputKey::F2 => Some(("F2", 113)),
            InputKey::F3 => Some(("F3", 114)),
            InputKey::F4 => Some(("F4", 115)),
            InputKey::F5 => Some(("F5", 116)),
            InputKey::F6 => Some(("F6", 117)),
            InputKey::F7 => Some(("F7", 118)),
            InputKey::F8 => Some(("F8", 119)),
            InputKey::F9 => Some(("F9", 120)),
            InputKey::F10 => Some(("F10", 121)),
            InputKey::F11 => Some(("F11", 122)),
            InputKey::F12 => Some(("F12", 123)),
            InputKey::Character(v) if v == " " => Some(("Space", 32)),
            _ => None,
        };
        if let Some((code, virtual_key_code)) = physical_key {
            params["code"] = serde_json::json!(code);
            params["windowsVirtualKeyCode"] = serde_json::json!(virtual_key_code);
        }
        if event_type == "keyDown" {
            match key {
                InputKey::Enter => {
                    params["text"] = serde_json::json!("\r");
                    params["unmodifiedText"] = serde_json::json!("\r");
                }
                InputKey::Character(value) if (modifiers & (2 | 4)) == 0 => {
                    params["text"] = serde_json::json!(value);
                }
                _ => {}
            }
        }
        Ok(params)
    }

    fn button_name(button: u8) -> anyhow::Result<&'static str> {
        match button {
            0 => Ok("left"),
            1 => Ok("middle"),
            2 => Ok("right"),
            _ => anyhow::bail!("mouse button must be 0, 1, or 2"),
        }
    }

    fn button_mask(button: u8) -> anyhow::Result<u8> {
        match button {
            0 => Ok(1),
            1 => Ok(4),
            2 => Ok(2),
            _ => anyhow::bail!("mouse button must be 0, 1, or 2"),
        }
    }

    fn pressed_button_mask(ledger: &InputLedger) -> anyhow::Result<u8> {
        ledger
            .pressed_buttons
            .iter()
            .try_fold(0, |mask, button| Ok(mask | Self::button_mask(*button)?))
    }

    fn modifiers(ledger: &InputLedger) -> u8 {
        let mut modifiers = 0;
        if ledger.pressed_keys.contains(&InputKey::Alt) {
            modifiers |= 1;
        }
        if ledger.pressed_keys.contains(&InputKey::Control) {
            modifiers |= 2;
        }
        if ledger.pressed_keys.contains(&InputKey::Meta) {
            modifiers |= 4;
        }
        if ledger.pressed_keys.contains(&InputKey::Shift) {
            modifiers |= 8;
        }
        modifiers
    }

    async fn send(&self, method: &str, params: serde_json::Value) -> anyhow::Result<()> {
        let websocket_url = self.websocket_url.read().await.clone();
        let mut connection = self.connection.lock().await;
        // Only replace sockets known dead BEFORE dispatch. A missing ACK
        // after send cannot distinguish a lost command from a lost reply.
        // Taking the connection also discards it on cancellation.
        let mut active = match connection.take() {
            Some(mut active) if active.url == websocket_url => {
                let mut dead = false;
                while let Some(item) = active.stream.next().now_or_never() {
                    if matches!(item, None | Some(Err(_) | Ok(Message::Close(_)))) {
                        dead = true;
                        break;
                    }
                }
                if dead {
                    Self::open_socket(websocket_url).await?
                } else {
                    active
                }
            }
            _ => Self::open_socket(websocket_url).await?,
        };
        timeout(
            Duration::from_secs(3),
            Self::send_on_socket(&mut active, method, &params),
        )
        .await
        .map_err(|_| anyhow::anyhow!("INPUT_ACK_UNKNOWN"))??;
        *connection = Some(active);
        Ok(())
    }

    async fn open_socket(url: String) -> anyhow::Result<CdpSocket> {
        let (stream, _) = timeout(
            Duration::from_secs(3),
            tokio_tungstenite::connect_async_with_config(&url, None, true),
        )
        .await
        .map_err(|_| anyhow::anyhow!("CDP input connection timed out"))??;
        Ok(CdpSocket {
            url,
            stream,
            next_id: 1,
        })
    }

    async fn send_on_socket(
        active: &mut CdpSocket,
        method: &str,
        params: &serde_json::Value,
    ) -> anyhow::Result<()> {
        COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let id = active.next_id;
        active.next_id = id.checked_add(1).unwrap_or(1);
        active
            .stream
            .send(Message::Text(
                serde_json::json!({"id":id,"method":method,"params":params}).to_string(),
            ))
            .await
            .map_err(|_| anyhow::anyhow!("INPUT_ACK_UNKNOWN"))?;
        while let Some(Ok(message)) = active.stream.next().await {
            match message {
                Message::Text(text) => {
                    let response: serde_json::Value = serde_json::from_str(&text)
                        .map_err(|_| anyhow::anyhow!("INPUT_ACK_UNKNOWN"))?;
                    if response["id"] != id {
                        continue;
                    }
                    anyhow::ensure!(response.get("error").is_none(), "INPUT_REJECTED");
                    anyhow::ensure!(response.get("result").is_some(), "INPUT_ACK_UNKNOWN");
                    return Ok(());
                }
                Message::Close(_) => break,
                _ => continue,
            }
        }
        anyhow::bail!("INPUT_ACK_UNKNOWN")
    }

    async fn mark_activity(&self) {
        *self.last_activity.lock().await = Instant::now();
    }

    async fn release_locked(&self, ledger: &mut InputLedger) -> anyhow::Result<()> {
        let mut first_err: Option<anyhow::Error> = None;
        for key in ledger.pressed_keys.clone() {
            match Self::key_event_params(&key, "keyUp", 0) {
                Ok(params) => match self.send("Input.dispatchKeyEvent", params).await {
                    Ok(()) => {
                        ledger.release_key(&key);
                    }
                    Err(e) => {
                        first_err.get_or_insert(e);
                    }
                },
                Err(e) => {
                    ledger.release_key(&key);
                    first_err.get_or_insert(e);
                }
            }
        }
        for button in ledger.pressed_buttons.clone() {
            match Self::button_name(button) {
                Ok(name) => match self
                    .send(
                        "Input.dispatchMouseEvent",
                        serde_json::json!({
                            "type": "mouseReleased",
                            "x": ledger.pointer_x,
                            "y": ledger.pointer_y,
                            "button": name,
                            "buttons": 0,
                            "clickCount": 0,
                            "modifiers": 0
                        }),
                    )
                    .await
                {
                    Ok(()) => {
                        ledger.release_button(button);
                    }
                    Err(e) => {
                        first_err.get_or_insert(e);
                    }
                },
                Err(e) => {
                    ledger.release_button(button);
                    first_err.get_or_insert(e);
                }
            }
        }
        if ledger.pressed_buttons.is_empty() {
            ledger.active_drag = false;
        }
        if ledger.active_touch {
            match self
                .send(
                    "Input.dispatchTouchEvent",
                    serde_json::json!({"type": "touchEnd", "touchPoints": []}),
                )
                .await
            {
                Ok(()) => {
                    ledger.active_touch = false;
                }
                Err(e) => {
                    first_err.get_or_insert(e);
                }
            }
        }
        self.mark_activity().await;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    /// 输入通道长时间无活动但账本仍有按下状态时，主动释放所有输入。
    pub async fn release_if_idle(&self, max_idle: Duration) -> anyhow::Result<bool> {
        let mut ledger = self.ledger.lock().await;
        if !ledger.has_any_input() || self.last_activity.lock().await.elapsed() <= max_idle {
            return Ok(false);
        }
        tracing::warn!("Input watchdog triggered, releasing all inputs");
        self.release_locked(&mut ledger).await?;
        Ok(true)
    }

    fn validate_sequence(ledger: &InputLedger, sequence: u64) -> anyhow::Result<bool> {
        anyhow::ensure!(sequence > 0, "input sequence must be positive");
        if sequence == ledger.last_sequence {
            return Ok(false);
        }
        anyhow::ensure!(
            sequence > ledger.last_sequence,
            "input sequence is older than the last applied sequence"
        );
        Ok(true)
    }
}

#[async_trait]
impl DesktopInput for CdpDesktopInput {
    async fn mouse_move(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mouseMoved",
                "x": x,
                "y": y,
                "buttons": Self::pressed_button_mask(&ledger)?,
                "modifiers": Self::modifiers(&ledger)
            }),
        )
        .await?;
        ledger.pointer_x = x;
        ledger.pointer_y = y;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn mouse_down(&self, button: u8, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        let buttons = Self::pressed_button_mask(&ledger)? | Self::button_mask(button)?;
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mousePressed",
                "x": ledger.pointer_x,
                "y": ledger.pointer_y,
                "button": Self::button_name(button)?,
                "buttons": buttons,
                "clickCount": 1,
                "modifiers": Self::modifiers(&ledger)
            }),
        )
        .await?;
        ledger.press_button(button);
        ledger.active_drag = true;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn mouse_up(&self, button: u8, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        let buttons = Self::pressed_button_mask(&ledger)? & !Self::button_mask(button)?;
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mouseReleased",
                "x": ledger.pointer_x,
                "y": ledger.pointer_y,
                "button": Self::button_name(button)?,
                "buttons": buttons,
                "clickCount": 1,
                "modifiers": Self::modifiers(&ledger)
            }),
        )
        .await?;
        ledger.release_button(button);
        if ledger.pressed_buttons.is_empty() {
            ledger.active_drag = false;
        }
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn key_down(&self, key: InputKey, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        let params = Self::key_event_params(&key, "keyDown", Self::modifiers(&ledger))?;
        self.send("Input.dispatchKeyEvent", params).await?;
        ledger.press_key(key);
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn key_up(&self, key: InputKey, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        self.send(
            "Input.dispatchKeyEvent",
            Self::key_event_params(&key, "keyUp", Self::modifiers(&ledger))?,
        )
        .await?;
        ledger.release_key(&key);
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn insert_text(&self, text: &str, sequence: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            !text.is_empty() && text.chars().count() <= 2000,
            "insert text must contain 1 to 2000 characters"
        );
        anyhow::ensure!(
            !text
                .chars()
                .any(|character| character.is_control() && !matches!(character, '\n' | '\t')),
            "insert text contains unsupported control characters"
        );
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        self.send("Input.insertText", serde_json::json!({"text": text}))
            .await?;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn mouse_wheel(&self, delta_x: i32, delta_y: i32, sequence: u64) -> anyhow::Result<()> {
        anyhow::ensure!(delta_x != 0 || delta_y != 0, "wheel delta must be non-zero");
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        self.send(
            "Input.dispatchMouseEvent",
            serde_json::json!({
                "type": "mouseWheel",
                "x": ledger.pointer_x,
                "y": ledger.pointer_y,
                "deltaX": delta_x,
                "deltaY": delta_y,
                "buttons": Self::pressed_button_mask(&ledger)?,
                "modifiers": Self::modifiers(&ledger)
            }),
        )
        .await?;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn touch_start(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        anyhow::ensure!(!ledger.active_touch, "touch is already active");
        self.send(
            "Input.dispatchTouchEvent",
            serde_json::json!({
                "type": "touchStart",
                "touchPoints": [{"x": x, "y": y, "id": 1, "radiusX": 1, "radiusY": 1}]
            }),
        )
        .await?;
        ledger.active_touch = true;
        ledger.touch_x = x;
        ledger.touch_y = y;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn touch_move(&self, x: i32, y: i32, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        anyhow::ensure!(ledger.active_touch, "touch is not active");
        self.send(
            "Input.dispatchTouchEvent",
            serde_json::json!({
                "type": "touchMove",
                "touchPoints": [{"x": x, "y": y, "id": 1, "radiusX": 1, "radiusY": 1}]
            }),
        )
        .await?;
        ledger.touch_x = x;
        ledger.touch_y = y;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn touch_end(&self, sequence: u64) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        if !Self::validate_sequence(&ledger, sequence)? {
            return Ok(());
        }
        anyhow::ensure!(ledger.active_touch, "touch is not active");
        self.send(
            "Input.dispatchTouchEvent",
            serde_json::json!({"type": "touchEnd", "touchPoints": []}),
        )
        .await?;
        ledger.active_touch = false;
        ledger.last_sequence = sequence;
        self.mark_activity().await;
        Ok(())
    }

    async fn release_all(&self) -> anyhow::Result<()> {
        let mut ledger = self.ledger.lock().await;
        self.release_locked(&mut ledger).await
    }
}

/// 释放看门狗。
pub async fn run_release_watchdog<I: DesktopInput>(
    input: &I,
    ledger: &InputLedger,
    heartbeat_age: std::time::Duration,
) -> anyhow::Result<()> {
    if heartbeat_age > std::time::Duration::from_secs(5)
        && (!ledger.pressed_keys.is_empty()
            || !ledger.pressed_buttons.is_empty()
            || ledger.active_drag
            || ledger.active_touch)
    {
        tracing::warn!("Input watchdog triggered, releasing all inputs");
        input.release_all().await?;
    }
    Ok(())
}

static COUNT_CDP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub fn input_requests() -> u64 {
    COUNT_CDP.load(std::sync::atomic::Ordering::Relaxed)
}
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    #[test]
    fn should_track_pressed_keys() {
        let mut ledger = InputLedger::default();

        ledger.press_key(InputKey::Character("a".into()));
        ledger.press_key(InputKey::Shift);

        assert!(ledger.is_key_pressed(&InputKey::Character("a".into())));
        assert!(ledger.is_key_pressed(&InputKey::Shift));
        assert!(!ledger.is_key_pressed(&InputKey::Control));
    }

    #[test]
    fn should_release_all_keys() {
        let mut ledger = InputLedger::default();

        ledger.press_key(InputKey::Character("a".into()));
        ledger.press_key(InputKey::Shift);
        ledger.press_button(1);

        ledger.release_all();

        assert!(ledger.pressed_keys.is_empty());
        assert!(ledger.pressed_buttons.is_empty());
    }

    #[test]
    fn should_detect_active_drag() {
        let mut ledger = InputLedger::default();

        ledger.press_button(1);
        ledger.start_drag();

        assert!(ledger.active_drag);

        ledger.release_button(1);
        ledger.end_drag();

        assert!(!ledger.active_drag);
    }

    #[test]
    fn maps_internal_mouse_buttons_to_cdp_bitmask() {
        assert_eq!(CdpDesktopInput::button_mask(0).unwrap(), 1);
        assert_eq!(CdpDesktopInput::button_mask(1).unwrap(), 4);
        assert_eq!(CdpDesktopInput::button_mask(2).unwrap(), 2);
        assert!(CdpDesktopInput::button_mask(3).is_err());
    }

    #[test]
    fn enter_key_preserves_dom_keycode_on_down_up_and_release() {
        for event_type in ["keyDown", "keyUp"] {
            let params =
                CdpDesktopInput::key_event_params(&InputKey::Enter, event_type, 0).unwrap();
            assert_eq!(params["key"], "Enter");
            assert_eq!(params["code"], "Enter");
            assert_eq!(params["windowsVirtualKeyCode"], 13);
            assert!(params.get("nativeVirtualKeyCode").is_none());
        }
    }

    #[tokio::test]
    async fn dispatches_real_cdp_input_and_releases_pressed_keys() {
        let websocket_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_address = websocket_listener.local_addr().unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let websocket_task = tokio::spawn(async move {
            let (stream, _) = websocket_listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            for id in 1..=7 {
                let Message::Text(request) = socket.next().await.unwrap().unwrap() else {
                    panic!("expected CDP text command");
                };
                let request: serde_json::Value = serde_json::from_str(&request).unwrap();
                sender.send(request).await.unwrap();
                socket
                    .send(Message::Text(
                        serde_json::json!({"id": id, "result": {}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_address = http_listener.local_addr().unwrap();
        let http_task = tokio::spawn(async move {
            let (mut stream, _) = http_listener.accept().await.unwrap();
            let mut request = vec![0_u8; 4096];
            let count = stream.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..count]).starts_with("GET /json/list "));
            let body = serde_json::json!([{
                "type": "page",
                "webSocketDebuggerUrl": format!("ws://{websocket_address}/devtools/page/1")
            }])
            .to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });

        let input = CdpDesktopInput::connect(&format!("http://{http_address}"))
            .await
            .unwrap();
        input
            .key_down(InputKey::Shift, 1)
            .await
            .expect("key down should be delivered");
        input
            .key_down(InputKey::Shift, 1)
            .await
            .expect("duplicate sequence should be idempotent");
        assert!(input
            .ledger_snapshot()
            .await
            .pressed_keys
            .contains(&InputKey::Shift));
        assert!(input.release_if_idle(Duration::ZERO).await.unwrap());
        assert!(!input.release_if_idle(Duration::ZERO).await.unwrap());
        assert!(!input.ledger_snapshot().await.has_any_input());
        input
            .insert_text("public note", 2)
            .await
            .expect("text should be delivered through Input.insertText");
        input.mouse_wheel(0, 240, 3).await.unwrap();
        input.touch_start(10, 20, 4).await.unwrap();
        input.touch_move(30, 40, 5).await.unwrap();
        input.touch_end(6).await.unwrap();

        let key_down = receiver.recv().await.unwrap();
        let key_up = receiver.recv().await.unwrap();
        let insert_text = receiver.recv().await.unwrap();
        let wheel = receiver.recv().await.unwrap();
        let touch_start = receiver.recv().await.unwrap();
        let touch_move = receiver.recv().await.unwrap();
        let touch_end = receiver.recv().await.unwrap();
        assert_eq!(key_down["method"], "Input.dispatchKeyEvent");
        assert_eq!(key_down["params"]["type"], "keyDown");
        assert!(key_down["params"].get("text").is_none());
        assert_eq!(key_up["params"]["type"], "keyUp");
        assert_eq!(insert_text["method"], "Input.insertText");
        assert_eq!(insert_text["params"]["text"], "public note");
        assert_eq!(wheel["params"]["type"], "mouseWheel");
        assert_eq!(wheel["params"]["deltaY"], 240);
        assert_eq!(touch_start["params"]["type"], "touchStart");
        assert_eq!(touch_move["params"]["touchPoints"][0]["x"], 30);
        assert_eq!(touch_end["params"]["type"], "touchEnd");
        assert!(!input.ledger_snapshot().await.active_touch);
        assert!(receiver.try_recv().is_err());

        websocket_task.await.unwrap();
        http_task.await.unwrap();
    }

    #[tokio::test]
    async fn dispatches_atomic_double_right_click_count_without_leaking_button_state() {
        let websocket_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_address = websocket_listener.local_addr().unwrap();
        let (sender, mut receiver) = mpsc::channel(4);
        let websocket_task = tokio::spawn(async move {
            let (stream, _) = websocket_listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            for id in 1..=4 {
                let Message::Text(request) = socket.next().await.unwrap().unwrap() else {
                    panic!("expected CDP text command");
                };
                sender
                    .send(serde_json::from_str::<serde_json::Value>(&request).unwrap())
                    .await
                    .unwrap();
                socket
                    .send(Message::Text(
                        serde_json::json!({"id": id, "result": {}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_address = http_listener.local_addr().unwrap();
        let http_task = tokio::spawn(async move {
            let (mut stream, _) = http_listener.accept().await.unwrap();
            let mut request = vec![0_u8; 4096];
            let count = stream.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..count]).starts_with("GET /json/list "));
            let body = serde_json::json!([{
                "type": "page",
                "webSocketDebuggerUrl": format!("ws://{websocket_address}/devtools/page/1")
            }])
            .to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });

        let input = CdpDesktopInput::connect(&format!("http://{http_address}"))
            .await
            .unwrap();
        input.mouse_click(0, 2, 1).await.unwrap();
        input.mouse_click(2, 1, 2).await.unwrap();

        let requests = [
            receiver.recv().await.unwrap(),
            receiver.recv().await.unwrap(),
            receiver.recv().await.unwrap(),
            receiver.recv().await.unwrap(),
        ];
        assert_eq!(requests[0]["params"]["button"], "left");
        assert_eq!(requests[0]["params"]["clickCount"], 2);
        assert_eq!(requests[1]["params"]["type"], "mouseReleased");
        assert_eq!(requests[2]["params"]["button"], "right");
        assert_eq!(requests[2]["params"]["clickCount"], 1);
        assert_eq!(requests[3]["params"]["buttons"], 0);
        assert!(!input.ledger_snapshot().await.has_any_input());

        websocket_task.await.unwrap();
        http_task.await.unwrap();
    }

    #[tokio::test]
    async fn rebinds_input_to_the_authoritative_active_page_and_releases_old_page_state() {
        let old_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let old_address = old_listener.local_addr().unwrap();
        let (old_sender, mut old_receiver) = mpsc::channel(2);
        let old_task = tokio::spawn(async move {
            let (stream, _) = old_listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            for id in 1..=2 {
                let Message::Text(request) = socket.next().await.unwrap().unwrap() else {
                    panic!("expected old-page CDP command");
                };
                let request: serde_json::Value = serde_json::from_str(&request).unwrap();
                old_sender.send(request.clone()).await.unwrap();
                socket
                    .send(Message::Text(
                        serde_json::json!({"id": id, "result": {}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });
        let new_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new_address = new_listener.local_addr().unwrap();
        let (new_sender, mut new_receiver) = mpsc::channel(1);
        let new_task = tokio::spawn(async move {
            let (stream, _) = new_listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let Message::Text(request) = socket.next().await.unwrap().unwrap() else {
                panic!("expected new-page CDP command");
            };
            let request: serde_json::Value = serde_json::from_str(&request).unwrap();
            new_sender.send(request.clone()).await.unwrap();
            socket
                .send(Message::Text(
                    serde_json::json!({"id": request["id"], "result": {}}).to_string(),
                ))
                .await
                .unwrap();
        });

        let input = CdpDesktopInput {
            websocket_url: Arc::new(RwLock::new(format!("ws://{old_address}/devtools/page/old"))),
            connection: Arc::new(Mutex::new(None)),
            ledger: Arc::new(Mutex::new(InputLedger::default())),
            last_activity: Arc::new(Mutex::new(Instant::now())),
        };
        input.key_down(InputKey::Shift, 1).await.unwrap();
        input
            .rebind(&format!("ws://{new_address}/devtools/page/new"))
            .await
            .unwrap();
        input.insert_text("next tab", 2).await.unwrap();
        assert!(input
            .rebind("ws://example.com/devtools/page/remote")
            .await
            .is_err());

        assert_eq!(
            old_receiver.recv().await.unwrap()["params"]["type"],
            "keyDown"
        );
        assert_eq!(
            old_receiver.recv().await.unwrap()["params"]["type"],
            "keyUp"
        );
        assert_eq!(
            new_receiver.recv().await.unwrap()["params"]["text"],
            "next tab"
        );
        assert!(!input.ledger_snapshot().await.has_any_input());
        old_task.await.unwrap();
        new_task.await.unwrap();
    }

    #[tokio::test]
    async fn reuses_persistent_cdp_websocket_across_actions_and_keeps_hold_alive() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connections_counter = connections.clone();
        let (sender, mut receiver) = mpsc::channel(8);
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            connections_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            for _ in 0..4 {
                let Message::Text(request) = socket.next().await.unwrap().unwrap() else {
                    panic!("expected CDP text command");
                };
                let request: serde_json::Value = serde_json::from_str(&request).unwrap();
                sender.send(request.clone()).await.unwrap();
                socket
                    .send(Message::Text(
                        serde_json::json!({"id": request["id"], "result": {}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        });

        let input = CdpDesktopInput {
            websocket_url: Arc::new(RwLock::new(format!("ws://{address}/devtools/page/1"))),
            connection: Arc::new(Mutex::new(None)),
            ledger: Arc::new(Mutex::new(InputLedger::default())),
            last_activity: Arc::new(Mutex::new(Instant::now())),
        };
        input.mouse_move(12, 34, 1).await.unwrap();
        input.mouse_down(0, 2).await.unwrap();
        input.keep_alive().await;
        assert!(!input.release_if_idle(Duration::from_secs(1)).await.unwrap());
        input.mouse_move(40, 50, 3).await.unwrap();
        input.mouse_up(0, 4).await.unwrap();

        let ids: Vec<i64> = (0..4)
            .map(|_| receiver.try_recv().unwrap()["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4]);
        assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!input.ledger_snapshot().await.has_any_input());
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn lost_ack_does_not_replay_insert_text() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(r#"{"id":1,"result":{}}"#.into()))
                .await
                .unwrap();
            let command = ws.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(command.contains("Input.insertText"));
            ws.close(None).await.unwrap();
            assert!(timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err());
        });
        let input = CdpDesktopInput {
            websocket_url: Arc::new(RwLock::new(format!("ws://{address}/devtools/page/1"))),
            connection: Arc::new(Mutex::new(None)),
            ledger: Arc::new(Mutex::new(InputLedger::default())),
            last_activity: Arc::new(Mutex::new(Instant::now())),
        };
        input.mouse_move(0, 0, 1).await.unwrap();
        assert_eq!(
            input.insert_text("test", 2).await.unwrap_err().to_string(),
            "INPUT_ACK_UNKNOWN"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rejects_old_input_sequence() {
        let ledger = InputLedger {
            last_sequence: 10,
            ..InputLedger::default()
        };
        assert!(!CdpDesktopInput::validate_sequence(&ledger, 10).unwrap());
        assert!(CdpDesktopInput::validate_sequence(&ledger, 9).is_err());
        assert!(CdpDesktopInput::validate_sequence(&ledger, 11).unwrap());
    }

    #[tokio::test]
    async fn validates_loopback_urls_and_extended_key_params() {
        assert!(CdpDesktopInput::connect("http://127.0.0.1:9222@evil.com")
            .await
            .is_err());
        assert!(
            CdpDesktopInput::require_loopback_websocket("ws://[::1]:9222/devtools/page/1").is_ok()
        );

        let ctrl_a =
            CdpDesktopInput::key_event_params(&InputKey::Character("a".into()), "keyDown", 2)
                .unwrap();
        assert!(ctrl_a.get("text").is_none());

        let home = CdpDesktopInput::key_event_params(&InputKey::Home, "keyDown", 0).unwrap();
        assert_eq!(home["code"], "Home");
        assert_eq!(home["windowsVirtualKeyCode"], 36);

        let f5 = CdpDesktopInput::key_event_params(&InputKey::F5, "keyDown", 0).unwrap();
        assert_eq!(f5["code"], "F5");
        assert_eq!(f5["windowsVirtualKeyCode"], 116);

        let shift = CdpDesktopInput::key_event_params(&InputKey::Shift, "keyDown", 0).unwrap();
        assert_eq!(shift["code"], "ShiftLeft");
        assert_eq!(shift["windowsVirtualKeyCode"], 16);
        assert!(shift.get("nativeVirtualKeyCode").is_none());

        let space =
            CdpDesktopInput::key_event_params(&InputKey::Character(" ".into()), "keyDown", 0)
                .unwrap();
        assert_eq!(space["code"], "Space");
        assert_eq!(space["windowsVirtualKeyCode"], 32);
        assert_eq!(space["text"], " ");
    }
}

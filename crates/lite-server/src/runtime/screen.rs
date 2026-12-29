//! One input lane per live browser. A viewer only owns it between takeover and release.
use super::*;
use crate::rest::{authorize, map_runtime_error};
use axum::extract::{ws::WebSocket, Query};
use axum::{
    extract::{
        ws::{Message, WebSocketUpgrade},
        Path, State,
    },
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{SinkExt, StreamExt};
use std::sync::OnceLock;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as Wire;

type Permit = tokio::sync::OwnedMutexGuard<()>;

// Keep the handoff notification inside the input lock, including cancellation.
struct HumanPermit {
    _lock: Permit,
    human: watch::Sender<bool>,
}
impl Drop for HumanPermit {
    fn drop(&mut self) {
        self.human.send_replace(false);
    }
}

impl LiteRuntime {
    pub(super) async fn handoff_watch(&self, id: &str) -> Result<watch::Receiver<bool>> {
        Ok(self
            .live
            .lock()
            .await
            .get(id)
            .context("SESSION_NOT_RUNNING")?
            .human
            .subscribe())
    }

    pub(crate) async fn agent_permit(&self, id: &str) -> Result<Permit> {
        self.live
            .lock()
            .await
            .get(id)
            .context("SESSION_NOT_RUNNING")?
            .control
            .clone()
            .try_lock_owned()
            .map_err(|_| anyhow::anyhow!("CONTROL_BUSY"))
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Tabs,
    OpenTab {
        url: Option<String>,
    },
    SwitchTab {
        tab_id: String,
    },
    CloseTab {
        tab_id: String,
    },
    Navigate {
        url: String,
    },
    History {
        delta: i32,
    },
    Takeover,
    Release,
    Move {
        x: i32,
        y: i32,
    },
    Down {
        button: u8,
        #[serde(default)]
        x: Option<i32>,
        #[serde(default)]
        y: Option<i32>,
    },
    Up {
        button: u8,
        #[serde(default)]
        x: Option<i32>,
        #[serde(default)]
        y: Option<i32>,
    },
    Click {
        x: Option<i32>,
        y: Option<i32>,
        #[serde(default)]
        button: Option<u8>,
        #[serde(default)]
        click_count: Option<u8>,
    },
    KeyDown {
        key: String,
    },
    KeyUp {
        key: String,
    },
    Text {
        text: String,
    },
    Wheel {
        dx: i32,
        dy: i32,
    },
    Resize {
        width: u32,
        height: u32,
    },
    Stream {
        #[serde(default)]
        fps: Option<u32>,
        #[serde(default)]
        quality: Option<u8>,
    },
}

impl LiteRuntime {
    async fn tab_action(
        &self,
        caller: &AgentTokenRecord,
        id: &str,
        cmd: Command,
        snap: &state_collector::TabSnapshot,
    ) -> Result<()> {
        let count = snap.tabs.len();
        let rec = self.require_owned_session(caller, id)?;
        let validate = |url: &str| {
            validate_navigation_url_with_policy(
                url,
                self.config.allow_private_network,
                &self.effective_private_hosts(&rec),
            )
        };
        match cmd {
            Command::OpenTab { url } => {
                ensure!(count < self.limits.tab_budget as usize, "TAB_QUOTA");
                let dest = url
                    .as_deref()
                    .map(validate)
                    .transpose()?
                    .unwrap_or_else(|| "about:blank".into());
                self.collector.open_tab(id, &dest).await?;
            }
            Command::SwitchTab { tab_id } => self.collector.activate_tab(id, &tab_id).await?,
            Command::CloseTab { tab_id } => {
                ensure!(count > 1, "LAST_TAB");
                self.collector.close_tab(id, &tab_id).await?;
            }
            Command::Navigate { url } => self.collector.navigate(id, &validate(&url)?).await?,
            Command::History { delta } => {
                self.collector
                    .history_step(id, &snap.active_tab_id, delta)
                    .await?
            }
            _ => unreachable!(),
        }
        self.store.touch_session_activity(id, None)?;
        Ok(())
    }
}

struct WriteCmd {
    msg: Message,
    interactive: bool,
    swap: Option<watch::Receiver<Latest>>,
    fps: Option<Option<u32>>,
}
impl WriteCmd {
    fn reply(msg: Message, interactive: bool) -> Self {
        Self {
            msg,
            interactive,
            swap: None,
            fps: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct StreamConfig {
    fps: u32,
    quality: u8,
    max_width: Option<u32>,
    max_height: Option<u32>,
}
impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            fps: 60,
            quality: 70,
            max_width: None,
            max_height: None,
        }
    }
}
impl StreamConfig {
    fn start_params(self, nth: u32) -> Value {
        let mut p = json!({"format":"jpeg","quality":self.quality,"everyNthFrame":nth});
        if let Some(w) = self.max_width {
            p["maxWidth"] = json!(w);
        }
        if let Some(h) = self.max_height {
            p["maxHeight"] = json!(h);
        }
        p
    }
}

async fn dispatch(
    cmd: Command,
    permit: &mut Option<HumanPermit>,
    human: &watch::Sender<bool>,
    control: &Arc<Mutex<()>>,
    input: &CdpDesktopInput,
    url: &str,
) -> Result<()> {
    if matches!(cmd, Command::Takeover) {
        ensure!(permit.is_none(), "CONTROL_BUSY");
        let p = timeout(Duration::from_secs(2), control.clone().lock_owned())
            .await
            .context("CONTROL_BUSY")?;
        input.rebind(url).await?;
        input.release_all().await?;
        human.send_replace(true);
        *permit = Some(HumanPermit {
            _lock: p,
            human: human.clone(),
        });
        return Ok(());
    }
    ensure!(permit.is_some(), "TAKEOVER_REQUIRED");
    let ledger = input.ledger_snapshot().await;
    let seq = ledger.last_sequence + 1;
    match cmd {
        Command::Takeover
        | Command::Tabs
        | Command::OpenTab { .. }
        | Command::SwitchTab { .. }
        | Command::CloseTab { .. }
        | Command::History { .. }
        | Command::Navigate { .. }
        | Command::Resize { .. }
        | Command::Stream { .. } => unreachable!(),
        Command::Release => {
            input.release_all().await?;
            *permit = None;
        }
        Command::Move { x, y } => {
            ensure!(
                (0..16384).contains(&x) && (0..16384).contains(&y),
                "INVALID_POINT"
            );
            input.mouse_move(x, y, seq).await?
        }
        Command::Down { button, x, y } => {
            ensure!(
                !ledger.pressed_buttons.contains(&button),
                "BUTTON_ALREADY_DOWN"
            );
            let moved = match (x, y) {
                (Some(x), Some(y))
                    if (x, y) == (ledger.pointer_x, ledger.pointer_y)
                        && ledger.last_sequence > 0 =>
                {
                    0
                }
                (Some(x), Some(y)) if (0..16384).contains(&x) && (0..16384).contains(&y) => {
                    input.mouse_move(x, y, seq).await?;
                    1
                }
                (None, None) => 0,
                _ => bail!("INVALID_POINT"),
            };
            input.mouse_down(button, seq + moved).await?
        }
        Command::Up { button, x, y } => {
            ensure!(ledger.pressed_buttons.contains(&button), "BUTTON_NOT_DOWN");
            let moved = match (x, y) {
                (Some(x), Some(y))
                    if (x, y) == (ledger.pointer_x, ledger.pointer_y)
                        && ledger.last_sequence > 0 =>
                {
                    0
                }
                (Some(x), Some(y)) if (0..16384).contains(&x) && (0..16384).contains(&y) => {
                    input.mouse_move(x, y, seq).await?;
                    1
                }
                (None, None) => 0,
                _ => bail!("INVALID_POINT"),
            };
            input.mouse_up(button, seq + moved).await?
        }
        Command::Click {
            x,
            y,
            button,
            click_count,
        } => {
            ensure!(ledger.pressed_buttons.is_empty(), "DRAG_IN_PROGRESS");
            let btn = button.unwrap_or(0);
            let count = click_count.unwrap_or(1);
            ensure!(btn <= 2 && matches!(count, 1 | 2), "INVALID_CLICK");
            let moved = match (x, y) {
                (Some(x), Some(y)) if (x, y) == (ledger.pointer_x, ledger.pointer_y) => 0,
                (Some(x), Some(y)) if (0..16384).contains(&x) && (0..16384).contains(&y) => {
                    input.mouse_move(x, y, seq).await?;
                    1
                }
                (None, None) => 0,
                _ => bail!("INVALID_POINT"),
            };
            input.mouse_click(btn, count, seq + moved).await?;
        }
        Command::KeyDown { key } => input.key_down(actions::parse_input_key(&key)?, seq).await?,
        Command::KeyUp { key } => input.key_up(actions::parse_input_key(&key)?, seq).await?,
        Command::Text { text } => input.insert_text(&text, seq).await?,
        Command::Wheel { dx, dy } => {
            input
                .mouse_wheel(dx.clamp(-2000, 2000), dy.clamp(-2000, 2000), seq)
                .await?
        }
    }
    Ok(())
}

#[derive(Clone, Deserialize)]
pub(crate) struct Options {
    pub fps: Option<u32>,
    #[serde(default = "default_format")]
    pub format: String,
    pub quality: Option<u8>,
    pub max_width: Option<u32>,
    pub max_height: Option<u32>,
}
fn default_format() -> String {
    "json".into()
}
impl Options {
    pub fn valid(&self) -> bool {
        self.fps.is_none_or(|fps| (1..=60).contains(&fps))
            && matches!(self.format.as_str(), "jpeg" | "json")
            && self.quality.is_none_or(|q| (20..=95).contains(&q))
            && self.max_width.is_none_or(|w| (320..=3840).contains(&w))
            && self.max_height.is_none_or(|h| (240..=2160).contains(&h))
    }
    fn stream_config(&self) -> StreamConfig {
        StreamConfig {
            fps: self.fps.unwrap_or(60),
            quality: self.quality.unwrap_or(70),
            max_width: self.max_width,
            max_height: self.max_height,
        }
    }
}

// The producer never waits for viewers. Late subscribers can see the latest
// static frame, and each encoding is materialized at most once per frame.
struct Frame {
    number: u64,
    data: String,
    metadata: Value,
    text: OnceLock<String>,
    bytes: OnceLock<Option<Vec<u8>>>,
}
impl Frame {
    fn message(&self, binary: bool) -> Result<Message> {
        if binary {
            let data = self.bytes.get_or_init(|| STANDARD.decode(&self.data).ok());
            Ok(Message::Binary(data.clone().context("BAD_JPEG")?))
        } else {
            let text = self
                .text
                .get_or_init(|| json!({"jpeg":self.data,"metadata":self.metadata}).to_string());
            Ok(Message::Text(text.clone()))
        }
    }
}
type Latest = Option<Arc<Frame>>;
// Changes and disconnects update the source under one short synchronous lock.
// A slow background tab must never lower the quality or FPS of another viewer.
#[derive(Clone)]
struct Audience {
    cfg: watch::Sender<StreamConfig>,
    viewers: Arc<std::sync::Mutex<HashMap<Uuid, StreamConfig>>>,
}
struct Subscription {
    audience: Audience,
    id: Uuid,
}
impl Audience {
    fn join(&self, options: &Options) -> Subscription {
        let sub = Subscription {
            audience: self.clone(),
            id: Uuid::new_v4(),
        };
        sub.update(Some(options));
        sub
    }
}
impl Subscription {
    fn update(&self, options: Option<&Options>) {
        let mut members = self.audience.viewers.lock().unwrap();
        if let Some(opts) = options {
            members.insert(self.id, opts.stream_config());
        } else {
            members.remove(&self.id);
        }
        if members.is_empty() {
            return;
        }
        let fps = members.values().map(|o| o.fps).max().unwrap();
        let quality = members.values().map(|o| o.quality).max().unwrap();
        self.audience.cfg.send_if_modified(|c| {
            let changed = c.fps != fps || c.quality != quality;
            c.fps = fps;
            c.quality = quality;
            changed
        });
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.update(None)
    }
}

pub(super) struct Feed {
    url: String,
    sender: std::sync::Weak<watch::Sender<Latest>>,
    audience: Audience,
}
fn subscribe(
    live: &mut LiveSessionState,
    url: &str,
    options: &Options,
) -> Option<(watch::Receiver<Latest>, Subscription)> {
    // A scaled viewer must never change the coordinate space of another viewer.
    live.screens.retain(|f| f.sender.strong_count() > 0);
    if let Some(feed) = live.screens.iter().find(|f| {
        let cfg = f.audience.cfg.borrow();
        f.url == url && cfg.max_width == options.max_width && cfg.max_height == options.max_height
    }) {
        if let Some(tx) = feed.sender.upgrade().filter(|tx| tx.receiver_count() > 0) {
            let mut rx = tx.subscribe();
            if rx.borrow().is_some() {
                rx.mark_changed();
            }
            return Some((rx, feed.audience.join(options)));
        }
    }
    // Reserve the native feed for interactive clients even if all scaled
    // slots are occupied. Never silently substitute another coordinate space.
    if (options.max_width.is_some() || options.max_height.is_some())
        && live
            .screens
            .iter()
            .filter(|f| {
                let cfg = f.audience.cfg.borrow();
                f.url == url
                    && (cfg.max_width.is_some() || cfg.max_height.is_some())
                    && f.sender.upgrade().is_some_and(|tx| tx.receiver_count() > 0)
            })
            .count()
            >= 2
    {
        return None;
    }
    let init_cfg = options.stream_config();
    let (cfg_tx, cfg_rx) = watch::channel(init_cfg);
    let (tx, rx) = watch::channel(None);
    let tx = Arc::new(tx);
    let audience = Audience {
        cfg: cfg_tx,
        viewers: Arc::default(),
    };
    let sub = audience.join(options);
    live.screens.push(Feed {
        url: url.into(),
        sender: Arc::downgrade(&tx),
        audience,
    });
    let url = url.to_owned();
    let metrics = live.metrics.clone();
    tokio::spawn(async move {
        if let Err(err) = capture(&url, tx, cfg_rx, metrics).await {
            tracing::debug!(error = %err, "screencast capture ended");
        }
    });
    Some((rx, sub))
}

#[derive(Deserialize)]
struct ScreencastMsg {
    method: Option<String>,
    error: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    params: ScreencastParams,
}

#[derive(Default, Deserialize)]
struct ScreencastParams {
    data: Option<String>,
    #[serde(default)]
    metadata: Value,
    #[serde(rename = "sessionId")]
    session_id: Option<i64>,
}

async fn capture(
    url: &str,
    tx: Arc<watch::Sender<Latest>>,
    mut cfg_rx: watch::Receiver<StreamConfig>,
    metrics: Arc<LiteMetrics>,
) -> Result<()> {
    let (mut cdp, _) = timeout(
        Duration::from_secs(3),
        tokio_tungstenite::connect_async_with_config(url, None, true),
    )
    .await??;
    let mut id = 1u64;
    // Start unthinned so even a static document immediately has a first frame.
    // Only thin sustained animation. After a quiet gap, re-arm at 1 to flush
    // the final damage and catch the next isolated change.
    let mut cfg = *cfg_rx.borrow_and_update();
    let mut nth = 1u32;
    let mut burst = 0;
    let mut number = 0;
    let mut previous = tokio::time::Instant::now();
    let mut restart = true;
    loop {
        if restart {
            if id > 1 {
                cdp.send(Wire::Text(
                    json!({"id":id,"method":"Page.stopScreencast"}).to_string(),
                ))
                .await?;
                id += 1;
            }
            cdp.send(Wire::Text(
                json!({"id":id,"method":"Page.startScreencast","params":cfg.start_params(nth)})
                    .to_string(),
            ))
            .await?;
            id += 1;
            previous = tokio::time::Instant::now();
            burst = 0;
            restart = false;
        }
        let msg = tokio::select! {
            _=tx.closed()=>break,
            changed=cfg_rx.changed()=>{
                if changed.is_err(){break}
                cfg = *cfg_rx.borrow_and_update();
                nth=1;
                restart=true;
                continue;
            }
            _=tokio::time::sleep_until(previous+Duration::from_millis(100+40*nth as u64)),if nth>1=>{
                nth=1;
                restart=true;
                continue;
            }
            msg=cdp.next()=>msg,
        };
        let s = match msg {
            Some(Ok(Wire::Text(s))) => s,
            Some(Ok(Wire::Ping(_) | Wire::Pong(_))) => continue,
            _ => break,
        };
        let v: ScreencastMsg = serde_json::from_str(&s)?;
        ensure!(v.error.is_none(), "SCREEN_FAILED");
        if v.method.as_deref() != Some("Page.screencastFrame") {
            continue;
        }
        let (Some(data), Some(session_id)) = (v.params.data, v.params.session_id) else {
            break;
        };
        id += 1;
        // Ack before broadcasting so Chrome begins preparing the next frame immediately.
        timeout(
            Duration::from_secs(1),
            cdp.send(Wire::Text(format!(
                r#"{{"id":{id},"method":"Page.screencastFrameAck","params":{{"sessionId":{session_id}}}}}"#
            ))),
        )
        .await??;
        let now = tokio::time::Instant::now();
        if nth == 1 && cfg.fps <= 15 {
            if now - previous < Duration::from_millis(29) {
                burst += 1;
            } else {
                burst = 0;
            }
            if burst >= 6 {
                nth = (40 / cfg.fps).clamp(2, 8);
                restart = true;
            }
        }
        previous = now;
        number += 1;
        metrics
            .frames_captured
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let frame = Frame {
            number,
            data,
            metadata: v.params.metadata,
            text: OnceLock::new(),
            bytes: OnceLock::new(),
        };
        if tx.send(Some(Arc::new(frame))).is_err() {
            break;
        }
    }
    let _ = timeout(
        Duration::from_millis(500),
        cdp.send(Wire::Text(
            json!({"id":id+1,"method":"Page.stopScreencast"}).to_string(),
        )),
    )
    .await;
    Ok(())
}

async fn write_view(
    mut sink: futures_util::stream::SplitSink<WebSocket, Message>,
    mut frames: watch::Receiver<Latest>,
    mut replies: mpsc::Receiver<WriteCmd>,
    mut options: Options,
    metrics: Arc<LiteMetrics>,
) -> Result<()> {
    let mut previous = None;
    let mut boost_until = tokio::time::Instant::now();
    let mut next = tokio::time::Instant::now();
    let mut pending = false;
    let mut ended = false;
    let mut deadline = next;
    loop {
        let mut sent = None;
        let out = tokio::select! {
            biased;
            cmd=replies.recv()=>{
                let cmd=cmd.context("DISCONNECTED")?;
                if let Some(rx)=cmd.swap {
                    frames=rx;previous=None;
                    pending=false;
                    ended=false;
                    next=tokio::time::Instant::now();
                }
                if let Some(new_fps)=cmd.fps {
                    options.fps=new_fps;
                    next=tokio::time::Instant::now();
                }
                if options.fps.is_none() && cmd.interactive {
                    let now=tokio::time::Instant::now();
                    if now>=boost_until {next=now;}
                    boost_until=now+Duration::from_millis(1500);
                }
                cmd.msg
            },
            _=tokio::time::sleep_until(next),if pending=>{
                pending=false;
                let now=tokio::time::Instant::now();
                let fps=options.fps.unwrap_or(if now<boost_until {60}else{20});
                // Anchor to the previous deadline so timer rounding does not
                // accumulate. Skip missed slots instead of bursting after stalls.
                let period=Duration::from_secs_f64(1./fps as f64);
                next=if now-next>Duration::from_millis(2){now+period}else{next+period};
                let frame=frames.borrow_and_update().clone().context("FRAME_MISSING")?;
                let out=frame.message(options.format=="jpeg")?;
                sent=Some((frame.number,match &out{ Message::Binary(b)=>b.len(),Message::Text(t)=>t.len(),_=>0}));
                out
            }
            _=tokio::time::sleep_until(deadline),if ended=>bail!("CAPTURE_ENDED"),
            changed=frames.changed(),if !pending && !ended=>{
                if changed.is_err(){ended=true;deadline=tokio::time::Instant::now()+Duration::from_secs(7);continue;}
                pending=true;
                continue;
            }
        };
        // A blocked write already consumes the frame budget. The watch
        // channel retains only the newest frame while the transport drains.
        timeout(Duration::from_millis(500), sink.send(out)).await??;
        if let Some((number, len)) = sent {
            use std::sync::atomic::Ordering::Relaxed;
            if let Some(n) = previous.replace(number) {
                metrics
                    .frames_skipped
                    .fetch_add(number.saturating_sub(n + 1), Relaxed);
            }
            metrics.frames_sent.fetch_add(1, Relaxed);
            metrics.frame_bytes.fetch_add(len as u64, Relaxed);
        }
    }
}

pub(crate) async fn upgrade(
    State(rt): State<Arc<LiteRuntime>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(options): Query<Options>,
    ws: WebSocketUpgrade,
) -> Response {
    let caller = match authorize(&rt, &headers, "admin") {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    if !options.valid() {
        return axum::http::StatusCode::BAD_REQUEST.into_response();
    }
    let mut url = match rt.active_page_ws_for_agent(&caller, &id).await {
        Ok(v) => v,
        Err(e) => return map_runtime_error(e).into_response(),
    };
    let active = rt.begin_active_op(&id);
    let (control, human, input, frames, mut feed_cfg, changes) =
        match rt.live.lock().await.get_mut(&id) {
            Some(s) => {
                let Some((frames, feed_cfg)) = subscribe(s, &url, &options) else {
                    return axum::http::StatusCode::TOO_MANY_REQUESTS.into_response();
                };
                (
                    s.control.clone(),
                    s.human.clone(),
                    s.input.clone(),
                    frames,
                    feed_cfg,
                    s.tabs_changed.clone(),
                )
            }
            None => return axum::http::StatusCode::CONFLICT.into_response(),
        };
    let serve = move |client: WebSocket| async move {
        drop(active);
        let mut human_activity = None;
        let (sink, mut source) = client.split();
        let (tx, replies) = mpsc::channel(64);
        // Finish in-flight input before releasing ownership, even if the
        // outgoing socket stalls while a key-down acknowledgement is pending.
        let writer = tokio::spawn(write_view(
            sink,
            frames,
            replies,
            options.clone(),
            rt.metrics.clone(),
        ));
        let mut options = options;
        let mut permit = None;
        let read = async {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_secs(5),
                Duration::from_secs(5),
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut seen = Instant::now();
            let mut last = None;
            let mut updates = changes.subscribe();
            let mut ownership = human.subscribe();
            let mut watching = false;
            let mut current_tab_id: Option<String> = None;
            let mut previous = Value::Null;
            loop {
                let msg = tokio::select! {
                    _=tick.tick()=>{
                        ensure!(seen.elapsed()<Duration::from_secs(20)&&authorize(&rt,&headers,"admin").is_ok(),"EXPIRED");
                        tx.try_send(WriteCmd::reply(Message::Ping(vec![]), false))?;
                        if !watching {
                            ensure!(rt.collector.active_page_websocket(&id).await?==url,"PAGE_CHANGED");
                            continue;
                        }
                        None
                    }
                    _=updates.changed(),if watching=>None,
                    _=ownership.changed(),if watching=>None,
                    _=tx.closed()=>break,
                    msg=source.next()=>Some(msg),
                };
                let automatic = msg.is_none();
                if !automatic {
                    seen = Instant::now();
                }
                let text = match msg
                    .unwrap_or_else(|| Some(Ok(Message::Text(r#"{"op":"tabs"}"#.into()))))
                {
                    Some(Ok(Message::Text(s))) => s,
                    Some(Ok(Message::Pong(_) | Message::Ping(_))) => continue,
                    _ => break,
                };
                let mut value: Value = serde_json::from_str(&text)?;
                let seq = value
                    .as_object_mut()
                    .context("BAD_COMMAND")?
                    .remove("seq")
                    .map(serde_json::from_value::<u64>)
                    .transpose()?;
                let expected = value
                    .as_object_mut()
                    .context("BAD_COMMAND")?
                    .remove("expected_tab")
                    .map(serde_json::from_value::<String>)
                    .transpose()?;
                let cmd: Command = serde_json::from_value(value)?;
                let change = matches!(cmd, Command::Takeover | Command::Release);
                let duplicate = seq.zip(last).is_some_and(|(a, b)| a <= b);
                let mut ok = false;
                let mut unknown = false;
                if !duplicate {
                    if seq.is_some() {
                        last = seq;
                    }
                    let tabs = matches!(cmd, Command::Tabs);
                    let edit = matches!(
                        cmd,
                        Command::OpenTab { .. }
                            | Command::SwitchTab { .. }
                            | Command::CloseTab { .. }
                            | Command::History { .. }
                            | Command::Navigate { .. }
                    );
                    if tabs || edit {
                        watching = true;
                        let mut snap = rt.collector.tab_snapshot(&id).await?;
                        let mut error = None;
                        if edit {
                            if permit.is_none() {
                                error = Some("TAKEOVER_REQUIRED");
                            } else if expected.as_ref() != Some(&snap.active_tab_id)
                                || snap.active_websocket_url != url
                            {
                                error = Some("STALE_TAB");
                            } else {
                                input.release_all().await?;
                                let result = timeout(
                                    Duration::from_secs(12),
                                    rt.tab_action(&caller, &id, cmd, &snap),
                                )
                                .await;
                                error = match result {
                                    Ok(Ok(())) => None,
                                    Ok(Err(e)) => Some(match e.to_string().as_str() {
                                        "TAB_QUOTA" => "TAB_QUOTA",
                                        "LAST_TAB" => "LAST_TAB",
                                        "NO_HISTORY_ENTRY" => "NO_HISTORY_ENTRY",
                                        _ => "TAB_ACTION_FAILED",
                                    }),
                                    Err(_) => Some("INPUT_ACK_UNKNOWN"),
                                };
                                changes.send_replace(());
                                updates.borrow_and_update();
                                snap = rt.collector.tab_snapshot(&id).await?;
                            }
                        }
                        let mut swap = None;
                        if snap.active_websocket_url != url {
                            url = snap.active_websocket_url;
                            if permit.is_some() {
                                input.rebind(&url).await?;
                            }
                            let mut live = rt.live.lock().await;
                            let (rx, cfg) = subscribe(
                                live.get_mut(&id).context("SESSION_NOT_RUNNING")?,
                                &url,
                                &options,
                            )
                            .context("SCREEN_SIZE_LIMIT")?;
                            feed_cfg = cfg;
                            swap = Some(rx);
                        }
                        current_tab_id = Some(snap.active_tab_id.clone());
                        let mut reply = json!({"ok":error.is_none(),"control":permit.is_some(),"occupied":*human.borrow(),"activeTabId":snap.active_tab_id,"tabs":snap.tabs,"tabLimit":rt.limits.tab_budget,"switched":swap.is_some()});
                        if automatic && previous == reply && swap.is_none() {
                            continue;
                        }
                        previous = reply.clone();
                        if let Some(n) = seq {
                            reply["seq"] = json!(n);
                        }
                        if let Some(e) = error {
                            reply["error"] = json!(e);
                        }
                        tx.try_send(WriteCmd {
                            msg: Message::Text(reply.to_string()),
                            interactive: edit,
                            swap,
                            fps: None,
                        })?;
                        continue;
                    }
                    if let Command::Stream { fps, quality } = cmd {
                        let valid = fps.is_none_or(|f| f <= 60)
                            && quality.is_none_or(|q| (20..=95).contains(&q));
                        if valid {
                            if let Some(q) = quality {
                                options.quality = Some(q)
                            }
                            if let Some(f) = fps {
                                options.fps = (f > 0).then_some(f)
                            }
                            feed_cfg.update(Some(&options));
                        }
                        let mut reply = json!({"ok":valid,"control":permit.is_some(),"occupied":*human.borrow()});
                        if let Some(n) = seq {
                            reply["seq"] = json!(n);
                        }
                        if !valid {
                            reply["error"] = json!("INVALID_STREAM");
                        }
                        tx.try_send(WriteCmd {
                            msg: Message::Text(reply.to_string()),
                            interactive: false,
                            swap: None,
                            fps: fps.filter(|_| valid).map(|f| (f > 0).then_some(f)),
                        })?;
                        continue;
                    }
                    if let Command::Resize { width, height } = cmd {
                        if permit.is_none() {
                            let mut reply = json!({"ok":false,"control":false,"occupied":*human.borrow(),"error":"TAKEOVER_REQUIRED"});
                            if let Some(n) = seq {
                                reply["seq"] = json!(n);
                            }
                            tx.try_send(WriteCmd::reply(Message::Text(reply.to_string()), false))?;
                            continue;
                        }
                        if watching
                            && (expected.as_ref() != current_tab_id.as_ref()
                                || rt.collector.active_page_websocket(&id).await? != url)
                        {
                            let reply = json!({"ok":false,"control":true,"occupied":true,"seq":seq,"error":"STALE_TAB"});
                            tx.try_send(WriteCmd::reply(Message::Text(reply.to_string()), false))?;
                            continue;
                        }
                        let valid = (320..=3840).contains(&width) && (240..=2160).contains(&height);
                        let resize_ok = valid
                            && matches!(
                                timeout(
                                    Duration::from_secs(3),
                                    rt.collector.resize_viewport(&id, width, height),
                                )
                                .await,
                                Ok(Ok(()))
                            );
                        let mut reply =
                            json!({"ok":resize_ok,"control":true,"occupied":*human.borrow()});
                        if let Some(n) = seq {
                            reply["seq"] = json!(n);
                        }
                        if !valid {
                            reply["error"] = json!("INVALID_VIEWPORT");
                        }
                        tx.try_send(WriteCmd::reply(Message::Text(reply.to_string()), resize_ok))?;
                        continue;
                    }
                    if !matches!(cmd, Command::Release) && (permit.is_some() || watching) {
                        let send_stale = |tx: &mpsc::Sender<WriteCmd>,
                                          seq: Option<u64>,
                                          held: bool,
                                          occ: bool| {
                            let mut reply = json!({"ok":false,"control":held,"occupied":occ,"error":"STALE_TAB"});
                            if let Some(n) = seq {
                                reply["seq"] = json!(n);
                            }
                            tx.try_send(WriteCmd::reply(Message::Text(reply.to_string()), false))
                        };
                        if watching
                            && current_tab_id.is_some()
                            && expected.as_deref() != current_tab_id.as_deref()
                        {
                            send_stale(&tx, seq, permit.is_some(), *human.borrow())?;
                            continue;
                        }
                        let snap = if matches!(cmd, Command::Takeover) {
                            rt.collector.tab_snapshot(&id).await?
                        } else {
                            rt.collector
                                .tab_snapshot_cached(&id, Duration::from_millis(100))
                                .await?
                        };
                        if snap.active_websocket_url != url
                            || (watching && expected.as_ref() != Some(&snap.active_tab_id))
                        {
                            send_stale(&tx, seq, permit.is_some(), *human.borrow())?;
                            continue;
                        }
                    }
                    let takeover = if matches!(cmd, Command::Takeover) {
                        let lock = rt.session_lock(&id).await;
                        let _guard = lock.lock().await;
                        ensure!(
                            rt.live
                                .lock()
                                .await
                                .get(&id)
                                .is_some_and(|s| Arc::ptr_eq(&s.input, &input)),
                            "SESSION_NOT_RUNNING"
                        );
                        Some(rt.begin_active_op(&id))
                    } else {
                        None
                    };
                    match dispatch(cmd, &mut permit, &human, &control, &input, &url).await {
                        Ok(()) => ok = true,
                        Err(e) => unknown = e.to_string() == "INPUT_ACK_UNKNOWN",
                    }
                    if permit.is_none() {
                        human_activity = None;
                    } else if human_activity.is_none() {
                        human_activity = takeover;
                    }
                    if ok && change && permit.is_some() {
                        ensure!(
                            rt.collector.active_page_websocket(&id).await? == url,
                            "PAGE_CHANGED"
                        );
                    }
                    if ok && change {
                        ownership.borrow_and_update();
                        rt.store.record_audit(
                            &caller.agent_id,
                            Some(&id),
                            if permit.is_some() {
                                "TAKEOVER"
                            } else {
                                "RELEASE"
                            },
                            "OK",
                            None,
                        );
                    }
                }
                let mut reply =
                    json!({"ok":ok,"control":permit.is_some(),"occupied":*human.borrow()});
                if let Some(n) = seq {
                    reply["seq"] = json!(n);
                }
                if duplicate {
                    reply["error"] = json!("STALE_SEQUENCE");
                }
                if unknown {
                    reply["error"] = json!("INPUT_ACK_UNKNOWN");
                }
                tx.try_send(WriteCmd::reply(
                    Message::Text(reply.to_string()),
                    ok && permit.is_some(),
                ))?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let _ = read.await;
        writer.abort();
        if permit.is_some() {
            let _ = input.release_all().await;
            rt.store.record_audit(
                &caller.agent_id,
                Some(&id),
                "DISCONNECT_RELEASE",
                "OK",
                None,
            );
        }
    };
    ws.max_message_size(16384)
        .max_frame_size(16384)
        .on_upgrade(serve)
}

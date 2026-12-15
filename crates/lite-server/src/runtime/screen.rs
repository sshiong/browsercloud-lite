//! One input lane per live browser. A viewer only owns it between takeover and release.
use super::*;
use crate::rest::{authorize, map_runtime_error};
use axum::{
    extract::{
        ws::{Message, WebSocketUpgrade},
        Path, State,
    },
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as Wire;
type Permit = tokio::sync::OwnedMutexGuard<()>;

impl LiteRuntime {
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
    Takeover,
    Release,
    Move { x: i32, y: i32 },
    Down { button: u8 },
    Up { button: u8 },
    Click,
    KeyDown { key: String },
    KeyUp { key: String },
    Text { text: String },
    Wheel { dx: i32, dy: i32 },
}

async fn dispatch(
    cmd: Command,
    permit: &mut Option<Permit>,
    control: &Arc<Mutex<()>>,
    input: &CdpDesktopInput,
) -> Result<()> {
    if matches!(cmd, Command::Takeover) {
        ensure!(permit.is_none(), "CONTROL_BUSY");
        let p = timeout(Duration::from_secs(2), control.clone().lock_owned())
            .await
            .context("CONTROL_BUSY")?;
        input.release_all().await?;
        *permit = Some(p);
        return Ok(());
    }
    ensure!(permit.is_some(), "TAKEOVER_REQUIRED");
    let seq = input.ledger_snapshot().await.last_sequence + 1;
    match cmd {
        Command::Takeover => unreachable!(),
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
        Command::Down { button } => input.mouse_down(button, seq).await?,
        Command::Up { button } => input.mouse_up(button, seq).await?,
        Command::Click => input.mouse_click(0, 1, seq).await?,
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

pub(crate) async fn upgrade(
    State(rt): State<Arc<LiteRuntime>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let caller = match authorize(&rt, &headers, "admin") {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let _active = rt.begin_active_op(&id);
    let url = match rt.active_page_ws_for_agent(&caller, &id).await {
        Ok(v) => v,
        Err(e) => return map_runtime_error(e).into_response(),
    };
    let (control, input) = match rt.live.lock().await.get(&id) {
        Some(s) => (s.control.clone(), s.input.clone()),
        None => return axum::http::StatusCode::CONFLICT.into_response(),
    };
    ws.max_message_size(16384).max_frame_size(16384).on_upgrade(move|mut client|async move{
        let _guard=_active;
        let mut permit=None;
        let Ok(Ok((mut cdp,_)))=timeout(Duration::from_secs(3),tokio_tungstenite::connect_async(&url)).await else{return};
        let run=async{
            cdp.send(Wire::Text(json!({"id":1,"method":"Page.startScreencast","params":{"format":"jpeg","quality":70,"everyNthFrame":1}}).to_string())).await?;
            // Always deliver the most recent frame, even when a burst ends inside the rate window.
            let mut next=tokio::time::Instant::now();
            let mut pending=None;
            let mut tick=tokio::time::interval(Duration::from_secs(5));
            let mut seen=Instant::now();
            loop{
                let out=tokio::select!{
                    _=tokio::time::sleep_until(next), if pending.is_some()=>{
                        next=tokio::time::Instant::now()+Duration::from_millis(50);
                        pending.take().expect("guarded latest frame")
                    }
                    _=tick.tick()=>{
                        ensure!(seen.elapsed()<Duration::from_secs(20)&&authorize(&rt,&headers,"admin").is_ok(),"EXPIRED");
                        ensure!(rt.collector.active_page_websocket(&id).await?==url,"PAGE_CHANGED");
                        Message::Ping(vec![])
                    }
                    msg=client.recv()=>{
                        seen=Instant::now();
                        let text=match msg{Some(Ok(Message::Text(s)))=>s,Some(Ok(Message::Pong(_)|Message::Ping(_)))=>continue,_=>break};
                        let cmd:Command=serde_json::from_str(&text)?;
                        let change=matches!(cmd,Command::Takeover|Command::Release);
                        let ok=dispatch(cmd,&mut permit,&control,&input).await.is_ok();
                        if ok&&change{rt.store.record_audit(&caller.agent_id,Some(&id),if permit.is_some(){"TAKEOVER"}else{"RELEASE"},"OK",None);}
                        Message::Text(json!({"ok":ok,"control":permit.is_some()}).to_string())
                    }
                    msg=cdp.next()=>{
                        let Some(Ok(Wire::Text(s)))=msg else{break};
                        let v:Value=serde_json::from_str(&s)?;
                        ensure!(v.get("error").is_none(),"SCREEN_FAILED");
                        if v["method"]!="Page.screencastFrame"{continue}
                        let p=&v["params"];
                        timeout(Duration::from_secs(1),cdp.send(Wire::Text(json!({"id":2,"method":"Page.screencastFrameAck","params":{"sessionId":p["sessionId"]}}).to_string()))).await??;
                        pending=Some(Message::Text(json!({"jpeg":p["data"],"metadata":p["metadata"]}).to_string()));
                        continue
                    }
                };
                // No unbounded frame queue. Drop a stalled viewer and its lease.
                timeout(Duration::from_millis(500),client.send(out)).await??;
            }
            Ok::<_,anyhow::Error>(())
        };
        let _=run.await;
        if permit.is_some(){let _=input.release_all().await;rt.store.record_audit(&caller.agent_id,Some(&id),"DISCONNECT_RELEASE","OK",None);}
        let _=timeout(Duration::from_millis(500),cdp.send(Wire::Text(json!({"id":3,"method":"Page.stopScreencast"}).to_string()))).await;
    })
}

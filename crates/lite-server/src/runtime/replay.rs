//! Reserve before touching Chrome. Never infer that a lost response means a
//! failed action. Results may be evicted much sooner than their reservations.
use super::*;
use crate::security::{constant_time_eq, hash_token};

#[derive(Deserialize)]
pub(crate) struct Keyed<T> {
    #[serde(default, deserialize_with = "key")]
    pub(crate) idempotency_key: Option<String>,
    #[serde(flatten)]
    request: T,
}

fn key<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

impl<T: Serialize> Keyed<T> {
    pub(crate) async fn run<F: std::future::Future<Output = Result<Value>>>(
        self,
        rt: &LiteRuntime,
        caller: &AgentTokenRecord,
        id: &str,
        op: &str,
        execute: impl FnOnce(T) -> F,
    ) -> Result<Value> {
        let Some(key) = self.idempotency_key else {
            return execute(self.request).await;
        };
        ensure!(
            (1..=128).contains(&key.len())
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b)),
            "IDEMPOTENCY_KEY_INVALID"
        );
        if op != "create" {
            rt.require_owned_session(caller, id)?;
        }
        let scope = hash_token(&serde_json::to_string(&(&caller.token_id, id, key))?);
        let digest = hash_token(&serde_json::to_string(&(op, &self.request))?);
        let sealed = rt.vault.encrypt("action-v1", &scope, "request", &digest)?;
        let row = match rt.store.reserve_action(&scope, &sealed)? {
            crate::store::Reservation::New(row) => row,
            crate::store::Reservation::Existing(row, saved, reply) => {
                let expected = rt.vault.decrypt("action-v1", &scope, "request", &saved)?;
                ensure!(constant_time_eq(&expected, &digest), "IDEMPOTENCY_CONFLICT");
                let reply = reply.context("IDEMPOTENCY_RESULT_UNKNOWN")?;
                let data = rt
                    .vault
                    .decrypt("action-v1", &scope, &row.to_string(), &reply)?;
                return Ok(serde_json::from_str(&data)?);
            }
        };
        let result = execute(self.request).await?;
        let data = serde_json::to_string(&result)?;
        // Never replace a known successful response with a cache-write error.
        // The durable reservation still blocks another execution.
        if data.len() <= 16 * 1024 {
            if let Ok(reply) = rt.vault.seal_response(&scope, row, &data) {
                let _ = rt.store.save_action_reply(row, &reply);
            }
        }
        Ok(result)
    }
}

// Finish creation even if the transport disappears. Keyed clients can recover
// a successful result; unkeyed, undelivered allocations are retired.
pub(crate) async fn create(
    rt: Arc<LiteRuntime>,
    caller: AgentTokenRecord,
    request: Keyed<CreateSessionParams>,
) -> Result<Value> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let recoverable = request.idempotency_key.is_some();
        let result = request
            .run(&rt, &caller, "", "create", |params| {
                rt.create_session(&caller, params)
            })
            .await;
        if let Err(Ok(v)) = tx.send(result) {
            if let Some(id) = v["session"]["sessionId"].as_str().filter(|_| !recoverable) {
                let _ = rt
                    .close_session(&caller, id, CloseSessionParams { hibernate: false })
                    .await;
            }
        }
    });
    rx.await.context("CREATE_INTERRUPTED")?
}

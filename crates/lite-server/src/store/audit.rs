//! Bounded write-behind only for successful, non-sensitive action summaries.
//! Permissions, failures, credentials and idempotency receipts stay synchronous.
use super::*;
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;

pub(super) struct Row {
    pub agent: String,
    pub session: Option<String>,
    pub action: String,
    pub timestamp: String,
}
pub(super) struct Writer {
    tx: Option<mpsc::SyncSender<Row>>,
    thread: Option<JoinHandle<()>>,
}
impl Writer {
    pub fn start(conn: Arc<Mutex<Connection>>) -> std::io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<Row>(256);
        let thread = std::thread::Builder::new()
            .name("lite-audit".into())
            .spawn(move || {
                let mut rows = Vec::with_capacity(32);
                while let Ok(row) = rx.recv() {
                    rows.push(row);
                    // Allow a short burst to coalesce without holding SQLite.
                    let end = std::time::Instant::now() + std::time::Duration::from_millis(5);
                    while rows.len() < 32 {
                        let Ok(row) = rx
                            .recv_timeout(end.saturating_duration_since(std::time::Instant::now()))
                        else {
                            break;
                        };
                        rows.push(row);
                    }
                    if Self::write(&conn, &rows).is_err() {
                        tracing::warn!(count = rows.len(), "failed to persist action audit batch");
                    }
                    rows.clear();
                }
            })?;
        Ok(Self {
            tx: Some(tx),
            thread: Some(thread),
        })
    }
    pub fn enqueue(&self, row: Row) -> bool {
        self.tx.as_ref().is_some_and(|tx| tx.try_send(row).is_ok())
    }
    fn write(conn: &Mutex<Connection>, rows: &[Row]) -> Result<()> {
        let mut db = conn.lock().unwrap();
        let tx = db.transaction()?;
        {
            let mut stmt=tx.prepare_cached("INSERT INTO audit_events(agent_id,session_id,action,outcome,created_at) VALUES (?1,?2,?3,'OK',?4)")?;
            for row in rows {
                stmt.execute(params![row.agent, row.session, row.action, row.timestamp])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}
impl Drop for Writer {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

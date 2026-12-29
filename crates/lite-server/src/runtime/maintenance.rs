//! Idle expiry, pressure relief, crash detection and retired cache collection.
use super::*;

impl LiteRuntime {
    /// Background maintenance tick: releases stale mouse/key holds, detects crashed Chromium
    /// processes, hibernates truly idle sessions (skipping any session with active in-flight
    /// waits/actions/CDP proxy), prunes idle locks & old audit rows, and refreshes host
    /// backpressure.
    pub async fn maintenance_tick(&self) {
        let store = self.store.clone();
        if !matches!(
            tokio::task::spawn_blocking(move || store.flush_activity()).await,
            Ok(Ok(()))
        ) {
            tracing::warn!("activity flush failed");
        }
        let pressured = !self.sample_pressure().await.accepts_new_sessions;
        if pressured || self.warm_demand.lock().unwrap().elapsed() >= Duration::from_secs(300) {
            let _transition = self.warm_transition.lock().await;
            let retired = std::mem::take(&mut *self.warm_pool.lock().await);
            for old in retired {
                if self.supervisor.stop(&old.warm_id).await.is_ok() {
                    let _ = tokio::fs::remove_dir_all(old.profile_dir).await;
                    let _ = tokio::fs::remove_dir_all(old.cache_dir).await;
                }
            }
        }
        let idle_limit = |seconds: u64| (if pressured { seconds.min(120) } else { seconds }) as i64;
        let watchdog_timeout = input_watchdog_idle_timeout();
        let live_entries: Vec<(String, String, Arc<CdpDesktopInput>)> = {
            let live = self.live.lock().await;
            live.iter()
                .map(|(id, s)| (id.clone(), s.runtime_key.clone(), s.input.clone()))
                .collect()
        };
        use futures_util::StreamExt;
        let mut checks = futures_util::stream::iter(live_entries)
            .map(|(session_id, runtime_key, input)| async move {
                let _ = input.release_if_idle(watchdog_timeout).await;
                let health = self.supervisor.health(&runtime_key).await;
                (session_id, input, health)
            })
            .buffer_unordered(4);
        while let Some((session_id, input, health)) = checks.next().await {
            if let Ok(health) = health {
                if matches!(health, RuntimeHealth::Crashed(_)) {
                    let Ok(Some(record)) = self.store.get_session(&session_id) else {
                        continue;
                    };
                    let pl = self.profile_lock(&record.profile_id).await;
                    let Ok(_pg) = pl.try_lock() else { continue };
                    let sl = self.session_lock(&session_id).await;
                    let Ok(_sg) = sl.try_lock() else { continue };
                    if !self
                        .live
                        .lock()
                        .await
                        .get(&session_id)
                        .is_some_and(|s| Arc::ptr_eq(&s.input, &input))
                    {
                        continue;
                    }
                    tracing::warn!(session_id, ?health, "Detected crashed Chromium runtime");
                    if self.stop_live_session(&session_id).await.is_err()
                        && record.isolation_mode == "context"
                    {
                        let _ =
                            self.store
                                .update_session_state(&session_id, "CLEANUP_PENDING", None);
                        continue;
                    }
                    let _ = self.store.update_session_state(
                        &session_id,
                        if record.isolation_mode == "context" {
                            "CLOSED"
                        } else {
                            "CRASHED"
                        },
                        None,
                    );
                }
            }
        }
        self.replenish_warm_pool().await;
        if let Ok(running) = self.store.list_running_sessions() {
            let now = Utc::now();
            for session in running {
                if session.state == "CLEANUP_PENDING" {
                    let profile = self.profile_lock(&session.profile_id).await;
                    let Ok(_profile) = profile.try_lock() else {
                        continue;
                    };
                    let lock = self.session_lock(&session.session_id).await;
                    if let Ok(_guard) = lock.try_lock() {
                        if !matches!(self.store.get_session(&session.session_id), Ok(Some(s)) if s.state=="CLEANUP_PENDING")
                        {
                            continue;
                        }
                        let _ = self.retire_failed_create(&session.session_id).await;
                    }
                    continue;
                }
                if self.has_in_flight_ops(&session.session_id)
                    || self.store.has_pending(&session.session_id)
                {
                    let _ = self.store.touch_session_activity(&session.session_id, None);
                    continue;
                }
                let Ok(last) = DateTime::parse_from_rfc3339(&session.last_activity_at) else {
                    continue;
                };
                let idle = now
                    .signed_duration_since(last.with_timezone(&Utc))
                    .num_seconds();
                if idle < idle_limit(session.idle_timeout_seconds) {
                    continue;
                }
                // Acquire locks non-blockingly in canonical order (profile -> session); if busy,
                // an operation/save/restore is actively running so skip auto-hibernation.
                let prof_lock = self.profile_lock(&session.profile_id).await;
                let Ok(_prof_guard) = prof_lock.try_lock() else {
                    continue;
                };
                let sess_lock = self.session_lock(&session.session_id).await;
                let Ok(_sess_guard) = sess_lock.try_lock() else {
                    continue;
                };
                if self.has_in_flight_ops(&session.session_id)
                    || self.store.has_pending(&session.session_id)
                {
                    let _ = self.store.touch_session_activity(&session.session_id, None);
                    continue;
                }
                // Re-read authoritative last_activity_at under lock to eliminate TOCTOU races.
                let Ok(Some(fresh)) = self.store.get_session(&session.session_id) else {
                    continue;
                };
                if !is_running_state(&fresh.state) {
                    continue;
                }
                if let Ok(fresh_last) = DateTime::parse_from_rfc3339(&fresh.last_activity_at) {
                    let fresh_idle = Utc::now()
                        .signed_duration_since(fresh_last.with_timezone(&Utc))
                        .num_seconds();
                    if fresh_idle >= idle_limit(fresh.idle_timeout_seconds) {
                        tracing::info!(
                            session_id = fresh.session_id,
                            idle_seconds = fresh_idle,
                            "Auto-hibernating idle session"
                        );
                        if self.stop_live_session(&fresh.session_id).await.is_err()
                            && fresh.isolation_mode == "context"
                        {
                            let _ = self.store.update_session_state(
                                &fresh.session_id,
                                "CLEANUP_PENDING",
                                None,
                            );
                            continue;
                        }
                        let _ = self.store.update_session_state(
                            &fresh.session_id,
                            if fresh.isolation_mode == "context" {
                                "CLOSED"
                            } else {
                                "HIBERNATED"
                            },
                            None,
                        );
                    }
                }
            }
        }
        self.trim_sleeping_caches(pressured).await;
        self.prune_idle_session_locks().await;
        let _ = self.store.prune_old_audit_events(10_000);
    }

    // Only track directories whose browser exited under this supervisor.
    // Never infer process death from stale SQLite state after a restart.
    pub(super) async fn trim_sleeping_caches(&self, pressured: bool) {
        let retain = if pressured {
            0
        } else {
            (self.config.max_sessions as usize).min(8)
        };
        for _ in 0..16 {
            let id = {
                let mut q = self.sleeping_caches.lock().await;
                if q.len() <= retain {
                    break;
                }
                q.pop_front().unwrap()
            };
            let lock = self.session_lock(&id).await;
            let Ok(_guard) = lock.try_lock() else {
                self.sleeping_caches.lock().await.push_back(id);
                break;
            };
            if !self.is_live(&id).await
                && matches!(self.store.get_session(&id),Ok(Some(s)) if s.state=="HIBERNATED" || s.state=="CRASHED")
                && self.remove_session_cache(&id).await.is_err()
            {
                self.sleeping_caches.lock().await.push_back(id);
                break;
            }
        }
    }
}

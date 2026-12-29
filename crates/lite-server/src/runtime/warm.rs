//! Disposable Chromium warm pool lifecycle.
use super::*;

impl LiteRuntime {
    pub async fn warm_pool_len(&self) -> usize {
        self.warm_pool.lock().await.len()
    }

    /// Replenishes the clean Warm Pool (Section 4.3). Every warm instance starts with a brand-new,
    /// empty profile directory and is never returned to the pool after being assigned to any user
    /// or session.
    pub async fn replenish_warm_pool(&self) {
        if self.config.warm_pool_size == 0
            || self.warm_demand.lock().unwrap().elapsed() >= Duration::from_secs(300)
        {
            return;
        }
        let bp = self.backpressure_snapshot().await;
        if !matches!(bp.state, crate::backpressure::BackpressureState::Normal) {
            return;
        }
        let needed = {
            let current = self.warm_pool.lock().await.len();
            self.config.warm_pool_size.saturating_sub(current)
        };
        for _ in 0..needed {
            let _transition = self.warm_transition.lock().await;
            let capacity = self.capacity_lock.lock().await;
            let running = self
                .store
                .count_running_sessions_total()
                .unwrap_or(self.config.max_sessions) as usize;
            let warm_now = self.warm_pool.lock().await.len();
            if warm_now >= self.config.warm_pool_size
                || running + warm_now >= self.config.max_sessions as usize
            {
                break;
            }
            drop(capacity);
            let warm_id = format!("ses_warm_{}", &Uuid::new_v4().simple().to_string()[..12]);
            let profile_dir = self.config.data_dir.join("profiles").join(&warm_id);
            let cache_dir = self.config.data_dir.join("cache").join(&warm_id);
            if std::fs::create_dir_all(&profile_dir).is_err()
                || std::fs::create_dir_all(&cache_dir).is_err()
            {
                break;
            }
            let Ok(egress_guard) =
                EgressGuardHandle::spawn(self.config.allow_private_network, Vec::new(), Vec::new())
                    .await
            else {
                break;
            };
            let spec = RuntimeSpec {
                session_id: warm_id.clone(),
                runtime_build_id: "lite-chromium-warm-v1".to_owned(),
                profile_dir: profile_dir.clone(),
                cache_dir: cache_dir.clone(),
                proxy_server: Some(egress_guard.proxy_url.clone()),
                display: String::new(),
                cdp_port: 0,
                vnc_port: None,
                extension_dirs: Vec::new(),
                resource_limits: self.limits.clone(),
                browser_identity: BrowserIdentitySpec::default(),
            };
            match self.supervisor.start(spec).await {
                Ok(handle) => {
                    self.warm_pool.lock().await.push(WarmInstance {
                        warm_id,
                        cdp_endpoint: handle.cdp_endpoint,
                        profile_dir,
                        cache_dir,
                        egress_guard,
                    });
                }
                Err(error) => {
                    tracing::debug!(error = %error, "Warm pool pre-warm skipped");
                    let _ = std::fs::remove_dir_all(&profile_dir);
                    let _ = std::fs::remove_dir_all(&cache_dir);
                    break;
                }
            }
        }
    }
}

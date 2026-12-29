//! Browser navigation, structured observation, batched actions, waits, and screenshots.

use super::{
    ActBatchParams, ActionStepParams, BatchStepOutcome, LiteRuntime, ObserveParams,
    ScreenshotParams, WaitParams,
};
use crate::security::{hex_encode, validate_navigation_url_with_policy};
use crate::store::AgentTokenRecord;
use anyhow::{bail, ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use input_sandbox::{CdpDesktopInput, DesktopInput, InputKey};
use ring::digest::{digest, SHA256};
use serde_json::{json, Value};
use state_collector::{diff_states, CurrentState, DiffOutcome, DropdownSelectionProbe};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

impl LiteRuntime {
    pub async fn navigate(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        url: &str,
    ) -> Result<Value> {
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        let allowed_private = self.effective_private_hosts(&record);
        let validated = match validate_navigation_url_with_policy(
            url,
            self.config.allow_private_network,
            &allowed_private,
        ) {
            Ok(v) => v,
            Err(err) => {
                // Reject ONLY this network request; keep browser session and task running untouched!
                let reason = err.to_string();
                self.store.record_audit(
                    &caller.agent_id,
                    Some(session_id),
                    "NAVIGATION_PRIVATE_DENIED",
                    "DENIED",
                    Some(&reason),
                );
                self.events.publish(
                    "network.request_blocked",
                    &caller.agent_id,
                    Some(session_id),
                    None,
                    json!({
                        "url": url,
                        "reason": reason,
                        "sessionPreserved": true,
                        "authorizationOptions": ["once", "permanent"],
                    }),
                );
                return Err(err);
            }
        };
        self.ensure_running(&record).await?;
        let _permit = self.agent_permit(session_id).await?;
        self.collector.navigate(session_id, &validated).await?;
        let state = self.refresh_state(session_id).await?;
        self.store
            .touch_session_activity(session_id, Some(&state.url))?;
        self.store
            .record_audit(&caller.agent_id, Some(session_id), "NAVIGATE", "OK", None);
        self.events.publish(
            "session.navigated",
            &caller.agent_id,
            Some(session_id),
            None,
            json!({ "url": state.url, "stateVersion": state.state_version }),
        );
        Ok(json!({
            "sessionId": session_id,
            "url": state.url,
            "title": state.title,
            "stateCursor": state_cursor(&state),
            "stateVersion": state.state_version,
            "targetRevision": state.target_revision,
        }))
    }

    pub async fn observe(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        params: ObserveParams,
    ) -> Result<Value> {
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        self.ensure_running(&record).await?;
        if params.mode == "tabs" {
            let snapshot = self.collector.tab_snapshot(session_id).await?;
            let active = snapshot.tabs.iter().find(|t| t.active);
            self.store
                .touch_session_activity(session_id, active.map(|t| t.url.as_str()))?;
            return Ok(
                json!({"sessionId":session_id,"activeTabId":snapshot.active_tab_id,"tabs":snapshot.tabs,"tabLimit":self.limits.tab_budget}),
            );
        }
        match params.mode.as_str() {
            "find" | "deep_find" => {
                ensure!(
                    params
                        .query
                        .as_deref()
                        .map(str::trim)
                        .is_some_and(|q| !q.is_empty()),
                    "FIND_QUERY_REQUIRED"
                );
            }
            "inspect" => {
                ensure!(
                    !params.element_ids.is_empty() && params.element_ids.len() <= 50,
                    "INSPECT_ELEMENT_COUNT_INVALID"
                );
            }
            "diff" => {
                ensure!(
                    params.since_state_version.is_some() || params.since_cursor.is_some(),
                    "SINCE_STATE_VERSION_REQUIRED"
                );
            }
            _ => {}
        }
        let state = match params.mode.as_str() {
            "region" => {
                use state_collector::BrowserStateCollector;
                let root = params.query.as_deref().context("REGION_ROOT_REQUIRED")?;
                let previous = self.live.lock().await.get(session_id).and_then(|s| {
                    s.region_base
                        .as_ref()
                        .or_else(|| s.last_states.last())
                        .cloned()
                });
                if let Some(base) = previous.filter(|s| {
                    params.since_cursor.as_deref() == Some(&state_cursor(s))
                        && s.targets.len() <= 40
                        && matches!(s.quality, state_collector::StateQuality::Complete)
                }) {
                    self.metrics
                        .region_collect
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if let Ok(partial) =
                        Box::pin(self.collector.resync_region(session_id, root, &base)).await
                    {
                        let partial = Arc::new(partial);
                        self.store
                            .touch_session_activity(session_id, Some(&partial.url))?;
                        if partial.targets.len() <= 40
                            && super::history::owned_bytes(&partial) <= 512 * 1024
                        {
                            if let Some(live) = self.live.lock().await.get_mut(session_id) {
                                live.region_base = Some(partial.clone());
                            }
                        }
                        return Ok(
                            json!({"mode":"region","partial":true,"stateCursor":state_cursor(&partial),"stateVersion":partial.state_version,"targetRevision":partial.target_revision,"summary":compact_tree_payload(&partial)}),
                        );
                    }
                }
                self.refresh_state(session_id).await?
            }
            "deep_find" => {
                ensure!(
                    params.query.as_ref().is_some_and(|s| !s.trim().is_empty()),
                    "FIND_QUERY_REQUIRED"
                );
                state_collector::extended_scan(self.refresh_state(session_id)).await?
            }
            _ => self.refresh_state(session_id).await?,
        };
        self.store
            .touch_session_activity(session_id, Some(&state.url))?;
        let cursor = state_cursor(&state);

        match params.mode.as_str() {
            "find" | "deep_find" => {
                let query = params
                    .query
                    .as_deref()
                    .map(str::trim)
                    .filter(|q| !q.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("FIND_QUERY_REQUIRED"))?
                    .to_ascii_lowercase();
                let roles: Vec<String> = params
                    .roles
                    .iter()
                    .map(|r| r.to_ascii_lowercase())
                    .collect();
                let limit = params.limit.unwrap_or(20).clamp(1, 100);
                let matches: Vec<_> = state
                    .targets
                    .iter()
                    .filter(|t| {
                        params.include_hidden
                            || t.visible
                            || (!t.occluded
                                && t.visibility_reason.as_deref() == Some("OUTSIDE_VIEWPORT"))
                    })
                    .filter(|t| roles.is_empty() || roles.contains(&t.role.to_ascii_lowercase()))
                    .filter(|t| target_matches_query(t, &query))
                    .take(limit)
                    .collect();
                if params.mode == "deep_find" {
                    let mut items = serde_json::to_value(&matches)?;
                    for item in items.as_array_mut().unwrap() {
                        item["action_target"] = json!(format!(
                            "deep:{}",
                            item["element_id"].as_str().unwrap_or_default()
                        ));
                    }
                    return Ok(
                        json!({"mode":"deep_find","targets":items,"targetRevision":state.target_revision,"stateCursor":cursor}),
                    );
                }
                Ok(json!({
                    "mode": "find",
                    "stateCursor": cursor,
                    "stateVersion": state.state_version,
                    "targetRevision": state.target_revision,
                    "url": state.url,
                    "title": state.title,
                    "targets": matches,
                }))
            }
            "inspect" => {
                ensure!(
                    !params.element_ids.is_empty() && params.element_ids.len() <= 50,
                    "INSPECT_ELEMENT_COUNT_INVALID"
                );
                let targets: Vec<_> = state
                    .targets
                    .iter()
                    .filter(|t| {
                        params
                            .element_ids
                            .iter()
                            .any(|id| id == &t.element_id || id == &t.target_ref)
                    })
                    .collect();
                Ok(json!({
                    "mode": "inspect",
                    "stateCursor": cursor,
                    "stateVersion": state.state_version,
                    "targetRevision": state.target_revision,
                    "targets": targets,
                }))
            }
            "diff" => {
                ensure!(
                    params.since_state_version.is_some() || params.since_cursor.is_some(),
                    "SINCE_STATE_VERSION_REQUIRED"
                );
                let previous = {
                    let live = self.live.lock().await;
                    live.get(session_id)
                        .and_then(|s| {
                            s.last_states.iter().find(|st| {
                                params
                                    .since_state_version
                                    .is_none_or(|n| st.state_version == n)
                                    && params
                                        .since_cursor
                                        .as_ref()
                                        .is_none_or(|cursor| state_cursor(st) == *cursor)
                            })
                        })
                        .cloned()
                };
                match previous {
                    Some(prev) => match diff_states(&prev, &state, 262_144, 128)? {
                        DiffOutcome::Diff(diff) => Ok(json!({
                            "mode": "diff",
                            "fullRequired": false,
                            "stateCursor": cursor,
                            "stateVersion": state.state_version,
                            "targetRevision": state.target_revision,
                            "diff": diff,
                        })),
                        DiffOutcome::Truncated(trunc) => Ok(json!({
                            "mode": "diff",
                            "fullRequired": true,
                            "reason": trunc.reason,
                            "stateCursor": cursor,
                            "stateVersion": state.state_version,
                            "targetRevision": state.target_revision,
                            "summary": compact_tree_payload(&state),
                        })),
                    },
                    None => Ok(json!({
                        "mode": "diff",
                        "fullRequired": true,
                        "reason": "BASELINE_EXPIRED",
                        "stateCursor": cursor,
                        "stateVersion": state.state_version,
                        "targetRevision": state.target_revision,
                        "summary": compact_tree_payload(&state),
                    })),
                }
            }
            _ => Ok(json!({
                "mode": "tree",
                "stateCursor": cursor,
                "stateVersion": state.state_version,
                "targetRevision": state.target_revision,
                "summary": compact_tree_payload(&state),
            })),
        }
    }

    pub async fn act(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        step: ActionStepParams,
    ) -> Result<Value> {
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        self.ensure_running(&record).await?;
        let started = Instant::now();
        let (state, _) = self
            .timed_step(
                caller,
                session_id,
                &step,
                Duration::from_secs(30),
                None,
                None,
            )
            .await?;
        self.store
            .touch_session_activity(session_id, Some(&state.url))?;
        self.store.record_audit(
            &caller.agent_id,
            Some(session_id),
            &format!("ACT:{}", step.action),
            "OK",
            None,
        );
        self.events.publish(
            "session.acted",
            &caller.agent_id,
            Some(session_id),
            None,
            json!({ "action": step.action, "stateVersion": state.state_version }),
        );
        Ok(json!({
            "sessionId": session_id,
            "action": step.action,
            "status": "SUCCEEDED",
            "durationMs": started.elapsed().as_millis() as u64,
            "url": state.url,
            "title": state.title,
            "stateCursor": state_cursor(&state),
            "stateVersion": state.state_version,
            "targetRevision": state.target_revision,
        }))
    }

    pub async fn act_batch(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        params: ActBatchParams,
    ) -> Result<Value> {
        let (outcomes, final_state, elapsed, all_succeeded) =
            self.run_steps(caller, session_id, params).await?;
        Ok(json!({
            "sessionId": session_id,
            "succeeded": all_succeeded,
            "durationMs": elapsed,
            "steps": outcomes,
            "url": final_state.url,
            "title": final_state.title,
            "stateCursor": state_cursor(&final_state),
            "stateVersion": final_state.state_version,
            "targetRevision": final_state.target_revision,
        }))
    }

    pub(super) async fn run_steps(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        params: ActBatchParams,
    ) -> Result<(Vec<BatchStepOutcome>, Arc<CurrentState>, u64, bool)> {
        ensure!(
            !params.steps.is_empty() && params.steps.len() <= 20,
            "BATCH_STEP_COUNT_INVALID"
        );
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        self.ensure_running(&record).await?;
        let max_duration =
            Duration::from_millis(params.max_duration_ms.unwrap_or(60_000).min(180_000));
        let batch_start = Instant::now();

        // One subscription per batch. A quick takeover + release must still
        // invalidate the remaining steps, even if the mutex is now available.
        let mut handoff = self.handoff_watch(session_id).await?;
        let mut outcomes = Vec::with_capacity(params.steps.len());
        let mut latest_bound: Option<(Arc<CurrentState>, Option<String>)> = None;
        let mut all_succeeded = true;

        for (index, step) in params.steps.iter().enumerate() {
            if batch_start.elapsed() >= max_duration {
                all_succeeded = false;
                outcomes.push(BatchStepOutcome {
                    index,
                    action: step.action.clone(),
                    status: "TIMED_OUT".to_owned(),
                    duration_ms: 0,
                    error: Some("BATCH_MAX_DURATION_EXCEEDED".to_owned()),
                    state_version: latest_bound
                        .as_ref()
                        .map(|(s, _)| s.state_version)
                        .unwrap_or(0),
                    target_revision: latest_bound
                        .as_ref()
                        .map(|(s, _)| s.target_revision)
                        .unwrap_or(0),
                });
                break;
            }
            let step_start = Instant::now();
            match self
                .timed_step(
                    caller,
                    session_id,
                    step,
                    max_duration.saturating_sub(batch_start.elapsed()),
                    latest_bound.clone(),
                    Some(&mut handoff),
                )
                .await
            {
                Ok((state, ws)) => {
                    outcomes.push(BatchStepOutcome {
                        index,
                        action: step.action.clone(),
                        status: "SUCCEEDED".to_owned(),
                        duration_ms: step_start.elapsed().as_millis() as u64,
                        error: None,
                        state_version: state.state_version,
                        target_revision: state.target_revision,
                    });
                    latest_bound = Some((state, ws));
                }
                Err(error) => {
                    all_succeeded = false;
                    let timed_out = matches!(
                        error.to_string().as_str(),
                        "ACTION_TIMEOUT" | "WAIT_TIMEOUT"
                    );
                    outcomes.push(BatchStepOutcome {
                        index,
                        action: step.action.clone(),
                        status: if timed_out { "TIMED_OUT" } else { "FAILED" }.to_owned(),
                        duration_ms: step_start.elapsed().as_millis() as u64,
                        error: Some(error.to_string()),
                        state_version: latest_bound
                            .as_ref()
                            .map(|(s, _)| s.state_version)
                            .unwrap_or(0),
                        target_revision: latest_bound
                            .as_ref()
                            .map(|(s, _)| s.target_revision)
                            .unwrap_or(0),
                    });
                    // A failed action may have changed the document before it failed.
                    latest_bound = None;
                    if params.stop_on_error
                        || timed_out
                        || matches!(
                            error.to_string().as_str(),
                            "CONTROL_BUSY" | "CONTROL_CHANGED" | "INPUT_ACK_UNKNOWN"
                        )
                    {
                        break;
                    }
                }
            }
        }

        let final_state = match latest_bound {
            Some((s, _)) => s,
            None => self.refresh_state(session_id).await?,
        };
        self.store
            .touch_session_activity(session_id, Some(&final_state.url))?;
        self.store.record_audit(
            &caller.agent_id,
            Some(session_id),
            "ACT_BATCH",
            if all_succeeded {
                "OK"
            } else {
                "PARTIAL_OR_FAILED"
            },
            None,
        );

        Ok((
            outcomes,
            final_state,
            batch_start.elapsed().as_millis() as u64,
            all_succeeded,
        ))
    }

    pub async fn wait(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        params: WaitParams,
    ) -> Result<Value> {
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        self.ensure_running(&record).await?;
        let (satisfied, state, _) = self.wait_state(session_id, &params, None).await?;
        let mut reply = json!({
            "satisfied":satisfied, "mode":params.mode,
            "stateCursor":state_cursor(&state),"stateVersion":state.state_version,
            "targetRevision":state.target_revision,"url":state.url
        });
        if !satisfied {
            reply["reason"] = json!("WAIT_TIMEOUT");
        }
        Ok(reply)
    }

    async fn wait_option(&self, id: &str, value: &str, ms: u64) -> Result<Option<(i32, i32)>> {
        let deadline = Instant::now() + Duration::from_millis(ms);
        let mut delay = 15;
        loop {
            let found = self
                .collector
                .find_visible_dropdown_option(id, value)
                .await?;
            if found.is_some() || Instant::now() >= deadline {
                return Ok(found);
            }
            tokio::time::sleep(
                Duration::from_millis(delay)
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
            delay = (delay * 2).min(60);
        }
    }

    async fn wait_state(
        &self,
        session_id: &str,
        params: &WaitParams,
        mut initial: Option<(Arc<CurrentState>, Option<String>)>,
    ) -> Result<(bool, Arc<CurrentState>, Option<String>)> {
        let mut delay_ms = if matches!(params.mode.as_str(), "element_ready" | "app_condition") {
            12u64
        } else {
            200
        };
        let max_wait_ms = std::env::var("LITE_MAX_WAIT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(900_000)
            .clamp(30_000, 3_600_000);
        let default_wait_ms = std::env::var("LITE_DEFAULT_WAIT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(300_000)
            .clamp(100, max_wait_ms);
        let budget = Duration::from_millis(
            params
                .timeout_ms
                .unwrap_or(default_wait_ms)
                .clamp(100, max_wait_ms),
        );
        let deadline = Instant::now() + budget;
        let mut last_activity_touch = Instant::now();
        let mut events = self.collector.page_changes(session_id).await;
        let can_page_hint = params.mode == "app_condition"
            && params.text.is_none()
            && (params.title_contains.is_some() || params.url_contains.is_some());
        let mut first_title_check = true;
        let mut previous_hash: Option<String> = None;
        let mut previous_visual_hash: Option<String> = None;
        let mut stable_visual_count: u32 = 0;
        let required_visual_frames = params.stable_frames.unwrap_or(2).clamp(2, 5);
        let needle_lc = params.text.as_deref().map(str::to_ascii_lowercase);

        loop {
            if last_activity_touch.elapsed() >= Duration::from_secs(5) {
                let _ = self.store.touch_session_activity(session_id, None);
                last_activity_touch = Instant::now();
            }
            // The previous step just collected a live confirmation. It can satisfy
            // a following predicate immediately, but never supplies input geometry.
            let (state, bound_ws) = match initial.take() {
                Some((state, ws)) => (state, ws),
                None => {
                    let (s, ws) = self.refresh_bound(session_id).await?;
                    (s, Some(ws))
                }
            };
            let ready = match params.mode.as_str() {
                "element_ready" => {
                    let target_ref = params
                        .target
                        .as_deref()
                        .ok_or_else(|| anyhow::anyhow!("WAIT_TARGET_REQUIRED"))?;
                    state.targets.iter().any(|t| {
                        (t.element_id == target_ref || t.target_ref == target_ref)
                            && t.enabled
                            && !t.occluded
                            && (t.visible
                                || t.visibility_reason.as_deref() == Some("OUTSIDE_VIEWPORT"))
                    })
                }
                "dom_quiet" => {
                    previous_hash.as_deref() == Some(state.content_hash.as_str())
                        || (state.page_stability.evidence_fresh
                            && state.page_stability.dom_quiet_millis >= 300)
                }
                "visual_stable" => {
                    let ws_url = self.collector.active_page_websocket(session_id).await?;
                    let b64_png =
                        capture_cdp_screenshot(&ws_url, json!({ "format": "png" })).await?;
                    let frame_hash = hex_encode(digest(&SHA256, b64_png.as_bytes()).as_ref());
                    if previous_visual_hash.as_deref() == Some(frame_hash.as_str()) {
                        stable_visual_count = stable_visual_count.saturating_add(1);
                    } else {
                        previous_visual_hash = Some(frame_hash);
                        stable_visual_count = 1;
                    }
                    stable_visual_count >= required_visual_frames
                }
                "app_condition" => {
                    let has_any = params.url_contains.is_some()
                        || params.title_contains.is_some()
                        || params.text.is_some();
                    ensure!(has_any, "WAIT_CONDITION_REQUIRED");
                    let url_ok = params
                        .url_contains
                        .as_deref()
                        .map(|needle| state.url.contains(needle))
                        .unwrap_or(true);
                    let title_ok = params
                        .title_contains
                        .as_deref()
                        .map(|needle| state.title.contains(needle))
                        .unwrap_or(true);
                    let text_ok = needle_lc
                        .as_deref()
                        .map(|needle_lc| {
                            state.title.to_ascii_lowercase().contains(needle_lc)
                                || state.targets.iter().any(|t| {
                                    t.visible
                                        && !t.sensitive
                                        && (t.name.as_deref().is_some_and(|n| {
                                            n.to_ascii_lowercase().contains(needle_lc)
                                        }) || t.value.as_deref().is_some_and(|v| {
                                            v.to_ascii_lowercase().contains(needle_lc)
                                        }))
                                })
                        })
                        .unwrap_or(true);
                    url_ok && title_ok && text_ok
                }
                _ => {
                    state.document_ready_state == "complete"
                        && (previous_hash.as_deref() == Some(state.content_hash.as_str())
                            || state.network_quiet_millis >= 250)
                }
            };
            let left = deadline.saturating_duration_since(Instant::now());
            if ready {
                return Ok((true, state, bound_ws));
            }
            if left.is_zero() {
                return Ok((false, state, bound_ws));
            }
            previous_hash = Some(state.content_hash.clone());
            if left <= Duration::from_millis(12) {
                tokio::time::sleep(left).await;
                return Ok((false, state, bound_ws));
            }
            // Avoid full DOM traversal while waiting solely on title/url predicates.
            // Always confirm with a fresh full read once the hint matches.
            if can_page_hint && left > Duration::from_millis(15) {
                if first_title_check
                    && params.url_contains.is_none()
                    && left > Duration::from_millis(105)
                {
                    first_title_check = false;
                    if matches!(
                        timeout(
                            Duration::from_millis(90),
                            Box::pin(self.collector.title_changed(session_id, &state.title))
                        )
                        .await,
                        Ok(Some(true))
                    ) {
                        continue;
                    }
                }
                loop {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem <= Duration::from_millis(15) {
                        break;
                    }
                    wait_or_change(
                        &mut events,
                        if budget.saturating_sub(rem) < Duration::from_millis(100) {
                            Duration::from_millis(10)
                        } else {
                            poll_delay(budget.saturating_sub(rem))
                        }
                        .min(rem - Duration::from_millis(10)),
                    )
                    .await;
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    let Ok(Some((title, url))) =
                        timeout(remaining, self.collector.page_hint(session_id)).await
                    else {
                        break;
                    };
                    let title_hit = params
                        .title_contains
                        .as_deref()
                        .is_none_or(|n| title.contains(n));
                    let url_hit = params
                        .url_contains
                        .as_deref()
                        .is_none_or(|n| url.contains(n));
                    if title_hit && url_hit {
                        break;
                    }
                    if last_activity_touch.elapsed() >= Duration::from_secs(5) {
                        let _ = self.store.touch_session_activity(session_id, None);
                        last_activity_touch = Instant::now();
                    }
                }
                continue;
            }
            let delay = Duration::from_millis(delay_ms).min(left - Duration::from_millis(10));
            if matches!(params.mode.as_str(), "element_ready" | "app_condition") {
                wait_or_change(&mut events, delay).await;
            } else {
                tokio::time::sleep(delay).await;
            }
            // Rapidly changing UI settles in a few frames. Slow down idle polling.
            if matches!(params.mode.as_str(), "element_ready" | "app_condition") {
                delay_ms = poll_delay(budget.saturating_sub(left)).as_millis() as u64;
            }
        }
    }

    pub async fn screenshot(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        params: ScreenshotParams,
    ) -> Result<(String, Value)> {
        let record = self.require_owned_session(caller, session_id)?;
        let _active_op = self.begin_active_op(session_id);
        self.ensure_running(&record).await?;
        let state = self.refresh_state(session_id).await?;

        let clip = if let Some(target_ref) = params.target.as_deref() {
            let resolved = self
                .collector
                .resolve_target_for_action(session_id, target_ref, state.target_revision)
                .await?;
            Some(json!({
                "x": resolved.bounds.x.max(0.0),
                "y": resolved.bounds.y.max(0.0),
                "width": resolved.bounds.width.max(1.0),
                "height": resolved.bounds.height.max(1.0),
                "scale": 1.0,
            }))
        } else {
            None
        };

        let ws_url = self.collector.active_page_websocket(session_id).await?;
        let mut cdp_params = json!({ "format": "png" });
        if let Some(clip) = clip {
            cdp_params["clip"] = clip;
        } else if params.full_page {
            cdp_params["captureBeyondViewport"] = json!(true);
        }
        let b64_png = capture_cdp_screenshot(&ws_url, cdp_params).await?;
        self.store
            .touch_session_activity(session_id, Some(&state.url))?;
        let meta = json!({
            "sessionId": session_id,
            "mimeType": "image/png",
            "url": state.url,
            "stateCursor": state_cursor(&state),
            "bytesBase64": b64_png.len(),
        });
        Ok((b64_png, meta))
    }

    async fn timed_step(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        step: &ActionStepParams,
        budget: Duration,
        initial: Option<(Arc<CurrentState>, Option<String>)>,
        handoff: Option<&mut tokio::sync::watch::Receiver<bool>>,
    ) -> Result<(Arc<CurrentState>, Option<String>)> {
        if let Some(rx) = &handoff {
            ensure!(!rx.has_changed().unwrap_or(true), "CONTROL_CHANGED");
            ensure!(!*rx.borrow(), "CONTROL_BUSY");
        }
        if step.action.eq_ignore_ascii_case("wait") {
            let params = step
                .wait
                .clone()
                .ok_or_else(|| anyhow::anyhow!("WAIT_PARAMS_REQUIRED"))?;
            return timeout(budget, async {
                let wait = self.wait_state(session_id, &params, initial);
                let (ready, state, ws) = if let Some(rx) = handoff {
                    tokio::select! {
                        biased;
                        _ = rx.changed() => bail!("CONTROL_CHANGED"),
                        result = wait => result?,
                    }
                } else {
                    wait.await?
                };
                ensure!(ready, "WAIT_TIMEOUT");
                Ok((state, ws))
            })
            .await
            .map_err(|_| anyhow::anyhow!("WAIT_TIMEOUT"))?;
        }
        let _permit = self.agent_permit(session_id).await?;
        if let Some(rx) = handoff {
            ensure!(!rx.has_changed().unwrap_or(true), "CONTROL_CHANGED");
        }
        let cached = initial.and_then(|(s, ws)| ws.map(|w| (s, w)));
        let deep = step
            .target
            .as_deref()
            .is_some_and(|id| id.starts_with("deep:"));
        let mut expanded;
        let step = if deep {
            expanded = step.clone();
            expanded.target = step.target.as_ref().map(|s| s[5..].to_string());
            &expanded
        } else {
            step
        };
        match timeout(budget, async {
            let run = Box::pin(self.execute_single_step(caller, session_id, step, cached));
            if deep {
                state_collector::extended_scan(run).await
            } else {
                run.await
            }
        })
        .await
        {
            Ok(Ok(bound)) => Ok(bound),
            result => {
                if let Ok(input) = self.input_for(session_id).await {
                    let _ = input.release_all().await;
                }
                result.map_err(|_| anyhow::anyhow!("ACTION_TIMEOUT"))?
            }
        }
    }

    // Hover listeners can move controls and click listeners can redirect focus.
    // Recheck the document-bound ID and the receiver before dispatching input.
    async fn confirm_receiver(
        &self,
        session_id: &str,
        ws: &str,
        target: &state_collector::ResolvedTarget,
        focused: bool,
    ) -> Result<()> {
        let started = Instant::now();
        let result = Box::pin(
            self.collector
                .confirm_receiver(session_id, ws, target, focused),
        )
        .await;
        self.metrics
            .full_collect
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.metrics.collect_us.fetch_add(
            started.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        result
    }

    async fn execute_single_step(
        &self,
        caller: &AgentTokenRecord,
        session_id: &str,
        step: &ActionStepParams,
        cached: Option<(Arc<CurrentState>, String)>,
    ) -> Result<(Arc<CurrentState>, Option<String>)> {
        // A batch snapshot is a read result, never an input authorization.
        let (current, ws) = self.refresh_bound(session_id).await?;
        if let Some((previous, old_ws)) = cached {
            ensure!(
                old_ws == ws && previous.active_tab_id == current.active_tab_id,
                "STALE_TARGET"
            );
        }
        let resolved;
        let step = if let Some(locator) = &step.locator {
            ensure!(step.target.is_none(), "LOCATOR_AND_TARGET_CONFLICT");
            resolved = ActionStepParams {
                target: Some(locator.resolve(&current)?),
                ..step.clone()
            };
            &resolved
        } else {
            step
        };
        let revision = step.target_revision.unwrap_or(current.target_revision);
        let input = self.input_for(session_id).await?;
        input.rebind(&ws).await?;
        let action = step.action.trim().to_ascii_lowercase();

        if matches!(action.as_str(), "open_tab" | "switch_tab" | "close_tab") {
            input.release_all().await?;
        }
        match action.as_str() {
            "scroll" => {
                let dy = step.delta_y.unwrap_or(480).clamp(-2000, 2000);
                self.collector.scroll(session_id, dy).await?;
            }
            "open_tab" => {
                ensure!(
                    current.tabs.len() < self.limits.tab_budget as usize,
                    "TAB_QUOTA"
                );
                let raw_url = step
                    .tab_url
                    .as_deref()
                    .or(step.value.as_deref())
                    .ok_or_else(|| anyhow::anyhow!("TAB_URL_REQUIRED"))?;
                let allowed_private = self
                    .store
                    .get_session(session_id)?
                    .map(|rec| self.effective_private_hosts(&rec))
                    .unwrap_or_default();
                let validated = validate_navigation_url_with_policy(
                    raw_url,
                    self.config.allow_private_network,
                    &allowed_private,
                )?;
                self.collector.open_tab(session_id, &validated).await?;
            }
            "switch_tab" => {
                let tab_id = step
                    .tab_id
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("TAB_ID_REQUIRED"))?;
                self.collector.activate_tab(session_id, tab_id).await?;
            }
            "close_tab" => {
                let tab_id = step
                    .tab_id
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("TAB_ID_REQUIRED"))?;
                self.collector.close_tab(session_id, tab_id).await?;
            }
            "accept_dialog" | "dismiss_dialog" => {
                let dialog_id = step
                    .dialog_id
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("DIALOG_ID_REQUIRED"))?;
                self.collector
                    .handle_native_dialog(
                        session_id,
                        dialog_id,
                        action == "accept_dialog",
                        step.value.as_deref(),
                    )
                    .await?;
            }
            "select" | "select_option" => {
                let target_ref = step
                    .target
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("TARGET_REQUIRED"))?;
                let value = step
                    .value
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("SELECT_VALUE_REQUIRED"))?;
                let target = self
                    .collector
                    .resolve_target_for_action(session_id, target_ref, revision)
                    .await?;
                let cx = (target.bounds.x + target.bounds.width / 2.0).round() as i32;
                let cy = (target.bounds.y + target.bounds.height / 2.0).round() as i32;
                match self
                    .collector
                    .select_option_probe(session_id, &target.path, value)
                    .await?
                {
                    DropdownSelectionProbe::NativeSelected => input.keep_alive().await,
                    DropdownSelectionProbe::NativeOptionNotFound => {
                        bail!("DROPDOWN_OPTION_NOT_FOUND")
                    }
                    DropdownSelectionProbe::CustomDropdown { is_text_input } => {
                        let mut seq = input.ledger_snapshot().await.last_sequence;
                        let mut next = || {
                            seq = seq.saturating_add(1);
                            seq
                        };
                        let res: Result<()> = async {
                            input.mouse_move(cx, cy, next()).await?;
                            input.mouse_click(0, 1, next()).await?;

                            input.keep_alive().await;
                            if let Some((ox, oy)) = self.wait_option(session_id, value, 180).await?
                            {
                                input.mouse_move(ox, oy, next()).await?;
                                input.mouse_click(0, 1, next()).await?;
                                return Ok(());
                            }
                            if is_text_input {
                                select_all_and_type(&input, value, &mut next).await?;

                                if let Some((ox, oy)) =
                                    self.wait_option(session_id, value, 180).await?
                                {
                                    input.mouse_move(ox, oy, next()).await?;
                                    input.mouse_click(0, 1, next()).await?;
                                } else {
                                    input.key_down(InputKey::Enter, next()).await?;
                                    input.key_up(InputKey::Enter, next()).await?;
                                }
                                return Ok(());
                            }

                            if let Some((ox, oy)) = self.wait_option(session_id, value, 220).await?
                            {
                                input.mouse_move(ox, oy, next()).await?;
                                input.mouse_click(0, 1, next()).await?;
                                return Ok(());
                            }
                            bail!("DROPDOWN_OPTION_NOT_FOUND")
                        }
                        .await;
                        if let Err(err) = res {
                            let _ = input.release_all().await;
                            return Err(err);
                        }
                    }
                    DropdownSelectionProbe::FallbackKeyboard => {
                        let mut seq = input.ledger_snapshot().await.last_sequence;
                        let mut next = || {
                            seq = seq.saturating_add(1);
                            seq
                        };
                        input.mouse_move(cx, cy, next()).await?;
                        input.mouse_click(0, 1, next()).await?;
                        select_all_and_type(&input, value, &mut next).await?;
                        input.key_down(InputKey::Enter, next()).await?;
                        input.key_up(InputKey::Enter, next()).await?;
                    }
                }
            }
            "click" | "click_target" | "double_click" | "right_click" | "hover" | "check"
            | "uncheck" | "clear" | "type" | "type_text" | "fill" | "press_key" | "drag"
            | "drag_target" | "swipe" | "mouse_down" | "mouse_up" | "drop" => {
                let target_ref = step
                    .target
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("TARGET_REQUIRED"))?;
                let target = self
                    .collector
                    .resolve_target_for_action(session_id, target_ref, revision)
                    .await?;
                let cx = ((target.bounds.x + target.bounds.width / 2.0).round() as i32).max(0);
                let cy = ((target.bounds.y + target.bounds.height / 2.0).round() as i32).max(0);
                let ledger = input.ledger_snapshot().await;
                let need_move =
                    (ledger.pointer_x, ledger.pointer_y) != (cx, cy) || ledger.last_sequence == 0;
                let mut seq = ledger.last_sequence;
                let mut next = || {
                    seq = seq.saturating_add(1);
                    seq
                };

                let exec: Result<()> = Box::pin(async {
                    match action.as_str() {
                        "hover" => {
                            glide(&input, (cx, cy), step.duration_ms.unwrap_or(80), &mut next)
                                .await?
                        }
                        "click" | "click_target" => {
                            // A redundant mouseMoved can wait for a compositor frame.
                            // A press already carries the exact ledger coordinates.
                            if need_move {
                                glide(&input, (cx, cy), step.duration_ms.unwrap_or(64), &mut next)
                                    .await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 1, next()).await?;
                        }
                        "double_click" => {
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 2, next()).await?;
                        }
                        "right_click" => {
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(2, 1, next()).await?;
                        }
                        "check" => {
                            if target.checked != Some(true) {
                                if need_move {
                                    input.mouse_move(cx, cy, next()).await?;
                                    self.confirm_receiver(session_id, &ws, &target, false)
                                        .await?;
                                }
                                input.mouse_click(0, 1, next()).await?;
                            }
                        }
                        "uncheck" => {
                            if target.checked != Some(false) {
                                if need_move {
                                    input.mouse_move(cx, cy, next()).await?;
                                    self.confirm_receiver(session_id, &ws, &target, false)
                                        .await?;
                                }
                                input.mouse_click(0, 1, next()).await?;
                            }
                        }
                        "clear" => {
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 1, next()).await?;
                            self.confirm_receiver(session_id, &ws, &target, true)
                                .await?;
                            input.select_all(next()).await?;
                            input.key_down(InputKey::Backspace, next()).await?;
                            input.key_up(InputKey::Backspace, next()).await?;
                        }
                        "type" | "type_text" => {
                            let resolved_secret;
                            let text: &str = if let Some(cred_ref) = step
                                .value_ref
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                resolved_secret = self.resolve_credential_for_url(
                                    caller,
                                    cred_ref,
                                    &current.url,
                                )?;
                                &resolved_secret
                            } else {
                                step.value
                                    .as_deref()
                                    .filter(|v| !v.is_empty())
                                    .ok_or_else(|| anyhow::anyhow!("TEXT_VALUE_REQUIRED"))?
                            };
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 1, next()).await?;
                            self.confirm_receiver(session_id, &ws, &target, true)
                                .await?;
                            input.insert_text(text, next()).await?;
                        }
                        "fill" => {
                            let resolved_secret;
                            let text: &str = if let Some(cred_ref) = step
                                .value_ref
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                resolved_secret = self.resolve_credential_for_url(
                                    caller,
                                    cred_ref,
                                    &current.url,
                                )?;
                                &resolved_secret
                            } else {
                                step.value
                                    .as_deref()
                                    .filter(|v| !v.is_empty())
                                    .ok_or_else(|| anyhow::anyhow!("TEXT_VALUE_REQUIRED"))?
                            };
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 1, next()).await?;
                            self.confirm_receiver(session_id, &ws, &target, true)
                                .await?;
                            select_all_and_type(&input, text, &mut next).await?;
                        }
                        "press_key" => {
                            let key = parse_input_key(
                                step.key
                                    .as_deref()
                                    .or(step.value.as_deref())
                                    .ok_or_else(|| anyhow::anyhow!("KEY_REQUIRED"))?,
                            )?;
                            if need_move {
                                input.mouse_move(cx, cy, next()).await?;
                                self.confirm_receiver(session_id, &ws, &target, false)
                                    .await?;
                            }
                            input.mouse_click(0, 1, next()).await?;
                            input.key_down(key.clone(), next()).await?;
                            input.key_up(key, next()).await?;
                        }
                        "mouse_down" => {
                            let btn = step.button.unwrap_or(0);
                            input.mouse_move(cx, cy, next()).await?;
                            self.confirm_receiver(session_id, &ws, &target, false)
                                .await?;
                            input.mouse_down(btn, next()).await?;
                        }
                        "mouse_up" | "drop" => {
                            let btn = step.button.unwrap_or(0);
                            input.mouse_move(cx, cy, next()).await?;
                            self.confirm_receiver(session_id, &ws, &target, false)
                                .await?;
                            input.mouse_up(btn, next()).await?;
                        }
                        "drag" | "drag_target" => {
                            let (end_x, end_y) = if let Some(end_ref) = step.end_target.as_deref() {
                                let dest = self
                                    .collector
                                    .resolve_target_for_action(session_id, end_ref, revision)
                                    .await?;
                                (
                                    (dest.bounds.x + dest.bounds.width / 2.0).round() as i32,
                                    (dest.bounds.y + dest.bounds.height / 2.0).round() as i32,
                                )
                            } else {
                                let dx = step.delta_x.unwrap_or(0).clamp(-4000, 4000);
                                let dy = step.delta_y.unwrap_or(0).clamp(-4000, 4000);
                                ((cx + dx).max(0), (cy + dy).max(0))
                            };
                            let duration = step.duration_ms.unwrap_or(240).clamp(80, 5000);
                            glide(&input, (cx, cy), 48, &mut next).await?;
                            self.confirm_receiver(session_id, &ws, &target, false)
                                .await?;
                            input.mouse_down(0, next()).await?;
                            if (cx, cy) == (end_x, end_y) {
                                let mut rem = u64::from(duration);
                                while rem > 0 {
                                    let slice = rem.min(250);
                                    tokio::time::sleep(Duration::from_millis(slice)).await;
                                    rem -= slice;
                                    input.keep_alive().await;
                                }
                            } else {
                                glide(&input, (end_x, end_y), duration, &mut next).await?;
                            }
                            input.mouse_up(0, next()).await?;
                        }
                        "swipe" => {
                            let dx = step.delta_x.unwrap_or(0).clamp(-4000, 4000);
                            let dy = step.delta_y.unwrap_or(0).clamp(-4000, 4000);
                            let end_x = (cx + dx).max(0);
                            let end_y = (cy + dy).max(0);
                            let duration = step.duration_ms.unwrap_or(240).clamp(80, 5000);
                            let step_ms = u64::from(duration / 8);
                            input.touch_start(cx, cy, next()).await?;
                            for i in 1..=8_i32 {
                                let mx = cx + (end_x - cx) * i / 8;
                                let my = cy + (end_y - cy) * i / 8;
                                input.touch_move(mx, my, next()).await?;
                                if step_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(step_ms)).await;
                                }
                                input.keep_alive().await;
                            }
                            input.touch_end(next()).await?;
                        }
                        _ => bail!("ACTION_UNSUPPORTED"),
                    }
                    Ok(())
                })
                .await;
                if let Err(error) = exec {
                    let _ = input.release_all().await;
                    return Err(error);
                }
            }
            _ => bail!("ACTION_UNSUPPORTED"),
        }

        if matches!(action.as_str(), "open_tab" | "switch_tab" | "close_tab") {
            if let Some(live) = self.live.lock().await.get(session_id) {
                live.tabs_changed.send_replace(());
            }
        }
        let (fresh, fresh_ws) = self.refresh_bound(session_id).await?;
        Ok((fresh, Some(fresh_ws)))
    }
}

async fn glide(
    input: &CdpDesktopInput,
    end: (i32, i32),
    ms: u32,
    next: &mut impl FnMut() -> u64,
) -> Result<()> {
    let l = input.ledger_snapshot().await;
    let start = (l.pointer_x, l.pointer_y);
    if start == end || ms == 0 {
        return input.mouse_move(end.0, end.1, next()).await;
    }
    let span = Duration::from_millis(ms.min(5000).into());
    let begin = Instant::now();
    let mut last = start;
    loop {
        tokio::time::sleep(Duration::from_millis(10).min(span.saturating_sub(begin.elapsed())))
            .await;
        let t = begin.elapsed().as_secs_f64() / span.as_secs_f64();
        if t >= 1. {
            return input.mouse_move(end.0, end.1, next()).await;
        }
        let f = t * t * (3. - 2. * t);
        let axis = |a: i32, b: i32| (a as f64 + (b as f64 - a as f64) * f).round() as i32;
        let p = (axis(start.0, end.0), axis(start.1, end.1));
        if p != last && p != end {
            input.mouse_move(p.0, p.1, next()).await?;
            last = p;
        }
    }
}

async fn wait_or_change(events: &mut Option<tokio::sync::watch::Receiver<()>>, delay: Duration) {
    let start = Instant::now();
    if let Some(rx) = events {
        match timeout(delay, rx.changed()).await {
            Err(_) => return,
            Ok(Ok(())) => {
                // Coalesce event bursts so a rapidly changing title cannot busy-loop.
                tokio::time::sleep(
                    delay
                        .min(Duration::from_millis(5))
                        .saturating_sub(start.elapsed()),
                )
                .await;
                rx.borrow_and_update();
                return;
            }
            Ok(Err(_)) => *events = None,
        }
    }
    tokio::time::sleep(delay.saturating_sub(start.elapsed())).await;
}

fn poll_delay(elapsed: Duration) -> Duration {
    Duration::from_millis(match elapsed.as_millis() {
        0..=30 => 10,
        31..=199 => 25,
        200..=999 => 75,
        1000..=4999 => 200,
        5000..=29999 => 500,
        _ => 1000,
    })
}

async fn select_all_and_type<F: FnMut() -> u64>(
    input: &CdpDesktopInput,
    text: &str,
    next: &mut F,
) -> Result<()> {
    input.select_all(next()).await?;
    input.insert_text(text, next()).await?;
    Ok(())
}

pub(super) fn parse_input_key(raw: &str) -> Result<InputKey> {
    match raw {
        "Enter" => Ok(InputKey::Enter),
        "Tab" => Ok(InputKey::Tab),
        "Escape" => Ok(InputKey::Escape),
        "Backspace" => Ok(InputKey::Backspace),
        "Delete" => Ok(InputKey::Delete),
        "ArrowUp" => Ok(InputKey::ArrowUp),
        "ArrowDown" => Ok(InputKey::ArrowDown),
        "ArrowLeft" => Ok(InputKey::ArrowLeft),
        "ArrowRight" => Ok(InputKey::ArrowRight),
        "Shift" => Ok(InputKey::Shift),
        "Control" => Ok(InputKey::Control),
        "Alt" => Ok(InputKey::Alt),
        "Meta" => Ok(InputKey::Meta),
        "Home" => Ok(InputKey::Home),
        "End" => Ok(InputKey::End),
        "PageUp" => Ok(InputKey::PageUp),
        "PageDown" => Ok(InputKey::PageDown),
        "Insert" => Ok(InputKey::Insert),
        "Space" => Ok(InputKey::Character(" ".to_owned())),
        "F1" => Ok(InputKey::F1),
        "F2" => Ok(InputKey::F2),
        "F3" => Ok(InputKey::F3),
        "F4" => Ok(InputKey::F4),
        "F5" => Ok(InputKey::F5),
        "F6" => Ok(InputKey::F6),
        "F7" => Ok(InputKey::F7),
        "F8" => Ok(InputKey::F8),
        "F9" => Ok(InputKey::F9),
        "F10" => Ok(InputKey::F10),
        "F11" => Ok(InputKey::F11),
        "F12" => Ok(InputKey::F12),
        single if single.chars().count() == 1 => Ok(InputKey::Character(single.to_owned())),
        _ => bail!("KEY_UNSUPPORTED"),
    }
}

pub(super) fn state_cursor(state: &CurrentState) -> String {
    format!(
        "{}:{}:{}",
        state.state_version, state.target_revision, state.content_hash
    )
}

fn target_matches_query(target: &state_collector::InteractiveTarget, lower_query: &str) -> bool {
    target.element_id.to_ascii_lowercase().contains(lower_query)
        || target.role.to_ascii_lowercase().contains(lower_query)
        || target
            .name
            .as_deref()
            .is_some_and(|n| n.to_ascii_lowercase().contains(lower_query))
        || (!target.sensitive
            && target
                .value
                .as_deref()
                .is_some_and(|v| v.to_ascii_lowercase().contains(lower_query)))
        || target
            .control_type
            .as_deref()
            .is_some_and(|c| c.to_ascii_lowercase().contains(lower_query))
}

fn compact_tree_payload(state: &CurrentState) -> Value {
    let mut text_parts: Vec<&str> = Vec::new();
    let title = state.title.trim();
    if !title.is_empty() {
        text_parts.push(title);
    }
    for target in &state.targets {
        if target.visible && !target.sensitive {
            if let Some(name) = target
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if text_parts.last().copied() != Some(name) {
                    text_parts.push(name);
                }
            }
            if let Some(val) = target
                .value
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if text_parts.last().copied() != Some(val) {
                    text_parts.push(val);
                }
            }
        }
    }
    let mut visible_text = text_parts.join(" · ");
    if visible_text.len() > 1_000 {
        visible_text.truncate(visible_text.floor_char_boundary(1_000));
    }
    json!({
        "url": state.url,
        "title": state.title,
        "documentReadyState": state.document_ready_state,
        "visibleTextSummary": visible_text,
        "activeTabId": state.active_tab_id,
        "tabs": state.tabs,
        "nativeDialogs": state.native_dialogs,
        "targets": state.targets,
    })
}

async fn capture_cdp_screenshot(ws_url: &str, params: Value) -> Result<String> {
    let (mut socket, _) = timeout(
        Duration::from_secs(3),
        tokio_tungstenite::connect_async_with_config(ws_url, None, true),
    )
    .await
    .map_err(|_| anyhow::anyhow!("CDP_SCREENSHOT_CONNECT_TIMEOUT"))??;
    let payload = json!({
        "id": 901,
        "method": "Page.captureScreenshot",
        "params": params,
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    tokio::time::timeout_at(deadline, socket.send(Message::Text(payload.to_string())))
        .await
        .map_err(|_| anyhow::anyhow!("CDP_SCREENSHOT_TIMEOUT"))??;
    while let Some(msg) = tokio::time::timeout_at(deadline, socket.next())
        .await
        .map_err(|_| anyhow::anyhow!("CDP_SCREENSHOT_TIMEOUT"))?
    {
        let text = match msg? {
            Message::Text(text) => text,
            Message::Close(_) => break,
            _ => continue,
        };
        let value: Value = serde_json::from_str(&text)?;
        if value.get("id").and_then(Value::as_i64) != Some(901) {
            continue;
        }
        if let Some(err) = value.get("error") {
            bail!("CDP_SCREENSHOT_FAILED: {err}");
        }
        let data = value
            .pointer("/result/data")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("CDP_SCREENSHOT_EMPTY"))?;
        return Ok(data.to_owned());
    }
    bail!("CDP_SCREENSHOT_CLOSED")
}

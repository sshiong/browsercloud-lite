//! One model turn. Run actions against fresh targets and project the final
//! observation directly, without another browser round trip.
use super::*;
use crate::security::hex_encode;
use ring::digest::{Context as DigestContext, SHA256};
use state_collector::{InteractiveTarget, StateQuality};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Locator {
    pub role: String,
    pub name: String,
}
impl Locator {
    pub(super) fn resolve(&self, state: &CurrentState) -> Result<String> {
        let role = self.role.trim();
        let name = self.name.trim();
        ensure!(!name.is_empty() && !role.is_empty(), "LOCATOR_INVALID");
        ensure!(
            state.quality == StateQuality::Complete,
            "LOCATOR_SNAPSHOT_INCOMPLETE"
        );
        let mut matches = state.targets.iter().filter(|t| {
            !t.sensitive
                && t.role.eq_ignore_ascii_case(role)
                && t.name.as_deref().map(str::trim) == Some(name)
                && (t.visible || t.visibility_reason.as_deref() == Some("OUTSIDE_VIEWPORT"))
        });
        let found = matches.next().context("LOCATOR_NOT_FOUND")?;
        ensure!(matches.next().is_none(), "LOCATOR_AMBIGUOUS");
        ensure!(
            found.interactive && found.enabled && !found.occluded,
            "LOCATOR_NOT_ACTIONABLE"
        );
        Ok(found.element_id.clone())
    }
}

#[derive(Serialize, Deserialize)]
pub struct Turn {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    brief: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    visible_only: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    omit_values: bool,
    #[serde(default)]
    steps: Vec<ActionStepParams>,
    since_cursor: Option<String>,
    max_duration_ms: Option<u64>,
    limit: Option<usize>,
    query: Option<String>,
}

fn trim(text: &str) -> &str {
    &text[..text.floor_char_boundary(text.len().min(160))]
}

fn item(t: &InteractiveTarget, omit_values: bool) -> Value {
    let mut v = json!({"id":t.element_id,"role":t.role});
    if t.sensitive {
        v["sensitive"] = json!(true);
    } else {
        for (key, text) in [("name", &t.name), ("value", &t.value)] {
            if omit_values && key == "value" {
                continue;
            }
            if let Some(text) = text.as_deref().filter(|s| !s.is_empty()) {
                v[key] = json!(trim(text));
                if text.len() > 160 {
                    v["clipped"] = json!(true);
                }
            }
        }
    }
    for (key, on) in [
        ("disabled", !t.enabled),
        ("offscreen", !t.in_viewport),
        ("blocked", t.occluded || !t.interactive),
        ("focused", t.focused),
    ] {
        if on {
            v[key] = json!(true);
        }
    }
    if let Some(b) = t.checked {
        v["checked"] = json!(b);
    }
    if let Some(b) = t.selected {
        v["selected"] = json!(b);
    }
    v
}

struct Filter {
    visible_only: bool,
    omit_values: bool,
    query: String,
    limit: usize,
}
impl Filter {
    fn cursor(&self, s: &CurrentState) -> String {
        let mut h = DigestContext::new(&SHA256);
        h.update(s.session_id.as_bytes());
        h.update(actions::state_cursor(s).as_bytes());
        h.update(&[self.limit as u8]);
        if self.visible_only || self.omit_values {
            h.update(&[255, self.visible_only as u8, self.omit_values as u8]);
        }
        h.update(self.query.as_bytes());
        hex_encode(&h.finish().as_ref()[..16])
    }
    fn targets(&self, s: &CurrentState) -> (Vec<Value>, bool) {
        let mut targets: Vec<_> = s
            .targets
            .iter()
            .filter(|t| {
                (if self.visible_only {
                    t.visible && t.in_viewport && !t.occluded
                } else {
                    t.visible || t.visibility_reason.as_deref() == Some("OUTSIDE_VIEWPORT")
                }) && (self.query.is_empty()
                    || t.role.to_lowercase().contains(&self.query)
                    || (!t.sensitive
                        && t.name
                            .as_deref()
                            .is_some_and(|n| n.to_lowercase().contains(&self.query))))
            })
            .collect();
        targets.sort_by_key(|t| {
            let (x, y) = t
                .bounds
                .as_ref()
                .map(|b| (b.x as i32, b.y as i32))
                .unwrap_or_default();
            (!t.focused, !t.in_viewport, y, x)
        });
        let mut targets = targets.into_iter();
        let items = targets
            .by_ref()
            .take(self.limit)
            .map(|t| item(t, self.omit_values))
            .collect();
        (
            items,
            targets.next().is_some() || s.quality != StateQuality::Complete,
        )
    }
    fn view(
        &self,
        state: &CurrentState,
        previous: Option<&CurrentState>,
        requested: bool,
    ) -> Value {
        let (mut items, more) = self.targets(state);
        let origin = reqwest::Url::parse(&state.url)
            .ok()
            .map(|u| u.origin().ascii_serialization());
        let mut view = json!({"cursor":self.cursor(state),"title":trim(&state.title),
            "origin":origin,"more":more,"mode":"full"});
        if let Some(before) = previous.filter(|s| s.active_tab_id == state.active_tab_id) {
            let (old, _) = self.targets(before);
            let mut map: BTreeMap<_, _> =
                old.iter().map(|v| (v["id"].as_str().unwrap(), v)).collect();
            items.retain(|v| map.remove(v["id"].as_str().unwrap()) != Some(v));
            view["mode"] = json!("diff");
            if !map.is_empty() {
                view["removed"] = json!(map.keys().collect::<Vec<_>>());
            }
        } else if requested {
            view["reset"] = json!(true);
        }
        view["items"] = Value::Array(items);
        view
    }
}

// Only transform the final projection. Diff comparison, redaction and IDs
// stay identical. No value can shift into the name slot of an unnamed control.
fn brief(mut result: Value) -> Value {
    let view = &mut result["view"];
    let mode = if view["mode"] == "diff" {
        "diff"
    } else {
        "full"
    };
    let mut rows = Vec::new();
    if let Value::Array(items) = view["items"].take() {
        for item in items {
            let Value::Object(mut fields) = item else {
                unreachable!()
            };
            let mut row = vec![fields.remove("id").unwrap(), fields.remove("role").unwrap()];
            let name = fields.remove("name");
            if name.is_some() || !fields.is_empty() {
                row.push(name.unwrap_or(Value::Null));
            }
            if !fields.is_empty() {
                row.push(Value::Object(fields));
            }
            rows.push(Value::Array(row));
        }
    }
    let mut out = json!({"title":view["title"],"origin":view["origin"],"cursor":view["cursor"]});
    if !rows.is_empty() || mode == "full" {
        out[mode] = Value::Array(rows);
    }
    for key in ["more", "reset", "removed"] {
        if let Some(value) = view.get(key).filter(|v| **v != false) {
            out[key] = value.clone();
        }
    }
    out["completed"] = result["completed"].take();
    out["succeeded"] = result["succeeded"].take();
    if let Some(failed) = result.get_mut("failed") {
        out["failed"] = failed.take();
    }
    out
}

impl LiteRuntime {
    pub async fn turn(&self, caller: &AgentTokenRecord, id: &str, params: Turn) -> Result<Value> {
        let before = Instant::now();
        let filter = Filter {
            visible_only: params.visible_only,
            omit_values: params.omit_values,
            limit: params.limit.unwrap_or(30),
            query: params.query.unwrap_or_default().to_lowercase(),
        };
        ensure!(
            (1..=100).contains(&filter.limit) && filter.query.len() <= 256,
            "TURN_FILTER_INVALID"
        );
        let record = self.require_owned_session(caller, id)?;
        // Hold the baseline through a long batch even if it evicts the ring entry.
        let previous = if let Some(cursor) = &params.since_cursor {
            self.live.lock().await.get(id).and_then(|s| {
                s.last_states
                    .iter()
                    .find(|state| filter.cursor(state) == *cursor)
                    .cloned()
            })
        } else {
            None
        };
        let (outcomes, state) = if params.steps.is_empty() {
            let _active = self.begin_active_op(id);
            self.ensure_running(&record).await?;
            let state = self.refresh_state(id).await?;
            self.store.touch_session_activity(id, Some(&state.url))?;
            (vec![], state)
        } else {
            let mut steps = params.steps;
            for step in &mut steps {
                if step.duration_ms.is_none()
                    && matches!(
                        step.action.to_ascii_lowercase().as_str(),
                        "click" | "click_target" | "hover"
                    )
                {
                    step.duration_ms = Some(0);
                }
            }
            let (outcomes, state, _, _) = self
                .run_steps(
                    caller,
                    id,
                    ActBatchParams {
                        steps,
                        stop_on_error: true,
                        max_duration_ms: params.max_duration_ms,
                    },
                )
                .await?;
            (outcomes, state)
        };
        let failed = outcomes.iter().find(|s| s.status != "SUCCEEDED");
        let mut result = json!({"succeeded":failed.is_none(),
            "completed":outcomes.len()-usize::from(failed.is_some()),
            "view":filter.view(&state,previous.as_deref(),params.since_cursor.is_some()),
            "durationMs":before.elapsed().as_millis()});
        if let Some(step) = failed {
            let reason = step.error.as_deref().unwrap_or_default();
            let code = match reason {
                "target revision is stale"
                | "target reference is stale, unknown, or not actionable" => "STALE_TARGET",
                "target is occluded" => "TARGET_OCCLUDED",
                "target is not enabled" => "TARGET_DISABLED",
                "target is not visible" => "TARGET_HIDDEN",
                "target is outside viewport" => "OUTSIDE_VIEWPORT",
                "target bounds are not actionable" => "TARGET_NOT_ACTIONABLE",
                s if !s.is_empty()
                    && s.len() <= 80
                    && s.bytes().all(|b| b.is_ascii_uppercase() || b == b'_') =>
                {
                    s
                }
                _ => "STEP_FAILED",
            };
            result["failed"] =
                json!({"index":step.index,"code":code,"durationMs":step.duration_ms});
        }
        Ok(if params.brief { brief(result) } else { result })
    }
}

//! Native Rust MCP Streamable HTTP (JSON-RPC 2.0) and converged catalog for L0 Lite.

use crate::rest::authorize;
pub use crate::rest::build_router;
use crate::runtime::replay::Keyed;
use crate::runtime::{
    ActBatchParams, ActionStepParams, CloseSessionParams, CreateSessionParams, IntranetAuthMode,
    LiteRuntime, ObserveParams, OpenProfileParams, ProfileOpParams, ScreenshotParams, WaitParams,
};
use crate::store::AgentTokenRecord;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

// ---------- Native Rust MCP Streamable HTTP (JSON-RPC 2.0) ----------

#[derive(Deserialize)]
pub(crate) struct JsonRpcRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

pub(crate) async fn handle_mcp(
    State(rt): State<Arc<LiteRuntime>>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    rt.metrics.mcp_calls_total.fetch_add(1, Ordering::Relaxed);
    let caller = match authorize(&rt, &headers, "mcp") {
        Ok(c) => c,
        Err(resp) => return resp.into_response(),
    };
    if req.jsonrpc != "2.0" {
        return Json(rpc_error(req.id, -32600, "Invalid JSON-RPC version")).into_response();
    }
    match req.method.as_str() {
        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
        "ping" => Json(rpc_ok(req.id, json!({}))).into_response(),
        "initialize" => Json(rpc_ok(
            req.id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": {
                    "name": "agent-browser-cloud-lite",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }),
        ))
        .into_response(),
        "tools/list" => {
            Json(rpc_ok(req.id, json!({ "tools": mcp_tool_catalog() }))).into_response()
        }
        "tools/call" => {
            let name = req
                .params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let arguments = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match dispatch_mcp_tool(&rt, &caller, name, arguments, &req.params["_meta"]).await {
                Ok(content) => Json(rpc_ok(req.id, content)).into_response(),
                Err(error) => Json(rpc_ok(
                    req.id,
                    json!({
                        "isError": true,
                        "content": [{ "type": "text", "text": error.to_string() }]
                    }),
                ))
                .into_response(),
            }
        }
        _ => Json(rpc_error(req.id, -32601, "Method not found")).into_response(),
    }
}

fn rpc_ok(id: Option<Value>, result: Value) -> Value {
    let mut reply = json!({"jsonrpc":"2.0","id":id});
    reply["result"] = result;
    reply
}

fn rpc_error(id: Option<Value>, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": { "code": code, "message": message },
    })
}

pub(crate) fn tool_payload(payload: Value, meta: &Value) -> Value {
    let mode = meta["browsercloud.dev/result"].as_str();
    let mut result = json!({"content":[]});
    if mode != Some("structured") {
        result["content"] = json!([{"type":"text","text":payload.to_string()}]);
    }
    if mode != Some("text") {
        result["structuredContent"] = payload;
    }
    result
}

async fn dispatch_mcp_tool(
    rt: &Arc<LiteRuntime>,
    caller: &AgentTokenRecord,
    name: &str,
    args: Value,
    meta: &Value,
) -> anyhow::Result<Value> {
    let json_text = |v| tool_payload(v, meta);
    let require_session_id = |v: &Value| -> anyhow::Result<String> {
        v.get("session_id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| anyhow::anyhow!("SESSION_ID_REQUIRED"))
    };

    match name {
        "browser_create" => {
            let params: Keyed<CreateSessionParams> = serde_json::from_value(args)?;
            Ok(json_text(
                crate::runtime::replay::create(rt.clone(), caller.clone(), params).await?,
            ))
        }
        "browser_list" => {
            let include_closed = args
                .get("include_closed")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Ok(json_text(rt.list_sessions(caller, include_closed).await?))
        }
        "browser_navigate" => {
            let session_id = require_session_id(&args)?;
            let url = args
                .get("url")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("URL_REQUIRED"))?;
            Ok(json_text(rt.navigate(caller, &session_id, url).await?))
        }
        "browser_observe" => {
            let session_id = require_session_id(&args)?;
            let params: ObserveParams = serde_json::from_value(args)?;
            Ok(json_text(rt.observe(caller, &session_id, params).await?))
        }
        "browser_act" => {
            let id = require_session_id(&args)?;
            let params: Keyed<ActionStepParams> = serde_json::from_value(args)?;
            Ok(json_text(
                params
                    .run(rt, caller, &id, "act", |p| rt.act(caller, &id, p))
                    .await?,
            ))
        }
        "browser_turn" => {
            let id = require_session_id(&args)?;
            let params: Keyed<crate::runtime::turn::Turn> = serde_json::from_value(args)?;
            Ok(json_text(
                params
                    .run(rt, caller, &id, "turn", |p| rt.turn(caller, &id, p))
                    .await?,
            ))
        }
        "browser_act_batch" => {
            let id = require_session_id(&args)?;
            let params: Keyed<ActBatchParams> = serde_json::from_value(args)?;
            Ok(json_text(
                params
                    .run(rt, caller, &id, "act_batch", |p| {
                        rt.act_batch(caller, &id, p)
                    })
                    .await?,
            ))
        }
        "browser_wait" => {
            let session_id = require_session_id(&args)?;
            let params: WaitParams = serde_json::from_value(args)?;
            Ok(json_text(rt.wait(caller, &session_id, params).await?))
        }
        "browser_screenshot" => {
            let session_id = require_session_id(&args)?;
            let params: ScreenshotParams = serde_json::from_value(args)?;
            let (b64_png, meta) = rt.screenshot(caller, &session_id, params).await?;
            Ok(json!({
                "content": [
                    { "type": "image", "data": b64_png, "mimeType": "image/png" },
                    { "type": "text", "text": serde_json::to_string(&meta).unwrap_or_default() }
                ],
                "structuredContent": meta,
            }))
        }
        "browser_profile" => {
            let action = args
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or_default();
            match action {
                "list_profiles" => Ok(json_text(rt.list_profiles(caller)?)),
                "open" => {
                    let profile_id = args
                        .get("profile_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("PROFILE_ID_REQUIRED"))?;
                    let params: OpenProfileParams =
                        serde_json::from_value(args.clone()).unwrap_or(OpenProfileParams {
                            name: None,
                            proxy_url: None,
                            start_url: None,
                            allowed_private_hosts: Vec::new(),
                            idle_timeout_seconds: None,
                            start: true,
                        });
                    Ok(json_text(
                        rt.open_profile(caller, profile_id, params).await?,
                    ))
                }
                "grant" => {
                    let profile_id = args
                        .get("profile_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("PROFILE_ID_REQUIRED"))?;
                    let agent_id = args
                        .get("agent_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("AGENT_ID_REQUIRED"))?;
                    Ok(json_text(rt.grant_profile(caller, profile_id, agent_id)?))
                }
                "revoke" => {
                    let profile_id = args
                        .get("profile_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("PROFILE_ID_REQUIRED"))?;
                    let agent_id = args
                        .get("agent_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("AGENT_ID_REQUIRED"))?;
                    Ok(json_text(
                        rt.revoke_profile_grant(caller, profile_id, agent_id)?,
                    ))
                }
                "authorize_private_host" => {
                    let session_id = require_session_id(&args)?;
                    let mut hosts: Vec<String> = args
                        .get("hosts")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToOwned::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    if let Some(h) = args.get("host").and_then(Value::as_str) {
                        hosts.push(h.to_owned());
                    }
                    let mode = match args.get("mode").and_then(Value::as_str) {
                        Some("permanent") => IntranetAuthMode::Permanent,
                        Some("once") | None => IntranetAuthMode::Once,
                        Some(_) => anyhow::bail!("INTRANET_AUTH_MODE_INVALID"),
                    };
                    let ttl_seconds = args.get("ttl_seconds").and_then(Value::as_u64);
                    Ok(json_text(
                        rt.authorize_session_private_hosts(
                            caller,
                            &session_id,
                            &hosts,
                            mode,
                            ttl_seconds,
                        )
                        .await?,
                    ))
                }
                "revoke_private_host" => {
                    let session_id = require_session_id(&args)?;
                    let mut hosts: Vec<String> = args
                        .get("hosts")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToOwned::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    if let Some(h) = args.get("host").and_then(Value::as_str) {
                        hosts.push(h.to_owned());
                    }
                    let mode = match args.get("mode").and_then(Value::as_str) {
                        Some("permanent") => Some(IntranetAuthMode::Permanent),
                        Some("once") => Some(IntranetAuthMode::Once),
                        None => None,
                        Some(_) => anyhow::bail!("INTRANET_AUTH_MODE_INVALID"),
                    };
                    Ok(json_text(
                        rt.revoke_session_private_hosts(caller, &session_id, &hosts, mode)
                            .await?,
                    ))
                }
                _ => {
                    let session_id = require_session_id(&args)?;
                    let params: ProfileOpParams = serde_json::from_value(args)?;
                    Ok(json_text(rt.profile_op(caller, &session_id, params).await?))
                }
            }
        }
        "browser_close" => {
            let session_id = require_session_id(&args)?;
            let params: CloseSessionParams = serde_json::from_value(args)?;
            Ok(json_text(
                rt.close_session(caller, &session_id, params).await?,
            ))
        }
        _ => anyhow::bail!("TOOL_NOT_FOUND"),
    }
}

/// Converged 10-tool MCP catalog (Section 6.3).
pub fn mcp_tool_catalog() -> Vec<Value> {
    vec![
        json!({
            "name": "browser_create",
            "description": "Create/start an isolated Chromium session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "idempotency_key": { "type": "string", "pattern": "^[A-Za-z0-9_.:-]{1,128}$" },
                    "profile_id": { "type": "string" },
                    "proxy_url": { "type": "string", "description": "cred_... ref or admin proxy URL" },
                    "start_url": { "type": "string" },
                    "isolation_mode": {
                        "type": "string",
                        "enum": ["process","context"],
                        "default": "process"
                    },
                    "allowed_private_hosts": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Intranet host/CIDR allowlist"
                    },
                    "idle_timeout_seconds": { "type": "integer", "minimum": 30, "maximum": 86400 },
                    "start": { "type": "boolean", "default": true }
                }
            }
        }),
        json!({
            "name": "browser_list",
            "description": "List sessions owned by this token.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "include_closed": { "type": "boolean", "default": false }
                }
            }
        }),
        json!({
            "name": "browser_navigate",
            "description": "Navigate active tab to an HTTP(S) URL (auto-wakes).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "url"],
                "properties": {
                    "session_id": { "type": "string" },
                    "url": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "browser_observe",
            "description": "Observe page state (prefer browser_turn with brief:true for fewer tokens).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "mode": { "type": "string", "enum": ["tree", "find", "inspect", "diff", "tabs","region","deep_find"], "default": "tree" },
                    "query": { "type": "string" },
                    "roles": { "type": "array", "items": { "type": "string" } },
                    "include_hidden": { "type": "boolean", "default": false },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100 },
                    "element_ids": { "type": "array", "items": { "type": "string" } },
                    "since_state_version": { "type": "integer" },
                    "since_cursor": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "browser_act",
            "description": "Execute one action (auto-scrolls offscreen targets). Prefer browser_turn for multi-step flows.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "action"],
                "properties": {
                    "idempotency_key": { "type": "string", "pattern": "^[A-Za-z0-9_.:-]{1,128}$" },
                    "session_id": { "type": "string" },
                    "action": { "type": "string" },
                    "target": { "type": "string" },
                    "target_revision": { "type": "integer" },
                    "end_target": { "type": "string" },
                    "value": { "type": "string" },
                    "value_ref": { "type": "string" },
                    "key": { "type": "string" },
                    "button": { "type": "integer" },
                    "delta_x": { "type": "integer" },
                    "delta_y": { "type": "integer" },
                    "duration_ms": { "type": "integer" },
                    "tab_id": { "type": "string" },
                    "tab_url": { "type": "string" },
                    "dialog_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "browser_act_batch",
            "description": "Execute 1-20 actions in order. Put wait params in step.wait.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id", "steps"],
                "properties": {
                    "idempotency_key": { "type": "string", "pattern": "^[A-Za-z0-9_.:-]{1,128}$" },
                    "session_id": { "type": "string" },
                    "steps": { "type": "array", "minItems": 1, "maxItems": 20, "items": { "type": "object" } },
                    "stop_on_error": { "type": "boolean", "default": true },
                    "max_duration_ms": { "type": "integer", "minimum": 1000, "maximum": 180000 }
                }
            }
        }),
        json!({
            "name": "browser_wait",
            "description": "Wait for element, DOM quiet, state stability, visual stability, or app condition.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "mode": { "type": "string", "enum": ["element_ready", "dom_quiet", "state_stable", "visual_stable", "app_condition"], "default": "element_ready" },
                    "target": { "type": "string" },
                    "text": { "type": "string" },
                    "url_contains": { "type": "string" },
                    "title_contains": { "type": "string" },
                    "stable_frames": { "type": "integer", "minimum": 2, "maximum": 5 },
                    "timeout_ms": { "type": "integer", "default": 300000, "minimum": 100, "maximum": 900000 }
                }
            }
        }),
        json!({
            "name": "browser_screenshot",
            "description": "Capture PNG screenshot (viewport, full_page, or target).",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "target": { "type": "string" },
                    "full_page": { "type": "boolean", "default": false }
                }
            }
        }),
        json!({
            "name": "browser_profile",
            "description": "Manage profiles, checkpoints, grants, and intranet authorization.",
            "inputSchema": {
                "type": "object",
                "required": ["action"],
                "properties": {
                    "session_id": { "type": "string" },
                    "profile_id": { "type": "string" },
                    "agent_id": { "type": "string" },
                    "host": { "type": "string" },
                    "hosts": { "type": "array", "items": { "type": "string" } },
                    "mode": { "type": "string", "enum": ["once", "permanent"] },
                    "ttl_seconds": { "type": "integer", "minimum": 10, "maximum": 86400 },
                    "action": { "type": "string", "enum": ["save", "restore", "list", "list_profiles", "open", "grant", "revoke", "authorize_private_host", "revoke_private_host"] },
                    "checkpoint_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "browser_close",
            "description": "Hibernate (default) or close a session.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "session_id": { "type": "string" },
                    "hibernate": { "type": "boolean", "default": true }
                }
            }
        }),
        json!({
            "name": "browser_turn",
            "description": "Preferred: run 0-20 steps and return a compact view in 1 call. Pass brief:true, since_cursor, and query to minimize tokens. Use target ID or locator {role,name}.",
            "inputSchema": {
                "type": "object",
                "required": ["session_id"],
                "properties": {
                    "idempotency_key": { "type": "string", "pattern": "^[A-Za-z0-9_.:-]{1,128}$" },
                    "visible_only":{"type":"boolean","description":"Only visible viewport controls, excluding occluded targets"},
                    "omit_values":{"type":"boolean","description":"Exclude form values from the projected rows"},
                    "brief": { "type": "boolean", "description": "Compact [id,role,name?,attrs?] diff/full rows" },
                    "session_id": { "type": "string" },
                    "since_cursor": { "type": "string" },
                    "query": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100 },
                    "max_duration_ms": { "type": "integer", "maximum": 180000 },
                    "steps": {
                        "type": "array",
                        "maxItems": 20,
                        "items": {
                            "type": "object",
                            "required": ["action"],
                            "properties": {
                                "action": { "type": "string" },
                                "locator": { "type": "object", "required": ["role", "name"], "properties": { "role": { "type": "string" }, "name": { "type": "string" } } },
                                "target": { "type": "string" },
                                "value": { "type": "string" },
                                "value_ref": { "type": "string" },
                                "key": { "type": "string" },
                                "duration_ms": { "type": "integer" },
                                "delta_y": { "type": "integer" },
                                "wait": { "type": "object" }
                            }
                        }
                    }
                }
            }
        }),
    ]
}

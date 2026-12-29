//! Stop-and-copy. A only carries opaque bytes. The source retires the profile
//! and commits its retryable ciphertext in one SQLite transaction before replying.
use super::*;
use crate::profile::{
    chunk_path, restore_profile_checkpoint, save_profile_checkpoint, CheckpointManifest,
};
use futures_util::{SinkExt, StreamExt};
use ring::{
    aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM},
    rand::{SecureRandom, SystemRandom},
};
use std::{
    collections::{BTreeSet, HashSet},
    fs,
    path::Path,
};
use tokio_tungstenite::tungstenite::Message;

pub(crate) const MAX_WIRE: usize = 64 << 20;
const MAX_RAW: u64 = 256 << 20;
#[derive(Serialize)]
pub(crate) struct Binding {
    pub source: String,
    pub session: String,
    pub destination: String,
}
impl Binding {
    pub(crate) fn transfer_id(&self) -> Result<String> {
        let digest = ring::digest::digest(&ring::digest::SHA256, &serde_json::to_vec(self)?);
        Ok(crate::security::hex_encode(&digest.as_ref()[..16]))
    }
}
#[derive(Serialize, Deserialize)]
struct Snapshot {
    private_hosts: Vec<String>,
    url: String,
    cookies: Vec<Value>,
    local: Vec<(String, String)>,
    domains: BTreeSet<String>,
    idle: u64,
    manifest: CheckpointManifest,
}

fn crypt(key: &[u8; 32], binding: &Binding, mut data: Vec<u8>, seal: bool) -> Result<Vec<u8>> {
    let k = LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, key).map_err(|_| anyhow::anyhow!("KEY_INVALID"))?,
    );
    let aad = Aad::from(serde_json::to_vec(&("browsercloud-transfer-v1", binding))?);
    if seal {
        ensure!(data.len() + 28 <= MAX_WIRE, "TRANSFER_TOO_LARGE");
        let mut nonce = [0; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow::anyhow!("NONCE_FAILED"))?;
        k.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), aad, &mut data)
            .map_err(|_| anyhow::anyhow!("SEAL_FAILED"))?;
        data.extend(nonce);
    } else {
        ensure!((28..=MAX_WIRE).contains(&data.len()), "TRANSFER_INVALID");
        let nonce = data.split_off(data.len() - 12);
        let len = k
            .open_in_place(
                Nonce::try_assume_unique_for_key(&nonce).unwrap(),
                aad,
                &mut data,
            )
            .map_err(|_| anyhow::anyhow!("TRANSFER_AUTH_FAILED"))?
            .len();
        data.truncate(len);
    }
    Ok(data)
}

fn pack(root: &Path, snapshot: &Snapshot) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(snapshot)?;
    ensure!(
        header.len() <= 16 << 20 && snapshot.manifest.total_raw_bytes <= MAX_RAW,
        "TRANSFER_TOO_LARGE"
    );
    let mut data = (header.len() as u32).to_be_bytes().to_vec();
    data.extend(header);
    let mut seen = HashSet::new();
    for f in &snapshot.manifest.files {
        if seen.insert(&f.sha256) {
            ensure!(
                f.compressed_bytes <= (MAX_WIRE - data.len()) as u64,
                "TRANSFER_TOO_LARGE"
            );
            let chunk = fs::read(chunk_path(root, &f.sha256)?)?;
            ensure!(
                chunk.len() as u64 == f.compressed_bytes,
                "CHECKPOINT_INVALID"
            );
            data.extend(chunk);
        }
    }
    Ok(data)
}

fn unpack(data: &[u8], root: &Path, profile: &Path) -> Result<Snapshot> {
    ensure!(data.len() >= 4, "TRANSFER_INVALID");
    let size = u32::from_be_bytes(data[..4].try_into()?) as usize;
    ensure!(
        size <= 16 << 20 && data.len() >= 4 + size,
        "TRANSFER_INVALID"
    );
    let snap: Snapshot = serde_json::from_slice(&data[4..4 + size])?;
    let m = &snap.manifest;
    validate_identifier(&m.profile_id, "prf_")?;
    validate_identifier(&m.checkpoint_id, "chk_")?;
    ensure!(
        m.version == 2 && m.committed && m.files.len() <= 50_000,
        "CHECKPOINT_INVALID"
    );
    let mut seen = HashSet::new();
    let mut offset = 4 + size;
    let mut raw = 0u64;
    for f in &m.files {
        raw = raw.saturating_add(f.raw_bytes);
        ensure!(raw <= MAX_RAW, "TRANSFER_TOO_LARGE");
        if seen.insert(&f.sha256) {
            let end = offset
                .checked_add(usize::try_from(f.compressed_bytes)?)
                .context("TRANSFER_INVALID")?;
            let path = chunk_path(root, &f.sha256)?;
            fs::create_dir_all(path.parent().unwrap())?;
            fs::write(path, data.get(offset..end).context("TRANSFER_INVALID")?)?;
            offset = end;
        }
    }
    ensure!(
        data.len() == offset && raw == m.total_raw_bytes,
        "TRANSFER_INVALID"
    );
    let dir = root.join(&m.profile_id);
    fs::create_dir_all(&dir)?;
    fs::write(
        dir.join(format!("{}.manifest.json", m.checkpoint_id)),
        serde_json::to_vec(m)?,
    )?;
    restore_profile_checkpoint(profile, root, &m.profile_id, &m.checkpoint_id)?;
    Ok(snap)
}

async fn cdp(ws: &str, method: &str, params: Value) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(8), async {
        let (mut socket, _) = tokio_tungstenite::connect_async_with_config(ws, None, true).await?;
        socket
            .send(Message::Text(
                json!({"id":1,"method":method,"params":params}).to_string(),
            ))
            .await?;
        while let Some(Ok(Message::Text(msg))) = socket.next().await {
            let mut v: Value = serde_json::from_str(&msg)?;
            if v["id"] == 1 {
                ensure!(v["result"].is_object(), "STORAGE_CDP_REJECTED");
                return Ok(v["result"].take());
            }
        }
        bail!("STORAGE_CDP_CLOSED")
    })
    .await
    .context("STORAGE_CDP_TIMEOUT")?
}
async fn local_items(ws: &str, url: &str) -> Result<Vec<(String, String)>> {
    let origin = reqwest::Url::parse(url)?.origin().ascii_serialization();
    let mut r = cdp(
        ws,
        "DOMStorage.getDOMStorageItems",
        json!({"storageId":{"securityOrigin":origin,"isLocalStorage":true}}),
    )
    .await?;
    Ok(serde_json::from_value(r["entries"].take())?)
}
async fn cookies(ws: &str) -> Result<Vec<Value>> {
    let mut v = cdp(ws, "Storage.getCookies", json!({})).await?;
    Ok(serde_json::from_value(v["cookies"].take())?)
}
fn cookie_params(c: &Value) -> Value {
    let mut out = json!({});
    for field in [
        "name",
        "value",
        "domain",
        "path",
        "secure",
        "httpOnly",
        "sameSite",
        "priority",
        "partitionKey",
        "sourceScheme",
        "sourcePort",
    ] {
        if let Some(value) = c.get(field) {
            out[field] = value.clone();
        }
    }
    if c["session"] == false {
        out["expires"] = c["expires"].clone();
    }
    // Host-only cookies must remain host-only, including __Host- cookies.
    if let Some(domain) = c["domain"].as_str().filter(|d| !d.starts_with('.')) {
        let scheme = if c["secure"] == true || c["sourceScheme"] == "Secure" {
            "https"
        } else {
            "http"
        };
        out.as_object_mut().unwrap().remove("domain");
        out["url"] = json!(format!("{scheme}://{domain}/"));
    }
    out
}
impl LiteRuntime {
    pub(crate) async fn export_session(
        &self,
        caller: &AgentTokenRecord,
        id: &str,
        source: &str,
        dest: &str,
        key: &[u8; 32],
        destination_hosts: &[String],
    ) -> Result<Vec<u8>> {
        if let Some(bytes) = self.store.export_blob(id, dest)? {
            return Ok(bytes);
        }
        let record = self.require_owned_session(caller, id)?;
        ensure!(record.isolation_mode != "context", "CONTEXT_EPHEMERAL");
        let pid = &record.profile_id;
        let pl = self.profile_lock(pid).await;
        let _profile = pl.lock().await;
        if let Some(bytes) = self.store.export_blob(id, dest)? {
            return Ok(bytes);
        }
        let sl = self.session_lock(id).await;
        let _session = sl.lock().await;
        ensure!(!self.has_in_flight_ops(id), "SESSION_BUSY");
        self.ensure_running_locked(&record).await?;
        let _permit = self.agent_permit(id).await?;
        let state = self.refresh_state(id).await?;
        let url =
            validate_navigation_url_with_policy(&state.url, false, &record.allowed_private_hosts)?;
        let private_hosts: Vec<_> = record
            .allowed_private_hosts
            .iter()
            .filter(|h| destination_hosts.contains(h))
            .cloned()
            .collect();
        validate_navigation_url_with_policy(&url, false, &private_hosts)
            .context("DESTINATION_POLICY_DENIED")?;
        let ws = self.collector.active_page_websocket(id).await?;
        let local = local_items(&ws, &url).await?;
        let cookies = cookies(&ws).await?;
        let mut domains: BTreeSet<String> = cookies
            .iter()
            .filter_map(|v| {
                v["domain"]
                    .as_str()
                    .map(|s| s.trim_start_matches('.').to_owned())
            })
            .collect();
        for page in state.tabs.iter().map(|t| &t.url).chain([&url]) {
            if let Some(host) = reqwest::Url::parse(page)
                .ok()
                .and_then(|u| u.host_str().map(str::to_owned))
            {
                domains.insert(host);
            }
        }
        self.stop_live_session(id).await?;
        let dir = self.profile_dir(pid);
        let profile = pid.clone();
        let idle = record.idle_timeout_seconds;
        let binding = Binding {
            session: id.into(),
            source: source.into(),
            destination: dest.into(),
        };
        let secret = *key;
        let data = tokio::task::spawn_blocking(move || {
            ensure!(dir.is_dir(), "PROFILE_MISSING");
            let staging = tempfile::tempdir()?;
            let transfer = format!("chk_{}", Uuid::new_v4().simple());
            let manifest = save_profile_checkpoint(&dir, staging.path(), &profile, &transfer)?;
            let snapshot = Snapshot {
                private_hosts,
                manifest,
                url,
                cookies,
                local,
                domains,
                idle,
            };
            crypt(&secret, &binding, pack(staging.path(), &snapshot)?, true)
        })
        .await??;
        self.store.commit_export(pid, id, dest, &data)?;
        Ok(data)
    }

    pub(crate) async fn import_session(
        &self,
        caller: &AgentTokenRecord,
        binding: Binding,
        key: &[u8; 32],
        bytes: Vec<u8>,
        proxy: Option<String>,
        allowed: Vec<String>,
    ) -> Result<Value> {
        let transfer = binding.transfer_id()?;
        let key = *key;
        let data =
            tokio::task::spawn_blocking(move || crypt(&key, &binding, bytes, false)).await??;
        let pid = format!("prf_{transfer}");
        let pl = self.profile_lock(&pid).await;
        let _guard = pl.lock().await;
        if let Some(saved) = self.store.import_receipt(&transfer)? {
            return Ok(serde_json::from_str(&saved)?);
        }
        ensure!(
            self.store
                .find_active_session_for_profile(&pid, None)?
                .is_none(),
            "IMPORT_ALREADY_RUNNING"
        );
        self.store.check_profile_local(&pid)?;
        let profile = self.profile_dir(&pid);
        let snap = tokio::task::spawn_blocking(move || {
            let staging = tempfile::tempdir()?;
            unpack(&data, staging.path(), &profile)
        })
        .await??;
        let allowed: Vec<_> = snap
            .private_hosts
            .iter()
            .filter(|h| allowed.contains(h))
            .cloned()
            .collect();
        let url = validate_navigation_url_with_policy(&snap.url, false, &allowed)?;
        let params = CreateSessionParams {
            name: None,
            profile_id: Some(pid.clone()),
            proxy_url: proxy,
            start_url: None,
            isolation_mode: None,
            allowed_private_hosts: allowed,
            idle_timeout_seconds: Some(snap.idle),
            viewport_width: None,
            viewport_height: None,
            start: false,
        };
        let created = self
            .create_session_profile_locked(caller, params, pid)
            .await?;
        let id = created["session"]["sessionId"]
            .as_str()
            .context("IMPORT_CREATE_FAILED")?;
        let sl = self.session_lock(id).await;
        let _session = sl.lock().await;
        let record = self.require_owned_session(caller, id)?;
        let run = async {
            self.start_locked(&record, true).await?;
            let _permit = self.agent_permit(id).await?;
            let ws = self.collector.active_page_websocket(id).await?;
            let values: Vec<_> = snap.cookies.iter().map(cookie_params).collect();
            if !values.is_empty() {
                cdp(&ws, "Storage.setCookies", json!({"cookies":values})).await?;
            }
            let after = cookies(&ws).await?;
            let fields = [
                "name",
                "value",
                "domain",
                "path",
                "partitionKey",
                "httpOnly",
                "secure",
                "sameSite",
            ];
            let matched = snap
                .cookies
                .iter()
                .filter(|c| after.iter().any(|a| fields.iter().all(|k| c[*k] == a[*k])))
                .count();
            self.collector.navigate(id, &url).await?;
            let state = self.refresh_state(id).await?;
            self.store.touch_session_activity(id, Some(&state.url))?;
            let origin = reqwest::Url::parse(&url)?.origin();
            let same_origin = reqwest::Url::parse(&state.url).is_ok_and(|v| v.origin() == origin);
            let local_ok = same_origin
                && local_items(&ws, &url).await.is_ok_and(|items| {
                    let items: HashSet<_> = items.into_iter().collect();
                    snap.local.iter().all(|p| items.contains(p))
                });
            let receipt = json!({
                "sessionId":id, "profileId":record.profile_id, "sourceClosed":true,
                "checkpointVerified":true, "checkpointFiles":snap.manifest.file_count,
                "cookiesExpected":snap.cookies.len(), "cookiesMatched":matched,
                "localStorageKeys":snap.local.len(), "localStorageMatched":local_ok,
                "loginStatus":"UNVERIFIED", "domainsAtRisk":snap.domains, "exitMayChange":true
            });
            self.store.record_import(&transfer, &receipt.to_string())?;
            Ok(receipt)
        }
        .await;
        if run.is_err() {
            self.stop_live_session(id).await?;
            self.store.update_session_state(id, "CLOSED", None)?;
        }
        run
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ciphertext_bound_to_source_destination_and_session() {
        let key = [7; 32];
        let mut b = Binding {
            session: "ses_one".into(),
            source: "B".into(),
            destination: "C".into(),
        };
        let payload = crypt(&key, &b, b"synthetic".to_vec(), true).unwrap();
        assert_eq!(
            crypt(&key, &b, payload.clone(), false).unwrap(),
            b"synthetic"
        );
        let mut bad = payload.clone();
        bad[0] ^= 1;
        assert!(crypt(&key, &b, bad, false).is_err());
        b.destination = "D".into();
        assert!(crypt(&key, &b, payload, false).is_err());
    }
}

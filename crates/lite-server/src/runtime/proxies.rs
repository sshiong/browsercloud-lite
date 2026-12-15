//! Proxy credentials have a separate vault purpose that cannot match a page hostname.
use super::*;
use crate::{
    egress::UpstreamProxyConfig,
    rest::{authorize, map_runtime_error},
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
const PURPOSE: &str = "proxy:upstream";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    agent_id: String,
    endpoint: String,
    username: Option<String>,
    password: Option<String>,
    sha256: Option<String>,
}
impl Profile {
    fn parse(&self) -> Result<UpstreamProxyConfig> {
        let auth = match (&self.username, &self.password) {
            (Some(u), Some(p))
                if (1..=255).contains(&u.len())
                    && (1..=255).contains(&p.len())
                    && !u.contains(':') =>
            {
                Some((u.clone(), p.clone()))
            }
            (None, None) => None,
            _ => bail!("PROXY_CREDENTIAL_INVALID"),
        };
        UpstreamProxyConfig::new(&self.endpoint, auth, self.sha256.clone())
    }
}

pub(crate) async fn create(
    State(rt): State<Arc<LiteRuntime>>,
    headers: HeaderMap,
    Json(config): Json<Profile>,
) -> Response {
    let caller = match authorize(&rt, &headers, "admin") {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let run = || -> Result<String> {
        ensure!(
            !config.agent_id.is_empty() && config.agent_id.len() <= 64,
            "AGENT_ID_INVALID"
        );
        config.parse()?;
        let id = format!("cred_{}", Uuid::new_v4().simple());
        let sealed = rt.vault.encrypt(
            &config.agent_id,
            &id,
            PURPOSE,
            &serde_json::to_string(&config)?,
        )?;
        rt.store.insert_credential(&StoredCredential {
            meta: CredentialMetadata {
                credential_id: id.clone(),
                owner_agent_id: config.agent_id.clone(),
                label: "Upstream proxy".into(),
                allowed_domain: PURPOSE.into(),
                expires_at: None,
                revoked: false,
                created_at: Utc::now().to_rfc3339(),
            },
            ciphertext_b64: sealed,
        })?;
        rt.store
            .record_audit(&caller.agent_id, None, "PROXY_CREATE", "OK", Some(&id));
        Ok(id)
    };
    match run() {
        Ok(id) => (StatusCode::CREATED, Json(json!({"proxyRef":id}))).into_response(),
        Err(e) => map_runtime_error(e).into_response(),
    }
}
impl LiteRuntime {
    pub(super) fn proxy_config(&self, owner: &str, raw: &str) -> Result<UpstreamProxyConfig> {
        if !raw.starts_with("cred_") {
            return UpstreamProxyConfig::new(raw, None, None);
        }
        validate_identifier(raw, "cred_")?;
        let stored = self.store.get_credential(raw)?.context("PROXY_NOT_FOUND")?;
        ensure!(
            stored.meta.owner_agent_id == owner
                && stored.meta.allowed_domain == PURPOSE
                && !stored.meta.revoked,
            "PROXY_ACCESS_DENIED"
        );
        let plain = self
            .vault
            .decrypt(owner, raw, PURPOSE, &stored.ciphertext_b64)?;
        let profile: Profile = serde_json::from_str(&plain).context("PROXY_INVALID")?;
        ensure!(profile.agent_id == owner, "PROXY_ACCESS_DENIED");
        profile.parse()
    }
}

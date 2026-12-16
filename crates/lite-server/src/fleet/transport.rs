use super::*;
use axum::{extract::Request, middleware::Next};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use rustls::{pki_types::PrivatePkcs8KeyDer, ClientConfig, RootCertStore, ServerConfig};
use std::time::Duration;

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    let mut p = rustls::crypto::ring::default_provider();
    p.cipher_suites = vec![rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384];
    Arc::new(p)
}
pub(super) fn client(ep: &Endpoint) -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(ep.cert()?)?;
    Ok(ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_no_client_auth())
}
async fn authenticate(State(hash): State<String>, req: Request, next: Next) -> Response {
    let auth = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    if !auth
        .is_some_and(|s| crate::security::constant_time_eq(&hash, &crate::security::hash_token(s)))
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}
pub(super) async fn listen(
    ep: Endpoint,
    router: Router,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    let key = PrivatePkcs8KeyDer::from(
        STANDARD
            .decode(secret(&ep.key_env)?)
            .context("SERVER_KEY_INVALID")?,
    );
    let config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![ep.cert()?], key.into())?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let router = router.layer(axum::middleware::from_fn_with_state(
        crate::security::hash_token(&ep.token()?),
        authenticate,
    ));
    let router = crate::viewer::mount(router);
    let listener = tokio::net::TcpListener::bind(
        std::env::var("LITE_BIND_ADDR").unwrap_or_else(|_| ep.authority()),
    )
    .await?;
    let slots = Arc::new(tokio::sync::Semaphore::new(256));
    tokio::pin!(shutdown);
    loop {
        let (sock, _) = tokio::select! {_=&mut shutdown=>break,r=listener.accept()=>r?};
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let _ = sock.set_nodelay(true);
        let tls = acceptor.clone();
        let service = TowerToHyperService::new(router.clone());
        tokio::spawn(async move {
            let _permit = permit;
            if let Ok(Ok(stream)) =
                tokio::time::timeout(Duration::from_secs(5), tls.accept(sock)).await
            {
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(15))
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades()
                    .await;
            }
        });
    }
    Ok(())
}

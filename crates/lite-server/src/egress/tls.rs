//! Require the configured leaf digest before treating a self-signed leaf as a trust
//! anchor. WebPKI still verifies time, name, usage, chain and TLS handshake signatures.
use anyhow::{ensure, Result};
use rustls::{
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        WebPkiServerVerifier,
    },
    pki_types::{CertificateDer, ServerName, UnixTime},
    ClientConfig, DigitallySignedStruct, Error, RootCertStore, SignatureScheme,
};
use std::sync::Arc;
use tokio_rustls::TlsConnector;

#[derive(Debug)]
struct Pinned {
    digest: String,
    public: Arc<WebPkiServerVerifier>,
}
impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        use sha2::{Digest, Sha256};
        if crate::security::hex_encode(&Sha256::digest(leaf.as_ref())) != self.digest {
            return Err(Error::General("proxy pin mismatch".into()));
        }
        if let Ok(ok) = self.public.verify_server_cert(leaf, chain, name, ocsp, now) {
            return Ok(ok);
        }
        let mut roots = RootCertStore::empty();
        roots.add(leaf.clone().into_owned())?;
        WebPkiServerVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|_| Error::General("proxy trust anchor invalid".into()))?
            .verify_server_cert(leaf, &[], name, ocsp, now)
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.public.verify_tls12_signature(m, cert, sig)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.public.verify_tls13_signature(m, cert, sig)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.public.supported_verify_schemes()
    }
}
pub(super) fn connector(pin: Option<String>) -> Result<TlsConnector> {
    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots.clone())
        .with_no_client_auth();
    if let Some(pin) = pin {
        ensure!(
            pin.len() == 64 && pin.bytes().all(|b| b.is_ascii_hexdigit()),
            "PROXY_PIN_INVALID"
        );
        let verifier = Pinned {
            digest: pin.to_ascii_lowercase(),
            public: WebPkiServerVerifier::builder(Arc::new(roots)).build()?,
        };
        config
            .dangerous()
            .set_certificate_verifier(Arc::new(verifier));
    }
    Ok(TlsConnector::from(Arc::new(config)))
}

use crate::config::Config;
use std::sync::Arc;

pub struct NoCertificateVerification;

impl rustls::client::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _e: &rustls::Certificate,
        _i: &[rustls::Certificate],
        _s: &rustls::ServerName,
        _scts: &mut dyn Iterator<Item = &[u8]>,
        _o: &[u8],
        _n: std::time::SystemTime,
    ) -> Result<rustls::client::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::ServerCertVerified::assertion())
    }
}

pub fn create_tls_config(config: &Config) -> Arc<rustls::ClientConfig> {
    let mut tls_config = rustls::ClientConfig::builder()
        .with_safe_defaults()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    if !config.ssl_verify_cert {
        tls_config
            .dangerous()
            .set_certificate_verifier(Arc::new(NoCertificateVerification));
    }
    Arc::new(tls_config)
}

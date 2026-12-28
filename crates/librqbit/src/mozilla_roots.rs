//! TLS for the session's HTTP client on Android: certificates are checked in full, against Mozilla's
//! root certificates built in (`webpki-roots`).
//!
//! What reqwest uses by default there, `rustls-platform-verifier`, asks Android through Java. In a
//! program without a Java runtime, or in an app that did not initialise it, it panics in the first
//! TLS handshake: at an https tracker, or at an http tracker that redirects to an https address.

use std::sync::Arc;

use rustls::{ClientConfig, RootCertStore, crypto::CryptoProvider};

fn roots() -> RootCertStore {
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

/// The provider reqwest itself would take.
fn provider() -> Arc<CryptoProvider> {
    CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

pub(crate) fn client_config() -> Result<ClientConfig, rustls::Error> {
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots())
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rustls::{
        CertificateError, Error,
        client::{WebPkiServerVerifier, danger::ServerCertVerifier},
        pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
    };

    use super::*;

    /// A public site's chain as it was served on 2026-12-27, the leaf first.
    const PUBLIC: &[u8] = include_bytes!("tests/certs/public-chain.pem");
    /// Self-signed for `tracker.example.org`; its key was thrown away.
    const MADE_UP: &[u8] = include_bytes!("tests/certs/made-up.pem");
    /// 2027-01-01, when both are valid.
    const THEN: u64 = 1_798_761_600;

    /// The check `with_root_certificates` puts into the client, at a time of the test's own.
    fn check(chain: &[u8], name: &str, at: u64) -> Result<(), Error> {
        let certs = CertificateDer::pem_slice_iter(chain)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let (leaf, rest) = certs.split_first().unwrap();
        WebPkiServerVerifier::builder_with_provider(Arc::new(roots()), provider())
            .build()
            .unwrap()
            .verify_server_cert(
                leaf,
                rest,
                &ServerName::try_from(name).unwrap(),
                &[],
                UnixTime::since_unix_epoch(Duration::from_secs(at)),
            )
            .map(|_| ())
    }

    #[test]
    fn a_public_sites_certificate_is_accepted() {
        check(PUBLIC, "letsencrypt.org", THEN).unwrap();
    }

    #[test]
    fn anything_else_is_refused() {
        assert_eq!(
            check(MADE_UP, "tracker.example.org", THEN),
            Err(Error::InvalidCertificate(CertificateError::UnknownIssuer)),
        );
        let refused =
            |name, at| matches!(check(PUBLIC, name, at), Err(Error::InvalidCertificate(_)));
        assert!(refused("tracker.example.org", THEN), "another name");
        assert!(refused("letsencrypt.org", THEN + 366 * 86_400), "expired");
        assert!(refused("letsencrypt.org", 1_700_000_000), "not valid yet");
    }

    /// reqwest takes the configuration: one of another rustls version fails here.
    #[test]
    fn the_client_takes_it() {
        reqwest::Client::builder()
            .tls_backend_preconfigured(client_config().unwrap())
            .build()
            .unwrap();
    }
}

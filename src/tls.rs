//! The rustls client configuration for the MQTT transport (rumqttc).
//!
//! Building it by hand turns an unreadable platform store or a bad
//! `F02MQTT_MQTT_TLS_CA_FILE` into an ordinary configuration error instead of the
//! panic inside rumqttc's `Transport::tls_with_default_config()`.

use std::{fs, sync::Arc};

use anyhow::{Context, Result, bail};
use log::{debug, warn};
use rumqttc::tokio_rustls::rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use rumqttc::{TlsConfiguration, Transport};

/// Re-exported so the rest of the crate names rustls through one path.
pub use rumqttc::tokio_rustls::rustls::ClientConfig;

/// Builds a client configuration that trusts the platform root certificates
/// plus, when given, every certificate in the PEM file at `ca_file`.
pub fn build_client_config(ca_file: Option<&str>) -> Result<Arc<ClientConfig>> {
    let mut root_store = RootCertStore::empty();

    let native = rustls_native_certs::load_native_certs();
    for err in &native.errors {
        warn!("problem loading a platform root certificate: {err}");
    }
    let (added, ignored) = root_store.add_parsable_certificates(native.certs);
    debug!("loaded {added} platform root certificates ({ignored} ignored)");

    if let Some(path) = ca_file {
        let pem = fs::read(path)
            .with_context(|| format!("could not read F02MQTT_MQTT_TLS_CA_FILE {path}"))?;
        let certs = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("could not parse PEM certificates in {path}"))?;
        if certs.is_empty() {
            bail!("no certificates found in F02MQTT_MQTT_TLS_CA_FILE {path}");
        }
        let (added, ignored) = root_store.add_parsable_certificates(certs);
        if added == 0 {
            bail!(
                "no usable CA certificates found in F02MQTT_MQTT_TLS_CA_FILE {path} ({ignored} could not be parsed)"
            );
        }
        debug!("loaded {added} CA certificates from {path} ({ignored} ignored)");
    }

    if root_store.is_empty() {
        bail!(
            "no trusted root certificates available: the platform certificate store is empty and no F02MQTT_MQTT_TLS_CA_FILE was given"
        );
    }

    let provider = Arc::new(rumqttc::tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let client_config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("the tls crypto provider supports no protocol versions")?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok(Arc::new(client_config))
}

/// The rumqttc transport for a `mqtts://` broker, using the shared configuration.
pub fn mqtt_transport(tls: &Arc<ClientConfig>) -> Transport {
    Transport::tls_with_config(TlsConfiguration::Rustls(tls.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ClientConfig` has no `Debug` impl, so `unwrap_err` is not available.
    fn expect_err(result: Result<Arc<ClientConfig>>) -> String {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(e) => format!("{e:#}"),
        }
    }

    fn scratch_file(name: &str, contents: &[u8]) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("f02mqtt-tls-test-{}-{name}", std::process::id()));
        fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn platform_roots_alone_are_enough() {
        // Requires a readable platform cert store, which every supported host and
        // both docker images (ca-certificates) provide.
        assert!(build_client_config(None).is_ok());
    }

    #[test]
    fn missing_ca_file_is_an_error_not_a_panic() {
        let err = expect_err(build_client_config(Some("/nonexistent/f02mqtt-ca.pem")));
        assert!(err.contains("/nonexistent/f02mqtt-ca.pem"), "{err}");
    }

    #[test]
    fn ca_file_without_certificates_is_an_error() {
        let path = scratch_file("empty.pem", b"this is not a certificate\n");
        let err = expect_err(build_client_config(path.to_str()));
        let _ = fs::remove_file(&path);
        assert!(err.contains("no certificates found"), "{err}");
    }

    #[test]
    fn ca_file_with_garbage_pem_is_an_error() {
        let path = scratch_file(
            "garbage.pem",
            b"-----BEGIN CERTIFICATE-----\nnot base64!!\n-----END CERTIFICATE-----\n",
        );
        let err = expect_err(build_client_config(path.to_str()));
        let _ = fs::remove_file(&path);
        assert!(err.contains("could not parse"), "{err}");
    }
}

//! TLS configuration with hot reload of the certificate and key files.

use anyhow::{Context, Result};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

const RELOAD_CHECK_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) struct TlsState {
    cert_file: PathBuf,
    key_file: PathBuf,
    check_interval: Duration,
    inner: Mutex<Inner>,
}

struct Inner {
    acceptor: TlsAcceptor,
    mtimes: (Option<SystemTime>, Option<SystemTime>),
    last_check: Instant,
    generation: u64,
}

fn mtime(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

/// The ring provider is deprecated in favour of aws-lc-rs (post-quantum key exchange),
/// which needs cmake/nasm to build; ring keeps the build simple and portable.
#[allow(deprecated)]
pub(crate) fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn load(cert_file: &Path, key_file: &Path) -> Result<TlsAcceptor> {
    let certs = CertificateDer::pem_file_iter(cert_file)
        .with_context(|| format!("failed to open TLS certificate {}", cert_file.display()))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("failed to parse TLS certificate {}", cert_file.display()))?;
    if certs.is_empty() {
        bail!("no certificate found in {}", cert_file.display());
    }
    // accepts PKCS#8, PKCS#1 (RSA) and SEC1 (EC) keys
    let key = PrivateKeyDer::from_pem_file(key_file)
        .with_context(|| format!("failed to load TLS private key {}", key_file.display()))?;
    let config = rustls::ServerConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .context("invalid TLS protocol versions")?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("TLS certificate and private key do not match")?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

impl TlsState {
    pub(crate) fn new(cert_file: PathBuf, key_file: PathBuf) -> Result<Self> {
        Self::with_check_interval(cert_file, key_file, RELOAD_CHECK_INTERVAL)
    }

    pub(crate) fn with_check_interval(
        cert_file: PathBuf,
        key_file: PathBuf,
        check_interval: Duration,
    ) -> Result<Self> {
        let mtimes = (mtime(&cert_file), mtime(&key_file));
        let acceptor = load(&cert_file, &key_file)?;
        Ok(Self {
            cert_file,
            key_file,
            check_interval,
            inner: Mutex::new(Inner {
                acceptor,
                mtimes,
                last_check: Instant::now(),
                generation: 0,
            }),
        })
    }

    /// Current acceptor, reloading the files first if they changed (checked at most once
    /// per `check_interval`). On reload failure the previous configuration is kept, and
    /// the reload is retried at the next check.
    pub(crate) fn acceptor(&self) -> TlsAcceptor {
        let mut inner = self.inner.lock().unwrap();
        if inner.last_check.elapsed() >= self.check_interval {
            inner.last_check = Instant::now();
            let mtimes = (mtime(&self.cert_file), mtime(&self.key_file));
            if mtimes != inner.mtimes {
                match load(&self.cert_file, &self.key_file) {
                    Ok(acceptor) => {
                        info!(
                            "reloaded TLS certificate {} and key {}",
                            self.cert_file.display(),
                            self.key_file.display()
                        );
                        inner.acceptor = acceptor;
                        inner.mtimes = mtimes;
                        inner.generation += 1;
                    }
                    Err(e) => warn!("keeping previous TLS configuration: {:#}", e),
                }
            }
        }
        inner.acceptor.clone()
    }

    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        self.inner.lock().unwrap().generation
    }
}

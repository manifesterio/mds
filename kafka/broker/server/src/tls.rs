//! TLS for the listener: the certificate and key it is given, and the handshake of a connection.
use crate::config::TlsFiles;
use rustls::ServerConfig;
use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

/// How long a client may take over the handshake, so that one that stops in the middle of it does
/// not hold its connection for ever.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// What the listener needs to accept a TLS connection.
#[derive(Clone)]
pub struct Tls {
    acceptor: TlsAcceptor,
}

/// Why the certificate and key files cannot be used.
#[derive(Debug)]
pub enum TlsError {
    /// A file cannot be read.
    Unreadable { path: PathBuf, source: io::Error },
    /// The certificate file holds no certificate.
    NoCertificate { path: PathBuf },
    /// The key file holds no private key.
    NoPrivateKey { path: PathBuf },
    /// The private key has a passphrase and no passphrase was given.
    EncryptedKey { path: PathBuf },
    /// The passphrase in the file `passphrase` does not open the private key.
    WrongPassphrase { key: PathBuf, passphrase: PathBuf },
    /// The private key is encrypted in a way the broker does not read, such as the older
    /// `Proc-Type: 4,ENCRYPTED` form or an algorithm the decrypting code lacks.
    UnsupportedKeyEncryption { path: PathBuf, reason: String },
    /// The private key does not match the certificate.
    KeyMismatch {
        cert: PathBuf,
        key: PathBuf,
        source: rustls::Error,
    },
}

impl Tls {
    /// Reads the files once.
    ///
    /// # Errors
    /// The files cannot be used; see [`TlsError`].
    ///
    /// # Panics
    /// The key is encrypted PKCS #8 and `files.key_passphrase` is set: opening it is not built.
    /// The provider it names does not panic: it has cipher suites for TLS 1.2 and 1.3.
    pub fn load(files: &TlsFiles) -> Result<Tls, TlsError> {
        // The key first: the older form of a key with a passphrase is not readable PEM, so the
        // certificates of a file that holds both cannot be read before it is refused.
        let key = private_key(&files.key, files.key_passphrase.as_deref())?;
        let chain = certificates(&files.cert)?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("the provider has cipher suites for TLS 1.2 and 1.3")
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|source| TlsError::KeyMismatch {
                cert: files.cert.clone(),
                key: files.key.clone(),
                source,
            })?;
        Ok(Tls {
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    /// Completes the handshake on `io`, or `None` when it fails or takes longer than
    /// [`HANDSHAKE`].
    pub(crate) async fn accept<Io>(&self, io: Io) -> Option<TlsStream<Io>>
    where
        Io: AsyncRead + AsyncWrite + Unpin,
    {
        match timeout(HANDSHAKE, self.acceptor.accept(io)).await {
            Ok(Ok(stream)) => return Some(stream),
            Ok(Err(error)) if only_closed(&error) => {
                tracing::debug!(%error, "a client closed during the TLS handshake");
            }
            Ok(Err(error)) => tracing::warn!(
                %error,
                "the TLS handshake failed: the client is plaintext or does not trust the certificate"
            ),
            Err(_) => tracing::debug!("a client did not complete the TLS handshake in time"),
        }
        None
    }
}

/// Whether a handshake failed only because the peer went away.
fn only_closed(error: &io::Error) -> bool {
    use io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
    matches!(error.kind(), UnexpectedEof | ConnectionReset | BrokenPipe)
}

/// The private key in the PEM file `path`, which must have no passphrase. `passphrase` is the file
/// that holds one.
fn private_key(path: &Path, passphrase: Option<&Path>) -> Result<PrivateKeyDer<'static>, TlsError> {
    let text = read(path)?;
    // rustls passes over the label of an encrypted key, and takes the header of the older form
    // for damaged PEM.
    let lines = || text.split(|&byte| byte == b'\n');
    let pkcs8 = lines().any(|line| line.trim_ascii() == b"-----BEGIN ENCRYPTED PRIVATE KEY-----");
    if pkcs8 && passphrase.is_some() {
        unimplemented!("opening a key with a passphrase is not built");
    }
    let older = lines().any(|line| line.starts_with(b"Proc-Type: 4,ENCRYPTED"));
    let path = path.to_owned();
    if pkcs8 || older {
        return Err(TlsError::EncryptedKey { path });
    }
    PrivateKeyDer::from_pem_slice(&text).map_err(|error| match error {
        pem::Error::NoItemsFound => TlsError::NoPrivateKey { path },
        error => damaged(path, &error),
    })
}

/// The certificates in the PEM file `path`, in the order it holds them.
fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let text = read(path)?;
    let chain: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(&text).collect();
    let chain = chain.map_err(|error| damaged(path.to_owned(), &error))?;
    if chain.is_empty() {
        return Err(TlsError::NoCertificate {
            path: path.to_owned(),
        });
    }
    Ok(chain)
}

fn read(path: &Path) -> Result<Vec<u8>, TlsError> {
    std::fs::read(path).map_err(|source| TlsError::Unreadable {
        path: path.to_owned(),
        source,
    })
}

/// A file whose PEM is damaged is one that cannot be read.
fn damaged(path: PathBuf, error: &pem::Error) -> TlsError {
    let source = io::Error::new(io::ErrorKind::InvalidData, error.to_string());
    TlsError::Unreadable { path, source }
}

/// Prints nothing of the acceptor, which holds the private key.
impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls").finish_non_exhaustive()
    }
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { path, source } => {
                write!(f, "could not read {}: {source}", path.display())
            }
            Self::NoCertificate { path } => write!(f, "no certificate in {}", path.display()),
            Self::NoPrivateKey { path } => write!(f, "no private key in {}", path.display()),
            Self::EncryptedKey { path } => write!(
                f,
                "the key in {} has a passphrase and no passphrase was given",
                path.display()
            ),
            Self::WrongPassphrase { key, passphrase } => write!(
                f,
                "the passphrase in {} does not open the key in {}",
                passphrase.display(),
                key.display()
            ),
            Self::UnsupportedKeyEncryption { path, reason } => write!(
                f,
                "the key in {path} is encrypted in a way the broker does not read: {reason}. \
                 Convert it with: openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 \
                 -in '{path}' -out '{path}.pkcs8'",
                path = path.display()
            ),
            Self::KeyMismatch { cert, key, source } => write!(
                f,
                "the key in {} cannot be used with the certificate in {}: {source}",
                key.display(),
                cert.display()
            ),
        }
    }
}

impl std::error::Error for TlsError {}

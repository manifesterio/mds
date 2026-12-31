//! TLS for the listener: the certificate and key it is given, and the handshake of a connection.
use crate::config::TlsFiles;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

/// How long a client may take over the handshake, so that one that stops in the middle of it does
/// not hold its connection for ever.
#[expect(dead_code, reason = "the handshake is not built yet")]
const HANDSHAKE: Duration = Duration::from_secs(10);

/// What the listener needs to accept a TLS connection.
#[derive(Clone)]
pub struct Tls {
    #[expect(dead_code, reason = "the handshake is not built yet")]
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
    /// The private key has a passphrase.
    EncryptedKey { path: PathBuf },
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
    pub fn load(files: &TlsFiles) -> Result<Tls, TlsError> {
        unimplemented!("loading the certificate and key files is not built")
    }

    /// Completes the handshake on `io`, or `None` when it fails or takes longer than
    /// [`HANDSHAKE`].
    #[expect(dead_code, reason = "the listener does not serve TLS yet")]
    pub(crate) async fn accept<Io>(&self, io: Io) -> Option<TlsStream<Io>>
    where
        Io: AsyncRead + AsyncWrite + Unpin,
    {
        unimplemented!("the TLS handshake is not built")
    }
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
            Self::EncryptedKey { path } => {
                write!(f, "the key in {} has a passphrase", path.display())
            }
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

//! Starting a broker with a certificate and a key: what it serves with, and what it refuses.
use crate::common::{Bucket, Certified, Fake, counting, start_configured};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::config::{BrokerConfig, TlsFiles};
use mds_kafka_broker_server::lifecycle::{Process, StartError};
use mds_kafka_broker_server::tls::TlsError;
use std::path::PathBuf;
use std::time::Duration;

/// A key file with a passphrase in the PKCS #8 form.
const ENCRYPTED: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----
AAAA
-----END ENCRYPTED PRIVATE KEY-----
";

/// A key file with a passphrase in the older form, which says so in a header.
const ENCRYPTED_OLD: &str = "-----BEGIN RSA PRIVATE KEY-----
Proc-Type: 4,ENCRYPTED
DEK-Info: AES-256-CBC,00000000000000000000000000000000

AAAA
-----END RSA PRIVATE KEY-----
";

/// A certificate block that is not base64.
const DAMAGED: &str = "-----BEGIN CERTIFICATE-----
!!!!
-----END CERTIFICATE-----
";

async fn start_with_files(cert: PathBuf, key: PathBuf) -> Result<Process, StartError> {
    let fake = Fake::default();
    let kv = fake.kv(Duration::from_secs(1), counting());
    let mut config = BrokerConfig::new(NodeId(0), "host-0".to_owned(), 9092);
    config.tls = Some(TlsFiles {
        cert,
        key,
        key_passphrase: None,
    });
    let (bucket, groups) = (Bucket::default(), Fake::default());
    start_configured(kv, &bucket, &groups, fake.wall(), config).await
}

/// Why a broker given these files did not start.
async fn refusal(cert: PathBuf, key: PathBuf) -> TlsError {
    let started = start_with_files(cert, key).await;
    let Err(StartError::Tls(error)) = started else {
        let got = started.map(|_| "a started broker");
        panic!("expected the files to be refused, got {got:?}");
    };
    error
}

#[tokio::test(start_paused = true)]
async fn a_certificate_and_its_key_in_two_files_serve_tls() {
    let certified = Certified::localhost();
    let serving = certified.serving().await;
    let mut conn = certified.connect(&serving).await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1);
}

#[tokio::test(start_paused = true)]
async fn a_chain_and_key_in_one_file_serve_tls() {
    let mut certified = Certified::localhost();
    let both = format!("{}{}", certified.cert_pem, certified.key_pem);
    let both = certified.file("both.pem", &both);
    certified.files = TlsFiles {
        cert: both.clone(),
        key: both,
        key_passphrase: None,
    };
    let serving = certified.serving().await;
    let mut conn = certified.connect(&serving).await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1);
}

#[tokio::test(start_paused = true)]
async fn the_key_of_another_certificate_stops_the_start_and_both_files_are_named() {
    let (certified, other) = (Certified::localhost(), Certified::localhost());
    let (cert, key) = (certified.files.cert.clone(), other.files.key.clone());
    let error = refusal(cert.clone(), key.clone()).await;
    let message = error.to_string();
    for path in [&cert, &key] {
        assert!(message.contains(path.to_str().unwrap()), "{message}");
    }
    let TlsError::KeyMismatch {
        cert: named_cert,
        key: named_key,
        ..
    } = error
    else {
        panic!("expected KeyMismatch, got {error:?}");
    };
    assert_eq!((named_cert, named_key), (cert, key));
}

#[tokio::test(start_paused = true)]
async fn a_file_that_does_not_exist_stops_the_start_and_is_named() {
    let certified = Certified::localhost();
    let absent = certified.path("absent.pem");
    let TlsFiles { cert, key, .. } = certified.files.clone();
    for (cert, key) in [(absent.clone(), key), (cert, absent.clone())] {
        let error = refusal(cert, key).await;
        let TlsError::Unreadable { path, .. } = error else {
            panic!("expected Unreadable, got {error:?}");
        };
        assert_eq!(path, absent);
    }
}

#[tokio::test(start_paused = true)]
async fn a_certificate_file_without_a_certificate_stops_the_start() {
    let certified = Certified::localhost();
    let key = certified.files.key.clone();
    let error = refusal(key.clone(), key.clone()).await;
    let TlsError::NoCertificate { path } = error else {
        panic!("expected NoCertificate, got {error:?}");
    };
    assert_eq!(path, key);
}

#[tokio::test(start_paused = true)]
async fn a_key_file_without_a_key_stops_the_start() {
    let certified = Certified::localhost();
    let cert = certified.files.cert.clone();
    let error = refusal(cert.clone(), cert.clone()).await;
    let TlsError::NoPrivateKey { path } = error else {
        panic!("expected NoPrivateKey, got {error:?}");
    };
    assert_eq!(path, cert);
}

#[tokio::test(start_paused = true)]
async fn a_key_with_a_passphrase_stops_the_start() {
    let certified = Certified::localhost();
    for (name, content) in [("pkcs8.pem", ENCRYPTED), ("old.pem", ENCRYPTED_OLD)] {
        let key = certified.file(name, content);
        let error = refusal(certified.files.cert.clone(), key.clone()).await;
        let TlsError::EncryptedKey { path } = error else {
            panic!("expected EncryptedKey for {name}, got {error:?}");
        };
        assert_eq!(path, key);
    }
}

#[tokio::test(start_paused = true)]
async fn a_damaged_certificate_stops_the_start_as_a_file_that_cannot_be_read() {
    let certified = Certified::localhost();
    let damaged = certified.file("damaged.pem", DAMAGED);
    let error = refusal(damaged.clone(), certified.files.key.clone()).await;
    let TlsError::Unreadable { path, source } = error else {
        panic!("expected Unreadable, got {error:?}");
    };
    assert_eq!(path, damaged);
    assert_eq!(source.kind(), std::io::ErrorKind::InvalidData, "{source}");
}

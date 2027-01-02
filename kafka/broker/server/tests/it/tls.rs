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

// The fixtures folder says how OpenSSL made these and what their passphrases are.
const CERT: &str = include_str!("../fixtures/cert.pem");
const AES_KEY: &str = include_str!("../fixtures/key-aes.pem");
const SCRYPT_KEY: &str = include_str!("../fixtures/key-scrypt.pem");
const SHA1_KEY: &str = include_str!("../fixtures/key-sha1.pem");
const TRIPLE_DES_KEY: &str = include_str!("../fixtures/key-3des.pem");
const TRADITIONAL_KEY: &str = include_str!("../fixtures/key-traditional.pem");
const PASSPHRASE: &str = "correct-horse";

/// The fixture certificate with `key`, and `passphrase` in a file of its own when there is one.
fn with_key(key: &str, passphrase: Option<&str>) -> Certified {
    let mut certified = Certified::of(CERT.to_owned(), key.to_owned());
    certified.files.key_passphrase = passphrase.map(|text| certified.file("passphrase", text));
    certified
}

/// Starts a broker with these files, connects a client that trusts its certificate, and asks once.
async fn answers_over_tls(certified: &Certified) {
    let serving = certified.serving().await;
    let mut conn = certified.connect(&serving).await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1);
}

async fn start_with_files(files: TlsFiles) -> Result<Process, StartError> {
    let fake = Fake::default();
    let kv = fake.kv(Duration::from_secs(1), counting());
    let mut config = BrokerConfig::new(NodeId(0), "host-0".to_owned(), 9092);
    config.tls = Some(files);
    let (bucket, groups) = (Bucket::default(), Fake::default());
    start_configured(kv, &bucket, &groups, fake.wall(), config).await
}

/// Why a broker given these files did not start.
async fn refusal(cert: PathBuf, key: PathBuf) -> TlsError {
    refusal_of(TlsFiles {
        cert,
        key,
        key_passphrase: None,
    })
    .await
}

/// Why a broker given these files and their passphrase file did not start.
async fn refusal_of(files: TlsFiles) -> TlsError {
    let started = start_with_files(files).await;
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
        let path = match error {
            TlsError::EncryptedKey { path } if name == "pkcs8.pem" => path,
            TlsError::UnsupportedKeyEncryption { path, .. } if name == "old.pem" => path,
            error => panic!("the wrong refusal for {name}: {error:?}"),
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

#[tokio::test(start_paused = true)]
async fn a_key_that_its_passphrase_opens_serves_tls() {
    for (key, passphrase) in [(AES_KEY, PASSPHRASE), (SCRYPT_KEY, "battery-staple")] {
        answers_over_tls(&with_key(key, Some(passphrase))).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_line_end_of_the_passphrase_file_is_not_part_of_the_passphrase() {
    for end in ["\n", "\r\n"] {
        answers_over_tls(&with_key(AES_KEY, Some(&format!("{PASSPHRASE}{end}")))).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_chain_and_an_encrypted_key_in_one_file_serve_tls() {
    let mut certified = with_key(AES_KEY, Some(PASSPHRASE));
    let both = certified.file("both.pem", &format!("{CERT}{AES_KEY}"));
    certified.files.cert = both.clone();
    certified.files.key = both;
    answers_over_tls(&certified).await;
}

#[tokio::test(start_paused = true)]
async fn an_encrypted_key_without_a_passphrase_is_refused_and_named() {
    for passphrase in [None, Some(""), Some("\r\n")] {
        let certified = with_key(AES_KEY, passphrase);
        let error = refusal_of(certified.files.clone()).await;
        let TlsError::EncryptedKey { path } = error else {
            panic!("expected EncryptedKey for {passphrase:?}, got {error:?}");
        };
        assert_eq!(path, certified.files.key);
    }
}

#[tokio::test(start_paused = true)]
async fn a_wrong_passphrase_is_refused_and_both_files_are_named() {
    // The second one decrypts to valid padding around bytes that are not a key.
    for passphrase in ["not-the-passphrase", "wrong-213"] {
        let certified = with_key(AES_KEY, Some(passphrase));
        let error = refusal_of(certified.files.clone()).await;
        let message = error.to_string();
        assert!(!message.contains(passphrase), "{message}");
        let TlsError::WrongPassphrase {
            key,
            passphrase: file,
        } = error
        else {
            panic!("expected WrongPassphrase for {passphrase}, got {error:?}");
        };
        assert_eq!(key, certified.files.key);
        assert_eq!(Some(file), certified.files.key_passphrase);
    }
}

#[tokio::test(start_paused = true)]
async fn a_passphrase_file_that_does_not_exist_stops_the_start_whatever_the_key_is() {
    let plain = Certified::localhost().key_pem.clone();
    for key in [AES_KEY, TRADITIONAL_KEY, plain.as_str()] {
        let mut certified = with_key(key, None);
        let absent = certified.path("absent");
        certified.files.key_passphrase = Some(absent.clone());
        let error = refusal_of(certified.files.clone()).await;
        let TlsError::Unreadable { path, .. } = error else {
            panic!("expected Unreadable, got {error:?}");
        };
        assert_eq!(path, absent);
    }
}

#[tokio::test(start_paused = true)]
async fn a_key_without_a_passphrase_serves_tls_when_a_passphrase_file_is_given() {
    let mut certified = Certified::localhost();
    certified.files.key_passphrase = Some(certified.file("passphrase", PASSPHRASE));
    answers_over_tls(&certified).await;
}

#[tokio::test(start_paused = true)]
async fn the_older_encrypted_form_is_refused_with_the_command_that_converts_it() {
    for passphrase in [None, Some(PASSPHRASE)] {
        let certified = with_key(TRADITIONAL_KEY, passphrase);
        let error = refusal_of(certified.files.clone()).await;
        let message = error.to_string();
        assert!(
            message.contains("openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256"),
            "{message}"
        );
        let TlsError::UnsupportedKeyEncryption { path, .. } = error else {
            panic!("expected UnsupportedKeyEncryption, got {error:?}");
        };
        assert_eq!(path, certified.files.key);
    }
}

#[tokio::test(start_paused = true)]
async fn an_algorithm_the_broker_cannot_open_is_refused_and_named() {
    for (key, algorithm) in [(SHA1_KEY, "HMAC-SHA1"), (TRIPLE_DES_KEY, "Triple DES")] {
        let certified = with_key(key, Some(PASSPHRASE));
        let error = refusal_of(certified.files.clone()).await;
        let TlsError::UnsupportedKeyEncryption { path, reason } = error else {
            panic!("expected UnsupportedKeyEncryption for {algorithm}, got {error:?}");
        };
        assert_eq!(path, certified.files.key);
        assert!(reason.contains(algorithm), "{reason}");
    }
}

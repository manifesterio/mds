//! `pulicat decode` on values stored by the S3 store. Runs only when `S3_ENDPOINT` is set (for
//! example `http://localhost:8333`, an S3-compatible server with the bucket `S3_BUCKET`, default
//! `pulicat`, already created); otherwise the test says so and passes.
//!
//! The test writes a chain record, a data entry and a seal marker through the store, fetches
//! each object back with a plain GET of its documented key, hex-encodes it and pipes it into the
//! built `pulicat` binary.
#![allow(clippy::too_many_lines)]
use object_store::ObjectStoreExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use pulicat_adapters::{S3Endpoint, S3Store, StaticCredentials, connect_s3};
use pulicat_core::{
    BatchId, BucketName, CasStore, Chain, Condition, DataEntry, Entry, EntryV, Key, KeyPrefix,
    LogletConfig, Op, PutIfAbsentOutcome, ReplicaId, StoreKey, StoreValue, Txn, TxnId, Value,
    VirtualTableId, chain_key, encode_chain, encode_entry,
};
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Runs `pulicat decode <kind>` over `input` and returns its output lines parsed as JSON.
fn decode(kind: &str, input: &str) -> Vec<serde_json::Value> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pulicat"))
        .args(["decode", kind])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "decode {kind} failed: {output:?}");
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn decodes_what_the_s3_store_wrote() {
    let Ok(url) = std::env::var("S3_ENDPOINT") else {
        println!("skipped decodes_what_the_s3_store_wrote: S3_ENDPOINT is not set");
        return;
    };
    let bucket =
        BucketName::try_from(std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned()))
            .unwrap();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix_text = format!("decode-{}-{nanos}", std::process::id());
    let prefix = KeyPrefix::try_from(prefix_text.clone()).unwrap();
    let virtual_table = VirtualTableId::try_from("orders".to_owned()).unwrap();

    let endpoint = S3Endpoint {
        endpoint_url: Some(url.clone()),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    };
    let store = S3Store::new(
        connect_s3(&endpoint, &bucket).unwrap(),
        prefix.clone(),
        virtual_table.clone(),
    )
    .unwrap();

    let config = LogletConfig::S3 {
        bucket: bucket.clone(),
        prefix: prefix.clone(),
    };
    let chain = Chain::genesis(config);
    let loglet = chain.tail().loglet().get();
    let write = |key: StoreKey, bytes: Vec<u8>| {
        let store = &store;
        async move {
            let outcome = store
                .put_if_absent(key, StoreValue::try_from(bytes).unwrap())
                .await
                .value
                .unwrap();
            assert!(matches!(outcome, PutIfAbsentOutcome::Written(_)));
        }
    };

    let put = Op::Put {
        key: Key::try_from(b"k1".to_vec()).unwrap(),
        value: Value::try_from(b"v1".to_vec()).unwrap(),
        cond: Some(Condition::NotExists),
    };
    let txn = Txn::new(TxnId::new(*b"0123456789abcdef"), vec![put]).unwrap();
    let data = DataEntry::new(BatchId::new(ReplicaId::new(7), 3), vec![txn]).unwrap();

    write(chain_key(), encode_chain(&chain).unwrap()).await;
    let slot = |position: u64| {
        StoreKey::try_from(format!("{loglet:020}/{position:020}").into_bytes()).unwrap()
    };
    write(
        slot(0),
        encode_entry(&EntryV::V1(Entry::Data(data))).unwrap(),
    )
    .await;
    write(slot(1), encode_entry(&EntryV::V1(Entry::Seal)).unwrap()).await;

    // Read the objects back with a plain GET of each documented key.
    let reader = AmazonS3Builder::new()
        .with_access_key_id("dummy")
        .with_secret_access_key("dummysecret")
        .with_region("us-east-1")
        .with_bucket_name(bucket.as_str())
        .with_endpoint(&url)
        .with_allow_http(url.starts_with("http://"))
        .with_virtual_hosted_style_request(false)
        .build()
        .unwrap();
    let fetch = |key: String| {
        let reader = &reader;
        async move {
            let bytes = reader
                .get(&Path::from(key))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            hex(&bytes)
        }
    };
    let base = format!("{prefix_text}/vt:orders");
    let chain_hex = fetch(format!("{base}/chain")).await;
    let data_hex = fetch(format!("{base}/ll:{loglet:020}/{:020}", 0)).await;
    let seal_hex = fetch(format!("{base}/ll:{loglet:020}/{:020}", 1)).await;

    let chains = decode("chain", &format!("{chain_hex}\n"));
    assert_eq!(chains.len(), 1);
    assert_eq!(
        chains[0]["tail"]["config"],
        serde_json::json!({"s3": {"bucket": bucket.as_str(), "prefix": prefix_text}})
    );
    assert_eq!(chains[0]["version"], 1);

    let entries = decode("entry", &format!("{data_hex}\n{seal_hex}\n"));
    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries[0]["data"]["batch"],
        serde_json::json!({"replica": "7", "seq": 3})
    );
    assert_eq!(entries[0]["data"]["txns"][0]["txn_id"], "0123456789abcdef");
    assert_eq!(entries[0]["data"]["txns"][0]["ops"][0]["key"], "k1");
    assert_eq!(entries[0]["data"]["txns"][0]["ops"][0]["value"], "v1");
    assert_eq!(entries[1], serde_json::json!({"seal": {}}));
}

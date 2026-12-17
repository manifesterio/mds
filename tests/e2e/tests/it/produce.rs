//! A produce through the `manifester` process, with pulicat on `DynamoDB` and the broker's files
//! on S3: the object is read back by its exact name and the file record from pulicat, and the
//! stored bytes are the batch as sent.
use crate::common::{self, Backend};
use bytes::Bytes;
use manifester::{Config, bucket, start};
use mds_kafka_broker_storage::kv::{Consistency, Kv, RandomBytes, WallClock};
use mds_kafka_broker_storage::values::{FileRecordValue, decode_counter};
use mds_kafka_conformance::Client;
use mds_kafka_protocol::create_topics_request::CreatableTopic;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{CreateTopicsRequest, ProduceRequest};
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore as _};
use prost::Message as _;
use pulicat_adapters::{S3Endpoint, StaticCredentials};
use pulicat_proto::v1::kv_client::KvClient;
use std::time::Duration;
use tonic::transport::Endpoint;

/// A batch of 3 records, as a client sends it.
fn batch() -> deflated::Batch {
    let mut builder = inflated::Batch::builder().last_offset_delta(2);
    for offset in 0..3 {
        let value = Some(Bytes::from(format!("record {offset}")));
        builder = builder.record(Record::builder().offset_delta(offset).value(value));
    }
    deflated::Batch::try_from(builder.build().unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_produced_batch_is_stored_as_sent_in_a_file_named_in_pulicat() {
    let test = "a_produced_batch_is_stored_as_sent_in_a_file_named_in_pulicat";
    let Ok(s3_url) = std::env::var("S3_ENDPOINT") else {
        println!("skipped {test}: S3_ENDPOINT is not set");
        return;
    };
    let Some(vars) = common::pulicat_variables(Backend::Dynamo, test, "produce").await else {
        return;
    };
    let running = start(Config::from_lookup(common::lookup(&vars, &[])).unwrap()).await;
    let running = running.unwrap();
    let kafka = running.kafka_addr().unwrap().to_string();
    let mut client = Client::connect(&kafka).await.unwrap();

    let mut topic = CreatableTopic::default();
    "orders".clone_into(&mut topic.name);
    topic.num_partitions = 1;
    topic.replication_factor = 1;
    topic.assignments = Some(Vec::new());
    topic.configs = Some(Vec::new());
    let mut create = CreateTopicsRequest::default().topics(Some(vec![topic]));
    create.timeout_ms = 30_000;
    create.validate_only = Some(false);
    let created = client.call(7, create).await.unwrap();
    assert_eq!(
        created.topics.unwrap()[0].error_code,
        0,
        "the topic is created"
    );
    let sent = batch();
    let partition = PartitionProduceData::default()
        .index(0)
        .records(Some(deflated::Frame {
            batches: vec![sent.clone()],
        }));
    let data = TopicProduceData::default()
        .name("orders".to_owned())
        .partition_data(Some(vec![partition]));
    let mut produce = ProduceRequest::default().topic_data(Some(vec![data]));
    produce.acks = -1;
    produce.timeout_ms = 30_000;
    let answer = client.call(11, produce).await.unwrap();
    let responses = answer.responses.unwrap();
    let answered = &responses[0].partition_responses.as_ref().unwrap()[0];
    assert_eq!((answered.error_code, answered.base_offset), (0, 0));

    let pulicat = running.pulicat_addr("cluster").unwrap().client_addr;
    let channel = Endpoint::from_shared(format!("http://{pulicat}")).unwrap();
    let kv = Kv::new(
        KvClient::new(channel.connect_lazy()),
        RandomBytes::from_fn(|bytes| bytes.fill(1)),
        WallClock::from_fn(|| 0),
        Duration::from_secs(10),
    );
    let read = |key: &'static [u8]| {
        let kv = kv.clone();
        async move {
            let entry = kv.get(key, Consistency::Linearizable).await.unwrap();
            entry.unwrap_or_else(|| panic!("no {}", String::from_utf8_lossy(key)))
        }
    };
    assert_eq!(decode_counter(&read(b"i").await.value), Ok(1), "one file");
    let record = read(b"i/00000000000000000001").await.value;
    let (file, slices) = FileRecordValue::decode(record.as_slice())
        .unwrap()
        .into_slices();
    let [slice] = slices.as_slice() else {
        panic!("expected one slice, got {slices:?}");
    };
    assert_eq!(slice.records, 3);

    let cluster_id = &running.cluster().unwrap().cluster_id;
    let name = format!("{cluster_id}/wal/{}/{}", file.run.0, file.seq);
    let s3 = S3Endpoint {
        endpoint_url: Some(s3_url),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    };
    let bucket_name = std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned());
    let store = bucket(&bucket_name, &s3).unwrap();
    let path = Path::from(name.as_str());
    let got = store.get_opts(&path, GetOptions::default()).await;
    let object = got.unwrap().bytes().await.unwrap();
    let start = usize::try_from(slice.start).unwrap();
    let end = start + usize::try_from(slice.len).unwrap();
    assert_eq!(
        object[start..end],
        Bytes::from(sent)[..],
        "the bytes of {name}"
    );
    running.stop().await;
}

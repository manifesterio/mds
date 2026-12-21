// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use bytes::Bytes;
use mds_kafka_protocol::{
    Ack, BatchAttribute, Compression, Frame, Header, ProduceRequest, Result,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use tracing::debug;

fn produce_request(compression: Compression) -> Result<()> {
    let header = Header::Request {
        api_key: 0,
        api_version: 9,
        correlation_id: 6,
        client_id: Some("console-producer".into()),
    };

    let value = Bytes::from_static(&[0u8; 8_192]);

    let batch = inflated::Batch::builder()
        .attributes(BatchAttribute::default().compression(compression).into())
        .record(Record::builder().value(value.clone().into()))
        .producer_id(-1)
        .producer_epoch(-1)
        .build()?;

    let request = ProduceRequest::default()
        .transactional_id(None)
        .acks(Ack::None.into())
        .timeout_ms(1_500)
        .topic_data(Some(
            [TopicProduceData::default()
                .name("test".into())
                .partition_data(Some(
                    [PartitionProduceData::default().index(0).records(Some(
                        inflated::Frame {
                            batches: [batch].into(),
                        }
                        .try_into()?,
                    ))]
                    .into(),
                ))]
            .into(),
        ));

    let encoded = Frame::request(header, request.into())?;

    debug!(encoded.len = encoded.len());
    assert!(
        value.len() > encoded.len(),
        "value_len: {}, encoded_len: {}",
        value.len(),
        encoded.len()
    );

    let decoded = Frame::request_from_bytes(encoded).map(|decoded| {
        as_records(decoded)
            .into_iter()
            .filter_map(|record| record.value)
            .collect::<Vec<_>>()
    })?;

    assert_eq!(vec![value], decoded);

    Ok(())
}

#[test]
fn produce_request_gzip() -> Result<()> {
    produce_request(Compression::Gzip)
}

#[test]
fn produce_request_lz4() -> Result<()> {
    produce_request(Compression::Lz4)
}

#[test]
fn produce_request_zstd() -> Result<()> {
    produce_request(Compression::Zstd)
}

#[test]
fn produce_request_snappy() -> Result<()> {
    produce_request(Compression::Snappy)
}

fn as_records(frame: Frame) -> Vec<Record> {
    frame
        .body
        .as_produce_request()
        .map(|request| {
            request
                .topic_data
                .unwrap_or_default()
                .into_iter()
                .flat_map(|topic| {
                    topic
                        .partition_data
                        .unwrap_or_default()
                        .into_iter()
                        .flat_map(|partition| {
                            partition
                                .records
                                .map(|frame| frame.batches)
                                .unwrap_or_default()
                        })
                })
                .flat_map(|deflated| {
                    inflated::Batch::try_from(deflated)
                        .map(|inflated| inflated.records)
                        .ok()
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

#[derive(Clone, Default)]
struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .map_err(|err| std::io::Error::other(err.to_string()))?
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What is logged at WARN or above while `f` runs.
fn warnings(f: impl FnOnce()) -> String {
    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let written = capture
        .0
        .lock()
        .map(|buffer| buffer.clone())
        .unwrap_or_default();
    String::from_utf8_lossy(&written).into_owned()
}

fn one_record(compression: Compression) -> Result<deflated::Batch> {
    inflated::Batch::builder()
        .attributes(BatchAttribute::default().compression(compression).into())
        .record(Record::builder().value(Some(Bytes::from_static(&[b'x'; 200]))))
        .build()
        .and_then(deflated::Batch::try_from)
}

/// A client decides what a batch holds, so a bad batch must not make the broker log a warning,
/// let alone an error, each time one comes.
#[test]
fn a_batch_with_a_bad_crc_decodes_without_a_warning() -> Result<()> {
    let mut encoded = Bytes::from(one_record(Compression::None)?).to_vec();
    encoded[17] ^= 1;
    let mut decoded = None;
    let logged = warnings(|| decoded = Some(deflated::Batch::try_from(Bytes::from(encoded))));
    let batch = decoded.expect("decoded")?;
    assert_ne!(batch.crc, batch.computed_crc(), "the CRC is wrong");
    assert_eq!(logged, "");
    Ok(())
}

#[test]
fn a_snappy_batch_cut_short_fails_to_inflate_without_a_warning() -> Result<()> {
    let mut batch = one_record(Compression::Snappy)?;
    batch.record_data = batch.record_data.slice(..batch.record_data.len() - 4);
    let mut inflated = None;
    let logged = warnings(|| inflated = Some(inflated::Batch::try_from(&batch)));
    assert!(inflated.expect("ran").is_err(), "a cut batch inflated");
    assert_eq!(logged, "");
    Ok(())
}

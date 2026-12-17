//! The objects brokers write to S3, and how a file is laid out.
use crate::values::{FooterBatch, FooterPart, FooterValue, SliceValue};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::TopicPartition;
use object_store::PutPayload;
use prost::Message as _;

/// The last byte of every file: the layout below.
pub const FILE_FORMAT: u8 = 1;

/// A run of whole batches of one partition in a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slice {
    pub at: TopicPartition,
    pub start: u64,
    pub len: u64,
    pub records: u32,
}

/// A file ready to be put: each partition's batches together, partitions in order, batches in
/// the order they came; the footer; its length (4 bytes, big-endian); and [`FILE_FORMAT`].
#[derive(Clone, Debug)]
pub struct FileBody {
    pub payload: PutPayload,
    /// Where each batch given to [`FileBody::of`] went, in the order given.
    pub places: Vec<Slice>,
}

impl FileBody {
    /// Lays out `batches`. Their bytes are shared, not copied.
    pub fn of(batches: &[(TopicPartition, CheckedBatch)]) -> Self {
        let len = |i: usize| u64::try_from(batches[i].1.bytes.len()).unwrap_or(u64::MAX);
        let mut order: Vec<usize> = (0..batches.len()).collect();
        order.sort_by_key(|&i| batches[i].0);
        let mut starts = vec![0; batches.len()];
        let mut end = 0;
        for &i in &order {
            starts[i] = end;
            end += len(i);
        }
        let places: Vec<Slice> = batches
            .iter()
            .zip(starts)
            .enumerate()
            .map(|(i, ((at, batch), start))| Slice {
                at: *at,
                start,
                len: len(i),
                records: batch.records,
            })
            .collect();
        let same_partition = |&a: &usize, &b: &usize| batches[a].0 == batches[b].0;
        let part = |group: &[usize]| {
            let mut slice = SliceValue::from_slice(&places[group[0]]);
            slice.len = group.iter().map(|&i| places[i].len).sum();
            slice.records = group.iter().map(|&i| places[i].records).sum();
            let (mut max_timestamp_ms, mut delta, mut producers) = (i64::MIN, 0, Vec::new());
            for batch in group.iter().map(|&i| &batches[i].1) {
                max_timestamp_ms = max_timestamp_ms.max(batch.max_timestamp_ms);
                if let Some(sequenced) = batch.sequenced {
                    producers.push(footer_batch(sequenced, delta));
                }
                delta += batch.records;
            }
            FooterPart {
                slice: Some(slice),
                max_timestamp_ms,
                producers,
            }
        };
        let footer = FooterValue {
            parts: order.chunk_by(same_partition).map(part).collect(),
        };
        let mut tail = footer.encode_to_vec();
        let footer_len = u32::try_from(tail.len()).unwrap_or(u32::MAX);
        tail.extend(footer_len.to_be_bytes());
        tail.push(FILE_FORMAT);
        let shared = order.iter().map(|&i| batches[i].1.bytes.clone());
        Self {
            payload: shared.chain([Bytes::from(tail)]).collect(),
            places,
        }
    }

    /// Reads the footer from the end of a file: `tail` is its last bytes, the footer among them.
    pub fn footer(tail: &Bytes) -> Result<FooterValue, FileError> {
        let refused = |why: String| Err(FileError::Refused(why));
        let Some((&format, rest)) = tail.split_last() else {
            return refused("an empty file".to_owned());
        };
        if format != FILE_FORMAT {
            return refused(format!("the format byte is {format}, not {FILE_FORMAT}"));
        }
        let Some(at) = rest.len().checked_sub(4) else {
            return refused(format!("{} bytes hold no footer length", tail.len()));
        };
        let footer_len = u32::from_be_bytes([rest[at], rest[at + 1], rest[at + 2], rest[at + 3]]);
        let Some(start) = usize::try_from(footer_len)
            .ok()
            .and_then(|n| at.checked_sub(n))
        else {
            return refused(format!(
                "a footer of {footer_len} bytes in {} bytes",
                tail.len()
            ));
        };
        FooterValue::decode(&rest[start..at]).map_err(|e| FileError::Refused(e.to_string()))
    }
}

/// Why a file was not put or read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileError {
    /// S3 did not take it within the time allowed.
    Unavailable(String),
    /// S3 refused it, or it is not a file of this format.
    Refused(String),
}

fn footer_batch(sequenced: Sequenced, delta: u32) -> FooterBatch {
    FooterBatch {
        producer: sequenced.producer.0,
        epoch: i32::from(sequenced.epoch),
        first_seq: sequenced.first_seq,
        last_seq: sequenced.last_seq,
        delta,
    }
}

//! The keys of the `cluster` table. Numbers are plain decimal, except the 20-digit place of a file
//! record. Every scan prefix ends with `/`.
use crate::values::{decode_counter, encode_counter};
use mds_kafka_broker_core::ids::{
    FileName, IngestSeq, NodeId, ProducerId, RunId, TopicId, TopicName, TopicNum, TopicPartition,
};

/// The prefix of every topic record, for listing all topics.
pub const TOPICS_PREFIX: &[u8] = b"t/";

/// The prefix of every broker record, for listing the registered brokers.
pub const BROKERS_PREFIX: &[u8] = b"b/";

/// The prefix of every file record, for reading the files committed after one.
pub const INGEST_PREFIX: &[u8] = b"i/";

/// The cluster-wide settings.
pub fn cluster() -> Vec<u8> {
    b"cluster".to_vec()
}

/// The last topic number given out, as a 20-digit counter.
pub fn topics() -> Vec<u8> {
    b"topics".to_vec()
}

/// The topic with this number.
pub fn topic(num: TopicNum) -> Vec<u8> {
    format!("t/{}", num.0).into_bytes()
}

/// The number in the key of a topic record; `None` when the key is not one.
pub fn topic_num(key: &[u8]) -> Option<TopicNum> {
    let num = std::str::from_utf8(key.strip_prefix(TOPICS_PREFIX)?).ok()?;
    num.parse().ok().map(TopicNum)
}

/// The number of the topic with this name.
pub fn topic_name(name: &TopicName) -> Vec<u8> {
    format!("tn/{name}").into_bytes()
}

/// The number of the topic with this id, the id as 32 hexadecimal characters.
pub fn topic_id(id: TopicId) -> Vec<u8> {
    format!("ti/{id}").into_bytes()
}

/// A topic that is being deleted, until its data is cleared.
pub fn deleted_topic(num: TopicNum) -> Vec<u8> {
    format!("td/{}", num.0).into_bytes()
}

/// The last run number given out, as a 20-digit counter.
pub fn runs() -> Vec<u8> {
    b"runs".to_vec()
}

/// One run of a broker.
pub fn run(run: RunId) -> Vec<u8> {
    format!("r/{}", run.0).into_bytes()
}

/// The run that currently holds a node id, with its last heartbeat.
pub fn broker(node: NodeId) -> Vec<u8> {
    format!("b/{}", node.0).into_bytes()
}

/// The node id in the key of a broker record; `None` when the key is not one.
pub fn broker_node(key: &[u8]) -> Option<NodeId> {
    let id = std::str::from_utf8(key.strip_prefix(BROKERS_PREFIX)?).ok()?;
    id.parse().ok().map(NodeId)
}

/// Present once a run is fenced.
pub fn fence(run: RunId) -> Vec<u8> {
    format!("f/{}", run.0).into_bytes()
}

/// The next producer id not given out, as a 20-digit counter.
pub fn producer_ids() -> Vec<u8> {
    b"pid".to_vec()
}

/// The number of files committed; each file's record is under it, at its 20-digit place.
pub fn ingest() -> Vec<u8> {
    b"i".to_vec()
}

/// The record of the file committed at `seq`.
pub fn file_record(seq: IngestSeq) -> Vec<u8> {
    [INGEST_PREFIX, &encode_counter(seq.0)].concat()
}

/// The place in the key of a file record; `None` when the key is not one.
pub fn ingest_seq(key: &[u8]) -> Option<IngestSeq> {
    let place = decode_counter(key.strip_prefix(INGEST_PREFIX)?);
    place.ok().map(IngestSeq)
}

/// The record that a file is committed, kept until its object is deleted.
pub fn file(file: FileName) -> Vec<u8> {
    format!("w/{}/{}", file.run.0, file.seq).into_bytes()
}

/// The run that owns a producer, and the runs that owned it shortly before.
pub fn producer_owner(producer: ProducerId) -> Vec<u8> {
    format!("po/{}", producer.0).into_bytes()
}

/// Written each time a producer is taken from the run, so that its commits see it.
pub fn taken(run: RunId) -> Vec<u8> {
    format!("pt/{}", run.0).into_bytes()
}

/// A partition's high watermark, as a 20-digit counter.
pub fn high_watermark(at: TopicPartition) -> Vec<u8> {
    format!("d/{}/{}/l", at.topic.0, at.partition).into_bytes()
}

/// A partition's first offset, as a 20-digit counter; absent while it is 0.
pub fn log_start(at: TopicPartition) -> Vec<u8> {
    format!("d/{}/{}/s", at.topic.0, at.partition).into_bytes()
}

/// The prefix of a partition's entries: the runs of its records in objects that are not files.
pub fn entries(at: TopicPartition) -> Vec<u8> {
    format!("d/{}/{}/l/", at.topic.0, at.partition).into_bytes()
}

/// The entry of a partition whose last record is just before offset `end`, at its 20-digit place.
pub fn entry(at: TopicPartition, end: u64) -> Vec<u8> {
    [entries(at), encode_counter(end)].concat()
}

/// The `end` in the key of an entry; `None` when the key is not one.
pub fn entry_end(key: &[u8]) -> Option<u64> {
    let (head, place) = key.split_at(key.len().checked_sub(20)?);
    let head = std::str::from_utf8(head).ok()?;
    let (topic, partition) = head
        .strip_prefix("d/")?
        .strip_suffix("/l/")?
        .split_once('/')?;
    topic.parse::<u64>().ok()?;
    partition.parse::<u32>().ok()?;
    decode_counter(place).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_record_is_under_the_ingest_counter_at_its_20_digit_place() {
        let key = file_record(IngestSeq(42));
        assert_eq!(key, b"i/00000000000000000042");
        assert!(key.starts_with(INGEST_PREFIX));
        for seq in [0, 1, 42, u64::MAX] {
            assert_eq!(
                ingest_seq(&file_record(IngestSeq(seq))),
                Some(IngestSeq(seq))
            );
        }
    }

    #[test]
    fn a_key_that_is_not_a_file_record_has_no_place() {
        for key in [
            &b"i"[..],
            b"i/",
            b"i/42",
            b"i/0000000000000000004x",
            b"i/000000000000000000042",
            b"t/00000000000000000042",
            b"x/00000000000000000042",
        ] {
            assert_eq!(ingest_seq(key), None, "{:?}", String::from_utf8_lossy(key));
        }
    }

    #[test]
    fn the_keys_of_produce() {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        let file = FileName {
            run: RunId(9),
            seq: 120,
        };
        assert_eq!(producer_ids(), b"pid");
        assert_eq!(ingest(), b"i");
        assert_eq!(super::file(file), b"w/9/120");
        assert_eq!(high_watermark(at), b"d/17/3/l");
        assert_eq!(producer_owner(ProducerId(48_000)), b"po/48000");
        assert_eq!(taken(RunId(9)), b"pt/9");
    }

    #[test]
    fn the_keys_of_fetch() {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        assert_eq!(log_start(at), b"d/17/3/s");
        assert_eq!(entries(at), b"d/17/3/l/");
        assert_eq!(entry(at, 1250), b"d/17/3/l/00000000000000001250");
        assert!(entry(at, 1250).starts_with(&entries(at)));
        assert!(!high_watermark(at).starts_with(&entries(at)));
    }

    #[test]
    fn an_entry_key_gives_its_end_and_other_keys_give_none() {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        for end in [0, 1, 1250, u64::MAX] {
            assert_eq!(entry_end(&entry(at, end)), Some(end));
        }
        for key in [
            &b"d/17/3/l"[..],
            b"d/17/3/s",
            b"d/17/3/l/",
            b"d/17/3/l/1250",
            b"d/17/3/l/0000000000000000125x",
            b"d/17/3/l/000000000000000001250",
            b"d/17/l/00000000000000001250",
            b"d/x/3/l/00000000000000001250",
            b"i/00000000000000001250",
        ] {
            assert_eq!(entry_end(key), None, "{:?}", String::from_utf8_lossy(key));
        }
    }
}

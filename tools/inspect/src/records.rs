//! What a key of the broker's `cluster` and `groups` tables holds, and its value made readable.
//! The value types are those of `mds_kafka_broker_storage::values`, shown with the `Debug` that
//! `prost` derives for them, so a field added or renamed there shows here with no change.
use mds_kafka_broker_storage::values::{self as v, decode_counter};
use prost::Message;
use std::fmt::Write as _;

/// The kinds of key in `mds_kafka_broker_storage::keys`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record {
    Cluster,
    TopicCounter,
    Topic,
    TopicName,
    TopicId,
    DeletedTopic,
    RunCounter,
    Run,
    Broker,
    Fence,
    ProducerIds,
    IngestCounter,
    CommittedFile,
    File,
    DeadFile,
    ProducerOwner,
    Taken,
    HighWatermark,
    LogStart,
    Entry,
    Watermark,
    WatermarkWindow,
    JobCounter,
    Job,
    Lane,
    LaneWindow,
    Unsealed,
    DeadObject,
    GroupCounter,
    GroupName,
    Group,
    GroupFence,
    GroupMember,
    GroupOffset,
    DeletedGroup,
}

impl Record {
    /// The kind of `key`; `None` for a key the broker does not write.
    #[must_use]
    pub fn of(key: &[u8]) -> Option<Self> {
        let key = std::str::from_utf8(key).ok()?;
        // Names and member ids may hold `/`: everything after the prefix is theirs.
        if key.starts_with("tn/") {
            return Some(Self::TopicName);
        }
        if key.starts_with("gn/") {
            return Some(Self::GroupName);
        }
        let parts: Vec<&str> = key.split('/').collect();
        let int = |s: &str| {
            let digits = s.strip_prefix('-').unwrap_or(s);
            !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
        };
        Some(match parts.as_slice() {
            ["cluster"] => Self::Cluster,
            ["topics"] => Self::TopicCounter,
            ["runs"] => Self::RunCounter,
            ["pid"] => Self::ProducerIds,
            ["i"] => Self::IngestCounter,
            ["groups"] => Self::GroupCounter,
            ["t", n] if int(n) => Self::Topic,
            ["ti", id] if id.len() == 32 => Self::TopicId,
            ["td", n] if int(n) => Self::DeletedTopic,
            ["r", n] if int(n) => Self::Run,
            ["b", n] if int(n) => Self::Broker,
            ["f", n] if int(n) => Self::Fence,
            ["i", n] if int(n) => Self::CommittedFile,
            ["w", run, seq] if int(run) && int(seq) => Self::File,
            ["gc", due, "ln" | "ix", _, ..] if due.len() == 20 && int(due) => Self::DeadObject,
            ["gc", run, due, seq] if int(run) && int(due) && int(seq) => Self::DeadFile,
            ["po", n] if int(n) => Self::ProducerOwner,
            ["pt", n] if int(n) => Self::Taken,
            ["d", t, p, "l"] if int(t) && int(p) => Self::HighWatermark,
            ["d", t, p, "s"] if int(t) && int(p) => Self::LogStart,
            ["d", t, p, "l", end] if int(t) && int(p) && int(end) => Self::Entry,
            ["pl", "wm"] => Self::Watermark,
            ["pl", "w"] => Self::WatermarkWindow,
            ["jobs"] => Self::JobCounter,
            ["jb", n] if int(n) => Self::Job,
            ["la", t, p] if int(t) && int(p) => Self::Lane,
            ["lw", lane, window] if !lane.is_empty() && int(window) => Self::LaneWindow,
            ["lo", window, lane] if window.len() == 20 && int(window) && !lane.is_empty() => {
                Self::Unsealed
            }
            ["g", n] if int(n) => Self::Group,
            ["ge", n] if int(n) => Self::GroupFence,
            ["gm", n, generation, _, ..] if int(n) && int(generation) => Self::GroupMember,
            ["go", g, t, p] if int(g) && int(t) && int(p) => Self::GroupOffset,
            ["gd", n] if int(n) => Self::DeletedGroup,
            _ => return None,
        })
    }

    /// What a key of this kind holds, in a few words.
    #[must_use]
    pub fn what(self) -> &'static str {
        match self {
            Self::Cluster => "cluster settings",
            Self::TopicCounter => "last topic number",
            Self::Topic => "topic",
            Self::TopicName => "topic name -> number",
            Self::TopicId => "topic id -> number",
            Self::DeletedTopic => "topic being deleted",
            Self::RunCounter => "last broker run",
            Self::Run => "broker run",
            Self::Broker => "broker (node id)",
            Self::Fence => "fenced run",
            Self::ProducerIds => "next producer id",
            Self::IngestCounter => "files committed",
            Self::CommittedFile => "file record",
            Self::File => "file in S3 (run/seq)",
            Self::DeadFile => "dead file, due for deletion (run/due/seq)",
            Self::ProducerOwner => "producer owner",
            Self::Taken => "producer taken from run",
            Self::HighWatermark => "high watermark",
            Self::LogStart => "log start offset",
            Self::Entry => "partition entry",
            Self::Watermark => "last file record that is split",
            Self::WatermarkWindow => "window of the last split file",
            Self::JobCounter => "last job number",
            Self::Job => "compaction job",
            Self::Lane => "partition's lane and rate",
            Self::LaneWindow => "lane-window (lane/window)",
            Self::Unsealed => "lane-window that is not sealed (window/lane)",
            Self::DeadObject => "dead lane file or index object, due for deletion (due/name)",
            Self::GroupCounter => "last group number",
            Self::GroupName => "group name -> number",
            Self::Group => "group",
            Self::GroupFence => "group owner",
            Self::GroupMember => "group member",
            Self::GroupOffset => "committed offset",
            Self::DeletedGroup => "group being deleted",
        }
    }

    /// `value`, stored under a key of this kind, made readable.
    #[must_use]
    pub fn show(self, value: &[u8]) -> String {
        match self {
            Self::Cluster => message::<v::ClusterValue>(value),
            Self::Topic => message::<v::TopicValue>(value),
            Self::DeletedTopic => message::<v::DeletedTopicValue>(value),
            Self::Run => message::<v::RunValue>(value),
            Self::Broker => message::<v::BrokerValue>(value),
            Self::Fence => message::<v::FenceValue>(value),
            Self::CommittedFile => message::<v::FileRecordValue>(value),
            Self::File => message::<v::FileValue>(value),
            Self::ProducerOwner => message::<v::OwnerValue>(value),
            Self::Taken => message::<v::TakenValue>(value),
            Self::Entry => message::<v::EntryValue>(value),
            Self::Job => message::<v::JobValue>(value),
            Self::Lane => message::<v::LaneValue>(value),
            Self::LaneWindow => message::<v::LaneWindowValue>(value),
            Self::Group => message::<v::GroupValue>(value),
            Self::GroupFence => message::<v::GroupFenceValue>(value),
            Self::GroupMember => message::<v::GroupMemberValue>(value),
            Self::GroupOffset => message::<v::OffsetValue>(value),
            Self::DeletedGroup => message::<v::DeletedGroupValue>(value),
            Self::TopicCounter
            | Self::RunCounter
            | Self::ProducerIds
            | Self::IngestCounter
            | Self::HighWatermark
            | Self::LogStart
            | Self::Watermark
            | Self::WatermarkWindow
            | Self::JobCounter
            | Self::GroupCounter => decode_counter(value)
                .map_or_else(|e| format!("{} ({e})", raw(value)), |n| n.to_string()),
            Self::TopicName
            | Self::TopicId
            | Self::GroupName
            | Self::DeadFile
            | Self::Unsealed
            | Self::DeadObject => raw(value),
        }
    }
}

/// What `key` is and its `value` made readable; a key the broker does not write shows its value
/// as text or hex.
#[must_use]
pub fn describe(key: &[u8], value: &[u8]) -> (&'static str, String) {
    match Record::of(key) {
        Some(record) => (record.what(), record.show(value)),
        None => ("?", raw(value)),
    }
}

fn message<M: Message + Default + std::fmt::Debug>(bytes: &[u8]) -> String {
    match M::decode(bytes) {
        Ok(m) => format!("{m:?}"),
        Err(e) => format!("{} (not a {}: {e})", raw(bytes), short_name::<M>()),
    }
}

fn short_name<M>() -> &'static str {
    let name = std::any::type_name::<M>();
    name.rsplit("::").next().unwrap_or(name)
}

/// Text when the bytes are printable UTF-8, else `0x` and hex.
#[must_use]
pub fn raw(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) if !text.chars().any(char::is_control) => text.to_owned(),
        _ => bytes.iter().fold("0x".to_owned(), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mds_kafka_broker_core::ids::{
        FileName, GroupNum, IngestSeq, MemberId, NodeId, ProducerId, RunId, TopicId, TopicName,
        TopicNum, TopicPartition,
    };
    use mds_kafka_broker_core::lanes::{JobId, Lane, RateClass, RetentionClass, Window};
    use mds_kafka_broker_storage::keys;

    /// Every key `keys` builds, by the name of the function that builds it, with its kind.
    fn every_key() -> Vec<(&'static str, Vec<u8>, Record)> {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        let name = TopicName::parse("orders").unwrap();
        let member = MemberId("client-1/b4c3".to_owned());
        let file = FileName {
            run: RunId(4),
            seq: 2,
        };
        let dead = keys::DeadFile {
            file,
            due_ms: 1_800_000_000_000,
        };
        let mut keys = vec![
            ("cluster", keys::cluster(), Record::Cluster),
            ("topics", keys::topics(), Record::TopicCounter),
            ("topic", keys::topic(TopicNum(17)), Record::Topic),
            ("topic_name", keys::topic_name(&name), Record::TopicName),
            (
                "topic_id",
                keys::topic_id(TopicId([0xab; 16])),
                Record::TopicId,
            ),
            (
                "deleted_topic",
                keys::deleted_topic(TopicNum(17)),
                Record::DeletedTopic,
            ),
            ("runs", keys::runs(), Record::RunCounter),
            ("run", keys::run(RunId(4)), Record::Run),
            ("broker", keys::broker(NodeId(0)), Record::Broker),
            ("fence", keys::fence(RunId(4)), Record::Fence),
            ("producer_ids", keys::producer_ids(), Record::ProducerIds),
            ("ingest", keys::ingest(), Record::IngestCounter),
            (
                "file_record",
                keys::file_record(IngestSeq(9001)),
                Record::CommittedFile,
            ),
            ("file", keys::file(file), Record::File),
            ("dead_file", keys::dead_file(dead), Record::DeadFile),
            (
                "producer_owner",
                keys::producer_owner(ProducerId(1000)),
                Record::ProducerOwner,
            ),
            ("taken", keys::taken(RunId(4)), Record::Taken),
            (
                "high_watermark",
                keys::high_watermark(at),
                Record::HighWatermark,
            ),
            ("log_start", keys::log_start(at), Record::LogStart),
            ("entry", keys::entry(at, 1250), Record::Entry),
            ("groups", keys::groups(), Record::GroupCounter),
            ("group_name", keys::group_name("team/a"), Record::GroupName),
            ("group", keys::group(GroupNum(2)), Record::Group),
            (
                "group_fence",
                keys::group_fence(GroupNum(2)),
                Record::GroupFence,
            ),
            (
                "group_member",
                keys::group_member(GroupNum(2), 5, &member),
                Record::GroupMember,
            ),
            (
                "group_offset",
                keys::group_offset(GroupNum(2), at),
                Record::GroupOffset,
            ),
            (
                "deleted_group",
                keys::deleted_group(GroupNum(2)),
                Record::DeletedGroup,
            ),
        ];
        keys.extend(compaction_keys());
        keys
    }

    /// The keys of compaction, as `every_key` lists the others.
    fn compaction_keys() -> Vec<(&'static str, Vec<u8>, Record)> {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        let lane = Lane {
            class: RetentionClass::B,
            rate: RateClass::Fast,
            number: 3,
        };
        let window = Window(5907);
        let file = keys::lane_file(lane, window, JobId(812), 0);
        vec![
            ("watermark", keys::watermark(), Record::Watermark),
            (
                "watermark_window",
                keys::watermark_window(),
                Record::WatermarkWindow,
            ),
            ("jobs", keys::jobs(), Record::JobCounter),
            ("job", keys::job(JobId(812)), Record::Job),
            ("lane_of", keys::lane_of(at), Record::Lane),
            (
                "lane_window",
                keys::lane_window(lane, window),
                Record::LaneWindow,
            ),
            ("unsealed", keys::unsealed(window, lane), Record::Unsealed),
            (
                "dead_object",
                keys::dead_object(1_764_979_861_000, &file),
                Record::DeadObject,
            ),
        ]
    }

    /// The functions of `keys` that build a prefix or a bound of a scan, not a key that holds a
    /// value.
    const PREFIXES: &[&str] = &[
        "entries",
        "group_members",
        "generation_members",
        "group_offsets",
        "topic_data",
        "files",
        "dead_files",
        "dead_files_end",
        "lanes_of_topic",
        "dead_objects_end",
    ];

    #[test]
    fn every_key_the_broker_writes_has_its_kind() {
        for (function, key, kind) in every_key() {
            let shown = String::from_utf8_lossy(&key);
            assert_eq!(
                Record::of(&key),
                Some(kind),
                "keys::{function}() built {shown}"
            );
        }
    }

    #[test]
    fn a_dead_index_object_and_a_dead_file_of_a_run_have_their_own_kinds() {
        let index = b"gc/00000001764979861000/ix/bf3/5907/812";
        assert_eq!(Record::of(index), Some(Record::DeadObject));
        let file = b"gc/42/00000001764979861000/17";
        assert_eq!(Record::of(file), Some(Record::DeadFile));
    }

    /// A key function added to `keys` without a kind here fails this test, naming it.
    #[test]
    fn every_key_function_is_covered() {
        let source = include_str!("../../../kafka/broker/storage/src/keys.rs");
        let covered: Vec<&str> = every_key().iter().map(|(f, _, _)| *f).collect();
        for signature in source.split("pub fn ").skip(1) {
            let head = signature.split('{').next().unwrap_or_default();
            if !head.contains("-> Vec<u8>") {
                continue;
            }
            let function = head.split('(').next().unwrap_or_default();
            assert!(
                covered.contains(&function) || PREFIXES.contains(&function),
                "keys::{function} builds a key that inspect does not know: add it to every_key \
                 and Record"
            );
        }
    }

    #[test]
    fn a_key_the_broker_does_not_write_has_no_kind() {
        for key in [
            "",
            "t/",
            "t/x",
            "d/1/2",
            "d/1/2/l/x",
            "w/1",
            "gc/1/2",
            "gc/1/x/2",
            "gm/1/2",
            "pl/x",
            "jb/x",
            "la/1",
            "lw/bf3/x",
            "lo/5907/bf3",
            "lo/00000000000000005907",
            "gc/00000001764979861000/zz/1",
            "gc/1764979861000/ln/bf3/5907/812/0",
            "nope",
        ] {
            assert_eq!(Record::of(key.as_bytes()), None, "{key:?}");
        }
    }

    #[test]
    fn a_record_shows_its_fields_by_name() {
        let topic = v::TopicValue {
            name: "orders".to_owned(),
            partitions: 3,
            ..Default::default()
        };
        let shown = Record::Topic.show(&topic.encode_to_vec());
        assert!(shown.contains("name: \"orders\""), "{shown}");
        assert!(shown.contains("partitions: 3"), "{shown}");
        let offset = v::OffsetValue {
            offset: 8,
            ..Default::default()
        };
        let shown = Record::GroupOffset.show(&offset.encode_to_vec());
        assert!(shown.contains("offset: 8"), "{shown}");
    }

    #[test]
    fn a_job_shows_that_it_is_failing() {
        let job = v::JobValue {
            failing: true,
            ..Default::default()
        };
        let shown = Record::Job.show(&job.encode_to_vec());
        assert!(shown.contains("failing: true"), "{shown}");
    }

    #[test]
    fn a_counter_shows_its_number() {
        assert_eq!(Record::IngestCounter.show(b"00000000000000000003"), "3");
        assert_eq!(Record::HighWatermark.show(b"00000000000000001250"), "1250");
    }

    #[test]
    fn a_value_that_does_not_decode_shows_its_bytes() {
        let shown = Record::Topic.show(&[0xff, 0xff]);
        assert!(shown.starts_with("0xffff (not a TopicValue"), "{shown}");
        assert_eq!(describe(b"nope", b"text"), ("?", "text".to_owned()));
    }
}

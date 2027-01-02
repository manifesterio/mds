//! The keys of the `cluster` and `groups` tables. Numbers are plain decimal, except the 20-digit
//! place of a file record and the 20-digit time a dead file is due. Every scan prefix ends with
//! `/`.
use crate::values::{decode_counter, encode_counter};
use mds_kafka_broker_core::ids::{
    FileName, GroupNum, IngestSeq, MemberId, NodeId, ProducerId, RunId, TopicId, TopicName,
    TopicNum, TopicPartition,
};
use mds_kafka_broker_core::lanes::{JobId, Lane, Window};
use std::str::FromStr;

/// The prefix of every topic record, for listing all topics.
pub const TOPICS_PREFIX: &[u8] = b"t/";

/// The prefix of every deleted topic's record, for finding the topics whose data is left to clear.
pub const DELETED_TOPICS_PREFIX: &[u8] = b"td/";

/// The prefix of every run record, for finding the fenced runs that are left to clean up.
pub const RUNS_PREFIX: &[u8] = b"r/";

/// The prefix of every producer's owner, for finding the producers that a fenced run still owns.
pub const PRODUCER_OWNERS_PREFIX: &[u8] = b"po/";

/// The prefix of every broker record, for listing the registered brokers.
pub const BROKERS_PREFIX: &[u8] = b"b/";

/// The prefix of every file record, for reading the files committed after one.
pub const INGEST_PREFIX: &[u8] = b"i/";

/// The prefix of every group record, for listing all groups.
pub const GROUPS_PREFIX: &[u8] = b"g/";

/// The prefix of every deleted group's mark, for finding the groups whose data is left to clear.
pub const DELETED_GROUPS_PREFIX: &[u8] = b"gd/";

/// The prefix of every compaction job, for finding those under way.
pub const JOBS_PREFIX: &[u8] = b"jb/";

/// The prefix of every lane-window record.
pub const LANE_WINDOWS_PREFIX: &[u8] = b"lw/";

/// The prefix of the lane-windows that are not sealed, which a scan returns in the order of their
/// windows.
pub const UNSEALED_PREFIX: &[u8] = b"lo/";

/// The prefix of the queue of dead lane files and index objects. The queues of the runs' files
/// are under it too; a due time has 20 digits and starts with 0, so these keys come first.
pub const DEAD_OBJECTS_PREFIX: &[u8] = b"gc/";

/// A file in the queue of the run that wrote it: all that its key says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadFile {
    pub file: FileName,
    /// When its object may be deleted, by the wall clock.
    pub due_ms: u64,
}

/// The number after `prefix` in a key that is nothing but the two; `None` when the key is not one.
fn numbered<T: FromStr>(key: &[u8], prefix: &[u8]) -> Option<T> {
    let number = std::str::from_utf8(key.strip_prefix(prefix)?).ok()?;
    number.parse().ok()
}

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
    numbered(key, TOPICS_PREFIX).map(TopicNum)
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

/// The number in the key of a deleted topic; `None` when the key is not one.
pub fn deleted_topic_num(key: &[u8]) -> Option<TopicNum> {
    numbered(key, DELETED_TOPICS_PREFIX).map(TopicNum)
}

/// The prefix of everything kept of a topic's partitions: their counters, starts and entries.
pub fn topic_data(num: TopicNum) -> Vec<u8> {
    format!("d/{}/", num.0).into_bytes()
}

/// The last run number given out, as a 20-digit counter.
pub fn runs() -> Vec<u8> {
    b"runs".to_vec()
}

/// One run of a broker.
pub fn run(run: RunId) -> Vec<u8> {
    format!("r/{}", run.0).into_bytes()
}

/// The run in the key of a run record; `None` when the key is not one.
pub fn run_id(key: &[u8]) -> Option<RunId> {
    numbered(key, RUNS_PREFIX).map(RunId)
}

/// The run that currently holds a node id, with its last heartbeat.
pub fn broker(node: NodeId) -> Vec<u8> {
    format!("b/{}", node.0).into_bytes()
}

/// The node id in the key of a broker record; `None` when the key is not one.
pub fn broker_node(key: &[u8]) -> Option<NodeId> {
    numbered(key, BROKERS_PREFIX).map(NodeId)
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

/// The prefix of the committed files of a run whose objects are not deleted yet.
pub fn files(run: RunId) -> Vec<u8> {
    format!("w/{}/", run.0).into_bytes()
}

/// A dead file in the queue of the run that wrote it, at the time its object is due to be deleted.
/// The key says everything: its value is empty.
pub fn dead_file(dead: DeadFile) -> Vec<u8> {
    let DeadFile { file, due_ms } = dead;
    format!("gc/{}/{due_ms:020}/{}", file.run.0, file.seq).into_bytes()
}

/// The dead file of a key in a run's queue; `None` when the key is not one.
pub fn dead_file_at(key: &[u8]) -> Option<DeadFile> {
    let rest = std::str::from_utf8(key.strip_prefix(b"gc/")?).ok()?;
    let mut parts = rest.split('/');
    let (run, due, seq) = (parts.next()?, parts.next()?, parts.next()?);
    let file = FileName {
        run: RunId(run.parse().ok()?),
        seq: seq.parse().ok()?,
    };
    let due_ms = decode_counter(due.as_bytes()).ok()?;
    parts.next().is_none().then_some(DeadFile { file, due_ms })
}

/// The prefix of the queue of a run's dead files, which a scan returns in the order they are due.
pub fn dead_files(run: RunId) -> Vec<u8> {
    format!("gc/{}/", run.0).into_bytes()
}

/// Where the files of a run that are due at `now_ms` end in its queue: their keys are before this
/// one, and the keys of the files due later are after it.
pub fn dead_files_end(run: RunId, now_ms: u64) -> Vec<u8> {
    // `0` is the byte after `/`.
    format!("gc/{}/{now_ms:020}0", run.0).into_bytes()
}

/// The run that owns a producer, and the runs that owned it shortly before.
pub fn producer_owner(producer: ProducerId) -> Vec<u8> {
    format!("po/{}", producer.0).into_bytes()
}

/// The producer in the key of its owner; `None` when the key is not one.
pub fn owned_producer(key: &[u8]) -> Option<ProducerId> {
    numbered(key, PRODUCER_OWNERS_PREFIX).map(ProducerId)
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

/// The last group number given out, as a 20-digit counter.
pub fn groups() -> Vec<u8> {
    b"groups".to_vec()
}

/// The number of the group with this name.
pub fn group_name(name: &str) -> Vec<u8> {
    format!("gn/{name}").into_bytes()
}

/// The group with this number.
pub fn group(num: GroupNum) -> Vec<u8> {
    format!("g/{}", num.0).into_bytes()
}

/// The number in the key of a group record; `None` when the key is not one.
pub fn group_num(key: &[u8]) -> Option<GroupNum> {
    numbered(key, GROUPS_PREFIX).map(GroupNum)
}

/// Who owns the group and since when. Every write of the group checks it first.
pub fn group_fence(num: GroupNum) -> Vec<u8> {
    format!("ge/{}", num.0).into_bytes()
}

/// The prefix of the members of every generation of a group.
pub fn group_members(num: GroupNum) -> Vec<u8> {
    format!("gm/{}/", num.0).into_bytes()
}

/// The prefix of the members of one generation of a group.
pub fn generation_members(num: GroupNum, generation: i32) -> Vec<u8> {
    format!("gm/{}/{generation}/", num.0).into_bytes()
}

/// One member of a generation of a group.
pub fn group_member(num: GroupNum, generation: i32, member: &MemberId) -> Vec<u8> {
    format!("gm/{}/{generation}/{}", num.0, member.0).into_bytes()
}

/// The generation and the member in the key of a member record; `None` when the key is not one.
/// A member id may contain `/`: it is everything after the generation's.
pub fn group_member_at(key: &[u8]) -> Option<(i32, MemberId)> {
    let rest = std::str::from_utf8(key.strip_prefix(b"gm/")?).ok()?;
    let (num, rest) = rest.split_once('/')?;
    let (generation, member) = rest.split_once('/')?;
    num.parse::<u64>().ok()?;
    let generation = generation.parse().ok()?;
    (!member.is_empty()).then(|| (generation, MemberId(member.to_owned())))
}

/// The prefix of the offsets a group committed.
pub fn group_offsets(num: GroupNum) -> Vec<u8> {
    format!("go/{}/", num.0).into_bytes()
}

/// The offset a group committed for a partition.
pub fn group_offset(num: GroupNum, at: TopicPartition) -> Vec<u8> {
    format!("go/{}/{}/{}", num.0, at.topic.0, at.partition).into_bytes()
}

/// The partition in the key of an offset record; `None` when the key is not one.
pub fn group_offset_at(key: &[u8]) -> Option<TopicPartition> {
    let rest = std::str::from_utf8(key.strip_prefix(b"go/")?).ok()?;
    let mut parts = rest.split('/');
    let (num, topic, partition) = (parts.next()?, parts.next()?, parts.next()?);
    num.parse::<u64>().ok()?;
    let at = TopicPartition {
        topic: TopicNum(topic.parse().ok()?),
        partition: partition.parse().ok()?,
    };
    parts.next().is_none().then_some(at)
}

/// A group that is being deleted, until its members and offsets are cleared.
pub fn deleted_group(num: GroupNum) -> Vec<u8> {
    format!("gd/{}", num.0).into_bytes()
}

/// The number in the key of a deleted group's mark; `None` when the key is not one.
pub fn deleted_group_num(key: &[u8]) -> Option<GroupNum> {
    numbered(key, DELETED_GROUPS_PREFIX).map(GroupNum)
}

/// Every file record up to this one is split, as a 20-digit counter.
pub fn watermark() -> Vec<u8> {
    b"pl/wm".to_vec()
}

/// The window of the last file record that is split, as a 20-digit counter.
pub fn watermark_window() -> Vec<u8> {
    b"pl/w".to_vec()
}

/// The last job number given out, as a 20-digit counter.
pub fn jobs() -> Vec<u8> {
    b"jobs".to_vec()
}

/// One compaction job.
pub fn job(job: JobId) -> Vec<u8> {
    format!("jb/{}", job.0).into_bytes()
}

/// The number in the key of a job; `None` when the key is not one.
pub fn job_id(key: &[u8]) -> Option<JobId> {
    numbered(key, JOBS_PREFIX).map(JobId)
}

/// The lane a partition's data goes to.
pub fn lane_of(at: TopicPartition) -> Vec<u8> {
    format!("la/{}/{}", at.topic.0, at.partition).into_bytes()
}

/// The prefix of the lanes of a topic's partitions.
pub fn lanes_of_topic(num: TopicNum) -> Vec<u8> {
    format!("la/{}/", num.0).into_bytes()
}

/// One window of one lane.
pub fn lane_window(lane: Lane, window: Window) -> Vec<u8> {
    format!("lw/{lane}/{}", window.0).into_bytes()
}

/// The lane and window in the key of a lane-window; `None` when the key is not one.
pub fn lane_window_at(key: &[u8]) -> Option<(Lane, Window)> {
    let rest = std::str::from_utf8(key.strip_prefix(LANE_WINDOWS_PREFIX)?).ok()?;
    let (lane, window) = rest.split_once('/')?;
    Some((lane.parse().ok()?, Window(window.parse().ok()?)))
}

/// A lane-window that is not sealed, under its window at its 20-digit place. The key says
/// everything: its value is empty.
pub fn unsealed(window: Window, lane: Lane) -> Vec<u8> {
    format!("lo/{:020}/{lane}", window.0).into_bytes()
}

/// The window and lane in the key of an unsealed lane-window; `None` when the key is not one.
pub fn unsealed_at(key: &[u8]) -> Option<(Window, Lane)> {
    let rest = std::str::from_utf8(key.strip_prefix(UNSEALED_PREFIX)?).ok()?;
    let (window, lane) = rest.split_once('/')?;
    let window = decode_counter(window.as_bytes()).ok()?;
    Some((Window(window), lane.parse().ok()?))
}

/// A dead lane file or index object, by its name, at the time it is due to be deleted.
pub fn dead_object(due_ms: u64, object: &str) -> Vec<u8> {
    format!("gc/{due_ms:020}/{object}").into_bytes()
}

/// The due time and the name in a key of the queue of dead objects; `None` when the key is not
/// one.
pub fn dead_object_at(key: &[u8]) -> Option<(u64, String)> {
    let rest = std::str::from_utf8(key.strip_prefix(DEAD_OBJECTS_PREFIX)?).ok()?;
    let (due, name) = rest.split_once('/')?;
    let due_ms = decode_counter(due.as_bytes()).ok()?;
    let named = name.starts_with("ln/") || name.starts_with("ix/");
    named.then(|| (due_ms, name.to_owned()))
}

/// Where the objects that are due at `now_ms` end in their queue, as [`dead_files_end`].
pub fn dead_objects_end(now_ms: u64) -> Vec<u8> {
    // `0` is the byte after `/`.
    format!("gc/{now_ms:020}0").into_bytes()
}

/// The name of a lane file, below the cluster id.
pub fn lane_file(lane: Lane, window: Window, job: JobId, number: u32) -> String {
    format!("ln/{lane}/{}/{}/{number}", window.0, job.0)
}

/// The lane, window, job and number in the name of a lane file; `None` when the name is not
/// one.
pub fn lane_file_at(name: &str) -> Option<(Lane, Window, JobId, u32)> {
    let mut parts = name.strip_prefix("ln/")?.split('/');
    let lane = parts.next()?.parse().ok()?;
    let window = Window(parts.next()?.parse().ok()?);
    let job = JobId(parts.next()?.parse().ok()?);
    let number = parts.next()?.parse().ok()?;
    parts
        .next()
        .is_none()
        .then_some((lane, window, job, number))
}

/// The name of an index object, below the cluster id.
pub fn index_object(lane: Lane, window: Window, job: JobId) -> String {
    format!("ix/{lane}/{}/{}", window.0, job.0)
}

/// The name of the lane file `number` of `job` in the lane-window of the index object `index`;
/// `None` when `index` is not the name of an index object.
pub fn lane_file_beside(index: &str, job: JobId, number: u32) -> Option<String> {
    let (lane_window, index_job) = index.strip_prefix("ix/")?.rsplit_once('/')?;
    let (lane, window) = lane_window.split_once('/')?;
    index_job.parse::<u64>().ok()?;
    let window = Window(window.parse().ok()?);
    Some(lane_file(lane.parse().ok()?, window, job, number))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mds_kafka_broker_core::lanes::{RateClass, RetentionClass};

    #[test]
    fn the_keys_of_compaction() {
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        let lane = Lane {
            class: RetentionClass::B,
            rate: RateClass::Fast,
            number: 3,
        };
        let (window, id) = (Window(5907), JobId(812));
        assert_eq!(watermark(), b"pl/wm");
        assert_eq!(watermark_window(), b"pl/w");
        assert_eq!(jobs(), b"jobs");
        assert_eq!(job(id), b"jb/812");
        assert!(job(id).starts_with(JOBS_PREFIX));
        assert_eq!(job_id(b"jb/812"), Some(id));
        assert_eq!(job_id(b"jobs"), None);
        assert_eq!(lane_of(at), b"la/17/3");
        assert_eq!(lanes_of_topic(at.topic), b"la/17/");
        assert_eq!(lane_window(lane, window), b"lw/bf3/5907");
        assert!(lane_window(lane, window).starts_with(LANE_WINDOWS_PREFIX));
        assert_eq!(lane_file(lane, window, id, 0), "ln/bf3/5907/812/0");
        assert_eq!(index_object(lane, window, id), "ix/bf3/5907/812");
        let dead = dead_object(1_764_979_861_000, &lane_file(lane, window, id, 0));
        assert_eq!(dead, b"gc/00000001764979861000/ln/bf3/5907/812/0");
        assert!(dead.starts_with(DEAD_OBJECTS_PREFIX));
    }

    #[test]
    fn the_lane_file_beside_an_index_object_is_named_from_its_lane_and_window() {
        let beside = |index| lane_file_beside(index, JobId(812), 0);
        assert_eq!(
            beside("ix/bf9/5907/830").as_deref(),
            Some("ln/bf9/5907/812/0")
        );
        assert_eq!(
            lane_file_beside("ix/ks15/0/1", JobId(7), 3).as_deref(),
            Some("ln/ks15/0/7/3")
        );
        for other in [
            "",
            "ix",
            "ix/bf9/5907",
            "ix/bf9/5907/830/0",
            "ix/zz9/5907/830",
            "ix/bf9/window/830",
            "ix/bf9/5907/job",
            "ln/bf9/5907/812/0",
            "wal/42/17",
        ] {
            assert_eq!(beside(other), None, "{other:?} is no index object");
        }
    }

    #[test]
    fn a_lane_is_named_by_its_classes_and_number() {
        let classes = [
            (RetentionClass::A, "a"),
            (RetentionClass::B, "b"),
            (RetentionClass::C, "c"),
            (RetentionClass::N, "n"),
            (RetentionClass::K, "k"),
        ];
        for (class, letter) in classes {
            for (rate, speed) in [(RateClass::Fast, "f"), (RateClass::Slow, "s")] {
                let lane = Lane {
                    class,
                    rate,
                    number: 15,
                };
                assert_eq!(lane.to_string(), format!("{letter}{speed}15"));
            }
        }
    }

    #[test]
    fn the_queue_of_dead_objects_comes_before_the_queues_of_runs_and_is_apart_from_them() {
        let planners = dead_object(u64::from(u32::MAX), "ix/bf3/5907/812");
        for run in [1, 42, u64::MAX] {
            assert!(planners < dead_files(RunId(run)), "run {run}");
        }
        assert_eq!(dead_file_at(&planners), None);
        assert_eq!(dead_file_at(&dead_object(9, "ln/bf3/5907/812/0")), None);
    }

    #[test]
    fn a_key_of_the_queue_of_dead_objects_gives_its_due_time_and_name_and_other_keys_give_none() {
        for (due_ms, name) in [
            (1_764_979_861_000, "ln/bf9/5907/812/0"),
            (1_764_979_861_000, "ix/bf9/5907/830"),
            (0, "ln/ks15/0/1/0"),
            (u64::MAX, "ix/af0/0/1"),
        ] {
            let read = dead_object_at(&dead_object(due_ms, name));
            assert_eq!(read, Some((due_ms, name.to_owned())));
        }
        let of_a_run = dead_file(DeadFile {
            file: FileName {
                run: RunId(42),
                seq: 17,
            },
            due_ms: 1_764_979_861_000,
        });
        assert_eq!(dead_object_at(&of_a_run), None, "the queue of a run");
        for key in [
            &b"gc/"[..],
            b"gc/00000001764979861000",
            b"gc/00000001764979861000/",
            b"gc/00000001764979861000/17",
            b"gc/00000001764979861000/wal/42/17",
            b"gc/1764979861000/ln/bf9/5907/812/0",
            b"gc/0000000176497986100x/ln/bf9/5907/812/0",
            b"gc/42/00000001764979861000/ln/bf9/5907/812/0",
            b"lw/00000001764979861000/ln/bf9/5907/812/0",
        ] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(dead_object_at(key), None, "{shown:?}");
        }
    }

    #[test]
    fn the_objects_due_now_are_before_the_bound_and_those_due_later_after_it() {
        for now_ms in [0, 9, 10, 1_764_979_861_000] {
            let bound = dead_objects_end(now_ms);
            for name in ["ix/bf3/5907/812", "ln/kf15/0/1/0"] {
                assert!(dead_object(now_ms, name) < bound, "due now, at {now_ms}");
                let later = dead_object(now_ms + 1, name);
                assert!(later > bound, "due later than {now_ms}");
            }
        }
    }

    #[test]
    fn the_lanes_of_a_topic_are_under_its_prefix_alone() {
        let lane = |topic| {
            lane_of(TopicPartition {
                topic: TopicNum(topic),
                partition: 3,
            })
        };
        assert!(lane(17).starts_with(&lanes_of_topic(TopicNum(17))));
        assert!(!lane(170).starts_with(&lanes_of_topic(TopicNum(17))));
    }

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
    fn the_keys_of_the_jobs() {
        let (run, topic) = (RunId(9), TopicNum(17));
        let at = TopicPartition {
            topic,
            partition: 3,
        };
        let file = FileName { run, seq: 120 };
        let dead = DeadFile {
            file,
            due_ms: 1_764_979_861_000,
        };
        assert_eq!(dead_file(dead), b"gc/9/00000001764979861000/120");
        assert!(dead_file(dead).starts_with(&dead_files(run)));
        assert_eq!(super::files(run), b"w/9/");
        assert!(super::file(file).starts_with(&super::files(run)));
        assert_eq!(topic_data(topic), b"d/17/");
        for key in [high_watermark(at), log_start(at), entry(at, 1250)] {
            assert!(key.starts_with(&topic_data(topic)), "{key:?}");
        }
        assert!(super::run(run).starts_with(RUNS_PREFIX));
        assert!(deleted_topic(topic).starts_with(DELETED_TOPICS_PREFIX));
        assert!(producer_owner(ProducerId(7)).starts_with(PRODUCER_OWNERS_PREFIX));
    }

    #[test]
    fn a_run_or_topic_number_is_not_the_prefix_of_another() {
        assert!(!dead_files(RunId(90)).starts_with(&dead_files(RunId(9))));
        assert!(!super::files(RunId(90)).starts_with(&super::files(RunId(9))));
        assert!(!topic_data(TopicNum(170)).starts_with(&topic_data(TopicNum(17))));
    }

    #[test]
    fn the_files_due_now_are_before_the_bound_and_those_due_later_after_it() {
        let run = RunId(9);
        let key = |due_ms, seq| {
            let file = FileName { run, seq };
            dead_file(DeadFile { file, due_ms })
        };
        for now_ms in [0, 9, 10, 1_764_979_861_000] {
            let bound = dead_files_end(run, now_ms);
            for seq in [1, 10, u64::MAX] {
                assert!(key(now_ms, seq) < bound, "due now, at {now_ms}");
                assert!(key(now_ms + 1, seq) > bound, "due later than {now_ms}");
            }
        }
        assert!(key(u64::MAX, u64::MAX) < dead_files_end(run, u64::MAX));
        assert!(key(9, 1) < key(10, 1), "the time due is in number order");
    }

    #[test]
    fn a_key_of_a_queue_gives_its_dead_file_and_other_keys_give_none() {
        for (run, seq, due_ms) in [
            (0, 0, 0),
            (9, 120, 1_764_979_861_000),
            (u64::MAX, 1, u64::MAX),
        ] {
            let file = FileName {
                run: RunId(run),
                seq,
            };
            let dead = DeadFile { file, due_ms };
            assert_eq!(dead_file_at(&dead_file(dead)), Some(dead));
        }
        for key in [
            &b"gc/9/"[..],
            b"gc/9/00000001764979861000",
            b"gc/9/00000001764979861000/",
            b"gc/9/00000001764979861000/x",
            b"gc/9/1764979861000/120",
            b"gc/x/00000001764979861000/120",
            b"gc/9/00000001764979861000/120/1",
            b"w/9/00000001764979861000/120",
        ] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(dead_file_at(key), None, "{shown:?}");
        }
    }

    #[test]
    fn the_keys_the_jobs_scan_give_their_number_and_other_keys_give_none() {
        for num in [0, 1, 9, u64::MAX] {
            let topic = TopicNum(num);
            assert_eq!(deleted_topic_num(&deleted_topic(topic)), Some(topic));
            assert_eq!(run_id(&super::run(RunId(num))), Some(RunId(num)));
        }
        for producer in [0, 48_000, i64::MAX] {
            let producer = ProducerId(producer);
            assert_eq!(owned_producer(&producer_owner(producer)), Some(producer));
        }
        for key in [&b"td/"[..], b"td/x", b"t/9", b"td/9/1"] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(deleted_topic_num(key), None, "{shown:?}");
        }
        for key in [&b"r/"[..], b"r/x", b"runs", b"r/9/1"] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(run_id(key), None, "{shown:?}");
        }
        for key in [&b"po/"[..], b"po/x", b"pt/9", b"po/9/1"] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(owned_producer(key), None, "{shown:?}");
        }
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

    #[test]
    fn the_keys_of_a_group() {
        let num = GroupNum(9);
        let at = TopicPartition {
            topic: TopicNum(17),
            partition: 3,
        };
        assert_eq!(groups(), b"groups");
        assert_eq!(group_name("payments-svc"), b"gn/payments-svc");
        assert_eq!(group(num), b"g/9");
        assert_eq!(group_fence(num), b"ge/9");
        assert_eq!(group_members(num), b"gm/9/");
        assert_eq!(generation_members(num, 7), b"gm/9/7/");
        let member = MemberId("consumer-1-9b2e".to_owned());
        assert_eq!(group_member(num, 7, &member), b"gm/9/7/consumer-1-9b2e");
        assert!(group_member(num, 7, &member).starts_with(&generation_members(num, 7)));
        assert!(generation_members(num, 7).starts_with(&group_members(num)));
        assert_eq!(group_offsets(num), b"go/9/");
        assert_eq!(group_offset(num, at), b"go/9/17/3");
        assert!(group_offset(num, at).starts_with(&group_offsets(num)));
        assert_eq!(deleted_group(num), b"gd/9");
    }

    #[test]
    fn a_group_number_is_not_the_prefix_of_another() {
        let (nine, ninety) = (GroupNum(9), GroupNum(90));
        assert!(!group_members(ninety).starts_with(&group_members(nine)));
        assert!(!group_offsets(ninety).starts_with(&group_offsets(nine)));
        assert!(!generation_members(nine, 70).starts_with(&generation_members(nine, 7)));
    }

    #[test]
    fn the_prefixes_of_groups_do_not_cover_the_other_group_keys() {
        let num = GroupNum(9);
        for key in [
            group_name("x"),
            group_fence(num),
            group_member(num, 1, &MemberId("m".to_owned())),
            deleted_group(num),
        ] {
            assert!(!key.starts_with(GROUPS_PREFIX), "{key:?}");
        }
        assert!(group(num).starts_with(GROUPS_PREFIX));
        assert!(deleted_group(num).starts_with(DELETED_GROUPS_PREFIX));
    }

    #[test]
    fn a_group_and_a_deleted_group_give_their_number() {
        for num in [0, 1, 9, u64::MAX] {
            assert_eq!(group_num(&group(GroupNum(num))), Some(GroupNum(num)));
            let deleted = deleted_group(GroupNum(num));
            assert_eq!(deleted_group_num(&deleted), Some(GroupNum(num)));
        }
        for key in [
            &b"g/"[..],
            b"g/x",
            b"g/-1",
            b"ge/9",
            b"gd/9",
            b"t/9",
            b"g/9/1",
        ] {
            assert_eq!(group_num(key), None, "{:?}", String::from_utf8_lossy(key));
        }
        for key in [&b"gd/"[..], b"gd/x", b"g/9", b"gd/9/1"] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(deleted_group_num(key), None, "{shown:?}");
        }
    }

    #[test]
    fn a_member_id_may_contain_slashes() {
        let num = GroupNum(9);
        for id in ["consumer-1-9b2e", "a/b", "/", "a//b/", "x/7/y", "-1"] {
            let member = MemberId(id.to_owned());
            for generation in [0, 7, i32::MAX] {
                let key = group_member(num, generation, &member);
                assert_eq!(
                    group_member_at(&key),
                    Some((generation, member.clone())),
                    "{id}"
                );
            }
        }
    }

    #[test]
    fn a_key_that_is_not_a_member_has_no_member_id() {
        for key in [
            &b"gm/9/7/"[..],
            b"gm/9/7",
            b"gm/9/",
            b"gm/x/7/m",
            b"gm/9/x/m",
            b"gm/9/99999999999/m",
            b"go/9/7/m",
            b"g/9/7/m",
        ] {
            assert_eq!(
                group_member_at(key),
                None,
                "{:?}",
                String::from_utf8_lossy(key)
            );
        }
    }

    #[test]
    fn an_offset_key_gives_its_partition_and_other_keys_give_none() {
        let num = GroupNum(9);
        for (topic, partition) in [(0, 0), (17, 3), (u64::MAX, u32::MAX)] {
            let at = TopicPartition {
                topic: TopicNum(topic),
                partition,
            };
            assert_eq!(group_offset_at(&group_offset(num, at)), Some(at));
        }
        for key in [
            &b"go/9/"[..],
            b"go/9/17",
            b"go/9/17/",
            b"go/9/17/x",
            b"go/9/17/-1",
            b"go/9/17/3/",
            b"go/9/17/3/4",
            b"go/x/17/3",
            b"gm/9/17/3",
        ] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(group_offset_at(key), None, "{shown:?}");
        }
    }

    #[test]
    fn an_unsealed_lane_window_is_keyed_by_its_window_first_and_read_back() {
        let (lane, other): (Lane, Lane) = ("bf9".parse().unwrap(), "as2".parse().unwrap());
        let key = unsealed(Window(5907), lane);
        assert_eq!(key, b"lo/00000000000000005907/bf9");
        assert!(key.starts_with(UNSEALED_PREFIX));
        assert_eq!(unsealed_at(&key), Some((Window(5907), lane)));
        // In the order of the windows, whatever the lanes.
        assert!(unsealed(Window(999), lane) < unsealed(Window(1000), other));
        assert!(unsealed(Window(1000), other) < unsealed(Window(1000), lane));
        for key in [
            &b"lo/"[..],
            b"lo/5907/bf9",
            b"lo/00000000000000005907",
            b"lo/00000000000000005907/",
            b"lo/00000000000000005907/xx9",
            b"lo/00000000000000005907/bf9/0",
            b"lw/bf9/5907",
        ] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(unsealed_at(key), None, "{shown:?}");
        }
    }

    #[test]
    fn a_lane_window_key_gives_its_lane_and_window_and_other_keys_give_none() {
        let lane = "bf3".parse().unwrap();
        let key = lane_window(lane, Window(5907));
        assert_eq!(lane_window_at(&key), Some((lane, Window(5907))));
        for key in [
            &b"lw/"[..],
            b"lw/bf3",
            b"lw/bf3/",
            b"lw/bf3/x",
            b"lw/xx3/5907",
            b"lw/bf3/5907/1",
            b"lo/bf3/5907",
            b"ln/bf3/5907",
        ] {
            let shown = String::from_utf8_lossy(key);
            assert_eq!(lane_window_at(key), None, "{shown:?}");
        }
    }

    #[test]
    fn a_lane_file_name_is_read_back_and_other_names_are_not_one() {
        let lane = "bf9".parse().unwrap();
        let name = lane_file(lane, Window(5907), JobId(812), 3);
        assert_eq!(name, "ln/bf9/5907/812/3");
        let read = lane_file_at(&name);
        assert_eq!(read, Some((lane, Window(5907), JobId(812), 3)));
        for other in [
            "ix/bf9/5907/812",
            "wal/42/19",
            "ln/bf9/5907/812",
            "ln/bf9/5907/812/3/4",
            "ln/xx9/5907/812/3",
            "ln/bf9/x/812/3",
            "ln/bf9/5907/x/3",
            "ln/bf9/5907/812/x",
        ] {
            assert_eq!(lane_file_at(other), None, "{other}");
        }
    }
}

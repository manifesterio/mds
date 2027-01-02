//! What retention removes: where a partition's log starts after a pass, and which file records
//! hold nothing live any more. Pure: the caller reads the configs, the slices and the clock.
use crate::configs::ConfigOverrides;
use crate::ids::IngestSeq;

/// A run of a partition's records in one committed file, as retention counts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogSlice {
    /// The file record that lists it.
    pub seq: IngestSeq,
    /// The offset just after its last record: the slice is live while the log starts before it.
    pub end: u64,
    pub bytes: u64,
    /// When its file was committed. 0 when the file record holds no time, so that the slice is
    /// older than any retention.
    pub created_ms: u64,
}

/// A row of a partition's log as retention over windows counts it: an entry, or the record of a
/// sealed window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogRow {
    /// The offset just after its last record.
    pub end: u64,
    pub bytes: u64,
    /// When its window ended; `None` for an entry, whose window is not sealed and does not expire.
    pub closed_ms: Option<u64>,
}

/// What a topic's configs say of removing its oldest records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    /// `retention.ms`: a slice older than this goes. `None` for no limit.
    pub ms: Option<u64>,
    /// `retention.bytes`: the oldest slices go while the bytes left stay at or above this. `None`
    /// for no limit.
    pub bytes: Option<u64>,
}

impl Retention {
    /// The retention of a topic with these overrides, over Kafka 3.9.1's defaults; a limit of -1
    /// is no limit. `None` when `cleanup.policy` does not hold `delete`: the topic is only
    /// compacted, so retention skips it and DeleteRecords on it is refused.
    pub fn of(overrides: &ConfigOverrides) -> Option<Self> {
        let limit = |name| {
            let limit = overrides.value(name).parse::<i64>().ok()?;
            u64::try_from(limit).ok()
        };
        let mut policies = overrides.value("cleanup.policy").split(',');
        let deletes = policies.any(|policy| policy.trim() == "delete");
        deletes.then(|| Self {
            ms: limit("retention.ms"),
            bytes: limit("retention.bytes"),
        })
    }

    /// Where a partition's log starts after a pass at `now_ms`, given where it starts now and its
    /// slices, oldest first. The slices from the oldest that are past `retention.ms` go, up to the
    /// first that is not, and then those that `retention.bytes` lets go. The answer is `start` or
    /// the end of a slice past it, so the start never goes back and never passes the end of the
    /// log.
    pub fn new_start(&self, slices: &[LogSlice], mut start: u64, now_ms: u64) -> u64 {
        let old = |slice: &LogSlice| {
            let age = now_ms.saturating_sub(slice.created_ms);
            self.ms.is_some_and(|ms| slice.created_ms == 0 || age > ms)
        };
        let live = &slices[slices.partition_point(|slice| slice.end <= start)..];
        let mut left: u64 = live.iter().map(|slice| slice.bytes).sum();
        let mut all_old = true;
        for slice in live {
            left -= slice.bytes;
            all_old = all_old && old(slice);
            if !all_old && self.bytes.is_none_or(|limit| left < limit) {
                break;
            }
            start = slice.end;
        }
        start
    }

    /// Where a partition's log starts after a pass at `now_ms`, given its rows, oldest first: past
    /// the sealed windows that ended longer ago than `retention.ms`, and then past those that
    /// `retention.bytes` lets go. Never back, and never into an entry. A window that ends after
    /// `now_ms`, as the current one and one sealed by a clock that is ahead do, has no age.
    pub fn start_over_rows(&self, rows: &[LogRow], mut start: u64, now_ms: u64) -> u64 {
        let live = &rows[rows.partition_point(|row| row.end <= start)..];
        let mut left: u64 = live.iter().map(|row| row.bytes).sum();
        let mut all_old = true;
        for row in live {
            let Some(closed_ms) = row.closed_ms else {
                break;
            };
            left -= row.bytes;
            let age = now_ms.saturating_sub(closed_ms);
            all_old = all_old && self.ms.is_some_and(|ms| age > ms);
            if !all_old && self.bytes.is_none_or(|limit| left < limit) {
                break;
            }
            start = row.end;
        }
        start
    }
}

/// The trim point: every file record before it is dead, and the record at it may be live. It is
/// the place of the first live slice of any partition, and `as_of + 1` when there is none.
///
/// `logs` gives each partition that exists: its slices, oldest first, and where its log starts. A
/// deleted topic's partitions are left out, so their slices count as dead. `as_of` is the last file
/// record committed before the topics were listed: a later one may hold a slice of a topic newer
/// than the list, so none after it is taken for dead.
pub fn trim_point<'a>(
    logs: impl IntoIterator<Item = (&'a [LogSlice], u64)>,
    as_of: IngestSeq,
) -> IngestSeq {
    let first_live = logs.into_iter().filter_map(|(slices, start)| {
        let live = slices.partition_point(|slice| slice.end <= start);
        slices.get(live).map(|slice| slice.seq)
    });
    first_live.fold(IngestSeq(as_of.0.saturating_add(1)), Ord::min)
}

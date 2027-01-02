//! What leaves the tables once nothing reads it: the sealed lane-windows that no partition
//! holds, the queue of dead lane files and index objects, and the file records that are split.
use super::{Compaction, LaneWindow, PUTS_AT_ONCE, lane_window};
use crate::keys;
use crate::kv::{Cond, Consistency, Entry, StoreError, check, corrupt, delete, put};
use crate::values::LaneWindowState;
use mds_kafka_broker_core::ids::IngestSeq;
use pulicat_proto::v1::Op;

/// A lane file or an index object in the queue of dead objects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadObject {
    /// When it may be deleted, by the wall clock.
    pub due_ms: u64,
    /// Its name, below the cluster id.
    pub name: String,
    /// The multipart upload that may still be open under the name.
    pub upload_id: Option<String>,
}

impl Compaction {
    /// Every sealed lane-window, in the order of the keys, read in pages. A record that does
    /// not decode comes as its error, so that it hides no other.
    pub async fn sealed_windows(&self) -> Result<Vec<Result<LaneWindow, StoreError>>, StoreError> {
        let newest = Consistency::Linearizable;
        let found = self.kv.scan_all(keys::LANE_WINDOWS_PREFIX, newest).await?;
        let unsealed = |record: &LaneWindow| record.state != LaneWindowState::Sealed;
        let records = found.iter().map(keyed);
        let sealed = records.filter(|record| !record.as_ref().is_ok_and(unsealed));
        Ok(sealed.collect())
    }

    /// Frees the sealed lane-window `held`, which no partition holds: queues `objects`, its lane
    /// files and its index object, due at `due_ms`, 99 a Submit, and deletes its record in the
    /// last. Every Submit checks that the record is as it was read, so that of two planners one
    /// queues. A sealed lane-window that is free stays free, so a free that stopped halfway is
    /// sent again whole, and its objects are then queued twice. Whether it was freed.
    pub async fn free(
        &self,
        held: &LaneWindow,
        objects: &[String],
        due_ms: u64,
    ) -> Result<bool, StoreError> {
        let record = keys::lane_window(held.lane, held.window);
        let read = Cond::Version(held.version);
        let dead = |name: &String| {
            let key = keys::dead_object(due_ms, name);
            put(key, Vec::new(), Cond::Unconditional)
        };
        let mut pages = objects.chunks(PUTS_AT_ONCE);
        let last = pages.next_back().unwrap_or_default().iter().map(dead);
        for page in pages {
            let held = check(record.clone(), read);
            let ops = page.iter().map(dead).chain([held]).collect();
            if !self.submitted(ops).await? {
                return Ok(false);
            }
        }
        let ops = last.chain([delete(record, read)]).collect();
        self.submitted(ops).await
    }

    /// The objects of the queue that are due at `now_ms`, the first due first, up to 100. The
    /// caller calls again once these are off the queue. The queues of the runs come after every
    /// object and are never returned.
    pub async fn due_objects(&self, now_ms: u64) -> Result<Vec<DeadObject>, StoreError> {
        let end = keys::dead_objects_end(now_ms);
        let first = self.oldest(keys::DEAD_OBJECTS_PREFIX).await?.into_iter();
        let due = first.take_while(|entry| entry.key < end);
        due.map(queued).collect()
    }

    /// The first 100 keys under `prefix`, at the newest state: the most that one Submit deletes.
    async fn oldest(&self, prefix: &[u8]) -> Result<Vec<Entry>, StoreError> {
        self.kv.first(prefix, 100, Consistency::Linearizable).await
    }

    /// Takes objects that were deleted, a page that [`due_objects`](Self::due_objects) gave, off
    /// the queue in one Submit. Safe to repeat.
    pub async fn collected(&self, objects: &[DeadObject]) -> Result<(), StoreError> {
        let key = |dead: &DeadObject| keys::dead_object(dead.due_ms, &dead.name);
        let ops = objects.iter().map(key).map(gone).collect();
        self.submitted(ops).await.map(drop)
    }

    /// Deletes the oldest file records up to `through`, the watermark: at most 100, in one
    /// Submit, in order, so that no record is left before one that is gone. Nothing is queued:
    /// the finish of a split queued its files. Whether records up to `through` may be left; the
    /// caller calls again until none are.
    pub async fn trim(&self, through: IngestSeq) -> Result<bool, StoreError> {
        let at = keys::file_record(through);
        let oldest = self.oldest(keys::INGEST_PREFIX).await?;
        let split = oldest.into_iter().map(|entry| entry.key);
        let split: Vec<_> = split.take_while(|key| *key <= at).collect();
        let more = split.last().is_some_and(|last| *last < at);
        if !split.is_empty() {
            let ops = split.into_iter().map(gone).collect();
            self.submitted(ops).await?;
        }
        Ok(more)
    }
}

/// The lane-window read at a key under `lw/`.
fn keyed(entry: &Entry) -> Result<LaneWindow, StoreError> {
    let at = keys::lane_window_at(&entry.key);
    let (lane, window) = at.ok_or_else(|| corrupt(&entry.key, "not a lane-window"))?;
    lane_window(lane, window, entry)
}

/// The dead object read at a key of the queue: its value is the upload id as text, empty when
/// there is none.
fn queued(entry: Entry) -> Result<DeadObject, StoreError> {
    let at = keys::dead_object_at(&entry.key);
    let (due_ms, name) = at.ok_or_else(|| corrupt(&entry.key, "not a dead object"))?;
    let upload_id = String::from_utf8(entry.value).map_err(|e| corrupt(&entry.key, e))?;
    let upload_id = Some(upload_id).filter(|id| !id.is_empty());
    Ok(DeadObject {
        due_ms,
        name,
        upload_id,
    })
}

/// The delete of `key`, whatever it holds.
fn gone(key: Vec<u8>) -> Op {
    delete(key, Cond::Unconditional)
}

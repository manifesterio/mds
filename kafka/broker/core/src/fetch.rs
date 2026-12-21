//! Choosing the batches of a fetch answer from the bytes stored.
use bytes::Bytes;
use mds_kafka_protocol::record::deflated::{self, BATCH_OVERHEAD};
use mds_kafka_protocol::record::inflated;
use std::ops::ControlFlow;

/// The bytes of a batch before its `batch_length` counts: its base offset and the length itself.
const LENGTH_PREFIX: usize = 12;

/// The batches chosen for one partition of a fetch answer.
#[derive(Clone, Debug, PartialEq)]
pub struct Picked {
    pub batches: Vec<deflated::Batch>,
    pub bytes: usize,
    pub next_offset: u64,
}

/// Stored bytes that are not whole batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

/// From `stored`, whole batches of one partition of which the first begins at offset `base`, the
/// batches from the one that holds `offset` on, each with its base offset set. Stops before the
/// batch that would pass `room` bytes, except that with `at_least_one` the first batch is taken
/// whatever its size.
///
/// # Errors
/// The bytes are not whole batches.
pub fn pick(
    stored: &Bytes,
    base: u64,
    offset: u64,
    room: usize,
    at_least_one: bool,
) -> Result<Picked, Malformed> {
    let (mut at, mut next) = (0, base);
    let mut picked = Picked {
        batches: Vec::new(),
        bytes: 0,
        next_offset: offset,
    };
    while at < stored.len() {
        let (mut batch, size) = batch_at(stored, at)?;
        let end = next + u64::from(batch.record_count);
        if end > offset {
            let first = picked.batches.is_empty();
            if picked.bytes + size > room && !(first && at_least_one) {
                break;
            }
            batch.record_data = stored.slice(at + BATCH_OVERHEAD..at + size);
            batch.base_offset = i64::try_from(next).map_err(|_| Malformed)?;
            picked.batches.push(batch);
            picked.bytes += size;
            picked.next_offset = end;
        }
        at += size;
        next = end;
    }
    Ok(picked)
}

/// A record found by its timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hit {
    pub offset: u64,
    pub timestamp: i64,
}

/// In `stored`, whole batches of one partition of which the first begins at offset `base`, the
/// first record at or after offset `from` whose timestamp is `timestamp` or more. A batch whose
/// header says that no record has such a timestamp is not opened.
///
/// # Errors
/// The bytes are not whole batches, or a batch that is opened has records that cannot be read.
pub fn first_since(
    stored: &Bytes,
    base: u64,
    from: u64,
    timestamp: i64,
) -> Result<Option<Hit>, Malformed> {
    let mut found = None;
    each_record(stored, base, (from, timestamp), |hit| {
        found = Some(hit).filter(|hit| hit.timestamp >= timestamp);
        found.map_or(ControlFlow::Continue(()), ControlFlow::Break)
    })?;
    Ok(found)
}

/// In `stored`, laid out as for [`first_since`], the first record at or after offset `from` that
/// has the largest timestamp, if it is above `floor`. A batch whose header says that no record
/// has a timestamp above `floor` is not opened.
///
/// # Errors
/// As for [`first_since`].
pub fn largest_above(
    stored: &Bytes,
    base: u64,
    from: u64,
    floor: i64,
) -> Result<Option<Hit>, Malformed> {
    let mut largest: Option<Hit> = None;
    let at_least = floor.saturating_add(1);
    each_record(stored, base, (from, at_least), |hit| {
        if hit.timestamp > largest.map_or(floor, |found| found.timestamp) {
            largest = Some(hit);
        }
        ControlFlow::<Hit>::Continue(())
    })?;
    Ok(largest)
}

/// Calls `visit` with each record of `stored` at or after offset `from`, until it breaks, but
/// only those of batches whose header has a largest timestamp of `at_least` or more: the others
/// are not opened.
fn each_record<B>(
    stored: &Bytes,
    base: u64,
    (from, at_least): (u64, i64),
    mut visit: impl FnMut(Hit) -> ControlFlow<B>,
) -> Result<(), Malformed> {
    let (mut at, mut next) = (0, base);
    while at < stored.len() {
        let (mut batch, size) = batch_at(stored, at)?;
        let first = next;
        next += u64::from(batch.record_count);
        if next > from && batch.max_timestamp >= at_least {
            batch.record_data = stored.slice(at + BATCH_OVERHEAD..at + size);
            for hit in hits(&batch, first)? {
                if hit.offset >= from && visit(hit).is_break() {
                    return Ok(());
                }
            }
        }
        at += size;
    }
    Ok(())
}

/// The batch whose encoding begins at `at` in `stored`, without its record data, and its size.
fn batch_at(stored: &Bytes, at: usize) -> Result<(deflated::Batch, usize), Malformed> {
    let batch = deflated::Batch::try_from_header(&stored[at..]).map_err(|_| Malformed)?;
    let size = usize::try_from(batch.batch_length)
        .ok()
        .and_then(|length| length.checked_add(LENGTH_PREFIX))
        .filter(|&size| size >= BATCH_OVERHEAD && at + size <= stored.len())
        .ok_or(Malformed)?;
    Ok((batch, size))
}

/// The offset and timestamp of each record of `batch`, which begins at offset `first`.
fn hits(batch: &deflated::Batch, first: u64) -> Result<Vec<Hit>, Malformed> {
    let read = inflated::Batch::try_from(batch).map_err(|_| Malformed)?;
    read.records
        .iter()
        .map(|record| {
            let delta = u64::try_from(record.offset_delta).map_err(|_| Malformed)?;
            Ok(Hit {
                offset: first + delta,
                timestamp: read.record_timestamp(record),
            })
        })
        .collect()
}

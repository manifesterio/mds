//! Choosing the batches of a fetch answer from the bytes stored.
use bytes::Bytes;
use mds_kafka_protocol::record::deflated::{self, BATCH_OVERHEAD};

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
        let mut batch = deflated::Batch::try_from_header(&stored[at..]).map_err(|_| Malformed)?;
        let size = usize::try_from(batch.batch_length)
            .ok()
            .and_then(|length| length.checked_add(LENGTH_PREFIX))
            .filter(|&size| size >= BATCH_OVERHEAD && at + size <= stored.len())
            .ok_or(Malformed)?;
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

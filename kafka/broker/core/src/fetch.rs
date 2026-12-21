//! Choosing the batches of a fetch answer from the bytes stored.
use bytes::Bytes;
use mds_kafka_protocol::record::deflated;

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
    todo!()
}

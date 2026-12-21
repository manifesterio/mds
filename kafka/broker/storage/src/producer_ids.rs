//! Producer ids, taken from the cluster's counter a block at a time.
use crate::keys;
use crate::kv::Consistency::Linearizable;
use crate::kv::{Cond, Kv, StoreError, Submitted, corrupt, put};
use crate::values::{decode_counter, encode_counter};
use mds_kafka_broker_core::ids::ProducerId;
use std::ops::Range;
use tokio::sync::Mutex;

/// How many ids a broker takes at once. The rest of a block is lost when it stops.
pub const BLOCK: i64 = 1000;

/// The ids one broker process hands out.
#[derive(Debug)]
pub struct ProducerIds {
    kv: Kv,
    /// The ids of the block not handed out yet. Locked while a block is taken, so that callers
    /// waiting for one share it.
    block: Mutex<Range<i64>>,
}

impl ProducerIds {
    pub fn new(kv: Kv) -> Self {
        Self {
            kv,
            block: Mutex::default(),
        }
    }

    /// An id no other call in the cluster gets. Ids go up from 0; some may be skipped.
    pub async fn next(&self) -> Result<ProducerId, StoreError> {
        let mut block = self.block.lock().await;
        if block.is_empty() {
            *block = self.take().await?;
        }
        let id = block.start;
        block.start += 1;
        Ok(ProducerId(id))
    }

    /// Takes the next block: reads the counter, the first id not given out, and raises it by a
    /// block in one Submit checked against the version read. A counter that moved is read again.
    /// After an unknown outcome the block may or may not be taken, so it is given up and another
    /// one taken. `Corrupt` when the counter leaves no whole block below `i64::MAX`.
    async fn take(&self) -> Result<Range<i64>, StoreError> {
        let counter = keys::producer_ids();
        loop {
            let read = self.kv.get(&counter, Linearizable).await?;
            let first = match &read {
                Some(entry) => decode_counter(&entry.value).map_err(|e| corrupt(&counter, e))?,
                None => 0,
            };
            let start = i64::try_from(first).ok();
            let ids = start
                .and_then(|start| start.checked_add(BLOCK).map(|end| start..end))
                .ok_or_else(|| corrupt(&counter, "no block of producer ids is left"))?;
            let cond = read.map_or(Cond::Absent, |entry| Cond::Version(entry.version));
            let raise = put(
                counter.clone(),
                encode_counter(ids.end.unsigned_abs()),
                cond,
            );
            match self.kv.submit(vec![raise]).await {
                Ok(Submitted::Committed { .. }) => return Ok(ids),
                Ok(Submitted::Aborted { .. }) | Err(StoreError::OutcomeUnknown) => {}
                Err(error) => return Err(error),
            }
        }
    }
}

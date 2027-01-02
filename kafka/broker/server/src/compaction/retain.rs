//! Retention over windows: a pass moves each log start past the sealed windows that its topic's
//! retention lets go, and then deletes the rows at or below the start. It reads nothing from S3
//! and queues no object: the lane step frees what no partition holds any more.
use super::{Compactor, decoded};
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_core::lanes::Window;
use mds_kafka_broker_core::retention::{LogRow, Retention};
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::{STARTS_AT_ONCE, SplitEntry};
use mds_kafka_broker_storage::values::RowLevel;

/// The most rows read of a partition whose topic has no limit of bytes, and the most rows
/// deleted in one Submit.
const ROWS_AT_ONCE: u32 = 100;

/// A partition, and what its topic's configs say of removing its oldest records.
type Retained = (TopicPartition, Option<Retention>);

impl Compactor {
    /// Retention over windows, for every partition of every topic, 50 partitions at a time. A
    /// call that fails ends the pass, and the next pass makes up for it. A partition whose
    /// rows do not decode is logged, counted and left as it is, and the pass goes on.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn retain(&self) -> Result<(), StoreError> {
        let mut partitions = Vec::new();
        for found in self.tools.catalog.all().await? {
            let (topic, retention) = (found.num, Retention::of(&found.configs));
            let at = |partition| (TopicPartition { topic, partition }, retention);
            partitions.extend((0..found.partitions).map(at));
        }
        let mut deleting = true;
        for page in partitions.chunks(STARTS_AT_ONCE) {
            deleting = self.retain_page(page, deleting).await?;
        }
        Ok(())
    }

    /// One page of partitions. Reads their starts and their oldest rows, all the rows where the
    /// topic has a limit of bytes, and moves the starts that retention lets move in one Submit.
    /// A start that another broker moved meanwhile waits for the next pass, and a topic that
    /// is gone gets none. Only then it deletes the rows that end at or below each start, the
    /// oldest first, 100 a Submit, for as long as a partition has a full page of them: the row
    /// that holds the start is still read. Such rows go whatever the topic's configs are now,
    /// since DeleteRecords or an earlier pass may have moved the start.
    ///
    /// Whether rows may still be deleted in this pass: not when `deleting` says so, and not
    /// once a Submit of deletes aborted, because a row changed after it was read.
    async fn retain_page(&self, page: &[Retained], deleting: bool) -> Result<bool, StoreError> {
        let (logs, most) = (&self.tools.logs, ROWS_AT_ONCE as usize);
        let below = |at: TopicPartition, start: u64, rows: &[SplitEntry]| -> Vec<_> {
            let below = rows.iter().take_while(|row| row.end <= start);
            below.map(|row| (at, row.end, row.version)).collect()
        };
        let at: Vec<_> = page.iter().map(|&(at, _)| at).collect();
        let (mut read, mut moves) = (Vec::new(), Vec::new());
        for (start, &(at, retention)) in logs.starts(&at).await?.iter().zip(page) {
            let rows = if retention.is_some_and(|limits| limits.bytes.is_some()) {
                logs.rows_after(at, 0, Consistency::Linearizable).await
            } else {
                logs.oldest_rows(at, ROWS_AT_ONCE).await
            };
            let Some(rows) = decoded(rows)? else { continue };
            let (from, counted) = (start.bounds.start, self.log_rows(&rows));
            let over = |limits: Retention| limits.start_over_rows(&counted, from, self.now_ms());
            let to = retention.map_or(from, over);
            if to > from {
                moves.push((*start, to));
            }
            read.push((at, from, to, rows));
        }
        self.room().await;
        let mut done = logs.move_starts(&moves).await?.into_iter();
        let (mut dead, mut more) = (Vec::new(), Vec::new());
        for (at, from, to, rows) in read {
            let landed = to > from && done.next() == Some(true);
            let start = if landed { to } else { from };
            let gone: Vec<_> = below(at, start, &rows);
            if gone.len() == most {
                more.push((at, start));
            }
            dead.extend(gone);
        }
        if !deleting {
            return Ok(false);
        }
        loop {
            for rows in dead.chunks(most) {
                self.room().await;
                if !logs.delete_rows(rows).await? {
                    return Ok(false);
                }
            }
            // A partition whose page of rows all went is read again.
            let Some((at, start)) = more.pop() else {
                return Ok(true);
            };
            dead = below(at, start, &logs.oldest_rows(at, ROWS_AT_ONCE).await?);
            if dead.len() == most {
                more.push((at, start));
            }
        }
    }

    /// The rows as retention counts them. The window of a window record, and the one that a
    /// file left in place counts in, say when the row closed; any other row is not sealed. A
    /// row that begins before the end of a row before it, as the new row of a swap under way
    /// does beside the rows it replaces, counts no bytes, so that no byte is counted twice.
    fn log_rows(&self, rows: &[SplitEntry]) -> Vec<LogRow> {
        let mut covered = 0;
        let counted = rows.iter().map(|row| {
            let sealed = row.level == RowLevel::Window || row.left;
            let closed_ms = sealed.then(|| Window(row.period).end_ms(&self.tools.knobs));
            let bytes = if row.base < covered { 0 } else { row.bytes };
            covered = covered.max(row.end);
            LogRow {
                end: row.end,
                bytes,
                closed_ms,
            }
        });
        counted.collect()
    }
}

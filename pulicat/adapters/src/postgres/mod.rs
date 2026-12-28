//! The PostgreSQL `CasStore`.
//!
//! Only the `chain` key is ever replaced; log slots are created once and never change. The
//! store therefore keeps them in two tables, both named from the configured table name
//! `<name>`, and picks one by key:
//!
//! - The log table `<name>_log` holds every slot key, at the `(pk, sk)` of
//!   [`ItemAddress`](crate::ItemAddress), with the value in `val` and no version column. A slot
//!   always reports version 1 (see `version.rs`).
//! - The chain table `<name>_meta` holds the `chain` key, one row per virtual table:
//!   `vt` (the virtual table id), `val`, and `ver`, a write counter that is 1 on creation and
//!   rises by 1 on every replace. The core's `StoreVersion` is the counter as 8 big-endian bytes.
//!
//! A key that is neither a slot key nor the chain key is logged and answers `Unavailable`. The
//! statements are in [`sql`].
//!
//! - `put_if_absent`: an insert that ignores a conflict. 1 row changed is `Written` with
//!   version 1, 0 rows is `AlreadyExists`.
//! - `put_if_version` on the chain: an update with `ver = expected`. 1 row changed is
//!   `Written(expected + 1)`, 0 rows is `VersionMismatch`. A token that is not 8 bytes, or
//!   whose counter is above `i64::MAX`, is sent as counter 0, which no row has. On a slot key it
//!   is logged and answers `Unavailable`, since slots are write-once.
//! - `get`: a select of one row by primary key.
//! - `list_from` on a slot key: the page holds at most `n` rows, where `n` is the caller's
//!   `limit` or 64, whichever is smaller. One select returns the rows of the start key's loglet
//!   from the start key on, in key order, at most `n + 1` of them; the extra row only tells that
//!   more exist. So a page never fetches more than 65 rows, about 25 MiB at the largest value
//!   size. The store then keeps rows in order while the value bytes before each total under
//!   1 MiB, so the row that crosses 1 MiB is kept and ends the page, and a page always holds at
//!   least one row when any exists. Only the run of consecutive positions from the start key
//!   counts, and a gap ends the group. Of that run at most `n` rows are returned. The page is
//!   exhausted when it was cut at a gap, or when no more than `n` rows were kept and their
//!   values total under 1 MiB. A page that reached either cap says "not exhausted" even when
//!   nothing follows, and the next page is then empty. On the chain key it returns the chain or
//!   nothing, exhausted.
//!
//! - `delete_run` (trim): `DELETE FROM <name>_log WHERE pk = $1 AND sk BETWEEN $2 AND $3`, one
//!   statement per 50 positions, highest range first. Deleting missing rows is fine.
//!
//! # Permissions
//!
//! Serving needs `SELECT` and `INSERT` on `<name>_log`, `SELECT`, `INSERT` and `UPDATE` on
//! `<name>_meta`, and never `UPDATE` on the log. Trim also needs `DELETE` on `<name>_log` only.
//!
//! The time of an answer is `clock_timestamp()`, which every statement but the delete returns
//! itself. For a write it is taken after the row changed and before the commit.
//!
//! Each statement runs alone in autocommit at the server's default isolation level (READ
//! COMMITTED). A single-row `INSERT ... ON CONFLICT DO NOTHING` and an `UPDATE ... WHERE ver =
//! $3` are atomic compare-and-set under it.
//!
//! The store requires the primary and durable commits, and enforces both when it connects (see
//! [`pg_config`]): a connection to a read-only server, such as a standby replica, is refused, and
//! every connection sets `synchronous_commit=on`, so a commit is acknowledged only once it is
//! durable, whatever the server's or role's default.
//!
//! Each store call runs under the client's `request_timeout`, which covers taking a connection
//! from the pool and the statement. When it elapses the statement may have been applied, so it
//! counts as `errors::DEADLINE`: a write answers `Indeterminate`, a read `Unavailable`. A
//! connection that could not be obtained is `NotSent`. The full table is in [`errors`].
mod config;
mod errors;
mod sql;

use crate::date::untimed;
use crate::trim::Run;
use crate::version::{counter_of, version_of};
use crate::{ItemAddress, KeyShapeError};
use errors::{DEADLINE, classify, classify_pool};
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey,
    StoreValue, StoreVersion, Stored, TableName, Timed, TrimError, VirtualTableId, WallTime,
    WriteError,
};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

use crate::errors::{Failure, read_error, trim_error, write_error};
pub use config::{
    PostgresClient, PostgresConfigError, PostgresEndpoint, PostgresTls, connect_postgres, pg_config,
};
pub use sql::TableNameTooLong;

/// The most value bytes one listing returns, past which a page ends after the row that crossed it.
const PAGE_BYTES: u64 = 1_048_576;
/// The most rows one listing returns, whatever the caller's limit, so a page never fetches more
/// than `PAGE_ROWS + 1` rows.
const PAGE_ROWS: u32 = 64;
/// The key of the chain record.
const CHAIN: &[u8] = b"chain";

/// A `CasStore` over the log and chain tables of one table name, for one virtual table.
#[derive(Clone, Debug)]
pub struct PostgresStore {
    client: PostgresClient,
    table: TableName,
    virtual_table: VirtualTableId,
    statements: Arc<sql::Statements>,
}

/// The tables could not be created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresSetupError {
    message: String,
}

impl std::fmt::Display for PostgresSetupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PostgreSQL table setup failed: {}", self.message)
    }
}

impl std::error::Error for PostgresSetupError {}

/// Where a key lives.
enum Target {
    Chain,
    Slot(ItemAddress),
}

/// Whether a listing that returned `rows` rows holding `bytes` value bytes has reached the end
/// of its group. It has not when the extra row came back (more than `limit` rows) or when the
/// page filled its byte cap.
fn exhausted(rows: usize, limit: u32, bytes: u64) -> bool {
    rows <= limit as usize && bytes < PAGE_BYTES
}

/// The most rows a slot listing returns under caller limit `limit`.
fn page_rows(limit: u32) -> u32 {
    limit.min(PAGE_ROWS)
}

/// How many rows a slot listing asks for under caller limit `limit`: one more than it can
/// return, to tell whether more exist.
fn rows_to_fetch(limit: u32) -> i64 {
    i64::from(page_rows(limit)) + 1
}

/// The part of a slot listing's fetched rows that makes the page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Selection {
    /// How many rows from the first are returned.
    items: usize,
    /// Whether the page reaches the end of the group.
    exhausted: bool,
}

/// Picks the page out of `rows`, the sort key and value length of each row a listing from
/// `address` fetched under caller limit `limit`, in key order, at most `rows_to_fetch(limit)`
/// of them. A row is kept while the value bytes before it total under `PAGE_BYTES`; of the
/// kept rows, only the run of consecutive positions from `address` counts.
fn select(address: &ItemAddress, rows: &[(&str, usize)], limit: u32) -> Selection {
    let limit = page_rows(limit);
    let mut before = 0u64;
    let kept = rows
        .iter()
        .take_while(|(_, len)| {
            let under = before < PAGE_BYTES;
            before += *len as u64;
            under
        })
        .count();
    let rows = &rows[..kept];
    let run = address.run_len(rows.iter().map(|(sk, _)| *sk));
    let bytes: u64 = rows.iter().take(run).map(|(_, len)| *len as u64).sum();
    Selection {
        items: run.min(limit as usize),
        exhausted: run < rows.len() || exhausted(rows.len(), limit, bytes),
    }
}

fn decode_value(bytes: Vec<u8>) -> Result<StoreValue, ()> {
    StoreValue::try_from(bytes).map_err(|_| ())
}

/// A row that does not decode: logged, and answered as unavailable.
fn malformed(what: &str) -> ReadError {
    tracing::warn!(what, "postgres row is malformed");
    ReadError::Unavailable
}

/// The server's time as Unix milliseconds. The driver decodes whole microseconds, so nothing is
/// rounded through a float.
fn wall_time(clock: SystemTime) -> Option<WallTime> {
    let since = clock.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(since.as_millis()).ok().map(WallTime::new)
}

/// Whether the insert or update that returned `rows` changed a row.
fn changed(rows: Result<Vec<Row>, Failure>) -> Result<bool, WriteError> {
    let rows = rows.map_err(write_error)?;
    let count = rows.first().map(|row| row.get::<_, i64>("changed"));
    Ok(count == Some(1))
}

impl PostgresStore {
    /// Builds the store and its statements. Fails if `table` is too long for the suffixed
    /// PostgreSQL identifiers.
    pub fn new(
        client: PostgresClient,
        table: TableName,
        virtual_table: VirtualTableId,
    ) -> Result<Self, TableNameTooLong> {
        let statements = sql::Statements::for_table(&table)?;
        Ok(Self {
            client,
            table,
            virtual_table,
            statements: Arc::new(statements),
        })
    }

    pub fn client(&self) -> &PostgresClient {
        &self.client
    }
    pub fn table(&self) -> &TableName {
        &self.table
    }
    pub fn virtual_table(&self) -> &VirtualTableId {
        &self.virtual_table
    }

    /// Which table `key` belongs to. A key of an unknown shape is a bug of the caller.
    fn target(&self, key: &StoreKey) -> Result<Target, KeyShapeError> {
        if key.as_bytes() == CHAIN {
            return Ok(Target::Chain);
        }
        ItemAddress::of(&self.virtual_table, key).map(Target::Slot)
    }

    fn unknown_shape(key: &StoreKey) {
        tracing::warn!(key = ?key, "postgres call with a key of unknown shape");
    }

    /// Runs one statement and returns its rows, at the server's time in their column `clock`.
    async fn query(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Timed<Result<Vec<Row>, Failure>> {
        let pool = self.client.pool();
        let work = async {
            let conn = pool.get().await.map_err(|e| classify_pool(&e))?;
            let statement = conn.prepare_cached(sql).await.map_err(|e| classify(&e))?;
            conn.query(&statement, params)
                .await
                .map_err(|e| classify(&e))
        };
        let value = tokio::time::timeout(self.client.request_timeout(), work)
            .await
            .unwrap_or(Err(DEADLINE));
        let row = value.as_ref().ok().and_then(|rows| rows.first());
        let at = row.and_then(|row| wall_time(row.get("clock")));
        Timed { value, at }
    }

    /// The chain record of this virtual table, if any.
    async fn chain(&self, key: &StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        let vt = self.virtual_table.as_str();
        let found = self.query(&self.statements.select_chain, &[&vt]).await;
        found.map(|rows| {
            let rows = rows.map_err(read_error)?;
            rows.first()
                .and_then(|row| {
                    let value: Option<Vec<u8>> = row.get("val");
                    value.zip(row.get::<_, Option<i64>>("ver"))
                })
                .map(|(value, counter)| {
                    let value = decode_value(value).map_err(|()| malformed("chain value"))?;
                    let counter = u64::try_from(counter)
                        .ok()
                        .filter(|c| *c > 0)
                        .ok_or_else(|| malformed("chain version"))?;
                    Ok(Stored::new(key.clone(), value, version_of(counter)))
                })
                .transpose()
        })
    }

    async fn list_slots(
        &self,
        from: &StoreKey,
        address: &ItemAddress,
        limit: ListLimit,
    ) -> Timed<Result<Page, ReadError>> {
        let limit = limit.get().get();
        let fetch = rows_to_fetch(limit);
        let listed = self
            .query(
                &self.statements.list_slots,
                &[&address.pk(), &address.sk(), &fetch],
            )
            .await;
        listed.map(|rows| -> Result<Page, ReadError> {
            let rows = rows.map_err(read_error)?;
            // When nothing is found, the one row has no `sk`.
            let fetched: Vec<(&str, usize)> = rows
                .iter()
                .filter_map(|row| Some((row.get::<_, Option<&str>>("sk")?, row)))
                .map(|(sk, row)| (sk, row.get::<_, &[u8]>("val").len()))
                .collect();
            let selection = select(address, &fetched, limit);
            let items = rows
                .iter()
                .take(selection.items)
                .map(|row| {
                    let key = ItemAddress::from_parts(address.pk(), row.get("sk"))
                        .key()
                        .ok_or_else(|| malformed(&format!("slot key in listing from {from:?}")))?;
                    let val = decode_value(row.get("val")).map_err(|()| malformed("slot value"))?;
                    Ok(Stored::new(key, val, version_of(1)))
                })
                .collect::<Result<Vec<_>, ReadError>>()?;
            Ok(Page::new(items, selection.exhausted))
        })
    }
}

/// Creates the log and chain tables of `table` if they do not exist. Used by tests and by
/// operators setting up a backend; the server never calls it.
pub async fn create_postgres_tables(
    client: &PostgresClient,
    table: &TableName,
) -> Result<(), PostgresSetupError> {
    let fail = |e: &dyn std::fmt::Display| PostgresSetupError {
        message: e.to_string(),
    };
    let statements = sql::Statements::for_table(table).map_err(|e| fail(&e))?;
    let work = async {
        let conn = client.pool().get().await.map_err(|e| fail(&e))?;
        for create in [&statements.create_log, &statements.create_meta] {
            conn.batch_execute(create).await.map_err(|e| fail(&e))?;
        }
        Ok(())
    };
    tokio::time::timeout(client.request_timeout(), work)
        .await
        .unwrap_or_else(|_| Err(fail(&"the request timeout elapsed")))
}

impl CasStore for PostgresStore {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Timed<Result<PutIfAbsentOutcome, WriteError>> {
        let Ok(target) = self.target(&key) else {
            Self::unknown_shape(&key);
            return untimed(Err(WriteError::Unavailable));
        };
        let bytes = value.as_bytes();
        let written = match &target {
            Target::Chain => {
                let vt = self.virtual_table.as_str();
                self.query(&self.statements.insert_chain, &[&vt, &bytes])
                    .await
            }
            Target::Slot(a) => {
                self.query(&self.statements.insert_slot, &[&a.pk(), &a.sk(), &bytes])
                    .await
            }
        };
        written.map(|rows| {
            Ok(if changed(rows)? {
                PutIfAbsentOutcome::Written(version_of(1))
            } else {
                PutIfAbsentOutcome::AlreadyExists
            })
        })
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Timed<Result<PutIfVersionOutcome, WriteError>> {
        match self.target(&key) {
            Ok(Target::Chain) => {}
            Ok(Target::Slot(_)) => {
                tracing::warn!("postgres replace of a log slot refused: log slots are write-once");
                return untimed(Err(WriteError::Unavailable));
            }
            Err(KeyShapeError) => {
                Self::unknown_shape(&key);
                return untimed(Err(WriteError::Unavailable));
            }
        }
        // A token that is no counter still goes to the server, so the refusal carries its time.
        let counter = counter_of(&expected).and_then(|c| i64::try_from(c).ok());
        let counter = counter.unwrap_or(0);
        let vt = self.virtual_table.as_str();
        let written = self
            .query(
                &self.statements.update_chain,
                &[&vt, &value.as_bytes(), &counter],
            )
            .await;
        written.map(|rows| {
            Ok(if changed(rows)? {
                PutIfVersionOutcome::Written(version_of(counter.unsigned_abs() + 1))
            } else {
                PutIfVersionOutcome::VersionMismatch
            })
        })
    }

    async fn get(&self, key: StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        let address = match self.target(&key) {
            Ok(Target::Chain) => return self.chain(&key).await,
            Ok(Target::Slot(a)) => a,
            Err(KeyShapeError) => {
                Self::unknown_shape(&key);
                return untimed(Err(ReadError::Unavailable));
            }
        };
        let found = self
            .query(
                &self.statements.select_slot,
                &[&address.pk(), &address.sk()],
            )
            .await;
        found.map(|rows| {
            let rows = rows.map_err(read_error)?;
            rows.first()
                .and_then(|row| row.get::<_, Option<Vec<u8>>>("val"))
                .map(|value| {
                    let value = decode_value(value).map_err(|()| malformed("slot value"))?;
                    Ok(Stored::new(key.clone(), value, version_of(1)))
                })
                .transpose()
        })
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Timed<Result<Page, ReadError>> {
        match self.target(&from) {
            Ok(Target::Chain) => {
                let found = self.chain(&from).await;
                found.map(|item| Ok(Page::new(item?.into_iter().collect(), true)))
            }
            Ok(Target::Slot(address)) => self.list_slots(&from, &address, limit).await,
            Err(KeyShapeError) => {
                Self::unknown_shape(&from);
                untimed(Err(ReadError::Unavailable))
            }
        }
    }
}

/// Deletes the rows of the run with one statement per `TRIM_BATCH` positions, highest range
/// first. It needs the `DELETE` privilege on `<name>_log`; a refusal (SQLSTATE `42501`) answers
/// `TrimError::Denied`.
impl pulicat_core::TrimStore for PostgresStore {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let run = Run::of(&from, &to)?;
        for (low, high) in run.batches() {
            let (Ok(Target::Slot(first)), Ok(Target::Slot(last))) =
                (self.target(&run.key(low)), self.target(&run.key(high)))
            else {
                return Err(TrimError::Refused);
            };
            self.query(
                &self.statements.delete_slots,
                &[&first.pk(), &first.sk(), &last.sk()],
            )
            .await
            .value
            .map_err(trim_error)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_server_time_becomes_unix_milliseconds() {
        use std::time::Duration;
        let clock = UNIX_EPOCH + Duration::from_micros(1_767_571_207_123_999);
        assert_eq!(wall_time(clock), Some(WallTime::new(1_767_571_207_123)));
        assert_eq!(wall_time(UNIX_EPOCH), Some(WallTime::new(0)));
        assert_eq!(wall_time(UNIX_EPOCH - Duration::from_micros(1)), None);
    }

    #[test]
    fn exhausted_rule() {
        let cap = PAGE_BYTES;
        assert!(exhausted(0, 10, 0));
        assert!(exhausted(10, 10, cap - 1));
        assert!(!exhausted(11, 10, 0), "the extra row means more exist");
        assert!(!exhausted(4, 10, cap), "a page at the cap is not exhausted");
        assert!(!exhausted(1, 10, cap + 5));
    }

    const KIB: usize = 1024;
    const P3: &str = "00000000000000000003";
    const P4: &str = "00000000000000000004";
    const P5: &str = "00000000000000000005";
    const P6: &str = "00000000000000000006";
    const P7: &str = "00000000000000000007";

    fn from_p3() -> ItemAddress {
        ItemAddress::from_parts("vt#t#ll#00000000000000000001", P3)
    }
    fn selection(items: usize, exhausted: bool) -> Selection {
        Selection { items, exhausted }
    }

    #[test]
    fn rows_under_the_cap_are_all_kept() {
        let rows = [(P3, 100), (P4, 100), (P5, 100)];
        assert_eq!(select(&from_p3(), &rows, 10), selection(3, true));
        assert_eq!(select(&from_p3(), &[], 10), selection(0, true));
    }

    #[test]
    fn rows_that_exactly_reach_the_cap_end_the_page() {
        let rows = [(P3, 512 * KIB), (P4, 512 * KIB)];
        assert_eq!(select(&from_p3(), &rows, 10), selection(2, false));
        let rows = [(P3, 512 * KIB), (P4, 512 * KIB), (P5, 1)];
        assert_eq!(select(&from_p3(), &rows, 10), selection(2, false));
    }

    #[test]
    fn the_row_that_crosses_the_cap_is_kept_and_ends_the_page() {
        let rows = [
            (P3, 350 * KIB),
            (P4, 350 * KIB),
            (P5, 350 * KIB),
            (P6, 350 * KIB),
        ];
        assert_eq!(select(&from_p3(), &rows, 10), selection(3, false));
        let rows = [(P3, 2 * 1024 * KIB), (P4, 1)];
        assert_eq!(select(&from_p3(), &rows, 10), selection(1, false));
    }

    #[test]
    fn a_gap_ends_the_page_and_the_group() {
        let rows = [(P3, 10), (P4, 10), (P7, 10)];
        assert_eq!(select(&from_p3(), &rows, 10), selection(2, true));
        assert_eq!(select(&from_p3(), &[(P4, 10)], 10), selection(0, true));
        let rows = [
            (P3, 350 * KIB),
            (P4, 350 * KIB),
            (P5, 350 * KIB),
            (P7, 350 * KIB),
        ];
        assert_eq!(select(&from_p3(), &rows, 10), selection(3, false));
    }

    #[test]
    fn a_listing_fetches_at_most_one_row_past_the_row_cap() {
        assert_eq!(rows_to_fetch(10), 11);
        assert_eq!(rows_to_fetch(64), 65);
        assert_eq!(rows_to_fetch(1000), 65);
        assert_eq!(rows_to_fetch(u32::MAX), 65);
    }

    #[test]
    fn a_limit_above_the_row_cap_gets_a_short_page_that_is_not_exhausted() {
        let sks: Vec<String> = (3..68).map(|p| format!("{p:020}")).collect();
        let rows: Vec<(&str, usize)> = sks.iter().map(|sk| (sk.as_str(), 10)).collect();
        assert_eq!(rows.len(), 65);
        assert_eq!(select(&from_p3(), &rows, 1000), selection(64, false));
        assert_eq!(select(&from_p3(), &rows[..64], 1000), selection(64, true));
    }

    #[test]
    fn the_extra_row_only_tells_that_more_exist() {
        let rows = [(P3, 10), (P4, 10), (P5, 10)];
        assert_eq!(select(&from_p3(), &rows, 2), selection(2, false));
        assert_eq!(select(&from_p3(), &rows, 3), selection(3, true));
    }
}

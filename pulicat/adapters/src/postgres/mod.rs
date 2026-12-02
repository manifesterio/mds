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
//! - `put_if_absent`: an insert that ignores a conflict. 1 row affected is `Written` with
//!   version 1, 0 rows is `AlreadyExists`.
//! - `put_if_version` on the chain: an update with `ver = expected`. 1 row affected is
//!   `Written(expected + 1)`, 0 rows is `VersionMismatch`. A token that is not 8 bytes, or
//!   whose counter is `i64::MAX` or more, cannot match any row and answers `VersionMismatch`
//!   without a round trip. On a slot key it is logged and answers `Unavailable`, since slots
//!   are write-once.
//! - `get`: a select of one row by primary key.
//! - `list_from` on a slot key: one statement that returns rows of the start key's loglet in
//!   key order, at most `limit` of them and at most one page of 1 MiB of values. It asks for
//!   `limit + 1` rows; the extra row only tells that more exist. Rows are cut after the first
//!   one that carries the running total of value bytes past 1 MiB, so a page always holds at
//!   least one row when any exists. The page is exhausted when no more than `limit` rows came
//!   back and their values total under 1 MiB. A page that reached the cap says "not exhausted"
//!   even when nothing follows, and the next page is then empty. On the chain key it returns the
//!   chain or nothing, exhausted.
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

use crate::version::{counter_of, version_of};
use crate::{ItemAddress, KeyShapeError};
use errors::{DEADLINE, classify, classify_pool};
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey,
    StoreValue, StoreVersion, Stored, TableName, VirtualTableId, WriteError,
};
use std::sync::Arc;
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

use crate::errors::{Failure, read_error, write_error};
pub use config::{
    PostgresClient, PostgresConfigError, PostgresEndpoint, PostgresTls, connect_postgres, pg_config,
};
pub use sql::TableNameTooLong;

/// The most value bytes one listing returns, past which a page ends after the row that crossed it.
const PAGE_BYTES: i64 = 1_048_576;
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
    rows <= limit as usize && bytes < PAGE_BYTES.unsigned_abs()
}

fn decode_value(bytes: Vec<u8>) -> Result<StoreValue, ()> {
    StoreValue::try_from(bytes).map_err(|_| ())
}

/// A row that does not decode: logged, and answered as unavailable.
fn malformed(what: &str) -> ReadError {
    tracing::warn!(what, "postgres row is malformed");
    ReadError::Unavailable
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

    /// Runs one statement that changes rows and returns how many it changed.
    async fn execute(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Failure> {
        let pool = self.client.pool();
        let work = async {
            let conn = pool.get().await.map_err(|e| classify_pool(&e))?;
            let statement = conn.prepare_cached(sql).await.map_err(|e| classify(&e))?;
            conn.execute(&statement, params)
                .await
                .map_err(|e| classify(&e))
        };
        tokio::time::timeout(self.client.request_timeout(), work)
            .await
            .unwrap_or(Err(DEADLINE))
    }

    /// Runs one select and returns its rows.
    async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Failure> {
        let pool = self.client.pool();
        let work = async {
            let conn = pool.get().await.map_err(|e| classify_pool(&e))?;
            let statement = conn.prepare_cached(sql).await.map_err(|e| classify(&e))?;
            conn.query(&statement, params)
                .await
                .map_err(|e| classify(&e))
        };
        tokio::time::timeout(self.client.request_timeout(), work)
            .await
            .unwrap_or(Err(DEADLINE))
    }

    /// The chain record of this virtual table, if any.
    async fn chain(&self, key: &StoreKey) -> Result<Option<Stored>, ReadError> {
        let vt = self.virtual_table.as_str();
        let rows = self
            .query(&self.statements.select_chain, &[&vt])
            .await
            .map_err(read_error)?;
        rows.first()
            .map(|row| {
                let value = decode_value(row.get("val")).map_err(|()| malformed("chain value"))?;
                let counter = u64::try_from(row.get::<_, i64>("ver"))
                    .ok()
                    .filter(|c| *c > 0)
                    .ok_or_else(|| malformed("chain version"))?;
                Ok(Stored::new(key.clone(), value, version_of(counter)))
            })
            .transpose()
    }

    async fn list_slots(
        &self,
        from: &StoreKey,
        address: &ItemAddress,
        limit: ListLimit,
    ) -> Result<Page, ReadError> {
        let limit = limit.get().get();
        let fetch = i64::from(limit) + 1;
        let rows = self
            .query(
                &self.statements.list_slots,
                &[&address.pk(), &address.sk(), &fetch, &PAGE_BYTES],
            )
            .await
            .map_err(read_error)?;
        // Only the run of consecutive positions starting at `from` counts; a row after a gap, or
        // rows that do not start at `from`, are left out and end the listing.
        let run = address.run_len(rows.iter().map(|row| row.get::<_, &str>("sk")));
        let mut bytes = 0u64;
        let mut items = Vec::with_capacity(run.min(limit as usize));
        for row in rows.iter().take(run) {
            let raw: Vec<u8> = row.get("val");
            bytes += raw.len() as u64;
            if items.len() == limit as usize {
                continue;
            }
            let key = ItemAddress::from_parts(address.pk(), row.get("sk"))
                .key()
                .ok_or_else(|| malformed(&format!("slot key in listing from {from:?}")))?;
            let value = decode_value(raw).map_err(|()| malformed("slot value"))?;
            items.push(Stored::new(key, value, version_of(1)));
        }
        let cut_at_gap = run < rows.len();
        Ok(Page::new(
            items,
            cut_at_gap || exhausted(rows.len(), limit, bytes),
        ))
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
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        let Ok(target) = self.target(&key) else {
            Self::unknown_shape(&key);
            return Err(WriteError::Unavailable);
        };
        let bytes = value.as_bytes();
        let rows = match &target {
            Target::Chain => {
                let vt = self.virtual_table.as_str();
                self.execute(&self.statements.insert_chain, &[&vt, &bytes])
                    .await
            }
            Target::Slot(a) => {
                self.execute(&self.statements.insert_slot, &[&a.pk(), &a.sk(), &bytes])
                    .await
            }
        }
        .map_err(write_error)?;
        Ok(if rows == 1 {
            PutIfAbsentOutcome::Written(version_of(1))
        } else {
            PutIfAbsentOutcome::AlreadyExists
        })
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        match self.target(&key) {
            Ok(Target::Chain) => {}
            Ok(Target::Slot(_)) => {
                tracing::warn!("postgres replace of a log slot refused: log slots are write-once");
                return Err(WriteError::Unavailable);
            }
            Err(KeyShapeError) => {
                Self::unknown_shape(&key);
                return Err(WriteError::Unavailable);
            }
        }
        let Some(counter) = counter_of(&expected).and_then(|c| i64::try_from(c).ok()) else {
            return Ok(PutIfVersionOutcome::VersionMismatch);
        };
        if counter == i64::MAX {
            return Ok(PutIfVersionOutcome::VersionMismatch);
        }
        let vt = self.virtual_table.as_str();
        let rows = self
            .execute(
                &self.statements.update_chain,
                &[&vt, &value.as_bytes(), &counter],
            )
            .await
            .map_err(write_error)?;
        Ok(if rows == 1 {
            PutIfVersionOutcome::Written(version_of(counter.unsigned_abs() + 1))
        } else {
            PutIfVersionOutcome::VersionMismatch
        })
    }

    async fn get(&self, key: StoreKey) -> Result<Option<Stored>, ReadError> {
        let address = match self.target(&key) {
            Ok(Target::Chain) => return self.chain(&key).await,
            Ok(Target::Slot(a)) => a,
            Err(KeyShapeError) => {
                Self::unknown_shape(&key);
                return Err(ReadError::Unavailable);
            }
        };
        let rows = self
            .query(
                &self.statements.select_slot,
                &[&address.pk(), &address.sk()],
            )
            .await
            .map_err(read_error)?;
        rows.first()
            .map(|row| {
                let value = decode_value(row.get("val")).map_err(|()| malformed("slot value"))?;
                Ok(Stored::new(key.clone(), value, version_of(1)))
            })
            .transpose()
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Result<Page, ReadError> {
        match self.target(&from) {
            Ok(Target::Chain) => Ok(Page::new(
                self.chain(&from).await?.into_iter().collect(),
                true,
            )),
            Ok(Target::Slot(address)) => self.list_slots(&from, &address, limit).await,
            Err(KeyShapeError) => {
                Self::unknown_shape(&from);
                Err(ReadError::Unavailable)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhausted_rule() {
        let cap = PAGE_BYTES.unsigned_abs();
        assert!(exhausted(0, 10, 0));
        assert!(exhausted(10, 10, cap - 1));
        assert!(!exhausted(11, 10, 0), "the extra row means more exist");
        assert!(!exhausted(4, 10, cap), "a page at the cap is not exhausted");
        assert!(!exhausted(1, 10, cap + 5));
    }
}

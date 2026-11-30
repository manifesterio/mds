//! The PostgreSQL `CasStore` (not yet implemented).
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey,
    StoreValue, StoreVersion, Stored, TableName, VirtualTableId, WriteError,
};

/// A `CasStore` over one PostgreSQL table, for one virtual table.
///
/// One row per item: `(vt, pk, sk, val, ver)` with primary key `(vt, pk, sk)`.
///
/// - `put_if_absent`: an insert that ignores a conflict on the primary key.
/// - `put_if_version`: `UPDATE ... WHERE ver = $expected`, which also raises `ver`.
/// - `get`: a select of one row by primary key.
/// - `list_from`: one ordered `SELECT ... LIMIT limit + 1`, so `exhausted` is known without a
///   second query.
#[derive(Clone, Debug)]
pub struct PostgresStore {
    table: TableName,
    virtual_table: VirtualTableId,
}

impl PostgresStore {
    pub fn new(table: TableName, virtual_table: VirtualTableId) -> Self {
        Self {
            table,
            virtual_table,
        }
    }
    pub fn table(&self) -> &TableName {
        &self.table
    }
    pub fn virtual_table(&self) -> &VirtualTableId {
        &self.virtual_table
    }
}

impl CasStore for PostgresStore {
    async fn put_if_absent(
        &self,
        _key: StoreKey,
        _value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        unimplemented!("create-if-absent writes in PostgreSQL")
    }
    async fn put_if_version(
        &self,
        _key: StoreKey,
        _value: StoreValue,
        _expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        unimplemented!("version-checked replace writes in PostgreSQL")
    }
    async fn get(&self, _key: StoreKey) -> Result<Option<Stored>, ReadError> {
        unimplemented!("reading one item from PostgreSQL")
    }
    async fn list_from(&self, _from: StoreKey, _limit: ListLimit) -> Result<Page, ReadError> {
        unimplemented!("listing items in key order from PostgreSQL")
    }
}

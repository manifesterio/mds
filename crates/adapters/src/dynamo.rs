//! The DynamoDB `CasStore`.
//!
//! One table holds the items of every virtual table and every loglet (see [`ItemAddress`]).
//! Item attributes:
//!
//! | attribute | type | meaning                                              |
//! |-----------|------|------------------------------------------------------|
//! | `pk`      | S    | partition key                                        |
//! | `sk`      | S    | sort key                                             |
//! | `val`     | B    | the stored value                                     |
//! | `ver`     | N    | write counter: 1 on creation, +1 on every replace    |
//!
//! The core's `StoreVersion` is the counter as 8 big-endian bytes.
//!
//! - `put_if_absent`: `PutItem` with `attribute_not_exists(pk)` and `ver = 1`.
//! - `put_if_version`: `PutItem` with condition `ver = :expected` and `ver = :expected + 1`. A
//!   token that is not 8 bytes cannot match any item and answers `VersionMismatch`.
//! - `get`: `GetItem` with `ConsistentRead`.
//! - `list_from`: `Query` on the partition of `from` with `sk >= :from`, `ConsistentRead`,
//!   `ScanIndexForward = true` and `Limit = limit`. It returns the one page the service gives
//!   (at most `limit` items, at most 1 MB) and does not follow `LastEvaluatedKey`, so a page may
//!   be shorter than `limit` while more items exist. An empty page means nothing at or after
//!   `from`.
use crate::{ItemAddress, KeyShapeError};
use aws_sdk_dynamodb::Client;
use pulicat_core::{
    CasStore, ListLimit, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey, StoreValue,
    StoreVersion, Stored, TableName, VirtualTableId, WriteError,
};

/// A `CasStore` over one DynamoDB table, for one virtual table.
#[derive(Clone, Debug)]
pub struct DynamoStore {
    client: Client,
    table: TableName,
    virtual_table: VirtualTableId,
}

impl DynamoStore {
    pub fn new(client: Client, table: TableName, virtual_table: VirtualTableId) -> Self {
        Self {
            client,
            table,
            virtual_table,
        }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }
    pub fn table(&self) -> &TableName {
        &self.table
    }
    pub fn virtual_table(&self) -> &VirtualTableId {
        &self.virtual_table
    }

    /// The item address of `key`. A key of an unknown shape is a bug of the caller; the store
    /// methods answer such a call as definitely not applied.
    pub fn address(&self, _key: &StoreKey) -> Result<ItemAddress, KeyShapeError> {
        todo!()
    }

    pub fn stored(&self, _item: Item) -> Result<Stored, ItemError> {
        todo!()
    }
}

/// An item as returned by the service.
pub type Item = std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>;

/// An item that lacks an attribute or has one of the wrong type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ItemError;

/// Creates `table` with the schema above (`pk` hash key, `sk` range key, on-demand billing)
/// if it does not exist. Used by tests and by operators setting up a backend; the server never
/// calls it.
pub async fn create_table(
    _client: &Client,
    _table: &TableName,
) -> Result<(), aws_sdk_dynamodb::Error> {
    todo!()
}

impl CasStore for DynamoStore {
    async fn put_if_absent(
        &self,
        _key: StoreKey,
        _value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        todo!()
    }

    async fn put_if_version(
        &self,
        _key: StoreKey,
        _value: StoreValue,
        _expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        todo!()
    }

    async fn get(&self, _key: StoreKey) -> Result<Option<Stored>, ReadError> {
        todo!()
    }

    async fn list_from(
        &self,
        _from: StoreKey,
        _limit: ListLimit,
    ) -> Result<Vec<Stored>, ReadError> {
        todo!()
    }
}

//! The S3 `CasStore` (not yet implemented).
use pulicat_core::{
    BucketName, CasStore, KeyPrefix, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome,
    ReadError, StoreKey, StoreValue, StoreVersion, Stored, VirtualTableId, WriteError,
};

/// A `CasStore` over one S3 bucket, for one virtual table.
///
/// Each item is one object. Its object key lies under the prefix, then the virtual table and
/// the loglet, and ends with the fixed-width position, so that object keys sort in position order.
///
/// - `put_if_absent`: a put with a conditional create (`If-None-Match: *`).
/// - `put_if_version`: a put with `If-Match` on the entity tag. The entity tag is the
///   `StoreVersion`.
/// - `get`: a plain read of the object.
/// - `list_from`: one list call that starts at the key and returns at most `limit` keys.
///   `exhausted` is true when the listing is not truncated.
#[derive(Clone, Debug)]
pub struct S3Store {
    bucket: BucketName,
    prefix: KeyPrefix,
    virtual_table: VirtualTableId,
}

impl S3Store {
    pub fn new(bucket: BucketName, prefix: KeyPrefix, virtual_table: VirtualTableId) -> Self {
        Self {
            bucket,
            prefix,
            virtual_table,
        }
    }
    pub fn bucket(&self) -> &BucketName {
        &self.bucket
    }
    pub fn prefix(&self) -> &KeyPrefix {
        &self.prefix
    }
    pub fn virtual_table(&self) -> &VirtualTableId {
        &self.virtual_table
    }
}

impl CasStore for S3Store {
    async fn put_if_absent(
        &self,
        _key: StoreKey,
        _value: StoreValue,
    ) -> Result<PutIfAbsentOutcome, WriteError> {
        unimplemented!("create-if-absent writes in S3")
    }
    async fn put_if_version(
        &self,
        _key: StoreKey,
        _value: StoreValue,
        _expected: StoreVersion,
    ) -> Result<PutIfVersionOutcome, WriteError> {
        unimplemented!("version-checked replace writes in S3")
    }
    async fn get(&self, _key: StoreKey) -> Result<Option<Stored>, ReadError> {
        unimplemented!("reading one item from S3")
    }
    async fn list_from(&self, _from: StoreKey, _limit: ListLimit) -> Result<Page, ReadError> {
        unimplemented!("listing items in key order from S3")
    }
}

//! The DynamoDB `CasStore`.
//!
//! One table holds the items of every virtual table and every loglet (see [`ItemAddress`]).
//! Only the `chain` key is ever replaced; log slots are created once and never change, so only
//! the chain item carries a write counter. Item attributes:
//!
//! | attribute | type | items | meaning                                           |
//! |-----------|------|-------|---------------------------------------------------|
//! | `pk`      | S    | all   | partition key                                     |
//! | `sk`      | S    | all   | sort key                                          |
//! | `val`     | B    | all   | the stored value                                  |
//! | `ver`     | N    | chain | write counter: 1 on creation, +1 on every replace |
//!
//! The core's `StoreVersion` of the chain is its counter as 8 big-endian bytes. A slot always
//! reports version 1 (see `version.rs`), and a `ver` attribute on a slot item is ignored.
//!
//! - `put_if_absent`: `PutItem` with `attribute_not_exists(pk)`; a slot item is written with
//!   `pk`, `sk` and `val` only, the chain item also with `ver = 1`.
//! - `put_if_version` on the chain key: `PutItem` with condition `ver = :expected` and `ver =
//!   :expected + 1`. A token that is not 8 bytes is sent as counter 0, which no item has, so it
//!   answers `VersionMismatch`. On a slot key it is logged and answers `Unavailable` without a
//!   request, since slots are write-once.
//! - `get`: `GetItem` with `ConsistentRead`.
//! - `delete_run` (trim): `BatchWriteItem` with `DeleteRequest`s of the exact keys of the run,
//!   at most 25 per request and at most 50 positions between pauses, highest first. Deleting a
//!   missing item is fine. Items the service leaves unprocessed are sent again up to 6 times,
//!   waiting 20 ms and doubling each time; then the call answers `Throttled`.
//! - `list_from`: `Query` on the partition of `from` with `sk >= :from`, `ConsistentRead`,
//!   `ScanIndexForward = true` and `Limit = limit`. A query reads one partition, and one
//!   partition is exactly one key group (one loglet's slots, or the chain), so a listing never
//!   leaves its group. It returns the one page the service gives (at most `limit` items, at most
//!   1 MB) and does not follow `LastEvaluatedKey`, so a page may be shorter than `limit` while
//!   the run goes on. Only the run of consecutive positions starting exactly at `from` is kept:
//!   a page cut at a gap is exhausted, and an empty page means `from` itself is missing.
//!
//! The time of an answer is the `Date` header of the service's response, or of the last one when
//! the SDK sent the request again (see `date.rs`).
//!
//! # Permissions
//!
//! Serving needs `dynamodb:PutItem`, `dynamodb:GetItem` and `dynamodb:Query` on the table.
//! Trim also needs `dynamodb:BatchWriteItem` and `dynamodb:DeleteItem`. A refusal answers
//! `TrimError::Denied`.
use crate::date::{AnswerTime, untimed};
use crate::errors::{Failure, classify, read_error, trim_error, write_error};
use crate::trim::Run;
use crate::version::{counter_of, version_of};
use crate::{ItemAddress, KeyShapeError};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::operation::create_table::CreateTableError;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, DeleteRequest, KeySchemaElement, KeyType,
    ScalarAttributeType, WriteRequest,
};
use pulicat_core::{
    CasStore, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey,
    StoreValue, StoreVersion, Stored, TableName, Timed, TrimError, VirtualTableId, WriteError,
    chain_key,
};

/// An item as returned by the service.
pub type Item = std::collections::HashMap<String, AttributeValue>;

/// An item that lacks an attribute or has one of the wrong type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ItemError;

/// The fewest characters DynamoDB accepts in a table name.
const MIN_TABLE_NAME: usize = 3;

/// A table name shorter than the 3 characters DynamoDB requires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableNameTooShort;

impl std::fmt::Display for TableNameTooShort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "table name is shorter than {MIN_TABLE_NAME} characters, which DynamoDB does not accept"
        )
    }
}

impl std::error::Error for TableNameTooShort {}

/// A `CasStore` over one DynamoDB table, for one virtual table.
#[derive(Clone, Debug)]
pub struct DynamoStore {
    client: Client,
    table: TableName,
    virtual_table: VirtualTableId,
}

fn s(text: &str) -> AttributeValue {
    AttributeValue::S(text.to_owned())
}

fn n(counter: u64) -> AttributeValue {
    AttributeValue::N(counter.to_string())
}

impl DynamoStore {
    /// Builds the store. Fails if `table` is shorter than the 3 characters DynamoDB requires.
    pub fn new(
        client: Client,
        table: TableName,
        virtual_table: VirtualTableId,
    ) -> Result<Self, TableNameTooShort> {
        if table.as_str().chars().count() < MIN_TABLE_NAME {
            return Err(TableNameTooShort);
        }
        Ok(Self {
            client,
            table,
            virtual_table,
        })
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
    pub fn address(&self, key: &StoreKey) -> Result<ItemAddress, KeyShapeError> {
        ItemAddress::of(&self.virtual_table, key)
    }

    /// Decodes a stored item. The chain item must carry its counter `ver`; a slot item is at
    /// version 1 whether or not it has one.
    pub fn stored(item: &Item) -> Result<Stored, ItemError> {
        let text = |name: &str| match item.get(name) {
            Some(AttributeValue::S(v)) => Ok(v.as_str()),
            _ => Err(ItemError),
        };
        let key = ItemAddress::from_parts(text("pk")?, text("sk")?)
            .key()
            .ok_or(ItemError)?;
        let value = match item.get("val") {
            Some(AttributeValue::B(b)) => StoreValue::try_from(b.as_ref().to_vec()),
            _ => return Err(ItemError),
        };
        let counter = if key == chain_key() {
            match item.get("ver") {
                Some(AttributeValue::N(v)) => v.parse().map_err(|_| ItemError)?,
                _ => return Err(ItemError),
            }
        } else {
            1
        };
        Ok(Stored::new(
            key,
            value.map_err(|_| ItemError)?,
            version_of(counter),
        ))
    }

    /// One `PutItem` at version `expected + 1`, or 1 when `expected` is `None`, which also
    /// requires the item to be absent. Only the chain item stores that counter in `ver`; a slot
    /// item holds `pk`, `sk` and `val` alone. `Ok(None)` means the condition did not hold. The
    /// time of the answer goes to `time`.
    async fn put(
        &self,
        time: &AnswerTime,
        key: &StoreKey,
        value: &StoreValue,
        expected: Option<u64>,
    ) -> Result<Option<StoreVersion>, WriteError> {
        let address = self.address(key).map_err(|_| {
            tracing::warn!(key = ?key, "dynamodb write with a key of unknown shape");
            WriteError::Unavailable
        })?;
        let next = expected.map_or(1, |e| e.saturating_add(1));
        let request = self
            .client
            .put_item()
            .table_name(self.table.as_str())
            .item("pk", s(address.pk()))
            .item("sk", s(address.sk()))
            .item("val", AttributeValue::B(Blob::new(value.as_bytes())));
        let request = if *key == chain_key() {
            request.item("ver", n(next))
        } else {
            request
        };
        let request = match expected {
            None => request.condition_expression("attribute_not_exists(pk)"),
            Some(e) => request
                .condition_expression("ver = :expected")
                .expression_attribute_values(":expected", n(e)),
        };
        let request = request.customize().interceptor(time.clone());
        match request.send().await {
            Ok(_) => Ok(Some(version_of(next))),
            Err(e) => match classify(&e) {
                Failure::ConditionFailed => Ok(None),
                failure => Err(write_error(failure)),
            },
        }
    }
}

/// Creates `table` with the schema above (`pk` hash key, `sk` range key, on-demand billing)
/// if it does not exist. Used by tests and by operators setting up a backend; the server never
/// calls it.
pub async fn create_table(
    client: &Client,
    table: &TableName,
) -> Result<(), Box<aws_sdk_dynamodb::Error>> {
    let attribute = |name: &str| {
        AttributeDefinition::builder()
            .attribute_name(name)
            .attribute_type(ScalarAttributeType::S)
            .build()
    };
    let key = |name: &str, kind| {
        KeySchemaElement::builder()
            .attribute_name(name)
            .key_type(kind)
            .build()
    };
    let result = client
        .create_table()
        .table_name(table.as_str())
        .attribute_definitions(
            attribute("pk").map_err(|e| Box::new(aws_sdk_dynamodb::Error::from(e)))?,
        )
        .attribute_definitions(
            attribute("sk").map_err(|e| Box::new(aws_sdk_dynamodb::Error::from(e)))?,
        )
        .key_schema(
            key("pk", KeyType::Hash).map_err(|e| Box::new(aws_sdk_dynamodb::Error::from(e)))?,
        )
        .key_schema(
            key("sk", KeyType::Range).map_err(|e| Box::new(aws_sdk_dynamodb::Error::from(e)))?,
        )
        .billing_mode(BillingMode::PayPerRequest)
        .send()
        .await;
    match result {
        Err(e)
            if !e
                .as_service_error()
                .is_some_and(CreateTableError::is_resource_in_use_exception) =>
        {
            Err(Box::new(e.into()))
        }
        _ => Ok(()),
    }
}

impl CasStore for DynamoStore {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Timed<Result<PutIfAbsentOutcome, WriteError>> {
        let time = AnswerTime::default();
        let put = self.put(&time, &key, &value, None).await;
        time.stamp(put.map(|written| match written {
            Some(version) => PutIfAbsentOutcome::Written(version),
            None => PutIfAbsentOutcome::AlreadyExists,
        }))
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Timed<Result<PutIfVersionOutcome, WriteError>> {
        if key != chain_key() {
            tracing::warn!("dynamodb replace of a log slot refused: log slots are write-once");
            return untimed(Err(WriteError::Unavailable));
        }
        // A token that is no counter still goes to the service, so the refusal carries its time.
        let expected = counter_of(&expected).unwrap_or(0);
        let time = AnswerTime::default();
        let put = self.put(&time, &key, &value, Some(expected)).await;
        time.stamp(put.map(|written| match written {
            Some(version) => PutIfVersionOutcome::Written(version),
            None => PutIfVersionOutcome::VersionMismatch,
        }))
    }

    async fn get(&self, key: StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        let time = AnswerTime::default();
        let found: Result<Option<Stored>, ReadError> = async {
            let address = self.address(&key).map_err(|_| {
                tracing::warn!(key = ?key, "dynamodb read with a key of unknown shape");
                ReadError::Unavailable
            })?;
            let output = self
                .client
                .get_item()
                .table_name(self.table.as_str())
                .key("pk", s(address.pk()))
                .key("sk", s(address.sk()))
                .consistent_read(true)
                .customize()
                .interceptor(time.clone())
                .send()
                .await
                .map_err(|e| read_error(classify(&e)))?;
            output
                .item()
                .map(|item| {
                    Self::stored(item).map_err(|_| {
                        tracing::warn!(key = ?key, "dynamodb item is malformed");
                        ReadError::Unavailable
                    })
                })
                .transpose()
        }
        .await;
        time.stamp(found)
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Timed<Result<Page, ReadError>> {
        let time = AnswerTime::default();
        let page: Result<Page, ReadError> = async {
            let address = self.address(&from).map_err(|_| {
                tracing::warn!(from = ?from, "dynamodb listing from a key of unknown shape");
                ReadError::Unavailable
            })?;
            let output = self
                .client
                .query()
                .table_name(self.table.as_str())
                .key_condition_expression("pk = :pk AND sk >= :from")
                .expression_attribute_values(":pk", s(address.pk()))
                .expression_attribute_values(":from", s(address.sk()))
                .consistent_read(true)
                .scan_index_forward(true)
                .limit(i32::try_from(limit.get().get()).unwrap_or(i32::MAX))
                .customize()
                .interceptor(time.clone())
                .send()
                .await
                .map_err(|e| read_error(classify(&e)))?;
            // Only the run of consecutive positions starting at `from` counts; an item after a
            // gap, or items that do not start at `from`, are left out and end the listing.
            let sks = output.items().iter().map(|item| match item.get("sk") {
                Some(AttributeValue::S(sk)) => sk.as_str(),
                _ => "",
            });
            let run = address.run_len(sks);
            let items = output
                .items()
                .iter()
                .take(run)
                .map(Self::stored)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| {
                    tracing::warn!(from = ?from, "dynamodb listing holds a malformed item");
                    ReadError::Unavailable
                })?;
            let cut_at_gap = run < output.items().len();
            Ok(Page::new(
                items,
                cut_at_gap || output.last_evaluated_key().is_none(),
            ))
        }
        .await;
        time.stamp(page)
    }
}

/// The most requests of one `BatchWriteItem`.
const BATCH_WRITE_ITEMS: usize = 25;
/// How many times unprocessed deletes are sent again before the call gives up.
const UNPROCESSED_RETRIES: u32 = 6;
/// The wait before the first resend of unprocessed deletes; it doubles each time.
const UNPROCESSED_BACKOFF: std::time::Duration = std::time::Duration::from_millis(20);

impl DynamoStore {
    /// Sends `requests` as one `BatchWriteItem` and sends what the service left unprocessed
    /// again, a bounded number of times with a doubling wait.
    async fn write_batch(&self, requests: Vec<WriteRequest>) -> Result<(), TrimError> {
        let mut pending = requests;
        let mut wait = UNPROCESSED_BACKOFF;
        for attempt in 0..=UNPROCESSED_RETRIES {
            let sent = self
                .client
                .batch_write_item()
                .request_items(self.table.as_str(), pending)
                .send()
                .await
                .map_err(|e| trim_error(classify(&e)))?;
            pending = sent
                .unprocessed_items()
                .and_then(|left| left.get(self.table.as_str()))
                .cloned()
                .unwrap_or_default();
            if pending.is_empty() {
                return Ok(());
            }
            if attempt < UNPROCESSED_RETRIES {
                tokio::time::sleep(wait).await;
                wait = wait.saturating_mul(2);
            }
        }
        tracing::warn!(left = pending.len(), "dynamodb left deletes unprocessed");
        Err(TrimError::Throttled)
    }
}

/// Deletes the items of the run in batches of at most `TRIM_BATCH` positions, highest first,
/// each batch sent as `BatchWriteItem` requests of at most 25 deletes. It needs
/// `dynamodb:BatchWriteItem` and `dynamodb:DeleteItem` on the table.
impl pulicat_core::TrimStore for DynamoStore {
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let run = Run::of(&from, &to)?;
        for (low, high) in run.batches() {
            let mut requests = Vec::new();
            for pos in (low..=high).rev() {
                let address = self
                    .address(&run.key(pos))
                    .map_err(|_| TrimError::Refused)?;
                let delete = DeleteRequest::builder()
                    .key("pk", s(address.pk()))
                    .key("sk", s(address.sk()))
                    .build()
                    .map_err(|_| TrimError::Refused)?;
                requests.push(WriteRequest::builder().delete_request(delete).build());
            }
            for chunk in requests.chunks(BATCH_WRITE_ITEMS) {
                self.write_batch(chunk.to_vec()).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(pk: &str, sk: &str, val: &[u8], ver: &str) -> Item {
        Item::from([
            ("pk".into(), s(pk)),
            ("sk".into(), s(sk)),
            ("val".into(), AttributeValue::B(Blob::new(val))),
            ("ver".into(), AttributeValue::N(ver.into())),
        ])
    }

    fn store_on(table: &str) -> Result<DynamoStore, TableNameTooShort> {
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version_latest()
            .build();
        DynamoStore::new(
            Client::from_conf(config),
            TableName::try_from(table.to_owned()).unwrap(),
            VirtualTableId::try_from("main".to_owned()).unwrap(),
        )
    }

    #[test]
    fn a_table_name_needs_three_characters() {
        assert_eq!(store_on("ab").unwrap_err(), TableNameTooShort);
        assert!(store_on("abc").is_ok());
        assert!(TableNameTooShort.to_string().contains("shorter than 3"));
    }

    const SLOT_PK: &str = "vt#t#ll#00000000000000000003";
    const SLOT_SK: &str = "00000000000000000009";

    fn slot_item(val: &[u8]) -> Item {
        let mut slot = item(SLOT_PK, SLOT_SK, val, "1");
        slot.remove("ver");
        slot
    }

    #[test]
    fn decodes_a_slot_item_at_version_one() {
        let got = DynamoStore::stored(&slot_item(b"hi")).unwrap();
        assert_eq!(
            got.key().as_bytes(),
            b"00000000000000000003/00000000000000000009"
        );
        assert_eq!(got.value().as_bytes(), b"hi");
        assert_eq!(got.version(), &version_of(1));
    }

    #[test]
    fn a_slot_item_with_a_version_attribute_still_reads_at_version_one() {
        let got = DynamoStore::stored(&item(SLOT_PK, SLOT_SK, b"hi", "5")).unwrap();
        assert_eq!(got.value().as_bytes(), b"hi");
        assert_eq!(got.version(), &version_of(1));
    }

    #[test]
    fn decodes_the_chain_item_with_its_counter() {
        let got = DynamoStore::stored(&item("vt#t#meta", "chain", b"c", "5")).unwrap();
        assert_eq!(got.key(), &chain_key());
        assert_eq!(got.version(), &version_of(5));
    }

    #[test]
    fn rejects_malformed_items() {
        let good = item("vt#t#meta", "chain", b"x", "1");
        assert!(DynamoStore::stored(&good).is_ok());
        for name in ["pk", "sk", "val", "ver"] {
            let mut bad = good.clone();
            bad.remove(name);
            assert_eq!(DynamoStore::stored(&bad), Err(ItemError), "{name}");
        }
        let mut bad = good.clone();
        bad.insert("ver".into(), s("1"));
        assert_eq!(DynamoStore::stored(&bad), Err(ItemError));
        let bad = item("vt#t#meta", "chain", b"x", "many");
        assert_eq!(DynamoStore::stored(&bad), Err(ItemError));
        for name in ["pk", "sk", "val"] {
            let mut bad = slot_item(b"x");
            bad.remove(name);
            assert_eq!(DynamoStore::stored(&bad), Err(ItemError), "slot {name}");
        }
    }
}

//! Where a core `StoreKey` lives in a `DynamoDB` table.
//!
//! Every item has two string attributes: partition key `pk` and sort key `sk`.
//!
//! | core key                                  | `pk`                            | `sk`                 |
//! |-------------------------------------------|---------------------------------|----------------------|
//! | `<loglet 20 digits>/<position 20 digits>` | `vt#<virtual table>#ll#<loglet>` | `<position 20 digits>` |
//! | `chain`                                   | `vt#<virtual table>#meta`       | `chain`              |
//!
//! `<loglet>` in the partition key is the 20-digit loglet id as it appears in the core key. Each
//! loglet of each virtual table is its own partition, and the zero-padded position makes string
//! order equal numeric order, so `sk >= from` within one partition is the "from this position
//! on" scan that `list_from` needs.
use pulicat_core::{StoreKey, VirtualTableId};

/// The two key attributes of one item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemAddress {
    pk: String,
    sk: String,
}

/// A core key that is neither a loglet slot key nor the chain key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyShapeError;

impl ItemAddress {
    /// Maps `key` of virtual table `table` to its item address.
    pub fn of(_table: &VirtualTableId, _key: &StoreKey) -> Result<Self, KeyShapeError> {
        todo!()
    }
    pub fn pk(&self) -> &str {
        &self.pk
    }
    pub fn sk(&self) -> &str {
        &self.sk
    }
}

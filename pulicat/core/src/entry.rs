//! Log entries.
use crate::{BatchId, Txn};

pub const MAX_TXNS_PER_ENTRY: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryError {
    NoTxns,
    TooManyTxns,
}

/// A batch of 1..=256 transactions written to one log slot.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "DataEntryRaw")]
pub struct DataEntry {
    batch: BatchId,
    txns: Vec<Txn>,
}

display_as_debug!(EntryError);

/// Unvalidated wire form of [`DataEntry`]; decoding goes through [`DataEntry::new`].
#[derive(serde::Deserialize)]
struct DataEntryRaw {
    batch: BatchId,
    txns: Vec<Txn>,
}

impl TryFrom<DataEntryRaw> for DataEntry {
    type Error = EntryError;
    fn try_from(raw: DataEntryRaw) -> Result<Self, EntryError> {
        Self::new(raw.batch, raw.txns)
    }
}

impl DataEntry {
    pub fn new(batch: BatchId, txns: Vec<Txn>) -> Result<Self, EntryError> {
        if txns.is_empty() {
            Err(EntryError::NoTxns)
        } else if txns.len() > MAX_TXNS_PER_ENTRY {
            Err(EntryError::TooManyTxns)
        } else {
            Ok(Self { batch, txns })
        }
    }
    pub fn batch(&self) -> BatchId {
        self.batch
    }
    pub fn txns(&self) -> &[Txn] {
        &self.txns
    }
}

/// What a loglet slot holds. Every reader must handle both.
///
/// `Seal` is local to one loglet: it marks that loglet closed and is stored at the loglet's
/// own key `end` (the first position after its data). It does not use up a virtual-log
/// position, and readers of the virtual log never see it.
///
/// ```compile_fail
/// use pulicat_core::Entry;
/// fn f(e: Entry) { match e { Entry::Data(_) => {} } }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Entry {
    Data(DataEntry),
    Seal,
}

/// Versioned envelope around every stored entry, so the format can change later.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EntryV {
    V1(Entry),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, Key, Op, ReplicaId, TxnId};

    fn txn() -> Txn {
        let key = Key::try_from(vec![1]).unwrap();
        Txn::new(
            TxnId::new([0; 16]),
            vec![Op::Check {
                key,
                cond: Condition::Exists,
            }],
        )
        .unwrap()
    }

    #[test]
    fn txn_count_bounds() {
        let b = BatchId::new(ReplicaId::new(1), 0);
        assert_eq!(DataEntry::new(b, vec![]), Err(EntryError::NoTxns));
        assert!(DataEntry::new(b, vec![txn(); 256]).is_ok());
        assert_eq!(
            DataEntry::new(b, vec![txn(); 257]),
            Err(EntryError::TooManyTxns)
        );
    }
}

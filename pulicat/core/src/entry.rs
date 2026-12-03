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
thread_local! {
    static SIZED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_sized_txns() {
    SIZED.with(|n| n.set(0));
}

#[cfg(test)]
pub(crate) fn sized_txns() -> usize {
    SIZED.with(std::cell::Cell::get)
}

/// The exact encoded length of a data entry, kept as transactions are added one at a time.
///
/// The encoding is the two variant tags, the batch id, a varint count of transactions, then
/// each transaction in turn, so a transaction adds the same number of bytes wherever it
/// sits and only the width of the count changes with their number.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EntrySize {
    fixed: usize,
    txns: usize,
    count: usize,
}

impl EntrySize {
    pub(crate) fn new(batch: BatchId) -> Self {
        // The tags are the envelope's and the entry's variant indexes, one byte each.
        Self {
            fixed: wire_len(&batch).saturating_add(2),
            txns: 0,
            count: 0,
        }
    }

    /// Adds one transaction to the entry.
    pub(crate) fn push(&mut self, txn: &Txn) {
        #[cfg(test)]
        SIZED.with(|n| n.set(n.get().saturating_add(1)));
        self.txns = self.txns.saturating_add(wire_len(txn));
        self.count = self.count.saturating_add(1);
    }

    /// The length of the entry's encoding so far.
    pub(crate) fn len(&self) -> usize {
        self.fixed
            .saturating_add(wire_len(&self.count))
            .saturating_add(self.txns)
    }
}

fn wire_len<T: serde::Serialize>(value: &T) -> usize {
    postcard::experimental::serialized_size(value).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, Key, Op, ReplicaId, TxnId, Value, encode_entry};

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

    fn put(index: usize, key: usize, value: usize) -> Op {
        let bytes = vec![u8::try_from(index).unwrap(); key];
        Op::Put {
            key: Key::try_from(bytes).unwrap(),
            value: Value::try_from(vec![9; value]).unwrap(),
            cond: None,
        }
    }

    fn shaped(n: usize, ops: usize, key: usize, value: usize) -> Txn {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&u64::try_from(n).unwrap().to_le_bytes());
        Txn::new(
            TxnId::new(id),
            (0..ops).map(|k| put(k, key, value)).collect(),
        )
        .unwrap()
    }

    fn real_len(batch: BatchId, txns: &[Txn]) -> usize {
        let entry = DataEntry::new(batch, txns.to_vec()).unwrap();
        encode_entry(&EntryV::V1(Entry::Data(entry))).unwrap().len()
    }

    #[test]
    fn running_size_is_the_encoded_length() {
        let batches = [
            BatchId::new(ReplicaId::new(1), 0),
            BatchId::new(ReplicaId::new(u128::MAX), u64::MAX),
        ];
        let shapes = [
            (1, 1, 1),
            (5, 3, 40),
            (100, 1, 1),
            (1, Key::MAX_LEN, 0),
            (2, Key::MAX_LEN, Value::MAX_LEN),
        ];
        for batch in batches {
            for (ops, key, value) in shapes {
                let mut txns = Vec::new();
                let mut size = EntrySize::new(batch);
                for n in 0..MAX_TXNS_PER_ENTRY {
                    let t = shaped(n, ops, key, value);
                    size.push(&t);
                    txns.push(t);
                    let real = real_len(batch, &txns);
                    assert_eq!(
                        size.len(),
                        real,
                        "{ops} ops, key {key}, value {value}, {} txns",
                        txns.len()
                    );
                    if real > 400 * 1024 {
                        break;
                    }
                }
            }
        }
    }

    #[test]
    fn running_size_of_mixed_txns() {
        let batch = BatchId::new(ReplicaId::new(3), 1_000_000);
        let mut txns = Vec::new();
        let mut size = EntrySize::new(batch);
        for n in 0..MAX_TXNS_PER_ENTRY {
            let t = shaped(n, 1 + n % 7, 1 + n % 200, n * 3 % 500);
            size.push(&t);
            txns.push(t);
            assert_eq!(size.len(), real_len(batch, &txns), "{} txns", txns.len());
        }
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

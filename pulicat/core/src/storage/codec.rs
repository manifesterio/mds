//! Byte encoding of stored records (postcard). Decoding runs every validation check.
use crate::{
    BatchId, Chain, ChainVersion, DataEntry, Entry, EntryV, LogPos, OpenSegment, SealedSegment,
    StoreValue,
};
use std::sync::Arc;

/// Encoding failed (not expected for these types).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncodeError;

/// Why bytes could not be turned back into a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Not a valid encoding: truncated, or an unknown variant.
    Malformed,
    /// Well-formed, but a decoded value broke a bound or invariant (for example an oversized key).
    Invalid,
    /// A valid record was followed by extra bytes.
    TrailingBytes,
}

fn decode<'a, T: serde::Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, DecodeError> {
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        Ok(_) => Err(DecodeError::TrailingBytes),
        Err(postcard::Error::SerdeDeCustom) => Err(DecodeError::Invalid),
        Err(_) => Err(DecodeError::Malformed),
    }
}

pub fn encode_entry(entry: &EntryV) -> Result<Vec<u8>, EncodeError> {
    postcard::to_allocvec(entry).map_err(|_| EncodeError)
}

pub fn decode_entry(bytes: &[u8]) -> Result<EntryV, DecodeError> {
    decode(bytes)
}

pub fn encode_chain(chain: &Chain) -> Result<Vec<u8>, EncodeError> {
    postcard::to_allocvec(chain).map_err(|_| EncodeError)
}

/// Decodes a chain record. A record written before chains carried a snapshot and garbage ends
/// after the tail; it decodes as a chain with neither.
pub fn decode_chain(bytes: &[u8]) -> Result<Chain, DecodeError> {
    decode(bytes).or_else(|e| {
        let old = decode::<(ChainVersion, Vec<SealedSegment>, OpenSegment)>(bytes);
        match (e, old) {
            (DecodeError::Malformed, Ok((v, sealed, tail))) => {
                Chain::new(v, sealed, tail).map_err(|_| DecodeError::Invalid)
            }
            (e, _) => Err(e),
        }
    })
}

/// The encoding of `EntryV::V1(Entry::Seal)`: the envelope's variant index, then the entry's.
pub(crate) const SEAL_BYTES: [u8; 2] = [0, 1];

/// The largest encoded entry a loglet accepts, below the store's value limit.
pub const MAX_ENTRY_BYTES: usize = 350 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EncodedEntryError {
    /// The encoding is longer than [`MAX_ENTRY_BYTES`].
    TooLarge,
    /// The entry could not be encoded.
    Encode,
}

display_as_debug!(EncodedEntryError);

/// A data entry encoded once, ready to be stored. It keeps the batch id so a slot read back
/// can be compared with it, and the entry the bytes were made from so the writer can apply
/// exactly what it wrote without decoding it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedEntry {
    batch: BatchId,
    bytes: StoreValue,
    entry: Arc<DataEntry>,
    before: LogPos,
}

impl EncodedEntry {
    /// `before` is the entry's bound: a writer stores the entry below that position or not at
    /// all. The bound is not part of the bytes.
    pub fn new(entry: DataEntry, before: LogPos) -> Result<Self, EncodedEntryError> {
        let batch = entry.batch();
        let wrapped = EntryV::V1(Entry::Data(entry));
        let bytes = encode_entry(&wrapped).map_err(|_| EncodedEntryError::Encode)?;
        let EntryV::V1(Entry::Data(entry)) = wrapped else {
            return Err(EncodedEntryError::Encode);
        };
        if bytes.len() > MAX_ENTRY_BYTES {
            return Err(EncodedEntryError::TooLarge);
        }
        let bytes = StoreValue::try_from(bytes).map_err(|_| EncodedEntryError::TooLarge)?;
        Ok(Self {
            batch,
            bytes,
            entry: Arc::new(entry),
            before,
        })
    }
    pub fn batch(&self) -> BatchId {
        self.batch
    }
    pub fn bytes(&self) -> &StoreValue {
        &self.bytes
    }
    /// The entry that [`bytes`](Self::bytes) encodes.
    pub fn entry(&self) -> &DataEntry {
        &self.entry
    }
    /// The entry may be stored only below this position.
    pub fn before(&self) -> LogPos {
        self.before
    }
}

/// The stored form of a seal marker: a fixed value, so it cannot fail to build.
pub(crate) fn seal_marker() -> StoreValue {
    StoreValue::from_array(SEAL_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;
    use std::num::NonZeroU64;

    fn dynamo() -> LogletConfig {
        LogletConfig::Dynamo {
            table: TableName::try_from("log".to_string()).unwrap(),
        }
    }
    fn batch() -> BatchId {
        BatchId::new(ReplicaId::new(7), 3)
    }
    fn txn_id() -> TxnId {
        TxnId::new([1; 16])
    }
    fn sample_entry() -> EntryV {
        let key = Key::try_from(vec![1, 2]).unwrap();
        let value = Value::try_from(vec![9]).unwrap();
        let op = Op::Put {
            key,
            value,
            cond: Some(Condition::VersionEq(Version::new(LogPos::new(5), 2))),
        };
        let txn = Txn::new(txn_id(), vec![op]).unwrap();
        EntryV::V1(Entry::Data(DataEntry::new(batch(), vec![txn]).unwrap()))
    }
    fn segment(start: u64, end: u64) -> (LogletId, LogletConfig, LogPos, LogPos) {
        (
            LogletId::new(1),
            dynamo(),
            LogPos::new(start),
            LogPos::new(end),
        )
    }
    fn open(start: u64) -> OpenSegment {
        OpenSegment::new(LogletId::new(2), dynamo(), LogPos::new(start))
    }

    #[test]
    fn entry_round_trips() {
        for e in [sample_entry(), EntryV::V1(Entry::Seal)] {
            assert_eq!(decode_entry(&encode_entry(&e).unwrap()), Ok(e));
        }
    }

    #[test]
    fn chain_round_trips() {
        let (l, c, s, e) = segment(0, 4);
        let sealed = SealedSegment::new(l, c, s, e).unwrap();
        let chain = Chain::new(ChainVersion::new(2), vec![sealed], open(4)).unwrap();
        assert_eq!(decode_chain(&encode_chain(&chain).unwrap()), Ok(chain));
    }

    #[test]
    fn successive_chains_never_encode_to_the_same_bytes() {
        // A store may use a content hash of the chain bytes as its version token.
        let mut chain = Chain::genesis(dynamo());
        let mut versions = vec![chain.version()];
        let mut encodings = vec![encode_chain(&chain).unwrap()];
        for i in 0..40 {
            let start = chain.tail().start();
            let end = if i % 2 == 0 {
                start
            } else {
                start.next().unwrap()
            };
            chain = chain.extended(dynamo(), end).unwrap();
            assert!(chain.version() > *versions.last().unwrap());
            versions.push(chain.version());
            encodings.push(encode_chain(&chain).unwrap());
        }
        for (i, a) in encodings.iter().enumerate() {
            for b in encodings.iter().skip(i + 1) {
                assert_ne!(a, b);
            }
        }
    }

    #[test]
    fn oversized_key_fails_to_decode() {
        // Same byte layout as a `Check` op (variant 2) carrying a 1025-byte key.
        let op = (2u8, vec![0u8; 1025], Condition::Exists);
        let bytes =
            postcard::to_allocvec(&(0u8, 0u8, batch(), vec![(txn_id(), vec![op])])).unwrap();
        assert_eq!(decode_entry(&bytes), Err(DecodeError::Invalid));
    }

    #[test]
    fn txn_with_no_ops_fails_to_decode() {
        let bytes = postcard::to_allocvec(&(0u8, 0u8, batch(), vec![(txn_id(), Vec::<Op>::new())]))
            .unwrap();
        assert_eq!(decode_entry(&bytes), Err(DecodeError::Invalid));
    }

    #[test]
    fn chain_with_gap_fails_to_decode() {
        let bytes = postcard::to_allocvec(&(
            ChainVersion::new(1),
            vec![segment(0, 4)],
            open(5),
            None::<SnapshotManifest>,
            Vec::<Garbage>::new(),
        ))
        .unwrap();
        assert_eq!(decode_chain(&bytes), Err(DecodeError::Invalid));
    }

    #[test]
    fn old_format_chain_bytes_decode_without_snapshot_or_garbage() {
        let old =
            postcard::to_allocvec(&(ChainVersion::new(3), vec![segment(0, 4)], open(4))).unwrap();
        let chain = decode_chain(&old).unwrap();
        assert_eq!(chain.version(), ChainVersion::new(3));
        assert_eq!(chain.sealed().len(), 1);
        assert_eq!(chain.snapshot(), None);
        assert!(chain.garbage().is_empty());
    }

    #[test]
    fn chain_with_snapshot_and_garbage_round_trips() {
        let at = SnapshotLocation {
            bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
            prefix: KeyPrefix::try_from("pulicat".to_string()).unwrap(),
        };
        let m = SnapshotManifest::new(
            SnapshotId::new(9),
            LogPos::new(123),
            at.clone(),
            734_003_200,
            88,
            SnapshotChecksum::new(0x9a3f_61c2_7d0e_5b14),
        );
        let lost = SealedSegment::new(LogletId::new(1), dynamo(), LogPos::new(0), LogPos::new(40))
            .unwrap();
        let garbage = vec![
            Garbage::new(
                GarbageItem::Loglet(lost),
                WallTime::new(1_796_378_460_000),
                true,
            ),
            Garbage::new(
                GarbageItem::Snapshot {
                    id: SnapshotId::new(8),
                    at,
                },
                WallTime::new(1_796_378_400_000),
                false,
            ),
        ];
        let open = OpenSegment::new(LogletId::new(2), dynamo(), LogPos::new(40));
        let chain =
            Chain::with_parts(ChainVersion::new(10), vec![], open, Some(m), garbage).unwrap();
        let bytes = encode_chain(&chain).unwrap();
        assert_eq!(decode_chain(&bytes), Ok(chain));
    }

    #[test]
    fn chain_whose_first_segment_does_not_start_at_zero_fails_to_decode() {
        let bytes = postcard::to_allocvec(&(
            ChainVersion::new(1),
            vec![segment(5, 8)],
            open(8),
            None::<SnapshotManifest>,
            Vec::<Garbage>::new(),
        ))
        .unwrap();
        assert_eq!(decode_chain(&bytes), Err(DecodeError::Invalid));
    }

    #[test]
    fn garbage_and_trailing_bytes_fail() {
        assert_eq!(decode_entry(&[]), Err(DecodeError::Malformed));
        let mut bytes = encode_entry(&EntryV::V1(Entry::Seal)).unwrap();
        bytes.push(0);
        assert_eq!(decode_entry(&bytes), Err(DecodeError::TrailingBytes));
    }

    fn entry_of_puts(n: u8) -> DataEntry {
        let txns = (0..n)
            .map(|i| {
                let put = Op::Put {
                    key: Key::try_from(vec![i]).unwrap(),
                    value: Value::try_from(vec![7; 64 * 1024]).unwrap(),
                    cond: None,
                };
                Txn::new(TxnId::new([i; 16]), vec![put]).unwrap()
            })
            .collect();
        DataEntry::new(BatchId::new(ReplicaId::new(1), 0), txns).unwrap()
    }

    fn encoded(entry: DataEntry) -> Result<EncodedEntry, EncodedEntryError> {
        EncodedEntry::new(entry, LogPos::new(u64::MAX))
    }

    #[test]
    fn encoded_entry_size_limit() {
        let ok = encoded(entry_of_puts(5)).unwrap();
        assert!(ok.bytes().as_bytes().len() <= MAX_ENTRY_BYTES);
        assert_eq!(ok.batch(), BatchId::new(ReplicaId::new(1), 0));
        assert_eq!(encoded(entry_of_puts(6)), Err(EncodedEntryError::TooLarge));
    }

    fn append_of_size(extra: usize) -> DataEntry {
        let also = (0..extra)
            .map(|n| {
                let mut bytes = vec![1; 900];
                bytes.extend(n.to_be_bytes());
                (CounterKey::try_from(bytes).unwrap(), NonZeroU64::MIN)
            })
            .collect();
        let op = Op::Append {
            key: CounterKey::try_from(vec![0]).unwrap(),
            value: Value::try_from(vec![9]).unwrap(),
            n: NonZeroU64::MIN,
            also,
            put_if: vec![],
        };
        let txn = Txn::new(TxnId::new([1; 16]), vec![op]).unwrap();
        DataEntry::new(BatchId::new(ReplicaId::new(1), 0), vec![txn]).unwrap()
    }

    #[test]
    fn an_append_with_many_extras_is_refused_past_the_size_limit() {
        // Each extra counter takes about 920 bytes, so 380 fit and 400 do not.
        let ok = encoded(append_of_size(380)).unwrap();
        assert!(ok.bytes().as_bytes().len() <= MAX_ENTRY_BYTES);
        assert_eq!(
            encoded(append_of_size(400)),
            Err(EncodedEntryError::TooLarge)
        );
    }

    /// An entry with a put, a delete and a check, encoded by the code before Appends existed.
    const OLD_ENTRY: &str = "00000703010100000000000000000000000000000003000400000001010901020502010400000002010002040000000301";

    #[test]
    fn an_entry_written_before_appends_still_decodes() {
        let bytes: Vec<u8> = (0..OLD_ENTRY.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&OLD_ENTRY[i..i + 2], 16).unwrap())
            .collect();
        let key = |n: u8| Key::try_from(vec![0, 0, 0, n]).unwrap();
        let ops = vec![
            Op::Put {
                key: key(1),
                value: Value::try_from(vec![9]).unwrap(),
                cond: Some(Condition::VersionEq(Version::new(LogPos::new(5), 2))),
            },
            Op::Delete {
                key: key(2),
                cond: Some(Condition::Exists),
            },
            Op::Check {
                key: key(3),
                cond: Condition::NotExists,
            },
        ];
        let id = TxnId::new([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let txn = Txn::new(id, ops).unwrap();
        let entry = DataEntry::new(batch(), vec![txn]).unwrap();
        let wrapped = EntryV::V1(Entry::Data(entry));
        assert_eq!(decode_entry(&bytes), Ok(wrapped.clone()));
        assert_eq!(encode_entry(&wrapped).unwrap(), bytes);
    }

    fn append_entry(also: Vec<(CounterKey, NonZeroU64)>, put_if: Vec<PutIf>) -> EntryV {
        let op = Op::Append {
            key: CounterKey::try_from(vec![0, 0, 0, 1]).unwrap(),
            value: Value::try_from(vec![9]).unwrap(),
            n: NonZeroU64::new(3).unwrap(),
            also,
            put_if,
        };
        let id = TxnId::new([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let txn = Txn::new(id, vec![op]).unwrap();
        EntryV::V1(Entry::Data(DataEntry::new(batch(), vec![txn]).unwrap()))
    }

    /// An entry with one Append of 3, encoded by the code before an Append could carry extra
    /// counters or conditional puts.
    const PLAIN_APPEND_ENTRY: &str =
        "00000703010100000000000000000000000000000001030400000001010903";

    #[test]
    fn a_plain_append_keeps_its_bytes() {
        let bytes: Vec<u8> = (0..PLAIN_APPEND_ENTRY.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&PLAIN_APPEND_ENTRY[i..i + 2], 16).unwrap())
            .collect();
        let entry = append_entry(vec![], vec![]);
        assert_eq!(decode_entry(&bytes), Ok(entry.clone()));
        assert_eq!(encode_entry(&entry).unwrap(), bytes);
    }

    #[test]
    fn an_append_with_also_and_put_if_round_trips() {
        let also = vec![(CounterKey::try_from(vec![2]).unwrap(), NonZeroU64::MIN)];
        let put_if = vec![PutIf {
            key: Key::try_from(vec![3]).unwrap(),
            cond: Condition::NotExists,
            value: Value::try_from(vec![4]).unwrap(),
        }];
        let entry = append_entry(also, put_if);
        assert_eq!(decode_entry(&encode_entry(&entry).unwrap()), Ok(entry));
    }
}

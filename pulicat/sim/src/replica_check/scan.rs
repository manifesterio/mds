//! Scan pages, counter keys, and the random scans the replica sweeps draw.
use super::ScanRow;
use crate::Rng;
use pulicat_core::{Key, Scan, ScanLimit, ScanPrefix, ScanStart, Value};

/// The most bytes of keys plus values a scan page holds before it stops, unless its first key
/// alone is more.
const PAGE_BYTES: usize = 1024 * 1024;

/// A counter is stored as this many ASCII digits.
pub(in crate::replica_check) const COUNTER_DIGITS: usize = 20;

/// The counter `value` holds: exactly 20 ASCII digits that fit a `u64`.
pub(in crate::replica_check) fn read_counter(value: &Value) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() != COUNTER_DIGITS || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

pub(in crate::replica_check) fn counter_text(counter: u64) -> Value {
    match Value::try_from(format!("{counter:020}").into_bytes()) {
        Ok(value) => value,
        Err(_) => unreachable!("a counter is 20 bytes"),
    }
}

/// The key of the entry an Append to `key` makes when the counter reaches `counter`.
pub(in crate::replica_check) fn entry_key_of(key: &Key, counter: u64) -> Key {
    let mut bytes = key.as_bytes().to_vec();
    bytes.extend_from_slice(format!("/{counter:020}").as_bytes());
    match Key::try_from(bytes) {
        Ok(entry) => entry,
        Err(_) => unreachable!("an Append key leaves room for its suffix"),
    }
}

/// True if `key` is one the scan lists: under its prefix, and at or after its start.
pub(in crate::replica_check) fn in_scan(scan: &Scan, key: &Key) -> bool {
    key.as_bytes().starts_with(scan.prefix().as_bytes())
        && match scan.start() {
            None => true,
            Some(ScanStart::From(from)) => key >= from,
            Some(ScanStart::After(after)) => key > after,
        }
}

/// One page of `rows`, which are the rows the scan lists, in key order: stops at `limit` rows,
/// or before the page would pass 1 MiB of keys and values (a page holds at least one row). The
/// cursor is the last key returned, given only if another row follows.
pub(in crate::replica_check) fn page_of(
    rows: impl Iterator<Item = ScanRow>,
    limit: usize,
) -> (Vec<ScanRow>, Option<Key>) {
    let mut rows = rows.peekable();
    let (mut items, mut bytes) = (Vec::new(), 0_usize);
    while let Some((key, _, value)) = rows.peek() {
        let total = bytes
            .saturating_add(key.as_bytes().len())
            .saturating_add(value.as_bytes().len());
        if items.len() >= limit || (!items.is_empty() && total > PAGE_BYTES) {
            break;
        }
        bytes = total;
        items.extend(rows.next());
    }
    let cursor = match rows.peek() {
        Some(_) => items.last().map(|(key, ..)| key.clone()),
        None => None,
    };
    (items, cursor)
}

/// A random scan over keys of one byte, from `alphabet`, and the entry keys under them. The
/// prefix is empty, a key, a key and `/`, the first digits of an entry key, a whole entry key, or
/// one that holds no keys. The start is absent, `From` or `After` a key under the prefix. With
/// `resume`, the prefix and cursor of an earlier page, it often asks for the next page.
pub fn random_scan(rng: &mut Rng, alphabet: &[u8], resume: Option<(&ScanPrefix, &Key)>) -> Scan {
    let pick = |rng: &mut Rng| {
        let at = usize::try_from(rng.below(alphabet.len() as u64)).unwrap_or(0);
        alphabet.get(at).copied().unwrap_or(0)
    };
    let digits = |c: u64| format!("{c:020}").into_bytes();
    let limit = match rng.below(100) {
        0..=14 => 1,
        15..=59 => rng.range(2, 5),
        60..=84 => rng.range(6, 30),
        85..=94 => rng.range(31, 200),
        _ => 1000,
    };
    let Ok(limit) = ScanLimit::try_from(u32::try_from(limit).unwrap_or(1)) else {
        unreachable!("every limit drawn is in 1..=1000")
    };
    let make = |prefix: Vec<u8>, start: Option<(bool, Vec<u8>)>| {
        let start = start.and_then(|(after, bytes)| {
            let key = Key::try_from(bytes).ok()?;
            Some(if after {
                ScanStart::After(key)
            } else {
                ScanStart::From(key)
            })
        });
        ScanPrefix::try_from(prefix)
            .ok()
            .and_then(|prefix| Scan::new(prefix, start, limit).ok())
    };
    if let Some((prefix, cursor)) = resume
        && rng.chance(600_000)
        && let Some(scan) = make(
            prefix.as_bytes().to_vec(),
            Some((!rng.chance(150_000), cursor.as_bytes().to_vec())),
        )
    {
        return scan;
    }
    let (key, counter) = (pick(rng), rng.below(40));
    let prefix = match rng.below(100) {
        0..=11 => Vec::new(),
        12..=26 => vec![key],
        27..=36 => [&[key, b'/'][..], &digits(counter)].concat(),
        37..=66 => vec![key, b'/'],
        67..=76 => [&[key, b'/'][..], "0000000000000000000".as_bytes()].concat(),
        77..=86 => [&[key, b'/'][..], "000000000000000000".as_bytes()].concat(),
        87..=93 => vec![key, b'/', b'9'],
        94..=96 => vec![key, b'x'],
        _ => vec![200, key],
    };
    let suffix = match rng.below(100) {
        0..=54 => None,
        55..=64 => Some(Vec::new()),
        65..=74 => Some(vec![0]),
        75..=79 => Some(vec![0xFF]),
        80..=89 => Some([&b"/"[..], &digits(counter)].concat()),
        _ => Some(digits(counter)),
    };
    let start = suffix.map(|suffix| {
        let mut bytes = prefix.clone();
        if bytes.is_empty() {
            bytes.push(key);
        }
        bytes.extend(suffix);
        (rng.chance(500_000), bytes)
    });
    match make(prefix, start) {
        Some(scan) => scan,
        None => unreachable!("a start built from the prefix lies under it"),
    }
}

/// One scan answer as told to a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    pub scan: Scan,
    pub items: Vec<ScanRow>,
    pub cursor: Option<Key>,
}

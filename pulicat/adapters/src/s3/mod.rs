//! The S3 `CasStore`: a write-ahead log kept as one object per item.
//!
//! The log is read and written only by conditional PUT and GET of exact object keys. The store
//! never lists a bucket, copies, renames, writes in parts, or overwrites without a precondition.
//! Trim alone deletes, by `DeleteObjects` of exact keys.
//!
//! # Object keys
//!
//! `<base>` is the non-empty `/`-separated segments of the key prefix, then `vt:<virtual table>`,
//! joined by `/`. A prefix with a `.` or `..` segment is refused by [`S3Store::new`]. See `keys.rs`.
//!
//! | prefix | core key | object key |
//! |---|---|---|
//! | `logs` | `00000000000000000007/00000000000000000042` | `logs/vt:orders/ll:00000000000000000007/00000000000000000042` |
//! | `logs` | `chain` | `logs/vt:orders/chain` |
//! | (empty) | `chain` | `vt:orders/chain` |
//! | `a/b/` or `/a//b` | `chain` | `a/b/vt:orders/chain` |
//!
//! Any other core key shape is logged and the call answers `Unavailable`.
//!
//! # Calls
//!
//! | call | requests | result |
//! |---|---|---|
//! | `put_if_absent` | one PUT with `If-None-Match: *` | `Written(entity tag)`, or `AlreadyExists` when the object exists |
//! | `put_if_version` on the chain | one PUT with `If-Match: <version>` | `Written(new entity tag)`, or `VersionMismatch` when the tag differs or the object is absent |
//! | `put_if_version` on a slot | none | `Unavailable`, logged: log slots are write-once |
//! | `get` | one GET | the item with its entity tag, or `None` when the key does not exist |
//! | `list_from` on the chain | one GET | the chain item or nothing, exhausted |
//! | `list_from` on a slot | GETs of positions `p .. p + W - 1` made together, `W = min(limit, 8)`, never past position `u64::MAX` | the run of items that `assemble` builds |
//!
//! A write whose answer carries no entity tag answers `Indeterminate`. A read whose answer
//! carries no entity tag, or a body larger than `StoreValue::MAX_LEN`, is logged and answers
//! `Unavailable`.
//!
//! The time of an answer is the `Date` header of the server's response. A listing has the latest
//! time among the responses that decide its page.
//!
//! # The version is the entity tag
//!
//! The `StoreVersion` is the entity tag as the server returned it, quotes included. Entity tags
//! are content hashes, so writing identical bytes repeats a version. That is safe because only
//! the chain key is ever replaced, and its bytes carry a chain version that only increases, so
//! two different chain states never share an entity tag. A log slot is written once, and its
//! tag is never used to replace it.
//!
//! A version token that is not a plain header token (not UTF-8, or any byte outside `0x21..=0x7E`)
//! cannot be an entity tag. It is sent as `If-Match: "-"`, a tag no server issues, so S3 still
//! decides: a missing bucket is `Unavailable`, an absent key is `VersionMismatch`, an existing
//! object answers 412 and is `VersionMismatch`.
//!
//! # A listing is one consistent page
//!
//! The positions are read concurrently, yet the page is the store's state at one instant. The
//! core writes slot `p` only after `p - 1` holds data, retries a failed write at the same slot,
//! and never deletes, so the written slots always form a prefix that grows one slot at a time.
//! If a GET saw `p` empty and `p - 1` present, the tail passed exactly `p` during the call, and
//! at that moment every position from the start to `p - 1` was present and `p` was empty. So the
//! items before the first miss, taken in position order, are exactly the run at that moment.
//! Results after the first miss are ignored. A read error before the first miss fails the whole
//! call, since the run's end is then unknown.
//!
//! The page ends after the item that brings the running total of value bytes to 1 MiB, and is
//! then not exhausted. A page whose window of positions all held items is not exhausted either.
//!
//! # Errors
//!
//! `object_store` hides the HTTP status and the S3 error code, so `errors.rs` reads them from the
//! error text. The full table is there.
//!
//! | what came back | write | read |
//! |---|---|---|
//! | the object exists (create), the tag differs or the object is absent (replace) | `AlreadyExists` / `VersionMismatch` | |
//! | `NoSuchKey` | | `None` |
//! | `NoSuchBucket`, access denied, other 4xx | `Unavailable`, logged | `Unavailable`, logged |
//! | 409 conflict, 429, `SlowDown` | `Throttled` | `Throttled` |
//! | other 5xx, timeout, connection lost mid-request | `Indeterminate` | `Unavailable` |
//! | connection refused | `Unavailable` | `Unavailable` |
//!
//! The SDK's own retries are off: every failure reaches the caller. Each request runs under the
//! client's `request_timeout`.
//!
//! # Trim
//!
//! `delete_run` sends one `DeleteObjects` request per 50 positions, naming the exact object keys
//! of the run from the highest position down. Missing keys are fine.
//!
//! # Permissions
//!
//! Serving needs `s3:GetObject` and `s3:PutObject` on `<prefix>/vt:*`. Trim also needs
//! `s3:DeleteObject` there. The store never needs `s3:ListBucket`. A refusal answers
//! `TrimError::Denied`.
//!
//! # Setup
//!
//! Operators create the bucket and its access policy; the store never does.
mod config;
mod errors;
mod keys;
mod snapshot;

use crate::date::{AnswerTime, untimed};
use crate::errors::{Failure, read_error, trim_error, write_error};
use crate::trim::Run;
use errors::{Call, classify};
use futures::StreamExt;
use futures::future::join_all;
use keys::{ObjectKeys, Target};
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use pulicat_core::{
    BucketName, CasStore, KeyPrefix, ListLimit, Page, PutIfAbsentOutcome, PutIfVersionOutcome,
    ReadError, StoreKey, StoreValue, StoreVersion, Stored, Timed, TrimError, VirtualTableId,
    WriteError,
};

pub use config::{S3Client, S3ConfigError, S3Endpoint, connect_s3, connect_s3_through};
pub use keys::PrefixUnusable;
pub use snapshot::S3SnapshotStore;

/// The most value bytes one listing returns, past which a page ends after the item that reached it.
const PAGE_BYTES: usize = 1_048_576;
/// The most positions one listing reads together.
const WINDOW: u32 = 8;
/// The entity tag sent when a version token cannot be one: no server issues it.
const NO_SUCH_TAG: &str = "\"-\"";

/// A `CasStore` over the objects of one bucket, for one virtual table.
#[derive(Clone, Debug)]
pub struct S3Store {
    client: S3Client,
    prefix: KeyPrefix,
    virtual_table: VirtualTableId,
    keys: ObjectKeys,
}

/// The result of one GET of a position: the item, its absence, or the read error.
type Fetched = Result<Option<Stored>, ReadError>;

/// Builds the page for the GET results of consecutive positions, in position order. The first
/// result that is not an item decides: a miss ends the run (the page is exhausted) and an error
/// fails the call; later results are not looked at. The page stops after the item that brings the
/// running total of value bytes to `PAGE_BYTES`, and then is not exhausted, as it is when every
/// result is an item.
fn assemble(results: impl IntoIterator<Item = Fetched>) -> Result<Page, ReadError> {
    let mut items = Vec::new();
    let mut bytes = 0usize;
    for result in results {
        let Some(item) = result? else {
            return Ok(Page::new(items, true));
        };
        bytes += item.value().as_bytes().len();
        items.push(item);
        if bytes >= PAGE_BYTES {
            break;
        }
    }
    Ok(Page::new(items, false))
}

/// The page that [`assemble`] builds from `results`, at the latest time among those that decide it:
/// its items, and the miss that ended the run.
fn timed_page(results: Vec<Timed<Fetched>>) -> Timed<Result<Page, ReadError>> {
    let times: Vec<_> = results.iter().map(|r| r.at).collect();
    let value = assemble(results.into_iter().map(|r| r.value));
    let at = value.as_ref().ok().and_then(|page| {
        let deciding = page.items().len() + usize::from(page.exhausted());
        let times = times.into_iter().take(deciding);
        times.reduce(|a, b| Some(a?.max(b?))).flatten()
    });
    Timed { value, at }
}

/// How many positions from `start` one listing reads together: at most `limit` and `WINDOW`, and
/// none past the last position.
fn window(start: u64, limit: u32) -> u64 {
    let to_the_end = (u64::MAX - start).saturating_add(1);
    u64::from(limit.min(WINDOW)).min(to_the_end)
}

/// The entity tag to send in `If-Match` for `version`.
fn if_match(version: &StoreVersion) -> String {
    let bytes = version.as_bytes();
    match std::str::from_utf8(bytes) {
        Ok(tag) if bytes.iter().all(|b| (0x21..=0x7E).contains(b)) => tag.to_owned(),
        _ => NO_SUCH_TAG.to_owned(),
    }
}

/// A version from the entity tag the server returned.
fn version_of(tag: String) -> Option<StoreVersion> {
    StoreVersion::try_from(tag.into_bytes()).ok()
}

/// A stored value that does not fit the store's bounds: logged, and answered as unavailable.
fn malformed(what: &str) -> ReadError {
    tracing::warn!(what, "s3 object is malformed");
    ReadError::Unavailable
}

impl S3Store {
    /// Builds the store. Fails if `prefix` has a `.` or `..` segment.
    pub fn new(
        client: S3Client,
        prefix: KeyPrefix,
        virtual_table: VirtualTableId,
    ) -> Result<Self, PrefixUnusable> {
        let keys = ObjectKeys::new(&prefix, &virtual_table)?;
        Ok(Self {
            client,
            prefix,
            virtual_table,
            keys,
        })
    }
    pub fn bucket(&self) -> &BucketName {
        self.client.bucket()
    }
    pub fn prefix(&self) -> &KeyPrefix {
        &self.prefix
    }
    pub fn virtual_table(&self) -> &VirtualTableId {
        &self.virtual_table
    }

    fn unknown_shape(key: &StoreKey) {
        tracing::warn!(key = ?key, "s3 call with a key of unknown shape");
    }

    /// The object path of `key`, or `None` (after logging) when the key has an unknown shape.
    fn path_of(&self, key: &StoreKey) -> Option<(Target, Path)> {
        let Ok(target) = ObjectKeys::target(key) else {
            Self::unknown_shape(key);
            return None;
        };
        let path = match &target {
            Target::Chain => self.keys.chain(),
            Target::Slot { loglet, position } => self.keys.slot(loglet, *position),
        };
        Some((target, path))
    }

    /// One conditional PUT. Returns the entity tag of the new object. The time of the answer goes
    /// to `time`.
    async fn put(
        &self,
        time: &AnswerTime,
        call: Call,
        path: &Path,
        value: &StoreValue,
        mode: PutMode,
    ) -> Result<StoreVersion, Failure> {
        let options = PutOptions {
            mode,
            extensions: time.extensions(),
            ..PutOptions::default()
        };
        let payload = PutPayload::from(value.as_bytes().to_vec());
        let result = self
            .client
            .store()
            .put_opts(path, payload, options)
            .await
            .map_err(|e| classify(call, &e))?;
        result.e_tag.and_then(version_of).ok_or_else(|| {
            tracing::warn!("s3 write answered without a usable entity tag");
            Failure::MaybeSent
        })
    }

    /// One GET. `None` when the object does not exist.
    async fn fetch(&self, key: StoreKey, path: &Path) -> Timed<Fetched> {
        let time = AnswerTime::default();
        let options = GetOptions {
            extensions: time.extensions(),
            ..GetOptions::default()
        };
        let fetched: Fetched = async {
            let result = match self.client.store().get_opts(path, options).await {
                Ok(result) => result,
                Err(e) => return fetched_error(&e),
            };
            let Some(version) = result.meta.e_tag.clone().and_then(version_of) else {
                return Err(malformed("entity tag"));
            };
            if usize::try_from(result.meta.size).is_ok_and(|size| size > StoreValue::MAX_LEN) {
                return Err(malformed("value size"));
            }
            let body = match result.bytes().await {
                Ok(body) => body,
                Err(e) => return fetched_error(&e),
            };
            let value = StoreValue::try_from(body.to_vec()).map_err(|_| malformed("value size"))?;
            Ok(Some(Stored::new(key, value, version)))
        }
        .await;
        time.stamp(fetched)
    }
}

/// The result of a GET that failed with `error`.
fn fetched_error(error: &object_store::Error) -> Fetched {
    match classify(Call::Get, error) {
        Failure::ConditionFailed => Ok(None),
        failure => Err(read_error(failure)),
    }
}

impl CasStore for S3Store {
    async fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> Timed<Result<PutIfAbsentOutcome, WriteError>> {
        let Some((_, path)) = self.path_of(&key) else {
            return untimed(Err(WriteError::Unavailable));
        };
        let time = AnswerTime::default();
        let put = self.put(&time, Call::Create, &path, &value, PutMode::Create);
        time.stamp(match put.await {
            Ok(version) => Ok(PutIfAbsentOutcome::Written(version)),
            Err(Failure::ConditionFailed) => Ok(PutIfAbsentOutcome::AlreadyExists),
            Err(failure) => Err(write_error(failure)),
        })
    }

    async fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> Timed<Result<PutIfVersionOutcome, WriteError>> {
        let Some((target, path)) = self.path_of(&key) else {
            return untimed(Err(WriteError::Unavailable));
        };
        if target != Target::Chain {
            tracing::warn!("s3 replace of a log slot refused: log slots are write-once");
            return untimed(Err(WriteError::Unavailable));
        }
        let mode = PutMode::Update(UpdateVersion {
            e_tag: Some(if_match(&expected)),
            version: None,
        });
        let time = AnswerTime::default();
        let put = self.put(&time, Call::Replace, &path, &value, mode);
        time.stamp(match put.await {
            Ok(version) => Ok(PutIfVersionOutcome::Written(version)),
            Err(Failure::ConditionFailed) => Ok(PutIfVersionOutcome::VersionMismatch),
            Err(failure) => Err(write_error(failure)),
        })
    }

    async fn get(&self, key: StoreKey) -> Timed<Result<Option<Stored>, ReadError>> {
        let Some((_, path)) = self.path_of(&key) else {
            return untimed(Err(ReadError::Unavailable));
        };
        self.fetch(key, &path).await
    }

    async fn list_from(&self, from: StoreKey, limit: ListLimit) -> Timed<Result<Page, ReadError>> {
        let Some((target, path)) = self.path_of(&from) else {
            return untimed(Err(ReadError::Unavailable));
        };
        let (loglet, start) = match target {
            Target::Chain => {
                let fetched = self.fetch(from, &path).await;
                return fetched.map(|item| Ok(Page::new(item?.into_iter().collect(), true)));
            }
            Target::Slot { loglet, position } => (loglet, position),
        };
        let width = window(start, limit.get().get());
        let keys = std::iter::successors(Some(from), StoreKey::next_slot);
        let reads = (0..width).zip(keys).map(|(offset, key)| {
            let path = self.keys.slot(&loglet, start + offset);
            async move { self.fetch(key, &path).await }
        });
        timed_page(join_all(reads).await)
    }
}

/// Deletes the objects of the run with one `DeleteObjects` request per `TRIM_BATCH` positions,
/// naming the exact keys, highest first. Nothing is listed. It needs `s3:DeleteObject`; a
/// refusal answers `TrimError::Denied`.
impl pulicat_core::TrimStore for S3Store {
    #[allow(clippy::disallowed_methods)]
    async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        let run = Run::of(&from, &to)?;
        let loglet = format!("{:020}", run.loglet.get());
        for (low, high) in run.batches() {
            let paths: Vec<Result<Path, object_store::Error>> = (low..=high)
                .rev()
                .map(|pos| Ok(self.keys.slot(&loglet, pos)))
                .collect();
            let mut results = self
                .client
                .store()
                .delete_stream(futures::stream::iter(paths).boxed());
            while let Some(result) = results.next().await {
                if let Err(e) = result {
                    return Err(trim_error(classify(Call::Delete, &e)));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulicat_core::WallTime;

    fn stored(position: u64, bytes: usize) -> Stored {
        Stored::new(
            StoreKey::try_from(format!("{:020}/{position:020}", 7).into_bytes()).unwrap(),
            StoreValue::try_from(vec![0u8; bytes]).unwrap(),
            StoreVersion::try_from(b"\"v\"".to_vec()).unwrap(),
        )
    }
    #[allow(clippy::unnecessary_wraps)]
    fn hit(position: u64) -> Fetched {
        Ok(Some(stored(position, 10)))
    }
    #[allow(clippy::unnecessary_wraps)]
    fn big(position: u64) -> Fetched {
        Ok(Some(stored(position, 350 * 1024)))
    }
    const MISS: Fetched = Ok(None);

    fn positions(page: &Page) -> Vec<u64> {
        page.items()
            .iter()
            .map(|s| {
                std::str::from_utf8(&s.key().as_bytes()[21..])
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn the_run_ends_at_the_first_miss() {
        let page = assemble([hit(1), hit(2), MISS, hit(4)]).unwrap();
        assert_eq!(positions(&page), [1, 2]);
        assert!(page.exhausted());
    }

    #[test]
    fn a_leading_miss_is_an_empty_exhausted_page() {
        let page = assemble([MISS, hit(2)]).unwrap();
        assert!(page.items().is_empty());
        assert!(page.exhausted());
    }

    #[test]
    fn a_full_window_of_hits_is_not_exhausted() {
        let page = assemble((1..=8).map(hit)).unwrap();
        assert_eq!(positions(&page), (1..=8).collect::<Vec<_>>());
        assert!(!page.exhausted());
    }

    #[test]
    fn an_error_before_the_end_fails_the_call() {
        assert_eq!(
            assemble([hit(1), Err(ReadError::Unavailable), MISS]).unwrap_err(),
            ReadError::Unavailable
        );
        assert_eq!(
            assemble([hit(1), Err(ReadError::Throttled)]).unwrap_err(),
            ReadError::Throttled
        );
        assert_eq!(
            assemble([Err(ReadError::Throttled), MISS]).unwrap_err(),
            ReadError::Throttled
        );
    }

    #[test]
    fn results_after_a_miss_are_ignored_even_errors() {
        let page = assemble([hit(1), MISS, Err(ReadError::Unavailable)]).unwrap();
        assert_eq!(positions(&page), [1]);
        assert!(page.exhausted());
    }

    #[test]
    fn a_page_stops_after_the_item_that_reaches_one_mebibyte() {
        let page = assemble([big(1), big(2), big(3), big(4)]).unwrap();
        assert_eq!(positions(&page), [1, 2, 3]);
        assert!(!page.exhausted());
    }

    #[test]
    fn the_cap_beats_a_later_miss() {
        let page = assemble([big(1), big(2), big(3), MISS]).unwrap();
        assert_eq!(positions(&page), [1, 2, 3]);
        assert!(!page.exhausted());
    }

    #[test]
    fn exactly_one_mebibyte_reaches_the_cap() {
        let page = assemble([
            Ok(Some(stored(1, 399 * 1024))),
            Ok(Some(stored(2, 399 * 1024))),
            Ok(Some(stored(3, 1_048_576 - 2 * 399 * 1024))),
            hit(4),
        ])
        .unwrap();
        assert_eq!(positions(&page), [1, 2, 3]);
        assert!(!page.exhausted());
    }

    #[test]
    fn no_results_is_an_empty_exhausted_page() {
        let page = assemble([]).unwrap();
        assert!(page.items().is_empty());
        assert!(page.exhausted());
    }

    #[test]
    fn a_page_has_the_latest_time_among_the_answers_that_decide_it() {
        let at = |ms: u64| Some(WallTime::new(ms));
        let time = |results: Vec<(Fetched, Option<WallTime>)>| {
            let timed = |(value, at)| Timed { value, at };
            timed_page(results.into_iter().map(timed).collect()).at
        };
        let late_miss = vec![(hit(1), at(30)), (hit(2), at(10)), (MISS, at(40))];
        assert_eq!(time(late_miss), at(40));
        // What came after the first miss decides nothing, so its time does not count.
        let ignored = vec![(hit(1), at(30)), (MISS, at(20)), (MISS, at(90))];
        assert_eq!(time(ignored), at(30));
        assert_eq!(time(vec![(MISS, at(20)), (MISS, None)]), at(20));
        let full = vec![(hit(1), at(30)), (hit(2), at(50))];
        assert_eq!(time(full), at(50));
        assert_eq!(time(vec![(hit(1), None), (MISS, at(20))]), None);
        assert_eq!(time(vec![(Err(ReadError::Throttled), at(20))]), None);
    }

    #[test]
    fn only_plain_tokens_are_sent_as_the_tag() {
        let token = |bytes: &[u8]| StoreVersion::try_from(bytes.to_vec()).unwrap();
        assert_eq!(if_match(&token(b"\"abc123\"")), "\"abc123\"");
        assert_eq!(if_match(&token(b"W/\"abc\"")), "W/\"abc\"");
        for bad in [&[0u8; 8][..], b"not a version", b"\"a\x7f\"", &[0xff, 0xfe]] {
            assert_eq!(if_match(&token(bad)), "\"-\"", "{bad:?}");
        }
    }

    #[test]
    fn the_window_is_bounded_by_limit_window_and_the_last_position() {
        assert_eq!(window(0, 1), 1);
        assert_eq!(window(0, 5), 5);
        assert_eq!(window(0, 8), 8);
        assert_eq!(window(0, 1000), 8);
        assert_eq!(window(u64::MAX - 7, 8), 8);
        assert_eq!(window(u64::MAX - 2, 8), 3);
        assert_eq!(window(u64::MAX, 8), 1);
    }
}

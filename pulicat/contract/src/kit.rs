//! Small helpers the checks share: keys, values, and store calls that turn unexpected results
//! into readable messages.
use crate::Observed;
use crate::Stores;
use pulicat_core::{
    CasStore, LogPos, LogletId, LogletLayout, PutIfAbsentOutcome, PutIfVersionOutcome, StoreKey,
    StoreValue, StoreVersion, Stored, Timed, VirtualTableId,
};
use std::fmt::Debug;
use std::sync::atomic::{AtomicU32, Ordering};

/// What every check returns: `Ok`, or a message saying what went wrong.
pub(crate) type Outcome = Result<(), String>;

/// The virtual table most checks use, for slot keys.
const MAIN: &str = "main";

/// The stores of one run and what the run has observed so far.
pub(crate) struct Ctx<'a, S> {
    stores: &'a Stores<S>,
    short_pages: AtomicU32,
}

impl<'a, S> Ctx<'a, S> {
    /// The context of a run over `stores`, and the `main` store, opened once for the whole run.
    pub(crate) fn new(stores: &'a Stores<S>) -> Result<(Self, S), String> {
        let main = (stores.open)(&table(MAIN)?);
        let cx = Self {
            stores,
            short_pages: AtomicU32::new(0),
        };
        Ok((cx, main))
    }

    /// A store for virtual table `name` over the storage under test.
    pub(crate) fn open(&self, name: &str) -> Result<S, String> {
        Ok((self.stores.open)(&table(name)?))
    }

    /// A store for virtual table `name` over the same storage, but no answer arrives in time.
    pub(crate) fn impatient(&self, name: &str) -> Result<S, String> {
        Ok((self.stores.impatient)(&table(name)?))
    }

    pub(crate) fn count_short_page(&self) {
        self.short_pages.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn observed(&self) -> Observed {
        Observed {
            short_pages: self.short_pages.load(Ordering::Relaxed),
        }
    }
}

fn table(name: &str) -> Result<VirtualTableId, String> {
    VirtualTableId::try_from(name.to_owned())
        .map_err(|e| format!("test virtual table {name} rejected: {e:?}"))
}

/// The key of position `pos` in loglet `loglet`.
pub(crate) fn slot(loglet: u64, pos: u64) -> StoreKey {
    LogletLayout::new(LogletId::new(loglet), LogPos::new(0)).slot_key(LogPos::new(pos))
}

/// A key as a reader would write it: `loglet/position`, or the key's text when it is not a slot key.
pub(crate) fn show(key: &StoreKey) -> String {
    fn digits(text: &str) -> &str {
        let trimmed = text.trim_start_matches('0');
        if trimmed.is_empty() && !text.is_empty() {
            "0"
        } else {
            trimmed
        }
    }
    let text = String::from_utf8_lossy(key.as_bytes());
    match text.split_once('/') {
        Some((loglet, pos)) => format!("{}/{}", digits(loglet), digits(pos)),
        None => text.into_owned(),
    }
}

pub(crate) fn value(bytes: &[u8]) -> Result<StoreValue, String> {
    StoreValue::try_from(bytes.to_vec()).map_err(|e| format!("test value rejected: {e:?}"))
}

pub(crate) fn token(bytes: &[u8]) -> Result<StoreVersion, String> {
    StoreVersion::try_from(bytes.to_vec()).map_err(|e| format!("test token rejected: {e:?}"))
}

/// `len` bytes that are not uniform; different `seed`s give different content.
pub(crate) fn blob(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i + usize::from(seed)) % 251).unwrap_or(0))
        .collect()
}

/// What the checks store at `pos` of `loglet` unless they need something else.
pub(crate) fn payload(loglet: u64, pos: u64) -> Vec<u8> {
    format!("loglet {loglet} position {pos}").into_bytes()
}

/// The definite answer in `reply`, which must carry the store's time. `call` names the call.
pub(crate) fn answer<T, E: Debug>(call: &str, reply: Timed<Result<T, E>>) -> Result<T, String> {
    let value = reply.value.map_err(|e| format!("{call} returned {e:?}"))?;
    match reply.at {
        Some(_) => Ok(value),
        None => Err(format!("the answer to {call} carries no store time")),
    }
}

pub(crate) async fn create<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
) -> Result<PutIfAbsentOutcome, String> {
    let reply = store.put_if_absent(key.clone(), value.clone()).await;
    answer(&format!("put_if_absent {}", show(key)), reply)
}

pub(crate) async fn replace<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
    expected: &StoreVersion,
) -> Result<PutIfVersionOutcome, String> {
    let reply = store
        .put_if_version(key.clone(), value.clone(), expected.clone())
        .await;
    answer(&format!("put_if_version {}", show(key)), reply)
}

pub(crate) async fn fetch<S: CasStore>(
    store: &S,
    key: &StoreKey,
) -> Result<Option<Stored>, String> {
    let reply = store.get(key.clone()).await;
    answer(&format!("get {}", show(key)), reply)
}

/// A `put_if_absent` that must write; returns the new version.
pub(crate) async fn created<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
) -> Result<StoreVersion, String> {
    match create(store, key, value).await? {
        PutIfAbsentOutcome::Written(version) => Ok(version),
        PutIfAbsentOutcome::AlreadyExists => Err(format!(
            "put_if_absent {}: expected Written, got AlreadyExists",
            show(key)
        )),
    }
}

/// A `put_if_version` that must write; returns the new version.
pub(crate) async fn replaced<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
    expected: &StoreVersion,
) -> Result<StoreVersion, String> {
    match replace(store, key, value, expected).await? {
        PutIfVersionOutcome::Written(version) => Ok(version),
        PutIfVersionOutcome::VersionMismatch => Err(format!(
            "put_if_version {} with the current version: expected Written, got VersionMismatch",
            show(key)
        )),
    }
}

/// A `put_if_absent` that must find the key taken.
pub(crate) async fn refused_create<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
) -> Outcome {
    match create(store, key, value).await? {
        PutIfAbsentOutcome::AlreadyExists => Ok(()),
        PutIfAbsentOutcome::Written(_) => Err(format!(
            "put_if_absent {} on an existing key: expected AlreadyExists, got Written",
            show(key)
        )),
    }
}

/// A `put_if_version` that must be refused. `why` says what is wrong with the version.
pub(crate) async fn refused_replace<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
    version: &StoreVersion,
    why: &str,
) -> Outcome {
    match replace(store, key, value, version).await? {
        PutIfVersionOutcome::VersionMismatch => Ok(()),
        PutIfVersionOutcome::Written(_) => Err(format!(
            "put_if_version {} with {why}: expected VersionMismatch, got Written",
            show(key)
        )),
    }
}

/// `get` must find `key` holding `value`, and `version` when given.
pub(crate) async fn expect_item<S: CasStore>(
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
    version: Option<&StoreVersion>,
) -> Outcome {
    let Some(found) = fetch(store, key).await? else {
        return Err(format!(
            "get {}: expected the item, found nothing",
            show(key)
        ));
    };
    if found.key() != key {
        return Err(format!(
            "get {}: came back under key {}",
            show(key),
            show(found.key())
        ));
    }
    if found.value() != value {
        return Err(format!(
            "get {}: expected value {value:?}, got {:?}",
            show(key),
            found.value()
        ));
    }
    match version {
        Some(want) if found.version() != want => Err(format!(
            "get {}: expected version {want:?}, got {:?}",
            show(key),
            found.version()
        )),
        _ => Ok(()),
    }
}

/// `get` must find nothing at `key`.
pub(crate) async fn expect_absent<S: CasStore>(store: &S, key: &StoreKey) -> Outcome {
    match fetch(store, key).await? {
        None => Ok(()),
        Some(found) => Err(format!(
            "get {}: expected nothing, found {:?}",
            show(key),
            found.value()
        )),
    }
}

/// The value and version `get` returns for `key`, which must exist.
pub(crate) async fn stored_at<S: CasStore>(
    store: &S,
    key: &StoreKey,
) -> Result<(StoreValue, StoreVersion), String> {
    let found = fetch(store, key)
        .await?
        .ok_or_else(|| format!("get {}: expected the item, found nothing", show(key)))?;
    Ok((found.value().clone(), found.version().clone()))
}

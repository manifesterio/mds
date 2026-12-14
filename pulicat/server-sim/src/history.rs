//! What the clients of a run did, as data the checkers read: one [`Event`] per call, with the
//! simulated time it started and ended and how it ended.

/// What a put requires of its key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cond {
    None,
    NotExists,
    Exists,
    /// The key still has the version `(pos, idx)`, which the client saw on the write of `written`.
    /// Values are unique per write, so the value names the write the version belongs to.
    Version {
        pos: u64,
        idx: u32,
        written: Vec<u8>,
    },
}

/// Why a submit aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AbortKind {
    KeyExists,
    KeyMissing,
    /// The key's version at that point, if it had one.
    VersionMismatch(Option<(u64, u32)>),
    /// An append found a value that is not a counter.
    NotACounter,
    /// An append would take a counter past `u64::MAX`.
    CounterOverflow,
}

/// The first op whose condition failed, and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortInfo {
    pub failed_op: u32,
    pub kind: AbortKind,
}

/// How a call ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A submit that committed, as version `(pos, idx)`.
    Committed { pos: u64, idx: u32 },
    /// A submit whose conditions failed.
    Aborted(AbortInfo),
    /// A submit the client gave up on: it may or may not have committed.
    Unknown,
    /// A scan page: the log position it reflects, the items in the order the server sent them
    /// (key, version, value) and the cursor.
    Page {
        at: u64,
        items: Vec<PageItem>,
        cursor: Option<Vec<u8>>,
    },
    /// A read: the log position it reflects, the version and the value found.
    Value {
        at: u64,
        version: Option<(u64, u32)>,
        value: Option<Vec<u8>>,
    },
    /// An admin call that succeeded.
    Done,
    /// A call that ended without an answer, with the reason.
    Failed(String),
}

/// One key of a scan page: key, version `(pos, idx)` and value.
pub type PageItem = (Vec<u8>, (u64, u32), Vec<u8>);

/// One op of a submit that may hold appends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sent {
    Append {
        key: String,
        n: u64,
        /// The `also` counters and their amounts.
        also: Vec<(String, u64)>,
        /// The keys of the `put_if` items.
        put_if: Vec<String>,
    },
    Put {
        key: String,
    },
    Delete {
        key: String,
    },
    Check {
        key: String,
    },
}

/// Where a scan starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanFrom {
    /// At this key, inclusive.
    From(Vec<u8>),
    /// After this key, exclusive.
    After(Vec<u8>),
}

/// What a scan asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanAsk {
    pub prefix: Vec<u8>,
    pub start: Option<ScanFrom>,
    pub limit: u32,
}

/// The put a client sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Write {
    pub value: Vec<u8>,
    pub cond: Cond,
}

/// One call a client made: when it started and ended in simulated milliseconds, and how it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub client: usize,
    pub op: &'static str,
    pub keys: Vec<String>,
    pub start_ms: u64,
    pub end_ms: u64,
    pub outcome: Outcome,
    /// For a put.
    pub write: Option<Write>,
    /// For an at-least read: the position it asked for.
    pub floor: Option<u64>,
    /// Every transaction id a put was sent under, oldest first.
    pub txn_ids: Vec<[u8; 16]>,
    /// The server that gave the final answer.
    pub server: &'static str,
    /// For a submit of the append family: its ops, in order.
    pub sent: Vec<Sent>,
    /// For a committed submit: the counter of each append, as the client recorded it.
    pub counters: Vec<u64>,
    /// For a scan: what it asked for.
    pub scan: Option<ScanAsk>,
    /// How many attempts the call took before it was answered or given up.
    pub attempts: u32,
}

impl Event {
    /// A put of `value` to `key`.
    pub fn put(
        client: usize,
        key: &str,
        write: Write,
        txn_ids: Vec<[u8; 16]>,
        span: (u64, u64),
        outcome: Outcome,
    ) -> Self {
        Self {
            client,
            op: "put",
            keys: vec![key.to_owned()],
            start_ms: span.0,
            end_ms: span.1,
            outcome,
            write: Some(write),
            floor: None,
            txn_ids,
            server: "",
            sent: Vec::new(),
            counters: Vec::new(),
            scan: None,
            attempts: 0,
        }
    }

    /// A read of `key`; `floor` makes it an at-least read.
    pub fn get(
        client: usize,
        key: &str,
        floor: Option<u64>,
        span: (u64, u64),
        outcome: Outcome,
    ) -> Self {
        Self {
            client,
            op: if floor.is_some() {
                "get_at_least"
            } else {
                "get_linearizable"
            },
            keys: vec![key.to_owned()],
            start_ms: span.0,
            end_ms: span.1,
            outcome,
            write: None,
            floor,
            txn_ids: Vec::new(),
            server: "",
            sent: Vec::new(),
            counters: Vec::new(),
            scan: None,
            attempts: 0,
        }
    }
}

/// A broken invariant: which checker found it and what it saw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub checker: &'static str,
    pub detail: String,
}

impl Violation {
    pub fn new(checker: &'static str, detail: impl Into<String>) -> Self {
        Self {
            checker,
            detail: detail.into(),
        }
    }
}

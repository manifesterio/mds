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

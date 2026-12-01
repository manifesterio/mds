//! Helpers shared by the test binaries.
#![allow(dead_code)]
use pulicat_core::TableName;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Once, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing_subscriber::EnvFilter;

static NEXT: AtomicU64 = AtomicU64::new(0);
static LOGGING: Once = Once::new();

/// Sends `tracing` events to the test output, filtered by `RUST_LOG` (default `warn`).
pub fn init_logging() {
    LOGGING.call_once(|| {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
        let _ = tracing_subscriber::fmt()
            .with_test_writer()
            .with_env_filter(filter)
            .try_init();
    });
}

/// A table name no other test, process or earlier run will produce: the test's tag, the role of
/// the table, the process id, a per-process counter and the clock. Short enough for both backends
/// (the longest backend limit is 58 bytes for Postgres).
pub fn unique_table(tag: &str, role: &str) -> TableName {
    static STAMP: OnceLock<u128> = OnceLock::new();
    let stamp = *STAMP.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    });
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = format!("{tag}-{role}-{}-{n}-{stamp}", std::process::id());
    assert!(name.len() <= 58, "table name too long: {name}");
    TableName::try_from(name).unwrap()
}

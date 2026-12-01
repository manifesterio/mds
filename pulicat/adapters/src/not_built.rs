//! Marks places a running process can reach whose feature is not built.

/// Marks a place a running process can reach whose feature is not built. The caller logs through
/// it and then answers as unavailable instead of panicking. `tools/not-built.sh` lists every call.
pub fn not_built(what: &str) {
    eprintln!("not built yet: {what}");
}

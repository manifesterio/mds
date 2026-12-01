//! Marks places a running process can reach whose feature is not built.

/// Marks a place a running process can reach whose feature is not built. The caller logs through
/// it and then answers as unavailable instead of panicking. `tools/not-built.sh` lists every call.
///
/// The log is a `tracing` warning with the feature in the `what` field. The library installs no
/// subscriber; the host process does.
pub fn not_built(what: &str) {
    tracing::warn!(what, "not built yet");
}

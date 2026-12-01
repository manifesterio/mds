//! Marks places a running controller can reach whose feature is not built.

/// Marks a place a running process can reach whose feature is not built. The caller logs through
/// it and then answers as unimplemented instead of panicking. `tools/not-built.sh` lists every
/// call.
pub fn not_built(what: &str) {
    tracing::warn!(what, "not built yet");
}

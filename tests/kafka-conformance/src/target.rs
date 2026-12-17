//! Which broker the cases run against.

use std::env;

/// A broker to test.
#[derive(Debug, Clone)]
pub struct Target {
    pub bootstrap: String,
    pub kind: TargetKind,
}

/// What the broker is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetKind {
    /// Apache Kafka 3.9.1: every case must pass.
    Reference,
    /// The broker under development: the cases in the allow-list must pass.
    Manifester,
}

impl Target {
    /// Reads `KAFKA_TARGET` (`reference` or `manifester`, the default) and `KAFKA_BOOTSTRAP`.
    /// The reference needs a bootstrap address. Without one, `manifester` runs on a broker and a
    /// pulicat server on in-memory stores that the suite starts itself, when its allow-list is
    /// not empty.
    ///
    /// # Errors
    ///
    /// Fails when `KAFKA_TARGET` is not a target, or the reference has no bootstrap address.
    pub fn from_env() -> Result<Target, String> {
        let kind = match env::var("KAFKA_TARGET").as_deref() {
            Ok("reference") => TargetKind::Reference,
            Ok("manifester") | Err(env::VarError::NotPresent) => TargetKind::Manifester,
            Ok(other) => {
                return Err(format!(
                    "KAFKA_TARGET must be reference or manifester, got {other:?}"
                ));
            }
            Err(e) => return Err(format!("KAFKA_TARGET: {e}")),
        };
        let bootstrap = env::var("KAFKA_BOOTSTRAP").unwrap_or_default();
        if kind == TargetKind::Reference && bootstrap.is_empty() {
            return Err(
                "KAFKA_TARGET=reference needs KAFKA_BOOTSTRAP, for example localhost:19092"
                    .to_owned(),
            );
        }
        Ok(Target { bootstrap, kind })
    }
}

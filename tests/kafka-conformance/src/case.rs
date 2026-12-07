//! The shape of a conformance case.

use std::fmt;

use futures::future::BoxFuture;

use crate::{Names, Target};

/// What a case receives: the broker to call and the names it may use.
#[derive(Debug, Clone)]
pub struct Ctx {
    pub target: Target,
    pub names: Names,
}

/// One case. `name` is `<file>::<what_it_checks>`, the same as the file in `tests/it`.
pub struct Case {
    pub name: &'static str,
    pub run: fn(Ctx) -> BoxFuture<'static, Result<(), Failure>>,
}

impl fmt::Debug for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Case")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A case that did not get what Kafka 3.9.1 gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub step: &'static str,
    pub expected: String,
    pub actual: String,
}

impl Failure {
    pub fn new(step: &'static str, expected: impl fmt::Debug, actual: impl fmt::Debug) -> Failure {
        Failure {
            step,
            expected: format!("{expected:?}"),
            actual: format!("{actual:?}"),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "step `{}`: expected {}, actual {}",
            self.step, self.expected, self.actual
        )
    }
}

/// Builds a [`Case`] from its name and an `async fn(Ctx) -> Result<(), Failure>`.
#[macro_export]
macro_rules! case {
    ($name:literal, $run:path) => {
        $crate::Case {
            name: $name,
            run: |ctx| $crate::FutureExt::boxed($run(ctx)),
        }
    };
}

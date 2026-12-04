//! Sorting PostgreSQL and pool failures into the few cases the core cares about, using the
//! generic [`Failure`] of the parent `errors` module.
//!
//! | what came back | Failure | write | read |
//! |---|---|---|---|
//! | no SQLSTATE (I/O error, closed connection, protocol error) | `MaybeSent` | `Indeterminate` | `Unavailable` |
//! | class `08` connection exception | `MaybeSent` | `Indeterminate` | `Unavailable` |
//! | class `57P` (admin or crash shutdown, cannot connect now, database dropped): the server may have committed before it ended the session | `MaybeSent` | `Indeterminate` | `Unavailable` |
//! | class `XX` internal error | `MaybeSent` | `Indeterminate` | `Unavailable` |
//! | class `53` insufficient resources (including `53300` too many connections), `40001` serialization failure, `40P01` deadlock, `55P03` lock not available, `57014` query canceled (statement timeout): each rolls the statement back | `Throttled` | `Throttled` | `Throttled` |
//! | `42501` insufficient privilege | `Denied` | `Unavailable` | `Unavailable` |
//! | anything else (`42P01` undefined table, class `22` data exception, `23505`, ...) | `Rejected` | `Unavailable` | `Unavailable` |
//! | no connection could be obtained from the pool (wait or create timeout, closed pool, failed connect) | `NotSent` | `Unavailable` | `Unavailable` |
//! | the per-call deadline ran out ([`DEADLINE`]) | `MaybeSent` | `Indeterminate` | `Unavailable` |
//!
//! A failed connect and a failure mid-statement are told apart only by the SQLSTATE, so every
//! transport failure after a statement was handed to a connection counts as possibly sent.
use crate::errors::Failure;
use deadpool_postgres::PoolError;
use tokio_postgres::error::SqlState;

/// What an elapsed per-call deadline means: the statement may have been applied.
pub(crate) const DEADLINE: Failure = Failure::MaybeSent;

/// Sorts a SQLSTATE (`None` when the error carries none) into a [`Failure`].
pub(crate) fn classify_state(state: Option<&SqlState>) -> Failure {
    let Some(code) = state.map(SqlState::code) else {
        return Failure::MaybeSent;
    };
    if code.starts_with("08") || code.starts_with("57P") || code.starts_with("XX") {
        Failure::MaybeSent
    } else if code.starts_with("53") || matches!(code, "40001" | "40P01" | "55P03" | "57014") {
        Failure::Throttled
    } else if code == "42501" {
        Failure::Denied
    } else {
        Failure::Rejected
    }
}

/// Sorts a failed statement into a [`Failure`]. A rejection is logged as a warning: it
/// means the caller or the setup is wrong.
pub(crate) fn classify(error: &tokio_postgres::Error) -> Failure {
    let failure = classify_state(error.code());
    if matches!(failure, Failure::Rejected | Failure::Denied) {
        tracing::warn!(
            error = %error,
            sqlstate = ?error.code().map(SqlState::code),
            detail = ?error
                .as_db_error()
                .map(tokio_postgres::error::DbError::message),
            "postgres statement rejected"
        );
    }
    failure
}

/// Sorts a failure to take a connection from the pool. No statement was sent on any of them:
/// `Timeout` (waiting for a free slot, creating or recycling a connection), `Backend` (the
/// connect failed), `Closed`, `NoRuntimeSpecified` and `PostCreateHook` all end before the
/// statement is handed to a connection. A connection that fails its recycle check is dropped
/// by the pool and replaced, so it never reaches the caller.
pub(crate) fn classify_pool(error: &PoolError) -> Failure {
    tracing::warn!(error = %error, "postgres connection unavailable");
    Failure::NotSent
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::{read_error, write_error};
    use pulicat_core::{ReadError, WriteError};

    #[test]
    fn every_row_of_the_table() {
        use Failure::{Denied, MaybeSent, Rejected, Throttled};
        let cases = [
            (None, MaybeSent),
            (Some(SqlState::CONNECTION_FAILURE), MaybeSent),
            (Some(SqlState::ADMIN_SHUTDOWN), MaybeSent),
            (Some(SqlState::INTERNAL_ERROR), MaybeSent),
            (Some(SqlState::TOO_MANY_CONNECTIONS), Throttled),
            (Some(SqlState::T_R_SERIALIZATION_FAILURE), Throttled),
            (Some(SqlState::T_R_DEADLOCK_DETECTED), Throttled),
            (Some(SqlState::LOCK_NOT_AVAILABLE), Throttled),
            (Some(SqlState::QUERY_CANCELED), Throttled),
            (Some(SqlState::UNDEFINED_TABLE), Rejected),
            (Some(SqlState::INSUFFICIENT_PRIVILEGE), Denied),
            (Some(SqlState::UNIQUE_VIOLATION), Rejected),
            (Some(SqlState::NUMERIC_VALUE_OUT_OF_RANGE), Rejected),
        ];
        for (state, want) in cases {
            assert_eq!(classify_state(state.as_ref()), want, "{state:?}");
        }
    }

    #[test]
    fn composed_write_and_read_errors() {
        let cases = [
            (None, WriteError::Indeterminate, ReadError::Unavailable),
            (
                Some(SqlState::ADMIN_SHUTDOWN),
                WriteError::Indeterminate,
                ReadError::Unavailable,
            ),
            (
                Some(SqlState::TOO_MANY_CONNECTIONS),
                WriteError::Throttled,
                ReadError::Throttled,
            ),
            (
                Some(SqlState::UNDEFINED_TABLE),
                WriteError::Unavailable,
                ReadError::Unavailable,
            ),
        ];
        for (state, write, read) in cases {
            let failure = classify_state(state.as_ref());
            assert_eq!(write_error(failure), write, "{state:?}");
            assert_eq!(read_error(failure), read, "{state:?}");
        }
    }

    #[test]
    fn pool_and_deadline_failures() {
        assert_eq!(classify_pool(&PoolError::Closed), Failure::NotSent);
        assert_eq!(write_error(Failure::NotSent), WriteError::Unavailable);
        assert_eq!(write_error(DEADLINE), WriteError::Indeterminate);
        assert_eq!(read_error(DEADLINE), ReadError::Unavailable);
    }
}

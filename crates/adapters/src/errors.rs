//! Sorting SDK failures into the few cases the core cares about.
//!
//! | SDK result                                                         | class          | write                    | read        |
//! |--------------------------------------------------------------------|----------------|--------------------------|-------------|
//! | `ConditionalCheckFailedException`                                  | ConditionFailed| AlreadyExists / VersionMismatch | n/a (Unavailable) |
//! | `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded` | Throttled | `Throttled` | `Throttled` |
//! | `ConstructionFailure` (request never built)                        | NotSent        | `Unavailable`            | `Unavailable` |
//! | `DispatchFailure` (connect or I/O error), `TimeoutError`, `ResponseError` (unparseable reply) | MaybeSent | `Indeterminate` | `Unavailable` |
//! | `ServiceError` with HTTP 5xx (`InternalServerError`, `ServiceUnavailable`, unknown 5xx) | MaybeSent | `Indeterminate` | `Unavailable` |
//! | `ValidationException`, `ResourceNotFoundException`, access denied, any other 4xx | Rejected | `Unavailable` | `Unavailable` |
//!
//! A connect error is not told apart from a failure mid-request, so every transport failure
//! after a request was built counts as possibly sent. The cost of being wrong is one read-back.
use aws_sdk_dynamodb::error::{ProvideErrorMetadata, SdkError};
use pulicat_core::{ReadError, WriteError};

/// What a failed call tells us about whether it took effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    ConditionFailed,
    Throttled,
    NotSent,
    MaybeSent,
    Rejected,
}

pub fn classify<E, R>(_error: &SdkError<E, R>) -> Failure
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    todo!()
}

/// The write error for a failure that is not a condition failure.
pub fn write_error(_failure: Failure) -> WriteError {
    todo!()
}

pub fn read_error(_failure: Failure) -> ReadError {
    todo!()
}

//! Sorting SDK failures into the few cases the core cares about.
//!
//! | SDK result                                                         | class          | write                    | read        |
//! |--------------------------------------------------------------------|----------------|--------------------------|-------------|
//! | `ConditionalCheckFailedException`                                  | ConditionFailed| AlreadyExists / VersionMismatch | n/a (Unavailable) |
//! | `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceeded` | Throttled | `Throttled` | `Throttled` |
//! | `ConstructionFailure` (request never built)                        | NotSent        | `Unavailable`            | `Unavailable` |
//! | `DispatchFailure` whose cause is a refused connection (nothing was sent)             | NotSent        | `Unavailable`            | `Unavailable` |
//! | any other `DispatchFailure` (reset, unreachable, other I/O error, unclassified), `TimeoutError`, `ResponseError` (unparseable reply) | MaybeSent | `Indeterminate` | `Unavailable` |
//! | `ServiceError` with HTTP 5xx (`InternalServerError`, `ServiceUnavailable`, unknown 5xx) | MaybeSent | `Indeterminate` | `Unavailable` |
//! | `ValidationException`, `ResourceNotFoundException`, any other 4xx | Rejected | `Unavailable` | `Unavailable` |
//! | `AccessDeniedException` | Denied | `Unavailable` | `Unavailable` |
//!
//! Only a refused connection is known not to have sent anything;
//! every other transport failure after a request was built counts as possibly sent. The cost of
//! being wrong is one read-back.
use aws_sdk_dynamodb::config::http::HttpResponse;
use aws_sdk_dynamodb::error::{ProvideErrorMetadata, SdkError};
use pulicat_core::{ReadError, TrimError, WriteError};

/// What a failed call tells us about whether it took effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    ConditionFailed,
    Throttled,
    NotSent,
    MaybeSent,
    Rejected,
    /// The service refuses the permission the call needs.
    Denied,
}

/// Sorts `error` into a [`Failure`]. Failures that are not the service's own answer are logged
/// to standard error when they mean the caller or the setup is wrong (`NotSent`, `Rejected`).
pub fn classify<E>(error: &SdkError<E, HttpResponse>) -> Failure
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let failure = match error {
        SdkError::ConstructionFailure(_) => Failure::NotSent,
        SdkError::DispatchFailure(e)
            if never_connected(
                e.as_connector_error()
                    .map(|c| c as &(dyn std::error::Error + 'static)),
            ) =>
        {
            Failure::NotSent
        }
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) | SdkError::ResponseError(_) => {
            Failure::MaybeSent
        }
        SdkError::ServiceError(e) => match e.err().code() {
            Some("ConditionalCheckFailedException") => Failure::ConditionFailed,
            Some(
                "ProvisionedThroughputExceededException"
                | "ThrottlingException"
                | "RequestLimitExceeded",
            ) => Failure::Throttled,
            _ if e.raw().status().is_server_error() => Failure::MaybeSent,
            Some("AccessDeniedException") => Failure::Denied,
            _ => Failure::Rejected,
        },
        _ => Failure::MaybeSent,
    };
    if matches!(
        failure,
        Failure::NotSent | Failure::Rejected | Failure::Denied
    ) {
        tracing::warn!(
            error = %error,
            code = ?error.code(),
            detail = ?error.message(),
            "dynamodb request rejected"
        );
    }
    failure
}

/// True when the failure's cause chain holds a refused TCP connection, which happens only while
/// connecting, so nothing was sent. Any other cause, including an unreachable host or network
/// (which can arrive on an established connection), a timeout or a reset, says nothing about
/// whether the request got through.
fn never_connected(error: Option<&(dyn std::error::Error + 'static)>) -> bool {
    let mut cause = error;
    while let Some(e) = cause {
        if let Some(io) = e.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::ConnectionRefused
        {
            return true;
        }
        cause = e.source();
    }
    false
}

/// The write error for a failure that is not a condition failure.
pub fn write_error(failure: Failure) -> WriteError {
    match failure {
        Failure::Throttled => WriteError::Throttled,
        Failure::MaybeSent => WriteError::Indeterminate,
        Failure::ConditionFailed | Failure::NotSent | Failure::Rejected | Failure::Denied => {
            WriteError::Unavailable
        }
    }
}

/// The error of a delete that failed. Deleting twice is harmless, so a failure that may have
/// been applied is retried like one that was not.
pub fn trim_error(failure: Failure) -> TrimError {
    match failure {
        Failure::Throttled => TrimError::Throttled,
        Failure::Denied => TrimError::Denied,
        _ => TrimError::Unavailable,
    }
}

pub fn read_error(failure: Failure) -> ReadError {
    match failure {
        Failure::Throttled => ReadError::Throttled,
        _ => ReadError::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::error::ErrorMetadata;
    use aws_sdk_dynamodb::operation::put_item::PutItemError;
    use aws_sdk_dynamodb::types::error::{
        ConditionalCheckFailedException, ProvisionedThroughputExceededException,
    };

    type Err = SdkError<PutItemError, HttpResponse>;

    fn response(status: u16) -> HttpResponse {
        HttpResponse::new(status.try_into().unwrap(), "".into())
    }
    fn service(code: &str, status: u16) -> Err {
        let meta = ErrorMetadata::builder().code(code).build();
        SdkError::service_error(PutItemError::generic(meta), response(status))
    }
    fn other() -> Box<dyn std::error::Error + Send + Sync> {
        "boom".into()
    }

    #[test]
    fn service_answers() {
        let cases = [
            (
                "ConditionalCheckFailedException",
                400,
                Failure::ConditionFailed,
            ),
            (
                "ProvisionedThroughputExceededException",
                400,
                Failure::Throttled,
            ),
            ("ThrottlingException", 400, Failure::Throttled),
            ("RequestLimitExceeded", 400, Failure::Throttled),
            ("InternalServerError", 500, Failure::MaybeSent),
            ("ServiceUnavailable", 503, Failure::MaybeSent),
            ("SomethingNew", 502, Failure::MaybeSent),
            ("ValidationException", 400, Failure::Rejected),
            ("ResourceNotFoundException", 400, Failure::Rejected),
            ("AccessDeniedException", 403, Failure::Denied),
            ("SomethingNew", 404, Failure::Rejected),
        ];
        for (code, status, want) in cases {
            assert_eq!(classify(&service(code, status)), want, "{code} {status}");
        }
    }

    #[test]
    fn typed_service_errors() {
        let cond = PutItemError::ConditionalCheckFailedException(
            ConditionalCheckFailedException::builder()
                .meta(
                    ErrorMetadata::builder()
                        .code("ConditionalCheckFailedException")
                        .build(),
                )
                .build(),
        );
        let e: Err = SdkError::service_error(cond, response(400));
        assert_eq!(classify(&e), Failure::ConditionFailed);
        let thr = PutItemError::ProvisionedThroughputExceededException(
            ProvisionedThroughputExceededException::builder()
                .meta(
                    ErrorMetadata::builder()
                        .code("ProvisionedThroughputExceededException")
                        .build(),
                )
                .build(),
        );
        let e: Err = SdkError::service_error(thr, response(400));
        assert_eq!(classify(&e), Failure::Throttled);
    }

    #[test]
    fn transport_failures() {
        let e: Err = SdkError::construction_failure(other());
        assert_eq!(classify(&e), Failure::NotSent);
        let e: Err = SdkError::timeout_error(other());
        assert_eq!(classify(&e), Failure::MaybeSent);
        let e: Err = SdkError::response_error(other(), response(200));
        assert_eq!(classify(&e), Failure::MaybeSent);
    }

    #[test]
    fn dispatch_failures() {
        use aws_sdk_dynamodb::error::ConnectorError;
        use std::io::{Error, ErrorKind};
        let io = |kind| -> Err {
            SdkError::dispatch_failure(ConnectorError::io(Box::new(Error::from(kind))))
        };
        assert_eq!(
            classify(&io(ErrorKind::ConnectionRefused)),
            Failure::NotSent
        );
        for kind in [
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::ConnectionReset,
            ErrorKind::BrokenPipe,
            ErrorKind::TimedOut,
        ] {
            assert_eq!(classify(&io(kind)), Failure::MaybeSent, "{kind:?}");
        }
        let e: Err = SdkError::dispatch_failure(ConnectorError::other(other(), None));
        assert_eq!(classify(&e), Failure::MaybeSent);
        let e: Err = SdkError::dispatch_failure(ConnectorError::timeout(other()));
        assert_eq!(classify(&e), Failure::MaybeSent);
    }

    #[test]
    fn mapping_to_core_errors() {
        use Failure::{ConditionFailed, MaybeSent, NotSent, Rejected, Throttled};
        for (f, w, r) in [
            (Throttled, WriteError::Throttled, ReadError::Throttled),
            (MaybeSent, WriteError::Indeterminate, ReadError::Unavailable),
            (NotSent, WriteError::Unavailable, ReadError::Unavailable),
            (Rejected, WriteError::Unavailable, ReadError::Unavailable),
            (
                ConditionFailed,
                WriteError::Unavailable,
                ReadError::Unavailable,
            ),
        ] {
            assert_eq!((write_error(f), read_error(f)), (w, r), "{f:?}");
        }
    }
}

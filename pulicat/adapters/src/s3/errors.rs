//! Sorting `object_store` failures into the few cases the core cares about, using the generic
//! [`Failure`] of the parent `errors` module.
//!
//! `object_store` does not expose the HTTP status or the S3 error code of a failure, so both are
//! read from the text of the error and of every error in its source chain: the code is the text
//! inside `<Code>...</Code>`, the status is the three digits after `status code: `. The transport
//! kind comes from an [`HttpError`] anywhere in the chain.
//!
//! | what came back | create | replace | get |
//! |---|---|---|---|
//! | `AlreadyExists` from 412 or 304 | `AlreadyExists` | | |
//! | `Precondition` (a 404 on replace is turned into one) | | `VersionMismatch` | |
//! | `NotFound` with code `NoSuchKey` | | | the item is absent |
//! | code `NoSuchBucket`, whatever the variant | `Unavailable` | `Unavailable` | `Unavailable` |
//! | status 409 (`ConditionalRequestConflict`; `object_store` calls it `AlreadyExists`) | `Throttled` | `Throttled` | `Throttled` |
//! | status 429 or code `SlowDown` | `Throttled` | `Throttled` | `Throttled` |
//! | other 5xx | `Indeterminate` | `Indeterminate` | `Unavailable` |
//! | transport `Connect` | `Unavailable` | `Unavailable` | `Unavailable` |
//! | transport `Timeout`, `Interrupted`, `Request`, `Decode`, `Unknown` | `Indeterminate` | `Indeterminate` | `Unavailable` |
//! | code `AccessDenied` or `PermissionDenied` | `Unavailable` | `Unavailable` | `Unavailable` |
//! | `Unauthenticated`, other 4xx | `Unavailable` | `Unavailable` | `Unavailable` |
//! | `NotFound` without `NoSuchKey` | `Unavailable` | `Unavailable` | `Unavailable` |
//! | anything else, or no HTTP information at all | `Indeterminate` | `Indeterminate` | `Unavailable` |
//!
//! A failure to connect is the only transport failure known not to have reached the server;
//! every other one may have been applied. Rejections and failures that never reached the server
//! mean the caller or the setup is wrong and are logged as warnings.
use crate::errors::Failure;
use object_store::Error;
use object_store::client::{HttpError, HttpErrorKind};

/// Which call failed; the same answer means different things to each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Call {
    /// A conditional create.
    Create,
    /// A conditional replace.
    Replace,
    /// A read of one object.
    Get,
    /// A delete of exact objects.
    Delete,
}

/// The display text of `error` and of every error in its source chain, with the transport kind
/// of the first [`HttpError`] among them.
fn gather(error: &Error) -> (String, Option<HttpErrorKind>) {
    let mut text = String::new();
    let mut kind = None;
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(e) = current {
        text.push_str(&e.to_string());
        text.push('\n');
        if kind.is_none() {
            kind = e.downcast_ref::<HttpError>().map(HttpError::kind);
        }
        current = e.source();
    }
    (text, kind)
}

/// The S3 error code: the text inside the first `<Code>...</Code>`.
fn code_of(text: &str) -> Option<&str> {
    let (_, rest) = text.split_once("<Code>")?;
    rest.split_once("</Code>").map(|(code, _)| code)
}

/// The HTTP status: the three digits after the first `status code: `.
fn status_of(text: &str) -> Option<u16> {
    let (_, rest) = text.split_once("status code: ")?;
    let digits = rest.get(..3)?;
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

/// Sorts `error` into a [`Failure`]. [`Failure::ConditionFailed`] is the call's definite
/// negative answer: the object exists (create), the version differs (replace), or the object is
/// absent (get).
pub(crate) fn classify(call: Call, error: &Error) -> Failure {
    let (text, transport) = gather(error);
    let code = code_of(&text);
    let status = status_of(&text);
    let failure = if code == Some("NoSuchBucket") {
        Failure::Rejected
    } else if text.contains("AccessDenied") || matches!(error, Error::PermissionDenied { .. }) {
        Failure::Denied
    } else if status == Some(409) || status == Some(429) || code == Some("SlowDown") {
        Failure::Throttled
    } else if matches!(
        (call, error, code),
        (Call::Create, Error::AlreadyExists { .. }, _)
            | (Call::Replace, Error::Precondition { .. }, _)
            | (Call::Get, Error::NotFound { .. }, Some("NoSuchKey"))
    ) {
        Failure::ConditionFailed
    } else if let Some(kind) = transport {
        match kind {
            HttpErrorKind::Connect => Failure::NotSent,
            _ => Failure::MaybeSent,
        }
    } else if status.is_some_and(|s| (500..600).contains(&s)) {
        Failure::MaybeSent
    } else if status.is_some_and(|s| (400..500).contains(&s))
        || matches!(
            error,
            Error::NotFound { .. } | Error::PermissionDenied { .. } | Error::Unauthenticated { .. }
        )
    {
        Failure::Rejected
    } else {
        Failure::MaybeSent
    };
    if matches!(
        failure,
        Failure::NotSent | Failure::Rejected | Failure::Denied
    ) {
        tracing::warn!(?call, error = %error, code, status, "s3 request failed");
    }
    failure
}

#[cfg(test)]
mod tests {
    use super::*;

    type Source = Box<dyn std::error::Error + Send + Sync>;

    fn body(code: &str) -> Source {
        format!("Server returned non-2xx status code: 400 Bad Request: <Error><Code>{code}</Code></Error>").into()
    }
    fn status(status: &str) -> Source {
        format!("Server returned non-2xx status code: {status}: ").into()
    }
    fn coded(code: &str, status: &str) -> Source {
        format!("Server returned non-2xx status code: {status}: <Error><Code>{code}</Code></Error>")
            .into()
    }
    fn path() -> String {
        "k".to_owned()
    }
    fn already_exists(source: Source) -> Error {
        Error::AlreadyExists {
            path: path(),
            source,
        }
    }
    fn precondition(source: Source) -> Error {
        Error::Precondition {
            path: path(),
            source,
        }
    }
    fn not_found(source: Source) -> Error {
        Error::NotFound {
            path: path(),
            source,
        }
    }
    fn generic(source: Source) -> Error {
        Error::Generic {
            store: "S3",
            source,
        }
    }
    fn transport(kind: HttpErrorKind) -> Error {
        generic(Box::new(HttpError::new(
            kind,
            std::io::Error::other("boom"),
        )))
    }
    /// A transport error that sits deeper in the chain, as `object_store` wraps it.
    fn wrapped_transport(kind: HttpErrorKind) -> Error {
        #[derive(Debug)]
        struct Outer(HttpError);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "Error performing PUT")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        generic(Box::new(Outer(HttpError::new(
            kind,
            std::io::Error::other("boom"),
        ))))
    }

    /// Each row: the error, then the classes for create, replace and get.
    fn check(rows: Vec<(&str, Error, [Failure; 3])>) {
        for (name, error, want) in rows {
            let got = [Call::Create, Call::Replace, Call::Get].map(|c| classify(c, &error));
            assert_eq!(got, want, "{name}: {error}");
        }
    }

    #[test]
    fn service_answers() {
        use Failure::{ConditionFailed, Denied, MaybeSent, Rejected, Throttled};
        let rows: Vec<(&str, Error, [Failure; 3])> = vec![
            (
                "already exists from 412",
                already_exists(Box::new(precondition(status("412 Precondition Failed")))),
                [ConditionFailed, Rejected, Rejected],
            ),
            (
                "already exists from 304",
                already_exists(status("304 Not Modified")),
                [ConditionFailed, MaybeSent, MaybeSent],
            ),
            (
                "precondition",
                precondition(status("412 Precondition Failed")),
                [Rejected, ConditionFailed, Rejected],
            ),
            (
                "precondition from a 404 NoSuchKey",
                precondition(coded("NoSuchKey", "404 Not Found")),
                [Rejected, ConditionFailed, Rejected],
            ),
            (
                "not found, no such key",
                not_found(coded("NoSuchKey", "404 Not Found")),
                [Rejected, Rejected, ConditionFailed],
            ),
            (
                "not found, no code",
                not_found(status("404 Not Found")),
                [Rejected, Rejected, Rejected],
            ),
            (
                "no such bucket as not found",
                not_found(coded("NoSuchBucket", "404 Not Found")),
                [Rejected, Rejected, Rejected],
            ),
            (
                "no such bucket as precondition",
                precondition(coded("NoSuchBucket", "404 Not Found")),
                [Rejected, Rejected, Rejected],
            ),
            (
                "no such bucket as generic",
                generic(body("NoSuchBucket")),
                [Rejected, Rejected, Rejected],
            ),
            (
                "conflict is called already exists",
                already_exists(coded("ConditionalRequestConflict", "409 Conflict")),
                [Throttled, Throttled, Throttled],
            ),
            (
                "429",
                generic(status("429 Too Many Requests")),
                [Throttled, Throttled, Throttled],
            ),
            (
                "slow down",
                generic(coded("SlowDown", "503 Slow Down")),
                [Throttled, Throttled, Throttled],
            ),
            (
                "500",
                generic(status("500 Internal Server Error")),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "503",
                generic(coded("ServiceUnavailable", "503 Service Unavailable")),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "403",
                Error::PermissionDenied {
                    path: path(),
                    source: coded("AccessDenied", "403 Forbidden"),
                },
                [Denied, Denied, Denied],
            ),
            (
                "unauthenticated",
                Error::Unauthenticated {
                    path: path(),
                    source: status("401 Unauthorized"),
                },
                [Rejected, Rejected, Rejected],
            ),
            (
                "other 4xx",
                generic(coded("InvalidArgument", "400 Bad Request")),
                [Rejected, Rejected, Rejected],
            ),
        ];
        check(rows);
    }

    #[test]
    fn transport_failures_and_unknowns() {
        use Failure::{MaybeSent, NotSent};
        let rows: Vec<(&str, Error, [Failure; 3])> = vec![
            (
                "connect",
                transport(HttpErrorKind::Connect),
                [NotSent, NotSent, NotSent],
            ),
            (
                "timeout",
                transport(HttpErrorKind::Timeout),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "interrupted",
                transport(HttpErrorKind::Interrupted),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "request",
                transport(HttpErrorKind::Request),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "decode",
                transport(HttpErrorKind::Decode),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "unknown",
                transport(HttpErrorKind::Unknown),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "connect deep in the chain",
                wrapped_transport(HttpErrorKind::Connect),
                [NotSent, NotSent, NotSent],
            ),
            (
                "timeout deep in the chain",
                wrapped_transport(HttpErrorKind::Timeout),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "no http information",
                generic("something odd".into()),
                [MaybeSent, MaybeSent, MaybeSent],
            ),
            (
                "not implemented",
                Error::NotImplemented {
                    operation: "x".to_owned(),
                    implementer: "y".to_owned(),
                },
                [MaybeSent, MaybeSent, MaybeSent],
            ),
        ];
        check(rows);
    }
}

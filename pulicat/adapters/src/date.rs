//! The store's time on an HTTP answer, from its `Date` header.
use aws_sdk_dynamodb::config::interceptors::BeforeDeserializationInterceptorContextRef;
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::primitives::{DateTime, DateTimeFormat};
use pulicat_core::{Timed, WallTime};
use std::sync::{Arc, Mutex, PoisonError};

/// The store's time on the latest answer to one call. Every call makes its own and sends it
/// along with its requests, so calls that run together never see each other's times.
#[derive(Clone, Debug, Default)]
pub(crate) struct AnswerTime(Arc<Mutex<Option<WallTime>>>);

impl AnswerTime {
    /// Keeps the time in `date`, the `Date` header of an answer that just came. A missing or
    /// unreadable header leaves no time, not the time of an earlier answer.
    pub(crate) fn note(&self, date: Option<&str>) {
        let time = date
            .and_then(|date| DateTime::from_str(date, DateTimeFormat::HttpDate).ok())
            .and_then(|date| u64::try_from(date.to_millis().ok()?).ok())
            .map(WallTime::new);
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = time;
    }

    /// `value`, the result of the call, at the time of the latest answer. An error has no time.
    pub(crate) fn stamp<T, E>(&self, value: Result<T, E>) -> Timed<Result<T, E>> {
        let time = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = time.filter(|_| value.is_ok());
        Timed { value, at }
    }

    /// Carries this in an `object_store` request, where the HTTP layer finds it.
    pub(crate) fn extensions(&self) -> http::Extensions {
        let mut extensions = http::Extensions::new();
        extensions.insert(self.clone());
        extensions
    }
}

/// Added to one DynamoDB call, it reads the answer of each attempt the SDK makes.
impl Intercept for AnswerTime {
    fn name(&self) -> &'static str {
        "answer time"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.note(context.response().headers().get("date"));
        Ok(())
    }
}

/// `value` with no time: the answer to a call that reached no store.
pub(crate) fn untimed<T>(value: T) -> Timed<T> {
    Timed { value, at: None }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DATE: &str = "Mon, 05 Jan 2026 00:00:07 GMT";

    fn read(date: Option<&str>) -> Option<WallTime> {
        let time = AnswerTime::default();
        time.note(date);
        time.stamp(Ok::<_, ()>(1)).at
    }

    #[test]
    fn a_date_header_is_read_as_unix_milliseconds() {
        assert_eq!(read(Some(DATE)), Some(WallTime::new(1_767_571_207_000)));
        let epoch = "Thu, 01 Jan 1970 00:00:00 GMT";
        assert_eq!(read(Some(epoch)), Some(WallTime::new(0)));
    }

    #[test]
    fn a_missing_or_malformed_header_gives_no_time() {
        assert_eq!(read(None), None);
        for bad in [
            "",
            "soon",
            "1767571207",
            "2026-01-05T00:00:07Z",
            "Mon, 05 Jan 2026 00:00:07",
            "Mon, 05 Jan 2026 00:00:07 CET",
            "Mon, 05 Jan 2026 25:00:07 GMT",
            "Mon, 35 Jan 2026 00:00:07 GMT",
            "Mon, 05 Jän 2026 00:00:07 GMT",
            "Wed, 31 Dec 1969 23:59:59 GMT",
        ] {
            assert_eq!(read(Some(bad)), None, "{bad}");
        }
    }

    #[test]
    fn the_latest_answer_replaces_the_time_of_an_earlier_one() {
        let time = AnswerTime::default();
        time.note(Some(DATE));
        time.note(Some("Mon, 05 Jan 2026 00:00:09 GMT"));
        let at = time.stamp(Ok::<_, ()>(1)).at;
        assert_eq!(at, Some(WallTime::new(1_767_571_209_000)));
        time.note(None);
        assert_eq!(time.stamp(Ok::<_, ()>(1)).at, None);
    }

    #[test]
    fn an_error_has_no_time() {
        let time = AnswerTime::default();
        time.note(Some(DATE));
        assert_eq!(time.stamp(Err::<(), _>(1)).at, None);
    }
}

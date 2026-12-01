use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tonic::metadata::MetadataMap;
use tonic::{Code, Status};

const GRPC_TIMEOUT_HEADER: &str = "grpc-timeout";

/// Deadline of one outgoing request, read from the `grpc-timeout` header it was sent with.
///
/// Tonic's server enforces `grpc-timeout`, but reports an expired deadline as `Cancelled`
/// ("Timeout expired"), not `DeadlineExceeded`. Without the deadline, the client can't tell
/// that apart from other cancellations, so it would report a timeout as an internal error
/// and retry a request that has already run out of time.
#[derive(Clone, Debug, Default)]
pub(crate) struct RequestDeadline(Arc<Mutex<Option<Duration>>>);

impl RequestDeadline {
    /// Remember the deadline from the request's `grpc-timeout` header, if it has a valid one.
    pub(crate) fn record(&self, metadata: &MetadataMap) {
        let timeout = metadata
            .get(GRPC_TIMEOUT_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_grpc_timeout);
        *self.0.lock() = timeout;
    }

    /// Turn a `Cancelled` status into `DeadlineExceeded` if the request's deadline has passed.
    ///
    /// `elapsed` is measured by the client from before the request was sent, so it is never
    /// shorter than the time the server measured against the same deadline.
    #[must_use]
    pub(crate) fn classify(&self, status: Status, elapsed: Duration) -> Status {
        let Some(timeout) = *self.0.lock() else {
            return status;
        };

        if status.code() == Code::Cancelled && elapsed >= timeout {
            Status::deadline_exceeded(format!(
                "Deadline of {timeout:?} exceeded after {elapsed:?}: {}",
                status.message(),
            ))
        } else {
            status
        }
    }
}

/// Parse a `grpc-timeout` header value: up to 8 digits followed by a unit.
///
/// See <https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md>.
fn parse_grpc_timeout(value: &str) -> Option<Duration> {
    if value.len() < 2 || value.len() > 9 {
        return None;
    }

    let (digits, unit) = value.split_at(value.len() - 1);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let amount: u64 = digits.parse().ok()?;

    let duration = match unit {
        "H" => Duration::from_secs(amount * 60 * 60),
        "M" => Duration::from_secs(amount * 60),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    };

    Some(duration)
}

#[cfg(test)]
mod tests {
    use tonic::Request;

    use super::*;

    #[test]
    fn test_parse_grpc_timeout() {
        assert_eq!(parse_grpc_timeout("2H"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_grpc_timeout("3M"), Some(Duration::from_secs(180)));
        assert_eq!(parse_grpc_timeout("5S"), Some(Duration::from_secs(5)));
        assert_eq!(parse_grpc_timeout("250m"), Some(Duration::from_millis(250)));
        assert_eq!(parse_grpc_timeout("7u"), Some(Duration::from_micros(7)));
        assert_eq!(
            parse_grpc_timeout("99999999n"),
            Some(Duration::from_nanos(99_999_999))
        );

        assert_eq!(parse_grpc_timeout(""), None);
        assert_eq!(parse_grpc_timeout("S"), None);
        assert_eq!(parse_grpc_timeout("5"), None);
        assert_eq!(parse_grpc_timeout("5s"), None);
        assert_eq!(parse_grpc_timeout("-5S"), None);
        assert_eq!(parse_grpc_timeout("+5S"), None);
        assert_eq!(parse_grpc_timeout("123456789S"), None);
    }

    #[test]
    fn test_parse_tonic_timeout_header() {
        for timeout in [
            Duration::from_secs(60),
            Duration::from_millis(1500),
            Duration::from_micros(42),
            Duration::from_secs(24 * 60 * 60),
        ] {
            let mut request = Request::new(());
            request.set_timeout(timeout);

            let deadline = RequestDeadline::default();
            deadline.record(request.metadata());
            assert_eq!(*deadline.0.lock(), Some(timeout));
        }
    }

    #[test]
    fn test_classify() {
        let mut request = Request::new(());
        request.set_timeout(Duration::from_millis(100));
        let deadline = RequestDeadline::default();
        deadline.record(request.metadata());

        let expired = deadline.classify(
            Status::cancelled("Timeout expired"),
            Duration::from_millis(100),
        );
        assert_eq!(expired.code(), Code::DeadlineExceeded);

        let early = deadline.classify(
            Status::cancelled("Timeout expired"),
            Duration::from_millis(99),
        );
        assert_eq!(early.code(), Code::Cancelled);

        let other = deadline.classify(Status::unavailable("down"), Duration::from_secs(1));
        assert_eq!(other.code(), Code::Unavailable);

        let unknown = RequestDeadline::default()
            .classify(Status::cancelled("Timeout expired"), Duration::from_secs(1));
        assert_eq!(unknown.code(), Code::Cancelled);
    }
}

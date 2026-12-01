use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tonic::metadata::MetadataMap;
use tonic::{Code, Status, TimeoutExpired};

const GRPC_TIMEOUT_HEADER: &str = "grpc-timeout";

/// Deadline of one outgoing request, read from the `grpc-timeout` header it was sent with.
///
/// Tonic enforces `grpc-timeout` on both sides of the connection: the server, and the client's
/// own channel (`Endpoint::timeout` plus the header, whichever is shorter). Both report an
/// expired deadline as `Cancelled` with the message "Timeout expired", not as
/// `DeadlineExceeded`, and the status carries nothing else that identifies it as a timeout.
/// Without the deadline, the client can't tell a timeout from other cancellations (such as a
/// connection dropped mid-request), so it would report it as an internal error and retry a
/// request that has already run out of time.
///
/// A `Cancelled` status is reported as `DeadlineExceeded` only if both hold:
/// - the deadline has passed, measured from when the interceptor saw the request, and
/// - the message is tonic's `TimeoutExpired` message.
///
/// Neither check alone is reliable:
/// - The message text isn't a stable API. If tonic changes it, no status matches, and timeouts
///   are reported as `Cancelled` again (an internal error, retried with backoff), as before
///   this check existed. Requiring the message never turns a non-timeout into a timeout.
/// - The elapsed-time check has a race. The clock starts in the interceptor, slightly before
///   tonic's client-side timeout layer starts its own timer: the request still has to go
///   through the channel's buffer, and may wait for the connection to be (re)established. A
///   genuine `Cancelled` (for example a connection dropped by a restarting peer) that arrives
///   inside that gap, after our deadline but before tonic's, would pass the elapsed-time check.
///   A `Cancelled` arriving later can't happen: tonic's own timer would fire first and replace
///   it with a real timeout.
///
/// If both checks still misfire, the consequence is limited to that one request: it is reported
/// as a timeout (`DeadlineExceeded`, HTTP 408) instead of an internal error, and it isn't retried.
/// The request has used up its whole timeout by then, so a retry would only start a new
/// full-length attempt past the deadline.
#[derive(Clone, Debug, Default)]
pub(crate) struct RequestDeadline(Arc<Mutex<Option<Deadline>>>);

#[derive(Clone, Copy, Debug)]
struct Deadline {
    timeout: Duration,
    /// When the interceptor saw the request.
    ///
    /// This is as close to the start of tonic's client-side timer as we can observe: the
    /// generated client waits for the channel to be ready before it calls the interceptor.
    started: Instant,
}

impl RequestDeadline {
    /// Remember the deadline from the request's `grpc-timeout` header, if it has a valid one,
    /// and start measuring time against it.
    ///
    /// If the same channel is used for several requests, the last one is remembered.
    pub(crate) fn record(&self, metadata: &MetadataMap) {
        let deadline = metadata
            .get(GRPC_TIMEOUT_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_grpc_timeout)
            .map(|timeout| Deadline {
                timeout,
                started: Instant::now(),
            });
        *self.0.lock() = deadline;
    }

    /// Turn a `Cancelled` status into `DeadlineExceeded` if it reports an expired deadline.
    ///
    /// See [`RequestDeadline`] for the conditions, and what happens if they misfire.
    #[must_use]
    pub(crate) fn classify(&self, status: Status) -> Status {
        let Some(deadline) = *self.0.lock() else {
            return status;
        };
        classify(status, deadline.timeout, deadline.started.elapsed())
    }
}

fn classify(status: Status, timeout: Duration, elapsed: Duration) -> Status {
    let is_expired_deadline = status.code() == Code::Cancelled
        && elapsed >= timeout
        && status.message() == TimeoutExpired(()).to_string();

    if is_expired_deadline {
        Status::deadline_exceeded(format!(
            "Deadline of {timeout:?} exceeded after {elapsed:?}: {}",
            status.message(),
        ))
    } else {
        status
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
            let recorded = deadline.0.lock().map(|deadline| deadline.timeout);
            assert_eq!(recorded, Some(timeout));
        }
    }

    #[test]
    fn test_classify() {
        let timeout = Duration::from_millis(100);
        let expired = || Status::cancelled(TimeoutExpired(()).to_string());

        let status = classify(expired(), timeout, Duration::from_millis(100));
        assert_eq!(status.code(), Code::DeadlineExceeded);

        // Deadline not reached yet
        let status = classify(expired(), timeout, Duration::from_millis(99));
        assert_eq!(status.code(), Code::Cancelled);

        // Deadline passed, but it's a different cancellation
        let status = classify(
            Status::cancelled("operation was canceled"),
            timeout,
            Duration::from_secs(1),
        );
        assert_eq!(status.code(), Code::Cancelled);

        // Deadline passed, but not a cancellation
        let status = classify(
            Status::unavailable("Timeout expired"),
            timeout,
            Duration::from_secs(1),
        );
        assert_eq!(status.code(), Code::Unavailable);

        // Unknown deadline
        let status = RequestDeadline::default().classify(expired());
        assert_eq!(status.code(), Code::Cancelled);
    }

    #[test]
    fn test_tonic_timeout_message() {
        // The message check relies on tonic's wording; fail loudly if it changes
        assert_eq!(TimeoutExpired(()).to_string(), "Timeout expired");
    }
}

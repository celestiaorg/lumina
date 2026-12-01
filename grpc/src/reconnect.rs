//! A tonic [`Channel`] that opens a new HTTP/2 connection after a request
//! times out.
//!
//! A tonic `Channel` keeps one long-lived HTTP/2 connection and only replaces it
//! when the connection fails. If the connection stays open but stops delivering
//! responses, every later request (and every retry) is sent over it and times
//! out, until the operating system closes the socket many minutes later.
//!
//! HTTP/2 keepalive (configured on the endpoint) detects a connection that does
//! not answer PINGs. It does not detect a connection that answers PINGs but
//! stalls responses, for example when the peer's flow-control window is used up.
//! So [`ReconnectChannel`] also replaces the channel when a request on it times
//! out. Requests that are in flight on the old channel continue on it; only new
//! requests use the new one. If many requests on the same channel time out
//! together, the channel is replaced only once.

use std::error::Error as StdError;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use http_body::Body as _;
use tokio::time::Instant;
use tonic::body::Body;
use tonic::codegen::Service;
use tonic::transport::{Channel, Endpoint};
use tracing::warn;

/// A request that is dropped (cancelled) this close to its `grpc-timeout`
/// deadline is treated as timed out. The caller enforces the same timeout with
/// its own timer, which can fire slightly before the channel's timer.
const MAX_DEADLINE_SLACK: Duration = Duration::from_millis(100);

/// A [`Channel`] that is replaced with a new, lazily connected one after a
/// request on it times out.
pub(crate) struct ReconnectChannel {
    shared: Arc<Shared>,
    /// The channel (and its generation) that this handle sends its next request
    /// on. Taken in `poll_ready` so that `call` uses the same channel.
    current: Option<(u64, Channel)>,
}

struct Shared {
    endpoint: Endpoint,
    state: Mutex<(u64, Channel)>,
}

impl ReconnectChannel {
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        let channel = endpoint.connect_lazy();
        Self {
            shared: Arc::new(Shared {
                endpoint,
                state: Mutex::new((0, channel)),
            }),
            current: None,
        }
    }

    #[cfg(test)]
    fn generation(&self) -> u64 {
        self.shared.state.lock().expect("poisoned").0
    }
}

impl Shared {
    fn snapshot(&self) -> (u64, Channel) {
        self.state.lock().expect("poisoned").clone()
    }

    /// Replace the channel, unless it was already replaced after `generation`.
    fn reconnect(&self, generation: u64) {
        let mut state = self.state.lock().expect("poisoned");
        if state.0 == generation {
            warn!(
                "grpc: request to {} timed out, opening a new connection",
                self.endpoint.uri()
            );
            *state = (generation + 1, self.endpoint.connect_lazy());
        }
    }
}

impl Clone for ReconnectChannel {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            current: None,
        }
    }
}

impl Service<http::Request<Body>> for ReconnectChannel {
    type Response = http::Response<Body>;
    type Error = tonic::transport::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let (_, channel) = self.current.get_or_insert_with(|| self.shared.snapshot());
        channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        // Callers must call `poll_ready` first (the inner tower buffer requires
        // it), which stores the channel to use in `current`.
        let (generation, mut channel) = self
            .current
            .take()
            .unwrap_or_else(|| self.shared.snapshot());

        let mut guard = TimeoutGuard {
            shared: self.shared.clone(),
            generation,
            // A very long timeout (e.g. `Duration::MAX`) has no deadline.
            deadline: grpc_timeout(&request).and_then(|timeout| {
                Instant::now().checked_add(timeout - (timeout / 10).min(MAX_DEADLINE_SLACK))
            }),
            done: false,
        };
        let response = channel.call(request);

        Box::pin(async move {
            match response.await {
                // The server can stall after the headers too, so the guard
                // stays armed until the body ends.
                Ok(response) if !response.body().is_end_stream() => {
                    Ok(response.map(|body| Body::new(GuardedBody { body, guard })))
                }
                Ok(response) => {
                    guard.disarm();
                    Ok(response)
                }
                Err(error) => {
                    guard.disarm();
                    if is_timeout(&error) {
                        guard.shared.reconnect(guard.generation);
                    }
                    Err(error)
                }
            }
        })
    }
}

/// A response body that keeps the request's [`TimeoutGuard`] armed until the
/// body ends or fails.
struct GuardedBody {
    body: Body,
    guard: TimeoutGuard,
}

impl http_body::Body for GuardedBody {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = &mut *self;
        let frame = std::pin::Pin::new(&mut this.body).poll_frame(cx);
        if let Poll::Ready(None | Some(Err(_))) = frame {
            this.guard.disarm();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

/// Replaces the channel if a request (or its response body) is dropped, by
/// the caller's own timeout, after its deadline and before it completed.
struct TimeoutGuard {
    shared: Arc<Shared>,
    generation: u64,
    deadline: Option<Instant>,
    done: bool,
}

impl TimeoutGuard {
    /// The request completed: don't reconnect when the guard is dropped.
    fn disarm(&mut self) {
        self.done = true;
    }
}

impl Drop for TimeoutGuard {
    fn drop(&mut self) {
        if !self.done
            && self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
        {
            self.shared.reconnect(self.generation);
        }
    }
}

/// Whether the error comes from tonic's `grpc-timeout` enforcement.
fn is_timeout(error: &tonic::transport::Error) -> bool {
    let mut source: Option<&(dyn StdError + 'static)> = Some(error);
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return true;
        }
        source = error.source();
    }
    false
}

/// Parse the `grpc-timeout` header that tonic sets from `Request::set_timeout`.
fn grpc_timeout<B>(request: &http::Request<B>) -> Option<Duration> {
    let value = request.headers().get("grpc-timeout")?.to_str().ok()?;
    if value.is_empty() || value.len() > 9 {
        return None;
    }
    let (amount, unit) = value.split_at(value.len() - 1);
    let amount: u64 = amount.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(amount * 60 * 60),
        "M" => Duration::from_secs(amount * 60),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request_with_timeout(value: &str) -> http::Request<()> {
        http::Request::builder()
            .header("grpc-timeout", value)
            .body(())
            .unwrap()
    }

    #[test]
    fn parses_grpc_timeout_header() {
        let cases = [
            ("1H", Some(Duration::from_secs(3600))),
            ("2M", Some(Duration::from_secs(120))),
            ("30S", Some(Duration::from_secs(30))),
            ("500m", Some(Duration::from_millis(500))),
            ("7u", Some(Duration::from_micros(7))),
            ("9n", Some(Duration::from_nanos(9))),
            ("", None),
            ("S", None),
            ("10x", None),
            ("123456789S", None),
        ];
        for (value, expected) in cases {
            assert_eq!(
                grpc_timeout(&request_with_timeout(value)),
                expected,
                "{value}"
            );
        }
        assert_eq!(grpc_timeout(&http::Request::new(())), None);
    }

    #[tokio::test]
    async fn huge_timeout_does_not_panic() {
        let mut channel = ReconnectChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        let request = http::Request::builder()
            .header("grpc-timeout", "99999999H")
            .body(Body::empty())
            .unwrap();
        futures::future::poll_fn(|cx| channel.poll_ready(cx))
            .await
            .unwrap();
        drop(channel.call(request));
        assert_eq!(channel.generation(), 0);
    }

    #[tokio::test]
    async fn reconnects_once_per_generation() {
        let channel = ReconnectChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        assert_eq!(channel.generation(), 0);

        // Several requests on generation 0 time out together: one rebuild.
        channel.shared.reconnect(0);
        channel.shared.reconnect(0);
        assert_eq!(channel.generation(), 1);

        // A late timeout from generation 0 does not replace generation 1.
        channel.shared.reconnect(0);
        assert_eq!(channel.generation(), 1);

        channel.shared.reconnect(1);
        assert_eq!(channel.generation(), 2);
    }

    #[tokio::test]
    async fn dropped_request_reconnects_only_after_deadline() {
        let channel = ReconnectChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        let guard = |deadline| TimeoutGuard {
            shared: channel.shared.clone(),
            generation: channel.generation(),
            deadline,
            done: false,
        };

        // Cancelled before the deadline (or with no deadline): keep the channel.
        drop(guard(Some(Instant::now() + Duration::from_secs(60))));
        drop(guard(None));
        assert_eq!(channel.generation(), 0);

        // Dropped after the deadline: the caller timed out, replace it.
        drop(guard(Some(Instant::now())));
        assert_eq!(channel.generation(), 1);
    }
}

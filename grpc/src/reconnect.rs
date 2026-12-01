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
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
    /// The channel that this handle sends its next request on. Set in
    /// `poll_ready` so that `call` uses the same channel. The `Arc` identifies
    /// which shared channel the clone came from.
    current: Option<(Arc<Channel>, Channel)>,
}

struct Shared {
    endpoint: Endpoint,
    channel: Mutex<Arc<Channel>>,
}

impl ReconnectChannel {
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        let channel = Arc::new(endpoint.connect_lazy());
        Self {
            shared: Arc::new(Shared {
                endpoint,
                channel: Mutex::new(channel),
            }),
            current: None,
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Arc<Channel>> {
        // The lock is never held across a panic point that leaves the state
        // inconsistent, so a poisoned lock is safe to reuse.
        self.channel.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn current(&self) -> (Arc<Channel>, Channel) {
        let used = self.lock().clone();
        let channel = (*used).clone();
        (used, channel)
    }

    /// Replace the channel, unless another request already replaced `used`.
    fn reconnect(&self, used: &Arc<Channel>) {
        // `used` stays alive for this whole call, so a new channel cannot share
        // its address and the pointer comparisons are reliable.
        if !Arc::ptr_eq(&self.lock(), used) {
            return;
        }
        // Build without holding the lock, so other requests are not blocked.
        let channel = Arc::new(self.endpoint.connect_lazy());
        let mut current = self.lock();
        if Arc::ptr_eq(&current, used) {
            warn!(
                "grpc: request to {} timed out, opening a new connection",
                self.endpoint.uri()
            );
            *current = channel;
        }
        // Otherwise a concurrent request replaced it first; drop ours.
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
        let (_, channel) = self.current.get_or_insert_with(|| self.shared.current());
        channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let (used, mut channel) = self
            .current
            .take()
            .expect("poll_ready must be called before call");

        let mut guard = TimeoutGuard {
            shared: self.shared.clone(),
            used,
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
                        guard.shared.reconnect(&guard.used);
                    }
                    Err(error)
                }
            }
        })
    }
}

/// A response body that keeps the request's [`TimeoutGuard`] armed until the
/// body ends, fails, or delivers its trailers.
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
        match &frame {
            // tonic stops reading a unary response at the trailers, without
            // polling the body to its end, so trailers also complete it.
            Poll::Ready(None | Some(Err(_))) => this.guard.disarm(),
            Poll::Ready(Some(Ok(frame))) if frame.is_trailers() => this.guard.disarm(),
            _ => {}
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
    /// The shared channel that the request was sent on.
    used: Arc<Channel>,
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
            self.shared.reconnect(&self.used);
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

    fn test_channel() -> ReconnectChannel {
        ReconnectChannel::new(Endpoint::from_static("http://127.0.0.1:1"))
    }

    fn guard(channel: &ReconnectChannel, deadline: Option<Instant>) -> TimeoutGuard {
        TimeoutGuard {
            shared: channel.shared.clone(),
            used: channel.shared.current().0,
            deadline,
            done: false,
        }
    }

    fn is_current(channel: &ReconnectChannel, used: &Arc<Channel>) -> bool {
        Arc::ptr_eq(&channel.shared.current().0, used)
    }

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
        let mut channel = test_channel();
        let first = channel.shared.current().0;
        let request = http::Request::builder()
            .header("grpc-timeout", "99999999H")
            .body(Body::empty())
            .unwrap();
        futures::future::poll_fn(|cx| channel.poll_ready(cx))
            .await
            .unwrap();
        drop(channel.call(request));
        assert!(is_current(&channel, &first));
    }

    #[tokio::test]
    async fn reconnects_once_per_channel() {
        let channel = test_channel();
        let first = channel.shared.current().0;

        // Several requests on the first channel time out together: one rebuild.
        channel.shared.reconnect(&first);
        let second = channel.shared.current().0;
        assert!(!Arc::ptr_eq(&first, &second));
        channel.shared.reconnect(&first);
        assert!(is_current(&channel, &second));

        channel.shared.reconnect(&second);
        assert!(!is_current(&channel, &second));
    }

    #[tokio::test]
    async fn body_finished_by_trailers_does_not_reconnect() {
        use http_body_util::BodyExt;

        let channel = test_channel();
        let first = channel.shared.current().0;
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames = futures::stream::iter([
            Ok::<_, std::convert::Infallible>(http_body::Frame::data(bytes::Bytes::from_static(
                b"msg",
            ))),
            Ok(http_body::Frame::trailers(trailers)),
        ]);
        let mut body = GuardedBody {
            body: Body::new(http_body_util::StreamBody::new(frames)),
            guard: guard(&channel, Some(Instant::now())),
        };

        // Like tonic for a unary call: read the message and the trailers, then
        // drop the body without polling it to the end.
        assert!(body.frame().await.unwrap().unwrap().is_data());
        assert!(body.frame().await.unwrap().unwrap().is_trailers());
        drop(body);

        assert!(is_current(&channel, &first));
    }

    #[tokio::test]
    async fn dropped_request_reconnects_only_after_deadline() {
        let channel = test_channel();
        let first = channel.shared.current().0;

        // Cancelled before the deadline (or with no deadline): keep the channel.
        drop(guard(
            &channel,
            Some(Instant::now() + Duration::from_secs(60)),
        ));
        drop(guard(&channel, None));
        assert!(is_current(&channel, &first));

        // Dropped after the deadline: the caller timed out, replace it.
        drop(guard(&channel, Some(Instant::now())));
        assert!(!is_current(&channel, &first));
    }
}

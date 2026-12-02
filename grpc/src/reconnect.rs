//! A tonic [`Channel`] that opens a new HTTP/2 connection after a request
//! times out.
//!
//! A tonic `Channel` keeps one long-lived HTTP/2 connection and only replaces it
//! when the connection fails. If the connection stays open but stops delivering
//! responses, every later request (and every retry) is sent over it and times
//! out, until the operating system closes the socket many minutes later.
//!
//! [`ReconnectChannel`] replaces the channel when a request on it times out:
//! either tonic's `grpc-timeout` layer fires, or the caller's own timer fires
//! and the caller uses its [`ReconnectToken`]. Requests that are in flight on
//! the old channel continue on it; only new requests use the new one. If many
//! requests on the same channel time out together, the channel is replaced only
//! once.
//!
//! Optional HTTP/2 keepalive (configured on the endpoint) can detect a
//! connection that does not answer PINGs, but not one that answers PINGs and
//! stalls responses, for example when the peer's flow-control window is used up.

use std::error::Error as StdError;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use tonic::body::Body;
use tonic::codegen::Service;
use tonic::transport::{Channel, Endpoint};
use tracing::warn;

use crate::boxed::{ReconnectHook, ReconnectToken};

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

    /// A hook for callers that enforce their own request timeout.
    ///
    /// The caller takes a [`ReconnectToken`] before it waits for the transport
    /// to be ready, and uses it if its timer fires. Readiness, the response
    /// headers and the response body are all covered by the caller's timer,
    /// but not all are visible to the channel.
    pub(crate) fn reconnect_hook(&self) -> ReconnectHook {
        let shared = self.shared.clone();
        ReconnectHook::new(move || {
            let used = shared.lock().clone();
            let shared = shared.clone();
            ReconnectToken::new(move || shared.reconnect(&used))
        })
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
        let replaced = {
            let mut current = self.lock();
            let replaced = Arc::ptr_eq(&current, used);
            if replaced {
                *current = channel;
            }
            // Otherwise a concurrent request replaced it first; drop ours.
            replaced
        };
        if replaced {
            warn!(
                "grpc: request to {} timed out, opening a new connection",
                self.endpoint.uri()
            );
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
        let (_, channel) = self.current.get_or_insert_with(|| self.shared.current());
        channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let (used, mut channel) = self
            .current
            .take()
            .expect("poll_ready must be called before call");
        let shared = self.shared.clone();
        let response = channel.call(request);

        Box::pin(async move {
            let result = response.await;
            // tonic's `grpc-timeout` layer fired before the caller's timer.
            if result.as_ref().is_err_and(is_timeout) {
                shared.reconnect(&used);
            }
            result
        })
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

#[cfg(test)]
pub(crate) fn transport_metadata(
    channel: &ReconnectChannel,
    url: String,
) -> crate::boxed::TransportMetadata {
    crate::boxed::TransportMetadata::with_url_and_context(url, Default::default())
        .with_reconnect(channel.reconnect_hook())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_channel() -> ReconnectChannel {
        ReconnectChannel::new(Endpoint::from_static("http://127.0.0.1:1"))
    }

    fn is_current(channel: &ReconnectChannel, used: &Arc<Channel>) -> bool {
        Arc::ptr_eq(&channel.shared.current().0, used)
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
    async fn token_replaces_only_the_channel_it_was_taken_on() {
        let channel = test_channel();
        let hook = channel.reconnect_hook();
        let first = channel.shared.current().0;

        let stale = hook.token();
        let token = hook.token();
        token.reconnect();
        let second = channel.shared.current().0;
        assert!(!Arc::ptr_eq(&first, &second));

        // A token taken on the first channel can't replace the second one.
        stale.reconnect();
        assert!(is_current(&channel, &second));
    }
}

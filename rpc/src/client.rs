//! Clients for the celestia Json-RPC.
//!
//! This module aims to provide a convenient way to create a Json-RPC clients. If
//! you need more configuration options and / or some custom client you can create
//! one using [`jsonrpsee`] crate directly.

#[cfg(not(target_arch = "wasm32"))]
pub use self::native::Client;

#[cfg(all(target_arch = "wasm32", feature = "wasm-bindgen"))]
pub use self::wasm::Client;

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::fmt;
    use std::result::Result;
    use std::sync::Arc;
    use std::time::Duration;

    use http::{HeaderValue, header};
    use jsonrpsee::core::ClientError;
    use jsonrpsee::core::client::{BatchResponse, ClientT, Subscription, SubscriptionClientT};
    use jsonrpsee::core::http_helpers::HttpError;
    use jsonrpsee::core::params::BatchRequestBuilder;
    use jsonrpsee::core::traits::ToRpcParams;
    use jsonrpsee::http_client::transport::Error as HttpTransportError;
    use jsonrpsee::http_client::{
        HeaderMap, HttpBackend, HttpClient, HttpClientBuilder, HttpRequest, RpcLogger, RpcService,
    };
    use jsonrpsee::ws_client::{PingConfig, WsClient, WsClientBuilder};
    use lumina_utils::failover::record_failed_request;
    use serde::de::DeserializeOwned;
    use tokio::sync::RwLock;
    use tower::util::MapRequest;
    use tower::{Layer, ServiceBuilder};
    use tower_http::decompression::{Decompression, DecompressionLayer};
    use tracing::{debug, warn};

    use crate::Error;

    const MAX_RESPONSE_SIZE: usize = 256 * 1024 * 1024;
    /// Lets servers see which client version a tenant runs.
    const USER_AGENT: &str = concat!("celestia-rpc/", env!("CARGO_PKG_VERSION"));
    const HTTP_TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
    const HTTP_TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
    const HTTP_TCP_KEEPALIVE_RETRIES: u32 = 3;

    // jsonrpsee applies its timeout outside the HTTP middleware. Scope the ID to
    // the call so the timeout log and the outgoing header share the same value.
    tokio::task_local! {
        static CLIENT_REQUEST_ID: u64;
    }

    type RequestIdService = MapRequest<Decompression<HttpBackend>, fn(HttpRequest) -> HttpRequest>;
    type RpcHttpClient = HttpClient<RpcLogger<RpcService<RequestIdService>>>;

    /// Json RPC client.
    pub enum Client {
        /// A client using 'http\[s\]' protocol.
        Http(HttpReconnectClient<RpcHttpClient>),
        /// A client using 'ws\[s\]' protocol.
        Ws(WsReconnectClient<WsClient>),
    }

    impl Client {
        /// Create a new Json RPC client.
        ///
        /// Only 'http\[s\]' and 'ws\[s\]' protocols are supported and they should
        /// be specified in the provided `url`. For more flexibility
        /// consider creating the client using [`jsonrpsee`] directly.
        ///
        /// Please note that currently the celestia-node supports only 'http' and 'ws'.
        /// For a secure connection you have to hide it behind a proxy.
        pub async fn new(
            url: &str,
            auth_token: Option<&str>,
            connect_timeout: Option<Duration>,
            request_timeout: Option<Duration>,
        ) -> Result<Self, Error> {
            let protocol = url.split_once(':').map(|(proto, _)| proto);
            let client = match protocol {
                Some("http") | Some("https") => {
                    let url = url.to_owned();
                    let auth_token = auth_token.map(str::to_owned);
                    Client::Http(HttpReconnectClient::new_with_factory(Box::new(
                        move || {
                            let builder = http_client_builder(
                                auth_token.as_deref(),
                                connect_timeout,
                                request_timeout,
                            )?;
                            Ok(builder.build(&url)?)
                        },
                    ))?)
                }
                Some("ws") | Some("wss") => Client::Ws(
                    WsReconnectClient::new(url, auth_token, connect_timeout, request_timeout)
                        .await?,
                ),
                _ => return Err(Error::ProtocolNotSupported(url.into())),
            };

            Ok(client)
        }
    }

    pub struct WsReconnectClient<C> {
        state: RwLock<WsState<C>>,
        build: BuildFn<C>,
    }

    struct WsState<C> {
        inner: Arc<C>,
        poisoned: bool,
        epoch: u64,
    }

    type BuildFn<C> =
        Arc<dyn Fn() -> futures_util::future::BoxFuture<'static, Result<C, Error>> + Send + Sync>;

    impl WsReconnectClient<WsClient> {
        async fn new(
            url: &str,
            auth_token: Option<&str>,
            connect_timeout: Option<Duration>,
            request_timeout: Option<Duration>,
        ) -> Result<Self, Error> {
            let url = url.to_owned();
            let auth_token = auth_token.map(str::to_owned);
            let build: BuildFn<WsClient> = Arc::new(move || {
                let url = url.clone();
                let auth_token = auth_token.clone();
                Box::pin(async move {
                    build_ws_client(
                        &url,
                        auth_token.as_deref(),
                        connect_timeout,
                        request_timeout,
                    )
                    .await
                })
            });
            WsReconnectClient::new_with_factory(build).await
        }
    }

    impl<C> WsReconnectClient<C>
    where
        C: ClientT + SubscriptionClientT + Send + Sync + 'static,
    {
        async fn new_with_factory(build: BuildFn<C>) -> Result<Self, Error> {
            let inner = Arc::new((build)().await?);
            Ok(Self {
                state: RwLock::new(WsState {
                    inner,
                    poisoned: false,
                    epoch: 0,
                }),
                build,
            })
        }

        async fn get_inner(&self) -> Result<Arc<C>, ClientError> {
            let (epoch, poisoned, inner) = {
                let state = self.state.read().await;
                (state.epoch, state.poisoned, state.inner.clone())
            };
            if !poisoned {
                return Ok(inner);
            }

            let mut state = self.state.write().await;
            if state.poisoned && state.epoch == epoch {
                let new_inner = Arc::new(
                    (self.build)()
                        .await
                        .map_err(|err| ClientError::Custom(err.to_string()))?,
                );
                state.inner = new_inner;
                state.poisoned = false;
            }
            Ok(state.inner.clone())
        }

        async fn mark_poisoned(&self) {
            let mut state = self.state.write().await;
            if !state.poisoned {
                state.poisoned = true;
                state.epoch += 1;
            }
        }

        async fn notification<Params>(
            &self,
            method: &str,
            params: Params,
        ) -> Result<(), ClientError>
        where
            Params: ToRpcParams + Send,
        {
            let inner = self.get_inner().await?;
            let err = match inner.notification(method, params).await {
                Err(err @ ClientError::RestartNeeded(_)) => err,
                res => return res,
            };
            self.mark_poisoned().await;
            Err(err)
        }

        async fn request<R, Params>(&self, method: &str, params: Params) -> Result<R, ClientError>
        where
            R: DeserializeOwned,
            Params: ToRpcParams + Send,
        {
            let inner = self.get_inner().await?;
            let err = match inner.request(method, params).await {
                Err(err @ ClientError::RestartNeeded(_)) => err,
                res => return res,
            };
            self.mark_poisoned().await;
            Err(err)
        }

        async fn subscribe<'a, N, Params>(
            &self,
            subscribe_method: &'a str,
            params: Params,
            unsubscribe_method: &'a str,
        ) -> Result<Subscription<N>, ClientError>
        where
            Params: ToRpcParams + Send,
            N: DeserializeOwned,
        {
            let inner = self.get_inner().await?;
            let err = match inner
                .subscribe(subscribe_method, params, unsubscribe_method)
                .await
            {
                Err(err @ ClientError::RestartNeeded(_)) => err,
                res => return res,
            };
            self.mark_poisoned().await;
            Err(err)
        }

        async fn subscribe_to_method<N>(&self, method: &str) -> Result<Subscription<N>, ClientError>
        where
            N: DeserializeOwned,
        {
            let inner = self.get_inner().await?;
            let err = match inner.subscribe_to_method(method).await {
                Err(err @ ClientError::RestartNeeded(_)) => err,
                res => return res,
            };
            self.mark_poisoned().await;
            Err(err)
        }
    }

    /// HTTP client that opens a new connection after a request times out.
    ///
    /// The `https` transport of [`HttpClient`] negotiates HTTP/2, and its
    /// connection pool keeps one multiplexed connection per host. If that
    /// connection stops delivering responses (for example, a middlebox drops
    /// the flow without a reset), every later request goes over the same
    /// connection and times out too, until the OS gives up on the TCP
    /// connection many minutes later. jsonrpsee 0.26 does not expose HTTP/2
    /// PING keepalive or pool settings, so it cannot detect this itself.
    ///
    /// Each [`HttpClient`] has its own pool. So after a request fails with a
    /// timeout or a connection-level transport error, this wrapper replaces
    /// the inner client, and the next request dials a new connection.
    /// Requests that are already in flight keep their reference to the old
    /// client and finish normally. Many failures from the same client replace
    /// it only once.
    pub struct HttpReconnectClient<C> {
        inner: std::sync::Mutex<Arc<C>>,
        build: HttpBuildFn<C>,
    }

    type HttpBuildFn<C> = Box<dyn Fn() -> Result<C, Error> + Send + Sync>;

    impl<C> HttpReconnectClient<C>
    where
        C: ClientT + Send + Sync,
    {
        fn new_with_factory(build: HttpBuildFn<C>) -> Result<Self, Error> {
            let inner = Arc::new((build)()?);
            Ok(Self {
                inner: std::sync::Mutex::new(inner),
                build,
            })
        }

        fn lock_inner(&self) -> std::sync::MutexGuard<'_, Arc<C>> {
            // The lock is never held across a panic point that leaves the
            // state inconsistent, so a poisoned lock is safe to reuse.
            self.inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        fn current(&self) -> Arc<C> {
            self.lock_inner().clone()
        }

        async fn call<T>(
            &self,
            used: &Arc<C>,
            method: &str,
            call: impl Future<Output = Result<T, ClientError>>,
        ) -> Result<T, ClientError> {
            let client_request_id = rand::random::<u64>();
            debug!(method, %client_request_id, "sending HTTP RPC");
            let res = CLIENT_REQUEST_ID.scope(client_request_id, call).await;
            if let Err(err) = &res {
                if matches!(err, ClientError::RequestTimeout | ClientError::Transport(_))
                    && !record_failed_request(method, client_request_id)
                {
                    warn!(method, %client_request_id, error = %err, "HTTP RPC failed");
                }
                if should_reconnect_http(err) {
                    self.reconnect(used, err);
                }
            }
            res
        }

        fn reconnect(&self, used: &Arc<C>, err: &ClientError) {
            // `used` stays alive for this whole call, so a new client cannot
            // share its address and the pointer comparisons are reliable.
            if !Arc::ptr_eq(&self.current(), used) {
                // Another call already replaced this client.
                return;
            }
            // Build without holding the lock, so other requests are not
            // blocked while the TLS config is created.
            let client = match (self.build)() {
                Ok(client) => Arc::new(client),
                Err(build_err) => {
                    warn!("failed to rebuild http client after error ({err}): {build_err}");
                    return;
                }
            };
            let mut inner = self.lock_inner();
            if Arc::ptr_eq(&inner, used) {
                *inner = client;
                debug!("rebuilt http client after error: {err}");
            }
            // Otherwise a concurrent call replaced it first; drop ours.
        }

        async fn notification<Params>(
            &self,
            method: &str,
            params: Params,
        ) -> Result<(), ClientError>
        where
            Params: ToRpcParams + Send,
        {
            let inner = self.current();
            self.call(&inner, method, inner.notification(method, params))
                .await
        }

        async fn request<R, Params>(&self, method: &str, params: Params) -> Result<R, ClientError>
        where
            R: DeserializeOwned,
            Params: ToRpcParams + Send,
        {
            let inner = self.current();
            self.call(&inner, method, inner.request(method, params))
                .await
        }
    }

    /// Returns true if `err` means the HTTP connection may be unusable.
    ///
    /// A timeout or a network/protocol error does. A response with an error
    /// status, a request or response that is too large, or a response body
    /// that is not JSON does not: the connection works, so a new one would
    /// not help.
    ///
    /// jsonrpsee 0.26 wraps notification errors in a second
    /// `ClientError::Transport`, so a nested `ClientError` is checked too.
    fn should_reconnect_http(err: &ClientError) -> bool {
        match err {
            ClientError::RequestTimeout => true,
            ClientError::Transport(err) => match err.downcast_ref::<ClientError>() {
                Some(nested) => should_reconnect_http(nested),
                None => !matches!(
                    err.downcast_ref::<HttpTransportError>(),
                    Some(
                        HttpTransportError::Rejected { .. }
                            | HttpTransportError::RequestTooLarge
                            | HttpTransportError::Http(HttpError::TooLarge | HttpError::Malformed)
                    )
                ),
            },
            _ => false,
        }
    }

    fn build_headers(auth_token: Option<&str>) -> Result<HeaderMap, Error> {
        let mut headers = HeaderMap::new();
        headers.insert(header::USER_AGENT, HeaderValue::from_static(USER_AGENT));

        if let Some(token) = auth_token {
            let val = HeaderValue::from_str(&format!("Bearer {token}"))?;
            headers.insert(header::AUTHORIZATION, val);
        }

        Ok(headers)
    }

    fn http_client_builder(
        auth_token: Option<&str>,
        connect_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> Result<HttpClientBuilder<impl Layer<HttpBackend, Service = RequestIdService>>, Error> {
        let headers = build_headers(auth_token)?;
        // TCP keepalive covers idle pooled connections. A NAT or load balancer
        // can drop an idle flow without a reset (for example, AWS NLB after
        // 350 s). Without keepalive, the next request reuses that connection
        // and waits for the full request timeout. With these settings the OS
        // closes it after about 60 s idle, and the next request dials a new
        // connection at once.
        //
        // Keepalive does not cover a connection that stalls while a request
        // waits for its response: the OS then uses retransmission timeouts,
        // which take many minutes. `HttpReconnectClient` covers that case.
        // jsonrpsee 0.26 has no option for HTTP/2 PING keepalive.
        let mut builder = HttpClientBuilder::default()
            .max_response_size(MAX_RESPONSE_SIZE as u32)
            .set_headers(headers)
            .set_keep_alive(Some(HTTP_TCP_KEEPALIVE_IDLE))
            .set_keep_alive_interval(Some(HTTP_TCP_KEEPALIVE_INTERVAL))
            .set_keep_alive_retries(Some(HTTP_TCP_KEEPALIVE_RETRIES));
        if let Some(timeout) = request_timeout {
            builder = builder.request_timeout(timeout);
        }
        if let Some(timeout) = connect_timeout {
            builder = builder.connect_timeout(timeout);
        }
        // Blob responses are multi-MB base64 JSON. Ask for gzip and decode it,
        // so a server that compresses sends fewer bytes over slow paths.
        // `max_response_size` still applies to the decoded body.
        let middleware = ServiceBuilder::new()
            .map_request(set_request_id as fn(_) -> _)
            .layer(DecompressionLayer::new().gzip(true));
        Ok(builder.set_http_middleware(middleware))
    }

    fn set_request_id(mut request: HttpRequest) -> HttpRequest {
        request
            .headers_mut()
            .insert("x-client-request-id", CLIENT_REQUEST_ID.get().into());
        request
    }

    async fn build_ws_client(
        url: &str,
        auth_token: Option<&str>,
        connect_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> Result<WsClient, Error> {
        let headers = build_headers(auth_token)?;
        let mut builder = WsClientBuilder::default()
            .max_response_size(MAX_RESPONSE_SIZE as u32)
            .set_headers(headers)
            .enable_ws_ping(PingConfig::default());
        if let Some(timeout) = request_timeout {
            builder = builder.request_timeout(timeout);
        }
        if let Some(timeout) = connect_timeout {
            builder = builder.connection_timeout(timeout);
        }
        Ok(builder.build(url).await?)
    }

    impl ClientT for Client {
        async fn notification<Params>(
            &self,
            method: &str,
            params: Params,
        ) -> Result<(), ClientError>
        where
            Params: ToRpcParams + Send,
        {
            match self {
                Client::Http(client) => client.notification(method, params).await,
                Client::Ws(client) => client.notification(method, params).await,
            }
        }

        async fn request<R, Params>(&self, method: &str, params: Params) -> Result<R, ClientError>
        where
            R: DeserializeOwned,
            Params: ToRpcParams + Send,
        {
            match self {
                Client::Http(client) => client.request(method, params).await,
                Client::Ws(client) => client.request(method, params).await,
            }
        }

        async fn batch_request<'a, R>(
            &self,
            batch: BatchRequestBuilder<'a>,
        ) -> Result<BatchResponse<'a, R>, ClientError>
        where
            R: DeserializeOwned + fmt::Debug + 'a,
        {
            match self {
                Client::Http(client) => {
                    // Inlined like the `Ws` arm below: an `async fn` helper
                    // returning `BatchResponse<'a, _>` hits rust-lang/rust#100013.
                    let inner = client.current();
                    client
                        .call(&inner, "batch", inner.batch_request(batch))
                        .await
                }
                Client::Ws(client) => {
                    let inner = client.get_inner().await?;
                    let err = match inner.batch_request(batch).await {
                        Err(err @ ClientError::RestartNeeded(_)) => err,
                        res => return res,
                    };
                    client.mark_poisoned().await;
                    Err(err)
                }
            }
        }
    }

    impl SubscriptionClientT for Client {
        async fn subscribe<'a, N, Params>(
            &self,
            subscribe_method: &'a str,
            params: Params,
            unsubscribe_method: &'a str,
        ) -> Result<Subscription<N>, ClientError>
        where
            Params: ToRpcParams + Send,
            N: DeserializeOwned,
        {
            match self {
                Client::Http(_) => Err(ClientError::HttpNotImplemented),
                Client::Ws(client) => {
                    client
                        .subscribe(subscribe_method, params, unsubscribe_method)
                        .await
                }
            }
        }

        async fn subscribe_to_method<N>(&self, method: &str) -> Result<Subscription<N>, ClientError>
        where
            N: DeserializeOwned,
        {
            match self {
                Client::Http(_) => Err(ClientError::HttpNotImplemented),
                Client::Ws(client) => client.subscribe_to_method(method).await,
            }
        }
    }

    impl fmt::Debug for Client {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Client { .. }")
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use jsonrpsee::core::ClientError;
        use jsonrpsee::core::client::ClientT;
        use jsonrpsee::core::params::BatchRequestBuilder;
        use serde::de::DeserializeOwned;
        use serde_json::Value as JsonValue;
        use tokio::join;
        use tokio::sync::Barrier;

        use jsonrpsee::core::http_helpers::HttpError;
        use jsonrpsee::http_client::HttpClient;
        use jsonrpsee::http_client::transport::Error as HttpTransportError;
        use tokio::sync::Notify;

        use super::{
            BuildFn, Client, HttpBuildFn, HttpReconnectClient, WsReconnectClient,
            http_client_builder, stall_server,
        };

        struct FakeWsClient {
            remaining_failures: AtomicUsize,
            response: JsonValue,
            barrier: Option<Arc<tokio::sync::Barrier>>,
        }

        impl FakeWsClient {
            fn new(remaining_failures: usize, response: JsonValue) -> Self {
                Self {
                    remaining_failures: AtomicUsize::new(remaining_failures),
                    response,
                    barrier: None,
                }
            }

            fn new_with_barrier(
                remaining_failures: usize,
                response: JsonValue,
                barrier: Arc<tokio::sync::Barrier>,
            ) -> Self {
                Self {
                    remaining_failures: AtomicUsize::new(remaining_failures),
                    response,
                    barrier: Some(barrier),
                }
            }
        }

        impl jsonrpsee::core::client::ClientT for FakeWsClient {
            async fn notification<Params>(
                &self,
                _method: &str,
                _params: Params,
            ) -> Result<(), ClientError>
            where
                Params: jsonrpsee::core::traits::ToRpcParams + Send,
            {
                Ok(())
            }

            fn request<R, Params>(
                &self,
                _method: &str,
                _params: Params,
            ) -> impl std::future::Future<Output = Result<R, ClientError>> + Send
            where
                R: DeserializeOwned,
                Params: jsonrpsee::core::traits::ToRpcParams + Send,
            {
                let barrier = self.barrier.clone();
                let response = self.response.clone();
                async move {
                    if let Some(barrier) = barrier {
                        barrier.wait().await;
                    }
                    let should_fail = self
                        .remaining_failures
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                            value.checked_sub(1)
                        })
                        .is_ok();
                    if should_fail {
                        return Err(ClientError::RestartNeeded(Arc::new(ClientError::Custom(
                            "restart".into(),
                        ))));
                    }
                    serde_json::from_value(response).map_err(ClientError::ParseError)
                }
            }

            async fn batch_request<'a, R>(
                &self,
                _batch: BatchRequestBuilder<'a>,
            ) -> Result<jsonrpsee::core::client::BatchResponse<'a, R>, ClientError>
            where
                R: DeserializeOwned + std::fmt::Debug + 'a,
            {
                Err(ClientError::Custom(
                    "batch_request not implemented in FakeWsClient".into(),
                ))
            }
        }

        impl jsonrpsee::core::client::SubscriptionClientT for FakeWsClient {
            async fn subscribe<'a, N, Params>(
                &self,
                _subscribe_method: &'a str,
                _params: Params,
                _unsubscribe_method: &'a str,
            ) -> Result<jsonrpsee::core::client::Subscription<N>, ClientError>
            where
                Params: jsonrpsee::core::traits::ToRpcParams + Send,
                N: DeserializeOwned,
            {
                Err(ClientError::Custom(
                    "subscribe not implemented in FakeWsClient".into(),
                ))
            }

            async fn subscribe_to_method<N>(
                &self,
                _method: &str,
            ) -> Result<jsonrpsee::core::client::Subscription<N>, ClientError>
            where
                N: DeserializeOwned,
            {
                Err(ClientError::Custom(
                    "subscribe_to_method not implemented in FakeWsClient".into(),
                ))
            }
        }

        #[tokio::test]
        async fn request_marks_poisoned_on_restart_needed() {
            let build_count = Arc::new(AtomicUsize::new(0));
            let response = serde_json::json!(7u64);
            let build: BuildFn<FakeWsClient> = {
                let build_count = build_count.clone();
                Arc::new(move || {
                    let build_count = build_count.clone();
                    let response = response.clone();
                    Box::pin(async move {
                        let id = build_count.fetch_add(1, Ordering::SeqCst);
                        let failures = if id == 0 { 1 } else { 0 };
                        Ok(FakeWsClient::new(failures, response))
                    })
                })
            };

            let client = WsReconnectClient::new_with_factory(build).await.unwrap();
            let err = client
                .request::<u64, _>("test", Vec::<u8>::new())
                .await
                .unwrap_err();
            assert!(matches!(err, ClientError::RestartNeeded(_)));
            assert_eq!(build_count.load(Ordering::SeqCst), 1);

            let value: u64 = client.request("test", Vec::<u8>::new()).await.unwrap();
            assert_eq!(value, 7);
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn concurrent_requests_share_single_reconnect() {
            let build_count = Arc::new(AtomicUsize::new(0));
            let response = serde_json::json!(5u64);
            let build: BuildFn<FakeWsClient> = {
                let build_count = build_count.clone();
                Arc::new(move || {
                    let build_count = build_count.clone();
                    let response = response.clone();
                    Box::pin(async move {
                        let id = build_count.fetch_add(1, Ordering::SeqCst);
                        let failures = if id == 0 { 1 } else { 0 };
                        Ok(FakeWsClient::new(failures, response))
                    })
                })
            };

            let client = WsReconnectClient::new_with_factory(build).await.unwrap();
            let err = client
                .request::<u64, _>("test", Vec::<u8>::new())
                .await
                .unwrap_err();
            assert!(matches!(err, ClientError::RestartNeeded(_)));
            assert_eq!(build_count.load(Ordering::SeqCst), 1);

            let (a, b) = join!(
                client.request::<u64, _>("test", Vec::<u8>::new()),
                client.request::<u64, _>("test", Vec::<u8>::new())
            );
            assert_eq!(a.unwrap(), 5);
            assert_eq!(b.unwrap(), 5);
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn concurrent_restart_needed_dedupes_reconnect() {
            let build_count = Arc::new(AtomicUsize::new(0));
            let response = serde_json::json!(9u64);
            let barrier = Arc::new(Barrier::new(2));
            let build: BuildFn<FakeWsClient> = {
                let build_count = build_count.clone();
                let barrier = barrier.clone();
                Arc::new(move || {
                    let build_count = build_count.clone();
                    let response = response.clone();
                    let barrier = barrier.clone();
                    Box::pin(async move {
                        let id = build_count.fetch_add(1, Ordering::SeqCst);
                        let failures = if id == 0 { 2 } else { 0 };
                        if id == 0 {
                            Ok(FakeWsClient::new_with_barrier(failures, response, barrier))
                        } else {
                            Ok(FakeWsClient::new(failures, response))
                        }
                    })
                })
            };

            let client = WsReconnectClient::new_with_factory(build).await.unwrap();
            let (a, b) = join!(
                client.request::<u64, _>("test", Vec::<u8>::new()),
                client.request::<u64, _>("test", Vec::<u8>::new())
            );
            assert!(matches!(a.unwrap_err(), ClientError::RestartNeeded(_)));
            assert!(matches!(b.unwrap_err(), ClientError::RestartNeeded(_)));
            assert_eq!(build_count.load(Ordering::SeqCst), 1);

            let value: u64 = client.request("test", Vec::<u8>::new()).await.unwrap();
            assert_eq!(value, 9);
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn http_connect_timeout_fires_before_request_timeout() {
            // 192.0.2.1 is TEST-NET-1 (RFC 5737): not routable, so the TCP
            // handshake never completes.
            let client = Client::new(
                "http://192.0.2.1:9",
                None,
                Some(Duration::from_millis(100)),
                Some(Duration::from_secs(60)),
            )
            .await
            .unwrap();

            let res = tokio::time::timeout(
                Duration::from_secs(10),
                client.request::<u64, _>("test", Vec::<u8>::new()),
            )
            .await
            .expect("connect should fail well before the request timeout");

            match res {
                Ok(_) => panic!("expected a connect error"),
                Err(ClientError::RequestTimeout) => panic!("failed via request timeout"),
                Err(_) => {}
            }
        }

        /// Fake HTTP client. The method name selects the behavior:
        /// `"timeout"` fails with a request timeout, `"rejected"` fails with
        /// an HTTP 503, `"too_large"` and `"malformed"` fail as if the
        /// response body was too large or not JSON, `"slow"` waits for
        /// `release` and then succeeds, and
        /// any other method succeeds at once. Each result is the id of the
        /// client that served the call.
        struct FakeHttpClient {
            id: u64,
            barrier: Option<Arc<Barrier>>,
            release: Arc<Notify>,
        }

        impl ClientT for FakeHttpClient {
            async fn notification<Params>(
                &self,
                _method: &str,
                _params: Params,
            ) -> Result<(), ClientError>
            where
                Params: jsonrpsee::core::traits::ToRpcParams + Send,
            {
                Ok(())
            }

            fn request<R, Params>(
                &self,
                method: &str,
                _params: Params,
            ) -> impl std::future::Future<Output = Result<R, ClientError>> + Send
            where
                R: DeserializeOwned,
                Params: jsonrpsee::core::traits::ToRpcParams + Send,
            {
                let method = method.to_owned();
                async move {
                    match method.as_str() {
                        "timeout" => {
                            if let Some(barrier) = &self.barrier {
                                barrier.wait().await;
                            }
                            Err(ClientError::RequestTimeout)
                        }
                        "rejected" => Err(ClientError::Transport(Box::new(
                            HttpTransportError::Rejected { status_code: 503 },
                        ))),
                        "too_large" => Err(ClientError::Transport(Box::new(
                            HttpTransportError::Http(HttpError::TooLarge),
                        ))),
                        "malformed" => Err(ClientError::Transport(Box::new(
                            HttpTransportError::Http(HttpError::Malformed),
                        ))),
                        "slow" => {
                            self.release.notified().await;
                            serde_json::from_value(serde_json::json!(self.id))
                                .map_err(ClientError::ParseError)
                        }
                        _ => serde_json::from_value(serde_json::json!(self.id))
                            .map_err(ClientError::ParseError),
                    }
                }
            }

            async fn batch_request<'a, R>(
                &self,
                _batch: BatchRequestBuilder<'a>,
            ) -> Result<jsonrpsee::core::client::BatchResponse<'a, R>, ClientError>
            where
                R: DeserializeOwned + std::fmt::Debug + 'a,
            {
                Err(ClientError::Custom("not implemented".into()))
            }
        }

        fn fake_http_factory(
            barrier: Option<Arc<Barrier>>,
            release: Arc<Notify>,
        ) -> (HttpBuildFn<FakeHttpClient>, Arc<AtomicUsize>) {
            let build_count = Arc::new(AtomicUsize::new(0));
            let build: HttpBuildFn<FakeHttpClient> = {
                let build_count = build_count.clone();
                Box::new(move || {
                    let id = build_count.fetch_add(1, Ordering::SeqCst) as u64;
                    Ok(FakeHttpClient {
                        id,
                        barrier: barrier.clone(),
                        release: release.clone(),
                    })
                })
            };
            (build, build_count)
        }

        #[tokio::test]
        async fn http_timeout_rebuilds_client() {
            let (build, build_count) = fake_http_factory(None, Arc::new(Notify::new()));
            let client = HttpReconnectClient::new_with_factory(build).unwrap();
            assert_eq!(
                client
                    .request::<u64, _>("ok", Vec::<u8>::new())
                    .await
                    .unwrap(),
                0
            );

            let err = client
                .request::<u64, _>("timeout", Vec::<u8>::new())
                .await
                .unwrap_err();
            assert!(matches!(err, ClientError::RequestTimeout));
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
            assert_eq!(
                client
                    .request::<u64, _>("ok", Vec::<u8>::new())
                    .await
                    .unwrap(),
                1
            );
        }

        #[tokio::test]
        async fn http_errors_from_working_connection_keep_client() {
            let (build, build_count) = fake_http_factory(None, Arc::new(Notify::new()));
            let client = HttpReconnectClient::new_with_factory(build).unwrap();

            for method in ["rejected", "too_large", "malformed"] {
                let err = client
                    .request::<u64, _>(method, Vec::<u8>::new())
                    .await
                    .unwrap_err();
                assert!(matches!(err, ClientError::Transport(_)), "{method}");
                assert_eq!(build_count.load(Ordering::SeqCst), 1, "{method}");
            }
            assert_eq!(
                client
                    .request::<u64, _>("ok", Vec::<u8>::new())
                    .await
                    .unwrap(),
                0
            );
        }

        /// jsonrpsee 0.26 wraps notification errors twice:
        /// `Transport(Box<ClientError::Transport(Box<HttpTransportError>)>)`.
        #[tokio::test]
        async fn http_oversized_notification_keeps_client() {
            let build_count = Arc::new(AtomicUsize::new(0));
            let build: HttpBuildFn<HttpClient> = {
                let build_count = build_count.clone();
                Box::new(move || {
                    build_count.fetch_add(1, Ordering::SeqCst);
                    // Every request is too large, so it fails before any
                    // network I/O.
                    Ok(jsonrpsee::http_client::HttpClientBuilder::default()
                        .max_request_size(0)
                        .build("http://127.0.0.1:1")?)
                })
            };
            let client = HttpReconnectClient::new_with_factory(build).unwrap();

            let err = client
                .notification("test", Vec::<u8>::new())
                .await
                .unwrap_err();
            let ClientError::Transport(outer) = &err else {
                panic!("expected a transport error, got {err:?}");
            };
            let Some(ClientError::Transport(inner)) = outer.downcast_ref::<ClientError>() else {
                panic!("expected a nested transport error, got {err:?}");
            };
            assert!(matches!(
                inner.downcast_ref::<HttpTransportError>(),
                Some(HttpTransportError::RequestTooLarge)
            ));
            assert_eq!(build_count.load(Ordering::SeqCst), 1);
        }

        #[test]
        fn http_nested_timeout_rebuilds() {
            let nested = ClientError::Transport(Box::new(ClientError::RequestTimeout));
            assert!(super::should_reconnect_http(&nested));
        }

        #[tokio::test]
        async fn http_concurrent_timeouts_rebuild_once() {
            let barrier = Arc::new(Barrier::new(3));
            let (build, build_count) =
                fake_http_factory(Some(barrier.clone()), Arc::new(Notify::new()));
            let client = HttpReconnectClient::new_with_factory(build).unwrap();

            // Three requests on the first client all time out together.
            let (a, b, c) = join!(
                client.request::<u64, _>("timeout", Vec::<u8>::new()),
                client.request::<u64, _>("timeout", Vec::<u8>::new()),
                client.request::<u64, _>("timeout", Vec::<u8>::new()),
            );
            assert!(matches!(a, Err(ClientError::RequestTimeout)));
            assert!(matches!(b, Err(ClientError::RequestTimeout)));
            assert!(matches!(c, Err(ClientError::RequestTimeout)));
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
            assert_eq!(
                client
                    .request::<u64, _>("ok", Vec::<u8>::new())
                    .await
                    .unwrap(),
                1
            );
        }

        #[tokio::test]
        async fn http_rebuild_keeps_in_flight_requests() {
            let release = Arc::new(Notify::new());
            let (build, build_count) = fake_http_factory(None, release.clone());
            let client = HttpReconnectClient::new_with_factory(build).unwrap();

            // A slow request is in flight on client 0 when another request on
            // client 0 times out and causes a rebuild.
            let (slow, ()) = join!(client.request::<u64, _>("slow", Vec::<u8>::new()), async {
                let err = client
                    .request::<u64, _>("timeout", Vec::<u8>::new())
                    .await
                    .unwrap_err();
                assert!(matches!(err, ClientError::RequestTimeout));
                assert_eq!(build_count.load(Ordering::SeqCst), 2);
                assert_eq!(
                    client
                        .request::<u64, _>("ok", Vec::<u8>::new())
                        .await
                        .unwrap(),
                    1
                );
                release.notify_one();
            });
            // The slow request finished on the old client.
            assert_eq!(slow.unwrap(), 0);
            assert_eq!(build_count.load(Ordering::SeqCst), 2);
        }

        /// Servers log the User-Agent, so they can see which client version
        /// each tenant runs.
        #[tokio::test]
        async fn http_user_agent_names_crate_version() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                // Only the request head is needed.
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                }
                let head = String::from_utf8_lossy(&buf).to_ascii_lowercase();
                let body = r#"{"jsonrpc":"2.0","id":0,"result":1}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
                head.lines()
                    .find_map(|l| l.strip_prefix("user-agent: ").map(str::to_owned))
            });

            let client = Client::new(&url, None, None, Some(Duration::from_secs(5)))
                .await
                .unwrap();
            let _: u64 = client.request("test", Vec::<u8>::new()).await.unwrap();

            let expected = format!("celestia-rpc/{}", env!("CARGO_PKG_VERSION"));
            assert_eq!(server.await.unwrap().as_deref(), Some(expected.as_str()));
        }

        /// Blob responses are multi-MB base64 JSON. The client asks for gzip
        /// and decodes it, so a server that compresses sends fewer bytes.
        #[tokio::test]
        async fn http_accepts_and_decodes_gzip() {
            use std::io::Write;
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                // Only the request head is needed.
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                }
                let head = String::from_utf8_lossy(&buf).to_ascii_lowercase();
                let accept = head
                    .lines()
                    .find_map(|l| l.strip_prefix("accept-encoding: "))
                    .unwrap_or("")
                    .to_owned();
                let body = serde_json::json!({ "jsonrpc": "2.0", "id": 0, "result": accept });
                let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                gz.write_all(body.to_string().as_bytes()).unwrap();
                let gz = gz.finish().unwrap();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-encoding: gzip\r\ncontent-length: {}\r\n\r\n",
                    gz.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&gz).await.unwrap();
            });

            let client = Client::new(&url, None, None, Some(Duration::from_secs(5)))
                .await
                .unwrap();
            let accept: String = client.request("test", Vec::<u8>::new()).await.unwrap();
            assert!(accept.contains("gzip"), "Accept-Encoding was {accept:?}");
        }

        /// Reproduces a stalled HTTP/2 connection: the server accepts the
        /// first connection but never sends anything back on it. A request
        /// that times out must make the next request use a new connection,
        /// instead of every retry going over the same dead connection.
        #[tokio::test]
        async fn http_request_after_timeout_uses_new_connection() {
            let server = stall_server::StallFirstConnServer::start().await;
            let tls_config = server.client_tls_config();
            let url = server.url().to_owned();
            // Same as `Client::new`, but trusts the test server's certificate.
            let build: HttpBuildFn<_> = Box::new(move || {
                let builder = http_client_builder(None, None, Some(Duration::from_millis(500)))?
                    .with_custom_cert_store(tls_config.clone());
                Ok(builder.build(&url)?)
            });
            let client = Client::Http(HttpReconnectClient::new_with_factory(build).unwrap());

            // The first request goes over the stalled connection.
            let res = client.request::<u64, _>("test", Vec::<u8>::new()).await;
            assert!(matches!(res, Err(ClientError::RequestTimeout)));

            // Retries share one new connection but have distinct request IDs.
            let mut ids = std::collections::HashSet::new();
            for _ in 0..4 {
                let id: String = client.request("test", Vec::<u8>::new()).await.unwrap();
                assert!(!id.is_empty());
                assert!(ids.insert(id), "reused a client request ID");
            }
            assert_eq!(server.connections(), 2);
            // Both connections used HTTP/2, like the production failure.
            assert_eq!(server.h2_connections(), 2);
        }
    }

    /// A TLS server that speaks HTTP/2 and leaves its first connection silent.
    #[cfg(test)]
    mod stall_server {
        use std::convert::Infallible;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::service::service_fn;
        use hyper::{Request, Response};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;

        pub(super) struct StallFirstConnServer {
            url: String,
            cert: CertificateDer<'static>,
            connections: Arc<AtomicUsize>,
            h2_connections: Arc<AtomicUsize>,
        }

        fn ring() -> Arc<rustls::crypto::CryptoProvider> {
            Arc::new(rustls::crypto::ring::default_provider())
        }

        impl StallFirstConnServer {
            pub(super) async fn start() -> Self {
                let rcgen::CertifiedKey { cert, key_pair } =
                    rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
                let cert = cert.der().clone();
                let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_pair.serialize_der()));

                let mut server_config = rustls::ServerConfig::builder_with_provider(ring())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(vec![cert.clone()], key)
                    .unwrap();
                server_config.alpn_protocols = vec![b"h2".to_vec()];
                let acceptor = TlsAcceptor::from(Arc::new(server_config));

                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                let connections = Arc::new(AtomicUsize::new(0));
                let h2_connections = Arc::new(AtomicUsize::new(0));

                tokio::spawn({
                    let connections = connections.clone();
                    let h2_connections = h2_connections.clone();
                    async move {
                        loop {
                            let (tcp, _) = listener.accept().await.unwrap();
                            let id = connections.fetch_add(1, Ordering::SeqCst);
                            let acceptor = acceptor.clone();
                            let h2_connections = h2_connections.clone();
                            tokio::spawn(async move {
                                let Ok(tls) = acceptor.accept(tcp).await else {
                                    return;
                                };
                                if tls.get_ref().1.alpn_protocol() == Some(b"h2") {
                                    h2_connections.fetch_add(1, Ordering::SeqCst);
                                }
                                if id == 0 {
                                    // Keep the connection open but never read
                                    // or write on it again.
                                    let _tls = tls;
                                    std::future::pending::<()>().await;
                                    return;
                                }
                                let _ =
                                    hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                        .serve_connection(TokioIo::new(tls), service_fn(answer))
                                        .await;
                            });
                        }
                    }
                });

                Self {
                    url: format!("https://localhost:{port}"),
                    cert,
                    connections,
                    h2_connections,
                }
            }

            pub(super) fn url(&self) -> &str {
                &self.url
            }

            pub(super) fn client_tls_config(&self) -> rustls::ClientConfig {
                let mut roots = rustls::RootCertStore::empty();
                roots.add(self.cert.clone()).unwrap();
                rustls::ClientConfig::builder_with_provider(ring())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(roots)
                    .with_no_client_auth()
            }

            /// Number of TCP connections the server has accepted.
            pub(super) fn connections(&self) -> usize {
                self.connections.load(Ordering::SeqCst)
            }

            /// Number of connections that negotiated HTTP/2 via ALPN.
            pub(super) fn h2_connections(&self) -> usize {
                self.h2_connections.load(Ordering::SeqCst)
            }
        }

        /// Echo the client request ID from the HTTP header.
        async fn answer(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
            let (parts, body) = req.into_parts();
            let id = parts
                .headers
                .get("x-client-request-id")
                .and_then(|v| v.to_str().ok());
            let body = body.collect().await.unwrap().to_bytes();
            let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let resp = serde_json::json!({ "jsonrpc": "2.0", "id": req["id"], "result": id });
            Ok(Response::builder()
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(resp.to_string())))
                .unwrap())
        }
    }
}

#[cfg(all(target_arch = "wasm32", feature = "wasm-bindgen"))]
mod wasm {
    use std::fmt;
    use std::result::Result;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use gloo_net::http::{Request as JsRequest, Response as JsResponse};
    use gloo_timers::callback::Timeout;
    use jsonrpsee::core::client::{BatchResponse, ClientT, Subscription, SubscriptionClientT};
    use jsonrpsee::core::middleware::Batch;
    use jsonrpsee::core::params::BatchRequestBuilder;
    use jsonrpsee::core::traits::ToRpcParams;
    use jsonrpsee::core::{ClientError, JsonRawValue};
    use jsonrpsee::types::{
        Id, InvalidRequestId, Notification, Request, Response, ResponseSuccess,
    };
    use send_wrapper::SendWrapper;
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use tracing::warn;
    use web_sys::AbortController;

    use crate::Error;

    const ABORT_ERROR_NAME: &str = "AbortError";

    /// Json RPC client.
    pub struct Client {
        id: AtomicU64,
        url: String,
        auth_token: Option<String>,
        timeout_ms: Option<u32>,
    }

    impl Client {
        /// Create a new Json RPC client.
        ///
        /// Only the 'http\[s\]' protocols are supported because JavaScript
        /// doesn't allow setting headers with websocket. If you want to
        /// use the websocket client anyway, you can use the one from the
        /// `jsonrpsee` directly, but you need a node with `--rpc.skip-auth`.
        pub async fn new(
            url: &str,
            auth_token: Option<&str>,
            connect_timeout: Option<Duration>,
            request_timeout: Option<Duration>,
        ) -> Result<Self, Error> {
            let protocol = url.split_once(':').map(|(proto, _)| proto);
            match protocol {
                Some("http") | Some("https") => (),
                _ => return Err(Error::ProtocolNotSupported(url.into())),
            };
            let timeout_ms = request_timeout
                .map(|t| t.as_millis().try_into())
                .transpose()
                .map_err(|_| Error::TimeoutOutOfRange)?;
            if connect_timeout.is_some() {
                warn!("ignored connect_timeout: not supported in wasm");
            }

            Ok(Client {
                id: AtomicU64::new(0),
                url: url.into(),
                auth_token: auth_token.map(ToOwned::to_owned),
                timeout_ms,
            })
        }

        async fn send<T: Serialize>(&self, request: T) -> Result<JsResponse, ClientError> {
            let (fut, _timeout) = {
                let mut req = JsRequest::post(&self.url);
                let mut timeout_callback = None;

                if let Some(timeout) = self.timeout_ms {
                    let abort_controller =
                        AbortController::new().expect("AbortController should be available");
                    let abort_signal = abort_controller.signal();
                    let _ = timeout_callback.insert(Timeout::new(timeout, move || {
                        abort_controller.abort();
                    }));
                    req = req.abort_signal(Some(&abort_signal));
                }

                if let Some(token) = self.auth_token.as_ref() {
                    req = req.header("Authorization", &format!("Bearer {token}"));
                }

                (
                    req.json(&request).map_err(into_parse_error)?.send(),
                    SendWrapper::new(timeout_callback),
                )
            };

            SendWrapper::new(fut).await.map_err(|e| match e {
                gloo_net::Error::JsError(e) => {
                    if e.name == ABORT_ERROR_NAME {
                        ClientError::RequestTimeout
                    } else {
                        ClientError::Transport(e.into())
                    }
                }
                gloo_net::Error::SerdeError(e) => ClientError::ParseError(e),
                gloo_net::Error::GlooError(e) => ClientError::Transport(e.into()),
            })
        }

        async fn send_and_read_body<T: Serialize>(
            &self,
            request: T,
        ) -> Result<Vec<u8>, ClientError> {
            let response = SendWrapper::new(self.send(request).await?);

            if !response.ok() {
                let error = format!(
                    "Request failed: {} {}",
                    response.status(),
                    response.status_text(),
                );
                return Err(ClientError::Transport(error.into()));
            }

            SendWrapper::new(response.binary())
                .await
                .map_err(|err| ClientError::Transport(err.into()))
        }
    }

    impl ClientT for Client {
        async fn notification<Params>(
            &self,
            method: &str,
            params: Params,
        ) -> Result<(), ClientError>
        where
            Params: ToRpcParams + Send,
        {
            let params = params.to_rpc_params()?;
            let notification = Notification::new(method.into(), params);

            self.send(notification).await?;

            Ok(())
        }

        async fn request<R, Params>(&self, method: &str, params: Params) -> Result<R, ClientError>
        where
            R: DeserializeOwned,
            Params: ToRpcParams + Send,
        {
            let id = Id::Number(self.id.fetch_add(1, Ordering::Relaxed));
            let params = params.to_rpc_params()?;
            let request = Request::borrowed(method, params.as_deref(), id.clone());
            let body = self.send_and_read_body(request).await?;

            // deserialize whole jsonrpc response except the `result` field, which is
            // kept in raw form (if it is present at all)
            let response: Response<&JsonRawValue> = serde_json::from_slice(&body)?;
            // bail if the response is an error
            let success = ResponseSuccess::try_from(response)?;

            if success.id == id {
                // read the actual `result` field
                let result = serde_json::from_str(success.result.get())?;
                Ok(result)
            } else {
                Err(InvalidRequestId::NotPendingRequest(success.id.to_string()).into())
            }
        }

        async fn batch_request<'a, R>(
            &self,
            batch: BatchRequestBuilder<'a>,
        ) -> Result<BatchResponse<'a, R>, ClientError>
        where
            R: DeserializeOwned + fmt::Debug + 'a,
        {
            // this will throw an error if batch is empty
            let batch = batch.build()?;
            let batch_len = batch.len();

            // fill in batch request
            let mut ids = Vec::with_capacity(batch_len);
            let mut batch_request = Batch::with_capacity(batch_len);

            for (method, params) in batch.into_iter() {
                let id = self.id.fetch_add(1, Ordering::Relaxed);
                let request = Request::owned(method.into(), params, Id::Number(id));

                ids.push(id);
                batch_request.push(request);
            }

            // send it and grab response, using the same trick with not deserializing `result` field yet
            let body = self.send_and_read_body(batch_request).await?;
            let mut resps: Vec<Response<&JsonRawValue>> = serde_json::from_slice(&body)?;

            // no docs mention that responses should be returned in order
            // but jsonrpsee implementations always take care to do that
            resps.sort_by(|lhs, rhs| {
                // put those with non-numeric ids first, we'll error out on them
                // at the beginning of the next loop
                let lhs_id = lhs.id.try_parse_inner_as_number().unwrap_or(0);
                let rhs_id = rhs.id.try_parse_inner_as_number().unwrap_or(0);
                lhs_id.cmp(&rhs_id)
            });

            // prepare the batch result
            let mut successful = 0;
            let mut failed = 0;

            let mut batch_resp = Vec::with_capacity(batch_len);
            for resp in resps.into_iter() {
                let id = resp.id.try_parse_inner_as_number()?;
                if !ids.contains(&id) {
                    return Err(InvalidRequestId::NotPendingRequest(id.to_string()).into());
                }

                let res = match ResponseSuccess::try_from(resp) {
                    Ok(success) => {
                        successful += 1;
                        Ok(serde_json::from_str(success.result.get())?)
                    }
                    Err(error) => {
                        failed += 1;
                        Err(error)
                    }
                };

                batch_resp.push(res);
            }

            Ok(BatchResponse::new(successful, batch_resp, failed))
        }
    }

    impl SubscriptionClientT for Client {
        async fn subscribe<'a, N, Params>(
            &self,
            _subscribe_method: &'a str,
            _params: Params,
            _unsubscribe_method: &'a str,
        ) -> Result<Subscription<N>, ClientError>
        where
            Params: ToRpcParams + Send,
            N: DeserializeOwned,
        {
            Err(ClientError::HttpNotImplemented)
        }

        async fn subscribe_to_method<N>(
            &self,
            _method: &str,
        ) -> Result<Subscription<N>, ClientError>
        where
            N: DeserializeOwned,
        {
            Err(ClientError::HttpNotImplemented)
        }
    }

    impl fmt::Debug for Client {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Client { .. }")
        }
    }

    /// Used to translate gloo errors originating from serde into client errors.
    /// Can panic if used in a place that has other gloo error types possible.
    fn into_parse_error(err: gloo_net::Error) -> ClientError {
        match err {
            gloo_net::Error::SerdeError(e) => ClientError::ParseError(e),
            _ => unreachable!("this can only fail on a call to serde_json"),
        }
    }
}

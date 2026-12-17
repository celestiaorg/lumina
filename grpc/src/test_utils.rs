use celestia_types::state::{AccAddress, Address};
use tendermint::crypto::default::ecdsa_secp256k1::SigningKey;
use tendermint::public_key::Secp256k1 as VerifyingKey;

#[allow(unused_imports)]
pub use imp::*;

/// [`TestAccount`] stores celestia account credentials and information, for cases where we don't
/// mind just keeping the plaintext secret key in memory
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct TestAccount {
    /// Bech32 `AccountId` of this account
    pub address: Address,
    /// public key
    #[allow(dead_code)]
    pub verifying_key: VerifyingKey,
    /// private key
    pub signing_key: SigningKey,
}

#[allow(dead_code)]
impl TestAccount {
    pub fn random() -> Self {
        let signing_key = SigningKey::random(&mut rand::rngs::OsRng);
        let verifying_key = *signing_key.verifying_key();

        Self {
            address: AccAddress::new(verifying_key.into()).into(),
            verifying_key,
            signing_key,
        }
    }

    pub fn from_pk(pk: &[u8]) -> Self {
        let signing_key = SigningKey::from_slice(pk).unwrap();
        let verifying_key = *signing_key.verifying_key();

        Self {
            address: AccAddress::new(verifying_key.into()).into(),
            verifying_key,
            signing_key,
        }
    }
}

#[allow(dead_code)]
pub fn load_account() -> TestAccount {
    let hex_key = include_str!("../../ci/credentials/node-0.plaintext-key").trim();

    TestAccount::from_pk(&hex::decode(hex_key).expect("valid hex representation"))
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
mod imp {
    use std::{convert::Infallible, future::Future, net::SocketAddr, sync::Arc, sync::OnceLock};

    use bytes::Bytes;
    use celestia_rpc::Client;
    use http_body_util::{BodyExt, Empty};
    use hyper::{Request, Response, StatusCode, body::Incoming, header::HOST, service::service_fn};
    use hyper_util::{
        client::legacy::{Client as HyperClient, connect::HttpConnector},
        rt::{TokioExecutor, TokioIo},
        server::conn::auto::Builder as ServerBuilder,
    };
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, MutexGuard};

    use super::*;
    use crate::GrpcClient;

    pub const CELESTIA_GRPC_URL: &str = "http://localhost:19090";
    pub const TEST_AUTH_TOKEN: &str = "test-secret-token";
    pub const CELESTIA_RPC_URL: &str = "ws://localhost:26658";

    pub fn new_grpc_client() -> GrpcClient {
        GrpcClient::builder()
            .url(CELESTIA_GRPC_URL)
            .build()
            .unwrap()
    }

    pub async fn new_rpc_client() -> Client {
        Client::new(CELESTIA_RPC_URL, None, None, None)
            .await
            .unwrap()
    }

    // we have to sequence the tests which submits transactions.
    // multiple independent tx clients don't work well in parallel
    // as they break each other's account.sequence
    pub async fn new_tx_client() -> (MutexGuard<'static, ()>, GrpcClient) {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        let lock = LOCK.get_or_init(|| Mutex::new(())).lock().await;

        let creds = load_account();
        let client = GrpcClient::builder()
            .url(CELESTIA_GRPC_URL)
            .signer_keypair(creds.signing_key)
            .build()
            .unwrap();

        (lock, client)
    }

    pub fn spawn<F>(future: F) -> tokio::task::JoinHandle<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(future)
    }

    /// Spawns a gRPC authentication proxy that validates the `authorization` header.
    ///
    /// Returns the socket address the proxy is listening on and a join handle for the server task.
    /// The proxy accepts both `Bearer {token}` and just `{token}` as valid authorization values.
    pub async fn spawn_grpc_auth_proxy(
        upstream_base: &str,
        expected_token: &str,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let mut http = HttpConnector::new();
        http.enforce_http(false);

        let client: HyperClient<_, Incoming> = HyperClient::builder(TokioExecutor::new())
            .http2_only(true)
            .build(http);

        let upstream_base = Arc::new(upstream_base.trim_end_matches('/').to_string());
        let expected_token = Arc::new(expected_token.to_string());
        let client = Arc::new(client);

        let handle = tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(stream) => stream,
                    Err(_) => break,
                };

                let upstream_base = upstream_base.clone();
                let expected_token = expected_token.clone();
                let client = client.clone();

                tokio::spawn(async move {
                    let service = service_fn(move |mut req: Request<Incoming>| {
                        let upstream_base = upstream_base.clone();
                        let expected_token = expected_token.clone();
                        let client = client.clone();

                        async move {
                            // --- 1) auth check ---
                            let auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok());

                            let want = format!("Bearer {}", expected_token);
                            let ok = auth == Some(want.as_str())
                                || auth == Some(expected_token.as_str());

                            if !ok {
                                let resp = Response::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .header("content-type", "application/grpc")
                                    .body(Empty::<Bytes>::new().map_err(|err| match err {}).boxed())
                                    .unwrap();
                                return Ok::<_, Infallible>(resp);
                            }

                            // --- 2) rewrite URI to upstream (keep path/query intact) ---
                            let path_and_query = req
                                .uri()
                                .path_and_query()
                                .map(|pq| pq.as_str())
                                .unwrap_or("/");

                            let new_uri = format!("{}{}", upstream_base.as_str(), path_and_query);

                            *req.uri_mut() = new_uri.parse().unwrap();

                            if let Some(authority) =
                                req.uri().authority().map(|a| a.as_str().to_string())
                            {
                                req.headers_mut().insert(
                                    HOST,
                                    hyper::header::HeaderValue::from_str(&authority).unwrap(),
                                );
                            }

                            // --- 3) forward as-is (streaming body preserved) ---
                            match client.request(req).await {
                                Ok(resp) => Ok::<_, Infallible>(resp.map(|body| body.boxed())),
                                Err(_e) => {
                                    let resp = Response::builder()
                                        .status(StatusCode::BAD_GATEWAY)
                                        .header("content-type", "application/grpc")
                                        .body(
                                            Empty::<Bytes>::new()
                                                .map_err(|err| match err {})
                                                .boxed(),
                                        )
                                        .unwrap();
                                    Ok::<_, Infallible>(resp)
                                }
                            }
                        }
                    });

                    let stream = TokioIo::new(stream);
                    let _ = ServerBuilder::new(TokioExecutor::new())
                        .http2_only()
                        .serve_connection(stream, service)
                        .await;
                });
            }
        });

        (addr, handle)
    }

    /// How [`spawn_stalling_grpc_server`] treats its first accepted connection.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum FirstConnection {
        /// Hold the TCP socket open but never read or write it. Requests and
        /// HTTP/2 PINGs are never answered (a black-holed path).
        BlackHole,
        /// Serve HTTP/2 (so PINGs are answered), but never answer a request.
        StallResponses,
        /// Serve HTTP/2 and send response headers, but never send the body.
        StallBody,
        /// Answer every request, like later connections do.
        Answer,
    }

    /// Spawns a plain-text (h2c) gRPC server that may stall its first connection
    /// (see [`FirstConnection`]) and answers every request on later connections
    /// with an empty `cosmos.base.node.v1beta1.ConfigResponse`.
    ///
    /// Returns the address and a counter of accepted TCP connections.
    pub async fn spawn_stalling_grpc_server(
        first: FirstConnection,
    ) -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
        let (addr, connections, _) = spawn_recording_grpc_server(first).await;
        (addr, connections)
    }

    /// Same as [`spawn_stalling_grpc_server`], and also records the
    /// `user-agent` header of every request it receives.
    pub async fn spawn_recording_grpc_server(
        first: FirstConnection,
    ) -> (
        SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use celestia_proto::cosmos::base::node::v1beta1::ConfigResponse;
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use prost::Message;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let user_agents = Arc::new(std::sync::Mutex::new(Vec::new()));

        let counter = connections.clone();
        let recorded = user_agents.clone();
        tokio::spawn(async move {
            // Sockets of black-holed connections are kept here so they stay open.
            let mut held = Vec::new();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_no = counter.fetch_add(1, Ordering::SeqCst) + 1;

                if conn_no == 1 && first == FirstConnection::BlackHole {
                    held.push(stream);
                    continue;
                }
                let stall = conn_no == 1 && first == FirstConnection::StallResponses;
                let stall_body = conn_no == 1 && first == FirstConnection::StallBody;

                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        if let Some(ua) = req.headers().get(hyper::header::USER_AGENT) {
                            let ua = String::from_utf8_lossy(ua.as_bytes()).into_owned();
                            recorded.lock().unwrap().push(ua);
                        }
                        async move {
                            if stall {
                                std::future::pending::<()>().await;
                            }

                            let msg = ConfigResponse {
                                pruning_keep_recent: "0".into(),
                                pruning_interval: "0".into(),
                                ..Default::default()
                            }
                            .encode_to_vec();
                            let mut data = Vec::with_capacity(5 + msg.len());
                            data.push(0);
                            data.extend_from_slice(&(msg.len() as u32).to_be_bytes());
                            data.extend_from_slice(&msg);

                            let mut trailers = hyper::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let frames: futures::stream::BoxStream<'static, _> = if stall_body {
                                Box::pin(futures::stream::pending())
                            } else {
                                Box::pin(futures::stream::iter([
                                    Ok::<_, Infallible>(Frame::data(Bytes::from(data))),
                                    Ok(Frame::trailers(trailers)),
                                ]))
                            };

                            let resp = Response::builder()
                                .header("content-type", "application/grpc")
                                .body(StreamBody::new(frames))
                                .unwrap();
                            Ok::<_, Infallible>(resp)
                        }
                    });

                    let _ = ServerBuilder::new(TokioExecutor::new())
                        .http2_only()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        (addr, connections, user_agents)
    }
}

#[cfg(target_arch = "wasm32")]
#[allow(dead_code)]
mod imp {
    use std::future::Future;

    use celestia_rpc::Client as RpcClient;
    use tokio::sync::oneshot;
    use wasm_bindgen_futures::spawn_local;

    use super::*;
    use crate::GrpcClient;

    pub const CELESTIA_GRPCWEB_PROXY_URL: &str = "http://localhost:18080";
    pub const CELESTIA_GRPC_URL: &str = CELESTIA_GRPCWEB_PROXY_URL;
    pub const CELESTIA_RPC_URL: &str = "http://localhost:26658";

    pub fn new_grpc_client() -> GrpcClient {
        GrpcClient::builder()
            .url(CELESTIA_GRPCWEB_PROXY_URL)
            .build()
            .unwrap()
    }

    pub async fn new_rpc_client() -> RpcClient {
        RpcClient::new(CELESTIA_RPC_URL, None, None, None)
            .await
            .unwrap()
    }

    pub async fn new_tx_client() -> ((), GrpcClient) {
        let creds = load_account();
        let client = GrpcClient::builder()
            .url(CELESTIA_GRPCWEB_PROXY_URL)
            .signer_keypair(creds.signing_key)
            .build();

        ((), client.unwrap())
    }

    pub fn spawn<F>(future: F) -> oneshot::Receiver<()>
    where
        F: Future<Output = ()> + 'static,
    {
        let (tx, rx) = oneshot::channel();
        spawn_local(async move {
            future.await;
            let _ = tx.send(());
        });

        rx
    }
}

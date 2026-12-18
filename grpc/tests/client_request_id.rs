//! Each gRPC attempt sends an `x-client-request-id` header, and a failed
//! attempt logs the same ID, so a client timeout can be found in server logs.
//!
//! This test has its own binary: it captures logs with a thread-local
//! subscriber, which other tests running in parallel can interfere with.
#![cfg(not(target_arch = "wasm32"))]

use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use celestia_grpc::GrpcClientBuilder;
use celestia_proto::cosmos::base::node::v1beta1::ConfigResponse;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ServerBuilder;
use prost::Message;
use tokio::net::TcpListener;
use tracing_subscriber::fmt::MakeWriter;

/// Spawns an h2c gRPC server that never answers its first request and answers
/// later ones with an empty `ConfigResponse`. Returns its address and the
/// `x-client-request-id` of every request, in order.
async fn spawn_server() -> (std::net::SocketAddr, Arc<Mutex<Vec<Option<String>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ids = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicUsize::new(0));

    let recorded = ids.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let recorded = recorded.clone();
            let requests = requests.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let id = req
                        .headers()
                        .get("x-client-request-id")
                        .map(|id| id.to_str().unwrap().to_owned());
                    recorded.lock().unwrap().push(id);
                    let first = requests.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first {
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
                        let resp = Response::builder()
                            .header("content-type", "application/grpc")
                            .header("grpc-status", "0")
                            .body(Full::new(Bytes::from(data)))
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

    (addr, ids)
}

#[tokio::test]
async fn client_request_id_is_sent_and_logged_on_failure() {
    static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(|| LOG.make_writer())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let (addr, ids) = spawn_server().await;
    let client = GrpcClientBuilder::new()
        .url(format!("http://{addr}"))
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    // The first attempt stalls and times out; the second one succeeds.
    client.get_node_config().await.unwrap_err();
    client.get_node_config().await.unwrap();

    let ids: Vec<u64> = ids
        .lock()
        .unwrap()
        .iter()
        .map(|id| {
            id.as_deref()
                .expect("missing x-client-request-id")
                .parse()
                .unwrap()
        })
        .collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);

    let log = String::from_utf8(std::mem::take(&mut *LOG.lock().unwrap())).unwrap();
    let tagged: Vec<_> = log
        .lines()
        .filter(|line| line.contains("client_request_id="))
        .collect();
    assert_eq!(tagged.len(), 1, "{log}");
    assert!(tagged[0].contains("get_node_config"), "{log}");
    assert!(
        tagged[0].contains(&format!("client_request_id={}", ids[0])),
        "{log}"
    );
}

#![cfg(not(target_arch = "wasm32"))]

use std::sync::Mutex;
use std::time::Duration;

use celestia_rpc::{Client, DEFAULT_MAX_HEAD_AGE, FailoverClient, HeaderClient, RpcEndpoint};
use jsonrpsee::core::ClientError;
use jsonrpsee::core::client::ClientT;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing_subscriber::fmt::MakeWriter;

async fn receive(listener: &TcpListener) -> (TcpStream, String, Value) {
    let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("expected an HTTP request")
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(reader.read_line(&mut head).await.unwrap(), 0);
    }
    let header = |name| {
        head.lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
    };
    let id = header("x-client-request-id: ").to_owned();
    let mut body = vec![0; header("content-length: ").parse().unwrap()];
    reader.read_exact(&mut body).await.unwrap();
    let request = serde_json::from_slice(&body).unwrap();
    (reader.into_inner(), id, request)
}

async fn reject_head(listener: &TcpListener) -> String {
    let (mut stream, id, req) = receive(listener).await;
    assert_eq!(req["method"], "header.NetworkHead");
    stream
        .write_all(b"HTTP/1.1 503 Unavailable\r\nconnection: close\r\ncontent-length: 0\r\n\r\n")
        .await
        .unwrap();
    id
}

static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

fn take_warning(id: &str) -> String {
    let log = String::from_utf8(std::mem::take(&mut *LOG.lock().unwrap())).unwrap();
    assert_eq!(log.lines().count(), 1, "{log}");
    let field = format!("client_request_id={id}");
    assert!(log.split_whitespace().any(|word| word == field), "{log}");
    log
}

#[tokio::test]
async fn http_failover_warns_for_the_timeout_but_not_recovery_probes() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(|| LOG.make_writer())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fallback = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", primary.local_addr().unwrap());
    let endpoints = vec![
        RpcEndpoint::new(&url),
        RpcEndpoint::new(format!("http://{}", fallback.local_addr().unwrap())),
    ];
    let client = FailoverClient::new(
        endpoints,
        None,
        Some(Duration::from_millis(500)),
        Some(Duration::from_millis(50)),
        DEFAULT_MAX_HEAD_AGE,
    )
    .unwrap();

    let fail_over = async {
        let (_stalled, primary_id, _) = receive(&primary).await;
        let (mut stream, id, req) = receive(&fallback).await;
        let body = json!({"jsonrpc": "2.0", "id": req["id"], "result": id}).to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        primary_id
    };
    let request = client.request::<String, _>("test", Vec::<u8>::new());
    let (result, primary_id) = tokio::join!(request, fail_over);
    assert_ne!(result.unwrap(), primary_id);

    reject_head(&primary).await;
    // The next probe proves the first 503 has been processed.
    reject_head(&primary).await;
    drop(client);

    let log = take_warning(&primary_id);
    assert!(
        log.contains(&url) && log.contains("method=\"test\""),
        "{log}"
    );
    let timeout = ClientError::RequestTimeout.to_string();
    assert_eq!(log.matches(&timeout).count(), 1, "{log}");

    let standalone = Client::new(&url, None, None, None).await.unwrap();
    let (result, id) = tokio::join!(standalone.header_network_head(), reject_head(&primary));
    result.unwrap_err();
    assert!(take_warning(&id).contains("HTTP RPC failed"));
}

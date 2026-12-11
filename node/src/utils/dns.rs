use std::borrow::Cow;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};

use js_sys::Promise;
use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};
use serde::Deserialize;
use tracing::warn;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use web_sys::{Request, RequestInit, RequestMode, Response};

use super::forge;

// cloudflare dns
const DEFAULT_DNS_ADDR: IpAddr = IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1));

#[derive(thiserror::Error, Debug)]
pub(crate) enum Error {
    #[error("Failed fetching: {0}")]
    CouldNotFetch(String),
    #[error("Could not parse response: {0}")]
    CouldNotParseResponse(String),
}

pub(crate) async fn resolve_bootnode_addresses(addrs: Vec<Multiaddr>) -> Vec<Multiaddr> {
    let mut bootnodes = Vec::with_capacity(addrs.len());

    for addr in addrs {
        match resolve_dnsaddr_multiaddress(&addr, DEFAULT_DNS_ADDR).await {
            Ok(resolved_addrs) => bootnodes.extend(resolved_addrs),
            Err(e) => warn!("Failed to resolve {addr}: {e}"),
        }
    }

    let forge_addrs = forge_wss_addrs(&bootnodes, DEFAULT_DNS_ADDR).await;
    for addr in forge_addrs {
        if !bootnodes.contains(&addr) {
            bootnodes.push(addr);
        }
    }

    bootnodes
}

/// Derives the AutoTLS Secure WebSocket address of every bootnode reachable over
/// plain TCP. Browsers cannot dial TCP, but a node that runs AutoTLS serves WSS
/// on the same port under a name derived from its IP and peer ID, so it can be
/// dialed without the address being published. For nodes without AutoTLS the
/// dial just fails, next to the transports that already work.
async fn forge_wss_addrs(addrs: &[Multiaddr], dns_ip: IpAddr) -> Vec<Multiaddr> {
    let mut forge_addrs = Vec::new();
    let mut resolved_hosts: HashMap<String, Vec<IpAddr>> = HashMap::new();

    for addr in addrs {
        let Some(host) = forge::tcp_dns_host(addr) else {
            // Already an IP address, or not plain TCP.
            forge_addrs.extend(forge::forge_wss_addr(addr));
            continue;
        };

        if !resolved_hosts.contains_key(&host) {
            let ips = match resolve_ipv4(&host, dns_ip).await {
                Ok(ips) => ips,
                Err(e) => {
                    warn!("Failed to resolve {host}: {e}");
                    Vec::new()
                }
            };
            resolved_hosts.insert(host.clone(), ips);
        }

        for ip in &resolved_hosts[&host] {
            forge_addrs.extend(forge::forge_wss_addr(&forge::with_ip(addr, *ip)));
        }
    }

    forge_addrs
}

/// Resolves the A records of `host` using dns-over-https.
async fn resolve_ipv4(host: &str, dns_ip: IpAddr) -> Result<Vec<IpAddr>, Error> {
    const A_TYPE: u16 = 1;

    Ok(doh_query(host, A_TYPE, dns_ip)
        .await?
        .into_iter()
        .filter(|entry| entry.r#type == A_TYPE)
        .filter_map(|entry| entry.data.parse::<Ipv4Addr>().ok())
        .map(IpAddr::V4)
        .collect())
}

#[derive(Debug, Deserialize)]
struct DohEntry {
    r#type: u16,
    data: String,
}

/// Sends a dns-over-https JSON query and returns its answers.
async fn doh_query(name: &str, record_type: u16, dns_ip: IpAddr) -> Result<Vec<DohEntry>, Error> {
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct DohResponse {
        answer: Vec<DohEntry>,
    }

    let opts = RequestInit::new();
    opts.set_method("GET");
    opts.set_mode(RequestMode::Cors);

    let url = format!("https://{dns_ip}/dns-query?type={record_type}&name={name}");
    let response = fetch(&url, &opts, &[("Accept", "application/dns-json")]).await?;

    let json_promise = response
        .json()
        .map_err(|e| Error::CouldNotParseResponse(format!("Response::json() failed: {e:?}")))?;
    let json = JsFuture::from(json_promise).await.map_err(|e| {
        Error::CouldNotParseResponse(format!("Failed parsing response as json: {e:?}"))
    })?;

    let doh_response: DohResponse = serde_wasm_bindgen::from_value(json).map_err(|e| {
        Error::CouldNotParseResponse(format!("Failed deserializing DoH response: {e}"))
    })?;

    Ok(doh_response.answer)
}

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = fetch)]
    fn fetch_with_request(input: &Request) -> Promise;
}

async fn fetch(url: &str, opts: &RequestInit, headers: &[(&str, &str)]) -> Result<Response, Error> {
    let request = Request::new_with_str_and_init(url, opts)
        .map_err(|e| Error::CouldNotFetch(format!("failed to prepare request: {e:?}")))?;

    for (name, value) in headers {
        request.headers().set(name, value).map_err(|_| {
            Error::CouldNotFetch(format!("failed setting header: '{name}: {value}'"))
        })?;
    }

    let fetch_promise = fetch_with_request(&request);

    JsFuture::from(fetch_promise)
        .await
        .map_err(|e| Error::CouldNotFetch(format!("failed fetching {url}: {e:?}")))?
        .dyn_into()
        .map_err(|_| Error::CouldNotFetch("`response` is not `Response` type".to_string()))
}

fn get_peer_id(ma: &Multiaddr) -> Option<PeerId> {
    ma.iter().find_map(|protocol| {
        if let Protocol::P2p(peer_id) = protocol {
            Some(peer_id)
        } else {
            None
        }
    })
}

fn get_dnsaddr(ma: &Multiaddr) -> Option<Cow<'_, str>> {
    ma.iter().find_map(|protocol| {
        if let Protocol::Dnsaddr(addr) = protocol {
            Some(addr)
        } else {
            None
        }
    })
}

/// If provided multiaddress uses dnsaddr protocol, resolve it using dns-over-https.
/// Otherwise returns the provided address.
pub async fn resolve_dnsaddr_multiaddress(
    ma: &Multiaddr,
    dns_ip: IpAddr,
) -> Result<Vec<Multiaddr>, Error> {
    const TXT_TYPE: u16 = 16;

    let Some(dnsaddr) = get_dnsaddr(ma) else {
        // not a dnsaddr multiaddr
        return Ok(vec![ma.to_owned()]);
    };
    let Some(peer_id) = get_peer_id(ma) else {
        return Err(Error::CouldNotFetch(
            "failed preparing request: PeerId missing".to_string(),
        ));
    };

    let answer = doh_query(&format!("_dnsaddr.{dnsaddr}"), TXT_TYPE, dns_ip).await?;

    let mut resolved_addrs = Vec::with_capacity(3);
    for entry in answer {
        if entry.r#type == TXT_TYPE {
            // we receive data as json encoded strings in this format:
            // "data": "\"dnsaddr=/dns/da-bridge-1.celestia-arabica-11.com/tcp/2121/p2p/12D3KooWGqwzdEqM54Dce6LXzfFr97Bnhvm6rN7KM7MFwdomfm4S\""
            let Ok(data) = serde_json::from_str::<String>(&entry.data) else {
                continue;
            };
            let Some((_, ma)) = data.split_once('=') else {
                continue;
            };
            let Ok(ma) = ma.parse() else {
                continue;
            };
            // only take results with the same peer id
            if Some(peer_id) == get_peer_id(&ma) {
                // TODO: handle recursive dnsaddr queries
                resolved_addrs.push(ma);
            }
        }
    }

    Ok(resolved_addrs)
}

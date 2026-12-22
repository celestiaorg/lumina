//! Addresses of the libp2p.direct AutoTLS forge.
//!
//! A node that uses AutoTLS (celestia-node bridges, Kubo, ...) gets a CA-signed
//! certificate for `*.<peer-id-base36>.libp2p.direct` and serves Secure
//! WebSockets on its TCP port. Its address is fully derived from its IP, TCP
//! port and peer ID, so a browser can dial it without having it published:
//!
//! `/dns4/<ip-with-dashes>.<peer-id-base36>.libp2p.direct/tcp/<port>/tls/ws/p2p/<peer-id>`

use std::net::{IpAddr, Ipv6Addr};

use cid::Cid;
use libp2p::PeerId;
use libp2p::multiaddr::{Multiaddr, Protocol};

/// Domain of the public libp2p AutoTLS forge.
pub(crate) const FORGE_DOMAIN: &str = "libp2p.direct";

/// Returns the AutoTLS Secure WebSocket address of a node reachable over plain
/// TCP at `addr`, which must be `/ip4|ip6/<ip>/tcp/<port>/p2p/<peer-id>`.
///
/// Returns `None` for any other shape: a host name instead of an IP, a
/// transport on top of TCP (e.g. `/ws`), or no peer ID.
pub(crate) fn forge_wss_addr(addr: &Multiaddr) -> Option<Multiaddr> {
    let mut parts = addr.iter();
    let ip = parts.next()?;
    let Protocol::Tcp(port) = parts.next()? else {
        return None;
    };
    let Protocol::P2p(peer_id) = parts.next()? else {
        return None;
    };
    if parts.next().is_some() {
        return None;
    }

    let host = match ip {
        Protocol::Ip4(ip) => {
            let label = ip.to_string().replace('.', "-");
            Protocol::Dns4(format!("{label}.{}.{FORGE_DOMAIN}", peer_id_base36(&peer_id)).into())
        }
        Protocol::Ip6(ip) => {
            let label = escape_ipv6(&ip);
            Protocol::Dns6(format!("{label}.{}.{FORGE_DOMAIN}", peer_id_base36(&peer_id)).into())
        }
        _ => return None,
    };

    Some(
        Multiaddr::empty()
            .with(host)
            .with(Protocol::Tcp(port))
            .with(Protocol::Tls)
            .with(Protocol::Ws("/".into()))
            .with(Protocol::P2p(peer_id)),
    )
}

/// Returns the host name of a `/dns|dns4|dns6/<host>/tcp/<port>/p2p/<peer-id>`
/// address, the shape `_dnsaddr` records use for plain TCP.
pub(crate) fn tcp_dns_host(addr: &Multiaddr) -> Option<String> {
    let mut parts = addr.iter();
    let host = match parts.next()? {
        Protocol::Dns(host) | Protocol::Dns4(host) | Protocol::Dns6(host) => host,
        _ => return None,
    };
    let (Some(Protocol::Tcp(_)), Some(Protocol::P2p(_)), None) =
        (parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    Some(host.into_owned())
}

/// Replaces the host of `addr` (its first component) with `ip`.
pub(crate) fn with_ip(addr: &Multiaddr, ip: IpAddr) -> Multiaddr {
    let host = match ip {
        IpAddr::V4(ip) => Protocol::Ip4(ip),
        IpAddr::V6(ip) => Protocol::Ip6(ip),
    };
    std::iter::once(host).chain(addr.iter().skip(1)).collect()
}

/// Peer ID as a CIDv1 with the `libp2p-key` codec, in base36: the form used as
/// a DNS label (base58 is case-sensitive, DNS is not).
fn peer_id_base36(peer_id: &PeerId) -> String {
    const LIBP2P_KEY_CODEC: u64 = 0x72;
    Cid::new_v1(LIBP2P_KEY_CODEC, *peer_id.as_ref())
        .to_string_of_base(cid::multibase::Base::Base36Lower)
        .expect("base36 encoding of a CIDv1 cannot fail")
}

/// IPv6 address as a DNS label: colons become hyphens, and a `0` is added where
/// the label would otherwise start or end with a hyphen (RFC 1035).
fn escape_ipv6(ip: &Ipv6Addr) -> String {
    let mut label = ip.to_string().replace(':', "-");
    if label.starts_with('-') {
        label.insert(0, '0');
    }
    if label.ends_with('-') {
        label.push('0');
    }
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ma(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    // Expected values come from p2p-forge v0.10.1 itself
    // (client.ExtractForgeAddrInfo + client.BuildShortForgeMultiaddr).
    #[test]
    fn ipv4() {
        assert_eq!(
            forge_wss_addr(&ma(
                "/ip4/51.159.10.20/tcp/2121/p2p/12D3KooWPHgLgPTtPjuKtZjXbZRiUSVMvFpqek8T1we93auG3uoK"
            )),
            Some(ma(
                "/dns4/51-159-10-20.k51qzi5uqu5dl66frjb2so80l5saoxflcc0vmdefj7qzdmetqt8ub6uyp4txou.libp2p.direct/tcp/2121/tls/ws/p2p/12D3KooWPHgLgPTtPjuKtZjXbZRiUSVMvFpqek8T1we93auG3uoK"
            ))
        );
    }

    #[test]
    fn ipv6() {
        let id = "12D3KooWRmUch5JsfLgkDrhEGu8rSCeTP2nJvGPygkqRUWfqiAJ4";
        let b36 = "k51qzi5uqu5dm38c6idigdswcdxkrjc9xwf6gz3d2rpigdd682rh0cv06o3rwp";
        for (ip, port, label) in [
            ("2001:db8::1", 2121, "2001-db8--1"),
            // A DNS label cannot start or end with a hyphen.
            ("::1", 4001, "0--1"),
            ("2001:db8::", 4001, "2001-db8--0"),
        ] {
            assert_eq!(
                forge_wss_addr(&ma(&format!("/ip6/{ip}/tcp/{port}/p2p/{id}"))),
                Some(ma(&format!(
                    "/dns6/{label}.{b36}.libp2p.direct/tcp/{port}/tls/ws/p2p/{id}"
                ))),
                "{ip}"
            );
        }
    }

    #[test]
    fn dns_host_of_tcp_dnsaddr_records() {
        let id = "12D3KooWPHgLgPTtPjuKtZjXbZRiUSVMvFpqek8T1we93auG3uoK";
        for proto in ["dns", "dns4", "dns6"] {
            assert_eq!(
                tcp_dns_host(&ma(&format!(
                    "/{proto}/da-bootstrapper-1.celestia-mocha.com/tcp/2121/p2p/{id}"
                ))),
                Some("da-bootstrapper-1.celestia-mocha.com".to_string()),
                "{proto}"
            );
        }
        for addr in [
            format!("/ip4/51.159.10.20/tcp/2121/p2p/{id}"),
            format!(
                "/dns/da-bootstrapper-1.celestia-mocha.com/udp/2121/quic-v1/webtransport/p2p/{id}"
            ),
            format!("/dns/da-bootstrapper-1.celestia-mocha.com/tcp/2121/tls/ws/p2p/{id}"),
            "/dns/da-bootstrapper-1.celestia-mocha.com/tcp/2121".to_string(),
        ] {
            assert_eq!(tcp_dns_host(&ma(&addr)), None, "{addr}");
        }
    }

    #[test]
    fn resolved_dns_record_gives_forge_addr() {
        let id = "12D3KooWPHgLgPTtPjuKtZjXbZRiUSVMvFpqek8T1we93auG3uoK";
        let record = ma(&format!(
            "/dns/da-bootstrapper-1.celestia-mocha.com/tcp/2121/p2p/{id}"
        ));
        let resolved = with_ip(&record, "51.159.10.20".parse().unwrap());
        assert_eq!(
            resolved,
            ma(&format!("/ip4/51.159.10.20/tcp/2121/p2p/{id}"))
        );
        assert_eq!(
            forge_wss_addr(&resolved),
            Some(ma(&format!(
                "/dns4/51-159-10-20.k51qzi5uqu5dl66frjb2so80l5saoxflcc0vmdefj7qzdmetqt8ub6uyp4txou.libp2p.direct/tcp/2121/tls/ws/p2p/{id}"
            )))
        );
    }

    #[test]
    fn rejects_other_shapes() {
        let id = "12D3KooWPHgLgPTtPjuKtZjXbZRiUSVMvFpqek8T1we93auG3uoK";
        for addr in [
            // No peer ID: the forge name needs it.
            "/ip4/51.159.10.20/tcp/2121".to_string(),
            // Host name: the caller must resolve it first.
            format!("/dns/da-bootstrapper-1.celestia-mocha.com/tcp/2121/p2p/{id}"),
            // Not plain TCP.
            format!("/ip4/51.159.10.20/udp/2121/quic-v1/p2p/{id}"),
            format!("/ip4/51.159.10.20/tcp/2121/ws/p2p/{id}"),
            format!("/ip4/51.159.10.20/tcp/2121/tls/ws/p2p/{id}"),
        ] {
            assert_eq!(forge_wss_addr(&ma(&addr)), None, "{addr}");
        }
    }
}

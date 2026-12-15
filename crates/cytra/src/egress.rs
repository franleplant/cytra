//! Outbound requests from applications (`fetch`, streamed fetch, WebSocket
//! connect and dial).
//!
//! With `NodeConfig::deny_private_egress` (`cytra node --deny-private-egress`)
//! a request to a loopback, private, link-local, unique-local or unspecified
//! address (including cloud metadata at 169.254.169.254) is refused, the way
//! Cloudflare Workers cannot reach a private network. Names are resolved and
//! every address is checked; a name that resolves differently by the time
//! the request connects (DNS rebinding) is not caught, so keep internal
//! services behind authentication too. Off by default, so local development
//! can call local servers.

use crate::node::Node;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

/// Whether an address is one an application must not reach.
pub fn private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            let o = v.octets();
            v.is_loopback() || v.is_private() || v.is_link_local() || v.is_unspecified() || v.is_broadcast() || v.is_multicast() || o[0] == 0
                // 100.64.0.0/10, carrier-grade NAT
                || (o[0] == 100 && (o[1] & 0xc0) == 64)
                // 192.0.0.0/24 (IETF protocol assignments)
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                // 198.18.0.0/15 (benchmarking)
                || (o[0] == 198 && (o[1] & 0xfe) == 18)
                // 240.0.0.0/4 (reserved)
                || o[0] >= 240
        }
        IpAddr::V6(v) => {
            // IPv4-mapped and IPv4-compatible addresses.
            if let Some(v4) = v.to_ipv4() {
                return private(IpAddr::V4(v4));
            }
            let s = v.segments();
            // 64:ff9b::/96, NAT64: the IPv4 address is the last 32 bits.
            if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
                let v4 = std::net::Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
                return private(IpAddr::V4(v4));
            }
            let seg = s[0];
            v.is_loopback()
                || v.is_unspecified()
                || v.is_multicast()
                // fc00::/7 unique local, fe80::/10 link-local, fec0::/10 site-local
                || (seg & 0xfe00) == 0xfc00
                || (seg & 0xffc0) == 0xfe80
                || (seg & 0xffc0) == 0xfec0
        }
    }
}

/// Refuse `url` when the node denies private egress and it resolves to a
/// private address.
pub async fn check(node: &Node, url: &str) -> Result<(), String> {
    if !node.cfg.deny_private_egress {
        return Ok(());
    }
    let u = reqwest::Url::parse(url).map_err(|e| format!("bad url {url}: {e}"))?;
    let host = u.host_str().ok_or_else(|| format!("no host in {url}"))?;
    let port = u.port_or_known_default().unwrap_or(443);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<IpAddr> = match host.parse::<IpAddr>() {
        Ok(ip) => vec![ip],
        Err(_) => tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("cannot resolve {host}: {e}"))?
            .map(|a| a.ip())
            .collect(),
    };
    if addrs.is_empty() || addrs.iter().any(|ip| private(*ip)) {
        return Err(format!("outbound request to {host} refused: it is a private address (deny_private_egress)"));
    }
    Ok(())
}

/// A DNS resolver that never returns a private address: every connection
/// the application clients open (including redirect hops, and a name that
/// changes its answer between the check and the connect) goes through it.
struct PublicOnly;

impl reqwest::dns::Resolve for PublicOnly {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let host = name.as_str().to_string();
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|a| !private(a.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(format!("{host} resolves only to private addresses (deny_private_egress)").into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Redirects for application requests: at most ten, and with private
/// egress denied, never to a private address literal (names are filtered by
/// the resolver).
fn redirects(deny: bool) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 10 {
            return attempt.error("too many redirects");
        }
        if deny {
            let host = attempt.url().host_str().unwrap_or("").trim_start_matches('[').trim_end_matches(']');
            if host.parse::<IpAddr>().is_ok_and(private) {
                return attempt.error("redirect to a private address refused (deny_private_egress)");
            }
        }
        attempt.follow()
    })
}

/// The HTTP clients application requests use (buffered, streamed). Peer
/// traffic between nodes uses the node's own clients, which may reach
/// private addresses.
pub fn app_clients(deny: bool) -> reqwest::Result<(reqwest::Client, reqwest::Client)> {
    let build = |b: reqwest::ClientBuilder| {
        let b = b.redirect(redirects(deny));
        if deny {
            b.dns_resolver(std::sync::Arc::new(PublicOnly)).build()
        } else {
            b.build()
        }
    };
    Ok((
        build(reqwest::Client::builder().timeout(Duration::from_secs(60)))?,
        build(
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(90)),
        )?,
    ))
}

#[cfg(test)]
mod tests {
    use super::private;

    #[test]
    fn private_ranges() {
        for a in ["127.0.0.1", "10.1.2.3", "192.168.0.1", "172.16.5.4", "169.254.169.254", "0.0.0.0", "100.64.1.1", "::1", "fd00::1", "fe80::1", "::ffff:10.0.0.1", "64:ff9b::a9fe:a9fe", "::7f00:1", "fec0::1", "198.18.0.1", "240.0.0.1", "224.0.0.1"] {
            assert!(private(a.parse().unwrap()), "{a}");
        }
        for a in ["1.1.1.1", "8.8.8.8", "2606:4700::1111"] {
            assert!(!private(a.parse().unwrap()), "{a}");
        }
    }
}

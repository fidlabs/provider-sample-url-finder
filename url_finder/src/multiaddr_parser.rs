use color_eyre::{Result, eyre::eyre};
use multiaddr::{Multiaddr, Protocol};
use tracing::{debug, info, warn};

use crate::http_client::is_allowed_target;

pub struct UrlParts {
    protocol: Option<String>,
    host: Option<String>,
    port: Option<String>,
    is_tcp: bool,
    is_tls: bool,
}
impl UrlParts {
    fn new() -> Self {
        Self {
            protocol: None,
            host: None,
            port: None,
            is_tcp: false,
            is_tls: false,
        }
    }
    fn to_url(&self) -> Result<String> {
        Ok(format!(
            "{}://{}:{}",
            self.protocol.clone().ok_or(eyre!("Missing protocol"))?,
            self.host.clone().ok_or(eyre!("Missing host"))?,
            self.port.clone().ok_or(eyre!("Missing port"))?
        ))
    }
}
impl std::fmt::Display for UrlParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "protocol: {:?}, host: {:?}, port: {:?}, is_tcp: {}",
            self.protocol, self.host, self.port, self.is_tcp
        )
    }
}

pub fn parse(addrs: Vec<String>) -> Vec<String> {
    addrs.into_iter().filter_map(parse_addr).collect()
}

/// Converts only multiaddrs that name an HTTP or WebSocket transport.
/// On-chain miner multiaddrs mostly point at libp2p ports, so a bare TCP port
/// is not evidence of an HTTP endpoint there.
pub fn parse_explicit_http(addrs: Vec<Multiaddr>) -> Vec<String> {
    addrs
        .into_iter()
        .filter_map(|multiaddr| {
            let url_parts = parse_multiaddr(multiaddr);
            url_parts.protocol.as_ref()?;
            url_parts.to_url().ok()
        })
        .collect()
}

fn parse_addr(addr: String) -> Option<String> {
    debug!("Parsing multiaddr: {}", addr);

    match addr.parse::<Multiaddr>() {
        Ok(multiaddr) => {
            let url_parts = infer_http_for_tcp(parse_multiaddr(multiaddr));
            debug!("Multiaddr parsed to url_parts: {}", url_parts);

            match url_parts.to_url() {
                Ok(endpoint) => {
                    debug!("Multiaddr parsed to endpoint: {}", endpoint);
                    Some(endpoint)
                }
                Err(e) => {
                    warn!("Failed to convert multiaddr {} to URL: {}", addr, e);
                    None
                }
            }
        }
        Err(e) => {
            info!("Failed to parse multiaddr {}: {}", addr, e);
            None
        }
    }
}

fn parse_multiaddr(multiaddr: Multiaddr) -> UrlParts {
    let mut url_parts = multiaddr
        .into_iter()
        .fold(UrlParts::new(), |mut url_parts, protocol| {
            debug!("Processing protocol component: {:?}", protocol);
            match protocol {
                Protocol::Dns(dns) | Protocol::Dns4(dns) | Protocol::Dns6(dns) => {
                    url_parts.host = Some(dns.to_string());
                }
                // Non-public addresses are dropped, which leaves the multiaddr without a host.
                Protocol::Ip4(ip) if is_allowed_target(ip.into()) => {
                    url_parts.host = Some(ip.to_string());
                }
                Protocol::Ip6(ip) if is_allowed_target(ip.into()) => {
                    url_parts.host = Some(ip.to_string());
                }
                Protocol::Tcp(port) => {
                    if url_parts.port.is_none() {
                        url_parts.port = Some(port.to_string());
                    }
                    url_parts.is_tcp = true;
                }
                Protocol::Udp(port) => {
                    if url_parts.port.is_none() {
                        url_parts.port = Some(port.to_string());
                    }
                }
                Protocol::Http => {
                    url_parts.protocol = Some("http".to_string());
                }
                Protocol::Https => {
                    url_parts.protocol = Some("https".to_string());
                }
                // Curio serves its libp2p WebSocket and /piece from the same HTTP(S) listener.
                Protocol::Ws(_) => {
                    url_parts.protocol = Some("http".to_string());
                }
                Protocol::Wss(_) => {
                    url_parts.protocol = Some("https".to_string());
                }
                Protocol::Tls => {
                    url_parts.is_tls = true;
                }
                _ => {}
            }
            url_parts
        });

    if url_parts.is_tls && url_parts.protocol.as_deref() == Some("http") {
        url_parts.protocol = Some("https".to_string());
    }

    url_parts
}

fn infer_http_for_tcp(mut url_parts: UrlParts) -> UrlParts {
    // Default to HTTP if we have host + TCP port but no explicit protocol.
    // This handles multiaddrs like /ip4/x.x.x.x/tcp/8080 without explicit /http suffix.
    if url_parts.protocol.is_none()
        && url_parts.is_tcp
        && let (Some(host), Some(port)) = (&url_parts.host, &url_parts.port)
    {
        warn!("Inferring HTTP for TCP multiaddr without explicit protocol: {host}:{port}");
        url_parts.protocol = Some("http".to_string());
    }

    url_parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ip4_tcp_http() {
        assert_eq!(
            parse_addr("/ip4/1.2.3.4/tcp/8080/http".to_string()),
            Some("http://1.2.3.4:8080".to_string())
        );
    }

    #[test]
    fn infers_http_for_tcp_without_protocol() {
        assert_eq!(
            parse_addr("/ip4/1.2.3.4/tcp/8080".to_string()),
            Some("http://1.2.3.4:8080".to_string())
        );
    }

    #[test]
    fn fails_without_tcp_port() {
        assert_eq!(parse_addr("/dns/example.com/https".to_string()), None);
    }

    #[test]
    fn fails_udp_without_protocol() {
        // UDP should NOT auto-infer HTTP (only TCP does)
        assert_eq!(parse_addr("/ip4/1.2.3.4/udp/8080".to_string()), None);
    }

    #[test]
    fn maps_wss_to_https() {
        assert_eq!(
            parse_addr("/dns/mkt.example.io/tcp/443/wss".to_string()),
            Some("https://mkt.example.io:443".to_string())
        );
    }

    #[test]
    fn maps_tls_ws_to_https_and_ws_to_http() {
        assert_eq!(
            parse_addr("/dns4/a.example.io/tcp/8443/tls/ws".to_string()),
            Some("https://a.example.io:8443".to_string())
        );
        assert_eq!(
            parse_addr("/ip4/1.2.3.4/tcp/8080/ws".to_string()),
            Some("http://1.2.3.4:8080".to_string())
        );
    }

    #[test]
    fn explicit_http_skips_bare_tcp() {
        let addrs = [
            "/ip4/1.2.3.4/tcp/24001",
            "/dns/mkt.example.io/tcp/443/wss",
            "/ip4/1.2.3.4/udp/24001/quic-v1",
        ]
        .iter()
        .map(|addr| addr.parse::<Multiaddr>().expect("valid multiaddr"))
        .collect();

        assert_eq!(
            parse_explicit_http(addrs),
            vec!["https://mkt.example.io:443".to_string()]
        );
    }

    #[test]
    fn parse_filters_invalid_multiaddrs() {
        let addrs = vec![
            "/ip4/1.2.3.4/tcp/8080/http".to_string(),
            "/dns/host/https".to_string(),
            "/dns/example.com/tcp/443/https".to_string(),
        ];

        let result = parse(addrs);

        assert_eq!(result.len(), 2);
        assert_eq!(result[0], "http://1.2.3.4:8080");
        assert_eq!(result[1], "https://example.com:443");
    }
}

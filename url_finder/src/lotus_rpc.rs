use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use color_eyre::{Result, eyre::eyre};
use multiaddr::Multiaddr;
use serde_json::json;
use tracing::debug;

use crate::{config::Config, types::ProviderAddress, utils::build_reqwest_retry_client};

const LOTUS_RPC_MIN_RETRY_INTERVAL_MS: u64 = 10_000;
const LOTUS_RPC_MAX_RETRY_INTERVAL_MS: u64 = 180_000;
const LOTUS_RPC_TOTAL_TIMEOUT_MS: u64 = 250_000;

async fn get_miner_info(config: &Config, address: &ProviderAddress) -> Result<serde_json::Value> {
    let client = build_reqwest_retry_client(
        LOTUS_RPC_MIN_RETRY_INTERVAL_MS,
        LOTUS_RPC_MAX_RETRY_INTERVAL_MS,
    );
    let res = client
        .post(&config.glif_url)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "Filecoin.StateMinerInfo",
            "params": [address.as_str(), null]
        }))
        .timeout(Duration::from_millis(LOTUS_RPC_TOTAL_TIMEOUT_MS))
        .send()
        .await?;

    let mut json = res.json::<serde_json::Value>().await?;
    debug!("StateMinerInfo res for {address}: {json:?}");

    let message = json
        .get("message")
        .and_then(|m| m.as_str())
        .map(|m| m.to_string());

    json.get_mut("result")
        .map(serde_json::Value::take)
        .filter(serde_json::Value::is_object)
        .ok_or_else(|| match message {
            Some(m) => eyre!("{m}"),
            None => eyre!("Missing lotus rpc result"),
        })
}

/// Peer ID and the multiaddrs the miner published on chain, from one
/// `StateMinerInfo` call.
pub struct MinerPeerInfo {
    /// Curio miners may publish their peer ID only in the Curio contract.
    pub peer_id: Option<String>,
    pub multiaddrs: Vec<Multiaddr>,
}

pub async fn get_miner_peer_info(
    config: &Config,
    address: &ProviderAddress,
) -> Result<MinerPeerInfo> {
    debug!("get_miner_peer_info address: {address}");

    let miner_info = get_miner_info(config, address).await?;
    let peer_id = miner_info
        .get("PeerId")
        .and_then(|peer_id| peer_id.as_str())
        .map(str::to_string);

    // Lotus returns multiaddrs as base64 bytes.
    let encoded_addrs = miner_info
        .get("Multiaddrs")
        .and_then(|addrs| addrs.as_array())
        .cloned()
        .unwrap_or_default();
    let multiaddrs = encoded_addrs
        .iter()
        .filter_map(|addr| addr.as_str())
        .filter_map(decode_multiaddr)
        .collect();

    Ok(MinerPeerInfo {
        peer_id,
        multiaddrs,
    })
}

fn decode_multiaddr(encoded: &str) -> Option<Multiaddr> {
    let bytes = STANDARD
        .decode(encoded)
        .inspect_err(|e| debug!("Invalid base64 multiaddr {encoded}: {e}"))
        .ok()?;

    Multiaddr::try_from(bytes)
        .inspect_err(|e| debug!("Invalid on-chain multiaddr {encoded}: {e}"))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_on_chain_multiaddr() {
        // f02846602 on mainnet, StateMinerInfo on 2026-12-14
        let multiaddr =
            decode_multiaddr("NRJta3QubG90dXMuZGVkeW4uaW8GAbveAw==").expect("valid multiaddr");

        assert_eq!(multiaddr.to_string(), "/dns/mkt.lotus.dedyn.io/tcp/443/wss");
    }

    #[test]
    fn skips_invalid_multiaddr() {
        assert!(decode_multiaddr("not base64!").is_none());
        assert!(decode_multiaddr("AAAA").is_none());
    }
}

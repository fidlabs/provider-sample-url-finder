use std::collections::{BTreeSet, HashSet};

use rand::seq::IndexedRandom;

use crate::{lotus_rpc::Claim, types::ClientId};

const PIECES_PER_TEST: usize = 100;

/// Context for testing a piece URL
#[derive(Debug, Clone)]
pub struct PieceTestContext {
    pub piece_cid: String,
    pub piece_size: Option<i64>,
    pub url: String,
}

/// A piece to test and its padded size.
#[derive(Debug, Clone, PartialEq)]
pub struct PieceSample {
    pub piece_cid: String,
    pub piece_size: Option<i64>,
}

/// The provider's active claims, fetched once per URL discovery run and
/// shared by the provider test and every client test.
pub struct ProviderPieces {
    claims: Vec<Claim>,
}

impl ProviderPieces {
    pub fn new(claims: Vec<Claim>) -> Self {
        Self { claims }
    }

    pub fn clients(&self) -> Vec<ClientId> {
        let client_ids: BTreeSet<u64> = self.claims.iter().map(|c| c.client_id).collect();

        client_ids
            .into_iter()
            .filter_map(|id| ClientId::new(id.to_string()).ok())
            .collect()
    }

    /// Up to 100 random distinct pieces, of one client when `client` is set.
    pub fn sample(&self, client: Option<&ClientId>) -> Vec<PieceSample> {
        let client_id = client.and_then(|c| c.as_str().parse::<u64>().ok());
        if client.is_some() && client_id.is_none() {
            return vec![];
        }

        // One piece is often claimed in several sectors; test it once.
        let mut seen = HashSet::new();
        let candidates: Vec<&Claim> = self
            .claims
            .iter()
            .filter(|c| client_id.is_none_or(|id| c.client_id == id))
            .filter(|c| seen.insert(c.piece_cid.as_str()))
            .collect();

        candidates
            .choose_multiple(&mut rand::rng(), PIECES_PER_TEST)
            .map(|c| PieceSample {
                piece_cid: c.piece_cid.clone(),
                piece_size: Some(c.piece_size),
            })
            .collect()
    }
}

/// Build test contexts for each endpoint × piece combination
pub fn build_piece_test_contexts(
    endpoints: Vec<String>,
    pieces: Vec<PieceSample>,
) -> Vec<PieceTestContext> {
    endpoints
        .iter()
        .flat_map(|endpoint| {
            let endpoint = endpoint.trim_end_matches('/');
            pieces.iter().map(move |piece| PieceTestContext {
                piece_cid: piece.piece_cid.clone(),
                piece_size: piece.piece_size,
                url: format!("{endpoint}/piece/{}", piece.piece_cid),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(client_id: u64, piece_cid: &str) -> Claim {
        Claim {
            client_id,
            piece_cid: piece_cid.to_string(),
            piece_size: 34_359_738_368,
        }
    }

    fn cids(samples: &[PieceSample]) -> BTreeSet<String> {
        samples.iter().map(|s| s.piece_cid.clone()).collect()
    }

    #[test]
    fn lists_each_client_once() {
        let pieces = ProviderPieces::new(vec![claim(2, "a"), claim(1, "b"), claim(2, "c")]);

        let clients: Vec<String> = pieces
            .clients()
            .iter()
            .map(|c| c.as_str().to_string())
            .collect();

        assert_eq!(clients, vec!["1", "2"]);
    }

    #[test]
    fn samples_only_the_clients_pieces() {
        let pieces = ProviderPieces::new(vec![claim(1, "a"), claim(2, "b"), claim(1, "c")]);
        let client = ClientId::new("1").unwrap();

        let sample = pieces.sample(Some(&client));

        assert_eq!(cids(&sample), BTreeSet::from(["a".into(), "c".into()]));
    }

    #[test]
    fn samples_each_piece_once_and_at_most_100() {
        let mut claims: Vec<Claim> = (0..150).map(|i| claim(1, &format!("cid-{i}"))).collect();
        claims.push(claim(2, "cid-0"));
        let pieces = ProviderPieces::new(claims);

        let sample = pieces.sample(None);

        assert_eq!(sample.len(), 100);
        assert_eq!(cids(&sample).len(), 100);
    }
}

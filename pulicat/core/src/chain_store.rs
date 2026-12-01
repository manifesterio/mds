//! The chain record in the meta store: one fixed key, read with `Get`, created with
//! `PutIfAbsent` and replaced with `PutIfVersion`.
//!
//! Two versions are involved. The backend's [`StoreVersion`] is an opaque token and is the only
//! thing the backend compares: a replace succeeds exactly when the token matches the stored one.
//! The [`ChainVersion`] inside the record is a counter that always grows by one per replace. It
//! lets a replica tell which of two chains it holds is newer (tokens have no order), and it is
//! what callers and checks report. [`StoredChain::replace_request`] only builds a replace whose
//! chain version is one above the chain it replaces, so the two cannot drift apart.
use crate::{
    Chain, DecodeError, StoreKey, StoreRequest, StoreValue, StoreVersion, Stored, decode_chain,
    encode_chain,
};

/// The key under which the chain record lives in the meta store.
pub fn chain_key() -> StoreKey {
    StoreKey::from_array(*b"chain")
}

/// Why a chain write could not be built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChainWriteError {
    /// The chain could not be encoded.
    Encode,
    /// The encoded chain does not fit in one stored value.
    TooLarge,
    /// The new chain's version is not exactly one above the chain it replaces.
    NotNext,
}

display_as_debug!(ChainWriteError);

/// A chain together with the backend version token it was read at or written with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredChain {
    chain: Chain,
    version: StoreVersion,
}

impl StoredChain {
    pub fn new(chain: Chain, version: StoreVersion) -> Self {
        Self { chain, version }
    }

    /// Decodes the record a `Get` returned.
    pub fn from_stored(stored: &Stored) -> Result<Self, DecodeError> {
        let chain = decode_chain(stored.value().as_bytes())?;
        Ok(Self::new(chain, stored.version().clone()))
    }

    pub fn chain(&self) -> &Chain {
        &self.chain
    }

    /// The token a replace must present.
    pub fn version(&self) -> &StoreVersion {
        &self.version
    }

    /// `PutIfVersion` that replaces this record with `next`, which must be the next chain version.
    pub fn replace_request(&self, next: &Chain) -> Result<StoreRequest, ChainWriteError> {
        if self.chain.version().next() != Some(next.version()) {
            return Err(ChainWriteError::NotNext);
        }
        Ok(StoreRequest::PutIfVersion {
            key: chain_key(),
            value: chain_value(next)?,
            expected: self.version.clone(),
        })
    }
}

/// `Get` of the chain record.
pub fn chain_get_request() -> StoreRequest {
    StoreRequest::Get { key: chain_key() }
}

/// `PutIfAbsent` that creates the record the first time. Exactly one creator wins.
pub fn chain_create_request(chain: &Chain) -> Result<StoreRequest, ChainWriteError> {
    Ok(StoreRequest::PutIfAbsent {
        key: chain_key(),
        value: chain_value(chain)?,
    })
}

fn chain_value(chain: &Chain) -> Result<StoreValue, ChainWriteError> {
    let bytes = encode_chain(chain).map_err(|_| ChainWriteError::Encode)?;
    StoreValue::try_from(bytes).map_err(|_| ChainWriteError::TooLarge)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LogPos, LogletConfig, TableName};

    fn cfg() -> LogletConfig {
        LogletConfig::Dynamo {
            table: TableName::try_from("log".to_string()).unwrap(),
        }
    }
    fn token() -> StoreVersion {
        StoreVersion::try_from(vec![1]).unwrap()
    }

    #[test]
    fn record_round_trips_with_its_token() {
        let chain = Chain::genesis(cfg());
        let stored = Stored::new(chain_key(), chain_value(&chain).unwrap(), token());
        let read = StoredChain::from_stored(&stored).unwrap();
        assert_eq!(read, StoredChain::new(chain, token()));
    }

    #[test]
    fn replace_must_be_the_next_version() {
        let first = StoredChain::new(Chain::genesis(cfg()), token());
        let next = first.chain().extended(cfg(), LogPos::new(3)).unwrap();
        assert!(first.replace_request(&next).is_ok());
        assert_eq!(
            first.replace_request(first.chain()),
            Err(ChainWriteError::NotNext)
        );
    }
}

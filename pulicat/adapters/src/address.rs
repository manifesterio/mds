//! Where a core `StoreKey` lives in a `DynamoDB` table or a `PostgreSQL` table.
//!
//! Every item has two string attributes: `pk` and `sk`. DynamoDB uses them as the partition key
//! and the sort key; PostgreSQL stores them as two text columns that together form the primary
//! key.
//!
//! | core key                                  | `pk`                            | `sk`                 |
//! |-------------------------------------------|---------------------------------|----------------------|
//! | `<loglet 20 digits>/<position 20 digits>` | `vt#<virtual table>#ll#<loglet>` | `<position 20 digits>` |
//! | `chain`                                   | `vt#<virtual table>#meta`       | `chain`              |
//!
//! `<loglet>` in the partition key is the 20-digit loglet id as it appears in the core key. Each
//! loglet of each virtual table is its own partition, and the zero-padded position makes string
//! order equal numeric order, so `sk >= from` within one partition is the "from this position
//! on" scan that `list_from` needs.
use pulicat_core::{StoreKey, VirtualTableId};

/// The two key attributes of one item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemAddress {
    pk: String,
    sk: String,
}

/// A core key that is neither a loglet slot key nor the chain key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyShapeError;

const CHAIN: &str = "chain";
const META_SUFFIX: &str = "#meta";
const LOGLET_MARK: &str = "#ll#";

/// Exactly 20 ASCII digits.
fn fixed(s: &str) -> bool {
    s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit())
}

impl ItemAddress {
    /// Maps `key` of virtual table `table` to its item address.
    pub fn of(table: &VirtualTableId, key: &StoreKey) -> Result<Self, KeyShapeError> {
        let text = std::str::from_utf8(key.as_bytes()).map_err(|_| KeyShapeError)?;
        let table = table.as_str();
        if text == CHAIN {
            return Ok(Self {
                pk: format!("vt#{table}{META_SUFFIX}"),
                sk: CHAIN.to_owned(),
            });
        }
        match text.split_once('/') {
            Some((id, pos)) if fixed(id) && fixed(pos) => Ok(Self {
                pk: format!("vt#{table}{LOGLET_MARK}{id}"),
                sk: pos.to_owned(),
            }),
            _ => Err(KeyShapeError),
        }
    }

    /// The address given by the two attribute values of a stored item.
    pub fn from_parts(pk: &str, sk: &str) -> Self {
        Self {
            pk: pk.to_owned(),
            sk: sk.to_owned(),
        }
    }

    /// The core key stored at this address, or `None` if the address does not come from `of`.
    pub fn key(&self) -> Option<StoreKey> {
        let text = if self.pk.ends_with(META_SUFFIX) {
            self.sk.clone()
        } else {
            let (_, id) = self.pk.rsplit_once(LOGLET_MARK)?;
            format!("{id}/{}", self.sk)
        };
        StoreKey::try_from(text.into_bytes()).ok()
    }

    pub fn pk(&self) -> &str {
        &self.pk
    }
    pub fn sk(&self) -> &str {
        &self.sk
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(s: &str) -> VirtualTableId {
        VirtualTableId::try_from(s.to_owned()).unwrap()
    }
    fn key(s: &str) -> StoreKey {
        StoreKey::try_from(s.as_bytes().to_vec()).unwrap()
    }
    const SLOT: &str = "00000000000000000007/00000000000000000042";

    #[test]
    fn slot_key_maps_to_loglet_partition() {
        let a = ItemAddress::of(&table("orders"), &key(SLOT)).unwrap();
        assert_eq!(a.pk(), "vt#orders#ll#00000000000000000007");
        assert_eq!(a.sk(), "00000000000000000042");
        assert_eq!(a.key(), Some(key(SLOT)));
    }

    #[test]
    fn chain_key_maps_to_meta_partition() {
        let a = ItemAddress::of(&table("orders"), &key("chain")).unwrap();
        assert_eq!((a.pk(), a.sk()), ("vt#orders#meta", "chain"));
        assert_eq!(a.key(), Some(key("chain")));
    }

    #[test]
    fn round_trips_through_stored_attributes() {
        for k in [SLOT, "chain", "18446744073709551615/00000000000000000000"] {
            let a = ItemAddress::of(&table("t-1"), &key(k)).unwrap();
            assert_eq!(ItemAddress::from_parts(a.pk(), a.sk()).key(), Some(key(k)));
        }
    }

    #[test]
    fn tables_and_loglets_get_distinct_addresses() {
        let other_loglet = "00000000000000000008/00000000000000000042";
        let a = ItemAddress::of(&table("a"), &key(SLOT)).unwrap();
        assert_ne!(a, ItemAddress::of(&table("b"), &key(SLOT)).unwrap());
        assert_ne!(
            a.pk(),
            ItemAddress::of(&table("a"), &key(other_loglet))
                .unwrap()
                .pk()
        );
        assert_ne!(
            a.pk(),
            ItemAddress::of(&table("a"), &key("chain")).unwrap().pk()
        );
    }

    #[test]
    fn malformed_keys_are_rejected() {
        for bad in [
            "",
            "Chain",
            "chain/",
            "/",
            "1/2",
            "00000000000000000007",
            "00000000000000000007/",
            "00000000000000000007/0000000000000000004",
            "00000000000000000007/000000000000000000420",
            "00000000000000000007/0000000000000000004x",
            "00000000000000000007/00000000000000000042/0",
            "0000000000000000000a/00000000000000000042",
            "+0000000000000000007/00000000000000000042",
        ] {
            if let Ok(k) = StoreKey::try_from(bad.as_bytes().to_vec()) {
                assert_eq!(
                    ItemAddress::of(&table("t"), &k),
                    Err(KeyShapeError),
                    "{bad}"
                );
            }
        }
        let non_utf8 = StoreKey::try_from(vec![0xff, 0xfe]).unwrap();
        assert_eq!(ItemAddress::of(&table("t"), &non_utf8), Err(KeyShapeError));
    }

    #[test]
    fn foreign_addresses_have_no_key() {
        assert_eq!(ItemAddress::from_parts("other", "x").key(), None);
    }
}

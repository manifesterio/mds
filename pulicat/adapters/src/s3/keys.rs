//! Where a core `StoreKey` lives in the bucket.
//!
//! | core key                                  | object key                                          |
//! |-------------------------------------------|-----------------------------------------------------|
//! | `<loglet 20 digits>/<position 20 digits>` | `<base>/ll:<loglet>/<position>`                      |
//! | `chain`                                   | `<base>/chain`                                       |
//!
//! `<base>` is the non-empty `/`-separated segments of the key prefix, then `vt:<virtual table>`,
//! joined by `/`. A prefix with a `.` or `..` segment is refused.
use object_store::path::Path;
use pulicat_core::{KeyPrefix, StoreKey, VirtualTableId};

/// The key prefix has a `.` or `..` segment, which no object key can contain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrefixUnusable;

impl std::fmt::Display for PrefixUnusable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the key prefix has a `.` or `..` segment")
    }
}

impl std::error::Error for PrefixUnusable {}

/// A core key that is neither a loglet slot key nor the chain key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct KeyShapeError;

/// What a core key addresses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    Chain,
    Slot { loglet: String, position: u64 },
}

/// Maps core keys to object keys under one base.
#[derive(Clone, Debug)]
pub(crate) struct ObjectKeys {
    base: Path,
}

const CHAIN: &str = "chain";

/// Exactly 20 ASCII digits.
fn fixed(s: &str) -> bool {
    s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit())
}

impl ObjectKeys {
    pub(crate) fn new(
        prefix: &KeyPrefix,
        virtual_table: &VirtualTableId,
    ) -> Result<Self, PrefixUnusable> {
        let mut base = prefix
            .as_str()
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        if !base.is_empty() {
            base.push('/');
        }
        base.push_str("vt:");
        base.push_str(virtual_table.as_str());
        // `Path::parse` keeps the text as it is (a `:` is not encoded) and refuses `.` and `..`.
        let base = Path::parse(base).map_err(|_| PrefixUnusable)?;
        Ok(Self { base })
    }

    /// What `key` addresses. A key of another shape is a bug of the caller.
    pub(crate) fn target(key: &StoreKey) -> Result<Target, KeyShapeError> {
        let text = std::str::from_utf8(key.as_bytes()).map_err(|_| KeyShapeError)?;
        if text == CHAIN {
            return Ok(Target::Chain);
        }
        match text.split_once('/') {
            Some((loglet, position)) if fixed(loglet) && fixed(position) => Ok(Target::Slot {
                loglet: loglet.to_owned(),
                position: position.parse().map_err(|_| KeyShapeError)?,
            }),
            _ => Err(KeyShapeError),
        }
    }

    pub(crate) fn chain(&self) -> Path {
        self.base.clone().join(CHAIN)
    }

    pub(crate) fn slot(&self, loglet: &str, position: u64) -> Path {
        self.base
            .clone()
            .join(format!("ll:{loglet}"))
            .join(format!("{position:020}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(prefix: &str) -> Result<ObjectKeys, PrefixUnusable> {
        ObjectKeys::new(
            &KeyPrefix::try_from(prefix.to_owned()).unwrap(),
            &VirtualTableId::try_from("orders".to_owned()).unwrap(),
        )
    }
    fn key(text: &str) -> StoreKey {
        StoreKey::try_from(text.as_bytes().to_vec()).unwrap()
    }
    const LL: &str = "00000000000000000007";
    const POS: &str = "00000000000000000042";

    /// The object key a core key lands on, as text.
    fn object_key(prefix: &str, core: &str) -> String {
        let keys = keys(prefix).unwrap();
        match ObjectKeys::target(&key(core)).unwrap() {
            Target::Chain => keys.chain().to_string(),
            Target::Slot { loglet, position } => keys.slot(&loglet, position).to_string(),
        }
    }

    #[test]
    fn the_documented_table() {
        let slot = format!("{LL}/{POS}");
        let cases = [
            (
                "logs",
                slot.as_str(),
                format!("logs/vt:orders/ll:{LL}/{POS}"),
            ),
            ("logs", "chain", "logs/vt:orders/chain".to_owned()),
            ("", "chain", "vt:orders/chain".to_owned()),
            ("a/b/", "chain", "a/b/vt:orders/chain".to_owned()),
            ("/a//b", "chain", "a/b/vt:orders/chain".to_owned()),
        ];
        for (prefix, core, want) in cases {
            assert_eq!(object_key(prefix, core), want, "{prefix:?} {core}");
        }
    }

    #[test]
    fn a_colon_is_not_encoded() {
        let path = ObjectKeys::new(
            &KeyPrefix::try_from("p".to_owned()).unwrap(),
            &VirtualTableId::try_from("t".to_owned()).unwrap(),
        )
        .unwrap()
        .chain();
        assert_eq!(path.as_ref(), "p/vt:t/chain");
    }

    #[test]
    fn dot_segments_are_unusable() {
        for prefix in ["a/../b", "..", ".", "a/./b", "../a"] {
            assert_eq!(keys(prefix).unwrap_err(), PrefixUnusable, "{prefix}");
        }
        assert!(keys("a.b/c..d/.hidden").is_ok());
    }

    #[test]
    fn targets() {
        assert_eq!(ObjectKeys::target(&key("chain")), Ok(Target::Chain));
        assert_eq!(
            ObjectKeys::target(&key(&format!("{LL}/{POS}"))),
            Ok(Target::Slot {
                loglet: LL.to_owned(),
                position: 42
            })
        );
    }

    #[test]
    fn other_shapes_are_refused() {
        for bad in [
            "",
            "chains",
            "7/42",
            &format!("{LL}/{POS}/x"),
            &format!("{LL}/{}", &POS[1..]),
            &format!("{LL}x/{POS}"),
            "00000000000000000001/99999999999999999999",
        ] {
            if bad.is_empty() {
                continue;
            }
            assert_eq!(ObjectKeys::target(&key(bad)), Err(KeyShapeError), "{bad}");
        }
    }

    #[test]
    fn the_last_position_has_a_path() {
        let path = keys("p").unwrap().slot(LL, u64::MAX);
        assert_eq!(
            path.to_string(),
            format!("p/vt:orders/ll:{LL}/{:020}", u64::MAX)
        );
    }
}

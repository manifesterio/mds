//! The version token shared by the adapters: the item's write counter as 8 big-endian bytes.
use pulicat_core::StoreVersion;

/// The version token for write counter `counter`: 8 big-endian bytes.
pub(crate) fn version_of(counter: u64) -> StoreVersion {
    StoreVersion::try_from(counter.to_be_bytes().to_vec()).expect("8 bytes is a valid version")
}

/// The write counter a version token stands for, or `None` if it is not one of ours.
pub(crate) fn counter_of(version: &StoreVersion) -> Option<u64> {
    version.as_bytes().try_into().ok().map(u64::from_be_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(bytes: &[u8]) -> StoreVersion {
        StoreVersion::try_from(bytes.to_vec()).unwrap()
    }

    #[test]
    fn version_is_eight_big_endian_bytes() {
        assert_eq!(version_of(1).as_bytes(), [0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(version_of(258).as_bytes(), [0, 0, 0, 0, 0, 0, 1, 2]);
        for c in [1, 2, 255, 256, u64::MAX] {
            assert_eq!(counter_of(&version_of(c)), Some(c));
        }
    }

    #[test]
    fn foreign_version_tokens_are_not_counters() {
        assert_eq!(counter_of(&version(b"x")), None);
        assert_eq!(counter_of(&version(&[0; 7])), None);
        assert_eq!(counter_of(&version(&[0; 9])), None);
    }
}

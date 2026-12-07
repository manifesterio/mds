//! Seeded random names for topics and groups, so that a failure can be repeated.

/// A source of names. The same seed gives the same names.
#[derive(Debug, Clone)]
pub struct Names {
    seed: u64,
    state: u64,
}

impl Names {
    #[must_use]
    pub fn new(seed: u64) -> Names {
        Names { seed, state: seed }
    }

    /// The seed that reproduces these names.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The next random number (splitmix64).
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A topic name: `conf-<slug>-<12 hex digits>`.
    pub fn topic(&mut self, slug: &str) -> String {
        format!("conf-{slug}-{:012x}", self.next_u64() & 0xFFFF_FFFF_FFFF)
    }

    /// A group name, made like a topic name.
    pub fn group(&mut self, slug: &str) -> String {
        self.topic(slug)
    }
}

#[cfg(test)]
mod tests {
    use super::Names;

    #[test]
    fn the_same_seed_gives_the_same_names() {
        let mut a = Names::new(7);
        let mut b = Names::new(7);
        assert_eq!(a.topic("fetch"), b.topic("fetch"));
        assert_eq!(a.group("g"), b.group("g"));
    }

    #[test]
    fn names_have_the_documented_shape_and_differ() {
        let mut names = Names::new(1);
        let first = names.topic("fetch");
        let second = names.topic("fetch");
        assert_ne!(first, second);
        let Some(hex) = first.strip_prefix("conf-fetch-") else {
            panic!("expected a name starting with conf-fetch-, got {first}");
        };
        assert_eq!(hex.len(), 12, "expected 12 hex digits in {first}");
        assert!(
            hex.bytes().all(|b| b.is_ascii_hexdigit()),
            "not hex: {first}"
        );
    }
}

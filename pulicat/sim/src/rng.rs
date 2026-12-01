//! Seeded pseudo-random numbers: xoshiro256** with a splitmix64 seeder.

/// Deterministic generator. Equal seeds give equal streams on every platform.
#[derive(Clone, Debug)]
pub struct Rng {
    s0: u64,
    s1: u64,
    s2: u64,
    s3: u64,
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A seed for an independent stream, derived from `seed` with splitmix64.
pub fn sub_seed(seed: u64) -> u64 {
    let mut x = seed;
    splitmix64(&mut x)
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        let mut x = seed;
        Self {
            s0: splitmix64(&mut x),
            s1: splitmix64(&mut x),
            s2: splitmix64(&mut x),
            s3: splitmix64(&mut x),
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let out = self.s1.wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.s1 << 17;
        self.s2 ^= self.s0;
        self.s3 ^= self.s1;
        self.s1 ^= self.s2;
        self.s0 ^= self.s3;
        self.s2 ^= t;
        self.s3 = self.s3.rotate_left(45);
        out
    }

    /// Uniform value in `0..n` without modulo bias (Lemire's method). `below(0)` returns 0,
    /// because the range is empty and callers use the result as an offset.
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        let (mut hi, mut lo) = self.widening_mul(n);
        if lo < n {
            let threshold = n.wrapping_neg().checked_rem(n).unwrap_or(0);
            while lo < threshold {
                (hi, lo) = self.widening_mul(n);
            }
        }
        hi
    }

    /// High and low halves of `next_u64() * n`.
    fn widening_mul(&mut self, n: u64) -> (u64, u64) {
        let m = u128::from(self.next_u64()).wrapping_mul(u128::from(n));
        (
            u64::try_from(m >> 64).unwrap_or(0),
            u64::try_from(m & u128::from(u64::MAX)).unwrap_or(0),
        )
    }

    /// True with probability `ppm` parts per million; `1_000_000` or more is always true.
    pub fn chance(&mut self, ppm: u32) -> bool {
        self.below(1_000_000) < u64::from(ppm)
    }

    /// Uniform value in `lo..=hi`. If `lo > hi` it returns `lo`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        let Some(span) = hi.checked_sub(lo) else {
            return lo;
        };
        match span.checked_add(1) {
            Some(n) => lo.wrapping_add(self.below(n)),
            None => self.next_u64(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_answer_seed_zero() {
        let mut r = Rng::new(0);
        let got = [r.next_u64(), r.next_u64(), r.next_u64(), r.next_u64()];
        assert_eq!(
            got,
            [
                0x99ec_5f36_cb75_f2b4,
                0xbf6e_1f78_4956_452a,
                0x1a5f_849d_4933_e6e0,
                0x6aa5_94f1_262d_2d2c
            ]
        );
    }

    #[test]
    fn below_stays_in_range() {
        let mut r = Rng::new(7);
        for n in [1, 2, 3, 10, 1000, u64::MAX] {
            for _ in 0..1000 {
                assert!(r.below(n) < n);
            }
        }
        assert_eq!(r.below(0), 0);
    }

    #[test]
    fn range_and_chance_bounds() {
        let mut r = Rng::new(9);
        for _ in 0..1000 {
            assert!((5..=8).contains(&r.range(5, 8)));
            assert!(!r.chance(0));
            assert!(r.chance(1_000_000));
        }
        assert_eq!(r.range(4, 3), 4);
        let _ = r.range(0, u64::MAX);
    }

    #[test]
    fn equal_seeds_equal_streams() {
        let (mut a, mut b, mut c) = (Rng::new(42), Rng::new(42), Rng::new(43));
        let mut differs = false;
        for _ in 0..100 {
            let x = a.next_u64();
            assert_eq!(x, b.next_u64());
            differs |= x != c.next_u64();
        }
        assert!(differs);
    }
}

//! Private macros that stamp out the repetitive newtype boilerplate.

/// `Copy` newtype over a plain value: `new` (raw in) and `get` (raw out) only.
macro_rules! newtype {
    ($(#[$m:meta])* $name:ident($raw:ty)) => {
        $(#[$m])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
        pub struct $name($raw);
        impl $name {
            pub const fn new(raw: $raw) -> Self { Self(raw) }
            pub const fn get(self) -> $raw { self.0 }
        }
    };
}

/// Byte string whose length must lie in `min..=max`; built only via `TryFrom<Vec<u8>>`.
macro_rules! bounded_bytes {
    ($(#[$m:meta])* $name:ident, $min:expr, $max:expr) => {
        $(#[$m])*
        #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
        #[serde(try_from = "Vec<u8>")]
        pub struct $name(Vec<u8>);
        impl TryFrom<Vec<u8>> for $name {
            type Error = $crate::BoundsError;
            fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
                $crate::check_len(bytes.len(), $min, $max)?;
                Ok(Self(bytes))
            }
        }
        impl $name {
            /// The largest length allowed, in bytes.
            pub const MAX_LEN: usize = $max;
            pub fn as_bytes(&self) -> &[u8] { &self.0 }
        }
        /// Short values are shown in hex. A long one is shown as its length and a 64-bit digest of
        /// its bytes, so printing a large entry stays cheap and two different values still differ.
        impl core::fmt::Debug for $name {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                use core::fmt::Write;
                f.write_str(stringify!($name))?;
                if self.0.len() > 32 {
                    let digest = self.0.chunks(8).fold(0xcbf2_9ce4_8422_2325_u64, |h, c| {
                        let mut word = [0_u8; 8];
                        word.iter_mut().zip(c).for_each(|(w, b)| *w = *b);
                        (h ^ u64::from_le_bytes(word)).wrapping_mul(0x0000_0100_0000_01b3)
                    });
                    return write!(f, "(len {} digest {digest:016x})", self.0.len());
                }
                f.write_char('(')?;
                for b in &self.0 {
                    write!(f, "{b:02x}")?;
                }
                f.write_char(')')
            }
        }
    };
}

/// Validated name: length in `min..=max` and every char accepted by `ok`.
macro_rules! name {
    ($(#[$m:meta])* $name:ident, $min:expr, $max:expr, $ok:expr) => {
        $(#[$m])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);
        impl TryFrom<String> for $name {
            type Error = $crate::NameError;
            fn try_from(s: String) -> Result<Self, Self::Error> {
                $crate::check_len(s.len(), $min, $max)?;
                let ok: fn(char) -> bool = $ok;
                if s.chars().all(ok) { Ok(Self(s)) } else { Err($crate::NameError::BadChar) }
            }
        }
        impl $name {
            pub fn as_str(&self) -> &str { &self.0 }
        }
    };
}

/// `Display` for error enums, reusing `Debug`; serde needs it to report failed validation.
macro_rules! display_as_debug {
    ($($t:ty),*) => {$(
        impl core::fmt::Display for $t {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                core::fmt::Debug::fmt(self, f)
            }
        }
    )*};
}

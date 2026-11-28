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
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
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
            pub fn as_bytes(&self) -> &[u8] { &self.0 }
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

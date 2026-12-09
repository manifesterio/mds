//! Bounded data and validated names. Bounds are checked once, at construction.

/// A length bound was violated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundsError {
    Empty,
    TooLong,
}

/// A name was out of bounds or contained a disallowed character.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameError {
    Bounds(BoundsError),
    BadChar,
}

display_as_debug!(BoundsError, NameError);

impl From<BoundsError> for NameError {
    fn from(e: BoundsError) -> Self {
        Self::Bounds(e)
    }
}

pub(crate) fn check_len(len: usize, min: usize, max: usize) -> Result<(), BoundsError> {
    if len < min {
        Err(BoundsError::Empty)
    } else if len > max {
        Err(BoundsError::TooLong)
    } else {
        Ok(())
    }
}

bounded_bytes!(
    /// A user key: 1..=1024 bytes. Not interchangeable with [`Value`].
    ///
    /// ```
    /// use pulicat_core::Key;
    /// assert!(Key::try_from(b"k".to_vec()).is_ok());
    /// assert!(Key::try_from(vec![]).is_err());
    /// ```
    ///
    /// Fields are private, so a `Key` cannot be built by struct literal:
    /// ```compile_fail
    /// use pulicat_core::Key;
    /// let _ = Key(vec![]);
    /// ```
    ///
    /// A `Value` is not a `Key`:
    /// ```compile_fail
    /// use pulicat_core::{Key, Value};
    /// fn takes_key(_: Key) {}
    /// takes_key(Value::try_from(vec![1]).unwrap());
    /// ```
    Key, 1, 1024
);
bounded_bytes!(
    /// A user value: 0..=65536 bytes.
    Value, 0, 64 * 1024
);

impl Value {
    /// A value from a fixed-size array. The length is checked when the code is compiled.
    pub(crate) fn from_array<const N: usize>(bytes: [u8; N]) -> Self {
        const { assert!(N <= Self::MAX_LEN) };
        Self(bytes.to_vec())
    }
}

name!(
    /// Names a virtual table; appears in Dynamo partition keys `vt#<id>#ll#<LogletId>`.
    VirtualTableId, 1, 64, |c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'
);
name!(
    /// S3 bucket name (3..=63 of `[a-z0-9.-]`).
    BucketName, 3, 63, |c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '-'
);
name!(
    /// Object-key prefix inside a bucket (0..=512 of `[A-Za-z0-9/_.-]`).
    KeyPrefix, 0, 512, |c| c.is_ascii_alphanumeric() || "/_.-".contains(c)
);
name!(
    /// Dynamo / Postgres table name (1..=255 of `[A-Za-z0-9_.-]`).
    TableName, 1, 255, |c| c.is_ascii_alphanumeric() || "_.-".contains(c)
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_bounds() {
        assert_eq!(Key::try_from(vec![]), Err(BoundsError::Empty));
        assert!(Key::try_from(vec![0; 1024]).is_ok());
        assert_eq!(Key::try_from(vec![0; 1025]), Err(BoundsError::TooLong));
    }

    #[test]
    fn value_bounds() {
        assert!(Value::try_from(vec![]).is_ok());
        assert!(Value::try_from(vec![0; 65536]).is_ok());
        assert_eq!(Value::try_from(vec![0; 65537]), Err(BoundsError::TooLong));
    }

    #[test]
    fn names() {
        assert!(VirtualTableId::try_from("orders-1".to_string()).is_ok());
        assert_eq!(
            VirtualTableId::try_from(String::new()),
            Err(NameError::Bounds(BoundsError::Empty))
        );
        assert_eq!(
            VirtualTableId::try_from("A".to_string()),
            Err(NameError::BadChar)
        );
        assert_eq!(
            VirtualTableId::try_from("a#b".to_string()),
            Err(NameError::BadChar)
        );
        assert!(KeyPrefix::try_from(String::new()).is_ok());
    }
}

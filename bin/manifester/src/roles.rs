//! The roles one process can run.

/// Which roles a process runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roles {
    /// Run the pulicat servers, one for each virtual table.
    pub pulicat: bool,
    /// Run a broker.
    pub broker: bool,
}

/// A role list that does not parse. The text names the offending part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RolesError(String);

impl std::fmt::Display for RolesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RolesError {}

impl Roles {
    /// Parses a comma-separated list of `broker` and `pulicat`. Refuses an empty list, an
    /// empty or unknown name, and a name given twice.
    pub fn parse(text: &str) -> Result<Self, RolesError> {
        let mut roles = Self {
            pulicat: false,
            broker: false,
        };
        for part in text.split(',') {
            let seen = match part.trim() {
                "pulicat" => &mut roles.pulicat,
                "broker" => &mut roles.broker,
                "" => {
                    return Err(RolesError(format!(
                        "empty role in {text:?}; expected broker, pulicat or both"
                    )));
                }
                other => {
                    return Err(RolesError(format!(
                        "unknown role {other:?}; expected broker or pulicat"
                    )));
                }
            };
            if *seen {
                return Err(RolesError(format!("duplicate role {:?}", part.trim())));
            }
            *seen = true;
        }
        Ok(roles)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_each_combination() {
        let both = Roles::parse("broker,pulicat").unwrap();
        assert!(both.pulicat && both.broker);
        let flipped = Roles::parse("pulicat,broker").unwrap();
        assert_eq!(both, flipped);
        let pulicat = Roles::parse("pulicat").unwrap();
        assert!(pulicat.pulicat && !pulicat.broker);
        let broker = Roles::parse("broker").unwrap();
        assert!(!broker.pulicat && broker.broker);
    }

    #[test]
    fn refuses_empty_input() {
        assert!(Roles::parse("").is_err());
        assert!(Roles::parse("pulicat,").is_err());
        assert!(Roles::parse(",broker").is_err());
    }

    #[test]
    fn names_an_unknown_role() {
        let err = Roles::parse("pulicat,bogus").unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn the_old_role_name_is_unknown() {
        let err = Roles::parse("controller").unwrap_err();
        assert!(err.to_string().contains("controller"), "{err}");
    }

    #[test]
    fn names_a_duplicate_role() {
        let err = Roles::parse("broker,broker").unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
        assert!(err.to_string().contains("broker"), "{err}");
    }
}

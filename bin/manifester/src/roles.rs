//! The roles one process can run.

/// Which roles a process runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roles {
    /// Run the controller (and the pulicat store it uses).
    pub controller: bool,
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
    /// Parses a comma-separated list of `controller` and `broker`. Refuses an empty list, an
    /// empty or unknown name, and a name given twice.
    pub fn parse(text: &str) -> Result<Self, RolesError> {
        let mut roles = Self {
            controller: false,
            broker: false,
        };
        for part in text.split(',') {
            let seen = match part.trim() {
                "controller" => &mut roles.controller,
                "broker" => &mut roles.broker,
                "" => {
                    return Err(RolesError(format!(
                        "empty role in {text:?}; expected controller, broker or both"
                    )));
                }
                other => {
                    return Err(RolesError(format!(
                        "unknown role {other:?}; expected controller or broker"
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
        let both = Roles::parse("controller,broker").unwrap();
        assert!(both.controller && both.broker);
        let flipped = Roles::parse("broker,controller").unwrap();
        assert_eq!(both, flipped);
        let controller = Roles::parse("controller").unwrap();
        assert!(controller.controller && !controller.broker);
        let broker = Roles::parse("broker").unwrap();
        assert!(!broker.controller && broker.broker);
    }

    #[test]
    fn refuses_empty_input() {
        assert!(Roles::parse("").is_err());
        assert!(Roles::parse("controller,").is_err());
        assert!(Roles::parse(",broker").is_err());
    }

    #[test]
    fn names_an_unknown_role() {
        let err = Roles::parse("controller,bogus").unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn names_a_duplicate_role() {
        let err = Roles::parse("broker,broker").unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
        assert!(err.to_string().contains("broker"), "{err}");
    }
}

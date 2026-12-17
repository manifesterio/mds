//! Process configuration. [`Config`] can be built in code or read from environment variables with
//! [`Config::from_env`].
//!
//! | variable                | meaning                                                         | default            |
//! |-------------------------|-----------------------------------------------------------------|--------------------|
//! | `MANIFESTER_ROLES`      | `controller`, `broker` or `controller,broker`                   | `controller,broker`|
//! | `MDS_CONTROLLER_LISTEN` | controller role: address of the controller service              | `0.0.0.0:9093`     |
//! | `MDS_BROKER_ID`         | broker role: this broker's id                                   | `0`                |
//! | `MDS_CONTROLLER_ADDR`   | broker role: `host:port` of the controller; required when the process runs no controller, ignored otherwise | -  |
//! | `MANIFESTER_METRICS_LISTEN` | controller role: address of the metrics endpoint; read by `manifester serve` | `127.0.0.1:9464` |
//!
//! The controller role also reads the `PULICAT_*` variables of `pulicat_server::config::Config`.
use crate::roles::Roles;
use pulicat_server::config::Config as PulicatConfig;
use std::net::SocketAddr;
use std::time::Duration;

/// How long the controller waits for pulicat to answer before it gives up starting.
const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(30);

/// The controller role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControllerConfig {
    /// The pulicat store the controller runs on, served inside this process.
    pub pulicat: PulicatConfig,
    /// Where the controller service listens (port 0 picks a free port).
    pub listen: SocketAddr,
    /// How long to wait for pulicat to answer.
    pub ready_timeout: Duration,
}

/// The broker role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerConfig {
    /// This broker's id.
    pub broker_id: u64,
    /// `host:port` of the controller. Needed when the process runs no controller; a co-located
    /// controller's bound address is used instead.
    pub controller_addr: Option<String>,
}

/// What a process runs: the controller, a broker, or both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The controller role, if this process runs it.
    pub controller: Option<ControllerConfig>,
    /// The broker role, if this process runs it.
    pub broker: Option<BrokerConfig>,
}

/// A variable that is missing or does not parse, or a configuration that cannot run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    /// The variable at fault.
    pub variable: String,
    /// What is wrong with it.
    pub problem: String,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.variable, self.problem)
    }
}

impl std::error::Error for ConfigError {}

fn error(variable: &str, problem: impl std::fmt::Display) -> ConfigError {
    ConfigError {
        variable: variable.to_owned(),
        problem: problem.to_string(),
    }
}

impl ControllerConfig {
    /// A controller role with the default readiness timeout.
    pub fn new(pulicat: PulicatConfig, listen: SocketAddr) -> Self {
        Self {
            pulicat,
            listen,
            ready_timeout: DEFAULT_READY_TIMEOUT,
        }
    }
}

impl BrokerConfig {
    /// A broker role.
    pub fn new(broker_id: u64, controller_addr: Option<String>) -> Self {
        Self {
            broker_id,
            controller_addr,
        }
    }
}

impl Config {
    /// A configuration from its roles. Check it with [`Config::validate`].
    pub fn new(controller: Option<ControllerConfig>, broker: Option<BrokerConfig>) -> Self {
        Self { controller, broker }
    }

    /// Refuses a configuration that runs no role, or a broker with no controller to reach.
    pub fn validate(&self) -> Result<(), ConfigError> {
        match (&self.controller, &self.broker) {
            (None, None) => Err(error("MANIFESTER_ROLES", "no role to run")),
            (None, Some(broker)) if broker.controller_addr.is_none() => Err(error(
                "MDS_CONTROLLER_ADDR",
                "is not set; a broker without a controller in this process needs it",
            )),
            _ => Ok(()),
        }
    }

    /// Reads the variables above from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// The same, from any lookup, so tests need not touch the environment.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let roles = Roles::parse(
            &get("MANIFESTER_ROLES").unwrap_or_else(|| "controller,broker".to_owned()),
        )
        .map_err(|e| error("MANIFESTER_ROLES", e))?;
        let controller = if roles.controller {
            let pulicat =
                PulicatConfig::from_lookup(&get).map_err(|e| error(e.variable, e.problem))?;
            let listen = get("MDS_CONTROLLER_LISTEN").unwrap_or_else(|| "0.0.0.0:9093".to_owned());
            let listen = listen
                .parse()
                .map_err(|e| error("MDS_CONTROLLER_LISTEN", e))?;
            Some(ControllerConfig::new(pulicat, listen))
        } else {
            None
        };
        let broker = if roles.broker {
            let broker_id = get("MDS_BROKER_ID")
                .map_or(Ok(0), |id| id.parse())
                .map_err(|e| error("MDS_BROKER_ID", e))?;
            Some(BrokerConfig::new(broker_id, get("MDS_CONTROLLER_ADDR")))
        } else {
            None
        };
        let config = Self::new(controller, broker);
        config.validate()?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
    }

    const PULICAT: [(&str, &str); 3] = [
        ("PULICAT_VIRTUAL_TABLE", "orders"),
        ("PULICAT_META_TABLE", "meta"),
        ("PULICAT_LOGLET_TABLE", "log-a"),
    ];

    fn with_pulicat(extra: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let all: Vec<(&str, &str)> = PULICAT.iter().chain(extra).copied().collect();
        lookup(&all)
    }

    #[test]
    fn both_roles_by_default() {
        let config = Config::from_lookup(with_pulicat(&[])).unwrap();
        let controller = config.controller.unwrap();
        assert_eq!(controller.listen, "0.0.0.0:9093".parse().unwrap());
        let broker = config.broker.unwrap();
        assert_eq!(broker.broker_id, 0);
        assert_eq!(broker.controller_addr, None);
    }

    #[test]
    fn controller_only_ignores_broker_variables() {
        let config = Config::from_lookup(with_pulicat(&[
            ("MANIFESTER_ROLES", "controller"),
            ("MDS_BROKER_ID", "not a number"),
            ("MDS_CONTROLLER_LISTEN", "127.0.0.1:0"),
        ]))
        .unwrap();
        assert!(config.broker.is_none());
        assert_eq!(
            config.controller.unwrap().listen,
            "127.0.0.1:0".parse().unwrap()
        );
    }

    #[test]
    fn broker_only_needs_the_controller_address() {
        let err = Config::from_lookup(lookup(&[("MANIFESTER_ROLES", "broker")])).unwrap_err();
        assert_eq!(err.variable, "MDS_CONTROLLER_ADDR");
        let config = Config::from_lookup(lookup(&[
            ("MANIFESTER_ROLES", "broker"),
            ("MDS_BROKER_ID", "7"),
            ("MDS_CONTROLLER_ADDR", "controller:9093"),
        ]))
        .unwrap();
        assert!(config.controller.is_none());
        let broker = config.broker.unwrap();
        assert_eq!(broker.broker_id, 7);
        assert_eq!(broker.controller_addr.as_deref(), Some("controller:9093"));
    }

    #[test]
    fn errors_name_the_variable() {
        let bad = |extra: &[(&str, &str)]| Config::from_lookup(with_pulicat(extra)).unwrap_err();
        assert_eq!(
            bad(&[("MANIFESTER_ROLES", "bogus")]).variable,
            "MANIFESTER_ROLES"
        );
        assert_eq!(bad(&[("MDS_BROKER_ID", "x")]).variable, "MDS_BROKER_ID");
        assert_eq!(
            bad(&[("MDS_CONTROLLER_LISTEN", "nowhere")]).variable,
            "MDS_CONTROLLER_LISTEN"
        );
        let missing = Config::from_lookup(lookup(&[])).unwrap_err();
        assert_eq!(missing.variable, "PULICAT_VIRTUAL_TABLE");
    }

    #[test]
    fn a_configuration_with_no_role_is_refused() {
        let err = Config::new(None, None).validate().unwrap_err();
        assert_eq!(err.variable, "MANIFESTER_ROLES");
    }
}

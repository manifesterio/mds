//! The `manifester` command.
//!
//! `manifester serve [--roles=broker,pulicat]` runs the roles named by `--roles` or, without
//! the flag, `MANIFESTER_ROLES` (default both), configured from the environment (see
//! `manifester::config`). `--tls-cert=`, `--tls-key=` and `--tls-key-passphrase-file=` name the
//! broker's TLS files. A flag overrides its variable.
//!
//! It logs through `tracing` to standard error, filtered by `RUST_LOG` (default `info`), and runs
//! until Ctrl-C or SIGTERM, then stops cleanly. If one of its pulicat servers or its broker can no
//! longer serve, it exits with code 1 without a graceful stop, so a supervisor can restart it.
//!
//! It serves the metrics of its roles in the Prometheus text format over HTTP on
//! `MANIFESTER_METRICS_LISTEN` (default `127.0.0.1:9464`); `docs/pulicat/operations.md` lists
//! pulicat's. A broker and a pulicat process on one host need different addresses.
use manifester::{Config, ConfigError, Roles, start};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use pulicat_server::telemetry::SECONDS_BUCKETS;
use std::future::Future;
use std::net::SocketAddr;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};

const USAGE: &str = "usage: manifester serve [--roles=broker,pulicat] [--tls-cert=FILE] [--tls-key=FILE] \
[--tls-key-passphrase-file=FILE]\n\
commands:\n  \
serve   run the roles in --roles (default: MANIFESTER_ROLES, else broker,pulicat)\n";

/// Sends the process's `tracing` events to standard error, filtered by `RUST_LOG` (default `info`).
fn install_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .with_env_filter(filter)
        .init();
}

/// Serves the metrics recorded from now on over HTTP on `MANIFESTER_METRICS_LISTEN`.
fn install_metrics() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listen: SocketAddr = std::env::var("MANIFESTER_METRICS_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:9464".to_owned())
        .parse()
        .map_err(|e| format!("MANIFESTER_METRICS_LISTEN: {e}"))?;
    PrometheusBuilder::new()
        .with_http_listener(listen)
        .set_buckets_for_metric(Matcher::Suffix("_seconds".to_owned()), SECONDS_BUCKETS)?
        .install()
        .map_err(|e| format!("MANIFESTER_METRICS_LISTEN {listen}: {e}"))?;
    tracing::info!(%listen, "serving metrics");
    Ok(())
}

/// Each flag of `manifester serve`, and the variable it overrides.
const FLAGS: [(&str, &str); 4] = [
    ("--roles=", "MANIFESTER_ROLES"),
    ("--tls-cert=", "MDS_KAFKA_TLS_CERT"),
    ("--tls-key=", "MDS_KAFKA_TLS_KEY"),
    (
        "--tls-key-passphrase-file=",
        "MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE",
    ),
];

/// Each flag that was given, under the name of the variable it overrides.
type Flags = Vec<(&'static str, String)>;

/// The configuration of `env`, in which a flag takes the place of its variable.
fn configure(flags: &Flags, env: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
    Config::from_lookup(|name| {
        let flag = flags.iter().find(|(variable, _)| *variable == name);
        flag.map(|(_, value)| value.clone()).or_else(|| env(name))
    })
}

async fn serve_command(flags: Flags) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    install_logging();
    let config = configure(&flags, |name| std::env::var(name).ok())?;
    install_metrics()?;
    let mut running = start(config).await?;
    let cluster_id = running.cluster().map(|cluster| cluster.cluster_id.as_str());
    tracing::info!(kafka = ?running.kafka_addr(), cluster_id, "running");
    let shutdown = shutdown_signal()?;
    tokio::select! {
        () = shutdown => {}
        error = running.failed() => return Err(error),
    }
    tracing::info!("shutting down");
    running.stop().await;
    Ok(())
}

/// Waits for Ctrl-C or SIGTERM. The SIGTERM handler is installed before this returns, so a signal
/// sent after the call is not lost.
fn shutdown_signal() -> std::io::Result<impl Future<Output = ()>> {
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// The flags of `manifester serve`, or `Err` with the message to print when the arguments are
/// wrong: an unknown flag, one given twice and one with an empty value are.
fn parse_args(args: &[String]) -> Result<Flags, String> {
    let usage = || USAGE.to_owned();
    let [_, serve, given @ ..] = args else {
        return Err(usage());
    };
    if serve != "serve" {
        return Err(usage());
    }
    let mut flags = Flags::new();
    for flag in given {
        let mut known = FLAGS.iter();
        let (variable, value) = known
            .find_map(|(prefix, variable)| Some((*variable, flag.strip_prefix(prefix)?)))
            .filter(|(variable, value)| {
                !value.is_empty() && flags.iter().all(|(set, _)| set != variable)
            })
            .ok_or_else(usage)?;
        if variable == "MANIFESTER_ROLES" {
            Roles::parse(value).map_err(|e| format!("--roles: {e}\n"))?;
        }
        flags.push((variable, value.to_owned()));
    }
    Ok(flags)
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let flags = match parse_args(&args) {
        Ok(flags) => flags,
        Err(message) => {
            eprint!("{message}");
            return ExitCode::from(2);
        }
    };
    match serve_command(flags).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mds_kafka_broker_server::config::TlsFiles;

    fn args(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|p| (*p).to_owned()).collect()
    }

    #[tokio::test]
    async fn sigterm_ends_the_wait() {
        let signalled = shutdown_signal().unwrap();
        let pid = std::process::id().to_string();
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(sent.success(), "kill -TERM {pid}: {sent}");
        let waited = tokio::time::timeout(std::time::Duration::from_secs(5), signalled).await;
        assert!(waited.is_ok(), "SIGTERM did not end the wait within 5 s");
    }

    #[test]
    fn serve_with_and_without_roles() {
        assert_eq!(parse_args(&args(&["manifester", "serve"])), Ok(vec![]));
        assert_eq!(
            parse_args(&args(&["manifester", "serve", "--roles=broker"])),
            Ok(vec![("MANIFESTER_ROLES", "broker".to_owned())])
        );
    }

    /// What a broker reads of TLS from `manifester serve --roles=broker` with `flags`, in an
    /// environment that also has `vars`; or the variable that is wrong.
    fn tls_of(flags: &[&str], vars: &[(&str, &str)]) -> Result<Option<TlsFiles>, String> {
        let line = [&["manifester", "serve", "--roles=broker"][..], flags].concat();
        tls_of_line(&line, vars)
    }

    fn tls_of_line(line: &[&str], vars: &[(&str, &str)]) -> Result<Option<TlsFiles>, String> {
        let flags = parse_args(&args(line))?;
        let broker = [
            ("MDS_CLUSTER_ADDR", "pulicat:50051"),
            ("MDS_GROUPS_ADDR", "pulicat:50053"),
            ("MDS_S3_BUCKET", "files"),
        ];
        let vars = [&broker[..], vars].concat();
        let env = |name: &str| {
            let var = vars.iter().find(|(var, _)| *var == name);
            var.map(|(_, value)| (*value).to_owned())
        };
        let config = configure(&flags, env).map_err(|e| e.variable)?;
        Ok(config.broker.expect("a broker").broker.tls)
    }

    fn files(cert: &str, key: &str, passphrase: Option<&str>) -> TlsFiles {
        TlsFiles {
            cert: cert.into(),
            key: key.into(),
            key_passphrase: passphrase.map(Into::into),
        }
    }

    const VARS: [(&str, &str); 2] = [("MDS_KAFKA_TLS_CERT", "x"), ("MDS_KAFKA_TLS_KEY", "y")];

    #[test]
    fn the_tls_flags_name_the_files() {
        let tls = tls_of(&["--tls-cert=a", "--tls-key=b"], &[]);
        assert_eq!(tls, Ok(Some(files("a", "b", None))));
    }

    #[test]
    fn a_tls_flag_overrides_its_variable() {
        let one = tls_of(&["--tls-cert=a"], &VARS);
        assert_eq!(one, Ok(Some(files("a", "y", None))));
        let vars = [VARS[0], VARS[1], ("MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE", "q")];
        assert_eq!(tls_of(&[], &vars), Ok(Some(files("x", "y", Some("q")))));
        let passphrase = tls_of(&["--tls-key-passphrase-file=p"], &vars);
        assert_eq!(passphrase, Ok(Some(files("x", "y", Some("p")))));
    }

    #[test]
    fn a_certificate_flag_needs_a_key() {
        let missing = Err("MDS_KAFKA_TLS_KEY".to_owned());
        assert_eq!(tls_of(&["--tls-cert=a"], &[]), missing);
    }

    #[test]
    fn flags_come_in_any_order() {
        let (roles, cert, key) = ("--roles=broker", "--tls-cert=a", "--tls-key=b");
        for flags in [[roles, cert, key], [key, cert, roles], [cert, roles, key]] {
            let line = [&["manifester", "serve"][..], &flags].concat();
            let tls = tls_of_line(&line, &[]);
            assert_eq!(tls, Ok(Some(files("a", "b", None))), "{flags:?}");
        }
    }

    #[test]
    fn an_unknown_a_repeated_and_an_empty_flag_are_usage() {
        for bad in [
            &["--tls-ca=a"][..],
            &["--tls-cert=a", "--tls-cert=a"],
            &["--tls-key=b", "--roles=broker", "--tls-key=c"],
            &["--roles=broker", "--roles=broker"],
            &["--tls-cert="],
            &["--tls-key="],
            &["--tls-key-passphrase-file="],
            &["--roles="],
            &["--tls-cert", "a"],
        ] {
            let line = [&["manifester", "serve"][..], bad].concat();
            assert_eq!(parse_args(&args(&line)), Err(USAGE.to_owned()), "{bad:?}");
        }
    }

    #[test]
    fn anything_else_is_usage() {
        for bad in [
            &["manifester"][..],
            &["manifester", "run"],
            &["manifester", "serve", "broker"],
        ] {
            assert_eq!(parse_args(&args(bad)), Err(USAGE.to_owned()));
        }
    }

    #[test]
    fn a_bad_role_is_named() {
        let Err(message) = parse_args(&args(&["manifester", "serve", "--roles=bogus"])) else {
            panic!("--roles=bogus should be refused");
        };
        assert!(message.contains("bogus"), "{message}");
    }
}

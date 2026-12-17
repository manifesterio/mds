//! The `manifester` command.
//!
//! `manifester serve [--roles=broker,pulicat]` runs the roles named by `--roles` or, without
//! the flag, `MANIFESTER_ROLES` (default both), configured from the environment (see
//! `manifester::config`). It logs through `tracing` to standard error, filtered by `RUST_LOG`
//! (default `info`), and runs until Ctrl-C or SIGTERM, then stops cleanly. If one of its pulicat
//! servers or its broker can no longer serve, it exits with code 1 without a graceful stop, so a
//! supervisor can restart it.
//!
//! With the pulicat role it serves pulicat's metrics in the Prometheus text format over HTTP on
//! `MANIFESTER_METRICS_LISTEN` (default `127.0.0.1:9464`); `docs/pulicat/operations.md` lists
//! them. A broker-only process serves none, so it can share a host with a pulicat process.
use manifester::{Config, Roles, start};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use pulicat_server::telemetry::SECONDS_BUCKETS;
use std::future::Future;
use std::net::SocketAddr;
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};

const USAGE: &str = "usage: manifester serve [--roles=broker,pulicat]\n\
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

async fn serve_command(
    roles_flag: Option<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    install_logging();
    let config = Config::from_lookup(|name| match (name, &roles_flag) {
        ("MANIFESTER_ROLES", Some(flag)) => Some(flag.clone()),
        _ => std::env::var(name).ok(),
    })?;
    if !config.tables.is_empty() {
        install_metrics()?;
    }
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

/// The `--roles=` value of `manifester serve [--roles=...]`: `Ok(None)` without the flag, or
/// `Err` with the message to print when the arguments are wrong.
fn parse_args(args: &[String]) -> Result<Option<String>, String> {
    let flag = match args {
        [_, serve] if serve == "serve" => return Ok(None),
        [_, serve, flag] if serve == "serve" => flag,
        _ => return Err(USAGE.to_owned()),
    };
    let roles = flag
        .strip_prefix("--roles=")
        .ok_or_else(|| USAGE.to_owned())?;
    Roles::parse(roles).map_err(|e| format!("--roles: {e}\n"))?;
    Ok(Some(roles.to_owned()))
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let roles_flag = match parse_args(&args) {
        Ok(flag) => flag,
        Err(message) => {
            eprint!("{message}");
            return ExitCode::from(2);
        }
    };
    match serve_command(roles_flag).await {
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
        assert_eq!(parse_args(&args(&["manifester", "serve"])), Ok(None));
        assert_eq!(
            parse_args(&args(&["manifester", "serve", "--roles=broker"])),
            Ok(Some("broker".to_owned()))
        );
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

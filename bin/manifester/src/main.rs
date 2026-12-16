//! The `manifester` command.
//!
//! `manifester serve [--roles=controller,broker]` runs the roles named by `--roles` or, without
//! the flag, `MANIFESTER_ROLES` (default both), configured from the environment (see
//! `manifester::config`). It logs through `tracing` to standard error, filtered by `RUST_LOG`
//! (default `info`), and runs until interrupted. If the pulicat server the controller runs on
//! can no longer serve, it exits with code 1 without a graceful stop, so a supervisor can
//! restart it.
use manifester::{Config, Roles, start};
use std::process::ExitCode;

const USAGE: &str = "usage: manifester serve [--roles=controller,broker]\n\
commands:\n  \
serve   run the roles in --roles (default: MANIFESTER_ROLES, else controller,broker)\n";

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

async fn serve_command(
    roles_flag: Option<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    install_logging();
    let config = Config::from_lookup(|name| match (name, &roles_flag) {
        ("MANIFESTER_ROLES", Some(flag)) => Some(flag.clone()),
        _ => std::env::var(name).ok(),
    })?;
    let mut running = start(config).await?;
    tokio::select! {
        interrupted = tokio::signal::ctrl_c() => interrupted?,
        error = running.failed() => return Err(error),
    }
    tracing::info!("shutting down");
    running.stop().await;
    Ok(())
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

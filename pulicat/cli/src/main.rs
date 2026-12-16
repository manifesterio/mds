//! The `pulicat` command.
//!
//! `pulicat serve` reads the configuration from the environment (see
//! `pulicat_server::config`), serves both gRPC services on TCP and runs until interrupted. It
//! logs through `tracing` to standard error, filtered by `RUST_LOG` (default `info`). If the
//! server's driver or one of its services ends on its own, the server cannot serve any more:
//! the command then exits with code 1 without a graceful stop, so a supervisor can restart it.
//!
//! # Debugging stored values
//!
//! `pulicat decode chain` and `pulicat decode entry` read hex-encoded stored values from stdin,
//! one per line (an optional `\x` or `0x` prefix is accepted), and print one line of JSON for
//! each. The exit code is 1 if any line failed to decode, else 0.
//!
//! ```text
//! podman exec pulicat-pg psql -U postgres -Atc "select encode(val,'hex') from demo_meta" | pulicat decode chain
//! podman exec pulicat-pg psql -U postgres -Atc "select encode(val,'hex') from demo_log order by sk" | pulicat decode entry
//! AWS_ACCESS_KEY_ID=dummy AWS_SECRET_ACCESS_KEY=dummysecret AWS_CONFIG_FILE=/dev/null aws --endpoint-url http://localhost:8333 s3 cp "s3://pulicat/logs/vt:orders/chain" - | xxd -p | tr -d '\n' | pulicat decode chain
//! ```
mod decode;

use pulicat_server::config::{Config, Listen};
use pulicat_server::run::{Connections, serve};
use std::io::Write;
use std::process::ExitCode;

const USAGE: &str = "usage: pulicat <command>\n\
commands:\n  \
serve                  serve both gRPC services, configured from PULICAT_* variables\n  \
decode <chain|entry>   read hex-encoded stored values from stdin, one per line, and print one line of JSON each\n";

fn decode_command(args: &[String]) -> ExitCode {
    let Some(kind) = args.first().and_then(|a| decode::Kind::parse(a)) else {
        eprint!("{USAGE}");
        return ExitCode::from(2);
    };
    let stdout = std::io::stdout().lock();
    let mut out = std::io::BufWriter::new(stdout);
    let result = decode::run(kind, std::io::stdin().lock(), &mut out)
        .and_then(|ok| out.flush().map(|()| ok));
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("decode: {e}");
            ExitCode::from(1)
        }
    }
}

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

async fn serve_command() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    install_logging();
    let config = Config::from_env()?;
    let listen = Listen::from_env()?;
    let (connections, bound) = Connections::bind(&listen)?;
    let mut running = serve(connections, config).await?;
    tracing::info!(
        client_addr = %bound.client_addr,
        admin_addr = %bound.admin_addr,
        "serving clients and admin"
    );
    tokio::select! {
        interrupted = tokio::signal::ctrl_c() => interrupted?,
        error = running.failed() => return Err(error),
    }
    tracing::info!("shutting down");
    running.stop().await;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("serve") if args.len() == 2 => match serve_command().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {e:?}");
                ExitCode::from(1)
            }
        },
        Some("decode") => decode_command(&args[2..]),
        _ => {
            eprint!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

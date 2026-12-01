//! The `pulicat` command.
//!
//! `pulicat serve` reads the configuration from the environment (see
//! `pulicat_server::config`), serves both gRPC services on TCP and runs until interrupted.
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

async fn serve_command() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = Config::from_env()?;
    let listen = Listen::from_env()?;
    let (connections, bound) = Connections::bind(&listen)?;
    let running = serve(connections, config).await?;
    eprintln!(
        "serving clients on {} and admin on {}",
        bound.client_addr, bound.admin_addr
    );
    tokio::signal::ctrl_c().await?;
    eprintln!("shutting down");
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

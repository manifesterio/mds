//! Reads the configuration, builds the stores, starts the driver and serves both gRPC services
//! until interrupted.
//!
//! # Debugging stored values
//!
//! `pulicat-server decode chain` and `pulicat-server decode entry` read hex-encoded stored
//! values from stdin, one per line (an optional `\x` or `0x` prefix is accepted), and print one
//! line of JSON for each. The exit code is 1 if any line failed to decode, else 0.
//!
//! ```text
//! podman exec pulicat-pg psql -U postgres -Atc "select encode(val,'hex') from demo_meta" | pulicat-server decode chain
//! podman exec pulicat-pg psql -U postgres -Atc "select encode(val,'hex') from demo_log order by sk" | pulicat-server decode entry
//! ```
use pulicat_server::config::Config;
use pulicat_server::decode;
use pulicat_server::run::start;
use std::io::Write;
use std::process::ExitCode;

const USAGE: &str = "usage: pulicat-server decode <chain|entry>\n\
reads hex-encoded stored values from stdin, one per line, and prints one line of JSON each\n";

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

async fn serve() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = Config::from_env()?;
    let running = start(config).await?;
    eprintln!(
        "serving clients on {} and admin on {}",
        running.client_addr, running.admin_addr
    );
    tokio::signal::ctrl_c().await?;
    eprintln!("shutting down");
    running.stop().await;
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("decode") {
        return decode_command(&args[2..]);
    }
    match serve().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e:?}");
            ExitCode::from(1)
        }
    }
}

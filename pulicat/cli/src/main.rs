//! The `pulicat` command.
//!
//! `pulicat serve` reads the configuration from the environment (see
//! `pulicat_server::config`), serves both gRPC services on TCP and runs until interrupted. It
//! logs through `tracing` to standard error, filtered by `RUST_LOG` (default `info`). If the
//! server's driver or one of its services ends on its own, the server cannot serve any more:
//! the command then exits with code 1 without a graceful stop, so a supervisor can restart it.
//!
//! It serves the server's metrics in the Prometheus text format over HTTP on
//! `PULICAT_METRICS_LISTEN` (default `127.0.0.1:9464`); `docs/pulicat/operations.md` lists them.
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
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use pulicat_decode as decode;
use pulicat_server::BoxError;
use pulicat_server::config::{Config, Listen};
use pulicat_server::run::{Connections, serve};
use pulicat_server::telemetry::SECONDS_BUCKETS;
use std::io::Write;
use std::net::SocketAddr;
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

/// Serves the metrics recorded from now on over HTTP on `listen`.
fn install_metrics(listen: SocketAddr) -> Result<(), BoxError> {
    PrometheusBuilder::new()
        .with_http_listener(listen)
        .set_buckets_for_metric(Matcher::Suffix("_seconds".to_owned()), SECONDS_BUCKETS)?
        .install()
        .map_err(|e| format!("PULICAT_METRICS_LISTEN {listen}: {e}"))?;
    tracing::info!(%listen, "serving metrics");
    Ok(())
}

async fn serve_command() -> Result<(), BoxError> {
    install_logging();
    let metrics = std::env::var("PULICAT_METRICS_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:9464".to_owned())
        .parse()
        .map_err(|e| format!("PULICAT_METRICS_LISTEN: {e}"))?;
    install_metrics(metrics)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use pulicat_core::VirtualTableId;
    use pulicat_server::telemetry::{DriverMetrics, Telemetry};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn the_metrics_endpoint_answers_with_the_metric_names() {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let listen = free.local_addr().unwrap();
        drop(free);
        install_metrics(listen).unwrap();
        let table = VirtualTableId::try_from("endpoint".to_owned()).unwrap();
        let telemetry = Telemetry::new(&table);
        let _driver = DriverMetrics::new(&telemetry);
        let work = async { Ok::<_, tonic::Status>(("ok", ())) };
        telemetry.request("get", work).await.unwrap();

        let mut stream = tokio::net::TcpStream::connect(listen).await.unwrap();
        let ask = "GET /metrics HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n";
        stream.write_all(ask.as_bytes()).await.unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).await.unwrap();
        assert!(body.starts_with("HTTP/1.1 200"), "{body}");
        for name in [
            "pulicat_requests_total{",
            "pulicat_request_duration_seconds_bucket{",
            "pulicat_requests_refused_total{",
            "pulicat_requests_received_total{",
            "pulicat_serving{",
            "pulicat_last_tick_seconds{",
            "pulicat_keys{",
            "pulicat_entries_past_bound_total{",
        ] {
            assert!(body.contains(name), "{name} is missing:\n{body}");
        }
    }
}

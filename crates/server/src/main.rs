//! Reads the configuration, builds the stores, starts the driver and serves both gRPC services
//! until interrupted.
use pulicat_server::config::Config;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _config = Config::from_env()?;
    todo!()
}

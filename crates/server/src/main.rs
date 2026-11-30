//! Reads the configuration, builds the stores, starts the driver and serves both gRPC services
//! until interrupted.
use pulicat_server::config::Config;
use pulicat_server::run::start;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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

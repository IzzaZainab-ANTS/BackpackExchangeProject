mod config;
mod logging;
mod persistence;
mod zmq_client;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

fn main() {
    let config_path = std::env::args_os()
        .nth(1)
        .unwrap_or_else(|| "client_config.json".into());

    let config = config::load_client_config(config_path).unwrap_or_else(|error| {
        eprintln!("Failed to load client configuration: {error}");
        std::process::exit(1);
    });

    if let Err(error) = logging::initialize_logging(&config.logging) {
        eprintln!("Failed to initialize logging: {error}");
        std::process::exit(1);
    }

    log::info!("Starting Backpack Exchange client...");

    let running = Arc::new(AtomicBool::new(true));
    let running_for_ctrlc = Arc::clone(&running);
    if let Err(error) = ctrlc::set_handler(move || {
        log::info!("Shutdown signal received.");
        running_for_ctrlc.store(false, Ordering::SeqCst);
    }) {
        log::warn!("Failed to install Ctrl-C handler: {error}");
    }

    let runtime = zmq_client::ClientRuntimeConfig {
        dealer_endpoint: config.dealer_connect_endpoint,
        sub_endpoint: config.sub_connect_endpoint,
        identity: config.identity,
        query_file: PathBuf::from(config.query_file),
        query_interval: Duration::from_secs(config.query_interval_sec),
        request_timeout: Duration::from_millis(config.request_timeout_ms),
        answers_file: PathBuf::from(config.answers_file),
        running,
    };

    if let Err(error) = zmq_client::run(runtime) {
        log::error!("Client terminated: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use backpack_common::Market;

    #[test]
    fn can_use_shared_market_type() {
        let market = Market::new(
            "ETH_USDC".to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        );

        assert_eq!(market.symbol(), "ETH_USDC");
    }
}

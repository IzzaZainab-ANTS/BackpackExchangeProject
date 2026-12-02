mod api;
mod config;
mod filter;
mod logging;
mod rest;
mod state;
mod store;

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

fn main() {
    // 1. Load and validate the server configuration.
    let config = config::load_server_config("server_config.json").unwrap_or_else(|error| {
        log::error!("Failed to load server configuration: {error}");
        std::process::exit(1);
    });

    // 2. Initialize logging.
    if let Err(error) = logging::initialize_logging(&config.logging) {
        log::error!("Failed to initialize logging: {error}");
        std::process::exit(1);
    }

    log::info!("Starting Backpack Exchange Information Handler...");

    // 3. Load and validate the initial filter configuration.
    let filter_engine = filter::FilterConfig::load(&config.filter_file)
        .and_then(filter::FilterEngine::new)
        .unwrap_or_else(|error| {
            log::error!(
                "Failed to load filter configuration '{}': {error}",
                config.filter_file
            );
            std::process::exit(1);
        });

    log::info!("Filter configuration loaded successfully.");

    // 4. Create the shared server state.
    let server_state = Arc::new(RwLock::new(state::ServerState::new(filter_engine)));

    // 5. Clone the shared state for the worker thread.
    let state_for_thread = Arc::clone(&server_state);

    // 6. Copy the configuration values needed by the worker thread.
    let exchange_endpoint = config.exchange_endpoints.spot_market_info_uri.clone();
    let filter_file = config.filter_file.clone();

    let request_interval = Duration::from_secs(config.request_interval_sec);
    let filter_interval = Duration::from_secs(config.filter_interval_sec);

    // 7. Start the REST and filter polling worker.
    let refresh_handle = std::thread::spawn(move || {
        // Create the HTTP agent inside the worker thread.
        let agent = rest::create_http_agent();

        // Both operations are scheduled to run immediately at startup.
        let mut next_market_refresh = Instant::now();
        let mut next_filter_check = Instant::now();

        loop {
            // -------------------------------------------------
            // A. Refresh market information from Backpack REST API
            // -------------------------------------------------
            if Instant::now() >= next_market_refresh {
                match rest::fetch_spot_markets(&agent, &exchange_endpoint) {
                    Ok(markets) => {
                        log::info!("Successfully fetched SPOT markets.");

                        // Update the raw market catalog.
                        // ServerState rebuilds the permitted MarketStore.
                        {
                            let mut state = state_for_thread.write().unwrap();

                            state.update_market_catalog(markets);
                        }

                        // Read the permitted market store.
                        {
                            let state = state_for_thread.read().unwrap();
                            let store = state.market_store();

                            log::info!("Total permitted markets stored: {}", store.len());

                            match store.get("SOL_USDC") {
                                Some(market) => {
                                    log::debug!("Retrieved market from MarketStore:");
                                    log::debug!("Symbol: {}", market.symbol());
                                    log::debug!("Quote: {}", market.quote_symbol());
                                    log::debug!("State: {}", market.order_book_state());
                                    log::debug!("Tick Size: {}", market.tick_size());
                                }

                                None => {
                                    log::info!("SOL_USDC is not permitted or was not found.");
                                }
                            }
                        }
                    }

                    Err(error) => {
                        log::error!("Failed to refresh SPOT markets: {error}");
                    }
                }

                // Schedule the next market refresh.
                next_market_refresh = Instant::now() + request_interval;
            }

            // -------------------------------------------------
            // B. Check filter.json for configuration changes
            // -------------------------------------------------
            if Instant::now() >= next_filter_check {
                // 1. Read and validate the filter file WITHOUT acquiring the lock.
                match filter::FilterConfig::load(&filter_file) {
                    Ok(new_config) => {
                        // 2. Acquire the write lock only when applying the configuration.
                        let mut state = state_for_thread.write().unwrap();

                        match state.reload_filters(new_config) {
                            Ok(changes) => {
                                if changes.filter_changes.has_changes() {
                                    log::info!("Filter configuration changed and was reloaded.");
                                } else {
                                    log::debug!("No filter configuration changes detected.");
                                }

                                if !changes.revoked_instruments.is_empty() {
                                    log::warn!(
                                        "The following instruments are no longer permitted: {:?}",
                                        changes.revoked_instruments
                                    );
                                }
                            }

                            Err(error) => {
                                log::error!("Failed to apply filter configuration: {error}");
                            }
                        }
                    }

                    Err(error) => {
                        log::error!("Failed to load filter configuration: {error}");
                    }
                }

                // Schedule the next filter check.
                next_filter_check = Instant::now() + filter_interval;
            }

            // -------------------------------------------------
            // C. Sleep until the next scheduled operation
            // -------------------------------------------------
            let now = Instant::now();

            let time_until_market_refresh = next_market_refresh.saturating_duration_since(now);

            let time_until_filter_check = next_filter_check.saturating_duration_since(now);

            let sleep_duration = time_until_market_refresh.min(time_until_filter_check);

            std::thread::sleep(sleep_duration);
        }
    });

    // The worker is expected to keep running.
    if refresh_handle.join().is_err() {
        log::error!("REST and filter worker terminated unexpectedly.");
    }
}

#[cfg(test)]
mod tests {
    use backpack_common::Market;

    #[test]
    fn can_use_shared_market_type() {
        let market = Market::new(
            "SOL_USDC".to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        );

        assert_eq!(market.symbol(), "SOL_USDC");
    }
}

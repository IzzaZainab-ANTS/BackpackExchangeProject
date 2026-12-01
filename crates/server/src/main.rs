mod api;
mod config;
mod logging;
mod rest;
mod store;
use std::sync::{Arc, RwLock};
use std::time::Duration;
fn main() {
    // Load and validate the server configuration.
    let config = config::load_server_config("server_config.json").unwrap_or_else(|error| {
        log::error!("Failed to load server configuration: {error}");
        std::process::exit(1);
    });
    if let Err(error) = logging::initialize_logging(&config.logging) {
        log::error!("Failed to initialize logging: {error}");
        std::process::exit(1);
    }
    log::info!("Connecting to Backpack Exchange...");

    // Create the market store only once.
    let market_store = Arc::new(RwLock::new(store::MarketStore::new()));
    let store_for_thread = Arc::clone(&market_store);
    let exchange_endpoint = config.exchange_endpoints.spot_market_info_uri.clone();
    let request_interval = config.request_interval_sec;
    let refresh_handle = std::thread::spawn(move || {
        // Create the HTTP agent inside the REST thread.
        let agent = rest::create_http_agent();

        loop {
            match rest::fetch_spot_markets(&agent, &exchange_endpoint) {
                Ok(markets) => {
                    log::info!("Successfully fetched SPOT markets!");

                    // Acquire write access and update the store.
                    {
                        let mut store = store_for_thread.write().unwrap();

                        store.replace_all(markets);
                    }

                    // Acquire read access and retrieve a market.
                    {
                        let store = store_for_thread.read().unwrap();

                        log::info!("Total markets stored: {}", store.len());

                        match store.get("SOL_USDC") {
                            Some(market) => {
                                log::debug!("Retrieved market from MarketStore:");
                                log::debug!("Symbol: {}", market.symbol());
                                log::debug!("Quote: {}", market.quote_symbol());
                                log::debug!("State: {}", market.order_book_state());
                                log::debug!("Tick Size: {}", market.tick_size());
                            }

                            None => {
                                log::info!("SOL_USDC was not found in MarketStore.");
                            }
                        }
                    }
                }

                Err(error) => {
                    log::error!("Failed to refresh SPOT markets: {error}");
                }
            }

            // Wait before the next refresh.
            std::thread::sleep(Duration::from_secs(request_interval));
        }
    });
    if refresh_handle.join().is_err() {
        log::error!("REST refresh thread terminated unexpectedly.");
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

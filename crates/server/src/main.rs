mod api;
mod config;
mod filter;
mod logging;
mod rest;
mod state;
mod store;
mod ws_worker;
mod zmq_server;
const READINESS_FILE: &str = "/tmp/backpack-markets-ready";

use crossbeam_channel::{Receiver, Sender, unbounded};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use zmq_server::{FilterEvent, SubscriptionCommand, ZmqWorkerConfig};

fn main() {
    let config_path = std::env::args_os()
        .nth(1)
        .unwrap_or_else(|| "server_config.json".into());

    let config = config::load_server_config(config_path).unwrap_or_else(|error| {
        eprintln!("Failed to load server configuration: {error}");
        std::process::exit(1);
    });

    if let Err(error) = logging::initialize_logging(&config.logging) {
        eprintln!("Failed to initialize logging: {error}");
        std::process::exit(1);
    }

    log::info!("Starting Backpack Exchange Information Handler...");
    // Remove a stale readiness marker from a previous server run.
    match std::fs::remove_file(READINESS_FILE) {
        Ok(()) => log::info!("Removed previous readiness marker."),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            log::error!("Failed to remove readiness marker: {error}");
            std::process::exit(1);
        }
    }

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

    let server_state = Arc::new(RwLock::new(state::ServerState::new(filter_engine)));
    let running = Arc::new(AtomicBool::new(true));

    // Channel A: subscription commands (bounded MPSC) ZMQ -> WebSocket worker.
    let (subscription_tx, subscription_rx) = crossbeam_channel::bounded::<SubscriptionCommand>(256);
    // Channel B: book updates (bounded MPSC used with a single WS producer) -> ZMQ PUB.
    let (book_update_tx, book_update_rx) =
        crossbeam_channel::bounded::<backpack_common::BookUpdate>(1024);
    // Filter control plane: unbounded so REST/filter never silently drops events.
    let (filter_event_tx, filter_event_rx) = unbounded::<FilterEvent>();
    let (shutdown_tx, shutdown_rx) = unbounded::<()>();
    let (ws_shutdown_tx, ws_shutdown_rx) = unbounded::<()>();
    let (zmq_shutdown_tx, zmq_shutdown_rx) = unbounded::<()>();

    let running_for_ctrlc = Arc::clone(&running);
    if let Err(error) = ctrlc::set_handler(move || {
        log::info!("Shutdown signal received.");
        running_for_ctrlc.store(false, Ordering::SeqCst);
    }) {
        log::warn!("Failed to install Ctrl-C handler: {error}");
    }

    let ws_handle = ws_worker::spawn_ws_worker(ws_worker::WsWorkerConfig {
        ws_uri: config.exchange_endpoints.ws_uri.clone(),
        commands: subscription_rx,
        book_updates: book_update_tx,
        shutdown: ws_shutdown_rx,
    });

    let zmq_handle = zmq_server::spawn_zmq_worker(
        Arc::clone(&server_state),
        ZmqWorkerConfig {
            router_bind_endpoint: config.router_bind_endpoint.clone(),
            pub_bind_endpoint: config.pub_bind_endpoint.clone(),
            filter_events: filter_event_rx,
            book_updates: book_update_rx,
            subscription_commands: subscription_tx,
            shutdown: zmq_shutdown_rx,
        },
    );

    let state_for_thread = Arc::clone(&server_state);
    let exchange_endpoint = config.exchange_endpoints.spot_market_info_uri.clone();
    let filter_file = config.filter_file.clone();
    let request_interval = Duration::from_secs(config.request_interval_sec);
    let filter_interval = Duration::from_secs(config.filter_interval_sec);
    let running_for_refresh = Arc::clone(&running);
    let shutdown_rx_refresh = shutdown_rx;

    let refresh_handle = std::thread::spawn(move || {
        run_rest_filter_worker(
            state_for_thread,
            exchange_endpoint,
            filter_file,
            request_interval,
            filter_interval,
            filter_event_tx,
            running_for_refresh,
            shutdown_rx_refresh,
        );
    });

    while running.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(200));
    }

    log::info!("Stopping workers...");
    let _ = shutdown_tx.send(());
    let _ = zmq_shutdown_tx.send(());
    let _ = ws_shutdown_tx.send(());

    let _ = refresh_handle.join();
    let _ = zmq_handle.join();
    let _ = ws_handle.join();
    log::info!("Server shut down cleanly.");
}

fn run_rest_filter_worker(
    state_for_thread: Arc<RwLock<state::ServerState>>,
    exchange_endpoint: String,
    filter_file: String,
    request_interval: Duration,
    filter_interval: Duration,
    filter_event_tx: Sender<FilterEvent>,
    running: Arc<AtomicBool>,
    shutdown_rx: Receiver<()>,
) {
    let mut readiness_announced = false;
    let agent = rest::create_http_agent();
    let mut next_market_refresh = Instant::now();
    let mut next_filter_check = Instant::now();

    while running.load(Ordering::SeqCst) {
        if shutdown_rx.try_recv().is_ok() {
            break;
        }

        if Instant::now() >= next_market_refresh {
            match rest::fetch_spot_markets(&agent, &exchange_endpoint) {
                Ok(markets) => {
                    log::info!("Successfully fetched SPOT markets.");

                    let revoked = match state_for_thread.write() {
                        Ok(mut state) => {
                            let previous = state.market_store().symbols();
                            state.update_market_catalog(markets);
                            let current = state.market_store().symbols();
                            previous
                                .into_iter()
                                .filter(|symbol| !current.contains(symbol))
                                .collect::<Vec<_>>()
                        }
                        Err(poisoned) => {
                            log::error!(
                                "ServerState write lock poisoned during market refresh; recovering."
                            );
                            let state = &mut *poisoned.into_inner();
                            let previous = state.market_store().symbols();
                            state.update_market_catalog(markets);
                            let current = state.market_store().symbols();
                            previous
                                .into_iter()
                                .filter(|symbol| !current.contains(symbol))
                                .collect::<Vec<_>>()
                        }
                    };

                    if !revoked.is_empty() {
                        log::warn!(
                            "REST refresh removed previously permitted instruments: {revoked:?}"
                        );
                        send_filter_event(
                            &filter_event_tx,
                            FilterEvent::Revoked {
                                instruments: revoked,
                            },
                        );
                    }
                    // Signal Docker that the initial market catalog is available.
                    if !readiness_announced {
                        match std::fs::write(READINESS_FILE, b"ready\n") {
                            Ok(()) => {
                                readiness_announced = true;
                                log::info!("Server readiness marker created.");
                            }
                            Err(error) => {
                                log::error!("Failed to create readiness marker: {error}");
                            }
                        }
                    }
                    match state_for_thread.read() {
                        Ok(state) => {
                            log::info!(
                                "Total permitted markets stored: {}",
                                state.market_store().len()
                            );
                        }
                        Err(poisoned) => {
                            log::error!(
                                "ServerState read lock poisoned during market refresh; recovering."
                            );
                            let state = poisoned.into_inner();
                            log::info!(
                                "Total permitted markets stored: {}",
                                state.market_store().len()
                            );
                        }
                    }
                }
                Err(error) => log::error!("Failed to refresh SPOT markets: {error}"),
            }

            next_market_refresh = Instant::now() + request_interval;
        }

        if Instant::now() >= next_filter_check {
            match filter::FilterConfig::load(&filter_file) {
                Ok(new_config) => {
                    let reload_result = match state_for_thread.write() {
                        Ok(mut state) => state.reload_filters(new_config),
                        Err(poisoned) => {
                            log::error!(
                                "ServerState write lock poisoned during filter reload; recovering."
                            );
                            poisoned.into_inner().reload_filters(new_config)
                        }
                    };

                    match reload_result {
                        Ok(changes) => {
                            if changes.filter_changes.has_changes() {
                                log::info!("Filter configuration changed and was reloaded.");
                            }

                            if changes.filter_changes.orderbook_enabled_changed == Some(false) {
                                send_filter_event(&filter_event_tx, FilterEvent::OrderbookDisabled);
                            }

                            if !changes.revoked_instruments.is_empty() {
                                log::warn!(
                                    "The following instruments are no longer permitted: {:?}",
                                    changes.revoked_instruments
                                );
                                send_filter_event(
                                    &filter_event_tx,
                                    FilterEvent::Revoked {
                                        instruments: changes.revoked_instruments,
                                    },
                                );
                            }
                        }
                        Err(error) => {
                            log::error!("Failed to apply filter configuration: {error}");
                        }
                    }
                }
                Err(error) => log::error!("Failed to load filter configuration: {error}"),
            }

            next_filter_check = Instant::now() + filter_interval;
        }

        let now = Instant::now();
        let sleep_duration = next_market_refresh
            .saturating_duration_since(now)
            .min(next_filter_check.saturating_duration_since(now))
            .min(Duration::from_millis(200));
        std::thread::sleep(sleep_duration);
    }

    log::info!("REST/filter worker stopped.");
}

/// Reliable delivery for filter events: unbounded channel + blocking send.
///
/// Filter events are rare control-plane messages. Using `unbounded` + `send`
/// preserves ordering and never silently drops under consumer lag. Disconnection
/// is logged explicitly.
pub(crate) fn send_filter_event(tx: &Sender<FilterEvent>, event: FilterEvent) {
    match tx.send(event) {
        Ok(()) => {}
        Err(error) => {
            log::error!("Filter event channel disconnected; event not delivered: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn filter_events_are_not_lost_under_pressure() {
        let (tx, rx) = unbounded::<FilterEvent>();

        for i in 0..10_000 {
            send_filter_event(
                &tx,
                FilterEvent::Revoked {
                    instruments: vec![format!("SYM_{i}")],
                },
            );
        }

        let mut count = 0;
        while rx.try_recv().is_ok() {
            count += 1;
        }
        assert_eq!(count, 10_000);
    }
}

//! Backpack WebSocket worker (bookTicker / top-of-book).
//!
//! # Stream choice
//! The training document asks for "Book ticker updates" and the shared
//! `BookUpdate` schema carries a single best bid and best ask. Backpack's
//! `bookTicker.<symbol>` stream matches that. The separate `depth.*` streams
//! provide multi-level order books and require REST snapshots plus sequence
//! recovery — that is **not** what this Milestone implements.
//!
//! Timestamps from Backpack are microseconds (`E` / `T`); we convert to
//! milliseconds for the project `BookUpdate.timestamp` field used by clients.
//!
//! Uses blocking `tungstenite` — no Tokio.

use crate::zmq_server::SubscriptionCommand;
use backpack_common::BookUpdate;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use serde::Deserialize;
use std::collections::HashSet;
use std::net::TcpStream;
use std::time::Duration;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};

type WsStream = WebSocket<MaybeTlsStream<TcpStream>>;

#[derive(Debug, Clone, Deserialize)]
struct BookTickerEvent {
    #[serde(rename = "e")]
    event_type: Option<String>,
    #[serde(rename = "s")]
    symbol: Option<String>,
    #[serde(rename = "b")]
    bid_price: Option<String>,
    #[serde(rename = "B")]
    bid_qty: Option<String>,
    #[serde(rename = "a")]
    ask_price: Option<String>,
    #[serde(rename = "A")]
    ask_qty: Option<String>,
    /// Event time in microseconds.
    #[serde(rename = "E")]
    event_time_us: Option<u64>,
    /// Engine time in microseconds.
    #[serde(rename = "T")]
    engine_time_us: Option<u64>,
    /// Update id (monotonic per symbol while connected).
    #[serde(rename = "u")]
    update_id: Option<u64>,
}

pub(crate) struct WsWorkerConfig {
    pub(crate) ws_uri: String,
    pub(crate) commands: Receiver<SubscriptionCommand>,
    pub(crate) book_updates: Sender<BookUpdate>,
    pub(crate) shutdown: Receiver<()>,
}

pub(crate) fn spawn_ws_worker(config: WsWorkerConfig) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        if let Err(error) = run_ws_worker(config) {
            log::error!("WebSocket worker terminated: {error}");
        }
    })
}

fn run_ws_worker(config: WsWorkerConfig) -> Result<(), String> {
    let mut desired: HashSet<String> = HashSet::new();
    let mut backoff = Duration::from_secs(1);

    loop {
        if config.shutdown.try_recv().is_ok() {
            log::info!("WebSocket worker shutting down.");
            return Ok(());
        }

        // Drain commands even while disconnected so desired set stays current.
        drain_commands(&config.commands, &mut desired)?;

        if desired.is_empty() {
            match config.commands.recv_timeout(Duration::from_millis(200)) {
                Ok(command) => apply_command(command, &mut desired)?,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
            continue;
        }

        log::info!("Connecting to Backpack WebSocket at {}", config.ws_uri);
        match connect(&config.ws_uri) {
            Ok((mut socket, _response)) => {
                backoff = Duration::from_secs(1);
                if let Err(error) = set_read_timeout(&mut socket, Some(Duration::from_millis(200)))
                {
                    log::warn!("Failed to set WebSocket read timeout: {error}");
                }

                if let Err(error) = subscribe_all(&mut socket, &desired) {
                    log::error!("Initial subscribe failed: {error}");
                    let _ = socket.close(None);
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }

                if let Err(error) = session_loop(&mut socket, &config, &mut desired) {
                    log::warn!("WebSocket session ended: {error}");
                }
                let _ = socket.close(None);
            }
            Err(error) => {
                log::warn!("WebSocket connect failed: {error}");
            }
        }

        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

fn drain_commands(
    commands: &Receiver<SubscriptionCommand>,
    desired: &mut HashSet<String>,
) -> Result<(), String> {
    loop {
        match commands.try_recv() {
            Ok(command) => apply_command(command, desired)?,
            Err(TryRecvError::Empty) => return Ok(()),
            Err(TryRecvError::Disconnected) => {
                return Err("subscription command channel closed".into());
            }
        }
    }
}

fn apply_command(
    command: SubscriptionCommand,
    desired: &mut HashSet<String>,
) -> Result<(), String> {
    match command {
        SubscriptionCommand::Subscribe { instrument } => {
            desired.insert(instrument);
        }
        SubscriptionCommand::Unsubscribe { instrument } => {
            desired.remove(&instrument);
        }
        SubscriptionCommand::RevokeAll => {
            desired.clear();
        }
        SubscriptionCommand::Shutdown => {
            return Err("shutdown".into());
        }
    }
    Ok(())
}

fn session_loop(
    socket: &mut WsStream,
    config: &WsWorkerConfig,
    desired: &mut HashSet<String>,
) -> Result<(), String> {
    let mut active = desired.clone();

    loop {
        if config.shutdown.try_recv().is_ok() {
            return Err("shutdown".into());
        }

        // Apply new subscription commands and sync the live socket.
        let before = desired.clone();
        drain_commands(&config.commands, desired)?;
        if desired != &before {
            sync_subscriptions(socket, &active, desired)?;
            active = desired.clone();
        }

        if desired.is_empty() {
            return Ok(());
        }

        match socket.read() {
            Ok(Message::Text(text)) => {
                if let Some(update) = parse_book_ticker_message(&text) {
                    match config
                        .book_updates
                        .send_timeout(update, Duration::from_secs(1))
                    {
                        Ok(()) => {}
                        Err(error) => {
                            log::warn!("Channel B full or closed; dropping book update: {error}");
                        }
                    }
                }
            }
            Ok(Message::Ping(payload)) => {
                let _ = socket.send(Message::Pong(payload));
            }
            Ok(Message::Close(_)) => return Err("server closed WebSocket".into()),
            Ok(_) => {}
            Err(tungstenite::Error::Io(error))
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut => {}
            Err(error) => return Err(format!("WebSocket read error: {error}")),
        }
    }
}

fn subscribe_all(socket: &mut WsStream, instruments: &HashSet<String>) -> Result<(), String> {
    if instruments.is_empty() {
        return Ok(());
    }
    let params: Vec<String> = instruments
        .iter()
        .map(|symbol| format!("bookTicker.{symbol}"))
        .collect();
    send_method(socket, "SUBSCRIBE", &params)
}

fn sync_subscriptions(
    socket: &mut WsStream,
    active: &HashSet<String>,
    desired: &HashSet<String>,
) -> Result<(), String> {
    let to_add: Vec<String> = desired.difference(active).cloned().collect();
    let to_remove: Vec<String> = active.difference(desired).cloned().collect();

    if !to_add.is_empty() {
        let params: Vec<String> = to_add
            .iter()
            .map(|symbol| format!("bookTicker.{symbol}"))
            .collect();
        send_method(socket, "SUBSCRIBE", &params)?;
        log::info!("Subscribed bookTicker streams: {to_add:?}");
    }

    if !to_remove.is_empty() {
        let params: Vec<String> = to_remove
            .iter()
            .map(|symbol| format!("bookTicker.{symbol}"))
            .collect();
        send_method(socket, "UNSUBSCRIBE", &params)?;
        log::info!("Unsubscribed bookTicker streams: {to_remove:?}");
    }

    Ok(())
}

fn send_method(socket: &mut WsStream, method: &str, params: &[String]) -> Result<(), String> {
    let payload = serde_json::json!({
        "method": method,
        "params": params,
    });
    socket
        .send(Message::Text(payload.to_string().into()))
        .map_err(|error| format!("failed to send {method}: {error}"))
}

fn set_read_timeout(socket: &mut WsStream, timeout: Option<Duration>) -> Result<(), String> {
    match socket.get_mut() {
        MaybeTlsStream::Rustls(stream) => stream
            .sock
            .set_read_timeout(timeout)
            .map_err(|error| error.to_string()),
        MaybeTlsStream::Plain(stream) => stream
            .set_read_timeout(timeout)
            .map_err(|error| error.to_string()),
        _ => Ok(()),
    }
}

fn parse_book_ticker_message(text: &str) -> Option<BookUpdate> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;

    let event = if let Some(data) = value.get("data") {
        serde_json::from_value::<BookTickerEvent>(data.clone()).ok()?
    } else {
        serde_json::from_value::<BookTickerEvent>(value).ok()?
    };

    if let Some(event_type) = &event.event_type
        && event_type != "bookTicker"
    {
        return None;
    }

    let symbol = event.symbol?;
    let bid_price = event.bid_price.unwrap_or_default();
    let bid_qty = event.bid_qty.unwrap_or_default();
    let ask_price = event.ask_price.unwrap_or_default();
    let ask_qty = event.ask_qty.unwrap_or_default();
    let timestamp_us = event.engine_time_us.or(event.event_time_us).unwrap_or(0);
    let timestamp_ms = timestamp_us / 1000;

    // update_id is available for reconnect diagnostics; BookUpdate carries timestamp.
    let _ = event.update_id;

    Some(BookUpdate::new(
        symbol,
        bid_price,
        bid_qty,
        ask_price,
        ask_qty,
        timestamp_ms,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_book_ticker_payload() {
        let json = r#"
        {
            "e": "bookTicker",
            "u": 10,
            "s": "SOL_USDC",
            "b": "142.09",
            "B": "11.00",
            "a": "142.13",
            "A": "8.40",
            "T": 1764158400000000,
            "E": 1764158400000000
        }
        "#;

        let update = parse_book_ticker_message(json).unwrap();
        assert_eq!(update.instrument_name, "SOL_USDC");
        assert_eq!(update.bids, ["142.09".to_string(), "11.00".to_string()]);
        assert_eq!(update.timestamp, 1764158400000);
    }

    #[test]
    fn parses_stream_envelope() {
        let json = r#"
        {
            "stream": "bookTicker.SOL_USDC",
            "data": {
                "e": "bookTicker",
                "s": "SOL_USDC",
                "b": "1",
                "B": "2",
                "a": "3",
                "A": "4",
                "E": 2000,
                "T": 2000
            }
        }
        "#;
        let update = parse_book_ticker_message(json).unwrap();
        assert_eq!(update.asks[0], "3");
        assert_eq!(update.timestamp, 2);
    }

    #[test]
    fn ignores_non_book_ticker_events() {
        let json = r#"{"e":"trade","s":"SOL_USDC"}"#;
        assert!(parse_book_ticker_message(json).is_none());
    }
}

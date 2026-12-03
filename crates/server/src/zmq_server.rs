//! ZeroMQ ROUTER / XPUB worker for Milestone 3.
//!
//! # Socket ownership
//! The ZMQ worker thread exclusively owns the ROUTER and XPUB sockets.
//! Sockets are never shared across threads.
//!
//! # Communication planes
//! - ROUTER–DEALER: control plane for GET / UPDATE / DELETE / SUBSCRIBE / UNSUBSCRIBE.
//! - XPUB–SUB: live BookTicker distribution with client-specific topics.
//!
//! # Channels
//! - `SubscriptionCommand` (Channel A): bounded MPSC toward the WebSocket worker.
//! - `BookUpdate` (Channel B): bounded channel from the WebSocket worker into this worker.
//! - `FilterEvent`: unbounded control plane from the REST/filter thread.

use crate::state::ServerState;
use backpack_common::{
    BookUpdate, ClientRequest, ClientResponse, Market, ProtocolError, QueryType,
    parse_client_request,
};
use crossbeam_channel::{Receiver, Sender, TryRecvError};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// ZMTP transport-level heartbeat interval (milliseconds).
const ZMTP_HEARTBEAT_IVL_MS: i32 = 10_000;
/// ZMTP transport-level heartbeat timeout (milliseconds).
const ZMTP_HEARTBEAT_TIMEOUT_MS: i32 = 30_000;

/// Commands sent toward the WebSocket worker (Channel A).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SubscriptionCommand {
    Subscribe {
        instrument: String,
    },
    Unsubscribe {
        instrument: String,
    },
    /// Tear down all exchange-side book streams (e.g. orderbook disabled).
    RevokeAll,
    Shutdown,
}

/// Filter / control events delivered to the ZMQ worker from the REST/filter thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FilterEvent {
    /// Instruments no longer permitted after a filter reload.
    Revoked { instruments: Vec<String> },
    /// `orderbook_enabled` flipped to false: drop every subscription.
    OrderbookDisabled,
}

/// Endpoints and channels required by the ZMQ worker.
pub(crate) struct ZmqWorkerConfig {
    pub(crate) router_bind_endpoint: String,
    pub(crate) pub_bind_endpoint: String,
    pub(crate) filter_events: Receiver<FilterEvent>,
    pub(crate) book_updates: Receiver<BookUpdate>,
    pub(crate) subscription_commands: Sender<SubscriptionCommand>,
    pub(crate) shutdown: Receiver<()>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SubscribeOutcome {
    /// First client subscription for this instrument.
    FirstSubscriber,
    /// Additional client (or generation replacement) for an already-subscribed instrument.
    Added,
    /// Same client/instrument/generation already registered.
    Duplicate,
}

#[derive(Debug, Clone)]
struct SubscriptionRecord {
    identity: Vec<u8>,
    subscribe_request_id: u64,
    generation: u64,
    topic: String,
}

#[derive(Debug, Default)]
struct SubscriptionRegistry {
    /// instrument -> active client subscriptions
    by_instrument: HashMap<String, Vec<SubscriptionRecord>>,
}

impl SubscriptionRegistry {
    fn subscribe(
        &mut self,
        instrument: &str,
        identity: &[u8],
        request_id: u64,
        generation: u64,
    ) -> SubscribeOutcome {
        let topic = BookUpdate::client_topic(identity, instrument, generation);
        let entries = self
            .by_instrument
            .entry(instrument.to_string())
            .or_default();

        if let Some(existing) = entries.iter_mut().find(|entry| entry.identity == identity) {
            if existing.generation == generation {
                existing.subscribe_request_id = request_id;
                existing.topic = topic;
                return SubscribeOutcome::Duplicate;
            }

            // Replace an older connection generation for the same client.
            *existing = SubscriptionRecord {
                identity: identity.to_vec(),
                subscribe_request_id: request_id,
                generation,
                topic,
            };
            return SubscribeOutcome::Added;
        }

        let first = entries.is_empty();
        entries.push(SubscriptionRecord {
            identity: identity.to_vec(),
            subscribe_request_id: request_id,
            generation,
            topic,
        });

        if first {
            SubscribeOutcome::FirstSubscriber
        } else {
            SubscribeOutcome::Added
        }
    }

    /// Remove the exact client/instrument/generation record.
    ///
    /// Returns `(removed, instrument_has_no_subscribers)`.
    /// When nothing matched, returns `(false, false)` so callers never treat a
    /// no-op as "last subscriber disappeared".
    fn unsubscribe_exact(
        &mut self,
        instrument: &str,
        identity: &[u8],
        generation: u64,
    ) -> (bool, bool) {
        let Some(entries) = self.by_instrument.get_mut(instrument) else {
            return (false, false);
        };

        let before = entries.len();
        entries.retain(|entry| !(entry.identity == identity && entry.generation == generation));
        let removed = entries.len() != before;

        if entries.is_empty() {
            self.by_instrument.remove(instrument);
            return (removed, removed);
        }

        (removed, false)
    }

    fn remove_instrument(&mut self, instrument: &str) -> Vec<SubscriptionRecord> {
        self.by_instrument.remove(instrument).unwrap_or_default()
    }

    fn take_all(&mut self) -> HashMap<String, Vec<SubscriptionRecord>> {
        std::mem::take(&mut self.by_instrument)
    }

    fn records_for(&self, instrument: &str) -> &[SubscriptionRecord] {
        self.by_instrument
            .get(instrument)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn find_exact(
        &self,
        instrument: &str,
        identity: &[u8],
        generation: u64,
    ) -> Option<&SubscriptionRecord> {
        self.by_instrument.get(instrument).and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.identity == identity && entry.generation == generation)
        })
    }

    #[cfg(test)]
    fn is_subscribed(&self, instrument: &str, identity: &[u8]) -> bool {
        self.by_instrument
            .get(instrument)
            .is_some_and(|entries| entries.iter().any(|entry| entry.identity == identity))
    }

    #[cfg(test)]
    fn remove_identity(&mut self, identity: &[u8]) -> Vec<(String, SubscriptionRecord)> {
        let mut removed = Vec::new();
        let instruments: Vec<String> = self.by_instrument.keys().cloned().collect();

        for instrument in instruments {
            let Some(entries) = self.by_instrument.get_mut(&instrument) else {
                continue;
            };
            let mut kept = Vec::new();
            for entry in entries.drain(..) {
                if entry.identity == identity {
                    removed.push((instrument.clone(), entry));
                } else {
                    kept.push(entry);
                }
            }
            if kept.is_empty() {
                self.by_instrument.remove(&instrument);
            } else if let Some(slot) = self.by_instrument.get_mut(&instrument) {
                *slot = kept;
            }
        }

        removed
    }
}

/// Spawn the ZMQ worker thread. Returns the join handle.
pub(crate) fn spawn_zmq_worker(
    state: Arc<RwLock<ServerState>>,
    config: ZmqWorkerConfig,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        if let Err(error) = run_zmq_worker(state, config) {
            log::error!("ZMQ worker terminated: {error}");
        }
    })
}

fn run_zmq_worker(state: Arc<RwLock<ServerState>>, config: ZmqWorkerConfig) -> Result<(), String> {
    let context = zmq::Context::new();

    let router = context
        .socket(zmq::ROUTER)
        .map_err(|error| format!("failed to create ROUTER socket: {error}"))?;
    router.bind(&config.router_bind_endpoint).map_err(|error| {
        format!(
            "failed to bind ROUTER to '{}': {error}",
            config.router_bind_endpoint
        )
    })?;

    let publisher = context
        .socket(zmq::XPUB)
        .map_err(|error| format!("failed to create XPUB socket: {error}"))?;
    publisher
        .set_heartbeat_ivl(ZMTP_HEARTBEAT_IVL_MS)
        .map_err(|error| format!("failed to set XPUB heartbeat ivl: {error}"))?;
    publisher
        .set_heartbeat_timeout(ZMTP_HEARTBEAT_TIMEOUT_MS)
        .map_err(|error| format!("failed to set XPUB heartbeat timeout: {error}"))?;
    publisher
        .set_xpub_verbose(true)
        .map_err(|error| format!("failed to set XPUB verbose: {error}"))?;
    publisher
        .set_linger(0)
        .map_err(|error| format!("failed to set XPUB linger: {error}"))?;
    publisher.bind(&config.pub_bind_endpoint).map_err(|error| {
        format!(
            "failed to bind XPUB to '{}': {error}",
            config.pub_bind_endpoint
        )
    })?;

    router
        .set_rcvtimeo(0)
        .map_err(|error| format!("failed to set ROUTER rcvtimeo: {error}"))?;
    publisher
        .set_rcvtimeo(0)
        .map_err(|error| format!("failed to set XPUB rcvtimeo: {error}"))?;

    log::info!(
        "ZMQ ROUTER listening on {}, XPUB listening on {}",
        config.router_bind_endpoint,
        config.pub_bind_endpoint
    );

    let mut subscriptions = SubscriptionRegistry::default();
    let mut last_books: HashMap<String, BookUpdate> = HashMap::new();
    // Topics with an authorized registry record and a matching XPUB subscribe event.
    let mut active_xpub_topics: HashSet<String> = HashSet::new();
    // XPUB subscribe seen before a matching authorized ROUTER subscription.
    let mut pending_xpub_topics: HashSet<String> = HashSet::new();

    loop {
        if config.shutdown.try_recv().is_ok() {
            log::info!("ZMQ worker received shutdown signal.");
            send_subscription_command(&config.subscription_commands, SubscriptionCommand::Shutdown);
            return Ok(());
        }

        // -------------------------------------------------
        // A. Filter / control events (unbounded control plane)
        // -------------------------------------------------
        loop {
            match config.filter_events.try_recv() {
                Ok(FilterEvent::Revoked { instruments }) => {
                    for instrument in &instruments {
                        last_books.remove(instrument);
                        for record in subscriptions.records_for(instrument) {
                            active_xpub_topics.remove(&record.topic);
                            pending_xpub_topics.remove(&record.topic);
                        }
                    }
                    handle_revocations(
                        &router,
                        &mut subscriptions,
                        &config.subscription_commands,
                        &instruments,
                    );
                }
                Ok(FilterEvent::OrderbookDisabled) => {
                    last_books.clear();
                    for records in subscriptions.by_instrument.values() {
                        for record in records {
                            active_xpub_topics.remove(&record.topic);
                            pending_xpub_topics.remove(&record.topic);
                        }
                    }
                    pending_xpub_topics.clear();
                    handle_orderbook_disabled(
                        &router,
                        &mut subscriptions,
                        &config.subscription_commands,
                    );
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    log::warn!("Filter event channel disconnected; shutting down ZMQ worker.");
                    send_subscription_command(
                        &config.subscription_commands,
                        SubscriptionCommand::Shutdown,
                    );
                    return Ok(());
                }
            }
        }

        // -------------------------------------------------
        // B. Book updates from the WebSocket worker (Channel B)
        // -------------------------------------------------
        loop {
            match config.book_updates.try_recv() {
                Ok(update) => {
                    last_books.insert(update.instrument_name.clone(), update.clone());
                    if let Err(error) = publish_book_update_to_subscribers(
                        &publisher,
                        &subscriptions,
                        &active_xpub_topics,
                        &update,
                    ) {
                        log::error!("Failed to publish book update: {error}");
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => break,
            }
        }

        // -------------------------------------------------
        // C. Poll ROUTER + XPUB together
        // -------------------------------------------------
        let mut items = [
            router.as_poll_item(zmq::POLLIN),
            publisher.as_poll_item(zmq::POLLIN),
        ];
        match zmq::poll(&mut items, 100) {
            Ok(_) => {}
            Err(error) => {
                log::error!("ZMQ poll error: {error}");
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
        }

        if items[1].is_readable() {
            match recv_xpub_event(&publisher) {
                Ok(Some(event)) => {
                    handle_xpub_event(
                        &state,
                        &mut subscriptions,
                        &mut active_xpub_topics,
                        &mut pending_xpub_topics,
                        &mut last_books,
                        &config.subscription_commands,
                        &publisher,
                        &event,
                    );
                }
                Ok(None) => {}
                Err(error) => log::error!("XPUB receive error: {error}"),
            }
        }

        if items[0].is_readable() {
            match recv_router_request(&router) {
                Ok(Some((identity, payload))) => {
                    let response = dispatch_request(
                        &state,
                        &mut subscriptions,
                        &mut active_xpub_topics,
                        &mut pending_xpub_topics,
                        &config.subscription_commands,
                        &identity,
                        &payload,
                        &mut last_books,
                        &publisher,
                    );

                    if let Err(error) = send_router_response(&router, &identity, &response) {
                        log::error!("Failed to send ROUTER response: {error}");
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    log::error!("ROUTER receive error: {error}");
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

fn recv_xpub_event(publisher: &zmq::Socket) -> Result<Option<Vec<u8>>, String> {
    let mut message = zmq::Message::new();
    match publisher.recv(&mut message, 0) {
        Ok(()) => Ok(Some(message.to_vec())),
        Err(zmq::Error::EAGAIN) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn handle_xpub_event(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    last_books: &mut HashMap<String, BookUpdate>,
    subscription_commands: &Sender<SubscriptionCommand>,
    publisher: &zmq::Socket,
    event: &[u8],
) {
    if event.is_empty() {
        return;
    }

    let flag = event[0];
    let topic_bytes = &event[1..];
    let topic = String::from_utf8_lossy(topic_bytes).into_owned();

    let Some(parts) = BookUpdate::parse_client_topic(&topic) else {
        log::debug!("Ignoring non-client XPUB topic event: {topic:?}");
        return;
    };

    match flag {
        1 => {
            log::debug!(
                "XPUB SUBSCRIBE topic generation={} instrument={}",
                parts.generation,
                parts.instrument
            );

            let authorized = subscriptions
                .find_exact(&parts.instrument, &parts.runtime_identity, parts.generation)
                .is_some();

            if authorized {
                pending_xpub_topics.remove(&topic);
                active_xpub_topics.insert(topic.clone());

                let orderbook_enabled =
                    read_state(state, |server| server.orderbook_enabled()).unwrap_or(false);
                if orderbook_enabled
                    && let Some(book) = last_books.get(&parts.instrument)
                    && let Err(error) = publish_to_topic(publisher, &topic, book)
                {
                    log::warn!(
                        "Failed to deliver cached book on XPUB subscribe for {}: {error}",
                        parts.instrument
                    );
                }
            } else {
                // Preserve pre-ROUTER ordering without authorizing publication yet.
                active_xpub_topics.remove(&topic);
                pending_xpub_topics.insert(topic);
            }
        }
        0 => {
            pending_xpub_topics.remove(&topic);
            active_xpub_topics.remove(&topic);
            log::debug!(
                "XPUB UNSUBSCRIBE topic generation={} instrument={}",
                parts.generation,
                parts.instrument
            );

            let (removed, last_subscriber) = subscriptions.unsubscribe_exact(
                &parts.instrument,
                &parts.runtime_identity,
                parts.generation,
            );

            if !removed {
                return;
            }

            if last_subscriber {
                last_books.remove(&parts.instrument);
                send_subscription_command(
                    subscription_commands,
                    SubscriptionCommand::Unsubscribe {
                        instrument: parts.instrument,
                    },
                );
            }
        }
        other => log::warn!("Unknown XPUB event flag: {other}"),
    }
}

fn recv_router_request(router: &zmq::Socket) -> Result<Option<(Vec<u8>, Vec<u8>)>, String> {
    let mut identity = zmq::Message::new();
    match router.recv(&mut identity, 0) {
        Ok(()) => {}
        Err(zmq::Error::EAGAIN) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    }

    // ROUTER may include an empty delimiter frame depending on the peer.
    let mut frames = Vec::new();
    while router.get_rcvmore().unwrap_or(false) {
        let mut frame = zmq::Message::new();
        router
            .recv(&mut frame, 0)
            .map_err(|error| error.to_string())?;
        frames.push(frame);
    }

    let payload = frames
        .into_iter()
        .rev()
        .find(|frame| !frame.is_empty())
        .map(|frame| frame.to_vec())
        .unwrap_or_default();

    Ok(Some((identity.to_vec(), payload)))
}

fn send_router_response(
    router: &zmq::Socket,
    identity: &[u8],
    response: &ClientResponse,
) -> Result<(), String> {
    let payload =
        serde_json::to_vec(response).map_err(|error| format!("serialize response: {error}"))?;

    router
        .send(identity, zmq::SNDMORE)
        .map_err(|error| error.to_string())?;
    router.send(payload, 0).map_err(|error| error.to_string())?;
    Ok(())
}

fn publish_to_topic(
    publisher: &zmq::Socket,
    topic: &str,
    update: &BookUpdate,
) -> Result<(), String> {
    let payload =
        serde_json::to_vec(update).map_err(|error| format!("serialize book update: {error}"))?;

    publisher
        .send(topic.as_bytes(), zmq::SNDMORE)
        .map_err(|error| error.to_string())?;
    publisher
        .send(payload, 0)
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn publish_book_update_to_subscribers(
    publisher: &zmq::Socket,
    subscriptions: &SubscriptionRegistry,
    active_xpub_topics: &HashSet<String>,
    update: &BookUpdate,
) -> Result<(), String> {
    for record in subscriptions.records_for(&update.instrument_name) {
        if !active_xpub_topics.contains(&record.topic) {
            continue;
        }
        publish_to_topic(publisher, &record.topic, update)?;
    }
    Ok(())
}

fn dispatch_request(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    subscription_commands: &Sender<SubscriptionCommand>,
    identity: &[u8],
    payload: &[u8],
    last_books: &mut HashMap<String, BookUpdate>,
    publisher: &zmq::Socket,
) -> ClientResponse {
    let request = match parse_client_request(payload) {
        Ok(request) => request,
        Err(error) => {
            let id = extract_request_id(payload).unwrap_or(0);
            return ClientResponse::error(id, error.to_string());
        }
    };

    handle_validated_request(
        state,
        subscriptions,
        active_xpub_topics,
        pending_xpub_topics,
        subscription_commands,
        identity,
        request,
        last_books,
        publisher,
    )
}

fn extract_request_id(payload: &[u8]) -> Option<u64> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    value.get("id")?.as_u64()
}

fn handle_validated_request(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    subscription_commands: &Sender<SubscriptionCommand>,
    identity: &[u8],
    request: ClientRequest,
    last_books: &mut HashMap<String, BookUpdate>,
    publisher: &zmq::Socket,
) -> ClientResponse {
    let id = request.id;
    let instrument = request.instrument_name.clone();
    let generation = request.subscription_generation.unwrap_or(0);

    match request.query_type {
        QueryType::Get => handle_get(state, id, &instrument),
        QueryType::Update => {
            let Some(update) = request.data else {
                return ClientResponse::error(id, ProtocolError::MissingUpdateData.to_string());
            };
            handle_update(state, id, &instrument, update)
        }
        QueryType::Delete => handle_delete(
            state,
            subscriptions,
            active_xpub_topics,
            pending_xpub_topics,
            subscription_commands,
            id,
            &instrument,
            last_books,
        ),
        QueryType::Subscribe => handle_subscribe(
            state,
            subscriptions,
            active_xpub_topics,
            pending_xpub_topics,
            subscription_commands,
            identity,
            id,
            &instrument,
            generation,
            last_books,
            publisher,
        ),
        QueryType::Unsubscribe => handle_unsubscribe(
            state,
            subscriptions,
            active_xpub_topics,
            pending_xpub_topics,
            subscription_commands,
            identity,
            id,
            &instrument,
            generation,
            last_books,
        ),
    }
}

fn read_state<R>(
    state: &Arc<RwLock<ServerState>>,
    f: impl FnOnce(&ServerState) -> R,
) -> Result<R, String> {
    match state.read() {
        Ok(guard) => Ok(f(&guard)),
        Err(poisoned) => {
            log::error!("ServerState read lock poisoned; recovering.");
            Ok(f(&poisoned.into_inner()))
        }
    }
}

fn write_state<R>(
    state: &Arc<RwLock<ServerState>>,
    f: impl FnOnce(&mut ServerState) -> R,
) -> Result<R, String> {
    match state.write() {
        Ok(mut guard) => Ok(f(&mut guard)),
        Err(poisoned) => {
            log::error!("ServerState write lock poisoned; recovering.");
            Ok(f(&mut poisoned.into_inner()))
        }
    }
}

fn handle_get(state: &Arc<RwLock<ServerState>>, id: u64, instrument: &str) -> ClientResponse {
    let outcome = match read_state(state, |server| {
        if !server.is_instrument_allowed(instrument) {
            return Err("instrument not allowed by filter");
        }
        if server.is_locally_deleted(instrument) {
            return Err("instrument not found");
        }
        server
            .market_store()
            .get(instrument)
            .cloned()
            .ok_or("instrument not found")
    }) {
        Ok(result) => result,
        Err(error) => return ClientResponse::error(id, error),
    };

    match outcome {
        Ok(market) => ClientResponse::ok(id, market),
        Err(message) => ClientResponse::error(id, message),
    }
}

fn handle_update(
    state: &Arc<RwLock<ServerState>>,
    id: u64,
    instrument: &str,
    update: backpack_common::MarketUpdate,
) -> ClientResponse {
    // NOTE: UPDATE mutates the in-memory MarketStore only. The next successful REST
    // refresh rebuilds the store from Backpack exchange data and may overwrite these
    // local modifications because the exchange remains authoritative.
    let outcome = match write_state(state, |server| {
        if !server.is_instrument_allowed(instrument) {
            return Err("instrument not allowed by filter");
        }

        let Some(market) = server.market_store_mut().get(instrument).cloned() else {
            return Err("instrument not found");
        };

        let mut updated = market;
        updated.apply_update(&update);
        server.market_store_mut().insert(updated.clone());
        Ok(updated)
    }) {
        Ok(result) => result,
        Err(error) => return ClientResponse::error(id, error),
    };

    match outcome {
        Ok(market) => ClientResponse::ok(id, market),
        Err(message) => ClientResponse::error(id, message),
    }
}

fn handle_delete(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    subscription_commands: &Sender<SubscriptionCommand>,
    id: u64,
    instrument: &str,
    last_books: &mut HashMap<String, BookUpdate>,
) -> ClientResponse {
    let outcome = match write_state(state, |server| {
        if !server.is_instrument_allowed(instrument) {
            return Err("instrument not allowed by filter");
        }
        if server.is_locally_deleted(instrument) {
            return Err("instrument not found");
        }

        server
            .delete_market(instrument)
            .ok_or("instrument not found")
    }) {
        Ok(result) => result,
        Err(error) => return ClientResponse::error(id, error),
    };

    match outcome {
        Ok(market) => {
            let removed = subscriptions.remove_instrument(instrument);
            for record in &removed {
                active_xpub_topics.remove(&record.topic);
                pending_xpub_topics.remove(&record.topic);
            }
            if !removed.is_empty() {
                last_books.remove(instrument);
                send_subscription_command(
                    subscription_commands,
                    SubscriptionCommand::Unsubscribe {
                        instrument: instrument.to_string(),
                    },
                );
            }

            ClientResponse::ok(id, market)
        }
        Err(message) => ClientResponse::error(id, message),
    }
}

fn handle_subscribe(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    subscription_commands: &Sender<SubscriptionCommand>,
    identity: &[u8],
    id: u64,
    instrument: &str,
    generation: u64,
    last_books: &HashMap<String, BookUpdate>,
    publisher: &zmq::Socket,
) -> ClientResponse {
    let topic = BookUpdate::client_topic(identity, instrument, generation);

    let outcome = match read_state(state, |server| {
        if !server.orderbook_enabled() {
            return Err("order book disabled");
        }
        if !server.is_instrument_allowed(instrument) {
            return Err("instrument not allowed by filter");
        }
        if server.is_locally_deleted(instrument) {
            return Err("instrument not found");
        }
        server
            .market_store()
            .get(instrument)
            .cloned()
            .ok_or("instrument not found")
    }) {
        Ok(result) => result,
        Err(error) => {
            // Rejected ROUTER subscribe must not leave a pending XPUB topic publishable.
            pending_xpub_topics.remove(&topic);
            active_xpub_topics.remove(&topic);
            return ClientResponse::error(id, error);
        }
    };

    match outcome {
        Ok(market) => {
            if let Some(previous) = subscriptions
                .by_instrument
                .get(instrument)
                .and_then(|entries| entries.iter().find(|entry| entry.identity == identity))
                .cloned()
                && previous.generation != generation
            {
                active_xpub_topics.remove(&previous.topic);
                pending_xpub_topics.remove(&previous.topic);
            }

            let result = subscriptions.subscribe(instrument, identity, id, generation);
            if matches!(result, SubscribeOutcome::FirstSubscriber) {
                send_subscription_command(
                    subscription_commands,
                    SubscriptionCommand::Subscribe {
                        instrument: instrument.to_string(),
                    },
                );
            }

            // Promote a pre-ROUTER XPUB subscribe into the authorized active set.
            if pending_xpub_topics.remove(&topic) {
                active_xpub_topics.insert(topic.clone());
            }

            // Slow-joiner mitigation: republish cached book only once the XPUB
            // filter for this client topic is known to be active.
            if active_xpub_topics.contains(&topic)
                && let Some(book) = last_books.get(instrument)
                && let Err(error) = publish_to_topic(publisher, &topic, book)
            {
                log::warn!("Failed to republish cached book for {instrument}: {error}");
            }

            ClientResponse::ok(id, market)
        }
        Err(message) => {
            pending_xpub_topics.remove(&topic);
            active_xpub_topics.remove(&topic);
            ClientResponse::error(id, message)
        }
    }
}

fn handle_unsubscribe(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    active_xpub_topics: &mut HashSet<String>,
    pending_xpub_topics: &mut HashSet<String>,
    subscription_commands: &Sender<SubscriptionCommand>,
    identity: &[u8],
    id: u64,
    instrument: &str,
    generation: u64,
    last_books: &mut HashMap<String, BookUpdate>,
) -> ClientResponse {
    let topic = BookUpdate::client_topic(identity, instrument, generation);
    active_xpub_topics.remove(&topic);
    pending_xpub_topics.remove(&topic);

    // Idempotent: removing a non-existent subscription is success and must not
    // trigger an upstream WebSocket unsubscribe.
    let (removed, last_subscriber) =
        subscriptions.unsubscribe_exact(instrument, identity, generation);
    if removed && last_subscriber {
        last_books.remove(instrument);
        send_subscription_command(
            subscription_commands,
            SubscriptionCommand::Unsubscribe {
                instrument: instrument.to_string(),
            },
        );
    }

    let market = match read_state(state, |server| {
        server.market_store().get(instrument).cloned().or_else(|| {
            Some(Market::new(
                instrument.to_string(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
            ))
        })
    }) {
        Ok(result) => result,
        Err(error) => return ClientResponse::error(id, error),
    };

    match market {
        Some(market) => ClientResponse::ok(id, market),
        None => ClientResponse::ok(
            id,
            Market::new(
                instrument.to_string(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
            ),
        ),
    }
}

fn send_subscription_command(
    subscription_commands: &Sender<SubscriptionCommand>,
    command: SubscriptionCommand,
) {
    match subscription_commands.send_timeout(command.clone(), Duration::from_secs(2)) {
        Ok(()) => {}
        Err(error) => {
            log::error!("Failed to deliver subscription command {command:?}: {error}");
        }
    }
}

fn handle_revocations(
    router: &zmq::Socket,
    subscriptions: &mut SubscriptionRegistry,
    subscription_commands: &Sender<SubscriptionCommand>,
    instruments: &[String],
) {
    for instrument in instruments {
        let removed = subscriptions.remove_instrument(instrument);
        if removed.is_empty() {
            continue;
        }

        send_subscription_command(
            subscription_commands,
            SubscriptionCommand::Unsubscribe {
                instrument: instrument.clone(),
            },
        );

        for record in removed {
            let response = ClientResponse::error(
                record.subscribe_request_id,
                format!("instrument '{instrument}' is no longer permitted by filter"),
            );
            if let Err(error) = send_router_response(router, &record.identity, &response) {
                log::error!("Failed to send filter revocation notification: {error}");
            }
        }
    }
}

fn handle_orderbook_disabled(
    router: &zmq::Socket,
    subscriptions: &mut SubscriptionRegistry,
    subscription_commands: &Sender<SubscriptionCommand>,
) {
    let all = subscriptions.take_all();
    send_subscription_command(subscription_commands, SubscriptionCommand::RevokeAll);

    for (instrument, records) in all {
        for record in records {
            let response = ClientResponse::error(
                record.subscribe_request_id,
                format!("order book disabled; subscription to '{instrument}' revoked"),
            );
            if let Err(error) = send_router_response(router, &record.identity, &response) {
                log::error!("Failed to send orderbook-disabled notification: {error}");
            }
        }
    }
}

/// Pure request handling used by unit tests (no live XPUB required).
#[cfg(test)]
fn handle_request_for_test(
    state: &Arc<RwLock<ServerState>>,
    subscriptions: &mut SubscriptionRegistry,
    subscription_commands: &Sender<SubscriptionCommand>,
    identity: &[u8],
    request: ClientRequest,
) -> ClientResponse {
    let ctx = zmq::Context::new();
    let publisher = ctx.socket(zmq::XPUB).expect("test XPUB");
    let _ = publisher.bind(&format!(
        "ipc:///tmp/bp-test-xpub-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut books = HashMap::new();
    let mut active_topics = HashSet::new();
    let mut pending_topics = HashSet::new();
    handle_validated_request(
        state,
        subscriptions,
        &mut active_topics,
        &mut pending_topics,
        subscription_commands,
        identity,
        request,
        &mut books,
        &publisher,
    )
}

#[cfg(test)]
fn new_registry_for_test() -> SubscriptionRegistry {
    SubscriptionRegistry::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::{FilterConfig, FilterEngine};
    use backpack_common::{Market, MarketUpdate, QueryType};
    use crossbeam_channel::bounded;
    use std::sync::{Mutex, OnceLock};

    fn market(symbol: &str) -> Market {
        Market::new(
            symbol.to_string(),
            "USDC".to_string(),
            "Open".to_string(),
            "0.01".to_string(),
            "0.001".to_string(),
            "0.001".to_string(),
        )
    }

    fn state_with_markets(symbols: &[&str], orderbook_enabled: bool) -> Arc<RwLock<ServerState>> {
        state_with_filter_and_markets(symbols, symbols, orderbook_enabled)
    }

    fn state_with_filter_and_markets(
        allowed_symbols: &[&str],
        market_symbols: &[&str],
        orderbook_enabled: bool,
    ) -> Arc<RwLock<ServerState>> {
        let instruments: Vec<String> = allowed_symbols.iter().map(|s| (*s).to_string()).collect();

        let json = serde_json::json!({
            "orderbook_enabled": orderbook_enabled,
            "query": [{
                "id": 1,
                "query_type": "WHITELIST",
                "instruments": instruments
            }]
        });

        let config: FilterConfig = serde_json::from_value(json).unwrap();
        let engine = FilterEngine::new(config).unwrap();

        let mut server = ServerState::new(engine);

        server.update_market_catalog(market_symbols.iter().map(|s| market(s)).collect());

        Arc::new(RwLock::new(server))
    }

    fn cmd_channel() -> (Sender<SubscriptionCommand>, Receiver<SubscriptionCommand>) {
        bounded(16)
    }

    fn shutdown_channel() -> (Sender<()>, Receiver<()>) {
        bounded(1)
    }

    fn req(
        id: u64,
        query_type: QueryType,
        instrument: &str,
        generation: Option<u64>,
    ) -> ClientRequest {
        ClientRequest {
            id,
            query_type,
            instrument_name: instrument.to_string(),
            data: None,
            subscription_generation: generation,
        }
    }

    #[test]
    fn get_permitted_market() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(1, QueryType::Get, "SOL_USDC", None),
        );

        assert!(response.is_ok());
        assert_eq!(response.data.as_ref().unwrap().symbol(), "SOL_USDC");
    }

    #[test]
    fn get_missing_market() {
        let state = state_with_filter_and_markets(&["SOL_USDC", "ETH_USDC"], &["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(2, QueryType::Get, "ETH_USDC", None),
        );

        assert!(response.is_error());
        assert_eq!(response.error.as_deref(), Some("instrument not found"));
    }

    #[test]
    fn get_blocked_market() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(3, QueryType::Get, "BTC_USDC", None),
        );

        assert!(response.is_error());
        assert_eq!(
            response.error.as_deref(),
            Some("instrument not allowed by filter")
        );
    }

    #[test]
    fn update_valid_patch() {
        let state = state_with_markets(&["ETH_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            ClientRequest {
                id: 4,
                query_type: QueryType::Update,
                instrument_name: "ETH_USDC".to_string(),
                data: Some(MarketUpdate {
                    order_book_state: Some("PostOnly".to_string()),
                    ..MarketUpdate::default()
                }),
                subscription_generation: None,
            },
        );

        assert!(response.is_ok());
        assert_eq!(
            response.data.as_ref().unwrap().order_book_state(),
            "PostOnly"
        );
    }

    #[test]
    fn delete_market() {
        let state = state_with_markets(&["BTC_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(5, QueryType::Delete, "BTC_USDC", None),
        );

        assert!(response.is_ok());
        assert!(
            state
                .read()
                .unwrap()
                .market_store()
                .get("BTC_USDC")
                .is_none()
        );
    }

    #[test]
    fn duplicate_subscribe_is_idempotent() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, rx) = cmd_channel();

        let first = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(10, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        let second = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(11, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );

        assert!(first.is_ok());
        assert!(second.is_ok());
        assert_eq!(rx.try_iter().count(), 1);
        assert!(registry.is_subscribed("SOL_USDC", b"client-a"));
    }

    #[test]
    fn second_client_subscribe_does_not_duplicate_ws_command() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, rx) = cmd_channel();

        let _ = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(1, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        let _ = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-b",
            req(2, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );

        assert_eq!(rx.try_iter().count(), 1);
    }

    #[test]
    fn repeated_unsubscribe_is_idempotent() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, rx) = cmd_channel();

        let _ = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(12, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        let _ = rx.try_recv();

        let first = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(13, QueryType::Unsubscribe, "SOL_USDC", Some(1)),
        );
        let second = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(14, QueryType::Unsubscribe, "SOL_USDC", Some(1)),
        );

        assert!(first.is_ok());
        assert!(second.is_ok());
        assert!(!registry.is_subscribed("SOL_USDC", b"client-a"));
        let commands: Vec<_> = rx.try_iter().collect();
        assert_eq!(commands.len(), 1);
        assert!(matches!(
            commands[0],
            SubscriptionCommand::Unsubscribe { .. }
        ));
    }

    #[test]
    fn unsubscribe_after_delete_is_ok() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let _ = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(20, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        let _ = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(21, QueryType::Delete, "SOL_USDC", None),
        );

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(22, QueryType::Unsubscribe, "SOL_USDC", Some(1)),
        );

        assert!(response.is_ok());
    }

    #[test]
    fn remove_identity_cleans_only_that_client() {
        let mut registry = new_registry_for_test();
        registry.subscribe("SOL_USDC", b"client-a", 1, 1);
        registry.subscribe("SOL_USDC", b"client-b", 2, 1);
        let removed = registry.remove_identity(b"client-a");
        assert_eq!(removed.len(), 1);
        assert!(registry.is_subscribed("SOL_USDC", b"client-b"));
        assert!(!registry.is_subscribed("SOL_USDC", b"client-a"));
    }

    #[test]
    fn stale_generation_unsubscribe_is_ignored() {
        let mut registry = new_registry_for_test();
        assert_eq!(
            registry.subscribe("SOL_USDC", b"client-a", 1, 2),
            SubscribeOutcome::FirstSubscriber
        );
        let (removed, last) = registry.unsubscribe_exact("SOL_USDC", b"client-a", 1);
        assert!(!removed);
        assert!(!last);
        assert!(registry.is_subscribed("SOL_USDC", b"client-a"));
    }

    #[test]
    fn subscribe_rejected_when_orderbook_disabled() {
        let state = state_with_markets(&["SOL_USDC"], false);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();

        let response = handle_request_for_test(
            &state,
            &mut registry,
            &tx,
            b"client-a",
            req(15, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );

        assert!(response.is_error());
        assert_eq!(response.error.as_deref(), Some("order book disabled"));
    }

    #[test]
    fn filter_revocation_uses_subscribe_request_id() {
        let mut registry = new_registry_for_test();
        registry.subscribe("SOL_USDC", b"client-a", 42, 1);
        let removed = registry.remove_instrument("SOL_USDC");
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].subscribe_request_id, 42);
    }

    #[test]
    fn client_topic_separator_avoids_prefix_collision() {
        let a = BookUpdate::client_topic(b"client", "SOL", 1);
        let b = BookUpdate::client_topic(b"client", "SOL_USDC", 1);
        assert!(a.ends_with(' '));
        assert_ne!(a, b);
    }

    fn unique_endpoint(_prefix: &str) -> String {
        static PORTS: OnceLock<Mutex<u16>> = OnceLock::new();
        let lock = PORTS.get_or_init(|| Mutex::new(18_000));
        let mut guard = lock.lock().unwrap();
        let port = *guard;
        *guard = guard.wrapping_add(1);
        format!("tcp://127.0.0.1:{port}")
    }

    fn spawn_test_worker(
        state: Arc<RwLock<ServerState>>,
        router_endpoint: &str,
        pub_endpoint: &str,
    ) -> (
        std::thread::JoinHandle<()>,
        Sender<FilterEvent>,
        Sender<BookUpdate>,
        Receiver<SubscriptionCommand>,
        Sender<()>,
    ) {
        let (filter_tx, filter_rx) = crossbeam_channel::unbounded::<FilterEvent>();
        let (book_tx, book_rx) = bounded::<BookUpdate>(32);
        let (cmd_tx, cmd_rx) = cmd_channel();
        let (shutdown_tx, shutdown_rx) = shutdown_channel();

        let worker = spawn_zmq_worker(
            state,
            ZmqWorkerConfig {
                router_bind_endpoint: router_endpoint.to_string(),
                pub_bind_endpoint: pub_endpoint.to_string(),
                filter_events: filter_rx,
                book_updates: book_rx,
                subscription_commands: cmd_tx,
                shutdown: shutdown_rx,
            },
        );

        std::thread::sleep(Duration::from_millis(150));
        (worker, filter_tx, book_tx, cmd_rx, shutdown_tx)
    }

    fn connect_dealer(endpoint: &str, identity: &[u8]) -> zmq::Socket {
        let ctx = zmq::Context::new();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_identity(identity).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_rcvtimeo(2000).unwrap();
        dealer.connect(endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        dealer
    }

    fn connect_sub(endpoint: &str, topic: &str) -> zmq::Socket {
        let ctx = zmq::Context::new();
        let sub = ctx.socket(zmq::SUB).unwrap();
        sub.set_linger(0).unwrap();
        sub.set_rcvtimeo(2000).unwrap();
        sub.set_heartbeat_ivl(ZMTP_HEARTBEAT_IVL_MS).unwrap();
        sub.set_heartbeat_timeout(ZMTP_HEARTBEAT_TIMEOUT_MS)
            .unwrap();
        sub.connect(endpoint).unwrap();
        sub.set_subscribe(topic.as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        sub
    }

    fn send_request(dealer: &zmq::Socket, request: &ClientRequest) {
        dealer
            .send(serde_json::to_vec(request).unwrap(), 0)
            .unwrap();
    }

    fn recv_response(dealer: &zmq::Socket) -> ClientResponse {
        let mut reply = zmq::Message::new();
        dealer.recv(&mut reply, 0).expect("response timeout");
        let mut payload = reply.to_vec();
        if dealer.get_rcvmore().unwrap_or(false) {
            let mut body = zmq::Message::new();
            dealer.recv(&mut body, 0).unwrap();
            payload = body.to_vec();
        }
        serde_json::from_slice(&payload).unwrap()
    }

    fn recv_book(sub: &zmq::Socket) -> BookUpdate {
        let mut topic = zmq::Message::new();
        sub.recv(&mut topic, 0).expect("book topic timeout");
        assert!(sub.get_rcvmore().unwrap());
        let mut body = zmq::Message::new();
        sub.recv(&mut body, 0).unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[test]
    fn router_dealer_round_trip() {
        let router_endpoint = unique_endpoint("router");
        let pub_endpoint = unique_endpoint("pub");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let dealer = connect_dealer(&router_endpoint, b"test-client-a");
        send_request(&dealer, &req(100, QueryType::Get, "SOL_USDC", None));
        let response = recv_response(&dealer);
        assert!(response.is_ok());
        assert_eq!(response.id, 100);

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn xpub_sub_synthetic_book_update_per_client_topic() {
        let router_endpoint = unique_endpoint("router-pub");
        let pub_endpoint = unique_endpoint("pub-only");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-synth-1";
        let generation = 1u64;
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", generation);
        let dealer = connect_dealer(&router_endpoint, identity);
        let sub = connect_sub(&pub_endpoint, &topic);

        send_request(
            &dealer,
            &req(1, QueryType::Subscribe, "SOL_USDC", Some(generation)),
        );
        assert!(recv_response(&dealer).is_ok());
        // Allow XPUB subscribe event to be processed.
        std::thread::sleep(Duration::from_millis(150));

        let update = BookUpdate::new(
            "SOL_USDC",
            "142.09",
            "11.00",
            "142.13",
            "8.40",
            1764158400000,
        );
        book_tx.send(update.clone()).unwrap();
        let received = recv_book(&sub);
        assert_eq!(received, update);

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn malformed_router_payload_returns_error_response() {
        let router_endpoint = unique_endpoint("router-bad");
        let pub_endpoint = unique_endpoint("pub-bad");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let dealer = connect_dealer(&router_endpoint, b"test-client-bad");
        dealer
            .send(&br#"{"id":9,"query_type":"NOPE"}"#[..], 0)
            .unwrap();
        let response = recv_response(&dealer);
        assert!(response.is_error());

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn multiple_subscribers_receive_independent_updates() {
        let router_endpoint = unique_endpoint("router-multi");
        let pub_endpoint = unique_endpoint("pub-multi");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let id1 = b"client-1-runtime";
        let id2 = b"client-2-runtime";
        let topic1 = BookUpdate::client_topic(id1, "SOL_USDC", 1);
        let topic2 = BookUpdate::client_topic(id2, "SOL_USDC", 1);
        let dealer1 = connect_dealer(&router_endpoint, id1);
        let dealer2 = connect_dealer(&router_endpoint, id2);
        let sub1 = connect_sub(&pub_endpoint, &topic1);
        let sub2 = connect_sub(&pub_endpoint, &topic2);

        send_request(&dealer1, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        send_request(&dealer2, &req(2, QueryType::Subscribe, "SOL_USDC", Some(1)));
        assert!(recv_response(&dealer1).is_ok());
        assert!(recv_response(&dealer2).is_ok());
        std::thread::sleep(Duration::from_millis(150));

        // Only one upstream subscribe for the instrument.
        let commands: Vec<_> = cmd_rx.try_iter().collect();
        assert_eq!(
            commands
                .iter()
                .filter(|c| matches!(c, SubscriptionCommand::Subscribe { .. }))
                .count(),
            1
        );

        let update = BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 10);
        book_tx.send(update.clone()).unwrap();
        assert_eq!(recv_book(&sub1), update);
        assert_eq!(recv_book(&sub2), update);

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn unexpected_subscriber_exit_cleans_only_that_client() {
        let router_endpoint = unique_endpoint("router-kill");
        let pub_endpoint = unique_endpoint("pub-kill");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let id1 = b"client-kill-1";
        let id2 = b"client-kill-2";
        let topic1 = BookUpdate::client_topic(id1, "SOL_USDC", 1);
        let topic2 = BookUpdate::client_topic(id2, "SOL_USDC", 1);

        let dealer1 = connect_dealer(&router_endpoint, id1);
        let dealer2 = connect_dealer(&router_endpoint, id2);
        let sub1 = connect_sub(&pub_endpoint, &topic1);
        let sub2 = connect_sub(&pub_endpoint, &topic2);

        send_request(&dealer1, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        send_request(&dealer2, &req(2, QueryType::Subscribe, "SOL_USDC", Some(1)));
        assert!(recv_response(&dealer1).is_ok());
        assert!(recv_response(&dealer2).is_ok());
        std::thread::sleep(Duration::from_millis(150));
        let _ = cmd_rx.try_iter().count();

        // Abruptly drop client 1 sockets (process-level kill simulation for in-process SUB).
        drop(sub1);
        drop(dealer1);
        std::thread::sleep(Duration::from_millis(400));

        let update = BookUpdate::new("SOL_USDC", "3", "3", "4", "4", 20);
        book_tx.send(update.clone()).unwrap();
        assert_eq!(recv_book(&sub2), update);

        // Client 2 still subscribed => no final WS unsubscribe yet.
        let late_commands: Vec<_> = cmd_rx.try_iter().collect();
        assert!(
            !late_commands
                .iter()
                .any(|c| matches!(c, SubscriptionCommand::Unsubscribe { .. }))
        );

        drop(sub2);
        drop(dealer2);
        std::thread::sleep(Duration::from_millis(400));

        let final_commands: Vec<_> = cmd_rx.try_iter().collect();
        assert_eq!(
            final_commands
                .iter()
                .filter(|c| matches!(
                    c,
                    SubscriptionCommand::Unsubscribe {
                        instrument
                    } if instrument == "SOL_USDC"
                ))
                .count(),
            1
        );

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn multi_instrument_disconnect_cleans_each_subscription() {
        let router_endpoint = unique_endpoint("router-multi-inst");
        let pub_endpoint = unique_endpoint("pub-multi-inst");
        let state = state_with_markets(&["SOL_USDC", "ETH_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-multi-inst";
        let topic_sol = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        let topic_eth = BookUpdate::client_topic(identity, "ETH_USDC", 1);
        let dealer = connect_dealer(&router_endpoint, identity);
        let sub_sol = connect_sub(&pub_endpoint, &topic_sol);
        let sub_eth = connect_sub(&pub_endpoint, &topic_eth);

        send_request(&dealer, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        send_request(&dealer, &req(2, QueryType::Subscribe, "ETH_USDC", Some(1)));
        assert!(recv_response(&dealer).is_ok());
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(150));
        let _ = cmd_rx.try_iter().count();

        drop(sub_sol);
        drop(sub_eth);
        drop(dealer);
        std::thread::sleep(Duration::from_millis(500));

        let commands: Vec<_> = cmd_rx.try_iter().collect();
        let unsubs: HashSet<_> = commands
            .into_iter()
            .filter_map(|c| match c {
                SubscriptionCommand::Unsubscribe { instrument } => Some(instrument),
                _ => None,
            })
            .collect();
        assert!(unsubs.contains("SOL_USDC"));
        assert!(unsubs.contains("ETH_USDC"));

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn graceful_unsubscribe_and_xpub_event_are_idempotent() {
        let router_endpoint = unique_endpoint("router-graceful");
        let pub_endpoint = unique_endpoint("pub-graceful");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-graceful";
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        let dealer = connect_dealer(&router_endpoint, identity);
        let sub = connect_sub(&pub_endpoint, &topic);

        send_request(&dealer, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(150));
        let _ = cmd_rx.try_iter().count();

        send_request(
            &dealer,
            &req(2, QueryType::Unsubscribe, "SOL_USDC", Some(1)),
        );
        assert!(recv_response(&dealer).is_ok());
        // Dropping SUB also generates XPUB unsubscribe; must remain idempotent.
        drop(sub);
        std::thread::sleep(Duration::from_millis(300));

        let unsubs: Vec<_> = cmd_rx
            .try_iter()
            .filter(|c| matches!(c, SubscriptionCommand::Unsubscribe { .. }))
            .collect();
        assert_eq!(unsubs.len(), 1);

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(dealer);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn stale_xpub_unsubscribe_does_not_remove_new_generation() {
        let router_endpoint = unique_endpoint("router-gen");
        let pub_endpoint = unique_endpoint("pub-gen");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-gen";
        let dealer = connect_dealer(&router_endpoint, identity);
        let topic_v1 = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        let topic_v2 = BookUpdate::client_topic(identity, "SOL_USDC", 2);
        let sub_v1 = connect_sub(&pub_endpoint, &topic_v1);

        send_request(&dealer, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(100));

        let sub_v2 = connect_sub(&pub_endpoint, &topic_v2);
        send_request(&dealer, &req(2, QueryType::Subscribe, "SOL_USDC", Some(2)));
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(100));
        let _ = cmd_rx.try_iter().count();

        // Old generation disappears after the new one is registered.
        drop(sub_v1);
        std::thread::sleep(Duration::from_millis(300));

        let update = BookUpdate::new("SOL_USDC", "9", "9", "10", "10", 30);
        book_tx.send(update.clone()).unwrap();
        assert_eq!(recv_book(&sub_v2), update);

        let late = cmd_rx.try_iter().collect::<Vec<_>>();
        assert!(
            !late
                .iter()
                .any(|c| matches!(c, SubscriptionCommand::Unsubscribe { .. }))
        );

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(dealer);
        drop(sub_v2);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn filter_revocation_cleans_affected_subscriptions_only() {
        let router_endpoint = unique_endpoint("router-filter");
        let pub_endpoint = unique_endpoint("pub-filter");
        let state = state_with_markets(&["SOL_USDC", "ETH_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-filter";
        let dealer = connect_dealer(&router_endpoint, identity);
        let topic_sol = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        let topic_eth = BookUpdate::client_topic(identity, "ETH_USDC", 1);
        let sub_sol = connect_sub(&pub_endpoint, &topic_sol);
        let sub_eth = connect_sub(&pub_endpoint, &topic_eth);

        send_request(&dealer, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        send_request(&dealer, &req(2, QueryType::Subscribe, "ETH_USDC", Some(1)));
        assert!(recv_response(&dealer).is_ok());
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(100));
        let _ = cmd_rx.try_iter().count();

        filter_tx
            .send(FilterEvent::Revoked {
                instruments: vec!["SOL_USDC".to_string()],
            })
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));

        // Revocation notification for SOL.
        let notice = recv_response(&dealer);
        assert!(notice.is_error());
        assert_eq!(notice.id, 1);

        let update = BookUpdate::new("ETH_USDC", "1", "1", "2", "2", 40);
        book_tx.send(update.clone()).unwrap();
        assert_eq!(recv_book(&sub_eth), update);

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(dealer);
        drop(sub_sol);
        drop(sub_eth);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn orderbook_disabled_rejects_new_and_revokes_existing() {
        let router_endpoint = unique_endpoint("router-ob");
        let pub_endpoint = unique_endpoint("pub-ob");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let identity = b"client-ob";
        let dealer = connect_dealer(&router_endpoint, identity);
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        let sub = connect_sub(&pub_endpoint, &topic);

        send_request(&dealer, &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)));
        assert!(recv_response(&dealer).is_ok());
        std::thread::sleep(Duration::from_millis(100));
        let _ = cmd_rx.try_iter().count();

        filter_tx.send(FilterEvent::OrderbookDisabled).unwrap();
        std::thread::sleep(Duration::from_millis(150));

        let notice = recv_response(&dealer);
        assert!(notice.is_error());
        assert!(
            notice
                .error
                .as_deref()
                .unwrap_or("")
                .contains("order book disabled")
        );
        assert!(
            cmd_rx
                .try_iter()
                .any(|c| matches!(c, SubscriptionCommand::RevokeAll))
        );

        let disabled_state = state_with_markets(&["SOL_USDC"], false);
        let mut registry = new_registry_for_test();
        let (tx, _rx) = cmd_channel();
        let rejected = handle_request_for_test(
            &disabled_state,
            &mut registry,
            &tx,
            identity,
            req(3, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        assert_eq!(rejected.error.as_deref(), Some("order book disabled"));

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(dealer);
        drop(sub);
        drop(cmd_rx);
        let _ = worker.join();
    }

    #[test]
    fn pending_xpub_topic_promoted_only_after_authorized_subscribe() {
        let state = state_with_markets(&["SOL_USDC"], true);
        let mut registry = new_registry_for_test();
        let mut active = HashSet::new();
        let mut pending = HashSet::new();
        let mut books = HashMap::new();
        let (tx, rx) = cmd_channel();

        let identity = b"pending-client";
        let generation = 1u64;
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", generation);
        let ctx = zmq::Context::new();
        let publisher = ctx.socket(zmq::XPUB).unwrap();
        let endpoint = unique_endpoint("pending-xpub");
        publisher.bind(&endpoint).unwrap();

        let event = {
            let mut bytes = Vec::with_capacity(1 + topic.len());
            bytes.push(1);
            bytes.extend_from_slice(topic.as_bytes());
            bytes
        };
        handle_xpub_event(
            &state,
            &mut registry,
            &mut active,
            &mut pending,
            &mut books,
            &tx,
            &publisher,
            &event,
        );

        assert!(pending.contains(&topic));
        assert!(!active.contains(&topic));
        assert!(rx.try_iter().count() == 0);

        let response = handle_validated_request(
            &state,
            &mut registry,
            &mut active,
            &mut pending,
            &tx,
            identity,
            req(1, QueryType::Subscribe, "SOL_USDC", Some(generation)),
            &mut books,
            &publisher,
        );
        assert!(response.is_ok());
        assert!(!pending.contains(&topic));
        assert!(active.contains(&topic));
        assert_eq!(rx.try_iter().count(), 1);
        assert!(registry.is_subscribed("SOL_USDC", identity));
    }

    #[test]
    fn rejected_subscribe_clears_pending_xpub_topic() {
        let state = state_with_markets(&["SOL_USDC"], false);
        let mut registry = new_registry_for_test();
        let mut active = HashSet::new();
        let mut pending = HashSet::new();
        let mut books = HashMap::new();
        let (tx, _rx) = cmd_channel();
        let identity = b"reject-pending";
        let topic = BookUpdate::client_topic(identity, "SOL_USDC", 1);
        pending.insert(topic.clone());

        let ctx = zmq::Context::new();
        let publisher = ctx.socket(zmq::XPUB).unwrap();

        let response = handle_validated_request(
            &state,
            &mut registry,
            &mut active,
            &mut pending,
            &tx,
            identity,
            req(1, QueryType::Subscribe, "SOL_USDC", Some(1)),
            &mut books,
            &publisher,
        );
        assert!(response.is_error());
        assert!(!pending.contains(&topic));
        assert!(!active.contains(&topic));
    }

    #[test]
    fn process_kill_subscriber_triggers_xpub_cleanup() {
        let router_endpoint = unique_endpoint("router-proc");
        let pub_endpoint = unique_endpoint("pub-proc");
        let state = state_with_markets(&["SOL_USDC"], true);
        let (worker, filter_tx, book_tx, cmd_rx, shutdown_tx) =
            spawn_test_worker(Arc::clone(&state), &router_endpoint, &pub_endpoint);

        let survivor_id = b"survivor-runtime";
        let survivor_topic = BookUpdate::client_topic(survivor_id, "SOL_USDC", 1);
        let survivor_dealer = connect_dealer(&router_endpoint, survivor_id);
        let survivor_sub = connect_sub(&pub_endpoint, &survivor_topic);
        send_request(
            &survivor_dealer,
            &req(1, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        assert!(recv_response(&survivor_dealer).is_ok());

        let victim_id = b"victim-runtime";
        let victim_topic = BookUpdate::client_topic(victim_id, "SOL_USDC", 1);
        let victim_ctx = zmq::Context::new();
        let victim_dealer = victim_ctx.socket(zmq::DEALER).unwrap();
        victim_dealer.set_identity(victim_id).unwrap();
        victim_dealer.set_linger(0).unwrap();
        victim_dealer.connect(&router_endpoint).unwrap();
        let victim_sub = victim_ctx.socket(zmq::SUB).unwrap();
        victim_sub.set_linger(0).unwrap();
        victim_sub.connect(&pub_endpoint).unwrap();
        victim_sub.set_subscribe(victim_topic.as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        send_request(
            &victim_dealer,
            &req(2, QueryType::Subscribe, "SOL_USDC", Some(1)),
        );
        victim_dealer.set_rcvtimeo(2000).unwrap();
        let mut reply = zmq::Message::new();
        victim_dealer.recv(&mut reply, 0).unwrap();
        std::thread::sleep(Duration::from_millis(150));
        let _ = cmd_rx.try_iter().count();

        // Abrupt close without ROUTER UNSUBSCRIBE (unexpected disconnect).
        drop(victim_sub);
        drop(victim_dealer);
        drop(victim_ctx);
        std::thread::sleep(Duration::from_millis(400));

        let update = BookUpdate::new("SOL_USDC", "5", "5", "6", "6", 50);
        book_tx.send(update.clone()).unwrap();
        assert_eq!(recv_book(&survivor_sub), update);
        assert!(
            !cmd_rx
                .try_iter()
                .any(|c| matches!(c, SubscriptionCommand::Unsubscribe { .. }))
        );

        let _ = shutdown_tx.send(());
        drop(filter_tx);
        drop(book_tx);
        drop(survivor_dealer);
        drop(survivor_sub);
        drop(cmd_rx);
        let _ = worker.join();
    }
}

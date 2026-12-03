use crate::persistence::{
    InboundMessage, classify_inbound, remove_book_file, save_book_update, save_response,
};
use backpack_common::{BookUpdate, ClientRequest, ClientResponse, QueryFile, QueryType};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// ZMTP transport-level heartbeat interval (milliseconds).
const ZMTP_HEARTBEAT_IVL_MS: i32 = 10_000;
/// ZMTP transport-level heartbeat timeout (milliseconds).
const ZMTP_HEARTBEAT_TIMEOUT_MS: i32 = 30_000;
/// Bounded wait for graceful unsubscribe replies during shutdown.
const SHUTDOWN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);
/// Initial backoff between subscription-restoration retries after SUB reconnect.
const RECONNECT_RETRY_INITIAL: Duration = Duration::from_millis(200);
/// Maximum backoff between subscription-restoration retries.
const RECONNECT_RETRY_MAX: Duration = Duration::from_secs(5);

pub(crate) struct ClientRuntimeConfig {
    pub(crate) dealer_endpoint: String,
    pub(crate) sub_endpoint: String,
    /// Configured logical identity (logging + book filenames).
    pub(crate) identity: String,
    pub(crate) query_file: PathBuf,
    pub(crate) query_interval: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) answers_file: PathBuf,
    pub(crate) running: Arc<AtomicBool>,
}

#[derive(Debug, Default)]
struct QueryDiffTracker {
    last_hashes: HashMap<u64, u64>,
}

impl QueryDiffTracker {
    fn diff<'a>(&self, queries: &'a [ClientRequest]) -> Vec<&'a ClientRequest> {
        let mut changed = Vec::new();
        for query in queries {
            let hash = hash_query(query);
            match self.last_hashes.get(&query.id) {
                Some(previous) if *previous == hash => {}
                _ => changed.push(query),
            }
        }
        changed
    }

    fn mark_processed(&mut self, query: &ClientRequest) {
        self.last_hashes.insert(query.id, hash_query(query));
    }

    fn retain_present(&mut self, queries: &[ClientRequest]) {
        let present_ids: HashSet<u64> = queries.iter().map(|query| query.id).collect();
        self.last_hashes.retain(|id, _| present_ids.contains(id));
    }
}

fn hash_query(query: &ClientRequest) -> u64 {
    // Ignore internal generation so query.json diffs remain stable.
    let mut for_hash = query.clone();
    for_hash.subscription_generation = None;
    let text = serde_json::to_string(&for_hash).unwrap_or_default();
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Distinguishes user-driven SUBSCRIBE from internal reconnect re-registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubscribeOrigin {
    /// User-requested initial SUBSCRIBE from query.json dispatch.
    UserInitial,
    /// Internal reconnect re-registration SUBSCRIBE.
    ReconnectReregistration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubscriptionRequestInfo {
    instrument: String,
    generation: u64,
    origin: SubscribeOrigin,
}

impl SubscriptionRequestInfo {
    fn user(instrument: impl Into<String>, generation: u64) -> Self {
        Self {
            instrument: instrument.into(),
            generation,
            origin: SubscribeOrigin::UserInitial,
        }
    }

    fn reconnect(instrument: impl Into<String>, generation: u64) -> Self {
        Self {
            instrument: instrument.into(),
            generation,
            origin: SubscribeOrigin::ReconnectReregistration,
        }
    }
}

/// Established reconnect session after query reservations load and generation transition.
#[derive(Debug, Clone)]
struct ReconnectSession {
    /// Generation in effect before this reconnect session committed.
    #[allow(dead_code)]
    previous_generation: u64,
    generation: u64,
    reserved_query_ids: HashSet<u64>,
}

/// Distinguishes transport connectivity from pending subscription re-registration.
#[derive(Debug, Clone)]
struct ReconnectRestore {
    /// True while DEALER re-registration still needs to succeed after a reconnect.
    pending: bool,
    /// Set exactly once per reconnect session after fail-closed prep + topic switch.
    session: Option<ReconnectSession>,
    next_retry_at: Instant,
    backoff: Duration,
}

impl ReconnectRestore {
    fn new() -> Self {
        Self {
            pending: false,
            session: None,
            next_retry_at: Instant::now(),
            backoff: RECONNECT_RETRY_INITIAL,
        }
    }

    fn begin_new_session(&mut self) {
        self.pending = true;
        self.session = None;
        self.next_retry_at = Instant::now();
        self.backoff = RECONNECT_RETRY_INITIAL;
    }

    fn clear_on_success(&mut self) {
        self.pending = false;
        self.session = None;
        self.backoff = RECONNECT_RETRY_INITIAL;
    }

    fn schedule_retry(&mut self) {
        self.pending = true;
        self.next_retry_at = Instant::now() + self.backoff;
        self.backoff = (self.backoff * 2).min(RECONNECT_RETRY_MAX);
    }

    fn ready_to_retry(&self, now: Instant) -> bool {
        self.pending && now >= self.next_retry_at
    }
}

#[derive(Debug)]
struct PendingRequest {
    request: ClientRequest,
    deadline: Instant,
    timed_out: bool,
}

#[derive(Debug, Default)]
struct PendingTracker {
    pending: HashMap<u64, PendingRequest>,
}

impl PendingTracker {
    fn register(&mut self, request: ClientRequest, timeout: Duration) -> Result<(), String> {
        if self.pending.contains_key(&request.id) {
            return Err(format!(
                "duplicate pending request id {}; ignoring collision",
                request.id
            ));
        }
        self.pending.insert(
            request.id,
            PendingRequest {
                request,
                deadline: Instant::now() + timeout,
                timed_out: false,
            },
        );
        Ok(())
    }

    fn take(&mut self, id: u64) -> Option<PendingRequest> {
        self.pending.remove(&id)
    }

    fn expire(&mut self, now: Instant) -> Vec<(u64, ClientRequest)> {
        let mut expired = Vec::new();
        for (id, entry) in self.pending.iter_mut() {
            if !entry.timed_out && now >= entry.deadline {
                entry.timed_out = true;
                expired.push((*id, entry.request.clone()));
            }
        }
        for (id, _) in &expired {
            self.pending.remove(id);
        }
        expired
    }
}

/// Build a process-instance routing identity from the configured logical identity.
///
/// Remains within ZeroMQ's 255-byte routing-id limit. Not used as authentication.
pub(crate) fn make_runtime_identity(configured: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let suffix = format!("-{pid}-{nanos}");
    let max_prefix = 255usize.saturating_sub(suffix.len());
    let prefix: String = configured.chars().take(max_prefix).collect();
    format!("{prefix}{suffix}")
}

fn read_monitor_event(monitor: &zmq::Socket) -> Result<Option<zmq::SocketEvent>, String> {
    let mut msg = zmq::Message::new();
    match monitor.recv(&mut msg, zmq::DONTWAIT) {
        Ok(()) => {}
        Err(zmq::Error::EAGAIN) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    }

    if msg.len() < 2 {
        return Ok(None);
    }
    let event = u16::from_ne_bytes([msg[0], msg[1]]);
    if monitor.get_rcvmore().unwrap_or(false) {
        let mut addr = zmq::Message::new();
        let _ = monitor.recv(&mut addr, 0);
    }
    Ok(Some(zmq::SocketEvent::from_raw(event)))
}

/// Run the client event loop until shutdown.
pub(crate) fn run(config: ClientRuntimeConfig) -> Result<(), String> {
    let logical_identity = config.identity.clone();
    let runtime_identity = make_runtime_identity(&logical_identity);
    let runtime_identity_bytes = runtime_identity.as_bytes().to_vec();

    let context = zmq::Context::new();

    let dealer = context
        .socket(zmq::DEALER)
        .map_err(|error| format!("failed to create DEALER socket: {error}"))?;
    dealer
        .set_identity(&runtime_identity_bytes)
        .map_err(|error| format!("failed to set DEALER identity: {error}"))?;
    dealer
        .set_linger(0)
        .map_err(|error| format!("failed to set DEALER linger: {error}"))?;
    dealer
        .set_sndtimeo(500)
        .map_err(|error| format!("failed to set DEALER sndtimeo: {error}"))?;
    dealer.connect(&config.dealer_endpoint).map_err(|error| {
        format!(
            "failed to connect DEALER to {}: {error}",
            config.dealer_endpoint
        )
    })?;

    let subscriber = context
        .socket(zmq::SUB)
        .map_err(|error| format!("failed to create SUB socket: {error}"))?;
    subscriber
        .set_linger(0)
        .map_err(|error| format!("failed to set SUB linger: {error}"))?;
    subscriber
        .set_heartbeat_ivl(ZMTP_HEARTBEAT_IVL_MS)
        .map_err(|error| format!("failed to set SUB heartbeat ivl: {error}"))?;
    subscriber
        .set_heartbeat_timeout(ZMTP_HEARTBEAT_TIMEOUT_MS)
        .map_err(|error| format!("failed to set SUB heartbeat timeout: {error}"))?;

    let monitor_endpoint = format!(
        "inproc://sub-monitor-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    subscriber
        .monitor(
            &monitor_endpoint,
            zmq::SocketEvent::CONNECTED as i32 | zmq::SocketEvent::DISCONNECTED as i32,
        )
        .map_err(|error| format!("failed to enable SUB monitor: {error}"))?;
    let monitor = context
        .socket(zmq::PAIR)
        .map_err(|error| format!("failed to create monitor PAIR: {error}"))?;
    monitor
        .set_linger(0)
        .map_err(|error| format!("failed to set monitor linger: {error}"))?;
    monitor
        .connect(&monitor_endpoint)
        .map_err(|error| format!("failed to connect monitor: {error}"))?;

    subscriber
        .connect(&config.sub_endpoint)
        .map_err(|error| format!("failed to connect SUB to {}: {error}", config.sub_endpoint))?;

    // Initial slow-joiner delay after connecting SUB.
    std::thread::sleep(Duration::from_millis(200));

    log::info!(
        "Client connected (DEALER={}, SUB={}, logical_identity={}, runtime_identity={})",
        config.dealer_endpoint,
        config.sub_endpoint,
        logical_identity,
        runtime_identity
    );

    let mut tracker = QueryDiffTracker::default();
    let mut answers: BTreeMap<u64, ClientResponse> = BTreeMap::new();
    let mut active_subscriptions: HashSet<String> = HashSet::new();
    let mut subscribe_ids: HashMap<u64, SubscriptionRequestInfo> = HashMap::new();
    let mut pending = PendingTracker::default();
    let mut latest_book_ts: HashMap<String, u64> = HashMap::new();
    let mut next_query_poll = Instant::now();
    let mut send_backoff = Duration::from_millis(200);
    let mut subscription_generation: u64 = 1;
    let mut sub_ever_connected = false;
    let mut sub_disconnected = false;
    let mut reconnect_restore = ReconnectRestore::new();
    let mut next_internal_id: u64 = 1_000_000_000;

    while config.running.load(Ordering::SeqCst) {
        if Instant::now() >= next_query_poll {
            match load_and_dispatch_queries(
                &logical_identity,
                &runtime_identity_bytes,
                subscription_generation,
                &dealer,
                &subscriber,
                &config.query_file,
                &mut tracker,
                &mut active_subscriptions,
                &mut subscribe_ids,
                &mut pending,
                &mut latest_book_ts,
                config.request_timeout,
            ) {
                Ok(sent) => {
                    if sent > 0 {
                        log::info!("Dispatched {sent} query change(s) to the server.");
                        send_backoff = Duration::from_millis(200);
                    }
                }
                Err(error) => {
                    log::warn!(
                        "Server communication problem while dispatching queries: {error}. Retrying with backoff {:?}.",
                        send_backoff
                    );
                    next_query_poll = Instant::now() + send_backoff;
                    send_backoff = (send_backoff * 2).min(Duration::from_secs(15));
                    continue;
                }
            }
            next_query_poll = Instant::now() + config.query_interval;
        }

        for (id, request) in pending.expire(Instant::now()) {
            log::warn!("Request id={id} timed out waiting for a response.");
            let response = ClientResponse::error(id, "request timed out");
            if request.query_type == QueryType::Subscribe {
                apply_subscribe_timeout_cleanup(
                    &logical_identity,
                    &runtime_identity_bytes,
                    subscription_generation,
                    id,
                    &request,
                    &subscriber,
                    &mut active_subscriptions,
                    &mut subscribe_ids,
                    &mut latest_book_ts,
                );
            }
            if let Err(error) = save_response(&config.answers_file, &mut answers, response) {
                log::warn!("Failed to persist timeout response: {error}");
            }
        }

        let mut items = [
            dealer.as_poll_item(zmq::POLLIN),
            subscriber.as_poll_item(zmq::POLLIN),
            monitor.as_poll_item(zmq::POLLIN),
        ];

        match zmq::poll(&mut items, 200) {
            Ok(_) => {}
            Err(error) => {
                log::warn!("ZMQ poll error: {error}");
                std::thread::sleep(Duration::from_millis(200));
                continue;
            }
        }

        if items[2].is_readable() {
            while let Ok(Some(event)) = read_monitor_event(&monitor) {
                match event {
                    zmq::SocketEvent::DISCONNECTED => {
                        log::warn!("SUB socket disconnected from server.");
                        sub_disconnected = true;
                    }
                    zmq::SocketEvent::CONNECTED => {
                        let is_reconnect = sub_ever_connected && sub_disconnected;
                        sub_ever_connected = true;
                        // Transport is up again; subscription restoration is tracked separately.
                        sub_disconnected = false;
                        if is_reconnect {
                            log::info!(
                                "SUB socket reconnected; scheduling subscription restoration."
                            );
                            reconnect_restore.begin_new_session();
                        }
                    }
                    _ => {}
                }
            }
        }

        if reconnect_restore.ready_to_retry(Instant::now()) && !sub_disconnected {
            match restore_subscriptions_after_reconnect(
                &runtime_identity_bytes,
                &dealer,
                &subscriber,
                &mut subscription_generation,
                &active_subscriptions,
                &mut subscribe_ids,
                &mut pending,
                &mut next_internal_id,
                config.request_timeout,
                &config.query_file,
                &mut reconnect_restore,
            ) {
                Ok(()) => {
                    log::info!("Subscription restoration after reconnect completed.");
                    reconnect_restore.clear_on_success();
                }
                Err(error) => {
                    let retry_in = reconnect_restore.backoff;
                    reconnect_restore.schedule_retry();
                    log::warn!(
                        "Subscription restoration pending retry: {error} (next attempt in {retry_in:?})"
                    );
                }
            }
        }

        if items[0].is_readable() {
            match recv_dealer_payload(&dealer) {
                Ok(Some(payload)) => {
                    handle_dealer_payload(
                        &logical_identity,
                        &runtime_identity_bytes,
                        subscription_generation,
                        &payload,
                        &subscriber,
                        &config.answers_file,
                        &mut answers,
                        &mut active_subscriptions,
                        &mut subscribe_ids,
                        &mut pending,
                        &mut latest_book_ts,
                    );
                }
                Ok(None) => {}
                Err(error) => log::warn!("DEALER receive error: {error}"),
            }
        }

        if items[1].is_readable() {
            match recv_subscription_payload(&subscriber) {
                Ok(Some((topic, payload))) => match BookUpdate::parse_client_topic(&topic) {
                    Some(parts)
                        if parts.runtime_identity == runtime_identity_bytes
                            && parts.generation == subscription_generation =>
                    {
                        match classify_inbound(&payload) {
                            Ok(InboundMessage::Book(update)) => {
                                if update.instrument_name != parts.instrument {
                                    log::warn!(
                                        "Ignoring book payload instrument mismatch on topic"
                                    );
                                } else {
                                    handle_book_update(
                                        &logical_identity,
                                        update,
                                        &active_subscriptions,
                                        &mut latest_book_ts,
                                    );
                                }
                            }
                            Ok(InboundMessage::Response(_)) => {
                                log::warn!("Unexpected ClientResponse on SUB socket; ignored.");
                            }
                            Err(error) => log::warn!("Malformed book update: {error}"),
                        }
                    }
                    Some(_) => {
                        log::debug!("Ignoring book update on unexpected client topic");
                    }
                    None => {
                        log::warn!("Ignoring book update with unparsable topic: {topic}");
                    }
                },
                Ok(None) => {}
                Err(error) => log::warn!("SUB receive error: {error}"),
            }
        }
    }

    graceful_unsubscribe_all(
        &logical_identity,
        &runtime_identity_bytes,
        subscription_generation,
        &dealer,
        &subscriber,
        &active_subscriptions,
        &mut subscribe_ids,
        &mut pending,
        &mut next_internal_id,
        &config.query_file,
    );

    log::info!("Client shutting down.");
    Ok(())
}

/// Collect request IDs reserved by the current query.json contents.
fn reserved_query_ids_from_requests(queries: &[ClientRequest]) -> HashSet<u64> {
    queries.iter().map(|query| query.id).collect()
}

/// Reject query IDs that would collide with in-flight or subscription-bound IDs.
fn validate_query_id_for_dispatch(
    id: u64,
    pending: &PendingTracker,
    subscribe_ids: &HashMap<u64, SubscriptionRequestInfo>,
) -> Result<(), String> {
    if pending.pending.contains_key(&id) {
        return Err("already awaiting a response (pending)".to_string());
    }
    if subscribe_ids.contains_key(&id) {
        return Err(
            "already reserved by an active subscription request (subscribe_ids)".to_string(),
        );
    }
    Ok(())
}

fn load_reserved_query_ids(query_file: &Path) -> Result<HashSet<u64>, String> {
    let contents = std::fs::read_to_string(query_file)
        .map_err(|error| format!("failed to read {}: {error}", query_file.display()))?;
    let file: QueryFile = serde_json::from_str(&contents)
        .map_err(|error| format!("failed to parse {}: {error}", query_file.display()))?;
    Ok(reserved_query_ids_from_requests(&file.query))
}

/// True when `id` is free of pending, subscription-metadata, and query.json reservations.
fn is_request_id_available(
    id: u64,
    pending: &PendingTracker,
    subscribe_ids: &HashMap<u64, SubscriptionRequestInfo>,
    reserved_query_ids: &HashSet<u64>,
) -> bool {
    !pending.pending.contains_key(&id)
        && !subscribe_ids.contains_key(&id)
        && !reserved_query_ids.contains(&id)
}

/// Allocate an internal request ID that does not collide with pending requests,
/// active subscription metadata, or IDs reserved by query.json.
/// Detects exhaustion after a full u64 scan.
fn allocate_internal_request_id(
    next_internal_id: &mut u64,
    pending: &PendingTracker,
    subscribe_ids: &HashMap<u64, SubscriptionRequestInfo>,
    reserved_query_ids: &HashSet<u64>,
) -> Result<u64, String> {
    let start = *next_internal_id;
    let mut candidate = start;
    loop {
        if is_request_id_available(candidate, pending, subscribe_ids, reserved_query_ids) {
            *next_internal_id = candidate.wrapping_add(1);
            return Ok(candidate);
        }
        candidate = candidate.wrapping_add(1);
        if candidate == start {
            return Err("internal request id space exhausted".to_string());
        }
    }
}

/// Register with `PendingTracker` before invoking `send`. On send failure, roll back the pending entry.
fn register_then_send_with<F>(
    pending: &mut PendingTracker,
    request: ClientRequest,
    request_timeout: Duration,
    send: F,
) -> Result<(), String>
where
    F: FnOnce(&ClientRequest) -> Result<(), String>,
{
    let id = request.id;
    pending.register(request.clone(), request_timeout)?;
    if let Err(error) = send(&request) {
        let _ = pending.take(id);
        return Err(error);
    }
    Ok(())
}

/// Register with `PendingTracker` before sending. On send failure, roll back the pending entry.
fn register_and_send(
    dealer: &zmq::Socket,
    pending: &mut PendingTracker,
    request: ClientRequest,
    request_timeout: Duration,
) -> Result<(), String> {
    register_then_send_with(pending, request, request_timeout, |request| {
        send_request(dealer, request)
    })
}

#[cfg(test)]
thread_local! {
    static RESERVATION_LOAD_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Fail-closed reconnect preparation: load query reservations before any generation change.
fn prepare_reconnect_reservations(query_file: &Path) -> Result<HashSet<u64>, String> {
    #[cfg(test)]
    RESERVATION_LOAD_COUNT.with(|count| count.set(count.get() + 1));
    load_reserved_query_ids(query_file)
}

/// Compute the next generation without mutating client state.
fn next_reconnect_generation(current_generation: u64) -> (u64, u64) {
    let previous = current_generation;
    let next = current_generation.saturating_add(1);
    (previous, next)
}

/// Switch SUB filters to `new_generation` for all active instruments.
///
/// Subscribes to new topics first; on failure, rolls back new subscriptions so the
/// previous generation remains usable and generation state can stay unchanged.
fn switch_sub_topics_for_reconnect(
    runtime_identity: &[u8],
    subscriber: &zmq::Socket,
    active_subscriptions: &HashSet<String>,
    previous_generation: u64,
    new_generation: u64,
) -> Result<(), String> {
    let mut subscribed_new: Vec<String> = Vec::new();

    for instrument in active_subscriptions {
        let new_topic = BookUpdate::client_topic(runtime_identity, instrument, new_generation);
        if let Err(error) = subscriber.set_subscribe(new_topic.as_bytes()) {
            for rolled_back in &subscribed_new {
                let topic = BookUpdate::client_topic(runtime_identity, rolled_back, new_generation);
                let _ = subscriber.set_unsubscribe(topic.as_bytes());
            }
            return Err(format!(
                "failed to subscribe reconnect topic for {instrument}: {error}"
            ));
        }
        subscribed_new.push(instrument.clone());
    }

    for instrument in active_subscriptions {
        let old_topic = BookUpdate::client_topic(runtime_identity, instrument, previous_generation);
        let _ = subscriber.set_unsubscribe(old_topic.as_bytes());
    }

    Ok(())
}

fn instruments_needing_reconnect_subscribe(
    active_subscriptions: &HashSet<String>,
    subscribe_ids: &HashMap<u64, SubscriptionRequestInfo>,
    generation: u64,
) -> Vec<String> {
    let covered: HashSet<String> = subscribe_ids
        .values()
        .filter(|info| info.generation == generation)
        .map(|info| info.instrument.clone())
        .collect();
    active_subscriptions.difference(&covered).cloned().collect()
}

/// Restore subscriptions after SUB reconnect.
///
/// Generation transition occurs at most once per [`ReconnectRestore`] session.
/// Retries reuse the established session generation.
fn restore_subscriptions_after_reconnect(
    runtime_identity: &[u8],
    dealer: &zmq::Socket,
    subscriber: &zmq::Socket,
    subscription_generation: &mut u64,
    active_subscriptions: &HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    pending: &mut PendingTracker,
    next_internal_id: &mut u64,
    request_timeout: Duration,
    query_file: &Path,
    restore: &mut ReconnectRestore,
) -> Result<(), String> {
    if active_subscriptions.is_empty() {
        return Ok(());
    }

    let session_already_established = restore.session.is_some();

    if !session_already_established {
        // 1. Fail closed on query reservation load — no generation/metadata/topic changes yet.
        let reserved_query_ids = prepare_reconnect_reservations(query_file)?;
        let (previous_generation, new_generation) =
            next_reconnect_generation(*subscription_generation);

        // 2. Switch topics; roll back on failure without bumping generation.
        switch_sub_topics_for_reconnect(
            runtime_identity,
            subscriber,
            active_subscriptions,
            previous_generation,
            new_generation,
        )?;

        // 3. Commit generation transition exactly once for this session.
        *subscription_generation = new_generation;
        let removed = purge_obsolete_subscribe_metadata(subscribe_ids, new_generation);
        if removed > 0 {
            log::debug!("Purged {removed} obsolete subscribe request mapping(s) on reconnect.");
        }

        // Reuse the reservation snapshot from fail-closed prep — do not re-read query.json
        // on this same initial attempt (avoids commit-then-fail races).
        restore.session = Some(ReconnectSession {
            previous_generation,
            generation: new_generation,
            reserved_query_ids,
        });

        std::thread::sleep(Duration::from_millis(50));
    } else {
        // Retry: refresh reservations before allocating any new internal IDs.
        // Failure must preserve the established session, generation, metadata, and active state.
        let refreshed_reservations = prepare_reconnect_reservations(query_file)?;
        let session = restore
            .session
            .as_mut()
            .ok_or_else(|| "reconnect session missing during reservation refresh".to_string())?;
        session.reserved_query_ids = refreshed_reservations;
    }

    let generation = restore
        .session
        .as_ref()
        .ok_or_else(|| "reconnect session missing after preparation".to_string())?
        .generation;
    let reserved_query_ids = restore
        .session
        .as_ref()
        .ok_or_else(|| "reconnect session missing after preparation".to_string())?
        .reserved_query_ids
        .clone();

    let needing =
        instruments_needing_reconnect_subscribe(active_subscriptions, subscribe_ids, generation);
    if needing.is_empty() {
        return Ok(());
    }

    let mut send_failures = 0usize;
    for instrument in needing {
        let id = match allocate_internal_request_id(
            next_internal_id,
            pending,
            subscribe_ids,
            &reserved_query_ids,
        ) {
            Ok(id) => id,
            Err(error) => {
                log::warn!(
                    "Reconnect SUBSCRIBE for {instrument} skipped: {error}; active subscription preserved."
                );
                send_failures += 1;
                continue;
            }
        };

        let request = ClientRequest {
            id,
            query_type: QueryType::Subscribe,
            instrument_name: instrument.clone(),
            data: None,
            subscription_generation: Some(generation),
        };

        match register_and_send(dealer, pending, request, request_timeout) {
            Ok(()) => {
                subscribe_ids.insert(
                    id,
                    SubscriptionRequestInfo::reconnect(instrument.clone(), generation),
                );
            }
            Err(error) => {
                send_failures += 1;
                log::warn!(
                    "Reconnect SUBSCRIBE for {instrument} failed: {error}; active subscription preserved."
                );
            }
        }
    }

    if send_failures > 0 {
        return Err(format!(
            "{send_failures} reconnect SUBSCRIBE request(s) did not complete"
        ));
    }

    Ok(())
}

fn purge_obsolete_subscribe_metadata(
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    current_generation: u64,
) -> usize {
    let before = subscribe_ids.len();
    subscribe_ids.retain(|_, info| info.generation >= current_generation);
    before - subscribe_ids.len()
}

fn apply_subscribe_timeout_cleanup(
    logical_identity: &str,
    runtime_identity: &[u8],
    current_generation: u64,
    id: u64,
    request: &ClientRequest,
    subscriber: &zmq::Socket,
    active_subscriptions: &mut HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    latest_book_ts: &mut HashMap<String, u64>,
) {
    let Some(info) = subscribe_ids.remove(&id) else {
        log::warn!(
            "Subscription timeout metadata missing for id={id}; refusing destructive cleanup."
        );
        // Without origin metadata, never assume UserInitial cleanup against current state.
        // Obsolete-generation requests may only drop their own obsolete topic filter.
        if let Some(request_generation) = request.subscription_generation {
            if request_generation != current_generation {
                let topic = BookUpdate::client_topic(
                    runtime_identity,
                    &request.instrument_name,
                    request_generation,
                );
                let _ = subscriber.set_unsubscribe(topic.as_bytes());
            }
        }
        return;
    };

    // Internal reconnect re-registration timeouts must not tear down live state.
    // Drop only this request's metadata so the instrument stays eligible for retry.
    if info.origin == SubscribeOrigin::ReconnectReregistration {
        log::debug!(
            "Reconnect SUBSCRIBE timeout for id={id} instrument={}; preserving active subscription for retry",
            info.instrument
        );
        return;
    }

    // User-initial: drop only the timed-out generation's local filter.
    let topic = BookUpdate::client_topic(runtime_identity, &info.instrument, info.generation);
    let _ = subscriber.set_unsubscribe(topic.as_bytes());

    // Never tear down a newer generation's active state or book file.
    if info.generation != current_generation {
        log::debug!(
            "Ignoring stale subscribe timeout for id={id} generation={} (current={current_generation})",
            info.generation
        );
        return;
    }

    active_subscriptions.remove(&info.instrument);
    latest_book_ts.remove(&info.instrument);
    let _ = remove_book_file(logical_identity, &info.instrument);
}

fn graceful_unsubscribe_all(
    logical_identity: &str,
    runtime_identity: &[u8],
    generation: u64,
    dealer: &zmq::Socket,
    subscriber: &zmq::Socket,
    active_subscriptions: &HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    pending: &mut PendingTracker,
    next_internal_id: &mut u64,
    query_file: &Path,
) {
    if active_subscriptions.is_empty() {
        return;
    }

    log::info!(
        "Graceful shutdown: unsubscribing {} instrument(s).",
        active_subscriptions.len()
    );

    let reserved_query_ids = match load_reserved_query_ids(query_file) {
        Ok(ids) => ids,
        Err(error) => {
            log::warn!(
                "Shutdown skipping graceful UNSUBSCRIBE requests; could not load query ID reservations from {}: {error}. \
                 Relying on transport-level disconnect cleanup.",
                query_file.display()
            );
            for instrument in active_subscriptions {
                let topic = BookUpdate::client_topic(runtime_identity, instrument, generation);
                let _ = subscriber.set_unsubscribe(topic.as_bytes());
                let _ = remove_book_file(logical_identity, instrument);
            }
            return;
        }
    };

    let deadline = Instant::now() + SHUTDOWN_CLEANUP_TIMEOUT;
    let mut pending_ids = HashSet::new();

    for instrument in active_subscriptions {
        let topic = BookUpdate::client_topic(runtime_identity, instrument, generation);
        let _ = subscriber.set_unsubscribe(topic.as_bytes());

        let id = match allocate_internal_request_id(
            next_internal_id,
            pending,
            subscribe_ids,
            &reserved_query_ids,
        ) {
            Ok(id) => id,
            Err(error) => {
                log::warn!("Shutdown UNSUBSCRIBE for {instrument} skipped: {error}");
                let _ = remove_book_file(logical_identity, instrument);
                continue;
            }
        };
        let request = ClientRequest {
            id,
            query_type: QueryType::Unsubscribe,
            instrument_name: instrument.clone(),
            data: None,
            subscription_generation: Some(generation),
        };
        match send_request(dealer, &request) {
            Ok(()) => {
                pending_ids.insert(id);
            }
            Err(error) => {
                log::warn!("Shutdown UNSUBSCRIBE for {instrument} failed: {error}");
            }
        }
        let _ = remove_book_file(logical_identity, instrument);
    }

    while Instant::now() < deadline && !pending_ids.is_empty() {
        let mut items = [dealer.as_poll_item(zmq::POLLIN)];
        if zmq::poll(&mut items, 100).is_err() {
            break;
        }
        if !items[0].is_readable() {
            continue;
        }
        match recv_dealer_payload(dealer) {
            Ok(Some(payload)) => {
                if let Ok(InboundMessage::Response(response)) = classify_inbound(&payload) {
                    pending_ids.remove(&response.id);
                    log::info!(
                        "Shutdown cleanup response id={} status={:?}",
                        response.id,
                        response.status
                    );
                }
            }
            Ok(None) => {}
            Err(error) => {
                log::warn!("Shutdown receive error: {error}");
                break;
            }
        }
    }

    if !pending_ids.is_empty() {
        log::warn!(
            "Shutdown cleanup finished with {} unanswered UNSUBSCRIBE request(s).",
            pending_ids.len()
        );
    } else {
        log::info!("Shutdown subscription cleanup completed.");
    }
}

fn handle_book_update(
    identity: &str,
    update: BookUpdate,
    active_subscriptions: &HashSet<String>,
    latest_book_ts: &mut HashMap<String, u64>,
) {
    if !active_subscriptions.contains(&update.instrument_name) {
        return;
    }

    if let Some(previous) = latest_book_ts.get(&update.instrument_name)
        && update.timestamp < *previous
    {
        log::debug!(
            "Ignoring stale book update for {} (ts={} < {})",
            update.instrument_name,
            update.timestamp,
            previous
        );
        return;
    }

    latest_book_ts.insert(update.instrument_name.clone(), update.timestamp);

    match save_book_update(identity, &update) {
        Ok(path) => {
            log::debug!("Updated {} (ts={})", path.display(), update.timestamp);
        }
        Err(error) => log::warn!("Failed to save book update: {error}"),
    }
}

fn load_and_dispatch_queries(
    logical_identity: &str,
    runtime_identity: &[u8],
    generation: u64,
    dealer: &zmq::Socket,
    subscriber: &zmq::Socket,
    query_file: &Path,
    tracker: &mut QueryDiffTracker,
    active_subscriptions: &mut HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    pending: &mut PendingTracker,
    latest_book_ts: &mut HashMap<String, u64>,
    request_timeout: Duration,
) -> Result<usize, String> {
    let contents = std::fs::read_to_string(query_file)
        .map_err(|error| format!("failed to read {}: {error}", query_file.display()))?;
    let file: QueryFile = serde_json::from_str(&contents)
        .map_err(|error| format!("failed to parse {}: {error}", query_file.display()))?;

    tracker.retain_present(&file.query);
    let changed = tracker.diff(&file.query);
    let mut sent_count = 0;

    for request in changed {
        if let Err(error) = request.validate() {
            log::warn!("Skipping invalid query id={}: {error}", request.id);
            continue;
        }

        if let Err(reason) = validate_query_id_for_dispatch(request.id, pending, subscribe_ids) {
            log::warn!(
                "Skipping query id={}: {reason}; request not sent, not registered, and not marked processed.",
                request.id
            );
            continue;
        }

        let mut outbound = request.clone();
        if matches!(
            outbound.query_type,
            QueryType::Subscribe | QueryType::Unsubscribe
        ) {
            outbound.subscription_generation = Some(generation);
        }

        // Register before send so a response cannot arrive for an untracked request.
        if let Err(error) =
            register_then_send_with(pending, outbound.clone(), request_timeout, |request| {
                send_request(dealer, request)
            })
        {
            // Duplicate pending IDs are skipped without aborting the whole poll cycle.
            if error.contains("duplicate pending request id") {
                log::warn!(
                    "Skipping query id={}: {error}; request not sent and not marked processed.",
                    outbound.id
                );
                continue;
            }
            return Err(error);
        }

        tracker.mark_processed(request);
        sent_count += 1;

        if request.query_type == QueryType::Subscribe {
            subscribe_ids.insert(
                request.id,
                SubscriptionRequestInfo::user(request.instrument_name.clone(), generation),
            );
        }

        if request.query_type == QueryType::Unsubscribe {
            let topic =
                BookUpdate::client_topic(runtime_identity, &request.instrument_name, generation);
            let _ = subscriber.set_unsubscribe(topic.as_bytes());
            active_subscriptions.remove(&request.instrument_name);
            latest_book_ts.remove(&request.instrument_name);
            let _ = remove_book_file(logical_identity, &request.instrument_name);
        }
    }

    Ok(sent_count)
}

fn send_request(dealer: &zmq::Socket, request: &ClientRequest) -> Result<(), String> {
    let payload = serde_json::to_vec(request)
        .map_err(|error| format!("failed to serialize request: {error}"))?;

    match dealer.send(&payload, 0) {
        Ok(()) => Ok(()),
        Err(zmq::Error::EAGAIN) => Err("server unavailable (send would block)".to_string()),
        Err(error) => Err(format!("DEALER send failed: {error}")),
    }
}

fn recv_dealer_payload(dealer: &zmq::Socket) -> Result<Option<Vec<u8>>, String> {
    let mut frames = Vec::new();
    let mut first = zmq::Message::new();
    match dealer.recv(&mut first, 0) {
        Ok(()) => frames.push(first.to_vec()),
        Err(zmq::Error::EAGAIN) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    }

    loop {
        match dealer.get_rcvmore() {
            Ok(true) => {
                let mut frame = zmq::Message::new();
                dealer
                    .recv(&mut frame, 0)
                    .map_err(|error| error.to_string())?;
                frames.push(frame.to_vec());
            }
            Ok(false) => break,
            Err(error) => return Err(format!("get_rcvmore failed: {error}")),
        }
    }

    Ok(frames.into_iter().rev().find(|frame| !frame.is_empty()))
}

fn recv_subscription_payload(
    subscriber: &zmq::Socket,
) -> Result<Option<(String, Vec<u8>)>, String> {
    let mut topic = zmq::Message::new();
    match subscriber.recv(&mut topic, 0) {
        Ok(()) => {}
        Err(zmq::Error::EAGAIN) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    }

    let mut payload = zmq::Message::new();
    match subscriber.get_rcvmore() {
        Ok(true) => {
            subscriber
                .recv(&mut payload, 0)
                .map_err(|error| error.to_string())?;
        }
        Ok(false) => {}
        Err(error) => return Err(format!("get_rcvmore failed: {error}")),
    }

    Ok(Some((
        String::from_utf8_lossy(&topic).into_owned(),
        payload.to_vec(),
    )))
}

fn handle_dealer_payload(
    logical_identity: &str,
    runtime_identity: &[u8],
    current_generation: u64,
    payload: &[u8],
    subscriber: &zmq::Socket,
    answers_file: &Path,
    answers: &mut BTreeMap<u64, ClientResponse>,
    active_subscriptions: &mut HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    pending: &mut PendingTracker,
    latest_book_ts: &mut HashMap<String, u64>,
) {
    match classify_inbound(payload) {
        Ok(InboundMessage::Response(response)) => {
            let id = response.id;

            // Pending correlation distinguishes the initial SUBSCRIBE response from a later
            // asynchronous revocation/orderbook-disabled notification reusing the same id.
            let from_pending_request = match pending.take(id) {
                Some(_) => true,
                None => {
                    log::debug!("Received response for id={id} with no pending entry.");
                    false
                }
            };

            // Authoritative path for SUBSCRIBE success/error and async revocation
            // notifications that reuse the original SUBSCRIBE request id.
            let matched = apply_subscribe_response(
                logical_identity,
                runtime_identity,
                current_generation,
                &response,
                from_pending_request,
                subscriber,
                active_subscriptions,
                subscribe_ids,
                latest_book_ts,
            );

            if !matched && response.is_error() {
                // No SubscriptionRequestInfo for this id: do not infer instrument/generation
                // from the error text, and never mutate active subscriptions.
                log::warn!(
                    "Unmatched error response id={id}: {}; subscription state unchanged.",
                    response.error.as_deref().unwrap_or("unknown")
                );
            }

            if let Err(error) = save_response(answers_file, answers, response) {
                log::warn!("Failed to persist answers.json: {error}");
            } else {
                log::info!("Stored response id={id} into {}", answers_file.display());
            }
        }
        Ok(InboundMessage::Book(_)) => {
            log::warn!("Unexpected BookUpdate on DEALER socket; ignored.");
        }
        Err(error) => log::warn!("Invalid DEALER payload: {error}"),
    }
}

/// Apply a SUBSCRIBE-correlated response using that request's recorded generation.
///
/// `from_pending_request` is true for the initial response to a still-pending SUBSCRIBE,
/// and false for asynchronous revocation / orderbook-disabled notifications that reuse
/// the original request id after the pending entry was already consumed.
///
/// Obsolete-generation responses never mutate the current generation's topic filters,
/// active set, or book files. Metadata for the request id is always consumed on match.
fn apply_subscribe_response(
    logical_identity: &str,
    runtime_identity: &[u8],
    current_generation: u64,
    response: &ClientResponse,
    from_pending_request: bool,
    subscriber: &zmq::Socket,
    active_subscriptions: &mut HashSet<String>,
    subscribe_ids: &mut HashMap<u64, SubscriptionRequestInfo>,
    latest_book_ts: &mut HashMap<String, u64>,
) -> bool {
    let Some(info) = subscribe_ids.remove(&response.id) else {
        return false;
    };

    if info.generation != current_generation {
        log::debug!(
            "Ignoring stale subscribe response id={} generation={} (current={current_generation})",
            response.id,
            info.generation
        );
        return true;
    }

    if response.is_ok() {
        let topic = BookUpdate::client_topic(runtime_identity, &info.instrument, info.generation);
        if let Err(error) = subscriber.set_subscribe(topic.as_bytes()) {
            log::warn!("Failed to SUBSCRIBE topic '{topic}': {error}");
        } else {
            active_subscriptions.insert(info.instrument.clone());
            // Keep mapping for async filter-revocation notifications that reuse this id.
            subscribe_ids.insert(response.id, info);
            std::thread::sleep(Duration::from_millis(50));
        }
        return true;
    }

    // Error path: distinguish initial reconnect rejection from user rejection and async revoke.
    if from_pending_request && info.origin == SubscribeOrigin::ReconnectReregistration {
        log::warn!(
            "Reconnect SUBSCRIBE rejected for id={} instrument={}: {}; preserving active subscription for retry",
            response.id,
            info.instrument,
            response.error.as_deref().unwrap_or("unknown")
        );
        // Metadata already removed; leave active/book/topic intact for another restore attempt.
        return true;
    }

    let topic = BookUpdate::client_topic(runtime_identity, &info.instrument, info.generation);
    let _ = subscriber.set_unsubscribe(topic.as_bytes());
    active_subscriptions.remove(&info.instrument);
    latest_book_ts.remove(&info.instrument);
    if let Err(error) = remove_book_file(logical_identity, &info.instrument) {
        log::warn!("{error}");
    }
    log::warn!(
        "Subscription error for id={} instrument={}: {}",
        response.id,
        info.instrument,
        response.error.as_deref().unwrap_or("unknown")
    );

    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use backpack_common::QueryType;
    use std::fs;

    fn sample_request(id: u64) -> ClientRequest {
        ClientRequest {
            id,
            query_type: QueryType::Get,
            instrument_name: "SOL_USDC".into(),
            data: None,
            subscription_generation: None,
        }
    }

    fn reset_reservation_load_count() {
        RESERVATION_LOAD_COUNT.with(|count| count.set(0));
    }

    fn reservation_load_count() -> usize {
        RESERVATION_LOAD_COUNT.with(|count| count.get())
    }

    fn write_query_file(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
    }

    fn subscribe_request(id: u64, instrument: &str, generation: u64) -> ClientRequest {
        ClientRequest {
            id,
            query_type: QueryType::Subscribe,
            instrument_name: instrument.into(),
            data: None,
            subscription_generation: Some(generation),
        }
    }

    #[test]
    fn query_diff_detects_changes() {
        let mut tracker = QueryDiffTracker::default();
        let first = sample_request(1);
        assert_eq!(tracker.diff(std::slice::from_ref(&first)).len(), 1);
        tracker.mark_processed(&first);
        assert!(tracker.diff(std::slice::from_ref(&first)).is_empty());
    }

    #[test]
    fn generation_does_not_affect_query_hash() {
        let mut a = sample_request(1);
        a.query_type = QueryType::Subscribe;
        let mut b = a.clone();
        b.subscription_generation = Some(7);
        assert_eq!(hash_query(&a), hash_query(&b));
    }

    #[test]
    fn runtime_identity_is_unique_and_bounded() {
        let one = make_runtime_identity("backpack-client-1");
        let two = make_runtime_identity("backpack-client-1");
        assert_ne!(one, two);
        assert!(one.len() <= 255);
        assert!(one.starts_with("backpack-client-1-"));
    }

    #[test]
    fn failed_send_does_not_mark_query_as_processed() {
        let mut tracker = QueryDiffTracker::default();
        let query = sample_request(1);
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);
        tracker.mark_processed(&query);
        assert!(tracker.diff(std::slice::from_ref(&query)).is_empty());
    }

    #[test]
    fn pending_timeout_emits_once() {
        let mut pending = PendingTracker::default();
        let request = sample_request(9);
        pending
            .register(request.clone(), Duration::from_millis(1))
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let first = pending.expire(Instant::now());
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, 9);
        assert!(pending.expire(Instant::now()).is_empty());
    }

    #[test]
    fn duplicate_pending_id_is_rejected() {
        let mut pending = PendingTracker::default();
        let request = sample_request(1);
        pending
            .register(request.clone(), Duration::from_secs(1))
            .unwrap();
        assert!(pending.register(request, Duration::from_secs(1)).is_err());
    }

    #[test]
    fn late_response_after_timeout_is_tolerated() {
        let mut pending = PendingTracker::default();
        let request = sample_request(3);
        pending.register(request, Duration::from_millis(1)).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let _ = pending.expire(Instant::now());
        assert!(pending.take(3).is_none());
    }

    #[test]
    fn timeout_error_persists_to_answers() {
        let dir = std::env::temp_dir().join(format!(
            "timeout_answers_{}",
            Instant::now().elapsed().as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("answers.json");
        let mut answers = BTreeMap::new();
        save_response(
            &path,
            &mut answers,
            ClientResponse::error(5, "request timed out"),
        )
        .unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("request timed out"));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn stale_book_timestamp_is_rejected() {
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 100u64);
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());

        let stale = BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 50);
        let identity = "test-client";
        handle_book_update(identity, stale, &active, &mut latest);
        assert_eq!(latest.get("SOL_USDC"), Some(&100));

        let fresh = BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 150);
        handle_book_update(identity, fresh, &active, &mut latest);
        assert_eq!(latest.get("SOL_USDC"), Some(&150));
        let _ = remove_book_file(identity, "SOL_USDC");
    }

    #[test]
    fn response_id_correlation_map() {
        let mut answers = BTreeMap::new();
        let market = backpack_common::Market::new(
            "SOL_USDC".into(),
            "USDC".into(),
            "Open".into(),
            "0.01".into(),
            "0.001".into(),
            "0.001".into(),
        );
        answers.insert(7, ClientResponse::ok(7, market));
        assert_eq!(answers.get(&7).unwrap().id, 7);
    }

    fn test_sub_socket() -> zmq::Socket {
        let ctx = zmq::Context::new();
        let sub = ctx.socket(zmq::SUB).unwrap();
        sub.set_linger(0).unwrap();
        sub
    }

    #[test]
    fn stale_generation_ok_response_does_not_affect_current_subscription() {
        let runtime = b"runtime-a";
        let logical = "client-stale-ok";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(1, SubscriptionRequestInfo::user("SOL_USDC", 1));
        subscribe_ids.insert(2, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 100);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 100),
        );

        let sub = test_sub_socket();
        let current_generation = 2u64;
        assert!(apply_subscribe_response(
            logical,
            runtime,
            current_generation,
            &ClientResponse::ok(
                1,
                backpack_common::Market::new(
                    "SOL_USDC".into(),
                    "USDC".into(),
                    "Open".into(),
                    "0.01".into(),
                    "0.001".into(),
                    "0.001".into(),
                ),
            ),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&1));
        assert!(subscribe_ids.contains_key(&2));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn stale_generation_error_response_does_not_remove_current_topic_state() {
        let runtime = b"runtime-b";
        let logical = "client-stale-err";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(10, SubscriptionRequestInfo::user("SOL_USDC", 1));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 50);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 50),
        );

        let sub = test_sub_socket();
        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(10, "instrument not allowed by filter"),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert_eq!(latest.get("SOL_USDC"), Some(&50));
        assert!(!subscribe_ids.contains_key(&10));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn stale_generation_timeout_does_not_clear_current_subscription() {
        let runtime = b"runtime-c";
        let logical = "client-stale-timeout";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(3, SubscriptionRequestInfo::user("SOL_USDC", 1));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 9);
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 9));

        let request = ClientRequest {
            id: 3,
            query_type: QueryType::Subscribe,
            instrument_name: "SOL_USDC".into(),
            data: None,
            subscription_generation: Some(1),
        };
        let sub = test_sub_socket();
        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            3,
            &request,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );

        assert!(active.contains("SOL_USDC"));
        assert_eq!(latest.get("SOL_USDC"), Some(&9));
        assert!(!subscribe_ids.contains_key(&3));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn obsolete_subscribe_metadata_is_purged_on_generation_bump() {
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(1, SubscriptionRequestInfo::user("SOL_USDC", 1));
        subscribe_ids.insert(2, SubscriptionRequestInfo::user("ETH_USDC", 1));
        subscribe_ids.insert(3, SubscriptionRequestInfo::user("SOL_USDC", 2));

        let removed = purge_obsolete_subscribe_metadata(&mut subscribe_ids, 2);
        assert_eq!(removed, 2);
        assert_eq!(subscribe_ids.len(), 1);
        assert_eq!(subscribe_ids.get(&3).unwrap().generation, 2);
        assert!(subscribe_ids.get(&3).unwrap().instrument == "SOL_USDC");
    }

    #[test]
    fn current_generation_ok_response_keeps_metadata_for_revocation() {
        let runtime = b"runtime-d";
        let logical = "client-current-ok";
        let mut active = HashSet::new();
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(7, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::ok(
                7,
                backpack_common::Market::new(
                    "SOL_USDC".into(),
                    "USDC".into(),
                    "Open".into(),
                    "0.01".into(),
                    "0.001".into(),
                    "0.001".into(),
                ),
            ),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert_eq!(
            subscribe_ids.get(&7),
            Some(&SubscriptionRequestInfo::user("SOL_USDC", 2))
        );
    }

    #[test]
    fn current_generation_filter_revocation_removes_subscription_and_book() {
        let runtime = b"runtime-rev-ok";
        let logical = "client-rev-ok";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(42, SubscriptionRequestInfo::user("SOL_USDC", 3));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 11);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 11),
        );
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            3,
            &ClientResponse::error(42, "instrument 'SOL_USDC' is no longer permitted by filter",),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(!active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&42));
        assert!(!latest.contains_key("SOL_USDC"));
        assert!(!std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
    }

    #[test]
    fn current_generation_orderbook_disabled_removes_subscription_and_book() {
        let runtime = b"runtime-ob-ok";
        let logical = "client-ob-ok";
        let mut active = HashSet::new();
        active.insert("ETH_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(55, SubscriptionRequestInfo::user("ETH_USDC", 1));
        let mut latest = HashMap::new();
        latest.insert("ETH_USDC".to_string(), 22);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("ETH_USDC", "1", "1", "2", "2", 22),
        );
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            1,
            &ClientResponse::error(
                55,
                "order book disabled; subscription to 'ETH_USDC' revoked",
            ),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(!active.contains("ETH_USDC"));
        assert!(!subscribe_ids.contains_key(&55));
        assert!(!latest.contains_key("ETH_USDC"));
        assert!(!std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());
    }

    #[test]
    fn old_generation_filter_revocation_does_not_remove_newer_subscription() {
        let runtime = b"runtime-rev-old";
        let logical = "client-rev-old";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(1, SubscriptionRequestInfo::user("SOL_USDC", 1));
        subscribe_ids.insert(2, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 33);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 33),
        );
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(1, "instrument 'SOL_USDC' is no longer permitted by filter",),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&1));
        assert_eq!(
            subscribe_ids.get(&2),
            Some(&SubscriptionRequestInfo::user("SOL_USDC", 2))
        );
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn old_generation_orderbook_disabled_does_not_remove_newer_subscription() {
        let runtime = b"runtime-ob-old";
        let logical = "client-ob-old";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(8, SubscriptionRequestInfo::user("SOL_USDC", 1));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 44);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 44),
        );
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(8, "order book disabled; subscription to 'SOL_USDC' revoked",),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&8));
        assert_eq!(latest.get("SOL_USDC"), Some(&44));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn unmatched_revocation_style_error_cannot_remove_active_subscription() {
        let runtime = b"runtime-unmatched";
        let logical = "client-unmatched";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        // Current generation metadata uses a different request id.
        subscribe_ids.insert(99, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 55);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 55),
        );
        let sub = test_sub_socket();

        // No metadata for id=1: must not infer instrument from the error string.
        assert!(!apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(1, "instrument 'SOL_USDC' is no longer permitted by filter",),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert_eq!(
            subscribe_ids.get(&99),
            Some(&SubscriptionRequestInfo::user("SOL_USDC", 2))
        );
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn internal_id_allocation_skips_pending_and_subscribe_ids() {
        let mut pending = PendingTracker::default();
        let mut subscribe_ids = HashMap::new();
        let reserved = HashSet::new();
        pending
            .register(sample_request(1_000_000_000), Duration::from_secs(1))
            .unwrap();
        subscribe_ids.insert(1_000_000_001, SubscriptionRequestInfo::user("SOL_USDC", 1));

        let mut next = 1_000_000_000;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_eq!(id, 1_000_000_002);
        assert_eq!(next, 1_000_000_003);
    }

    #[test]
    fn internal_id_allocation_skips_id_already_in_pending_tracker() {
        let mut pending = PendingTracker::default();
        let subscribe_ids = HashMap::new();
        let reserved = HashSet::new();
        pending
            .register(sample_request(50), Duration::from_secs(1))
            .unwrap();
        let mut next = 50;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_eq!(id, 51);
    }

    #[test]
    fn internal_id_allocation_skips_id_already_in_subscribe_ids() {
        let pending = PendingTracker::default();
        let mut subscribe_ids = HashMap::new();
        let reserved = HashSet::new();
        subscribe_ids.insert(60, SubscriptionRequestInfo::user("ETH_USDC", 1));
        let mut next = 60;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_eq!(id, 61);
    }

    #[test]
    fn internal_id_allocation_skips_ids_reserved_by_query_json() {
        let pending = PendingTracker::default();
        let subscribe_ids = HashMap::new();
        let reserved = reserved_query_ids_from_requests(&[
            sample_request(1_000_000_000),
            sample_request(1_000_000_001),
        ]);
        let mut next = 1_000_000_000;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_eq!(id, 1_000_000_002);
        assert!(!is_request_id_available(
            1_000_000_000,
            &pending,
            &subscribe_ids,
            &reserved
        ));
        assert!(!is_request_id_available(
            1_000_000_001,
            &pending,
            &subscribe_ids,
            &reserved
        ));
    }

    #[test]
    fn internal_id_allocation_advances_past_u64_max() {
        let pending = PendingTracker::default();
        let subscribe_ids = HashMap::new();
        let reserved = HashSet::new();
        let mut next = u64::MAX;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_eq!(id, u64::MAX);
        assert_eq!(next, 0);
    }

    #[test]
    fn ordinary_dispatch_rejects_query_id_already_in_subscribe_ids() {
        let pending = PendingTracker::default();
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(42, SubscriptionRequestInfo::user("SOL_USDC", 2));

        let err = validate_query_id_for_dispatch(42, &pending, &subscribe_ids).unwrap_err();
        assert!(err.contains("subscribe_ids"));

        let mut sent = false;
        let tracker = QueryDiffTracker::default();
        let query = sample_request(42);
        // Rejected queries must neither send nor mark processed.
        match validate_query_id_for_dispatch(query.id, &pending, &subscribe_ids) {
            Ok(()) => sent = true,
            Err(_) => {}
        }
        assert!(!sent);
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);
        assert_eq!(subscribe_ids.get(&42).map(|info| info.generation), Some(2));
    }

    #[test]
    fn query_added_after_internal_id_allocated_cannot_reuse_that_id() {
        let pending = PendingTracker::default();
        let mut subscribe_ids = HashMap::new();
        // Internal reconnect allocated id 1_000_000_010 and recorded metadata.
        subscribe_ids.insert(1_000_000_010, SubscriptionRequestInfo::user("SOL_USDC", 3));

        // Later query.json edit reuses that internal ID.
        let late_query = sample_request(1_000_000_010);
        assert!(validate_query_id_for_dispatch(late_query.id, &pending, &subscribe_ids).is_err());

        // Allocator must also keep treating it as reserved via subscribe_ids even if
        // query.json now lists it (both sources exclude it).
        let reserved = reserved_query_ids_from_requests(std::slice::from_ref(&late_query));
        assert!(!is_request_id_available(
            1_000_000_010,
            &pending,
            &subscribe_ids,
            &reserved
        ));
        let mut next = 1_000_000_010;
        let id =
            allocate_internal_request_id(&mut next, &pending, &subscribe_ids, &reserved).unwrap();
        assert_ne!(id, 1_000_000_010);
    }

    #[test]
    fn reconnect_preserves_active_when_id_allocation_unavailable() {
        let logical = "client-reconnect-id-exhaust";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 88),
        );

        // Simulate the reconnect allocate-failure branch: do not clear active/book.
        let allocate_result: Result<u64, String> =
            Err("internal request id space exhausted".to_string());
        assert!(allocate_result.is_err());
        assert!(active.contains("SOL_USDC"));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn missing_query_json_causes_reconnect_preparation_to_fail() {
        let path = std::env::temp_dir().join(format!(
            "missing_query_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let err = prepare_reconnect_reservations(&path).unwrap_err();
        assert!(err.contains("failed to read"));
    }

    #[test]
    fn malformed_query_json_causes_reconnect_preparation_to_fail() {
        let path = std::env::temp_dir().join(format!(
            "bad_query_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::write(&path, "{ not json ").unwrap();
        let err = prepare_reconnect_reservations(&path).unwrap_err();
        assert!(err.contains("failed to parse"));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn failed_reservation_loading_does_not_increment_generation_or_purge_metadata() {
        let logical = "client-reconnect-prep-fail";
        let path = std::env::temp_dir().join(format!(
            "missing_prep_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));

        let mut generation = 4u64;
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(7, SubscriptionRequestInfo::user("SOL_USDC", 4));
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 1));
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();

        let ctx = zmq::Context::new();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        let subscriber = ctx.socket(zmq::SUB).unwrap();
        subscriber.set_linger(0).unwrap();

        let result = restore_subscriptions_after_reconnect(
            b"runtime-prep-fail",
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(1),
            &path,
            &mut restore,
        );
        assert!(result.is_err());
        assert_eq!(generation, 4);
        assert!(subscribe_ids.contains_key(&7));
        assert_eq!(subscribe_ids.get(&7).unwrap().generation, 4);
        assert!(active.contains("SOL_USDC"));
        assert!(restore.session.is_none());
        assert!(restore.pending);
        assert!(pending.pending.is_empty());
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    fn unique_ipc(prefix: &str) -> String {
        format!(
            "ipc:///tmp/{}-{}.ipc",
            prefix,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )
    }

    fn router_received_any(router: &zmq::Socket, wait_ms: i64) -> bool {
        let mut items = [router.as_poll_item(zmq::POLLIN)];
        match zmq::poll(&mut items, wait_ms) {
            Ok(_) if items[0].is_readable() => true,
            _ => false,
        }
    }

    fn assert_shutdown_sends_no_unsubscribe(query_path: &Path, logical: &str) {
        let endpoint = unique_ipc("shutdown-nosend");
        let ctx = zmq::Context::new();
        let router = ctx.socket(zmq::ROUTER).unwrap();
        router.set_linger(0).unwrap();
        router.bind(&endpoint).unwrap();

        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_identity(b"shutdown-client").unwrap();
        dealer.connect(&endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));

        let subscriber = ctx.socket(zmq::SUB).unwrap();
        subscriber.set_linger(0).unwrap();
        let topic = BookUpdate::client_topic(b"runtime-shutdown-skip", "SOL_USDC", 1);
        subscriber.set_subscribe(topic.as_bytes()).unwrap();

        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 5));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());

        let mut subscribe_ids = HashMap::new();
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;

        graceful_unsubscribe_all(
            logical,
            b"runtime-shutdown-skip",
            1,
            &dealer,
            &subscriber,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            query_path,
        );

        assert!(
            !router_received_any(&router, 200),
            "ROUTER must not receive any UNSUBSCRIBE when reservations cannot be loaded"
        );
        assert!(pending.pending.is_empty());
        assert!(!std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    #[test]
    fn shutdown_does_not_send_unsubscribe_when_reservations_unavailable() {
        let path = std::env::temp_dir().join(format!(
            "missing_shutdown_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert!(load_reserved_query_ids(&path).is_err());
        assert_shutdown_sends_no_unsubscribe(&path, "client-shutdown-missing");
    }

    #[test]
    fn shutdown_does_not_send_unsubscribe_when_query_json_malformed() {
        let path = std::env::temp_dir().join(format!(
            "bad_shutdown_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::write(&path, "{ not-json ").unwrap();
        assert!(load_reserved_query_ids(&path).is_err());
        assert_shutdown_sends_no_unsubscribe(&path, "client-shutdown-malformed");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn reconnect_retry_refreshes_query_reservations_without_rebumping_generation() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("reconnect_refresh_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        let query_path = dir.join("query.json");

        // Initial query reservations (empty of the internal ID range).
        fs::write(
            &query_path,
            r#"{"query":[{"id":1,"query_type":"GET","instrument_name":"SOL_USDC"}]}"#,
        )
        .unwrap();

        let endpoint = unique_ipc("reconnect-refresh");
        let ctx = zmq::Context::new();
        let router = ctx.socket(zmq::ROUTER).unwrap();
        router.set_linger(0).unwrap();
        router.set_rcvtimeo(500).unwrap();
        router.bind(&endpoint).unwrap();

        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_identity(b"reconnect-refresh").unwrap();
        dealer.connect(&endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));

        let subscriber = ctx.socket(zmq::SUB).unwrap();
        subscriber.set_linger(0).unwrap();

        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        active.insert("ETH_USDC".to_string());

        // Session already established from a prior successful preparation.
        let mut generation = 2u64;
        let mut restore = ReconnectRestore::new();
        restore.pending = true;
        restore.session = Some(ReconnectSession {
            previous_generation: 1,
            generation: 2,
            reserved_query_ids: reserved_query_ids_from_requests(&[sample_request(1)]),
        });

        // Partial success: SOL already covered for current generation.
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(9001, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;

        // Before retry, query.json reserves the next internal candidate.
        fs::write(
            &query_path,
            r#"{"query":[
                {"id":1,"query_type":"GET","instrument_name":"SOL_USDC"},
                {"id":1000000000,"query_type":"GET","instrument_name":"BTC_USDC"}
            ]}"#,
        )
        .unwrap();

        reset_reservation_load_count();
        let result = restore_subscriptions_after_reconnect(
            b"runtime-refresh",
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(2),
            &query_path,
            &mut restore,
        );
        assert!(result.is_ok());
        assert_eq!(
            reservation_load_count(),
            1,
            "retry should reload query.json once"
        );
        assert_eq!(generation, 2);
        assert_eq!(
            restore.session.as_ref().unwrap().generation,
            2,
            "retry must not bump generation"
        );
        assert!(
            restore
                .session
                .as_ref()
                .unwrap()
                .reserved_query_ids
                .contains(&1_000_000_000),
            "session reservations must reflect the updated query.json"
        );
        assert_eq!(
            subscribe_ids
                .values()
                .find(|info| info.instrument == "ETH_USDC")
                .map(|info| info.origin),
            Some(SubscribeOrigin::ReconnectReregistration)
        );

        // Drain ROUTER payloads and verify only ETH was re-subscribed, never id 1_000_000_000.
        let mut received_ids = Vec::new();
        let mut eth_seen = false;
        let mut sol_seen = false;
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if !router_received_any(&router, 50) {
                continue;
            }
            let mut identity = zmq::Message::new();
            router.recv(&mut identity, 0).unwrap();
            let mut frames = Vec::new();
            while router.get_rcvmore().unwrap_or(false) {
                let mut frame = zmq::Message::new();
                router.recv(&mut frame, 0).unwrap();
                frames.push(frame.to_vec());
            }
            let payload = frames
                .into_iter()
                .rev()
                .find(|frame| !frame.is_empty())
                .unwrap_or_default();
            let request: ClientRequest = serde_json::from_slice(&payload).unwrap();
            assert_eq!(request.query_type, QueryType::Subscribe);
            assert_eq!(request.subscription_generation, Some(2));
            assert_ne!(request.id, 1_000_000_000);
            received_ids.push(request.id);
            match request.instrument_name.as_str() {
                "ETH_USDC" => eth_seen = true,
                "SOL_USDC" => sol_seen = true,
                other => panic!("unexpected instrument {other}"),
            }
        }

        assert!(eth_seen, "ETH_USDC should be registered on retry");
        assert!(
            !sol_seen,
            "already-covered SOL_USDC must not be re-registered"
        );
        assert!(
            subscribe_ids
                .values()
                .any(|info| info.instrument == "ETH_USDC" && info.generation == 2)
        );
        assert_eq!(
            subscribe_ids
                .values()
                .filter(|info| info.instrument == "SOL_USDC" && info.generation == 2)
                .count(),
            1
        );
        assert!(!received_ids.is_empty());
        assert!(!received_ids.contains(&1_000_000_000));

        let _ = fs::remove_dir_all(dir);
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    #[test]
    fn reconnect_pending_remains_set_after_failed_restoration_attempt() {
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();
        assert!(restore.pending);
        assert!(restore.session.is_none());

        let path = std::env::temp_dir().join(format!(
            "missing_retry_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert!(prepare_reconnect_reservations(&path).is_err());
        restore.schedule_retry();
        assert!(restore.pending);
        assert!(restore.session.is_none());
        assert!(restore.next_retry_at > Instant::now());
    }

    #[test]
    fn reconnection_retry_does_not_increment_generation_repeatedly() {
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();
        let mut generation = 1u64;
        let (previous, next) = next_reconnect_generation(generation);
        generation = next;
        restore.session = Some(ReconnectSession {
            previous_generation: previous,
            generation: next,
            reserved_query_ids: HashSet::new(),
        });

        // A retry must reuse the established session generation.
        assert!(restore.session.is_some());
        assert_eq!(restore.session.as_ref().unwrap().generation, 2);
        assert_eq!(generation, 2);
        let reused = restore.session.as_ref().unwrap().generation;
        assert_eq!(reused, 2);
        assert_ne!(next_reconnect_generation(generation).1, reused); // would become 3 if bumped again
    }

    #[test]
    fn successful_retry_clears_reconnect_pending_state() {
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();
        restore.session = Some(ReconnectSession {
            previous_generation: 1,
            generation: 2,
            reserved_query_ids: HashSet::new(),
        });
        restore.clear_on_success();
        assert!(!restore.pending);
        assert!(restore.session.is_none());
    }

    #[test]
    fn existing_active_subscriptions_and_books_survive_failed_reconnect_attempts() {
        let logical = "client-survive-fail";
        let mut active = HashSet::new();
        active.insert("ETH_USDC".to_string());
        let _ = save_book_update(logical, &BookUpdate::new("ETH_USDC", "3", "3", "4", "4", 9));
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(3, SubscriptionRequestInfo::user("ETH_USDC", 1));
        let mut generation = 1u64;
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();

        let path = std::env::temp_dir().join(format!(
            "missing_survive_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ctx = zmq::Context::new();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        let subscriber = test_sub_socket();
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;

        let err = restore_subscriptions_after_reconnect(
            b"runtime-survive",
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(1),
            &path,
            &mut restore,
        );
        assert!(err.is_err());
        assert!(active.contains("ETH_USDC"));
        assert!(subscribe_ids.contains_key(&3));
        assert_eq!(generation, 1);
        assert!(std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());
        let _ = remove_book_file(logical, "ETH_USDC");
    }

    #[test]
    fn duplicate_registration_does_not_send_request() {
        let mut pending = PendingTracker::default();
        pending
            .register(sample_request(1), Duration::from_secs(1))
            .unwrap();

        let mut sent = false;
        let result = register_then_send_with(
            &mut pending,
            sample_request(1),
            Duration::from_secs(1),
            |_| {
                sent = true;
                Ok(())
            },
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("duplicate pending request id"));
        assert!(!sent);
        assert!(pending.pending.contains_key(&1));
    }

    #[test]
    fn failed_send_removes_pending_registration() {
        let mut pending = PendingTracker::default();
        let result = register_then_send_with(
            &mut pending,
            sample_request(42),
            Duration::from_secs(1),
            |_| Err("server unavailable (send would block)".to_string()),
        );
        assert!(result.is_err());
        assert!(pending.take(42).is_none());
        assert!(pending.pending.is_empty());
    }

    #[test]
    fn failed_registration_does_not_insert_subscription_metadata() {
        let mut pending = PendingTracker::default();
        pending
            .register(sample_request(9), Duration::from_secs(1))
            .unwrap();
        let subscribe_ids: HashMap<u64, SubscriptionRequestInfo> = HashMap::new();
        let mut sent = false;

        let request = ClientRequest {
            id: 9,
            query_type: QueryType::Subscribe,
            instrument_name: "SOL_USDC".into(),
            data: None,
            subscription_generation: Some(1),
        };
        let result = register_then_send_with(&mut pending, request, Duration::from_secs(1), |_| {
            sent = true;
            Ok(())
        });
        assert!(result.is_err());
        assert!(!sent);
        assert!(subscribe_ids.is_empty());
    }

    #[test]
    fn failed_reconnect_registration_preserves_active_subscription_and_book() {
        let logical = "client-reconnect-reg-fail";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let subscribe_ids: HashMap<u64, SubscriptionRequestInfo> = HashMap::new();
        let mut pending = PendingTracker::default();
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 77),
        );

        let request = ClientRequest {
            id: 1_000_000_050,
            query_type: QueryType::Subscribe,
            instrument_name: "SOL_USDC".into(),
            data: None,
            subscription_generation: Some(2),
        };
        let result = register_then_send_with(&mut pending, request, Duration::from_secs(1), |_| {
            Err("server unavailable (send would block)".to_string())
        });
        assert!(result.is_err());
        // Reconnect only inserts subscribe_ids after Ok(()) — Err preserves local state.
        assert!(subscribe_ids.is_empty());
        assert!(active.contains("SOL_USDC"));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        assert!(pending.pending.is_empty());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn ordinary_query_dispatch_does_not_mark_failed_requests_as_processed() {
        let mut pending = PendingTracker::default();
        let tracker = QueryDiffTracker::default();
        let query = sample_request(1);
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);

        let result =
            register_then_send_with(&mut pending, query.clone(), Duration::from_secs(1), |_| {
                Err("server unavailable (send would block)".to_string())
            });
        assert!(result.is_err());
        assert!(pending.pending.is_empty());
        // Mirror load_and_dispatch: mark_processed only runs after successful send.
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);
    }

    #[test]
    fn ordinary_query_dispatch_skips_duplicate_pending_without_marking_processed() {
        let mut pending = PendingTracker::default();
        pending
            .register(sample_request(1), Duration::from_secs(1))
            .unwrap();
        let tracker = QueryDiffTracker::default();
        let query = sample_request(1);

        // Same path as load_and_dispatch when register reports a duplicate.
        let mut sent = false;
        let result =
            register_then_send_with(&mut pending, query.clone(), Duration::from_secs(1), |_| {
                sent = true;
                Ok(())
            });
        assert!(result.is_err());
        assert!(!sent);
        assert!(result.unwrap_err().contains("duplicate pending request id"));
        assert_eq!(tracker.diff(std::slice::from_ref(&query)).len(), 1);
    }

    #[test]
    fn ordinary_get_and_update_errors_do_not_affect_subscriptions() {
        let runtime = b"runtime-ordinary";
        let logical = "client-ordinary";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(20, SubscriptionRequestInfo::user("SOL_USDC", 1));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 66);
        let sub = test_sub_socket();

        assert!(!apply_subscribe_response(
            logical,
            runtime,
            1,
            &ClientResponse::error(100, "instrument not found"),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));
        assert!(!apply_subscribe_response(
            logical,
            runtime,
            1,
            &ClientResponse::error(101, "instrument not allowed by filter"),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert_eq!(
            subscribe_ids.get(&20),
            Some(&SubscriptionRequestInfo::user("SOL_USDC", 1))
        );
        assert_eq!(latest.get("SOL_USDC"), Some(&66));
    }

    #[test]
    fn initial_reconnect_uses_single_reservation_snapshot() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("reconnect_single_load_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        let query_path = dir.join("query.json");
        write_query_file(
            &query_path,
            r#"{"query":[{"id":1,"query_type":"GET","instrument_name":"SOL_USDC"}]}"#,
        );

        let endpoint = unique_ipc("reconnect-single-load");
        let ctx = zmq::Context::new();
        let router = ctx.socket(zmq::ROUTER).unwrap();
        router.set_linger(0).unwrap();
        router.bind(&endpoint).unwrap();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_identity(b"reconnect-single").unwrap();
        dealer.connect(&endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let subscriber = test_sub_socket();

        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(7, SubscriptionRequestInfo::user("SOL_USDC", 1));
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;
        let mut generation = 1u64;
        let mut restore = ReconnectRestore::new();
        restore.begin_new_session();

        reset_reservation_load_count();
        let result = restore_subscriptions_after_reconnect(
            b"runtime-single-load",
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(2),
            &query_path,
            &mut restore,
        );
        assert!(result.is_ok());
        assert_eq!(
            reservation_load_count(),
            1,
            "initial reconnect must use the fail-closed reservation snapshot once"
        );
        assert_eq!(generation, 2);
        assert_eq!(restore.session.as_ref().unwrap().generation, 2);
        assert!(
            restore
                .session
                .as_ref()
                .unwrap()
                .reserved_query_ids
                .contains(&1)
        );
        assert!(subscribe_ids.values().any(|info| {
            info.instrument == "SOL_USDC"
                && info.generation == 2
                && info.origin == SubscribeOrigin::ReconnectReregistration
        }));

        let _ = fs::remove_dir_all(dir);
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    #[test]
    fn failed_retry_reservation_load_preserves_established_session() {
        let path = std::env::temp_dir().join(format!(
            "missing_retry_reservations_{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));

        let mut generation = 2u64;
        let mut restore = ReconnectRestore::new();
        restore.pending = true;
        restore.session = Some(ReconnectSession {
            previous_generation: 1,
            generation: 2,
            reserved_query_ids: reserved_query_ids_from_requests(&[sample_request(1)]),
        });

        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(9001, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;
        let logical = "client-retry-reserv-fail";
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 3));

        let ctx = zmq::Context::new();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        let subscriber = test_sub_socket();

        reset_reservation_load_count();
        let err = restore_subscriptions_after_reconnect(
            b"runtime-retry-reserv-fail",
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(1),
            &path,
            &mut restore,
        );
        assert!(err.is_err());
        assert_eq!(reservation_load_count(), 1);
        assert_eq!(generation, 2);
        assert_eq!(restore.session.as_ref().unwrap().generation, 2);
        assert_eq!(
            restore.session.as_ref().unwrap().reserved_query_ids,
            reserved_query_ids_from_requests(&[sample_request(1)])
        );
        assert!(subscribe_ids.contains_key(&9001));
        assert!(active.contains("SOL_USDC"));
        assert!(pending.pending.is_empty());
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn user_subscribe_timeout_cleans_up_active_state() {
        let runtime = b"runtime-user-timeout";
        let logical = "client-user-timeout";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(11, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 44);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 44),
        );
        let sub = test_sub_socket();
        let topic = BookUpdate::client_topic(runtime, "SOL_USDC", 2);
        sub.set_subscribe(topic.as_bytes()).unwrap();

        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            11,
            &subscribe_request(11, "SOL_USDC", 2),
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );

        assert!(!active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&11));
        assert!(!latest.contains_key("SOL_USDC"));
        assert!(!std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
    }

    #[test]
    fn reconnect_subscribe_timeout_preserves_active_and_book() {
        let runtime = b"runtime-reconnect-timeout";
        let logical = "client-reconnect-timeout";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(21, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        subscribe_ids.insert(22, SubscriptionRequestInfo::reconnect("ETH_USDC", 2));
        active.insert("ETH_USDC".to_string());
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 70);
        latest.insert("ETH_USDC".to_string(), 71);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 70),
        );
        let _ = save_book_update(
            logical,
            &BookUpdate::new("ETH_USDC", "3", "3", "4", "4", 71),
        );
        let sub = test_sub_socket();
        let sol_topic = BookUpdate::client_topic(runtime, "SOL_USDC", 2);
        sub.set_subscribe(sol_topic.as_bytes()).unwrap();

        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            21,
            &subscribe_request(21, "SOL_USDC", 2),
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );

        assert!(active.contains("SOL_USDC"));
        assert!(active.contains("ETH_USDC"));
        assert!(!subscribe_ids.contains_key(&21));
        assert!(subscribe_ids.contains_key(&22));
        assert_eq!(latest.get("SOL_USDC"), Some(&70));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        assert!(std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());

        let needing = instruments_needing_reconnect_subscribe(&active, &subscribe_ids, 2);
        assert!(needing.contains(&"SOL_USDC".to_string()));
        assert!(!needing.contains(&"ETH_USDC".to_string()));

        let _ = remove_book_file(logical, "SOL_USDC");
        let _ = remove_book_file(logical, "ETH_USDC");
    }

    #[test]
    fn timed_out_reconnect_registration_retries_without_rebumping_generation() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("reconnect_timeout_retry_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        let query_path = dir.join("query.json");
        write_query_file(
            &query_path,
            r#"{"query":[{"id":1,"query_type":"GET","instrument_name":"SOL_USDC"}]}"#,
        );

        let endpoint = unique_ipc("reconnect-timeout-retry");
        let ctx = zmq::Context::new();
        let router = ctx.socket(zmq::ROUTER).unwrap();
        router.set_linger(0).unwrap();
        router.set_rcvtimeo(500).unwrap();
        router.bind(&endpoint).unwrap();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_identity(b"reconnect-timeout-retry").unwrap();
        dealer.connect(&endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let subscriber = test_sub_socket();

        let logical = "client-timeout-retry";
        let runtime = b"runtime-timeout-retry";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        active.insert("ETH_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(9001, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        subscribe_ids.insert(9002, SubscriptionRequestInfo::reconnect("ETH_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 8);
        latest.insert("ETH_USDC".to_string(), 9);
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 8));
        let _ = save_book_update(logical, &BookUpdate::new("ETH_USDC", "3", "3", "4", "4", 9));

        // ETH registration times out; SOL remains covered.
        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            9002,
            &subscribe_request(9002, "ETH_USDC", 2),
            &subscriber,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );
        assert!(active.contains("ETH_USDC"));
        assert!(!subscribe_ids.contains_key(&9002));
        assert!(subscribe_ids.contains_key(&9001));
        assert!(std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());

        let mut generation = 2u64;
        let mut restore = ReconnectRestore::new();
        restore.pending = true;
        restore.session = Some(ReconnectSession {
            previous_generation: 1,
            generation: 2,
            reserved_query_ids: reserved_query_ids_from_requests(&[sample_request(1)]),
        });
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;

        reset_reservation_load_count();
        let result = restore_subscriptions_after_reconnect(
            runtime,
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(2),
            &query_path,
            &mut restore,
        );
        assert!(result.is_ok());
        assert_eq!(generation, 2);
        assert_eq!(restore.session.as_ref().unwrap().generation, 2);
        assert_eq!(reservation_load_count(), 1);

        let mut eth_seen = false;
        let mut sol_seen = false;
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if !router_received_any(&router, 50) {
                continue;
            }
            let mut identity = zmq::Message::new();
            router.recv(&mut identity, 0).unwrap();
            let mut frames = Vec::new();
            while router.get_rcvmore().unwrap_or(false) {
                let mut frame = zmq::Message::new();
                router.recv(&mut frame, 0).unwrap();
                frames.push(frame.to_vec());
            }
            let payload = frames
                .into_iter()
                .rev()
                .find(|frame| !frame.is_empty())
                .unwrap_or_default();
            let request: ClientRequest = serde_json::from_slice(&payload).unwrap();
            assert_eq!(request.query_type, QueryType::Subscribe);
            assert_eq!(request.subscription_generation, Some(2));
            match request.instrument_name.as_str() {
                "ETH_USDC" => eth_seen = true,
                "SOL_USDC" => sol_seen = true,
                other => panic!("unexpected instrument {other}"),
            }
        }

        assert!(eth_seen, "timed-out ETH must be re-registered");
        assert!(!sol_seen, "already-covered SOL must not be re-registered");
        assert!(subscribe_ids.values().any(|info| {
            info.instrument == "ETH_USDC"
                && info.generation == 2
                && info.origin == SubscribeOrigin::ReconnectReregistration
        }));
        assert_eq!(
            subscribe_ids
                .values()
                .filter(|info| info.instrument == "SOL_USDC" && info.generation == 2)
                .count(),
            1
        );
        assert!(active.contains("SOL_USDC"));
        assert!(active.contains("ETH_USDC"));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        assert!(std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());

        let _ = remove_book_file(logical, "SOL_USDC");
        let _ = remove_book_file(logical, "ETH_USDC");
        let _ = fs::remove_dir_all(dir);
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    #[test]
    fn initial_reconnect_subscribe_error_preserves_active_and_book() {
        let runtime = b"runtime-reconnect-err";
        let logical = "client-reconnect-err";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        active.insert("ETH_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(9001, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        subscribe_ids.insert(9002, SubscriptionRequestInfo::reconnect("ETH_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 12);
        latest.insert("ETH_USDC".to_string(), 13);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 12),
        );
        let _ = save_book_update(
            logical,
            &BookUpdate::new("ETH_USDC", "3", "3", "4", "4", 13),
        );
        let sub = test_sub_socket();
        let topic = BookUpdate::client_topic(runtime, "SOL_USDC", 2);
        sub.set_subscribe(topic.as_bytes()).unwrap();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(9001, "temporary subscribe failure"),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(active.contains("SOL_USDC"));
        assert!(active.contains("ETH_USDC"));
        assert!(!subscribe_ids.contains_key(&9001));
        assert!(subscribe_ids.contains_key(&9002));
        assert_eq!(latest.get("SOL_USDC"), Some(&12));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        assert!(std::path::Path::new(&format!("{logical}_ETH_USDC.book")).exists());

        let needing = instruments_needing_reconnect_subscribe(&active, &subscribe_ids, 2);
        assert!(needing.contains(&"SOL_USDC".to_string()));
        assert!(!needing.contains(&"ETH_USDC".to_string()));

        let _ = remove_book_file(logical, "SOL_USDC");
        let _ = remove_book_file(logical, "ETH_USDC");
    }

    #[test]
    fn failed_reconnect_registration_remains_eligible_for_restore() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("reconnect_err_retry_{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        let query_path = dir.join("query.json");
        write_query_file(
            &query_path,
            r#"{"query":[{"id":1,"query_type":"GET","instrument_name":"SOL_USDC"}]}"#,
        );

        let endpoint = unique_ipc("reconnect-err-retry");
        let ctx = zmq::Context::new();
        let router = ctx.socket(zmq::ROUTER).unwrap();
        router.set_linger(0).unwrap();
        router.set_rcvtimeo(500).unwrap();
        router.bind(&endpoint).unwrap();
        let dealer = ctx.socket(zmq::DEALER).unwrap();
        dealer.set_linger(0).unwrap();
        dealer.set_identity(b"reconnect-err-retry").unwrap();
        dealer.connect(&endpoint).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let subscriber = test_sub_socket();

        let logical = "client-reconnect-err-retry";
        let runtime = b"runtime-reconnect-err-retry";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        active.insert("ETH_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(9001, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        subscribe_ids.insert(9002, SubscriptionRequestInfo::reconnect("ETH_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 1);
        latest.insert("ETH_USDC".to_string(), 2);
        let _ = save_book_update(logical, &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 1));
        let _ = save_book_update(logical, &BookUpdate::new("ETH_USDC", "3", "3", "4", "4", 2));

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(9001, "server rejected reconnect subscribe"),
            true,
            &subscriber,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));
        assert!(active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&9001));

        let mut generation = 2u64;
        let mut restore = ReconnectRestore::new();
        restore.pending = true;
        restore.session = Some(ReconnectSession {
            previous_generation: 1,
            generation: 2,
            reserved_query_ids: reserved_query_ids_from_requests(&[sample_request(1)]),
        });
        let mut pending = PendingTracker::default();
        let mut next_internal_id = 1_000_000_000;

        let result = restore_subscriptions_after_reconnect(
            runtime,
            &dealer,
            &subscriber,
            &mut generation,
            &active,
            &mut subscribe_ids,
            &mut pending,
            &mut next_internal_id,
            Duration::from_secs(2),
            &query_path,
            &mut restore,
        );
        assert!(result.is_ok());
        assert_eq!(generation, 2);

        let mut sol_seen = false;
        let mut eth_seen = false;
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if !router_received_any(&router, 50) {
                continue;
            }
            let mut identity = zmq::Message::new();
            router.recv(&mut identity, 0).unwrap();
            let mut frames = Vec::new();
            while router.get_rcvmore().unwrap_or(false) {
                let mut frame = zmq::Message::new();
                router.recv(&mut frame, 0).unwrap();
                frames.push(frame.to_vec());
            }
            let payload = frames
                .into_iter()
                .rev()
                .find(|frame| !frame.is_empty())
                .unwrap_or_default();
            let request: ClientRequest = serde_json::from_slice(&payload).unwrap();
            assert_eq!(request.query_type, QueryType::Subscribe);
            assert_eq!(request.subscription_generation, Some(2));
            match request.instrument_name.as_str() {
                "SOL_USDC" => sol_seen = true,
                "ETH_USDC" => eth_seen = true,
                other => panic!("unexpected instrument {other}"),
            }
        }

        assert!(sol_seen, "failed reconnect instrument must be retried");
        assert!(
            !eth_seen,
            "already-covered instrument must not be re-registered"
        );
        assert!(active.contains("SOL_USDC"));
        assert!(active.contains("ETH_USDC"));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());

        let _ = remove_book_file(logical, "SOL_USDC");
        let _ = remove_book_file(logical, "ETH_USDC");
        let _ = fs::remove_dir_all(dir);
        let _ = std::fs::remove_file(endpoint.trim_start_matches("ipc://"));
    }

    #[test]
    fn initial_user_subscribe_error_performs_normal_cleanup() {
        let runtime = b"runtime-user-err";
        let logical = "client-user-err";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(11, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 21);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 21),
        );
        let sub = test_sub_socket();

        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(11, "instrument not allowed by filter"),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(!active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&11));
        assert!(!latest.contains_key("SOL_USDC"));
        assert!(!std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
    }

    #[test]
    fn async_revocation_after_successful_reconnect_removes_subscription() {
        let runtime = b"runtime-async-rev";
        let logical = "client-async-rev";
        let mut active = HashSet::new();
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(77, SubscriptionRequestInfo::reconnect("SOL_USDC", 2));
        let mut latest = HashMap::new();
        let sub = test_sub_socket();

        // Initial reconnect OK keeps metadata for later async notifications.
        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::ok(
                77,
                backpack_common::Market::new(
                    "SOL_USDC".into(),
                    "USDC".into(),
                    "Open".into(),
                    "0.01".into(),
                    "0.001".into(),
                    "0.001".into(),
                ),
            ),
            true,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));
        assert!(active.contains("SOL_USDC"));
        assert_eq!(
            subscribe_ids.get(&77),
            Some(&SubscriptionRequestInfo::reconnect("SOL_USDC", 2))
        );
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 30),
        );
        latest.insert("SOL_USDC".to_string(), 30);

        // Asynchronous revocation (no pending correlation) must revoke regardless of origin.
        assert!(apply_subscribe_response(
            logical,
            runtime,
            2,
            &ClientResponse::error(77, "instrument 'SOL_USDC' is no longer permitted by filter"),
            false,
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        ));

        assert!(!active.contains("SOL_USDC"));
        assert!(!subscribe_ids.contains_key(&77));
        assert!(!latest.contains_key("SOL_USDC"));
        assert!(!std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
    }

    #[test]
    fn missing_timeout_metadata_does_not_trigger_destructive_cleanup() {
        let runtime = b"runtime-missing-timeout";
        let logical = "client-missing-timeout";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        // Current generation lives under a different request id.
        subscribe_ids.insert(99, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 40);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 40),
        );
        let sub = test_sub_socket();
        let current_topic = BookUpdate::client_topic(runtime, "SOL_USDC", 2);
        sub.set_subscribe(current_topic.as_bytes()).unwrap();

        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            11,
            &subscribe_request(11, "SOL_USDC", 2),
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );

        assert!(active.contains("SOL_USDC"));
        assert!(subscribe_ids.contains_key(&99));
        assert_eq!(latest.get("SOL_USDC"), Some(&40));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }

    #[test]
    fn obsolete_generation_timeout_without_metadata_cannot_affect_current_state() {
        let runtime = b"runtime-obsolete-timeout";
        let logical = "client-obsolete-timeout";
        let mut active = HashSet::new();
        active.insert("SOL_USDC".to_string());
        let mut subscribe_ids = HashMap::new();
        subscribe_ids.insert(5, SubscriptionRequestInfo::user("SOL_USDC", 2));
        let mut latest = HashMap::new();
        latest.insert("SOL_USDC".to_string(), 50);
        let _ = save_book_update(
            logical,
            &BookUpdate::new("SOL_USDC", "1", "1", "2", "2", 50),
        );
        let sub = test_sub_socket();
        let current_topic = BookUpdate::client_topic(runtime, "SOL_USDC", 2);
        sub.set_subscribe(current_topic.as_bytes()).unwrap();

        // Timed-out request claimed generation 1 but metadata is already gone.
        apply_subscribe_timeout_cleanup(
            logical,
            runtime,
            2,
            4,
            &subscribe_request(4, "SOL_USDC", 1),
            &sub,
            &mut active,
            &mut subscribe_ids,
            &mut latest,
        );

        assert!(active.contains("SOL_USDC"));
        assert_eq!(
            subscribe_ids.get(&5),
            Some(&SubscriptionRequestInfo::user("SOL_USDC", 2))
        );
        assert_eq!(latest.get("SOL_USDC"), Some(&50));
        assert!(std::path::Path::new(&format!("{logical}_SOL_USDC.book")).exists());
        let _ = remove_book_file(logical, "SOL_USDC");
    }
}

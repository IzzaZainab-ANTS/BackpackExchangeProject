# Backpack Exchange Information Handler

Rust workspace that mirrors Backpack spot market metadata locally and distributes live top-of-book (BookTicker) updates to ZeroMQ clients.

## Crates

- `crates/common` — shared protocol types (`ClientRequest`, `ClientResponse`, `BookUpdate`, topic helpers)
- `crates/server` — REST refresh, filter reload, WebSocket BookTicker worker, ZMQ ROUTER + XPUB
- `crates/client` — ZMQ DEALER + SUB client, query file polling, answers / book persistence

## Communication architecture

### Control plane: ROUTER–DEALER

All five query operations use ROUTER–DEALER:

- `GET`
- `UPDATE`
- `DELETE`
- `SUBSCRIBE`
- `UNSUBSCRIBE`

Responses are correlated by request `id` and routed by the client DEALER identity.

### Data plane: XPUB–SUB

Live BookTicker updates use server **XPUB** and client **SUB**.

Clients do **not** use XSUB. ROUTER–DEALER is **not** replaced by XPUB–XSUB.

### Client-specific topics

Each live subscription uses a client-specific topic so XPUB unsubscribe events identify exactly one logical subscriber:

```text
csub.v1.<hex(runtime_identity)>.<generation>.<hex(instrument)>
```

Helpers:

- `BookUpdate::client_topic(runtime_identity, instrument, generation)`
- `BookUpdate::parse_client_topic(topic)`

The BookUpdate JSON payload is unchanged and contains no client routing metadata.

### Runtime identity and generation

Each client process derives a unique **runtime identity** from its configured logical identity plus a process-instance token. That runtime identity is used for:

- DEALER routing identity
- client-specific SUB topics
- server subscription records

The configured logical identity remains used for logging and local book filenames (`{logical_identity}_{instrument}.book`).

A **subscription generation** increments when the client SUB connection reconnects. Stale XPUB unsubscribe events from an older generation cannot remove a newer subscription.

### Subscription lifecycle

1. **Graceful cleanup** — on orderly shutdown the client sends `UNSUBSCRIBE` for every active instrument (including the current generation), drops local SUB filters, and waits briefly for server confirmation.
2. **Unexpected disconnect** — when a subscriber disappears, XPUB emits an unsubscribe event for that client-specific topic. The server removes only that client/instrument/generation record.
3. **Final subscriber** — when the last subscriber for an instrument disappears, the server sends one upstream Backpack WebSocket unsubscribe and discards the cached server-side book.
4. **First subscriber** — the upstream Backpack BookTicker stream starts only when the first actual client subscription for an instrument is registered.

### ZMTP transport-level heartbeats

Silent network failures are detected with ZeroMQ ZMTP heartbeats on:

- server XPUB
- client SUB

Configured as:

- `ZMQ_HEARTBEAT_IVL` = 10 seconds
- `ZMQ_HEARTBEAT_TIMEOUT` = 30 seconds

These are **internal transport control frames**, not application messages. There is no application-level HEARTBEAT query and no client inactivity lease.

### Backpack WebSocket vs client disconnect

Client-to-server XPUB/SUB disconnection is independent of the server’s upstream Backpack WebSocket connection.

If Backpack WebSocket disconnects, the existing WebSocket worker reconnects with backoff and restores active instrument streams from the server subscription registry. Valid client subscriptions are not removed merely because Backpack disconnected.

## Configuration

### Server (`server_config.json`)

- `router_bind_endpoint` — ROUTER bind address
- `pub_bind_endpoint` — XPUB bind address (clients still connect with SUB)
- REST / filter / logging / exchange endpoints as before

### Client (`client_config.json`)

- `dealer_connect_endpoint` / `sub_connect_endpoint`
- `identity` — logical identity for logs and book filenames
- query / answers paths and intervals

## Running

```bash
cargo run -p backpack-server -- server_config.json
cargo run -p backpack-client -- client_config.json
```

## Tests

```bash
cargo fmt --all
cargo check --workspace
cargo test --workspace
```

# Backpack Exchange Server

The `backpack-server` crate provides the server-side functionality of the Backpack Exchange Information Handler.

It retrieves spot market information from Backpack Exchange, maintains the local market store, applies market filtering rules, manages upstream WebSocket BookTicker subscriptions, and communicates with clients through ZeroMQ.

## Responsibilities

- Retrieve spot market metadata through the Backpack REST API.
- Maintain the local market store.
- Load and periodically refresh market filtering rules.
- Manage client requests through a ZeroMQ ROUTER socket.
- Publish live top-of-book (BookTicker) updates through a ZeroMQ XPUB socket.
- Manage upstream Backpack WebSocket subscriptions for active instruments.
- Handle reconnection and graceful shutdown.

The published BookTicker data represents the best bid and ask, not a complete multi-level order book.

## Configuration

The Docker deployment uses:

`server_config.docker.json`

The file is mounted inside the container as:

`/config/server_config.json`

Example configuration:

```json
{
  "logging": {
    "level": "info",
    "file": true,
    "console": true,
    "file_path": "/data/logs/server.log"
  },
  "exchange_endpoints": {
    "spot_market_info_uri": "https://api.backpack.exchange/api/v1/markets",
    "ws_uri": "wss://ws.backpack.exchange"
  },
  "filter_file": "/config/filter.json",
  "request_interval_sec": 60,
  "filter_interval_sec": 60,
  "router_bind_endpoint": "tcp://*:5555",
  "pub_bind_endpoint": "tcp://*:5556"
}

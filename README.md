# Backpack Exchange Information Handler

A Rust-based application that retrieves Backpack Exchange spot market information, applies market filters, and distributes live top-of-book (BookTicker) updates to connected clients through ZeroMQ.

## Project Structure

The project is organized as a Rust workspace with three crates:

- **`backpack-common`** — shared data structures and communication protocol.
- **`backpack-server`** — market information retrieval, filtering, WebSocket updates, and ZeroMQ communication.
- **`backpack-client`** — sends market requests and receives and stores market data.

## Communication Overview

The application uses two separate ZeroMQ communication channels:

| Communication       | Server   | Client  | Purpose                                     |
|---------------------|----------|---------|---------------------------------------------|
| Request and control | ROUTER   | DEALER  | GET, UPDATE, DELETE, SUBSCRIBE, UNSUBSCRIBE |
| Live market data    | XPUB     | SUB     | Distribute BookTicker updates               |

Each client has independent subscriptions. The server manages subscription lifecycles and maintains the upstream Backpack WebSocket connection for active instruments.

## Prerequisites

- Docker Engine
- Docker Compose V2 plugin
- Internet connectivity for Backpack Exchange REST API and WebSocket access

Verify your Docker installation:

```bash
docker --version
docker compose version
```

## Docker Deployment

Docker Compose builds and runs the server and client as separate containers.

Run the following commands from the project root.

### 1. Build Docker Images

```bash
sudo docker compose build
```

This builds two images:

- `backpack-exchange-server:local`
- `backpack-exchange-client:local`

### 2. Start the Application

```bash
sudo docker compose up -d
```

The client starts after the server passes its health check.

### 3. Check Container Status

```bash
sudo docker compose ps
```

### 4. View Application Logs

View logs from both containers:

```bash
sudo docker compose logs -f
```

View an individual service:

```bash
sudo docker compose logs -f server
sudo docker compose logs -f client
```

### 5. Stop the Application

Stop the containers:

```bash
sudo docker compose stop
```

The application performs graceful shutdown and attempts to clean up active client subscriptions.

To stop and remove the containers and Compose network:

```bash
sudo docker compose down
```

The persistent application data in the host's `runtime` directory is retained.

## Configuration

The Docker deployment uses these files:

| File                        | Description                                                   |
|-----------------------------|---------------------------------------------------------------|
| `server_config.docker.json` | Server endpoints, polling intervals, filter path, and logging settings |
| `client_config.docker.json` | Client connection endpoints, identity, query settings, and logging |
| `query.docker.json`         | Requests sent by the client                                    |
| `filter.json`               | Market filtering rules                                         |

The configuration files are mounted into their respective containers as read-only files.

### Communication Ports

| Port   | Purpose                                         |
|----------------------------------------------------------|
| `5555` | ROUTER–DEALER request and control communication |
| `5556` | XPUB–SUB market-data communication              |

Both ports are exposed on the host's loopback interface by default.

The host ports can be customized through:

- `BACKPACK_ROUTER_PORT`
- `BACKPACK_PUB_PORT`

The default host ports are `5555` and `5556`, respectively.

## Persistent Application Data

Application output is stored on the host under `runtime/`.

```text
runtime/
├── server/
│   └── logs/
│       └── server.log
└── client/
    ├── logs/
    │   └── client.log
    ├── answers.json
    └── backpack-client-1_SOL_USDC.book
```

| Output                         | Description                                           |
|--------------------------------|-------------------------------------------------------|
| `server.log`                   | Server application logs                               |
| `client.log`                   | Client application logs                               |
| `answers.json`                 | Responses to client requests                          |
| `<identity>_<instrument>.book` | Received BookTicker updates for subscribed instruments|

These files persist across container restarts through Docker bind mounts.

The `runtime/` directory is excluded from Git because it contains generated application data.

## Running Without Docker

The server and client can also be started independently:

```bash
cargo run -p backpack-server -- server_config.json
```

```bash
cargo run -p backpack-client -- client_config.json
```

Use configuration files with endpoints appropriate for the environment in which the processes are running.

## Development Verification

Run the following commands from the project root:

```bash
cargo fmt --all -- --check
cargo check --workspace
cargo test --workspace
```

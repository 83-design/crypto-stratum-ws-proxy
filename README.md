# Crypto Stratum WebSocket Proxy Bridge

High-performance, lightweight WebSocket-to-TCP bridge designed to connect in-browser WebAssembly miners (Monero XMR / Zephyr ZEPH) to public Stratum mining pools.

## Features
- **WebSocket to TCP Relay**: Seamlessly bridges browser `wss://` connections to standard pool TCP sockets.
- **Stratum Protocol Line-Framed Buffering**: Handles fragmented TCP packets and buffers JSON-RPC lines.
- **Auto-Configurable Pool Targets**: Defaults to `pool.supportxmr.com:3333` with query-string override support (`?pool=zephyr.herominers.com:1123`).
- **Render.com Ready**: Built-in HTTP health check endpoint (`/` and `/health`) for 100% uptime monitoring.

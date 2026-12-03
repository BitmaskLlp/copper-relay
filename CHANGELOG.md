# Changelog

## 0.1.0

Initial public release of CopperRelay, a self-hosted HTTP gateway for Redis, written in Rust.

- Forward single Redis commands, pipelines, and atomic transactions using the Upstash-style REST API.
- Authenticate requests with proxy tokens and route tokens to separate Redis connection pools.
- Handle raw binary request bodies and return JSON, Base64-encoded string results, or RESP2 frames.
- Run locally with Docker Compose or connect to an existing Redis server over TCP or TLS.

See the [quick start](README.md#quick-start) and [HTTP API reference](docs/http-api.md) for usage and compatibility details.

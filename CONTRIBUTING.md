# Contributing

Bug reports, documentation fixes, and code contributions are welcome. For an API compatibility issue, include the request method, path, body, and headers with credentials removed. Include the expected response, the actual response, and the Redis version. Use the [security policy](SECURITY.md) for privately reporting vulnerabilities.

## Set up and test

Install Rust 1.88 or newer. The [README quick start](README.md#quick-start) runs a local Redis and proxy with Docker Compose. To work on the proxy with Cargo, follow [Use your own Redis](README.md#use-your-own-redis).

Run the format check, linter, and unit tests from the repository directory:

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Run the integration suite with Python 3 and Docker or Podman:

```sh
cargo build --locked
python3 tests/redis_container.py
```

The suite starts a temporary password-protected Redis 7.4 container and tests both configuration modes. It removes the container and its volumes when finished. Set `SRH_TEST_CONTAINER_RUNTIME=podman` to select Podman or `SRH_TEST_REDIS_IMAGE` to select another image.

## Find your way around

- [`src/config.rs`](src/config.rs) loads environment variables and token maps.
- [`src/http.rs`](src/http.rs) handles routing, authentication, parsing, and response formatting.
- [`src/upstream.rs`](src/upstream.rs) manages Redis connections, pipelines, and transactions.
- [`tests/redis_container.py`](tests/redis_container.py) exercises the proxy against a real Redis server.

Keep pull requests focused. Explain user-visible changes, list the checks you ran, and update the [HTTP API reference](docs/http-api.md) or [deployment guide](docs/deployment.md) when behavior changes. For protocol fixes, exercise the case through the HTTP endpoint or add it to the Redis integration suite.

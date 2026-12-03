# CopperRelay

![CopperRelay wordmark and copper relay icon](docs/assets/banner.jpg)

A self-hosted HTTP gateway for Redis, written in Rust. The Rust service accepts [Upstash-style REST requests](https://upstash.com/docs/redis/features/restapi) and reuses a bounded pool of Redis connections. Use it from serverless functions, edge runtimes, or applications that need an HTTP interface to Redis.

## Quick start

From this directory, with Docker and the Compose plugin installed, start a local proxy and Redis:

```sh
docker compose up --build --wait
```

The demo exposes the proxy at `http://127.0.0.1:8079` with the token `example_token`. Redis stays inside the Compose network. The demo uses temporary storage.

```sh
export SRH_URL=http://127.0.0.1:8079
export SRH_TOKEN=example_token

curl -fsS "$SRH_URL/PING" -H "Authorization: Bearer $SRH_TOKEN"
```

Expected response:

```json
{"result":"PONG"}
```

Try a write followed by a read in one HTTP request:

```sh
curl -fsS "$SRH_URL/pipeline" \
  -H "Authorization: Bearer $SRH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '[["SET","demo:greeting","hello","EX",60],["GET","demo:greeting"]]'
```

Expected response:

```json
[{"result":"OK"},{"result":"hello"}]
```

Stop the demo with `docker compose down`. This discards the demo's temporary Redis data.

## Use your own Redis

With Rust 1.88 or later and Redis reachable from your machine, run the proxy directly:

```sh
SRH_MODE=env \
SRH_TOKEN=example_token \
SRH_CONNECTION_STRING=redis://127.0.0.1:6379/0 \
SRH_PORT=8079 \
cargo run --locked
```

From a second terminal, run `curl -fsS http://127.0.0.1:8079/PING -H 'Authorization: Bearer example_token'`. Use `rediss://` when your Redis endpoint requires TLS. For an existing Redis server in Docker, a hosted endpoint, or several Redis databases, see the [deployment and configuration guide](docs/deployment.md).

## Connect an application

Point the [Upstash JavaScript SDK](https://upstash.com/docs/redis/sdks/ts/overview) at the **HTTP proxy URL** and use the **proxy token**. Install `@upstash/redis` in your application:

```sh
npm install @upstash/redis
export UPSTASH_REDIS_REST_URL=http://127.0.0.1:8079
export UPSTASH_REDIS_REST_TOKEN=example_token
```

Save this example as `demo.mjs` and run `node demo.mjs` from the shell with those variables set:

```js
import { Redis } from "@upstash/redis";

const redis = Redis.fromEnv();
await redis.set("demo:sdk", "hello", { ex: 60 });
console.log(await redis.get("demo:sdk")); // hello
```

## Documentation

- [HTTP API](docs/http-api.md) covers command syntax, auth, pipelines, transactions, binary responses, and compatibility limits.
- [Deployment and configuration](docs/deployment.md) covers containers, TLS, token routing, and troubleshooting.
- [Contributing](CONTRIBUTING.md) covers the code layout and local checks.
- [Security policy](SECURITY.md) explains how to report a security issue privately.
- [Changelog](CHANGELOG.md) summarizes changes in each release.

This project is a Rust port of [Serverless Redis HTTP](https://github.com/hiett/serverless-redis-http) by Scott Hiett. It is distributed under the [MIT License](LICENSE).

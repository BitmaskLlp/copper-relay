# Deployment and configuration

```mermaid
flowchart LR
    Client["Application or SDK"] -->|"HTTP request with proxy token"| Proxy["Rust proxy"]
    Proxy -->|"Pooled Redis connections"| Redis["Redis server"]
```

## Run the container against an existing Redis server

Build the image from the repository. Set `SRH_CONNECTION_STRING` to a Redis URL your container can reach and `SRH_TOKEN` to a strong random proxy token before running the following commands:

```sh
docker build -t copper-relay .
docker run --rm --name srh \
  --user 65532:65532 \
  -p 127.0.0.1:8079:8080 \
  -e SRH_MODE=env \
  -e SRH_PORT=8080 \
  -e SRH_TOKEN \
  -e SRH_CONNECTION_STRING \
  copper-relay
```

If Redis is another container, put both containers on the same Docker network and use the Redis container's name in the URL. To connect to Redis on the Docker host, use `host.docker.internal` in the URL. On Docker Engine for Linux, add `--add-host=host.docker.internal:host-gateway` to the run command and make sure Redis listens on an address the Docker network can reach. [Docker host gateway documentation](https://docs.docker.com/reference/cli/docker/container/run/#add-host)

The proxy serves HTTP. When exposing it outside the machine or a trusted private network, terminate HTTPS at an ingress or reverse proxy. To secure the connection **from the proxy to Redis**, use an upstream `rediss://` URL and a server certificate trusted by the proxy. Keep proxy tokens and Redis credentials separate. Use Redis ACLs on the upstream connection to control which commands and keys a proxy token can reach.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `SRH_MODE` | `file` | Select `env` for one token or `file` for a token map |
| `SRH_TOKEN` | Required in `env` mode | Bearer token clients use to authenticate to the proxy |
| `SRH_CONNECTION_STRING` | Required in `env` mode | Redis URL, including optional credentials and database |
| `SRH_MAX_CONNECTIONS` | `3` | Maximum connections for the `env` pool |
| `SRH_PORT` | `80` | Listen port. Falls back to `PORT` when unset |
| `SRH_IPV6` | `false` | Set to `true` to bind the IPv6 wildcard address |
| `TOKEN_RESOLUTION_FILE_PATH` | `srh-config/tokens.json` | Token map path in `file` mode |

For Redis ACL credentials, the URL takes the form `rediss://username:password@redis.example.com:6379/0`. For password-only auth, leave the username empty. Percent-encode special characters in the username and password.

## Route multiple tokens or databases

Copy the [sample token map](../examples/tokens.example.json) to the default path and edit the token names and Redis URLs for your deployment:

```sh
mkdir -p srh-config
cp -n examples/tokens.example.json srh-config/tokens.json
SRH_MODE=file SRH_PORT=8079 cargo run --locked
```

The sample routes one local token to database 0 and another to database 1. The JSON object's keys are the HTTP tokens. Tokens with the same `srh_id` share one pool and must use the same connection string and limit. If two tokens use different Redis ACL credentials, give them different `srh_id` values. The proxy loads this file at startup, so restart it after updating the map. Keep the deployed token file private.

In a container, mount the file read-only at `/app/srh-config/tokens.json` or set `TOKEN_RESOLUTION_FILE_PATH` to the mounted path. If running as a non-root user, give that user read access to the file.

Pools open connections on demand and retire idle connections after about 15 minutes. Each replica maintains its own pools. Size the per-pool limits against the Redis server's connection budget across all replicas.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| `401` from a command | Send the configured proxy token. The SDK's REST token should match the proxy token |
| `500` from `PING` while `GET /` works | Check the Redis DNS name, port, credentials, ACLs, and TLS from the proxy's network |
| Port binding fails | Check for an existing listener or use an unprivileged port such as `8079` |
| Startup reports conflicting pool settings | Give tokens with different upstream credentials, databases, or pool limits distinct `srh_id` values |
| Client times out under load | Check Redis latency and the pool limits. The proxy uses five-second timeouts for acquiring a connection and for Redis operations |
| JSON includes replacement characters | Request Base64 or RESP2 for binary values |

Use an authenticated `GET /PING` for an end-to-end readiness probe. Whether a write reached Redis can be ambiguous after a timeout or disconnect. Handle retries for operations such as `INCR` with that in mind.

# HTTP API

Examples use the local [quick start](../README.md#quick-start), which sets `SRH_URL` and `SRH_TOKEN`. The proxy implements a subset of the [Upstash Redis REST API](https://upstash.com/docs/redis/features/restapi).

## Endpoints

| Method | Path | Request body | Response |
| --- | --- | --- | --- |
| GET, HEAD | `/` | None | Service greeting. HEAD returns headers only |
| POST, PUT | `/` | One JSON command array | One result or error object |
| GET, HEAD, POST, PUT | `/COMMAND/arg1/arg2` | Optional raw final argument with POST or PUT | One result or error object. HEAD returns headers only |
| POST | `/pipeline` | JSON array of commands | Ordered result and error objects |
| POST | `/multi-exec` | JSON array of commands | Ordered transaction replies or one transaction error |

All command requests require `Authorization: Bearer <token>` or `?_token=<url-encoded-token>`. A Bearer token takes precedence when both are present. Prefer the header because reverse proxies and access logs often record URLs. The root greeting is public and only checks that the HTTP service is reachable. `HEAD /COMMAND/...` executes the Redis command and omits the response body. Use `PING` for a read-only check of Redis connectivity.

## Send one command

Send the command as a JSON array with the name first. Numeric and boolean arguments become text. A JSON null argument becomes an empty string. Serialize nested JSON to a string before using it as a Redis value.

```sh
curl -fsS "$SRH_URL/" \
  -H "Authorization: Bearer $SRH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '["SET","demo:user","{\"name\":\"Ada\"}","EX",60]'
```

For a URL command, percent-encode each path argument separately. For example, use `a%2Fb` as the path segment for key `a/b`. Use a trailing slash to pass an empty argument. With POST or PUT, the proxy appends a nonempty binary body, then the query arguments in URL order, excluding `_token`. Each `name=value` contributes two arguments and a bare flag contributes one:

```sh
curl -fsS -X PUT "$SRH_URL/SET/demo%2Fraw?EX=60&NX" \
  -H "Authorization: Bearer $SRH_TOKEN" \
  -H 'Content-Type: application/octet-stream' \
  --data-binary 'hello'
```

## Batch commands

Use [`/pipeline`](../README.md#quick-start) when you want ordered replies in a single HTTP request. Other Redis clients can interleave commands with the pipeline. Individual command failures have their own error objects.

Use `/multi-exec` when you need Redis to execute the batch atomically:

```sh
curl -fsS "$SRH_URL/multi-exec" \
  -H "Authorization: Bearer $SRH_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '[["INCR","demo:counter"],["GET","demo:counter"]]'
```

On the first call with a fresh key, the response is `[{"result":1},{"result":"1"}]`. If Redis rejects the queue, the response is one error object with HTTP 400. After a transaction starts executing, Redis can report individual command failures and still run the other commands. Redis does not roll back commands that already ran.

## Response formats

- **JSON** is the default. Commands return `{"result":...}` or `{"error":"..."}`. Missing keys usually return `{"result":null}`.
- **Base64** is available through `Upstash-Encoding: base64`. It preserves binary bytes in bulk string results. The Redis `OK` status, numbers, nulls, and errors keep their usual representation. In plain JSON, invalid UTF-8 in bulk strings becomes replacement characters.
- **RESP2** is available through `Upstash-Response-Format: resp2`. It uses `application/octet-stream`. Pipelines emit RESP2 frames in order, and transactions always return JSON. The proxy cannot combine RESP2 with Base64. Redis null arrays and null bulk strings use the same null bulk string frame at the HTTP boundary.

| Status | Meaning |
| --- | --- |
| `200` | Success. A pipeline or executed transaction can include per-command errors |
| `400` | Malformed request, standalone Redis error, or transaction rejection |
| `401` | Missing or invalid proxy token |
| `405` | Unsupported method for the endpoint |
| `413` | Request body exceeds 8,000,000 bytes |
| `500` | Redis connection or request failure |

## Compatibility limits

Redis command and module support comes from the upstream server. The proxy rejects blocking list, sorted-set, and stream reads. Connection-control commands such as `WATCH` and `DISCARD` are unsupported. Standalone `SELECT` and `MULTI` act on a connection that the proxy discards after the response. Set the database in the Redis connection URL for persistent routing and use `/multi-exec` for transactions.

`PUBLISH` is a regular command. Upstash's `MONITOR` and `SUBSCRIBE` event streams, managed replication, and hosted token issuance are outside the API.

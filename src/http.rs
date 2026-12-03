use std::borrow::Cow;

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use percent_encoding::percent_decode_str;
use redis::Value as RedisValue;
use serde_json::{Value, json};

use crate::{
    config::Tokens,
    upstream::{Command, Replies},
};

mod resp2;

const INVALID_COMMAND: &str =
    "Invalid command. Expected a command name followed by scalar arguments.";
const INVALID_BATCH: &str = "Invalid command batch. Expected an array of commands.";
const INVALID_TOKEN: &str = "WRONGPASS invalid or missing auth token";
const REDIS_UNAVAILABLE: &str =
    "SRH: Unable to connect to the Redis server. See SRH logs for more information.";
const UNSUPPORTED_COMMAND: &str = "ERR command is unsupported for this endpoint";
const MAX_BODY_BYTES: usize = 8_000_000;

#[derive(Clone, Copy)]
enum Endpoint {
    Command,
    Pipeline,
    Transaction,
}

pub fn router(tokens: Tokens) -> Router {
    Router::new().fallback(handle).with_state(tokens)
}

async fn handle(State(tokens): State<Tokens>, request: Request) -> Response {
    let head = request.method() == Method::HEAD;
    let mut response = dispatch(tokens, request).await;
    if head {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}

async fn dispatch(tokens: Tokens, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if !matches!(
        parts.method,
        Method::GET | Method::HEAD | Method::POST | Method::PUT
    ) {
        let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "Unsupported HTTP method.");
        response
            .headers_mut()
            .insert(header::ALLOW, "GET, HEAD, POST, PUT".parse().unwrap());
        return response;
    }

    let path = parts.uri.path().trim_start_matches('/');
    let at_root = path.is_empty();
    let has_body_method = matches!(parts.method, Method::POST | Method::PUT);
    if at_root && !has_body_method {
        return Json("Welcome to Serverless Redis HTTP!").into_response();
    }
    let endpoint = if path.trim_end_matches('/').eq_ignore_ascii_case("pipeline") {
        Endpoint::Pipeline
    } else if path
        .trim_end_matches('/')
        .eq_ignore_ascii_case("multi-exec")
    {
        Endpoint::Transaction
    } else {
        Endpoint::Command
    };
    let batch = !matches!(endpoint, Endpoint::Command);
    if batch && parts.method != Method::POST {
        let mut response = error(
            StatusCode::METHOD_NOT_ALLOWED,
            "Batch requests require POST.",
        );
        response
            .headers_mut()
            .insert(header::ALLOW, "POST".parse().unwrap());
        return response;
    }

    let query = parts.uri.query().unwrap_or_default();
    let query_token = form_urlencoded::parse(query.as_bytes())
        .find_map(|(name, value)| (name == "_token").then_some(value));
    let token = bearer_token(&parts.headers).or(query_token.as_deref());
    let Some(pool) = token.and_then(|token| tokens.get(token)) else {
        return error(StatusCode::UNAUTHORIZED, INVALID_TOKEN);
    };

    let encode = parts
        .headers
        .get_all("upstash-encoding")
        .iter()
        .any(|header| header.as_bytes().eq_ignore_ascii_case(b"base64"));

    let resp2 = match parts
        .headers
        .get("upstash-response-format")
        .map(|v| v.as_bytes())
    {
        None | Some(b"json") => false,
        Some(b"resp2") if !encode => !matches!(endpoint, Endpoint::Transaction),
        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                "Invalid Upstash response format or encoding.",
            );
        }
    };

    let bytes = if has_body_method {
        match to_bytes(body, MAX_BODY_BYTES).await {
            Ok(bytes) => bytes,
            Err(err)
                if std::error::Error::source(&err)
                    .is_some_and(|err| err.is::<http_body_util::LengthLimitError>()) =>
            {
                return error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "Request body exceeds the size limit.",
                );
            }
            Err(_) => return error(StatusCode::BAD_REQUEST, "Could not read request body."),
        }
    } else {
        axum::body::Bytes::new()
    };

    let commands = if at_root || batch {
        match serde_json::from_slice(&bytes) {
            Ok(value) => parse_commands(value, endpoint),
            Err(_) => Err("Invalid JSON request body."),
        }
    } else {
        parse_path_command(path, &bytes, query).map(|command| vec![command])
    };
    let mut commands = match commands {
        Ok(commands) => commands,
        Err(message) => return error(StatusCode::BAD_REQUEST, message),
    };

    let atomic = matches!(endpoint, Endpoint::Transaction);
    if (atomic || !batch) && commands.iter().any(|command| !command.is_supported(batch)) {
        return error(StatusCode::BAD_REQUEST, UNSUPPORTED_COMMAND);
    }

    let mut supported = Vec::new();
    if batch && !atomic {
        supported.reserve(commands.len());
        commands.retain(|command| {
            let allowed = command.is_supported(true);
            supported.push(allowed);
            allowed
        });
    }

    let replies = if commands.is_empty() {
        Replies::Commands(Vec::new())
    } else {
        let Ok(mut connection) = pool.get().await else {
            eprintln!("Unable to acquire a Redis connection");
            return error(StatusCode::INTERNAL_SERVER_ERROR, REDIS_UNAVAILABLE);
        };
        match connection.execute(commands, atomic).await {
            Ok(replies) => replies,
            Err(upstream_error) => {
                eprintln!("Redis request failed ({:?})", upstream_error.kind());
                return error(StatusCode::INTERNAL_SERVER_ERROR, REDIS_UNAVAILABLE);
            }
        }
    };

    match replies {
        Replies::Commands(mut values) if !batch => single_reply(
            values.pop().expect("single command response"),
            encode,
            resp2,
        ),
        Replies::Commands(values) if atomic => {
            batch_reply(values.into_iter().map(Some), encode, resp2)
        }
        Replies::Commands(values) => {
            let mut values = values.into_iter();
            batch_reply(
                supported.into_iter().map(|allowed| {
                    allowed.then(|| values.next().expect("one reply per forwarded command"))
                }),
                encode,
                resp2,
            )
        }
        Replies::TransactionRejected(value) => single_reply(value, encode, resp2),
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .find_map(|value| {
            let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
            let token = token.trim();
            (scheme.eq_ignore_ascii_case("bearer")
                && !token.is_empty()
                && !token.bytes().any(|byte| byte.is_ascii_whitespace()))
            .then_some(token)
        })
}

fn parse_path_command(path: &str, body: &[u8], query: &str) -> Result<Command, &'static str> {
    let mut segments = path.split('/');
    let name = percent_decode_str(segments.next().unwrap_or_default())
        .decode_utf8()
        .map_err(|_| INVALID_COMMAND)?;
    if !valid_command_name(&name) {
        return Err(INVALID_COMMAND);
    }
    let mut args: Vec<Cow<'_, [u8]>> = segments
        .map(|segment| percent_decode_str(segment).into())
        .collect();
    if !body.is_empty() {
        args.push(Cow::Borrowed(body));
    }
    for pair in query.split('&') {
        if let Some((name, value)) = form_urlencoded::parse(pair.as_bytes()).next()
            && name != "_token"
        {
            args.push(cow_bytes(name));
            if pair.contains('=') {
                args.push(cow_bytes(value));
            }
        }
    }
    Ok(Command::new(&name, args))
}

fn cow_bytes(text: Cow<'_, str>) -> Cow<'_, [u8]> {
    match text {
        Cow::Borrowed(text) => Cow::Borrowed(text.as_bytes()),
        Cow::Owned(text) => Cow::Owned(text.into_bytes()),
    }
}

fn valid_command_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_graphic())
}

fn parse_commands(mut value: Value, endpoint: Endpoint) -> Result<Vec<Command>, &'static str> {
    if let Value::Object(ref mut object) = value {
        value = object.remove("_json").unwrap_or(Value::Null);
    }
    match endpoint {
        Endpoint::Command => parse_command(value).map(|command| vec![command]),
        Endpoint::Pipeline | Endpoint::Transaction => {
            let Value::Array(commands) = value else {
                return Err(INVALID_BATCH);
            };
            commands
                .into_iter()
                .map(|command| parse_command(command).map_err(|_| INVALID_BATCH))
                .collect()
        }
    }
}

fn parse_command(value: Value) -> Result<Command, &'static str> {
    let Value::Array(args) = value else {
        return Err(INVALID_COMMAND);
    };
    let mut args = args.into_iter();
    let Some(Value::String(name)) = args.next() else {
        return Err(INVALID_COMMAND);
    };
    if !valid_command_name(&name) {
        return Err(INVALID_COMMAND);
    }
    let args = args
        .map(|arg| match arg {
            Value::String(text) => Ok(text),
            Value::Number(number) => Ok(number.to_string()),
            Value::Bool(boolean) => Ok(boolean.to_string()),
            Value::Null => Ok(String::new()),
            _ => Err(INVALID_COMMAND),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Command::new(&name, args))
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

fn batch_reply(
    values: impl Iterator<Item = Option<RedisValue>>,
    encode: bool,
    resp2: bool,
) -> Response {
    if resp2 {
        let mut bytes = Vec::new();
        for value in values {
            match value {
                Some(value) => resp2::write(value, &mut bytes),
                None => resp2::write_error(UNSUPPORTED_COMMAND, &mut bytes),
            }
        }
        return binary_reply(StatusCode::OK, bytes);
    }
    Json(
        values
            .map(|value| match value {
                Some(value) => command_reply(value, encode),
                None => json!({ "error": UNSUPPORTED_COMMAND }),
            })
            .collect::<Vec<_>>(),
    )
    .into_response()
}

fn binary_reply(status: StatusCode, bytes: Vec<u8>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        bytes,
    )
        .into_response()
}

fn single_reply(value: RedisValue, encode: bool, resp2: bool) -> Response {
    let status = if matches!(value, RedisValue::ServerError(_)) {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::OK
    };
    if resp2 {
        let mut bytes = Vec::new();
        resp2::write(value, &mut bytes);
        return binary_reply(status, bytes);
    }
    (status, Json(command_reply(value, encode))).into_response()
}

fn command_reply(value: RedisValue, encode: bool) -> Value {
    match value {
        RedisValue::ServerError(error) => {
            json!({ "error": redis_error_message(&error) })
        }
        value => json!({ "result": redis_json(value, encode) }),
    }
}

fn redis_error_message(error: &redis::ServerError) -> String {
    match error.details() {
        Some(details) => format!("{} {details}", error.code()),
        None => error.code().to_owned(),
    }
}

fn redis_json(value: RedisValue, encode: bool) -> Value {
    match value {
        RedisValue::Nil => Value::Null,
        RedisValue::Int(value) => json!(value),
        RedisValue::Double(value) => json!(value),
        RedisValue::Boolean(value) => json!(value),
        RedisValue::BulkString(bytes) | RedisValue::BigNumber(bytes) => {
            if encode {
                Value::String(STANDARD.encode(bytes))
            } else {
                Value::String(
                    String::from_utf8(bytes)
                        .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned()),
                )
            }
        }
        RedisValue::Okay => Value::String("OK".into()),
        RedisValue::SimpleString(text) | RedisValue::VerbatimString { text, .. } => {
            if encode {
                Value::String(STANDARD.encode(text))
            } else {
                Value::String(text)
            }
        }
        RedisValue::Array(items)
        | RedisValue::Set(items)
        | RedisValue::Push { data: items, .. } => Value::Array(
            items
                .into_iter()
                .map(|item| redis_json(item, encode))
                .collect(),
        ),
        RedisValue::Map(entries) => Value::Array(
            entries
                .into_iter()
                .flat_map(|(key, value)| [redis_json(key, encode), redis_json(value, encode)])
                .collect(),
        ),
        RedisValue::Attribute { data, .. } => redis_json(*data, encode),
        error @ RedisValue::ServerError(_) => command_reply(error, encode),
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use tower::ServiceExt;

    use super::*;
    use crate::upstream::tests::mock_pool;

    #[tokio::test]
    async fn path_commands_preserve_bytes_and_query_argument_order() {
        let (pool, redis) = mock_pool(vec![
            (
                vec![
                    redis::cmd("SET")
                        .arg("a/b+c")
                        .arg(&b"\0\xff"[..])
                        .arg("EX")
                        .arg(10)
                        .arg("NX")
                        .to_owned(),
                ],
                b"+OK\r\n",
            ),
            (
                vec![redis::cmd("GET").arg("a/b+c").to_owned()],
                b"$2\r\n\0\xff\r\n",
            ),
            (
                vec![redis::cmd("GET").arg("a/b+c").to_owned()],
                b"$2\r\n\0\xff\r\n",
            ),
            (vec![redis::cmd("ECHO").arg("").to_owned()], b"$0\r\n\r\n"),
        ])
        .await;
        let app = router(Arc::new([("a+b".to_owned(), pool)].into()));

        let put = Request::builder()
            .method(Method::PUT)
            .uri("/SET/a%2Fb+c?_token=a%2Bb&EX=10&NX")
            .header("upstash-encoding", "base64")
            .body(Body::from(&b"\0\xff"[..]))
            .unwrap();
        let response = app.clone().oneshot(put).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), 100).await.unwrap(),
            r#"{"result":"OK"}"#
        );

        for method in [Method::GET, Method::HEAD] {
            let request = Request::builder()
                .uri("/GET/a%2Fb+c")
                .method(method.clone())
                .header(header::AUTHORIZATION, "bearer a+b")
                .header("upstash-response-format", "resp2")
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/octet-stream"
            );
            let body = to_bytes(response.into_body(), 100).await.unwrap();
            let expected: &[u8] = if method == Method::HEAD {
                b""
            } else {
                b"$2\r\n\0\xff\r\n"
            };
            assert_eq!(body, expected);
        }

        let echo = Request::builder()
            .uri("/ECHO/?_token=a%2Bb")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(echo).await.unwrap();
        assert_eq!(
            to_bytes(response.into_body(), 100).await.unwrap(),
            r#"{"result":""}"#
        );
        redis.await.unwrap();
    }

    #[tokio::test]
    async fn pipelines_batch_writes_and_preserve_redis_and_proxy_error_positions() {
        let (pool, redis) = mock_pool(vec![(
            vec![
                redis::cmd("SET")
                    .arg("k")
                    .arg("18446744073709551617")
                    .to_owned(),
                redis::cmd("INCR").arg("k").to_owned(),
                redis::cmd("PING"),
            ],
            b"+OK\r\n-ERR value is not an integer\r\n+PONG\r\n",
        )])
        .await;
        let app = router(Arc::new([("test".to_owned(), pool)].into()));
        let request = Request::builder()
            .method(Method::POST)
            .uri("/pipeline")
            .header(header::AUTHORIZATION, "Bearer test")
            .body(Body::from(
                r#"[["SET","k",18446744073709551617],["DISCARD"],["INCR","k"],["PING"]]"#,
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 512).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!([
                {"result": "OK"}, {"error": UNSUPPORTED_COMMAND},
                {"error": "ERR value is not an integer"}, {"result": "PONG"},
            ])
        );
        redis.await.unwrap();
    }

    #[tokio::test]
    async fn invalid_format_and_transaction_control_are_rejected_before_redis() {
        let pool = crate::upstream::pool("redis://127.0.0.1:6379", 1).unwrap();
        let app = router(Arc::new([("test".to_owned(), pool)].into()));
        for (path, format, encoding, body) in [
            ("/", "yaml", "", r#"["PING"]"#),
            ("/", "resp2", "base64", r#"["PING"]"#),
            ("/multi-exec", "json", "", r#"[["SET","k","v"],["EXEC"]]"#),
            ("/", "json", "", r#"["PING\u0000"]"#),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::AUTHORIZATION, "Bearer test")
                .header("upstash-response-format", format)
                .header("upstash-encoding", encoding)
                .body(Body::from(body))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn request_errors_remain_json_when_encoding_is_requested() {
        let pool = crate::upstream::pool("redis://127.0.0.1:6379", 1).unwrap();
        let app = router(Arc::new([("configured".to_owned(), pool)].into()));

        for (path, auth, body, status, message) in [
            (
                "/",
                None,
                r#"["PING"]"#,
                StatusCode::UNAUTHORIZED,
                INVALID_TOKEN,
            ),
            (
                "/",
                Some("Bearer unknown"),
                r#"["PING"]"#,
                StatusCode::UNAUTHORIZED,
                INVALID_TOKEN,
            ),
            (
                "/",
                Some("Bearer configured"),
                "{",
                StatusCode::BAD_REQUEST,
                "Invalid JSON request body.",
            ),
            (
                "/pipeline",
                Some("Bearer configured"),
                r#"[["SET","key","value"],"PING"]"#,
                StatusCode::BAD_REQUEST,
                INVALID_BATCH,
            ),
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("upstash-encoding", "base64");
            if let Some(auth) = auth {
                request = request.header(header::AUTHORIZATION, auth);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = to_bytes(response.into_body(), MAX_BODY_BYTES)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({ "error": message })
            );
        }
    }

    #[test]
    fn encoding_preserves_nonstring_results_and_redis_errors() {
        let value = redis::parse_redis_value(b"*4\r\n+OK\r\n:5\r\n$-1\r\n*1\r\n$2\r\n\x00\xff\r\n")
            .unwrap();
        assert_eq!(
            command_reply(value, true),
            json!({ "result": ["OK", 5, null, ["AP8="]] })
        );

        let error = redis::parse_redis_value(b"-WRONGTYPE invalid type\r\n").unwrap();
        assert_eq!(
            command_reply(error.clone(), true),
            json!({ "error": "WRONGTYPE invalid type" })
        );
        assert_eq!(
            single_reply(error, true, false).status(),
            StatusCode::BAD_REQUEST
        );
    }
}

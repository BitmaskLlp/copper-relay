use std::time::Duration;

use bb8::ManageConnection;
use redis::{
    AsyncConnectionConfig, Client, Cmd, RedisError, RedisResult, Value, aio::MultiplexedConnection,
};

pub type Pool = bb8::Pool<RedisManager>;
const TIMEOUT: Duration = Duration::from_secs(5);

pub struct RedisManager(Client);

pub struct Connection {
    inner: MultiplexedConnection,
    reusable: bool,
}

pub fn pool(url: &str, max_connections: u32) -> RedisResult<Pool> {
    Ok(Pool::builder()
        .max_size(max_connections)
        .connection_timeout(TIMEOUT)
        .retry_connection(false)
        .test_on_check_out(false)
        .max_lifetime(None)
        .idle_timeout(Some(Duration::from_secs(15 * 60)))
        .build_unchecked(RedisManager(Client::open(url)?)))
}

impl ManageConnection for RedisManager {
    type Connection = Connection;
    type Error = RedisError;

    async fn connect(&self) -> RedisResult<Connection> {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(TIMEOUT))
            .set_response_timeout(Some(TIMEOUT));
        Ok(Connection {
            inner: self
                .0
                .get_multiplexed_async_connection_with_config(&config)
                .await?,
            reusable: true,
        })
    }

    async fn is_valid(&self, connection: &mut Connection) -> RedisResult<()> {
        connection
            .send(&redis::cmd("PING"))
            .await?
            .extract_error()?;
        Ok(())
    }

    fn has_broken(&self, connection: &mut Connection) -> bool {
        !connection.reusable
    }
}

pub struct Command {
    inner: Cmd,
    changes_connection: bool,
    unsupported: bool,
}

impl Command {
    pub fn new(name: &str, args: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Self {
        let upper = name.to_ascii_uppercase();
        let changes_connection = matches!(upper.as_str(), "MULTI" | "SELECT");
        let mut unsupported = matches!(
            upper.as_str(),
            "ASKING"
                | "AUTH"
                | "CLIENT"
                | "DISCARD"
                | "EXEC"
                | "HELLO"
                | "MONITOR"
                | "PSUBSCRIBE"
                | "PSYNC"
                | "PUNSUBSCRIBE"
                | "QUIT"
                | "READONLY"
                | "READWRITE"
                | "REPLCONF"
                | "RESET"
                | "SSUBSCRIBE"
                | "SUBSCRIBE"
                | "SUNSUBSCRIBE"
                | "SYNC"
                | "UNSUBSCRIBE"
                | "UNWATCH"
                | "WATCH"
                | "BLMOVE"
                | "BLMPOP"
                | "BLPOP"
                | "BRPOP"
                | "BRPOPLPUSH"
                | "BZMPOP"
                | "BZPOPMAX"
                | "BZPOPMIN"
        );
        let mut stream_options = matches!(upper.as_str(), "XREAD" | "XREADGROUP");
        let mut option_values = 0;
        let mut inner = redis::cmd(name);
        for (index, arg) in args.into_iter().enumerate() {
            let arg = arg.as_ref();
            if upper == "SCRIPT" && index == 0 {
                unsupported |= arg.eq_ignore_ascii_case(b"DEBUG");
            }
            // BLOCK is an option before STREAMS. A stream key may itself be named BLOCK.
            if option_values > 0 {
                option_values -= 1;
            } else if stream_options {
                // Redis treats option names as C strings.
                let option = arg.split(|byte| *byte == 0).next().unwrap_or_default();
                unsupported |= option.eq_ignore_ascii_case(b"BLOCK");
                stream_options = !option.eq_ignore_ascii_case(b"STREAMS");
                option_values = if option.eq_ignore_ascii_case(b"GROUP") {
                    2
                } else {
                    usize::from(option.eq_ignore_ascii_case(b"COUNT"))
                };
            }
            inner.arg(arg);
        }
        Self {
            inner,
            changes_connection,
            unsupported,
        }
    }

    pub fn is_supported(&self, batch: bool) -> bool {
        !self.unsupported && !(batch && self.changes_connection)
    }
}

pub enum Replies {
    Commands(Vec<Value>),
    TransactionRejected(Value),
}

impl Connection {
    pub async fn execute(&mut self, commands: Vec<Command>, atomic: bool) -> RedisResult<Replies> {
        if commands.is_empty() {
            return Ok(Replies::Commands(Vec::new()));
        }

        // If an in-flight request is cancelled, the pool must discard the lease.
        let reusable = self.reusable && !commands.iter().any(|command| command.changes_connection);
        self.reusable = false;

        let result = if atomic {
            self.transaction(commands).await
        } else if commands.len() == 1 {
            let value = self.send(&commands[0].inner).await?;
            Ok(Replies::Commands(vec![value]))
        } else {
            let count = commands.len();
            let mut batch = redis::Pipeline::with_capacity(count);
            for command in commands {
                batch.add_command(command.inner);
            }
            self.inner
                .send_packed_commands(&batch, 0, count)
                .await
                .map(Replies::Commands)
        };

        self.reusable = reusable && matches!(result, Ok(Replies::Commands(_)));
        result
    }

    async fn transaction(&mut self, commands: Vec<Command>) -> RedisResult<Replies> {
        // An ACL may reject MULTI. Wait for its acknowledgement before sending writes.
        let multi = self.send(&redis::cmd("MULTI")).await?;
        match multi {
            Value::Okay => {}
            error @ Value::ServerError(_) => return Ok(Replies::TransactionRejected(error)),
            _ => return Err(unexpected_transaction_reply()),
        }

        let count = commands.len();
        let mut batch = redis::Pipeline::with_capacity(count + 1);
        for command in commands {
            batch.add_command(command.inner);
        }
        batch.cmd("EXEC");

        // Skip queue acknowledgements. Redis reports an invalid queue as EXECABORT.
        let mut responses = self.inner.send_packed_commands(&batch, count, 1).await?;
        match responses.pop() {
            Some(Value::Array(results)) if results.len() == count => Ok(Replies::Commands(results)),
            Some(error @ Value::ServerError(_)) => Ok(Replies::TransactionRejected(error)),
            _ => Err(unexpected_transaction_reply()),
        }
    }

    async fn send(&mut self, command: &Cmd) -> RedisResult<Value> {
        self.inner.send_packed_command(command).await
    }
}

fn unexpected_transaction_reply() -> RedisError {
    RedisError::from((
        redis::ErrorKind::Parse,
        "Unexpected Redis transaction reply",
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use redis::RedisConnectionInfo;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
        task::JoinHandle,
    };

    use super::*;

    async fn fake_connection() -> (Connection, DuplexStream) {
        let (client, server) = duplex(4096);
        let settings = RedisConnectionInfo::default().set_skip_set_lib_name();
        let config = AsyncConnectionConfig::new().set_response_timeout(Some(TIMEOUT));
        let (inner, driver) = MultiplexedConnection::new_with_config(&settings, client, config)
            .await
            .unwrap();
        tokio::spawn(driver);
        (
            Connection {
                inner,
                reusable: true,
            },
            server,
        )
    }

    type Exchange = (Vec<Cmd>, &'static [u8]);

    fn mock_redis(mut server: DuplexStream, exchanges: Vec<Exchange>) -> JoinHandle<()> {
        tokio::spawn(async move {
            for (commands, response) in exchanges {
                let expected = commands
                    .iter()
                    .flat_map(Cmd::get_packed_command)
                    .collect::<Vec<_>>();
                let mut actual = vec![0; expected.len()];
                tokio::time::timeout(Duration::from_secs(2), server.read_exact(&mut actual))
                    .await
                    .expect("all expected commands must arrive before Redis replies")
                    .unwrap();
                assert_eq!(actual, expected);
                server.write_all(response).await.unwrap();
            }
        })
    }

    pub(crate) async fn mock_pool(exchanges: Vec<Exchange>) -> (Pool, JoinHandle<()>) {
        let (connection, server) = fake_connection().await;
        let pool = pool("redis://127.0.0.1:6379", 1).unwrap();
        assert!(pool.add(connection).is_ok());
        (pool, mock_redis(server, exchanges))
    }

    #[tokio::test]
    async fn transaction_preserves_command_errors_and_reports_exec_abort() {
        let (mut connection, server) = fake_connection().await;
        let commands = vec![Command::new("GET", ["key"])];
        let invalid = vec![Command::new("GET", [] as [&str; 0])];
        let redis_server = mock_redis(
            server,
            vec![
                (vec![redis::cmd("MULTI")], b"+OK\r\n"),
                (
                    vec![commands[0].inner.clone(), redis::cmd("EXEC")],
                    b"+QUEUED\r\n*1\r\n-WRONGTYPE invalid type\r\n",
                ),
                (vec![redis::cmd("MULTI")], b"+OK\r\n"),
                (
                    vec![invalid[0].inner.clone(), redis::cmd("EXEC")],
                    b"-ERR wrong number of arguments\r\n-EXECABORT Transaction discarded\r\n",
                ),
            ],
        );

        let Replies::Commands(values) = connection.execute(commands, true).await.unwrap() else {
            panic!("expected a list of transaction replies");
        };
        assert!(matches!(&values[..], [Value::ServerError(error)] if error.code() == "WRONGTYPE"));

        let Replies::TransactionRejected(Value::ServerError(error)) =
            connection.execute(invalid, true).await.unwrap()
        else {
            panic!("expected a transaction-level Redis error");
        };
        assert_eq!(error.code(), "EXECABORT");
        assert!(!connection.reusable);
        redis_server.await.unwrap();
    }

    #[tokio::test]
    async fn rejected_multi_does_not_send_any_transaction_commands() {
        let (mut connection, mut server) = fake_connection().await;
        let redis_server = tokio::spawn(async move {
            let mut multi = [0; 15];
            server.read_exact(&mut multi).await.unwrap();
            assert_eq!(multi, *b"*1\r\n$5\r\nMULTI\r\n");
            server
                .write_all(b"-NOPERM command not permitted\r\n")
                .await
                .unwrap();
            let frames = server.read(&mut multi).await.unwrap();
            assert_eq!(frames, 0);
        });
        let commands = vec![Command::new("SET", ["key", "value"])];
        let result = connection.execute(commands, true).await.unwrap();
        assert!(
            matches!(result, Replies::TransactionRejected(Value::ServerError(error)) if error.code() == "NOPERM")
        );
        assert!(!connection.reusable);
        drop(connection);
        redis_server.await.unwrap();
    }

    #[test]
    fn blocked_stream_reads_are_distinguished_from_group_and_stream_names() {
        assert!(Command::new("XREAD", ["STREAMS", "BLOCK", "0"]).is_supported(false));
        assert!(
            Command::new("XREADGROUP", ["GROUP", "BLOCK", "g", "STREAMS", "s", ">"])
                .is_supported(true)
        );
        assert!(
            !Command::new(
                "XREADGROUP",
                ["GROUP", "STREAMS", "g", "block", "0", "STREAMS", "s", ">"]
            )
            .is_supported(false)
        );
    }
}

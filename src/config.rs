use std::{
    collections::{HashMap, hash_map::Entry},
    env, fs,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

use crate::upstream::Pool;

const DEFAULT_MAX_CONNECTIONS: u32 = 3;

pub type Tokens = Arc<HashMap<String, Pool>>;

pub struct Settings {
    pub listen: SocketAddr,
    pub tokens: Tokens,
}

#[derive(Deserialize)]
struct TokenConfig {
    srh_id: String,
    connection_string: String,
    #[serde(default = "default_max_connections")]
    max_connections: u32,
}

impl Settings {
    pub fn load() -> Result<Self> {
        let port = env::var("SRH_PORT")
            .or_else(|_| env::var("PORT"))
            .unwrap_or_else(|_| "80".into())
            .parse()
            .context("SRH_PORT must be a valid port number")?;
        let listen = if env::var("SRH_IPV6").as_deref() == Ok("true") {
            (Ipv6Addr::UNSPECIFIED, port).into()
        } else {
            (Ipv4Addr::UNSPECIFIED, port).into()
        };

        let configs = match env::var("SRH_MODE").as_deref().unwrap_or("file") {
            "env" => env_config()?,
            "file" => {
                let path = env::var("TOKEN_RESOLUTION_FILE_PATH")
                    .unwrap_or_else(|_| "srh-config/tokens.json".into());
                let data = fs::read(&path)
                    .with_context(|| format!("could not read token configuration at {path}"))?;
                serde_json::from_slice(&data)
                    .with_context(|| format!("invalid token configuration at {path}"))?
            }
            _ => bail!("SRH_MODE must be file or env"),
        };
        Ok(Self {
            listen,
            tokens: Arc::new(build_pools(configs)?),
        })
    }
}

fn default_max_connections() -> u32 {
    DEFAULT_MAX_CONNECTIONS
}

fn env_config() -> Result<HashMap<String, TokenConfig>> {
    let token = env::var("SRH_TOKEN").context("SRH_TOKEN is required in env mode")?;
    let connection_string = env::var("SRH_CONNECTION_STRING")
        .context("SRH_CONNECTION_STRING is required in env mode")?;
    let max_connections = env::var("SRH_MAX_CONNECTIONS")
        .unwrap_or_else(|_| DEFAULT_MAX_CONNECTIONS.to_string())
        .parse()
        .context("SRH_MAX_CONNECTIONS must be a positive integer")?;

    Ok(HashMap::from([(
        token,
        TokenConfig {
            srh_id: "env_config_connection".into(),
            connection_string,
            max_connections,
        },
    )]))
}

fn build_pools(configs: HashMap<String, TokenConfig>) -> Result<HashMap<String, Pool>> {
    let mut pools_by_id = HashMap::new();
    let mut pools_by_token = HashMap::with_capacity(configs.len());

    for (token, config) in configs {
        ensure!(!token.is_empty(), "SRH tokens must be nonempty");
        ensure!(
            config.max_connections > 0,
            "max_connections must be positive for SRH ID {:?}",
            config.srh_id
        );
        let pool = match pools_by_id.entry(config.srh_id) {
            Entry::Occupied(entry) => {
                let (url, limit, pool): &(String, u32, Pool) = entry.get();
                ensure!(
                    *url == config.connection_string && *limit == config.max_connections,
                    "conflicting pool settings for SRH ID {:?}",
                    entry.key()
                );
                pool.clone()
            }
            Entry::Vacant(entry) => {
                let pool = crate::upstream::pool(&config.connection_string, config.max_connections)
                    .map_err(|_| {
                        anyhow::anyhow!("invalid Redis URL for SRH ID {:?}", entry.key())
                    })?;
                entry.insert((
                    config.connection_string,
                    config.max_connections,
                    pool.clone(),
                ));
                pool
            }
        };
        pools_by_token.insert(token, pool);
    }
    Ok(pools_by_token)
}

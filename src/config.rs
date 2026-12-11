use std::{net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

pub const GRPC_SCHEMA: &str = "5397013b-7920-4ffc-807c-e8a3e0a18f43";
pub const WEBSOCKET_SCHEMA: &str = "a38a10b7-43e4-4676-a076-a7d6dce9387d";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub grpc: Option<Listener>,
    pub websocket: Option<Listener>,
    pub status_listen: Option<SocketAddr>,
    #[serde(default = "session_limit")]
    pub max_sessions: usize,
    #[serde(default = "idle_seconds")]
    pub idle_seconds: u64,
    #[serde(default)]
    pub no_input_timeout_msec: i32,
    #[serde(default = "speech_level")]
    pub speech_threshold: f32,
    #[serde(default = "speech_silence")]
    pub end_silence_ms: u32,
    pub agents: Vec<AgentConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listener {
    pub listen: SocketAddr,
    pub jwt: Option<JwtConfig>,
    #[serde(default)]
    pub allow_unauthenticated_loopback: bool,
    pub tls: Option<TlsFiles>,
    pub datasource: Option<DataSource>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsFiles {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JwtConfig {
    pub datasource_url: String,
    pub schema_id: String,
    pub audience: String,
    pub subject: String,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataSource {
    pub id_env: Option<String>,
    pub auth: DataSourceAuth,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DataSourceAuth {
    Static {
        access_token_env: String,
    },
    ServiceApp {
        app_id_env: String,
        client_id_env: String,
        client_secret_env: String,
        org_id_env: String,
        owner_token_env: Option<String>,
        owner_oauth: Option<RefreshConfig>,
    },
    OauthRefresh {
        client_id_env: String,
        client_secret_env: String,
        refresh_token_env: String,
        refresh_token_file: Option<PathBuf>,
    },
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshConfig {
    pub client_id_env: String,
    pub client_secret_env: String,
    pub refresh_token_env: String,
    pub refresh_token_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    Grpc,
    Websocket,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub default: bool,
    #[serde(default)]
    pub transports: Vec<Transport>,
    pub provider: ProviderConfig,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderConfig {
    Local {
        audio_directory: PathBuf,
    },
    Gecx {
        app: String,
        deployment: Option<String>,
        entry_agent: Option<String>,
        #[serde(default = "hello")]
        initial_message: String,
        no_input_event: Option<String>,
        #[serde(default)]
        output_linear24k: bool,
        #[serde(default)]
        provider_transport: Option<Transport>,
    },
    Lex {
        region: String,
        bot_id: String,
        alias_id: String,
        locale: String,
        #[serde(default = "hello")]
        initial_message: String,
        no_input_text: Option<String>,
        #[serde(default)]
        transfer_intents: Vec<String>,
    },
}

impl Config {
    pub fn load(path: &std::path::Path) -> Result<Self> {
        let config: Self =
            serde_saphyr::from_slice(&std::fs::read(path).context("read gateway config")?)
                .context("parse gateway config")?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.grpc.is_some() || self.websocket.is_some(),
            "enable at least one transport"
        );
        ensure!(
            (1..=10_000).contains(&self.max_sessions),
            "max_sessions out of range"
        );
        ensure!(
            (5..=86_400).contains(&self.idle_seconds),
            "idle_seconds out of range"
        );
        ensure!(
            self.no_input_timeout_msec >= 0,
            "no_input_timeout_msec must be nonnegative"
        );
        ensure!(
            (0.0..=1.0).contains(&self.speech_threshold) && self.speech_threshold > 0.0,
            "speech_threshold out of range"
        );
        ensure!(
            (100..=5000).contains(&self.end_silence_ms),
            "end_silence_ms out of range"
        );
        if let Some(addr) = self.status_listen {
            ensure!(addr.ip().is_loopback(), "status listener must be loopback");
        }

        for (listener, transport, scheme, schema) in [
            (&self.grpc, Transport::Grpc, "https", GRPC_SCHEMA),
            (
                &self.websocket,
                Transport::Websocket,
                "wss",
                WEBSOCKET_SCHEMA,
            ),
        ] {
            let Some(listener) = listener else { continue };
            if let Some(jwt) = &listener.jwt {
                let url =
                    reqwest::Url::parse(&jwt.datasource_url).context("invalid datasource URL")?;
                ensure!(
                    url.scheme() == scheme
                        && url.host().is_some()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                        && url.path() == "/",
                    "datasource URL must be a {scheme} origin"
                );
                ensure!(
                    jwt.schema_id == schema,
                    "datasource schema does not match the transport"
                );
                ensure!(
                    !jwt.audience.trim().is_empty() && !jwt.subject.trim().is_empty(),
                    "set JWT audience and subject"
                );
                if let Some(DataSource {
                    auth:
                        DataSourceAuth::ServiceApp {
                            owner_token_env,
                            owner_oauth,
                            ..
                        },
                    ..
                }) = &listener.datasource
                {
                    ensure!(
                        owner_token_env.is_some() != owner_oauth.is_some(),
                        "configure exactly one Service App owner credential"
                    );
                }
                ensure!(
                    !listener.allow_unauthenticated_loopback,
                    "JWT and local bypass are mutually exclusive"
                );
            } else {
                ensure!(
                    listener.listen.ip().is_loopback() && listener.allow_unauthenticated_loopback,
                    "JWT required except in explicit loopback development mode"
                );
                ensure!(
                    listener.datasource.is_none(),
                    "managed datasource requires JWT configuration"
                );
            }

            let mut ids = std::collections::HashSet::new();
            let mut defaults = 0;
            for agent in self.agents.iter().filter(|agent| agent.supports(transport)) {
                ensure!(
                    !agent.id.trim().is_empty()
                        && agent.id.len() <= 512
                        && !agent.name.trim().is_empty(),
                    "invalid agent ID or name"
                );
                ensure!(ids.insert(&agent.id), "duplicate agent ID on {transport:?}");
                defaults += usize::from(agent.default);
            }
            ensure!(
                !ids.is_empty() && defaults <= 1,
                "configure at least one agent and at most one default on {transport:?}"
            );
        }
        if let (Some(grpc), Some(websocket)) = (&self.grpc, &self.websocket)
            && let (Some(a), Some(b)) = (&grpc.datasource, &websocket.datasource)
        {
            ensure!(
                a.id_env.is_none() || a.id_env != b.id_env,
                "use separate datasource IDs per transport"
            );
            ensure!(
                a.auth.credential_env() != b.auth.credential_env(),
                "use separate Webex Service Apps per transport"
            );
        }
        Ok(())
    }
}

impl DataSourceAuth {
    fn credential_env(&self) -> &str {
        match self {
            Self::Static { access_token_env } => access_token_env,
            Self::OauthRefresh { client_id_env, .. } | Self::ServiceApp { client_id_env, .. } => {
                client_id_env
            }
        }
    }
}

impl AgentConfig {
    pub fn supports(&self, transport: Transport) -> bool {
        self.transports.is_empty() || self.transports.contains(&transport)
    }
}

fn hello() -> String {
    "Hello".to_owned()
}
fn session_limit() -> usize {
    128
}
fn idle_seconds() -> u64 {
    300
}
fn speech_level() -> f32 {
    0.5
}
fn speech_silence() -> u32 {
    1000
}

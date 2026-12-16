use std::{net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::proto::DtmfDigits;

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
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
    #[serde(default)]
    pub lex_discovery: Vec<LexDiscoveryConfig>,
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
    #[serde(default)]
    pub input_handling: InputHandling,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputHandling {
    pub no_input_timeout_msec: Option<i32>,
    pub complete_timeout_msec: Option<i32>,
    pub incomplete_timeout_msec: Option<i32>,
    pub dtmf_input_length: Option<i32>,
    pub inter_digit_timeout_msec: Option<i32>,
    pub termchar: Option<String>,
}

impl InputHandling {
    fn validate(&self, transport: Transport) -> Result<()> {
        ensure!(
            [
                self.no_input_timeout_msec,
                self.complete_timeout_msec,
                self.incomplete_timeout_msec,
                self.inter_digit_timeout_msec,
            ]
            .into_iter()
            .flatten()
            .all(|timeout| timeout >= 0),
            "input handling timers must be nonnegative"
        );
        ensure!(
            transport == Transport::Grpc
                || (self.complete_timeout_msec.is_none() && self.incomplete_timeout_msec.is_none()),
            "complete and incomplete speech timers are only supported on gRPC"
        );
        ensure!(
            self.dtmf_input_length
                .is_none_or(|length| (1..=64).contains(&length)),
            "dtmf_input_length must be between 1 and 64"
        );
        ensure!(
            self.termchar
                .as_deref()
                .is_none_or(|digit| DtmfDigits::from_str_name(digit).is_some()),
            "invalid DTMF terminator"
        );
        Ok(())
    }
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
#[serde(deny_unknown_fields)]
pub struct LexDiscoveryConfig {
    pub region: String,
    pub locale: String,
    #[serde(default)]
    pub bot_names: Vec<String>,
    #[serde(default)]
    pub transports: Vec<Transport>,
    #[serde(default)]
    pub include_draft_alias: bool,
    #[serde(default = "hello")]
    pub initial_message: String,
    pub no_input_text: Option<String>,
    #[serde(default)]
    pub transfer_intents: Vec<String>,
    #[serde(default)]
    pub barge_in_enabled: bool,
}

impl LexDiscoveryConfig {
    pub(crate) fn supports(&self, transport: Transport) -> bool {
        self.transports.is_empty() || self.transports.contains(&transport)
    }
}

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderConfig {
    Local {
        audio_directory: PathBuf,
        #[serde(default)]
        echo_caller_audio: bool,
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
        #[serde(default)]
        turn: GecxTurnConfig,
        #[serde(default)]
        handoff: GecxHandoffConfig,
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
        #[serde(default)]
        barge_in_enabled: bool,
    },
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GecxHandoffConfig {
    pub transfer_metadata_keys: Vec<String>,
    pub transfer_reason_keywords: Vec<String>,
    pub transfer_reason_metadata_keys: Vec<String>,
}

impl Default for GecxHandoffConfig {
    fn default() -> Self {
        Self {
            transfer_metadata_keys: [
                "transfer",
                "transfer_to_agent",
                "transfer_to_human",
                "escalate",
                "escalation",
                "escalated",
                "session_escalated",
                "handoff",
                "human_handoff",
                "live_agent_handoff",
            ]
            .map(String::from)
            .into(),
            transfer_reason_keywords: [
                "transfer",
                "escalat",
                "human",
                "live agent",
                "live_agent",
                "handoff",
            ]
            .map(String::from)
            .into(),
            transfer_reason_metadata_keys: [
                "reason",
                "end_reason",
                "type",
                "status",
                "intent",
                "action",
                "outcome",
            ]
            .map(String::from)
            .into(),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GecxTurnConfig {
    pub input_audio_encoding: GecxInputEncoding,
    pub input_sample_rate_hertz: u32,
    pub barge_in_enabled: bool,
    pub enable_partial_responses: bool,
    pub input_preroll_ms: u32,
    pub input_holdback_ms: u32,
    pub input_pause_preroll_ms: u32,
    pub input_stream_chunk_ms: u32,
    pub input_queue_max_chunks: usize,
    pub input_queue_put_timeout_ms: u64,
    pub speech_end_grace_ms: u64,
    pub endpointing_silence_ms: u32,
    pub turn_response_timeout_seconds: u64,
    pub terminal_response_grace_seconds: u64,
    pub suppress_long_leading_audio: bool,
    pub output_leading_audio_min_ms: u32,
    pub output_speech_rms_threshold: u32,
    pub output_speech_start_frames: usize,
    pub output_speech_preroll_ms: u32,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GecxInputEncoding {
    Mulaw,
    Alaw,
    Linear16,
}

impl Default for GecxTurnConfig {
    fn default() -> Self {
        Self {
            input_audio_encoding: GecxInputEncoding::Mulaw,
            input_sample_rate_hertz: 8000,
            barge_in_enabled: false,
            enable_partial_responses: true,
            input_preroll_ms: 500,
            input_holdback_ms: 250,
            input_pause_preroll_ms: 250,
            input_stream_chunk_ms: 100,
            input_queue_max_chunks: 20,
            input_queue_put_timeout_ms: 50,
            speech_end_grace_ms: 1000,
            endpointing_silence_ms: 2000,
            turn_response_timeout_seconds: 30,
            terminal_response_grace_seconds: 3,
            suppress_long_leading_audio: true,
            output_leading_audio_min_ms: 5000,
            output_speech_rms_threshold: 200,
            output_speech_start_frames: 2,
            output_speech_preroll_ms: 100,
        }
    }
}

impl GecxTurnConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            (8000..=48000).contains(&self.input_sample_rate_hertz)
                && self.input_preroll_ms <= 2000
                && self.input_holdback_ms <= 500
                && self.input_pause_preroll_ms <= 1000
                && (20..=100).contains(&self.input_stream_chunk_ms)
                && (1..=200).contains(&self.input_queue_max_chunks)
                && self.input_queue_put_timeout_ms <= 1000
                && self.speech_end_grace_ms <= 5000
                && self.endpointing_silence_ms <= 5000
                && (1..=120).contains(&self.turn_response_timeout_seconds)
                && self.terminal_response_grace_seconds <= 10
                && (1000..=60000).contains(&self.output_leading_audio_min_ms)
                && (1..=4000).contains(&self.output_speech_rms_threshold)
                && (1..=10).contains(&self.output_speech_start_frames)
                && self.output_speech_preroll_ms <= 1000,
            "GECX turn settings are out of range"
        );
        Ok(())
    }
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
        for agent in &self.agents {
            if let ProviderConfig::Gecx { turn, handoff, .. } = &agent.provider {
                turn.validate()?;
                for patterns in [
                    &handoff.transfer_metadata_keys,
                    &handoff.transfer_reason_keywords,
                    &handoff.transfer_reason_metadata_keys,
                ] {
                    ensure!(
                        patterns.len() <= 64
                            && patterns
                                .iter()
                                .all(|pattern| !pattern.trim().is_empty() && pattern.len() <= 128),
                        "invalid GECX handoff patterns"
                    );
                }
            }
        }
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
            listener.input_handling.validate(transport)?;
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
                (!ids.is_empty()
                    || self
                        .lex_discovery
                        .iter()
                        .any(|config| config.supports(transport)))
                    && defaults <= 1,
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

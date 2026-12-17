use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, ensure};
use bytes::Bytes;
use prost_types::{Struct, Value, value::Kind};
use tokio::sync::{Notify, OwnedMutexGuard, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::{
    audio::{self, Resampler, VoiceActivity},
    config::{Config, Transport},
    proto::{
        DtmfDigits, DtmfInputConfig, InputHandlingConfig, InputSpeechTimers, OutputEvent, Prompt,
        TextContent, VirtualAgentInfo, VoiceVaInputMode, VoiceVaRequest, VoiceVaResponse,
        event_input::EventType as InputEvent, output_event::EventType, text_content::InputContent,
        voice_va_request::VoiceVaInputType as Input, voice_va_response::ResponseType,
    },
    providers::{Agent, Provider},
};

const QUEUE: usize = 16;

#[derive(Clone)]
pub struct Gateway(Arc<State>);

struct State {
    config: Config,
    agents: Vec<Arc<Agent>>,
    sessions: Mutex<HashMap<Key, Arc<Session>>>,
    capacity: Arc<Semaphore>,
    shutdown: CancellationToken,
    started: AtomicU64,
    failed: AtomicU64,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct Key {
    transport: Transport,
    org: String,
    conversation: String,
}

struct Session {
    agent: Arc<Agent>,
    input: mpsc::Sender<Input>,
    output: Arc<tokio::sync::Mutex<mpsc::Receiver<VoiceVaResponse>>>,
    continuation: Semaphore,
    handoff: Notify,
    cancel: CancellationToken,
}

pub struct Attachment {
    session: Arc<Session>,
    pub input: mpsc::Sender<Input>,
    pub output: OwnedMutexGuard<mpsc::Receiver<VoiceVaResponse>>,
    key: Key,
    preserve: bool,
}

impl Attachment {
    fn new(
        session: Arc<Session>,
        key: Key,
        output: OwnedMutexGuard<mpsc::Receiver<VoiceVaResponse>>,
    ) -> Self {
        Self {
            input: session.input.clone(),
            session,
            output,
            key,
            preserve: false,
        }
    }

    pub fn validate(&self, request: &VoiceVaRequest) -> Result<(), Status> {
        validate_input(request)?;
        // WxCC can omit IDs after the first message on a gRPC stream.
        let inherits_identity = self.key.transport == Transport::Grpc;
        if (self.key.org != request.customer_org_id
            && !(inherits_identity && request.customer_org_id.is_empty()))
            || (self.key.conversation != request.conversation_id
                && !(inherits_identity && request.conversation_id.is_empty()))
            || (!request.virtual_agent_id.is_empty()
                && request.virtual_agent_id != self.session.agent.config.id)
        {
            return Err(Status::invalid_argument(
                "request changed conversation identity",
            ));
        }
        Ok(())
    }

    pub fn preserve(&mut self) {
        self.preserve = true;
    }

    pub fn continuation_requested(&self) -> impl Future<Output = ()> + use<> {
        let session = self.session.clone();
        async move {
            while session.continuation.available_permits() != 0 {
                session.handoff.notified().await;
            }
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        if !self.preserve {
            self.session.cancel.cancel();
        }
    }
}

impl Gateway {
    pub async fn new(mut config: Config, shutdown: CancellationToken) -> Result<Self> {
        config.validate()?;
        let mut resources = crate::providers::Resources::default();
        if !config.lex_discovery.is_empty() {
            for discovery in std::mem::take(&mut config.lex_discovery) {
                config
                    .agents
                    .extend(resources.discover_lex(&discovery).await?);
            }
            config.validate()?;
        }
        let mut agents = Vec::with_capacity(config.agents.len());
        for config in &config.agents {
            agents.push(Arc::new(Agent::load(config.clone(), &mut resources).await?));
        }
        Ok(Self(Arc::new(State {
            capacity: Arc::new(Semaphore::new(config.max_sessions)),
            config,
            agents,
            sessions: Mutex::new(HashMap::new()),
            shutdown,
            started: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        })))
    }

    pub fn shutdown(&self) -> CancellationToken {
        self.0.shutdown.clone()
    }

    pub fn list(&self, transport: Transport) -> Vec<VirtualAgentInfo> {
        self.0
            .agents
            .iter()
            .filter(|agent| agent.config.supports(transport))
            .map(|agent| VirtualAgentInfo {
                virtual_agent_id: agent.config.id.clone(),
                virtual_agent_name: agent.config.name.clone(),
                is_default: agent.config.default,
                attributes: HashMap::from([("connector".into(), agent.provider.name().into())]),
            })
            .collect()
    }

    pub fn status(&self) -> serde_json::Value {
        serde_json::json!({
            "active_sessions": self.0.config.max_sessions - self.0.capacity.available_permits(),
            "sessions_started": self.0.started.load(Ordering::Relaxed),
            "session_failures": self.0.failed.load(Ordering::Relaxed)
        })
    }

    pub async fn attach(
        &self,
        request: &VoiceVaRequest,
        transport: Transport,
    ) -> Result<Attachment, Status> {
        if !valid_id(&request.customer_org_id) || !valid_id(&request.conversation_id) {
            return Err(Status::invalid_argument(
                "conversation identity is required",
            ));
        }
        validate_input(request)?;
        if self.0.shutdown.is_cancelled() {
            return Err(Status::unavailable("gateway is shutting down"));
        }
        let key = Key {
            transport,
            org: request.customer_org_id.clone(),
            conversation: request.conversation_id.clone(),
        };
        if is_start(request) {
            return self.start(key, request);
        }

        let session = self
            .0
            .sessions
            .lock()
            .expect("session registry")
            .get(&key)
            .cloned()
            .ok_or_else(|| Status::failed_precondition("SESSION_START is required"))?;
        if transport == Transport::Websocket {
            return Err(Status::already_exists("conversation already exists"));
        }
        if !request.virtual_agent_id.is_empty()
            && request.virtual_agent_id != session.agent.config.id
        {
            return Err(Status::invalid_argument(
                "request changed conversation identity",
            ));
        }
        // Only one continuation can wait for the current stream's output lease.
        let waiting = session
            .continuation
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("a continuation is already waiting"))?;
        let output = match session.output.clone().try_lock_owned() {
            Ok(output) => output,
            Err(_) => {
                session.handoff.notify_one();
                tokio::select! {
                    _ = session.cancel.cancelled() => {
                        return Err(Status::failed_precondition("conversation has ended"));
                    }
                    result = tokio::time::timeout(
                        Duration::from_secs(10), session.output.clone().lock_owned()
                    ) => result.map_err(|_| Status::deadline_exceeded("previous turn did not finish"))?,
                }
            }
        };
        drop(waiting);
        if session.cancel.is_cancelled() {
            return Err(Status::failed_precondition("conversation has ended"));
        }
        Ok(Attachment::new(session, key, output))
    }

    fn start(&self, key: Key, request: &VoiceVaRequest) -> Result<Attachment, Status> {
        let mut sessions = self.0.sessions.lock().expect("session registry");
        if sessions.contains_key(&key) {
            return Err(Status::already_exists("conversation already exists"));
        }
        let transport = key.transport;
        let agent = self
            .0
            .agents
            .iter()
            .filter(|agent| agent.config.supports(transport))
            .find(|agent| {
                if request.virtual_agent_id.is_empty() {
                    agent.config.default
                } else {
                    agent.config.id == request.virtual_agent_id
                }
            })
            .or_else(|| {
                request
                    .virtual_agent_id
                    .is_empty()
                    .then(|| {
                        self.0
                            .agents
                            .iter()
                            .find(|agent| agent.config.supports(transport))
                    })
                    .flatten()
            })
            .ok_or_else(|| Status::not_found("unknown virtual agent"))?
            .clone();
        let capacity = self
            .0
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("gateway session capacity reached"))?;
        let (input, input_rx) = mpsc::channel(QUEUE);
        let (output_tx, output) = mpsc::channel(QUEUE);
        let cancel = self.0.shutdown.child_token();
        let session = Arc::new(Session {
            agent: agent.clone(),
            input,
            output: Arc::new(tokio::sync::Mutex::new(output)),
            continuation: Semaphore::new(1),
            handoff: Notify::new(),
            cancel: cancel.clone(),
        });
        let output = session
            .output
            .clone()
            .try_lock_owned()
            .expect("new session");
        let attachment = Attachment::new(session.clone(), key.clone(), output);
        sessions.insert(key.clone(), session.clone());
        let session_sequence = self.0.started.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::info!(
            session_sequence,
            ?transport,
            provider = agent.provider.name(),
            "conversation started"
        );
        let gateway = self.clone();
        let io = Io::new(
            &self.0.config,
            transport,
            input_rx,
            output_tx,
            &agent.provider,
            session_sequence,
            request.conversation_id.clone(),
        );
        let allow_partial = request.allow_partial_responses;
        tokio::spawn(async move {
            let mut io = io;
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => Ok(()),
                result = agent.provider.run(&mut io, allow_partial) => result,
            };
            if result.is_err() {
                gateway.0.failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    session_sequence,
                    provider = agent.provider.name(),
                    stage = "conversation",
                    "provider session failed"
                );
                let _ = io.respond(terminal(EventType::SessionEnd, None)).await;
            }
            drop(io);
            let mut sessions = gateway.0.sessions.lock().expect("session registry");
            if sessions
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                sessions.remove(&key);
            }
            drop(capacity);
        });
        Ok(attachment)
    }
}

fn validate_input(request: &VoiceVaRequest) -> Result<(), Status> {
    if request.virtual_agent_id.len() > 512 || request.vendor_specific_config.len() > 16384 {
        return Err(Status::invalid_argument("invalid conversation fields"));
    }
    match request.voice_va_input_type.as_ref() {
        Some(Input::EventInput(event))
            if InputEvent::try_from(event.event_type).is_ok() && event.name.len() <= 256 =>
        {
            Ok(())
        }
        Some(Input::DtmfInput(input))
            if (1..=64).contains(&input.dtmf_events.len())
                && input
                    .dtmf_events
                    .iter()
                    .all(|digit| (0..=16).contains(digit)) =>
        {
            Ok(())
        }
        Some(Input::AudioInput(frame))
            if frame.caller_audio.len() <= audio::MAX_FRAME
                && (8000..=48000).contains(&frame.sample_rate_hertz)
                && (1..=3).contains(&frame.encoding)
                && (frame.encoding != 1 || frame.caller_audio.len().is_multiple_of(2)) =>
        {
            Ok(())
        }
        _ => Err(Status::invalid_argument("invalid caller input")),
    }
}

pub fn valid_id(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 512
}

pub fn is_start(request: &VoiceVaRequest) -> bool {
    matches!(&request.voice_va_input_type,
        Some(Input::EventInput(event)) if event.event_type() == InputEvent::SessionStart)
}

pub fn is_terminal(response: &VoiceVaResponse) -> bool {
    response.output_events.iter().any(|event| {
        matches!(
            event.event_type(),
            EventType::SessionEnd | EventType::TransferToAgent
        )
    })
}

pub fn digits(input: &[i32]) -> String {
    input
        .iter()
        .filter_map(|digit| {
            usize::try_from(*digit)
                .ok()
                .and_then(|digit| b" 1234567890ABCD*#".get(digit))
                .copied()
                .filter(|digit| *digit != b' ')
                .map(char::from)
        })
        .collect()
}

pub(crate) struct Io {
    pub input: mpsc::Receiver<Input>,
    output: mpsc::Sender<VoiceVaResponse>,
    pub idle: Duration,
    pub transport: Transport,
    pub vad: VoiceActivity,
    resampler: Option<(u32, Resampler)>,
    mode: VoiceVaInputMode,
    input_handling: InputHandlingConfig,
    pub locale: String,
    pub conversation_id: String,
    streaming_prompt: bool,
    session_sequence: u64,
    started_at: tokio::time::Instant,
    sent_audio: bool,
}

impl Io {
    pub(crate) fn new(
        config: &Config,
        transport: Transport,
        input: mpsc::Receiver<Input>,
        output: mpsc::Sender<VoiceVaResponse>,
        provider: &Provider,
        session_sequence: u64,
        conversation_id: String,
    ) -> Self {
        let lex = matches!(provider, Provider::Lex(_));
        let long_dtmf_timeout = lex
            || (matches!(provider, Provider::Local { .. }) && transport == Transport::Websocket);
        let (listener, default_no_input) = match transport {
            Transport::Grpc => (&config.grpc, config.no_input_timeout_msec),
            Transport::Websocket => (&config.websocket, 30_000),
        };
        let settings = listener
            .as_ref()
            .map(|listener| listener.input_handling.clone())
            .unwrap_or_default();
        let input_handling = InputHandlingConfig {
            dtmf_config: Some(DtmfInputConfig {
                inter_digit_timeout_msec: settings
                    .inter_digit_timeout_msec
                    .unwrap_or(if long_dtmf_timeout { 5000 } else { 3000 }),
                termchar: settings
                    .termchar
                    .as_deref()
                    .and_then(DtmfDigits::from_str_name)
                    .unwrap_or(DtmfDigits::DtmfDigitPound) as i32,
                dtmf_input_length: settings
                    .dtmf_input_length
                    .unwrap_or(if lex { 10 } else { 1 }),
            }),
            speech_timers: Some(InputSpeechTimers {
                max_speech_timeout_msec: 0,
                complete_timeout_msec: settings.complete_timeout_msec.unwrap_or(5000),
                incomplete_timeout_msec: settings.incomplete_timeout_msec.unwrap_or(0),
                no_input_timeout_msec: settings.no_input_timeout_msec.unwrap_or(default_no_input),
            }),
        };
        Self {
            input,
            output,
            transport,
            idle: Duration::from_secs(config.idle_seconds),
            vad: VoiceActivity::new(config.speech_threshold, config.end_silence_ms),
            resampler: None,
            mode: VoiceVaInputMode::InputVoiceDtmf,
            input_handling,
            locale: "en-US".into(),
            conversation_id,
            streaming_prompt: false,
            session_sequence,
            started_at: tokio::time::Instant::now(),
            sent_audio: false,
        }
    }

    pub async fn next(&mut self) -> Result<Input> {
        match tokio::time::timeout(self.idle, self.input.recv()).await {
            Ok(Some(input)) => {
                if matches!(&input, Input::EventInput(event) if event.event_type() == InputEvent::NoInput)
                {
                    tracing::info!(
                        session_sequence = self.session_sequence,
                        "caller no-input event"
                    );
                }
                Ok(input)
            }
            _ => Ok(Input::EventInput(crate::proto::EventInput {
                event_type: InputEvent::SessionEnd as i32,
                ..Default::default()
            })),
        }
    }

    pub fn normalize(&mut self, frame: &crate::proto::VoiceInput) -> Result<Vec<i16>> {
        let (rate, samples) = audio::decode(frame)?;
        if !frame.language_code.is_empty() {
            self.locale = frame.language_code.clone();
        }
        let (source, converter) = self
            .resampler
            .get_or_insert_with(|| (rate, Resampler::new(rate, audio::RATE)));
        if *source != rate {
            *source = rate;
            *converter = Resampler::new(rate, audio::RATE);
        }
        Ok(converter.process(samples))
    }

    pub async fn respond(&mut self, mut response: VoiceVaResponse) -> Result<()> {
        let terminal = is_terminal(&response);
        let first_audio = !self.sent_audio
            && response
                .prompts
                .iter()
                .any(|prompt| !prompt.audio_content.is_empty());
        let terminal_event = terminal
            .then(|| {
                response
                    .output_events
                    .iter()
                    .find(|event| {
                        matches!(
                            event.event_type(),
                            EventType::SessionEnd | EventType::TransferToAgent
                        )
                    })
                    .map(|event| event.event_type().as_str_name())
            })
            .flatten();
        let session_end = response
            .output_events
            .iter()
            .any(|event| event.event_type() == EventType::SessionEnd);
        if !session_end {
            response.input_mode = self.mode as i32;
            let mut input_handling = self.input_handling;
            if terminal && let Some(timers) = input_handling.speech_timers.as_mut() {
                timers.no_input_timeout_msec = 0;
            }
            response.input_handling_config = Some(input_handling);
        }
        if response.response_type() == ResponseType::Chunk {
            self.streaming_prompt |= response
                .prompts
                .iter()
                .any(|prompt| !prompt.audio_content.is_empty());
        }
        if response.response_type() == ResponseType::Final && self.streaming_prompt {
            self.streaming_prompt = false;
            if self.transport == Transport::Websocket && response.prompts.is_empty() {
                response.prompts.push(Prompt::default());
            }
        }
        tokio::time::timeout(Duration::from_secs(2), self.output.send(response)).await??;
        if first_audio {
            self.sent_audio = true;
            tracing::info!(
                session_sequence = self.session_sequence,
                elapsed_ms = self.started_at.elapsed().as_millis() as u64,
                "queued first prompt audio"
            );
        }
        if let Some(event) = terminal_event {
            tracing::info!(
                session_sequence = self.session_sequence,
                event,
                "queued terminal response"
            );
        }
        Ok(())
    }

    pub async fn event(&mut self, event: EventType) -> Result<()> {
        if event == EventType::StartOfInput
            && self.streaming_prompt
            && self.transport == Transport::Websocket
        {
            self.respond(VoiceVaResponse::default()).await?;
        }
        let response = VoiceVaResponse {
            response_type: ResponseType::Partial as i32,
            output_events: vec![output_event(event)],
            ..Default::default()
        };
        self.respond(response).await
    }

    pub async fn chunk(&mut self, raw: Bytes, barge_in: bool) -> Result<()> {
        let mut raw = raw;
        if self.transport == Transport::Websocket && !raw.is_empty() && raw.len() < 100 {
            let mut padded = raw.to_vec();
            padded.resize(100, 255);
            raw = padded.into();
        }
        let mut offset = 0;
        while offset < raw.len() {
            let minimum_tail = if self.transport == Transport::Websocket {
                320
            } else {
                100
            };
            let end = if raw.len() - offset < 1600 + minimum_tail {
                raw.len()
            } else {
                offset + 1600
            };
            self.respond(VoiceVaResponse {
                response_type: ResponseType::Chunk as i32,
                prompts: vec![Prompt {
                    audio_content: raw.slice(offset..end),
                    is_barge_in_enabled: barge_in,
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await?;
            offset = end;
        }
        Ok(())
    }

    pub async fn prompt(&mut self, raw: Bytes, text: &str, event: Option<EventType>) -> Result<()> {
        let mut response =
            event.map_or_else(VoiceVaResponse::default, |event| terminal(event, None));
        if self.transport == Transport::Websocket && !raw.is_empty() {
            self.chunk(raw, event.is_none()).await?;
        } else if !raw.is_empty() || !text.is_empty() {
            response.prompts.push(Prompt {
                text: text.into(),
                audio_content: if raw.is_empty() {
                    raw
                } else {
                    audio::wav_mulaw(&raw)
                },
                is_barge_in_enabled: event.is_none(),
                ..Default::default()
            });
        }
        self.respond(response).await
    }
}

fn output_event(event: EventType) -> OutputEvent {
    OutputEvent {
        event_type: event as i32,
        name: match event {
            EventType::TransferToAgent => "transfer_requested",
            EventType::SessionEnd => "session_ended",
            _ => event.as_str_name(),
        }
        .into(),
        metadata: None,
    }
}

fn member<'a>(structure: &'a Struct, key: &str) -> Option<&'a Kind> {
    structure.fields.get(key)?.kind.as_ref()
}

/// Release only the fields consumed by the handoff flow.
pub(crate) fn terminal(event: EventType, handoff: Option<&Struct>) -> VoiceVaResponse {
    let mut output = output_event(event);
    let mut content = None;
    if event == EventType::TransferToAgent
        && let Some(handoff) = handoff
    {
        let params = match member(handoff, "params") {
            Some(Kind::StructValue(value)) => Some(value),
            _ => None,
        };
        let mut metadata = Struct::default();
        for field in ["summary", "routing_hint"] {
            let raw = match member(handoff, field) {
                Some(value @ Kind::StringValue(_)) => Some(value),
                _ => params.and_then(|params| member(params, field)),
            };
            if let Some(Kind::StringValue(raw)) = raw {
                let raw = raw.trim();
                let valid = match field {
                    "summary" => !raw.is_empty() && raw.len() <= 16384,
                    _ => {
                        raw.len() <= 64
                            && raw.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                            && raw
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                    }
                };
                if valid {
                    metadata.fields.insert(
                        field.into(),
                        Value {
                            kind: Some(Kind::StringValue(raw.into())),
                        },
                    );
                    if field == "summary" {
                        content = Some(TextContent {
                            input_content: Some(InputContent::Text(raw.into())),
                            language_code: "en-US".into(),
                        });
                    }
                }
            }
        }
        if !metadata.fields.is_empty() {
            output.metadata = Some(metadata);
        }
    }
    VoiceVaResponse {
        output_events: vec![output],
        session_summary: content,
        ..Default::default()
    }
}

pub(crate) fn validate_first(input: Input) -> Result<()> {
    ensure!(
        matches!(input, Input::EventInput(event) if event.event_type() == InputEvent::SessionStart),
        "expected session start"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_audio_honors_input_settings_and_loops_back_on_both_transports() {
        use crate::config::ProviderConfig;
        use crate::proto::{EventInput, VoiceInput, voice_input::VoiceEncoding};

        let mut config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
        let grpc = &mut config.grpc.as_mut().unwrap().input_handling;
        grpc.complete_timeout_msec = Some(4200);
        grpc.incomplete_timeout_msec = Some(2300);
        grpc.termchar = Some("DTMF_DIGIT_STAR".into());
        let websocket = &mut config.websocket.as_mut().unwrap().input_handling;
        websocket.no_input_timeout_msec = Some(7000);
        websocket.dtmf_input_length = Some(3);
        websocket.inter_digit_timeout_msec = Some(1500);
        let ProviderConfig::Local {
            echo_caller_audio, ..
        } = &mut config.agents[0].provider
        else {
            panic!("expected a local agent");
        };
        *echo_caller_audio = true;
        let gateway = Gateway::new(config, CancellationToken::new())
            .await
            .unwrap();
        let speech = audio::load_prompt(std::path::Path::new("audio/welcome.wav")).unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            for transport in [Transport::Grpc, Transport::Websocket] {
                let start = Input::EventInput(EventInput {
                    event_type: InputEvent::SessionStart as i32,
                    ..Default::default()
                });
                let request = VoiceVaRequest {
                    customer_org_id: "org".into(),
                    conversation_id: "local-audio".into(),
                    voice_va_input_type: Some(start.clone()),
                    ..Default::default()
                };
                let mut session = gateway.attach(&request, transport).await.unwrap();
                session.input.send(start).await.unwrap();
                let greeting = session.output.recv().await.unwrap();
                let controls = greeting.input_handling_config.unwrap();
                let timers = controls.speech_timers.unwrap();
                let dtmf = controls.dtmf_config.unwrap();
                if transport == Transport::Grpc {
                    assert_eq!(timers.no_input_timeout_msec, 5000);
                    assert_eq!(timers.complete_timeout_msec, 4200);
                    assert_eq!(timers.incomplete_timeout_msec, 2300);
                    assert_eq!(dtmf.termchar(), DtmfDigits::DtmfDigitStar);
                } else {
                    let wire = crate::websocket::payload(greeting.clone());
                    assert_eq!(
                        wire["input_handling_config"]["speech_timers"]["no_input_timeout_msec"],
                        7000
                    );
                    assert_eq!(dtmf.dtmf_input_length, 3);
                    assert_eq!(dtmf.inter_digit_timeout_msec, 1500);
                }
                if greeting.response_type() != ResponseType::Final {
                    while session.output.recv().await.unwrap().response_type()
                        != ResponseType::Final
                    {}
                }

                let custom = Input::EventInput(EventInput {
                    event_type: InputEvent::CustomEvent as i32,
                    name: "repeat_welcome".into(),
                    ..Default::default()
                });
                if transport == Transport::Grpc {
                    session.preserve();
                    drop(session);
                    session = gateway
                        .attach(
                            &VoiceVaRequest {
                                voice_va_input_type: Some(custom.clone()),
                                ..request
                            },
                            transport,
                        )
                        .await
                        .unwrap();
                }
                session.input.send(custom).await.unwrap();
                assert!(
                    !session.output.recv().await.unwrap().prompts[0]
                        .audio_content
                        .is_empty()
                );
                if transport == Transport::Websocket {
                    while session.output.recv().await.unwrap().response_type()
                        != ResponseType::Final
                    {}
                }

                session
                    .input
                    .send(Input::AudioInput(VoiceInput {
                        caller_audio: speech.clone(),
                        encoding: VoiceEncoding::MulawFormat as i32,
                        sample_rate_hertz: audio::RATE as i32,
                        is_single_utterance: true,
                        ..Default::default()
                    }))
                    .await
                    .unwrap();
                assert_eq!(
                    session.output.recv().await.unwrap().output_events[0].event_type(),
                    EventType::StartOfInput
                );
                assert_eq!(
                    session.output.recv().await.unwrap().output_events[0].event_type(),
                    EventType::EndOfInput
                );
                let reply = session.output.recv().await.unwrap();
                let audio = &reply.prompts[0].audio_content;
                assert!(!audio.is_empty());
                assert_eq!(audio.starts_with(b"RIFF"), transport == Transport::Grpc);
                assert_eq!(
                    reply.response_type() == ResponseType::Final,
                    transport == Transport::Grpc
                );
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn handoff_preserves_only_supported_fields() {
        let fields = serde_json::json!({
            "session_escalated": true,
            "private": "internal data",
            "params": {"summary": "  Needs help with billing  ", "routing_hint": "billing_specialist"}
        });
        let data = crate::websocket::to_struct(fields.as_object().unwrap().clone());
        let response = terminal(EventType::TransferToAgent, Some(&data));
        let metadata = response.output_events[0].metadata.as_ref().unwrap();
        assert_eq!(metadata.fields.len(), 2);
        assert_eq!(
            member(metadata, "summary"),
            Some(&Kind::StringValue("Needs help with billing".into()))
        );
        assert_eq!(
            member(metadata, "routing_hint"),
            Some(&Kind::StringValue("billing_specialist".into()))
        );
        assert_eq!(
            response.session_summary.unwrap().input_content,
            Some(InputContent::Text("Needs help with billing".into()))
        );
        assert!(
            terminal(EventType::SessionEnd, Some(&data)).output_events[0]
                .metadata
                .is_none()
        );
    }
}

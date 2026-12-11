use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::{
    AudioEncoding, BidiSessionClientMessage, BidiSessionServerMessage, EndSession, Event,
    InputAudioConfig, OutputAudioConfig, SessionConfig, SessionInput,
    bidi_session_client_message::MessageType as ClientMessage,
    bidi_session_server_message::MessageType as ServerMessage, session_input::InputType as Media,
    session_output::OutputType, session_service_client::SessionServiceClient,
};
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    audio::{self, Resampler},
    config::{GecxHandoffConfig, GecxInputEncoding, GecxTurnConfig, ProviderConfig, Transport},
    proto::{
        Prompt, VoiceVaResponse, event_input::EventType as InputEvent, output_event::EventType,
        voice_input::VoiceEncoding, voice_va_request::VoiceVaInputType as Input,
    },
    session::{Io, digits, terminal},
};

use super::{
    Resources,
    gecx_audio::{LeadingAudio, retain_tail},
    gecx_socket,
};

pub(crate) struct Gecx {
    auth: std::sync::Arc<dyn gcp_auth::TokenProvider>,
    channel: Channel,
    websocket_url: Option<String>,
    app: String,
    deployment: String,
    entry_agent: String,
    location: String,
    session: SessionOptions,
}

struct SessionOptions {
    initial_message: String,
    no_input_event: Option<String>,
    output_linear24k: bool,
    turn: GecxTurnConfig,
    handoff: GecxHandoffConfig,
}

impl Gecx {
    pub(super) async fn load(config: &ProviderConfig, resources: &mut Resources) -> Result<Self> {
        let ProviderConfig::Gecx {
            app,
            deployment,
            entry_agent,
            initial_message,
            no_input_event,
            output_linear24k,
            provider_transport,
            turn,
            handoff,
        } = config
        else {
            unreachable!("provider dispatch");
        };
        turn.validate()?;
        let segments: Vec<_> = app.split('/').collect();
        let ["projects", project, "locations", location, "apps", app_id] = segments.as_slice()
        else {
            bail!("GECX app must be projects/PROJECT/locations/LOCATION/apps/APP");
        };
        ensure!(
            [project, location, app_id]
                .into_iter()
                .all(|segment| !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')),
            "invalid GECX resource name"
        );
        ensure!(
            !location.is_empty()
                && location.len() <= 63
                && !location.starts_with('-')
                && location
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid GECX location"
        );
        let websocket_url = (*provider_transport == Some(Transport::Websocket)).then(|| format!(
            "wss://ces.googleapis.com/ws/google.cloud.ces.v1.SessionService/BidiRunSession/locations/{location}"));
        let hostname = if *location == "global" {
            "ces.googleapis.com".to_owned()
        } else {
            format!("ces.{location}.rep.googleapis.com")
        };
        let channel = if let Some(channel) = resources.google_channels.get(&hostname) {
            channel.clone()
        } else {
            let channel = Endpoint::from_shared(format!("https://{hostname}"))?
                .tls_config(ClientTlsConfig::new().with_webpki_roots())?
                .connect_timeout(Duration::from_secs(8))
                .http2_keep_alive_interval(Duration::from_secs(30))
                .connect_lazy();
            resources.google_channels.insert(hostname, channel.clone());
            channel
        };
        if resources.google_auth.is_none() {
            resources.google_auth = Some(
                gcp_auth::provider()
                    .await
                    .context("load GECX Application Default Credentials")?,
            );
        }
        let resource = |value: &Option<String>, collection: &str| -> Result<String> {
            let Some(value) = value else {
                return Ok(String::new());
            };
            let prefix = format!("{app}/{collection}/");
            let id = value.strip_prefix(&prefix).unwrap_or(value);
            ensure!(
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
                "invalid GECX {collection} resource"
            );
            Ok(format!("{prefix}{id}"))
        };
        Ok(Self {
            auth: resources
                .google_auth
                .as_ref()
                .expect("ADC initialized")
                .clone(),
            channel,
            app: app.clone(),
            websocket_url,
            deployment: resource(deployment, "deployments")?,
            entry_agent: resource(entry_agent, "agents")?,
            location: (*location).into(),
            session: SessionOptions {
                initial_message: initial_message.clone(),
                no_input_event: no_input_event.clone(),
                output_linear24k: *output_linear24k,
                turn: turn.clone(),
                handoff: handoff.clone(),
            },
        })
    }

    pub(super) async fn run(&self, io: &mut Io, allow_partial: bool) -> Result<()> {
        let token = tokio::time::timeout(
            Duration::from_secs(10),
            self.auth
                .token(&["https://www.googleapis.com/auth/cloud-platform"]),
        )
        .await??;
        let turn = &self.session.turn;
        let (tx, rx) = mpsc::channel(turn.input_queue_max_chunks);
        let (encoding, rate) = self.session.output_format();
        let config = BidiSessionClientMessage {
            message_type: Some(ClientMessage::Config(SessionConfig {
                session: format!("{}/sessions/{}", self.app, uuid::Uuid::new_v4().simple()),
                deployment: self.deployment.clone(),
                entry_agent: self.entry_agent.clone(),
                enable_text_streaming: allow_partial && turn.enable_partial_responses,
                input_audio_config: Some(InputAudioConfig {
                    audio_encoding: input_formats(turn.input_audio_encoding).0 as i32,
                    sample_rate_hertz: turn.input_sample_rate_hertz as i32,
                    ..Default::default()
                }),
                output_audio_config: Some(OutputAudioConfig {
                    audio_encoding: encoding as i32,
                    sample_rate_hertz: rate as i32,
                }),
                ..Default::default()
            })),
        };
        let initial = (!self.session.initial_message.is_empty())
            .then(|| media(Media::Text(self.session.initial_message.clone())));
        let outgoing = tokio_stream::iter([Some(config), initial].into_iter().flatten())
            .chain(ReceiverStream::new(rx));
        let provider = if let Some(url) = &self.websocket_url {
            Incoming::Websocket(Box::new(
                gecx_socket::open(url, token.as_str(), outgoing).await?,
            ))
        } else {
            let mut request = Request::new(outgoing);
            let mut authorization: tonic::metadata::MetadataValue<_> =
                format!("Bearer {}", token.as_str()).parse()?;
            authorization.set_sensitive(true);
            request
                .metadata_mut()
                .insert("authorization", authorization);
            request.metadata_mut().insert(
                "x-goog-request-params",
                format!("location={}", self.location).parse()?,
            );
            let mut client = SessionServiceClient::new(self.channel.clone())
                .max_decoding_message_size(256 * 1024);
            let rpc =
                tokio::time::timeout(Duration::from_secs(15), client.bidi_run_session(request))
                    .await??
                    .into_inner();
            Incoming::Grpc(Box::new(rpc))
        };
        self.session.relay(io, tx, provider).await
    }
}

impl SessionOptions {
    fn output_format(&self) -> (AudioEncoding, u32) {
        if self.output_linear24k {
            (AudioEncoding::Linear16, 24000)
        } else {
            (AudioEncoding::Mulaw, 8000)
        }
    }

    async fn relay(
        &self,
        io: &mut Io,
        tx: mpsc::Sender<BidiSessionClientMessage>,
        mut provider: Incoming,
    ) -> Result<()> {
        let turn = &self.turn;
        let (_, rate) = self.output_format();
        let (_, input_encoding, width, silence) = input_formats(turn.input_audio_encoding);
        let input_rate = turn.input_sample_rate_hertz;
        let bytes_for = |ms| (input_rate * ms / 1000) as usize * width;
        let mut provider_input_resampler: Option<(u32, Resampler)> = None;
        if self.initial_message.is_empty() {
            io.respond(Default::default()).await?;
        }
        let mut resampler = Resampler::new(rate, audio::RATE);
        let mut pending = None;
        let mut awaiting_recognition = false;
        let mut speech_open = false;
        let mut speech_paused = false;
        let mut buffered_input = Vec::new();
        let mut resume_input = Vec::new();
        let mut caller_owned_output = !self.initial_message.is_empty();
        let mut collecting_digits = false;
        let mut text = String::new();
        let mut linear_tail = None;
        let mut streamed_audio = false;
        let mut leading = LeadingAudio::new(turn);
        let mut idle = Box::pin(tokio::time::sleep(io.idle));
        let mut speech_end = Box::pin(tokio::time::sleep(Duration::ZERO));
        let timeout = Duration::from_secs(turn.turn_response_timeout_seconds);
        let mut waiting_for_reply = !self.initial_message.is_empty();
        let mut reply_deadline = Box::pin(tokio::time::sleep(timeout));
        let mut waiting_for_terminal = false;
        let mut terminal_deadline = Box::pin(tokio::time::sleep(Duration::ZERO));
        let queue_timeout = Duration::from_millis(turn.input_queue_put_timeout_ms);
        let mut queue_deadline = tokio::time::Instant::now();
        loop {
            tokio::select! {
                _ = &mut idle => break,
                _ = &mut reply_deadline, if waiting_for_reply => bail!("CES response timed out"),
                _ = &mut terminal_deadline, if waiting_for_terminal => {
                    waiting_for_terminal = false;
                    finish_turn(io, &mut text, &mut streamed_audio).await?;
                    caller_owned_output = false;
                }
                _ = &mut speech_end, if speech_paused && pending.is_none() => {
                    speech_paused = false;
                    speech_open = false;
                    awaiting_recognition = false;
                    pending = endpoint_audio(&mut buffered_input, bytes_for(turn.endpointing_silence_ms), silence);
                    queue_deadline = tokio::time::Instant::now() + queue_timeout;
                    buffered_input = std::mem::take(&mut resume_input);
                    retain_tail(&mut buffered_input, bytes_for(turn.input_preroll_ms));
                    io.event(EventType::EndOfInput).await?;
                    waiting_for_reply = true;
                    reply_deadline.as_mut().reset(tokio::time::Instant::now() + timeout);
                }
                permit = tokio::time::timeout_at(queue_deadline, tx.reserve()), if pending.is_some() => {
                    let permit = permit.context("CES input queue is full")??;
                    let input = match pending.as_mut().expect("pending CES input") {
                        Media::Audio(raw) if raw.len() > bytes_for(turn.input_stream_chunk_ms) => {
                            Media::Audio(raw.split_to(bytes_for(turn.input_stream_chunk_ms)))
                        }
                        _ => pending.take().expect("pending CES input"),
                    };
                    permit.send(media(input));
                    queue_deadline = tokio::time::Instant::now() + queue_timeout;
                }
                input = io.input.recv(), if pending.is_none() => {
                    let Some(input) = input else { break };
                    idle.as_mut().reset(tokio::time::Instant::now() + io.idle);
                    let input = match input {
                        Input::AudioInput(frame) => {
                            if frame.caller_audio.is_empty() || collecting_digits { continue; }
                            let normalized = io.normalize(&frame)?;
                            let (start, mut end) = io.vad.observe(&normalized)?;
                            end |= frame.is_single_utterance && io.vad.end();
                            let raw = if frame.sample_rate_hertz == input_rate as i32 && frame.encoding() == input_encoding {
                                frame.caller_audio
                            } else {
                                let samples = if input_rate == audio::RATE {
                                    normalized
                                } else {
                                    let (source, decoded) = audio::decode(&frame)?;
                                    let (last_source, resampler) = provider_input_resampler.get_or_insert_with(|| (source, Resampler::new(source, input_rate)));
                                    if *last_source != source {
                                        *last_source = source;
                                        *resampler = Resampler::new(source, input_rate);
                                    }
                                    resampler.process(decoded)
                                };
                                match turn.input_audio_encoding {
                                    GecxInputEncoding::Mulaw => samples.into_iter().map(audio::to_mulaw).collect(),
                                    GecxInputEncoding::Alaw => samples.into_iter().map(audio::to_alaw).collect(),
                                    GecxInputEncoding::Linear16 => samples.into_iter().flat_map(i16::to_le_bytes).collect(),
                                }
                            };
                            if start {
                                text.clear();
                                waiting_for_terminal = false;
                                streamed_audio = false;
                                leading.reset();
                                linear_tail = None;
                                resampler = Resampler::new(rate, audio::RATE);
                                caller_owned_output = true;
                                if !speech_open {
                                    io.event(EventType::StartOfInput).await?;
                                }
                                if speech_paused {
                                    buffered_input = std::mem::take(&mut resume_input);
                                    speech_paused = false;
                                }
                                speech_open = true;
                                awaiting_recognition = true;
                                waiting_for_reply = false;
                            }
                            if speech_paused {
                                resume_input.extend(&raw);
                                retain_tail(&mut resume_input, bytes_for(turn.input_pause_preroll_ms));
                                continue;
                            }
                            buffered_input.extend(&raw);
                            if !speech_open {
                                retain_tail(&mut buffered_input, bytes_for(turn.input_preroll_ms));
                                continue;
                            }
                            if end {
                                let grace = if frame.is_single_utterance { 0 } else { turn.speech_end_grace_ms };
                                speech_paused = true;
                                speech_end.as_mut().reset(tokio::time::Instant::now() + Duration::from_millis(grace));
                                continue;
                            }
                            let send_bytes = buffered_input.len().saturating_sub(bytes_for(turn.input_holdback_ms));
                            (send_bytes != 0).then(|| Media::Audio(buffered_input.drain(..send_bytes).collect()))
                        }
                        Input::DtmfInput(input) => {
                            collecting_digits = false;
                            clear_input(&mut buffered_input, &mut resume_input, &mut speech_open, &mut speech_paused);
                            io.vad.end();
                            awaiting_recognition = false;
                            caller_owned_output = true;
                            Some(Media::Dtmf(digits(&input.dtmf_events)))
                        }
                        Input::EventInput(event) => match event.event_type() {
                            InputEvent::SessionEnd => break,
                            InputEvent::StartOfDtmf => {
                                collecting_digits = true;
                                clear_input(&mut buffered_input, &mut resume_input, &mut speech_open, &mut speech_paused);
                                io.vad.end();
                                None
                            }
                            InputEvent::NoInput => {
                                collecting_digits = false;
                                awaiting_recognition = false;
                                caller_owned_output = false;
                                if self.no_input_event.is_none() {
                                    io.respond(VoiceVaResponse {
                                        output_events: vec![crate::proto::OutputEvent {
                                            event_type: EventType::NoInput as i32,
                                            name: "NO_INPUT".into(), ..Default::default()
                                        }], ..Default::default()
                                    }).await?;
                                }
                                self.no_input_event.as_ref().map(|event| Media::Event(Event { event: event.clone() }))
                            }
                            InputEvent::CustomEvent if !event.name.is_empty() => {
                                caller_owned_output = true;
                                awaiting_recognition = false;
                                Some(Media::Event(Event { event: event.name }))
                            }
                            _ => None,
                        }
                    };
                    if input.as_ref().is_some_and(|input| !matches!(input, Media::Audio(_))) {
                        waiting_for_reply = true;
                        waiting_for_terminal = false;
                        text.clear();
                        leading.reset();
                        streamed_audio = false;
                        reply_deadline.as_mut().reset(tokio::time::Instant::now() + timeout);
                    }
                    pending = input;
                    queue_deadline = tokio::time::Instant::now() + queue_timeout;
                }
                output = provider.message() => {
                    let Some(output) = output? else { break };
                    idle.as_mut().reset(tokio::time::Instant::now() + io.idle);
                    match output.message_type {
                        Some(ServerMessage::RecognitionResult(result)) if !result.transcript.trim().is_empty() => {
                            awaiting_recognition = false;
                        }
                        Some(ServerMessage::InterruptionSignal(signal)) if signal.barge_in => {
                            text.clear();
                            streamed_audio = false;
                            linear_tail = None;
                            resampler = Resampler::new(rate, audio::RATE);
                            leading.reset();
                        }
                        Some(ServerMessage::EndSession(end)) => return io.respond(end_response(&end, &self.handoff)).await,
                        Some(ServerMessage::GoAway(_)) => break,
                        Some(ServerMessage::SessionOutput(output)) => {
                            let mut completed = output.turn_completed;
                            match output.output_type {
                                Some(OutputType::EndSession(end)) => return io.respond(end_response(&end, &self.handoff)).await,
                                media if !awaiting_recognition => {
                                    match media {
                                        Some(OutputType::Audio(raw)) => {
                                            let raw = if self.output_linear24k {
                                                let mut input = Vec::with_capacity(raw.len() + 1);
                                                input.extend(linear_tail.take());
                                                input.extend_from_slice(&raw);
                                                if !input.len().is_multiple_of(2) { linear_tail = input.pop(); }
                                                resampler.process(audio::linear_samples(&input)).into_iter().map(audio::to_mulaw).collect()
                                            } else { raw };
                                            let raw = leading.filter(raw);
                                            streamed_audio |= !raw.is_empty();
                                            let barge_in = turn.barge_in_enabled && !caller_owned_output;
                                            io.chunk(raw, barge_in).await?;
                                        }
                                        Some(OutputType::Text(part)) => {
                                            if text.len().saturating_add(part.len()) <= 16384 { text.push_str(&part); }
                                        }
                                        _ => {}
                                    }
                                }
                                _ => completed = false,
                            }
                            if completed {
                                if speech_open {
                                    io.event(EventType::EndOfInput).await?;
                                    io.vad.end();
                                    clear_input(&mut buffered_input, &mut resume_input, &mut speech_open, &mut speech_paused);
                                }
                                awaiting_recognition = false;
                                linear_tail = None;
                                leading.reset();
                                waiting_for_reply = false;
                                if caller_owned_output && (text.is_empty() && !streamed_audio || terminal_cue(&text)) && turn.terminal_response_grace_seconds != 0 {
                                    if !waiting_for_terminal {
                                        waiting_for_terminal = true;
                                        terminal_deadline.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(turn.terminal_response_grace_seconds));
                                    }
                                } else {
                                    waiting_for_terminal = false;
                                    finish_turn(io, &mut text, &mut streamed_audio).await?;
                                    caller_owned_output = false;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        io.respond(terminal(EventType::SessionEnd, None)).await
    }
}

fn clear_input(buffered: &mut Vec<u8>, resumed: &mut Vec<u8>, open: &mut bool, paused: &mut bool) {
    buffered.clear();
    resumed.clear();
    *open = false;
    *paused = false;
}

fn input_formats(encoding: GecxInputEncoding) -> (AudioEncoding, VoiceEncoding, usize, u8) {
    match encoding {
        GecxInputEncoding::Mulaw => (AudioEncoding::Mulaw, VoiceEncoding::MulawFormat, 1, 255),
        GecxInputEncoding::Alaw => (AudioEncoding::Alaw, VoiceEncoding::AlawFormat, 1, 0xd5),
        GecxInputEncoding::Linear16 => {
            (AudioEncoding::Linear16, VoiceEncoding::Linear16Format, 2, 0)
        }
    }
}

fn endpoint_audio(buffered: &mut Vec<u8>, silence_bytes: usize, silence: u8) -> Option<Media> {
    let mut audio = std::mem::take(buffered);
    audio.resize(audio.len() + silence_bytes, silence);
    (!audio.is_empty()).then(|| Media::Audio(Bytes::from(audio)))
}

fn terminal_cue(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    [
        "goodbye",
        "great day",
        "good day",
        "take care",
        "connect you",
        "transfer",
        "human agent",
        "live agent",
    ]
    .iter()
    .any(|cue| text.contains(cue))
}

async fn finish_turn(io: &mut Io, text: &mut String, streamed_audio: &mut bool) -> Result<()> {
    let text = std::mem::take(text);
    let audio = std::mem::take(streamed_audio);
    let prompts = if text.is_empty() || audio {
        vec![]
    } else {
        vec![Prompt {
            text,
            ..Default::default()
        }]
    };
    io.respond(VoiceVaResponse {
        prompts,
        ..Default::default()
    })
    .await
}

fn media(media: Media) -> BidiSessionClientMessage {
    BidiSessionClientMessage {
        message_type: Some(ClientMessage::RealtimeInput(SessionInput {
            input_type: Some(media),
            ..Default::default()
        })),
    }
}

fn end_response(end: &EndSession, handoff: &GecxHandoffConfig) -> VoiceVaResponse {
    let event = if end
        .metadata
        .as_ref()
        .is_some_and(|data| transferred(data, handoff))
    {
        EventType::TransferToAgent
    } else {
        EventType::SessionEnd
    };
    terminal(event, end.metadata.as_ref())
}

fn transferred(data: &prost_types::Struct, handoff: &GecxHandoffConfig) -> bool {
    use prost_types::value::Kind;
    data.fields.iter().any(|(key, value)| {
        let key = key.to_ascii_lowercase();
        let matches_keyword = |value: &str| handoff.transfer_reason_keywords.iter()
            .any(|keyword| value.contains(&keyword.to_ascii_lowercase()));
        let truthy = match value.kind.as_ref() {
            Some(Kind::BoolValue(value)) => *value,
            Some(Kind::NumberValue(value)) => *value != 0.0,
            Some(Kind::StringValue(value)) => ["true", "1", "yes", "y", "on"].contains(&value.trim().to_ascii_lowercase().as_str()),
            _ => false,
        };
        (truthy && (key == "session_escalated" || handoff.transfer_metadata_keys.iter().any(|name| key.eq_ignore_ascii_case(name))))
            || (matches_keyword(&key) && (truthy || matches!(value.kind, Some(Kind::NullValue(_)))))
            || (handoff.transfer_reason_metadata_keys.iter().any(|name| key.eq_ignore_ascii_case(name))
                && matches!(value.kind.as_ref(), Some(Kind::StringValue(value)) if matches_keyword(&value.to_ascii_lowercase())))
    })
}

enum Incoming {
    Grpc(Box<tonic::Streaming<BidiSessionServerMessage>>),
    Websocket(Box<gecx_socket::Incoming>),
    #[cfg(test)]
    Fixture(mpsc::Receiver<BidiSessionServerMessage>),
}

impl Incoming {
    async fn message(&mut self) -> Result<Option<BidiSessionServerMessage>> {
        match self {
            Self::Grpc(rpc) => Ok(rpc.message().await?),
            Self::Websocket(socket) => socket.message().await,
            #[cfg(test)]
            Self::Fixture(rx) => Ok(rx.recv().await),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        proto::{DtmfDigits, DtmfInputs, VoiceInput, voice_va_response::ResponseType},
        providers::Agent,
    };
    use googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::SessionOutput;

    #[tokio::test]
    async fn relay_paces_pcm_and_preserves_delayed_handoff() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
            let agent = Agent::load(config.agents[0].clone(), &mut Resources::default()).await.unwrap();
            let (caller_tx, caller_rx) = mpsc::channel(16);
            let (response_tx, mut response_rx) = mpsc::channel(16);
            let (ces_tx, mut ces_rx) = mpsc::channel(2);
            let (output_tx, output_rx) = mpsc::channel(4);
            let mut io = Io::new(&config, Transport::Websocket, caller_rx, response_tx, &agent.provider, 1, "fixture".into());
            let session = SessionOptions {
                initial_message: String::new(), no_input_event: None,
                output_linear24k: false, handoff: GecxHandoffConfig::default(),
                turn: GecxTurnConfig {
                    input_audio_encoding: GecxInputEncoding::Linear16,
                    input_sample_rate_hertz: 16000,
                    input_stream_chunk_ms: 100,
                    endpointing_silence_ms: 100,
                    ..Default::default()
                },
            };
            let relay = tokio::spawn(async move { session.relay(&mut io, ces_tx, Incoming::Fixture(output_rx)).await });
            assert_eq!(response_rx.recv().await.unwrap().response_type(), ResponseType::Final);
            let speech = audio::load_prompt(std::path::Path::new("audio/welcome.wav")).unwrap();
            let speech_len = speech.len();
            caller_tx.send(Input::AudioInput(VoiceInput {
                caller_audio: speech,
                encoding: VoiceEncoding::MulawFormat as i32,
                sample_rate_hertz: 8000,
                is_single_utterance: true,
                ..Default::default()
            })).await.unwrap();
            for event in [EventType::StartOfInput, EventType::EndOfInput] {
                assert_eq!(response_rx.recv().await.unwrap().output_events[0].event_type(), event);
            }
            let mut received = Vec::new();
            while received.len() < speech_len * 4 + 3200 {
                let Some(ClientMessage::RealtimeInput(input)) = ces_rx.recv().await.unwrap().message_type else { panic!("expected CES media") };
                let Some(Media::Audio(audio)) = input.input_type else { panic!("expected audio") };
                assert!(audio.len() <= 3200 && audio.len().is_multiple_of(2));
                received.extend_from_slice(&audio);
            }
            assert_eq!(received.len(), speech_len * 4 + 3200);
            assert!(received[received.len() - 3200..].iter().all(|byte| *byte == 0));
            caller_tx.send(Input::DtmfInput(DtmfInputs { dtmf_events: vec![DtmfDigits::DtmfDigitSix as i32] })).await.unwrap();
            let Some(ClientMessage::RealtimeInput(input)) = ces_rx.recv().await.unwrap().message_type else { panic!("expected CES media") };
            assert_eq!(input.input_type, Some(Media::Dtmf("6".into())));
            output_tx.send(BidiSessionServerMessage { message_type: Some(ServerMessage::SessionOutput(SessionOutput {
                output_type: Some(OutputType::Audio(Bytes::from_static(&[0xd0; 160]))), ..Default::default()
            })) }).await.unwrap();
            let output = response_rx.recv().await.unwrap();
            assert_eq!(output.response_type(), ResponseType::Chunk);
            assert_eq!(output.prompts[0].audio_content.len(), 160);
            assert!(!output.prompts[0].is_barge_in_enabled);
            output_tx.send(BidiSessionServerMessage { message_type: Some(ServerMessage::SessionOutput(SessionOutput {
                output_type: Some(OutputType::Text("I'll connect you with an agent".into())), turn_completed: true, ..Default::default()
            })) }).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(20), response_rx.recv()).await.is_err());
            output_tx.send(BidiSessionServerMessage { message_type: Some(ServerMessage::EndSession(EndSession {
                metadata: Some(crate::websocket::to_struct(serde_json::json!({"session_escalated": true, "routing_hint": "billing"}).as_object().unwrap().clone())),
            })) }).await.unwrap();
            let response = response_rx.recv().await.unwrap();
            assert_eq!(response.response_type(), ResponseType::Final);
            assert_eq!(response.output_events[0].event_type(), EventType::TransferToAgent);
            relay.await.unwrap().unwrap();
        }).await.unwrap();
    }

    #[test]
    fn end_session_handles_ces_and_configured_transfer_signals() {
        let config = GecxHandoffConfig {
            transfer_metadata_keys: vec!["QUEUE".into()],
            transfer_reason_keywords: vec!["route to rep".into()],
            transfer_reason_metadata_keys: vec!["destination".into()],
        };
        for (fields, expected) in [
            (
                serde_json::json!({"session_escalated": true}),
                EventType::TransferToAgent,
            ),
            (
                serde_json::json!({"queue": "yes"}),
                EventType::TransferToAgent,
            ),
            (
                serde_json::json!({"destination": "Route to Rep", "params": {"routing_hint": "billing"}}),
                EventType::TransferToAgent,
            ),
            (
                serde_json::json!({"session_escalated": false, "queue": "no"}),
                EventType::SessionEnd,
            ),
        ] {
            let result = end_response(
                &EndSession {
                    metadata: Some(crate::websocket::to_struct(
                        fields.as_object().unwrap().clone(),
                    )),
                },
                &config,
            );
            assert_eq!(result.output_events[0].event_type(), expected);
        }
    }
}

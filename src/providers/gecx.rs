use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::{
    AudioEncoding, BidiSessionClientMessage, EndSession, Event, InputAudioConfig,
    OutputAudioConfig, SessionConfig, SessionInput,
    bidi_session_client_message::MessageType as ClientMessage,
    bidi_session_server_message::MessageType as ServerMessage, session_input::InputType as Media,
    session_output::OutputType, session_service_client::SessionServiceClient,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    audio::{self, Resampler},
    config::{ProviderConfig, Transport},
    proto::{
        Prompt, VoiceVaResponse, event_input::EventType as InputEvent, output_event::EventType,
        voice_va_request::VoiceVaInputType as Input, voice_va_response::ResponseType,
    },
    session::{Io, digits, terminal, transferred},
};

use super::{Resources, gecx_socket};

pub(crate) struct Gecx {
    auth: std::sync::Arc<dyn gcp_auth::TokenProvider>,
    channel: Channel,
    websocket_url: Option<String>,
    app: String,
    deployment: String,
    entry_agent: String,
    initial_message: String,
    no_input_event: Option<String>,
    output_linear24k: bool,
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
        } = config
        else {
            unreachable!("provider dispatch");
        };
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
            initial_message: initial_message.clone(),
            no_input_event: no_input_event.clone(),
            output_linear24k: *output_linear24k,
        })
    }

    pub(super) async fn run(&self, io: &mut Io, allow_partial: bool) -> Result<()> {
        let token = tokio::time::timeout(
            Duration::from_secs(10),
            self.auth
                .token(&["https://www.googleapis.com/auth/cloud-platform"]),
        )
        .await??;
        let (tx, rx) = mpsc::channel(16);
        let (encoding, rate) = if self.output_linear24k {
            (AudioEncoding::Linear16, 24000)
        } else {
            (AudioEncoding::Mulaw, 8000)
        };
        tx.send(BidiSessionClientMessage {
            message_type: Some(ClientMessage::Config(SessionConfig {
                session: format!("{}/sessions/{}", self.app, uuid::Uuid::new_v4().simple()),
                deployment: self.deployment.clone(),
                entry_agent: self.entry_agent.clone(),
                enable_text_streaming: allow_partial,
                input_audio_config: Some(InputAudioConfig {
                    audio_encoding: AudioEncoding::Mulaw as i32,
                    sample_rate_hertz: 8000,
                    ..Default::default()
                }),
                output_audio_config: Some(OutputAudioConfig {
                    audio_encoding: encoding as i32,
                    sample_rate_hertz: rate,
                }),
                ..Default::default()
            })),
        })
        .await?;
        if !self.initial_message.is_empty() {
            tx.send(media(Media::Text(self.initial_message.clone())))
                .await?;
        }
        let mut provider = if let Some(url) = &self.websocket_url {
            Incoming::Websocket(Box::new(gecx_socket::open(url, token.as_str(), rx).await?))
        } else {
            let mut request = Request::new(ReceiverStream::new(rx));
            let mut authorization: tonic::metadata::MetadataValue<_> =
                format!("Bearer {}", token.as_str()).parse()?;
            authorization.set_sensitive(true);
            request
                .metadata_mut()
                .insert("authorization", authorization);
            let mut client = SessionServiceClient::new(self.channel.clone())
                .max_decoding_message_size(256 * 1024);
            let rpc =
                tokio::time::timeout(Duration::from_secs(15), client.bidi_run_session(request))
                    .await??
                    .into_inner();
            Incoming::Grpc(Box::new(rpc))
        };
        if self.initial_message.is_empty() {
            io.respond(Default::default()).await?;
        }
        let mut resampler = Resampler::new(rate as u32, audio::RATE);
        let mut pending = None;
        let mut awaiting_recognition = false;
        let mut recognition_received = false;
        let mut speech_open = false;
        let mut text = String::new();
        let mut linear_tail = None;
        let mut streamed_audio = false;
        let mut idle = Box::pin(tokio::time::sleep(io.idle));
        loop {
            tokio::select! {
                _ = &mut idle => break,
                permit = tx.reserve(), if pending.is_some() => permit?.send(pending.take().expect("pending CES input")),
                input = io.input.recv(), if pending.is_none() => {
                    let Some(input) = input else { break };
                    idle.as_mut().reset(tokio::time::Instant::now() + io.idle);
                    let input = match input {
                        Input::AudioInput(frame) => {
                            if frame.caller_audio.is_empty() { continue; }
                            let normalized = io.normalize(&frame)?;
                            let (start, mut end) = io.vad.observe(&normalized)?;
                            end |= frame.is_single_utterance && io.vad.end();
                            if start {
                                text.clear();
                                speech_open = true;
                                awaiting_recognition = !recognition_received;
                                io.event(EventType::StartOfInput).await?;
                            }
                            if end && speech_open {
                                io.event(EventType::EndOfInput).await?;
                                speech_open = false;
                                // After the caller's boundary, CES may return a no-match
                                // prompt without a recognition result.
                                awaiting_recognition = false;
                            }
                            let mut raw = if frame.sample_rate_hertz == 8000 && frame.encoding == 2 {
                                frame.caller_audio
                            } else {
                                normalized.into_iter().map(audio::to_mulaw).collect()
                            };
                            if end {
                                let mut flushed = raw.to_vec();
                                flushed.resize(flushed.len() + 8000, 255);
                                raw = flushed.into();
                            }
                            Some(Media::Audio(raw))
                        }
                        Input::DtmfInput(input) => {
                            awaiting_recognition = false;
                            Some(Media::Dtmf(digits(&input.dtmf_events)))
                        }
                        Input::EventInput(event) => match event.event_type() {
                            InputEvent::SessionEnd => break,
                            InputEvent::StartOfDtmf => { io.event(EventType::StartOfInput).await?; None }
                            InputEvent::NoInput => {
                                awaiting_recognition = false;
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
                            InputEvent::CustomEvent if !event.name.is_empty() => Some(Media::Event(Event { event: event.name })),
                            _ => None,
                        }
                    };
                    pending = input.map(media);
                }
                output = provider.message() => {
                    let Some(output) = output? else { break };
                    idle.as_mut().reset(tokio::time::Instant::now() + io.idle);
                    match output.message_type {
                        Some(ServerMessage::RecognitionResult(result)) if !result.transcript.trim().is_empty() => {
                            recognition_received = true;
                            awaiting_recognition = false;
                        }
                        Some(ServerMessage::InterruptionSignal(signal)) if signal.barge_in => {
                            text.clear();
                            streamed_audio = false;
                            linear_tail = None;
                            resampler = Resampler::new(rate as u32, audio::RATE);
                            awaiting_recognition = !recognition_received;
                        }
                        Some(ServerMessage::EndSession(end)) => return io.respond(end_response(&end)).await,
                        Some(ServerMessage::GoAway(_)) => break,
                        Some(ServerMessage::SessionOutput(output)) => {
                            let mut completed = output.turn_completed;
                            match output.output_type {
                                Some(OutputType::EndSession(end)) => return io.respond(end_response(&end)).await,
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
                                            streamed_audio |= !raw.is_empty();
                                            io.chunk(raw, true).await?;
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
                                    speech_open = false;
                                }
                                let text = std::mem::take(&mut text);
                                recognition_received = false;
                                awaiting_recognition = false;
                                linear_tail = None;
                                let prompts = if text.is_empty() || streamed_audio { vec![] } else {
                                    vec![Prompt { text, ..Default::default() }]
                                };
                                streamed_audio = false;
                                io.respond(VoiceVaResponse { prompts, response_type: ResponseType::Final as i32, ..Default::default() }).await?;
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

fn media(media: Media) -> BidiSessionClientMessage {
    BidiSessionClientMessage {
        message_type: Some(ClientMessage::RealtimeInput(SessionInput {
            input_type: Some(media),
            ..Default::default()
        })),
    }
}

fn end_response(end: &EndSession) -> VoiceVaResponse {
    let event = if end.metadata.as_ref().is_some_and(transferred) {
        EventType::TransferToAgent
    } else {
        EventType::SessionEnd
    };
    terminal(event, end.metadata.as_ref())
}

enum Incoming {
    Grpc(Box<tonic::Streaming<googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::BidiSessionServerMessage>>),
    Websocket(Box<gecx_socket::Incoming>),
}

impl Incoming {
    async fn message(
        &mut self,
    ) -> Result<
        Option<
            googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::BidiSessionServerMessage,
        >,
    > {
        match self {
            Self::Grpc(rpc) => Ok(rpc.message().await?),
            Self::Websocket(socket) => socket.message().await,
        }
    }
}

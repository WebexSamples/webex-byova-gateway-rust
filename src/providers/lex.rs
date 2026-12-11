use std::{io::Read, time::Duration};

use anyhow::{Result, ensure};
use aws_sdk_lexruntimev2::{Client, primitives::ByteStream};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use flate2::read::GzDecoder;
use serde_json::{Value, json};

use crate::{
    audio::{self, Resampler},
    config::ProviderConfig,
    proto::{
        event_input::EventType as InputEvent, output_event::EventType,
        voice_va_request::VoiceVaInputType as Input,
    },
    session::{Io, digits},
};

use super::Resources;

const MAX_SAMPLES: usize = 8_000 * 15;
const TEXT: &str = "text/plain; charset=utf-8";
const PCM: &str = "audio/l16; rate=16000; channels=1";

pub(crate) struct Lex {
    client: Client,
    bot_id: String,
    alias_id: String,
    locale: String,
    initial_message: String,
    no_input_text: Option<String>,
    transfer_intents: Vec<String>,
}

impl Lex {
    pub(super) async fn load(config: &ProviderConfig, resources: &mut Resources) -> Result<Self> {
        let ProviderConfig::Lex {
            region,
            bot_id,
            alias_id,
            locale,
            initial_message,
            no_input_text,
            transfer_intents,
        } = config
        else {
            unreachable!("provider dispatch");
        };
        ensure!(
            [region, bot_id, alias_id, locale]
                .iter()
                .all(|name| !name.is_empty()
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))),
            "invalid Lex resource name"
        );
        let client = if let Some(client) = resources.lex_clients.get(region) {
            client.clone()
        } else {
            let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new(region.clone()))
                .timeout_config(
                    aws_config::timeout::TimeoutConfig::builder()
                        .operation_timeout(Duration::from_secs(20))
                        .operation_attempt_timeout(Duration::from_secs(16))
                        .build(),
                )
                .load()
                .await;
            let client = Client::new(&aws);
            resources.lex_clients.insert(region.clone(), client.clone());
            client
        };
        Ok(Self {
            client,
            bot_id: bot_id.clone(),
            alias_id: alias_id.clone(),
            locale: locale.clone(),
            initial_message: initial_message.clone(),
            no_input_text: no_input_text.clone(),
            transfer_intents: transfer_intents.clone(),
        })
    }

    pub(super) async fn run(&self, io: &mut Io) -> Result<()> {
        let session = uuid::Uuid::new_v4().simple().to_string();
        let result = self.conversation(io, &session).await;
        // Lex sessions expire on the provider after an abrupt disconnect.
        // Explicit session ends and failures also release them immediately.
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            self.client
                .delete_session()
                .bot_id(&self.bot_id)
                .bot_alias_id(&self.alias_id)
                .locale_id(&self.locale)
                .session_id(&session)
                .send(),
        )
        .await;
        result
    }

    async fn conversation(&self, io: &mut Io, session: &str) -> Result<()> {
        if self.initial_message.is_empty() {
            io.respond(Default::default()).await?;
        } else if self
            .exchange(io, session, TEXT, self.initial_message.as_bytes().to_vec())
            .await?
        {
            return Ok(());
        }

        let mut audio = Vec::new();
        let mut active = false;
        loop {
            let (content_type, input) = match io.next().await? {
                Input::AudioInput(frame) => {
                    let samples = io.normalize(&frame)?;
                    let (started, ended) = io.vad.observe(&samples)?;
                    if started {
                        active = true;
                        io.event(EventType::StartOfInput).await?;
                    }
                    audio.extend(samples);
                    if !active && audio.len() > 1600 {
                        audio.drain(..audio.len() - 1600);
                    }
                    if !ended
                        && (!frame.is_single_utterance || audio.is_empty())
                        && audio.len() < MAX_SAMPLES
                    {
                        continue;
                    }
                    io.vad.end();
                    active = false;
                    io.event(EventType::EndOfInput).await?;
                    let data = Resampler::new(8000, 16000)
                        .process(audio.drain(..))
                        .into_iter()
                        .flat_map(i16::to_le_bytes)
                        .collect();
                    (PCM, data)
                }
                Input::DtmfInput(input) => {
                    active = false;
                    audio.clear();
                    io.vad.end();
                    io.event(EventType::EndOfInput).await?;
                    (TEXT, digits(&input.dtmf_events).into_bytes())
                }
                Input::EventInput(event) => match event.event_type() {
                    InputEvent::SessionEnd => {
                        io.prompt(Bytes::new(), "", Some(EventType::SessionEnd))
                            .await?;
                        return Ok(());
                    }
                    InputEvent::NoInput => match &self.no_input_text {
                        Some(text) => (TEXT, text.as_bytes().to_vec()),
                        None => {
                            io.respond(crate::proto::VoiceVaResponse {
                                output_events: vec![crate::proto::OutputEvent {
                                    event_type: EventType::NoInput as i32,
                                    name: "NO_INPUT".into(),
                                    ..Default::default()
                                }],
                                ..Default::default()
                            })
                            .await?;
                            continue;
                        }
                    },
                    InputEvent::StartOfDtmf => {
                        io.event(EventType::StartOfInput).await?;
                        continue;
                    }
                    InputEvent::CustomEvent if !event.name.is_empty() => {
                        (TEXT, event.name.into_bytes())
                    }
                    _ => continue,
                },
            };
            if !input.is_empty() && self.exchange(io, session, content_type, input).await? {
                return Ok(());
            }
        }
    }

    async fn exchange(
        &self,
        io: &mut Io,
        session: &str,
        content_type: &str,
        input: Vec<u8>,
    ) -> Result<bool> {
        tokio::time::timeout(
            Duration::from_secs(25),
            self.exchange_inner(io, session, content_type, input),
        )
        .await?
    }

    async fn exchange_inner(
        &self,
        io: &mut Io,
        session: &str,
        content_type: &str,
        input: Vec<u8>,
    ) -> Result<bool> {
        let mut result = self
            .client
            .recognize_utterance()
            .bot_id(&self.bot_id)
            .bot_alias_id(&self.alias_id)
            .locale_id(&self.locale)
            .session_id(session)
            .request_content_type(content_type)
            .response_content_type("audio/pcm")
            .input_stream(ByteStream::from(input))
            .send()
            .await?;
        let state = decode_header(result.session_state())?.unwrap_or(Value::Null);
        let messages = decode_header(result.messages())?.unwrap_or_else(|| json!([]));
        let text = messages
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.get("content")?.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let intent = state
            .pointer("/intent/name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let action = state
            .pointer("/dialogAction/type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let transfer = self
            .transfer_intents
            .iter()
            .any(|item| item.eq_ignore_ascii_case(intent));
        let terminal = if transfer {
            Some(EventType::TransferToAgent)
        } else if action == "Close" {
            Some(EventType::SessionEnd)
        } else {
            None
        };
        let mut pcm = Vec::new();
        while let Some(block) = result.audio_stream.next().await {
            let block = block?;
            ensure!(
                pcm.len().saturating_add(block.len()) <= 960_000,
                "Lex audio exceeded 30 seconds"
            );
            pcm.extend_from_slice(&block);
        }
        ensure!(pcm.len().is_multiple_of(2), "Lex returned unaligned PCM");
        let raw = Resampler::new(16000, 8000)
            .process(audio::linear_samples(&pcm))
            .into_iter()
            .map(audio::to_mulaw)
            .collect();
        io.prompt(raw, &text, terminal).await?;
        Ok(terminal.is_some())
    }
}

fn decode_header(header: Option<&str>) -> Result<Option<Value>> {
    let Some(header) = header else {
        return Ok(None);
    };
    ensure!(header.len() <= 65536, "Lex response header too large");
    let compressed = STANDARD.decode(header)?;
    let mut input = Vec::new();
    GzDecoder::new(compressed.as_slice())
        .take(256 * 1024 + 1)
        .read_to_end(&mut input)?;
    ensure!(
        input.len() <= 256 * 1024,
        "Lex response header expands beyond the limit"
    );
    Ok(Some(serde_json::from_slice(&input)?))
}

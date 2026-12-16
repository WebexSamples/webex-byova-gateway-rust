use std::{io::Read, time::Duration};

use anyhow::{Context, Result, ensure};
use aws_sdk_lexruntimev2::{Client, primitives::ByteStream};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use flate2::read::GzDecoder;
use serde_json::{Value, json};

use crate::{
    audio::{self, Resampler},
    config::{AgentConfig, LexDiscoveryConfig, ProviderConfig, Transport},
    proto::{
        Prompt, VoiceVaResponse, event_input::EventType as InputEvent, output_event::EventType,
        voice_va_request::VoiceVaInputType as Input,
    },
    session::{Io, digits, terminal},
};

use super::Resources;

const MAX_SAMPLES: usize = 8_000 * 15;
const MAX_RESPONSE_BYTES: usize = 16_000 * 2 * 30;
const MIN_WEBSOCKET_AUDIO_BYTES: usize = 320;
const TEXT: &str = "text/plain; charset=utf-8";
const PCM: &str = "audio/l16; rate=16000; channels=1";

pub(crate) struct Lex {
    client: Client,
    bot_name: String,
    bot_id: String,
    alias_id: String,
    locale: String,
    initial_message: String,
    no_input_text: Option<String>,
    transfer_intents: Vec<String>,
    barge_in_enabled: bool,
}

fn valid_resource(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

async fn aws_config(region: &str, resources: &mut Resources) -> aws_config::SdkConfig {
    if let Some(aws) = resources.lex_configs.get(region) {
        return aws.clone();
    }
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region.to_owned()))
        .timeout_config(
            aws_config::timeout::TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(20))
                .operation_attempt_timeout(Duration::from_secs(16))
                .build(),
        )
        .load()
        .await;
    resources.lex_configs.insert(region.to_owned(), aws.clone());
    aws
}

pub(super) async fn discover(
    config: &LexDiscoveryConfig,
    resources: &mut Resources,
) -> Result<Vec<AgentConfig>> {
    use aws_sdk_lexmodelsv2::types::{BotAliasStatus, BotStatus};

    ensure!(
        valid_resource(&config.region) && valid_resource(&config.locale),
        "invalid Lex discovery region or locale"
    );
    let client = aws_sdk_lexmodelsv2::Client::new(&aws_config(&config.region, resources).await);
    let catalog = async {
        let mut agents = Vec::new();
        let mut bots = client.list_bots().into_paginator().send();
        while let Some(page) = bots.next().await {
            let page = page.context("list AWS Lex bots")?;
            for bot in page.bot_summaries() {
                let (Some(bot_id), Some(name)) = (bot.bot_id(), bot.bot_name()) else {
                    continue;
                };
                if bot.bot_status() != Some(&BotStatus::Available)
                    || (!config.bot_names.is_empty()
                        && !config.bot_names.iter().any(|candidate| candidate == name))
                {
                    continue;
                }
                let mut selected = None;
                let mut aliases = client
                    .list_bot_aliases()
                    .bot_id(bot_id)
                    .into_paginator()
                    .send();
                while let Some(page) = aliases.next().await {
                    let page = page.context("list AWS Lex bot aliases")?;
                    for alias in page.bot_alias_summaries() {
                        let Some(id) = alias.bot_alias_id() else {
                            continue;
                        };
                        if alias.bot_alias_status() != Some(&BotAliasStatus::Available)
                            || (!config.include_draft_alias
                                && alias.bot_version().is_none_or(|version| version == "DRAFT"))
                        {
                            continue;
                        }
                        let time = alias
                            .last_updated_date_time()
                            .or_else(|| alias.creation_date_time())
                            .map(|time| (time.secs(), time.subsec_nanos()));
                        let candidate = (time, id.to_owned());
                        if selected.as_ref().is_none_or(|latest| &candidate > latest) {
                            selected = Some(candidate);
                        }
                    }
                }
                let Some((_, alias_id)) = selected else {
                    continue;
                };
                for (transport, prefix) in [
                    (Transport::Grpc, "aws_lex_connector"),
                    (Transport::Websocket, "aws_lex_websocket_connector"),
                ] {
                    if config.supports(transport) {
                        let id = format!("{prefix}: {name}");
                        agents.push(AgentConfig {
                            name: name.into(),
                            id,
                            default: false,
                            transports: vec![transport],
                            provider: ProviderConfig::Lex {
                                region: config.region.clone(),
                                bot_id: bot_id.into(),
                                alias_id: alias_id.clone(),
                                locale: config.locale.clone(),
                                initial_message: config.initial_message.clone(),
                                no_input_text: config.no_input_text.clone(),
                                transfer_intents: config.transfer_intents.clone(),
                                barge_in_enabled: config.barge_in_enabled,
                            },
                        });
                    }
                }
            }
        }
        ensure!(
            !agents.is_empty(),
            "Lex discovery found no configured bots with available aliases"
        );
        Ok(agents)
    };
    tokio::time::timeout(Duration::from_secs(60), catalog)
        .await
        .context("discover AWS Lex bot aliases")?
}

impl Lex {
    pub(super) async fn load(config: &AgentConfig, resources: &mut Resources) -> Result<Self> {
        let ProviderConfig::Lex {
            region,
            bot_id,
            alias_id,
            locale,
            initial_message,
            no_input_text,
            transfer_intents,
            barge_in_enabled,
        } = &config.provider
        else {
            unreachable!("provider dispatch");
        };
        ensure!(
            [region, bot_id, alias_id, locale]
                .iter()
                .all(|name| valid_resource(name)),
            "invalid Lex resource name"
        );
        let client = if let Some(client) = resources.lex_clients.get(region) {
            client.clone()
        } else {
            let aws = aws_config(region, resources).await;
            let client = Client::new(&aws);
            resources.lex_clients.insert(region.clone(), client.clone());
            client
        };
        Ok(Self {
            client,
            bot_name: config.name.clone(),
            bot_id: bot_id.clone(),
            alias_id: alias_id.clone(),
            locale: locale.clone(),
            initial_message: initial_message.clone(),
            no_input_text: no_input_text.clone(),
            transfer_intents: transfer_intents.clone(),
            barge_in_enabled: *barge_in_enabled,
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
        let mut collecting_digits = false;
        loop {
            let (content_type, input) = match io.next().await? {
                Input::AudioInput(_) if collecting_digits => continue,
                Input::AudioInput(frame) => {
                    let samples = io.normalize(&frame)?;
                    let (started, ended) = io.vad.observe(&samples);
                    if started {
                        active = true;
                        io.event(EventType::StartOfInput).await?;
                    }
                    audio.extend(
                        samples
                            .into_iter()
                            .take(MAX_SAMPLES.saturating_sub(audio.len())),
                    );
                    if !active && !frame.is_single_utterance && audio.len() > 1600 {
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
                    collecting_digits = false;
                    active = false;
                    audio.clear();
                    if io.vad.end() {
                        io.event(EventType::EndOfInput).await?;
                    }
                    let digits = digits(&input.dtmf_events);
                    if digits.len() != input.dtmf_events.len() {
                        continue;
                    }
                    tracing::debug!(digit_count = digits.len(), "Lex received keypad input");
                    (TEXT, digits.into_bytes())
                }
                Input::EventInput(event) => match event.event_type() {
                    InputEvent::SessionEnd => {
                        io.prompt(Bytes::new(), "", Some(EventType::SessionEnd))
                            .await?;
                        return Ok(());
                    }
                    InputEvent::NoInput => {
                        collecting_digits = false;
                        audio.clear();
                        active = false;
                        io.vad.end();
                        match &self.no_input_text {
                            Some(text) => (TEXT, text.as_bytes().to_vec()),
                            None => {
                                io.respond(VoiceVaResponse::default()).await?;
                                continue;
                            }
                        }
                    }
                    InputEvent::StartOfDtmf => {
                        collecting_digits = true;
                        audio.clear();
                        active = false;
                        io.vad.end();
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
        let result = self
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
            .await;
        let mut result = match result {
            Ok(result) => result,
            Err(error)
                if error.as_service_error().is_some_and(|error| {
                    error.is_throttling_exception()
                        || error.is_internal_server_exception()
                        || error.is_bad_gateway_exception()
                        || error.is_dependency_failed_exception()
                }) =>
            {
                tracing::warn!("Lex could not complete the caller turn");
                io.prompt(
                    Bytes::new(),
                    "I'm having trouble processing your request. Please try again.",
                    None,
                )
                .await?;
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let state = decode_header(result.session_state())?.unwrap_or(Value::Null);
        let interpretations = decode_header(result.interpretations())?.unwrap_or(Value::Null);
        let messages = decode_header(result.messages())?.unwrap_or_else(|| json!([]));
        let text = messages
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.get("content")?.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let outcome = terminal_event(&state, &interpretations, &self.transfer_intents);
        let event = outcome.as_ref().map(|outcome| outcome.event);
        let barge_in = self.barge_in_enabled && event.is_none();
        let websocket = io.transport == Transport::Websocket;
        let mut audio = PromptAudio::new();
        let mut streamed_audio = false;
        while let Some(block) = result.audio_stream.next().await {
            audio.push(&block?)?;
            if websocket && audio.mulaw.len() >= MIN_WEBSOCKET_AUDIO_BYTES {
                io.chunk(audio.mulaw.split().freeze(), barge_in).await?;
                streamed_audio = true;
            }
        }
        ensure!(audio.tail.is_none(), "Lex returned unaligned PCM");
        if websocket && !audio.mulaw.is_empty() {
            // A short final fragment still has to meet the Webex chunk minimum.
            audio.mulaw.resize(MIN_WEBSOCKET_AUDIO_BYTES, 0xff);
            io.chunk(audio.mulaw.split().freeze(), barge_in).await?;
            streamed_audio = true;
        }
        let raw = audio.mulaw.freeze();
        let mut response = VoiceVaResponse::default();
        if let Some(outcome) = outcome {
            use prost_types::{Struct, Value, value::Kind};
            response = terminal(outcome.event, None);
            let output = &mut response.output_events[0];
            output.name = outcome.name.into();
            output.metadata = Some(Struct {
                fields: [
                    ("reason", outcome.reason),
                    ("intent_name", outcome.intent),
                    ("bot_name", &self.bot_name),
                    ("conversation_id", &io.conversation_id),
                ]
                .into_iter()
                .map(|(key, value)| {
                    (
                        key.into(),
                        Value {
                            kind: Some(Kind::StringValue(value.into())),
                        },
                    )
                })
                .collect(),
            });
        }
        if !streamed_audio && (!raw.is_empty() || !text.is_empty() || event.is_some()) {
            let text = if !text.is_empty() || !raw.is_empty() {
                text
            } else if event == Some(EventType::TransferToAgent) {
                "Let me transfer you to an agent.".into()
            } else {
                "Thank you for calling.".into()
            };
            response.prompts.push(Prompt {
                text,
                audio_content: if raw.is_empty() {
                    raw
                } else {
                    audio::wav_mulaw(&raw)
                },
                is_barge_in_enabled: barge_in,
                ..Default::default()
            });
        }
        tracing::debug!(terminal = event.is_some(), "received Lex turn response");
        io.respond(response).await?;
        Ok(event.is_some())
    }
}

struct PromptAudio {
    resampler: Resampler,
    mulaw: BytesMut,
    tail: Option<u8>,
    received: usize,
}

impl PromptAudio {
    fn new() -> Self {
        Self {
            resampler: Resampler::new(16_000, audio::RATE),
            mulaw: BytesMut::new(),
            tail: None,
            received: 0,
        }
    }

    fn push(&mut self, block: &[u8]) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        ensure!(
            block.len() <= MAX_RESPONSE_BYTES - self.received,
            "Lex audio exceeded 30 seconds"
        );
        self.received += block.len();
        let (first_sample, block) = match self.tail.take() {
            Some(low) => (Some(i16::from_le_bytes([low, block[0]])), &block[1..]),
            None => (None, block),
        };
        let aligned = block.len() / 2 * 2;
        self.tail = block.get(aligned).copied();
        let samples = first_sample
            .into_iter()
            .chain(audio::linear_samples(&block[..aligned]));
        self.mulaw.extend(
            self.resampler
                .process(samples)
                .into_iter()
                .map(audio::to_mulaw),
        );
        Ok(())
    }
}

struct LexTerminal<'a> {
    event: EventType,
    name: &'static str,
    reason: &'static str,
    intent: &'a str,
}

fn terminal_event<'a>(
    state: &'a Value,
    interpretations: &'a Value,
    transfer_intents: &[String],
) -> Option<LexTerminal<'a>> {
    let primary = interpretations.pointer("/0/intent");
    let fallback = state.get("intent");
    let field = |key: &str| {
        primary
            .and_then(|intent| intent.get(key))
            .and_then(Value::as_str)
            .or_else(|| {
                fallback
                    .and_then(|intent| intent.get(key))
                    .and_then(Value::as_str)
            })
            .unwrap_or_default()
    };
    let name = field("name");
    let intent_state = field("state");
    let intent = if name.len() <= 128 && valid_resource(name) {
        name
    } else {
        "unknown"
    };
    let outcome = |event, name, reason| {
        Some(LexTerminal {
            event,
            name,
            reason,
            intent,
        })
    };
    if transfer_intents
        .iter()
        .any(|intent| intent.eq_ignore_ascii_case(name))
    {
        return outcome(
            EventType::TransferToAgent,
            "lex_transfer_intent",
            "transfer_intent",
        );
    }
    if intent_state == "Failed"
        || (intent_state == "ReadyForFulfillment" && name.eq_ignore_ascii_case("Agent"))
    {
        return outcome(
            EventType::TransferToAgent,
            "lex_intent_failed",
            "intent_failed",
        );
    }
    if name.eq_ignore_ascii_case("FallbackIntent") || name.eq_ignore_ascii_case("AIAgent") {
        return None;
    }
    match intent_state {
        "Fulfilled" => outcome(
            EventType::SessionEnd,
            "lex_intent_fulfilled",
            "intent_fulfilled",
        ),
        "ReadyForFulfillment" => outcome(
            EventType::SessionEnd,
            "lex_intent_fulfilled",
            "intent_ready_for_fulfillment",
        ),
        _ if state.pointer("/dialogAction/type").and_then(Value::as_str) == Some("Close") => {
            outcome(EventType::SessionEnd, "lex_dialog_close", "dialog_close")
        }
        _ => None,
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn lex_audio_conversion_survives_odd_stream_boundaries() {
        let pcm: Vec<_> = (0i16..3200)
            .flat_map(|sample| (sample.wrapping_mul(71)).to_le_bytes())
            .collect();
        let expected: Vec<_> = Resampler::new(16_000, audio::RATE)
            .process(audio::linear_samples(&pcm))
            .into_iter()
            .map(audio::to_mulaw)
            .collect();

        let mut audio = PromptAudio::new();
        let mut streamed = Vec::new();
        for fragment in pcm.chunks(49) {
            audio.push(fragment).unwrap();
            if audio.mulaw.len() >= MIN_WEBSOCKET_AUDIO_BYTES {
                streamed.extend_from_slice(&audio.mulaw.split());
            }
        }
        assert!(!streamed.is_empty());
        streamed.extend_from_slice(&audio.mulaw);
        assert_eq!(streamed, expected);
        assert!(audio.tail.is_none());
        assert!(audio.push(&vec![0; MAX_RESPONSE_BYTES]).is_err());
    }

    #[test]
    fn lex_intent_state_determines_handoff_without_ending_bedrock_turns() {
        for (name, state, want) in [
            ("BookHotel", "InProgress", None),
            (
                "BookHotel",
                "ReadyForFulfillment",
                Some(EventType::SessionEnd),
            ),
            ("BookHotel", "Fulfilled", Some(EventType::SessionEnd)),
            ("BookHotel", "Failed", Some(EventType::TransferToAgent)),
            (
                "Agent",
                "ReadyForFulfillment",
                Some(EventType::TransferToAgent),
            ),
            ("FallbackIntent", "Fulfilled", None),
            ("AIAgent", "Fulfilled", None),
        ] {
            let interpretations = json!([{"intent":{"name":name,"state":state}}]);
            assert_eq!(
                terminal_event(&Value::Null, &interpretations, &[]).map(|outcome| outcome.event),
                want
            );
        }
        let state = json!({"dialogAction":{"type":"Close"},"intent":{"name":"CustomAgent"}});
        assert_eq!(
            terminal_event(&state, &Value::Null, &[]).map(|outcome| outcome.event),
            Some(EventType::SessionEnd)
        );
        assert_eq!(
            terminal_event(&state, &Value::Null, &["customagent".into()])
                .map(|outcome| outcome.event),
            Some(EventType::TransferToAgent)
        );
    }
}

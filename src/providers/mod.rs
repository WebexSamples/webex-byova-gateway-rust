mod gecx;
mod gecx_audio;
mod gecx_socket;
mod lex;

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use bytes::Bytes;
use tonic::transport::Channel;

use crate::{
    audio,
    config::{AgentConfig, ProviderConfig},
    proto::{
        event_input::EventType as InputEvent, output_event::EventType,
        voice_va_request::VoiceVaInputType as Input,
    },
    session::{Io, digits, validate_first},
};

#[derive(Default)]
pub struct Resources {
    google_auth: Option<Arc<dyn gcp_auth::TokenProvider>>,
    google_channels: HashMap<String, Channel>,
    lex_configs: HashMap<String, aws_config::SdkConfig>,
    lex_clients: HashMap<String, aws_sdk_lexruntimev2::Client>,
    local_audio: HashMap<PathBuf, Local>,
}

impl Resources {
    pub(crate) async fn discover_lex(
        &mut self,
        config: &crate::config::LexDiscoveryConfig,
    ) -> Result<Vec<AgentConfig>> {
        lex::discover(config, self).await
    }
}

pub struct Agent {
    pub config: AgentConfig,
    pub(crate) provider: Provider,
}

pub(crate) enum Provider {
    Local {
        prompts: Local,
        echo_caller_audio: bool,
    },
    Gecx(Box<gecx::Gecx>),
    Lex(lex::Lex),
}

impl Agent {
    pub async fn load(config: AgentConfig, resources: &mut Resources) -> Result<Self> {
        let provider = match &config.provider {
            ProviderConfig::Local {
                audio_directory,
                echo_caller_audio,
            } => {
                let local = if let Some(local) = resources.local_audio.get(audio_directory) {
                    local.clone()
                } else {
                    let load = |file| {
                        audio::load_prompt(&audio_directory.join(file))
                            .with_context(|| format!("load local prompt {file}"))
                    };
                    let local = Local {
                        welcome: load("welcome.wav")?,
                        transfer: load("transferring.wav")?,
                        goodbye: load("goodbye.wav")?,
                        no_input: load("test-no-input.wav")?,
                    };
                    resources
                        .local_audio
                        .insert(audio_directory.clone(), local.clone());
                    local
                };
                Provider::Local {
                    prompts: local,
                    echo_caller_audio: *echo_caller_audio,
                }
            }
            ProviderConfig::Gecx { .. } => Provider::Gecx(Box::new(
                gecx::Gecx::load(&config.provider, resources).await?,
            )),
            ProviderConfig::Lex { .. } => Provider::Lex(lex::Lex::load(&config, resources).await?),
        };
        Ok(Self { config, provider })
    }
}

impl Provider {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Local { .. } => "local_audio",
            Self::Gecx(_) => "gecx",
            Self::Lex(_) => "aws_lex",
        }
    }

    pub(crate) async fn run(&self, io: &mut Io, allow_partial: bool) -> Result<()> {
        validate_first(io.next().await?)?;
        match self {
            Self::Local {
                prompts,
                echo_caller_audio,
            } => prompts.run(io, *echo_caller_audio).await,
            Self::Gecx(gecx) => gecx.run(io, allow_partial).await,
            Self::Lex(lex) => lex.run(io).await,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Local {
    welcome: Bytes,
    transfer: Bytes,
    goodbye: Bytes,
    no_input: Bytes,
}

impl Local {
    async fn welcome(&self, io: &mut Io) -> Result<()> {
        io.prompt(
            self.welcome.clone(),
            "Welcome to the Webex voice virtual agent gateway.",
            None,
        )
        .await
    }

    async fn run(&self, io: &mut Io, echo_caller_audio: bool) -> Result<()> {
        const PREROLL: usize = audio::RATE as usize / 5;
        const MAX_ECHO: usize = audio::RATE as usize * 15;

        self.welcome(io).await?;
        let mut recording = Vec::new();
        let mut speaking = false;
        loop {
            let input = io.next().await?;
            if echo_caller_audio && !matches!(&input, Input::AudioInput(_)) {
                recording.clear();
                speaking = false;
                io.vad.end();
            }
            match input {
                Input::DtmfInput(input) => match digits(&input.dtmf_events).as_str() {
                    "5" => {
                        return io
                            .prompt(
                                self.transfer.clone(),
                                "Transferring you to an agent.",
                                Some(EventType::TransferToAgent),
                            )
                            .await;
                    }
                    "6" => {
                        return io
                            .prompt(
                                self.goodbye.clone(),
                                "Goodbye.",
                                Some(EventType::SessionEnd),
                            )
                            .await;
                    }
                    _ => io.respond(Default::default()).await?,
                },
                Input::EventInput(event) => match event.event_type() {
                    InputEvent::SessionEnd => {
                        return io
                            .prompt(Bytes::new(), "", Some(EventType::SessionEnd))
                            .await;
                    }
                    InputEvent::NoInput => {
                        io.prompt(self.no_input.clone(), "I did not hear an answer.", None)
                            .await?
                    }
                    InputEvent::StartOfDtmf => io.event(EventType::StartOfInput).await?,
                    InputEvent::CustomEvent if event.name == "repeat_welcome" => {
                        self.welcome(io).await?
                    }
                    InputEvent::CustomEvent => io.respond(Default::default()).await?,
                    _ => {}
                },
                Input::AudioInput(frame) => {
                    let samples = io.normalize(&frame)?;
                    let (start, mut end) = io.vad.observe(&samples);
                    end |= frame.is_single_utterance && io.vad.end();
                    if start {
                        io.event(EventType::StartOfInput).await?;
                    }
                    if echo_caller_audio {
                        speaking |= start;
                        let samples = if speaking {
                            &samples[..samples.len().min(MAX_ECHO.saturating_sub(recording.len()))]
                        } else {
                            &samples[samples.len().saturating_sub(PREROLL)..]
                        };
                        recording.extend(samples.iter().copied().map(audio::to_mulaw));
                        if !speaking && recording.len() > PREROLL {
                            recording.drain(..recording.len() - PREROLL);
                        }
                    }
                    if end {
                        io.event(EventType::EndOfInput).await?;
                        if echo_caller_audio {
                            speaking = false;
                            io.prompt(std::mem::take(&mut recording).into(), "", None)
                                .await?;
                        } else {
                            io.respond(Default::default()).await?;
                        }
                    }
                }
            }
        }
    }
}

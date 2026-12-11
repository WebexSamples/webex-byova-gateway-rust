use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt, stream::SplitStream};
use googleapis_tonic_google_cloud_ces_v1::google::cloud::ces::v1::{
    BidiSessionClientMessage, BidiSessionServerMessage, EndSession, GoAway, InterruptionSignal,
    RecognitionResult, SessionOutput, bidi_session_client_message::MessageType as Client,
    bidi_session_server_message::MessageType as Server, session_input::InputType as Media,
    session_output::OutputType,
};
use serde_json::{Value, json};
use tokio::{net::TcpStream, task::JoinHandle};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, client::IntoClientRequest, protocol::WebSocketConfig},
};

const MAX_MESSAGE: usize = 256 * 1024;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) struct Incoming {
    source: SplitStream<Socket>,
    writer: JoinHandle<Result<()>>,
    writer_done: bool,
}

pub(super) async fn open(
    url: &str,
    token: &str,
    mut messages: impl tokio_stream::Stream<Item = BidiSessionClientMessage> + Send + Unpin + 'static,
) -> Result<Incoming> {
    let mut request = url.into_client_request()?;
    let mut authorization: tokio_tungstenite::tungstenite::http::HeaderValue =
        format!("Bearer {token}").parse()?;
    authorization.set_sensitive(true);
    request.headers_mut().insert("authorization", authorization);
    request
        .headers_mut()
        .insert("content-type", "application/json".parse()?);
    let config = WebSocketConfig::default()
        .max_frame_size(Some(MAX_MESSAGE))
        .max_message_size(Some(MAX_MESSAGE))
        .max_write_buffer_size(MAX_MESSAGE * 2);
    let (socket, _) = tokio::time::timeout(
        Duration::from_secs(15),
        connect_async_with_config(request, Some(config), true),
    )
    .await??;
    let (mut sink, source) = socket.split();
    let writer = tokio::spawn(async move {
        while let Some(message) = messages.next().await {
            let json = serialize(message)?.to_string();
            tokio::time::timeout(
                Duration::from_secs(3),
                sink.send(Message::Text(json.into())),
            )
            .await??;
        }
        Ok(())
    });
    Ok(Incoming {
        source,
        writer,
        writer_done: false,
    })
}

impl Drop for Incoming {
    fn drop(&mut self) {
        self.writer.abort();
    }
}

impl Incoming {
    pub(super) async fn message(&mut self) -> Result<Option<BidiSessionServerMessage>> {
        loop {
            let message = tokio::select! {
                message = self.source.next() => message,
                result = &mut self.writer, if !self.writer_done => {
                    self.writer_done = true;
                    result??;
                    continue;
                }
            };
            match message.transpose()? {
                Some(Message::Text(data)) => return parse(data.as_bytes()).map(Some),
                Some(Message::Binary(data)) => return parse(&data).map(Some),
                Some(Message::Ping(_) | Message::Pong(_)) => {}
                Some(Message::Close(_)) | None => return Ok(None),
                _ => bail!("invalid Google CES WebSocket frame"),
            }
        }
    }
}

fn serialize(message: BidiSessionClientMessage) -> Result<Value> {
    match message.message_type.context("empty Google CES request")? {
        Client::Config(config) => {
            let input = config
                .input_audio_config
                .context("missing input audio config")?;
            let output = config
                .output_audio_config
                .context("missing output audio config")?;
            let mut json = json!({
                "session": config.session,
                "inputAudioConfig": {"audioEncoding": input.audio_encoding().as_str_name(), "sampleRateHertz": input.sample_rate_hertz},
                "outputAudioConfig": {"audioEncoding": output.audio_encoding().as_str_name(), "sampleRateHertz": output.sample_rate_hertz},
                "enableTextStreaming": config.enable_text_streaming,
            });
            if !config.deployment.is_empty() {
                json["deployment"] = config.deployment.into();
            }
            if !config.entry_agent.is_empty() {
                json["entryAgent"] = config.entry_agent.into();
            }
            Ok(json!({"config": json}))
        }
        Client::RealtimeInput(input) => {
            let value = match input.input_type.context("empty Google CES input")? {
                Media::Audio(bytes) => json!({"audio": STANDARD.encode(bytes)}),
                Media::Dtmf(digits) => json!({"dtmf": digits}),
                Media::Text(text) => json!({"text": text}),
                Media::Event(event) => json!({"event": {"event": event.event}}),
                _ => bail!("unsupported Google CES input"),
            };
            Ok(json!({"realtimeInput": value}))
        }
    }
}

fn parse(data: &[u8]) -> Result<BidiSessionServerMessage> {
    let value: Value = serde_json::from_slice(data)?;
    let field = |camel, snake| {
        value
            .get(camel)
            .or_else(|| value.get(snake))
            .filter(|value| !value.is_null())
    };
    let message_type = if let Some(end) = field("endSession", "end_session") {
        Some(Server::EndSession(end_session(end)))
    } else if field("goAway", "go_away").is_some() {
        Some(Server::GoAway(GoAway {}))
    } else if let Some(output) = field("sessionOutput", "session_output") {
        let output_type = if let Some(end) = output
            .get("endSession")
            .or_else(|| output.get("end_session"))
        {
            Some(OutputType::EndSession(end_session(end)))
        } else if let Some(audio) = output["audio"].as_str() {
            Some(OutputType::Audio(STANDARD.decode(audio)?.into()))
        } else {
            output["text"]
                .as_str()
                .map(|text| OutputType::Text(text.into()))
        };
        Some(Server::SessionOutput(SessionOutput {
            output_type,
            turn_completed: output
                .get("turnCompleted")
                .or_else(|| output.get("turn_completed"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
            ..Default::default()
        }))
    } else if let Some(recognition) = field("recognitionResult", "recognition_result") {
        Some(Server::RecognitionResult(RecognitionResult {
            transcript: recognition["transcript"]
                .as_str()
                .unwrap_or_default()
                .into(),
        }))
    } else {
        field("interruptionSignal", "interruption_signal").map(|signal| {
            Server::InterruptionSignal(InterruptionSignal {
                barge_in: signal
                    .get("bargeIn")
                    .or_else(|| signal.get("barge_in"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
        })
    };
    Ok(BidiSessionServerMessage { message_type })
}

fn end_session(end: &Value) -> EndSession {
    EndSession {
        metadata: end["metadata"]
            .as_object()
            .cloned()
            .map(crate::websocket::to_struct),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ces_socket_decodes_handoff_and_audio() {
        let end = parse(br#"{"sessionOutput":{"endSession":{"metadata":{"session_escalated":true,"params":{"routing_hint":"billing"}}}}}"#).unwrap();
        assert!(matches!(
            end.message_type,
            Some(Server::SessionOutput(SessionOutput {
                output_type: Some(OutputType::EndSession(EndSession { metadata: Some(_) })),
                ..
            }))
        ));
        let audio = parse(br#"{"sessionOutput":{"audio":"/w==","turnCompleted":true}}"#).unwrap();
        assert!(
            matches!(audio.message_type, Some(Server::SessionOutput(SessionOutput {
            output_type: Some(OutputType::Audio(bytes)), turn_completed: true, ..
        })) if bytes.as_ref() == [255])
        );
    }
}

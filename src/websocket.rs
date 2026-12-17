use std::{collections::HashMap, net::SocketAddr, time::Duration};

use anyhow::{Result, bail, ensure};
use axum::{
    Router,
    extract::{
        ConnectInfo, State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::get,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost_types::{Struct, Value as ProtoValue, value::Kind};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    auth::Auth,
    config::Transport,
    proto::{
        DtmfDigits, DtmfInputs, EventInput, VoiceInput, VoiceVaRequest, VoiceVaResponse,
        event_input::EventType, text_content::InputContent, voice_input::VoiceEncoding,
        voice_va_request::VoiceVaInputType as Input,
    },
    session::{Gateway, is_start, is_terminal, valid_id},
};

const MAX_MESSAGE: usize = 192 * 1024;
const FIRST_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct Service {
    gateway: Gateway,
    auth: Auth,
}

pub fn router(gateway: Gateway, auth: Auth) -> Router {
    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/v1/va", get(upgrade_voice))
        .route("/v1/listVirtualAgents", get(upgrade_discovery))
        .with_state(Service { gateway, auth })
}

async fn upgrade_voice(
    State(service): State<Service>,
    peer: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(service, peer.0, headers, ws, false).await
}

async fn upgrade_discovery(
    State(service): State<Service>,
    peer: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(service, peer.0, headers, ws, true).await
}

async fn upgrade(
    service: Service,
    peer: SocketAddr,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
    discovery: bool,
) -> Response {
    if service.gateway.shutdown().is_cancelled() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let auth = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    if service
        .auth
        .authorize(auth, peer.ip().is_loopback())
        .await
        .is_err()
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.max_message_size(MAX_MESSAGE)
        .max_frame_size(MAX_MESSAGE)
        .max_write_buffer_size(MAX_MESSAGE * 2)
        .on_upgrade(move |socket| async move {
            if discovery {
                discover(service.gateway, socket).await;
            } else {
                voice(service.gateway, socket).await;
            }
        })
}

async fn discover(gateway: Gateway, mut socket: WebSocket) {
    #[derive(Deserialize)]
    struct Discover {
        customer_org_id: String,
        #[serde(default, rename = "is_default_virtual_agent_enabled")]
        _is_default: bool,
    }
    let shutdown = gateway.shutdown();
    let first = tokio::select! {
        _ = shutdown.cancelled() => { close(&mut socket, 1001).await; return; }
        next = tokio::time::timeout(FIRST_TIMEOUT, read(&mut socket)) => next,
    };
    match first {
        Ok(Ok(Some(text)))
            if serde_json::from_str::<Discover>(&text)
                .is_ok_and(|v| valid_id(&v.customer_org_id)) =>
        {
            let agents: Vec<_> = gateway
                .list(Transport::Websocket)
                .into_iter()
                .map(|agent| {
                    json!({
                        "id": agent.virtual_agent_id, "name": agent.virtual_agent_name,
                        "description": agent.attributes.get("connector"),
                    })
                })
                .collect();
            if send(&mut socket, json!({"virtual_agents": agents}))
                .await
                .is_ok()
            {
                tokio::select! {
                    _ = shutdown.cancelled() => close(&mut socket, 1001).await,
                    _ = tokio::time::timeout(Duration::from_secs(5), read(&mut socket)) => close(&mut socket, 1000).await,
                }
            }
        }
        Ok(Ok(None)) => {}
        _ => reject(&mut socket, "listVirtualAgents", 1, "bad_request", 400).await,
    }
}

async fn voice(gateway: Gateway, mut socket: WebSocket) {
    let shutdown = gateway.shutdown();
    let first = tokio::select! {
        _ = shutdown.cancelled() => { close(&mut socket, 1001).await; return; }
        next = tokio::time::timeout(FIRST_TIMEOUT, read(&mut socket)) => next,
    };
    let text = match first {
        Ok(Ok(Some(text))) => text,
        Ok(Ok(None)) => return,
        _ => {
            reject(&mut socket, "unassigned", 1, "bad_request", 400).await;
            return;
        }
    };
    let Ok(Frame::Request {
        id,
        seq,
        mut request,
    }) = parse(&text)
    else {
        reject(&mut socket, "unassigned", 1, "bad_request", 400).await;
        return;
    };
    if !is_start(&request) {
        reject(&mut socket, &id, 1, "bad_request", 400).await;
        return;
    }
    let mut attachment = match gateway.attach(&request, Transport::Websocket).await {
        Ok(attachment) => attachment,
        Err(error) => {
            let (code, status) = match error.code() {
                tonic::Code::ResourceExhausted => ("rate_limit", 503),
                tonic::Code::AlreadyExists => ("bad_request", 409),
                tonic::Code::NotFound => ("bad_request", 404),
                _ => ("bad_request", 400),
            };
            reject(&mut socket, &id, 1, code, status).await;
            return;
        }
    };
    let mut last_seq = seq;
    let mut server_seq = 0;
    let mut pending = request.voice_va_input_type.take();
    let input = attachment.input.clone();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => { close(&mut socket, 1001).await; return; }
            next = read(&mut socket), if pending.is_none() => {
                let text = match next {
                    Ok(Some(text)) => text,
                    Ok(None) => return,
                    Err(_) => { reject(&mut socket, &id, server_seq + 1, "bad_request", 400).await; return; }
                };
                match parse(&text) {
                    Ok(Frame::Ping { id: incoming, seq }) if incoming == id && seq > last_seq => {
                        last_seq = seq;
                        if send(&mut socket, envelope("PONG", seq, &id)).await.is_err() { return; }
                    }
                    Ok(Frame::Request { id: incoming, seq, mut request })
                        if incoming == id && seq > last_seq && !is_start(&request)
                            && attachment.validate(&request).is_ok() => {
                        last_seq = seq;
                        pending = request.voice_va_input_type.take();
                    }
                    _ => { reject(&mut socket, &id, server_seq + 1, "bad_request", 400).await; return; }
                }
            }
            permit = input.reserve(), if pending.is_some() && !input.is_closed() => {
                if let Ok(permit) = permit {
                    permit.send(pending.take().expect("pending socket input"));
                }
            }
            response = attachment.output.recv() => {
                let Some(response) = response else {
                    close(&mut socket, 1000).await;
                    return;
                };
                server_seq += 1;
                let terminal = is_terminal(&response);
                let mut value = envelope("VOICE_VA_RESPONSE", server_seq, &id);
                value["payload"] = payload(response);
                if send(&mut socket, value).await.is_err() { return; }
                if terminal {
                    let peer_timeout = tokio::time::sleep(Duration::from_secs(30));
                    tokio::pin!(peer_timeout);
                    loop {
                        tokio::select! {
                            _ = shutdown.cancelled() => { close(&mut socket, 1001).await; }
                            _ = &mut peer_timeout => { close(&mut socket, 1000).await; }
                            next = read(&mut socket) => {
                                if let Ok(Some(text)) = next {
                                    match parse(&text) {
                                        Ok(Frame::Ping { id: incoming, seq }) if incoming == id && seq > last_seq => {
                                            last_seq = seq;
                                            if send(&mut socket, envelope("PONG", seq, &id)).await.is_err() { return; }
                                            continue;
                                        }
                                        Ok(Frame::Request { id: peer_id, request, .. }) if peer_id == id
                                            && matches!(&request.voice_va_input_type,
                                                Some(Input::EventInput(event)) if event.event_type() == EventType::SessionEnd) => {
                                            close(&mut socket, 1000).await;
                                        }
                                        _ => continue,
                                    }
                                }
                            }
                        }
                        return;
                    }
                }
            }
        }
    }
}

async fn read(socket: &mut WebSocket) -> Result<Option<axum::extract::ws::Utf8Bytes>> {
    loop {
        match socket.recv().await {
            Some(Ok(Message::Text(text))) => return Ok(Some(text)),
            Some(Ok(Message::Close(_))) | None => return Ok(None),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            _ => bail!("invalid socket frame"),
        }
    }
}

async fn send(socket: &mut WebSocket, value: Value) -> Result<()> {
    tokio::time::timeout(
        WRITE_TIMEOUT,
        socket.send(Message::Text(value.to_string().into())),
    )
    .await??;
    Ok(())
}

async fn close(socket: &mut WebSocket, code: u16) {
    let _ = tokio::time::timeout(
        WRITE_TIMEOUT,
        socket.send(Message::Close(Some(CloseFrame {
            code,
            reason: "".into(),
        }))),
    )
    .await;
}

async fn reject(socket: &mut WebSocket, id: &str, seq: u64, code: &str, status: u16) {
    let mut value = envelope("ERROR", seq, id);
    value["code"] = json!(code);
    value["status"] = json!(status);
    value["detail"] = json!("WebSocket request rejected");
    let _ = send(socket, value).await;
    close(socket, if status == 503 { 1013 } else { 1002 }).await;
}

fn envelope(message_type: &str, seq: u64, id: &str) -> Value {
    json!({"type": message_type, "seq": seq, "ts": OffsetDateTime::now_utc().format(&Rfc3339).expect("UTC time is RFC3339"),
        "conversation_id": id})
}

enum Frame {
    Ping {
        id: String,
        seq: u64,
    },
    Request {
        id: String,
        seq: u64,
        request: Box<VoiceVaRequest>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum Envelope {
    #[serde(rename = "PING")]
    Ping {
        conversation_id: String,
        seq: u64,
        #[serde(rename = "ts", with = "time::serde::rfc3339")]
        _timestamp: OffsetDateTime,
        #[serde(rename = "metadata", default)]
        metadata: Value,
    },
    #[serde(rename = "VOICE_VA_REQUEST")]
    Request {
        conversation_id: String,
        seq: u64,
        #[serde(rename = "ts", with = "time::serde::rfc3339")]
        _timestamp: OffsetDateTime,
        #[serde(rename = "metadata", default)]
        metadata: Value,
        payload: Box<RequestFields>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestFields {
    conversation_id: String,
    customer_org_id: String,
    virtual_agent_id: Option<String>,
    #[serde(default)]
    allow_partial_responses: bool,
    vendor_specific_config: Option<String>,
    #[serde(default)]
    additional_info: Value,
    voice_va_input_type: InputFields,
}

#[derive(Deserialize)]
enum InputFields {
    #[serde(rename = "audio_input")]
    Audio(AudioFields),
    #[serde(rename = "dtmf_input")]
    Dtmf(DtmfFields),
    #[serde(rename = "event_input")]
    Event(EventFields),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AudioFields {
    caller_audio_b64: Option<String>,
    encoding: String,
    sample_rate_hertz: i32,
    #[serde(default, with = "time::serde::rfc3339::option")]
    audio_timestamp: Option<OffsetDateTime>,
    language_code: Option<String>,
    is_single_utterance: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DtmfFields {
    dtmf_events: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventFields {
    event_type: String,
    name: Option<String>,
    #[serde(default)]
    parameters: Value,
}

fn parse(data: &str) -> Result<Frame> {
    let envelope: Envelope = serde_json::from_str(data)?;
    match envelope {
        Envelope::Ping {
            conversation_id,
            seq,
            metadata,
            ..
        } => {
            checked_envelope(&conversation_id, seq, metadata)?;
            Ok(Frame::Ping {
                id: conversation_id,
                seq,
            })
        }
        Envelope::Request {
            conversation_id,
            seq,
            metadata,
            payload,
            ..
        } => {
            checked_envelope(&conversation_id, seq, metadata)?;
            ensure!(
                conversation_id == payload.conversation_id,
                "envelope ID mismatch"
            );
            let input = match payload.voice_va_input_type {
                InputFields::Audio(fields) => {
                    let encoding = VoiceEncoding::from_str_name(&fields.encoding)
                        .ok_or_else(|| anyhow::anyhow!("unknown audio encoding"))?;
                    let data = fields.caller_audio_b64.as_deref().unwrap_or_default();
                    ensure!(
                        data.len() <= crate::audio::MAX_FRAME.div_ceil(3) * 4,
                        "audio too large"
                    );
                    let language_code = fields.language_code.unwrap_or_default();
                    ensure!(language_code.len() <= 64, "invalid language code");
                    Input::AudioInput(VoiceInput {
                        caller_audio: STANDARD.decode(data)?.into(),
                        encoding: encoding as i32,
                        sample_rate_hertz: fields.sample_rate_hertz,
                        audio_timestamp: fields.audio_timestamp.map(|time| {
                            prost_types::Timestamp {
                                seconds: time.unix_timestamp(),
                                nanos: time.nanosecond() as i32,
                            }
                        }),
                        language_code,
                        is_single_utterance: fields.is_single_utterance.unwrap_or(false),
                    })
                }
                InputFields::Dtmf(fields) => {
                    ensure!(
                        (1..=64).contains(&fields.dtmf_events.len()),
                        "invalid DTMF count"
                    );
                    let dtmf_events = fields
                        .dtmf_events
                        .into_iter()
                        .map(|value| {
                            DtmfDigits::from_str_name(&value)
                                .map(|digit| digit as i32)
                                .ok_or_else(|| anyhow::anyhow!("unknown DTMF digit"))
                        })
                        .collect::<Result<_>>()?;
                    Input::DtmfInput(DtmfInputs { dtmf_events })
                }
                InputFields::Event(fields) => {
                    let event_type = EventType::from_str_name(&fields.event_type)
                        .ok_or_else(|| anyhow::anyhow!("unknown event type"))?;
                    Input::EventInput(EventInput {
                        event_type: event_type as i32,
                        name: fields.name.unwrap_or_default(),
                        parameters: Some(to_struct(map(fields.parameters)?)),
                    })
                }
            };
            let additional_info = map(payload.additional_info)?
                .into_iter()
                .map(|(key, value)| {
                    if let Value::String(value) = value {
                        Ok((key, value))
                    } else {
                        bail!("invalid additional info")
                    }
                })
                .collect::<Result<HashMap<_, _>>>()?;
            Ok(Frame::Request {
                id: conversation_id,
                seq,
                request: Box::new(VoiceVaRequest {
                    conversation_id: payload.conversation_id,
                    customer_org_id: payload.customer_org_id,
                    virtual_agent_id: payload.virtual_agent_id.unwrap_or_default(),
                    allow_partial_responses: payload.allow_partial_responses,
                    vendor_specific_config: payload.vendor_specific_config.unwrap_or_default(),
                    voice_va_input_type: Some(input),
                    additional_info,
                }),
            })
        }
    }
}

fn checked_envelope(id: &str, seq: u64, metadata: Value) -> Result<()> {
    ensure!(seq > 0 && valid_id(id), "invalid envelope");
    map(metadata)?;
    Ok(())
}

fn map(value: Value) -> Result<Map<String, Value>> {
    match value {
        Value::Null => Ok(Map::new()),
        Value::Object(data) => Ok(data),
        Value::Array(entries) => {
            let mut map = Map::new();
            for entry in entries {
                let Value::Object(mut entry) = entry else {
                    bail!("invalid map entry");
                };
                ensure!(entry.len() == 2, "invalid map entry");
                let Some(Value::String(key)) = entry.remove("key") else {
                    bail!("missing map key");
                };
                let Some(value) = entry.remove("value") else {
                    bail!("missing map value");
                };
                ensure!(map.insert(key, value).is_none(), "duplicate map entry");
            }
            Ok(map)
        }
        _ => bail!("invalid map"),
    }
}

pub(crate) fn to_struct(map: Map<String, Value>) -> Struct {
    Struct {
        fields: map
            .into_iter()
            .map(|(key, value)| (key, to_proto(value)))
            .collect(),
    }
}

fn to_proto(value: Value) -> ProtoValue {
    let kind = match value {
        Value::String(value) => Kind::StringValue(value),
        Value::Number(value) => Kind::NumberValue(value.as_f64().unwrap_or_default()),
        Value::Bool(value) => Kind::BoolValue(value),
        Value::Null => Kind::NullValue(0),
        Value::Array(values) => Kind::ListValue(prost_types::ListValue {
            values: values.into_iter().map(to_proto).collect(),
        }),
        Value::Object(value) => Kind::StructValue(to_struct(value)),
    };
    ProtoValue { kind: Some(kind) }
}

pub(crate) fn payload(response: VoiceVaResponse) -> Value {
    let mut data = json!({ "response_type": response.response_type().as_str_name() });
    if response.input_mode != 0 {
        data["input_mode"] = json!(response.input_mode().as_str_name());
    }
    if response.input_sensitive {
        data["input_sensitive"] = json!(true);
    }
    if let Some(config) = response.input_handling_config {
        let mut value = json!({});
        if let Some(dtmf) = config.dtmf_config {
            value["dtmf_config"] = json!({
                "dtmf_input_length": dtmf.dtmf_input_length,
                "inter_digit_timeout_msec": dtmf.inter_digit_timeout_msec,
                "termchar": dtmf.termchar().as_str_name(),
            });
        }
        if let Some(timers) = config.speech_timers {
            value["speech_timers"] = json!({"no_input_timeout_msec": timers.no_input_timeout_msec});
        }
        data["input_handling_config"] = value;
    }
    if !response.prompts.is_empty() {
        data["prompts"] = response
            .prompts
            .into_iter()
            .map(|prompt| {
                let mut value = json!({"is_barge_in_enabled": prompt.is_barge_in_enabled});
                if !prompt.text.is_empty() {
                    value["text"] = json!(prompt.text);
                }
                if !prompt.audio_uri.is_empty() {
                    value["audio_uri"] = json!(prompt.audio_uri);
                } else {
                    value["audio_content_b64"] = json!(STANDARD.encode(prompt.audio_content));
                }
                value
            })
            .collect();
    }
    if !response.output_events.is_empty() {
        data["output_events"] = response
            .output_events
            .into_iter()
            .map(|event| {
                let mut value = json!({"event_type": event.event_type().as_str_name()});
                if !event.name.is_empty() {
                    value["name"] = json!(event.name);
                }
                if let Some(metadata) = event.metadata {
                    value["metadata"] = metadata
                        .fields
                        .into_iter()
                        .filter_map(|(key, value)| match value.kind {
                            Some(Kind::StringValue(value)) => Some((key, Value::String(value))),
                            _ => None,
                        })
                        .collect::<Map<_, _>>()
                        .into();
                }
                value
            })
            .collect();
    }
    if let Some(content) = response.session_summary
        && let Some(InputContent::Text(text)) = content.input_content
    {
        data["session_summary"] = json!({"text": text, "language_code": content.language_code});
    }
    data
}

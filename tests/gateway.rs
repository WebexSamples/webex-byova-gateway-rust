use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Server};
use webex_byova_gateway::{
    auth::{Auth, KeyCache},
    config::{Config, Transport},
    grpc,
    proto::{
        DtmfInputs, EventInput, ListVaRequest, VoiceVaRequest, VoiceVaResponse,
        event_input::EventType as InputEvent, output_event::EventType,
        voice_va_request::VoiceVaInputType, voice_va_response::ResponseType,
        voice_virtual_agent_client::VoiceVirtualAgentClient,
        voice_virtual_agent_server::VoiceVirtualAgentServer,
    },
    session::Gateway,
    websocket,
};

#[tokio::test]
async fn grpc_list_half_close_no_input_and_transfer() {
    let (mut client, health, _, gateway) = start().await;
    let health = health.clone();
    let check = tonic_health::pb::health_client::HealthClient::new(health)
        .check(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(check.into_inner().status, 1);
    let list = client
        .list_virtual_agents(ListVaRequest {
            customer_org_id: "org".into(),
            is_default_virtual_agent_enabled: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.virtual_agents.len(), 1);
    assert!(list.virtual_agents[0].is_default);

    let mut response = client
        .process_caller_input(tokio_stream::iter([event(InputEvent::SessionStart)]))
        .await
        .unwrap()
        .into_inner();
    let greeting = recv_grpc(&mut response).await;
    assert!(greeting.prompts[0].audio_content.starts_with(b"RIFF"));
    assert_eq!(
        greeting
            .input_handling_config
            .unwrap()
            .speech_timers
            .unwrap()
            .no_input_timeout_msec,
        5000
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(350), response.message())
            .await
            .expect("completed turn releases the half-closed stream promptly")
            .unwrap()
            .is_none()
    );
    assert_eq!(gateway.status()["active_sessions"], 1);

    let mut response = client
        .process_caller_input(tokio_stream::iter([event(InputEvent::NoInput)]))
        .await
        .unwrap()
        .into_inner();
    let prompt = recv_grpc(&mut response).await;
    assert!(prompt.prompts[0].text.contains("did not hear"));
    assert!(response.message().await.unwrap().is_none());

    let mut dtmf = event(InputEvent::CustomEvent);
    dtmf.voice_va_input_type = Some(VoiceVaInputType::DtmfInput(DtmfInputs {
        dtmf_events: vec![5],
    }));
    let mut response = client
        .process_caller_input(tokio_stream::iter([dtmf]))
        .await
        .unwrap()
        .into_inner();
    let transfer = recv_grpc(&mut response).await;
    assert_eq!(
        transfer.output_events[0].event_type(),
        EventType::TransferToAgent
    );
    assert!(transfer.prompts[0].audio_content.starts_with(b"RIFF"));
    assert_eq!(
        transfer
            .input_handling_config
            .unwrap()
            .speech_timers
            .unwrap()
            .no_input_timeout_msec,
        0
    );
    assert!(response.message().await.unwrap().is_none());
    idle(&gateway).await;
}

#[tokio::test]
async fn grpc_concurrent_stream_rejection_failed_stream_cleanup_and_session_capacity() {
    let (mut client, _, _, gateway) = start().await;
    let (tx, rx) = mpsc::channel(1);
    tx.send(event(InputEvent::SessionStart)).await.unwrap();
    let mut active = client
        .process_caller_input(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    assert!(recv_grpc(&mut active).await.prompts.len() == 1);

    let mut duplicate = client
        .process_caller_input(tokio_stream::iter([event(InputEvent::SessionStart)]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        duplicate.message().await.unwrap_err().code(),
        tonic::Code::AlreadyExists
    );

    let mut second = event(InputEvent::SessionStart);
    second.conversation_id = "another".into();
    let mut at_capacity = client
        .process_caller_input(tokio_stream::iter([second]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        at_capacity.message().await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );

    let mut sparse_audio = event(InputEvent::CustomEvent);
    sparse_audio.customer_org_id.clear();
    sparse_audio.conversation_id.clear();
    sparse_audio.voice_va_input_type = Some(VoiceVaInputType::AudioInput(
        webex_byova_gateway::proto::VoiceInput {
            caller_audio: vec![255; 3].into(),
            ..Default::default()
        },
    ));
    tx.send(sparse_audio).await.unwrap();

    let mut continuation = event(InputEvent::NoInput);
    continuation.customer_org_id.clear();
    continuation.conversation_id.clear();
    tx.send(continuation).await.unwrap();
    assert!(
        recv_grpc(&mut active).await.prompts[0]
            .text
            .contains("did not hear")
    );

    let mut invalid = event(InputEvent::NoInput);
    invalid.customer_org_id = "wrong-organization".into();
    tx.send(invalid).await.unwrap();
    let error = active.message().await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    idle(&gateway).await;
}

#[tokio::test]
async fn websocket_discovery_chunks_ping_transfer_and_peer_close() {
    let (_, _, addr, gateway) = start().await;
    let (mut discovery, _) = connect_async(format!("ws://{addr}/v1/listVirtualAgents"))
        .await
        .unwrap();
    discovery
        .send(Message::Text(
            json!({"customer_org_id": "org", "unknown": true})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let agents: Value = read_ws(&mut discovery).await;
    assert_eq!(
        agents["virtual_agents"][0]["id"],
        "Local Audio: Local Playback"
    );
    discovery.close(None).await.unwrap();

    let (mut socket, _) = connect_async(format!("ws://{addr}/v1/va")).await.unwrap();
    write_ws(
        &mut socket,
        frame(
            1,
            json!({"event_input": {"event_type": "SESSION_START",
        "parameters": [{"key":"type","value":"fixture"}]}}),
        ),
    )
    .await;
    let mut seq = 0;
    let mut chunks = 0;
    loop {
        let next = read_ws(&mut socket).await;
        seq += 1;
        assert_eq!(next["seq"], seq);
        let payload = &next["payload"];
        assert_eq!(payload["input_mode"], "INPUT_VOICE_DTMF");
        assert_eq!(
            payload["input_handling_config"]["dtmf_config"]["dtmf_input_length"],
            1
        );
        assert_eq!(
            payload["input_handling_config"]["speech_timers"]["no_input_timeout_msec"],
            30_000
        );
        if payload["response_type"] == "FINAL" {
            assert_eq!(payload["prompts"][0]["audio_content_b64"], "");
            break;
        }
        assert_eq!(payload["response_type"], "CHUNK");
        assert!(
            !payload["prompts"][0]["audio_content_b64"]
                .as_str()
                .unwrap()
                .starts_with("UklGR")
        );
        chunks += 1;
    }
    assert!(chunks > 1);

    write_ws(&mut socket, json!({"type":"PING", "seq":100, "ts":"2026-12-11T12:00:00Z", "conversation_id":"call", "metadata":[] })).await;
    let pong = read_ws(&mut socket).await;
    assert_eq!(pong["type"], "PONG");
    assert_eq!(pong["seq"], 100);

    write_ws(
        &mut socket,
        frame(
            101,
            json!({"dtmf_input": {"dtmf_events": ["DTMF_DIGIT_FIVE"]}}),
        ),
    )
    .await;
    loop {
        let next = read_ws(&mut socket).await;
        seq += 1;
        assert_eq!(next["seq"], seq);
        let payload = &next["payload"];
        if payload["response_type"] == "FINAL" {
            assert_eq!(
                payload["output_events"][0]["event_type"],
                "TRANSFER_TO_AGENT"
            );
            assert_eq!(payload["prompts"][0]["audio_content_b64"], "");
            assert_eq!(
                payload["input_handling_config"]["speech_timers"]["no_input_timeout_msec"],
                0
            );
            break;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), socket.next())
            .await
            .is_err()
    );
    write_ws(
        &mut socket,
        json!({"type":"PING", "seq":102, "ts":"2026-12-11T12:00:00Z", "conversation_id":"call"}),
    )
    .await;
    assert_eq!(read_ws(&mut socket).await["seq"], 102);
    socket.close(None).await.unwrap();
    idle(&gateway).await;
}

#[tokio::test]
async fn websocket_rejects_out_of_order_frames_and_releases_call() {
    let (_, _, addr, gateway) = start().await;
    let (mut socket, _) = connect_async(format!("ws://{addr}/v1/va")).await.unwrap();
    write_ws(
        &mut socket,
        frame(1, json!({"event_input": {"event_type": "SESSION_START"}})),
    )
    .await;
    while read_ws(&mut socket).await["payload"]["response_type"] != "FINAL" {}
    write_ws(
        &mut socket,
        frame(1, json!({"event_input": {"event_type": "SESSION_END"}})),
    )
    .await;
    let response = read_ws(&mut socket).await;
    assert_eq!(response["type"], "ERROR");
    assert_eq!(response["status"], 400);
    idle(&gateway).await;
}

#[tokio::test]
async fn websocket_advertises_input_overrides_and_handles_a_custom_event() {
    let mut config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
    let input = &mut config.websocket.as_mut().unwrap().input_handling;
    input.no_input_timeout_msec = Some(7000);
    input.dtmf_input_length = Some(3);
    input.inter_digit_timeout_msec = Some(1500);
    input.termchar = Some("DTMF_DIGIT_STAR".into());
    let (_, _, addr, gateway) = start_config(config).await;
    let (mut socket, _) = connect_async(format!("ws://{addr}/v1/va")).await.unwrap();
    write_ws(
        &mut socket,
        frame(1, json!({"event_input": {"event_type": "SESSION_START"}})),
    )
    .await;

    let greeting = read_ws(&mut socket).await;
    assert_eq!(
        greeting["payload"]["input_handling_config"],
        json!({
            "dtmf_config": {
                "dtmf_input_length": 3,
                "inter_digit_timeout_msec": 1500,
                "termchar": "DTMF_DIGIT_STAR"
            },
            "speech_timers": {"no_input_timeout_msec": 7000}
        })
    );
    while read_ws(&mut socket).await["payload"]["response_type"] != "FINAL" {}

    write_ws(
        &mut socket,
        frame(
            2,
            json!({"event_input": {
                "event_type": "CUSTOM_EVENT", "name": "repeat_welcome"
            }}),
        ),
    )
    .await;
    let repeated = read_ws(&mut socket).await;
    assert_eq!(repeated["payload"]["response_type"], "CHUNK");
    assert_eq!(
        repeated["payload"]["prompts"],
        greeting["payload"]["prompts"]
    );
    while read_ws(&mut socket).await["payload"]["response_type"] != "FINAL" {}
    socket.close(None).await.unwrap();
    idle(&gateway).await;
}

#[tokio::test]
async fn jwt_required_on_sandbox_profiles() {
    let config = Config::load(std::path::Path::new("config/sandbox.example.yaml")).unwrap();
    let keys = Arc::new(KeyCache::new().unwrap());
    let profile = config.grpc.as_ref().unwrap();
    let auth = Auth::new(profile, keys);
    assert_eq!(
        auth.authorize(None, true).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    assert!(auth.authorize(Some("Bearer invalid"), false).await.is_err());
    let mut invalid = config.clone();
    invalid
        .grpc
        .as_mut()
        .unwrap()
        .allow_unauthenticated_loopback = true;
    assert!(invalid.validate().is_err());
    let mut invalid = config;
    invalid
        .websocket
        .as_mut()
        .unwrap()
        .jwt
        .as_mut()
        .unwrap()
        .schema_id = "other".into();
    assert!(invalid.validate().is_err());
}

async fn start() -> (
    VoiceVirtualAgentClient<Channel>,
    Channel,
    SocketAddr,
    Gateway,
) {
    let mut config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
    config.max_sessions = 1;
    start_config(config).await
}

async fn start_config(
    config: Config,
) -> (
    VoiceVirtualAgentClient<Channel>,
    Channel,
    SocketAddr,
    Gateway,
) {
    let shutdown = CancellationToken::new();
    let gateway = Gateway::new(config.clone(), shutdown.clone())
        .await
        .unwrap();
    let grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc.local_addr().unwrap();
    let ws_addr = ws.local_addr().unwrap();
    let keys = Arc::new(KeyCache::new().unwrap());
    let service = grpc::Service {
        gateway: gateway.clone(),
        auth: Auth::new(config.grpc.as_ref().unwrap(), keys.clone()),
    };
    let health = tonic_health::pb::health_server::HealthServer::new(grpc::Health(gateway.clone()));
    tokio::spawn(
        Server::builder()
            .add_service(health)
            .add_service(VoiceVirtualAgentServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(grpc)),
    );
    let app = websocket::router(
        gateway.clone(),
        Auth::new(config.websocket.as_ref().unwrap(), keys),
    );
    tokio::spawn(async move {
        axum::serve(ws, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    let channel = Channel::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    assert_eq!(gateway.list(Transport::Websocket).len(), 1);
    (
        VoiceVirtualAgentClient::new(channel.clone()),
        channel,
        ws_addr,
        gateway,
    )
}

#[tokio::test]
#[ignore = "requires AWS credentials, a sandbox Lex bot, and two spoken WAV fixtures"]
async fn lex_live_voice_and_handoff() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use webex_byova_gateway::{
        audio::load_prompt,
        config::{LexDiscoveryConfig, ProviderConfig},
        proto::{DtmfDigits, VoiceInput, voice_input::VoiceEncoding},
    };

    let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("missing {name}"));
    let speech = |name: &str| load_prompt(std::path::Path::new(&env(name))).unwrap();
    let hotel = speech("BYOVA_LEX_LIVE_HOTEL_WAV");
    let agent = speech("BYOVA_LEX_LIVE_AGENT_WAV");
    let mut config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
    let bot_name = env("BYOVA_LEX_LIVE_BOT_NAME");
    let mut discovery = config.clone();
    discovery.lex_discovery.push(LexDiscoveryConfig {
        region: env("AWS_REGION"),
        locale: "en_US".into(),
        bot_names: vec![bot_name.clone()],
        transports: Vec::new(),
        include_draft_alias: false,
        initial_message: String::new(),
        no_input_text: None,
        transfer_intents: Vec::new(),
        barge_in_enabled: false,
    });
    let discovery = Gateway::new(discovery, CancellationToken::new())
        .await
        .unwrap();
    for (transport, prefix) in [
        (Transport::Grpc, "aws_lex_connector"),
        (Transport::Websocket, "aws_lex_websocket_connector"),
    ] {
        assert!(
            discovery
                .list(transport)
                .iter()
                .any(|agent| agent.virtual_agent_id == format!("{prefix}: {bot_name}"))
        );
    }
    config.agents[0].provider = ProviderConfig::Lex {
        region: env("AWS_REGION"),
        bot_id: env("BYOVA_LEX_LIVE_BOT_ID"),
        alias_id: env("BYOVA_LEX_LIVE_ALIAS_ID"),
        locale: "en_US".into(),
        initial_message: String::new(),
        no_input_text: None,
        transfer_intents: Vec::new(),
        barge_in_enabled: false,
    };
    let (mut client, _, addr, gateway) = start_config(config).await;
    let (tx, rx) = mpsc::channel(4);
    tx.send(event(InputEvent::SessionStart)).await.unwrap();
    let mut response = client
        .process_caller_input(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let assert_audio = |response: &VoiceVaResponse| {
        assert!(
            response.prompts.iter().any(|prompt| {
                let audio = &prompt.audio_content;
                audio.len() > 844
                    && audio.starts_with(b"RIFF")
                    && audio[44..].iter().any(|sample| *sample != 255)
                    && !prompt.is_barge_in_enabled
            }),
            "Expected audible WAV, got events {:?} and prompt sizes {:?}",
            response.output_events,
            response
                .prompts
                .iter()
                .map(|prompt| (prompt.audio_content.len(), &prompt.text))
                .collect::<Vec<_>>()
        );
    };
    assert!(lex_final(&mut response).await.prompts.is_empty());
    tx.send(event(InputEvent::NoInput)).await.unwrap();
    assert!(lex_final(&mut response).await.prompts.is_empty());
    let mut spoken = event(InputEvent::SessionStart);
    spoken.voice_va_input_type = Some(VoiceVaInputType::AudioInput(VoiceInput {
        caller_audio: hotel.clone(),
        encoding: VoiceEncoding::MulawFormat as i32,
        sample_rate_hertz: 8000,
        is_single_utterance: true,
        ..Default::default()
    }));
    tx.send(spoken).await.unwrap();
    let slot = lex_final(&mut response).await;
    assert_audio(&slot);
    assert!(
        slot.prompts
            .iter()
            .any(|prompt| prompt.text.to_lowercase().contains("city")),
        "{:?}",
        slot.prompts.iter().map(|p| &p.text).collect::<Vec<_>>()
    );
    tx.send(event(InputEvent::StartOfDtmf)).await.unwrap();
    let mut dtmf = event(InputEvent::StartOfDtmf);
    dtmf.voice_va_input_type = Some(VoiceVaInputType::DtmfInput(DtmfInputs {
        dtmf_events: vec![DtmfDigits::DtmfDigitSix as i32],
    }));
    tx.send(dtmf).await.unwrap();
    let keypad = lex_final(&mut response).await;
    assert!(keypad.output_events.is_empty());
    assert_audio(&keypad);
    tx.send(event(InputEvent::SessionEnd)).await.unwrap();
    assert!(
        lex_final(&mut response)
            .await
            .output_events
            .iter()
            .any(|e| e.event_type() == EventType::SessionEnd)
    );
    drop(tx);
    idle(&gateway).await;

    let (mut socket, _) = connect_async(format!("ws://{addr}/v1/va")).await.unwrap();
    write_ws(
        &mut socket,
        frame(1, json!({"event_input": {"event_type": "SESSION_START"}})),
    )
    .await;
    let _ = lex_ws_final(&mut socket).await;
    write_ws(
        &mut socket,
        frame(
            2,
            json!({"audio_input": {
                "caller_audio_b64": STANDARD.encode(agent), "encoding": "MULAW_FORMAT",
                "sample_rate_hertz": 8000, "is_single_utterance": true
            }}),
        ),
    )
    .await;
    let transfer = lex_ws_final(&mut socket).await;
    assert_eq!(
        transfer["output_events"][0]["event_type"], "TRANSFER_TO_AGENT",
        "{transfer}"
    );
    assert_eq!(transfer["output_events"][0]["name"], "lex_intent_failed");
    socket.close(None).await.unwrap();
    idle(&gateway).await;
}

async fn lex_final(response: &mut tonic::Streaming<VoiceVaResponse>) -> VoiceVaResponse {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let value = response.message().await.unwrap().unwrap();
            if value.response_type() == ResponseType::Final {
                return value;
            }
        }
    })
    .await
    .unwrap()
}

async fn lex_ws_final<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
) -> Value {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let value: Value =
                serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap();
            if value["payload"]["response_type"] == "FINAL" {
                return value["payload"].clone();
            }
        }
    })
    .await
    .unwrap()
}

fn event(event: InputEvent) -> VoiceVaRequest {
    VoiceVaRequest {
        conversation_id: "call".into(),
        customer_org_id: "org".into(),
        virtual_agent_id: String::new(),
        allow_partial_responses: true,
        vendor_specific_config: String::new(),
        additional_info: HashMap::new(),
        voice_va_input_type: Some(VoiceVaInputType::EventInput(EventInput {
            event_type: event as i32,
            ..Default::default()
        })),
    }
}

fn frame(seq: u64, payload: Value) -> Value {
    json!({"type": "VOICE_VA_REQUEST", "seq": seq, "ts": "2026-12-11T12:00:00Z", "conversation_id": "call",
        "payload": {"conversation_id": "call", "customer_org_id": "org", "voice_va_input_type": payload}})
}

async fn read_ws<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
) -> Value {
    let message = tokio::time::timeout(Duration::from_secs(4), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(&message.into_text().unwrap()).unwrap()
}

async fn write_ws<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    frame: Value,
) {
    socket
        .send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
}

async fn recv_grpc(response: &mut tonic::Streaming<VoiceVaResponse>) -> VoiceVaResponse {
    let value = tokio::time::timeout(Duration::from_secs(4), response.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(value.response_type(), ResponseType::Final);
    value
}

async fn idle(gateway: &Gateway) {
    tokio::time::timeout(Duration::from_secs(4), async {
        while gateway.status()["active_sessions"] != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn service_app_datasource_requires_one_owner_credential() {
    use serde_json::json;
    use webex_byova_gateway::config::DataSourceAuth;

    let config = Config::load(std::path::Path::new("config/sandbox.example.yaml")).unwrap();
    let auth = json!({
        "type": "service_app",
        "app_id_env": "APP_ID",
        "client_id_env": "APP_CLIENT_ID",
        "client_secret_env": "APP_CLIENT_SECRET",
        "org_id_env": "ORG_ID",
        "owner_oauth": {
            "client_id_env": "OWNER_CLIENT_ID",
            "client_secret_env": "OWNER_CLIENT_SECRET",
            "refresh_token_env": "OWNER_REFRESH_TOKEN"
        }
    });
    let check = |owner: serde_json::Value| {
        let mut config = config.clone();
        let auth: DataSourceAuth = serde_json::from_value(owner).unwrap();
        config.grpc.as_mut().unwrap().datasource = Some(webex_byova_gateway::config::DataSource {
            id_env: Some("DATASOURCE_ID".into()),
            auth,
        });
        config.validate()
    };
    assert!(check(auth.clone()).is_ok());
    let mut both = auth.clone();
    both["owner_token_env"] = "OWNER_TOKEN".into();
    assert!(check(both).is_err());
    let mut neither = auth;
    neither.as_object_mut().unwrap().remove("owner_oauth");
    assert!(check(neither).is_err());
}

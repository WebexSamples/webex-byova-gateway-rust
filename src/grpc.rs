use std::{pin::Pin, time::Duration};

use futures_util::{FutureExt, StreamExt};
use tokio::sync::mpsc;
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    audio::RATE,
    auth::Auth,
    config::Transport,
    proto::{
        ListVaRequest, ListVaResponse, VoiceVaRequest, VoiceVaResponse,
        event_input::EventType as InputEvent, output_event::EventType, voice_input::VoiceEncoding,
        voice_va_request::VoiceVaInputType as Input, voice_va_response::ResponseType,
        voice_virtual_agent_server::VoiceVirtualAgent,
    },
    session::{Gateway, is_start, is_terminal, valid_id},
};

#[derive(Clone)]
pub struct Service {
    pub gateway: Gateway,
    pub auth: Auth,
}

impl Service {
    async fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let header = request
            .metadata()
            .get("authorization")
            .and_then(|header| header.to_str().ok());
        self.auth
            .authorize(
                header,
                request
                    .remote_addr()
                    .is_some_and(|addr| addr.ip().is_loopback()),
            )
            .await
    }
}

#[tonic::async_trait]
impl VoiceVirtualAgent for Service {
    type ProcessCallerInputStream =
        Pin<Box<dyn Stream<Item = Result<VoiceVaResponse, Status>> + Send>>;

    async fn list_virtual_agents(
        &self,
        request: Request<ListVaRequest>,
    ) -> Result<Response<ListVaResponse>, Status> {
        self.authorize(&request).await?;
        if !valid_id(&request.get_ref().customer_org_id) {
            return Err(Status::invalid_argument("customer_org_id is required"));
        }
        let mut agents = self.gateway.list(Transport::Grpc);
        if !request.get_ref().is_default_virtual_agent_enabled {
            agents.iter_mut().for_each(|agent| agent.is_default = false);
        }
        Ok(Response::new(ListVaResponse {
            virtual_agents: agents,
        }))
    }

    async fn process_caller_input(
        &self,
        request: Request<Streaming<VoiceVaRequest>>,
    ) -> Result<Response<Self::ProcessCallerInputStream>, Status> {
        self.authorize(&request).await?;
        let gateway = self.gateway.clone();
        let mut incoming = request.into_inner();
        let (output, responses) = mpsc::channel(4);
        tokio::spawn(async move {
            if let Err(error) = relay(gateway, &mut incoming, &output).await {
                let reason = match error.message() {
                    "conversation already exists" => "existing_conversation",
                    "invalid conversation fields" => "invalid_conversation_fields",
                    "conversation identity is required" => "missing_conversation_identity",
                    "request changed conversation identity" => "changed_conversation_identity",
                    "invalid caller input" => "invalid_caller_input",
                    "SESSION_START is required" => "missing_session_start",
                    _ => "stream_error",
                };
                tracing::debug!(code = ?error.code(), reason, "gRPC caller stream ended with status");
                let _ = tokio::time::timeout(Duration::from_secs(2), output.send(Err(error))).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(responses))))
    }
}

async fn relay(
    gateway: Gateway,
    incoming: &mut (impl Stream<Item = Result<VoiceVaRequest, Status>> + Unpin),
    output: &mpsc::Sender<Result<VoiceVaResponse, Status>>,
) -> Result<(), Status> {
    let shutdown = gateway.shutdown();
    let first = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        _ = output.closed() => return Ok(()),
        message = tokio::time::timeout(Duration::from_secs(10), incoming.next()) =>
            message.map_err(|_| Status::deadline_exceeded("first request timed out"))?.transpose()?,
    };
    let Some(mut first) = first else {
        return Ok(());
    };
    normalize_caller_audio(&mut first);
    let mut attachment = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        _ = output.closed() => return Ok(()),
        attachment = gateway.attach(&first, Transport::Grpc) => attachment?,
    };
    let continuation = attachment.continuation_requested();
    tokio::pin!(continuation);
    let mut pending = first.voice_va_input_type.take();
    let input = attachment.input.clone();
    let mut half_closed = false;
    let mut buffered_request = None;
    let mut awaiting_turn_result = false;
    let mut final_sent = false;
    let mut deadline = Box::pin(tokio::time::sleep(Duration::ZERO));
    loop {
        let turn_finished = final_sent && pending.is_none() && buffered_request.is_none();
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = output.closed() => {
                if turn_finished { attachment.preserve(); }
                return Ok(());
            }
            _ = &mut continuation, if turn_finished => {
                attachment.preserve();
                tracing::debug!("gRPC continuation took over a completed turn");
                return Ok(());
            }
            _ = &mut deadline, if half_closed => {
                if awaiting_turn_result {
                    return Err(Status::deadline_exceeded("provider did not finish the turn"));
                }
                attachment.preserve();
                return Ok(());
            }
            request = async {
                match buffered_request.take() {
                    Some(request) => Some(request),
                    None => incoming.next().await,
                }
            }, if !half_closed && pending.is_none() => match request.transpose()? {
                Some(mut request) => {
                    normalize_caller_audio(&mut request);
                    attachment.validate(&request)?;
                    if is_start(&request) { return Err(Status::failed_precondition("duplicate session start")); }
                    pending = request.voice_va_input_type.take();
                }
                None => {
                    if final_sent {
                        attachment.preserve();
                        return Ok(());
                    }
                    half_closed = true;
                    reset(&mut deadline, awaiting_turn_result);
                }
            },
            permit = input.reserve(), if pending.is_some() && !input.is_closed() => {
                if let Ok(permit) = permit {
                    let item = pending.take().expect("pending stream input");
                    final_sent = false;
                    awaiting_turn_result |= expects_result(&item);
                    permit.send(item);
                } else {
                    pending = None;
                }
            }
            response = attachment.output.recv() => {
                let Some(response) = response else { return Ok(()); };
                let terminal = is_terminal(&response);
                final_sent = response.response_type() == ResponseType::Final;
                if final_sent {
                    awaiting_turn_result = false;
                } else if response.response_type() == ResponseType::Chunk
                    || response.output_events.iter().any(|event| event.event_type() == EventType::EndOfInput) {
                    awaiting_turn_result = true;
                }
                if half_closed { reset(&mut deadline, awaiting_turn_result); }
                let permit = tokio::time::timeout(Duration::from_secs(3), output.reserve()).await
                    .map_err(|_| Status::resource_exhausted("response stream backpressure"))?
                    .map_err(|_| Status::cancelled("response stream closed"))?;
                if final_sent && !terminal && pending.is_none() && !half_closed && buffered_request.is_none() {
                    // EOF and the provider reply may both have become ready in this turn.
                    if let Some(next) = incoming.next().now_or_never() {
                        half_closed = next.is_none();
                        buffered_request = next;
                    }
                }
                if half_closed && final_sent && !terminal {
                    // WxCC can start its next RPC as soon as it receives FINAL.
                    // Release this turn's lease before publishing that response.
                    attachment.preserve();
                    drop(attachment);
                    permit.send(Ok(response));
                    return Ok(());
                }
                permit.send(Ok(response));
                if terminal { return Ok(()); }
            }
        }
    }
}

fn normalize_caller_audio(request: &mut VoiceVaRequest) {
    if let Some(Input::AudioInput(frame)) = request.voice_va_input_type.as_mut() {
        // Some WxCC frames omit codec metadata and carry native G.711 audio.
        if frame.encoding == VoiceEncoding::UnspecifiedFormat as i32 {
            frame.encoding = VoiceEncoding::MulawFormat as i32;
        }
        if frame.sample_rate_hertz == 0 {
            frame.sample_rate_hertz = RATE as i32;
        }
    }
}

fn expects_result(input: &Input) -> bool {
    match input {
        Input::AudioInput(_) => false,
        Input::DtmfInput(_) => true,
        Input::EventInput(event) => matches!(
            event.event_type(),
            InputEvent::SessionStart
                | InputEvent::SessionEnd
                | InputEvent::NoInput
                | InputEvent::CustomEvent
        ),
    }
}

fn reset(deadline: &mut Pin<Box<tokio::time::Sleep>>, awaiting_turn_result: bool) {
    let duration = if awaiting_turn_result {
        Duration::from_secs(35)
    } else {
        Duration::from_millis(500)
    };
    deadline
        .as_mut()
        .reset(tokio::time::Instant::now() + duration);
}

pub struct Health(pub Gateway);

#[tonic::async_trait]
impl tonic_health::pb::health_server::Health for Health {
    type WatchStream = ReceiverStream<Result<tonic_health::pb::HealthCheckResponse, Status>>;

    async fn check(
        &self,
        request: Request<tonic_health::pb::HealthCheckRequest>,
    ) -> Result<Response<tonic_health::pb::HealthCheckResponse>, Status> {
        use tonic_health::pb::health_check_response::ServingStatus;
        match request.get_ref().service.as_str() {
            "" | "com.cisco.wcc.ccai.media.v1.VoiceVirtualAgent" => {}
            _ => return Err(Status::not_found("unknown service")),
        }
        let status = if self.0.shutdown().is_cancelled() {
            ServingStatus::NotServing
        } else {
            ServingStatus::Serving
        };
        Ok(Response::new(tonic_health::pb::HealthCheckResponse {
            status: status as i32,
        }))
    }

    async fn watch(
        &self,
        _request: Request<tonic_health::pb::HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("use unary health Check"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::Config, proto::EventInput};
    use tokio_util::sync::CancellationToken;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn half_closed_turn_allows_new_rpc_on_final() {
        let config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
        let gateway = Gateway::new(config, CancellationToken::new())
            .await
            .unwrap();
        let start = VoiceVaRequest {
            conversation_id: "grpc-turns".into(),
            customer_org_id: "sandbox".into(),
            voice_va_input_type: Some(Input::EventInput(EventInput {
                event_type: InputEvent::SessionStart as i32,
                ..Default::default()
            })),
            ..Default::default()
        };
        let (output, mut responses) = mpsc::channel(1);
        let first = tokio::spawn({
            let gateway = gateway.clone();
            let start = start.clone();
            async move {
                relay(gateway, &mut tokio_stream::iter([Ok(start)]), &output)
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(
                responses.recv().await.unwrap().unwrap().response_type(),
                ResponseType::Final
            );
            let next = VoiceVaRequest {
                voice_va_input_type: Some(Input::EventInput(EventInput {
                    event_type: InputEvent::CustomEvent as i32,
                    name: "repeat_welcome".into(),
                    ..Default::default()
                })),
                ..start
            };
            let (output, mut responses) = mpsc::channel(1);
            relay(gateway, &mut tokio_stream::iter([Ok(next)]), &output)
                .await
                .unwrap();
            let response = responses.recv().await.unwrap().unwrap();
            assert_eq!(response.response_type(), ResponseType::Final);
            assert!(response.prompts[0].audio_content.starts_with(b"RIFF"));
            first.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn grpc_continuation_releases_completed_rpc_with_open_request_body() {
        let config = Config::load(std::path::Path::new("config/local.yaml")).unwrap();
        let gateway = Gateway::new(config, CancellationToken::new())
            .await
            .unwrap();
        let start = VoiceVaRequest {
            conversation_id: "overlapping-grpc-turns".into(),
            customer_org_id: "sandbox".into(),
            voice_va_input_type: Some(Input::EventInput(EventInput {
                event_type: InputEvent::SessionStart as i32,
                ..Default::default()
            })),
            ..Default::default()
        };
        let (requests, incoming) = mpsc::channel(1);
        requests.send(Ok(start.clone())).await.unwrap();
        let (output, mut responses) = mpsc::channel(1);
        let previous = tokio::spawn({
            let gateway = gateway.clone();
            async move { relay(gateway, &mut ReceiverStream::new(incoming), &output).await }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(
                responses.recv().await.unwrap().unwrap().response_type(),
                ResponseType::Final
            );
            let next = VoiceVaRequest {
                voice_va_input_type: Some(Input::EventInput(EventInput {
                    event_type: InputEvent::NoInput as i32,
                    ..Default::default()
                })),
                ..start
            };
            let (output, mut continuation) = mpsc::channel(1);
            relay(
                gateway.clone(),
                &mut tokio_stream::iter([Ok(next)]),
                &output,
            )
            .await
            .expect("continuation should succeed while the old request body is still open");
            let prompt = continuation.recv().await.unwrap().unwrap();
            assert_eq!(prompt.response_type(), ResponseType::Final);
            assert!(prompt.prompts[0].text.contains("did not hear"));
            previous.await.unwrap().unwrap();
            assert!(responses.recv().await.is_none());
            assert!(requests.is_closed());
            assert_eq!(gateway.status()["sessions_started"], 1);
        })
        .await
        .unwrap();
    }
}

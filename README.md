# Webex BYOVA Gateway in Rust

This reference gateway connects Webex Contact Center Bring Your Own Virtual Agent (BYOVA) calls to Local Audio, Google CES, and Amazon Lex V2. The wire baseline is [Python gateway revision `69b550d`](https://github.com/webex/webex-byova-gateway-python/commit/69b550dc7f397f92f07a3f7ccbd2d22d5fc45f83). The Rust binary has no Python or Torch runtime dependency.

## Run locally

Run these commands from the repository with Rust 1.94.1 or newer.

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo run --release --locked -- config/local.yaml
```

The local profile binds gRPC at `127.0.0.1:50051` and WebSocket at `127.0.0.1:8765`. Discover the Local Playback agent, start a session, and send DTMF `5` for a transfer or `6` to end the call. The integration tests exercise both wire transports with the bundled prompts. The gRPC tests also cover the WxCC half-close between turns and the configurable no-input timer.

From another terminal, run `curl -fsS http://127.0.0.1:8080/api/status` to read active sessions, total sessions started, and failures. For a different profile, pass its YAML path or set `GATEWAY_CONFIG`. Run `webex-byova-gateway --check-config PATH` to validate the file without starting listeners or contacting providers.

## Configure agents

| Provider | Settings |
| --- | --- |
| Local Audio | Set `audio_directory` to the directory with `welcome.wav`, `transferring.wav`, `goodbye.wav`, and `test-no-input.wav`. Use mono PCM16 WAV at 8–48 kHz and at most 30 seconds. Relative paths resolve from the process working directory. |
| Google CES | Set the full `app` resource and optional `deployment` and `entry_agent`. Supply Google Application Default Credentials supported by `gcp_auth`, such as a mounted service-account credential file. Set `provider_transport: websocket` to use native CES WebSocket. The default is native CES gRPC. Set `output_linear24k: true` to request PCM and convert it to 8 kHz μ-law. |
| Amazon Lex V2 | Set `region`, `bot_id`, `alias_id`, and `locale` for each published agent. Grant the gateway AWS identity `lex:RecognizeUtterance` and `lex:DeleteSession` on the configured alias. List the intents that should trigger handoff under `transfer_intents`. |

The YAML format is specific to Rust. Use [the sandbox example](config/sandbox.example.yaml) to migrate Python settings, and keep agent IDs consistent with the WxCC flow. Agents appear on both transports by default. Use `transports: [grpc]` or `transports: [websocket]` to restrict discovery and routing. The gateway lists configured Lex bot aliases. Its operator surface is structured logs, gRPC/HTTP health, and loopback status. The Python dashboard, audio recording, and direct-provider audio lab remain separate tools.

## Package for AWS sandbox testing

```sh
docker build --platform linux/arm64 -t byova-rust:sandbox .
docker run --rm --network none --read-only --cap-drop ALL \
  --mount "type=bind,src=$PWD/config/local.yaml,dst=/etc/byova/gateway.yaml,readonly" \
  byova-rust:sandbox
```

Choose `linux/amd64` for an x86_64 host. The image runs as UID `10001`, with the runtime binary and Local Audio prompts. Mount the sandbox configuration read-only. Use a private listener security group and terminate public TLS at the load balancer, or configure `tls.certificate` and `tls.private_key` on the gateway listener.

For an AWS Application Load Balancer, use a gRPC target group for port `50051`, with `/grpc.health.v1.Health/Check` and gRPC status `0`. Use an HTTP/1.1 target group for port `8765`, with `/health`. Start with one gateway target so gRPC continuation RPCs can find their in-memory session. Set the load balancer idle timeout to cover your expected call pauses. [AWS target group health checks](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/target-group-health-checks.html)

Use a separate sandbox datasource and Service App for each transport. Set the JWT origin, schema, audience, and subject from each registration. The WebSocket datasource URL is the WSS origin. The path `/v1/va` belongs to the WebSocket request. The example leaves datasource management off. To let the gateway manage or renew a registration, add `datasource.id_env` and `datasource.auth` under the listener. Use a single manager per datasource. With `oauth_refresh`, mount a writable secret directory and set `refresh_token_file` if the refresh token must survive rotation and restarts. Service App token exchange accepts a static owner token through `owner_token_env` or refresh credentials through `owner_oauth`. [Webex Data Sources API](https://developer.webex.com/admin/docs/api/v1/data-sources)

In the sandbox, compare the same WxCC flow on Python and Rust. Check discovery, the welcome prompt, voice turns and barge-in, no input, DTMF, transfer routing and summary, and hangup. Record first-audio and turn latency plus idle and peak process RSS at the same concurrency. Include each provider and transport that will serve callers.

## Local comparison

The Apple Silicon benchmark used three fresh processes per implementation. Each process ran both listeners with Local Audio, served eight concurrent WebSocket welcomes, and completed eight DTMF transfers. Process RSS was sampled after discovery and again with all eight sessions open. First prompt latency measures the interval from sending SESSION_START to receiving the first audio frame.

| Metric | Python | Rust release |
| --- | ---: | ---: |
| Idle RSS | 73.1 MiB | 11.1 MiB |
| RSS with eight open sessions | 87.8 MiB | 13.1 MiB |
| Median first prompt latency | 223.5 ms | 2.7 ms |

The memory comparison covers the Local Audio path without caller speech. The Rust tree has about 3,950 handwritten runtime lines including its protobuf build script. The Python baseline has about 17,540 in `main.py` and `src/`. Those counts include different operator tooling.

## Validation scope

Local tests cover the Webex wire paths and regression cases for μ-law, streaming resampling, recorded speech detection, and CES handoff mapping. Both listeners passed a local TLS smoke test. The Linux ARM64 image booted and passed its health probe as UID 10001 with a read-only root filesystem. Authenticated Webex traffic, live Google CES and Lex calls, BYODS writes, and call quality on AWS still need sandbox validation.

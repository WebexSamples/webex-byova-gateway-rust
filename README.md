# Webex BYOVA Gateway in Rust

This sample gateway connects Webex Contact Center Bring Your Own Virtual Agent (BYOVA) calls to local audio, Google Gemini Enterprise for Customer Experience (GECX), and Amazon Lex V2. It serves Webex gRPC and WebSocket clients from one Rust executable. [Python gateway baseline](https://github.com/webex/webex-byova-gateway-python/commit/69b550dc7f397f92f07a3f7ccbd2d22d5fc45f83)

## Run locally

Run these commands from the repository with Rust 1.94.1 or newer.

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo run --release --locked -- config/local.yaml
```

The local profile binds gRPC at `127.0.0.1:50051` and WebSocket at `127.0.0.1:8765`. Discover the Local Playback agent, start a session, and send DTMF `5` for a transfer or `6` to end the call. Send `CUSTOM_EVENT` with the name `repeat_welcome` to replay the greeting. The integration tests exercise both wire transports with the bundled prompts, including the WxCC half-close between gRPC turns.

From another terminal, run `curl -fsS http://127.0.0.1:8080/api/status` to read active sessions, total sessions started, and failures. For a different profile, pass its YAML path or set `GATEWAY_CONFIG`. Run `webex-byova-gateway --check-config PATH` to validate the file without starting listeners or contacting providers.

List the local virtual agent with `grpcurl`.

```sh
grpcurl -plaintext -import-path proto -proto voicevirtualagent.proto \
  -d '{"customer_org_id":"local","is_default_virtual_agent_enabled":true}' \
  127.0.0.1:50051 com.cisco.wcc.ccai.media.v1.VoiceVirtualAgent/ListVirtualAgents
```

## Configure agents

| Provider | Settings |
| --- | --- |
| Local Audio | Set `audio_directory` to the directory with `welcome.wav`, `transferring.wav`, `goodbye.wav`, and `test-no-input.wav`. Use mono PCM16 WAV at 8–48 kHz and at most 30 seconds. Relative paths resolve from the process working directory. Set `echo_caller_audio: true` to play back detected speech in the same call without a cloud provider. The gateway keeps at most 15 seconds of audio in memory per echo. |
| Google CES | Set the full `app` resource and optional `deployment` and `entry_agent`. Supply Google Application Default Credentials supported by `gcp_auth`, such as a mounted service-account credential file. Choose native CES gRPC (default) or `provider_transport: websocket`. Use `turn.input_audio_encoding` and `turn.input_sample_rate_hertz` for the provider input format. Set `output_linear24k: true` to request PCM and convert it to 8 kHz μ-law. |
| Amazon Lex V2 | Set `region`, `bot_id`, `alias_id`, and `locale` to pin an alias, or use `lex_discovery` to find aliases at startup. Grant the gateway AWS identity `lex:RecognizeUtterance` and `lex:DeleteSession` on its runtime aliases. Use `transfer_intents` for additional handoff intents and `barge_in_enabled` for interruptible prompts. |

The YAML format is specific to Rust. Agents appear on both transports by default. Use `transports: [grpc]` or `transports: [websocket]` to restrict discovery and routing. GECX `turn` options control pacing, endpointing, prompt interruption, and leading silence. GECX `handoff` options configure which CES metadata flags and reasons signal transfer. [Sandbox configuration example](config/sandbox.example.yaml)

Lex discovery uses `lex:ListBots` and `lex:ListBotAliases` to pick the most recently updated available published alias for each matching bot. Configure `bot_names` to limit the bots exposed by the gateway. To include draft aliases, set `include_draft_alias: true`. Discovery preserves `aws_lex_connector: <name>` on gRPC and `aws_lex_websocket_connector: <name>` on WebSocket. Restart the gateway to refresh discovered aliases. [AWS Lex V2 permissions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_lex-v2.html)

The operator surface is structured logs, gRPC/HTTP health, and loopback status. The Python dashboard, audio recording, and direct-provider audio lab remain separate tools.

## Configure caller input

Set `input_handling` under either `grpc` or `websocket` to override the no-input timeout, DTMF digit count, inter-digit timeout, or terminating digit. `termchar` uses the BYOVA enum names, such as `DTMF_DIGIT_POUND`. gRPC also accepts `complete_timeout_msec` and `incomplete_timeout_msec` for speech collection. Webex applies these timers. The gateway uses its own voice activity detection to detect utterance boundaries.

Without listener overrides, gRPC uses the top-level `no_input_timeout_msec` and WebSocket advertises 30 seconds. DTMF defaults depend on the provider. The WebSocket Lex connector streams raw 8 kHz G.711 µ-law audio in `CHUNK` frames before each turn's `FINAL`. The gRPC Lex connector returns WAV audio. [Webex WebSocket audio contract](https://developer.webex.com/webex-contact-center/docs/bring-your-own-virtual-agent-over-websocket#audio-format-and-chunking)

## Package for AWS sandbox testing

```sh
docker build --platform linux/arm64 -t byova-rust:sandbox .
docker run --rm --network none --read-only --cap-drop ALL \
  --mount "type=bind,src=$PWD/config/local.yaml,dst=/etc/byova/gateway.yaml,readonly" \
  byova-rust:sandbox
```

Choose `linux/amd64` for an x86_64 host. The image runs as UID `10001`, with the runtime binary and Local Audio prompts. Mount the sandbox configuration read-only. Use a private listener security group and terminate public TLS at the load balancer, or configure `tls.certificate` and `tls.private_key` on the gateway listener.

For an AWS Application Load Balancer, use a gRPC target group for port `50051`, with `/grpc.health.v1.Health/Check` and gRPC status `0`. Use an HTTP/1.1 target group for port `8765`, with `/health`. Start with one gateway target so gRPC continuation RPCs can find their in-memory session. Set the load balancer idle timeout to cover your expected call pauses. [AWS target group health checks](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/target-group-health-checks.html)

Use a separate sandbox datasource and Webex Service App for each transport. Set the JWT origin, schema, audience, and subject from each registration. The WebSocket datasource URL uses the WSS origin. The WebSocket request uses the path `/v1/va`. Keep the loopback development profile local. [Webex Data Sources API](https://developer.webex.com/admin/docs/api/v1/data-sources)

To let the gateway manage and renew a registration, configure `datasource.id_env` and `datasource.auth` under the listener. Run one manager per datasource. With `oauth_refresh`, mount a writable secret directory and set `refresh_token_file` to persist refresh token rotation. Service App token exchange accepts an owner token through `owner_token_env` or refresh credentials through `owner_oauth`.

## What changed from Python

The Rust runtime removes the Python and Torch runtime dependencies. The gateway uses typed configuration and bounded audio queues. The two Webex transports share the same call state and provider code.

The initial Apple Silicon comparison used three fresh processes per implementation. Each process ran both listeners with Local Audio, delivered eight concurrent WebSocket welcome prompts, and completed eight DTMF transfers. Resident set size measures process memory. First prompt latency spans the session-start request and the first audio frame.

| Metric | Python | Rust release |
| --- | ---: | ---: |
| Idle RSS | 73.1 MiB | 11.1 MiB |
| RSS with eight open sessions | 87.8 MiB | 13.1 MiB |
| Median first prompt latency | 223.5 ms | 2.7 ms |

The Local Audio benchmark covers the initial Rust build without caller speech. The provider-parity build has about 5,100 tracked Rust lines in `src/` and `build.rs`, including inline tests. The Python baseline has about 17,500 tracked Python lines in `main.py` and `src/`, excluding generated stubs and the separate test suite. The counts represent different operator tooling.

## Validation scope

The live Lex integration test sends spoken WAV fixtures through the gateway's gRPC and WebSocket listeners to the AWS sandbox bot. It checks bot discovery, a spoken slot prompt, keypad input, no input, handoff, and session close. Set `AWS_REGION`, `BYOVA_LEX_LIVE_BOT_ID`, `BYOVA_LEX_LIVE_BOT_NAME`, `BYOVA_LEX_LIVE_ALIAS_ID`, `BYOVA_LEX_LIVE_HOTEL_WAV`, and `BYOVA_LEX_LIVE_AGENT_WAV` before running it. The WAV files are mono PCM16 with the phrases “I would like to book a hotel” and “Can I talk to an agent.”

```sh
cargo test --locked --test gateway lex_live_voice_and_handoff -- --ignored
```

Sandbox calls through Webex Contact Center exercised Lex prompts and reprompts. Rust returned `AlreadyExists` on an overlapping gRPC stream after each tested reply. The gateway permits one active gRPC stream per call. Slot progression needs further validation.

Offline GECX tests cover audio chunk sizing, PCM endpoint silence, leading audio, and delayed handoff. Live GECX behavior remains unverified.

## Feedback and license

Use GitHub Issues for sample bugs and include the gateway revision, transport, provider, and reproduction steps. Remove credentials, caller audio, and customer information from public reports. Report suspected security vulnerabilities privately through [Cisco PSIRT](https://sec.cloudapps.cisco.com/security/center/resources/security_vulnerability_policy.html).

See [LICENSE](LICENSE) for the terms that apply to this functional sample.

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
| Google CES | Set the full `app` resource and optional `deployment` and `entry_agent`. Supply Google Application Default Credentials supported by `gcp_auth`, such as a mounted service-account credential file. Choose native CES gRPC (default) or `provider_transport: websocket`. Use `turn.input_audio_encoding` and `turn.input_sample_rate_hertz` for the provider input format. Set `output_linear24k: true` to request PCM and convert it to 8 kHz μ-law. |
| Amazon Lex V2 | Set `region`, `bot_id`, `alias_id`, and `locale` to pin an alias, or use `lex_discovery` to find aliases at startup. Grant the gateway AWS identity `lex:RecognizeUtterance` and `lex:DeleteSession` on its runtime aliases. Use `transfer_intents` for additional handoff intents and `barge_in_enabled` for interruptible prompts. |

The YAML format is specific to Rust. Agents appear on both transports by default. Use `transports: [grpc]` or `transports: [websocket]` to restrict discovery and routing. GECX `turn` options control pacing, endpointing, prompt interruption, and leading silence. GECX `handoff` options configure which CES metadata flags and reasons signal transfer. [Sandbox configuration example](config/sandbox.example.yaml)

Lex discovery uses `lex:ListBots` and `lex:ListBotAliases` to pick the most recently updated available published alias for each matching bot. Configure `bot_names` to limit the bots exposed by the gateway. To include draft aliases, set `include_draft_alias: true`. Discovery preserves `aws_lex_connector: <name>` on gRPC and `aws_lex_websocket_connector: <name>` on WebSocket. Restart the gateway to refresh discovered aliases. [AWS Lex V2 permissions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_lex-v2.html)

The operator surface is structured logs, gRPC/HTTP health, and loopback status. The Python dashboard, audio recording, and direct-provider audio lab remain separate tools.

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

The memory comparison covers the original Local Audio build without caller speech. At the time of that benchmark Rust had about 3,950 handwritten runtime lines including its protobuf build script. The Python baseline had about 17,540 in `main.py` and `src/`. Those counts include different operator tooling.

## Validation scope

The live Lex integration test sends spoken WAV fixtures through the gateway's gRPC and WebSocket listeners to the AWS sandbox bot. It checks bot discovery, a spoken slot prompt, keypad input, no input, handoff, and session close. Set `AWS_REGION`, `BYOVA_LEX_LIVE_BOT_ID`, `BYOVA_LEX_LIVE_BOT_NAME`, `BYOVA_LEX_LIVE_ALIAS_ID`, `BYOVA_LEX_LIVE_HOTEL_WAV`, and `BYOVA_LEX_LIVE_AGENT_WAV` before running it. The WAV files are mono PCM16 with the phrases “I would like to book a hotel” and “Can I talk to an agent.”

```sh
cargo test --locked --test gateway lex_live_voice_and_handoff -- --ignored
```

Offline GECX tests cover audio chunk sizing, PCM endpoint silence, leading audio, and delayed handoff. Live Google CES and end-to-end WxCC calls using these provider changes remain unverified.

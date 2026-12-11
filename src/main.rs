#![forbid(unsafe_code)]

use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail, ensure};
use axum::{Json, Router, routing::get};
use axum_server::tls_rustls::RustlsConfig;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    task::JoinSet,
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tracing_subscriber::EnvFilter;
use webex_byova_gateway::{
    auth::{Auth, KeyCache},
    config::Config,
    datasource, grpc,
    proto::voice_virtual_agent_server::VoiceVirtualAgentServer,
    session::Gateway,
    websocket,
};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let path = |path: Option<&std::ffi::OsString>| -> PathBuf {
        path.cloned()
            .or_else(|| std::env::var_os("GATEWAY_CONFIG"))
            .map_or_else(|| PathBuf::from("config/local.yaml"), PathBuf::from)
    };
    match args.as_slice() {
        [flag] | [flag, _] if flag == "--check-config" => {
            Config::load(&path(args.get(1)))?;
            println!("Gateway configuration is valid");
            return Ok(());
        }
        [flag, addr] if flag == "--health-check" => {
            let addr: SocketAddr = addr.to_str().context("invalid health address")?.parse()?;
            ensure!(
                addr.ip().is_loopback(),
                "health check requires a loopback address"
            );
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .no_proxy()
                .build()?
                .get(format!("http://{addr}/health"))
                .send()
                .await?
                .error_for_status()?;
            return Ok(());
        }
        [] | [_] => {}
        _ => bail!(
            "usage: webex-byova-gateway [config.yaml] | --check-config [config.yaml] | --health-check ADDRESS"
        ),
    }
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    run(Config::load(&path(args.first()))?).await
}

async fn run(config: Config) -> Result<()> {
    // The AWS SDK and HTTP clients enable different Rustls backends.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow!("configure the process TLS crypto provider"))?;
    let shutdown = CancellationToken::new();
    let gateway = Gateway::new(config.clone(), shutdown.clone()).await?;
    let keys = Arc::new(KeyCache::new()?);
    let grpc_listener = if let Some(profile) = &config.grpc {
        let listener = TcpListener::bind(profile.listen)
            .await
            .context("bind gRPC listener")?;
        let mut server = Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(30)))
            .max_concurrent_streams(256)
            .concurrency_limit_per_connection(256);
        if let Some(tls) = &profile.tls {
            let cert = tokio::fs::read(&tls.certificate)
                .await
                .context("read gRPC certificate")?;
            let key = tokio::fs::read(&tls.private_key)
                .await
                .context("read gRPC private key")?;
            server = server
                .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(cert, key)))?;
        }
        let service = grpc::Service {
            gateway: gateway.clone(),
            auth: Auth::new(profile, keys.clone()),
        };
        Some((listener, server, service))
    } else {
        None
    };
    let ws_listener = if let Some(profile) = &config.websocket {
        let listener = TcpListener::bind(profile.listen)
            .await
            .context("bind WebSocket listener")?;
        let tls = match &profile.tls {
            Some(tls) => Some(
                RustlsConfig::from_pem_file(&tls.certificate, &tls.private_key)
                    .await
                    .context("read WebSocket TLS identity")?,
            ),
            None => None,
        };
        let router = websocket::router(gateway.clone(), Auth::new(profile, keys));
        Some((listener, tls, router))
    } else {
        None
    };
    let status_listener = match config.status_listen {
        Some(address) => Some(
            TcpListener::bind(address)
                .await
                .context("bind status listener")?,
        ),
        None => None,
    };
    for profile in [&config.grpc, &config.websocket].into_iter().flatten() {
        datasource::start(profile, shutdown.clone()).await?;
    }

    let mut services = JoinSet::<Result<()>>::new();
    if let Some((listener, mut server, service)) = grpc_listener {
        let shutdown = shutdown.clone();
        let health =
            tonic_health::pb::health_server::HealthServer::new(grpc::Health(gateway.clone()));
        tracing::info!(address = %listener.local_addr()?, transport = "grpc", "gateway listening");
        services.spawn(async move {
            server
                .add_service(health)
                .add_service(
                    VoiceVirtualAgentServer::new(service).max_decoding_message_size(128 * 1024),
                )
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    shutdown.cancelled_owned(),
                )
                .await?;
            Ok(())
        });
    }
    if let Some((listener, tls, router)) = ws_listener {
        let shutdown = shutdown.clone();
        tracing::info!(address = %listener.local_addr()?, transport = "websocket", "gateway listening");
        services.spawn(async move {
            let handle = axum_server::Handle::new();
            let closer = handle.clone();
            let signal = tokio::spawn(async move {
                shutdown.cancelled().await;
                closer.graceful_shutdown(Some(Duration::from_secs(5)));
            });
            let listener = listener.into_std()?;
            let service = router.into_make_service_with_connect_info::<SocketAddr>();
            let result = if let Some(tls) = tls {
                axum_server::from_tcp_rustls(listener, tls)?
                    .handle(handle)
                    .serve(service)
                    .await
            } else {
                axum_server::from_tcp(listener)?
                    .handle(handle)
                    .serve(service)
                    .await
            };
            signal.abort();
            Ok(result?)
        });
    }
    if let Some(listener) = status_listener {
        let shutdown = shutdown.clone();
        services.spawn(async move {
            let app = Router::new()
                .route("/health", get(|| async { "ok" }))
                .route(
                    "/api/status",
                    get(move || {
                        let gateway = gateway.clone();
                        async move { Json(gateway.status()) }
                    }),
                );
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await?;
            Ok(())
        });
    }
    let mut term = signal(SignalKind::terminate()).context("listen for SIGTERM")?;
    let result = tokio::select! {
        result = tokio::signal::ctrl_c() => result.map_err(Into::into),
        _ = term.recv() => Ok(()),
        result = services.join_next() => match result {
            Some(Ok(Err(error))) => Err(error),
            Some(Err(error)) => Err(error.into()),
            _ => Err(anyhow!("listener stopped unexpectedly")),
        }
    };
    shutdown.cancel();
    let drain = tokio::time::timeout(Duration::from_secs(8), async {
        while services.join_next().await.is_some() {}
    })
    .await;
    if drain.is_err() {
        tracing::warn!("gateway listener shutdown reached the drain deadline");
    }
    result
}

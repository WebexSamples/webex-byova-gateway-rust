#![forbid(unsafe_code)]

pub mod proto {
    tonic::include_proto!("com.cisco.wcc.ccai.media.v1");
}

pub mod audio;
pub mod auth;
pub mod config;
pub mod datasource;
pub mod grpc;
pub mod providers;
pub mod session;
pub mod websocket;

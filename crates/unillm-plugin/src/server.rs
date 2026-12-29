//! Helpers for hosting a `unillm.plugin.v1.PluginService` gRPC server.

use std::net::SocketAddr;

use futures::StreamExt;
use tokio::net::TcpListener;
use tonic::transport::Server;

use crate::pb::plugin_service_server::{PluginService, PluginServiceServer};

/// Serve a [`PluginService`] on `addr` until the task is cancelled or errors.
pub async fn serve_plugin<S: PluginService>(
    addr: SocketAddr,
    svc: S,
) -> Result<(), tonic::transport::Error> {
    Server::builder()
        .add_service(PluginServiceServer::new(svc))
        .serve(addr)
        .await
}

/// Serve a [`PluginService`] on an already-bound [`TcpListener`] (useful for ephemeral ports in
/// tests and embedded sidecars).
pub async fn serve_plugin_on_listener<S: PluginService>(
    listener: TcpListener,
    svc: S,
) -> Result<(), tonic::transport::Error> {
    let incoming = async_stream::stream! {
        loop {
            yield listener.accept().await.map(|(stream, _)| stream);
        }
    }
    .boxed();
    Server::builder()
        .add_service(PluginServiceServer::new(svc))
        .serve_with_incoming(incoming)
        .await
}

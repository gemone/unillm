//! gRPC client implementation of [`Plugin`] backed by `tonic`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use tokio::sync::{RwLock, mpsc};
use tonic::Streaming;
use tonic::transport::{Channel, Endpoint};

use crate::config::PluginConfig;
use crate::pb::plugin_service_client::PluginServiceClient;
use crate::pb::{
    CustomRouteDecision, CustomRouteHttpResponse, CustomRouteRequest, CustomRouteResponseInput,
    CustomRouteSpec, ErrorHookDecision, ErrorHookInput, ListCustomRoutesRequest,
    ListProvidersRequest, PluginMetadataRequest, PluginMetadataResponse, ProviderPluginSpec,
    ProviderRequestInput, ProviderRequestPlan, ProviderResponseInput, ProviderResponseOutput,
    ProviderStreamChunkInput, ProviderStreamChunkOutput, RequestHookDecision, RequestHookInput,
    ResponseHookDecision, ResponseHookInput, StreamHookDecision, StreamHookInput,
};
use crate::{Plugin, PluginError, PluginStreamSession, ProviderStreamSession};

/// An external gRPC plugin implementing `unillm.plugin.v1.PluginService`.
///
/// The channel is connected lazily on first use and cached; if a connection attempt fails it is
/// retried on the next call (so proxy boot never blocks on an external plugin process).
pub struct GrpcPlugin {
    config: PluginConfig,
    channel: Arc<RwLock<Option<Channel>>>,
}

impl GrpcPlugin {
    pub fn new(config: PluginConfig) -> Self {
        Self {
            config,
            channel: Arc::new(RwLock::new(None)),
        }
    }

    pub fn config(&self) -> &PluginConfig {
        &self.config
    }

    fn timeout(&self) -> Duration {
        Duration::from_millis(self.config.timeout_ms.max(1))
    }

    async fn client(&self) -> Result<PluginServiceClient<Channel>, PluginError> {
        if let Some(ch) = self.channel.read().await.clone() {
            return Ok(PluginServiceClient::new(ch));
        }
        let endpoint = Endpoint::from_shared(self.config.endpoint.clone())
            .map_err(|e| PluginError::Connection(format!("{}: {e}", self.config.endpoint)))?
            .connect_timeout(self.timeout())
            .timeout(self.timeout());
        let ch = tokio::time::timeout(self.timeout(), endpoint.connect())
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?
            .map_err(|e| PluginError::Connection(format!("{}: {e}", self.config.endpoint)))?;
        *self.channel.write().await = Some(ch.clone());
        Ok(PluginServiceClient::new(ch))
    }

    /// Clear cached channel after transport errors so the next call reconnects cleanly.
    async fn reset_channel(&self) {
        *self.channel.write().await = None;
    }

    async fn map_status(&self, status: tonic::Status) -> PluginError {
        if status.code() == tonic::Code::Unavailable {
            self.reset_channel().await;
        }
        PluginError::Rpc(status.to_string())
    }

    /// Query the plugin's declared metadata (`GetMetadata` RPC).
    pub async fn get_metadata(&self) -> Result<PluginMetadataResponse, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(
            self.timeout(),
            client.get_metadata(PluginMetadataRequest {}),
        )
        .await
        .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }
}

#[async_trait]
impl Plugin for GrpcPlugin {
    fn name(&self) -> &str {
        &self.config.name
    }

    async fn on_request(
        &self,
        input: RequestHookInput,
    ) -> Result<RequestHookDecision, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.on_request(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn on_response(
        &self,
        input: ResponseHookInput,
    ) -> Result<ResponseHookDecision, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.on_response(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn open_stream(&self) -> Result<Box<dyn PluginStreamSession>, PluginError> {
        let mut client = self.client().await?;
        let (tx, mut rx) = mpsc::channel::<StreamHookInput>(32);
        let outbound = async_stream::stream! {
            while let Some(item) = rx.recv().await {
                yield item;
            }
        };
        let resp = tokio::time::timeout(self.timeout(), client.on_stream_event(outbound))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(Box::new(GrpcStreamSession {
                tx: Some(tx),
                inbound: r.into_inner(),
                timeout: self.timeout(),
                timeout_ms: self.config.timeout_ms,
            })),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn on_error(&self, input: ErrorHookInput) -> Result<ErrorHookDecision, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.on_error(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    // --- Provider adapter RPCs ---

    async fn list_providers(&self) -> Result<Vec<ProviderPluginSpec>, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(
            self.timeout(),
            client.list_providers(ListProvidersRequest {}),
        )
        .await
        .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner().providers),
            Err(status) if status.code() == tonic::Code::Unimplemented => Ok(vec![]),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn prepare_provider_request(
        &self,
        input: ProviderRequestInput,
    ) -> Result<ProviderRequestPlan, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.prepare_provider_request(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn transform_provider_response(
        &self,
        input: ProviderResponseInput,
    ) -> Result<ProviderResponseOutput, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.transform_provider_response(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn open_provider_transform_stream(
        &self,
    ) -> Result<Box<dyn ProviderStreamSession>, PluginError> {
        let mut client = self.client().await?;
        let (tx, mut rx) = mpsc::channel::<ProviderStreamChunkInput>(32);
        let outbound = async_stream::stream! {
            while let Some(item) = rx.recv().await {
                yield item;
            }
        };
        let resp = tokio::time::timeout(self.timeout(), client.transform_provider_stream(outbound))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(Box::new(GrpcProviderStreamSession {
                tx: Some(tx),
                inbound: r.into_inner(),
                timeout: self.timeout(),
                timeout_ms: self.config.timeout_ms,
            })),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn invoke_provider(
        &self,
        input: ProviderRequestInput,
    ) -> Result<ProviderResponseOutput, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.invoke_provider(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn invoke_provider_stream(
        &self,
        input: ProviderRequestInput,
    ) -> Result<BoxStream<'static, Result<ProviderStreamChunkOutput, PluginError>>, PluginError>
    {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.invoke_provider_stream(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => {
                let s = r
                    .into_inner()
                    .map(|item| item.map_err(|st| PluginError::Rpc(st.to_string())));
                Ok(Box::pin(s))
            }
            Err(status) => Err(self.map_status(status).await),
        }
    }

    // --- Custom native inbound route RPCs ---

    async fn list_custom_routes(&self) -> Result<Vec<CustomRouteSpec>, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(
            self.timeout(),
            client.list_custom_routes(ListCustomRoutesRequest {}),
        )
        .await
        .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner().routes),
            Err(status) if status.code() == tonic::Code::Unimplemented => Ok(vec![]),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn handle_custom_route(
        &self,
        input: CustomRouteRequest,
    ) -> Result<CustomRouteDecision, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(self.timeout(), client.handle_custom_route(input))
            .await
            .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }

    async fn transform_custom_route_response(
        &self,
        input: CustomRouteResponseInput,
    ) -> Result<CustomRouteHttpResponse, PluginError> {
        let mut client = self.client().await?;
        let resp = tokio::time::timeout(
            self.timeout(),
            client.transform_custom_route_response(input),
        )
        .await
        .map_err(|_| PluginError::Timeout(self.config.timeout_ms))?;
        match resp {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => Err(self.map_status(status).await),
        }
    }
}

struct GrpcStreamSession {
    tx: Option<mpsc::Sender<StreamHookInput>>,
    inbound: Streaming<StreamHookDecision>,
    timeout: Duration,
    timeout_ms: u64,
}

#[async_trait]
impl PluginStreamSession for GrpcStreamSession {
    async fn process(&mut self, input: StreamHookInput) -> Result<StreamHookDecision, PluginError> {
        let Some(tx) = &self.tx else {
            return Err(PluginError::StreamClosed);
        };
        tokio::time::timeout(self.timeout, tx.send(input))
            .await
            .map_err(|_| PluginError::Timeout(self.timeout_ms))?
            .map_err(|_| PluginError::StreamClosed)?;
        match tokio::time::timeout(self.timeout, self.inbound.message()).await {
            Ok(Ok(Some(dec))) => Ok(dec),
            Ok(Ok(None)) => Err(PluginError::StreamClosed),
            Ok(Err(status)) => Err(PluginError::Rpc(status.to_string())),
            Err(_) => Err(PluginError::Timeout(self.timeout_ms)),
        }
    }

    async fn close(&mut self) {
        self.tx.take();
    }
}

struct GrpcProviderStreamSession {
    tx: Option<mpsc::Sender<ProviderStreamChunkInput>>,
    inbound: Streaming<ProviderStreamChunkOutput>,
    timeout: Duration,
    timeout_ms: u64,
}

#[async_trait]
impl ProviderStreamSession for GrpcProviderStreamSession {
    async fn process(
        &mut self,
        input: ProviderStreamChunkInput,
    ) -> Result<ProviderStreamChunkOutput, PluginError> {
        let Some(tx) = &self.tx else {
            return Err(PluginError::StreamClosed);
        };
        tokio::time::timeout(self.timeout, tx.send(input))
            .await
            .map_err(|_| PluginError::Timeout(self.timeout_ms))?
            .map_err(|_| PluginError::StreamClosed)?;
        match tokio::time::timeout(self.timeout, self.inbound.message()).await {
            Ok(Ok(Some(dec))) => Ok(dec),
            Ok(Ok(None)) => Err(PluginError::StreamClosed),
            Ok(Err(status)) => Err(PluginError::Rpc(status.to_string())),
            Err(_) => Err(PluginError::Timeout(self.timeout_ms)),
        }
    }

    async fn close(&mut self) {
        self.tx.take();
    }
}

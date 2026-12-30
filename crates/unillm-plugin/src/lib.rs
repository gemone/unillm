//! `unillm-plugin`: Protobuf/gRPC plugin SDK and runtime for `unillm-proxy`.
//!
//! Inspired by `agentgateway`'s external processing model, this crate defines an LLM-native
//! `unillm.plugin.v1.PluginService` contract supporting request/response interception, immediate
//! short-circuit responses, bidirectional streaming event mutation/abort, error hooks, and
//! configurable `FailOpen`/`FailClosed` behavior.

// `async-trait 0.1` / `tonic::async_trait` emits `#[must_use]` on boxed future returns (Clippy 1.99+).
#![allow(clippy::double_must_use)]

#[allow(clippy::all, dead_code)]
pub mod pb {
    tonic::include_proto!("unillm.plugin.v1");
}

pub mod client;
pub mod config;
pub mod manager;
pub mod server;

use async_trait::async_trait;
use futures::stream::BoxStream;
use thiserror::Error;

pub use client::GrpcPlugin;
pub use config::{FailureMode, PluginConfig, PluginHook, PluginScope, pattern_matches};
pub use manager::{
    CustomRouteSnapshot, PluginManager, RequestPluginOutcome, ResponsePluginOutcome,
    StreamEventOutcome, StreamPipeline,
};
pub use server::{serve_plugin, serve_plugin_on_listener};

/// Errors produced when communicating with a plugin.
#[derive(Debug, Error)]
pub enum PluginError {
    #[error("plugin connection error: {0}")]
    Connection(String),
    #[error("plugin rpc error: {0}")]
    Rpc(String),
    #[error("plugin timed out after {0}ms")]
    Timeout(u64),
    #[error("plugin stream closed unexpectedly")]
    StreamClosed,
}

/// An open bidirectional streaming session with a plugin.
#[async_trait]
pub trait PluginStreamSession: Send {
    async fn process(
        &mut self,
        input: pb::StreamHookInput,
    ) -> Result<pb::StreamHookDecision, PluginError>;
    async fn close(&mut self);
}

/// An open bidirectional streaming transformer session for provider responses.
#[async_trait]
pub trait ProviderStreamSession: Send {
    async fn process(
        &mut self,
        input: pb::ProviderStreamChunkInput,
    ) -> Result<pb::ProviderStreamChunkOutput, PluginError>;
    async fn close(&mut self);
}

/// Unified interface implemented by both external gRPC plugins ([`GrpcPlugin`]) and native
/// in-process plugins.
#[async_trait]
pub trait Plugin: Send + Sync {
    fn name(&self) -> &str;

    async fn on_request(
        &self,
        input: pb::RequestHookInput,
    ) -> Result<pb::RequestHookDecision, PluginError> {
        let _ = input;
        Ok(pb::RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Pass(
                pb::PassAction::default(),
            )),
        })
    }

    async fn on_response(
        &self,
        input: pb::ResponseHookInput,
    ) -> Result<pb::ResponseHookDecision, PluginError> {
        let _ = input;
        Ok(pb::ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Pass(
                pb::PassAction::default(),
            )),
        })
    }

    async fn open_stream(&self) -> Result<Box<dyn PluginStreamSession>, PluginError> {
        Err(PluginError::Rpc("streaming hook not supported".into()))
    }

    async fn on_error(
        &self,
        input: pb::ErrorHookInput,
    ) -> Result<pb::ErrorHookDecision, PluginError> {
        let _ = input;
        Ok(pb::ErrorHookDecision::default())
    }

    // --- Provider adapter methods ---

    async fn list_providers(&self) -> Result<Vec<pb::ProviderPluginSpec>, PluginError> {
        Ok(vec![])
    }

    async fn prepare_provider_request(
        &self,
        input: pb::ProviderRequestInput,
    ) -> Result<pb::ProviderRequestPlan, PluginError> {
        let _ = input;
        Err(PluginError::Rpc("provider adapter not supported".into()))
    }

    async fn transform_provider_response(
        &self,
        input: pb::ProviderResponseInput,
    ) -> Result<pb::ProviderResponseOutput, PluginError> {
        let _ = input;
        Err(PluginError::Rpc(
            "transform_provider_response not supported".into(),
        ))
    }

    async fn open_provider_transform_stream(
        &self,
    ) -> Result<Box<dyn ProviderStreamSession>, PluginError> {
        Err(PluginError::Rpc(
            "transform_provider_stream not supported".into(),
        ))
    }

    async fn invoke_provider(
        &self,
        input: pb::ProviderRequestInput,
    ) -> Result<pb::ProviderResponseOutput, PluginError> {
        let _ = input;
        Err(PluginError::Rpc("invoke_provider not supported".into()))
    }

    async fn invoke_provider_stream(
        &self,
        input: pb::ProviderRequestInput,
    ) -> Result<BoxStream<'static, Result<pb::ProviderStreamChunkOutput, PluginError>>, PluginError>
    {
        let _ = input;
        Err(PluginError::Rpc(
            "invoke_provider_stream not supported".into(),
        ))
    }

    // --- Custom native inbound route methods ---

    async fn list_custom_routes(&self) -> Result<Vec<pb::CustomRouteSpec>, PluginError> {
        Ok(vec![])
    }

    async fn handle_custom_route(
        &self,
        input: pb::CustomRouteRequest,
    ) -> Result<pb::CustomRouteDecision, PluginError> {
        let _ = input;
        Err(PluginError::Rpc("custom routes not supported".into()))
    }

    async fn transform_custom_route_response(
        &self,
        input: pb::CustomRouteResponseInput,
    ) -> Result<pb::CustomRouteHttpResponse, PluginError> {
        let _ = input;
        Err(PluginError::Rpc(
            "transform_custom_route_response not supported".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tonic::{Request, Response, Status, Streaming};
    use unillm_core::CoreError;
    use unillm_core::ir::{
        Content, Item, ModelRef, ProviderId, Request as CanonicalRequest,
        Response as CanonicalResponse, Role, StopReason, Usage,
    };
    use unillm_core::stream::StreamEvent;

    struct TestGuardrailPlugin;

    #[tonic::async_trait]
    impl pb::plugin_service_server::PluginService for TestGuardrailPlugin {
        type OnStreamEventStream =
            futures::stream::BoxStream<'static, Result<pb::StreamHookDecision, Status>>;
        type TransformProviderStreamStream =
            futures::stream::BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;
        type InvokeProviderStreamStream =
            futures::stream::BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;

        async fn get_metadata(
            &self,
            _req: Request<pb::PluginMetadataRequest>,
        ) -> Result<Response<pb::PluginMetadataResponse>, Status> {
            Ok(Response::new(pb::PluginMetadataResponse {
                name: "guardrail".into(),
                version: "0.1.0".into(),
                description: "test guardrail".into(),
                supported_hooks: vec![
                    pb::HookPhase::OnRequest as i32,
                    pb::HookPhase::OnResponse as i32,
                    pb::HookPhase::OnStreamEvent as i32,
                    pb::HookPhase::OnError as i32,
                ],
            }))
        }

        async fn on_request(
            &self,
            req: Request<pb::RequestHookInput>,
        ) -> Result<Response<pb::RequestHookDecision>, Status> {
            let input = req.into_inner();
            let joined = input
                .messages
                .iter()
                .map(|m| m.text.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            if joined.contains("FORBIDDEN") {
                return Ok(Response::new(pb::RequestHookDecision {
                    action: Some(pb::request_hook_decision::Action::Reject(
                        pb::RejectAction {
                            status_code: 403,
                            error_kind: "content_blocked".into(),
                            message: "forbidden prompt".into(),
                            response_headers: HashMap::from([(
                                "x-guardrail".into(),
                                "blocked".into(),
                            )]),
                        },
                    )),
                }));
            }
            if joined.contains("CACHE_SHORT") {
                let canned = CanonicalResponse {
                    id: "imm-1".into(),
                    model: input.model,
                    provider: ProviderId::Openai,
                    output: vec![Item::Message {
                        role: Role::Assistant,
                        content: Content::Text("instant reply".into()),
                    }],
                    stop_reason: StopReason::EndTurn,
                    usage: Usage::zero(),
                };
                return Ok(Response::new(pb::RequestHookDecision {
                    action: Some(pb::request_hook_decision::Action::Immediate(
                        pb::ImmediateResponseAction {
                            canonical_response_json: serde_json::to_vec(&canned).unwrap(),
                            response_headers: HashMap::from([("x-immediate".into(), "1".into())]),
                            metadata_mutations: HashMap::from([("short".into(), "yes".into())]),
                        },
                    )),
                }));
            }
            Ok(Response::new(pb::RequestHookDecision {
                action: Some(pb::request_hook_decision::Action::Mutate(
                    pb::MutateRequestAction {
                        canonical_request_json: None,
                        model_override: None,
                        instructions_override: Some("be concise".into()),
                        provider_key_override: Some("backup-key".into()),
                        metadata_mutations: HashMap::from([("checked".into(), "true".into())]),
                        upstream_header_mutations: HashMap::from([(
                            "x-plugin-trace".into(),
                            "ok".into(),
                        )]),
                    },
                )),
            }))
        }

        async fn on_response(
            &self,
            req: Request<pb::ResponseHookInput>,
        ) -> Result<Response<pb::ResponseHookDecision>, Status> {
            let input = req.into_inner();
            let mut resp: CanonicalResponse =
                serde_json::from_slice(&input.canonical_response_json).unwrap();
            if input.output_text.contains("SECRET") {
                resp.output = vec![Item::Message {
                    role: Role::Assistant,
                    content: Content::Text("[REDACTED]".into()),
                }];
                return Ok(Response::new(pb::ResponseHookDecision {
                    action: Some(pb::response_hook_decision::Action::Mutate(
                        pb::MutateResponseAction {
                            canonical_response_json: Some(serde_json::to_vec(&resp).unwrap()),
                            response_headers: HashMap::from([("x-redacted".into(), "1".into())]),
                            metadata_mutations: HashMap::new(),
                        },
                    )),
                }));
            }
            Ok(Response::new(pb::ResponseHookDecision {
                action: Some(pb::response_hook_decision::Action::Pass(
                    pb::PassAction::default(),
                )),
            }))
        }

        async fn on_stream_event(
            &self,
            req: Request<Streaming<pb::StreamHookInput>>,
        ) -> Result<Response<Self::OnStreamEventStream>, Status> {
            let mut inbound = req.into_inner();
            let (tx, mut rx) = mpsc::channel(16);
            tokio::spawn(async move {
                while let Ok(Some(ev)) = inbound.message().await {
                    let decision = if let Some(delta) = ev.text_delta {
                        if delta.contains("STOP") {
                            pb::StreamHookDecision {
                                sequence: ev.sequence,
                                action: Some(pb::stream_hook_decision::Action::Abort(
                                    pb::AbortStreamAction {
                                        error_kind: "policy_violation".into(),
                                        message: "blocked token".into(),
                                    },
                                )),
                            }
                        } else if delta == "drop-me" {
                            pb::StreamHookDecision {
                                sequence: ev.sequence,
                                action: Some(pb::stream_hook_decision::Action::Drop(
                                    pb::DropStreamEventAction {},
                                )),
                            }
                        } else {
                            pb::StreamHookDecision {
                                sequence: ev.sequence,
                                action: Some(pb::stream_hook_decision::Action::Mutate(
                                    pb::MutateStreamEventAction {
                                        canonical_event_json: None,
                                        text_delta_override: Some(delta.to_uppercase()),
                                        reasoning_delta_override: None,
                                    },
                                )),
                            }
                        }
                    } else {
                        pb::StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Pass(
                                pb::PassAction::default(),
                            )),
                        }
                    };
                    if tx.send(Ok(decision)).await.is_err() {
                        break;
                    }
                }
            });
            let out = async_stream::stream! {
                while let Some(item) = rx.recv().await {
                    yield item;
                }
            };
            Ok(Response::new(Box::pin(out)))
        }

        async fn on_error(
            &self,
            _req: Request<pb::ErrorHookInput>,
        ) -> Result<Response<pb::ErrorHookDecision>, Status> {
            Ok(Response::new(pb::ErrorHookDecision::default()))
        }

        async fn list_providers(
            &self,
            _req: Request<pb::ListProvidersRequest>,
        ) -> Result<Response<pb::ListProvidersResponse>, Status> {
            Ok(Response::new(pb::ListProvidersResponse::default()))
        }

        async fn prepare_provider_request(
            &self,
            _req: Request<pb::ProviderRequestInput>,
        ) -> Result<Response<pb::ProviderRequestPlan>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn transform_provider_response(
            &self,
            _req: Request<pb::ProviderResponseInput>,
        ) -> Result<Response<pb::ProviderResponseOutput>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn transform_provider_stream(
            &self,
            _req: Request<Streaming<pb::ProviderStreamChunkInput>>,
        ) -> Result<Response<Self::TransformProviderStreamStream>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn invoke_provider(
            &self,
            _req: Request<pb::ProviderRequestInput>,
        ) -> Result<Response<pb::ProviderResponseOutput>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn invoke_provider_stream(
            &self,
            _req: Request<pb::ProviderRequestInput>,
        ) -> Result<Response<Self::InvokeProviderStreamStream>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn list_custom_routes(
            &self,
            _req: Request<pb::ListCustomRoutesRequest>,
        ) -> Result<Response<pb::ListCustomRoutesResponse>, Status> {
            Ok(Response::new(pb::ListCustomRoutesResponse::default()))
        }

        async fn handle_custom_route(
            &self,
            _req: Request<pb::CustomRouteRequest>,
        ) -> Result<Response<pb::CustomRouteDecision>, Status> {
            Err(Status::unimplemented("not implemented"))
        }

        async fn transform_custom_route_response(
            &self,
            _req: Request<pb::CustomRouteResponseInput>,
        ) -> Result<Response<pb::CustomRouteHttpResponse>, Status> {
            Err(Status::unimplemented("not implemented"))
        }
    }

    struct SlowPlugin;

    #[async_trait]
    impl Plugin for SlowPlugin {
        fn name(&self) -> &str {
            "slow"
        }

        async fn on_request(
            &self,
            _input: pb::RequestHookInput,
        ) -> Result<pb::RequestHookDecision, PluginError> {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Err(PluginError::Timeout(50))
        }
    }

    fn base_ctx(model: &str) -> pb::RequestContext {
        pb::RequestContext {
            request_id: "req-1".into(),
            tenant_id: "t-1".into(),
            virtual_key_id: "vk-1".into(),
            inbound_format: "openai_chat".into(),
            outbound_format: "openai_chat".into(),
            model_requested: model.into(),
            provider: String::new(),
            native_model: String::new(),
            provider_key_id: String::new(),
            headers: HashMap::new(),
            metadata: HashMap::new(),
            plugin_config_json: Vec::new(),
        }
    }

    fn base_req(text: &str) -> CanonicalRequest {
        CanonicalRequest {
            model: ModelRef::Alias("gpt-4o".into()),
            instructions: None,
            input: vec![Item::Message {
                role: Role::User,
                content: Content::Text(text.into()),
            }],
            max_tokens: None,
            temperature: None,
            top_p: None,
            stop: None,
            tools: None,
            tool_choice: None,
            stream: false,
            cache: Default::default(),
            metadata: HashMap::new(),
        }
    }

    async fn spawn_test_grpc_plugin() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve_plugin_on_listener(listener, TestGuardrailPlugin).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn grpc_plugin_full_lifecycle() {
        let endpoint = spawn_test_grpc_plugin().await;
        let cfg = PluginConfig {
            id: "p1".into(),
            name: "guardrail".into(),
            endpoint: endpoint.clone(),
            enabled: true,
            priority: 10,
            timeout_ms: 2000,
            failure_mode: FailureMode::FailClosed,
            scope: PluginScope::Global,
            hooks: vec![
                PluginHook::OnRequest,
                PluginHook::OnResponse,
                PluginHook::OnStreamEvent,
                PluginHook::OnError,
            ],
            model_filter: vec![],
            config: serde_json::json!({"mode": "strict"}),
        };

        let client = GrpcPlugin::new(cfg.clone());
        let meta = client.get_metadata().await.unwrap();
        assert_eq!(meta.name, "guardrail");

        let mgr = PluginManager::new();
        mgr.upsert_config(cfg).await;

        // Mutate + key override
        let mut ctx = base_ctx("gpt-4o");
        let mut req = base_req("hello");
        let out = mgr.run_on_request(&mut ctx, &mut req).await.unwrap();
        assert_eq!(
            ctx.metadata.get("checked").map(String::as_str),
            Some("true")
        );
        assert_eq!(req.instructions.as_deref(), Some("be concise"));
        match out {
            RequestPluginOutcome::Continue {
                upstream_headers,
                provider_key_override,
                ..
            } => {
                assert_eq!(
                    upstream_headers.get("x-plugin-trace").map(String::as_str),
                    Some("ok")
                );
                assert_eq!(provider_key_override.as_deref(), Some("backup-key"));
            }
            other => panic!("expected Continue, got {other:?}"),
        }

        // Reject
        let mut ctx = base_ctx("gpt-4o");
        let mut req = base_req("this is FORBIDDEN");
        match mgr.run_on_request(&mut ctx, &mut req).await.unwrap() {
            RequestPluginOutcome::Reject {
                status,
                kind,
                headers,
                ..
            } => {
                assert_eq!(status, 403);
                assert_eq!(kind, "content_blocked");
                assert_eq!(
                    headers.get("x-guardrail").map(String::as_str),
                    Some("blocked")
                );
            }
            other => panic!("expected Reject, got {other:?}"),
        }

        // Immediate short-circuit
        let mut ctx = base_ctx("gpt-4o");
        let mut req = base_req("CACHE_SHORT");
        match mgr.run_on_request(&mut ctx, &mut req).await.unwrap() {
            RequestPluginOutcome::Immediate { response, headers } => {
                assert_eq!(response.id, "imm-1");
                assert_eq!(headers.get("x-immediate").map(String::as_str), Some("1"));
            }
            other => panic!("expected Immediate, got {other:?}"),
        }

        // OnResponse PII redaction
        let mut resp = CanonicalResponse {
            id: "r1".into(),
            model: "gpt-4o".into(),
            provider: ProviderId::Openai,
            output: vec![Item::Message {
                role: Role::Assistant,
                content: Content::Text("my SECRET token".into()),
            }],
            stop_reason: StopReason::EndTurn,
            usage: Usage::zero(),
        };
        match mgr.run_on_response(&mut ctx, &mut resp).await.unwrap() {
            ResponsePluginOutcome::Continue { response_headers } => {
                assert_eq!(
                    response_headers.get("x-redacted").map(String::as_str),
                    Some("1")
                );
                assert_eq!(
                    resp.output[0],
                    Item::Message {
                        role: Role::Assistant,
                        content: Content::Text("[REDACTED]".into()),
                    }
                );
            }
            other => panic!("expected Continue, got {other:?}"),
        }

        // OnStreamEvent bidirectional stream: mutate, drop, abort
        let mut pipe = mgr
            .open_stream_pipeline(&base_ctx("gpt-4o"))
            .await
            .unwrap()
            .expect("pipeline should open");

        match pipe
            .process_event(StreamEvent::TextDelta { text: "hi".into() })
            .await
        {
            StreamEventOutcome::Forward(StreamEvent::TextDelta { text }) => {
                assert_eq!(text, "HI");
            }
            other => panic!("expected mutated Forward, got {other:?}"),
        }

        assert!(matches!(
            pipe.process_event(StreamEvent::TextDelta {
                text: "drop-me".into(),
            })
            .await,
            StreamEventOutcome::Drop
        ));

        assert!(matches!(
            pipe.process_event(StreamEvent::TextDelta {
                text: "STOP".into(),
            })
            .await,
            StreamEventOutcome::Abort(CoreError::Stream { .. })
        ));
        pipe.close().await;
    }

    #[tokio::test]
    async fn failure_mode_open_vs_closed_and_priority() {
        let mgr = PluginManager::new();
        mgr.register_native(
            PluginConfig {
                id: "open".into(),
                name: "open-slow".into(),
                endpoint: "native".into(),
                enabled: true,
                priority: 1,
                timeout_ms: 50,
                failure_mode: FailureMode::FailOpen,
                scope: PluginScope::Global,
                hooks: vec![PluginHook::OnRequest],
                model_filter: vec![],
                config: serde_json::json!({}),
            },
            Arc::new(SlowPlugin),
        )
        .await;

        let mut ctx = base_ctx("gpt-4o");
        let mut req = base_req("hi");
        // FailOpen continues despite error.
        assert!(matches!(
            mgr.run_on_request(&mut ctx, &mut req).await,
            Ok(RequestPluginOutcome::Continue { .. })
        ));

        // FailClosed rejects.
        mgr.register_native(
            PluginConfig {
                id: "closed".into(),
                name: "closed-slow".into(),
                endpoint: "native".into(),
                enabled: true,
                priority: 2,
                timeout_ms: 50,
                failure_mode: FailureMode::FailClosed,
                scope: PluginScope::Global,
                hooks: vec![PluginHook::OnRequest],
                model_filter: vec![],
                config: serde_json::json!({}),
            },
            Arc::new(SlowPlugin),
        )
        .await;
        assert!(mgr.run_on_request(&mut ctx, &mut req).await.is_err());

        // Ordering check
        let names: Vec<String> = mgr
            .list_configs()
            .await
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(names, vec!["open-slow", "closed-slow"]);
    }
}

//! Example standalone gRPC plugin for `unillm-proxy`.
//!
//! Run with:
//! ```bash
//! cargo run -p unillm-plugin --example guardrail_plugin
//! ```
//! Then register it in `unillm-proxy` via `UNILLM_PLUGINS` or `POST /admin/plugins`:
//! ```json
//! {
//!   "name": "guardrail",
//!   "endpoint": "http://127.0.0.1:50051",
//!   "hooks": ["on_request", "on_response", "on_stream_event"],
//!   "failure_mode": "fail_closed",
//!   "config": { "blocked_terms": ["drop table"] }
//! }
//! ```

use std::collections::HashMap;
use std::net::SocketAddr;

use futures::stream::BoxStream;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};
use unillm_plugin::pb::{
    self, AbortStreamAction, HookPhase, MutateResponseAction, MutateStreamEventAction, PassAction,
    PluginMetadataRequest, PluginMetadataResponse, RejectAction, RequestHookDecision,
    RequestHookInput, ResponseHookDecision, ResponseHookInput, StreamHookDecision, StreamHookInput,
};
use unillm_plugin::serve_plugin;

struct GuardrailService;

fn blocked_terms_from_config(cfg_json: &[u8]) -> Vec<String> {
    if cfg_json.is_empty() {
        return vec!["forbidden".into()];
    }
    serde_json::from_slice::<serde_json::Value>(cfg_json)
        .ok()
        .and_then(|v| v.get("blocked_terms")?.as_array().cloned())
        .map(|arr| {
            arr.into_iter()
                .filter_map(|x| x.as_str().map(|s| s.to_lowercase()))
                .collect()
        })
        .unwrap_or_else(|| vec!["forbidden".into()])
}

#[tonic::async_trait]
impl pb::plugin_service_server::PluginService for GuardrailService {
    type OnStreamEventStream = BoxStream<'static, Result<StreamHookDecision, Status>>;
    type TransformProviderStreamStream =
        BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;
    type InvokeProviderStreamStream =
        BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;

    async fn get_metadata(
        &self,
        _req: Request<PluginMetadataRequest>,
    ) -> Result<Response<PluginMetadataResponse>, Status> {
        Ok(Response::new(PluginMetadataResponse {
            name: "guardrail".into(),
            version: "0.1.0".into(),
            description: "Blocks forbidden prompts and redacts simple secret tokens".into(),
            supported_hooks: vec![
                HookPhase::OnRequest as i32,
                HookPhase::OnResponse as i32,
                HookPhase::OnStreamEvent as i32,
            ],
        }))
    }

    async fn on_request(
        &self,
        req: Request<RequestHookInput>,
    ) -> Result<Response<RequestHookDecision>, Status> {
        let input = req.into_inner();
        let cfg_bytes = input
            .context
            .as_ref()
            .map(|c| c.plugin_config_json.as_slice())
            .unwrap_or(&[]);
        let terms = blocked_terms_from_config(cfg_bytes);
        for msg in &input.messages {
            let lower = msg.text.to_lowercase();
            if let Some(hit) = terms.iter().find(|t| lower.contains(t.as_str())) {
                return Ok(Response::new(RequestHookDecision {
                    action: Some(pb::request_hook_decision::Action::Reject(RejectAction {
                        status_code: 403,
                        error_kind: "guardrail_blocked".into(),
                        message: format!("request blocked by guardrail rule: '{hit}'"),
                        response_headers: HashMap::from([(
                            "x-unillm-guardrail".into(),
                            "blocked".into(),
                        )]),
                    })),
                }));
            }
        }
        Ok(Response::new(RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Pass(PassAction {
                metadata_mutations: HashMap::from([("guardrail".into(), "passed".into())]),
                header_mutations: HashMap::new(),
            })),
        }))
    }

    async fn on_response(
        &self,
        req: Request<ResponseHookInput>,
    ) -> Result<Response<ResponseHookDecision>, Status> {
        let input = req.into_inner();
        if input.output_text.contains("sk-")
            && let Ok(mut resp) =
                serde_json::from_slice::<unillm_core::Response>(&input.canonical_response_json)
        {
            for item in &mut resp.output {
                if let unillm_core::Item::Message {
                    content: unillm_core::Content::Text(t),
                    ..
                } = item
                {
                    *t = t.replace("sk-", "sk-[REDACTED]-");
                }
            }
            return Ok(Response::new(ResponseHookDecision {
                action: Some(pb::response_hook_decision::Action::Mutate(
                    MutateResponseAction {
                        canonical_response_json: serde_json::to_vec(&resp).ok(),
                        response_headers: HashMap::from([(
                            "x-unillm-redacted".into(),
                            "true".into(),
                        )]),
                        metadata_mutations: HashMap::new(),
                    },
                )),
            }));
        }
        Ok(Response::new(ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Pass(
                PassAction::default(),
            )),
        }))
    }

    async fn on_stream_event(
        &self,
        req: Request<Streaming<StreamHookInput>>,
    ) -> Result<Response<Self::OnStreamEventStream>, Status> {
        let mut inbound = req.into_inner();
        let (tx, mut rx) = mpsc::channel(32);
        tokio::spawn(async move {
            while let Ok(Some(ev)) = inbound.message().await {
                let decision = if let Some(delta) = ev.text_delta {
                    if delta.contains("FORBIDDEN_STREAM") {
                        StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Abort(
                                AbortStreamAction {
                                    error_kind: "guardrail_stream_abort".into(),
                                    message: "blocked token detected in stream".into(),
                                },
                            )),
                        }
                    } else if delta.contains("sk-") {
                        StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Mutate(
                                MutateStreamEventAction {
                                    canonical_event_json: None,
                                    text_delta_override: Some(
                                        delta.replace("sk-", "sk-[REDACTED]-"),
                                    ),
                                    reasoning_delta_override: None,
                                },
                            )),
                        }
                    } else {
                        StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Pass(
                                PassAction::default(),
                            )),
                        }
                    }
                } else {
                    StreamHookDecision {
                        sequence: ev.sequence,
                        action: Some(pb::stream_hook_decision::Action::Pass(PassAction::default())),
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = std::env::var("PLUGIN_BIND")
        .unwrap_or_else(|_| "127.0.0.1:50051".into())
        .parse()?;
    println!("guardrail plugin listening on {addr}");
    serve_plugin(addr, GuardrailService).await?;
    Ok(())
}

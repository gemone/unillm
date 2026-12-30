//! Example gRPC plugin demonstrating **Provider Adapters** and **Custom Native Inbound Routes**.
//!
//! Run:
//! ```bash
//! PLUGIN_BIND=127.0.0.1:50052 \
//! UPSTREAM_BASE_URL=http://127.0.0.1:9000 \
//! cargo run -p unillm-plugin --example custom_provider_plugin
//! ```
//!
//! Registers:
//! 1. Provider `custom-auth-oai` — custom `X-Corp-Signature` auth header + custom `/corp/v2/infer`
//!    path returning OpenAI Chat JSON/SSE (unillm translates to OpenAI / Anthropic / Canonical).
//! 2. Provider `proprietary-llm` — proprietary request/response JSON transformed into `OPENAI_CHAT`
//!    so unillm auto-converts across all 3 client dialects.
//! 3. Provider `direct-echo` — keyless `DirectExecutePlan` handled fully inside the plugin
//!    (`InvokeProvider` / `InvokeProviderStream`) returning `CANONICAL` IR.
//! 4. Custom route `POST /custom/v1/generate` (`require_auth = true`) — converts custom body into
//!    `OPENAI_CHAT`, runs through unillm's full pipeline, and reshapes output back to custom JSON.
//! 5. Custom route `GET /custom/v1/info` (`require_auth = false`) — direct native HTTP response.

use std::collections::HashMap;
use std::net::SocketAddr;

use futures::stream::BoxStream;
use serde_json::{Value, json};
use tonic::{Request, Response, Status, Streaming};
use unillm_core::ProviderId;
use unillm_core::ir::{Content, Item, Response as CanonicalResponse, Role, StopReason, Usage};
use unillm_core::stream::StreamEvent;
use unillm_plugin::pb;
use unillm_plugin::serve_plugin;

struct CustomProviderPlugin {
    upstream_base_url: String,
}

#[tonic::async_trait]
impl pb::plugin_service_server::PluginService for CustomProviderPlugin {
    type OnStreamEventStream = BoxStream<'static, Result<pb::StreamHookDecision, Status>>;
    type TransformProviderStreamStream =
        BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;
    type InvokeProviderStreamStream =
        BoxStream<'static, Result<pb::ProviderStreamChunkOutput, Status>>;

    async fn get_metadata(
        &self,
        _req: Request<pb::PluginMetadataRequest>,
    ) -> Result<Response<pb::PluginMetadataResponse>, Status> {
        Ok(Response::new(pb::PluginMetadataResponse {
            name: "custom-provider-example".into(),
            version: "0.1.0".into(),
            description:
                "Custom auth/path providers, 1-of-3 format adapter, direct execute & native routes"
                    .into(),
            supported_hooks: vec![
                pb::HookPhase::Provider as i32,
                pb::HookPhase::CustomRoute as i32,
            ],
        }))
    }

    async fn on_request(
        &self,
        _req: Request<pb::RequestHookInput>,
    ) -> Result<Response<pb::RequestHookDecision>, Status> {
        Ok(Response::new(pb::RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Pass(
                pb::PassAction::default(),
            )),
        }))
    }

    async fn on_response(
        &self,
        _req: Request<pb::ResponseHookInput>,
    ) -> Result<Response<pb::ResponseHookDecision>, Status> {
        Ok(Response::new(pb::ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Pass(
                pb::PassAction::default(),
            )),
        }))
    }

    async fn on_stream_event(
        &self,
        _req: Request<Streaming<pb::StreamHookInput>>,
    ) -> Result<Response<Self::OnStreamEventStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn on_error(
        &self,
        _req: Request<pb::ErrorHookInput>,
    ) -> Result<Response<pb::ErrorHookDecision>, Status> {
        Ok(Response::new(pb::ErrorHookDecision::default()))
    }

    // --- Provider Adapter RPCs -----------------------------------------------

    async fn list_providers(
        &self,
        _req: Request<pb::ListProvidersRequest>,
    ) -> Result<Response<pb::ListProvidersResponse>, Status> {
        Ok(Response::new(pb::ListProvidersResponse {
            providers: vec![
                pb::ProviderPluginSpec {
                    name: "custom-auth-oai".into(),
                    default_base_url: self.upstream_base_url.clone(),
                    default_headers: HashMap::new(),
                    max_retries: 1,
                    timeout_secs: Some(30),
                    description:
                        "Custom X-Corp-Signature auth + /corp/v2/infer path (OpenAI format)".into(),
                    requires_api_key: true,
                },
                pb::ProviderPluginSpec {
                    name: "proprietary-llm".into(),
                    default_base_url: self.upstream_base_url.clone(),
                    default_headers: HashMap::new(),
                    max_retries: 1,
                    timeout_secs: Some(30),
                    description:
                        "Proprietary JSON transformed into OPENAI_CHAT for 3-dialect conversion"
                            .into(),
                    requires_api_key: true,
                },
                pb::ProviderPluginSpec {
                    name: "direct-echo".into(),
                    default_base_url: String::new(),
                    default_headers: HashMap::new(),
                    max_retries: 0,
                    timeout_secs: None,
                    description: "Keyless direct execution returning canonical IR".into(),
                    requires_api_key: false,
                },
            ],
        }))
    }

    async fn prepare_provider_request(
        &self,
        req: Request<pb::ProviderRequestInput>,
    ) -> Result<Response<pb::ProviderRequestPlan>, Status> {
        let input = req.into_inner();
        match input.provider_name.as_str() {
            "direct-echo" => Ok(Response::new(pb::ProviderRequestPlan {
                mode: Some(pb::provider_request_plan::Mode::Direct(
                    pb::DirectExecutePlan {},
                )),
            })),
            "proprietary-llm" => {
                let oai: Value = serde_json::from_slice(&input.openai_chat_request_json)
                    .unwrap_or_else(|_| json!({}));
                let prompt = oai["messages"]
                    .as_array()
                    .and_then(|arr| arr.last())
                    .and_then(|m| {
                        m["content"].as_str().or_else(|| {
                            m["content"]
                                .as_array()
                                .and_then(|blocks| blocks.iter().find_map(|b| b["text"].as_str()))
                        })
                    })
                    .unwrap_or("");
                let custom_body = serde_json::to_vec(&json!({
                    "model_id": oai["model"],
                    "prompt_text": prompt,
                }))
                .unwrap_or_default();
                let mut headers = input.provider_headers;
                headers.insert("x-api-token".into(), input.api_key);
                headers.insert("content-type".into(), "application/json".into());
                Ok(Response::new(pb::ProviderRequestPlan {
                    mode: Some(pb::provider_request_plan::Mode::Http(
                        pb::HttpDispatchPlan {
                            method: "POST".into(),
                            url: "/proprietary/infer".into(),
                            headers,
                            body: custom_body,
                            request_format: pb::WireFormat::OpenaiChat as i32,
                            response_format: pb::WireFormat::OpenaiChat as i32,
                            transform_response: true,
                        },
                    )),
                }))
            }
            _ => {
                // custom-auth-oai: inject custom auth header and hit custom path.
                let mut headers = input.provider_headers;
                headers.insert("x-corp-signature".into(), format!("sig:{}", input.api_key));
                Ok(Response::new(pb::ProviderRequestPlan {
                    mode: Some(pb::provider_request_plan::Mode::Http(
                        pb::HttpDispatchPlan {
                            method: "POST".into(),
                            url: "/corp/v2/infer".into(),
                            headers,
                            body: Vec::new(), // unillm sends pre-rendered OpenAI Chat body
                            request_format: pb::WireFormat::OpenaiChat as i32,
                            response_format: pb::WireFormat::OpenaiChat as i32,
                            transform_response: false,
                        },
                    )),
                }))
            }
        }
    }

    async fn transform_provider_response(
        &self,
        req: Request<pb::ProviderResponseInput>,
    ) -> Result<Response<pb::ProviderResponseOutput>, Status> {
        let input = req.into_inner();
        let raw: Value = serde_json::from_slice(&input.body).unwrap_or_else(|_| json!({}));
        let reply = raw["answer"].as_str().unwrap_or("empty");
        let model = raw["model_id"].as_str().unwrap_or("proprietary-model");
        let oai = json!({
            "id": "prop-1",
            "object": "chat.completion",
            "model": model,
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": reply },
                "finish_reason": "stop"
            }],
            "usage": { "prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8 }
        });
        Ok(Response::new(pb::ProviderResponseOutput {
            status_code: input.status_code,
            format: pb::WireFormat::OpenaiChat as i32,
            payload_json: serde_json::to_vec(&oai).unwrap_or_default(),
            response_headers: HashMap::new(),
            error_message: None,
            retry_after_ms: None,
        }))
    }

    async fn transform_provider_stream(
        &self,
        req: Request<Streaming<pb::ProviderStreamChunkInput>>,
    ) -> Result<Response<Self::TransformProviderStreamStream>, Status> {
        let mut inbound = req.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            while let Ok(Some(chunk)) = inbound.message().await {
                if chunk.is_eof {
                    let _ = tx
                        .send(Ok(pb::ProviderStreamChunkOutput {
                            sequence: chunk.sequence,
                            format: pb::WireFormat::OpenaiChat as i32,
                            sse_event: String::new(),
                            payload_json: Vec::new(),
                            is_done: true,
                            drop: false,
                            error_message: None,
                        }))
                        .await;
                    break;
                }
                let text = serde_json::from_slice::<Value>(&chunk.data)
                    .ok()
                    .and_then(|v| v["token"].as_str().map(str::to_owned))
                    .unwrap_or_default();
                let oai_chunk = json!({
                    "id": "prop-s1",
                    "model": "proprietary-model",
                    "choices": [{ "index": 0, "delta": { "content": text } }]
                });
                if tx
                    .send(Ok(pb::ProviderStreamChunkOutput {
                        sequence: chunk.sequence,
                        format: pb::WireFormat::OpenaiChat as i32,
                        sse_event: String::new(),
                        payload_json: serde_json::to_vec(&oai_chunk).unwrap_or_default(),
                        is_done: false,
                        drop: text.is_empty(),
                        error_message: None,
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let out = futures::stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Response::new(Box::pin(out)))
    }

    async fn invoke_provider(
        &self,
        req: Request<pb::ProviderRequestInput>,
    ) -> Result<Response<pb::ProviderResponseOutput>, Status> {
        let input = req.into_inner();
        let oai: Value =
            serde_json::from_slice(&input.openai_chat_request_json).unwrap_or_else(|_| json!({}));
        let model = oai["model"].as_str().unwrap_or("direct-echo").to_string();
        let prompt = oai["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| {
                m["content"].as_str().or_else(|| {
                    m["content"]
                        .as_array()
                        .and_then(|blocks| blocks.iter().find_map(|b| b["text"].as_str()))
                })
            })
            .unwrap_or("");
        let resp = CanonicalResponse {
            id: "direct-1".into(),
            model,
            provider: ProviderId::Openai,
            output: vec![Item::Message {
                role: Role::Assistant,
                content: Content::Text(format!("direct-echo: {prompt}")),
            }],
            stop_reason: StopReason::EndTurn,
            usage: Usage::zero(),
        };
        Ok(Response::new(pb::ProviderResponseOutput {
            status_code: 200,
            format: pb::WireFormat::Canonical as i32,
            payload_json: serde_json::to_vec(&resp).unwrap_or_default(),
            response_headers: HashMap::new(),
            error_message: None,
            retry_after_ms: None,
        }))
    }

    async fn invoke_provider_stream(
        &self,
        _req: Request<pb::ProviderRequestInput>,
    ) -> Result<Response<Self::InvokeProviderStreamStream>, Status> {
        let final_resp = CanonicalResponse {
            id: "direct-s1".into(),
            model: "direct-echo".into(),
            provider: ProviderId::Openai,
            output: vec![Item::Message {
                role: Role::Assistant,
                content: Content::Text("direct-stream".into()),
            }],
            stop_reason: StopReason::EndTurn,
            usage: Usage::zero(),
        };
        let evs = vec![
            StreamEvent::Created {
                response: unillm_core::stream::ResponseHeader {
                    id: "direct-s1".into(),
                    model: "direct-echo".into(),
                    provider: ProviderId::Openai,
                    input_usage: None,
                },
            },
            StreamEvent::TextDelta {
                text: "direct-".into(),
            },
            StreamEvent::TextDelta {
                text: "stream".into(),
            },
            StreamEvent::Completed {
                response: final_resp,
            },
        ];
        let items: Vec<Result<pb::ProviderStreamChunkOutput, Status>> = evs
            .into_iter()
            .enumerate()
            .map(|(i, ev)| {
                let is_done = matches!(ev, StreamEvent::Completed { .. });
                Ok(pb::ProviderStreamChunkOutput {
                    sequence: (i + 1) as u64,
                    format: pb::WireFormat::Canonical as i32,
                    sse_event: String::new(),
                    payload_json: serde_json::to_vec(&ev).unwrap_or_default(),
                    is_done,
                    drop: false,
                    error_message: None,
                })
            })
            .collect();
        Ok(Response::new(Box::pin(futures::stream::iter(items))))
    }

    // --- Custom Native Inbound Route RPCs ------------------------------------

    async fn list_custom_routes(
        &self,
        _req: Request<pb::ListCustomRoutesRequest>,
    ) -> Result<Response<pb::ListCustomRoutesResponse>, Status> {
        Ok(Response::new(pb::ListCustomRoutesResponse {
            routes: vec![
                pb::CustomRouteSpec {
                    method: "POST".into(),
                    path_prefix: "/custom/v1/generate".into(),
                    require_auth: true,
                    description: "Custom request/response schema converted via OPENAI_CHAT".into(),
                },
                pb::CustomRouteSpec {
                    method: "GET".into(),
                    path_prefix: "/custom/v1/info".into(),
                    require_auth: false,
                    description: "Direct native HTTP metadata endpoint".into(),
                },
            ],
        }))
    }

    async fn handle_custom_route(
        &self,
        req: Request<pb::CustomRouteRequest>,
    ) -> Result<Response<pb::CustomRouteDecision>, Status> {
        let r = req.into_inner();
        if r.path == "/custom/v1/info" {
            let body = serde_json::to_vec(&json!({
                "plugin": "custom-provider-example",
                "providers": ["custom-auth-oai", "proprietary-llm", "direct-echo"],
            }))
            .unwrap_or_default();
            return Ok(Response::new(pb::CustomRouteDecision {
                action: Some(pb::custom_route_decision::Action::Direct(
                    pb::CustomRouteHttpResponse {
                        status_code: 200,
                        headers: HashMap::from([(
                            "content-type".into(),
                            "application/json".into(),
                        )]),
                        body,
                    },
                )),
            }));
        }

        let input: Value = serde_json::from_slice(&r.body).unwrap_or_else(|_| json!({}));
        let model = input["target_model"].as_str().unwrap_or("gpt-4o");
        let text = input["prompt"].as_str().unwrap_or("");
        let oai_req = json!({
            "model": model,
            "messages": [{ "role": "user", "content": text }],
        });
        Ok(Response::new(pb::CustomRouteDecision {
            action: Some(pb::custom_route_decision::Action::Convert(
                pb::CustomRouteConvertAction {
                    request_format: pb::WireFormat::OpenaiChat as i32,
                    request_json: serde_json::to_vec(&oai_req).unwrap_or_default(),
                    response_format: pb::WireFormat::OpenaiChat as i32,
                    transform_response: true,
                    metadata_mutations: HashMap::new(),
                },
            )),
        }))
    }

    async fn transform_custom_route_response(
        &self,
        req: Request<pb::CustomRouteResponseInput>,
    ) -> Result<Response<pb::CustomRouteHttpResponse>, Status> {
        let r = req.into_inner();
        let oai: Value = serde_json::from_slice(&r.payload_json).unwrap_or_else(|_| json!({}));
        let text = oai["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("");
        let body = serde_json::to_vec(&json!({ "ok": true, "text": text })).unwrap_or_default();
        Ok(Response::new(pb::CustomRouteHttpResponse {
            status_code: r.status_code,
            headers: HashMap::from([("content-type".into(), "application/json".into())]),
            body,
        }))
    }
}

#[tokio::main]
async fn main() {
    let bind: SocketAddr = std::env::var("PLUGIN_BIND")
        .unwrap_or_else(|_| "127.0.0.1:50052".into())
        .parse()
        .expect("invalid PLUGIN_BIND");
    let upstream_base_url =
        std::env::var("UPSTREAM_BASE_URL").unwrap_or_else(|_| "http://127.0.0.1:9000".into());
    println!("custom-provider-example plugin listening on {bind} (upstream: {upstream_base_url})");
    serve_plugin(bind, CustomProviderPlugin { upstream_base_url })
        .await
        .expect("plugin server failed");
}

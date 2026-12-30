//! Full-featured example gRPC plugin for `unillm-proxy` (`unillm.plugin.v1.PluginService`).
//!
//! Demonstrates all 5 RPC hooks with live dynamic config via `RequestContext.plugin_config_json`
//! (no restart required when updated via `PATCH /admin/plugins/{id}` or the Web UI):
//!
//! - `blocked_terms`       (`OnRequest` → `Reject` 403 `guardrail_blocked`)
//! - `canned_triggers`     (`OnRequest` → `Immediate` response, bypasses upstream)
//! - `inject_system_prefix`(`OnRequest` → `Mutate` instructions)
//! - `route_model_map`     (`OnRequest` → `Mutate` `model_override`)
//! - `pin_key_header` / `pin_key_map` (`OnRequest` → `Mutate` `provider_key_override`)
//! - `redact_patterns`     (`OnResponse` + bidirectional `OnStreamEvent` → real-time redaction)
//! - `stream_abort_terms`  (`OnStreamEvent` → `Abort` mid-stream)
//! - `OnError`             → structured JSON audit log to stdout
//!
//! Run:
//! ```bash
//! cargo run -p unillm-plugin --example unillm_example_plugin
//! ```

use std::collections::HashMap;
use std::net::SocketAddr;

use futures::stream::BoxStream;
use serde::Deserialize;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};
use unillm_core::{
    Content, Item, ProviderId, Response as CanonicalResponse, Role, StopReason, Usage,
};
use unillm_plugin::pb::{
    self, AbortStreamAction, ErrorHookDecision, ErrorHookInput, HookPhase, ImmediateResponseAction,
    MutateRequestAction, MutateResponseAction, MutateStreamEventAction, PassAction,
    PluginMetadataRequest, PluginMetadataResponse, RejectAction, RequestHookDecision,
    RequestHookInput, ResponseHookDecision, ResponseHookInput, StreamHookDecision, StreamHookInput,
};
use unillm_plugin::serve_plugin;

/// Dynamic JSON config delivered on every hook via `RequestContext.plugin_config_json`.
#[derive(Debug, Clone, Deserialize)]
struct ExamplePluginConfig {
    #[serde(default)]
    blocked_terms: Vec<String>,
    #[serde(default)]
    canned_triggers: HashMap<String, String>,
    #[serde(default)]
    inject_system_prefix: Option<String>,
    #[serde(default)]
    route_model_map: HashMap<String, String>,
    #[serde(default)]
    pin_key_header: Option<String>,
    #[serde(default)]
    pin_key_map: HashMap<String, String>,
    #[serde(default = "default_redact_patterns")]
    redact_patterns: Vec<String>,
    #[serde(default)]
    stream_abort_terms: Vec<String>,
}

fn default_redact_patterns() -> Vec<String> {
    vec!["sk-".to_string(), "Bearer ".to_string()]
}

impl Default for ExamplePluginConfig {
    fn default() -> Self {
        Self {
            blocked_terms: Vec::new(),
            canned_triggers: HashMap::new(),
            inject_system_prefix: None,
            route_model_map: HashMap::new(),
            pin_key_header: None,
            pin_key_map: HashMap::new(),
            redact_patterns: default_redact_patterns(),
            stream_abort_terms: Vec::new(),
        }
    }
}

fn parse_config(bytes: &[u8]) -> ExamplePluginConfig {
    if bytes.is_empty() {
        return ExamplePluginConfig::default();
    }
    serde_json::from_slice(bytes).unwrap_or_default()
}

fn apply_redactions(text: &str, patterns: &[String]) -> (String, bool) {
    let mut out = text.to_string();
    let mut changed = false;
    for pat in patterns {
        if !pat.is_empty() && out.contains(pat.as_str()) {
            out = out.replace(pat.as_str(), "[REDACTED]");
            changed = true;
        }
    }
    (out, changed)
}

fn parse_provider(s: &str) -> ProviderId {
    match s.to_ascii_lowercase().as_str() {
        "anthropic" => ProviderId::Anthropic,
        "openrouter" => ProviderId::Openrouter,
        "deepseek" => ProviderId::Deepseek,
        _ => ProviderId::Openai,
    }
}

struct UnillmExamplePlugin;

#[tonic::async_trait]
impl pb::plugin_service_server::PluginService for UnillmExamplePlugin {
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
            name: "unillm-example-plugin".into(),
            version: "0.1.0".into(),
            description: "Full example plugin: guardrails, canned short-circuit, model rewrite, VIP key pinning, PII redaction, stream abort, error audit log".into(),
            supported_hooks: vec![
                HookPhase::OnRequest as i32,
                HookPhase::OnResponse as i32,
                HookPhase::OnStreamEvent as i32,
                HookPhase::OnError as i32,
            ],
        }))
    }

    async fn on_request(
        &self,
        req: Request<RequestHookInput>,
    ) -> Result<Response<RequestHookDecision>, Status> {
        let input = req.into_inner();
        let ctx = input.context.as_ref();
        let cfg = ctx
            .map(|c| parse_config(&c.plugin_config_json))
            .unwrap_or_default();

        // 1) Prompt guardrail check -> Reject (403)
        for msg in &input.messages {
            let lower = msg.text.to_lowercase();
            if let Some(term) = cfg
                .blocked_terms
                .iter()
                .find(|t| !t.is_empty() && lower.contains(&t.to_lowercase()))
            {
                return Ok(Response::new(RequestHookDecision {
                    action: Some(pb::request_hook_decision::Action::Reject(RejectAction {
                        status_code: 403,
                        error_kind: "guardrail_blocked".into(),
                        message: format!("request blocked by example plugin (matched '{term}')"),
                        response_headers: HashMap::from([
                            ("x-unillm-guardrail".into(), "blocked".into()),
                            ("x-unillm-plugin".into(), "unillm-example-plugin".into()),
                        ]),
                    })),
                }));
            }
        }

        // 2) Canned trigger check -> Immediate response (skips upstream completely)
        if let Some(last_user) = input.messages.iter().rev().find(|m| m.role == "user") {
            let trimmed = last_user.text.trim().to_lowercase();
            for (trigger, reply) in &cfg.canned_triggers {
                if trimmed == trigger.trim().to_lowercase() {
                    let provider = ctx
                        .map(|c| parse_provider(&c.provider))
                        .unwrap_or(ProviderId::Openai);
                    let resp = CanonicalResponse {
                        id: format!(
                            "plugin-imm-{}",
                            ctx.map(|c| c.request_id.as_str()).unwrap_or("0")
                        ),
                        model: input.model.clone(),
                        provider,
                        output: vec![Item::Message {
                            role: Role::Assistant,
                            content: Content::Text(reply.clone()),
                        }],
                        stop_reason: StopReason::EndTurn,
                        usage: Usage::zero(),
                    };
                    let bytes = serde_json::to_vec(&resp).map_err(|e| {
                        Status::internal(format!("failed to serialize immediate response: {e}"))
                    })?;
                    return Ok(Response::new(RequestHookDecision {
                        action: Some(pb::request_hook_decision::Action::Immediate(
                            ImmediateResponseAction {
                                canonical_response_json: bytes,
                                response_headers: HashMap::from([
                                    ("x-unillm-plugin-cache".into(), "hit".into()),
                                    ("x-unillm-plugin".into(), "unillm-example-plugin".into()),
                                ]),
                                metadata_mutations: HashMap::from([(
                                    "example_plugin.short_circuit".into(),
                                    "true".into(),
                                )]),
                            },
                        )),
                    }));
                }
            }
        }

        // 3) Request mutations: system prefix, model rewrite, VIP key pinning
        let mut instructions_override = None;
        if let Some(prefix) = &cfg.inject_system_prefix
            && !prefix.is_empty()
        {
            instructions_override = Some(match &input.instructions {
                Some(existing) if !existing.is_empty() => format!("{prefix}\n\n{existing}"),
                _ => prefix.clone(),
            });
        }

        let model_override = cfg.route_model_map.get(&input.model).cloned();

        let provider_key_override = cfg.pin_key_header.as_deref().and_then(|hdr_name| {
            let hdr_lower = hdr_name.to_ascii_lowercase();
            let val = ctx?.headers.get(&hdr_lower)?;
            cfg.pin_key_map.get(val).cloned()
        });

        let has_mutation = instructions_override.is_some()
            || model_override.is_some()
            || provider_key_override.is_some();

        if has_mutation {
            let mut metadata_mutations =
                HashMap::from([("example_plugin.mutated".into(), "true".into())]);
            if let Some(ref pinned) = provider_key_override {
                metadata_mutations.insert("example_plugin.pinned_key".into(), pinned.clone());
            }
            if let Some(ref mapped) = model_override {
                metadata_mutations.insert("example_plugin.model_override".into(), mapped.clone());
            }
            return Ok(Response::new(RequestHookDecision {
                action: Some(pb::request_hook_decision::Action::Mutate(
                    MutateRequestAction {
                        canonical_request_json: None,
                        model_override,
                        instructions_override,
                        provider_key_override,
                        metadata_mutations,
                        upstream_header_mutations: HashMap::from([(
                            "x-unillm-example-plugin".into(),
                            "v0.1.0".into(),
                        )]),
                    },
                )),
            }));
        }

        Ok(Response::new(RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Pass(PassAction {
                metadata_mutations: HashMap::from([(
                    "example_plugin.status".into(),
                    "passed".into(),
                )]),
                header_mutations: HashMap::from([(
                    "x-unillm-example-plugin".into(),
                    "v0.1.0".into(),
                )]),
            })),
        }))
    }

    async fn on_response(
        &self,
        req: Request<ResponseHookInput>,
    ) -> Result<Response<ResponseHookDecision>, Status> {
        let input = req.into_inner();
        let cfg = input
            .context
            .as_ref()
            .map(|c| parse_config(&c.plugin_config_json))
            .unwrap_or_default();

        let (_, would_redact) = apply_redactions(&input.output_text, &cfg.redact_patterns);
        if would_redact
            && let Ok(mut resp) =
                serde_json::from_slice::<CanonicalResponse>(&input.canonical_response_json)
        {
            let mut changed = false;
            for item in &mut resp.output {
                if let Item::Message {
                    content: Content::Text(text),
                    ..
                } = item
                {
                    let (redacted, hit) = apply_redactions(text, &cfg.redact_patterns);
                    if hit {
                        *text = redacted;
                        changed = true;
                    }
                }
            }
            if changed {
                let bytes = serde_json::to_vec(&resp).map_err(|e| {
                    Status::internal(format!("failed to serialize mutated response: {e}"))
                })?;
                return Ok(Response::new(ResponseHookDecision {
                    action: Some(pb::response_hook_decision::Action::Mutate(
                        MutateResponseAction {
                            canonical_response_json: Some(bytes),
                            response_headers: HashMap::from([
                                ("x-unillm-redacted".into(), "true".into()),
                                ("x-unillm-plugin".into(), "unillm-example-plugin".into()),
                            ]),
                            metadata_mutations: HashMap::from([(
                                "example_plugin.redacted".into(),
                                "true".into(),
                            )]),
                        },
                    )),
                }));
            }
        }

        Ok(Response::new(ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Pass(PassAction {
                metadata_mutations: HashMap::new(),
                header_mutations: HashMap::from([(
                    "x-unillm-plugin".into(),
                    "unillm-example-plugin".into(),
                )]),
            })),
        }))
    }

    async fn on_stream_event(
        &self,
        req: Request<Streaming<StreamHookInput>>,
    ) -> Result<Response<Self::OnStreamEventStream>, Status> {
        let mut inbound = req.into_inner();
        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            while let Ok(Some(ev)) = inbound.message().await {
                let cfg = ev
                    .context
                    .as_ref()
                    .map(|c| parse_config(&c.plugin_config_json))
                    .unwrap_or_default();

                let decision = if let Some(delta) = ev.text_delta {
                    let lower = delta.to_lowercase();
                    if let Some(term) = cfg
                        .stream_abort_terms
                        .iter()
                        .find(|t| !t.is_empty() && lower.contains(&t.to_lowercase()))
                    {
                        StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Abort(
                                AbortStreamAction {
                                    error_kind: "stream_guardrail_abort".into(),
                                    message: format!("aborted stream on term '{term}'"),
                                },
                            )),
                        }
                    } else {
                        let (redacted, hit) = apply_redactions(&delta, &cfg.redact_patterns);
                        if hit {
                            StreamHookDecision {
                                sequence: ev.sequence,
                                action: Some(pb::stream_hook_decision::Action::Mutate(
                                    MutateStreamEventAction {
                                        canonical_event_json: None,
                                        text_delta_override: Some(redacted),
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

        let out = futures::stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Response::new(Box::pin(out)))
    }

    async fn on_error(
        &self,
        req: Request<ErrorHookInput>,
    ) -> Result<Response<ErrorHookDecision>, Status> {
        let input = req.into_inner();
        let ctx = input.context.as_ref();
        let audit = serde_json::json!({
            "event": "unillm_plugin_on_error",
            "request_id": ctx.map(|c| c.request_id.as_str()).unwrap_or(""),
            "provider": ctx.map(|c| c.provider.as_str()).unwrap_or(""),
            "model": ctx.map(|c| c.native_model.as_str()).unwrap_or(""),
            "provider_key_id": ctx.map(|c| c.provider_key_id.as_str()).unwrap_or(""),
            "status_code": input.status_code,
            "error_kind": input.error_kind,
            "message": input.message,
        });
        println!("{audit}");
        Ok(Response::new(ErrorHookDecision {
            metadata_mutations: HashMap::from([(
                "example_plugin.error_logged".into(),
                "true".into(),
            )]),
        }))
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
    println!("unillm-example-plugin listening on http://{addr}");
    println!("hooks: on_request, on_response, on_stream_event, on_error");
    serve_plugin(addr, UnillmExamplePlugin).await?;
    Ok(())
}

//! Thread-safe plugin chain manager executing hooks in priority order with strict failure modes.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use unillm_core::CoreError;
use unillm_core::ir::{
    Content, ContentBlock, Item, Request as CanonicalRequest, Response as CanonicalResponse, Role,
};
use unillm_core::stream::StreamEvent;

use crate::client::GrpcPlugin;
use crate::config::{FailureMode, PluginConfig, PluginHook};
use crate::pb::{
    self, ErrorHookInput, PluginMessage, RequestContext, RequestHookInput, ResponseHookInput,
    StreamHookInput, UsageInfo,
};
use crate::{Plugin, PluginError, PluginStreamSession};

/// Outcome of running the `OnRequest` plugin chain.
#[derive(Debug)]
pub enum RequestPluginOutcome {
    /// Proceed upstream with optional header mutations and key override.
    Continue {
        upstream_headers: HashMap<String, String>,
        response_headers: HashMap<String, String>,
        provider_key_override: Option<String>,
    },
    /// Short-circuit with an HTTP error response.
    Reject {
        status: u16,
        kind: String,
        message: String,
        headers: HashMap<String, String>,
    },
    /// Short-circuit with a synthesized canonical response (skipping upstream).
    Immediate {
        response: CanonicalResponse,
        headers: HashMap<String, String>,
    },
}

/// Outcome of running the `OnResponse` plugin chain.
#[derive(Debug)]
pub enum ResponsePluginOutcome {
    Continue {
        response_headers: HashMap<String, String>,
    },
    Reject {
        status: u16,
        kind: String,
        message: String,
        headers: HashMap<String, String>,
    },
}

/// Outcome of running one streaming event through the `OnStreamEvent` pipeline.
#[derive(Debug)]
pub enum StreamEventOutcome {
    Forward(StreamEvent),
    Drop,
    Abort(CoreError),
}

struct RegisteredPlugin {
    config: PluginConfig,
    plugin: Arc<dyn Plugin>,
}

/// Thread-safe registry and execution engine for native and external gRPC plugins.
#[derive(Clone, Default)]
pub struct PluginManager {
    plugins: Arc<RwLock<Vec<RegisteredPlugin>>>,
}

impl PluginManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add or replace a gRPC plugin from [`PluginConfig`], keeping execution order sorted by
    /// `(priority, name)`.
    pub async fn upsert_config(&self, config: PluginConfig) {
        let plugin: Arc<dyn Plugin> = Arc::new(GrpcPlugin::new(config.clone()));
        self.upsert_registered(RegisteredPlugin { config, plugin })
            .await;
    }

    /// Register an in-process native plugin (for testing or embedded extensions).
    pub async fn register_native(&self, config: PluginConfig, plugin: Arc<dyn Plugin>) {
        self.upsert_registered(RegisteredPlugin { config, plugin })
            .await;
    }

    async fn upsert_registered(&self, entry: RegisteredPlugin) {
        let mut list = self.plugins.write().await;
        if let Some(pos) = list.iter().position(|p| p.config.id == entry.config.id) {
            list[pos] = entry;
        } else {
            list.push(entry);
        }
        list.sort_by(|a, b| {
            a.config
                .priority
                .cmp(&b.config.priority)
                .then_with(|| a.config.name.cmp(&b.config.name))
        });
    }

    /// Remove a plugin by id; returns `true` if a plugin was removed.
    pub async fn remove_by_id(&self, id: &str) -> bool {
        let mut list = self.plugins.write().await;
        let before = list.len();
        list.retain(|p| p.config.id != id);
        list.len() != before
    }

    /// Replace all gRPC-backed plugins (preserving ordering).
    pub async fn replace_configs(&self, configs: Vec<PluginConfig>) {
        let mut entries: Vec<RegisteredPlugin> = configs
            .into_iter()
            .map(|config| {
                let plugin: Arc<dyn Plugin> = Arc::new(GrpcPlugin::new(config.clone()));
                RegisteredPlugin { config, plugin }
            })
            .collect();
        entries.sort_by(|a, b| {
            a.config
                .priority
                .cmp(&b.config.priority)
                .then_with(|| a.config.name.cmp(&b.config.name))
        });
        *self.plugins.write().await = entries;
    }

    /// List current plugin configurations in execution order.
    pub async fn list_configs(&self) -> Vec<PluginConfig> {
        self.plugins
            .read()
            .await
            .iter()
            .map(|p| p.config.clone())
            .collect()
    }

    pub async fn is_empty(&self) -> bool {
        self.plugins.read().await.is_empty()
    }

    /// Snapshot matching enabled plugins for a `(hook, model)` pair.
    async fn matching(
        &self,
        hook: PluginHook,
        model: &str,
    ) -> Vec<(PluginConfig, Arc<dyn Plugin>)> {
        self.plugins
            .read()
            .await
            .iter()
            .filter(|p| {
                p.config.enabled && p.config.has_hook(hook) && p.config.matches_model(model)
            })
            .map(|p| (p.config.clone(), p.plugin.clone()))
            .collect()
    }

    /// Run all matching `OnRequest` plugins in priority order.
    pub async fn run_on_request(
        &self,
        ctx: &mut RequestContext,
        req: &mut CanonicalRequest,
    ) -> Result<RequestPluginOutcome, CoreError> {
        let targets = self
            .matching(PluginHook::OnRequest, &ctx.model_requested)
            .await;
        let mut upstream_headers = HashMap::new();
        let response_headers = HashMap::new();
        let mut provider_key_override = None;

        for (cfg, plugin) in targets {
            let mut plugin_ctx = ctx.clone();
            plugin_ctx.plugin_config_json = serde_json::to_vec(&cfg.config).unwrap_or_default();
            let input = build_request_input(plugin_ctx, req);
            let dec = match plugin.on_request(input).await {
                Ok(d) => d,
                Err(e) => {
                    handle_failure(&cfg, "on_request", &e)?;
                    continue;
                }
            };
            match dec.action {
                Some(pb::request_hook_decision::Action::Pass(pass)) => {
                    ctx.metadata.extend(pass.metadata_mutations);
                    upstream_headers.extend(pass.header_mutations);
                }
                Some(pb::request_hook_decision::Action::Mutate(m)) => {
                    ctx.metadata.extend(m.metadata_mutations);
                    upstream_headers.extend(m.upstream_header_mutations);
                    if let Some(json_bytes) = m.canonical_request_json {
                        let replaced: CanonicalRequest = serde_json::from_slice(&json_bytes)
                            .map_err(|e| CoreError::InvalidRequest {
                                message: format!(
                                    "plugin '{}' returned invalid canonical_request_json: {e}",
                                    cfg.name
                                ),
                            })?;
                        *req = replaced;
                    }
                    if let Some(model) = m.model_override {
                        req.model = unillm_core::ModelRef::Alias(model.clone());
                        ctx.model_requested = model;
                    }
                    if let Some(instructions) = m.instructions_override {
                        req.instructions = Some(instructions);
                    }
                    if let Some(key_name) = m.provider_key_override {
                        provider_key_override = Some(key_name);
                    }
                }
                Some(pb::request_hook_decision::Action::Reject(r)) => {
                    let status = if r.status_code == 0 {
                        403
                    } else {
                        r.status_code.min(599) as u16
                    };
                    let kind = if r.error_kind.is_empty() {
                        "plugin_rejected".to_string()
                    } else {
                        r.error_kind
                    };
                    let mut headers = response_headers;
                    headers.extend(r.response_headers);
                    return Ok(RequestPluginOutcome::Reject {
                        status,
                        kind,
                        message: r.message,
                        headers,
                    });
                }
                Some(pb::request_hook_decision::Action::Immediate(imm)) => {
                    ctx.metadata.extend(imm.metadata_mutations);
                    let response: CanonicalResponse = serde_json::from_slice(
                        &imm.canonical_response_json,
                    )
                    .map_err(|e| CoreError::Other {
                        message: format!(
                            "plugin '{}' returned invalid immediate canonical_response_json: {e}",
                            cfg.name
                        ),
                    })?;
                    let mut headers = response_headers;
                    headers.extend(imm.response_headers);
                    return Ok(RequestPluginOutcome::Immediate { response, headers });
                }
                None => {}
            }
        }

        Ok(RequestPluginOutcome::Continue {
            upstream_headers,
            response_headers,
            provider_key_override,
        })
    }

    /// Run all matching `OnResponse` plugins in priority order.
    pub async fn run_on_response(
        &self,
        ctx: &mut RequestContext,
        resp: &mut CanonicalResponse,
    ) -> Result<ResponsePluginOutcome, CoreError> {
        let model_key = if !ctx.model_requested.is_empty() {
            ctx.model_requested.clone()
        } else {
            resp.model.clone()
        };
        let targets = self.matching(PluginHook::OnResponse, &model_key).await;
        let mut response_headers = HashMap::new();

        for (cfg, plugin) in targets {
            let mut plugin_ctx = ctx.clone();
            plugin_ctx.plugin_config_json = serde_json::to_vec(&cfg.config).unwrap_or_default();
            let input = build_response_input(plugin_ctx, resp);
            let dec = match plugin.on_response(input).await {
                Ok(d) => d,
                Err(e) => {
                    handle_failure(&cfg, "on_response", &e)?;
                    continue;
                }
            };
            match dec.action {
                Some(pb::response_hook_decision::Action::Pass(pass)) => {
                    ctx.metadata.extend(pass.metadata_mutations);
                    response_headers.extend(pass.header_mutations);
                }
                Some(pb::response_hook_decision::Action::Mutate(m)) => {
                    ctx.metadata.extend(m.metadata_mutations);
                    response_headers.extend(m.response_headers);
                    if let Some(json_bytes) = m.canonical_response_json {
                        let replaced: CanonicalResponse = serde_json::from_slice(&json_bytes)
                            .map_err(|e| CoreError::Other {
                                message: format!(
                                    "plugin '{}' returned invalid canonical_response_json: {e}",
                                    cfg.name
                                ),
                            })?;
                        *resp = replaced;
                    }
                }
                Some(pb::response_hook_decision::Action::Reject(r)) => {
                    let status = if r.status_code == 0 {
                        403
                    } else {
                        r.status_code.min(599) as u16
                    };
                    let kind = if r.error_kind.is_empty() {
                        "plugin_rejected".to_string()
                    } else {
                        r.error_kind
                    };
                    response_headers.extend(r.response_headers);
                    return Ok(ResponsePluginOutcome::Reject {
                        status,
                        kind,
                        message: r.message,
                        headers: response_headers,
                    });
                }
                None => {}
            }
        }

        Ok(ResponsePluginOutcome::Continue { response_headers })
    }

    /// Open bidirectional `OnStreamEvent` sessions for all matching plugins. Returns `Ok(None)`
    /// immediately (zero overhead) when no enabled plugin subscribes to streaming events for this
    /// model.
    pub async fn open_stream_pipeline(
        &self,
        ctx: &RequestContext,
    ) -> Result<Option<StreamPipeline>, CoreError> {
        let targets = self
            .matching(PluginHook::OnStreamEvent, &ctx.model_requested)
            .await;
        if targets.is_empty() {
            return Ok(None);
        }
        let mut sessions = Vec::with_capacity(targets.len());
        for (cfg, plugin) in targets {
            match plugin.open_stream().await {
                Ok(session) => sessions.push(OpenSession { cfg, session }),
                Err(e) => handle_failure(&cfg, "on_stream_event.open", &e)?,
            }
        }
        if sessions.is_empty() {
            return Ok(None);
        }
        Ok(Some(StreamPipeline {
            ctx: ctx.clone(),
            sessions,
            sequence: 0,
        }))
    }

    /// Best-effort notification to matching `OnError` plugins (spawned, never blocks the caller).
    pub async fn run_on_error(&self, ctx: RequestContext, err: &CoreError) {
        let targets = self
            .matching(PluginHook::OnError, &ctx.model_requested)
            .await;
        if targets.is_empty() {
            return;
        }
        let status_code = err.status_code() as u32;
        let error_kind = err.kind().to_string();
        let message = err.to_string();
        tokio::spawn(async move {
            for (cfg, plugin) in targets {
                let mut plugin_ctx = ctx.clone();
                plugin_ctx.plugin_config_json = serde_json::to_vec(&cfg.config).unwrap_or_default();
                let input = ErrorHookInput {
                    context: Some(plugin_ctx),
                    status_code,
                    error_kind: error_kind.clone(),
                    message: message.clone(),
                };
                if let Err(e) = plugin.on_error(input).await {
                    tracing::warn!(plugin = %cfg.name, error = %e, "on_error plugin hook failed");
                }
            }
        });
    }
}

struct OpenSession {
    cfg: PluginConfig,
    session: Box<dyn PluginStreamSession>,
}

/// Active per-stream plugin pipeline holding open bidirectional gRPC streams.
pub struct StreamPipeline {
    ctx: RequestContext,
    sessions: Vec<OpenSession>,
    sequence: u64,
}

impl StreamPipeline {
    /// Pass one canonical [`StreamEvent`] through every open stream plugin session in order.
    pub async fn process_event(&mut self, mut ev: StreamEvent) -> StreamEventOutcome {
        self.sequence += 1;
        let seq = self.sequence;
        for entry in &mut self.sessions {
            let mut plugin_ctx = self.ctx.clone();
            plugin_ctx.plugin_config_json =
                serde_json::to_vec(&entry.cfg.config).unwrap_or_default();
            let input = build_stream_input(plugin_ctx, seq, &ev);
            let dec = match entry.session.process(input).await {
                Ok(d) => d,
                Err(e) => match entry.cfg.failure_mode {
                    FailureMode::FailOpen => {
                        tracing::warn!(
                            plugin = %entry.cfg.name,
                            error = %e,
                            "stream plugin failed (fail_open); forwarding event"
                        );
                        continue;
                    }
                    FailureMode::FailClosed => {
                        return StreamEventOutcome::Abort(CoreError::Other {
                            message: format!("stream plugin '{}' failed: {e}", entry.cfg.name),
                        });
                    }
                },
            };
            match dec.action {
                Some(pb::stream_hook_decision::Action::Pass(pass)) => {
                    self.ctx.metadata.extend(pass.metadata_mutations);
                }
                Some(pb::stream_hook_decision::Action::Mutate(m)) => {
                    if let Some(json_bytes) = m.canonical_event_json {
                        match serde_json::from_slice::<StreamEvent>(&json_bytes) {
                            Ok(replaced) => ev = replaced,
                            Err(e) => {
                                if entry.cfg.failure_mode == FailureMode::FailClosed {
                                    return StreamEventOutcome::Abort(CoreError::Other {
                                        message: format!(
                                            "stream plugin '{}' returned invalid canonical_event_json: {e}",
                                            entry.cfg.name
                                        ),
                                    });
                                }
                                tracing::warn!(
                                    plugin = %entry.cfg.name,
                                    error = %e,
                                    "invalid stream event mutation ignored (fail_open)"
                                );
                            }
                        }
                    }
                    if let Some(t) = m.text_delta_override
                        && let StreamEvent::TextDelta { text } = &mut ev
                    {
                        *text = t;
                    }
                    if let Some(reasoning) = m.reasoning_delta_override
                        && let StreamEvent::ReasoningDelta { text } = &mut ev
                    {
                        *text = reasoning;
                    }
                }
                Some(pb::stream_hook_decision::Action::Drop(_)) => {
                    return StreamEventOutcome::Drop;
                }
                Some(pb::stream_hook_decision::Action::Abort(abort)) => {
                    return StreamEventOutcome::Abort(CoreError::Stream {
                        message: if abort.error_kind.is_empty() {
                            abort.message
                        } else {
                            format!("{}: {}", abort.error_kind, abort.message)
                        },
                    });
                }
                None => {}
            }
        }
        StreamEventOutcome::Forward(ev)
    }

    /// Gracefully close all underlying bidirectional plugin streams.
    pub async fn close(&mut self) {
        for entry in &mut self.sessions {
            entry.session.close().await;
        }
    }
}

fn handle_failure(cfg: &PluginConfig, hook: &str, err: &PluginError) -> Result<(), CoreError> {
    match cfg.failure_mode {
        FailureMode::FailOpen => {
            tracing::warn!(
                plugin = %cfg.name,
                hook,
                error = %err,
                "plugin call failed (fail_open); continuing"
            );
            Ok(())
        }
        FailureMode::FailClosed => Err(CoreError::Other {
            message: format!("plugin '{}' failed during {hook}: {err}", cfg.name),
        }),
    }
}

fn build_request_input(context: RequestContext, req: &CanonicalRequest) -> RequestHookInput {
    let model = match &req.model {
        unillm_core::ModelRef::Alias(a) => a.clone(),
        unillm_core::ModelRef::Explicit { model, .. } => model.clone(),
    };
    let messages = req
        .input
        .iter()
        .filter_map(|item| match item {
            Item::Message { role, content } => {
                let role_str = match role {
                    Role::System => "system",
                    Role::User => "user",
                    Role::Assistant => "assistant",
                    Role::Tool => "tool",
                };
                Some(PluginMessage {
                    role: role_str.to_string(),
                    text: content_to_text(content),
                })
            }
            _ => None,
        })
        .collect();
    let tool_names = req
        .tools
        .as_ref()
        .map(|ts| ts.iter().map(|t| t.name.clone()).collect())
        .unwrap_or_default();
    RequestHookInput {
        context: Some(context),
        canonical_request_json: serde_json::to_vec(req).unwrap_or_default(),
        model,
        instructions: req.instructions.clone(),
        stream: req.stream,
        max_tokens: req.max_tokens,
        messages,
        tool_names,
    }
}

fn build_response_input(context: RequestContext, resp: &CanonicalResponse) -> ResponseHookInput {
    let output_text = resp
        .output
        .iter()
        .filter_map(|item| match item {
            Item::Message { content, .. } => Some(content_to_text(content)),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("");
    let stop_reason = serde_json::to_value(resp.stop_reason)
        .ok()
        .and_then(|v| v.as_str().map(String::from))
        .unwrap_or_else(|| "other".into());
    ResponseHookInput {
        context: Some(context),
        canonical_response_json: serde_json::to_vec(resp).unwrap_or_default(),
        usage: Some(UsageInfo {
            input_tokens: resp.usage.input_tokens,
            output_tokens: resp.usage.output_tokens,
            cache_read: resp.usage.cache_read,
            cache_creation: resp.usage.cache_creation,
            cost_usd: resp.usage.cost_usd,
        }),
        stop_reason,
        output_text,
    }
}

fn build_stream_input(context: RequestContext, sequence: u64, ev: &StreamEvent) -> StreamHookInput {
    let (event_type, text_delta, reasoning_delta, is_terminal) = match ev {
        StreamEvent::Created { .. } => ("created", None, None, false),
        StreamEvent::OutputItemAdded { .. } => ("output_item_added", None, None, false),
        StreamEvent::TextDelta { text } => ("text_delta", Some(text.clone()), None, false),
        StreamEvent::ReasoningDelta { text } => {
            ("reasoning_delta", None, Some(text.clone()), false)
        }
        StreamEvent::ToolCallDelta { .. } => ("tool_call_delta", None, None, false),
        StreamEvent::OutputItemDone { .. } => ("output_item_done", None, None, false),
        StreamEvent::Completed { .. } => ("completed", None, None, true),
        StreamEvent::Error { .. } => ("error", None, None, true),
    };
    StreamHookInput {
        context: Some(context),
        sequence,
        event_type: event_type.to_string(),
        text_delta,
        reasoning_delta,
        canonical_event_json: serde_json::to_vec(ev).unwrap_or_default(),
        is_terminal,
    }
}

fn content_to_text(content: &Content) -> String {
    match content {
        Content::Text(s) => s.clone(),
        Content::Blocks(blocks) => blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
    }
}

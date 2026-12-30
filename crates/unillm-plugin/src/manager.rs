//! Thread-safe plugin chain manager executing hooks in priority order with strict failure modes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::RwLock;
use unillm_core::CoreError;
use unillm_core::ir::{
    Content, ContentBlock, Item, Request as CanonicalRequest, Response as CanonicalResponse, Role,
};
use unillm_core::stream::StreamEvent;

use crate::client::GrpcPlugin;
use crate::config::{FailureMode, PluginConfig, PluginHook, PluginScope};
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

/// Snapshot of a custom inbound HTTP route registered by a plugin.
#[derive(Debug, Clone, serde::Serialize)]
pub struct CustomRouteSnapshot {
    pub plugin_id: String,
    pub plugin_name: String,
    pub method: String,
    pub path_prefix: String,
    pub require_auth: bool,
    pub description: String,
}

struct RegisteredCustomRoute {
    config: PluginConfig,
    plugin: Arc<dyn Plugin>,
    spec: pb::CustomRouteSpec,
}

/// Thread-safe registry and execution engine for native and external gRPC plugins.
#[derive(Clone, Default)]
pub struct PluginManager {
    plugins: Arc<RwLock<Vec<RegisteredPlugin>>>,
    custom_routes: Arc<RwLock<Vec<RegisteredCustomRoute>>>,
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

    /// Look up an enabled plugin by id or name (case-insensitive).
    pub async fn find_plugin(&self, id_or_name: &str) -> Option<(PluginConfig, Arc<dyn Plugin>)> {
        let needle = id_or_name.trim().to_ascii_lowercase();
        self.plugins
            .read()
            .await
            .iter()
            .find(|p| {
                p.config.enabled
                    && (p.config.id.to_ascii_lowercase() == needle
                        || p.config.name.to_ascii_lowercase() == needle)
            })
            .map(|p| (p.config.clone(), p.plugin.clone()))
    }

    /// Resolve a provider backend plugin:
    /// - If `explicit_ref` is `Some(r)` (from `plugin:<name>`), match that plugin by id or name.
    /// - If `explicit_ref` is `None` (generic `provider_type: "plugin"`), return the first enabled
    ///   attached plugin subscribing to `PluginHook::Provider`.
    pub async fn find_provider_plugin(
        &self,
        explicit_ref: Option<&str>,
        attached_plugins: &[String],
    ) -> Option<(PluginConfig, Arc<dyn Plugin>)> {
        let plugins = self.plugins.read().await;
        if let Some(r) = explicit_ref {
            let needle = r.trim().to_ascii_lowercase();
            return plugins
                .iter()
                .find(|p| {
                    p.config.enabled
                        && p.config.has_hook(PluginHook::Provider)
                        && (p.config.id.to_ascii_lowercase() == needle
                            || p.config.name.to_ascii_lowercase() == needle)
                })
                .map(|p| (p.config.clone(), p.plugin.clone()));
        }
        for r in attached_plugins {
            let needle = r.trim().to_ascii_lowercase();
            if needle.is_empty() {
                continue;
            }
            if let Some(found) = plugins.iter().find(|p| {
                p.config.enabled
                    && p.config.has_hook(PluginHook::Provider)
                    && (p.config.id.to_ascii_lowercase() == needle
                        || p.config.name.to_ascii_lowercase() == needle)
            }) {
                return Some((found.config.clone(), found.plugin.clone()));
            }
        }
        None
    }

    /// Query `ListProviders` on all enabled plugins subscribing to `PluginHook::Provider`.
    /// Unreachable plugins are logged and skipped so proxy startup never fails.
    pub async fn discover_plugin_providers(&self) -> Vec<(PluginConfig, pb::ProviderPluginSpec)> {
        let candidates: Vec<(PluginConfig, Arc<dyn Plugin>)> = self
            .plugins
            .read()
            .await
            .iter()
            .filter(|p| p.config.enabled && p.config.has_hook(PluginHook::Provider))
            .map(|p| (p.config.clone(), p.plugin.clone()))
            .collect();
        let mut out = Vec::new();
        for (cfg, plugin) in candidates {
            match plugin.list_providers().await {
                Ok(specs) => {
                    for spec in specs {
                        if !spec.name.trim().is_empty() {
                            out.push((cfg.clone(), spec));
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        plugin = %cfg.name,
                        error = %e,
                        "failed to discover providers from plugin"
                    );
                }
            }
        }
        out
    }

    /// Refresh cached custom inbound routes from enabled plugins subscribing to `PluginHook::CustomRoute`.
    pub async fn refresh_custom_routes(&self) -> Vec<CustomRouteSnapshot> {
        let candidates: Vec<(PluginConfig, Arc<dyn Plugin>)> = self
            .plugins
            .read()
            .await
            .iter()
            .filter(|p| p.config.enabled && p.config.has_hook(PluginHook::CustomRoute))
            .map(|p| (p.config.clone(), p.plugin.clone()))
            .collect();
        let mut loaded = Vec::new();
        for (cfg, plugin) in candidates {
            match plugin.list_custom_routes().await {
                Ok(specs) => {
                    for spec in specs {
                        if spec.path_prefix.trim().is_empty() {
                            continue;
                        }
                        if is_reserved_custom_route_path(&spec.path_prefix) {
                            tracing::warn!(
                                plugin = %cfg.name,
                                path = %spec.path_prefix,
                                "rejecting custom plugin route targeting reserved path"
                            );
                            continue;
                        }
                        loaded.push(RegisteredCustomRoute {
                            config: cfg.clone(),
                            plugin: plugin.clone(),
                            spec,
                        });
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        plugin = %cfg.name,
                        error = %e,
                        "failed to discover custom routes from plugin"
                    );
                }
            }
        }
        let snaps = loaded
            .iter()
            .map(|r| CustomRouteSnapshot {
                plugin_id: r.config.id.clone(),
                plugin_name: r.config.name.clone(),
                method: r.spec.method.clone(),
                path_prefix: r.spec.path_prefix.clone(),
                require_auth: r.spec.require_auth,
                description: r.spec.description.clone(),
            })
            .collect();
        *self.custom_routes.write().await = loaded;
        snaps
    }

    /// List currently active custom inbound routes registered by plugins.
    pub async fn list_custom_routes(&self) -> Vec<CustomRouteSnapshot> {
        self.custom_routes
            .read()
            .await
            .iter()
            .map(|r| CustomRouteSnapshot {
                plugin_id: r.config.id.clone(),
                plugin_name: r.config.name.clone(),
                method: r.spec.method.clone(),
                path_prefix: r.spec.path_prefix.clone(),
                require_auth: r.spec.require_auth,
                description: r.spec.description.clone(),
            })
            .collect()
    }

    /// Match an inbound HTTP `(method, path)` against cached plugin custom routes.
    pub async fn match_custom_route(
        &self,
        method: &str,
        path: &str,
    ) -> Option<(PluginConfig, Arc<dyn Plugin>, pb::CustomRouteSpec)> {
        let method_upper = method.to_ascii_uppercase();
        let routes = self.custom_routes.read().await;
        for entry in routes.iter() {
            let m = entry.spec.method.trim().to_ascii_uppercase();
            let method_ok = m.is_empty() || m == "*" || m == method_upper;
            if !method_ok {
                continue;
            }
            let pat = entry.spec.path_prefix.trim();
            let path_ok = if let Some(prefix) = pat.strip_suffix('*') {
                path.starts_with(prefix)
            } else {
                path == pat
            };
            if path_ok {
                return Some((
                    entry.config.clone(),
                    entry.plugin.clone(),
                    entry.spec.clone(),
                ));
            }
        }
        None
    }

    /// Resolve enabled plugins for `(hook, model)`:
    /// - When `include_global` is true, include `PluginScope::Global` plugins matching `model_filter`
    ///   in priority order.
    /// - Then append any explicitly referenced plugins in exact `extra_plugin_refs` order (if
    ///   enabled and subscribed to `hook`), deduplicated by plugin id and skipping `exclude_ids`.
    async fn resolve_targets(
        &self,
        hook: PluginHook,
        model: &str,
        include_global: bool,
        extra_plugin_refs: &[String],
        exclude_ids: &HashSet<String>,
    ) -> Vec<(PluginConfig, Arc<dyn Plugin>)> {
        let plugins = self.plugins.read().await;
        let mut seen: HashSet<String> = HashSet::new();
        let mut out = Vec::new();

        if include_global {
            for p in plugins.iter() {
                if p.config.enabled
                    && p.config.scope == PluginScope::Global
                    && p.config.has_hook(hook)
                    && p.config.matches_model(model)
                    && !exclude_ids.contains(&p.config.id)
                    && seen.insert(p.config.id.clone())
                {
                    out.push((p.config.clone(), p.plugin.clone()));
                }
            }
        }

        for r in extra_plugin_refs {
            let needle = r.trim().to_ascii_lowercase();
            if needle.is_empty() {
                continue;
            }
            if let Some(p) = plugins.iter().find(|p| {
                p.config.enabled
                    && p.config.has_hook(hook)
                    && (p.config.id.to_ascii_lowercase() == needle
                        || p.config.name.to_ascii_lowercase() == needle)
            }) && !exclude_ids.contains(&p.config.id)
                && seen.insert(p.config.id.clone())
            {
                out.push((p.config.clone(), p.plugin.clone()));
            }
        }

        out
    }

    /// Run all matching global `OnRequest` plugins in priority order.
    pub async fn run_on_request(
        &self,
        ctx: &mut RequestContext,
        req: &mut CanonicalRequest,
    ) -> Result<RequestPluginOutcome, CoreError> {
        let (outcome, _) = self
            .run_on_request_with_plugins(ctx, req, true, &[], &HashSet::new())
            .await?;
        Ok(outcome)
    }

    /// Run `OnRequest` plugins with optional global scope, extra route/provider plugin refs, and
    /// deduplication against `exclude_ids`. Returns `(outcome, executed_plugin_ids)`.
    pub async fn run_on_request_with_plugins(
        &self,
        ctx: &mut RequestContext,
        req: &mut CanonicalRequest,
        include_global: bool,
        extra_plugins: &[String],
        exclude_ids: &HashSet<String>,
    ) -> Result<(RequestPluginOutcome, Vec<String>), CoreError> {
        let targets = self
            .resolve_targets(
                PluginHook::OnRequest,
                &ctx.model_requested,
                include_global,
                extra_plugins,
                exclude_ids,
            )
            .await;
        let mut upstream_headers = HashMap::new();
        let response_headers = HashMap::new();
        let mut provider_key_override = None;
        let mut executed_ids = Vec::with_capacity(targets.len());

        for (cfg, plugin) in targets {
            executed_ids.push(cfg.id.clone());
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
                    return Ok((
                        RequestPluginOutcome::Reject {
                            status,
                            kind,
                            message: r.message,
                            headers,
                        },
                        executed_ids,
                    ));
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
                    return Ok((
                        RequestPluginOutcome::Immediate { response, headers },
                        executed_ids,
                    ));
                }
                None => {}
            }
        }

        Ok((
            RequestPluginOutcome::Continue {
                upstream_headers,
                response_headers,
                provider_key_override,
            },
            executed_ids,
        ))
    }

    /// Run all matching global `OnResponse` plugins in priority order.
    pub async fn run_on_response(
        &self,
        ctx: &mut RequestContext,
        resp: &mut CanonicalResponse,
    ) -> Result<ResponsePluginOutcome, CoreError> {
        self.run_on_response_with_plugins(ctx, resp, &[]).await
    }

    /// Run global plus explicitly attached `OnResponse` plugins (deduplicated).
    pub async fn run_on_response_with_plugins(
        &self,
        ctx: &mut RequestContext,
        resp: &mut CanonicalResponse,
        extra_plugins: &[String],
    ) -> Result<ResponsePluginOutcome, CoreError> {
        let model_key = if !ctx.model_requested.is_empty() {
            ctx.model_requested.clone()
        } else {
            resp.model.clone()
        };
        let targets = self
            .resolve_targets(
                PluginHook::OnResponse,
                &model_key,
                true,
                extra_plugins,
                &HashSet::new(),
            )
            .await;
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

    /// Open bidirectional `OnStreamEvent` sessions for all matching global plugins.
    pub async fn open_stream_pipeline(
        &self,
        ctx: &RequestContext,
    ) -> Result<Option<StreamPipeline>, CoreError> {
        self.open_stream_pipeline_with_plugins(ctx, &[]).await
    }

    /// Open bidirectional `OnStreamEvent` sessions for global plus explicitly attached plugins.
    pub async fn open_stream_pipeline_with_plugins(
        &self,
        ctx: &RequestContext,
        extra_plugins: &[String],
    ) -> Result<Option<StreamPipeline>, CoreError> {
        let targets = self
            .resolve_targets(
                PluginHook::OnStreamEvent,
                &ctx.model_requested,
                true,
                extra_plugins,
                &HashSet::new(),
            )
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

    /// Best-effort notification to matching global `OnError` plugins (spawned, never blocks).
    pub async fn run_on_error(&self, ctx: RequestContext, err: &CoreError) {
        self.run_on_error_with_plugins(ctx, err, &[]).await;
    }

    /// Best-effort notification to global plus explicitly attached `OnError` plugins.
    pub async fn run_on_error_with_plugins(
        &self,
        ctx: RequestContext,
        err: &CoreError,
        extra_plugins: &[String],
    ) {
        let targets = self
            .resolve_targets(
                PluginHook::OnError,
                &ctx.model_requested,
                true,
                extra_plugins,
                &HashSet::new(),
            )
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

const RESERVED_CUSTOM_ROUTE_PATHS: &[&str] = &[
    "/admin",
    "/ui",
    "/health",
    "/ready",
    "/metrics",
    "/openapi.json",
    "/docs",
    "/models",
    "/v1/models",
    "/v1/chat/completions",
    "/v1/responses",
    "/v1/messages",
    "/unillm/v1/responses",
];

/// Returns `true` if `raw` targets a reserved built-in, admin, UI, or catch-all path (or a
/// wildcard prefix covering one) that plugins must not intercept.
pub fn is_reserved_custom_route_path(raw: &str) -> bool {
    let trimmed = raw.trim();
    let is_wildcard = trimmed.ends_with('*');
    let base = trimmed.strip_suffix('*').unwrap_or(trimmed);
    if base.is_empty() || !base.starts_with('/') || base == "/" {
        return true;
    }
    if base == "/admin" || base.starts_with("/admin/") {
        return true;
    }
    if base == "/ui" || base.starts_with("/ui/") {
        return true;
    }
    if RESERVED_CUSTOM_ROUTE_PATHS.contains(&base) {
        return true;
    }
    if is_wildcard
        && RESERVED_CUSTOM_ROUTE_PATHS
            .iter()
            .any(|r| r.starts_with(base))
    {
        return true;
    }
    false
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_custom_route_paths_are_rejected() {
        for blocked in [
            "",
            "no-leading-slash",
            "/",
            "/*",
            "/a*",
            "/u*",
            "/h*",
            "/v1/*",
            "/unillm/*",
            "/admin",
            "/admin/keys",
            "/admin/*",
            "/ui",
            "/ui/*",
            "/health",
            "/ready",
            "/metrics",
            "/openapi.json",
            "/docs",
            "/models",
            "/v1/models",
            "/v1/chat/completions",
            "/v1/responses",
            "/v1/messages",
            "/unillm/v1/responses",
        ] {
            assert!(
                is_reserved_custom_route_path(blocked),
                "expected {blocked:?} to be reserved"
            );
        }
        for allowed in [
            "/v1/custom/*",
            "/v1/custom/echo",
            "/custom/*",
            "/legacy/chat",
            "/v2/ask",
        ] {
            assert!(
                !is_reserved_custom_route_path(allowed),
                "expected {allowed:?} to be allowed"
            );
        }
    }
}

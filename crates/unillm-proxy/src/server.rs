//! axum application: the request handler pipeline (`DESIGN.md` §10.3).
//!
//! Pipeline: authenticate virtual key → detect inbound format → parse to canonical → enforce §16
//! caps → rate-limit/acquire (§12) → `OnRequest` proto plugin chain (agentgateway-inspired) →
//! cache lookup → resolve route → validate (allowlist + catalog) → walk `(primary, fallbacks)`
//! using each provider's weighted multi-key pool (Bifrost-inspired) → `OnResponse` proto plugin
//! chain (or bidirectional `OnStreamEvent` pipeline for streaming) → translate outbound → log +
//! metrics.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::HeaderName;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::BoxStream;
use serde_json::Value;

use unillm_core::ir::{ModelRef, Request as CanonicalRequest};
use unillm_core::retry::{ErrorClass, classify_error};
use unillm_core::stream::StreamEvent;
use unillm_core::{Client as CoreClient, CoreError, ProviderId};
use unillm_plugin::{
    PluginManager, RequestPluginOutcome, ResponsePluginOutcome, StreamEventOutcome, StreamPipeline,
    pb,
};
use unillm_storage::{
    CacheStore, KeyLimits, KeyStore, LogStore, ModelStore, PluginStore, ProviderKeyStore,
    ProviderStore, RateDecision, RateHeaders, RateLimiter, RouteStore, TokenActual, VirtualKey,
};
use uuid::Uuid;

use tracing::Instrument;

use crate::config::RequestLimits;
use crate::inbound::{Format, detect_format, parse_request};
use crate::metrics::{CacheOutcome, Metrics, RequestObservation};
use crate::middleware::auth::{authenticate, extract_token, reject_query_key, require_scope};
use crate::middleware::cache::{
    CacheConfig, cache_key, cacheable, decode_response, encode_response,
};
use crate::middleware::log::{LogContext, StreamLogger, spawn_log, usage_from};
use crate::middleware::rate_limit::{
    ReleaseGuard, apply_rate_headers, estimate_tokens, rate_limited_response,
};
use crate::outbound::build_response;
use crate::outbound::stream::encoder_for;
use crate::provider_pool::{ProviderRegistry, provider_snake};
use crate::route::{RouteTarget, row_to_chain_with_registry};

const MAX_BODY: usize = 16 * 1024 * 1024;

/// The storage + limits layer: the pluggable trait-object backends held by [`AppState`].
#[derive(Clone)]
pub struct Stores {
    pub keys: Arc<dyn KeyStore>,
    pub routes: Arc<dyn RouteStore>,
    pub models: Arc<dyn ModelStore>,
    pub logs: Arc<dyn LogStore>,
    pub providers_store: Arc<dyn ProviderStore>,
    pub provider_keys: Arc<dyn ProviderKeyStore>,
    pub plugins: Arc<dyn PluginStore>,
    pub rate_limiter: Arc<dyn RateLimiter>,
    /// Exact-hash response cache (`DESIGN.md` §7.4). In-memory now; Redis/DB behind the same trait.
    pub cache: Arc<dyn CacheStore>,
}

/// Shared proxy state: multi-key provider registry, plugin manager, storage+limits layer, auth
/// secrets, and inbound request caps.
#[derive(Clone)]
pub struct AppState {
    pub providers: Arc<ProviderRegistry>,
    pub plugin_manager: Arc<PluginManager>,
    pub stores: Stores,
    pub key_pepper: String,
    pub admin_token: Option<String>,
    pub limits: RequestLimits,
    pub cache_cfg: CacheConfig,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    pub fn new(
        clients: HashMap<ProviderId, Arc<CoreClient>>,
        stores: Stores,
        key_pepper: String,
        admin_token: Option<String>,
        limits: RequestLimits,
        cache_cfg: CacheConfig,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            providers: Arc::new(ProviderRegistry::from_clients(clients)),
            plugin_manager: Arc::new(PluginManager::new()),
            stores,
            key_pepper,
            admin_token,
            limits,
            cache_cfg,
            metrics,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_providers_and_plugins(
        providers: Arc<ProviderRegistry>,
        plugin_manager: Arc<PluginManager>,
        stores: Stores,
        key_pepper: String,
        admin_token: Option<String>,
        limits: RequestLimits,
        cache_cfg: CacheConfig,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            providers,
            plugin_manager,
            stores,
            key_pepper,
            admin_token,
            limits,
            cache_cfg,
            metrics,
        }
    }
}

/// Build the proxy `Router`.
pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(proxy))
        .route("/v1/messages", post(proxy))
        .route("/unillm/v1/responses", post(proxy))
        .merge(crate::admin::router(state.clone()))
        .merge(crate::ui::router())
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/openapi.json", get(openapi_json))
        .route("/docs", get(docs))
        .layer(middleware::from_fn(request_id_middleware))
        .with_state(state)
}

#[derive(Clone)]
struct RequestId(String);

async fn request_id_middleware(mut req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let id = req
        .headers()
        .get("x-unillm-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let span = tracing::info_span!("request", request_id = %id, %method, %path);
    req.extensions_mut().insert(RequestId(id.clone()));
    let mut resp = next.run(req).instrument(span).await;
    if let Ok(hv) = HeaderValue::from_str(&id) {
        resp.headers_mut().insert("x-unillm-request-id", hv);
    }
    resp
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn openapi_json() -> impl IntoResponse {
    Json(crate::openapi::openapi_spec())
}

async fn docs() -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        )],
        crate::openapi::docs_html(),
    )
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    if !state.metrics.is_enabled() {
        return (
            StatusCode::NOT_FOUND,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            )],
            "# metrics disabled by configuration\n".to_string(),
        );
    }
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        state.metrics.render(),
    )
}

async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    let ready = state.providers.has_any_enabled_key().await;
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(serde_json::json!({ "ready": ready })))
}

/// Extract inbound HTTP headers sanitized for plugins (strips credential headers).
fn sanitize_headers_for_plugins(headers: &HeaderMap) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "authorization" | "x-api-key" | "proxy-authorization" | "cookie" | "set-cookie"
        ) {
            continue;
        }
        if let Ok(v) = value.to_str() {
            out.insert(lower, v.to_string());
        }
    }
    out
}

fn apply_extra_headers(target: &mut HeaderMap, extras: &HashMap<String, String>) {
    for (k, v) in extras {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            target.insert(name, val);
        }
    }
}

fn plugin_reject_response(
    status: u16,
    kind: &str,
    message: &str,
    headers: &HashMap<String, String>,
) -> Response {
    let code = StatusCode::from_u16(status).unwrap_or(StatusCode::FORBIDDEN);
    let body = serde_json::json!({ "error": { "kind": kind, "message": message } });
    let mut resp = (code, Json(body)).into_response();
    apply_extra_headers(resp.headers_mut(), headers);
    resp
}

/// The universal translator handler (`DESIGN.md` §10.3).
async fn proxy(State(state): State<AppState>, req: Request) -> Response {
    let path = req.uri().path().to_string();
    let started = Instant::now();
    let request_id = req
        .extensions()
        .get::<RequestId>()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    if let Err(e) = reject_query_key(req.uri()) {
        return error_response(&e);
    }
    let (format_header, response_format_header, token, plugin_headers) = {
        let headers = req.headers();
        (
            headers
                .get("x-unillm-format")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
            headers
                .get("x-unillm-response-format")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
            extract_token(headers),
            sanitize_headers_for_plugins(headers),
        )
    };

    // Step 1: authenticate the virtual key, then require `data` scope.
    let key = match authenticate(&*state.stores.keys, token.as_deref(), &state.key_pepper).await {
        Ok(k) => k,
        Err(e) => return error_response(&e),
    };
    if let Err(e) = require_scope(&key, "data") {
        return error_response(&e);
    }

    let body_bytes = match axum::body::to_bytes(req.into_body(), MAX_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return error_response(&CoreError::Other {
                message: "failed to read request body".into(),
            });
        }
    };
    let body_len = body_bytes.len();
    let body: Value = match serde_json::from_slice(&body_bytes) {
        Ok(v) => v,
        Err(e) => {
            return error_response(&CoreError::InvalidRequest {
                message: format!("invalid JSON body: {e}"),
            });
        }
    };

    let inbound = detect_format(&path, format_header.as_deref(), &body);
    let mut canonical = match parse_request(inbound, &body) {
        Ok(r) => r,
        Err(e) => return error_response(&e),
    };
    if let Err(e) = check_caps(&canonical, &state.limits) {
        return error_response(&e);
    }
    let outbound = pick_outbound(inbound, response_format_header.as_deref());

    // Rate limit (§12).
    let limits = KeyLimits::from_key(&key);
    let estimate = estimate_tokens(body_len, canonical.max_tokens);
    let rate_headers = match state
        .stores
        .rate_limiter
        .acquire(key.id, &limits, estimate)
        .await
    {
        RateDecision::Allow(h) => h,
        RateDecision::Deny {
            retry_after,
            headers,
            ..
        } => return rate_limited_response(retry_after, headers),
    };

    let mut slot = ReleaseGuard::new(state.stores.rate_limiter.clone(), key.id, limits);

    // OnRequest proto plugin chain (agentgateway-inspired).
    let mut plugin_ctx = pb::RequestContext {
        request_id: request_id.clone(),
        tenant_id: key.tenant_id.to_string(),
        virtual_key_id: key.id.to_string(),
        inbound_format: inbound.wire_name().to_string(),
        outbound_format: outbound.wire_name().to_string(),
        model_requested: crate::route::model_id(&canonical.model),
        provider: String::new(),
        native_model: String::new(),
        provider_key_id: String::new(),
        headers: plugin_headers,
        metadata: HashMap::new(),
        plugin_config_json: Vec::new(),
    };
    let (upstream_headers, mut plugin_response_headers, provider_key_override) = match state
        .plugin_manager
        .run_on_request(&mut plugin_ctx, &mut canonical)
        .await
    {
        Ok(RequestPluginOutcome::Continue {
            upstream_headers,
            response_headers,
            provider_key_override,
        }) => (upstream_headers, response_headers, provider_key_override),
        Ok(RequestPluginOutcome::Reject {
            status,
            kind,
            message,
            headers,
        }) => {
            state.metrics.record_plugin_outcome("on_request", "reject");
            let log_ctx = LogContext::for_request(
                request_id,
                key.id,
                key.tenant_id,
                "plugin",
                plugin_ctx.model_requested.clone(),
                inbound,
                outbound,
                started,
            );
            spawn_log(
                state.stores.logs.clone(),
                state.stores.models.clone(),
                log_ctx.new_request_log(status as i16),
                None,
            );
            let mut r = plugin_reject_response(status, &kind, &message, &headers);
            apply_rate_headers(r.headers_mut(), &rate_headers);
            return r;
        }
        Ok(RequestPluginOutcome::Immediate { response, headers }) => {
            state
                .metrics
                .record_plugin_outcome("on_request", "immediate");
            let log_ctx = LogContext::for_request(
                request_id,
                key.id,
                key.tenant_id,
                provider_snake(response.provider),
                response.model.clone(),
                inbound,
                outbound,
                started,
            );
            spawn_log(
                state.stores.logs.clone(),
                state.stores.models.clone(),
                log_ctx.new_request_log(200),
                None,
            );
            let mut r = Json(build_response(outbound, &response)).into_response();
            apply_extra_headers(r.headers_mut(), &headers);
            apply_rate_headers(r.headers_mut(), &rate_headers);
            return r;
        }
        Err(e) => {
            state.metrics.record_plugin_outcome("on_request", "error");
            return error_response(&e);
        }
    };

    // Re-check caps after any plugin mutation.
    if let Err(e) = check_caps(&canonical, &state.limits) {
        return error_response(&e);
    }

    // Cache lookup (`DESIGN.md` §10.3 step 5).
    if cacheable(state.cache_cfg, &canonical) {
        let scope = key.id.to_string();
        let kh = cache_key(&canonical, &scope);
        if let Some(bytes) = state.stores.cache.get(&scope, &kh).await
            && let Some(mut cached) = decode_response(&bytes)
        {
            if let Err(e) = check_allowlist(&key, &crate::route::model_id(&canonical.model)) {
                return error_response(&e);
            }
            if let Err(e) = check_catalog_enabled(
                &*state.stores.models,
                &RouteTarget::builtin(cached.provider, cached.model.clone()),
            )
            .await
            {
                return error_response(&e);
            }
            plugin_ctx.provider = provider_snake(cached.provider).to_string();
            plugin_ctx.native_model = cached.model.clone();
            match state
                .plugin_manager
                .run_on_response(&mut plugin_ctx, &mut cached)
                .await
            {
                Ok(ResponsePluginOutcome::Continue { response_headers }) => {
                    plugin_response_headers.extend(response_headers);
                }
                Ok(ResponsePluginOutcome::Reject {
                    status,
                    kind,
                    message,
                    headers,
                }) => {
                    state.metrics.record_plugin_outcome("on_response", "reject");
                    let mut r = plugin_reject_response(status, &kind, &message, &headers);
                    apply_rate_headers(r.headers_mut(), &rate_headers);
                    return r;
                }
                Err(e) => {
                    state.metrics.record_plugin_outcome("on_response", "error");
                    return error_response(&e);
                }
            }
            let mut rec = LogContext::for_request(
                request_id.clone(),
                key.id,
                key.tenant_id,
                provider_snake(cached.provider),
                cached.model.clone(),
                inbound,
                outbound,
                started,
            )
            .new_request_log(200);
            rec.cached = true;
            spawn_log(
                state.stores.logs.clone(),
                state.stores.models.clone(),
                rec,
                None,
            );
            state.metrics.record_observation(RequestObservation {
                provider: provider_snake(cached.provider),
                model: &cached.model,
                status: 200,
                cache: CacheOutcome::Hit,
                stream: false,
                latency: started.elapsed(),
                ttft: None,
                decode_duration: None,
                usage: None,
                key_prefix: Some(&key.key_prefix),
            });
            let mut r = Json(build_response(outbound, &cached)).into_response();
            r.headers_mut()
                .insert("x-unillm-cache", HeaderValue::from_static("HIT"));
            apply_extra_headers(r.headers_mut(), &plugin_response_headers);
            apply_rate_headers(r.headers_mut(), &rate_headers);
            return r;
        }
    }

    // Resolve the route scoped to the key's tenant (supports custom named Providers!).
    let chain = match resolve_model(
        &*state.stores.routes,
        &state.providers,
        &canonical.model,
        Some(key.tenant_id),
    )
    .await
    {
        Ok(c) => c,
        Err(e) => return error_response(&e),
    };
    if let Err(e) = check_allowlist(&key, &crate::route::model_id(&canonical.model)) {
        return error_response(&e);
    }
    if let Err(e) = check_catalog_enabled(&*state.stores.models, &chain[0]).await {
        return error_response(&e);
    }

    let log_ctx = LogContext::for_request(
        request_id,
        key.id,
        key.tenant_id,
        provider_snake(chain[0].provider),
        chain[0].native_model.clone(),
        inbound,
        outbound,
        started,
    )
    .with_key_prefix(key.key_prefix.clone())
    .with_metrics_provider(chain[0].effective_provider_name());

    if canonical.stream {
        slot.disarm();
        return stream_request(
            &state,
            outbound,
            chain,
            &canonical,
            limits,
            rate_headers,
            log_ctx,
            plugin_ctx,
            upstream_headers,
            plugin_response_headers,
            provider_key_override,
        )
        .await;
    }

    let mut last_err = CoreError::NotFound {
        message: "no upstream available for this model".into(),
    };
    for target in &chain {
        match state
            .providers
            .execute_create(
                target,
                &canonical,
                &upstream_headers,
                provider_key_override.as_deref(),
            )
            .await
        {
            Ok(exec) => {
                state
                    .metrics
                    .record_key_failover(provider_snake(target.provider), exec.rotations as u64);
                let mut resp = exec.value;
                let actual = TokenActual {
                    input: resp.usage.total_input(),
                    output: resp.usage.output_tokens,
                };
                let usage = usage_from(&resp.usage);
                plugin_ctx.provider = provider_snake(target.provider).to_string();
                plugin_ctx.native_model = target.native_model.clone();
                plugin_ctx.provider_key_id = exec.key_id;

                // Cache store the raw canonical upstream response before plugin response mutation.
                let is_cacheable = cacheable(state.cache_cfg, &canonical);
                let cache_bytes = if is_cacheable {
                    Some(encode_response(&resp))
                } else {
                    None
                };

                match state
                    .plugin_manager
                    .run_on_response(&mut plugin_ctx, &mut resp)
                    .await
                {
                    Ok(ResponsePluginOutcome::Continue { response_headers }) => {
                        plugin_response_headers.extend(response_headers);
                    }
                    Ok(ResponsePluginOutcome::Reject {
                        status,
                        kind,
                        message,
                        headers,
                    }) => {
                        state.metrics.record_plugin_outcome("on_response", "reject");
                        slot.complete(Some(actual)).await;
                        let mut r = plugin_reject_response(status, &kind, &message, &headers);
                        apply_rate_headers(r.headers_mut(), &rate_headers);
                        return r;
                    }
                    Err(e) => {
                        state.metrics.record_plugin_outcome("on_response", "error");
                        slot.complete(Some(actual)).await;
                        return error_response(&e);
                    }
                }

                slot.complete(Some(actual)).await;
                let mut rec = log_ctx.new_request_log(200);
                rec.provider = provider_snake(target.provider).to_string();
                rec.model = target.native_model.clone();
                spawn_log(
                    state.stores.logs.clone(),
                    state.stores.models.clone(),
                    rec,
                    Some(usage),
                );
                state.metrics.record_observation(RequestObservation {
                    provider: &target.effective_provider_name(),
                    model: &target.native_model,
                    status: 200,
                    cache: if is_cacheable {
                        CacheOutcome::Miss
                    } else {
                        CacheOutcome::None
                    },
                    stream: false,
                    latency: started.elapsed(),
                    ttft: None,
                    decode_duration: None,
                    usage: Some(&usage),
                    key_prefix: Some(&key.key_prefix),
                });
                let mut r = Json(build_response(outbound, &resp)).into_response();
                if let Some(bytes) = cache_bytes {
                    let scope = key.id.to_string();
                    let kh = cache_key(&canonical, &scope);
                    state
                        .stores
                        .cache
                        .put(&scope, &kh, bytes, state.cache_cfg.ttl)
                        .await;
                    r.headers_mut()
                        .insert("x-unillm-cache", HeaderValue::from_static("MISS"));
                }
                apply_extra_headers(r.headers_mut(), &plugin_response_headers);
                apply_rate_headers(r.headers_mut(), &rate_headers);
                return r;
            }
            Err(e) if classify_error(&e) != ErrorClass::ClientError => {
                last_err = e;
                continue;
            }
            Err(e) => {
                let status = e.status_code() as i16;
                let mut rec = log_ctx.new_request_log(status);
                rec.provider = provider_snake(target.provider).to_string();
                rec.model = target.native_model.clone();
                spawn_log(
                    state.stores.logs.clone(),
                    state.stores.models.clone(),
                    rec,
                    None,
                );
                state.metrics.record_observation(RequestObservation {
                    provider: &target.effective_provider_name(),
                    model: &target.native_model,
                    status,
                    cache: CacheOutcome::None,
                    stream: false,
                    latency: started.elapsed(),
                    ttft: None,
                    decode_duration: None,
                    usage: None,
                    key_prefix: Some(&key.key_prefix),
                });
                state.plugin_manager.run_on_error(plugin_ctx, &e).await;
                return error_response(&e);
            }
        }
    }
    let status = last_err.status_code() as i16;
    state.metrics.record_observation(RequestObservation {
        provider: &chain[0].effective_provider_name(),
        model: &chain[0].native_model,
        status,
        cache: CacheOutcome::None,
        stream: false,
        latency: started.elapsed(),
        ttft: None,
        decode_duration: None,
        usage: None,
        key_prefix: Some(&key.key_prefix),
    });
    spawn_log(
        state.stores.logs.clone(),
        state.stores.models.clone(),
        log_ctx.new_request_log(status),
        None,
    );
    state
        .plugin_manager
        .run_on_error(plugin_ctx, &last_err)
        .await;
    error_response(&last_err)
}

fn check_caps(req: &CanonicalRequest, limits: &RequestLimits) -> Result<(), CoreError> {
    if req.input.len() > limits.max_input_items {
        return Err(CoreError::InvalidRequest {
            message: format!(
                "too many input items ({}, limit {})",
                req.input.len(),
                limits.max_input_items
            ),
        });
    }
    if let Some(tools) = &req.tools
        && tools.len() > limits.max_tools
    {
        return Err(CoreError::InvalidRequest {
            message: format!(
                "too many tools ({}, limit {})",
                tools.len(),
                limits.max_tools
            ),
        });
    }
    if let Some(mt) = req.max_tokens
        && mt > limits.max_output_tokens
    {
        return Err(CoreError::InvalidRequest {
            message: format!("max_tokens {mt} exceeds cap {}", limits.max_output_tokens),
        });
    }
    Ok(())
}

async fn resolve_model(
    store: &dyn RouteStore,
    registry: &ProviderRegistry,
    model: &ModelRef,
    tenant: Option<Uuid>,
) -> Result<Vec<RouteTarget>, CoreError> {
    match model {
        ModelRef::Explicit { provider, model } => {
            Ok(vec![RouteTarget::builtin(*provider, model.clone())])
        }
        ModelRef::Alias(alias) => {
            let row = store
                .resolve(alias, tenant)
                .await
                .map_err(|e| CoreError::Other {
                    message: format!("route lookup failed: {e}"),
                })?
                .ok_or_else(|| CoreError::NotFound {
                    message: format!("no route for model alias '{alias}'"),
                })?;
            row_to_chain_with_registry(&row, registry).await
        }
    }
}

fn check_allowlist(key: &VirtualKey, requested: &str) -> Result<(), CoreError> {
    if let Some(allowed) = &key.model_allowlist
        && !allowed.iter().any(|m| m == requested)
    {
        return Err(CoreError::InvalidRequest {
            message: format!("model '{requested}' is not in this key's allowlist"),
        });
    }
    Ok(())
}

async fn check_catalog_enabled(
    store: &dyn ModelStore,
    target: &RouteTarget,
) -> Result<(), CoreError> {
    if let Ok(Some(m)) = store
        .get_model(provider_snake(target.provider), &target.native_model)
        .await
        && !m.enabled
    {
        return Err(CoreError::InvalidRequest {
            message: format!("model '{}' is disabled", target.native_model),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn stream_request(
    state: &AppState,
    outbound: Format,
    chain: Vec<RouteTarget>,
    canonical: &CanonicalRequest,
    limits: KeyLimits,
    rate_headers: RateHeaders,
    log_ctx: LogContext,
    mut plugin_ctx: pb::RequestContext,
    upstream_headers: HashMap<String, String>,
    plugin_response_headers: HashMap<String, String>,
    provider_key_override: Option<String>,
) -> Response {
    let key_id = log_ctx.virtual_key_id;
    let mut last_err = CoreError::NotFound {
        message: "no upstream available for this model".into(),
    };
    for target in &chain {
        match state
            .providers
            .execute_stream(
                target,
                canonical,
                &upstream_headers,
                provider_key_override.as_deref(),
            )
            .await
        {
            Ok(exec) => {
                state
                    .metrics
                    .record_key_failover(provider_snake(target.provider), exec.rotations as u64);
                let (ev, events) = exec.value;
                plugin_ctx.provider = provider_snake(target.provider).to_string();
                plugin_ctx.native_model = target.native_model.clone();
                plugin_ctx.provider_key_id = exec.key_id;

                let pipeline = match state.plugin_manager.open_stream_pipeline(&plugin_ctx).await {
                    Ok(p) => p,
                    Err(e) => {
                        state
                            .stores
                            .rate_limiter
                            .release(key_id, &limits, None)
                            .await;
                        state.plugin_manager.run_on_error(plugin_ctx, &e).await;
                        return error_response(&e);
                    }
                };

                let guard = ReleaseGuard::new(state.stores.rate_limiter.clone(), key_id, limits);
                let mut ctx = log_ctx.clone();
                ctx.provider = provider_snake(target.provider).to_string();
                ctx.metrics_provider = target.effective_provider_name();
                ctx.model = target.native_model.clone();
                let logger = StreamLogger::new(
                    state.stores.logs.clone(),
                    state.stores.models.clone(),
                    state.metrics.clone(),
                    ctx,
                );
                return sse_response(
                    outbound,
                    ev,
                    events,
                    guard,
                    rate_headers,
                    logger,
                    pipeline,
                    plugin_response_headers,
                );
            }
            Err(e) if classify_error(&e) != ErrorClass::ClientError => {
                last_err = e;
                continue;
            }
            Err(e) => {
                state
                    .stores
                    .rate_limiter
                    .release(key_id, &limits, None)
                    .await;
                state.plugin_manager.run_on_error(plugin_ctx, &e).await;
                return error_response(&e);
            }
        }
    }
    state
        .stores
        .rate_limiter
        .release(key_id, &limits, None)
        .await;
    state
        .plugin_manager
        .run_on_error(plugin_ctx, &last_err)
        .await;
    error_response(&last_err)
}

#[allow(clippy::too_many_arguments)]
fn sse_response(
    outbound: Format,
    first: StreamEvent,
    mut rest: BoxStream<'static, Result<StreamEvent, CoreError>>,
    guard: ReleaseGuard,
    rate_headers: RateHeaders,
    mut logger: StreamLogger,
    mut pipeline: Option<StreamPipeline>,
    extra_headers: HashMap<String, String>,
) -> Response {
    use futures::StreamExt;
    let mut encoder = encoder_for(outbound);
    let body = Body::from_stream(async_stream::stream! {
        let _guard = guard;
        let mut aborted = false;

        // First event
        let first_out = match pipeline.as_mut() {
            Some(p) => p.process_event(first).await,
            None => StreamEventOutcome::Forward(first),
        };
        match first_out {
            StreamEventOutcome::Forward(ev) => {
                logger.observe(&ev);
                for line in encoder.encode_event(&ev) {
                    yield Ok::<String, std::io::Error>(line);
                }
            }
            StreamEventOutcome::Drop => {}
            StreamEventOutcome::Abort(err) => {
                let ev = StreamEvent::Error { error: err };
                logger.observe(&ev);
                for line in encoder.encode_event(&ev) {
                    yield Ok::<String, std::io::Error>(line);
                }
                aborted = true;
            }
        }

        if !aborted {
            while let Some(item) = rest.next().await {
                let ev = match item {
                    Ok(ev) => ev,
                    Err(e) => StreamEvent::Error { error: e },
                };
                let outcome = match pipeline.as_mut() {
                    Some(p) => p.process_event(ev).await,
                    None => StreamEventOutcome::Forward(ev),
                };
                match outcome {
                    StreamEventOutcome::Forward(e) => {
                        logger.observe(&e);
                        for line in encoder.encode_event(&e) {
                            yield Ok::<String, std::io::Error>(line);
                        }
                    }
                    StreamEventOutcome::Drop => {}
                    StreamEventOutcome::Abort(err) => {
                        let e = StreamEvent::Error { error: err };
                        logger.observe(&e);
                        for line in encoder.encode_event(&e) {
                            yield Ok::<String, std::io::Error>(line);
                        }
                        break;
                    }
                }
            }
        }
        if let Some(mut p) = pipeline {
            p.close().await;
        }
        logger.finish();
    });
    let mut resp = Response::new(body);
    let headers = resp.headers_mut();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    headers.insert(
        axum::http::header::CONNECTION,
        HeaderValue::from_static("keep-alive"),
    );
    apply_extra_headers(headers, &extra_headers);
    apply_rate_headers(headers, &rate_headers);
    resp
}

fn pick_outbound(inbound: Format, override_header: Option<&str>) -> Format {
    match override_header {
        Some("openai_chat") => Format::OpenaiChat,
        Some("anthropic") => Format::Anthropic,
        _ => inbound,
    }
}

pub(crate) fn error_response(e: &CoreError) -> Response {
    let status = StatusCode::from_u16(e.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = serde_json::json!({ "error": { "kind": e.kind(), "message": e.to_string() } });
    (status, Json(body)).into_response()
}

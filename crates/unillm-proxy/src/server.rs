//! axum application: the request handler pipeline (`DESIGN.md` §10.3).
//!
//! Pipeline: authenticate virtual key → detect inbound format → parse to canonical → enforce §16
//! caps → rate-limit/acquire (§12) → `OnRequest` proto plugin chain (agentgateway-inspired) →
//! cache lookup → resolve route → validate (allowlist + catalog) → walk `(primary, fallbacks)`
//! using each provider's weighted multi-key pool (Bifrost-inspired) → `OnResponse` proto plugin
//! chain (or bidirectional `OnStreamEvent` pipeline for streaming) → translate outbound → log +
//! metrics.

use std::collections::{HashMap, HashSet};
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
use crate::middleware::auth::{authenticate, extract_data_token, reject_query_key, require_scope};
use crate::middleware::cache::{
    CacheConfig, cache_key, cacheable, decode_response, encode_response,
};
use crate::middleware::log::{LogContext, StreamLogger, spawn_log, usage_from};
use crate::middleware::rate_limit::{
    ReleaseGuard, apply_rate_headers, estimate_tokens, rate_limited_response,
};
use crate::outbound::build_response;
use crate::outbound::stream::encoder_for;
use crate::plugin_provider::{format_to_wire_format, wire_format_to_format};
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
    /// Refresh discovered custom inbound routes and plugin-provided upstream providers.
    pub async fn sync_plugins(&self) {
        self.plugin_manager.refresh_custom_routes().await;
        self.providers.sync_plugin_providers().await;
    }
}

/// Build the proxy `Router`.
pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/models", get(list_v1_models))
        .route("/v1/models", get(list_v1_models))
        .route("/v1/chat/completions", post(proxy))
        .route("/v1/responses", post(proxy))
        .route("/v1/messages", post(proxy))
        .route("/unillm/v1/responses", post(proxy))
        .merge(crate::admin::router(state.clone()))
        .merge(crate::ui::router())
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/openapi.json", get(openapi_json))
        .route("/docs", get(docs))
        .fallback(custom_plugin_route)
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

/// OpenAI-compatible `GET /v1/models` endpoint returning enabled route aliases and catalog models
/// visible to the authenticated data-plane virtual key.
async fn list_v1_models(State(state): State<AppState>, req: Request) -> Response {
    if let Err(e) = reject_query_key(req.uri()) {
        return error_response(&e);
    }
    let token = extract_data_token(req.headers());
    let key = match authenticate(&*state.stores.keys, token.as_deref(), &state.key_pepper).await {
        Ok(k) => k,
        Err(e) => return error_response(&e),
    };
    if let Err(e) = require_scope(&key, "data") {
        return error_response(&e);
    }

    let mut models: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    let tenant_routes = state
        .stores
        .routes
        .list_routes(Some(key.tenant_id))
        .await
        .unwrap_or_default();
    let all_routes = state
        .stores
        .routes
        .list_routes(None)
        .await
        .unwrap_or_default();
    for r in tenant_routes
        .into_iter()
        .chain(all_routes.into_iter().filter(|r| r.tenant_id.is_none()))
    {
        if r.enabled {
            models.entry(r.alias).or_insert(r.provider);
        }
    }
    if let Ok(catalog) = state.stores.models.list_models().await {
        for m in catalog {
            if m.enabled {
                models.entry(m.native_model).or_insert(m.provider);
            }
        }
    }

    let data: Vec<Value> = models
        .into_iter()
        .filter(|(id, _)| {
            key.model_allowlist
                .as_ref()
                .map(|allow| allow.iter().any(|m| m == id))
                .unwrap_or(true)
        })
        .map(|(id, owned_by)| {
            serde_json::json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": owned_by,
            })
        })
        .collect();
    Json(serde_json::json!({ "object": "list", "data": data })).into_response()
}

/// Extract inbound HTTP headers sanitized for plugins (strips credential headers).
fn sanitize_headers_for_plugins(headers: &HeaderMap) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "authorization"
                | "x-api-key"
                | "x-unillm-key"
                | "proxy-authorization"
                | "cookie"
                | "set-cookie"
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

struct ProxySuccess {
    response: unillm_core::ir::Response,
    response_headers: HashMap<String, String>,
    rate_headers: RateHeaders,
    cache_status: Option<&'static str>,
    plugin_ctx: pb::RequestContext,
}

enum ProxyExecution {
    Success(Box<ProxySuccess>),
    Raw(Response),
}

fn custom_http_response(
    r: pb::CustomRouteHttpResponse,
    rate_headers: Option<&RateHeaders>,
) -> Response {
    let status = StatusCode::from_u16(if r.status_code == 0 {
        200
    } else {
        r.status_code.min(599) as u16
    })
    .unwrap_or(StatusCode::OK);
    let mut resp = Response::new(Body::from(r.body));
    *resp.status_mut() = status;
    let has_ct = r
        .headers
        .keys()
        .any(|k| k.eq_ignore_ascii_case("content-type"));
    if !has_ct {
        resp.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    apply_extra_headers(resp.headers_mut(), &r.headers);
    if let Some(rh) = rate_headers {
        apply_rate_headers(resp.headers_mut(), rh);
    }
    resp
}

/// Fallback handler dispatching arbitrary HTTP paths registered by `custom_route` plugins.
async fn custom_plugin_route(State(state): State<AppState>, req: Request) -> Response {
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let started = Instant::now();
    let request_id = req
        .extensions()
        .get::<RequestId>()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    if path == "/admin" || path.starts_with("/admin/") {
        return error_response(&CoreError::NotFound {
            message: format!("route '{method} {path}' not found"),
        });
    }

    let Some((plugin_cfg, plugin, spec)) = state
        .plugin_manager
        .match_custom_route(&method, &path)
        .await
    else {
        return error_response(&CoreError::NotFound {
            message: format!("route '{method} {path}' not found"),
        });
    };

    if let Err(e) = reject_query_key(req.uri()) {
        return error_response(&e);
    }

    let (token, plugin_headers) = {
        let headers = req.headers();
        (
            extract_data_token(headers),
            sanitize_headers_for_plugins(headers),
        )
    };

    let authed_key = if spec.require_auth {
        let key = match authenticate(&*state.stores.keys, token.as_deref(), &state.key_pepper).await
        {
            Ok(k) => k,
            Err(e) => return error_response(&e),
        };
        if let Err(e) = require_scope(&key, "data") {
            return error_response(&e);
        }
        Some(key)
    } else {
        None
    };

    let body_bytes = match axum::body::to_bytes(req.into_body(), MAX_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return error_response(&CoreError::InvalidRequest {
                message: "request body exceeds size limit or could not be read".into(),
            });
        }
    };

    let mut plugin_ctx = pb::RequestContext {
        request_id: request_id.clone(),
        tenant_id: authed_key
            .as_ref()
            .map(|k| k.tenant_id.to_string())
            .unwrap_or_default(),
        virtual_key_id: authed_key
            .as_ref()
            .map(|k| k.id.to_string())
            .unwrap_or_default(),
        inbound_format: "custom".into(),
        outbound_format: "custom".into(),
        model_requested: String::new(),
        provider: String::new(),
        native_model: String::new(),
        provider_key_id: String::new(),
        headers: plugin_headers.clone(),
        metadata: HashMap::new(),
        plugin_config_json: serde_json::to_vec(&plugin_cfg.config).unwrap_or_default(),
    };

    let decision = match plugin
        .handle_custom_route(pb::CustomRouteRequest {
            context: Some(plugin_ctx.clone()),
            method: method.clone(),
            path: path.clone(),
            query,
            body: body_bytes.to_vec(),
        })
        .await
    {
        Ok(d) => d,
        Err(e) => {
            return error_response(&CoreError::ProviderError {
                status: 502,
                message: format!(
                    "plugin '{}' handle_custom_route failed: {e}",
                    plugin_cfg.name
                ),
                raw: None,
            });
        }
    };

    match decision.action {
        Some(pb::custom_route_decision::Action::Direct(http_resp)) => {
            custom_http_response(http_resp, None)
        }
        Some(pb::custom_route_decision::Action::Convert(conv)) => {
            let Some(key) = authed_key else {
                return plugin_reject_response(
                    403,
                    "custom_route_auth_required",
                    "custom route convert action requires require_auth = true",
                    &HashMap::new(),
                );
            };
            let inbound = wire_format_to_format(conv.request_format);
            let outbound = wire_format_to_format(conv.response_format);
            let val: Value = match serde_json::from_slice(&conv.request_json) {
                Ok(v) => v,
                Err(e) => {
                    return error_response(&CoreError::InvalidRequest {
                        message: format!(
                            "plugin '{}' returned invalid convert request_json: {e}",
                            plugin_cfg.name
                        ),
                    });
                }
            };
            let canonical = match parse_request(inbound, &val) {
                Ok(r) => r,
                Err(e) => return error_response(&e),
            };
            if conv.transform_response && canonical.stream {
                return error_response(&CoreError::InvalidRequest {
                    message:
                        "transform_response is not supported for streaming custom route convert actions"
                            .into(),
                });
            }
            plugin_ctx.metadata.extend(conv.metadata_mutations);
            let body_len = conv.request_json.len();
            match execute_proxy_request(
                &state,
                key,
                request_id,
                started,
                inbound,
                outbound,
                canonical,
                body_len,
                plugin_headers,
                plugin_ctx.metadata,
            )
            .await
            {
                ProxyExecution::Raw(resp) => resp,
                ProxyExecution::Success(ok) => {
                    let ProxySuccess {
                        response,
                        response_headers,
                        rate_headers,
                        cache_status,
                        plugin_ctx: out_ctx,
                    } = *ok;
                    let encoded = build_response(outbound, &response);
                    if conv.transform_response {
                        let payload_json = serde_json::to_vec(&encoded).unwrap_or_default();
                        let mut hdrs = response_headers;
                        if let Some(cs) = cache_status {
                            hdrs.insert("x-unillm-cache".into(), cs.into());
                        }
                        let mut out_ctx = out_ctx;
                        out_ctx.plugin_config_json =
                            serde_json::to_vec(&plugin_cfg.config).unwrap_or_default();
                        match plugin
                            .transform_custom_route_response(pb::CustomRouteResponseInput {
                                context: Some(out_ctx),
                                method,
                                path,
                                status_code: 200,
                                format: format_to_wire_format(outbound) as i32,
                                payload_json,
                                headers: hdrs,
                            })
                            .await
                        {
                            Ok(custom_resp) => {
                                custom_http_response(custom_resp, Some(&rate_headers))
                            }
                            Err(e) => error_response(&CoreError::ProviderError {
                                status: 502,
                                message: format!(
                                    "plugin '{}' transform_custom_route_response failed: {e}",
                                    plugin_cfg.name
                                ),
                                raw: None,
                            }),
                        }
                    } else {
                        let mut r = Json(encoded).into_response();
                        if let Some(cs) = cache_status
                            && let Ok(hv) = HeaderValue::from_str(cs)
                        {
                            r.headers_mut().insert("x-unillm-cache", hv);
                        }
                        apply_extra_headers(r.headers_mut(), &response_headers);
                        apply_rate_headers(r.headers_mut(), &rate_headers);
                        r
                    }
                }
            }
        }
        None => error_response(&CoreError::ProviderError {
            status: 502,
            message: format!(
                "plugin '{}' returned empty CustomRouteDecision",
                plugin_cfg.name
            ),
            raw: None,
        }),
    }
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
            extract_data_token(headers),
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
            return error_response(&CoreError::InvalidRequest {
                message: "request body exceeds size limit or could not be read".into(),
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
    let canonical = match parse_request(inbound, &body) {
        Ok(r) => r,
        Err(e) => return error_response(&e),
    };
    let outbound = pick_outbound(inbound, response_format_header.as_deref());

    match execute_proxy_request(
        &state,
        key,
        request_id,
        started,
        inbound,
        outbound,
        canonical,
        body_len,
        plugin_headers,
        HashMap::new(),
    )
    .await
    {
        ProxyExecution::Raw(resp) => resp,
        ProxyExecution::Success(ok) => {
            let ProxySuccess {
                response,
                response_headers,
                rate_headers,
                cache_status,
                ..
            } = *ok;
            let mut r = Json(build_response(outbound, &response)).into_response();
            if let Some(cs) = cache_status
                && let Ok(hv) = HeaderValue::from_str(cs)
            {
                r.headers_mut().insert("x-unillm-cache", hv);
            }
            apply_extra_headers(r.headers_mut(), &response_headers);
            apply_rate_headers(r.headers_mut(), &rate_headers);
            r
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_proxy_request(
    state: &AppState,
    key: VirtualKey,
    request_id: String,
    started: Instant,
    inbound: Format,
    outbound: Format,
    mut canonical: CanonicalRequest,
    body_len: usize,
    plugin_headers: HashMap<String, String>,
    initial_metadata: HashMap<String, String>,
) -> ProxyExecution {
    if let Err(e) = check_caps(&canonical, &state.limits) {
        return ProxyExecution::Raw(error_response(&e));
    }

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
        } => return ProxyExecution::Raw(rate_limited_response(retry_after, headers)),
    };

    let mut slot = ReleaseGuard::new(state.stores.rate_limiter.clone(), key.id, limits);

    // Pre-peek route-attached plugins so scoped route plugins run during Phase 1 OnRequest.
    let initial_route_plugins = match &canonical.model {
        ModelRef::Alias(alias) => state
            .stores
            .routes
            .resolve(alias, Some(key.tenant_id))
            .await
            .ok()
            .flatten()
            .map(|r| r.plugins)
            .unwrap_or_default(),
        ModelRef::Explicit { .. } => Vec::new(),
    };

    // OnRequest proto plugin chain (global + initial route plugins).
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
        metadata: initial_metadata,
        plugin_config_json: Vec::new(),
    };
    let (
        mut upstream_headers,
        mut plugin_response_headers,
        mut provider_key_override,
        executed_ids,
    ) = match state
        .plugin_manager
        .run_on_request_with_plugins(
            &mut plugin_ctx,
            &mut canonical,
            true,
            &initial_route_plugins,
            &HashSet::new(),
        )
        .await
    {
        Ok((
            RequestPluginOutcome::Continue {
                upstream_headers,
                response_headers,
                provider_key_override,
            },
            ids,
        )) => (
            upstream_headers,
            response_headers,
            provider_key_override,
            ids,
        ),
        Ok((
            RequestPluginOutcome::Reject {
                status,
                kind,
                message,
                headers,
            },
            _,
        )) => {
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
            return ProxyExecution::Raw(r);
        }
        Ok((RequestPluginOutcome::Immediate { response, headers }, _)) => {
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
            return ProxyExecution::Success(Box::new(ProxySuccess {
                response,
                response_headers: headers,
                rate_headers,
                cache_status: None,
                plugin_ctx,
            }));
        }
        Err(e) => {
            state.metrics.record_plugin_outcome("on_request", "error");
            return ProxyExecution::Raw(error_response(&e));
        }
    };
    let mut ran_on_request: HashSet<String> = executed_ids.into_iter().collect();

    // Re-check caps after any plugin mutation.
    if let Err(e) = check_caps(&canonical, &state.limits) {
        return ProxyExecution::Raw(error_response(&e));
    }

    // Resolve the route scoped to the key's tenant (supports custom named Providers!).
    let (mut chain, mut route_plugins) = match resolve_model(
        &*state.stores.routes,
        &state.providers,
        &canonical.model,
        Some(key.tenant_id),
    )
    .await
    {
        Ok(res) => res,
        Err(e) => return ProxyExecution::Raw(error_response(&e)),
    };

    // Phase 1b: if route changed (e.g. via model_override), run any newly attached route plugins.
    if !route_plugins.is_empty() {
        let model_before_1b = canonical.model.clone();
        match state
            .plugin_manager
            .run_on_request_with_plugins(
                &mut plugin_ctx,
                &mut canonical,
                false,
                &route_plugins,
                &ran_on_request,
            )
            .await
        {
            Ok((
                RequestPluginOutcome::Continue {
                    upstream_headers: uh,
                    response_headers: rh,
                    provider_key_override: pko,
                },
                ids,
            )) => {
                upstream_headers.extend(uh);
                plugin_response_headers.extend(rh);
                if pko.is_some() {
                    provider_key_override = pko;
                }
                ran_on_request.extend(ids);
            }
            Ok((
                RequestPluginOutcome::Reject {
                    status,
                    kind,
                    message,
                    headers,
                },
                _,
            )) => {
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
                return ProxyExecution::Raw(r);
            }
            Ok((RequestPluginOutcome::Immediate { response, headers }, _)) => {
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
                let mut all_hdrs = plugin_response_headers;
                all_hdrs.extend(headers);
                return ProxyExecution::Success(Box::new(ProxySuccess {
                    response,
                    response_headers: all_hdrs,
                    rate_headers,
                    cache_status: None,
                    plugin_ctx,
                }));
            }
            Err(e) => {
                state.metrics.record_plugin_outcome("on_request", "error");
                return ProxyExecution::Raw(error_response(&e));
            }
        }
        if let Err(e) = check_caps(&canonical, &state.limits) {
            return ProxyExecution::Raw(error_response(&e));
        }
        if canonical.model != model_before_1b {
            match resolve_model(
                &*state.stores.routes,
                &state.providers,
                &canonical.model,
                Some(key.tenant_id),
            )
            .await
            {
                Ok((new_chain, new_route_plugins)) => {
                    chain = new_chain;
                    route_plugins = new_route_plugins;
                    if !route_plugins.is_empty() {
                        match state
                            .plugin_manager
                            .run_on_request_with_plugins(
                                &mut plugin_ctx,
                                &mut canonical,
                                false,
                                &route_plugins,
                                &ran_on_request,
                            )
                            .await
                        {
                            Ok((
                                RequestPluginOutcome::Continue {
                                    upstream_headers: uh,
                                    response_headers: rh,
                                    provider_key_override: pko,
                                },
                                ids,
                            )) => {
                                upstream_headers.extend(uh);
                                plugin_response_headers.extend(rh);
                                if pko.is_some() {
                                    provider_key_override = pko;
                                }
                                ran_on_request.extend(ids);
                            }
                            Ok((
                                RequestPluginOutcome::Reject {
                                    status,
                                    kind,
                                    message,
                                    headers,
                                },
                                _,
                            )) => {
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
                                let mut r =
                                    plugin_reject_response(status, &kind, &message, &headers);
                                apply_rate_headers(r.headers_mut(), &rate_headers);
                                return ProxyExecution::Raw(r);
                            }
                            Ok((RequestPluginOutcome::Immediate { response, headers }, _)) => {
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
                                let mut all_hdrs = plugin_response_headers;
                                all_hdrs.extend(headers);
                                return ProxyExecution::Success(Box::new(ProxySuccess {
                                    response,
                                    response_headers: all_hdrs,
                                    rate_headers,
                                    cache_status: None,
                                    plugin_ctx,
                                }));
                            }
                            Err(e) => {
                                state.metrics.record_plugin_outcome("on_request", "error");
                                return ProxyExecution::Raw(error_response(&e));
                            }
                        }
                        if let Err(e) = check_caps(&canonical, &state.limits) {
                            return ProxyExecution::Raw(error_response(&e));
                        }
                    }
                }
                Err(e) => return ProxyExecution::Raw(error_response(&e)),
            }
        }
    }

    if let Err(e) = check_allowlist(&key, &crate::route::model_id(&canonical.model)) {
        return ProxyExecution::Raw(error_response(&e));
    }
    if let Err(e) = check_catalog_enabled(&*state.stores.models, &chain[0]).await {
        return ProxyExecution::Raw(error_response(&e));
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
        return ProxyExecution::Raw(
            stream_request(
                state,
                outbound,
                chain,
                &canonical,
                slot,
                rate_headers,
                log_ctx,
                plugin_ctx,
                upstream_headers,
                plugin_response_headers,
                provider_key_override,
                route_plugins,
                ran_on_request,
            )
            .await,
        );
    }

    let mut last_err = CoreError::NotFound {
        message: "no upstream available for this model".into(),
    };
    let mut last_combined_plugins = route_plugins.clone();
    for (target_idx, target) in chain.iter().enumerate() {
        let prov_plugins = state
            .providers
            .provider_plugins(&target.effective_provider_name())
            .await;
        let mut combined_plugins = Vec::with_capacity(route_plugins.len() + prov_plugins.len());
        combined_plugins.extend(route_plugins.iter().cloned());
        combined_plugins.extend(prov_plugins.iter().cloned());
        last_combined_plugins = combined_plugins.clone();

        let mut target_canonical = canonical.clone();
        let mut target_ctx = plugin_ctx.clone();
        let mut target_upstream_headers = upstream_headers.clone();
        let mut target_resp_headers = plugin_response_headers.clone();
        let mut target_key_override = provider_key_override.clone();

        if !prov_plugins.is_empty() {
            target_ctx.provider = target.effective_provider_name();
            target_ctx.native_model = target.native_model.clone();
            match state
                .plugin_manager
                .run_on_request_with_plugins(
                    &mut target_ctx,
                    &mut target_canonical,
                    false,
                    &prov_plugins,
                    &ran_on_request,
                )
                .await
            {
                Ok((
                    RequestPluginOutcome::Continue {
                        upstream_headers: uh,
                        response_headers: rh,
                        provider_key_override: pko,
                    },
                    _,
                )) => {
                    target_upstream_headers.extend(uh);
                    target_resp_headers.extend(rh);
                    if pko.is_some() {
                        target_key_override = pko;
                    }
                }
                Ok((
                    RequestPluginOutcome::Reject {
                        status,
                        kind,
                        message,
                        headers,
                    },
                    _,
                )) => {
                    state.metrics.record_plugin_outcome("on_request", "reject");
                    let mut rec = log_ctx.new_request_log(status as i16);
                    rec.provider = target.effective_provider_name();
                    rec.model = target.native_model.clone();
                    spawn_log(
                        state.stores.logs.clone(),
                        state.stores.models.clone(),
                        rec,
                        None,
                    );
                    let mut r = plugin_reject_response(status, &kind, &message, &headers);
                    apply_rate_headers(r.headers_mut(), &rate_headers);
                    return ProxyExecution::Raw(r);
                }
                Ok((RequestPluginOutcome::Immediate { response, headers }, _)) => {
                    state
                        .metrics
                        .record_plugin_outcome("on_request", "immediate");
                    let mut rec = log_ctx.new_request_log(200);
                    rec.provider = target.effective_provider_name();
                    rec.model = response.model.clone();
                    spawn_log(
                        state.stores.logs.clone(),
                        state.stores.models.clone(),
                        rec,
                        None,
                    );
                    target_resp_headers.extend(headers);
                    return ProxyExecution::Success(Box::new(ProxySuccess {
                        response,
                        response_headers: target_resp_headers,
                        rate_headers,
                        cache_status: None,
                        plugin_ctx: target_ctx,
                    }));
                }
                Err(e) => {
                    state.metrics.record_plugin_outcome("on_request", "error");
                    return ProxyExecution::Raw(error_response(&e));
                }
            }
            if let Err(e) = check_caps(&target_canonical, &state.limits) {
                return ProxyExecution::Raw(error_response(&e));
            }
        }

        // Exact-hash cache lookup after provider-plugin OnRequest so lookup key matches
        // post-provider-plugin canonical request and provider OnResponse hooks always run on HIT.
        if target_idx == 0 && cacheable(state.cache_cfg, &target_canonical) {
            let scope = key.id.to_string();
            let kh = cache_key(&target_canonical, &scope);
            if let Some(bytes) = state.stores.cache.get(&scope, &kh).await
                && let Some(mut cached) = decode_response(&bytes)
            {
                if let Err(e) = check_catalog_enabled(&*state.stores.models, target).await {
                    return ProxyExecution::Raw(error_response(&e));
                }
                if let Err(e) = check_catalog_enabled(
                    &*state.stores.models,
                    &RouteTarget::builtin(cached.provider, cached.model.clone()),
                )
                .await
                {
                    return ProxyExecution::Raw(error_response(&e));
                }
                let eff_prov = target.effective_provider_name();
                target_ctx.provider = eff_prov.clone();
                target_ctx.native_model = cached.model.clone();
                match state
                    .plugin_manager
                    .run_on_response_with_plugins(&mut target_ctx, &mut cached, &combined_plugins)
                    .await
                {
                    Ok(ResponsePluginOutcome::Continue { response_headers }) => {
                        target_resp_headers.extend(response_headers);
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
                        return ProxyExecution::Raw(r);
                    }
                    Err(e) => {
                        state.metrics.record_plugin_outcome("on_response", "error");
                        return ProxyExecution::Raw(error_response(&e));
                    }
                }
                let mut rec = log_ctx.new_request_log(200);
                rec.provider = eff_prov.clone();
                rec.model = cached.model.clone();
                rec.cached = true;
                spawn_log(
                    state.stores.logs.clone(),
                    state.stores.models.clone(),
                    rec,
                    None,
                );
                state.metrics.record_observation(RequestObservation {
                    provider: &eff_prov,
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
                return ProxyExecution::Success(Box::new(ProxySuccess {
                    response: cached,
                    response_headers: target_resp_headers,
                    rate_headers,
                    cache_status: Some("HIT"),
                    plugin_ctx: target_ctx,
                }));
            }
        }

        match state
            .providers
            .execute_create(
                target,
                &target_canonical,
                &target_upstream_headers,
                target_key_override.as_deref(),
                Some(&target_ctx),
            )
            .await
        {
            Ok(exec) => {
                state
                    .metrics
                    .record_key_failover(provider_snake(target.provider), exec.rotations as u64);
                let mut resp = exec.value;
                target_resp_headers.extend(exec.response_headers);
                let actual = TokenActual {
                    input: resp.usage.total_input(),
                    output: resp.usage.output_tokens,
                };
                let usage = usage_from(&resp.usage);
                target_ctx.provider = target.effective_provider_name();
                target_ctx.native_model = target.native_model.clone();
                target_ctx.provider_key_id = exec.key_id;

                // Cache store the raw canonical upstream response before plugin response mutation.
                let is_cacheable = cacheable(state.cache_cfg, &target_canonical);
                let cache_bytes = if is_cacheable {
                    Some(encode_response(&resp))
                } else {
                    None
                };

                match state
                    .plugin_manager
                    .run_on_response_with_plugins(&mut target_ctx, &mut resp, &combined_plugins)
                    .await
                {
                    Ok(ResponsePluginOutcome::Continue { response_headers }) => {
                        target_resp_headers.extend(response_headers);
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
                        return ProxyExecution::Raw(r);
                    }
                    Err(e) => {
                        state.metrics.record_plugin_outcome("on_response", "error");
                        slot.complete(Some(actual)).await;
                        return ProxyExecution::Raw(error_response(&e));
                    }
                }

                slot.complete(Some(actual)).await;
                let mut rec = log_ctx.new_request_log(200);
                rec.provider = target.effective_provider_name();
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
                let cache_status = if let Some(bytes) = cache_bytes {
                    let scope = key.id.to_string();
                    let kh = cache_key(&target_canonical, &scope);
                    state
                        .stores
                        .cache
                        .put(&scope, &kh, bytes, state.cache_cfg.ttl)
                        .await;
                    Some("MISS")
                } else {
                    None
                };
                return ProxyExecution::Success(Box::new(ProxySuccess {
                    response: resp,
                    response_headers: target_resp_headers,
                    rate_headers,
                    cache_status,
                    plugin_ctx: target_ctx,
                }));
            }
            Err(e) if classify_error(&e) != ErrorClass::ClientError => {
                last_err = e;
                continue;
            }
            Err(e) => {
                let status = e.status_code() as i16;
                let mut rec = log_ctx.new_request_log(status);
                rec.provider = target.effective_provider_name();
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
                state
                    .plugin_manager
                    .run_on_error_with_plugins(target_ctx, &e, &combined_plugins)
                    .await;
                return ProxyExecution::Raw(error_response(&e));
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
        .run_on_error_with_plugins(plugin_ctx, &last_err, &last_combined_plugins)
        .await;
    ProxyExecution::Raw(error_response(&last_err))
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
) -> Result<(Vec<RouteTarget>, Vec<String>), CoreError> {
    match model {
        ModelRef::Explicit { provider, model } => Ok((
            vec![RouteTarget::builtin(*provider, model.clone())],
            Vec::new(),
        )),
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
            let chain = row_to_chain_with_registry(&row, registry).await?;
            Ok((chain, row.plugins))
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
    guard: ReleaseGuard,
    rate_headers: RateHeaders,
    log_ctx: LogContext,
    plugin_ctx: pb::RequestContext,
    upstream_headers: HashMap<String, String>,
    plugin_response_headers: HashMap<String, String>,
    provider_key_override: Option<String>,
    route_plugins: Vec<String>,
    ran_on_request: HashSet<String>,
) -> Response {
    let mut last_err = CoreError::NotFound {
        message: "no upstream available for this model".into(),
    };
    let mut last_combined_plugins = route_plugins.clone();
    for target in &chain {
        let prov_plugins = state
            .providers
            .provider_plugins(&target.effective_provider_name())
            .await;
        let mut combined_plugins = Vec::with_capacity(route_plugins.len() + prov_plugins.len());
        combined_plugins.extend(route_plugins.iter().cloned());
        combined_plugins.extend(prov_plugins.iter().cloned());
        last_combined_plugins = combined_plugins.clone();

        let mut target_canonical = canonical.clone();
        let mut target_ctx = plugin_ctx.clone();
        let mut target_upstream_headers = upstream_headers.clone();
        let mut target_resp_headers = plugin_response_headers.clone();
        let mut target_key_override = provider_key_override.clone();

        if !prov_plugins.is_empty() {
            target_ctx.provider = target.effective_provider_name();
            target_ctx.native_model = target.native_model.clone();
            match state
                .plugin_manager
                .run_on_request_with_plugins(
                    &mut target_ctx,
                    &mut target_canonical,
                    false,
                    &prov_plugins,
                    &ran_on_request,
                )
                .await
            {
                Ok((
                    RequestPluginOutcome::Continue {
                        upstream_headers: uh,
                        response_headers: rh,
                        provider_key_override: pko,
                    },
                    _,
                )) => {
                    target_upstream_headers.extend(uh);
                    target_resp_headers.extend(rh);
                    if pko.is_some() {
                        target_key_override = pko;
                    }
                }
                Ok((
                    RequestPluginOutcome::Reject {
                        status,
                        kind,
                        message,
                        headers,
                    },
                    _,
                )) => {
                    state.metrics.record_plugin_outcome("on_request", "reject");
                    let mut rec = log_ctx.new_request_log(status as i16);
                    rec.provider = target.effective_provider_name();
                    rec.model = target.native_model.clone();
                    spawn_log(
                        state.stores.logs.clone(),
                        state.stores.models.clone(),
                        rec,
                        None,
                    );
                    let mut r = plugin_reject_response(status, &kind, &message, &headers);
                    apply_rate_headers(r.headers_mut(), &rate_headers);
                    return r;
                }
                Ok((RequestPluginOutcome::Immediate { response, headers }, _)) => {
                    state
                        .metrics
                        .record_plugin_outcome("on_request", "immediate");
                    let mut rec = log_ctx.new_request_log(200);
                    rec.provider = target.effective_provider_name();
                    rec.model = response.model.clone();
                    spawn_log(
                        state.stores.logs.clone(),
                        state.stores.models.clone(),
                        rec,
                        None,
                    );
                    target_resp_headers.extend(headers);
                    let mut r = Json(build_response(outbound, &response)).into_response();
                    apply_extra_headers(r.headers_mut(), &target_resp_headers);
                    apply_rate_headers(r.headers_mut(), &rate_headers);
                    return r;
                }
                Err(e) => {
                    state.metrics.record_plugin_outcome("on_request", "error");
                    return error_response(&e);
                }
            }
            if let Err(e) = check_caps(&target_canonical, &state.limits) {
                return error_response(&e);
            }
        }

        match state
            .providers
            .execute_stream(
                target,
                &target_canonical,
                &target_upstream_headers,
                target_key_override.as_deref(),
                Some(&target_ctx),
            )
            .await
        {
            Ok(exec) => {
                state
                    .metrics
                    .record_key_failover(provider_snake(target.provider), exec.rotations as u64);
                let (ev, events) = exec.value;
                target_ctx.provider = target.effective_provider_name();
                target_ctx.native_model = target.native_model.clone();
                target_ctx.provider_key_id = exec.key_id;

                let pipeline = match state
                    .plugin_manager
                    .open_stream_pipeline_with_plugins(&target_ctx, &combined_plugins)
                    .await
                {
                    Ok(p) => p,
                    Err(e) => {
                        state
                            .plugin_manager
                            .run_on_error_with_plugins(target_ctx, &e, &combined_plugins)
                            .await;
                        return error_response(&e);
                    }
                };

                let mut ctx = log_ctx.clone();
                ctx.provider = target.effective_provider_name();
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
                    target_resp_headers,
                );
            }
            Err(e) if classify_error(&e) != ErrorClass::ClientError => {
                last_err = e;
                continue;
            }
            Err(e) => {
                state
                    .plugin_manager
                    .run_on_error_with_plugins(target_ctx, &e, &combined_plugins)
                    .await;
                return error_response(&e);
            }
        }
    }
    state
        .plugin_manager
        .run_on_error_with_plugins(plugin_ctx, &last_err, &last_combined_plugins)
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
        Some("openai_responses") => Format::OpenaiResponses,
        Some("anthropic") => Format::Anthropic,
        Some("unillm") | Some("canonical") => Format::Unillm,
        _ => inbound,
    }
}

pub(crate) fn error_response(e: &CoreError) -> Response {
    let status = StatusCode::from_u16(e.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = serde_json::json!({ "error": { "kind": e.kind(), "message": e.to_string() } });
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_headers_strips_all_credentials_including_x_unillm_key() {
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer secret"));
        h.insert("x-api-key", HeaderValue::from_static("sk-secret"));
        h.insert("x-unillm-key", HeaderValue::from_static("uk-secret"));
        h.insert("proxy-authorization", HeaderValue::from_static("Basic abc"));
        h.insert("cookie", HeaderValue::from_static("sid=1"));
        h.insert("x-custom-trace", HeaderValue::from_static("ok"));

        let cleaned = sanitize_headers_for_plugins(&h);
        assert!(!cleaned.contains_key("authorization"));
        assert!(!cleaned.contains_key("x-api-key"));
        assert!(!cleaned.contains_key("x-unillm-key"));
        assert!(!cleaned.contains_key("proxy-authorization"));
        assert!(!cleaned.contains_key("cookie"));
        assert_eq!(
            cleaned.get("x-custom-trace").map(String::as_str),
            Some("ok")
        );
    }
}

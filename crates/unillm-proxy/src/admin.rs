//! Admin/management REST API (`DESIGN.md` §10.6, §13). All routes live under `/admin/*` and are
//! gated by the distinct admin token (never a data-plane virtual key, `DESIGN.md` §16). When no
//! admin token is configured every admin route returns 401 (secure default).
//!
//! The data-plane virtual keys minted here are immediately usable on the data plane; the secret is
//! returned exactly once (POST /admin/keys) and never stored in plaintext.

use std::collections::HashMap;

use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::OffsetDateTime;
use uuid::Uuid;

use unillm_plugin::{FailureMode, PluginConfig, PluginHook, PluginScope};
use unillm_storage::{
    GroupBy, NewModel, NewPlugin, NewProvider, NewProviderKey, NewRoute, NewVirtualKey, PluginRow,
    ProviderKeyRow, ProviderRow, StoreError, UpdateKey, UpdatePlugin, UpdateProvider,
    UpdateProviderKey, hash_secret, key_prefix, mask_api_key,
};

use crate::config::parse_provider_str;
use crate::middleware::auth::{extract_token, require_admin};
use crate::provider_pool::{
    KeyHealthSnapshot, ProviderBackendKind, ProviderKeySpec, ProviderRegistry, ProviderSpec,
    validate_weight,
};
use crate::server::{AppState, error_response};

/// The `/admin/*` router, state-generic so [`build_app`] supplies the shared [`AppState`].
pub fn router(state: AppState) -> Router<AppState> {
    Router::new()
        .route("/admin/keys", post(create_key).get(list_keys))
        .route("/admin/keys/{id}", patch(update_key).delete(revoke_key))
        // First-class Provider -> Keys hierarchy.
        .route(
            "/admin/providers",
            post(upsert_provider).get(list_providers),
        )
        .route(
            "/admin/providers/{name}",
            get(get_provider)
                .patch(update_provider)
                .delete(delete_provider),
        )
        .route(
            "/admin/providers/{name}/keys",
            post(create_nested_provider_key),
        )
        .route(
            "/admin/providers/{name}/keys/{id}",
            patch(update_nested_provider_key).delete(delete_nested_provider_key),
        )
        .route(
            "/admin/providers/{name}/keys/{id}/reset-health",
            post(reset_nested_provider_key_health),
        )
        // Backward-compatible flat provider-keys surface.
        .route(
            "/admin/provider-keys",
            post(create_provider_key).get(list_provider_keys),
        )
        .route(
            "/admin/provider-keys/{id}",
            patch(update_provider_key).delete(delete_provider_key),
        )
        .route(
            "/admin/provider-keys/{id}/reset-health",
            post(reset_provider_key_health),
        )
        .route("/admin/plugins", post(upsert_plugin).get(list_plugins))
        .route("/admin/plugins/runtime", get(list_runtime_plugins))
        .route("/admin/plugins/capabilities", get(list_plugin_capabilities))
        .route("/admin/presets", get(list_presets))
        .route(
            "/admin/plugins/{id}",
            patch(update_plugin).delete(delete_plugin),
        )
        .route(
            "/admin/models",
            post(upsert_model).patch(upsert_model).get(list_models),
        )
        .route(
            "/admin/models/{provider}/{native_model}",
            delete(delete_model),
        )
        .route(
            "/admin/routes",
            post(upsert_route).patch(upsert_route).get(list_routes),
        )
        .route("/admin/routes/{alias}", delete(delete_route))
        .route("/admin/usage", get(usage))
        .route("/admin/logs", get(logs))
        .route("/admin/cache/invalidate", post(invalidate_cache))
        .route(
            "/admin/metrics/config",
            get(get_metrics_config).patch(update_metrics_config),
        )
        .route("/admin/metrics/summary", get(metrics_summary))
        .route_layer(middleware::from_fn_with_state(state, admin_auth))
}

/// Admin auth gate (`DESIGN.md` §16, §10.6): require the distinct admin token on every `/admin/*`
/// route. Applied as a layer so each handler can assume an authorized caller.
async fn admin_auth(
    State(state): State<AppState>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    if let Err(e) = crate::middleware::auth::reject_query_key(req.uri()) {
        return error_response(&e);
    }
    let token = extract_token(req.headers());
    if let Err(e) = require_admin(token.as_deref(), &state.admin_token) {
        return error_response(&e);
    }
    next.run(req).await
}

// --- helpers ------------------------------------------------------------------

fn ok_json<T: Serialize>(v: T) -> Response {
    Json(v).into_response()
}

/// Map a storage error to an HTTP response: `NotFound` → 404, anything else → 500.
fn err_store(e: StoreError) -> Response {
    let (code, message) = match e {
        StoreError::NotFound(m) => (StatusCode::NOT_FOUND, m),
        other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    };
    (code, Json(json!({ "error": { "message": message } }))).into_response()
}

// --- keys (§13.1) -------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct CreateKeyRequest {
    tenant_id: Uuid,
    #[serde(default)]
    scopes: Vec<String>,
    model_allowlist: Option<Vec<String>>,
    budget_daily_tokens: Option<i64>,
    rpm: Option<i32>,
    tpm: Option<i64>,
    max_concurrency: Option<i32>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    expires_at: Option<OffsetDateTime>,
}

/// The secret is returned exactly once at creation (`DESIGN.md` §13.1, §16).
#[derive(Debug, Serialize)]
struct CreateKeyResponse {
    id: Uuid,
    key_id: String,
    key: String,
}

async fn create_key(State(state): State<AppState>, Json(req): Json<CreateKeyRequest>) -> Response {
    let secret = unillm_storage::generate_secret();
    let key_hash = hash_secret(&secret, &state.key_pepper);
    let key_prefix = key_prefix(&secret);
    match state
        .stores
        .keys
        .create_key(NewVirtualKey {
            key_hash,
            key_prefix: key_prefix.clone(),
            tenant_id: req.tenant_id,
            scopes: req.scopes,
            model_allowlist: req.model_allowlist,
            budget_daily_tokens: req.budget_daily_tokens,
            rpm: req.rpm,
            tpm: req.tpm,
            max_concurrency: req.max_concurrency,
            expires_at: req.expires_at,
        })
        .await
    {
        Ok(key) => ok_json(CreateKeyResponse {
            id: key.id,
            key_id: key_prefix,
            key: secret,
        }),
        Err(e) => err_store(e),
    }
}

#[derive(Debug, Deserialize)]
struct TenantQuery {
    tenant_id: Option<Uuid>,
}

async fn list_keys(State(state): State<AppState>, Query(q): Query<TenantQuery>) -> Response {
    match state.stores.keys.list_keys(q.tenant_id).await {
        Ok(keys) => ok_json(keys),
        Err(e) => err_store(e),
    }
}

async fn update_key(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(update): Json<UpdateKey>,
) -> Response {
    match state.stores.keys.update_key(id, update).await {
        Ok(key) => ok_json(key),
        Err(e) => err_store(e),
    }
}

async fn revoke_key(State(state): State<AppState>, Path(id): Path<Uuid>) -> Response {
    match state.stores.keys.revoke_key(id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => err_store(e),
    }
}

// --- models (§13.2) -----------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ModelInput {
    provider: String,
    native_model: String,
    display_name: String,
    context_window: Option<i32>,
    max_output: Option<i32>,
    price_in: Option<f64>,
    price_out: Option<f64>,
    price_cache_read: Option<f64>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_true() -> bool {
    true
}

async fn upsert_model(State(state): State<AppState>, Json(m): Json<ModelInput>) -> Response {
    match state
        .stores
        .models
        .upsert_model(NewModel {
            provider: m.provider,
            native_model: m.native_model,
            display_name: m.display_name,
            context_window: m.context_window,
            max_output: m.max_output,
            price_in: m.price_in,
            price_out: m.price_out,
            price_cache_read: m.price_cache_read,
            enabled: m.enabled,
        })
        .await
    {
        Ok(model) => ok_json(model),
        Err(e) => err_store(e),
    }
}

async fn list_models(State(state): State<AppState>) -> Response {
    match state.stores.models.list_models().await {
        Ok(models) => ok_json(models),
        Err(e) => err_store(e),
    }
}

async fn delete_model(
    State(state): State<AppState>,
    Path((provider, native_model)): Path<(String, String)>,
) -> Response {
    match state
        .stores
        .models
        .delete_model(&provider, &native_model)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => err_store(e),
    }
}

// --- routes (§13.3) -----------------------------------------------------------

#[derive(Debug, Deserialize)]
struct RouteInput {
    alias: String,
    tenant_id: Option<Uuid>,
    provider: String,
    native_model: String,
    #[serde(default)]
    fallback: Vec<unillm_storage::model::FallbackTarget>,
    #[serde(default)]
    plugins: Vec<String>,
    #[serde(default)]
    priority: i32,
    #[serde(default = "default_true")]
    enabled: bool,
}

async fn upsert_route(State(state): State<AppState>, Json(r): Json<RouteInput>) -> Response {
    match state
        .stores
        .routes
        .upsert_route(NewRoute {
            alias: r.alias,
            tenant_id: r.tenant_id,
            provider: r.provider,
            native_model: r.native_model,
            fallback: r.fallback,
            plugins: r.plugins,
            priority: r.priority,
            enabled: r.enabled,
        })
        .await
    {
        Ok(route) => ok_json(route),
        Err(e) => err_store(e),
    }
}

async fn list_routes(State(state): State<AppState>, Query(q): Query<TenantQuery>) -> Response {
    match state.stores.routes.list_routes(q.tenant_id).await {
        Ok(routes) => ok_json(routes),
        Err(e) => err_store(e),
    }
}

#[derive(Debug, Deserialize)]
struct AliasQuery {
    tenant_id: Option<Uuid>,
}

async fn delete_route(
    State(state): State<AppState>,
    Path(alias): Path<String>,
    Query(q): Query<AliasQuery>,
) -> Response {
    match state.stores.routes.delete_route(&alias, q.tenant_id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => err_store(e),
    }
}

// --- usage & logs (§13.5) -----------------------------------------------------

#[derive(Debug, Deserialize)]
struct UsageQuery {
    key_id: Option<Uuid>,
    model: Option<String>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    from: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    to: Option<OffsetDateTime>,
    group_by: Option<String>,
}

async fn usage(State(state): State<AppState>, Query(q): Query<UsageQuery>) -> Response {
    let group_by = q.group_by.as_deref().and_then(GroupBy::parse);
    match state
        .stores
        .logs
        .usage_summary(q.key_id, q.model.as_deref(), q.from, q.to, group_by)
        .await
    {
        Ok(buckets) => ok_json(buckets),
        Err(e) => err_store(e),
    }
}

#[derive(Debug, Deserialize)]
struct LogsQuery {
    key_id: Option<Uuid>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    cursor: Option<OffsetDateTime>,
    #[serde(default = "default_limit")]
    limit: i64,
}

fn default_limit() -> i64 {
    100
}

async fn logs(State(state): State<AppState>, Query(q): Query<LogsQuery>) -> Response {
    match state
        .stores
        .logs
        .list_logs(q.key_id, q.cursor, q.limit)
        .await
    {
        Ok(logs) => ok_json(logs),
        Err(e) => err_store(e),
    }
}

// --- cache (§7.4 invalidation, §10.6) -------------------------------------------

#[derive(Debug, Deserialize)]
struct InvalidateRequest {
    /// Flush only this scope (virtual key id); `None` = all scopes.
    scope: Option<String>,
    /// Flush only this cache key hash; `None` = all hashes.
    key_hash: Option<String>,
}

/// Flush cached responses (`DESIGN.md` §7.4 invalidation, §10.6). Both fields `None` flushes
/// everything; together they flush one entry. Returns the count removed.
async fn invalidate_cache(
    State(state): State<AppState>,
    Json(req): Json<InvalidateRequest>,
) -> Response {
    let invalidated = state
        .stores
        .cache
        .invalidate(req.scope.as_deref(), req.key_hash.as_deref())
        .await;
    ok_json(json!({ "invalidated": invalidated }))
}

// --- first-class Providers (1 Provider -> N Keys) -----------------------------

#[derive(Debug, Deserialize)]
struct UpsertProviderRequest {
    name: String,
    provider_type: String,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    default_headers: HashMap<String, String>,
    #[serde(default)]
    timeout_secs: Option<i32>,
    #[serde(default = "default_max_retries")]
    max_retries: i32,
    #[serde(default)]
    plugins: Vec<String>,
    #[serde(default = "default_true")]
    enabled: bool,
    /// Optional initial child keys created atomically with the provider.
    #[serde(default)]
    keys: Vec<CreateNestedKeyRequest>,
}

fn default_max_retries() -> i32 {
    2
}

#[derive(Debug, Deserialize)]
struct CreateNestedKeyRequest {
    name: String,
    api_key: String,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    models: Vec<String>,
    #[serde(default = "default_weight")]
    weight: f64,
    #[serde(default)]
    extra_headers: HashMap<String, String>,
    #[serde(default = "default_true")]
    enabled: bool,
}

#[derive(Debug, Serialize)]
struct ProviderView {
    name: String,
    provider_type: String,
    base_url: String,
    default_headers: HashMap<String, String>,
    timeout_secs: Option<i32>,
    max_retries: i32,
    plugins: Vec<String>,
    enabled: bool,
    source: String,
    keys: Vec<ProviderKeyView>,
    runtime_keys: Vec<KeyHealthSnapshot>,
}

pub fn row_to_provider_spec(row: &ProviderRow) -> Result<ProviderSpec, unillm_core::CoreError> {
    let provider_type = ProviderBackendKind::parse(&row.provider_type).ok_or_else(|| {
        unillm_core::CoreError::InvalidRequest {
            message: format!("unknown provider_type '{}'", row.provider_type),
        }
    })?;
    let requires_api_key = !matches!(provider_type, ProviderBackendKind::Plugin(_));
    Ok(ProviderSpec {
        name: row.name.to_ascii_lowercase(),
        provider_type,
        base_url: row.base_url.clone(),
        default_headers: row.default_headers.clone(),
        timeout_secs: row
            .timeout_secs
            .and_then(|t| if t > 0 { Some(t as u64) } else { None }),
        max_retries: row.max_retries.max(0) as u32,
        plugins: row.plugins.clone(),
        enabled: row.enabled,
        requires_api_key,
        source: "db".into(),
    })
}

async fn ensure_provider_row(state: &AppState, name: &str) -> Result<ProviderRow, Box<Response>> {
    let lower = name.to_ascii_lowercase();
    if let Ok(Some(row)) = state.stores.providers_store.get_provider(&lower).await {
        return Ok(row);
    }
    if let Some(pid) = parse_provider_str(&lower) {
        let base_url = unillm_core::default_base_url(pid).to_string();
        let row = state
            .stores
            .providers_store
            .upsert_provider(NewProvider {
                name: lower.clone(),
                provider_type: lower.clone(),
                base_url,
                default_headers: HashMap::new(),
                timeout_secs: None,
                max_retries: 2,
                plugins: Vec::new(),
                enabled: true,
            })
            .await
            .map_err(|e| Box::new(err_store(e)))?;
        if let Ok(pspec) = row_to_provider_spec(&row) {
            let _ = state.providers.upsert_provider(pspec).await;
        }
        return Ok(row);
    }
    if let Some(snap) = state.providers.get_provider_snapshot(&lower).await {
        let row = state
            .stores
            .providers_store
            .upsert_provider(NewProvider {
                name: lower.clone(),
                provider_type: snap.provider_type,
                base_url: snap.base_url,
                default_headers: snap.default_headers,
                timeout_secs: snap.timeout_secs.map(|t| t as i32),
                max_retries: snap.max_retries as i32,
                plugins: snap.plugins,
                enabled: snap.enabled,
            })
            .await
            .map_err(|e| Box::new(err_store(e)))?;
        if let Ok(pspec) = row_to_provider_spec(&row) {
            let _ = state.providers.upsert_provider(pspec).await;
        }
        return Ok(row);
    }
    Err(Box::new((
        StatusCode::NOT_FOUND,
        Json(json!({ "error": { "kind": "not_found", "message": format!("provider '{name}' not found") } })),
    )
        .into_response()))
}

async fn build_provider_view(
    state: &AppState,
    row: ProviderRow,
    db_keys: Vec<ProviderKeyRow>,
) -> ProviderView {
    let snap = state.providers.get_provider_snapshot(&row.name).await;
    let health_list = snap.map(|s| s.keys).unwrap_or_default();
    let health_map: HashMap<String, KeyHealthSnapshot> = health_list
        .iter()
        .map(|h| (h.id.clone(), h.clone()))
        .collect();
    let db_ids: std::collections::HashSet<String> =
        db_keys.iter().map(|r| r.id.to_string()).collect();

    let keys = db_keys
        .into_iter()
        .map(|k| {
            let h = health_map.get(&k.id.to_string()).cloned();
            row_to_provider_key_view(k, h)
        })
        .collect();
    let runtime_keys = health_list
        .into_iter()
        .filter(|h| !db_ids.contains(&h.id))
        .collect();

    ProviderView {
        name: row.name,
        provider_type: row.provider_type,
        base_url: row.base_url,
        default_headers: row.default_headers,
        timeout_secs: row.timeout_secs,
        max_retries: row.max_retries,
        plugins: row.plugins,
        enabled: row.enabled,
        source: "db".into(),
        keys,
        runtime_keys,
    }
}

async fn list_providers(State(state): State<AppState>) -> Response {
    let db_providers = match state.stores.providers_store.list_providers().await {
        Ok(p) => p,
        Err(e) => return err_store(e),
    };
    let all_db_keys = match state.stores.provider_keys.list_provider_keys(None).await {
        Ok(k) => k,
        Err(e) => return err_store(e),
    };
    let mut keys_by_prov: HashMap<String, Vec<ProviderKeyRow>> = HashMap::new();
    for k in all_db_keys {
        keys_by_prov
            .entry(k.provider.to_ascii_lowercase())
            .or_default()
            .push(k);
    }

    let mut db_names = std::collections::HashSet::new();
    let mut out = Vec::new();
    for p in db_providers {
        let lower = p.name.to_ascii_lowercase();
        db_names.insert(lower.clone());
        let pkeys = keys_by_prov.remove(&lower).unwrap_or_default();
        out.push(build_provider_view(&state, p, pkeys).await);
    }

    // Include runtime-only (env/file/client) providers too.
    for snap in state.providers.list_providers().await {
        if db_names.contains(&snap.name) {
            continue;
        }
        let orphan_db_keys = keys_by_prov.remove(&snap.name).unwrap_or_default();
        let db_ids: std::collections::HashSet<String> =
            orphan_db_keys.iter().map(|r| r.id.to_string()).collect();
        let health_map: HashMap<String, KeyHealthSnapshot> = snap
            .keys
            .iter()
            .map(|h| (h.id.clone(), h.clone()))
            .collect();
        let keys = orphan_db_keys
            .into_iter()
            .map(|k| {
                let h = health_map.get(&k.id.to_string()).cloned();
                row_to_provider_key_view(k, h)
            })
            .collect();
        let runtime_keys = snap
            .keys
            .into_iter()
            .filter(|h| !db_ids.contains(&h.id))
            .collect();
        out.push(ProviderView {
            name: snap.name,
            provider_type: snap.provider_type,
            base_url: snap.base_url,
            default_headers: snap.default_headers,
            timeout_secs: snap.timeout_secs.map(|t| t as i32),
            max_retries: snap.max_retries as i32,
            plugins: snap.plugins,
            enabled: snap.enabled,
            source: snap.source,
            keys,
            runtime_keys,
        });
    }

    out.sort_by(|a, b| a.name.cmp(&b.name));
    ok_json(out)
}

async fn get_provider(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    let lower = name.to_ascii_lowercase();
    if let Ok(Some(row)) = state.stores.providers_store.get_provider(&lower).await {
        let pkeys = state
            .stores
            .provider_keys
            .list_provider_keys(Some(&lower))
            .await
            .unwrap_or_default();
        return ok_json(build_provider_view(&state, row, pkeys).await);
    }
    if let Some(snap) = state.providers.get_provider_snapshot(&lower).await {
        return ok_json(ProviderView {
            name: snap.name,
            provider_type: snap.provider_type,
            base_url: snap.base_url,
            default_headers: snap.default_headers,
            timeout_secs: snap.timeout_secs.map(|t| t as i32),
            max_retries: snap.max_retries as i32,
            plugins: snap.plugins,
            enabled: snap.enabled,
            source: snap.source,
            keys: vec![],
            runtime_keys: snap.keys,
        });
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": { "kind": "not_found", "message": format!("provider '{name}' not found") } })),
    )
        .into_response()
}

async fn upsert_provider(
    State(state): State<AppState>,
    Json(req): Json<UpsertProviderRequest>,
) -> Response {
    let lower_name = req.name.trim().to_ascii_lowercase();
    if lower_name.is_empty() {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: "provider name must be non-empty".into(),
        });
    }
    let Some(ptype) = ProviderBackendKind::parse(&req.provider_type) else {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: format!("unknown provider_type '{}'", req.provider_type),
        });
    };
    let base_url = req
        .base_url
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| match &ptype {
            ProviderBackendKind::Builtin(pid) => unillm_core::default_base_url(*pid).to_string(),
            ProviderBackendKind::Plugin(_) => String::new(),
        });
    let mut seen_key_names = std::collections::HashSet::new();
    for k in &req.keys {
        if k.name.trim().is_empty() || k.api_key.trim().is_empty() {
            return error_response(&unillm_core::CoreError::InvalidRequest {
                message: "key name and api_key must be non-empty".into(),
            });
        }
        if !seen_key_names.insert(k.name.trim().to_ascii_lowercase()) {
            return error_response(&unillm_core::CoreError::InvalidRequest {
                message: format!("duplicate key name '{}' in request", k.name),
            });
        }
        if let Err(e) = validate_weight(k.weight) {
            return error_response(&e);
        }
    }

    let row = match state
        .stores
        .providers_store
        .upsert_provider(NewProvider {
            name: lower_name.clone(),
            provider_type: req.provider_type.to_ascii_lowercase(),
            base_url,
            default_headers: req.default_headers,
            timeout_secs: req.timeout_secs,
            max_retries: req.max_retries.max(0),
            plugins: req.plugins,
            enabled: req.enabled,
        })
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    if let Ok(pspec) = row_to_provider_spec(&row)
        && let Err(e) = state.providers.upsert_provider(pspec).await
    {
        return error_response(&e);
    }

    // Create or update optional initial keys (idempotent on existing (provider, name)).
    if !req.keys.is_empty() {
        let existing_keys: HashMap<String, ProviderKeyRow> = match state
            .stores
            .provider_keys
            .list_provider_keys(Some(&lower_name))
            .await
        {
            Ok(rows) => rows
                .into_iter()
                .map(|kr| (kr.name.to_ascii_lowercase(), kr))
                .collect(),
            Err(e) => return err_store(e),
        };
        for k in req.keys {
            let k_lower = k.name.to_ascii_lowercase();
            let base_url_override = k.base_url.filter(|s| !s.trim().is_empty());
            let krow = if let Some(existing) = existing_keys.get(&k_lower) {
                match state
                    .stores
                    .provider_keys
                    .update_provider_key(
                        existing.id,
                        UpdateProviderKey {
                            name: Some(k.name),
                            api_key: Some(k.api_key),
                            base_url: base_url_override,
                            models: Some(k.models),
                            weight: Some(k.weight),
                            extra_headers: Some(k.extra_headers),
                            enabled: Some(k.enabled),
                        },
                    )
                    .await
                {
                    Ok(kr) => kr,
                    Err(e) => return err_store(e),
                }
            } else {
                match state
                    .stores
                    .provider_keys
                    .create_provider_key(NewProviderKey {
                        provider: lower_name.clone(),
                        name: k.name,
                        api_key: k.api_key,
                        base_url: base_url_override,
                        models: k.models,
                        weight: k.weight,
                        extra_headers: k.extra_headers,
                        enabled: k.enabled,
                    })
                    .await
                {
                    Ok(kr) => kr,
                    Err(e) => return err_store(e),
                }
            };
            match row_to_provider_key_spec(&krow, &state.providers).await {
                Ok(spec) => {
                    if let Err(e) = state.providers.upsert_key(spec).await {
                        return error_response(&e);
                    }
                }
                Err(e) => return error_response(&e),
            }
        }
    }

    let pkeys = state
        .stores
        .provider_keys
        .list_provider_keys(Some(&lower_name))
        .await
        .unwrap_or_default();
    ok_json(build_provider_view(&state, row, pkeys).await)
}

async fn update_provider(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(update): Json<UpdateProvider>,
) -> Response {
    if let Some(pt) = &update.provider_type
        && ProviderBackendKind::parse(pt).is_none()
    {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: format!("unknown provider_type '{pt}'"),
        });
    }
    let lower = name.to_ascii_lowercase();
    let row = match state
        .stores
        .providers_store
        .update_provider(&lower, update)
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    if let Ok(pspec) = row_to_provider_spec(&row)
        && let Err(e) = state.providers.upsert_provider(pspec).await
    {
        return error_response(&e);
    }
    let pkeys = state
        .stores
        .provider_keys
        .list_provider_keys(Some(&lower))
        .await
        .unwrap_or_default();
    ok_json(build_provider_view(&state, row, pkeys).await)
}

async fn delete_provider(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    let lower = name.to_ascii_lowercase();
    match state.stores.providers_store.delete_provider(&lower).await {
        Ok(()) => {
            state.providers.remove_provider(&lower).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => err_store(e),
    }
}

async fn create_nested_provider_key(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(req): Json<CreateNestedKeyRequest>,
) -> Response {
    let prov_row = match ensure_provider_row(&state, &name).await {
        Ok(r) => r,
        Err(resp) => return *resp,
    };
    if req.name.trim().is_empty() || req.api_key.trim().is_empty() {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: "name and api_key must be non-empty".into(),
        });
    }
    if let Err(e) = validate_weight(req.weight) {
        return error_response(&e);
    }
    let row = match state
        .stores
        .provider_keys
        .create_provider_key(NewProviderKey {
            provider: prov_row.name.clone(),
            name: req.name,
            api_key: req.api_key,
            base_url: req.base_url.filter(|s| !s.trim().is_empty()),
            models: req.models,
            weight: req.weight,
            extra_headers: req.extra_headers,
            enabled: req.enabled,
        })
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    match row_to_provider_key_spec(&row, &state.providers).await {
        Ok(spec) => {
            if let Err(e) = state.providers.upsert_key(spec).await {
                return error_response(&e);
            }
        }
        Err(e) => return error_response(&e),
    }
    let health = state
        .providers
        .list_health(Some(&prov_row.name))
        .await
        .into_iter()
        .find(|h| h.id == row.id.to_string());
    (
        StatusCode::CREATED,
        Json(row_to_provider_key_view(row, health)),
    )
        .into_response()
}

async fn update_nested_provider_key(
    State(state): State<AppState>,
    Path((_name, id)): Path<(String, Uuid)>,
    Json(update): Json<UpdateProviderKey>,
) -> Response {
    update_provider_key(State(state), Path(id), Json(update)).await
}

async fn delete_nested_provider_key(
    State(state): State<AppState>,
    Path((_name, id)): Path<(String, Uuid)>,
) -> Response {
    delete_provider_key(State(state), Path(id)).await
}

async fn reset_nested_provider_key_health(
    State(state): State<AppState>,
    Path((_name, id)): Path<(String, String)>,
) -> Response {
    reset_provider_key_health(State(state), Path(id)).await
}

// --- backward-compatible flat provider keys -----------------------------------

#[derive(Debug, Deserialize)]
struct CreateProviderKeyRequest {
    provider: String,
    name: String,
    api_key: String,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    models: Vec<String>,
    #[serde(default = "default_weight")]
    weight: f64,
    #[serde(default)]
    extra_headers: HashMap<String, String>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_weight() -> f64 {
    1.0
}

#[derive(Debug, Serialize)]
struct ProviderKeyView {
    id: Uuid,
    provider: String,
    name: String,
    key_masked: String,
    base_url: Option<String>,
    models: Vec<String>,
    weight: f64,
    extra_headers: HashMap<String, String>,
    enabled: bool,
    #[serde(with = "time::serde::rfc3339")]
    created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    updated_at: OffsetDateTime,
    #[serde(skip_serializing_if = "Option::is_none")]
    health: Option<KeyHealthSnapshot>,
}

fn row_to_provider_key_view(
    row: ProviderKeyRow,
    health: Option<KeyHealthSnapshot>,
) -> ProviderKeyView {
    ProviderKeyView {
        id: row.id,
        provider: row.provider,
        name: row.name,
        key_masked: mask_api_key(&row.api_key),
        base_url: row.base_url,
        models: row.models,
        weight: row.weight,
        extra_headers: row.extra_headers,
        enabled: row.enabled,
        created_at: row.created_at,
        updated_at: row.updated_at,
        health,
    }
}

pub async fn row_to_provider_key_spec(
    row: &ProviderKeyRow,
    registry: &ProviderRegistry,
) -> Result<ProviderKeySpec, unillm_core::CoreError> {
    let lower = row.provider.to_ascii_lowercase();
    let provider = match registry.provider_type(&lower).await {
        Some(p) => p,
        None => {
            parse_provider_str(&lower).ok_or_else(|| unillm_core::CoreError::InvalidRequest {
                message: format!("unknown provider '{}'", row.provider),
            })?
        }
    };
    validate_weight(row.weight)?;
    Ok(ProviderKeySpec {
        id: row.id.to_string(),
        name: row.name.clone(),
        provider_name: lower,
        provider,
        api_key: row.api_key.clone(),
        base_url: row.base_url.clone().filter(|s| !s.trim().is_empty()),
        models: row.models.clone(),
        weight: row.weight,
        extra_headers: row.extra_headers.clone(),
        enabled: row.enabled,
        source: "db".into(),
    })
}

async fn create_provider_key(
    State(state): State<AppState>,
    Json(req): Json<CreateProviderKeyRequest>,
) -> Response {
    let nested = CreateNestedKeyRequest {
        name: req.name,
        api_key: req.api_key,
        base_url: req.base_url,
        models: req.models,
        weight: req.weight,
        extra_headers: req.extra_headers,
        enabled: req.enabled,
    };
    create_nested_provider_key(State(state), Path(req.provider), Json(nested)).await
}

#[derive(Debug, Deserialize)]
struct ProviderQuery {
    provider: Option<String>,
}

async fn list_provider_keys(
    State(state): State<AppState>,
    Query(q): Query<ProviderQuery>,
) -> Response {
    let filter_name = q.provider.as_deref().map(|s| s.to_ascii_lowercase());
    let rows = match state
        .stores
        .provider_keys
        .list_provider_keys(filter_name.as_deref())
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    let health_list = state.providers.list_health(filter_name.as_deref()).await;
    let health_map: HashMap<String, KeyHealthSnapshot> = health_list
        .iter()
        .map(|h| (h.id.clone(), h.clone()))
        .collect();
    let db_ids: std::collections::HashSet<String> = rows.iter().map(|r| r.id.to_string()).collect();

    let db_views: Vec<ProviderKeyView> = rows
        .into_iter()
        .map(|r| {
            let h = health_map.get(&r.id.to_string()).cloned();
            row_to_provider_key_view(r, h)
        })
        .collect();
    let runtime_only: Vec<KeyHealthSnapshot> = health_list
        .into_iter()
        .filter(|h| !db_ids.contains(&h.id))
        .collect();

    ok_json(json!({
        "keys": db_views,
        "runtime_keys": runtime_only,
    }))
}

async fn update_provider_key(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(update): Json<UpdateProviderKey>,
) -> Response {
    if let Some(w) = update.weight
        && let Err(e) = validate_weight(w)
    {
        return error_response(&e);
    }
    let row = match state
        .stores
        .provider_keys
        .update_provider_key(id, update)
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    match row_to_provider_key_spec(&row, &state.providers).await {
        Ok(spec) => {
            if let Err(e) = state.providers.upsert_key(spec).await {
                return error_response(&e);
            }
        }
        Err(e) => return error_response(&e),
    }
    let health = state
        .providers
        .list_health(None)
        .await
        .into_iter()
        .find(|h| h.id == row.id.to_string());
    ok_json(row_to_provider_key_view(row, health))
}

async fn delete_provider_key(State(state): State<AppState>, Path(id): Path<Uuid>) -> Response {
    match state.stores.provider_keys.delete_provider_key(id).await {
        Ok(()) => {
            state.providers.remove_key_by_id(&id.to_string()).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => err_store(e),
    }
}

async fn reset_provider_key_health(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    if state.providers.reset_key_health(&id).await {
        ok_json(json!({ "id": id, "reset": true }))
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(
                json!({ "error": { "message": format!("provider key '{id}' not found in pool") } }),
            ),
        )
            .into_response()
    }
}

// --- plugins (proto/gRPC, agentgateway-inspired) ------------------------------

#[derive(Debug, Deserialize)]
struct UpsertPluginRequest {
    name: String,
    endpoint: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    priority: i32,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: i64,
    #[serde(default = "default_failure_mode")]
    failure_mode: String,
    #[serde(default = "default_plugin_scope")]
    scope: String,
    #[serde(default = "default_plugin_hooks")]
    hooks: Vec<String>,
    #[serde(default)]
    model_filter: Vec<String>,
    #[serde(default = "default_json_obj")]
    config: Value,
}

fn default_timeout_ms() -> i64 {
    5000
}

fn default_failure_mode() -> String {
    "fail_open".into()
}

fn default_plugin_scope() -> String {
    "global".into()
}

fn default_plugin_hooks() -> Vec<String> {
    vec!["on_request".into()]
}

fn default_json_obj() -> Value {
    json!({})
}

pub fn row_to_plugin_config(row: &PluginRow) -> Result<PluginConfig, unillm_core::CoreError> {
    let failure_mode = FailureMode::parse(&row.failure_mode).ok_or_else(|| {
        unillm_core::CoreError::InvalidRequest {
            message: format!("invalid failure_mode '{}'", row.failure_mode),
        }
    })?;
    let scope =
        PluginScope::parse(&row.scope).ok_or_else(|| unillm_core::CoreError::InvalidRequest {
            message: format!("invalid plugin scope '{}'", row.scope),
        })?;
    let mut hooks = Vec::with_capacity(row.hooks.len());
    for h in &row.hooks {
        let parsed =
            PluginHook::parse(h).ok_or_else(|| unillm_core::CoreError::InvalidRequest {
                message: format!("invalid plugin hook '{h}'"),
            })?;
        hooks.push(parsed);
    }
    Ok(PluginConfig {
        id: row.id.to_string(),
        name: row.name.clone(),
        endpoint: row.endpoint.clone(),
        enabled: row.enabled,
        priority: row.priority,
        timeout_ms: row.timeout_ms.max(1) as u64,
        failure_mode,
        scope,
        hooks,
        model_filter: row.model_filter.clone(),
        config: row.config.clone(),
    })
}

async fn upsert_plugin(
    State(state): State<AppState>,
    Json(req): Json<UpsertPluginRequest>,
) -> Response {
    if req.name.trim().is_empty() || req.endpoint.trim().is_empty() {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: "name and endpoint must be non-empty".into(),
        });
    }
    if req.timeout_ms <= 0 {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: "timeout_ms must be > 0".into(),
        });
    }
    if FailureMode::parse(&req.failure_mode).is_none() {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: format!("invalid failure_mode '{}'", req.failure_mode),
        });
    }
    if PluginScope::parse(&req.scope).is_none() {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: format!("invalid plugin scope '{}'", req.scope),
        });
    }
    for h in &req.hooks {
        if PluginHook::parse(h).is_none() {
            return error_response(&unillm_core::CoreError::InvalidRequest {
                message: format!("invalid plugin hook '{h}'"),
            });
        }
    }
    let row = match state
        .stores
        .plugins
        .upsert_plugin(NewPlugin {
            name: req.name,
            endpoint: req.endpoint,
            enabled: req.enabled,
            priority: req.priority,
            timeout_ms: req.timeout_ms,
            failure_mode: req.failure_mode.to_ascii_lowercase(),
            scope: req.scope.to_ascii_lowercase(),
            hooks: req.hooks,
            model_filter: req.model_filter,
            config: req.config,
        })
        .await
    {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    if let Ok(cfg) = row_to_plugin_config(&row) {
        state.plugin_manager.upsert_config(cfg).await;
        state.sync_plugins().await;
    }
    ok_json(row)
}

async fn list_plugins(State(state): State<AppState>) -> Response {
    match state.stores.plugins.list_plugins().await {
        Ok(rows) => ok_json(rows),
        Err(e) => err_store(e),
    }
}

/// Return the live ordered plugin configs loaded in memory (DB + env/file + native).
async fn list_runtime_plugins(State(state): State<AppState>) -> Response {
    let configs = state.plugin_manager.list_configs().await;
    ok_json(configs)
}

#[derive(Debug, Deserialize)]
struct PresetsQuery {
    base_url: Option<String>,
    model: Option<String>,
    wire_api: Option<String>,
}

/// Quick-connect presets: upstream provider presets plus rendered client configs (OpenCode, Codex
/// CLI, Command Code, DeepSeek, Claude Code, OpenAI SDK) populated with the active route aliases.
async fn list_presets(State(state): State<AppState>, Query(q): Query<PresetsQuery>) -> Response {
    let mut aliases: Vec<String> = match state.stores.routes.list_routes(None).await {
        Ok(rows) => rows
            .into_iter()
            .filter(|r| r.enabled)
            .map(|r| r.alias)
            .collect(),
        Err(e) => return err_store(e),
    };
    aliases.sort();
    aliases.dedup();
    if aliases.is_empty() {
        aliases.push("gpt-4o".into());
    }
    let model = q
        .model
        .filter(|m| !m.trim().is_empty())
        .unwrap_or_else(|| aliases[0].clone());
    let opts = crate::presets::ClientPresetOptions {
        proxy_url: q
            .base_url
            .filter(|u| !u.trim().is_empty())
            .unwrap_or_else(|| "http://127.0.0.1:8080".into()),
        api_key: None,
        model,
        models: aliases.clone(),
        wire_api: q.wire_api.filter(|w| !w.trim().is_empty()),
    };
    let client_presets = match crate::presets::render_all_client_presets(&opts) {
        Ok(list) => list,
        Err(message) => {
            return error_response(&unillm_core::CoreError::InvalidRequest { message });
        }
    };
    ok_json(json!({
        "provider_presets": crate::presets::provider_presets(),
        "client_presets": client_presets,
        "active_models": aliases,
    }))
}

/// Return plugin-provided upstream providers and custom native inbound routes.
async fn list_plugin_capabilities(State(state): State<AppState>) -> Response {
    let providers: Vec<_> = state
        .providers
        .list_providers()
        .await
        .into_iter()
        .filter(|p| {
            p.source == "plugin"
                || p.provider_type == "plugin"
                || p.provider_type.starts_with("plugin:")
        })
        .collect();
    let custom_routes = state.plugin_manager.list_custom_routes().await;
    ok_json(json!({
        "providers": providers,
        "custom_routes": custom_routes,
    }))
}

async fn update_plugin(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(mut update): Json<UpdatePlugin>,
) -> Response {
    if let Some(t) = update.timeout_ms
        && t <= 0
    {
        return error_response(&unillm_core::CoreError::InvalidRequest {
            message: "timeout_ms must be > 0".into(),
        });
    }
    if let Some(fm) = &mut update.failure_mode {
        if FailureMode::parse(fm).is_none() {
            return error_response(&unillm_core::CoreError::InvalidRequest {
                message: format!("invalid failure_mode '{fm}'"),
            });
        }
        *fm = fm.to_ascii_lowercase();
    }
    if let Some(scope) = &mut update.scope {
        if PluginScope::parse(scope).is_none() {
            return error_response(&unillm_core::CoreError::InvalidRequest {
                message: format!("invalid plugin scope '{scope}'"),
            });
        }
        *scope = scope.to_ascii_lowercase();
    }
    if let Some(hooks) = &update.hooks {
        for h in hooks {
            if PluginHook::parse(h).is_none() {
                return error_response(&unillm_core::CoreError::InvalidRequest {
                    message: format!("invalid plugin hook '{h}'"),
                });
            }
        }
    }
    let row = match state.stores.plugins.update_plugin(id, update).await {
        Ok(r) => r,
        Err(e) => return err_store(e),
    };
    if let Ok(cfg) = row_to_plugin_config(&row) {
        state.plugin_manager.upsert_config(cfg).await;
        state.sync_plugins().await;
    }
    ok_json(row)
}

async fn delete_plugin(State(state): State<AppState>, Path(id): Path<Uuid>) -> Response {
    match state.stores.plugins.delete_plugin(id).await {
        Ok(()) => {
            state.plugin_manager.remove_by_id(&id.to_string()).await;
            state.sync_plugins().await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => err_store(e),
    }
}

// --- metrics config & live summary -------------------------------------------

async fn get_metrics_config(State(state): State<AppState>) -> Response {
    ok_json(state.metrics.config())
}

async fn update_metrics_config(
    State(state): State<AppState>,
    Json(update): Json<crate::metrics::UpdateMetricsConfig>,
) -> Response {
    ok_json(state.metrics.update_config(update))
}

async fn metrics_summary(State(state): State<AppState>) -> Response {
    ok_json(state.metrics.summary())
}

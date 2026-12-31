//! Domain types for the config tables (`DESIGN.md` §11.3).
//!
//! These are storage-level types (provider is a `String`, the snake_case serialization of
//! `unillm_core::ProviderId`); the proxy converts to/from the core `ProviderId` at its boundary.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::OffsetDateTime;
use uuid::Uuid;

/// A fallback target in a route's chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FallbackTarget {
    pub provider: String,
    pub native_model: String,
}

/// A virtual API key row (`DESIGN.md` §11.3 `virtual_keys`). The secret is never stored — only the
/// `key_hash` (computed by the caller, M4.2: SHA-256 + pepper) and `key_prefix` for display/lookup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VirtualKey {
    pub id: Uuid,
    pub key_hash: String,
    pub key_prefix: String,
    pub tenant_id: Uuid,
    pub scopes: Vec<String>,
    pub model_allowlist: Option<Vec<String>>,
    pub budget_daily_tokens: Option<i64>,
    pub rpm: Option<i32>,
    pub tpm: Option<i64>,
    pub max_concurrency: Option<i32>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub expires_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub revoked_at: Option<OffsetDateTime>,
}

impl VirtualKey {
    /// Whether this key is currently usable: not revoked and not past expiry (`DESIGN.md` §13.1).
    pub fn is_active(&self, now: OffsetDateTime) -> bool {
        self.revoked_at.is_none() && self.expires_at.is_none_or(|e| e > now)
    }
}

/// Input for creating a virtual key. The caller supplies `key_hash`/`key_prefix` (derived from the
/// raw secret); the store assigns `id` and `created_at`.
#[derive(Debug, Clone)]
pub struct NewVirtualKey {
    pub key_hash: String,
    pub key_prefix: String,
    pub tenant_id: Uuid,
    pub scopes: Vec<String>,
    pub model_allowlist: Option<Vec<String>>,
    pub budget_daily_tokens: Option<i64>,
    pub rpm: Option<i32>,
    pub tpm: Option<i64>,
    pub max_concurrency: Option<i32>,
    pub expires_at: Option<OffsetDateTime>,
}

/// A partial update to a virtual key (`DESIGN.md` §10.6 `PATCH /admin/keys/:id`). Each field is
/// applied only when `Some`; `None` leaves the column unchanged. `revoked = Some(true)` marks the
/// key revoked (`Some(false)` clears it).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateKey {
    #[serde(default)]
    pub scopes: Option<Vec<String>>,
    #[serde(default)]
    pub model_allowlist: Option<Vec<String>>,
    #[serde(default)]
    pub budget_daily_tokens: Option<i64>,
    #[serde(default)]
    pub rpm: Option<i32>,
    #[serde(default)]
    pub tpm: Option<i64>,
    #[serde(default)]
    pub max_concurrency: Option<i32>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub expires_at: Option<OffsetDateTime>,
    #[serde(default)]
    pub revoked: Option<bool>,
}

/// A model-catalog row (`DESIGN.md` §11.3 `models`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelRow {
    pub id: Uuid,
    pub provider: String,
    pub native_model: String,
    pub display_name: String,
    pub context_window: Option<i32>,
    pub max_output: Option<i32>,
    pub price_in: Option<f64>,
    pub price_out: Option<f64>,
    pub price_cache_read: Option<f64>,
    pub enabled: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
}

/// Input for upserting a model. The store assigns `id`/`created_at`.
#[derive(Debug, Clone)]
pub struct NewModel {
    pub provider: String,
    pub native_model: String,
    pub display_name: String,
    pub context_window: Option<i32>,
    pub max_output: Option<i32>,
    pub price_in: Option<f64>,
    pub price_out: Option<f64>,
    pub price_cache_read: Option<f64>,
    pub enabled: bool,
}

/// A routing rule (`DESIGN.md` §11.3 `routes`). `tenant_id` `None` = global default.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteRow {
    pub alias: String,
    pub tenant_id: Option<Uuid>,
    pub provider: String,
    pub native_model: String,
    pub fallback: Vec<FallbackTarget>,
    #[serde(default)]
    pub plugins: Vec<String>,
    pub priority: i32,
    pub enabled: bool,
}

/// Input for upserting a route.
#[derive(Debug, Clone)]
pub struct NewRoute {
    pub alias: String,
    pub tenant_id: Option<Uuid>,
    pub provider: String,
    pub native_model: String,
    pub fallback: Vec<FallbackTarget>,
    pub plugins: Vec<String>,
    pub priority: i32,
    pub enabled: bool,
}

/// A request-log row (`DESIGN.md` §11.3 `request_logs`). Per §16 PII hygiene, **no request or
/// response bodies are stored** — only metadata + sizes; token usage lives in the associated
/// `usage` row (written via [`NewUsage`]). Logging happens only for authenticated data-plane
/// requests (after §10.3 step 1).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestLog {
    pub id: Uuid,
    pub request_id: String,
    pub virtual_key_id: Uuid,
    pub tenant_id: Uuid,
    pub provider: String,
    pub model: String,
    pub inbound_format: String,
    pub outbound_format: String,
    /// HTTP status returned to the client.
    pub status: i16,
    /// `false` until the exact-hash cache lands (M5).
    pub cached: bool,
    pub latency_ms: Option<i32>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
}

/// Input for inserting a request log. The store assigns `id`/`created_at`.
#[derive(Debug, Clone)]
pub struct NewRequestLog {
    pub request_id: String,
    pub virtual_key_id: Uuid,
    pub tenant_id: Uuid,
    pub provider: String,
    pub model: String,
    pub inbound_format: String,
    pub outbound_format: String,
    pub status: i16,
    /// `true` when the response was served from the exact-hash cache (M5) rather than the upstream.
    pub cached: bool,
    pub latency_ms: Option<i32>,
}

/// Actual token usage to record alongside a request log (`DESIGN.md` §13.5).
#[derive(Debug, Clone, Copy, Default)]
pub struct NewUsage {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read: i64,
    pub cache_creation: i64,
    pub cost_usd: Option<f64>,
}

/// A first-class upstream Provider row (`providers`, 1 Provider -> N Keys).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderRow {
    pub id: Uuid,
    pub name: String,
    pub provider_type: String,
    pub base_url: String,
    pub default_headers: HashMap<String, String>,
    pub timeout_secs: Option<i32>,
    pub max_retries: i32,
    #[serde(default)]
    pub plugins: Vec<String>,
    pub enabled: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

/// Input for upserting a provider row (by unique `name`).
#[derive(Debug, Clone)]
pub struct NewProvider {
    pub name: String,
    pub provider_type: String,
    pub base_url: String,
    pub default_headers: HashMap<String, String>,
    pub timeout_secs: Option<i32>,
    pub max_retries: i32,
    pub plugins: Vec<String>,
    pub enabled: bool,
}

/// Partial update for a provider row (`PATCH /admin/providers/:name`).
fn deserialize_double_option<'de, T, D>(de: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Deserialize::deserialize(de).map(Some)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateProvider {
    #[serde(default)]
    pub provider_type: Option<String>,
    #[serde(default)]
    pub base_url: Option<String>,
    #[serde(default)]
    pub default_headers: Option<HashMap<String, String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub timeout_secs: Option<Option<i32>>,
    #[serde(default)]
    pub max_retries: Option<i32>,
    #[serde(default)]
    pub plugins: Option<Vec<String>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// A weighted upstream provider API key row (`provider_keys`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderKeyRow {
    pub id: Uuid,
    pub provider: String,
    pub name: String,
    pub api_key: String,
    pub base_url: Option<String>,
    pub models: Vec<String>,
    pub weight: f64,
    pub extra_headers: HashMap<String, String>,
    pub enabled: bool,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

/// Input for creating a provider key row.
#[derive(Debug, Clone)]
pub struct NewProviderKey {
    pub provider: String,
    pub name: String,
    pub api_key: String,
    pub base_url: Option<String>,
    pub models: Vec<String>,
    pub weight: f64,
    pub extra_headers: HashMap<String, String>,
    pub enabled: bool,
}

/// Partial update for a provider key row (`PATCH /admin/provider-keys/:id`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateProviderKey {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub base_url: Option<String>,
    #[serde(default)]
    pub models: Option<Vec<String>>,
    #[serde(default)]
    pub weight: Option<f64>,
    #[serde(default)]
    pub extra_headers: Option<HashMap<String, String>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// A registered gRPC/proto plugin row (`plugins`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginRow {
    pub id: Uuid,
    pub name: String,
    pub endpoint: String,
    pub enabled: bool,
    pub priority: i32,
    pub timeout_ms: i64,
    pub failure_mode: String,
    pub scope: String,
    pub hooks: Vec<String>,
    pub model_filter: Vec<String>,
    pub config: Value,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

/// Input for upserting a plugin row (by `name`).
#[derive(Debug, Clone)]
pub struct NewPlugin {
    pub name: String,
    pub endpoint: String,
    pub enabled: bool,
    pub priority: i32,
    pub timeout_ms: i64,
    pub failure_mode: String,
    pub scope: String,
    pub hooks: Vec<String>,
    pub model_filter: Vec<String>,
    pub config: Value,
}

/// Partial update for a plugin row (`PATCH /admin/plugins/:id`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdatePlugin {
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
    #[serde(default)]
    pub failure_mode: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub hooks: Option<Vec<String>>,
    #[serde(default)]
    pub model_filter: Option<Vec<String>>,
    #[serde(default)]
    pub config: Option<Value>,
}

/// Aggregation dimension for usage analytics (`DESIGN.md` §13.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupBy {
    /// Group by virtual key.
    Key,
    /// Group by requested model.
    Model,
    /// Group by upstream provider.
    Provider,
    /// Group by calendar day (UTC).
    Day,
}

impl GroupBy {
    /// Parse the `group_by` query-param value (`key`/`model`/`provider`/`day`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "key" => Some(Self::Key),
            "model" => Some(Self::Model),
            "provider" => Some(Self::Provider),
            "day" => Some(Self::Day),
            _ => None,
        }
    }
}

/// One row of an aggregated usage query (`DESIGN.md` §13.5). `key` is the grouping value
/// (`virtual_key_id` / `model` / `provider` / `day`, ISO date); `None` for an ungrouped total.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageBucket {
    pub key: Option<String>,
    pub requests: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read: i64,
    pub cache_creation: i64,
    pub cost_usd: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_provider_timeout_secs_double_option() {
        let omitted: UpdateProvider = serde_json::from_str("{}").unwrap();
        assert_eq!(omitted.timeout_secs, None);

        let cleared: UpdateProvider = serde_json::from_str(r#"{"timeout_secs":null}"#).unwrap();
        assert_eq!(cleared.timeout_secs, Some(None));

        let set: UpdateProvider = serde_json::from_str(r#"{"timeout_secs":30}"#).unwrap();
        assert_eq!(set.timeout_secs, Some(Some(30)));
    }

    #[test]
    fn group_by_parse_all_dims_and_case_insensitive() {
        assert_eq!(GroupBy::parse("key"), Some(GroupBy::Key));
        assert_eq!(GroupBy::parse("model"), Some(GroupBy::Model));
        assert_eq!(GroupBy::parse("provider"), Some(GroupBy::Provider));
        assert_eq!(GroupBy::parse("day"), Some(GroupBy::Day));
        // case-insensitive
        assert_eq!(GroupBy::parse("KEY"), Some(GroupBy::Key));
        assert_eq!(GroupBy::parse("Provider"), Some(GroupBy::Provider));
        // invalid
        assert_eq!(GroupBy::parse("nonsense"), None);
        assert_eq!(GroupBy::parse(""), None);
    }

    /// A `VirtualKey` with only the lifecycle fields populated (what `is_active` reads).
    fn vk(revoked_at: Option<OffsetDateTime>, expires_at: Option<OffsetDateTime>) -> VirtualKey {
        VirtualKey {
            id: Uuid::new_v4(),
            key_hash: "h".into(),
            key_prefix: "p".into(),
            tenant_id: Uuid::new_v4(),
            scopes: vec![],
            model_allowlist: None,
            budget_daily_tokens: None,
            rpm: None,
            tpm: None,
            max_concurrency: None,
            created_at: OffsetDateTime::now_utc(),
            expires_at,
            revoked_at,
        }
    }

    #[test]
    fn is_active_revoked_or_expired() {
        let now = OffsetDateTime::now_utc();
        assert!(vk(None, None).is_active(now)); // fresh key
        assert!(vk(None, Some(now + time::Duration::hours(1))).is_active(now)); // future expiry
        assert!(!vk(Some(now), None).is_active(now)); // revoked
        assert!(!vk(None, Some(now - time::Duration::seconds(1))).is_active(now)); // expired
    }
}

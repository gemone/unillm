//! Two-level Provider -> Keys pool with Bifrost-inspired weighted selection, error-classified
//! failover, and per-key circuit breakers.
//!
//! Hierarchy:
//! - **Provider** ([`ProviderSpec`]): owns unique `name`, protocol `provider_type`, shared
//!   `base_url`, `default_headers`, `timeout_secs`, `max_retries`, and `enabled`.
//! - **Key** ([`ProviderKeySpec`]): belongs to a parent Provider, inherits its `base_url` and
//!   `default_headers` unless individually overridden, and carries `weight`, `models`, `enabled`,
//!   and its own runtime circuit breaker state.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::stream::{BoxStream, StreamExt};
use serde::Serialize;
use tokio::sync::RwLock;

use unillm_core::ir::{ModelRef, Request as CanonicalRequest, Response as CanonicalResponse};
use unillm_core::retry::{ErrorClass, classify_error};
use unillm_core::stream::StreamEvent;
use unillm_core::{Client as CoreClient, CoreError, ProviderConfig, ProviderId};
use unillm_plugin::{PluginManager, pattern_matches};
use unillm_storage::mask_api_key;

use crate::plugin_provider::{execute_plugin_create, execute_plugin_stream};
use crate::route::RouteTarget;

/// Backend execution kind for a Provider: built-in dialect client or external/native plugin adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderBackendKind {
    Builtin(ProviderId),
    /// Plugin identifier or name: `Some(name)` for `"plugin:<name>"`, or `None` for generic
    /// `"plugin"` (resolves the first enabled attached plugin with the `provider` hook).
    Plugin(Option<String>),
}

impl ProviderBackendKind {
    pub fn parse(raw: &str) -> Option<Self> {
        let lower = raw.trim().to_ascii_lowercase();
        if lower == "plugin" {
            return Some(Self::Plugin(None));
        }
        if let Some(rest) = lower.strip_prefix("plugin:") {
            let plugin_ref = rest.trim();
            if plugin_ref.is_empty() {
                return None;
            }
            return Some(Self::Plugin(Some(plugin_ref.to_string())));
        }
        match lower.as_str() {
            "openai" => Some(Self::Builtin(ProviderId::Openai)),
            "anthropic" => Some(Self::Builtin(ProviderId::Anthropic)),
            "openrouter" => Some(Self::Builtin(ProviderId::Openrouter)),
            "deepseek" => Some(Self::Builtin(ProviderId::Deepseek)),
            _ => None,
        }
    }

    pub fn as_str(&self) -> String {
        match self {
            Self::Builtin(p) => provider_snake(*p).to_string(),
            Self::Plugin(Some(name)) => format!("plugin:{name}"),
            Self::Plugin(None) => "plugin".to_string(),
        }
    }

    /// Fallback `ProviderId` used for logging/route canonical metadata.
    pub fn protocol_hint(&self) -> ProviderId {
        match self {
            Self::Builtin(p) => *p,
            Self::Plugin(_) => ProviderId::Openai,
        }
    }

    pub fn plugin_ref(&self) -> Option<&str> {
        match self {
            Self::Plugin(Some(name)) => Some(name.as_str()),
            Self::Plugin(None) | Self::Builtin(_) => None,
        }
    }
}

/// Consecutive transient failures required to open a key's circuit breaker.
const TRANSIENT_CIRCUIT_THRESHOLD: u32 = 5;

/// Validate that a key weight is finite and non-negative.
pub fn validate_weight(weight: f64) -> Result<(), CoreError> {
    if !weight.is_finite() || weight < 0.0 {
        return Err(CoreError::InvalidRequest {
            message: format!("provider key weight must be a finite number >= 0, got {weight}"),
        });
    }
    Ok(())
}

/// First-class upstream Provider configuration (`1 Provider -> N Keys`).
#[derive(Debug, Clone)]
pub struct ProviderSpec {
    /// Unique lowercased name (e.g. `"openai"`, `"anthropic"`, `"macmini-qwen"`, `"corp-llm"`).
    pub name: String,
    /// Wire protocol / backend kind (built-in dialect or `"plugin:<name>"`).
    pub provider_type: ProviderBackendKind,
    /// Shared upstream base URL inherited by child keys without a key-level override.
    pub base_url: String,
    /// Shared default headers merged into every child key's client.
    pub default_headers: HashMap<String, String>,
    /// Optional request timeout (seconds) applied to child key clients.
    pub timeout_secs: Option<u64>,
    /// Max transient (5xx / network) retries per key before rotating/falling back.
    pub max_retries: u32,
    /// Ordered plugin IDs or names attached to this provider (scoped middleware and/or backend).
    pub plugins: Vec<String>,
    /// Disabling the provider stops all traffic to its child keys and triggers route fallback.
    pub enabled: bool,
    /// When `false` (for plugin providers), requests may run with 0 keys in the pool.
    pub requires_api_key: bool,
    /// Origin label (`"db"`, `"env"`, `"file"`, `"plugin"`, `"client"`).
    pub source: String,
}

impl ProviderSpec {
    /// Build a default spec for a built-in provider name.
    pub fn default_for(provider_type: ProviderId) -> Self {
        Self {
            name: provider_snake(provider_type).to_string(),
            provider_type: ProviderBackendKind::Builtin(provider_type),
            base_url: unillm_core::default_base_url(provider_type).to_string(),
            default_headers: HashMap::new(),
            timeout_secs: None,
            max_retries: 2,
            plugins: Vec::new(),
            enabled: true,
            requires_api_key: true,
            source: "builtin".into(),
        }
    }
}

/// Configuration for a single upstream API key inside a parent Provider pool.
#[derive(Debug, Clone)]
pub struct ProviderKeySpec {
    pub id: String,
    pub name: String,
    /// Parent provider's name (lowercased). Defaults to `provider_snake(provider)` if empty.
    pub provider_name: String,
    /// Protocol type (matches parent provider's `provider_type`).
    pub provider: ProviderId,
    pub api_key: String,
    /// Optional key-level override; `None` (or empty) inherits the parent provider's `base_url`.
    pub base_url: Option<String>,
    /// Empty or `["*"]` matches all models; supports trailing `"*"` prefix matching.
    pub models: Vec<String>,
    pub weight: f64,
    pub extra_headers: HashMap<String, String>,
    pub enabled: bool,
    /// Origin label (`"env"`, `"file"`, `"db"`, `"client"`).
    pub source: String,
}

impl ProviderKeySpec {
    pub fn matches_model(&self, native_model: &str) -> bool {
        pattern_matches(&self.models, native_model)
    }

    pub fn effective_provider_name(&self) -> String {
        if self.provider_name.trim().is_empty() {
            provider_snake(self.provider).to_string()
        } else {
            self.provider_name.to_ascii_lowercase()
        }
    }
}

/// Cooldown and transient retry tuning for provider key pools.
#[derive(Debug, Clone, Copy)]
pub struct CooldownConfig {
    pub rate_limit_cooldown: Duration,
    pub auth_failure_cooldown: Duration,
    pub max_transient_retries: u32,
    pub retry_base_delay: Duration,
}

impl Default for CooldownConfig {
    fn default() -> Self {
        Self {
            rate_limit_cooldown: Duration::from_secs(30),
            auth_failure_cooldown: Duration::from_secs(300),
            max_transient_retries: 2,
            retry_base_delay: Duration::from_millis(250),
        }
    }
}

#[derive(Debug, Clone)]
enum CircuitState {
    Closed,
    Open { until: Instant },
    HalfOpen,
}

#[derive(Debug, Clone)]
struct KeyState {
    circuit: CircuitState,
    consecutive_failures: u32,
    total_requests: u64,
    total_failures: u64,
    last_error: Option<String>,
}

impl Default for KeyState {
    fn default() -> Self {
        Self {
            circuit: CircuitState::Closed,
            consecutive_failures: 0,
            total_requests: 0,
            total_failures: 0,
            last_error: None,
        }
    }
}

impl KeyState {
    fn is_eligible(&mut self, now: Instant) -> bool {
        match self.circuit {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open { until } => {
                if now >= until {
                    self.circuit = CircuitState::HalfOpen;
                    true
                } else {
                    false
                }
            }
        }
    }

    fn record_success(&mut self) {
        self.circuit = CircuitState::Closed;
        self.consecutive_failures = 0;
        self.total_requests += 1;
        self.last_error = None;
    }

    fn record_key_failure(
        &mut self,
        err: &CoreError,
        retry_after: Option<Duration>,
        cfg: &CooldownConfig,
        now: Instant,
    ) {
        let cooldown = match err {
            CoreError::Unauthorized { .. } => cfg.auth_failure_cooldown,
            _ => retry_after.unwrap_or(cfg.rate_limit_cooldown),
        };
        self.circuit = CircuitState::Open {
            until: now + cooldown,
        };
        self.consecutive_failures += 1;
        self.total_requests += 1;
        self.total_failures += 1;
        self.last_error = Some(err.to_string());
    }

    fn record_transient_failure(&mut self, err: &CoreError, cfg: &CooldownConfig, now: Instant) {
        self.consecutive_failures += 1;
        self.total_requests += 1;
        self.total_failures += 1;
        self.last_error = Some(err.to_string());
        if self.consecutive_failures >= TRANSIENT_CIRCUIT_THRESHOLD {
            self.circuit = CircuitState::Open {
                until: now + cfg.rate_limit_cooldown,
            };
        }
    }

    fn reset(&mut self) {
        self.circuit = CircuitState::Closed;
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    fn circuit_label(&self, now: Instant) -> (&'static str, Option<u64>) {
        match self.circuit {
            CircuitState::Closed => ("closed", None),
            CircuitState::HalfOpen => ("half_open", None),
            CircuitState::Open { until } => {
                if now >= until {
                    ("half_open", None)
                } else {
                    ("open", Some((until - now).as_secs()))
                }
            }
        }
    }
}

/// Safe, secret-masked snapshot of a provider key and its runtime circuit state.
#[derive(Debug, Clone, Serialize)]
pub struct KeyHealthSnapshot {
    pub id: String,
    pub provider: String,
    pub provider_type: String,
    pub name: String,
    pub key_masked: String,
    pub base_url: String,
    pub base_url_override: Option<String>,
    pub models: Vec<String>,
    pub weight: f64,
    pub enabled: bool,
    pub source: String,
    pub circuit_state: &'static str,
    pub cooldown_remaining_secs: Option<u64>,
    pub consecutive_failures: u32,
    pub total_requests: u64,
    pub total_failures: u64,
    pub last_error: Option<String>,
}

/// Safe snapshot of a parent Provider and its nested keys.
#[derive(Debug, Clone, Serialize)]
pub struct ProviderSnapshot {
    pub name: String,
    pub provider_type: String,
    pub base_url: String,
    pub default_headers: HashMap<String, String>,
    pub timeout_secs: Option<u64>,
    pub max_retries: u32,
    pub plugins: Vec<String>,
    pub enabled: bool,
    pub source: String,
    pub keys: Vec<KeyHealthSnapshot>,
}

/// Result of executing a request against a selected key in a provider pool.
pub struct KeyExecutionResult<T> {
    pub value: T,
    pub key_id: String,
    pub key_name: String,
    pub rotations: u32,
    pub response_headers: HashMap<String, String>,
}

fn build_client(
    parent: &ProviderSpec,
    spec: &ProviderKeySpec,
) -> Result<Option<Arc<CoreClient>>, CoreError> {
    validate_weight(spec.weight)?;
    let ProviderBackendKind::Builtin(pid) = parent.provider_type else {
        return Ok(None);
    };
    let mut pc = ProviderConfig::new(pid, &spec.api_key);
    let effective_base = spec
        .base_url
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&parent.base_url);
    pc.base_url = effective_base.to_string();
    for (k, v) in &parent.default_headers {
        pc.default_headers.insert(k.clone(), v.clone());
    }
    for (k, v) in &spec.extra_headers {
        pc.default_headers.insert(k.clone(), v.clone());
    }
    if let Some(secs) = parent.timeout_secs {
        pc.request_timeout = Some(Duration::from_secs(secs));
    }
    Ok(Some(Arc::new(CoreClient::new(pc)?)))
}

struct PooledKey {
    spec: ProviderKeySpec,
    effective_base_url: String,
    merged_headers: HashMap<String, String>,
    client: Option<Arc<CoreClient>>,
    state: KeyState,
}

impl PooledKey {
    fn from_spec(parent: &ProviderSpec, mut spec: ProviderKeySpec) -> Result<Self, CoreError> {
        spec.provider_name = parent.name.clone();
        spec.provider = parent.provider_type.protocol_hint();
        let effective_base_url = spec
            .base_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&parent.base_url)
            .to_string();
        let mut merged_headers = parent.default_headers.clone();
        merged_headers.extend(spec.extra_headers.clone());
        let client = build_client(parent, &spec)?;
        Ok(Self {
            spec,
            effective_base_url,
            merged_headers,
            client,
            state: KeyState::default(),
        })
    }

    fn rebuild(&mut self, parent: &ProviderSpec) -> Result<(), CoreError> {
        if self.spec.source == "client" {
            return Ok(());
        }
        self.spec.provider_name = parent.name.clone();
        self.spec.provider = parent.provider_type.protocol_hint();
        self.effective_base_url = self
            .spec
            .base_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&parent.base_url)
            .to_string();
        let mut merged_headers = parent.default_headers.clone();
        merged_headers.extend(self.spec.extra_headers.clone());
        self.merged_headers = merged_headers;
        self.client = build_client(parent, &self.spec)?;
        Ok(())
    }

    fn from_client(provider: ProviderId, client: Arc<CoreClient>) -> Self {
        let pname = provider_snake(provider).to_string();
        let base_url = unillm_core::default_base_url(provider).to_string();
        Self {
            spec: ProviderKeySpec {
                id: format!("client-{pname}"),
                name: "default".into(),
                provider_name: pname,
                provider,
                api_key: String::new(),
                base_url: None,
                models: vec![],
                weight: 1.0,
                extra_headers: HashMap::new(),
                enabled: true,
                source: "client".into(),
            },
            effective_base_url: base_url,
            merged_headers: HashMap::new(),
            client: Some(client),
            state: KeyState::default(),
        }
    }

    fn snapshot(&self, parent: &ProviderSpec, now: Instant) -> KeyHealthSnapshot {
        let (circuit_state, cooldown_remaining_secs) = self.state.circuit_label(now);
        let key_masked = if self.spec.api_key.is_empty() {
            "****".into()
        } else {
            mask_api_key(&self.spec.api_key)
        };
        KeyHealthSnapshot {
            id: self.spec.id.clone(),
            provider: parent.name.clone(),
            provider_type: parent.provider_type.as_str(),
            name: self.spec.name.clone(),
            key_masked,
            base_url: self.effective_base_url.clone(),
            base_url_override: self.spec.base_url.clone(),
            models: self.spec.models.clone(),
            weight: self.spec.weight,
            enabled: self.spec.enabled,
            source: self.spec.source.clone(),
            circuit_state,
            cooldown_remaining_secs,
            consecutive_failures: self.state.consecutive_failures,
            total_requests: self.state.total_requests,
            total_failures: self.state.total_failures,
            last_error: self.state.last_error.clone(),
        }
    }
}

fn next_unit_f64() -> f64 {
    static STATE: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);
    let mut z = STATE.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z = z ^ (z >> 31);
    ((z >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
}

struct ProviderPool {
    spec: ProviderSpec,
    keys: Vec<PooledKey>,
}

enum PickOutcome {
    Selected {
        key_id: String,
        key_name: String,
        base_url: String,
        api_key: String,
        merged_headers: HashMap<String, String>,
        client: Option<Arc<CoreClient>>,
    },
    AllCooledDown,
    NoMatchingKey,
}

impl ProviderPool {
    fn select_with_roll(
        &mut self,
        native_model: &str,
        tried: &HashSet<String>,
        preferred_key: Option<&str>,
        now: Instant,
        roll: f64,
    ) -> PickOutcome {
        let mut any_matching = false;

        if let Some(pref) = preferred_key {
            for k in &mut self.keys {
                if k.spec.enabled
                    && k.spec.matches_model(native_model)
                    && !tried.contains(&k.spec.id)
                    && (k.spec.id == pref || k.spec.name == pref)
                {
                    any_matching = true;
                    if k.state.is_eligible(now) {
                        return PickOutcome::Selected {
                            key_id: k.spec.id.clone(),
                            key_name: k.spec.name.clone(),
                            base_url: k.effective_base_url.clone(),
                            api_key: k.spec.api_key.clone(),
                            merged_headers: k.merged_headers.clone(),
                            client: k.client.clone(),
                        };
                    }
                }
            }
        }

        let mut positive: Vec<(usize, f64)> = Vec::new();
        let mut zero: Vec<usize> = Vec::new();

        for (idx, k) in self.keys.iter_mut().enumerate() {
            if !k.spec.enabled || !k.spec.matches_model(native_model) {
                continue;
            }
            any_matching = true;
            if tried.contains(&k.spec.id) || !k.state.is_eligible(now) {
                continue;
            }
            if k.spec.weight > 0.0 {
                positive.push((idx, k.spec.weight));
            } else {
                zero.push(idx);
            }
        }

        let chosen_idx = if !positive.is_empty() {
            let total: f64 = positive.iter().map(|(_, w)| *w).sum();
            let target = roll.clamp(0.0, 0.999_999_999_999) * total;
            let mut acc = 0.0;
            let mut pick = positive.last().unwrap().0;
            for (idx, w) in &positive {
                acc += *w;
                if target < acc {
                    pick = *idx;
                    break;
                }
            }
            pick
        } else if !zero.is_empty() {
            let pos = (roll.clamp(0.0, 0.999_999_999_999) * zero.len() as f64) as usize;
            zero[pos.min(zero.len() - 1)]
        } else {
            return if any_matching {
                PickOutcome::AllCooledDown
            } else {
                PickOutcome::NoMatchingKey
            };
        };

        let k = &self.keys[chosen_idx];
        PickOutcome::Selected {
            key_id: k.spec.id.clone(),
            key_name: k.spec.name.clone(),
            base_url: k.effective_base_url.clone(),
            api_key: k.spec.api_key.clone(),
            merged_headers: k.merged_headers.clone(),
            client: k.client.clone(),
        }
    }

    fn has_untried_different_base_url(
        &self,
        native_model: &str,
        tried: &HashSet<String>,
        failed_base_url: &str,
    ) -> bool {
        self.keys.iter().any(|k| {
            k.spec.enabled
                && k.spec.matches_model(native_model)
                && !tried.contains(&k.spec.id)
                && k.effective_base_url != failed_base_url
        })
    }

    fn find_mut(&mut self, id: &str) -> Option<&mut PooledKey> {
        self.keys.iter_mut().find(|k| k.spec.id == id)
    }

    fn snapshot(&self, now: Instant) -> ProviderSnapshot {
        ProviderSnapshot {
            name: self.spec.name.clone(),
            provider_type: self.spec.provider_type.as_str(),
            base_url: self.spec.base_url.clone(),
            default_headers: self.spec.default_headers.clone(),
            timeout_secs: self.spec.timeout_secs,
            max_retries: self.spec.max_retries,
            plugins: self.spec.plugins.clone(),
            enabled: self.spec.enabled,
            source: self.spec.source.clone(),
            keys: self
                .keys
                .iter()
                .map(|k| k.snapshot(&self.spec, now))
                .collect(),
        }
    }
}

fn build_plugin_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(300))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

/// Thread-safe registry of first-class Providers, each owning a weighted multi-key pool.
#[derive(Clone)]
pub struct ProviderRegistry {
    pools: Arc<RwLock<HashMap<String, ProviderPool>>>,
    cooldown: CooldownConfig,
    plugin_manager: Arc<RwLock<Option<Arc<PluginManager>>>>,
    discovered_requires_key: Arc<RwLock<HashMap<String, bool>>>,
    http: reqwest::Client,
}

impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new(CooldownConfig::default())
    }
}

impl ProviderRegistry {
    pub fn new(cooldown: CooldownConfig) -> Self {
        Self {
            pools: Arc::new(RwLock::new(HashMap::new())),
            cooldown,
            plugin_manager: Arc::new(RwLock::new(None)),
            discovered_requires_key: Arc::new(RwLock::new(HashMap::new())),
            http: build_plugin_http_client(),
        }
    }

    pub fn with_plugins(cooldown: CooldownConfig, plugin_manager: Arc<PluginManager>) -> Self {
        Self {
            pools: Arc::new(RwLock::new(HashMap::new())),
            cooldown,
            plugin_manager: Arc::new(RwLock::new(Some(plugin_manager))),
            discovered_requires_key: Arc::new(RwLock::new(HashMap::new())),
            http: build_plugin_http_client(),
        }
    }

    pub async fn set_plugin_manager(&self, plugin_manager: Arc<PluginManager>) {
        *self.plugin_manager.write().await = Some(plugin_manager);
    }

    /// Returns whether a discovered plugin provider declared `requires_api_key = true`.
    pub async fn plugin_requires_api_key(&self, provider_name: &str) -> bool {
        *self
            .discovered_requires_key
            .read()
            .await
            .get(&provider_name.to_ascii_lowercase())
            .unwrap_or(&false)
    }

    /// Discover providers declared by enabled plugins with the `provider` hook, registering them
    /// with `source: "plugin"` without overwriting DB/env/file providers of the same name.
    pub async fn sync_plugin_providers(&self) {
        let Some(pm) = self.plugin_manager.read().await.clone() else {
            return;
        };
        let discovered = pm.discover_plugin_providers().await;
        let mut active_names = HashSet::new();
        let mut req_key_map = HashMap::new();
        let mut pools = self.pools.write().await;
        for (pcfg, spec) in discovered {
            let name = spec.name.trim().to_ascii_lowercase();
            active_names.insert(name.clone());
            req_key_map.insert(name.clone(), spec.requires_api_key);
            if let Some(existing) = pools.get_mut(&name)
                && existing.spec.source != "plugin"
            {
                if matches!(existing.spec.provider_type, ProviderBackendKind::Plugin(_)) {
                    existing.spec.requires_api_key = spec.requires_api_key;
                }
                continue;
            }
            let existing_plugins = pools
                .get(&name)
                .map(|p| p.spec.plugins.clone())
                .unwrap_or_default();
            let pspec = ProviderSpec {
                name: name.clone(),
                provider_type: ProviderBackendKind::Plugin(Some(pcfg.id.clone())),
                base_url: spec.default_base_url,
                default_headers: spec.default_headers,
                timeout_secs: spec.timeout_secs,
                max_retries: spec.max_retries,
                plugins: existing_plugins,
                enabled: pcfg.enabled,
                requires_api_key: spec.requires_api_key,
                source: "plugin".into(),
            };
            if let Some(pool) = pools.get_mut(&name) {
                for k in &mut pool.keys {
                    let _ = k.rebuild(&pspec);
                }
                pool.spec = pspec;
            } else {
                pools.insert(
                    name,
                    ProviderPool {
                        spec: pspec,
                        keys: Vec::new(),
                    },
                );
            }
        }
        pools.retain(|name, pool| pool.spec.source != "plugin" || active_names.contains(name));
        drop(pools);
        *self.discovered_requires_key.write().await = req_key_map;
    }

    /// Build a registry from a legacy single-client-per-provider map.
    pub fn from_clients(clients: HashMap<ProviderId, Arc<CoreClient>>) -> Self {
        let mut pools = HashMap::new();
        for (provider, client) in clients {
            let mut spec = ProviderSpec::default_for(provider);
            spec.source = "client".into();
            spec.max_retries = 0;
            pools.insert(
                spec.name.clone(),
                ProviderPool {
                    spec,
                    keys: vec![PooledKey::from_client(provider, client)],
                },
            );
        }
        Self {
            pools: Arc::new(RwLock::new(pools)),
            cooldown: CooldownConfig {
                max_transient_retries: 0,
                ..CooldownConfig::default()
            },
            plugin_manager: Arc::new(RwLock::new(None)),
            discovered_requires_key: Arc::new(RwLock::new(HashMap::new())),
            http: build_plugin_http_client(),
        }
    }

    /// Create or update a parent Provider, rebuilding child key clients while preserving their
    /// runtime circuit breaker state.
    pub async fn upsert_provider(&self, mut spec: ProviderSpec) -> Result<(), CoreError> {
        spec.name = spec.name.to_ascii_lowercase();
        let discovered_req = *self
            .discovered_requires_key
            .read()
            .await
            .get(&spec.name)
            .unwrap_or(&false);
        let mut pools = self.pools.write().await;
        if let Some(pool) = pools.get_mut(&spec.name) {
            if matches!(spec.provider_type, ProviderBackendKind::Plugin(_))
                && !spec.requires_api_key
                && (discovered_req || pool.spec.requires_api_key)
            {
                spec.requires_api_key = discovered_req || pool.spec.requires_api_key;
            }
            for k in &mut pool.keys {
                k.rebuild(&spec)?;
            }
            pool.spec = spec;
        } else {
            if matches!(spec.provider_type, ProviderBackendKind::Plugin(_))
                && !spec.requires_api_key
                && discovered_req
            {
                spec.requires_api_key = true;
            }
            pools.insert(
                spec.name.clone(),
                ProviderPool {
                    spec,
                    keys: Vec::new(),
                },
            );
        }
        Ok(())
    }

    /// Remove a parent Provider and all of its keys.
    pub async fn remove_provider(&self, name: &str) -> bool {
        self.pools
            .write()
            .await
            .remove(&name.to_ascii_lowercase())
            .is_some()
    }

    pub async fn has_provider(&self, name: &str) -> bool {
        self.pools
            .read()
            .await
            .contains_key(&name.to_ascii_lowercase())
    }

    /// Look up the wire protocol hint for a configured provider name.
    pub async fn provider_type(&self, name: &str) -> Option<ProviderId> {
        self.pools
            .read()
            .await
            .get(&name.to_ascii_lowercase())
            .map(|p| p.spec.provider_type.protocol_hint())
    }

    /// Look up the full backend kind for a configured provider name.
    pub async fn provider_backend_kind(&self, name: &str) -> Option<ProviderBackendKind> {
        self.pools
            .read()
            .await
            .get(&name.to_ascii_lowercase())
            .map(|p| p.spec.provider_type.clone())
    }

    /// Look up attached plugin IDs/names for a configured provider.
    pub async fn provider_plugins(&self, name: &str) -> Vec<String> {
        self.pools
            .read()
            .await
            .get(&name.to_ascii_lowercase())
            .map(|p| p.spec.plugins.clone())
            .unwrap_or_default()
    }

    pub async fn get_provider_snapshot(&self, name: &str) -> Option<ProviderSnapshot> {
        let now = Instant::now();
        self.pools
            .read()
            .await
            .get(&name.to_ascii_lowercase())
            .map(|p| p.snapshot(now))
    }

    pub async fn list_providers(&self) -> Vec<ProviderSnapshot> {
        let now = Instant::now();
        let pools = self.pools.read().await;
        let mut list: Vec<ProviderSnapshot> = pools.values().map(|p| p.snapshot(now)).collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    /// Add or replace a key inside its parent provider pool (auto-creating a default built-in
    /// provider if the parent matches a built-in name and doesn't exist yet).
    pub async fn upsert_key(&self, spec: ProviderKeySpec) -> Result<(), CoreError> {
        let pname = spec.effective_provider_name();
        let id = spec.id.clone();
        let mut pools = self.pools.write().await;
        let pool = pools.entry(pname.clone()).or_insert_with(|| {
            let mut pspec = ProviderSpec::default_for(spec.provider);
            pspec.name = pname.clone();
            pspec.source = spec.source.clone();
            pspec.max_retries = self.cooldown.max_transient_retries;
            ProviderPool {
                spec: pspec,
                keys: Vec::new(),
            }
        });
        let entry = PooledKey::from_spec(&pool.spec, spec)?;
        if let Some(pos) = pool.keys.iter().position(|k| k.spec.id == id) {
            pool.keys[pos] = entry;
        } else {
            pool.keys.push(entry);
        }
        Ok(())
    }

    pub async fn remove_key(&self, provider_name: &str, id: &str) -> bool {
        let mut pools = self.pools.write().await;
        if let Some(pool) = pools.get_mut(&provider_name.to_ascii_lowercase()) {
            let before = pool.keys.len();
            pool.keys.retain(|k| k.spec.id != id);
            return pool.keys.len() != before;
        }
        false
    }

    pub async fn remove_key_by_id(&self, id: &str) -> bool {
        let mut pools = self.pools.write().await;
        let mut removed = false;
        for pool in pools.values_mut() {
            let before = pool.keys.len();
            pool.keys.retain(|k| k.spec.id != id);
            if pool.keys.len() != before {
                removed = true;
            }
        }
        removed
    }

    pub async fn reset_key_health(&self, id: &str) -> bool {
        let mut pools = self.pools.write().await;
        for pool in pools.values_mut() {
            if let Some(k) = pool.find_mut(id) {
                k.state.reset();
                return true;
            }
        }
        false
    }

    pub async fn list_health(&self, provider_name: Option<&str>) -> Vec<KeyHealthSnapshot> {
        let now = Instant::now();
        let pools = self.pools.read().await;
        let mut out = Vec::new();
        for (name, pool) in pools.iter() {
            if let Some(filter) = provider_name
                && name != &filter.to_ascii_lowercase()
            {
                continue;
            }
            for k in &pool.keys {
                out.push(k.snapshot(&pool.spec, now));
            }
        }
        out.sort_by(|a, b| {
            a.provider
                .cmp(&b.provider)
                .then_with(|| a.name.cmp(&b.name))
        });
        out
    }

    pub async fn has_any_enabled_key(&self) -> bool {
        let pools = self.pools.read().await;
        pools.values().any(|p| {
            p.spec.enabled
                && (p.keys.iter().any(|k| k.spec.enabled)
                    || (matches!(p.spec.provider_type, ProviderBackendKind::Plugin(_))
                        && !p.spec.requires_api_key))
        })
    }

    /// Execute a non-streaming request against `target`'s provider pool.
    pub async fn execute_create(
        &self,
        target: &RouteTarget,
        canonical: &CanonicalRequest,
        extra_headers: &HashMap<String, String>,
        preferred_key: Option<&str>,
        plugin_ctx: Option<&unillm_plugin::pb::RequestContext>,
    ) -> Result<KeyExecutionResult<CanonicalResponse>, CoreError> {
        let pname = target.effective_provider_name();
        let mut try_req = canonical.clone();
        try_req.model = ModelRef::Explicit {
            provider: target.provider,
            model: target.native_model.clone(),
        };

        let mut tried = HashSet::new();
        let mut last_err: Option<CoreError> = None;
        let mut rotations = 0u32;

        loop {
            let (
                selected,
                max_retries,
                timeout_secs,
                backend_kind,
                provider_plugins,
                keyless_base,
                keyless_headers,
            ) = {
                let mut pools = self.pools.write().await;
                let Some(pool) = pools.get_mut(&pname) else {
                    return Err(CoreError::NotFound {
                        message: format!("no provider configured with name '{pname}'"),
                    });
                };
                if !pool.spec.enabled {
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!("provider '{pname}' is disabled"),
                        raw: None,
                    });
                }
                try_req.model = ModelRef::Explicit {
                    provider: pool.spec.provider_type.protocol_hint(),
                    model: target.native_model.clone(),
                };
                let max_r = pool
                    .spec
                    .max_retries
                    .min(self.cooldown.max_transient_retries);
                let keyless_id = format!("keyless:{pname}");
                let pick = if pool.keys.is_empty()
                    && matches!(pool.spec.provider_type, ProviderBackendKind::Plugin(_))
                    && !pool.spec.requires_api_key
                {
                    if tried.contains(&keyless_id) {
                        PickOutcome::AllCooledDown
                    } else {
                        PickOutcome::Selected {
                            key_id: keyless_id,
                            key_name: "keyless".into(),
                            base_url: pool.spec.base_url.clone(),
                            api_key: String::new(),
                            merged_headers: pool.spec.default_headers.clone(),
                            client: None,
                        }
                    }
                } else {
                    pool.select_with_roll(
                        &target.native_model,
                        &tried,
                        preferred_key,
                        Instant::now(),
                        next_unit_f64(),
                    )
                };
                (
                    pick,
                    max_r,
                    pool.spec.timeout_secs,
                    pool.spec.provider_type.clone(),
                    pool.spec.plugins.clone(),
                    pool.spec.base_url.clone(),
                    pool.spec.default_headers.clone(),
                )
            };

            let (key_id, key_name, base_url, api_key, merged_headers, client) = match selected {
                PickOutcome::Selected {
                    key_id,
                    key_name,
                    base_url,
                    api_key,
                    merged_headers,
                    client,
                } => (key_id, key_name, base_url, api_key, merged_headers, client),
                PickOutcome::AllCooledDown => {
                    return Err(last_err.unwrap_or_else(|| CoreError::RateLimited {
                        message: format!("all keys for provider '{pname}' are in cooldown"),
                    }));
                }
                PickOutcome::NoMatchingKey => {
                    return Err(last_err.unwrap_or_else(|| CoreError::NotFound {
                        message: format!(
                            "no enabled key in provider '{pname}' matches model '{}'",
                            target.native_model
                        ),
                    }));
                }
            };

            let plugin_pair = if let ProviderBackendKind::Plugin(ref plugin_ref) = backend_kind {
                let pm = self.plugin_manager.read().await.clone();
                let Some(pm) = pm else {
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!("plugin manager unavailable for provider '{pname}'"),
                        raw: None,
                    });
                };
                let Some(pair) = pm
                    .find_provider_plugin(plugin_ref.as_deref(), &provider_plugins)
                    .await
                else {
                    let label = plugin_ref
                        .as_deref()
                        .unwrap_or("<attached provider plugin>");
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!(
                            "plugin '{label}' not found, disabled, or lacks provider hook for provider '{pname}'"
                        ),
                        raw: None,
                    });
                };
                Some(pair)
            } else {
                None
            };

            let mut attempt = 0u32;
            loop {
                let call_res = if let Some((ref pcfg, ref plugin)) = plugin_pair {
                    let mut all_headers = if merged_headers.is_empty() {
                        keyless_headers.clone()
                    } else {
                        merged_headers.clone()
                    };
                    all_headers.extend(extra_headers.clone());
                    let eff_base = if base_url.is_empty() {
                        keyless_base.as_str()
                    } else {
                        base_url.as_str()
                    };
                    execute_plugin_create(
                        &self.http,
                        pcfg,
                        plugin.clone(),
                        &pname,
                        eff_base,
                        &api_key,
                        all_headers,
                        timeout_secs,
                        &key_id,
                        plugin_ctx,
                        &try_req,
                    )
                    .await
                } else if let Some(ref c) = client {
                    c.create_once_with_headers(&try_req, extra_headers)
                        .await
                        .map(|r| (r, HashMap::new()))
                } else {
                    Err(unillm_core::UpstreamFailure::from(
                        CoreError::ProviderError {
                            status: 500,
                            message: format!("no client configured for provider '{pname}'"),
                            raw: None,
                        },
                    ))
                };
                match call_res {
                    Ok((resp, response_headers)) => {
                        let mut pools = self.pools.write().await;
                        if let Some(k) = pools.get_mut(&pname).and_then(|p| p.find_mut(&key_id)) {
                            k.state.record_success();
                        }
                        return Ok(KeyExecutionResult {
                            value: resp,
                            key_id,
                            key_name,
                            rotations,
                            response_headers,
                        });
                    }
                    Err(fail) => match classify_error(&fail.error) {
                        ErrorClass::KeyError => {
                            {
                                let mut pools = self.pools.write().await;
                                if let Some(k) =
                                    pools.get_mut(&pname).and_then(|p| p.find_mut(&key_id))
                                {
                                    k.state.record_key_failure(
                                        &fail.error,
                                        fail.retry_after,
                                        &self.cooldown,
                                        Instant::now(),
                                    );
                                }
                            }
                            tracing::warn!(
                                provider = %pname,
                                key_id = %key_id,
                                key_name = %key_name,
                                error = %fail.error,
                                "provider key failed; rotating"
                            );
                            tried.insert(key_id);
                            rotations += 1;
                            last_err = Some(fail.error);
                            break;
                        }
                        ErrorClass::Transient => {
                            if attempt < max_retries {
                                let delay =
                                    self.cooldown.retry_base_delay * 2u32.saturating_pow(attempt);
                                tokio::time::sleep(delay).await;
                                attempt += 1;
                                continue;
                            }
                            let try_alt_endpoint = {
                                let mut pools = self.pools.write().await;
                                if let Some(pool) = pools.get_mut(&pname) {
                                    if let Some(k) = pool.find_mut(&key_id) {
                                        k.state.record_transient_failure(
                                            &fail.error,
                                            &self.cooldown,
                                            Instant::now(),
                                        );
                                    }
                                    tried.insert(key_id.clone());
                                    pool.has_untried_different_base_url(
                                        &target.native_model,
                                        &tried,
                                        &base_url,
                                    )
                                } else {
                                    false
                                }
                            };
                            if try_alt_endpoint {
                                rotations += 1;
                                last_err = Some(fail.error);
                                break;
                            }
                            return Err(fail.error);
                        }
                        ErrorClass::ClientError => {
                            return Err(fail.error);
                        }
                    },
                }
            }
        }
    }

    /// Execute a streaming request against `target`'s provider pool.
    pub async fn execute_stream(
        &self,
        target: &RouteTarget,
        canonical: &CanonicalRequest,
        extra_headers: &HashMap<String, String>,
        preferred_key: Option<&str>,
        plugin_ctx: Option<&unillm_plugin::pb::RequestContext>,
    ) -> Result<
        KeyExecutionResult<(
            StreamEvent,
            BoxStream<'static, Result<StreamEvent, CoreError>>,
        )>,
        CoreError,
    > {
        let pname = target.effective_provider_name();
        let mut try_req = canonical.clone();
        try_req.model = ModelRef::Explicit {
            provider: target.provider,
            model: target.native_model.clone(),
        };

        let mut tried = HashSet::new();
        let mut last_err: Option<CoreError> = None;
        let mut rotations = 0u32;

        loop {
            let (
                selected,
                timeout_secs,
                backend_kind,
                provider_plugins,
                keyless_base,
                keyless_headers,
            ) = {
                let mut pools = self.pools.write().await;
                let Some(pool) = pools.get_mut(&pname) else {
                    return Err(CoreError::NotFound {
                        message: format!("no provider configured with name '{pname}'"),
                    });
                };
                if !pool.spec.enabled {
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!("provider '{pname}' is disabled"),
                        raw: None,
                    });
                }
                try_req.model = ModelRef::Explicit {
                    provider: pool.spec.provider_type.protocol_hint(),
                    model: target.native_model.clone(),
                };
                let keyless_id = format!("keyless:{pname}");
                let pick = if pool.keys.is_empty()
                    && matches!(pool.spec.provider_type, ProviderBackendKind::Plugin(_))
                    && !pool.spec.requires_api_key
                {
                    if tried.contains(&keyless_id) {
                        PickOutcome::AllCooledDown
                    } else {
                        PickOutcome::Selected {
                            key_id: keyless_id,
                            key_name: "keyless".into(),
                            base_url: pool.spec.base_url.clone(),
                            api_key: String::new(),
                            merged_headers: pool.spec.default_headers.clone(),
                            client: None,
                        }
                    }
                } else {
                    pool.select_with_roll(
                        &target.native_model,
                        &tried,
                        preferred_key,
                        Instant::now(),
                        next_unit_f64(),
                    )
                };
                (
                    pick,
                    pool.spec.timeout_secs,
                    pool.spec.provider_type.clone(),
                    pool.spec.plugins.clone(),
                    pool.spec.base_url.clone(),
                    pool.spec.default_headers.clone(),
                )
            };

            let (key_id, key_name, base_url, api_key, merged_headers, client) = match selected {
                PickOutcome::Selected {
                    key_id,
                    key_name,
                    base_url,
                    api_key,
                    merged_headers,
                    client,
                } => (key_id, key_name, base_url, api_key, merged_headers, client),
                PickOutcome::AllCooledDown => {
                    return Err(last_err.unwrap_or_else(|| CoreError::RateLimited {
                        message: format!("all keys for provider '{pname}' are in cooldown"),
                    }));
                }
                PickOutcome::NoMatchingKey => {
                    return Err(last_err.unwrap_or_else(|| CoreError::NotFound {
                        message: format!(
                            "no enabled key in provider '{pname}' matches model '{}'",
                            target.native_model
                        ),
                    }));
                }
            };

            let failure = if let ProviderBackendKind::Plugin(ref plugin_ref) = backend_kind {
                let pm = self.plugin_manager.read().await.clone();
                let Some(pm) = pm else {
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!("plugin manager unavailable for provider '{pname}'"),
                        raw: None,
                    });
                };
                let Some((pcfg, plugin)) = pm
                    .find_provider_plugin(plugin_ref.as_deref(), &provider_plugins)
                    .await
                else {
                    let label = plugin_ref
                        .as_deref()
                        .unwrap_or("<attached provider plugin>");
                    return Err(CoreError::ProviderError {
                        status: 503,
                        message: format!(
                            "plugin '{label}' not found, disabled, or lacks provider hook for provider '{pname}'"
                        ),
                        raw: None,
                    });
                };
                let mut all_headers = if merged_headers.is_empty() {
                    keyless_headers
                } else {
                    merged_headers
                };
                all_headers.extend(extra_headers.clone());
                let eff_base = if base_url.is_empty() {
                    keyless_base.as_str()
                } else {
                    base_url.as_str()
                };
                match execute_plugin_stream(
                    &self.http,
                    &pcfg,
                    plugin,
                    &pname,
                    eff_base,
                    &api_key,
                    all_headers,
                    timeout_secs,
                    &key_id,
                    plugin_ctx,
                    &try_req,
                )
                .await
                {
                    Ok((ev, events)) => {
                        let mut pools = self.pools.write().await;
                        if let Some(k) = pools.get_mut(&pname).and_then(|p| p.find_mut(&key_id)) {
                            k.state.record_success();
                        }
                        return Ok(KeyExecutionResult {
                            value: (ev, events),
                            key_id,
                            key_name,
                            rotations,
                            response_headers: HashMap::new(),
                        });
                    }
                    Err(fail) => fail,
                }
            } else if let Some(ref c) = client {
                match c.stream_with_headers(&try_req, extra_headers).await {
                    Ok(mut events) => match events.next().await {
                        Some(Ok(ev)) => {
                            let mut pools = self.pools.write().await;
                            if let Some(k) = pools.get_mut(&pname).and_then(|p| p.find_mut(&key_id))
                            {
                                k.state.record_success();
                            }
                            return Ok(KeyExecutionResult {
                                value: (ev, events),
                                key_id,
                                key_name,
                                rotations,
                                response_headers: HashMap::new(),
                            });
                        }
                        Some(Err(e)) => unillm_core::UpstreamFailure::from(e),
                        None => unillm_core::UpstreamFailure::from(CoreError::Stream {
                            message: "upstream stream closed without emitting any events".into(),
                        }),
                    },
                    Err(fail) => fail,
                }
            } else {
                unillm_core::UpstreamFailure::from(CoreError::ProviderError {
                    status: 500,
                    message: format!("no client configured for provider '{pname}'"),
                    raw: None,
                })
            };

            match classify_error(&failure.error) {
                ErrorClass::KeyError => {
                    {
                        let mut pools = self.pools.write().await;
                        if let Some(k) = pools.get_mut(&pname).and_then(|p| p.find_mut(&key_id)) {
                            k.state.record_key_failure(
                                &failure.error,
                                failure.retry_after,
                                &self.cooldown,
                                Instant::now(),
                            );
                        }
                    }
                    tracing::warn!(
                        provider = %pname,
                        key_id = %key_id,
                        key_name = %key_name,
                        error = %failure.error,
                        "provider key failed on stream start; rotating"
                    );
                    tried.insert(key_id);
                    rotations += 1;
                    last_err = Some(failure.error);
                    continue;
                }
                ErrorClass::Transient => {
                    let try_alt_endpoint = {
                        let mut pools = self.pools.write().await;
                        if let Some(pool) = pools.get_mut(&pname) {
                            if let Some(k) = pool.find_mut(&key_id) {
                                k.state.record_transient_failure(
                                    &failure.error,
                                    &self.cooldown,
                                    Instant::now(),
                                );
                            }
                            tried.insert(key_id.clone());
                            pool.has_untried_different_base_url(
                                &target.native_model,
                                &tried,
                                &base_url,
                            )
                        } else {
                            false
                        }
                    };
                    if try_alt_endpoint {
                        rotations += 1;
                        last_err = Some(failure.error);
                        continue;
                    }
                    return Err(failure.error);
                }
                ErrorClass::ClientError => return Err(failure.error),
            }
        }
    }
}

/// The snake_case string form of a [`ProviderId`].
pub fn provider_snake(p: ProviderId) -> &'static str {
    match p {
        ProviderId::Openai => "openai",
        ProviderId::Anthropic => "anthropic",
        ProviderId::Openrouter => "openrouter",
        ProviderId::Deepseek => "deepseek",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(id: &str, name: &str, weight: f64, models: Vec<&str>) -> ProviderKeySpec {
        ProviderKeySpec {
            id: id.into(),
            name: name.into(),
            provider_name: "openai".into(),
            provider: ProviderId::Openai,
            api_key: format!("sk-test-{id}-secret"),
            base_url: None,
            models: models.into_iter().map(String::from).collect(),
            weight,
            extra_headers: HashMap::new(),
            enabled: true,
            source: "test".into(),
        }
    }

    #[test]
    fn validate_weight_rejects_bad_values() {
        assert!(validate_weight(0.0).is_ok());
        assert!(validate_weight(1.5).is_ok());
        assert!(validate_weight(-0.1).is_err());
        assert!(validate_weight(f64::NAN).is_err());
        assert!(validate_weight(f64::INFINITY).is_err());
    }

    #[test]
    fn weighted_selection_respects_ratios_and_zero_weight_fallback() {
        let parent = ProviderSpec::default_for(ProviderId::Openai);
        let mut pool = ProviderPool {
            keys: vec![
                PooledKey::from_spec(&parent, spec("k1", "primary", 0.7, vec![])).unwrap(),
                PooledKey::from_spec(&parent, spec("k2", "secondary", 0.3, vec![])).unwrap(),
                PooledKey::from_spec(&parent, spec("k3", "backup", 0.0, vec![])).unwrap(),
            ],
            spec: parent,
        };
        let now = Instant::now();
        let tried = HashSet::new();

        match pool.select_with_roll("gpt-4o", &tried, None, now, 0.5) {
            PickOutcome::Selected { key_id, .. } => assert_eq!(key_id, "k1"),
            _ => panic!("expected k1"),
        }
        match pool.select_with_roll("gpt-4o", &tried, None, now, 0.85) {
            PickOutcome::Selected { key_id, .. } => assert_eq!(key_id, "k2"),
            _ => panic!("expected k2"),
        }

        let mut tried2 = HashSet::new();
        tried2.insert("k1".into());
        tried2.insert("k2".into());
        match pool.select_with_roll("gpt-4o", &tried2, None, now, 0.1) {
            PickOutcome::Selected { key_id, .. } => assert_eq!(key_id, "k3"),
            _ => panic!("expected zero-weight fallback k3"),
        }
    }

    #[test]
    fn model_filter_and_circuit_breaker_cooldown_recovery() {
        let parent = ProviderSpec::default_for(ProviderId::Openai);
        let mut pool = ProviderPool {
            keys: vec![
                PooledKey::from_spec(&parent, spec("k1", "gpt-only", 1.0, vec!["gpt-*"])).unwrap(),
                PooledKey::from_spec(&parent, spec("k2", "o3-only", 1.0, vec!["o3-*"])).unwrap(),
            ],
            spec: parent,
        };
        let now = Instant::now();
        let tried = HashSet::new();
        let cfg = CooldownConfig {
            rate_limit_cooldown: Duration::from_secs(10),
            ..CooldownConfig::default()
        };

        match pool.select_with_roll("o3-mini", &tried, None, now, 0.0) {
            PickOutcome::Selected { key_id, .. } => assert_eq!(key_id, "k2"),
            _ => panic!("expected k2"),
        }

        pool.find_mut("k1").unwrap().state.record_key_failure(
            &CoreError::RateLimited {
                message: "429".into(),
            },
            Some(Duration::from_secs(15)),
            &cfg,
            now,
        );
        assert!(matches!(
            pool.select_with_roll("gpt-4o", &tried, None, now, 0.0),
            PickOutcome::AllCooledDown
        ));
        match pool.select_with_roll("gpt-4o", &tried, None, now + Duration::from_secs(16), 0.0) {
            PickOutcome::Selected { key_id, .. } => assert_eq!(key_id, "k1"),
            _ => panic!("expected k1 to probe after cooldown"),
        }
        pool.find_mut("k1").unwrap().state.record_success();
        let (label, rem) = pool.find_mut("k1").unwrap().state.circuit_label(now);
        assert_eq!(label, "closed");
        assert_eq!(rem, None);
    }
}

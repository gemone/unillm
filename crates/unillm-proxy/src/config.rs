//! Configuration from the environment and optional JSON config files (`DESIGN.md` §14).

use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;
use std::time::Duration;

use serde::Deserialize;
use unillm_core::ProviderId;
use unillm_plugin::PluginConfig;

use crate::provider_pool::{
    CooldownConfig, ProviderBackendKind, ProviderKeySpec, ProviderSpec, provider_snake,
    validate_weight,
};

#[derive(Debug, Clone)]
pub struct Upstream {
    pub api_key: String,
    pub base_url: String,
}

#[derive(Debug, Clone, Copy)]
pub struct RequestLimits {
    pub max_input_items: usize,
    pub max_tools: usize,
    pub max_output_tokens: u32,
}

impl RequestLimits {
    fn from_env() -> Self {
        Self {
            max_input_items: env::var("UNILLM_MAX_INPUT_ITEMS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1000),
            max_tools: env::var("UNILLM_MAX_TOOLS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(128),
            max_output_tokens: env::var("UNILLM_MAX_OUTPUT_TOKENS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(65_536),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind: SocketAddr,
    pub upstreams: HashMap<ProviderId, Upstream>,
    /// Parent Provider definitions loaded from env/file.
    pub providers: Vec<ProviderSpec>,
    /// Child Provider keys loaded from env/file.
    pub provider_keys: Vec<ProviderKeySpec>,
    pub cooldown: CooldownConfig,
    pub plugins: Vec<PluginConfig>,
    pub database_url: String,
    pub admin_token: Option<String>,
    pub key_pepper: String,
    pub seed_key: Option<String>,
    pub limits: RequestLimits,
    pub cache: crate::middleware::cache::CacheConfig,
    pub metrics: crate::metrics::MetricsConfig,
    pub run_migrations: bool,
}

const DEFAULT_BIND: &str = "0.0.0.0:8080";

fn provider_env(provider: ProviderId) -> &'static str {
    match provider {
        ProviderId::Openai => "UNILLM_PROV_OPENAI_KEY",
        ProviderId::Anthropic => "UNILLM_PROV_ANTHROPIC_KEY",
        ProviderId::Openrouter => "UNILLM_PROV_OPENROUTER_KEY",
        ProviderId::Deepseek => "UNILLM_PROV_DEEPSEEK_KEY",
    }
}

pub fn parse_provider_str(s: &str) -> Option<ProviderId> {
    match s.to_ascii_lowercase().as_str() {
        "openai" => Some(ProviderId::Openai),
        "anthropic" => Some(ProviderId::Anthropic),
        "openrouter" => Some(ProviderId::Openrouter),
        "deepseek" => Some(ProviderId::Deepseek),
        _ => None,
    }
}

/// Resolve Bifrost-style `"env.VAR_NAME"` secret references to environment variables.
pub fn resolve_env_ref(raw: &str) -> String {
    if let Some(var) = raw.strip_prefix("env.") {
        env::var(var).unwrap_or_else(|_| {
            tracing::warn!(env_var = %var, "provider key env reference not found");
            String::new()
        })
    } else {
        raw.to_string()
    }
}

#[derive(Debug, Deserialize)]
struct JsonKeyEntry {
    #[serde(default)]
    name: String,
    #[serde(alias = "value")]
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

fn default_true() -> bool {
    true
}

fn default_max_retries() -> u32 {
    2
}

#[derive(Debug, Deserialize)]
struct JsonProviderBlock {
    #[serde(default)]
    provider_type: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    default_headers: HashMap<String, String>,
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[serde(default = "default_max_retries")]
    max_retries: u32,
    #[serde(default)]
    plugins: Vec<String>,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    keys: Vec<JsonKeyEntry>,
}

fn json_entry_to_spec(
    provider_name: &str,
    provider_type: ProviderId,
    idx: usize,
    entry: JsonKeyEntry,
    source: &str,
) -> Option<ProviderKeySpec> {
    let api_key = resolve_env_ref(&entry.api_key);
    if api_key.is_empty() {
        tracing::warn!(provider = %provider_name, index = idx, "skipping provider key with empty api_key");
        return None;
    }
    let weight = if validate_weight(entry.weight).is_ok() {
        entry.weight
    } else {
        tracing::warn!(
            provider = %provider_name,
            index = idx,
            weight = entry.weight,
            "invalid provider key weight; defaulting to 0.0"
        );
        0.0
    };
    let name = if entry.name.is_empty() {
        format!("{source}-{idx}")
    } else {
        entry.name
    };
    let id = format!("{source}:{provider_name}:{name}").to_lowercase();
    Some(ProviderKeySpec {
        id,
        name,
        provider_name: provider_name.to_ascii_lowercase(),
        provider: provider_type,
        api_key,
        base_url: entry.base_url.filter(|s| !s.trim().is_empty()),
        models: entry.models,
        weight,
        extra_headers: entry.extra_headers,
        enabled: entry.enabled,
        source: source.to_string(),
    })
}

pub fn from_env() -> Config {
    let bind = env::var("UNILLM_PROXY_BIND")
        .unwrap_or_else(|_| DEFAULT_BIND.into())
        .parse()
        .unwrap_or_else(|_| DEFAULT_BIND.parse().unwrap());

    let mut upstreams = HashMap::new();
    let mut providers = Vec::new();
    let mut provider_keys = Vec::new();

    for provider in [
        ProviderId::Openai,
        ProviderId::Anthropic,
        ProviderId::Openrouter,
        ProviderId::Deepseek,
    ] {
        let pname = provider_snake(provider);
        let key_var = provider_env(provider);
        let prefix = key_var.trim_end_matches("_KEY");
        let base_var = format!("{prefix}_BASE_URL");
        let default_base =
            env::var(&base_var).unwrap_or_else(|_| unillm_core::default_base_url(provider).into());

        let single_key = env::var(key_var).ok().filter(|s| !s.is_empty());
        let keys_var = format!("{prefix}_KEYS");
        let multi_raw = env::var(&keys_var).ok();

        if single_key.is_some() || multi_raw.is_some() {
            providers.push(ProviderSpec {
                name: pname.to_string(),
                provider_type: ProviderBackendKind::Builtin(provider),
                base_url: default_base.clone(),
                default_headers: HashMap::new(),
                timeout_secs: None,
                max_retries: 2,
                plugins: Vec::new(),
                enabled: true,
                requires_api_key: true,
                source: "env".into(),
            });
        }

        if let Some(api_key) = single_key {
            upstreams.insert(
                provider,
                Upstream {
                    api_key: api_key.clone(),
                    base_url: default_base.clone(),
                },
            );
            provider_keys.push(ProviderKeySpec {
                id: format!("env:{pname}:default"),
                name: "env-default".into(),
                provider_name: pname.to_string(),
                provider,
                api_key,
                base_url: None,
                models: vec![],
                weight: 1.0,
                extra_headers: HashMap::new(),
                enabled: true,
                source: "env".into(),
            });
        }

        if let Some(raw_json) = multi_raw {
            match serde_json::from_str::<Vec<JsonKeyEntry>>(&raw_json) {
                Ok(entries) => {
                    for (idx, entry) in entries.into_iter().enumerate() {
                        if let Some(spec) = json_entry_to_spec(pname, provider, idx, entry, "env") {
                            provider_keys.push(spec);
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(var = %keys_var, error = %e, "invalid JSON in provider keys env");
                }
            }
        }
    }

    // Optional JSON file: UNILLM_PROVIDERS_CONFIG (supports custom named providers!)
    if let Ok(path) = env::var("UNILLM_PROVIDERS_CONFIG") {
        match std::fs::read_to_string(&path) {
            Ok(content) => {
                match serde_json::from_str::<HashMap<String, JsonProviderBlock>>(&content) {
                    Ok(map) => {
                        for (prov_name, block) in map {
                            let lower_name = prov_name.to_ascii_lowercase();
                            let ptype_str = block.provider_type.as_deref().unwrap_or(&lower_name);
                            let Some(kind) = ProviderBackendKind::parse(ptype_str) else {
                                tracing::warn!(
                                    provider = %prov_name,
                                    provider_type = %ptype_str,
                                    "unknown provider_type in config file"
                                );
                                continue;
                            };
                            let base_url = block
                                .base_url
                                .filter(|s| !s.trim().is_empty())
                                .unwrap_or_else(|| match &kind {
                                    ProviderBackendKind::Builtin(pid) => {
                                        unillm_core::default_base_url(*pid).into()
                                    }
                                    ProviderBackendKind::Plugin(_) => String::new(),
                                });
                            let requires_api_key = matches!(kind, ProviderBackendKind::Builtin(_));
                            let proto_hint = kind.protocol_hint();
                            providers.push(ProviderSpec {
                                name: lower_name.clone(),
                                provider_type: kind,
                                base_url,
                                default_headers: block.default_headers,
                                timeout_secs: block.timeout_secs,
                                max_retries: block.max_retries,
                                plugins: block.plugins,
                                enabled: block.enabled,
                                requires_api_key,
                                source: "file".into(),
                            });
                            for (idx, entry) in block.keys.into_iter().enumerate() {
                                if let Some(spec) =
                                    json_entry_to_spec(&lower_name, proto_hint, idx, entry, "file")
                                {
                                    provider_keys.push(spec);
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(%path, error = %e, "invalid JSON in UNILLM_PROVIDERS_CONFIG")
                    }
                }
            }
            Err(e) => tracing::warn!(%path, error = %e, "failed to read UNILLM_PROVIDERS_CONFIG"),
        }
    }

    let cooldown = CooldownConfig {
        rate_limit_cooldown: Duration::from_secs(
            env::var("UNILLM_KEY_COOLDOWN_RATE_LIMIT_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30),
        ),
        auth_failure_cooldown: Duration::from_secs(
            env::var("UNILLM_KEY_COOLDOWN_AUTH_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(300),
        ),
        ..CooldownConfig::default()
    };

    let mut plugins = Vec::new();
    if let Ok(raw) = env::var("UNILLM_PLUGINS") {
        match serde_json::from_str::<Vec<PluginConfig>>(&raw) {
            Ok(list) => plugins.extend(list),
            Err(e) => tracing::warn!(error = %e, "invalid JSON in UNILLM_PLUGINS"),
        }
    }
    if let Ok(path) = env::var("UNILLM_PLUGINS_CONFIG") {
        match std::fs::read_to_string(&path) {
            Ok(content) => match serde_json::from_str::<Vec<PluginConfig>>(&content) {
                Ok(list) => plugins.extend(list),
                Err(e) => {
                    tracing::warn!(%path, error = %e, "invalid JSON in UNILLM_PLUGINS_CONFIG")
                }
            },
            Err(e) => tracing::warn!(%path, error = %e, "failed to read UNILLM_PLUGINS_CONFIG"),
        }
    }

    let database_url =
        env::var("UNILLM_DATABASE_URL").unwrap_or_else(|_| "sqlite://./unillm.db".into());
    let admin_token = env::var("UNILLM_ADMIN_TOKEN").ok();
    let key_pepper = match env::var("UNILLM_KEY_PEPPER") {
        Ok(p) => p,
        Err(_) => {
            tracing::warn!(
                "UNILLM_KEY_PEPPER unset; using insecure default. Set it in production."
            );
            "unillm-insecure-dev-pepper".into()
        }
    };
    let seed_key = env::var("UNILLM_SEED_KEY").ok();

    Config {
        bind,
        upstreams,
        providers,
        provider_keys,
        cooldown,
        plugins,
        database_url,
        admin_token,
        key_pepper,
        seed_key,
        limits: RequestLimits::from_env(),
        cache: crate::middleware::cache::CacheConfig::from_env(),
        metrics: crate::metrics::MetricsConfig::from_env(),
        run_migrations: env::var("UNILLM_RUN_MIGRATIONS")
            .map(|v| !(v == "0" || v.eq_ignore_ascii_case("false")))
            .unwrap_or(true),
    }
}

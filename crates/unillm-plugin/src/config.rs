//! Plugin configuration types and matching helpers.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Failure handling policy when a plugin call errors or times out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureMode {
    /// Log a warning and continue processing as if the plugin returned `Pass`.
    #[default]
    FailOpen,
    /// Abort the request with an error.
    FailClosed,
}

impl FailureMode {
    /// Parse from storage string (`"fail_open"` / `"fail_closed"`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "fail_open" => Some(Self::FailOpen),
            "fail_closed" => Some(Self::FailClosed),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::FailOpen => "fail_open",
            Self::FailClosed => "fail_closed",
        }
    }
}

/// Lifecycle hook phase a plugin subscribes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginHook {
    OnRequest,
    OnResponse,
    OnStreamEvent,
    OnError,
    Provider,
    CustomRoute,
}

impl PluginHook {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "on_request" => Some(Self::OnRequest),
            "on_response" => Some(Self::OnResponse),
            "on_stream_event" => Some(Self::OnStreamEvent),
            "on_error" => Some(Self::OnError),
            "provider" => Some(Self::Provider),
            "custom_route" => Some(Self::CustomRoute),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::OnRequest => "on_request",
            Self::OnResponse => "on_response",
            Self::OnStreamEvent => "on_stream_event",
            Self::OnError => "on_error",
            Self::Provider => "provider",
            Self::CustomRoute => "custom_route",
        }
    }
}

/// Execution scope for a plugin's lifecycle hooks (`on_request`, `on_response`, `on_stream_event`,
/// `on_error`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginScope {
    /// Runs automatically on all requests matching `model_filter` (default).
    #[default]
    Global,
    /// Runs only when explicitly attached to a Provider or Route (or invoked as a provider backend).
    Scoped,
}

impl PluginScope {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "global" => Some(Self::Global),
            "scoped" => Some(Self::Scoped),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Scoped => "scoped",
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    5000
}

fn default_hooks() -> Vec<PluginHook> {
    vec![PluginHook::OnRequest]
}

fn default_config_obj() -> Value {
    Value::Object(serde_json::Map::new())
}

/// Runtime configuration for a single plugin instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginConfig {
    pub id: String,
    pub name: String,
    /// gRPC endpoint URI (e.g. `"http://127.0.0.1:50051"`), or `"native"` for in-process plugins.
    pub endpoint: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Execution order (ascending; lower priority runs first).
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub failure_mode: FailureMode,
    #[serde(default)]
    pub scope: PluginScope,
    #[serde(default = "default_hooks")]
    pub hooks: Vec<PluginHook>,
    /// Empty or `["*"]` matches all models; supports trailing `"*"` prefix matching.
    #[serde(default)]
    pub model_filter: Vec<String>,
    /// Arbitrary JSON config forwarded to the plugin via `RequestContext.plugin_config_json`.
    #[serde(default = "default_config_obj")]
    pub config: Value,
}

impl PluginConfig {
    /// Whether this plugin applies to `model`.
    pub fn matches_model(&self, model: &str) -> bool {
        if self.model_filter.is_empty() {
            return true;
        }
        self.model_filter.iter().any(|pattern| {
            if pattern == "*" {
                true
            } else if let Some(prefix) = pattern.strip_suffix('*') {
                model.starts_with(prefix)
            } else {
                pattern == model
            }
        })
    }

    /// Whether this plugin subscribes to `hook`.
    pub fn has_hook(&self, hook: PluginHook) -> bool {
        self.hooks.contains(&hook)
    }
}

/// Check if a model matches a wildcard pattern list (empty or `"*"` matches everything).
pub fn pattern_matches(patterns: &[String], value: &str) -> bool {
    if patterns.is_empty() {
        return true;
    }
    patterns.iter().any(|p| {
        if p == "*" {
            true
        } else if let Some(prefix) = p.strip_suffix('*') {
            value.starts_with(prefix)
        } else {
            p == value
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(filter: Vec<&str>) -> PluginConfig {
        PluginConfig {
            id: "1".into(),
            name: "p".into(),
            endpoint: "http://127.0.0.1:50051".into(),
            enabled: true,
            priority: 0,
            timeout_ms: 1000,
            failure_mode: FailureMode::FailOpen,
            scope: PluginScope::Global,
            hooks: vec![PluginHook::OnRequest],
            model_filter: filter.into_iter().map(String::from).collect(),
            config: default_config_obj(),
        }
    }

    #[test]
    fn model_filter_matching() {
        assert!(cfg(vec![]).matches_model("gpt-4o"));
        assert!(cfg(vec!["*"]).matches_model("claude-sonnet-4-6"));
        assert!(cfg(vec!["gpt-*"]).matches_model("gpt-4o-mini"));
        assert!(!cfg(vec!["gpt-*"]).matches_model("claude-sonnet-4-6"));
        assert!(cfg(vec!["deepseek-chat", "gpt-4o"]).matches_model("gpt-4o"));
        assert!(!cfg(vec!["deepseek-chat", "gpt-4o"]).matches_model("o3-mini"));
    }
}

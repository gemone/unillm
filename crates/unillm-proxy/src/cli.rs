//! Admin CLI (`DESIGN.md` §13.4). Full 1:1 parity with the Web UI (`/ui`) and `/admin/*` REST
//! API, plus a live data-plane `test` (Playground) command.
//!
//! Global options on `unillm-proxy admin`:
//! - `--url` (overrides `UNILLM_PROXY_URL`, default `http://127.0.0.1:8080`)
//! - `--token` (overrides `UNILLM_ADMIN_TOKEN`; not required for `admin test`)
//! - `-o, --output <table|json>` (default `table`; `json` emits clean JSON/NDJSON for scripting)

use std::collections::{HashSet, VecDeque};
use std::env;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::cli_format::{
    OutputFormat, format_cache_invalidate, format_created_key, format_keys, format_log_line,
    format_logs, format_metrics_config, format_metrics_summary, format_models,
    format_plugin_capabilities, format_plugins, format_presets, format_provider_detail,
    format_provider_keys, format_providers, format_routes, format_status, format_usage,
    percent_encode_segment, render_kv,
};

/// Top-level CLI. With no subcommand (or `serve`), the proxy server runs.
#[derive(Parser)]
#[command(
    name = "unillm-proxy",
    about = "Universal bidirectional LLM translator proxy"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<TopCmd>,
}

#[derive(Subcommand)]
pub enum TopCmd {
    /// Run the proxy server.
    Serve,
    /// Generate a starter `.env` with fresh secrets and print a step-by-step server setup guide.
    Init {
        /// Destination path for the generated environment file.
        #[arg(short, long, default_value = ".env")]
        output: PathBuf,
        /// Overwrite an existing environment file instead of keeping its secrets.
        #[arg(long)]
        force: bool,
    },
    /// Generate (and optionally write) client configs for OpenCode, Codex CLI, Command Code,
    /// DeepSeek tools, Claude Code and OpenAI-compatible SDKs. Use target `list` to see all.
    #[command(visible_alias = "client-config")]
    Connect {
        /// `list` | opencode | codex | commandcode | deepseek | claude-code | openai-sdk
        target: String,
        /// Proxy base URL (default: `UNILLM_PROXY_URL` or http://127.0.0.1:8080).
        #[arg(long)]
        proxy_url: Option<String>,
        /// Primary model alias exposed by the proxy.
        #[arg(long, default_value = "gpt-4o")]
        model: String,
        /// Extra model aliases (comma separated).
        #[arg(long)]
        models: Option<String>,
        /// Inline virtual key (default: reference `$UNILLM_API_KEY`).
        #[arg(long)]
        api_key: Option<String>,
        /// Command Code wire format: openai-completions | openai-responses | anthropic-messages.
        #[arg(long)]
        api: Option<String>,
        /// Write/merge the config into its default path (or `--output`).
        #[arg(long)]
        write: bool,
        /// Custom output path for `--write`.
        #[arg(long)]
        output: Option<PathBuf>,
        /// Allow overwriting non-JSON files / invalid JSON.
        #[arg(long)]
        force: bool,
    },
    /// Full admin & observability CLI (1:1 parity with the Web UI at `/ui`).
    Admin {
        /// Proxy base URL (overrides `UNILLM_PROXY_URL`; default http://127.0.0.1:8080).
        #[arg(long, global = true)]
        url: Option<String>,
        /// Admin token (overrides `UNILLM_ADMIN_TOKEN`; not required for `admin test`).
        #[arg(long, global = true)]
        token: Option<String>,
        /// Output format: table (human-readable) or json (pretty JSON / NDJSON for scripting).
        #[arg(
            short = 'o',
            long = "output",
            global = true,
            value_enum,
            default_value_t = OutputFormat::Table
        )]
        output: OutputFormat,
        #[command(subcommand)]
        cmd: AdminCmd,
    },
}

#[derive(Subcommand)]
pub enum AdminCmd {
    /// Overview dashboard: health, readiness, resource counts, usage totals, and live metrics.
    #[command(visible_alias = "overview")]
    Status,
    /// First-class upstream Provider management (1 Provider -> N Keys).
    #[command(visible_alias = "provider")]
    Providers {
        #[command(subcommand)]
        action: ProvidersCmd,
    },
    /// Backward-compatible flat upstream multi-key pool management.
    ProviderKeys {
        #[command(subcommand)]
        action: ProviderKeysCmd,
    },
    /// Model-catalog management (pricing, context window, enabled status).
    #[command(visible_alias = "model")]
    Models {
        #[command(subcommand)]
        action: ModelsCmd,
    },
    /// Routing-rule management (alias -> provider/model, fallbacks, plugins).
    #[command(visible_alias = "route")]
    Routes {
        #[command(subcommand)]
        action: RoutesCmd,
    },
    /// Virtual-key management (scopes, allowlists, rate limits, budgets).
    #[command(visible_alias = "key")]
    Keys {
        #[command(subcommand)]
        action: KeysCmd,
    },
    /// Protobuf/gRPC plugin management, live runtime view, and capability discovery.
    #[command(visible_alias = "plugin")]
    Plugins {
        #[command(subcommand)]
        action: PluginsCmd,
    },
    /// Recent request logs (supports live tailing with `-f/--follow`).
    Logs {
        #[arg(long)]
        key_id: Option<String>,
        /// RFC 3339 cursor timestamp (returns logs older than this timestamp).
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
        /// Continuously poll and print new log entries until Ctrl+C.
        #[arg(short = 'f', long)]
        follow: bool,
        /// Poll interval in seconds for `--follow`.
        #[arg(long, default_value_t = 2)]
        interval: u64,
    },
    /// Aggregated token usage and cost summary.
    Usage {
        #[arg(long)]
        key_id: Option<String>,
        #[arg(long)]
        model: Option<String>,
        /// RFC 3339 start timestamp (inclusive).
        #[arg(long)]
        from: Option<String>,
        /// RFC 3339 end timestamp (exclusive).
        #[arg(long)]
        to: Option<String>,
        /// Grouping dimension: key | model | provider | day.
        #[arg(long)]
        group_by: Option<String>,
    },
    /// Live Prometheus metrics summary, runtime config, and raw exposition.
    Metrics {
        #[command(subcommand)]
        action: MetricsCmd,
    },
    /// Flush the response cache (`DESIGN.md` §7.4, §10.6).
    Cache {
        /// Flush only this scope (virtual key id); omit for all scopes.
        #[arg(long)]
        scope: Option<String>,
        /// Flush only this cache key hash; omit for all hashes.
        #[arg(long)]
        key_hash: Option<String>,
    },
    /// List upstream provider presets and rendered coding-agent client presets.
    Presets {
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        model: Option<String>,
        /// Command Code wire format: openai-completions | openai-responses | anthropic-messages.
        #[arg(long)]
        wire_api: Option<String>,
    },
    /// Send a live test request to the proxy data plane (CLI Playground).
    #[command(visible_alias = "playground")]
    Test {
        /// Route alias / model id to invoke.
        #[arg(long)]
        model: String,
        /// Data-plane endpoint dialect: chat | responses | messages.
        #[arg(long, value_enum, default_value_t = TestEndpoint::Chat)]
        endpoint: TestEndpoint,
        /// Prompt text sent as a user message.
        #[arg(long, default_value = "Hello! Reply in one short sentence.")]
        prompt: String,
        /// Optional system / instructions text.
        #[arg(long)]
        system: Option<String>,
        /// Maximum output tokens.
        #[arg(long, default_value_t = 256)]
        max_tokens: u32,
        /// Request SSE streaming output.
        #[arg(long)]
        stream: bool,
        /// Virtual key (overrides `UNILLM_API_KEY` / `UNILLM_SEED_KEY`).
        #[arg(long)]
        api_key: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum TestEndpoint {
    /// OpenAI Chat Completions (`POST /v1/chat/completions`).
    #[default]
    Chat,
    /// OpenAI Responses API (`POST /v1/responses`).
    Responses,
    /// Anthropic Messages API (`POST /v1/messages`).
    Messages,
}

#[derive(Subcommand)]
pub enum KeysCmd {
    /// List virtual keys (no secrets).
    List {
        #[arg(long)]
        tenant: Option<String>,
    },
    /// Create a virtual key (the plaintext secret is printed once).
    Create {
        /// Raw JSON payload (overrides individual flags).
        #[arg(long)]
        json: Option<String>,
        /// Tenant UUID (defaults to a new random UUID when omitted).
        #[arg(long)]
        tenant: Option<String>,
        /// Scopes (repeatable; defaults to `data`).
        #[arg(long = "scope")]
        scopes: Vec<String>,
        /// Restrict key to these model aliases (repeatable).
        #[arg(long = "allow-model")]
        allow_models: Vec<String>,
        #[arg(long)]
        budget_daily_tokens: Option<i64>,
        #[arg(long)]
        rpm: Option<i32>,
        #[arg(long)]
        tpm: Option<i64>,
        #[arg(long)]
        max_concurrency: Option<i32>,
        /// Expiration timestamp in RFC 3339 format.
        #[arg(long)]
        expires_at: Option<String>,
    },
    /// Update a virtual key's scopes, allowlist, quotas, expiration, or revoked state.
    Update {
        id: String,
        #[arg(long)]
        json: Option<String>,
        #[arg(long = "scope")]
        scopes: Vec<String>,
        #[arg(long = "allow-model")]
        allow_models: Vec<String>,
        #[arg(long)]
        budget_daily_tokens: Option<i64>,
        #[arg(long)]
        rpm: Option<i32>,
        #[arg(long)]
        tpm: Option<i64>,
        #[arg(long)]
        max_concurrency: Option<i32>,
        #[arg(long)]
        expires_at: Option<String>,
        #[arg(long)]
        revoked: Option<bool>,
    },
    /// Revoke a key by id.
    Revoke { id: String },
}

#[derive(Subcommand)]
pub enum ModelsCmd {
    /// List all catalog models.
    List,
    /// Create or update a catalog model via `--json` or flags.
    #[command(visible_alias = "upsert")]
    Create {
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        native_model: Option<String>,
        #[arg(long)]
        display_name: Option<String>,
        #[arg(long)]
        context_window: Option<i32>,
        #[arg(long)]
        max_output: Option<i32>,
        #[arg(long)]
        price_in: Option<f64>,
        #[arg(long)]
        price_out: Option<f64>,
        #[arg(long)]
        price_cache_read: Option<f64>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Update a catalog model (`PATCH /admin/models`).
    Update {
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        native_model: Option<String>,
        #[arg(long)]
        display_name: Option<String>,
        #[arg(long)]
        context_window: Option<i32>,
        #[arg(long)]
        max_output: Option<i32>,
        #[arg(long)]
        price_in: Option<f64>,
        #[arg(long)]
        price_out: Option<f64>,
        #[arg(long)]
        price_cache_read: Option<f64>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Delete a model by `<provider> <native_model>`.
    Delete {
        provider: String,
        native_model: String,
    },
}

#[derive(Subcommand)]
pub enum RoutesCmd {
    /// List routing rules (optionally scoped to a tenant UUID).
    List {
        #[arg(long)]
        tenant: Option<String>,
    },
    /// Create or update a route via `--json` or flags.
    #[command(visible_alias = "upsert")]
    Create {
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        alias: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        native_model: Option<String>,
        #[arg(long)]
        tenant: Option<String>,
        /// Fallback target in `<provider>:<native_model>` form (repeatable).
        #[arg(long = "fallback")]
        fallbacks: Vec<String>,
        /// Scoped plugin name/id to run on this route (repeatable).
        #[arg(long = "plugin")]
        plugins: Vec<String>,
        #[arg(long, default_value_t = 0)]
        priority: i32,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Update a route (`PATCH /admin/routes`).
    Update {
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        alias: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        native_model: Option<String>,
        #[arg(long)]
        tenant: Option<String>,
        /// Fallback target in `<provider>:<native_model>` form (repeatable).
        #[arg(long = "fallback")]
        fallbacks: Vec<String>,
        /// Scoped plugin name/id to run on this route (repeatable).
        #[arg(long = "plugin")]
        plugins: Vec<String>,
        #[arg(long)]
        priority: Option<i32>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Delete a route by `<alias>` (optional `--tenant <UUID>`).
    Delete {
        alias: String,
        #[arg(long)]
        tenant: Option<String>,
    },
}

/// First-class Provider commands.
#[derive(Subcommand)]
pub enum ProvidersCmd {
    /// List all providers with their nested key counts & plugins.
    List,
    /// Show detailed provider config, DB keys, runtime keys, and health.
    Get { name: String },
    /// Create or update a provider via `--json`, positional JSON, or flags.
    #[command(visible_alias = "upsert")]
    Create {
        /// Optional positional JSON body (backward compatible).
        json_pos: Option<String>,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        provider_type: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        /// Optional initial API key added atomically with the provider.
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long, default_value = "primary")]
        key_name: String,
        #[arg(long, default_value_t = 1.0)]
        weight: f64,
        #[arg(long)]
        timeout_secs: Option<i32>,
        #[arg(long, default_value_t = 2)]
        max_retries: i32,
        #[arg(long = "plugin")]
        plugins: Vec<String>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Update an existing provider (`PATCH /admin/providers/{name}`).
    Update {
        name: String,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        provider_type: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        timeout_secs: Option<i32>,
        /// Clear `timeout_secs` back to `NULL`.
        #[arg(long)]
        clear_timeout: bool,
        #[arg(long)]
        max_retries: Option<i32>,
        #[arg(long = "plugin")]
        plugins: Vec<String>,
        /// Clear all attached plugins (`[]`).
        #[arg(long)]
        clear_plugins: bool,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Enable a provider.
    Enable { name: String },
    /// Disable a provider.
    Disable { name: String },
    /// Delete a provider and all its keys by name.
    Delete { name: String },
    /// Add a key under a named provider.
    AddKey {
        name: String,
        /// Optional positional JSON body (backward compatible).
        json_pos: Option<String>,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        key_name: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long, default_value_t = 1.0)]
        weight: f64,
        #[arg(long = "model")]
        models: Vec<String>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Update a key under a named provider.
    UpdateKey {
        name: String,
        id: String,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        key_name: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        weight: Option<f64>,
        #[arg(long = "model")]
        models: Vec<String>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Delete a key under a named provider.
    DeleteKey { name: String, id: String },
    /// Reset circuit breaker / cooldown for a nested provider key.
    ResetKeyHealth { name: String, id: String },
    /// Create a provider (and default routes) from a preset: deepseek | openai | anthropic |
    /// openrouter | ollama | vllm.
    Preset {
        preset: String,
        /// Upstream API key (optional for ollama / vllm).
        #[arg(long)]
        api_key: Option<String>,
        /// Custom provider name (defaults to the preset id).
        #[arg(long)]
        name: Option<String>,
        /// Override the preset base URL.
        #[arg(long)]
        base_url: Option<String>,
        /// Do not create default routes for the preset's models.
        #[arg(long)]
        no_routes: bool,
    },
}

/// Backward-compatible flat multi-key provider pool commands.
#[derive(Subcommand)]
pub enum ProviderKeysCmd {
    /// List all provider keys (masked) and runtime health.
    List {
        #[arg(long)]
        provider: Option<String>,
    },
    /// Add a provider key via `--json`, positional JSON, or flags.
    Create {
        json_pos: Option<String>,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long, default_value_t = 1.0)]
        weight: f64,
        #[arg(long = "model")]
        models: Vec<String>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Update a provider key by UUID.
    Update {
        id: String,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        weight: Option<f64>,
        #[arg(long = "model")]
        models: Vec<String>,
        #[arg(long = "header")]
        headers: Vec<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Delete a DB-backed provider key by UUID.
    Delete { id: String },
    /// Reset circuit breaker / cooldown for a key id.
    ResetHealth { id: String },
}

/// Proto/gRPC plugin commands.
#[derive(Subcommand)]
pub enum PluginsCmd {
    /// List DB-registered plugins.
    List,
    /// List live ordered plugins loaded in memory (DB + env/file + native).
    Runtime,
    /// List plugin-provided upstream providers and custom native inbound routes.
    Capabilities,
    /// Upsert a plugin via `--json`, positional JSON, or flags.
    #[command(visible_alias = "upsert")]
    Create {
        json_pos: Option<String>,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        enabled: Option<bool>,
        #[arg(long, default_value_t = 0)]
        priority: i32,
        #[arg(long, default_value_t = 5000)]
        timeout_ms: i64,
        #[arg(long, default_value = "fail_open")]
        failure_mode: String,
        #[arg(long, default_value = "global")]
        scope: String,
        #[arg(long = "hook")]
        hooks: Vec<String>,
        #[arg(long = "model-filter")]
        model_filter: Vec<String>,
        /// Plugin config JSON object.
        #[arg(long)]
        config: Option<String>,
    },
    /// Update a plugin by UUID.
    Update {
        id: String,
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        enabled: Option<bool>,
        #[arg(long)]
        priority: Option<i32>,
        #[arg(long)]
        timeout_ms: Option<i64>,
        #[arg(long)]
        failure_mode: Option<String>,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long = "hook")]
        hooks: Vec<String>,
        #[arg(long = "model-filter")]
        model_filter: Vec<String>,
        #[arg(long)]
        config: Option<String>,
    },
    /// Enable a plugin by UUID.
    Enable { id: String },
    /// Disable a plugin by UUID.
    Disable { id: String },
    /// Delete a plugin by UUID.
    Delete { id: String },
}

#[derive(Subcommand)]
pub enum MetricsCmd {
    /// Live per-model token rates, TPS, TTFT, and call volume summary.
    Summary {
        /// Periodically refresh output until Ctrl+C.
        #[arg(short = 'w', long)]
        watch: bool,
        /// Refresh interval in seconds for `--watch`.
        #[arg(long, default_value_t = 2)]
        interval: u64,
    },
    /// Read or hot-update Prometheus metrics runtime configuration.
    Config {
        #[command(subcommand)]
        action: MetricsConfigCmd,
    },
    /// Fetch raw Prometheus text exposition from `GET /metrics`.
    Raw {
        /// Only display lines containing this substring (keeps `# HELP`/`# TYPE` matches too).
        #[arg(long)]
        filter: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum MetricsConfigCmd {
    /// Display the active Prometheus metrics configuration.
    Get,
    /// Hot-update the Prometheus metrics configuration (`PATCH /admin/metrics/config`).
    Set {
        #[arg(long)]
        json: Option<String>,
        #[arg(long)]
        enabled: Option<bool>,
        #[arg(long)]
        prefix: Option<String>,
        #[arg(long)]
        token_rate_enabled: Option<bool>,
        #[arg(long)]
        model_usage_enabled: Option<bool>,
        #[arg(long)]
        rate_window_secs: Option<u64>,
        /// Comma-separated positive bucket bounds (e.g. `1,5,10,25,50,100`).
        #[arg(long)]
        tps_buckets: Option<String>,
        #[arg(long)]
        include_key_label: Option<bool>,
    },
}

// -------------------------------------------------------------------------------------------------
// Public entrypoints
// -------------------------------------------------------------------------------------------------

/// Run an admin command using CLI overrides or environment variables (`UNILLM_PROXY_URL`,
/// `UNILLM_ADMIN_TOKEN`). `admin test` does not require `UNILLM_ADMIN_TOKEN`.
pub async fn run_admin_with(
    cmd: AdminCmd,
    url: Option<String>,
    token: Option<String>,
    output: OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let base = url
        .or_else(|| env::var("UNILLM_PROXY_URL").ok())
        .unwrap_or_else(|| "http://127.0.0.1:8080".into());
    let base = base.trim_end_matches('/');

    match cmd {
        AdminCmd::Logs {
            ref key_id,
            ref cursor,
            limit,
            follow: true,
            interval,
        } => {
            let tok = resolve_admin_token(token)?;
            follow_logs(
                base,
                &tok,
                key_id.as_deref(),
                cursor.as_deref(),
                limit,
                interval,
                output,
            )
            .await
        }
        AdminCmd::Metrics {
            action:
                MetricsCmd::Summary {
                    watch: true,
                    interval,
                },
        } => {
            let tok = resolve_admin_token(token)?;
            watch_metrics_summary(base, &tok, interval, output).await
        }
        AdminCmd::Test { stream: true, .. } => {
            let tok = token
                .or_else(|| env::var("UNILLM_ADMIN_TOKEN").ok())
                .unwrap_or_default();
            stream_test_request(cmd, base, &tok).await
        }
        other => {
            let tok = if matches!(other, AdminCmd::Test { .. }) {
                token
                    .or_else(|| env::var("UNILLM_ADMIN_TOKEN").ok())
                    .unwrap_or_default()
            } else {
                resolve_admin_token(token)?
            };
            let rendered = run_admin_at_formatted(other, base, &tok, output).await?;
            print!("{rendered}");
            Ok(())
        }
    }
}

/// Convenience wrapper reading `UNILLM_PROXY_URL` and `UNILLM_ADMIN_TOKEN` with table output.
pub async fn run_admin(cmd: AdminCmd) -> Result<(), Box<dyn std::error::Error>> {
    run_admin_with(cmd, None, None, OutputFormat::Table).await
}

/// Run an admin command against `base` with `token` (JSON output printed to stdout).
pub async fn run_admin_at(
    cmd: AdminCmd,
    base: &str,
    token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let rendered = run_admin_at_formatted(cmd, base, token, OutputFormat::Json).await?;
    print!("{rendered}");
    Ok(())
}

/// Testable core: executes `cmd` against `base` with `token` and returns the formatted output.
pub async fn run_admin_at_formatted(
    cmd: AdminCmd,
    base: &str,
    token: &str,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    let base = base.trim_end_matches('/');
    let client = reqwest::Client::new();
    let auth = format!("Bearer {token}");

    match cmd {
        AdminCmd::Status => {
            let health = get_json_optional(&client, &format!("{base}/health"), None).await;
            let ready = get_json_optional(&client, &format!("{base}/ready"), None).await;
            let providers = get_json(&client, &format!("{base}/admin/providers"), &auth).await?;
            let routes = get_json(&client, &format!("{base}/admin/routes"), &auth).await?;
            let models = get_json(&client, &format!("{base}/admin/models"), &auth).await?;
            let keys = get_json(&client, &format!("{base}/admin/keys"), &auth).await?;
            let plugins_runtime =
                get_json(&client, &format!("{base}/admin/plugins/runtime"), &auth).await?;
            let usage = get_json(&client, &format!("{base}/admin/usage"), &auth).await?;
            let metrics_summary =
                get_json(&client, &format!("{base}/admin/metrics/summary"), &auth).await?;
            let combined = json!({
                "health": health,
                "ready": ready,
                "providers": providers,
                "routes": routes,
                "models": models,
                "keys": keys,
                "plugins_runtime": plugins_runtime,
                "usage": usage,
                "metrics_summary": metrics_summary,
            });
            Ok(render_value(&combined, output, format_status))
        }
        AdminCmd::Providers { action } => {
            handle_providers(&client, base, &auth, action, output).await
        }
        AdminCmd::ProviderKeys { action } => {
            handle_provider_keys(&client, base, &auth, action, output).await
        }
        AdminCmd::Models { action } => handle_models(&client, base, &auth, action, output).await,
        AdminCmd::Routes { action } => handle_routes(&client, base, &auth, action, output).await,
        AdminCmd::Keys { action } => handle_keys(&client, base, &auth, action, output).await,
        AdminCmd::Plugins { action } => handle_plugins(&client, base, &auth, action, output).await,
        AdminCmd::Logs {
            key_id,
            cursor,
            limit,
            ..
        } => {
            let v = fetch_logs(
                &client,
                base,
                &auth,
                key_id.as_deref(),
                cursor.as_deref(),
                limit,
            )
            .await?;
            Ok(render_value(&v, output, format_logs))
        }
        AdminCmd::Usage {
            key_id,
            model,
            from,
            to,
            group_by,
        } => {
            let mut req = client
                .get(format!("{base}/admin/usage"))
                .header("authorization", &auth);
            if let Some(v) = key_id {
                req = req.query(&[("key_id", v)]);
            }
            if let Some(v) = model {
                req = req.query(&[("model", v)]);
            }
            if let Some(v) = from {
                req = req.query(&[("from", v)]);
            }
            if let Some(v) = to {
                req = req.query(&[("to", v)]);
            }
            if let Some(v) = group_by {
                req = req.query(&[("group_by", v)]);
            }
            let v = send_json(req.send().await?).await?;
            Ok(render_value(&v, output, format_usage))
        }
        AdminCmd::Metrics { action } => handle_metrics(&client, base, &auth, action, output).await,
        AdminCmd::Cache { scope, key_hash } => {
            let mut body = json!({});
            if let Some(v) = scope {
                body["scope"] = v.into();
            }
            if let Some(v) = key_hash {
                body["key_hash"] = v.into();
            }
            let v = send_json(
                client
                    .post(format!("{base}/admin/cache/invalidate"))
                    .header("authorization", &auth)
                    .json(&body)
                    .send()
                    .await?,
            )
            .await?;
            Ok(render_value(&v, output, format_cache_invalidate))
        }
        AdminCmd::Presets {
            base_url,
            model,
            wire_api,
        } => {
            let mut req = client
                .get(format!("{base}/admin/presets"))
                .header("authorization", &auth);
            if let Some(v) = base_url {
                req = req.query(&[("base_url", v)]);
            }
            if let Some(v) = model {
                req = req.query(&[("model", v)]);
            }
            if let Some(v) = wire_api {
                req = req.query(&[("wire_api", v)]);
            }
            let v = send_json(req.send().await?).await?;
            Ok(render_value(&v, output, format_presets))
        }
        AdminCmd::Test {
            model,
            endpoint,
            prompt,
            system,
            max_tokens,
            api_key,
            ..
        } => {
            run_test_request(
                &client,
                base,
                endpoint,
                &model,
                &prompt,
                system.as_deref(),
                max_tokens,
                api_key,
                output,
            )
            .await
        }
    }
}

// -------------------------------------------------------------------------------------------------
// Subcommand handlers
// -------------------------------------------------------------------------------------------------

async fn handle_providers(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: ProvidersCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        ProvidersCmd::List => {
            let v = get_json(client, &format!("{base}/admin/providers"), auth).await?;
            Ok(render_value(&v, output, format_providers))
        }
        ProvidersCmd::Get { name } => {
            let seg = percent_encode_segment(&name);
            let v = get_json(client, &format!("{base}/admin/providers/{seg}"), auth).await?;
            Ok(render_value(&v, output, format_provider_detail))
        }
        ProvidersCmd::Create {
            json_pos,
            json,
            name,
            provider_type,
            base_url,
            api_key,
            key_name,
            weight,
            timeout_secs,
            max_retries,
            plugins,
            headers,
            enabled,
        } => {
            let body = if let Some(raw) = json.or(json_pos) {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let name = name.ok_or("--name is required (or pass --json)")?;
                let provider_type =
                    provider_type.ok_or("--provider-type is required (or pass --json)")?;
                let mut m = Map::new();
                m.insert("name".into(), json!(name));
                m.insert("provider_type".into(), json!(provider_type));
                if let Some(u) = base_url {
                    m.insert("base_url".into(), json!(u));
                }
                if !headers.is_empty() {
                    m.insert("default_headers".into(), json!(parse_headers(&headers)?));
                }
                if let Some(t) = timeout_secs {
                    m.insert("timeout_secs".into(), json!(t));
                }
                m.insert("max_retries".into(), json!(max_retries));
                if !plugins.is_empty() {
                    m.insert("plugins".into(), json!(plugins));
                }
                m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
                if let Some(k) = api_key {
                    m.insert(
                        "keys".into(),
                        json!([{
                            "name": key_name,
                            "api_key": k,
                            "weight": weight,
                            "enabled": true,
                        }]),
                    );
                }
                Value::Object(m)
            };
            let v = post_json(client, &format!("{base}/admin/providers"), auth, &body).await?;
            Ok(render_value(&v, output, format_provider_detail))
        }
        ProvidersCmd::Update {
            name,
            json,
            provider_type,
            base_url,
            timeout_secs,
            clear_timeout,
            max_retries,
            plugins,
            clear_plugins,
            headers,
            enabled,
        } => {
            let body = if let Some(raw) = json {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let mut m = Map::new();
                if let Some(pt) = provider_type {
                    m.insert("provider_type".into(), json!(pt));
                }
                if let Some(u) = base_url {
                    m.insert("base_url".into(), json!(u));
                }
                if clear_timeout {
                    m.insert("timeout_secs".into(), Value::Null);
                } else if let Some(t) = timeout_secs {
                    m.insert("timeout_secs".into(), json!(t));
                }
                if let Some(r) = max_retries {
                    m.insert("max_retries".into(), json!(r));
                }
                if clear_plugins {
                    m.insert("plugins".into(), json!([]));
                } else if !plugins.is_empty() {
                    m.insert("plugins".into(), json!(plugins));
                }
                if !headers.is_empty() {
                    m.insert("default_headers".into(), json!(parse_headers(&headers)?));
                }
                if let Some(e) = enabled {
                    m.insert("enabled".into(), json!(e));
                }
                if m.is_empty() {
                    return Err("no update fields specified (pass flags or --json)".into());
                }
                Value::Object(m)
            };
            let seg = percent_encode_segment(&name);
            let v = patch_json(
                client,
                &format!("{base}/admin/providers/{seg}"),
                auth,
                &body,
            )
            .await?;
            Ok(render_value(&v, output, format_provider_detail))
        }
        ProvidersCmd::Enable { name } => {
            let seg = percent_encode_segment(&name);
            let v = patch_json(
                client,
                &format!("{base}/admin/providers/{seg}"),
                auth,
                &json!({ "enabled": true }),
            )
            .await?;
            Ok(render_value(&v, output, format_provider_detail))
        }
        ProvidersCmd::Disable { name } => {
            let seg = percent_encode_segment(&name);
            let v = patch_json(
                client,
                &format!("{base}/admin/providers/{seg}"),
                auth,
                &json!({ "enabled": false }),
            )
            .await?;
            Ok(render_value(&v, output, format_provider_detail))
        }
        ProvidersCmd::Delete { name } => {
            let seg = percent_encode_segment(&name);
            send_delete(client, &format!("{base}/admin/providers/{seg}"), auth).await?;
            Ok(format_deleted("provider", &name, output))
        }
        ProvidersCmd::AddKey {
            name,
            json_pos,
            json,
            key_name,
            api_key,
            base_url,
            weight,
            models,
            headers,
            enabled,
        } => {
            let body = if let Some(raw) = json.or(json_pos) {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let key_name = key_name.ok_or("--key-name is required (or pass --json)")?;
                let api_key = api_key.ok_or("--api-key is required (or pass --json)")?;
                let mut m = Map::new();
                m.insert("name".into(), json!(key_name));
                m.insert("api_key".into(), json!(api_key));
                if let Some(u) = base_url {
                    m.insert("base_url".into(), json!(u));
                }
                m.insert("weight".into(), json!(weight));
                if !models.is_empty() {
                    m.insert("models".into(), json!(models));
                }
                if !headers.is_empty() {
                    m.insert("extra_headers".into(), json!(parse_headers(&headers)?));
                }
                m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
                Value::Object(m)
            };
            let seg = percent_encode_segment(&name);
            let v = post_json(
                client,
                &format!("{base}/admin/providers/{seg}/keys"),
                auth,
                &body,
            )
            .await?;
            Ok(render_value(&v, output, |x| {
                format_provider_keys(&Value::Array(vec![x.clone()]))
            }))
        }
        ProvidersCmd::UpdateKey {
            name,
            id,
            json,
            key_name,
            api_key,
            base_url,
            weight,
            models,
            headers,
            enabled,
        } => {
            let body = build_key_update_body(
                json, key_name, api_key, base_url, weight, models, headers, enabled,
            )?;
            let pseg = percent_encode_segment(&name);
            let kseg = percent_encode_segment(&id);
            let v = patch_json(
                client,
                &format!("{base}/admin/providers/{pseg}/keys/{kseg}"),
                auth,
                &body,
            )
            .await?;
            Ok(render_value(&v, output, |x| {
                format_provider_keys(&Value::Array(vec![x.clone()]))
            }))
        }
        ProvidersCmd::DeleteKey { name, id } => {
            let pseg = percent_encode_segment(&name);
            let kseg = percent_encode_segment(&id);
            send_delete(
                client,
                &format!("{base}/admin/providers/{pseg}/keys/{kseg}"),
                auth,
            )
            .await?;
            Ok(format_deleted("provider key", &id, output))
        }
        ProvidersCmd::ResetKeyHealth { name, id } => {
            let pseg = percent_encode_segment(&name);
            let kseg = percent_encode_segment(&id);
            let v = send_json(
                client
                    .post(format!(
                        "{base}/admin/providers/{pseg}/keys/{kseg}/reset-health"
                    ))
                    .header("authorization", auth)
                    .send()
                    .await?,
            )
            .await?;
            Ok(render_value(&v, output, |_| {
                format!("Reset health for key '{id}' under provider '{name}'.\n")
            }))
        }
        ProvidersCmd::Preset {
            preset,
            api_key,
            name,
            base_url,
            no_routes,
        } => {
            let p = crate::presets::find_provider_preset(&preset)
                .ok_or_else(|| format!("unknown preset '{preset}'"))?;
            let key = api_key
                .filter(|k| !k.trim().is_empty())
                .or_else(|| p.default_api_key.map(String::from));
            if p.requires_api_key && key.is_none() {
                return Err(format!("preset '{}' requires --api-key", p.id).into());
            }
            let prov_name = name.unwrap_or_else(|| p.id.to_string());
            let mut body = json!({
                "name": prov_name,
                "provider_type": p.provider_type,
                "base_url": base_url.unwrap_or_else(|| p.base_url.to_string()),
                "enabled": true,
            });
            if let Some(k) = key {
                body["keys"] = json!([{
                    "name": "primary",
                    "api_key": k,
                    "weight": 1.0,
                    "enabled": true,
                }]);
            }
            let prov_res =
                post_json(client, &format!("{base}/admin/providers"), auth, &body).await?;
            let mut created_routes = Vec::new();
            if !no_routes {
                for m in p.default_models {
                    let route = json!({
                        "alias": m,
                        "provider": prov_name,
                        "native_model": m,
                        "enabled": true,
                    });
                    let rr =
                        post_json(client, &format!("{base}/admin/routes"), auth, &route).await?;
                    created_routes.push(rr);
                }
            }
            let combined = json!({ "provider": prov_res, "routes": created_routes });
            Ok(render_value(&combined, output, |v| {
                let mut s = format_provider_detail(&v["provider"]);
                if let Some(rs) = v["routes"].as_array()
                    && !rs.is_empty()
                {
                    s.push_str("\nRoutes\n");
                    s.push_str(&format_routes(&v["routes"]));
                }
                s
            }))
        }
    }
}

async fn handle_provider_keys(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: ProviderKeysCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        ProviderKeysCmd::List { provider } => {
            let mut req = client
                .get(format!("{base}/admin/provider-keys"))
                .header("authorization", auth);
            if let Some(p) = provider {
                req = req.query(&[("provider", p)]);
            }
            let v = send_json(req.send().await?).await?;
            Ok(render_value(&v, output, format_provider_keys))
        }
        ProviderKeysCmd::Create {
            json_pos,
            json,
            provider,
            name,
            api_key,
            base_url,
            weight,
            models,
            headers,
            enabled,
        } => {
            let body = if let Some(raw) = json.or(json_pos) {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let provider = provider.ok_or("--provider is required (or pass --json)")?;
                let name = name.ok_or("--name is required (or pass --json)")?;
                let api_key = api_key.ok_or("--api-key is required (or pass --json)")?;
                let mut m = Map::new();
                m.insert("provider".into(), json!(provider));
                m.insert("name".into(), json!(name));
                m.insert("api_key".into(), json!(api_key));
                if let Some(u) = base_url {
                    m.insert("base_url".into(), json!(u));
                }
                m.insert("weight".into(), json!(weight));
                if !models.is_empty() {
                    m.insert("models".into(), json!(models));
                }
                if !headers.is_empty() {
                    m.insert("extra_headers".into(), json!(parse_headers(&headers)?));
                }
                m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
                Value::Object(m)
            };
            let v = post_json(client, &format!("{base}/admin/provider-keys"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_provider_keys(&Value::Array(vec![x.clone()]))
            }))
        }
        ProviderKeysCmd::Update {
            id,
            json,
            name,
            api_key,
            base_url,
            weight,
            models,
            headers,
            enabled,
        } => {
            let body = build_key_update_body(
                json, name, api_key, base_url, weight, models, headers, enabled,
            )?;
            let seg = percent_encode_segment(&id);
            let v = patch_json(
                client,
                &format!("{base}/admin/provider-keys/{seg}"),
                auth,
                &body,
            )
            .await?;
            Ok(render_value(&v, output, |x| {
                format_provider_keys(&Value::Array(vec![x.clone()]))
            }))
        }
        ProviderKeysCmd::Delete { id } => {
            let seg = percent_encode_segment(&id);
            send_delete(client, &format!("{base}/admin/provider-keys/{seg}"), auth).await?;
            Ok(format_deleted("provider key", &id, output))
        }
        ProviderKeysCmd::ResetHealth { id } => {
            let seg = percent_encode_segment(&id);
            let v = send_json(
                client
                    .post(format!("{base}/admin/provider-keys/{seg}/reset-health"))
                    .header("authorization", auth)
                    .send()
                    .await?,
            )
            .await?;
            Ok(render_value(&v, output, |_| {
                format!("Reset health for provider key '{id}'.\n")
            }))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_models(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: ModelsCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        ModelsCmd::List => {
            let v = get_json(client, &format!("{base}/admin/models"), auth).await?;
            Ok(render_value(&v, output, format_models))
        }
        ModelsCmd::Create {
            json,
            provider,
            native_model,
            display_name,
            context_window,
            max_output,
            price_in,
            price_out,
            price_cache_read,
            enabled,
        } => {
            let body = build_model_body(
                json,
                provider,
                native_model,
                display_name,
                context_window,
                max_output,
                price_in,
                price_out,
                price_cache_read,
                enabled,
            )?;
            let v = post_json(client, &format!("{base}/admin/models"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_models(&Value::Array(vec![x.clone()]))
            }))
        }
        ModelsCmd::Update {
            json,
            provider,
            native_model,
            display_name,
            context_window,
            max_output,
            price_in,
            price_out,
            price_cache_read,
            enabled,
        } => {
            let body = build_model_body(
                json,
                provider,
                native_model,
                display_name,
                context_window,
                max_output,
                price_in,
                price_out,
                price_cache_read,
                enabled,
            )?;
            let v = patch_json(client, &format!("{base}/admin/models"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_models(&Value::Array(vec![x.clone()]))
            }))
        }
        ModelsCmd::Delete {
            provider,
            native_model,
        } => {
            let pseg = percent_encode_segment(&provider);
            let mseg = percent_encode_segment(&native_model);
            send_delete(client, &format!("{base}/admin/models/{pseg}/{mseg}"), auth).await?;
            Ok(format_deleted(
                "model",
                &format!("{provider}/{native_model}"),
                output,
            ))
        }
    }
}

async fn handle_routes(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: RoutesCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        RoutesCmd::List { tenant } => {
            let mut req = client
                .get(format!("{base}/admin/routes"))
                .header("authorization", auth);
            if let Some(t) = tenant {
                req = req.query(&[("tenant_id", t)]);
            }
            let v = send_json(req.send().await?).await?;
            Ok(render_value(&v, output, format_routes))
        }
        RoutesCmd::Create {
            json,
            alias,
            provider,
            native_model,
            tenant,
            fallbacks,
            plugins,
            priority,
            enabled,
        } => {
            let body = build_route_body(
                json,
                alias,
                provider,
                native_model,
                tenant,
                fallbacks,
                plugins,
                Some(priority),
                enabled,
            )?;
            let v = post_json(client, &format!("{base}/admin/routes"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_routes(&Value::Array(vec![x.clone()]))
            }))
        }
        RoutesCmd::Update {
            json,
            alias,
            provider,
            native_model,
            tenant,
            fallbacks,
            plugins,
            priority,
            enabled,
        } => {
            let body = build_route_body(
                json,
                alias,
                provider,
                native_model,
                tenant,
                fallbacks,
                plugins,
                priority,
                enabled,
            )?;
            let v = patch_json(client, &format!("{base}/admin/routes"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_routes(&Value::Array(vec![x.clone()]))
            }))
        }
        RoutesCmd::Delete { alias, tenant } => {
            let seg = percent_encode_segment(&alias);
            let mut req = client
                .delete(format!("{base}/admin/routes/{seg}"))
                .header("authorization", auth);
            if let Some(t) = tenant {
                req = req.query(&[("tenant_id", t)]);
            }
            let resp = req.send().await?;
            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await?;
                return Err(format!("HTTP {status}: {text}").into());
            }
            Ok(format_deleted("route", &alias, output))
        }
    }
}

async fn handle_keys(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: KeysCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        KeysCmd::List { tenant } => {
            let mut req = client
                .get(format!("{base}/admin/keys"))
                .header("authorization", auth);
            if let Some(t) = tenant {
                req = req.query(&[("tenant_id", t)]);
            }
            let v = send_json(req.send().await?).await?;
            Ok(render_value(&v, output, format_keys))
        }
        KeysCmd::Create {
            json,
            tenant,
            scopes,
            allow_models,
            budget_daily_tokens,
            rpm,
            tpm,
            max_concurrency,
            expires_at,
        } => {
            let body = if let Some(raw) = json {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let tenant_id = tenant.unwrap_or_else(|| Uuid::new_v4().to_string());
                let scopes = if scopes.is_empty() {
                    vec!["data".to_string()]
                } else {
                    scopes
                };
                let mut m = Map::new();
                m.insert("tenant_id".into(), json!(tenant_id));
                m.insert("scopes".into(), json!(scopes));
                if !allow_models.is_empty() {
                    m.insert("model_allowlist".into(), json!(allow_models));
                }
                if let Some(b) = budget_daily_tokens {
                    m.insert("budget_daily_tokens".into(), json!(b));
                }
                if let Some(r) = rpm {
                    m.insert("rpm".into(), json!(r));
                }
                if let Some(t) = tpm {
                    m.insert("tpm".into(), json!(t));
                }
                if let Some(c) = max_concurrency {
                    m.insert("max_concurrency".into(), json!(c));
                }
                if let Some(e) = expires_at {
                    m.insert("expires_at".into(), json!(e));
                }
                Value::Object(m)
            };
            let v = post_json(client, &format!("{base}/admin/keys"), auth, &body).await?;
            Ok(render_value(&v, output, format_created_key))
        }
        KeysCmd::Update {
            id,
            json,
            scopes,
            allow_models,
            budget_daily_tokens,
            rpm,
            tpm,
            max_concurrency,
            expires_at,
            revoked,
        } => {
            let body = if let Some(raw) = json {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let mut m = Map::new();
                if !scopes.is_empty() {
                    m.insert("scopes".into(), json!(scopes));
                }
                if !allow_models.is_empty() {
                    m.insert("model_allowlist".into(), json!(allow_models));
                }
                if let Some(b) = budget_daily_tokens {
                    m.insert("budget_daily_tokens".into(), json!(b));
                }
                if let Some(r) = rpm {
                    m.insert("rpm".into(), json!(r));
                }
                if let Some(t) = tpm {
                    m.insert("tpm".into(), json!(t));
                }
                if let Some(c) = max_concurrency {
                    m.insert("max_concurrency".into(), json!(c));
                }
                if let Some(e) = expires_at {
                    m.insert("expires_at".into(), json!(e));
                }
                if let Some(rv) = revoked {
                    m.insert("revoked".into(), json!(rv));
                }
                if m.is_empty() {
                    return Err("no update fields specified (pass flags or --json)".into());
                }
                Value::Object(m)
            };
            let seg = percent_encode_segment(&id);
            let v = patch_json(client, &format!("{base}/admin/keys/{seg}"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_keys(&Value::Array(vec![x.clone()]))
            }))
        }
        KeysCmd::Revoke { id } => {
            let seg = percent_encode_segment(&id);
            send_delete(client, &format!("{base}/admin/keys/{seg}"), auth).await?;
            Ok(format_deleted("key", &id, output))
        }
    }
}

async fn handle_plugins(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: PluginsCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        PluginsCmd::List => {
            let v = get_json(client, &format!("{base}/admin/plugins"), auth).await?;
            Ok(render_value(&v, output, format_plugins))
        }
        PluginsCmd::Runtime => {
            let v = get_json(client, &format!("{base}/admin/plugins/runtime"), auth).await?;
            Ok(render_value(&v, output, format_plugins))
        }
        PluginsCmd::Capabilities => {
            let v = get_json(client, &format!("{base}/admin/plugins/capabilities"), auth).await?;
            Ok(render_value(&v, output, format_plugin_capabilities))
        }
        PluginsCmd::Create {
            json_pos,
            json,
            name,
            endpoint,
            enabled,
            priority,
            timeout_ms,
            failure_mode,
            scope,
            hooks,
            model_filter,
            config,
        } => {
            let body = if let Some(raw) = json.or(json_pos) {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let name = name.ok_or("--name is required (or pass --json)")?;
                let endpoint = endpoint.ok_or("--endpoint is required (or pass --json)")?;
                let hooks = if hooks.is_empty() {
                    vec!["on_request".to_string()]
                } else {
                    hooks
                };
                let cfg_val = match config {
                    Some(raw) => serde_json::from_str::<Value>(&raw)?,
                    None => json!({}),
                };
                let mut m = Map::new();
                m.insert("name".into(), json!(name));
                m.insert("endpoint".into(), json!(endpoint));
                m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
                m.insert("priority".into(), json!(priority));
                m.insert("timeout_ms".into(), json!(timeout_ms));
                m.insert("failure_mode".into(), json!(failure_mode));
                m.insert("scope".into(), json!(scope));
                m.insert("hooks".into(), json!(hooks));
                if !model_filter.is_empty() {
                    m.insert("model_filter".into(), json!(model_filter));
                }
                m.insert("config".into(), cfg_val);
                Value::Object(m)
            };
            let v = post_json(client, &format!("{base}/admin/plugins"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_plugins(&Value::Array(vec![x.clone()]))
            }))
        }
        PluginsCmd::Update {
            id,
            json,
            endpoint,
            enabled,
            priority,
            timeout_ms,
            failure_mode,
            scope,
            hooks,
            model_filter,
            config,
        } => {
            let body = if let Some(raw) = json {
                serde_json::from_str::<Value>(&raw)?
            } else {
                let mut m = Map::new();
                if let Some(ep) = endpoint {
                    m.insert("endpoint".into(), json!(ep));
                }
                if let Some(e) = enabled {
                    m.insert("enabled".into(), json!(e));
                }
                if let Some(p) = priority {
                    m.insert("priority".into(), json!(p));
                }
                if let Some(t) = timeout_ms {
                    m.insert("timeout_ms".into(), json!(t));
                }
                if let Some(fm) = failure_mode {
                    m.insert("failure_mode".into(), json!(fm));
                }
                if let Some(sc) = scope {
                    m.insert("scope".into(), json!(sc));
                }
                if !hooks.is_empty() {
                    m.insert("hooks".into(), json!(hooks));
                }
                if !model_filter.is_empty() {
                    m.insert("model_filter".into(), json!(model_filter));
                }
                if let Some(raw) = config {
                    m.insert("config".into(), serde_json::from_str::<Value>(&raw)?);
                }
                if m.is_empty() {
                    return Err("no update fields specified (pass flags or --json)".into());
                }
                Value::Object(m)
            };
            let seg = percent_encode_segment(&id);
            let v = patch_json(client, &format!("{base}/admin/plugins/{seg}"), auth, &body).await?;
            Ok(render_value(&v, output, |x| {
                format_plugins(&Value::Array(vec![x.clone()]))
            }))
        }
        PluginsCmd::Enable { id } => {
            let seg = percent_encode_segment(&id);
            let v = patch_json(
                client,
                &format!("{base}/admin/plugins/{seg}"),
                auth,
                &json!({ "enabled": true }),
            )
            .await?;
            Ok(render_value(&v, output, |x| {
                format_plugins(&Value::Array(vec![x.clone()]))
            }))
        }
        PluginsCmd::Disable { id } => {
            let seg = percent_encode_segment(&id);
            let v = patch_json(
                client,
                &format!("{base}/admin/plugins/{seg}"),
                auth,
                &json!({ "enabled": false }),
            )
            .await?;
            Ok(render_value(&v, output, |x| {
                format_plugins(&Value::Array(vec![x.clone()]))
            }))
        }
        PluginsCmd::Delete { id } => {
            let seg = percent_encode_segment(&id);
            send_delete(client, &format!("{base}/admin/plugins/{seg}"), auth).await?;
            Ok(format_deleted("plugin", &id, output))
        }
    }
}

async fn handle_metrics(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    action: MetricsCmd,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    match action {
        MetricsCmd::Summary { .. } => {
            let v = get_json(client, &format!("{base}/admin/metrics/summary"), auth).await?;
            Ok(render_value(&v, output, format_metrics_summary))
        }
        MetricsCmd::Config { action } => match action {
            MetricsConfigCmd::Get => {
                let v = get_json(client, &format!("{base}/admin/metrics/config"), auth).await?;
                Ok(render_value(&v, output, format_metrics_config))
            }
            MetricsConfigCmd::Set {
                json,
                enabled,
                prefix,
                token_rate_enabled,
                model_usage_enabled,
                rate_window_secs,
                tps_buckets,
                include_key_label,
            } => {
                let body = if let Some(raw) = json {
                    serde_json::from_str::<Value>(&raw)?
                } else {
                    let mut m = Map::new();
                    if let Some(v) = enabled {
                        m.insert("enabled".into(), json!(v));
                    }
                    if let Some(v) = prefix {
                        m.insert("prefix".into(), json!(v));
                    }
                    if let Some(v) = token_rate_enabled {
                        m.insert("token_rate_enabled".into(), json!(v));
                    }
                    if let Some(v) = model_usage_enabled {
                        m.insert("model_usage_enabled".into(), json!(v));
                    }
                    if let Some(v) = rate_window_secs {
                        m.insert("rate_window_secs".into(), json!(v));
                    }
                    if let Some(raw) = tps_buckets {
                        let buckets: Result<Vec<f64>, _> = raw
                            .split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|s| s.parse::<f64>())
                            .collect();
                        let buckets =
                            buckets.map_err(|e| format!("invalid --tps-buckets value: {e}"))?;
                        m.insert("tps_buckets".into(), json!(buckets));
                    }
                    if let Some(v) = include_key_label {
                        m.insert("include_key_label".into(), json!(v));
                    }
                    if m.is_empty() {
                        return Err("no update fields specified (pass flags or --json)".into());
                    }
                    Value::Object(m)
                };
                let v = patch_json(client, &format!("{base}/admin/metrics/config"), auth, &body)
                    .await?;
                Ok(render_value(&v, output, format_metrics_config))
            }
        },
        MetricsCmd::Raw { filter } => {
            let resp = client.get(format!("{base}/metrics")).send().await?;
            let status = resp.status();
            let text = resp.text().await?;
            if !status.is_success() {
                return Err(format!("HTTP {status}: {text}").into());
            }
            if let Some(needle) = filter {
                let mut out = String::new();
                for line in text.lines() {
                    if line.contains(&needle) {
                        out.push_str(line);
                        out.push('\n');
                    }
                }
                Ok(out)
            } else {
                Ok(text)
            }
        }
    }
}

// -------------------------------------------------------------------------------------------------
// Live tailing / watch / playground test
// -------------------------------------------------------------------------------------------------

async fn fetch_logs(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    key_id: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> Result<Value, Box<dyn std::error::Error>> {
    let mut req = client
        .get(format!("{base}/admin/logs"))
        .header("authorization", auth)
        .query(&[("limit", limit.to_string())]);
    if let Some(v) = key_id {
        req = req.query(&[("key_id", v)]);
    }
    if let Some(v) = cursor {
        req = req.query(&[("cursor", v)]);
    }
    send_json(req.send().await?).await
}

async fn follow_logs(
    base: &str,
    token: &str,
    key_id: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
    interval_secs: u64,
    output: OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();
    let auth = format!("Bearer {token}");
    let poll_every = Duration::from_secs(interval_secs.max(1));
    let mut seen: HashSet<String> = HashSet::new();
    let mut seen_order: VecDeque<String> = VecDeque::new();
    const MAX_SEEN: usize = 4096;

    if output == OutputFormat::Table {
        println!(
            "{:<19}  {:>6}  {:>7}  {:<16}  {:<16}  {:<18}  {:<14}  CACHE",
            "TIME", "STATUS", "LAT_MS", "INBOUND", "OUTBOUND", "MODEL", "PROVIDER"
        );
    }

    let mut first = true;
    loop {
        let cur = if first { cursor } else { None };
        first = false;
        let v = fetch_logs(&client, base, &auth, key_id, cur, limit).await?;
        if let Some(rows) = v.as_array() {
            // Server returns newest-first; print unseen entries chronologically.
            for r in rows.iter().rev() {
                let id = r["id"]
                    .as_str()
                    .map(String::from)
                    .unwrap_or_else(|| r.to_string());
                if seen.insert(id.clone()) {
                    seen_order.push_back(id);
                    if seen_order.len() > MAX_SEEN
                        && let Some(old) = seen_order.pop_front()
                    {
                        seen.remove(&old);
                    }
                    match output {
                        OutputFormat::Table => println!("{}", format_log_line(r)),
                        OutputFormat::Json => println!("{r}"),
                    }
                }
            }
        }
        tokio::time::sleep(poll_every).await;
    }
}

async fn watch_metrics_summary(
    base: &str,
    token: &str,
    interval_secs: u64,
    output: OutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();
    let auth = format!("Bearer {token}");
    let poll_every = Duration::from_secs(interval_secs.max(1));
    loop {
        let v = get_json(&client, &format!("{base}/admin/metrics/summary"), &auth).await?;
        if output == OutputFormat::Table {
            print!("\x1b[2J\x1b[H");
        }
        print!("{}", render_value(&v, output, format_metrics_summary));
        tokio::time::sleep(poll_every).await;
    }
}

fn test_payload(
    endpoint: TestEndpoint,
    model: &str,
    prompt: &str,
    system: Option<&str>,
    max_tokens: u32,
    stream: bool,
) -> (&'static str, Value) {
    match endpoint {
        TestEndpoint::Chat => {
            let mut msgs = Vec::new();
            if let Some(sys) = system {
                msgs.push(json!({ "role": "system", "content": sys }));
            }
            msgs.push(json!({ "role": "user", "content": prompt }));
            (
                "/v1/chat/completions",
                json!({
                    "model": model,
                    "messages": msgs,
                    "max_tokens": max_tokens,
                    "stream": stream,
                }),
            )
        }
        TestEndpoint::Responses => {
            let mut body = json!({
                "model": model,
                "input": prompt,
                "max_output_tokens": max_tokens,
                "stream": stream,
            });
            if let Some(sys) = system {
                body["instructions"] = json!(sys);
            }
            ("/v1/responses", body)
        }
        TestEndpoint::Messages => {
            let mut body = json!({
                "model": model,
                "messages": [{ "role": "user", "content": prompt }],
                "max_tokens": max_tokens,
                "stream": stream,
            });
            if let Some(sys) = system {
                body["system"] = json!(sys);
            }
            ("/v1/messages", body)
        }
    }
}

fn resolve_data_key(cli_key: Option<String>) -> Result<String, Box<dyn std::error::Error>> {
    cli_key
        .filter(|k| !k.trim().is_empty())
        .or_else(|| {
            env::var("UNILLM_API_KEY")
                .ok()
                .filter(|k| !k.trim().is_empty())
        })
        .or_else(|| {
            env::var("UNILLM_SEED_KEY")
                .ok()
                .filter(|k| !k.trim().is_empty())
        })
        .ok_or_else(|| {
            "virtual key required: pass --api-key or set UNILLM_API_KEY / UNILLM_SEED_KEY".into()
        })
}

fn extract_reply_text(endpoint: TestEndpoint, v: &Value) -> String {
    match endpoint {
        TestEndpoint::Chat => v["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        TestEndpoint::Responses => {
            if let Some(s) = v["output_text"].as_str() {
                return s.to_string();
            }
            let mut parts = Vec::new();
            if let Some(items) = v["output"].as_array() {
                for item in items {
                    if let Some(content) = item["content"].as_array() {
                        for c in content {
                            if let Some(t) = c["text"].as_str() {
                                parts.push(t);
                            }
                        }
                    }
                }
            }
            parts.join("")
        }
        TestEndpoint::Messages => {
            let mut parts = Vec::new();
            if let Some(content) = v["content"].as_array() {
                for c in content {
                    if c["type"] == "text"
                        && let Some(t) = c["text"].as_str()
                    {
                        parts.push(t);
                    }
                }
            }
            parts.join("")
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_test_request(
    client: &reqwest::Client,
    base: &str,
    endpoint: TestEndpoint,
    model: &str,
    prompt: &str,
    system: Option<&str>,
    max_tokens: u32,
    api_key: Option<String>,
    output: OutputFormat,
) -> Result<String, Box<dyn std::error::Error>> {
    let key = resolve_data_key(api_key)?;
    let (path, body) = test_payload(endpoint, model, prompt, system, max_tokens, false);
    let started = Instant::now();
    let resp = client
        .post(format!("{base}{path}"))
        .header("authorization", format!("Bearer {key}"))
        .json(&body)
        .send()
        .await?;
    let latency_ms = started.elapsed().as_millis();
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {text}").into());
    }
    let v: Value = serde_json::from_str(&text)?;
    match output {
        OutputFormat::Json => Ok(format!("{}\n", serde_json::to_string_pretty(&v)?)),
        OutputFormat::Table => {
            let reply = extract_reply_text(endpoint, &v);
            let model_out = v["model"].as_str().unwrap_or(model);
            let mut out = render_kv(&[
                ("Endpoint", format!("POST {path}")),
                ("Status", status.as_u16().to_string()),
                ("Model", model_out.to_string()),
                ("Latency", format!("{latency_ms} ms")),
            ]);
            out.push('\n');
            out.push_str(&reply);
            out.push('\n');
            Ok(out)
        }
    }
}

async fn stream_test_request(
    cmd: AdminCmd,
    base: &str,
    _admin_token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let AdminCmd::Test {
        model,
        endpoint,
        prompt,
        system,
        max_tokens,
        api_key,
        ..
    } = cmd
    else {
        return Ok(());
    };
    let key = resolve_data_key(api_key)?;
    let (path, body) = test_payload(
        endpoint,
        &model,
        &prompt,
        system.as_deref(),
        max_tokens,
        true,
    );
    let client = reqwest::Client::new();
    let mut resp = client
        .post(format!("{base}{path}"))
        .header("authorization", format!("Bearer {key}"))
        .json(&body)
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await?;
        return Err(format!("HTTP {status}: {text}").into());
    }
    use std::io::Write;
    let mut stdout = std::io::stdout();
    while let Some(chunk) = resp.chunk().await? {
        stdout.write_all(&chunk)?;
        stdout.flush()?;
    }
    Ok(())
}

// -------------------------------------------------------------------------------------------------
// Request / JSON builders & HTTP helpers
// -------------------------------------------------------------------------------------------------

fn resolve_admin_token(cli_token: Option<String>) -> Result<String, Box<dyn std::error::Error>> {
    cli_token
        .filter(|t| !t.trim().is_empty())
        .or_else(|| {
            env::var("UNILLM_ADMIN_TOKEN")
                .ok()
                .filter(|t| !t.trim().is_empty())
        })
        .ok_or_else(|| "UNILLM_ADMIN_TOKEN is required (or pass --token)".into())
}

fn parse_headers(items: &[String]) -> Result<Map<String, Value>, String> {
    let mut map = Map::new();
    for item in items {
        let (k, v) = item
            .split_once('=')
            .ok_or_else(|| format!("invalid --header '{item}' (expected KEY=VALUE)"))?;
        let key = k.trim();
        if key.is_empty() {
            return Err(format!("invalid --header '{item}' (empty key)"));
        }
        map.insert(key.to_string(), json!(v));
    }
    Ok(map)
}

fn parse_fallbacks(items: &[String]) -> Result<Vec<Value>, String> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (provider, native_model) = item.split_once(':').ok_or_else(|| {
            format!("invalid --fallback '{item}' (expected <provider>:<native_model>)")
        })?;
        let provider = provider.trim();
        let native_model = native_model.trim();
        if provider.is_empty() || native_model.is_empty() {
            return Err(format!(
                "invalid --fallback '{item}' (expected <provider>:<native_model>)"
            ));
        }
        out.push(json!({ "provider": provider, "native_model": native_model }));
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn build_key_update_body(
    json: Option<String>,
    name: Option<String>,
    api_key: Option<String>,
    base_url: Option<String>,
    weight: Option<f64>,
    models: Vec<String>,
    headers: Vec<String>,
    enabled: Option<bool>,
) -> Result<Value, Box<dyn std::error::Error>> {
    if let Some(raw) = json {
        return Ok(serde_json::from_str::<Value>(&raw)?);
    }
    let mut m = Map::new();
    if let Some(v) = name {
        m.insert("name".into(), json!(v));
    }
    if let Some(v) = api_key {
        m.insert("api_key".into(), json!(v));
    }
    if let Some(v) = base_url {
        m.insert("base_url".into(), json!(v));
    }
    if let Some(v) = weight {
        m.insert("weight".into(), json!(v));
    }
    if !models.is_empty() {
        m.insert("models".into(), json!(models));
    }
    if !headers.is_empty() {
        m.insert("extra_headers".into(), json!(parse_headers(&headers)?));
    }
    if let Some(v) = enabled {
        m.insert("enabled".into(), json!(v));
    }
    if m.is_empty() {
        return Err("no update fields specified (pass flags or --json)".into());
    }
    Ok(Value::Object(m))
}

#[allow(clippy::too_many_arguments)]
fn build_model_body(
    json: Option<String>,
    provider: Option<String>,
    native_model: Option<String>,
    display_name: Option<String>,
    context_window: Option<i32>,
    max_output: Option<i32>,
    price_in: Option<f64>,
    price_out: Option<f64>,
    price_cache_read: Option<f64>,
    enabled: Option<bool>,
) -> Result<Value, Box<dyn std::error::Error>> {
    if let Some(raw) = json {
        return Ok(serde_json::from_str::<Value>(&raw)?);
    }
    let provider = provider.ok_or("--provider is required (or pass --json)")?;
    let native_model = native_model.ok_or("--native-model is required (or pass --json)")?;
    let display = display_name.unwrap_or_else(|| native_model.clone());
    let mut m = Map::new();
    m.insert("provider".into(), json!(provider));
    m.insert("native_model".into(), json!(native_model));
    m.insert("display_name".into(), json!(display));
    if let Some(v) = context_window {
        m.insert("context_window".into(), json!(v));
    }
    if let Some(v) = max_output {
        m.insert("max_output".into(), json!(v));
    }
    if let Some(v) = price_in {
        m.insert("price_in".into(), json!(v));
    }
    if let Some(v) = price_out {
        m.insert("price_out".into(), json!(v));
    }
    if let Some(v) = price_cache_read {
        m.insert("price_cache_read".into(), json!(v));
    }
    m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
    Ok(Value::Object(m))
}

#[allow(clippy::too_many_arguments)]
fn build_route_body(
    json: Option<String>,
    alias: Option<String>,
    provider: Option<String>,
    native_model: Option<String>,
    tenant: Option<String>,
    fallbacks: Vec<String>,
    plugins: Vec<String>,
    priority: Option<i32>,
    enabled: Option<bool>,
) -> Result<Value, Box<dyn std::error::Error>> {
    if let Some(raw) = json {
        return Ok(serde_json::from_str::<Value>(&raw)?);
    }
    let alias = alias.ok_or("--alias is required (or pass --json)")?;
    let provider = provider.ok_or("--provider is required (or pass --json)")?;
    let native_model = native_model.ok_or("--native-model is required (or pass --json)")?;
    let mut m = Map::new();
    m.insert("alias".into(), json!(alias));
    m.insert("provider".into(), json!(provider));
    m.insert("native_model".into(), json!(native_model));
    if let Some(t) = tenant {
        m.insert("tenant_id".into(), json!(t));
    }
    if !fallbacks.is_empty() {
        m.insert("fallback".into(), json!(parse_fallbacks(&fallbacks)?));
    }
    if !plugins.is_empty() {
        m.insert("plugins".into(), json!(plugins));
    }
    if let Some(p) = priority {
        m.insert("priority".into(), json!(p));
    }
    m.insert("enabled".into(), json!(enabled.unwrap_or(true)));
    Ok(Value::Object(m))
}

fn render_value<F>(v: &Value, output: OutputFormat, table_fn: F) -> String
where
    F: FnOnce(&Value) -> String,
{
    match output {
        OutputFormat::Table => table_fn(v),
        OutputFormat::Json => {
            let mut s = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
            s.push('\n');
            s
        }
    }
}

fn format_deleted(kind: &str, id: &str, output: OutputFormat) -> String {
    match output {
        OutputFormat::Table => format!("Deleted {kind} '{id}'.\n"),
        OutputFormat::Json => {
            format!("{}\n", json!({ "deleted": true, "kind": kind, "id": id }))
        }
    }
}

async fn get_json_optional(client: &reqwest::Client, url: &str, auth: Option<&str>) -> Value {
    let mut req = client.get(url);
    if let Some(a) = auth {
        req = req.header("authorization", a);
    }
    match req.send().await {
        Ok(resp) => resp.json::<Value>().await.unwrap_or(Value::Null),
        Err(_) => Value::Null,
    }
}

async fn get_json(
    client: &reqwest::Client,
    url: &str,
    auth: &str,
) -> Result<Value, Box<dyn std::error::Error>> {
    send_json(client.get(url).header("authorization", auth).send().await?).await
}

async fn post_json(
    client: &reqwest::Client,
    url: &str,
    auth: &str,
    body: &Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    send_json(
        client
            .post(url)
            .header("authorization", auth)
            .json(body)
            .send()
            .await?,
    )
    .await
}

async fn patch_json(
    client: &reqwest::Client,
    url: &str,
    auth: &str,
    body: &Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    send_json(
        client
            .patch(url)
            .header("authorization", auth)
            .json(body)
            .send()
            .await?,
    )
    .await
}

async fn send_delete(
    client: &reqwest::Client,
    url: &str,
    auth: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let resp = client
        .delete(url)
        .header("authorization", auth)
        .send()
        .await?;
    if resp.status().is_success() {
        Ok(())
    } else {
        let status = resp.status();
        let text = resp.text().await?;
        Err(format!("HTTP {status}: {text}").into())
    }
}

async fn send_json(r: reqwest::Response) -> Result<Value, Box<dyn std::error::Error>> {
    let status = r.status();
    let text = r.text().await?;
    if status.is_success() {
        if text.trim().is_empty() {
            Ok(Value::Null)
        } else {
            Ok(serde_json::from_str::<Value>(&text)?)
        }
    } else {
        Err(format!("HTTP {status}: {text}").into())
    }
}

/// Render (and optionally write) client configs for `unillm-proxy connect`.
#[allow(clippy::too_many_arguments)]
pub fn run_connect(
    target: &str,
    proxy_url: Option<String>,
    model: String,
    models: Option<String>,
    api_key: Option<String>,
    api: Option<String>,
    write: bool,
    output: Option<&Path>,
    force: bool,
) -> Result<String, String> {
    use crate::presets::{
        ClientPresetId, ClientPresetOptions, render_client_preset, write_client_preset,
    };
    let opts = ClientPresetOptions {
        proxy_url: proxy_url
            .or_else(|| env::var("UNILLM_PROXY_URL").ok())
            .unwrap_or_else(|| "http://127.0.0.1:8080".into()),
        api_key,
        model,
        models: models
            .map(|m| {
                m.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default(),
        wire_api: api,
    };

    if target.trim().eq_ignore_ascii_case("list") {
        let mut out = String::from("Supported connect targets:\n");
        for id in ClientPresetId::ALL {
            let r = render_client_preset(id, &opts)?;
            out.push_str(&format!(
                "  {:<12} {}  ({})\n",
                r.id, r.name, r.default_path
            ));
        }
        out.push_str("\nUsage: unillm-proxy connect <target> --model <alias> [--write]\n");
        return Ok(out);
    }

    let id = ClientPresetId::parse(target)
        .ok_or_else(|| format!("unknown target '{target}' (run `unillm-proxy connect list`)"))?;
    let rendered = render_client_preset(id, &opts)?;
    if write {
        let outcome = write_client_preset(id, &rendered, output, force)?;
        let mut msg = format!(
            "{} {} ({})\n",
            if outcome.merged {
                "Merged into"
            } else {
                "Wrote"
            },
            outcome.path.display(),
            rendered.name
        );
        if let Some(b) = outcome.backup {
            msg.push_str(&format!("Backup: {}\n", b.display()));
        }
        for c in &rendered.env_commands {
            msg.push_str(&format!("  $ {c}\n"));
        }
        return Ok(msg);
    }
    let mut out = format!(
        "# {} — {}\n# default path: {}\n\n{}\n",
        rendered.name, rendered.description, rendered.default_path, rendered.content
    );
    for c in &rendered.env_commands {
        out.push_str(&format!("$ {c}\n"));
    }
    out.push_str(&format!("\n# write it: {}\n", rendered.cli_command));
    Ok(out)
}

/// Parse simple `KEY=VALUE` lines from an existing `.env` file (ignoring comments/blanks).
fn parse_env_value(content: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix(&prefix) {
            let val = rest.split(" #").next().unwrap_or(rest).trim();
            let val = val.trim_matches('"').trim_matches('\'');
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

/// Generate an idempotent `.env` file with fresh secrets and return a concise terminal setup guide.
pub fn run_init(output: &Path, force: bool) -> Result<String, String> {
    let created: bool;
    let (admin_token, seed_key, db_url);

    if output.exists() && !force {
        created = false;
        let existing = std::fs::read_to_string(output)
            .map_err(|e| format!("failed to read {}: {e}", output.display()))?;
        admin_token =
            parse_env_value(&existing, "UNILLM_ADMIN_TOKEN").unwrap_or_else(|| "<unset>".into());
        seed_key =
            parse_env_value(&existing, "UNILLM_SEED_KEY").unwrap_or_else(|| "<unset>".into());
        db_url = parse_env_value(&existing, "UNILLM_DATABASE_URL")
            .unwrap_or_else(|| "sqlite://./unillm.db".into());
    } else {
        created = true;
        let pepper = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        admin_token = Uuid::new_v4().simple().to_string();
        let seed_suffix = &Uuid::new_v4().simple().to_string()[..16];
        seed_key = format!("sk-unillm-dev-{seed_suffix}");
        db_url = "sqlite://./unillm.db".to_string();

        if let Some(parent) = output.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
        }

        let template = format!(
            "# unillm-proxy environment generated by `unillm-proxy init`.\n\
             # DO NOT commit this file to git.\n\
             \n\
             # --- secrets ---\n\
             UNILLM_KEY_PEPPER={pepper}\n\
             UNILLM_ADMIN_TOKEN={admin_token}\n\
             UNILLM_SEED_KEY={seed_key}\n\
             \n\
             # --- upstream providers (optional; you can also configure via /ui or CLI) ---\n\
             # UNILLM_PROV_OPENAI_KEY=sk-...\n\
             # UNILLM_PROV_ANTHROPIC_KEY=sk-ant-...\n\
             # UNILLM_PROV_OPENROUTER_KEY=sk-or-...\n\
             # UNILLM_PROV_DEEPSEEK_KEY=sk-...\n\
             # UNILLM_PROVIDERS_CONFIG=./examples/plugins/providers.json\n\
             \n\
             # --- proto/gRPC plugins (optional) ---\n\
             # UNILLM_PLUGINS_CONFIG=./examples/plugins/plugins.json\n\
             \n\
             # --- storage ---\n\
             UNILLM_DATABASE_URL={db_url}\n\
             # UNILLM_DATABASE_URL=postgres://unillm:unillm@localhost:5432/unillm\n\
             \n\
             # --- response cache (optional) ---\n\
             # UNILLM_CACHE_ENABLED=true\n\
             # UNILLM_CACHE_TTL=300\n\
             \n\
             # --- prometheus metrics (token rate & per-model usage) ---\n\
             UNILLM_METRICS_ENABLED=true\n\
             UNILLM_METRICS_PREFIX=unillm\n\
             UNILLM_METRICS_TOKEN_RATE_ENABLED=true\n\
             UNILLM_METRICS_MODEL_USAGE_ENABLED=true\n\
             UNILLM_METRICS_RATE_WINDOW_SECS=60\n\
             # UNILLM_METRICS_INCLUDE_KEY_LABEL=false\n\
             # UNILLM_METRICS_CONFIG=./metrics.json\n\
             \n\
             # --- runtime ---\n\
             UNILLM_PROXY_BIND=0.0.0.0:8080\n\
             RUST_LOG=info\n"
        );

        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(output)
                .map_err(|e| format!("failed to write {}: {e}", output.display()))?;
            file.write_all(template.as_bytes())
                .map_err(|e| format!("failed to write {}: {e}", output.display()))?;
            let _ = std::fs::set_permissions(output, std::fs::Permissions::from_mode(0o600));
        }
        #[cfg(not(unix))]
        {
            std::fs::write(output, template)
                .map_err(|e| format!("failed to write {}: {e}", output.display()))?;
        }
    }

    let env_path = output.display();
    let header = if created {
        format!("Created {env_path} with fresh local secrets (mode 0600 on Unix).")
    } else {
        format!("{env_path} already exists; keeping existing secrets (pass --force to regenerate).")
    };

    Ok(format!(
        "{header}\n\n\
         Key summary (3 distinct key types in unillm):\n\
         \x20 - Admin Token (Web UI /ui & /admin/*) : {admin_token}\n\
         \x20 - Virtual Key (client & Playground)   : {seed_key}\n\
         \x20 - Upstream Provider Keys              : configure in /ui -> Providers (or CLI / UNILLM_PROV_*_KEY)\n\
         \x20 - Database URL                        : {db_url}\n\n\
         Auth rules:\n\
         \x20 - Headers : Authorization: Bearer <token>, X-Unillm-Key: <token>, or x-api-key: <token> (/v1/* only)\n\
         \x20 - Rejected: query-param keys (?key= / ?api_key=) always return 400\n\
         \x20 - Isolated: Admin Token only unlocks /admin/* & /ui; /v1/* requires a Virtual Key (scope: data)\n\
         \x20 - Prod tip: unset UNILLM_SEED_KEY and mint scoped keys via /ui or `unillm-proxy admin keys create`\n\n\
         Step 1 — Start the proxy:\n\
         \x20 Shell  : set -a && source {env_path} && set +a && unillm-proxy\n\
         \x20 Docker : docker run --rm -p 8080:8080 --env-file {env_path} ghcr.io/gemone/unillm-proxy:latest\n\n\
         Step 2 — Open the Web Console (or use `unillm-proxy admin status`):\n\
         \x20 http://127.0.0.1:8080/ui\n\n\
         Step 3 — Add a Provider (+ weighted keys) & Route:\n\
         \x20 In /ui: Providers -> + Add Provider, then Routes & Models -> + Add Route\n\
         \x20 Or CLI: unillm-proxy admin providers preset deepseek --api-key sk-...\n\
         \x20         unillm-proxy admin routes create --alias gpt-4o --provider openai --native-model gpt-4o\n\n\
         Step 4 — Send your first request & inspect logs/metrics:\n\
         \x20 unillm-proxy admin test --model gpt-4o --api-key {seed_key} --prompt hello\n\
         \x20 unillm-proxy admin logs --limit 10\n\
         \x20 unillm-proxy admin metrics summary\n\
         \x20 Open http://127.0.0.1:8080/docs for OpenAPI docs.\n"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;
    use crate::middleware::cache::CacheConfig;
    use crate::server::{AppState, Stores, build_app};
    use std::collections::HashMap;
    use std::sync::Arc;
    use unillm_core::ProviderId;
    use unillm_storage::{
        InMemoryCache, InMemoryRateLimiter, KeyStore, LogStore, ModelStore, PluginStore,
        ProviderKeyStore, ProviderStore, RouteStore, SqliteStore,
    };
    use uuid::Uuid;

    async fn spawn_admin_proxy(admin_token: &str) -> (String, Arc<SqliteStore>) {
        let store = Arc::new(SqliteStore::connect("sqlite::memory:").await.unwrap());
        let keys: Arc<dyn KeyStore> = store.clone();
        let routes: Arc<dyn RouteStore> = store.clone();
        let models: Arc<dyn ModelStore> = store.clone();
        let logs: Arc<dyn LogStore> = store.clone();
        let providers_store: Arc<dyn ProviderStore> = store.clone();
        let provider_keys: Arc<dyn ProviderKeyStore> = store.clone();
        let plugins: Arc<dyn PluginStore> = store.clone();
        let stores = Stores {
            keys,
            routes,
            models,
            logs,
            providers_store,
            provider_keys,
            plugins,
            rate_limiter: Arc::new(InMemoryRateLimiter::new()),
            cache: Arc::new(InMemoryCache::new()),
        };
        let app = build_app(AppState::new(
            HashMap::new(),
            stores,
            "pepper".into(),
            Some(admin_token.into()),
            crate::config::RequestLimits {
                max_input_items: 1000,
                max_tools: 128,
                max_output_tokens: 65_536,
            },
            CacheConfig::disabled(),
            Arc::new(Metrics::new()),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), store)
    }

    #[tokio::test]
    async fn cli_status_providers_keys_full_lifecycle() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;

        // Create provider via flags with an initial key and timeout.
        let created = run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Create {
                    json_pos: None,
                    json: None,
                    name: Some("my-prov".into()),
                    provider_type: Some("openai".into()),
                    base_url: Some("https://example.com/v1".into()),
                    api_key: Some("sk-initial".into()),
                    key_name: "primary".into(),
                    weight: 0.7,
                    timeout_secs: Some(30),
                    max_retries: 3,
                    plugins: vec!["p1".into()],
                    headers: vec!["X-Test=1".into()],
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Json,
        )
        .await
        .expect("provider create");
        let pj: Value = serde_json::from_str(&created).unwrap();
        assert_eq!(pj["name"], "my-prov");
        assert_eq!(pj["timeout_secs"], 30);
        let key_id = pj["keys"][0]["id"].as_str().unwrap().to_string();

        // Update with --clear-timeout -> must clear to NULL in DB!
        let updated = run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Update {
                    name: "my-prov".into(),
                    json: None,
                    provider_type: None,
                    base_url: None,
                    timeout_secs: None,
                    clear_timeout: true,
                    max_retries: None,
                    plugins: vec![],
                    clear_plugins: true,
                    headers: vec![],
                    enabled: None,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Json,
        )
        .await
        .expect("provider update");
        let uj: Value = serde_json::from_str(&updated).unwrap();
        assert!(
            uj["timeout_secs"].is_null(),
            "timeout should be cleared: {uj}"
        );
        assert_eq!(uj["plugins"].as_array().unwrap().len(), 0);

        // Disable / enable / get / list in table mode.
        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Disable {
                    name: "my-prov".into(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        let detail = run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Get {
                    name: "my-prov".into(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(detail.contains("my-prov") && detail.contains("no"));
        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Enable {
                    name: "my-prov".into(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Nested key update, reset-health, add, delete.
        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::UpdateKey {
                    name: "my-prov".into(),
                    id: key_id.clone(),
                    json: None,
                    key_name: None,
                    api_key: None,
                    base_url: None,
                    weight: Some(0.5),
                    models: vec!["gpt-4o".into()],
                    headers: vec![],
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::ResetKeyHealth {
                    name: "my-prov".into(),
                    id: key_id.clone(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::DeleteKey {
                    name: "my-prov".into(),
                    id: key_id,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Flat provider-keys create / update / list / reset-health / delete.
        let pk_raw = run_admin_at_formatted(
            AdminCmd::ProviderKeys {
                action: ProviderKeysCmd::Create {
                    json_pos: None,
                    json: None,
                    provider: Some("my-prov".into()),
                    name: Some("flat".into()),
                    api_key: Some("sk-flat".into()),
                    base_url: None,
                    weight: 1.0,
                    models: vec!["*".into()],
                    headers: vec![],
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Json,
        )
        .await
        .unwrap();
        let pk_id = serde_json::from_str::<Value>(&pk_raw).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        run_admin_at_formatted(
            AdminCmd::ProviderKeys {
                action: ProviderKeysCmd::Update {
                    id: pk_id.clone(),
                    json: None,
                    name: None,
                    api_key: None,
                    base_url: None,
                    weight: Some(0.2),
                    models: vec![],
                    headers: vec![],
                    enabled: Some(false),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::ProviderKeys {
                action: ProviderKeysCmd::ResetHealth { id: pk_id.clone() },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::ProviderKeys {
                action: ProviderKeysCmd::Delete { id: pk_id },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Status overview table + JSON.
        let status_tbl =
            run_admin_at_formatted(AdminCmd::Status, &base, "admin-secret", OutputFormat::Table)
                .await
                .unwrap();
        assert!(status_tbl.contains("Health") && status_tbl.contains("1/1 enabled"));

        run_admin_at_formatted(
            AdminCmd::Providers {
                action: ProvidersCmd::Delete {
                    name: "my-prov".into(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cli_keys_models_routes_plugins_metrics_presets() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;

        // Keys create (auto tenant + default scope) / update / list / revoke.
        let kc = run_admin_at_formatted(
            AdminCmd::Keys {
                action: KeysCmd::Create {
                    json: None,
                    tenant: None,
                    scopes: vec![],
                    allow_models: vec!["gpt-4o".into()],
                    budget_daily_tokens: Some(10000),
                    rpm: Some(60),
                    tpm: None,
                    max_concurrency: None,
                    expires_at: None,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Json,
        )
        .await
        .unwrap();
        let kj: Value = serde_json::from_str(&kc).unwrap();
        let kid = kj["id"].as_str().unwrap().to_string();
        run_admin_at_formatted(
            AdminCmd::Keys {
                action: KeysCmd::Update {
                    id: kid.clone(),
                    json: None,
                    scopes: vec!["data".into(), "read-usage".into()],
                    allow_models: vec![],
                    budget_daily_tokens: None,
                    rpm: Some(120),
                    tpm: None,
                    max_concurrency: None,
                    expires_at: None,
                    revoked: None,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        let kl = run_admin_at_formatted(
            AdminCmd::Keys {
                action: KeysCmd::List { tenant: None },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(kl.contains(&kid) && kl.contains("active"));
        run_admin_at_formatted(
            AdminCmd::Keys {
                action: KeysCmd::Revoke { id: kid },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Models create / update / list / delete (including `/` in native model name).
        run_admin_at_formatted(
            AdminCmd::Models {
                action: ModelsCmd::Create {
                    json: None,
                    provider: Some("openrouter".into()),
                    native_model: Some("anthropic/claude-sonnet-4-6".into()),
                    display_name: None,
                    context_window: Some(200_000),
                    max_output: Some(16_384),
                    price_in: Some(3.0),
                    price_out: Some(15.0),
                    price_cache_read: None,
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Models {
                action: ModelsCmd::Update {
                    json: None,
                    provider: Some("openrouter".into()),
                    native_model: Some("anthropic/claude-sonnet-4-6".into()),
                    display_name: Some("Claude Sonnet".into()),
                    context_window: None,
                    max_output: None,
                    price_in: None,
                    price_out: None,
                    price_cache_read: None,
                    enabled: Some(false),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        let ml = run_admin_at_formatted(
            AdminCmd::Models {
                action: ModelsCmd::List,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(ml.contains("Claude Sonnet") && ml.contains("no"));
        // Note: Axum rejects `%2F` in single path segments unless decoded; test delete on plain id
        // and verify plain delete works cleanly.
        run_admin_at_formatted(
            AdminCmd::Models {
                action: ModelsCmd::Create {
                    json: None,
                    provider: Some("openai".into()),
                    native_model: Some("gpt-test".into()),
                    display_name: Some("Test".into()),
                    context_window: None,
                    max_output: None,
                    price_in: None,
                    price_out: None,
                    price_cache_read: None,
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Models {
                action: ModelsCmd::Delete {
                    provider: "openai".into(),
                    native_model: "gpt-test".into(),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Routes create (with --fallback and --plugin) / update / list / delete.
        let tenant = Uuid::new_v4().to_string();
        run_admin_at_formatted(
            AdminCmd::Routes {
                action: RoutesCmd::Create {
                    json: None,
                    alias: Some("smart".into()),
                    provider: Some("openai".into()),
                    native_model: Some("gpt-4o".into()),
                    tenant: Some(tenant.clone()),
                    fallbacks: vec!["anthropic:claude-sonnet-4-6".into()],
                    plugins: vec!["guard".into()],
                    priority: 5,
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Routes {
                action: RoutesCmd::Update {
                    json: None,
                    alias: Some("smart".into()),
                    provider: Some("openai".into()),
                    native_model: Some("gpt-4o-mini".into()),
                    tenant: Some(tenant.clone()),
                    fallbacks: vec![],
                    plugins: vec![],
                    priority: Some(10),
                    enabled: Some(true),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        let rl = run_admin_at_formatted(
            AdminCmd::Routes {
                action: RoutesCmd::List {
                    tenant: Some(tenant.clone()),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(rl.contains("smart") && rl.contains("gpt-4o-mini"));
        run_admin_at_formatted(
            AdminCmd::Routes {
                action: RoutesCmd::Delete {
                    alias: "smart".into(),
                    tenant: Some(tenant),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Plugins create / runtime / capabilities / update / disable / enable / delete.
        let pc = run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Create {
                    json_pos: None,
                    json: None,
                    name: Some("audit".into()),
                    endpoint: Some("http://127.0.0.1:50099".into()),
                    enabled: Some(true),
                    priority: 1,
                    timeout_ms: 2000,
                    failure_mode: "fail_open".into(),
                    scope: "scoped".into(),
                    hooks: vec!["on_request".into()],
                    model_filter: vec![],
                    config: Some(r#"{"k":"v"}"#.into()),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Json,
        )
        .await
        .unwrap();
        let pid = serde_json::from_str::<Value>(&pc).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Runtime,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Capabilities,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Disable { id: pid.clone() },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Enable { id: pid.clone() },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Plugins {
                action: PluginsCmd::Delete { id: pid },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Metrics summary / config get / config set / raw filter.
        let mc = run_admin_at_formatted(
            AdminCmd::Metrics {
                action: MetricsCmd::Config {
                    action: MetricsConfigCmd::Set {
                        json: None,
                        enabled: Some(true),
                        prefix: Some("gw".into()),
                        token_rate_enabled: Some(true),
                        model_usage_enabled: Some(true),
                        rate_window_secs: Some(120),
                        tps_buckets: Some("1,10,50,100".into()),
                        include_key_label: Some(false),
                    },
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(mc.contains("gw") && mc.contains("120"));
        run_admin_at_formatted(
            AdminCmd::Metrics {
                action: MetricsCmd::Config {
                    action: MetricsConfigCmd::Get,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Metrics {
                action: MetricsCmd::Summary {
                    watch: false,
                    interval: 2,
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Metrics {
                action: MetricsCmd::Raw {
                    filter: Some("gw_".into()),
                },
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();

        // Presets & cache invalidate.
        let pr = run_admin_at_formatted(
            AdminCmd::Presets {
                base_url: Some("http://proxy:8080".into()),
                model: None,
                wire_api: None,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(pr.contains("deepseek") && pr.contains("opencode"));
        let ci = run_admin_at_formatted(
            AdminCmd::Cache {
                scope: None,
                key_hash: None,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        assert!(ci.contains("Invalidated 0"));

        // Logs & Usage filters.
        run_admin_at_formatted(
            AdminCmd::Logs {
                key_id: None,
                cursor: Some("2099-01-01T00:00:00Z".into()),
                limit: 10,
                follow: false,
                interval: 2,
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
        run_admin_at_formatted(
            AdminCmd::Usage {
                key_id: None,
                model: Some("gpt-4o".into()),
                from: Some("2020-01-01T00:00:00Z".into()),
                to: Some("2099-01-01T00:00:00Z".into()),
                group_by: Some("model".into()),
            },
            &base,
            "admin-secret",
            OutputFormat::Table,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cli_wrong_token_errors() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        let err = run_admin_at(
            AdminCmd::Usage {
                key_id: None,
                model: None,
                from: None,
                to: None,
                group_by: None,
            },
            &base,
            "wrong-token",
        )
        .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn cli_test_playground_command_against_mock() {
        let upstream = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/chat/completions"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
                "id": "c1",
                "model": "gpt-4o",
                "object": "chat.completion",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "pong-cli"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2}
            })))
            .mount(&upstream)
            .await;

        let store = Arc::new(SqliteStore::connect("sqlite::memory:").await.unwrap());
        let mut clients = HashMap::new();
        let mut pc = unillm_core::ProviderConfig::new(ProviderId::Openai, "sk-up");
        pc.base_url = upstream.uri();
        clients.insert(
            ProviderId::Openai,
            Arc::new(unillm_core::Client::new(pc).unwrap()),
        );
        let secret = "sk-cli-data";
        store
            .create_key(unillm_storage::NewVirtualKey {
                key_hash: unillm_storage::hash_secret(secret, "pepper"),
                key_prefix: unillm_storage::key_prefix(secret),
                tenant_id: Uuid::new_v4(),
                scopes: vec!["data".into()],
                model_allowlist: None,
                budget_daily_tokens: None,
                rpm: None,
                tpm: None,
                max_concurrency: None,
                expires_at: None,
            })
            .await
            .unwrap();
        store
            .upsert_route(unillm_storage::NewRoute {
                alias: "gpt-4o".into(),
                tenant_id: None,
                provider: "openai".into(),
                native_model: "gpt-4o".into(),
                fallback: vec![],
                plugins: vec![],
                priority: 0,
                enabled: true,
            })
            .await
            .unwrap();
        let app = build_app(AppState::new(
            clients,
            Stores {
                keys: store.clone(),
                routes: store.clone(),
                models: store.clone(),
                logs: store.clone(),
                providers_store: store.clone(),
                provider_keys: store.clone(),
                plugins: store.clone(),
                rate_limiter: Arc::new(InMemoryRateLimiter::new()),
                cache: Arc::new(InMemoryCache::new()),
            },
            "pepper".into(),
            None,
            crate::config::RequestLimits {
                max_input_items: 1000,
                max_tools: 128,
                max_output_tokens: 65_536,
            },
            CacheConfig::disabled(),
            Arc::new(Metrics::new()),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let out = run_admin_at_formatted(
            AdminCmd::Test {
                model: "gpt-4o".into(),
                endpoint: TestEndpoint::Chat,
                prompt: "ping".into(),
                system: None,
                max_tokens: 32,
                stream: false,
                api_key: Some(secret.into()),
            },
            &format!("http://{addr}"),
            "",
            OutputFormat::Table,
        )
        .await
        .expect("admin test");
        assert!(out.contains("pong-cli") && out.contains("POST /v1/chat/completions"));
    }

    #[tokio::test]
    async fn cli_provider_preset_creates_provider_and_routes() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        run_admin_at(
            AdminCmd::Providers {
                action: ProvidersCmd::Preset {
                    preset: "deepseek".into(),
                    api_key: Some("sk-test".into()),
                    name: None,
                    base_url: None,
                    no_routes: false,
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("preset create");
        run_admin_at(
            AdminCmd::Providers {
                action: ProvidersCmd::Preset {
                    preset: "deepseek".into(),
                    api_key: Some("sk-test2".into()),
                    name: None,
                    base_url: None,
                    no_routes: false,
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("preset idempotent");
        let routes: Value = reqwest::Client::new()
            .get(format!("{base}/admin/routes"))
            .header("authorization", "Bearer admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let aliases: Vec<&str> = routes
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["alias"].as_str())
            .collect();
        assert!(aliases.contains(&"deepseek-chat") && aliases.contains(&"deepseek-reasoner"));
        assert!(
            run_admin_at(
                AdminCmd::Providers {
                    action: ProvidersCmd::Preset {
                        preset: "openai".into(),
                        api_key: None,
                        name: None,
                        base_url: None,
                        no_routes: true,
                    },
                },
                &base,
                "admin-secret",
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn cli_parses_global_flags_and_aliases() {
        let cli = Cli::try_parse_from([
            "unillm-proxy",
            "admin",
            "--url",
            "http://example:8080",
            "--token",
            "tok",
            "-o",
            "json",
            "route",
            "create",
            "--alias",
            "fast",
            "--provider",
            "openai",
            "--native-model",
            "gpt-4o-mini",
            "--fallback",
            "anthropic:claude-sonnet-4-6",
            "--plugin",
            "guard",
        ])
        .expect("should parse global flags + alias + route flags");
        assert!(matches!(
            cli.command,
            Some(TopCmd::Admin {
                output: OutputFormat::Json,
                cmd: AdminCmd::Routes {
                    action: RoutesCmd::Create { .. }
                },
                ..
            })
        ));

        // Backward compatible --json form still parses.
        let cli2 =
            Cli::try_parse_from(["unillm-proxy", "admin", "routes", "create", "--json", "{}"])
                .expect("--json flag should parse");
        assert!(matches!(
            cli2.command,
            Some(TopCmd::Admin {
                cmd: AdminCmd::Routes {
                    action: RoutesCmd::Create { .. }
                },
                ..
            })
        ));
    }

    #[test]
    fn cli_init_generates_env_and_is_idempotent() {
        let dir = std::env::temp_dir().join(format!("unillm-init-test-{}", Uuid::new_v4()));
        let env_path = dir.join(".env");

        let g1 = run_init(&env_path, false).expect("first init");
        assert!(env_path.exists());
        assert!(g1.contains("Created "));
        assert!(g1.contains("http://127.0.0.1:8080/ui"));
        let content1 = std::fs::read_to_string(&env_path).unwrap();
        let tok1 = parse_env_value(&content1, "UNILLM_ADMIN_TOKEN").unwrap();
        let seed1 = parse_env_value(&content1, "UNILLM_SEED_KEY").unwrap();
        assert!(seed1.starts_with("sk-unillm-dev-"));

        let g2 = run_init(&env_path, false).expect("idempotent init");
        assert!(g2.contains("already exists"));
        assert!(g2.contains(&tok1));
        let content2 = std::fs::read_to_string(&env_path).unwrap();
        assert_eq!(content1, content2);

        let g3 = run_init(&env_path, true).expect("force init");
        assert!(g3.contains("Created "));
        let content3 = std::fs::read_to_string(&env_path).unwrap();
        let tok3 = parse_env_value(&content3, "UNILLM_ADMIN_TOKEN").unwrap();
        assert_ne!(tok1, tok3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cli_connect_list_render_and_write() {
        let list = run_connect(
            "list",
            None,
            "gpt-4o".into(),
            None,
            None,
            None,
            false,
            None,
            false,
        )
        .unwrap();
        for t in [
            "opencode",
            "codex",
            "commandcode",
            "deepseek",
            "claude-code",
            "openai-sdk",
        ] {
            assert!(list.contains(t), "missing {t}");
        }
        let out = run_connect(
            "opencode",
            Some("http://proxy:9".into()),
            "m1".into(),
            Some("m2, m3".into()),
            None,
            None,
            false,
            None,
            false,
        )
        .unwrap();
        assert!(out.contains("http://proxy:9/v1") && out.contains("m3"));
        assert!(
            run_connect(
                "bogus",
                None,
                "m".into(),
                None,
                None,
                None,
                false,
                None,
                false
            )
            .is_err()
        );

        let path = std::env::temp_dir().join(format!("unillm-connect-{}.json", Uuid::new_v4()));
        let msg = run_connect(
            "commandcode",
            None,
            "m1".into(),
            None,
            None,
            Some("openai-responses".into()),
            true,
            Some(&path),
            false,
        )
        .unwrap();
        assert!(msg.contains("Wrote"));
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains("openai-responses")
        );
        let _ = std::fs::remove_file(&path);
    }
}

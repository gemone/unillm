//! Terminal output formatting and URL path helpers for the `unillm-proxy admin` CLI.
//!
//! Zero extra dependencies: renders clean aligned ASCII tables and key-value blocks for human
//! operators while preserving `--output json` (`-o json`) for scripting (`jq`, CI, automation).

use clap::ValueEnum;
use serde_json::Value;

/// Output mode for `unillm-proxy admin` commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum OutputFormat {
    /// Human-readable tables and summaries (default).
    #[default]
    Table,
    /// Pretty-printed JSON (or NDJSON for `logs --follow`).
    Json,
}

/// Percent-encode a single URL path segment according to RFC 3986 unreserved characters
/// (`A-Z a-z 0-9 - _ . ~`), so model IDs containing `/` (e.g. `anthropic/claude-sonnet-4-6`)
/// stay inside one path segment.
pub fn percent_encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Unicode-char-safe truncation with ellipsis.
pub fn truncate(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    if max_chars == 1 {
        return "…".to_string();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

/// Render an aligned column table without ANSI codes or external crates.
pub fn render_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    if rows.is_empty() {
        return "(none)\n".to_string();
    }
    let cols = headers.len();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().take(cols).enumerate() {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }

    let mut out = String::new();
    for (i, h) in headers.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        let pad = widths[i].saturating_sub(h.chars().count());
        out.push_str(h);
        for _ in 0..pad {
            out.push(' ');
        }
    }
    out.push('\n');

    for (i, w) in widths.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        for _ in 0..*w {
            out.push('-');
        }
    }
    out.push('\n');

    for row in rows {
        for (i, w) in widths.iter().enumerate() {
            if i > 0 {
                out.push_str("  ");
            }
            let cell = row.get(i).map(String::as_str).unwrap_or("");
            out.push_str(cell);
            let pad = w.saturating_sub(cell.chars().count());
            for _ in 0..pad {
                out.push(' ');
            }
        }
        out.push('\n');
    }
    out
}

/// Render an aligned key/value summary block.
pub fn render_kv(pairs: &[(&str, String)]) -> String {
    if pairs.is_empty() {
        return String::new();
    }
    let max_k = pairs
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0);
    let mut out = String::new();
    for (k, v) in pairs {
        let pad = max_k.saturating_sub(k.chars().count());
        out.push_str(k);
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str(" : ");
        out.push_str(v);
        out.push('\n');
    }
    out
}

fn s(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::String(x)) => x.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => "-".to_string(),
    }
}

fn s_opt(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::Null) | None => "-".to_string(),
        Some(Value::String(x)) if x.is_empty() => "-".to_string(),
        Some(Value::String(x)) => x.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(other) => other.to_string(),
    }
}

fn bool_str(v: &Value, key: &str) -> String {
    match v.get(key).and_then(Value::as_bool) {
        Some(true) => "yes".to_string(),
        Some(false) => "no".to_string(),
        None => "-".to_string(),
    }
}

fn list_str(v: &Value, key: &str) -> String {
    match v.get(key).and_then(Value::as_array) {
        Some(arr) if !arr.is_empty() => arr
            .iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect::<Vec<_>>()
            .join(","),
        _ => "-".to_string(),
    }
}

fn short_ts(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .map(|ts| ts.chars().take(19).collect::<String>().replace('T', " "))
        .unwrap_or_else(|| "-".to_string())
}

fn fmt_f(v: &Value, key: &str, decimals: usize) -> String {
    match v.get(key).and_then(Value::as_f64) {
        Some(n) => format!("{n:.decimals$}"),
        None => "-".to_string(),
    }
}

fn fmt_cost(v: &Value, key: &str) -> String {
    match v.get(key).and_then(Value::as_f64) {
        Some(n) => format!("${n:.5}"),
        None => "-".to_string(),
    }
}

fn pretty_json(v: &Value) -> String {
    let mut s = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
    s.push('\n');
    s
}

/// Format combined overview status (`unillm-proxy admin status`).
pub fn format_status(v: &Value) -> String {
    let health = if v["health"]["status"] == "ok" {
        "ok"
    } else {
        "unreachable"
    };
    let ready = match v["ready"]["ready"].as_bool() {
        Some(true) => "ready",
        Some(false) => "not ready",
        None => "unknown",
    };
    let providers = v["providers"].as_array().cloned().unwrap_or_default();
    let enabled_providers = providers
        .iter()
        .filter(|p| p["enabled"].as_bool().unwrap_or(false))
        .count();
    let total_keys: usize = providers
        .iter()
        .map(|p| {
            p["keys"].as_array().map(Vec::len).unwrap_or(0)
                + p["runtime_keys"].as_array().map(Vec::len).unwrap_or(0)
        })
        .sum();
    let routes = v["routes"].as_array().cloned().unwrap_or_default();
    let enabled_routes = routes
        .iter()
        .filter(|r| r["enabled"].as_bool().unwrap_or(false))
        .count();
    let models = v["models"].as_array().cloned().unwrap_or_default();
    let vkeys = v["keys"].as_array().cloned().unwrap_or_default();
    let active_vkeys = vkeys.iter().filter(|k| k["revoked_at"].is_null()).count();
    let plugins = v["plugins_runtime"].as_array().cloned().unwrap_or_default();
    let enabled_plugins = plugins
        .iter()
        .filter(|p| p["enabled"].as_bool().unwrap_or(false))
        .count();

    let usage_bucket = v["usage"]
        .as_array()
        .and_then(|a| a.first())
        .cloned()
        .unwrap_or(Value::Null);
    let requests = usage_bucket["requests"].as_u64().unwrap_or(0);
    let in_tok = usage_bucket["input_tokens"].as_u64().unwrap_or(0);
    let out_tok = usage_bucket["output_tokens"].as_u64().unwrap_or(0);
    let cost = usage_bucket["cost_usd"]
        .as_f64()
        .map(|c| format!("${c:.5}"))
        .unwrap_or_else(|| "-".to_string());

    let mut out = String::from("unillm-proxy status\n");
    out.push_str(&render_kv(&[
        ("Health", health.to_string()),
        ("Readiness", ready.to_string()),
        (
            "Providers",
            format!(
                "{enabled_providers}/{} enabled ({total_keys} keys)",
                providers.len()
            ),
        ),
        (
            "Routes",
            format!("{enabled_routes}/{} enabled", routes.len()),
        ),
        ("Models", models.len().to_string()),
        (
            "Virtual Keys",
            format!("{active_vkeys}/{} active", vkeys.len()),
        ),
        (
            "Plugins",
            format!("{enabled_plugins}/{} enabled", plugins.len()),
        ),
        (
            "Usage",
            format!("{requests} reqs | {in_tok} in / {out_tok} out tokens | {cost}"),
        ),
    ]));

    let m_rows = v["metrics_summary"]["models"].as_array();
    if let Some(arr) = m_rows
        && !arr.is_empty()
    {
        out.push_str("\nLive Metrics Summary\n");
        out.push_str(&format_metrics_summary(&v["metrics_summary"]));
    }
    out
}

/// Format `GET /admin/providers` list.
pub fn format_providers(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|p| {
            let db_keys = p["keys"].as_array().map(Vec::len).unwrap_or(0);
            let rt_keys = p["runtime_keys"].as_array().map(Vec::len).unwrap_or(0);
            let plugins = list_str(p, "plugins");
            vec![
                s(p, "name"),
                s(p, "provider_type"),
                truncate(&s(p, "base_url"), 44),
                bool_str(p, "enabled"),
                s(p, "source"),
                format!("{db_keys}+{rt_keys}"),
                truncate(&plugins, 24),
            ]
        })
        .collect();
    render_table(
        &[
            "NAME",
            "TYPE",
            "BASE_URL",
            "ENABLED",
            "SOURCE",
            "KEYS(DB+RT)",
            "PLUGINS",
        ],
        &rows,
    )
}

/// Format a single provider detail (`GET /admin/providers/{name}`).
pub fn format_provider_detail(v: &Value) -> String {
    if !v.is_object() {
        return pretty_json(v);
    }
    let mut out = render_kv(&[
        ("Name", s(v, "name")),
        ("Type", s(v, "provider_type")),
        ("Base URL", s(v, "base_url")),
        ("Enabled", bool_str(v, "enabled")),
        ("Source", s(v, "source")),
        ("Max Retries", s(v, "max_retries")),
        ("Timeout (s)", s_opt(v, "timeout_secs")),
        ("Plugins", list_str(v, "plugins")),
    ]);

    let db_keys = v["keys"].as_array().cloned().unwrap_or_default();
    if !db_keys.is_empty() {
        out.push_str("\nDB Keys\n");
        let rows: Vec<Vec<String>> = db_keys
            .iter()
            .map(|k| {
                let h = &k["health"];
                vec![
                    s(k, "id"),
                    s(k, "name"),
                    s(k, "key_masked"),
                    fmt_f(k, "weight", 2),
                    bool_str(k, "enabled"),
                    s_opt(h, "circuit_state"),
                    s_opt(h, "cooldown_remaining_secs"),
                    format!(
                        "{}/{}",
                        s_opt(h, "total_requests"),
                        s_opt(h, "total_failures")
                    ),
                    truncate(&list_str(k, "models"), 24),
                ]
            })
            .collect();
        out.push_str(&render_table(
            &[
                "ID", "NAME", "KEY", "WEIGHT", "ENABLED", "CIRCUIT", "COOL(s)", "REQ/FAIL",
                "MODELS",
            ],
            &rows,
        ));
    }

    let rt_keys = v["runtime_keys"].as_array().cloned().unwrap_or_default();
    if !rt_keys.is_empty() {
        out.push_str("\nRuntime Keys (env/file)\n");
        let rows: Vec<Vec<String>> = rt_keys
            .iter()
            .map(|k| {
                vec![
                    s(k, "id"),
                    s(k, "name"),
                    s(k, "key_masked"),
                    fmt_f(k, "weight", 2),
                    bool_str(k, "enabled"),
                    s_opt(k, "circuit_state"),
                    s_opt(k, "cooldown_remaining_secs"),
                    format!(
                        "{}/{}",
                        s_opt(k, "total_requests"),
                        s_opt(k, "total_failures")
                    ),
                ]
            })
            .collect();
        out.push_str(&render_table(
            &[
                "ID", "NAME", "KEY", "WEIGHT", "ENABLED", "CIRCUIT", "COOL(s)", "REQ/FAIL",
            ],
            &rows,
        ));
    }
    out
}

/// Format `GET /admin/provider-keys` list.
pub fn format_provider_keys(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|k| {
            let h = if k.get("health").is_some() {
                &k["health"]
            } else {
                k
            };
            vec![
                s(k, "id"),
                s(k, "provider"),
                s(k, "name"),
                s(k, "key_masked"),
                fmt_f(k, "weight", 2),
                bool_str(k, "enabled"),
                s_opt(k, "source"),
                s_opt(h, "circuit_state"),
                format!(
                    "{}/{}",
                    s_opt(h, "total_requests"),
                    s_opt(h, "total_failures")
                ),
            ]
        })
        .collect();
    render_table(
        &[
            "ID", "PROVIDER", "NAME", "KEY", "WEIGHT", "ENABLED", "SOURCE", "CIRCUIT", "REQ/FAIL",
        ],
        &rows,
    )
}

/// Format `GET /admin/models` list.
pub fn format_models(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|m| {
            vec![
                s(m, "provider"),
                s(m, "native_model"),
                truncate(&s(m, "display_name"), 28),
                s_opt(m, "context_window"),
                s_opt(m, "max_output"),
                fmt_f(m, "price_in", 4),
                fmt_f(m, "price_out", 4),
                bool_str(m, "enabled"),
            ]
        })
        .collect();
    render_table(
        &[
            "PROVIDER",
            "NATIVE_MODEL",
            "DISPLAY",
            "CTX",
            "MAX_OUT",
            "$/1M_IN",
            "$/1M_OUT",
            "ENABLED",
        ],
        &rows,
    )
}

/// Format `GET /admin/routes` list.
pub fn format_routes(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|r| {
            let fallbacks = r["fallback"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|f| format!("{}:{}", s(f, "provider"), s(f, "native_model")))
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .filter(|x| !x.is_empty())
                .unwrap_or_else(|| "-".to_string());
            vec![
                s(r, "alias"),
                s(r, "provider"),
                s(r, "native_model"),
                s_opt(r, "tenant_id"),
                s(r, "priority"),
                bool_str(r, "enabled"),
                truncate(&fallbacks, 28),
                truncate(&list_str(r, "plugins"), 24),
            ]
        })
        .collect();
    render_table(
        &[
            "ALIAS",
            "PROVIDER",
            "NATIVE_MODEL",
            "TENANT",
            "PRIO",
            "ENABLED",
            "FALLBACK",
            "PLUGINS",
        ],
        &rows,
    )
}

/// Format `GET /admin/keys` list (no secrets).
pub fn format_keys(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|k| {
            let status = if !k["revoked_at"].is_null() {
                "revoked"
            } else {
                "active"
            };
            vec![
                s(k, "id"),
                s(k, "key_prefix"),
                s(k, "tenant_id"),
                list_str(k, "scopes"),
                s_opt(k, "rpm"),
                s_opt(k, "tpm"),
                s_opt(k, "budget_daily_tokens"),
                truncate(&list_str(k, "model_allowlist"), 24),
                status.to_string(),
            ]
        })
        .collect();
    render_table(
        &[
            "ID",
            "PREFIX",
            "TENANT",
            "SCOPES",
            "RPM",
            "TPM",
            "DAILY_TOK",
            "ALLOWLIST",
            "STATUS",
        ],
        &rows,
    )
}

/// Format `POST /admin/keys` response highlighting the one-time plaintext secret.
pub fn format_created_key(v: &Value) -> String {
    if !v.is_object() {
        return pretty_json(v);
    }
    let secret = v
        .get("key")
        .and_then(Value::as_str)
        .or_else(|| v.get("secret").and_then(Value::as_str))
        .unwrap_or("-");
    let mut out = String::from("Virtual key created (save the secret now — shown only once):\n");
    out.push_str(&render_kv(&[
        ("Secret", secret.to_string()),
        ("ID", s(v, "id")),
        ("Prefix", s_opt(v, "key_id")),
    ]));
    out
}

/// Format `GET /admin/plugins` or `GET /admin/plugins/runtime`.
pub fn format_plugins(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|p| {
            vec![
                s(p, "id"),
                s(p, "name"),
                truncate(&s(p, "endpoint"), 36),
                bool_str(p, "enabled"),
                s(p, "priority"),
                s(p, "timeout_ms"),
                s(p, "failure_mode"),
                s(p, "scope"),
                truncate(&list_str(p, "hooks"), 28),
            ]
        })
        .collect();
    render_table(
        &[
            "ID",
            "NAME",
            "ENDPOINT",
            "ENABLED",
            "PRIO",
            "TIMEOUT_MS",
            "FAILURE",
            "SCOPE",
            "HOOKS",
        ],
        &rows,
    )
}

/// Format `GET /admin/plugins/capabilities`.
pub fn format_plugin_capabilities(v: &Value) -> String {
    let mut out = String::from("Plugin Providers\n");
    out.push_str(&format_providers(&v["providers"]));
    out.push_str("\nCustom Native Inbound Routes\n");
    let routes = v["custom_routes"].as_array().cloned().unwrap_or_default();
    let rows: Vec<Vec<String>> = routes
        .iter()
        .map(|r| {
            vec![
                s_opt(r, "plugin_name"),
                s_opt(r, "path_prefix"),
                list_str(r, "methods"),
                bool_str(r, "require_auth"),
                s_opt(r, "mode"),
            ]
        })
        .collect();
    out.push_str(&render_table(
        &["PLUGIN", "PATH_PREFIX", "METHODS", "AUTH", "MODE"],
        &rows,
    ));
    out
}

/// Format a single request log row as one compact line (used by `logs --follow`).
pub fn format_log_line(r: &Value) -> String {
    format!(
        "{}  {:>6}  {:>7}  {:<16}  {:<16}  {:<18}  {:<14}  {}",
        short_ts(r, "created_at"),
        s(r, "status"),
        s_opt(r, "latency_ms"),
        s(r, "inbound_format"),
        s(r, "outbound_format"),
        truncate(&s(r, "model"), 18),
        truncate(&s(r, "provider"), 14),
        if r["cached"].as_bool().unwrap_or(false) {
            "HIT"
        } else {
            "-"
        },
    )
}

/// Format `GET /admin/logs`.
pub fn format_logs(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|r| {
            vec![
                short_ts(r, "created_at"),
                s(r, "status"),
                s_opt(r, "latency_ms"),
                s(r, "inbound_format"),
                s(r, "outbound_format"),
                truncate(&s(r, "model"), 22),
                truncate(&s(r, "provider"), 16),
                if r["cached"].as_bool().unwrap_or(false) {
                    "HIT".to_string()
                } else {
                    "-".to_string()
                },
            ]
        })
        .collect();
    render_table(
        &[
            "TIME", "STATUS", "LAT_MS", "INBOUND", "OUTBOUND", "MODEL", "PROVIDER", "CACHE",
        ],
        &rows,
    )
}

/// Format `GET /admin/usage`.
pub fn format_usage(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return pretty_json(v);
    };
    let rows: Vec<Vec<String>> = arr
        .iter()
        .map(|u| {
            vec![
                s_opt(u, "key"),
                s(u, "requests"),
                s(u, "input_tokens"),
                s(u, "output_tokens"),
                s(u, "cache_read"),
                s(u, "cache_creation"),
                fmt_cost(u, "cost_usd"),
            ]
        })
        .collect();
    render_table(
        &[
            "GROUP",
            "REQUESTS",
            "IN_TOKENS",
            "OUT_TOKENS",
            "CACHE_READ",
            "CACHE_CREATE",
            "COST_USD",
        ],
        &rows,
    )
}

/// Format `GET /admin/metrics/summary`.
pub fn format_metrics_summary(v: &Value) -> String {
    let models = v["models"].as_array().cloned().unwrap_or_default();
    let window = s_opt(v, "rate_window_secs");
    let mut out = format!("Rate window: {window}s\n");
    let rows: Vec<Vec<String>> = models
        .iter()
        .map(|m| {
            vec![
                s(m, "provider"),
                s(m, "model"),
                s(m, "calls"),
                s(m, "stream_calls"),
                s(m, "total_tokens"),
                fmt_f(m, "output_tokens_per_second", 2),
                fmt_f(m, "total_tokens_per_minute", 1),
                fmt_f(m, "avg_output_tps", 1),
                fmt_f(m, "avg_ttft_ms", 1),
                fmt_cost(m, "cost_usd"),
            ]
        })
        .collect();
    out.push_str(&render_table(
        &[
            "PROVIDER",
            "MODEL",
            "CALLS",
            "STREAM",
            "TOKENS",
            "OUT_TOK/S",
            "TOT_TPM",
            "AVG_TPS",
            "TTFT_MS",
            "COST_USD",
        ],
        &rows,
    ));
    out
}

/// Format `GET /admin/metrics/config` or `PATCH /admin/metrics/config`.
pub fn format_metrics_config(v: &Value) -> String {
    if !v.is_object() {
        return pretty_json(v);
    }
    let buckets = v["tps_buckets"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_else(|| "-".to_string());
    render_kv(&[
        ("Enabled", bool_str(v, "enabled")),
        ("Prefix", s(v, "prefix")),
        ("Token Rate Enabled", bool_str(v, "token_rate_enabled")),
        ("Model Usage Enabled", bool_str(v, "model_usage_enabled")),
        ("Rate Window (s)", s(v, "rate_window_secs")),
        ("TPS Buckets", buckets),
        ("Include Key Label", bool_str(v, "include_key_label")),
    ])
}

/// Format `GET /admin/presets`.
pub fn format_presets(v: &Value) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "Active models: {}\n\n",
        list_str(v, "active_models")
    ));

    out.push_str("Upstream Provider Presets\n");
    let provs = v["provider_presets"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let prows: Vec<Vec<String>> = provs
        .iter()
        .map(|p| {
            vec![
                s(p, "id"),
                s(p, "provider_type"),
                s(p, "base_url"),
                bool_str(p, "requires_api_key"),
                list_str(p, "default_models"),
            ]
        })
        .collect();
    out.push_str(&render_table(
        &["ID", "TYPE", "BASE_URL", "KEY_REQ", "DEFAULT_MODELS"],
        &prows,
    ));

    out.push_str("\nClient Integration Presets\n");
    let clients = v["client_presets"].as_array().cloned().unwrap_or_default();
    let crows: Vec<Vec<String>> = clients
        .iter()
        .map(|c| {
            vec![
                s(c, "id"),
                s(c, "name"),
                s(c, "default_path"),
                s(c, "format"),
                truncate(&s(c, "cli_command"), 52),
            ]
        })
        .collect();
    out.push_str(&render_table(
        &["ID", "NAME", "DEFAULT_PATH", "FMT", "COMMAND"],
        &crows,
    ));
    out
}

/// Format `POST /admin/cache/invalidate`.
pub fn format_cache_invalidate(v: &Value) -> String {
    format!("Invalidated {} cache entry(ies).\n", s(v, "invalidated"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn percent_encode_preserves_unreserved_and_encodes_slash() {
        assert_eq!(
            percent_encode_segment("anthropic/claude-sonnet-4.6_v1~beta"),
            "anthropic%2Fclaude-sonnet-4.6_v1~beta"
        );
        assert_eq!(percent_encode_segment("a b:c"), "a%20b%3Ac");
    }

    #[test]
    fn truncate_handles_unicode_safely() {
        assert_eq!(truncate("hello", 10), "hello");
        assert_eq!(truncate("你好世界测试", 4), "你好世…");
        assert_eq!(truncate("abc", 1), "…");
        assert_eq!(truncate("abc", 0), "");
    }

    #[test]
    fn render_table_aligns_columns_and_handles_empty() {
        assert_eq!(render_table(&["A", "B"], &[]), "(none)\n");
        let t = render_table(
            &["NAME", "VAL"],
            &[
                vec!["x".into(), "12".into()],
                vec!["long".into(), "3".into()],
            ],
        );
        assert!(t.contains("NAME  VAL\n"));
        assert!(t.contains("----  ---\n"));
        assert!(t.contains("long  3  \n"));
    }

    #[test]
    fn formatters_render_expected_fields() {
        let created = format_created_key(&json!({
            "id": "k1",
            "key_id": "sk-once",
            "key": "sk-once-full-secret"
        }));
        assert!(created.contains("sk-once-full-secret") && created.contains("shown only once"));

        let usage = format_usage(&json!([{
            "key": "gpt-4o", "requests": 3, "input_tokens": 100, "output_tokens": 50,
            "cache_read": 10, "cache_creation": 0, "cost_usd": 0.00125
        }]));
        assert!(usage.contains("gpt-4o") && usage.contains("$0.00125"));

        let logs = format_logs(&json!([{
            "created_at": "2026-12-31T01:02:03Z", "status": 200, "latency_ms": 42,
            "inbound_format": "openai_chat", "outbound_format": "anthropic",
            "model": "qwen4-35b-a3b", "provider": "macmini", "cached": true
        }]));
        assert!(logs.contains("2026-12-31 01:02:03") && logs.contains("HIT"));

        let ms = format_metrics_summary(&json!({
            "rate_window_secs": 60,
            "models": [{
                "provider": "p1", "model": "m1", "calls": 2, "stream_calls": 1,
                "total_tokens": 300, "output_tokens_per_second": 5.0,
                "total_tokens_per_minute": 300.0, "avg_output_tps": 25.5,
                "avg_ttft_ms": 120.0, "cost_usd": 0.01
            }]
        }));
        assert!(ms.contains("Rate window: 60s") && ms.contains("25.5"));
    }
}

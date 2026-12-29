//! Prometheus metrics (`DESIGN.md` §17). Hand-rolled — atomic/mutex counters, gauges, sliding
//! token-rate windows, and histograms rendered to the Prometheus text exposition format. This
//! avoids the `metrics` crate's global recorder (which fights our per-test server harness) and adds
//! no dependencies.
//!
//! Supports configurable metric prefix, feature toggles (`enabled`, `token_rate_enabled`,
//! `model_usage_enabled`), sliding-window duration (`rate_window_secs`), TPS histogram buckets
//! (`tps_buckets`), and optional `key_prefix` cardinality (`include_key_label`) via env vars,
//! optional JSON file (`UNILLM_METRICS_CONFIG`), and runtime Admin API (`PATCH /admin/metrics/config`).

use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use unillm_storage::NewUsage;

/// Standard Prometheus latency buckets (seconds), covering 5ms–10s.
const LATENCY_BUCKETS_SEC: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Default Prometheus histogram buckets for generation throughput (tokens/second).
pub const DEFAULT_TPS_BUCKETS: [f64; 12] = [
    1.0, 5.0, 10.0, 20.0, 30.0, 50.0, 75.0, 100.0, 150.0, 200.0, 300.0, 500.0,
];

const DEFAULT_PREFIX: &str = "unillm";
const DEFAULT_RATE_WINDOW_SECS: u64 = 60;
const MAX_RATE_WINDOW_SECS: u64 = 86_400;

fn default_true() -> bool {
    true
}

fn default_prefix() -> String {
    DEFAULT_PREFIX.to_string()
}

fn default_rate_window_secs() -> u64 {
    DEFAULT_RATE_WINDOW_SECS
}

fn default_tps_buckets() -> Vec<f64> {
    DEFAULT_TPS_BUCKETS.to_vec()
}

/// Runtime-configurable Prometheus metrics settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetricsConfig {
    /// Master switch for `/metrics` exposition. When `false`, `/metrics` returns 404.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Metric name prefix (Prometheus-valid `[a-zA-Z_:][a-zA-Z0-9_:]*`).
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// Export sliding-window token rates, per-request TPS histograms, last TPS, and TTFT.
    #[serde(default = "default_true")]
    pub token_rate_enabled: bool,
    /// Export per-model call counts and token usage metrics.
    #[serde(default = "default_true")]
    pub model_usage_enabled: bool,
    /// Sliding window duration in seconds for live tok/s and TPM gauges (`1..=86400`).
    #[serde(default = "default_rate_window_secs")]
    pub rate_window_secs: u64,
    /// Histogram bucket upper bounds for tokens/second observations.
    #[serde(default = "default_tps_buckets")]
    pub tps_buckets: Vec<f64>,
    /// Include bounded `key_prefix` label on per-model call & token metrics (off by default).
    #[serde(default)]
    pub include_key_label: bool,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            prefix: default_prefix(),
            token_rate_enabled: true,
            model_usage_enabled: true,
            rate_window_secs: default_rate_window_secs(),
            tps_buckets: default_tps_buckets(),
            include_key_label: false,
        }
    }
}

/// Partial update payload for `PATCH /admin/metrics/config`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateMetricsConfig {
    pub enabled: Option<bool>,
    pub prefix: Option<String>,
    pub token_rate_enabled: Option<bool>,
    pub model_usage_enabled: Option<bool>,
    pub rate_window_secs: Option<u64>,
    pub tps_buckets: Option<Vec<f64>>,
    pub include_key_label: Option<bool>,
}

fn sanitize_prefix(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('_');
    if trimmed.is_empty() {
        return DEFAULT_PREFIX.to_string();
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return DEFAULT_PREFIX.to_string();
    };
    let valid_first = first.is_ascii_alphabetic() || first == '_' || first == ':';
    let valid_rest = chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':');
    if valid_first && valid_rest {
        trimmed.to_string()
    } else {
        tracing::warn!(prefix = %raw, "invalid metrics prefix; falling back to '{DEFAULT_PREFIX}'");
        DEFAULT_PREFIX.to_string()
    }
}

fn sanitize_buckets(raw: &[f64]) -> Vec<f64> {
    let mut clean: Vec<f64> = raw
        .iter()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .collect();
    if clean.is_empty() {
        return DEFAULT_TPS_BUCKETS.to_vec();
    }
    clean.sort_by(|a, b| a.total_cmp(b));
    clean.dedup_by(|a, b| (*a - *b).abs() <= f64::EPSILON);
    clean
}

fn parse_bool_env(name: &str) -> Option<bool> {
    let raw = env::var(name).ok()?;
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => {
            tracing::warn!(var = %name, value = %raw, "invalid boolean env value; ignoring");
            None
        }
    }
}

impl MetricsConfig {
    /// Normalize fields to valid Prometheus ranges and identifiers.
    pub fn sanitize(&mut self) {
        self.prefix = sanitize_prefix(&self.prefix);
        self.rate_window_secs = self.rate_window_secs.clamp(1, MAX_RATE_WINDOW_SECS);
        self.tps_buckets = sanitize_buckets(&self.tps_buckets);
    }

    /// Load config from optional JSON file `UNILLM_METRICS_CONFIG`, then apply env overrides.
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(path) = env::var("UNILLM_METRICS_CONFIG") {
            match std::fs::read_to_string(&path) {
                Ok(content) => match serde_json::from_str::<MetricsConfig>(&content) {
                    Ok(file_cfg) => cfg = file_cfg,
                    Err(e) => {
                        tracing::warn!(%path, error = %e, "invalid JSON in UNILLM_METRICS_CONFIG");
                    }
                },
                Err(e) => {
                    tracing::warn!(%path, error = %e, "failed to read UNILLM_METRICS_CONFIG");
                }
            }
        }
        if let Some(v) = parse_bool_env("UNILLM_METRICS_ENABLED") {
            cfg.enabled = v;
        }
        if let Ok(v) = env::var("UNILLM_METRICS_PREFIX") {
            cfg.prefix = v;
        }
        if let Some(v) = parse_bool_env("UNILLM_METRICS_TOKEN_RATE_ENABLED") {
            cfg.token_rate_enabled = v;
        }
        if let Some(v) = parse_bool_env("UNILLM_METRICS_MODEL_USAGE_ENABLED") {
            cfg.model_usage_enabled = v;
        }
        if let Some(v) = env::var("UNILLM_METRICS_RATE_WINDOW_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            cfg.rate_window_secs = v;
        }
        if let Ok(raw) = env::var("UNILLM_METRICS_TPS_BUCKETS") {
            let parsed: Vec<f64> = raw
                .split(',')
                .filter_map(|part| part.trim().parse::<f64>().ok())
                .collect();
            if !parsed.is_empty() {
                cfg.tps_buckets = parsed;
            }
        }
        if let Some(v) = parse_bool_env("UNILLM_METRICS_INCLUDE_KEY_LABEL") {
            cfg.include_key_label = v;
        }
        cfg.sanitize();
        cfg
    }
}

/// The cache outcome for a request, used as a metric label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheOutcome {
    /// Cache disabled or not consulted (errors, streams).
    None,
    /// Cacheable request that did not hit (populated the cache).
    Miss,
    /// Served from the cache.
    Hit,
}

impl CacheOutcome {
    fn as_str(self) -> &'static str {
        match self {
            CacheOutcome::None => "none",
            CacheOutcome::Miss => "miss",
            CacheOutcome::Hit => "hit",
        }
    }
}

/// Full telemetry observation for a completed request (streaming or non-streaming).
#[derive(Debug, Clone, Copy)]
pub struct RequestObservation<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub status: i16,
    pub cache: CacheOutcome,
    pub stream: bool,
    pub latency: Duration,
    pub ttft: Option<Duration>,
    pub decode_duration: Option<Duration>,
    pub usage: Option<&'a NewUsage>,
    pub key_prefix: Option<&'a str>,
}

/// Per-model metrics summary returned by `GET /admin/metrics/summary`.
#[derive(Debug, Clone, Serialize)]
pub struct ModelMetricSummary {
    pub provider: String,
    pub model: String,
    pub calls: u64,
    pub stream_calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub cost_usd: f64,
    pub input_tokens_per_second: f64,
    pub output_tokens_per_second: f64,
    pub total_tokens_per_second: f64,
    pub output_tokens_per_minute: f64,
    pub total_tokens_per_minute: f64,
    pub last_output_tps: Option<f64>,
    pub last_total_tps: Option<f64>,
    pub avg_output_tps: Option<f64>,
    pub avg_total_tps: Option<f64>,
    pub avg_ttft_ms: Option<f64>,
}

/// Overall metrics summary returned by `GET /admin/metrics/summary`.
#[derive(Debug, Clone, Serialize)]
pub struct MetricsSummary {
    pub config: MetricsConfig,
    pub rate_window_secs: u64,
    pub models: Vec<ModelMetricSummary>,
}

#[derive(Default)]
struct Histogram {
    /// Cumulative bucket counts: `buckets[i]` = observations ≤ `LATENCY_BUCKETS_SEC[i]`.
    buckets: [u64; LATENCY_BUCKETS_SEC.len()],
    count: u64,
    sum: f64,
}

impl Histogram {
    fn observe(&mut self, secs: f64) {
        if !secs.is_finite() || secs < 0.0 {
            return;
        }
        for (i, &le) in LATENCY_BUCKETS_SEC.iter().enumerate() {
            if secs <= le {
                self.buckets[i] += 1;
            }
        }
        self.count += 1;
        self.sum += secs;
    }
}

struct DynamicHistogram {
    bounds: Vec<f64>,
    buckets: Vec<u64>,
    count: u64,
    sum: f64,
}

impl DynamicHistogram {
    fn new(bounds: Vec<f64>) -> Self {
        let len = bounds.len();
        Self {
            bounds,
            buckets: vec![0; len],
            count: 0,
            sum: 0.0,
        }
    }

    fn observe(&mut self, val: f64) {
        if !val.is_finite() || val < 0.0 {
            return;
        }
        for (i, &le) in self.bounds.iter().enumerate() {
            if val <= le {
                self.buckets[i] += 1;
            }
        }
        self.count += 1;
        self.sum += val;
    }
}

#[derive(Default, Clone, Copy)]
struct SecondBucket {
    sec: u64,
    input: u64,
    output: u64,
    total: u64,
}

fn escape_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
    out
}

fn prune_window(window: &mut VecDeque<SecondBucket>, now_sec: u64, window_secs: u64) {
    while let Some(front) = window.front() {
        if front.sec.saturating_add(window_secs) <= now_sec {
            window.pop_front();
        } else {
            break;
        }
    }
}

fn usage_totals(u: &NewUsage) -> (u64, u64, u64, u64, u64) {
    let input = u.input_tokens.max(0) as u64;
    let output = u.output_tokens.max(0) as u64;
    let cache_read = u.cache_read.max(0) as u64;
    let cache_creation = u.cache_creation.max(0) as u64;
    let total = input
        .saturating_add(output)
        .saturating_add(cache_read)
        .saturating_add(cache_creation);
    (input, output, cache_read, cache_creation, total)
}

struct MetricsInner {
    config: MetricsConfig,
    started_at: Instant,
    requests: BTreeMap<(String, String, i16, &'static str), u64>,
    tokens: BTreeMap<(String, String, &'static str), u64>,
    cost: BTreeMap<(String, String), f64>,
    latency: BTreeMap<(String, String), Histogram>,
    key_failovers: BTreeMap<String, u64>,
    plugin_calls: BTreeMap<(String, &'static str, &'static str), u64>,
    // Per-model usage (optional key_prefix dimension when include_key_label = true).
    model_calls: BTreeMap<(String, String, i16, bool, Option<String>), u64>,
    model_tokens: BTreeMap<(String, String, &'static str, Option<String>), u64>,
    // Sliding-window token rates and per-request TPS / TTFT.
    rate_windows: BTreeMap<(String, String), VecDeque<SecondBucket>>,
    tps_hist: BTreeMap<(String, String, &'static str), DynamicHistogram>,
    last_tps: BTreeMap<(String, String, &'static str), f64>,
    ttft_hist: BTreeMap<(String, String), Histogram>,
}

impl MetricsInner {
    fn new(mut config: MetricsConfig) -> Self {
        config.sanitize();
        Self {
            config,
            started_at: Instant::now(),
            requests: BTreeMap::new(),
            tokens: BTreeMap::new(),
            cost: BTreeMap::new(),
            latency: BTreeMap::new(),
            key_failovers: BTreeMap::new(),
            plugin_calls: BTreeMap::new(),
            model_calls: BTreeMap::new(),
            model_tokens: BTreeMap::new(),
            rate_windows: BTreeMap::new(),
            tps_hist: BTreeMap::new(),
            last_tps: BTreeMap::new(),
            ttft_hist: BTreeMap::new(),
        }
    }
}

/// Proxy metrics registry (`DESIGN.md` §17). Cheap to clone behind an `Arc`; one instance per
/// process, shared across all data-plane requests.
pub struct Metrics {
    inner: Mutex<MetricsInner>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self::with_config(MetricsConfig::default())
    }

    pub fn with_config(cfg: MetricsConfig) -> Self {
        Self {
            inner: Mutex::new(MetricsInner::new(cfg)),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.lock().unwrap().config.enabled
    }

    pub fn config(&self) -> MetricsConfig {
        self.inner.lock().unwrap().config.clone()
    }

    /// Apply a partial runtime configuration update. Changing `tps_buckets` resets existing TPS
    /// histograms so cumulative Prometheus buckets remain strictly monotonic.
    pub fn update_config(&self, patch: UpdateMetricsConfig) -> MetricsConfig {
        let mut inner = self.inner.lock().unwrap();
        let old_buckets = inner.config.tps_buckets.clone();
        if let Some(v) = patch.enabled {
            inner.config.enabled = v;
        }
        if let Some(v) = patch.prefix {
            inner.config.prefix = v;
        }
        if let Some(v) = patch.token_rate_enabled {
            inner.config.token_rate_enabled = v;
        }
        if let Some(v) = patch.model_usage_enabled {
            inner.config.model_usage_enabled = v;
        }
        if let Some(v) = patch.rate_window_secs {
            inner.config.rate_window_secs = v;
        }
        if let Some(v) = patch.tps_buckets {
            inner.config.tps_buckets = v;
        }
        if let Some(v) = patch.include_key_label {
            inner.config.include_key_label = v;
        }
        inner.config.sanitize();
        if inner.config.tps_buckets != old_buckets {
            inner.tps_hist.clear();
        }
        inner.config.clone()
    }

    /// Record one completed request using the legacy signature (non-stream, no TTFT/key label).
    pub fn record(
        &self,
        provider: &str,
        model: &str,
        status: i16,
        cache: CacheOutcome,
        latency: Duration,
        usage: Option<&NewUsage>,
    ) {
        self.record_observation(RequestObservation {
            provider,
            model,
            status,
            cache,
            stream: false,
            latency,
            ttft: None,
            decode_duration: None,
            usage,
            key_prefix: None,
        });
    }

    /// Record a full request observation including streaming TTFT, decode speed, and model usage.
    pub fn record_observation(&self, obs: RequestObservation<'_>) {
        let mut inner = self.inner.lock().unwrap();
        let now_sec = inner.started_at.elapsed().as_secs();
        Self::record_observation_locked(&mut inner, obs, now_sec);
    }

    #[cfg(test)]
    fn record_observation_at(&self, obs: RequestObservation<'_>, now_sec: u64) {
        let mut inner = self.inner.lock().unwrap();
        Self::record_observation_locked(&mut inner, obs, now_sec);
    }

    fn record_observation_locked(
        inner: &mut MetricsInner,
        obs: RequestObservation<'_>,
        now_sec: u64,
    ) {
        let provider = obs.provider.to_string();
        let model = obs.model.to_string();
        let pm = (provider.clone(), model.clone());

        *inner
            .requests
            .entry((
                provider.clone(),
                model.clone(),
                obs.status,
                obs.cache.as_str(),
            ))
            .or_default() += 1;

        let key_label = if inner.config.include_key_label {
            obs.key_prefix.filter(|s| !s.is_empty()).map(str::to_string)
        } else {
            None
        };

        *inner
            .model_calls
            .entry((
                provider.clone(),
                model.clone(),
                obs.status,
                obs.stream,
                key_label.clone(),
            ))
            .or_default() += 1;

        if let Some(u) = obs.usage {
            let (input, output, cache_read, cache_creation, total) = usage_totals(u);
            for (kind, n) in [
                ("input", input),
                ("output", output),
                ("cache_read", cache_read),
                ("cache_creation", cache_creation),
            ] {
                if n > 0 {
                    *inner
                        .tokens
                        .entry((provider.clone(), model.clone(), kind))
                        .or_default() += n;
                    *inner
                        .model_tokens
                        .entry((provider.clone(), model.clone(), kind, key_label.clone()))
                        .or_default() += n;
                }
            }
            if total > 0 {
                *inner
                    .model_tokens
                    .entry((provider.clone(), model.clone(), "total", key_label))
                    .or_default() += total;

                // Update sliding-window bucket (1s resolution).
                let window_secs = inner.config.rate_window_secs;
                let window = inner.rate_windows.entry(pm.clone()).or_default();
                prune_window(window, now_sec, window_secs);
                if let Some(back) = window.back_mut()
                    && back.sec == now_sec
                {
                    back.input = back.input.saturating_add(input);
                    back.output = back.output.saturating_add(output);
                    back.total = back.total.saturating_add(total);
                } else {
                    window.push_back(SecondBucket {
                        sec: now_sec,
                        input,
                        output,
                        total,
                    });
                }

                // Per-request generation TPS (output / decode_duration) and total TPS (total / latency).
                let decode_secs = obs
                    .decode_duration
                    .filter(|d| !d.is_zero())
                    .unwrap_or(obs.latency)
                    .as_secs_f64();
                let latency_secs = obs.latency.as_secs_f64();
                let bounds = inner.config.tps_buckets.clone();

                if output > 0 && decode_secs > 0.0 && decode_secs.is_finite() {
                    let tps = output as f64 / decode_secs;
                    if tps.is_finite() {
                        inner
                            .tps_hist
                            .entry((provider.clone(), model.clone(), "output"))
                            .or_insert_with(|| DynamicHistogram::new(bounds.clone()))
                            .observe(tps);
                        inner
                            .last_tps
                            .insert((provider.clone(), model.clone(), "output"), tps);
                    }
                }
                if total > 0 && latency_secs > 0.0 && latency_secs.is_finite() {
                    let tps = total as f64 / latency_secs;
                    if tps.is_finite() {
                        inner
                            .tps_hist
                            .entry((provider.clone(), model.clone(), "total"))
                            .or_insert_with(|| DynamicHistogram::new(bounds))
                            .observe(tps);
                        inner
                            .last_tps
                            .insert((provider.clone(), model.clone(), "total"), tps);
                    }
                }
            }

            if let Some(c) = u.cost_usd
                && c.is_finite()
                && c > 0.0
            {
                *inner.cost.entry(pm.clone()).or_default() += c;
            }
        }

        if let Some(ttft) = obs.ttft {
            inner
                .ttft_hist
                .entry(pm.clone())
                .or_default()
                .observe(ttft.as_secs_f64());
        }

        inner
            .latency
            .entry(pm)
            .or_default()
            .observe(obs.latency.as_secs_f64());
    }

    /// Record provider key failover rotations.
    pub fn record_key_failover(&self, provider: &str, count: u64) {
        if count == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        *inner.key_failovers.entry(provider.into()).or_default() += count;
    }

    /// Record a plugin hook outcome (`outcome`: `"pass"`, `"mutate"`, `"reject"`, `"immediate"`, `"error"`).
    pub fn record_plugin_outcome(&self, hook: &'static str, outcome: &'static str) {
        let mut inner = self.inner.lock().unwrap();
        *inner
            .plugin_calls
            .entry(("all".into(), hook, outcome))
            .or_default() += 1;
    }

    /// Render the registry to the Prometheus text exposition format (`DESIGN.md` §17 `/metrics`).
    pub fn render(&self) -> String {
        let mut inner = self.inner.lock().unwrap();
        let now_sec = inner.started_at.elapsed().as_secs();
        Self::render_locked(&mut inner, now_sec)
    }

    #[cfg(test)]
    fn render_at(&self, now_sec: u64) -> String {
        let mut inner = self.inner.lock().unwrap();
        Self::render_locked(&mut inner, now_sec)
    }

    fn render_locked(inner: &mut MetricsInner, now_sec: u64) -> String {
        let p = inner.config.prefix.clone();
        let window_secs = inner.config.rate_window_secs;
        let emit_rate = inner.config.token_rate_enabled;
        let emit_model_usage = inner.config.model_usage_enabled;
        let mut out = String::new();

        out.push_str(&format!(
            "# HELP {p}_requests_total Total data-plane requests.\n"
        ));
        out.push_str(&format!("# TYPE {p}_requests_total counter\n"));
        for ((provider, model, status, cache), n) in &inner.requests {
            out.push_str(&format!(
                "{p}_requests_total{{provider=\"{}\",model=\"{}\",status=\"{status}\",cache=\"{cache}\"}} {n}\n",
                escape_label(provider),
                escape_label(model)
            ));
        }

        out.push_str(&format!(
            "# HELP {p}_tokens_total Tokens consumed, by kind.\n"
        ));
        out.push_str(&format!("# TYPE {p}_tokens_total counter\n"));
        for ((provider, model, kind), n) in &inner.tokens {
            out.push_str(&format!(
                "{p}_tokens_total{{provider=\"{}\",model=\"{}\",kind=\"{kind}\"}} {n}\n",
                escape_label(provider),
                escape_label(model)
            ));
        }

        out.push_str(&format!(
            "# HELP {p}_cost_usd_total Estimated upstream cost in USD (provider-supplied).\n"
        ));
        out.push_str(&format!("# TYPE {p}_cost_usd_total counter\n"));
        for ((provider, model), c) in &inner.cost {
            out.push_str(&format!(
                "{p}_cost_usd_total{{provider=\"{}\",model=\"{}\"}} {c}\n",
                escape_label(provider),
                escape_label(model)
            ));
        }

        out.push_str(&format!(
            "# HELP {p}_request_duration_seconds Request latency distribution.\n"
        ));
        out.push_str(&format!("# TYPE {p}_request_duration_seconds histogram\n"));
        for ((provider, model), h) in &inner.latency {
            let ep = escape_label(provider);
            let em = escape_label(model);
            for (i, &le) in LATENCY_BUCKETS_SEC.iter().enumerate() {
                out.push_str(&format!(
                    "{p}_request_duration_seconds_bucket{{provider=\"{ep}\",model=\"{em}\",le=\"{le}\"}} {}\n",
                    h.buckets[i]
                ));
            }
            out.push_str(&format!(
                "{p}_request_duration_seconds_bucket{{provider=\"{ep}\",model=\"{em}\",le=\"+Inf\"}} {}\n",
                h.count
            ));
            out.push_str(&format!(
                "{p}_request_duration_seconds_count{{provider=\"{ep}\",model=\"{em}\"}} {}\n",
                h.count
            ));
            out.push_str(&format!(
                "{p}_request_duration_seconds_sum{{provider=\"{ep}\",model=\"{em}\"}} {}\n",
                h.sum
            ));
        }

        if emit_model_usage {
            out.push_str(&format!(
                "# HELP {p}_model_calls_total Per-model call volume broken down by status and stream mode.\n"
            ));
            out.push_str(&format!("# TYPE {p}_model_calls_total counter\n"));
            for ((provider, model, status, stream, kp), n) in &inner.model_calls {
                let ep = escape_label(provider);
                let em = escape_label(model);
                if let Some(prefix_val) = kp {
                    out.push_str(&format!(
                        "{p}_model_calls_total{{provider=\"{ep}\",model=\"{em}\",status=\"{status}\",stream=\"{stream}\",key_prefix=\"{}\"}} {n}\n",
                        escape_label(prefix_val)
                    ));
                } else {
                    out.push_str(&format!(
                        "{p}_model_calls_total{{provider=\"{ep}\",model=\"{em}\",status=\"{status}\",stream=\"{stream}\"}} {n}\n"
                    ));
                }
            }

            out.push_str(&format!(
                "# HELP {p}_model_tokens_total Per-model token usage broken down by kind (including total).\n"
            ));
            out.push_str(&format!("# TYPE {p}_model_tokens_total counter\n"));
            for ((provider, model, kind, kp), n) in &inner.model_tokens {
                let ep = escape_label(provider);
                let em = escape_label(model);
                if let Some(prefix_val) = kp {
                    out.push_str(&format!(
                        "{p}_model_tokens_total{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\",key_prefix=\"{}\"}} {n}\n",
                        escape_label(prefix_val)
                    ));
                } else {
                    out.push_str(&format!(
                        "{p}_model_tokens_total{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\"}} {n}\n"
                    ));
                }
            }
        }

        if emit_rate {
            for window in inner.rate_windows.values_mut() {
                prune_window(window, now_sec, window_secs);
            }

            out.push_str(&format!(
                "# HELP {p}_token_rate_per_second Sliding-window token throughput in tokens/sec (window={window_secs}s).\n"
            ));
            out.push_str(&format!("# TYPE {p}_token_rate_per_second gauge\n"));
            let mut rate_rows = Vec::with_capacity(inner.rate_windows.len());
            for ((provider, model), window) in &inner.rate_windows {
                let (mut sum_in, mut sum_out, mut sum_total) = (0u64, 0u64, 0u64);
                for b in window {
                    sum_in = sum_in.saturating_add(b.input);
                    sum_out = sum_out.saturating_add(b.output);
                    sum_total = sum_total.saturating_add(b.total);
                }
                let w = window_secs as f64;
                rate_rows.push((
                    provider.clone(),
                    model.clone(),
                    sum_in as f64 / w,
                    sum_out as f64 / w,
                    sum_total as f64 / w,
                ));
            }
            for (provider, model, r_in, r_out, r_total) in &rate_rows {
                let ep = escape_label(provider);
                let em = escape_label(model);
                out.push_str(&format!(
                    "{p}_token_rate_per_second{{provider=\"{ep}\",model=\"{em}\",kind=\"input\"}} {r_in:.6}\n"
                ));
                out.push_str(&format!(
                    "{p}_token_rate_per_second{{provider=\"{ep}\",model=\"{em}\",kind=\"output\"}} {r_out:.6}\n"
                ));
                out.push_str(&format!(
                    "{p}_token_rate_per_second{{provider=\"{ep}\",model=\"{em}\",kind=\"total\"}} {r_total:.6}\n"
                ));
            }

            out.push_str(&format!(
                "# HELP {p}_token_rate_per_minute Sliding-window token throughput in tokens/min (window={window_secs}s).\n"
            ));
            out.push_str(&format!("# TYPE {p}_token_rate_per_minute gauge\n"));
            for (provider, model, r_in, r_out, r_total) in &rate_rows {
                let ep = escape_label(provider);
                let em = escape_label(model);
                out.push_str(&format!(
                    "{p}_token_rate_per_minute{{provider=\"{ep}\",model=\"{em}\",kind=\"input\"}} {:.6}\n",
                    r_in * 60.0
                ));
                out.push_str(&format!(
                    "{p}_token_rate_per_minute{{provider=\"{ep}\",model=\"{em}\",kind=\"output\"}} {:.6}\n",
                    r_out * 60.0
                ));
                out.push_str(&format!(
                    "{p}_token_rate_per_minute{{provider=\"{ep}\",model=\"{em}\",kind=\"total\"}} {:.6}\n",
                    r_total * 60.0
                ));
            }

            out.push_str(&format!(
                "# HELP {p}_tokens_per_second Per-request token generation rate distribution.\n"
            ));
            out.push_str(&format!("# TYPE {p}_tokens_per_second histogram\n"));
            for ((provider, model, kind), h) in &inner.tps_hist {
                let ep = escape_label(provider);
                let em = escape_label(model);
                for (i, &le) in h.bounds.iter().enumerate() {
                    out.push_str(&format!(
                        "{p}_tokens_per_second_bucket{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\",le=\"{le}\"}} {}\n",
                        h.buckets[i]
                    ));
                }
                out.push_str(&format!(
                    "{p}_tokens_per_second_bucket{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\",le=\"+Inf\"}} {}\n",
                    h.count
                ));
                out.push_str(&format!(
                    "{p}_tokens_per_second_count{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\"}} {}\n",
                    h.count
                ));
                out.push_str(&format!(
                    "{p}_tokens_per_second_sum{{provider=\"{ep}\",model=\"{em}\",kind=\"{kind}\"}} {:.6}\n",
                    h.sum
                ));
            }

            out.push_str(&format!(
                "# HELP {p}_last_tokens_per_second Most recent per-request tokens/second observation.\n"
            ));
            out.push_str(&format!("# TYPE {p}_last_tokens_per_second gauge\n"));
            for ((provider, model, kind), val) in &inner.last_tps {
                out.push_str(&format!(
                    "{p}_last_tokens_per_second{{provider=\"{}\",model=\"{}\",kind=\"{kind}\"}} {val:.6}\n",
                    escape_label(provider),
                    escape_label(model)
                ));
            }

            if !inner.ttft_hist.is_empty() {
                out.push_str(&format!(
                    "# HELP {p}_time_to_first_token_seconds Streaming time to first token (TTFT) distribution.\n"
                ));
                out.push_str(&format!(
                    "# TYPE {p}_time_to_first_token_seconds histogram\n"
                ));
                for ((provider, model), h) in &inner.ttft_hist {
                    let ep = escape_label(provider);
                    let em = escape_label(model);
                    for (i, &le) in LATENCY_BUCKETS_SEC.iter().enumerate() {
                        out.push_str(&format!(
                            "{p}_time_to_first_token_seconds_bucket{{provider=\"{ep}\",model=\"{em}\",le=\"{le}\"}} {}\n",
                            h.buckets[i]
                        ));
                    }
                    out.push_str(&format!(
                        "{p}_time_to_first_token_seconds_bucket{{provider=\"{ep}\",model=\"{em}\",le=\"+Inf\"}} {}\n",
                        h.count
                    ));
                    out.push_str(&format!(
                        "{p}_time_to_first_token_seconds_count{{provider=\"{ep}\",model=\"{em}\"}} {}\n",
                        h.count
                    ));
                    out.push_str(&format!(
                        "{p}_time_to_first_token_seconds_sum{{provider=\"{ep}\",model=\"{em}\"}} {}\n",
                        h.sum
                    ));
                }
            }
        }

        if !inner.key_failovers.is_empty() {
            out.push_str(&format!(
                "# HELP {p}_key_failovers_total Provider API key failover rotations.\n"
            ));
            out.push_str(&format!("# TYPE {p}_key_failovers_total counter\n"));
            for (provider, n) in &inner.key_failovers {
                out.push_str(&format!(
                    "{p}_key_failovers_total{{provider=\"{}\"}} {n}\n",
                    escape_label(provider)
                ));
            }
        }

        if !inner.plugin_calls.is_empty() {
            out.push_str(&format!(
                "# HELP {p}_plugin_outcomes_total Plugin hook execution outcomes.\n"
            ));
            out.push_str(&format!("# TYPE {p}_plugin_outcomes_total counter\n"));
            for ((_scope, hook, outcome), n) in &inner.plugin_calls {
                out.push_str(&format!(
                    "{p}_plugin_outcomes_total{{hook=\"{hook}\",outcome=\"{outcome}\"}} {n}\n"
                ));
            }
        }

        out
    }

    /// Return a structured JSON-friendly snapshot for `GET /admin/metrics/summary` and the Web UI.
    pub fn summary(&self) -> MetricsSummary {
        let mut inner = self.inner.lock().unwrap();
        let now_sec = inner.started_at.elapsed().as_secs();
        let window_secs = inner.config.rate_window_secs;

        let mut map: BTreeMap<(String, String), ModelMetricSummary> = BTreeMap::new();
        fn entry_for<'a>(
            m: &'a mut BTreeMap<(String, String), ModelMetricSummary>,
            provider: &str,
            model: &str,
        ) -> &'a mut ModelMetricSummary {
            m.entry((provider.to_string(), model.to_string()))
                .or_insert_with(|| ModelMetricSummary {
                    provider: provider.to_string(),
                    model: model.to_string(),
                    calls: 0,
                    stream_calls: 0,
                    input_tokens: 0,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    total_tokens: 0,
                    cost_usd: 0.0,
                    input_tokens_per_second: 0.0,
                    output_tokens_per_second: 0.0,
                    total_tokens_per_second: 0.0,
                    output_tokens_per_minute: 0.0,
                    total_tokens_per_minute: 0.0,
                    last_output_tps: None,
                    last_total_tps: None,
                    avg_output_tps: None,
                    avg_total_tps: None,
                    avg_ttft_ms: None,
                })
        }

        for ((provider, model, _status, stream, _kp), n) in &inner.model_calls {
            let row = entry_for(&mut map, provider, model);
            row.calls = row.calls.saturating_add(*n);
            if *stream {
                row.stream_calls = row.stream_calls.saturating_add(*n);
            }
        }
        for ((provider, model, kind, _kp), n) in &inner.model_tokens {
            let row = entry_for(&mut map, provider, model);
            match *kind {
                "input" => row.input_tokens = row.input_tokens.saturating_add(*n),
                "output" => row.output_tokens = row.output_tokens.saturating_add(*n),
                "cache_read" => row.cache_read_tokens = row.cache_read_tokens.saturating_add(*n),
                "cache_creation" => {
                    row.cache_creation_tokens = row.cache_creation_tokens.saturating_add(*n)
                }
                "total" => row.total_tokens = row.total_tokens.saturating_add(*n),
                _ => {}
            }
        }
        for ((provider, model), c) in &inner.cost {
            entry_for(&mut map, provider, model).cost_usd += *c;
        }
        for ((provider, model), window) in &mut inner.rate_windows {
            prune_window(window, now_sec, window_secs);
            let (mut sum_in, mut sum_out, mut sum_total) = (0u64, 0u64, 0u64);
            for b in window.iter() {
                sum_in = sum_in.saturating_add(b.input);
                sum_out = sum_out.saturating_add(b.output);
                sum_total = sum_total.saturating_add(b.total);
            }
            let w = window_secs as f64;
            let row = entry_for(&mut map, provider, model);
            row.input_tokens_per_second = sum_in as f64 / w;
            row.output_tokens_per_second = sum_out as f64 / w;
            row.total_tokens_per_second = sum_total as f64 / w;
            row.output_tokens_per_minute = row.output_tokens_per_second * 60.0;
            row.total_tokens_per_minute = row.total_tokens_per_second * 60.0;
        }
        for ((provider, model, kind), val) in &inner.last_tps {
            let row = entry_for(&mut map, provider, model);
            match *kind {
                "output" => row.last_output_tps = Some(*val),
                "total" => row.last_total_tps = Some(*val),
                _ => {}
            }
        }
        for ((provider, model, kind), h) in &inner.tps_hist {
            if h.count == 0 {
                continue;
            }
            let avg = h.sum / h.count as f64;
            let row = entry_for(&mut map, provider, model);
            match *kind {
                "output" => row.avg_output_tps = Some(avg),
                "total" => row.avg_total_tps = Some(avg),
                _ => {}
            }
        }
        for ((provider, model), h) in &inner.ttft_hist {
            if h.count == 0 {
                continue;
            }
            entry_for(&mut map, provider, model).avg_ttft_ms =
                Some((h.sum / h.count as f64) * 1000.0);
        }

        MetricsSummary {
            config: inner.config.clone(),
            rate_window_secs: window_secs,
            models: map.into_values().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_is_valid_prometheus_and_counts() {
        let m = Metrics::new();
        m.record(
            "openai",
            "gpt-4o",
            200,
            CacheOutcome::Miss,
            Duration::from_millis(120),
            Some(&NewUsage {
                input_tokens: 10,
                output_tokens: 5,
                cache_read: 0,
                cache_creation: 0,
                cost_usd: Some(0.0001),
            }),
        );
        m.record(
            "openai",
            "gpt-4o",
            200,
            CacheOutcome::Hit,
            Duration::from_millis(2),
            None,
        );

        let text = m.render();
        // Required Prometheus framing.
        assert!(text.contains("# TYPE unillm_requests_total counter"));
        assert!(text.contains("# TYPE unillm_tokens_total counter"));
        assert!(text.contains("# TYPE unillm_request_duration_seconds histogram"));
        // Two requests recorded (one miss, one hit).
        assert!(text.contains("cache=\"miss\"} 1"));
        assert!(text.contains("cache=\"hit\"} 1"));
        // Tokens only from the miss (the hit recorded no usage).
        assert!(text.contains("kind=\"input\"} 10"));
        assert!(text.contains("kind=\"output\"} 5"));
        // Histogram has the +Inf bucket and a count.
        assert!(text.contains("le=\"+Inf\"} 2"));
        assert!(text.contains(
            "unillm_request_duration_seconds_count{provider=\"openai\",model=\"gpt-4o\"} 2"
        ));
        // Every metric line is `name{labels} value`.
        for line in text.lines() {
            if !line.starts_with('#') && !line.is_empty() {
                assert!(line.contains("} "), "malformed metric line: {line}");
            }
        }
    }

    #[test]
    fn token_rate_and_model_usage_metrics_render() {
        let m = Metrics::with_config(MetricsConfig {
            rate_window_secs: 60,
            ..MetricsConfig::default()
        });
        let usage = NewUsage {
            input_tokens: 100,
            output_tokens: 50,
            cache_read: 10,
            cache_creation: 0,
            cost_usd: Some(0.01),
        };
        m.record_observation_at(
            RequestObservation {
                provider: "macmini-qwen",
                model: "qwen4-35b-a3b",
                status: 200,
                cache: CacheOutcome::None,
                stream: true,
                latency: Duration::from_secs(2),
                ttft: Some(Duration::from_millis(250)),
                decode_duration: Some(Duration::from_secs(1)),
                usage: Some(&usage),
                key_prefix: Some("unillm-d"),
            },
            10,
        );

        let text = m.render_at(10);
        assert!(text.contains(
            "unillm_model_calls_total{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",status=\"200\",stream=\"true\"} 1"
        ));
        assert!(text.contains(
            "unillm_model_tokens_total{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"total\"} 160"
        ));
        assert!(text.contains(
            "unillm_token_rate_per_second{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"output\"} 0.833333"
        ));
        assert!(text.contains(
            "unillm_token_rate_per_minute{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"output\"} 50.000000"
        ));
        assert!(text.contains(
            "unillm_last_tokens_per_second{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"output\"} 50.000000"
        ));
        assert!(text.contains(
            "unillm_last_tokens_per_second{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"total\"} 80.000000"
        ));
        assert!(text.contains(
            "unillm_tokens_per_second_count{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\",kind=\"output\"} 1"
        ));
        assert!(text.contains(
            "unillm_time_to_first_token_seconds_count{provider=\"macmini-qwen\",model=\"qwen4-35b-a3b\"} 1"
        ));
    }

    #[test]
    fn sliding_window_decays_after_window_expires() {
        let m = Metrics::with_config(MetricsConfig {
            rate_window_secs: 10,
            ..MetricsConfig::default()
        });
        let usage = NewUsage {
            input_tokens: 40,
            output_tokens: 60,
            cache_read: 0,
            cache_creation: 0,
            cost_usd: None,
        };
        m.record_observation_at(
            RequestObservation {
                provider: "openai",
                model: "gpt-4o",
                status: 200,
                cache: CacheOutcome::None,
                stream: false,
                latency: Duration::from_secs(1),
                ttft: None,
                decode_duration: None,
                usage: Some(&usage),
                key_prefix: None,
            },
            5,
        );

        let inside = m.render_at(14);
        assert!(inside.contains(
            "unillm_token_rate_per_second{provider=\"openai\",model=\"gpt-4o\",kind=\"total\"} 10.000000"
        ));

        let expired = m.render_at(15);
        assert!(expired.contains(
            "unillm_token_rate_per_second{provider=\"openai\",model=\"gpt-4o\",kind=\"total\"} 0.000000"
        ));
    }

    #[test]
    fn metrics_config_toggles_prefix_and_key_label() {
        let m = Metrics::new();
        let updated = m.update_config(UpdateMetricsConfig {
            prefix: Some("customgw".into()),
            token_rate_enabled: Some(false),
            model_usage_enabled: Some(true),
            include_key_label: Some(true),
            tps_buckets: Some(vec![100.0, 10.0, 50.0, -1.0]),
            ..UpdateMetricsConfig::default()
        });
        assert_eq!(updated.prefix, "customgw");
        assert_eq!(updated.tps_buckets, vec![10.0, 50.0, 100.0]);
        assert!(!updated.token_rate_enabled);
        assert!(updated.include_key_label);

        let usage = NewUsage {
            input_tokens: 12,
            output_tokens: 8,
            cache_read: 0,
            cache_creation: 0,
            cost_usd: None,
        };
        m.record_observation_at(
            RequestObservation {
                provider: "openai",
                model: "gpt-4o",
                status: 200,
                cache: CacheOutcome::None,
                stream: false,
                latency: Duration::from_secs(1),
                ttft: None,
                decode_duration: None,
                usage: Some(&usage),
                key_prefix: Some("sk-test1"),
            },
            1,
        );

        let text = m.render_at(1);
        assert!(text.contains(
            "customgw_model_calls_total{provider=\"openai\",model=\"gpt-4o\",status=\"200\",stream=\"false\",key_prefix=\"sk-test1\"} 1"
        ));
        assert!(text.contains(
            "customgw_model_tokens_total{provider=\"openai\",model=\"gpt-4o\",kind=\"total\",key_prefix=\"sk-test1\"} 20"
        ));
        assert!(!text.contains("customgw_token_rate_per_second"));
        assert!(!text.contains("unillm_requests_total"));
    }
}

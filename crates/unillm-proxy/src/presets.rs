//! Quick-configuration presets: upstream provider presets (DeepSeek, OpenAI, Ollama, ...) and
//! client integration presets (OpenCode, Codex CLI, Command Code, DeepSeek, Claude Code, OpenAI
//! SDK-compatible tools) that point coding agents at an `unillm-proxy` instance.

use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::{Map, Value, json};

// -------------------------------------------------------------------------------------------------
// Upstream provider presets
// -------------------------------------------------------------------------------------------------

/// A ready-made upstream provider definition.
#[derive(Debug, Clone, Serialize)]
pub struct ProviderPreset {
    pub id: &'static str,
    pub name: &'static str,
    pub provider_type: &'static str,
    pub base_url: &'static str,
    pub default_models: &'static [&'static str],
    pub requires_api_key: bool,
    /// Dummy key used when the upstream needs none (local servers).
    pub default_api_key: Option<&'static str>,
}

/// All built-in upstream provider presets.
pub fn provider_presets() -> Vec<ProviderPreset> {
    vec![
        ProviderPreset {
            id: "deepseek",
            name: "DeepSeek",
            provider_type: "deepseek",
            base_url: "https://api.deepseek.com/v1",
            default_models: &["deepseek-chat", "deepseek-reasoner"],
            requires_api_key: true,
            default_api_key: None,
        },
        ProviderPreset {
            id: "openai",
            name: "OpenAI",
            provider_type: "openai",
            base_url: "https://api.openai.com/v1",
            default_models: &["gpt-4o", "gpt-5.3-codex"],
            requires_api_key: true,
            default_api_key: None,
        },
        ProviderPreset {
            id: "anthropic",
            name: "Anthropic",
            provider_type: "anthropic",
            base_url: "https://api.anthropic.com/v1",
            default_models: &["claude-sonnet-4-6", "claude-opus-4-6"],
            requires_api_key: true,
            default_api_key: None,
        },
        ProviderPreset {
            id: "openrouter",
            name: "OpenRouter",
            provider_type: "openrouter",
            base_url: "https://openrouter.ai/api/v1",
            default_models: &["anthropic/claude-sonnet-4-6", "deepseek/deepseek-r1"],
            requires_api_key: true,
            default_api_key: None,
        },
        ProviderPreset {
            id: "ollama",
            name: "Ollama (local)",
            provider_type: "openai",
            base_url: "http://127.0.0.1:11434/v1",
            default_models: &["qwen3:32b"],
            requires_api_key: false,
            default_api_key: Some("ollama"),
        },
        ProviderPreset {
            id: "vllm",
            name: "vLLM (local)",
            provider_type: "openai",
            base_url: "http://127.0.0.1:8000/v1",
            default_models: &["qwen3-coder"],
            requires_api_key: false,
            default_api_key: Some("sk-local"),
        },
    ]
}

/// Look up an upstream provider preset by id (case-insensitive).
pub fn find_provider_preset(id: &str) -> Option<ProviderPreset> {
    let needle = id.trim().to_ascii_lowercase();
    provider_presets().into_iter().find(|p| p.id == needle)
}

// -------------------------------------------------------------------------------------------------
// Client integration presets
// -------------------------------------------------------------------------------------------------

/// A supported client (coding agent / SDK) integration target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientPresetId {
    OpenCode,
    Codex,
    CommandCode,
    DeepSeek,
    ClaudeCode,
    OpenAiSdk,
}

impl ClientPresetId {
    pub const ALL: [ClientPresetId; 6] = [
        Self::OpenCode,
        Self::Codex,
        Self::CommandCode,
        Self::DeepSeek,
        Self::ClaudeCode,
        Self::OpenAiSdk,
    ];

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "opencode" | "open-code" => Some(Self::OpenCode),
            "codex" | "codex-cli" => Some(Self::Codex),
            "commandcode" | "command-code" | "ccode" => Some(Self::CommandCode),
            "deepseek" | "deepseek-cli" | "deepseek-tui" => Some(Self::DeepSeek),
            "claude-code" | "claudecode" | "claude" => Some(Self::ClaudeCode),
            "openai-sdk" | "openai" | "aider" | "cline" | "cursor" => Some(Self::OpenAiSdk),
            _ => None,
        }
    }

    pub fn id(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
            Self::Codex => "codex",
            Self::CommandCode => "commandcode",
            Self::DeepSeek => "deepseek",
            Self::ClaudeCode => "claude-code",
            Self::OpenAiSdk => "openai-sdk",
        }
    }

    fn is_json(self) -> bool {
        matches!(self, Self::OpenCode | Self::CommandCode | Self::ClaudeCode)
    }

    fn default_path(self) -> &'static str {
        match self {
            Self::OpenCode => "~/.config/opencode/opencode.json",
            Self::Codex => "~/.codex/config.toml",
            Self::CommandCode => "~/.commandcode/providers.json",
            Self::DeepSeek => "~/.config/unillm/deepseek.env",
            Self::ClaudeCode => "~/.claude/settings.json",
            Self::OpenAiSdk => "~/.config/unillm/openai.env",
        }
    }
}

/// Inputs for rendering a client preset.
#[derive(Debug, Clone)]
pub struct ClientPresetOptions {
    pub proxy_url: String,
    /// Inline virtual key; when `None`, configs reference `$UNILLM_API_KEY`.
    pub api_key: Option<String>,
    pub model: String,
    pub models: Vec<String>,
    /// Command Code wire format: `openai-completions` | `openai-responses` | `anthropic-messages`.
    pub wire_api: Option<String>,
}

impl Default for ClientPresetOptions {
    fn default() -> Self {
        Self {
            proxy_url: "http://127.0.0.1:8080".into(),
            api_key: None,
            model: "gpt-4o".into(),
            models: Vec::new(),
            wire_api: None,
        }
    }
}

/// A rendered client configuration.
#[derive(Debug, Clone, Serialize)]
pub struct RenderedClientConfig {
    pub id: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub default_path: &'static str,
    /// `json` | `toml` | `sh`
    pub format: &'static str,
    pub content: String,
    pub env_commands: Vec<String>,
    pub cli_command: String,
    pub notes: Vec<String>,
}

const COMMANDCODE_APIS: [&str; 3] = [
    "openai-completions",
    "openai-responses",
    "anthropic-messages",
];

fn trim_proxy(url: &str) -> String {
    url.trim().trim_end_matches('/').to_string()
}

fn model_list(opts: &ClientPresetOptions) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let primary = opts.model.trim();
    if !primary.is_empty() {
        out.push(primary.to_string());
    }
    for m in &opts.models {
        let m = m.trim();
        if !m.is_empty() && !out.iter().any(|x| x == m) {
            out.push(m.to_string());
        }
    }
    if out.is_empty() {
        out.push("gpt-4o".into());
    }
    out
}

fn pretty(v: &Value) -> String {
    let mut s = serde_json::to_string_pretty(v).unwrap_or_default();
    s.push('\n');
    s
}

fn validate_no_control_chars(label: &str, s: &str) -> Result<(), String> {
    if s.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(format!(
            "{label} must not contain control characters or newlines"
        ));
    }
    Ok(())
}

/// Escape a value for use inside a double-quoted POSIX shell string.
fn sh_quote(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('$', "\\$")
        .replace('`', "\\`")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// Quote a single shell argument safely (bare when strictly safe, else POSIX single-quoted).
fn sh_arg(s: &str) -> String {
    if !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':' | b'@' | b'=')
        })
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Escape a value for a TOML basic string.
fn toml_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\x7f' => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Render the config for one client preset.
pub fn render_client_preset(
    target: ClientPresetId,
    opts: &ClientPresetOptions,
) -> Result<RenderedClientConfig, String> {
    let proxy = trim_proxy(&opts.proxy_url);
    if proxy.is_empty() {
        return Err("proxy_url must not be empty".into());
    }
    validate_no_control_chars("proxy_url", &proxy)?;
    let v1 = format!("{proxy}/v1");
    let models = model_list(opts);
    for m in &models {
        validate_no_control_chars("model", m)?;
    }
    let model = models[0].clone();
    let key_value = opts.api_key.clone().filter(|k| !k.trim().is_empty());
    if let Some(ref k) = key_value {
        validate_no_control_chars("api_key", k)?;
    }
    let key_or_placeholder = key_value
        .clone()
        .unwrap_or_else(|| "YOUR_VIRTUAL_KEY".to_string());
    let commandcode_api = if target == ClientPresetId::CommandCode {
        match opts.wire_api.as_deref().map(str::trim) {
            None | Some("") => Some("openai-completions"),
            Some(a) if COMMANDCODE_APIS.contains(&a) => Some(a),
            Some(other) => {
                return Err(format!(
                    "invalid wire api '{other}' (expected one of: {})",
                    COMMANDCODE_APIS.join(", ")
                ));
            }
        }
    } else {
        None
    };
    let cli_command = {
        let mut c = format!(
            "unillm-proxy connect {} --proxy-url {} --model {}",
            target.id(),
            sh_arg(&proxy),
            sh_arg(&model),
        );
        if models.len() > 1 {
            let extra = models[1..].join(",");
            c.push_str(&format!(" --models {}", sh_arg(&extra)));
        }
        if let Some(api) = commandcode_api
            && api != "openai-completions"
        {
            c.push_str(&format!(" --api {api}"));
        }
        c.push_str(" --write");
        c
    };

    let rendered = match target {
        ClientPresetId::OpenCode => {
            let mut model_map = Map::new();
            for m in &models {
                model_map.insert(m.clone(), json!({ "name": m }));
            }
            let api_key = key_value
                .clone()
                .unwrap_or_else(|| "{env:UNILLM_API_KEY}".to_string());
            let doc = json!({
                "$schema": "https://opencode.ai/config.json",
                "provider": {
                    "unillm": {
                        "name": "unillm Proxy",
                        "npm": "@ai-sdk/openai-compatible",
                        "options": { "baseURL": v1, "apiKey": api_key },
                        "models": Value::Object(model_map),
                    }
                },
                "model": format!("unillm/{model}"),
            });
            RenderedClientConfig {
                id: "opencode",
                name: "OpenCode",
                description: "Adds an OpenAI-compatible `unillm` provider to opencode.json.",
                default_path: target.default_path(),
                format: "json",
                content: pretty(&doc),
                env_commands: vec![
                    format!(
                        "export UNILLM_API_KEY=\"{}\"",
                        sh_quote(&key_or_placeholder)
                    ),
                    "opencode".into(),
                ],
                cli_command,
                notes: vec![
                    "Select the model with /models → unillm, or set `model` to `unillm/<alias>`."
                        .into(),
                ],
            }
        }
        ClientPresetId::Codex => {
            let content = format!(
                "model_provider = \"unillm\"\nmodel = \"{}\"\n\n[model_providers.unillm]\nname = \"unillm Proxy\"\nbase_url = \"{}\"\nenv_key = \"UNILLM_API_KEY\"\nwire_api = \"responses\"\n",
                toml_quote(&model),
                toml_quote(&v1),
            );
            RenderedClientConfig {
                id: "codex",
                name: "Codex CLI",
                description: "Routes Codex CLI through unillm using the native /v1/responses API.",
                default_path: target.default_path(),
                format: "toml",
                content,
                env_commands: vec![
                    format!("export UNILLM_API_KEY=\"{}\"", sh_quote(&key_or_placeholder)),
                    format!("codex -m {}", sh_arg(&model)),
                ],
                cli_command,
                notes: vec![
                    "Codex reads the key from the env var named by `env_key` (never stored in the file)."
                        .into(),
                ],
            }
        }
        ClientPresetId::CommandCode => {
            let api = commandcode_api.unwrap_or("openai-completions");
            let base = if api == "anthropic-messages" {
                proxy.clone()
            } else {
                v1.clone()
            };
            let mut model_map = Map::new();
            for m in &models {
                // Command Code automatically prepends `<provider_id>/` to every key in `models`.
                model_map.insert(m.clone(), json!({ "name": m, "contextWindow": 128000 }));
            }
            let doc = json!({
                "provider": {
                    "unillm": {
                        "name": "unillm Proxy",
                        "baseURL": base,
                        "api": api,
                        // Command Code rejects raw secrets in providers.json; always reference env var.
                        "apiKey": "$UNILLM_API_KEY",
                        "models": Value::Object(model_map),
                    }
                }
            });
            RenderedClientConfig {
                id: "commandcode",
                name: "Command Code",
                description: "Adds a BYOK `unillm` provider to ~/.commandcode/providers.json.",
                default_path: target.default_path(),
                format: "json",
                content: pretty(&doc),
                env_commands: vec![
                    format!("export UNILLM_API_KEY=\"{}\"", sh_quote(&key_or_placeholder)),
                    "cmd  # then /model to pick unillm/<alias>".into(),
                ],
                cli_command,
                notes: vec![
                    "Wire format: openai-completions (default) | openai-responses | anthropic-messages."
                        .into(),
                    "Command Code rejects raw secrets in providers.json; export UNILLM_API_KEY in your shell."
                        .into(),
                ],
            }
        }
        ClientPresetId::DeepSeek => {
            let content = format!(
                "# DeepSeek CLI/TUI and OpenAI-compatible tools via unillm\n\
                 export DEEPSEEK_BASE_URL=\"{v1}\"\n\
                 export DEEPSEEK_API_KEY=\"{key}\"\n\
                 export DEEPSEEK_MODEL=\"{model}\"\n\
                 export OPENAI_BASE_URL=\"{v1}\"\n\
                 export OPENAI_API_KEY=\"{key}\"\n\
                 \n\
                 # Smoke test:\n\
                 # curl -s {v1}/chat/completions -H \"authorization: Bearer $DEEPSEEK_API_KEY\" \\\n\
                 #   -H 'content-type: application/json' \\\n\
                 #   -d '{{\"model\":\"{model}\",\"messages\":[{{\"role\":\"user\",\"content\":\"hi\"}}]}}'\n",
                v1 = sh_quote(&v1),
                key = sh_quote(&key_or_placeholder),
                model = sh_quote(&model),
            );
            RenderedClientConfig {
                id: "deepseek",
                name: "DeepSeek",
                description: "Environment for DeepSeek tools; map deepseek-chat/reasoner via unillm routes.",
                default_path: target.default_path(),
                format: "sh",
                content,
                env_commands: vec![
                    "source ~/.config/unillm/deepseek.env".into(),
                ],
                cli_command,
                notes: vec![
                    "Create routes for `deepseek-chat` / `deepseek-reasoner` with `unillm-proxy admin providers preset deepseek --api-key <KEY>`."
                        .into(),
                ],
            }
        }
        ClientPresetId::ClaudeCode => {
            let mut env_map = Map::new();
            env_map.insert("ANTHROPIC_BASE_URL".into(), json!(proxy));
            if let Some(ref k) = key_value {
                env_map.insert("ANTHROPIC_AUTH_TOKEN".into(), json!(k));
            }
            env_map.insert("ANTHROPIC_MODEL".into(), json!(model));
            env_map.insert("ANTHROPIC_DEFAULT_HAIKU_MODEL".into(), json!(model));
            env_map.insert("ANTHROPIC_DEFAULT_SONNET_MODEL".into(), json!(model));
            env_map.insert("ANTHROPIC_DEFAULT_OPUS_MODEL".into(), json!(model));
            let doc = json!({ "env": Value::Object(env_map) });
            RenderedClientConfig {
                id: "claude-code",
                name: "Claude Code",
                description: "Points Claude Code at the Anthropic-compatible /v1/messages endpoint.",
                default_path: target.default_path(),
                format: "json",
                content: pretty(&doc),
                env_commands: vec![
                    format!("export ANTHROPIC_BASE_URL=\"{}\"", sh_quote(&proxy)),
                    format!(
                        "export ANTHROPIC_AUTH_TOKEN=\"{}\"",
                        sh_quote(&key_or_placeholder)
                    ),
                    format!("export ANTHROPIC_MODEL=\"{}\"", sh_quote(&model)),
                    "claude".into(),
                ],
                cli_command,
                notes: vec![
                    "unillm accepts both ANTHROPIC_AUTH_TOKEN (Bearer) and ANTHROPIC_API_KEY (x-api-key) on /v1/messages."
                        .into(),
                    "ANTHROPIC_AUTH_TOKEN is omitted from settings.json unless --api-key is passed so shell env vars are not overwritten."
                        .into(),
                ],
            }
        }
        ClientPresetId::OpenAiSdk => {
            let content = format!(
                "# OpenAI-compatible SDKs/tools (Aider, Cline, Cursor, Continue, openai-python/node)\n\
                 export OPENAI_BASE_URL=\"{v1}\"\n\
                 export OPENAI_API_KEY=\"{key}\"\n\
                 export OPENAI_MODEL=\"{model}\"\n\
                 \n\
                 # Python: OpenAI(base_url=os.environ[\"OPENAI_BASE_URL\"], api_key=os.environ[\"OPENAI_API_KEY\"])\n\
                 # Node:   new OpenAI({{ baseURL: process.env.OPENAI_BASE_URL, apiKey: process.env.OPENAI_API_KEY }})\n",
                v1 = sh_quote(&v1),
                key = sh_quote(&key_or_placeholder),
                model = sh_quote(&model),
            );
            RenderedClientConfig {
                id: "openai-sdk",
                name: "OpenAI SDK / Aider / Cline / Cursor",
                description: "Generic OpenAI-compatible environment variables.",
                default_path: target.default_path(),
                format: "sh",
                content,
                env_commands: vec!["source ~/.config/unillm/openai.env".into()],
                cli_command,
                notes: vec![],
            }
        }
    };
    Ok(rendered)
}

/// Render every client preset, returning an error if options (such as `wire_api`) are invalid.
pub fn render_all_client_presets(
    opts: &ClientPresetOptions,
) -> Result<Vec<RenderedClientConfig>, String> {
    let mut out = Vec::with_capacity(ClientPresetId::ALL.len());
    for t in ClientPresetId::ALL {
        let mut o = opts.clone();
        if t != ClientPresetId::CommandCode {
            o.wire_api = None;
        }
        out.push(render_client_preset(t, &o)?);
    }
    Ok(out)
}

// -------------------------------------------------------------------------------------------------
// Safe file writer
// -------------------------------------------------------------------------------------------------

/// Result of writing a preset to disk.
#[derive(Debug, Clone)]
pub struct WriteOutcome {
    pub path: PathBuf,
    pub backup: Option<PathBuf>,
    pub merged: bool,
}

fn resolve_path(default_path: &str, output: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = output {
        return Ok(p.to_path_buf());
    }
    if let Some(rest) = default_path.strip_prefix("~/") {
        let home = std::env::var("HOME")
            .map_err(|_| "HOME is not set; pass --output <path>".to_string())?;
        return Ok(Path::new(&home).join(rest));
    }
    Ok(PathBuf::from(default_path))
}

fn reject_symlink(path: &Path) -> Result<(), String> {
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        return Err(format!(
            "refusing to write through symlink {}",
            path.display()
        ));
    }
    Ok(())
}

fn write_private(path: &Path, content: &str) -> Result<(), String> {
    reject_symlink(path)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}", uuid::Uuid::new_v4()));

    let write_res = (|| -> Result<(), String> {
        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)
                .map_err(|e| format!("failed to write {}: {e}", tmp_path.display()))?;
            f.write_all(content.as_bytes())
                .map_err(|e| format!("failed to write {}: {e}", tmp_path.display()))?;
            f.sync_all()
                .map_err(|e| format!("failed to sync {}: {e}", tmp_path.display()))?;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("failed to set mode 0600 on {}: {e}", tmp_path.display()))?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(&tmp_path, content)
                .map_err(|e| format!("failed to write {}: {e}", tmp_path.display()))?;
        }
        std::fs::rename(&tmp_path, path)
            .map_err(|e| format!("failed to replace {}: {e}", path.display()))?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

/// Deep-merge the unillm-owned parts of `new_doc` into `existing`, keeping everything else.
fn merge_json(target: ClientPresetId, existing: &mut Map<String, Value>, new_doc: &Value) {
    let Some(new_obj) = new_doc.as_object() else {
        return;
    };
    match target {
        ClientPresetId::ClaudeCode => {
            let env = existing
                .entry("env")
                .or_insert_with(|| Value::Object(Map::new()));
            if !env.is_object() {
                *env = Value::Object(Map::new());
            }
            if let (Some(dst), Some(src)) = (
                env.as_object_mut(),
                new_obj.get("env").and_then(|v| v.as_object()),
            ) {
                for (k, v) in src {
                    dst.insert(k.clone(), v.clone());
                }
            }
        }
        _ => {
            let provider = existing
                .entry("provider")
                .or_insert_with(|| Value::Object(Map::new()));
            if !provider.is_object() {
                *provider = Value::Object(Map::new());
            }
            if let (Some(dst), Some(src)) = (
                provider.as_object_mut(),
                new_obj
                    .get("provider")
                    .and_then(|v| v.get("unillm"))
                    .cloned(),
            ) {
                dst.insert("unillm".into(), src);
            }
            for (k, v) in new_obj {
                if k == "provider" {
                    continue;
                }
                // Keep top-level extras like `$schema`/`model` (overwrite `model` to select unillm).
                existing.insert(k.clone(), v.clone());
            }
        }
    }
}

/// Write (or safely merge) a rendered preset into its config file.
pub fn write_client_preset(
    target: ClientPresetId,
    rendered: &RenderedClientConfig,
    output: Option<&Path>,
    force: bool,
) -> Result<WriteOutcome, String> {
    let path = resolve_path(rendered.default_path, output)?;
    if !path.exists() {
        write_private(&path, &rendered.content)?;
        return Ok(WriteOutcome {
            path,
            backup: None,
            merged: false,
        });
    }

    if target.is_json() {
        reject_symlink(&path)?;
        let raw = std::fs::read_to_string(&path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        let parsed: Result<Value, _> = serde_json::from_str(&raw);
        let mut existing = match parsed {
            Ok(Value::Object(m)) => m,
            Ok(_) | Err(_) if force => Map::new(),
            Ok(_) => {
                return Err(format!(
                    "{} is not a JSON object; pass --force to overwrite",
                    path.display()
                ));
            }
            Err(e) => {
                return Err(format!(
                    "{} is not valid JSON ({e}); fix it or pass --force to overwrite",
                    path.display()
                ));
            }
        };
        let backup = PathBuf::from(format!("{}.bak", path.display()));
        write_private(&backup, &raw)?;
        let new_doc: Value = serde_json::from_str(&rendered.content)
            .map_err(|e| format!("internal error rendering JSON: {e}"))?;
        merge_json(target, &mut existing, &new_doc);
        write_private(&path, &pretty(&Value::Object(existing)))?;
        return Ok(WriteOutcome {
            path,
            backup: Some(backup),
            merged: true,
        });
    }

    if !force {
        return Err(format!(
            "{} already exists; pass --output <path> to write elsewhere or --force to overwrite",
            path.display()
        ));
    }
    reject_symlink(&path)?;
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let backup = PathBuf::from(format!("{}.bak", path.display()));
    write_private(&backup, &raw)?;
    write_private(&path, &rendered.content)?;
    Ok(WriteOutcome {
        path,
        backup: Some(backup),
        merged: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> ClientPresetOptions {
        ClientPresetOptions {
            proxy_url: "http://127.0.0.1:8080/".into(),
            api_key: None,
            model: "qwen4-35b-a3b".into(),
            models: vec!["deepseek-chat".into(), "qwen4-35b-a3b".into()],
            wire_api: None,
        }
    }

    fn tmp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("unillm-presets-{}-{name}", uuid::Uuid::new_v4()))
    }

    #[test]
    fn parse_aliases() {
        assert_eq!(
            ClientPresetId::parse("OpenCode"),
            Some(ClientPresetId::OpenCode)
        );
        assert_eq!(
            ClientPresetId::parse("ccode"),
            Some(ClientPresetId::CommandCode)
        );
        assert_eq!(
            ClientPresetId::parse("claude"),
            Some(ClientPresetId::ClaudeCode)
        );
        assert_eq!(
            ClientPresetId::parse("aider"),
            Some(ClientPresetId::OpenAiSdk)
        );
        assert_eq!(ClientPresetId::parse("nope"), None);
    }

    #[test]
    fn opencode_shape() {
        let r = render_client_preset(ClientPresetId::OpenCode, &opts()).unwrap();
        let v: Value = serde_json::from_str(&r.content).unwrap();
        assert_eq!(v["model"], "unillm/qwen4-35b-a3b");
        let p = &v["provider"]["unillm"];
        assert_eq!(p["npm"], "@ai-sdk/openai-compatible");
        assert_eq!(p["options"]["baseURL"], "http://127.0.0.1:8080/v1");
        assert_eq!(p["options"]["apiKey"], "{env:UNILLM_API_KEY}");
        assert!(p["models"]["deepseek-chat"].is_object());
        assert_eq!(p["models"].as_object().unwrap().len(), 2);
    }

    #[test]
    fn codex_shape() {
        let r = render_client_preset(ClientPresetId::Codex, &opts()).unwrap();
        assert!(r.content.contains("model_provider = \"unillm\""));
        assert!(
            r.content
                .contains("base_url = \"http://127.0.0.1:8080/v1\"")
        );
        assert!(r.content.contains("env_key = \"UNILLM_API_KEY\""));
        assert!(r.content.contains("wire_api = \"responses\""));
        assert_eq!(r.format, "toml");
    }

    #[test]
    fn commandcode_wire_formats() {
        let mut o = opts();
        o.api_key = Some("sk-must-not-inline".into());
        let r = render_client_preset(ClientPresetId::CommandCode, &o).unwrap();
        let v: Value = serde_json::from_str(&r.content).unwrap();
        assert_eq!(v["provider"]["unillm"]["api"], "openai-completions");
        assert_eq!(
            v["provider"]["unillm"]["baseURL"],
            "http://127.0.0.1:8080/v1"
        );
        // Never inline raw secrets; always reference $UNILLM_API_KEY.
        assert_eq!(v["provider"]["unillm"]["apiKey"], "$UNILLM_API_KEY");
        // Unprefixed model keys (Command Code prepends `<provider_id>/`).
        assert!(v["provider"]["unillm"]["models"]["deepseek-chat"].is_object());
        assert!(v["provider"]["unillm"]["models"]["unillm/deepseek-chat"].is_null());

        let mut o = opts();
        o.wire_api = Some("anthropic-messages".into());
        let r = render_client_preset(ClientPresetId::CommandCode, &o).unwrap();
        let v: Value = serde_json::from_str(&r.content).unwrap();
        assert_eq!(v["provider"]["unillm"]["baseURL"], "http://127.0.0.1:8080");

        o.wire_api = Some("bogus".into());
        assert!(render_client_preset(ClientPresetId::CommandCode, &o).is_err());
    }

    #[test]
    fn claude_deepseek_openai_shapes_and_inline_key() {
        // Without api_key, ANTHROPIC_AUTH_TOKEN is omitted so shell env vars win.
        let r_no_key = render_client_preset(ClientPresetId::ClaudeCode, &opts()).unwrap();
        let v_no_key: Value = serde_json::from_str(&r_no_key.content).unwrap();
        assert_eq!(
            v_no_key["env"]["ANTHROPIC_BASE_URL"],
            "http://127.0.0.1:8080"
        );
        assert!(v_no_key["env"].get("ANTHROPIC_AUTH_TOKEN").is_none());
        assert_eq!(v_no_key["env"]["ANTHROPIC_MODEL"], "qwen4-35b-a3b");
        assert_eq!(
            v_no_key["env"]["ANTHROPIC_DEFAULT_HAIKU_MODEL"],
            "qwen4-35b-a3b"
        );
        assert_eq!(
            v_no_key["env"]["ANTHROPIC_DEFAULT_SONNET_MODEL"],
            "qwen4-35b-a3b"
        );
        assert_eq!(
            v_no_key["env"]["ANTHROPIC_DEFAULT_OPUS_MODEL"],
            "qwen4-35b-a3b"
        );

        let mut o = opts();
        o.api_key = Some("sk-abc\"$x".into());
        let r = render_client_preset(ClientPresetId::ClaudeCode, &o).unwrap();
        let v: Value = serde_json::from_str(&r.content).unwrap();
        assert_eq!(v["env"]["ANTHROPIC_BASE_URL"], "http://127.0.0.1:8080");
        assert_eq!(v["env"]["ANTHROPIC_AUTH_TOKEN"], "sk-abc\"$x");

        let d = render_client_preset(ClientPresetId::DeepSeek, &o).unwrap();
        assert!(
            d.content
                .contains("DEEPSEEK_BASE_URL=\"http://127.0.0.1:8080/v1\"")
        );
        assert!(d.content.contains("sk-abc\\\"\\$x"));

        let s = render_client_preset(ClientPresetId::OpenAiSdk, &opts()).unwrap();
        assert!(s.content.contains("OPENAI_API_KEY=\"YOUR_VIRTUAL_KEY\""));
    }

    #[test]
    fn render_all_returns_six_and_errors_on_bad_wire_api() {
        assert_eq!(render_all_client_presets(&opts()).unwrap().len(), 6);
        let mut bad = opts();
        bad.wire_api = Some("bogus".into());
        assert!(render_all_client_presets(&bad).is_err());
    }

    #[test]
    fn commandcode_cli_command_includes_wire_api_and_rejects_control_chars() {
        let mut o = opts();
        o.wire_api = Some("openai-responses".into());
        let r = render_client_preset(ClientPresetId::CommandCode, &o).unwrap();
        assert!(
            r.cli_command.contains("--api openai-responses"),
            "cli_command={}",
            r.cli_command
        );

        let mut bad = opts();
        bad.model = "m\n[evil]".into();
        assert!(render_client_preset(ClientPresetId::Codex, &bad).is_err());
        let mut bad2 = opts();
        bad2.proxy_url = "http://x\nrm -rf /".into();
        assert!(render_client_preset(ClientPresetId::DeepSeek, &bad2).is_err());
        let mut bad3 = opts();
        bad3.api_key = Some("sk\necho pwn".into());
        assert!(render_client_preset(ClientPresetId::DeepSeek, &bad3).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn backup_is_0600_and_symlink_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let path = tmp("priv.json");
        std::fs::write(&path, r#"{"provider":{}}"#).unwrap();
        let r = render_client_preset(ClientPresetId::OpenCode, &opts()).unwrap();
        let out = write_client_preset(ClientPresetId::OpenCode, &r, Some(&path), false).unwrap();
        let bak = out.backup.unwrap();
        assert_eq!(
            std::fs::metadata(&bak).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let link = tmp("link.json");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(write_client_preset(ClientPresetId::OpenCode, &r, Some(&link), true).is_err());
        let _ = std::fs::remove_file(&link);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&bak);
    }

    #[test]
    fn json_merge_preserves_other_providers_and_creates_backup() {
        let path = tmp("opencode.json");
        std::fs::write(
            &path,
            r#"{"theme":"dark","provider":{"other":{"name":"Other"}}}"#,
        )
        .unwrap();
        let r = render_client_preset(ClientPresetId::OpenCode, &opts()).unwrap();
        let out = write_client_preset(ClientPresetId::OpenCode, &r, Some(&path), false).unwrap();
        assert!(out.merged);
        assert!(out.backup.as_ref().unwrap().exists());
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(v["theme"], "dark");
        assert_eq!(v["provider"]["other"]["name"], "Other");
        assert_eq!(v["provider"]["unillm"]["name"], "unillm Proxy");
        assert_eq!(v["model"], "unillm/qwen4-35b-a3b");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(out.backup.unwrap());
    }

    #[test]
    fn claude_merge_keeps_other_env() {
        let path = tmp("settings.json");
        std::fs::write(&path, r#"{"env":{"FOO":"bar"},"permissions":{}}"#).unwrap();
        let r = render_client_preset(ClientPresetId::ClaudeCode, &opts()).unwrap();
        let out = write_client_preset(ClientPresetId::ClaudeCode, &r, Some(&path), false).unwrap();
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(v["env"]["FOO"], "bar");
        assert_eq!(v["env"]["ANTHROPIC_MODEL"], "qwen4-35b-a3b");
        assert!(v["permissions"].is_object());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(out.backup.unwrap());
    }

    #[test]
    fn invalid_json_refused_without_force_and_toml_overwrite_guard() {
        let path = tmp("bad.json");
        std::fs::write(&path, "{not json").unwrap();
        let r = render_client_preset(ClientPresetId::OpenCode, &opts()).unwrap();
        assert!(write_client_preset(ClientPresetId::OpenCode, &r, Some(&path), false).is_err());
        let out = write_client_preset(ClientPresetId::OpenCode, &r, Some(&path), true).unwrap();
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert!(v["provider"]["unillm"].is_object());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(out.backup.unwrap());

        let toml = tmp("config.toml");
        std::fs::write(&toml, "existing = true\n").unwrap();
        let c = render_client_preset(ClientPresetId::Codex, &opts()).unwrap();
        assert!(write_client_preset(ClientPresetId::Codex, &c, Some(&toml), false).is_err());
        assert_eq!(std::fs::read_to_string(&toml).unwrap(), "existing = true\n");
        let out = write_client_preset(ClientPresetId::Codex, &c, Some(&toml), true).unwrap();
        assert!(
            std::fs::read_to_string(&toml)
                .unwrap()
                .contains("model_provider")
        );
        let _ = std::fs::remove_file(&toml);
        let _ = std::fs::remove_file(out.backup.unwrap());
    }

    #[test]
    fn fresh_write_creates_parent_dirs() {
        let dir = tmp("nested");
        let path = dir.join("a/b/opencode.json");
        let r = render_client_preset(ClientPresetId::OpenCode, &opts()).unwrap();
        let out = write_client_preset(ClientPresetId::OpenCode, &r, Some(&path), false).unwrap();
        assert!(!out.merged && out.backup.is_none());
        assert!(path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn provider_preset_lookup() {
        let a = find_provider_preset("anthropic").unwrap();
        assert_eq!(a.base_url, "https://api.anthropic.com/v1");
        let p = find_provider_preset("DeepSeek").unwrap();
        assert_eq!(p.base_url, "https://api.deepseek.com/v1");
        assert_eq!(p.default_models, &["deepseek-chat", "deepseek-reasoner"]);
        assert!(!find_provider_preset("ollama").unwrap().requires_api_key);
        assert!(find_provider_preset("nope").is_none());
        assert_eq!(provider_presets().len(), 6);
    }
}

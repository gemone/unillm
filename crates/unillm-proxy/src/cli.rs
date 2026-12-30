//! Admin CLI (`DESIGN.md` §13.4). Mirrors the `/admin/*` REST API against a running proxy. The
//! target URL and admin token come from `UNILLM_PROXY_URL` (default `http://127.0.0.1:8080`) and
//! `UNILLM_ADMIN_TOKEN`. Responses are printed as pretty JSON to stdout.

use std::env;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use uuid::Uuid;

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
    /// Admin operations against a running proxy.
    Admin {
        #[command(subcommand)]
        cmd: AdminCmd,
    },
}

#[derive(Subcommand)]
pub enum AdminCmd {
    /// Virtual-key management.
    Keys {
        #[command(subcommand)]
        action: KeysCmd,
    },
    /// Model-catalog management.
    Models {
        #[command(subcommand)]
        action: CrudCmd,
    },
    /// Routing-rule management.
    Routes {
        #[command(subcommand)]
        action: CrudCmd,
    },
    /// First-class upstream Provider management (1 Provider -> N Keys).
    Providers {
        #[command(subcommand)]
        action: ProvidersCmd,
    },
    /// Upstream multi-key provider pool management.
    ProviderKeys {
        #[command(subcommand)]
        action: ProviderKeysCmd,
    },
    /// Protobuf/gRPC plugin management.
    Plugins {
        #[command(subcommand)]
        action: PluginsCmd,
    },
    /// Aggregated usage/cost.
    Usage {
        #[arg(long)]
        key_id: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        group_by: Option<String>,
    },
    /// Recent request logs.
    Logs {
        #[arg(long)]
        key_id: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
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
}

#[derive(Subcommand)]
pub enum KeysCmd {
    /// Create a virtual key (the secret is printed once).
    Create {
        #[arg(long)]
        tenant: String,
        #[arg(long = "scope")]
        scopes: Vec<String>,
        #[arg(long)]
        rpm: Option<i32>,
    },
    /// List keys (no secrets).
    List {
        #[arg(long)]
        tenant: Option<String>,
    },
    /// Revoke a key by id.
    Revoke { id: String },
}

/// Shared create/list/delete shape for models and routes.
#[derive(Subcommand)]
pub enum CrudCmd {
    /// List all rows.
    List,
    /// Create/update from a JSON body (`--json '{...}'`).
    Create {
        #[arg(long)]
        json: String,
    },
    /// Delete by identifier(s): models take `<provider> <native_model>`, routes take `<alias>`.
    Delete {
        #[arg(num_args = 1..)]
        args: Vec<String>,
    },
}

/// First-class Provider commands.
#[derive(Subcommand)]
pub enum ProvidersCmd {
    /// List all providers with their nested masked keys & health.
    List,
    /// Create or update a provider from a JSON body.
    Create { json: String },
    /// Delete a provider and all its keys by name.
    Delete { name: String },
    /// Add a key under a named provider.
    AddKey { name: String, json: String },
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

/// Multi-key provider pool commands.
#[derive(Subcommand)]
pub enum ProviderKeysCmd {
    /// List all provider keys (masked) and runtime health.
    List {
        #[arg(long)]
        provider: Option<String>,
    },
    /// Add a provider key from a JSON body.
    Create { json: String },
    /// Delete a DB-backed provider key by UUID.
    Delete { id: String },
    /// Reset circuit breaker / cooldown for a key id.
    ResetHealth { id: String },
}

/// Proto/gRPC plugin commands.
#[derive(Subcommand)]
pub enum PluginsCmd {
    /// List registered plugins.
    List,
    /// Upsert a plugin from a JSON body.
    Create { json: String },
    /// Delete a plugin by UUID.
    Delete { id: String },
}

/// Run an admin command against the proxy at `UNILLM_PROXY_URL`, authenticating with
/// `UNILLM_ADMIN_TOKEN`.
pub async fn run_admin(cmd: AdminCmd) -> Result<(), Box<dyn std::error::Error>> {
    let base = env::var("UNILLM_PROXY_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    let token =
        env::var("UNILLM_ADMIN_TOKEN").map_err(|_| "UNILLM_ADMIN_TOKEN is required for admin")?;
    run_admin_at(cmd, &base, &token).await
}

/// Run an admin command against `base` with `token` (the testable core; `run_admin` reads env then
/// delegates here).
pub async fn run_admin_at(
    cmd: AdminCmd,
    base: &str,
    token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();
    let auth = format!("Bearer {token}");

    match cmd {
        AdminCmd::Keys { action } => match action {
            KeysCmd::Create {
                tenant,
                scopes,
                rpm,
            } => {
                let body = json!({"tenant_id": tenant, "scopes": scopes, "rpm": rpm});
                let r = client
                    .post(format!("{base}/admin/keys"))
                    .header("authorization", &auth)
                    .json(&body)
                    .send()
                    .await?;
                print_response(r).await?;
            }
            KeysCmd::List { tenant } => {
                let mut req = client
                    .get(format!("{base}/admin/keys"))
                    .header("authorization", &auth);
                if let Some(t) = tenant {
                    req = req.query(&[("tenant_id", t)]);
                }
                print_response(req.send().await?).await?;
            }
            KeysCmd::Revoke { id } => {
                print_response(
                    client
                        .delete(format!("{base}/admin/keys/{id}"))
                        .header("authorization", &auth)
                        .send()
                        .await?,
                )
                .await?;
            }
        },
        AdminCmd::Models { action } => match action {
            CrudCmd::List => {
                get_list(&client, base, &auth, "/admin/models").await?;
            }
            CrudCmd::Create { json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(&client, base, &auth, "/admin/models", body).await?;
            }
            CrudCmd::Delete { args } => {
                let (provider, native_model) =
                    two(&args, "models delete <provider> <native_model>")?;
                delete(
                    &client,
                    base,
                    &auth,
                    &format!("/admin/models/{provider}/{native_model}"),
                )
                .await?;
            }
        },
        AdminCmd::Routes { action } => match action {
            CrudCmd::List => {
                get_list(&client, base, &auth, "/admin/routes").await?;
            }
            CrudCmd::Create { json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(&client, base, &auth, "/admin/routes", body).await?;
            }
            CrudCmd::Delete { args } => {
                let alias = one(&args, "routes delete <alias>")?;
                delete(&client, base, &auth, &format!("/admin/routes/{alias}")).await?;
            }
        },
        AdminCmd::Providers { action } => match action {
            ProvidersCmd::List => {
                get_list(&client, base, &auth, "/admin/providers").await?;
            }
            ProvidersCmd::Create { json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(&client, base, &auth, "/admin/providers", body).await?;
            }
            ProvidersCmd::Delete { name } => {
                delete(&client, base, &auth, &format!("/admin/providers/{name}")).await?;
            }
            ProvidersCmd::AddKey { name, json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(
                    &client,
                    base,
                    &auth,
                    &format!("/admin/providers/{name}/keys"),
                    body,
                )
                .await?;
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
                upsert(&client, base, &auth, "/admin/providers", body).await?;
                if !no_routes {
                    for m in p.default_models {
                        let route = json!({
                            "alias": m,
                            "provider": prov_name,
                            "native_model": m,
                            "enabled": true,
                        });
                        upsert(&client, base, &auth, "/admin/routes", route).await?;
                    }
                }
            }
        },
        AdminCmd::ProviderKeys { action } => match action {
            ProviderKeysCmd::List { provider } => {
                let mut req = client
                    .get(format!("{base}/admin/provider-keys"))
                    .header("authorization", &auth);
                if let Some(p) = provider {
                    req = req.query(&[("provider", p)]);
                }
                print_response(req.send().await?).await?;
            }
            ProviderKeysCmd::Create { json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(&client, base, &auth, "/admin/provider-keys", body).await?;
            }
            ProviderKeysCmd::Delete { id } => {
                delete(&client, base, &auth, &format!("/admin/provider-keys/{id}")).await?;
            }
            ProviderKeysCmd::ResetHealth { id } => {
                print_response(
                    client
                        .post(format!("{base}/admin/provider-keys/{id}/reset-health"))
                        .header("authorization", &auth)
                        .send()
                        .await?,
                )
                .await?;
            }
        },
        AdminCmd::Plugins { action } => match action {
            PluginsCmd::List => {
                get_list(&client, base, &auth, "/admin/plugins").await?;
            }
            PluginsCmd::Create { json } => {
                let body: Value = serde_json::from_str(&json)?;
                upsert(&client, base, &auth, "/admin/plugins", body).await?;
            }
            PluginsCmd::Delete { id } => {
                delete(&client, base, &auth, &format!("/admin/plugins/{id}")).await?;
            }
        },
        AdminCmd::Usage {
            key_id,
            model,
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
            if let Some(v) = group_by {
                req = req.query(&[("group_by", v)]);
            }
            print_response(req.send().await?).await?;
        }
        AdminCmd::Logs { key_id, limit } => {
            let mut req = client
                .get(format!("{base}/admin/logs"))
                .header("authorization", &auth)
                .query(&[("limit", limit.to_string())]);
            if let Some(v) = key_id {
                req = req.query(&[("key_id", v)]);
            }
            print_response(req.send().await?).await?;
        }
        AdminCmd::Cache { scope, key_hash } => {
            let mut body = json!({});
            if let Some(v) = scope {
                body["scope"] = v.into();
            }
            if let Some(v) = key_hash {
                body["key_hash"] = v.into();
            }
            print_response(
                client
                    .post(format!("{base}/admin/cache/invalidate"))
                    .header("authorization", &auth)
                    .json(&body)
                    .send()
                    .await?,
            )
            .await?;
        }
    }
    Ok(())
}

async fn get_list(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    print_response(
        client
            .get(format!("{base}{path}"))
            .header("authorization", auth)
            .send()
            .await?,
    )
    .await
}

async fn upsert(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    path: &str,
    body: Value,
) -> Result<(), Box<dyn std::error::Error>> {
    print_response(
        client
            .post(format!("{base}{path}"))
            .header("authorization", auth)
            .json(&body)
            .send()
            .await?,
    )
    .await
}

async fn delete(
    client: &reqwest::Client,
    base: &str,
    auth: &str,
    path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    print_response(
        client
            .delete(format!("{base}{path}"))
            .header("authorization", auth)
            .send()
            .await?,
    )
    .await
}

fn one(args: &[String], usage: &str) -> Result<String, String> {
    if args.len() != 1 {
        return Err(usage.into());
    }
    Ok(args[0].clone())
}

fn two(args: &[String], usage: &str) -> Result<(String, String), String> {
    if args.len() != 2 {
        return Err(usage.into());
    }
    Ok((args[0].clone(), args[1].clone()))
}

/// Print the response status + body (pretty JSON if the body is JSON, else raw text).
async fn print_response(r: reqwest::Response) -> Result<(), Box<dyn std::error::Error>> {
    let status = r.status();
    let text = r.text().await?;
    if status.is_success() {
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            println!("{}", serde_json::to_string_pretty(&v)?);
        } else {
            println!("{text}");
        }
        Ok(())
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
             # --- upstream providers (optional; you can also configure via /ui -> Providers) ---\n\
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
         \x20 - Upstream Provider Keys              : configure in /ui -> Providers (or UNILLM_PROV_*_KEY)\n\
         \x20 - Database URL                        : {db_url}\n\n\
         Auth rules:\n\
         \x20 - Headers : Authorization: Bearer <token> or X-Unillm-Key: <token>\n\
         \x20 - Rejected: query-param keys (?key= / ?api_key=) always return 400\n\
         \x20 - Isolated: Admin Token only unlocks /admin/* & /ui; /v1/* requires a Virtual Key (scope: data)\n\
         \x20 - Prod tip: unset UNILLM_SEED_KEY and mint scoped keys via /ui or `unillm-proxy admin keys create`\n\n\
         Step 1 — Start the proxy:\n\
         \x20 Shell  : set -a && source {env_path} && set +a && unillm-proxy\n\
         \x20 Docker : docker run --rm -p 8080:8080 --env-file {env_path} ghcr.io/gemone/unillm-proxy:latest\n\n\
         Step 2 — Open the Web Console and sign in with Admin Token:\n\
         \x20 http://127.0.0.1:8080/ui\n\n\
         Step 3 — Add a Provider (+ weighted keys) & Route:\n\
         \x20 In /ui: open Providers -> + Add Provider, then Routes & Models -> + Add Route\n\
         \x20 Or CLI: unillm-proxy admin providers list\n\
         \x20         unillm-proxy admin routes create --json '{{\"alias\":\"gpt-4o\",\"provider\":\"openai\",\"native_model\":\"gpt-4o\"}}'\n\n\
         Step 4 — Send your first request & inspect metrics:\n\
         \x20 curl -s http://127.0.0.1:8080/v1/chat/completions \\\n\
         \x20   -H \"authorization: Bearer {seed_key}\" \\\n\
         \x20   -H \"content-type: application/json\" \\\n\
         \x20   -d '{{\"model\":\"gpt-4o\",\"messages\":[{{\"role\":\"user\",\"content\":\"hello\"}}]}}'\n\
         \x20 curl -s http://127.0.0.1:8080/metrics | head\n\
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
                max_output_tokens: 16_384,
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

    /// Round-trip: the CLI creates a key against a live proxy, then lists it.
    #[tokio::test]
    async fn cli_creates_key_round_trip() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        run_admin_at(
            AdminCmd::Keys {
                action: KeysCmd::Create {
                    tenant: Uuid::new_v4().to_string(),
                    scopes: vec!["data".into()],
                    rpm: None,
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("cli create succeeds");

        run_admin_at(
            AdminCmd::Keys {
                action: KeysCmd::List { tenant: None },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("cli list succeeds");
    }

    /// A wrong admin token surfaces as an error (the server returns 401).
    #[tokio::test]
    async fn cli_wrong_token_errors() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        let err = run_admin_at(
            AdminCmd::Usage {
                key_id: None,
                model: None,
                group_by: None,
            },
            &base,
            "wrong-token",
        )
        .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn cli_models_create_list_delete() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        run_admin_at(
            AdminCmd::Models {
                action: CrudCmd::Create {
                    json: json!({"provider":"openai","native_model":"gpt-test","display_name":"T"})
                        .to_string(),
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("models create");
        run_admin_at(
            AdminCmd::Models {
                action: CrudCmd::List,
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("models list");
        run_admin_at(
            AdminCmd::Models {
                action: CrudCmd::Delete {
                    args: vec!["openai".into(), "gpt-test".into()],
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("models delete");
    }

    #[tokio::test]
    async fn cli_routes_usage_logs() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        run_admin_at(
            AdminCmd::Routes {
                action: CrudCmd::Create {
                    json: json!({"alias":"gpt-4o","provider":"openai","native_model":"gpt-4o"})
                        .to_string(),
                },
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("routes create");
        run_admin_at(
            AdminCmd::Routes {
                action: CrudCmd::List,
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("routes list");
        run_admin_at(
            AdminCmd::Usage {
                key_id: None,
                model: None,
                group_by: Some("model".into()),
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("usage");
        run_admin_at(
            AdminCmd::Logs {
                key_id: None,
                limit: 10,
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("logs");
    }

    #[tokio::test]
    async fn cli_cache_invalidate() {
        let (base, _store) = spawn_admin_proxy("admin-secret").await;
        // Flush-all on an empty cache → 0 invalidated, but the command wiring must succeed.
        run_admin_at(
            AdminCmd::Cache {
                scope: None,
                key_hash: None,
            },
            &base,
            "admin-secret",
        )
        .await
        .expect("cache invalidate");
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
        // Re-running is idempotent.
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
        // Cloud preset without a key is rejected.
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
    fn cli_parses_routes_create_json_flag() {
        let cli =
            Cli::try_parse_from(["unillm-proxy", "admin", "routes", "create", "--json", "{}"])
                .expect("--json flag should parse");
        assert!(matches!(
            cli.command,
            Some(TopCmd::Admin {
                cmd: AdminCmd::Routes {
                    action: CrudCmd::Create { .. }
                }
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

        // Re-running without --force keeps existing secrets.
        let g2 = run_init(&env_path, false).expect("idempotent init");
        assert!(g2.contains("already exists"));
        assert!(g2.contains(&tok1));
        let content2 = std::fs::read_to_string(&env_path).unwrap();
        assert_eq!(content1, content2);

        // --force overwrites with fresh secrets.
        let g3 = run_init(&env_path, true).expect("force init");
        assert!(g3.contains("Created "));
        let content3 = std::fs::read_to_string(&env_path).unwrap();
        let tok3 = parse_env_value(&content3, "UNILLM_ADMIN_TOKEN").unwrap();
        assert_ne!(tok1, tok3);

        let _ = std::fs::remove_dir_all(&dir);
    }
}

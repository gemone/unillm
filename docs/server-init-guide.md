# Server Init & Setup Guide

A step-by-step guide to initializing a fresh `unillm-proxy` server, setting up authentication, configuring upstream providers and weighted API keys, creating routes and virtual keys, and verifying live traffic and metrics.

## 1. Choose a Deployment Mode

### Option A — Prebuilt Release Binary (fastest)

Download the archive for your platform from [GitHub Releases](https://github.com/gemone/unillm/releases) (`linux-x86_64`, `linux-arm64`, `macos-arm64`, `macos-x86_64`, `windows-x86_64`), verify with `SHA256SUMS.txt`, extract it, and run:

```bash
# 1) Generate .env with fresh local secrets (idempotent; mode 0600 on Unix)
./unillm-proxy init

# 2) Load .env and start the proxy (default bind: 0.0.0.0:8080, SQLite: ./unillm.db)
set -a && source .env && set +a
./unillm-proxy
```

> Pass `--output /path/to/.env` to write somewhere else, or `--force` to regenerate secrets.

### Option B — Multi-arch Docker Image (`linux/amd64`, `linux/arm64`)

```bash
docker run --rm -p 8080:8080 \
  -e UNILLM_KEY_PEPPER="$(openssl rand -hex 32)" \
  -e UNILLM_ADMIN_TOKEN="$(openssl rand -hex 16)" \
  -e UNILLM_SEED_KEY="sk-unillm-dev-change-me" \
  -e UNILLM_DATABASE_URL="sqlite:///data/unillm.db" \
  -v unillm-data:/data \
  ghcr.io/gemone/unillm-proxy:latest
```

To use PostgreSQL instead of SQLite:

```bash
-e UNILLM_DATABASE_URL="postgres://unillm:unillm@postgres:5432/unillm"
```

### Option C — From Source (SQLite or PostgreSQL)

```bash
# Generate .env and print next steps
scripts/init.sh

# Build and run with SQLite
scripts/init.sh --run

# Start PostgreSQL via docker compose and run with --features postgres
scripts/init.sh --postgres --run
```

## 2. Understand the 3 Key Types

| Key Type | Env Var / Location | Purpose |
| --- | --- | --- |
| **Admin Token** | `UNILLM_ADMIN_TOKEN` | Logs into the Web Console (`/ui`) and authorizes `/admin/*` APIs & CLI. |
| **Virtual Keys** | `UNILLM_SEED_KEY` or minted in `/ui → Virtual Keys` | Client/caller Bearer keys for `/v1/*` and Playground. Stored one-way SHA-256 hashed in DB. |
| **Upstream Provider Keys** | `/ui → Providers` (or `UNILLM_PROV_*_KEY` / `UNILLM_PROVIDERS_CONFIG`) | Real LLM API keys used by `unillm-proxy` to talk to OpenAI, Anthropic, OpenRouter, DeepSeek, or local OpenAI-compatible servers. |

## 3. Authentication & Security Model

### Endpoint Access Matrix

| Endpoint Group | Paths | Required Auth |
| --- | --- | --- |
| **Public / Operational** | `/health`, `/ready`, `/metrics`, `/openapi.json`, `/docs`, `/ui` (static assets) | None (protect `/ui`, `/docs`, `/metrics` behind TLS / reverse proxy in prod) |
| **Data Plane** | `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/unillm/v1/responses`, `/v1/models` | Active **Virtual Key** with `data` scope |
| **Control Plane** | `/admin/*` | **`UNILLM_ADMIN_TOKEN`** (constant-time check; returns `401` if unset) |

### Accepted Auth Headers

Both data-plane and admin endpoints read credentials strictly from HTTP headers:
- `Authorization: Bearer <token>` (preferred)
- `X-Unillm-Key: <token>`

Query-parameter credentials (`?key=...` or `?api_key=...`) are **explicitly rejected with `400`** to prevent leaking keys into access logs and proxies.

### Admin Auth (`UNILLM_ADMIN_TOKEN`)

- **Strict separation**: data-plane Virtual Keys are never accepted on `/admin/*`, and `UNILLM_ADMIN_TOKEN` is never accepted on `/v1/*`.
- **Secure default**: if `UNILLM_ADMIN_TOKEN` is unset, every `/admin/*` endpoint returns `401 Unauthorized`.
- **Web Console storage**: `/ui` stores the Admin Token in `sessionStorage` only (cleared when the browser tab closes).

### Data-Plane Virtual Keys

- **Storage & pepper**: secrets are stored solely as `SHA-256(UNILLM_KEY_PEPPER || secret)` with an 8-character `key_prefix`. Plaintext secrets are shown **once** at creation. Rotating `UNILLM_KEY_PEPPER` invalidates all existing Virtual Keys.
- **Scopes & quotas**: keys carry `scopes` (`data`, `admin`, `read-usage`) plus optional `model_allowlist`, `rpm`, `tpm`, `budget_daily_tokens`, `max_concurrency`, and `expires_at` (RFC 3339).

Create and revoke a Virtual Key via CLI or REST:

```bash
export UNILLM_PROXY_URL=http://127.0.0.1:8080
export UNILLM_ADMIN_TOKEN=<your-admin-token>

# Create a scoped key (secret printed once)
unillm-proxy admin keys create \
  --tenant 00000000-0000-0000-0000-000000000000 \
  --scope data \
  --rpm 60

# REST equivalent with model allowlist & daily token budget
curl -X POST http://127.0.0.1:8080/admin/keys \
  -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "tenant_id": "00000000-0000-0000-0000-000000000000",
    "scopes": ["data"],
    "model_allowlist": ["gpt-4o"],
    "rpm": 60,
    "budget_daily_tokens": 200000
  }'

# Revoke immediately
unillm-proxy admin keys revoke <KEY_UUID>
```

Client SDK auth examples (note Anthropic SDK uses `auth_token` so it sends `Authorization: Bearer`):

```python
# OpenAI SDK
from openai import OpenAI
client = OpenAI(base_url="http://127.0.0.1:8080/v1", api_key="sk-unillm-...")

# Anthropic SDK (use auth_token so Bearer header is sent instead of x-api-key)
from anthropic import Anthropic
client = Anthropic(base_url="http://127.0.0.1:8080", auth_token="sk-unillm-...")

# unillm Python SDK
import unillm
client = unillm.Client("openai", "sk-unillm-...", base_url="http://127.0.0.1:8080")
```

### Upstream & Plugin Credential Isolation

- `unillm-proxy` strips inbound client auth headers before forwarding upstream and injects the selected **Upstream Provider Key** from the provider pool (`Authorization: Bearer` for OpenAI-compatible backends, `x-api-key` for Anthropic).
- Before invoking external Proto/gRPC plugins, `authorization`, `x-api-key`, `x-unillm-key`, `proxy-authorization`, `cookie`, and `set-cookie` are stripped from `RequestContext.headers`.

### Production Hardening Checklist

- Generate strong random secrets: `UNILLM_KEY_PEPPER` (≥32 bytes) and `UNILLM_ADMIN_TOKEN` (≥16 bytes).
- **Unset `UNILLM_SEED_KEY`** in production; mint per-app/per-tenant Virtual Keys with explicit quotas instead.
- Terminate TLS at a reverse proxy/ingress and restrict external access to `/ui`, `/docs`, and `/metrics` (network ACL, VPN, or proxy auth).

## 4. First-Boot Configuration Checklist

Open **`http://127.0.0.1:8080/ui`** and sign in with your **`UNILLM_ADMIN_TOKEN`**. The Overview page displays an interactive **Server Setup Guide** (also accessible anytime via **`? Guide`** in the top bar) that tracks each step live:

### Step 1 — Add a Provider & Weighted Key Pool

In **`Providers → + Add Provider`** (or via CLI / `UNILLM_PROVIDERS_CONFIG`):
- **Cloud provider example**: `name: "openai"`, `provider_type: "openai"`, `base_url: "https://api.openai.com/v1"`.
- **Self-hosted / local OpenAI-compatible example** (vLLM, llama.cpp, Ollama, etc.): `name: "local-qwen"`, `provider_type: "openai"`, `base_url: "http://192.168.1.10:3001/v1"`.
- Attach one or more **API Keys** under the provider with weights (e.g. `0.7` primary, `0.3` secondary, `0.0` backup-only). On `429` / auth errors, `unillm-proxy` rotates to healthy keys and puts failing keys on cooldown.

### Step 2 — Create a Route

In **`Routes & Models → + Add Route`** (or CLI):

```bash
unillm-proxy admin routes create --json '{
  "alias": "gpt-4o",
  "provider": "openai",
  "native_model": "gpt-4o",
  "fallback": []
}'
```

Routes can target built-in providers (`openai`, `anthropic`, `openrouter`, `deepseek`) or any custom provider name you created in Step 1 (e.g. `local-qwen`).

### Step 3 — Verify a Virtual Key

Use your `UNILLM_SEED_KEY` for initial testing, or mint scoped keys in **`Virtual Keys → + Mint Virtual Key`** with model allowlists, RPM/TPM limits, daily token budgets, and max concurrency.

### Step 4 — Send Test Requests

Use **`Playground`** in `/ui` (supports OpenAI Chat, OpenAI Responses / Codex, Anthropic, and Canonical endpoints with live SSE streaming and `+ Quick Mint`), or run `curl`:

```bash
# OpenAI Chat Completions
curl -s http://127.0.0.1:8080/v1/chat/completions \
  -H "authorization: Bearer <VIRTUAL_KEY>" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}'

# OpenAI Responses (Codex CLI compatible)
curl -s http://127.0.0.1:8080/v1/responses \
  -H "authorization: Bearer <VIRTUAL_KEY>" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","input":"hello"}'

# Anthropic Messages
curl -s http://127.0.0.1:8080/v1/messages \
  -H "authorization: Bearer <VIRTUAL_KEY>" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}'

# Canonical Responses
curl -s http://127.0.0.1:8080/unillm/v1/responses \
  -H "authorization: Bearer <VIRTUAL_KEY>" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","input":[{"type":"message","role":"user","content":"hello"}]}'
```

Check health & readiness:

```bash
curl -s http://127.0.0.1:8080/health   # always 200 when process is up
curl -s http://127.0.0.1:8080/ready    # 200 once >= 1 enabled upstream key is configured
```

## 5. Quick Connect Coding Agents

Point OpenCode, Codex CLI, Command Code, DeepSeek tools, Claude Code, or any OpenAI-compatible SDK
at the proxy in one command. Configs never embed keys by default — they reference
`$UNILLM_API_KEY` (mint a Virtual Key first; pass `--api-key` to inline one).

```bash
# 1) Add an upstream from a preset (also creates routes for its default models)
unillm-proxy admin providers preset deepseek --api-key sk-...      # deepseek-chat, deepseek-reasoner
unillm-proxy admin providers preset ollama                          # local, no key needed
#    presets: deepseek | openai | anthropic | openrouter | ollama | vllm

# 2) Print or write the client config
unillm-proxy connect list
unillm-proxy connect opencode    --model deepseek-chat --write      # ~/.config/opencode/opencode.json (merged, .bak kept)
unillm-proxy connect codex       --model gpt-5.3-codex --write      # ~/.codex/config.toml (wire_api = "responses")
unillm-proxy connect commandcode --model deepseek-chat --api openai-responses --write   # ~/.commandcode/providers.json
unillm-proxy connect deepseek    --model deepseek-chat > ~/.config/unillm/deepseek.env
unillm-proxy connect claude-code --model claude-sonnet-4-6 --write  # ~/.claude/settings.json
unillm-proxy connect openai-sdk  --model gpt-4o                     # Aider / Cline / Cursor / Continue env vars
```

JSON targets are deep-merged (other providers and settings are preserved, with a `.bak` backup);
non-JSON targets refuse to overwrite unless `--force`. Use `--output <path>` to write elsewhere and
`--proxy-url` when the proxy is not at `http://127.0.0.1:8080`. The same data is available in
`/ui → Overview → Quick Connect Coding Agents` and `GET /admin/presets`; `/ui → Providers → Add
Provider` also offers one-click upstream presets.

## 6. Manage Everything via CLI (1:1 with Web UI)

Every Web Console panel can be operated headlessly with `unillm-proxy admin` (default table output; pass `-o json` for scripting, `--url` to override `UNILLM_PROXY_URL`, `--token` to override `UNILLM_ADMIN_TOKEN`):

| Web UI Section | CLI Command |
| --- | --- |
| **Overview / Health** | `unillm-proxy admin status` |
| **Providers & Keys** | `unillm-proxy admin providers list \| get \| create \| update \| enable \| disable \| delete \| add-key \| update-key \| delete-key \| reset-key-health \| preset` |
| **Flat Provider Keys** | `unillm-proxy admin provider-keys list \| create \| update \| delete \| reset-health` |
| **Models Catalog** | `unillm-proxy admin models list \| create \| update \| delete` |
| **Routes** | `unillm-proxy admin routes list \| create \| update \| delete` |
| **Virtual Keys** | `unillm-proxy admin keys list \| create \| update \| revoke` |
| **Proto Plugins** | `unillm-proxy admin plugins list \| runtime \| capabilities \| create \| update \| enable \| disable \| delete` |
| **Request Logs** | `unillm-proxy admin logs --limit 50` (add `-f/--follow` to live-tail) |
| **Usage & Cost** | `unillm-proxy admin usage --group-by <key\|model\|provider\|day>` |
| **Metrics & Config** | `unillm-proxy admin metrics summary [--watch]` · `config get \| set` · `raw [--filter]` |
| **Cache Flush** | `unillm-proxy admin cache [--scope ...] [--key-hash ...]` |
| **Quick Connect Presets** | `unillm-proxy admin presets` · `unillm-proxy connect <target>` |
| **Playground** | `unillm-proxy admin test --model <alias> --endpoint <chat\|responses\|messages> --prompt "..."` (uses `UNILLM_API_KEY` or `UNILLM_SEED_KEY`; no admin token required) |

## 7. Optional Features

- **Response Cache**: set `UNILLM_CACHE_ENABLED=true` and `UNILLM_CACHE_TTL=300` (exact-hash cache scoped per virtual key; non-stream 2xx only).
- **Proto / gRPC Plugins**: run `unillm_example_plugin` alongside `UNILLM_PLUGINS_CONFIG=examples/plugins/plugins.json`, or register dynamically via `/ui → Proto Plugins`. See [`examples/plugins/README.md`](../examples/plugins/README.md) and the plugin authoring skill in [`.agents/skills/unillm-plugin-authoring/SKILL.md`](../.agents/skills/unillm-plugin-authoring/SKILL.md).
- **Prometheus Metrics & Token Rate**: enabled by default at `GET /metrics`, reporting per-model call/token counters, sliding-window `tok/s` & `TPM`, per-request TPS histograms, and streaming TTFT. Configure via `UNILLM_METRICS_*` env vars, `UNILLM_METRICS_CONFIG`, `PATCH /admin/metrics/config`, or `/ui → Logs, Usage & Cache`.

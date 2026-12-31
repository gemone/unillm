# unillm

A unified LLM framework. Talk to **OpenAI, Anthropic, OpenRouter, and DeepSeek** through one
normalized, Responses-style API — plus a standalone **proxy** that accepts any client format,
routes to any backend, and returns any format, with virtual keys, rate-limiting, usage/cost
logging, and an exact-hash response cache.

One shared Rust core does all the normalization, so nothing is translated twice.

- **Python SDK** — `pip install unillm` (PyO3 + anyio).
- **Proxy** — `docker run ghcr.io/gemone/unillm-proxy` (axum gateway + admin API).
- **Contract** — [`DESIGN.md`](./DESIGN.md) is the verbatim spec; [`CHANGELOG.md`](./CHANGELOG.md)
  records what shipped.

## Crates

| Crate | Role |
|---|---|
| `unillm-core` | Canonical IR, provider adapters, SSE codec, cache logic — the shared brain |
| `unillm-plugin` | Protobuf/gRPC plugin SDK & runtime (`unillm.plugin.v1`, `agentgateway`-inspired) |
| `unillm-python` | PyO3 + anyio Python SDK (`pip install unillm`) |
| `unillm-proxy` | `axum` universal translator gateway: multi-key pools, plugins, storage, keys, rate-limit, cache, admin |
| `unillm-storage` | Storage traits + `sqlx` (SQLite + PostgreSQL) + in-memory rate-limiter/cache |

## Quickstart — proxy

> New server? Run `./unillm-proxy init` (or `scripts/init.sh`) and follow the full
> **[Server Init & Setup Guide](./docs/server-init-guide.md)** (binary, Docker, source/Postgres,
> Web UI setup checklist, plugins, and metrics).
>
> **Quick connect**: `unillm-proxy connect <opencode|codex|commandcode|deepseek|claude-code|openai-sdk> --write`
> generates/merges client configs, and `unillm-proxy admin providers preset <deepseek|openai|anthropic|openrouter|ollama|vllm>`
> adds an upstream with routes (also in `/ui → Overview`).

The proxy accepts OpenAI Chat Completions (`/v1/chat/completions`), OpenAI Responses / Codex
(`/v1/responses`), Anthropic Messages (`/v1/messages`), or canonical (`/unillm/v1/responses`) on the
data plane, normalizes to its IR, routes to any configured backend, and returns the client's
requested outbound format (override with `X-Unillm-Response-Format`).

```bash
# 1. Configure (§14.1). At minimum: a pepper, an admin token, and one upstream key.
export UNILLM_KEY_PEPPER=$(openssl rand -hex 32)
export UNILLM_ADMIN_TOKEN=$(openssl rand -hex 16)
export UNILLM_SEED_KEY=dev-key-secret        # a dev key seeded on first boot
export UNILLM_PROV_OPENAI_KEY=sk-...

# 2. Run.
cargo run -p unillm-proxy
#   or: docker run --rm -p 8080:8080 -e UNILLM_KEY_PEPPER=... -e UNILLM_ADMIN_TOKEN=... \
#         -e UNILLM_PROV_OPENAI_KEY=... ghcr.io/gemone/unillm-proxy

# 3. Call the data plane with the seeded dev key.
curl -s localhost:8080/v1/chat/completions \
  -H "authorization: Bearer dev-key-secret" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}'

# 4. Manage via the Admin CLI (full 1:1 parity with Web UI; add `-o json` for scripting).
export UNILLM_PROXY_URL=http://127.0.0.1:8080
export UNILLM_ADMIN_TOKEN=<your-admin-token>
unillm-proxy admin status
unillm-proxy admin providers list
unillm-proxy admin keys create --scope data --rpm 60
unillm-proxy admin routes create --alias gpt-4o --provider openai --native-model gpt-4o
unillm-proxy admin logs --follow
unillm-proxy admin metrics summary
```

### Admin CLI (1:1 parity with Web UI)

Every feature in `/ui` is available from `unillm-proxy admin` with human-readable tables by default
and `-o json` (`--output json`) for scripting (`jq`, CI). Global flags: `--url <URL>`,
`--token <TOKEN>`, `-o <table|json>`.

```bash
# Overview dashboard
unillm-proxy admin status

# Providers & weighted key pools
unillm-proxy admin providers list | get <name>
unillm-proxy admin providers create --name local --provider-type openai --base-url http://127.0.0.1:8000/v1 --api-key sk-local
unillm-proxy admin providers update local --timeout-secs 30   # or --clear-timeout / --clear-plugins
unillm-proxy admin providers enable local | disable local | delete local
unillm-proxy admin providers add-key local --key-name backup --api-key sk-2 --weight 0.3
unillm-proxy admin providers update-key local <id> --weight 0.5
unillm-proxy admin providers reset-key-health local <id>
unillm-proxy admin providers preset deepseek --api-key sk-...

# Models & routes
unillm-proxy admin models list | create --provider openai --native-model gpt-4o --price-in 2.5 --price-out 10
unillm-proxy admin models update --provider openai --native-model gpt-4o --enabled false
unillm-proxy admin models delete openai gpt-4o
unillm-proxy admin routes list | create --alias fast --provider openai --native-model gpt-4o-mini --fallback anthropic:claude-sonnet-4-6
unillm-proxy admin routes update --alias fast --provider openai --native-model gpt-4o --priority 10
unillm-proxy admin routes delete fast

# Virtual keys & plugins
unillm-proxy admin keys list | create --scope data --allow-model gpt-4o --rpm 60 --budget-daily-tokens 200000
unillm-proxy admin keys update <id> --rpm 120 | revoke <id>
unillm-proxy admin plugins list | runtime | capabilities
unillm-proxy admin plugins create --name guard --endpoint http://127.0.0.1:50051 --hook on_request --scope scoped
unillm-proxy admin plugins enable <id> | disable <id> | delete <id>

# Logs, usage, metrics, cache, presets & CLI playground
unillm-proxy admin logs --limit 50           # add -f/--follow to live-tail
unillm-proxy admin usage --group-by model    # --from / --to (RFC 3339), --key-id, --model
unillm-proxy admin metrics summary           # add -w/--watch to refresh live
unillm-proxy admin metrics config get | set --rate-window-secs 120 --prefix unillm
unillm-proxy admin metrics raw --filter unillm_requests
unillm-proxy admin cache                     # optional --scope / --key-hash
unillm-proxy admin presets
unillm-proxy admin test --model gpt-4o --endpoint chat --prompt "hello"   # uses UNILLM_API_KEY / UNILLM_SEED_KEY
```

Operational endpoints (no auth unless noted):

| Endpoint | Purpose |
|---|---|
| `GET /` · `GET /ui` | Embedded Web UI (`unillm Console`: overview, playground, key pools, plugins, routes, logs). |
| `GET /health` | Liveness (always 200). |
| `GET /ready` | Readiness (200 once ≥1 upstream is configured). |
| `GET /metrics` | Prometheus text exposition. |
| `GET /openapi.json` · `GET /docs` | OpenAPI 3.0 doc + Scalar UI (admin surface). |
| `/admin/*` | Keys/provider-keys/plugins/models/routes/usage/logs/cache CRUD — **admin bearer token required**. |

### Example Proto/gRPC Plugin

See [`examples/plugins/README.md`](./examples/plugins/README.md) and run the full example plugin:

```bash
cargo run -p unillm-plugin --example unillm_example_plugin
```

### Caching & limits

Set `UNILLM_CACHE_ENABLED=true` (default TTL `UNILLM_CACHE_TTL=300`s) to serve repeat
non-streaming requests from the exact-hash cache — keyed by the canonical request (minus
`metadata`) scoped to the virtual key, so identical logical requests hit and there is never
cross-key leakage (`X-Unillm-Cache: HIT|MISS`). Per-key `rpm`/`tpm`/`budget_daily_tokens`/
`max_concurrency` enforce `429` + `Retry-After` (`DESIGN.md` §12).

## Quickstart — Python SDK

```python
import asyncio, unillm

async def main():
    # Direct to a provider…
    c = unillm.Client.from_env()                      # UNILLM_PROVIDER / UNILLM_API_KEY
    r = await c.create("gpt-4o", input="hello")
    print(r.text)

    # …or through the proxy (any backend, virtual keys, caching, rate limits, usage logging).
    p = unillm.Client("openai", "sk-unillm-...", base_url="http://localhost:8080")
    async for ev in p.stream("claude", input="stream me"):
        print(ev)

asyncio.run(main())
```

Streaming runs over a bounded async iterator; dropping it cancels the upstream connection within
~1s (`DESIGN.md` §6.6).

## Configuration

| Variable | Scope | Default | Meaning |
|---|---|---|---|
| `UNILLM_PROXY_BIND` | proxy | `0.0.0.0:8080` | listen address |
| `UNILLM_DATABASE_URL` | proxy | `sqlite:unillm.db` | sqlx URL (sqlite/postgres) |
| `UNILLM_KEY_PEPPER` | proxy | *(insecure dev)* | pepper for virtual-key hashing |
| `UNILLM_ADMIN_TOKEN` | proxy/CLI | — | gates `/admin/*` |
| `UNILLM_SEED_KEY` | proxy | — | dev key seeded on first boot |
| `UNILLM_PROV_{OPENAI,ANTHROPIC,OPENROUTER,DEEPSEEK}_KEY` | proxy | — | upstream keys |
| `UNILLM_CACHE_ENABLED` / `UNILLM_CACHE_TTL` | proxy | `false` / `300` | response cache |
| `UNILLM_PROVIDER` / `UNILLM_API_KEY` / `UNILLM_BASE_URL` | SDK | — | client defaults |

Full list in [`DESIGN.md` §14.1](./DESIGN.md#141-environment-variables).

## Development

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p unillm-storage --features postgres --all-targets -- -D warnings
cargo test --workspace

# Python SDK
maturin develop && pytest tests/python -q && mypy --strict python/unillm

# Postgres cross-DB gate (requires docker compose up -d postgres)
UNILLM_PG_TEST_URL=postgres://unillm:unillm@localhost:5432/unillm \
    cargo test -p unillm-storage --features postgres --test pg
```

`docker compose up -d` provides Postgres 16 + Redis for local integration work.

## Status & roadmap

v1 ships the full M0→M5 roadmap: canonical IR, four provider adapters, PyO3 SDK, the proxy
translator, storage/keys/rate-limit/logging, the response cache, metrics, OpenAPI, and packaging.
Deferred to post-v1 (tracked in [`CHANGELOG.md`](./CHANGELOG.md)): Responses dialect, semantic
cache, OpenRouter fan-out, `n>1`, embeddings.

## License

Dual-licensed under MIT or Apache-2.0, at your option.

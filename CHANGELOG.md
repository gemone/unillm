# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The full design contract lives in [`DESIGN.md`](./DESIGN.md); this file records what each
release actually shipped.

## [0.4.0] — 2026-12-31

Adds full 1:1 Admin CLI parity with the Web UI (`/ui`), clean table and JSON output modes,
data-plane `x-api-key` auth, `GET /models` alias, and live coding-agent streaming/compatibility
fixes verified against Codex CLI, Claude Code, OpenCode, and Command Code.

### Added

- **Full Admin CLI parity (`unillm-proxy admin`)** — complete headless management matching every
  Web UI panel: `status` (alias `overview`), `providers` (`list`, `get`, `create`/`upsert`,
  `update` w/ `--clear-timeout` & `--clear-plugins`, `enable`, `disable`, `delete`, `add-key`,
  `update-key`, `delete-key`, `reset-key-health`, `preset`), `provider-keys`, `models`, `routes`
  (w/ `--fallback` & `--plugin`), `keys` (auto-UUID `--tenant` & default `data` scope), `plugins`
  (`runtime`, `capabilities`, `enable`/`disable`), `logs` (w/ `-f/--follow` live tail), `usage`
  (w/ `--from`/`--to`/`--group-by`), `metrics` (`summary [--watch]`, `config get|set`,
  `raw [--filter]`), `cache`, `presets`, and `test` (CLI Playground supporting `chat`, `responses`,
  `messages`, and `--stream` using a virtual key without `UNILLM_ADMIN_TOKEN`).
- **Terminal table & JSON output (`cli_format.rs`)** — zero-dependency aligned tables by default
  plus global `--url`, `--token`, and `-o/--output <table|json>` flags. Moved `init_tracing()` into
  `serve()` so CLI stdout is clean and pipeable to `jq`.
- **Data-plane `x-api-key` auth & `GET /models` alias** — `extract_data_token` accepts
  `Authorization: Bearer`, `X-Unillm-Key`, and `x-api-key` on data-plane routes (while keeping
  `/admin/*` strictly Bearer/`X-Unillm-Key`), and `GET /models` aliases `GET /v1/models` (reserved
  against custom plugin routes).

### Fixed

- **Streaming CC `tool_calls` drop `id`/`type`/`function.name`** — `CcDecoder` now emits
  `OutputItemAdded(Item::FunctionCall)` before `ToolCallDelta`s (synthesizing `call_{idx}` when
  missing), and `CcStreamEncoder` defensively includes `id`, `type: "function"`, and
  `function.name` on the first unseen tool-call delta chunk (fixes OpenCode and strict OpenAI SDK
  streaming tool calls).
- **Default `max_output_tokens` cap too low for coding agents** — bumped default from `16_384` to
  `65_536` so Claude Code and OpenCode (default 32k requests) work out of the box.
- **Coding-agent presets** — Command Code now emits unprefixed model keys and always references
  `$UNILLM_API_KEY`; Claude Code sets `ANTHROPIC_DEFAULT_{HAIKU,SONNET,OPUS}_MODEL` and omits
  `ANTHROPIC_AUTH_TOKEN` unless `--api-key` is passed so shell env vars are not overwritten.
- **Provider `timeout_secs` clearing** — added `deserialize_double_option` on
  `UpdateProvider::timeout_secs` so explicit `null` clears to `NULL` in SQLite and PostgreSQL
  (both Web UI and CLI `--clear-timeout`).
- **Transactional `insert_request_log`** — wrapped `request_logs` and `usage` inserts in a single
  DB transaction in both SQLite and PostgreSQL stores (fixes CI race in
  `data_plane_logs_request_and_usage`).
- **`format_created_key` secret display** — aligned table formatter with `CreateKeyResponse`'s
  `{ id, key_id, key }` payload so the one-time plaintext secret is displayed clearly.

## [0.3.0] — 2026-12-30

Adds native OpenAI Responses API support (Codex CLI compatible), quick-connect presets for popular
coding agents and upstream providers, plugin-implemented providers with multi-plugin composition,
server init/auth onboarding, and security/reliability hardening across the proxy and plugin runtime.

### Added

- **Native OpenAI Responses API (`POST /v1/responses`) & `GET /v1/models`** — inbound parser,
  JSON response builder with real Unix `created_at` timestamps, streaming SSE encoder
  (`ResponsesStreamEncoder` with monotonic `sequence_number`, reasoning, text, tool-call,
  `completed`/`incomplete`, and error events), cross-dialect translation, exact-hash caching,
  Playground UI support, and OpenAPI docs (verified end-to-end with `codex-cli 0.145.0`).
- **Quick-connect presets (`presets.rs`)** — `unillm-proxy connect` (alias `client-config`) and
  `unillm-proxy admin providers preset`, `GET /admin/presets`, Overview **Quick Connect Coding
  Agents** card, and **Add Provider** preset chips with optional auto-route creation for OpenCode,
  Codex CLI, Command Code, DeepSeek, Claude Code, OpenAI SDK (Aider/Cline/Cursor/Continue),
  Ollama, and vLLM. Safe atomic `0o600` file writes with JSON deep-merge and `.bak` backups.
- **Plugin provider adapters & custom native inbound routes** — extended `unillm.plugin.v1.PluginService`
  with `ListProviders`, `PrepareProviderRequest`, `TransformProviderResponse`,
  `TransformProviderStream`, `InvokeProvider`, `InvokeProviderStream`, `ListCustomRoutes`,
  `HandleCustomRoute`, and `TransformCustomRouteResponse`; plugins convert to any 1 of 3 formats
  (`openai_chat`, `anthropic`, `canonical`) or execute directly, and expose custom HTTP routes
  (`Convert` or `Direct`). Includes `custom_provider_plugin` example.
- **Generic `plugin` provider type & multi-plugin composition** — `provider_type: "plugin"` or
  `"plugin:<name>"`, ordered `plugins` arrays on both Providers and Routes (SQLite + PostgreSQL
  migration `0006_provider_route_plugins.sql`), `global`/`scoped` plugin scopes, deduplicated
  `global -> route.plugins -> provider.plugins` execution order, ordered Web UI pickers, and
  updated plugin authoring skill docs.
- **Server init & auth onboarding** — `unillm-proxy init` CLI, updated `scripts/init.sh`,
  `docs/server-init-guide.md`, and interactive Web UI Setup Guide + Auth Boundary cards.

### Fixed

- **Credential & route isolation** — strip `x-unillm-key` before plugins; reject `?key=` /
  `?api_key=` on `/admin/*` and all custom plugin routes; block reserved paths and wildcard
  prefixes (`/`, `/*`, `/a*`, `/u*`, `/h*`, `/v1/*`, `/unillm/*`, `/admin*`, `/ui*`) on custom
  plugin routes; reject streaming `transform_response` on custom routes.
- **SSRF, streaming bounds & error propagation** — pin plugin HTTP dispatch to configured
  `base_url` origin and block internal/loopback/metadata/CGNAT hosts when unpinned; disable HTTP
  redirects with explicit connect/request timeouts; cap plugin HTTP bodies (32 MiB), error bodies
  (64 KiB), and NDJSON stream lines (4 MiB); propagate EOF RPC/decode errors; preserve
  `model_requested`, sanitized inbound `headers`, `response_headers`, and `requires_api_key`.
- **Reliability & API correctness** — prevent infinite retry loop on keyless plugin 401/429
  failover; move `ReleaseGuard` into `stream_request` to prevent concurrency slot leaks on
  cancellation; run cache lookup after provider-plugin `OnRequest` with custom provider
  attribution; re-resolve and run new route plugins after Phase 1b `model_override`; make
  `POST /admin/providers` nested key upserts idempotent and reject duplicate batch names; validate
  Responses `input`, saturate `max_output_tokens`, and omit empty `tools`; lowercase `scope` /
  `failure_mode` on `PATCH /admin/plugins/{id}`; harden `presets.rs` against newline/control
  injection, symlink writes, and world-readable `.bak` files; add `--api` to Command Code
  `cli_command` and return `400` on invalid `wire_api`.
- **CLI, Web UI & OpenAPI fixes** — fix Anthropic preset `base_url` to `/v1`; fix `CrudCmd::Create`
  `--json` flag; fix `+ Add Route` button passing `PointerEvent` as `existing`; assign
  `state.pluginsRuntime` in `loadOverview`; avoid double-escaping in Setup Guide; document
  `/v1/models`, `/v1/responses`, `/admin/presets`, `/admin/plugins/capabilities`, and
  `dataBearer` in OpenAPI.

## [0.2.1] — 2026-12-29

Patch release fixing PostgreSQL usage aggregation decoding and updating dependencies to resolve
all reported security advisories.

### Fixed

- **PostgreSQL `usage_summary` decoding** — explicitly cast `SUM(u.*_tokens)` to `::BIGINT` and
  `SUM(u.cost_usd)` to `::DOUBLE PRECISION` in `crates/unillm-storage/src/postgres.rs` so `sqlx`
  decodes `i64`/`f64` cleanly instead of failing on `NUMERIC`.
- **Dependency security updates** — aligned `workspace.package.rust-version` to `1.94` (matching
  `sqlx 0.9.1`) and updated `Cargo.lock` (`rustls 0.23.49`, `rustls-webpki 0.103.17`,
  `libsqlite3-sys 0.40.0`, `ctutils 0.4.9`, `tonic 0.14.11`, `tokio 1.55.1`, `serde_json 1.0.157`,
  `url 2.5.9`, `webpki-roots 1.0.12`, etc.), clearing all 21 `cargo audit` vulnerabilities and all
  3 GitHub Dependabot alerts.
- **Migrated `chrono` → `time`** — replaced the unmaintained `chrono` crate with
  `time::OffsetDateTime` (`rfc3339` serde + `sqlx`'s `time` feature) across `unillm-storage` and
  `unillm-proxy`, removing `.cargo/audit.toml` so `cargo audit --deny warnings` passes with zero
  ignores.

## [0.2.0] — 2026-12-29

Adds first-class multi-key provider pools, a Protobuf/gRPC plugin runtime, an embedded Web UI,
configurable Prometheus token-rate / per-model usage metrics, and multi-platform CI/Release
automation.

### Added

- **First-class `Provider (1) → Keys (N)` hierarchy** (Bifrost-inspired) — configure upstream
  providers (`base_url`, protocol type, retries, timeout, default headers) with multiple weighted
  API keys, zero-weight backup fallback, error-classified failover, per-key circuit breakers and
  cooldowns, DB migration `0005_providers.sql` (SQLite + PostgreSQL), and `/admin/providers*`
  REST API (plus backward-compatible `/admin/provider-keys*`).
- **Protobuf/gRPC plugin system (`unillm-plugin`)** (agentgateway-inspired) — defines
  `unillm.plugin.v1.PluginService` (`GetMetadata`, `OnRequest`, `OnResponse`, bidirectional
  `OnStreamEvent`, `OnError`), priority-ordered execution pipeline, `FailOpen`/`FailClosed`
  failure modes, DB + env/file hot-reload (`/admin/plugins*`, `/admin/plugins/runtime`), and a
  runnable `unillm_example_plugin` with sample configs under `examples/plugins/`.
- **Embedded Web UI (`unillm Console` at `/ui`)** — zero-build-dependency control plane embedded
  via `include_str!` with dark/light themes and 7 views: Overview, Playground, Providers, Proto
  Plugins, Routes & Models, Virtual Keys (with explicit key-type guidance, session-secret preview,
  and edit limits modal), and Logs/Usage/Cache/Metrics.
- **Configurable Prometheus metrics (`unillm-proxy`)** — reports sliding-window token rates
  (`tok/s`, `TPM`), per-request generation TPS histograms, streaming TTFT, and per-model call /
  token usage counters. Configurable via `UNILLM_METRICS_*` env vars, `UNILLM_METRICS_CONFIG`
  JSON file, runtime `GET`/`PATCH /admin/metrics/config`, `GET /admin/metrics/summary`, and the
  Web UI.
- **Full-stack E2E suite (`tests/e2e/`)** — multi-process `run_e2e.py` plus zero-dependency
  headless Chrome CDP verification (`ui_e2e.mjs`).
- **Multi-platform CI & Release** — updated Rust toolchain to `1.99.1`, `ci.yml` (Rust +
  Postgres + Web UI/E2E + Python + Docker build + cargo-audit), `release.yml` (5-platform binary
  archives for Linux amd64/arm64, macOS arm64/x86_64, Windows x86_64 + `SHA256SUMS.txt` +
  multi-arch `linux/amd64,linux/arm64` GHCR Docker image with PostgreSQL enabled).

## [0.1.0] — 2026-07-27

First stable release. A unified LLM framework: a shared Rust core, a Python SDK, and a
standalone translator proxy covering **OpenAI, Anthropic, OpenRouter, and DeepSeek**.

### Added

- **Canonical IR (`unillm-core`)** — one Responses-style typed data model (Request/Response,
  Item, Content/ContentBlock, tools, Usage, CacheStrategy) every provider maps to and from.
  Internally tagged serde for all enums; `function_call.arguments` kept as a JSON string,
  `tool_use.input` as a parsed object (`DESIGN.md` §4).
- **Provider adapters** — Chat Completions (OpenAI/DeepSeek/OpenRouter) and Anthropic Messages,
  with usage normalization (`input_tokens + cache_read + cache_creation == provider prompt
  tokens`) and an SSE codec + per-dialect stream decoders (`DESIGN.md` §5, §6).
- **Reasoning pass-through** — a backend's `reasoning_content` (DeepSeek reasoner / v4-flash) maps
  to the canonical `Reasoning` item and is surfaced on egress as CC `reasoning_content`, Anthropic
  `thinking`, or the canonical item — both non-streaming and streaming (`StreamEvent::ReasoningDelta`,
  with the CC decoder opening the reasoning item lazily ahead of the answer). Reverses the §5.5
  "drop reasoning" degradation (`DESIGN.md` §5.4, §5.5).
- **Python SDK (`unillm`)** — PyO3 + anyio `Client`/`Response`/`EventStream` with a bounded
  tokio-channel async iterator bridge; cancellation drops the upstream connection
  (`DESIGN.md` §9, §6.6).
- **Proxy gateway (`unillm-proxy`)** — `axum` universal translator: any of 3 inbound formats →
  any of 4 backends → any outbound format, with SSE re-translated event-by-event and
  route-chain fallback on 5xx/429/timeout (`DESIGN.md` §10).
- **Storage (`unillm-storage`)** — SQLite + PostgreSQL backends behind per-concern traits
  (`KeyStore`, `ModelStore`, `RouteStore`, `LogStore`, `CacheStore`) + an in-memory
  `RateLimiter`. sqlx runtime queries (one codebase, both backends), migrations applied at
  startup (`DESIGN.md` §11).
- **Virtual-key auth** — SHA-256 + pepper hashed secrets shown once; scopes (`data` / `admin` /
  `read-usage`), per-key model allowlists, budgets, RPM/TPM/concurrency limits; query-param
  keys rejected (`DESIGN.md` §13.1, §16).
- **Rate limiting & concurrency** — RPM sliding window, TPM, daily token budget, max
  concurrency with slot release on stream completion/drop; `429` + `Retry-After` +
  `X-Unillm-RateLimit-*`; fail-open (`DESIGN.md` §12).
- **Logging & usage** — fire-and-forget request logs + token/cost records (metadata + sizes
  only, no bodies — §16 PII hygiene); aggregated usage analytics (`DESIGN.md` §10.3 step 9,
  §13.5).
- **Admin REST + CLI** — `/admin/{keys,models,routes,usage,logs}` CRUD behind a distinct admin
  token, plus `unillm-proxy admin …` CLI mirroring the API (`DESIGN.md` §10.6, §13.4).
- **Exact-hash response cache** — `sha256(canonical_request_minus_metadata + virtual_key_scope)`,
  key-scoped (no cross-key leakage), metadata excluded, canonical `Response` value (one entry
  serves all outbound formats), non-stream 2xx only, `X-Unillm-Cache: HIT|MISS`, admin
  invalidation (`DESIGN.md` §7.4).
- **Observability** — structured `tracing` JSON logs to stdout (per-request spans, `RUST_LOG`
  level); request id accepted from / echoed via `X-Unillm-Request-Id` (§17); `/metrics` Prometheus
  exposition (request counters, token/cost totals, latency histogram); `/health` (liveness),
  `/ready` (readiness); `/openapi.json` + Scalar `/docs` for the admin surface.
- **PostgreSQL backend** — `PostgresStore` is wired into `serve()` by `database_url` scheme
  (`postgres://` → PG, else SQLite), behind a `postgres` cargo feature (`DESIGN.md` §11.2).
- **Packaging** — multi-stage `Dockerfile` (`rust:1.95` → `debian:stable-slim`); GitHub Actions
  `ci.yml` (fmt, clippy `-D warnings`, workspace + postgres tests, pytest, mypy `--strict`,
  `cargo audit`) and `release.yml` (PyPI wheels via maturin, ghcr image, GitHub release on
  `v*` tags).

### Fixed

- **SQLite `create_if_missing`** — sqlx 0.9 defaults `create_if_missing(false)`, so the proxy
  failed to boot with `SQLITE_CANTOPEN` (code 14) on the default `sqlite://./unillm.db` url
  (in-memory tests were unaffected). `SqliteStore::connect` now forces `create_if_missing(true)`;
  default url aligned to `sqlite://./unillm.db` (`DESIGN.md` §14.1).
- **`UNILLM_RUN_MIGRATIONS` gate** — migrations ran unconditionally at startup; now default on but
  skippable (`=false`) so prod can run them via `sqlx migrate run` in CI (`DESIGN.md` §21).
- **Malformed JSON body** — a client-side bad body returned 500 (`CoreError::Serde`); now 400
  `invalid_request` (`DESIGN.md` §15.1).

### Deferred (tracked, post-v1)

Responses dialect (`DESIGN.md` §5.3/§6.5), semantic cache (§7.4), OpenRouter `provider.order`
fan-out (§2.6), `n>1` (§4.6), embeddings/reranking, WebSocket/gRPC. Redis-backed rate-limit
and cache primaries (in-memory now, trait-pluggable).

[0.2.1]: https://github.com/gemone/unillm/releases/tag/v0.2.1
[0.2.0]: https://github.com/gemone/unillm/releases/tag/v0.2.0
[0.1.0]: https://github.com/gemone/unillm/releases/tag/v0.1.0

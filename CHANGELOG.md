# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The full design contract lives in [`DESIGN.md`](./DESIGN.md); this file records what each
release actually shipped.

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

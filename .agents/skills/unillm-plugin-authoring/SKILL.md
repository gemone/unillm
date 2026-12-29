---
name: unillm-plugin-authoring
description: Author, configure, test, and register unillm-proxy plugins implementing unillm.plugin.v1.PluginService (external gRPC sidecars in any language or native Rust Plugin trait). Use when building, debugging, or deploying unillm plugins for guardrails, prompt injection, model rewriting, upstream key pinning, immediate short-circuit responses, PII redaction, streaming event filtering/abort, or error audit logging.
---

# unillm Plugin Authoring

## Supported Plugin Modes

1. **External Protobuf / gRPC sidecar** (recommended, any language: Rust, Go, Python, TypeScript, Java, etc.) implementing `unillm.plugin.v1.PluginService` defined in `crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto`.
2. **In-process native Rust plugin** implementing `unillm_plugin::Plugin` and registered with `PluginManager::register_native(...)`.

## Supported Lifecycle Hooks

| Hook | RPC Type | Actions / Return | Typical Use Cases |
| --- | --- | --- | --- |
| `on_request` | Unary | `pass`, `mutate`, `reject`, `immediate` | Guardrails, system prefix injection, model alias rewrite, `provider_key_override` pinning, cache/canned short-circuit |
| `on_response` | Unary | `pass`, `mutate`, `reject` | PII/secret redaction, response header tagging, post-generation policy check |
| `on_stream_event` | Bidirectional stream | `pass`, `mutate`, `drop`, `abort` | Real-time delta redaction, event filtering, mid-stream abort |
| `on_error` | Unary | `metadata_mutations` | Structured audit logging, alerting on upstream failures |

Plus `GetMetadata` for capability discovery (`name`, `version`, `description`, `supported_hooks`).

## Authoring Workflow

1. **Choose mode & compile proto** — For external gRPC plugins, generate server stubs from `crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto` (Rust uses `unillm_plugin::pb` directly). See [EXAMPLES.md](EXAMPLES.md).
2. **Implement required RPCs** — Always return `pass` for hooks you do not mutate. In `OnStreamEvent`, echo `input.sequence` in every `StreamHookDecision.sequence`. See [REFERENCE.md](REFERENCE.md).
3. **Configure & register** — Load via `UNILLM_PLUGINS_CONFIG`, `UNILLM_PLUGINS`, `POST /admin/plugins`, or **Web UI → Proto Plugins**. Pick `failure_mode`: `fail_open` (audit/cache) or `fail_closed` (security guardrails).
4. **Verify end-to-end** — Run `curl` against `/v1/chat/completions` (non-stream & SSE stream), check `GET /admin/plugins/runtime`, and inspect `unillm_plugin_outcomes_total` on `/metrics`.

## Key Rules

- Never expect secrets in `context.headers` (`authorization`, `x-api-key`, `proxy-authorization`, `cookie`, `set-cookie` are stripped).
- Pass dynamic per-plugin settings through `config` (delivered as raw bytes in `context.plugin_config_json`).
- Keep `timeout_ms` tight so `OnRequest` and `OnStreamEvent` stay low-latency.
- For full field schemas, execution order, and hot-reload APIs, see [REFERENCE.md](REFERENCE.md).
- For Rust, Python, Go, and native trait templates, see [EXAMPLES.md](EXAMPLES.md).

---
name: unillm-plugin-authoring
description: Author, configure, test, and register unillm-proxy plugins implementing unillm.plugin.v1.PluginService (external gRPC sidecars in any language or native Rust Plugin trait). Supports global/scoped multi-plugin composition on providers and routes, generic plugin providers, custom-auth/path provider adapters converting to any 1 of 3 formats (openai_chat, anthropic, canonical), direct execution, and custom native inbound HTTP routes.
---

# unillm Plugin Authoring

## Supported Plugin Modes

1. **External Protobuf / gRPC sidecar** (recommended, any language: Rust, Go, Python, TypeScript, Java, etc.) implementing `unillm.plugin.v1.PluginService` in `crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto`.
2. **In-process native Rust plugin** implementing `unillm_plugin::Plugin` and registered with `PluginManager::register_native(...)`.

## Supported Hooks & Scopes

| Hook | RPC Type | Actions / Return | Typical Use Cases |
| --- | --- | --- | --- |
| `on_request` | Unary | `pass`, `mutate`, `reject`, `immediate` | Guardrails, system injection, model rewrite, `provider_key_override`, short-circuit cache |
| `on_response` | Unary | `pass`, `mutate`, `reject` | PII redaction, response headers, post-generation checks |
| `on_stream_event` | Bidi stream | `pass`, `mutate`, `drop`, `abort` | Real-time delta redaction, filtering, mid-stream abort |
| `on_error` | Unary | `metadata_mutations` | Audit logging, alerting |
| `provider` | Unary / Stream | `HttpDispatchPlan` or `DirectExecutePlan` | Custom auth/headers, custom URL/path, adapt to **any 1** of `OPENAI_CHAT`/`ANTHROPIC`/`CANONICAL`, or direct execution |
| `custom_route` | Unary | `Convert` or `Direct` HTTP response | Expose custom native HTTP paths converted through unillm's pipeline OR served natively |

**Scopes (`scope`)**:
- `global` (default): runs automatically on all requests matching `model_filter`.
- `scoped`: runs **only** when explicitly attached via `plugins: [...]` on a Provider or Route (or selected as a provider backend).

## Authoring & Composition Workflow

1. **Compile proto & implement RPCs** — See [REFERENCE.md](REFERENCE.md) and [EXAMPLES.md](EXAMPLES.md).
2. **Register plugin(s)** — Via `UNILLM_PLUGINS_CONFIG` (e.g. `examples/plugins/provider_plugins.json`), `POST /admin/plugins`, or **Web UI → Proto Plugins**.
3. **Create Plugin Providers & attach multi-plugins** — Use `provider_type: "plugin"` (resolves the first attached plugin with `provider` hook) or `"plugin:<name>"`, and attach multiple plugins with `plugins: ["plugin-a", "plugin-b"]` on any **Provider** or **Route**. Execution order is `global` → `route.plugins` → `provider.plugins` (deduplicated by plugin ID).
4. **Verify end-to-end** — Check `GET /admin/plugins/runtime`, `GET /admin/plugins/capabilities`, `/v1/models`, `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/unillm/v1/responses`, custom routes, and `/metrics`.

## Key Rules

- Client credential headers (`authorization`, `x-api-key`, `x-unillm-key`, `proxy-authorization`, `cookie`, `set-cookie`) are always stripped from `context.headers`.
- `CustomRouteConvertAction` requires `CustomRouteSpec.require_auth = true` (403 otherwise).
- Set `ProviderPluginSpec.requires_api_key = false` for keyless direct providers.
- See [REFERENCE.md](REFERENCE.md) for full schemas and [EXAMPLES.md](EXAMPLES.md) for templates.

# unillm Plugin Protocol & Runtime Reference

Source of truth: [`crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto`](../../../crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto).

## Service: `unillm.plugin.v1.PluginService`

```proto
service PluginService {
  rpc GetMetadata(PluginMetadataRequest) returns (PluginMetadataResponse);
  rpc OnRequest(RequestHookInput) returns (RequestHookDecision);
  rpc OnResponse(ResponseHookInput) returns (ResponseHookDecision);
  rpc OnStreamEvent(stream StreamHookInput) returns (stream StreamHookDecision);
  rpc OnError(ErrorHookInput) returns (ErrorHookDecision);

  // Provider adapter RPCs (custom auth, custom path, 1-of-3 format conversion or direct invoke).
  rpc ListProviders(ListProvidersRequest) returns (ListProvidersResponse);
  rpc PrepareProviderRequest(ProviderRequestInput) returns (ProviderRequestPlan);
  rpc TransformProviderResponse(ProviderResponseInput) returns (ProviderResponseOutput);
  rpc TransformProviderStream(stream ProviderStreamChunkInput) returns (stream ProviderStreamChunkOutput);
  rpc InvokeProvider(ProviderRequestInput) returns (ProviderResponseOutput);
  rpc InvokeProviderStream(ProviderRequestInput) returns (stream ProviderStreamChunkOutput);

  // Custom native inbound route RPCs.
  rpc ListCustomRoutes(ListCustomRoutesRequest) returns (ListCustomRoutesResponse);
  rpc HandleCustomRoute(CustomRouteRequest) returns (CustomRouteDecision);
  rpc TransformCustomRouteResponse(CustomRouteResponseInput) returns (CustomRouteHttpResponse);
}
```

## Shared Context: `RequestContext`

Passed into every hook and propagated across plugins in priority order:

| Field | Type | Notes |
| --- | --- | --- |
| `request_id` | `string` | Correlates with `x-unillm-request-id` |
| `tenant_id` | `string` | Authenticated virtual key's tenant UUID |
| `virtual_key_id` | `string` | Virtual key UUID (never plaintext secret) |
| `inbound_format` / `outbound_format` | `string` | Wire dialect (`openai_chat`, `anthropic`, `canonical`) |
| `model_requested` | `string` | Model or alias sent by caller |
| `provider` / `native_model` | `string` | Populated post-routing (`OnResponse`, `OnStreamEvent`, `OnError`) |
| `provider_key_id` | `string` | Selected upstream pool key id/name (never the raw API key) |
| `headers` | `map<string,string>` | Sanitized inbound headers; strips `authorization`, `x-api-key`, `proxy-authorization`, `cookie`, `set-cookie` |
| `metadata` | `map<string,string>` | Shared mutable bag carried across plugins in the chain |
| `plugin_config_json` | `bytes` | UTF-8 JSON bytes of this plugin's `config` object |

## Hook Contracts

### 1. `OnRequest`

**Input (`RequestHookInput`)**: `context`, `canonical_request_json` (UTF-8 bytes of `unillm_core::ir::Request`), `model`, `instructions` (optional), `stream`, `max_tokens` (optional), `messages` (`repeated PluginMessage { role, text }`), `tool_names` (`repeated string`).

**Decision (`RequestHookDecision.action` oneof)**:
- `PassAction { metadata_mutations, header_mutations }`
- `MutateRequestAction`:
  - `canonical_request_json` (optional full IR replacement)
  - `model_override` (rewrite alias/model before routing)
  - `instructions_override` (rewrite system instructions)
  - `provider_key_override` (pin to a named upstream key id or name in the provider pool)
  - `metadata_mutations` (merged into `context.metadata`)
  - `upstream_header_mutations` (forwarded to upstream provider HTTP call)
- `RejectAction { status_code, error_kind, message, response_headers }` — stops chain immediately with HTTP error
- `ImmediateResponseAction { canonical_response_json, response_headers, metadata_mutations }` — skips upstream completely and returns synthesized canonical response (translated to caller's outbound format)

### 2. `OnResponse`

**Input (`ResponseHookInput`)**: `context`, `canonical_response_json`, `usage` (`input_tokens`, `output_tokens`, `cache_read`, `cache_creation`, `cost_usd`), `stop_reason`, `output_text`.

**Decision (`ResponseHookDecision.action` oneof)**:
- `PassAction { metadata_mutations, header_mutations }`
- `MutateResponseAction { canonical_response_json, response_headers, metadata_mutations }`
- `RejectAction { status_code, error_kind, message, response_headers }`

### 3. `OnStreamEvent` (bidirectional streaming)

**Input (`StreamHookInput`)**: `context`, `sequence` (`uint64`), `event_type`, `text_delta` (optional), `reasoning_delta` (optional), `canonical_event_json`, `is_terminal`.

**Decision (`StreamHookDecision`)**:
- `sequence` (`uint64`) — **must match** `input.sequence`
- `action` oneof:
  - `PassAction`
  - `MutateStreamEventAction { canonical_event_json, text_delta_override, reasoning_delta_override }`
  - `DropStreamEventAction {}` (suppresses the event from client egress)
  - `AbortStreamAction { error_kind, message }` (terminates stream with error event)

### 4. `OnError`

**Input (`ErrorHookInput`)**: `context`, `status_code`, `error_kind`, `message`.
**Decision (`ErrorHookDecision`)**: `{ metadata_mutations }`.

### 5. `provider` Hook — Provider Adapters (1-of-3 Format Conversion)

Subscribe with `"hooks": ["provider"]`. `unillm` calls `ListProviders` at startup and after plugin CRUD (`POST`/`PATCH`/`DELETE /admin/plugins`), registering each provider with `source: "plugin"` and `provider_type: "plugin:<id>"` (DB/env providers with the same name take precedence).

`enum WireFormat`: `OPENAI_CHAT`, `ANTHROPIC`, `CANONICAL`. A plugin only needs to speak **any one** of these; `unillm` translates across all 3 client endpoints (`/v1/chat/completions`, `/v1/messages`, `/unillm/v1/responses`).

- **`ListProviders` → `ProviderPluginSpec`**: `name`, `default_base_url`, `default_headers`, `max_retries`, `timeout_secs`, `description`, `requires_api_key` (`false` allows keyless routing with 0 pool keys).
- **`PrepareProviderRequest(ProviderRequestInput)` → `ProviderRequestPlan`**:
  - Input includes `base_url`, selected pool `api_key` (empty if keyless), merged `provider_headers`, `stream`, and pre-rendered `canonical_request_json`, `openai_chat_request_json`, and `anthropic_request_json`.
  - Mode `http` (`HttpDispatchPlan`): `method`, `url` (absolute or relative to `base_url`), exact `headers` (custom auth supported), optional `body` (empty = use rendered payload for `request_format`), `request_format`, `response_format`, `transform_response`.
  - Mode `direct` (`DirectExecutePlan`): skip proxy HTTP dispatch and call `InvokeProvider` / `InvokeProviderStream`.
- **`TransformProviderResponse` / `TransformProviderStream`**: invoked when `transform_response = true` on `http` plans; converts proprietary upstream JSON / SSE / NDJSON into **any one** `WireFormat`.
- **`InvokeProvider` / `InvokeProviderStream`**: invoked on `direct` plans; returns `ProviderResponseOutput` / `ProviderStreamChunkOutput` in **any one** `WireFormat`.

You can also create a DB/API provider manually via `POST /admin/providers` or the Web UI using:
- `"provider_type": "plugin"` (generic — resolves the first enabled attached plugin in `plugins` that subscribes to the `provider` hook), or
- `"provider_type": "plugin:<plugin-name>"` (explicitly pinned to one plugin),
with optional blank `base_url`.

### 6. `custom_route` Hook — Custom Native Inbound Routes

Subscribe with `"hooks": ["custom_route"]`. Unmatched paths fall through to `PluginManager::match_custom_route`.

- **`ListCustomRoutes` → `CustomRouteSpec`**: `method` (`"POST"`, `"GET"`, `"*"`), `path_prefix` (exact path or trailing `"*"`), `require_auth`, `description`.
- **`HandleCustomRoute(CustomRouteRequest)` → `CustomRouteDecision`**:
  - `direct` (`CustomRouteHttpResponse`): returns `{ status_code, headers, body }` directly.
  - `convert` (`CustomRouteConvertAction`): **requires `require_auth = true`** (returns `403` otherwise). Converts `request_json` from `request_format` (any of the 3 formats) into `unillm`'s full authenticated pipeline (rate limit, `OnRequest`, cache, routing, multi-key pools, `OnResponse`, logging, metrics). If `transform_response = true`, calls `TransformCustomRouteResponse` with the encoded response.
- **`TransformCustomRouteResponse(CustomRouteResponseInput)` → `CustomRouteHttpResponse`**: reshapes the pipeline response back to any native HTTP response format.

## Execution Semantics

- **Scopes**:
  - `global` (default): runs automatically on every request matching `model_filter`.
  - `scoped`: runs only when explicitly referenced in `route.plugins` or `provider.plugins` (or used as a provider backend).
- **Multi-plugin ordering & deduplication**:
  - Execution order is: `global` (ascending `(priority, name)`) → `route.plugins` (in array order) → `provider.plugins` (in array order).
  - Overlapping plugin IDs are deduplicated so each plugin executes **at most once** per hook per request/target.
  - Provider-attached `OnRequest` mutations are isolated per fallback target.
- **Model filter (`model_filter`)**: empty or `["*"]` matches all models; supports trailing wildcard prefix matching (e.g. `"gpt-4*"`, `"qwen*"`) and exact matches.
- **Failure modes**:
  - `fail_open` (default): logs warning and treats RPC error/timeout as `Pass`.
  - `fail_closed`: aborts the request with an error (recommended for security guardrails).
- **Timeouts**: enforced per plugin call via `timeout_ms` (default `5000`).
- **Metrics**: `unillm_plugin_outcomes_total{hook,outcome}` tracks `pass`/`mutate`/`reject`/`immediate`/`error`.

## Registration & Hot-Reload

1. **JSON config file** (`UNILLM_PLUGINS_CONFIG=./plugins.json`):
   ```json
   [
     {
       "id": "my-guardrail",
       "name": "my-guardrail",
       "endpoint": "http://127.0.0.1:50051",
       "enabled": true,
       "priority": 10,
       "timeout_ms": 3000,
       "failure_mode": "fail_closed",
       "hooks": ["on_request", "on_response", "on_stream_event", "on_error"],
       "model_filter": ["*"],
       "config": { "blocked_terms": ["drop table"] }
     }
   ]
   ```
2. **Environment variable**: `UNILLM_PLUGINS='[...]'` (same JSON array schema).
3. **Admin REST API** (requires `Authorization: Bearer <UNILLM_ADMIN_TOKEN>`):
   - `POST /admin/plugins` — register/upsert plugin with immediate hot-reload
   - `GET /admin/plugins` — list DB plugins
   - `GET /admin/plugins/runtime` — inspect active ordered chain (DB + env/file + native)
   - `GET /admin/plugins/capabilities` — inspect discovered plugin providers and custom native inbound routes
   - `PATCH /admin/plugins/{id}` — partial update + hot-reload (re-syncs providers & routes)
   - `DELETE /admin/plugins/{id}` — remove from DB and runtime chain (re-syncs providers & routes)
4. **Web UI**: open `/ui` → **Proto Plugins** to inspect execution pipeline order and manage plugins.

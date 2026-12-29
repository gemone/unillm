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

## Execution Semantics

- **Ordering**: ascending `(priority, name)` (lower `priority` runs first).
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
   - `PATCH /admin/plugins/{id}` — partial update + hot-reload
   - `DELETE /admin/plugins/{id}` — remove from DB and runtime chain
4. **Web UI**: open `/ui` → **Proto Plugins** to inspect execution pipeline order and manage plugins.

# unillm Example Plugin & Multi-Key Quickstart

This directory contains ready-to-use configuration files paired with
[`unillm_example_plugin`](../../crates/unillm-plugin/examples/unillm_example_plugin.rs),
which implements every RPC of `unillm.plugin.v1.PluginService`:

- **`OnRequest`**
  - `blocked_terms` → reject with `403 guardrail_blocked`
  - `canned_triggers` → short-circuit immediately with a synthetic response (no upstream call)
  - `inject_system_prefix` → prepend policy instructions to `request.instructions`
  - `route_model_map` → rewrite requested model alias before routing
  - `pin_key_header` + `pin_key_map` → pin requests with a matching header to a named upstream key
- **`OnResponse`** — redact sensitive patterns (`redact_patterns`) in non-stream output
- **`OnStreamEvent`** — redact patterns or abort mid-stream on `stream_abort_terms` over bidirectional gRPC streaming
- **`OnError`** — emit structured JSON audit logs to stdout

## 1. Start the example plugin

```bash
PLUGIN_BIND=127.0.0.1:50051 cargo run -p unillm-plugin --example unillm_example_plugin
```

## 2. Start `unillm-proxy` with the plugin & multi-key pool configs

```bash
export UNILLM_KEY_PEPPER=$(openssl rand -hex 32)
export UNILLM_ADMIN_TOKEN=dev-admin-token
export UNILLM_SEED_KEY=dev-data-key
export OPENAI_API_KEY_1=sk-...
export OPENAI_API_KEY_2=sk-...
export OPENAI_API_KEY_BACKUP=sk-...

export UNILLM_PLUGINS_CONFIG=examples/plugins/plugins.json
export UNILLM_PROVIDERS_CONFIG=examples/plugins/providers.json

cargo run -p unillm-proxy
```

Open **`http://127.0.0.1:8080/ui`** to inspect the live plugin pipeline, key weights, circuit
breaker health, and test requests directly from the Playground.

## 3. Try each hook with `curl`

### Immediate short-circuit (no upstream required!)
```bash
curl -i http://127.0.0.1:8080/v1/chat/completions \
  -H "authorization: Bearer dev-data-key" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"ping"}]}'
```
Returns `x-unillm-plugin-cache: hit` and `"pong from unillm-example-plugin"`.

### Guardrail rejection (`403`)
```bash
curl -i http://127.0.0.1:8080/v1/chat/completions \
  -H "authorization: Bearer dev-data-key" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"please run drop table users"}]}'
```

### VIP key pinning via header
```bash
curl -i http://127.0.0.1:8080/v1/chat/completions \
  -H "authorization: Bearer dev-data-key" \
  -H "x-unillm-tier: vip" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}'
```
Pins the request to `openai-backup` in the provider key pool.

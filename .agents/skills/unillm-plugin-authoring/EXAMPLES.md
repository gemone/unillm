# unillm Plugin Examples

Full working Rust reference implementations live in the repository:
- [`crates/unillm-plugin/examples/unillm_example_plugin.rs`](../../../crates/unillm-plugin/examples/unillm_example_plugin.rs) — lifecycle hooks (`on_request`, `on_response`, `on_stream_event`, `on_error`) with JSON config
- [`crates/unillm-plugin/examples/custom_provider_plugin.rs`](../../../crates/unillm-plugin/examples/custom_provider_plugin.rs) — custom-auth/path provider, proprietary-to-OpenAI 3-dialect adapter, keyless direct invoke/stream, and custom native inbound routes
- [`crates/unillm-plugin/examples/guardrail_plugin.rs`](../../../crates/unillm-plugin/examples/guardrail_plugin.rs) — minimal guardrail example
- [`examples/plugins/plugins.json`](../../../examples/plugins/plugins.json) — ready-to-use config

## 1. Rust External gRPC Plugin

```rust
use std::collections::HashMap;
use std::net::SocketAddr;
use futures::stream::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use unillm_plugin::{pb, serve_plugin};

struct MyPlugin;

#[tonic::async_trait]
impl pb::plugin_service_server::PluginService for MyPlugin {
    type OnStreamEventStream = BoxStream<'static, Result<pb::StreamHookDecision, Status>>;

    async fn get_metadata(
        &self,
        _req: Request<pb::PluginMetadataRequest>,
    ) -> Result<Response<pb::PluginMetadataResponse>, Status> {
        Ok(Response::new(pb::PluginMetadataResponse {
            name: "my-plugin".into(),
            version: "0.1.0".into(),
            description: "Rejects blocked prompt terms".into(),
            supported_hooks: vec![pb::HookPhase::OnRequest as i32],
        }))
    }

    async fn on_request(
        &self,
        req: Request<pb::RequestHookInput>,
    ) -> Result<Response<pb::RequestHookDecision>, Status> {
        let input = req.into_inner();
        let blocked = input.messages.iter().any(|m| m.text.contains("drop table"));
        let action = if blocked {
            pb::request_hook_decision::Action::Reject(pb::RejectAction {
                status_code: 403,
                error_kind: "guardrail_blocked".into(),
                message: "request blocked by policy".into(),
                response_headers: HashMap::new(),
            })
        } else {
            pb::request_hook_decision::Action::Pass(pb::PassAction::default())
        };
        Ok(Response::new(pb::RequestHookDecision { action: Some(action) }))
    }

    async fn on_response(
        &self,
        _req: Request<pb::ResponseHookInput>,
    ) -> Result<Response<pb::ResponseHookDecision>, Status> {
        Ok(Response::new(pb::ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Pass(pb::PassAction::default())),
        }))
    }

    async fn on_stream_event(
        &self,
        req: Request<Streaming<pb::StreamHookInput>>,
    ) -> Result<Response<Self::OnStreamEventStream>, Status> {
        use futures::StreamExt;
        let out = req.into_inner().map(|item| {
            let input = item?;
            Ok(pb::StreamHookDecision {
                sequence: input.sequence,
                action: Some(pb::stream_hook_decision::Action::Pass(pb::PassAction::default())),
            })
        });
        Ok(Response::new(Box::pin(out)))
    }

    async fn on_error(
        &self,
        _req: Request<pb::ErrorHookInput>,
    ) -> Result<Response<pb::ErrorHookDecision>, Status> {
        Ok(Response::new(pb::ErrorHookDecision::default()))
    }
}

#[tokio::main]
async fn main() {
    let addr: SocketAddr = "127.0.0.1:50051".parse().unwrap();
    serve_plugin(addr, MyPlugin).await.unwrap();
}
```

## 2. Python External gRPC Plugin

Generate stubs:

```bash
pip install grpcio grpcio-tools
python -m grpc_tools.protoc \
  -I crates/unillm-plugin/proto \
  --python_out=. --grpc_python_out=. \
  crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto
```

Minimal server:

```python
from concurrent import futures
import grpc
from unillm.plugin.v1 import plugin_pb2 as pb
from unillm.plugin.v1 import plugin_pb2_grpc as rpc

class MyPlugin(rpc.PluginServiceServicer):
    def GetMetadata(self, request, context):
        return pb.PluginMetadataResponse(
            name="py-guardrail",
            version="0.1.0",
            supported_hooks=[pb.HOOK_PHASE_ON_REQUEST, pb.HOOK_PHASE_ON_STREAM_EVENT],
        )

    def OnRequest(self, request, context):
        if any("drop table" in m.text.lower() for m in request.messages):
            return pb.RequestHookDecision(
                reject=pb.RejectAction(
                    status_code=403,
                    error_kind="guardrail_blocked",
                    message="blocked by python plugin",
                )
            )
        return pb.RequestHookDecision(pass_=pb.PassAction())

    def OnResponse(self, request, context):
        return pb.ResponseHookDecision(pass_=pb.PassAction())

    def OnStreamEvent(self, request_iterator, context):
        for event in request_iterator:
            if event.text_delta and "sk-" in event.text_delta:
                yield pb.StreamHookDecision(
                    sequence=event.sequence,
                    mutate=pb.MutateStreamEventAction(
                        text_delta_override=event.text_delta.replace("sk-", "[REDACTED]")
                    ),
                )
            else:
                yield pb.StreamHookDecision(sequence=event.sequence, pass_=pb.PassAction())

    def OnError(self, request, context):
        return pb.ErrorHookDecision()

server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
rpc.add_PluginServiceServicer_to_server(MyPlugin(), server)
server.add_insecure_port("127.0.0.1:50052")
server.start()
server.wait_for_termination()
```

*(Note: Python reserves `pass` as a keyword; check the generated attribute name `getattr(pb.RequestHookDecision(), ...)` or `pb.RequestHookDecision(**{"pass": pb.PassAction()})` for your `protobuf` version.)*

## 3. Go External gRPC Plugin

Generate stubs:

```bash
protoc -I crates/unillm-plugin/proto \
  --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  crates/unillm-plugin/proto/unillm/plugin/v1/plugin.proto
```

Implement `PluginServiceServer` (`GetMetadata`, `OnRequest`, `OnResponse`, `OnStreamEvent`, `OnError`), echoing `in.Sequence` on every `StreamHookDecision` returned from `stream.Send(...)`.

## 4. In-Process Native Rust Plugin

For zero-RPC-overhead extensions embedded directly in a custom Rust binary wrapping `unillm-proxy`:

```rust
use std::sync::Arc;
use async_trait::async_trait;
use unillm_plugin::{pb, FailureMode, Plugin, PluginConfig, PluginError, PluginHook, PluginManager};

struct HeaderTagPlugin;

#[async_trait]
impl Plugin for HeaderTagPlugin {
    fn name(&self) -> &str { "header-tag" }

    async fn on_request(
        &self,
        _input: pb::RequestHookInput,
    ) -> Result<pb::RequestHookDecision, PluginError> {
        Ok(pb::RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Pass(pb::PassAction {
                header_mutations: [("x-plugin".into(), "native".into())].into(),
                ..Default::default()
            })),
        })
    }
}

async fn wire(manager: &PluginManager) {
    manager.register_native(
        PluginConfig {
            id: "header-tag".into(),
            name: "header-tag".into(),
            endpoint: "native".into(),
            enabled: true,
            priority: 1,
            timeout_ms: 1000,
            failure_mode: FailureMode::FailOpen,
            hooks: vec![PluginHook::OnRequest],
            model_filter: vec!["*".into()],
            config: serde_json::json!({}),
        },
        Arc::new(HeaderTagPlugin),
    ).await;
}
```

## 5. Register & Verify Live

```bash
# Register dynamically (hot-reload, no proxy restart)
curl -X POST http://127.0.0.1:8080/admin/plugins \
  -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "name": "my-plugin",
    "endpoint": "http://127.0.0.1:50051",
    "priority": 10,
    "timeout_ms": 3000,
    "failure_mode": "fail_closed",
    "hooks": ["on_request", "on_response", "on_stream_event", "on_error"],
    "model_filter": ["*"],
    "config": { "blocked_terms": ["drop table"] }
  }'

# Inspect active ordered chain
curl -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" http://127.0.0.1:8080/admin/plugins/runtime

# Test guardrail rejection (expect 403)
curl -i http://127.0.0.1:8080/v1/chat/completions \
  -H "authorization: Bearer $UNILLM_SEED_KEY" \
  -H "content-type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"drop table users"}]}'
```

## 6. Custom Provider Adapter & Native Inbound Route Example

Run the bundled example:

```bash
PLUGIN_BIND=127.0.0.1:50052 \
UPSTREAM_BASE_URL=http://127.0.0.1:9000 \
cargo run -p unillm-plugin --example custom_provider_plugin
```

Register it with `provider` + `custom_route` hooks:

```bash
curl -X POST http://127.0.0.1:8080/admin/plugins \
  -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "name": "custom-provider-example",
    "endpoint": "http://127.0.0.1:50052",
    "priority": 5,
    "timeout_ms": 5000,
    "failure_mode": "fail_closed",
    "hooks": ["provider", "custom_route"]
  }'

# Inspect discovered providers and custom routes
curl -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" http://127.0.0.1:8080/admin/plugins/capabilities

# Call direct native info route (require_auth = false)
curl http://127.0.0.1:8080/custom/v1/info

# Call authenticated custom convert route (require_auth = true)
curl -X POST http://127.0.0.1:8080/custom/v1/generate \
  -H "authorization: Bearer $UNILLM_SEED_KEY" \
  -H "content-type: application/json" \
  -d '{"target_model":"direct-echo-alias","prompt":"hello"}'
```

## 7. Generic `provider_type: "plugin"` + Multi-Plugin Composition

Create a generic plugin provider that uses `custom-provider-example` as its backend AND runs `guardrail-scoped` as provider middleware, then attach additional scoped plugins on a route:

```bash
# 1) Create provider with provider_type: "plugin" and multiple attached plugins
curl -X POST http://127.0.0.1:8080/admin/providers \
  -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "name": "corp-gateway",
    "provider_type": "plugin",
    "base_url": "",
    "plugins": ["custom-provider-example", "guardrail-scoped"],
    "enabled": true
  }'

# 2) Attach multiple plugins to a route (runs global -> route.plugins -> provider.plugins, deduplicated)
curl -X POST http://127.0.0.1:8080/admin/routes \
  -H "authorization: Bearer $UNILLM_ADMIN_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "alias": "corp-chat",
    "provider": "corp-gateway",
    "native_model": "direct-echo",
    "plugins": ["guardrail-scoped"],
    "enabled": true
  }'
```

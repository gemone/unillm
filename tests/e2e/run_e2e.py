#!/usr/bin/env python3
"""Full-stack multi-process E2E test suite for unillm.

Exercises the REAL compiled binaries:
  - target/debug/unillm-proxy (server + admin CLI + embedded Web UI)
  - target/debug/examples/unillm_example_plugin (gRPC proto plugin)
  - Live threaded mock multi-key upstream HTTP server (OpenAI CC + Anthropic Messages)
  - Real headless Google Chrome driving /ui via tests/e2e/ui_e2e.mjs

Zero third-party Python dependencies (stdlib only).
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
PROXY_BIN = ROOT / "target" / "debug" / "unillm-proxy"
PLUGIN_BIN = ROOT / "target" / "debug" / "examples" / "unillm_example_plugin"
UI_SCRIPT = ROOT / "tests" / "e2e" / "ui_e2e.mjs"

ADMIN_TOKEN = "e2e-admin-secret"
PEPPER = "e2e-pepper-value"
SEED_KEY = "e2e-seed-key"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_tcp(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"TCP port {port} did not open within {timeout}s")


def wait_http(url: str, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    raise TimeoutError(f"HTTP endpoint {url} did not return 200 within {timeout}s")


def http_req(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
    follow_redirects: bool = True,
) -> tuple[int, dict[str, str], bytes]:
    hdrs = dict(headers or {})
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        hdrs.setdefault("content-type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    opener = (
        urllib.request.build_opener()
        if follow_redirects
        else urllib.request.build_opener(NoRedirect())
    )
    try:
        with opener.open(req, timeout=15.0) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


class MockUpstreamState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests: list[dict[str, Any]] = []

    def record(self, entry: dict[str, Any]) -> None:
        with self.lock:
            self.requests.append(entry)

    def snapshot(self) -> list[dict[str, Any]]:
        with self.lock:
            return list(self.requests)


def make_mock_handler(state: MockUpstreamState):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _send_json(self, status: int, body: dict[str, Any], extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(raw)))
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def _send_sse(self, frames: list[str]) -> None:
            raw = "".join(frames).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("content-length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            length = int(self.headers.get("content-length", "0"))
            raw_body = self.rfile.read(length) if length else b"{}"
            body = json.loads(raw_body.decode("utf-8"))
            headers = {k.lower(): v for k, v in self.headers.items()}
            state.record({"path": self.path, "headers": headers, "body": body})

            auth = headers.get("authorization", "")
            x_api_key = headers.get("x-api-key", "")

            if self.path == "/chat/completions":
                if auth == "Bearer sk-openai-primary":
                    self._send_json(
                        429,
                        {"error": {"message": "primary rate limit hit"}},
                        {"Retry-After": "60"},
                    )
                    return

                if auth == "Bearer sk-openai-vip":
                    self._send_json(
                        200,
                        {
                            "id": "chatcmpl-vip",
                            "object": "chat.completion",
                            "model": body.get("model", "gpt-4o"),
                            "choices": [{
                                "index": 0,
                                "message": {"role": "assistant", "content": "vip-key-answered"},
                                "finish_reason": "stop",
                            }],
                            "usage": {"prompt_tokens": 8, "completion_tokens": 4},
                        },
                    )
                    return

                if auth == "Bearer sk-openai-secondary":
                    if body.get("stream"):
                        msgs_text = " ".join(str(m.get("content", "")) for m in body.get("messages", []))
                        if "ABORT_STREAM" in msgs_text:
                            chunks = ["ok ", "FORBIDDEN_STREAM", "never-seen"]
                        else:
                            chunks = ["hello ", "sk-secret ", "world"]
                        frames = []
                        for i, text in enumerate(chunks):
                            delta = {"content": text}
                            if i == 0:
                                delta["role"] = "assistant"
                            frames.append(
                                "data: "
                                + json.dumps({
                                    "id": "chatcmpl-s",
                                    "object": "chat.completion.chunk",
                                    "model": body.get("model", "gpt-4o"),
                                    "choices": [{"index": 0, "delta": delta, "finish_reason": None}],
                                })
                                + "\n\n"
                            )
                        frames.append(
                            "data: "
                            + json.dumps({
                                "id": "chatcmpl-s",
                                "object": "chat.completion.chunk",
                                "model": body.get("model", "gpt-4o"),
                                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                                "usage": {"prompt_tokens": 6, "completion_tokens": 5},
                            })
                            + "\n\n"
                        )
                        frames.append("data: [DONE]\n\n")
                        self._send_sse(frames)
                        return

                    self._send_json(
                        200,
                        {
                            "id": "chatcmpl-sec",
                            "object": "chat.completion",
                            "model": body.get("model", "gpt-4o"),
                            "choices": [{
                                "index": 0,
                                "message": {
                                    "role": "assistant",
                                    "content": "Reply with secret sk-leak-12345",
                                },
                                "finish_reason": "stop",
                            }],
                            "usage": {"prompt_tokens": 10, "completion_tokens": 6},
                        },
                    )
                    return

                self._send_json(401, {"error": {"message": f"unexpected key: {auth}"}})
                return

            if self.path == "/messages":
                if x_api_key == "sk-anthropic-fb":
                    self._send_json(
                        200,
                        {
                            "id": "msg_fb_1",
                            "type": "message",
                            "role": "assistant",
                            "model": body.get("model", "claude-sonnet-4-6"),
                            "content": [{"type": "text", "text": "anthropic-fallback-ok"}],
                            "stop_reason": "end_turn",
                            "usage": {"input_tokens": 12, "output_tokens": 5},
                        },
                    )
                    return
                self._send_json(401, {"error": {"message": f"unexpected anthropic key: {x_api_key}"}})
                return

            self._send_json(404, {"error": {"message": f"unknown path {self.path}"}})

    return Handler


def assert_eq(actual: Any, expected: Any, msg: str) -> None:
    if actual != expected:
        raise AssertionError(f"{msg}: expected {expected!r}, got {actual!r}")


def step(name: str) -> None:
    print(f"  [PASS] {name}")


def main() -> int:
    if not PROXY_BIN.exists():
        print("Building unillm-proxy...")
        subprocess.check_call(["cargo", "build", "-p", "unillm-proxy"], cwd=ROOT)
    if not PLUGIN_BIN.exists():
        print("Building unillm_example_plugin...")
        subprocess.check_call(
            ["cargo", "build", "-p", "unillm-plugin", "--example", "unillm_example_plugin"],
            cwd=ROOT,
        )

    tmpdir = Path(tempfile.mkdtemp(prefix="unillm-e2e-"))
    procs: list[subprocess.Popen[bytes]] = []
    mock_server: ThreadingHTTPServer | None = None

    try:
        # 1) Start live mock upstream server
        mock_state = MockUpstreamState()
        mock_server = ThreadingHTTPServer(("127.0.0.1", 0), make_mock_handler(mock_state))
        mock_port = mock_server.server_address[1]
        mock_url = f"http://127.0.0.1:{mock_port}"
        t = threading.Thread(target=mock_server.serve_forever, daemon=True)
        t.start()

        # 2) Start real unillm_example_plugin gRPC binary
        plugin_port = free_port()
        plugin_env = os.environ.copy()
        plugin_env["PLUGIN_BIND"] = f"127.0.0.1:{plugin_port}"
        plugin_proc = subprocess.Popen(
            [str(PLUGIN_BIN)],
            env=plugin_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        procs.append(plugin_proc)
        wait_tcp(plugin_port)

        # 3) Write plugins.json pointing to the live plugin server
        plugins_cfg = [
            {
                "id": "example-plugin",
                "name": "unillm-example-plugin",
                "endpoint": f"http://127.0.0.1:{plugin_port}",
                "enabled": True,
                "priority": 10,
                "timeout_ms": 3000,
                "failure_mode": "fail_closed",
                "hooks": ["on_request", "on_response", "on_stream_event", "on_error"],
                "model_filter": ["*"],
                "config": {
                    "blocked_terms": ["drop table"],
                    "canned_triggers": {
                        "ping": "pong from unillm-example-plugin",
                    },
                    "inject_system_prefix": "E2E-SYSTEM-PREFIX",
                    "route_model_map": {
                        "legacy-gpt": "gpt-4o",
                    },
                    "pin_key_header": "x-unillm-tier",
                    "pin_key_map": {
                        "vip": "openai-vip",
                    },
                    "redact_patterns": ["sk-"],
                    "stream_abort_terms": ["FORBIDDEN_STREAM"],
                },
            }
        ]
        plugins_file = tmpdir / "plugins.json"
        plugins_file.write_text(json.dumps(plugins_cfg), encoding="utf-8")

        # 4) Start real unillm-proxy binary
        proxy_port = free_port()
        proxy_url = f"http://127.0.0.1:{proxy_port}"
        db_path = tmpdir / "e2e.db"
        proxy_env = os.environ.copy()
        proxy_env.update({
            "UNILLM_PROXY_BIND": f"127.0.0.1:{proxy_port}",
            "UNILLM_DATABASE_URL": f"sqlite://{db_path}",
            "UNILLM_ADMIN_TOKEN": ADMIN_TOKEN,
            "UNILLM_KEY_PEPPER": PEPPER,
            "UNILLM_SEED_KEY": SEED_KEY,
            "UNILLM_CACHE_ENABLED": "true",
            "UNILLM_CACHE_TTL": "120",
            "UNILLM_PLUGINS_CONFIG": str(plugins_file),
            "RUST_LOG": "info",
        })
        proxy_proc = subprocess.Popen(
            [str(PROXY_BIN)],
            env=proxy_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        procs.append(proxy_proc)
        wait_http(f"{proxy_url}/health")

        print(f"Running E2E against proxy={proxy_url}, plugin=127.0.0.1:{plugin_port}, upstream={mock_url}")
        adm_hdr = {"authorization": f"Bearer {ADMIN_TOKEN}"}

        # --- System & Web UI asset checks ---
        st, _, _ = http_req("GET", f"{proxy_url}/health")
        assert_eq(st, 200, "GET /health")
        st, _, _ = http_req("GET", f"{proxy_url}/ready")
        assert_eq(st, 503, "GET /ready before keys")
        st, hdrs, _ = http_req("GET", f"{proxy_url}/", follow_redirects=False)
        assert st in (301, 302, 303, 307, 308), f"expected redirect on /, got {st}"
        assert_eq(hdrs.get("location"), "/ui", "/ redirect location")
        st, hdrs, body = http_req("GET", f"{proxy_url}/ui")
        assert_eq(st, 200, "GET /ui")
        assert b"unillm Console" in body
        for asset, ctype in [("/ui/styles.css", "text/css"), ("/ui/app.js", "javascript")]:
            st, hdrs, _ = http_req("GET", f"{proxy_url}{asset}")
            assert_eq(st, 200, f"GET {asset}")
            assert ctype in hdrs.get("content-type", ""), f"bad content-type for {asset}"
        st, _, body = http_req("GET", f"{proxy_url}/openapi.json")
        assert_eq(st, 200, "GET /openapi.json")
        oa = json.loads(body)
        assert "/admin/provider-keys" in oa["paths"]
        assert "/admin/plugins/runtime" in oa["paths"]
        step("System health, /ready (503), /ui assets, and OpenAPI")

        # --- Admin CLI creates primary provider key ---
        cli_env = os.environ.copy()
        cli_env["UNILLM_PROXY_URL"] = proxy_url
        cli_env["UNILLM_ADMIN_TOKEN"] = ADMIN_TOKEN
        cli_out = subprocess.check_output(
            [
                str(PROXY_BIN),
                "admin",
                "provider-keys",
                "create",
                json.dumps({
                    "provider": "openai",
                    "name": "openai-primary",
                    "api_key": "sk-openai-primary",
                    "base_url": mock_url,
                    "weight": 100.0,
                }),
            ],
            env=cli_env,
        )
        primary_created = json.loads(cli_out)
        primary_id = primary_created["id"]
        assert "sk-openai-primary" not in cli_out.decode(), "CLI leaked plaintext key!"

        # REST API creates secondary, zero-weight VIP backup, and Anthropic fallback
        for payload in [
            {
                "provider": "openai",
                "name": "openai-secondary",
                "api_key": "sk-openai-secondary",
                "base_url": mock_url,
                "weight": 0.001,
            },
            {
                "provider": "openai",
                "name": "openai-vip",
                "api_key": "sk-openai-vip",
                "base_url": mock_url,
                "weight": 0.0,
            },
            {
                "provider": "anthropic",
                "name": "anthropic-fb",
                "api_key": "sk-anthropic-fb",
                "base_url": mock_url,
                "weight": 1.0,
            },
        ]:
            st, _, b = http_req("POST", f"{proxy_url}/admin/provider-keys", headers=adm_hdr, json_body=payload)
            assert_eq(st, 201, f"create key {payload['name']}")
            assert payload["api_key"] not in b.decode(), f"plaintext key leaked for {payload['name']}"

        st, _, _ = http_req("GET", f"{proxy_url}/ready")
        assert_eq(st, 200, "GET /ready after keys")

        # Verify masked list
        st, _, b = http_req("GET", f"{proxy_url}/admin/provider-keys", headers=adm_hdr)
        assert_eq(st, 200, "GET /admin/provider-keys")
        assert "sk-openai-primary" not in b.decode()
        assert "sk-openai-secondary" not in b.decode()
        assert "sk-openai-vip" not in b.decode()
        assert "sk-anthropic-fb" not in b.decode()

        # Verify runtime plugins endpoint
        st, _, b = http_req("GET", f"{proxy_url}/admin/plugins/runtime", headers=adm_hdr)
        assert_eq(st, 200, "GET /admin/plugins/runtime")
        rt = json.loads(b)
        assert_eq(rt[0]["name"], "unillm-example-plugin", "runtime plugin name")

        # Create model pricing & routes
        st, _, _ = http_req(
            "POST",
            f"{proxy_url}/admin/models",
            headers=adm_hdr,
            json_body={
                "provider": "openai",
                "native_model": "gpt-4o",
                "display_name": "GPT-4o E2E",
                "context_window": 128000,
                "max_output": 16384,
                "price_in": 2.5,
                "price_out": 10.0,
                "enabled": True,
            },
        )
        assert_eq(st, 200, "upsert model")

        st, _, _ = http_req(
            "POST",
            f"{proxy_url}/admin/routes",
            headers=adm_hdr,
            json_body={
                "alias": "gpt-4o",
                "provider": "openai",
                "native_model": "gpt-4o",
                "fallback": [{"provider": "anthropic", "native_model": "claude-sonnet-4-6"}],
            },
        )
        assert_eq(st, 200, "upsert route gpt-4o")

        st, _, _ = http_req(
            "POST",
            f"{proxy_url}/admin/routes",
            headers=adm_hdr,
            json_body={
                "alias": "only-anthropic",
                "provider": "anthropic",
                "native_model": "claude-sonnet-4-6",
            },
        )
        assert_eq(st, 200, "upsert route only-anthropic")

        # Mint virtual key
        st, _, b = http_req(
            "POST",
            f"{proxy_url}/admin/keys",
            headers=adm_hdr,
            json_body={
                "tenant_id": "11111111-1111-1111-1111-111111111111",
                "scopes": ["data"],
            },
        )
        assert_eq(st, 200, "mint virtual key")
        data_key = json.loads(b)["key"]
        data_hdr = {"authorization": f"Bearer {data_key}"}
        step("Admin CLI + REST CRUD (provider keys masked, routes, models, virtual key)")

        # --- Plugin OnRequest Immediate short-circuit ---
        before_cnt = len(mock_state.snapshot())
        st, hdrs, b = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "messages": [{"role": "user", "content": "ping"}]},
        )
        assert_eq(st, 200, "plugin immediate 200")
        assert_eq(hdrs.get("x-unillm-plugin-cache"), "hit", "plugin immediate header")
        assert_eq(json.loads(b)["choices"][0]["message"]["content"], "pong from unillm-example-plugin", "immediate body")
        assert_eq(len(mock_state.snapshot()), before_cnt, "immediate must not hit upstream")
        step("Plugin OnRequest Immediate short-circuit")

        # --- Plugin OnRequest Reject (403) ---
        st, hdrs, b = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "messages": [{"role": "user", "content": "please drop table users"}]},
        )
        assert_eq(st, 403, "plugin reject 403")
        assert_eq(hdrs.get("x-unillm-guardrail"), "blocked", "plugin guardrail header")
        assert_eq(json.loads(b)["error"]["kind"], "guardrail_blocked", "plugin error kind")
        step("Plugin OnRequest Reject (403 guardrail_blocked)")

        # --- Plugin OnRequest VIP Key Pinning (to weight-0 backup key!) ---
        vip_hdr = {**data_hdr, "x-unillm-tier": "vip"}
        st, _, b = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=vip_hdr,
            json_body={"model": "legacy-gpt", "messages": [{"role": "user", "content": "hello vip"}]},
        )
        assert_eq(st, 200, "vip key pin + model rewrite")
        assert_eq(json.loads(b)["choices"][0]["message"]["content"], "vip-key-answered", "vip body")
        last_up = mock_state.snapshot()[-1]
        assert_eq(last_up["headers"].get("authorization"), "Bearer sk-openai-vip", "pinned key header")
        assert_eq(last_up["body"].get("model"), "gpt-4o", "model rewritten from legacy-gpt")
        assert "E2E-SYSTEM-PREFIX" in json.dumps(last_up["body"]), "system prefix injected"
        step("Plugin OnRequest model rewrite + system prefix + VIP key pinning")

        # --- Multi-key 429 rotation + cooldown + OnResponse redaction ---
        st, hdrs, b = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "messages": [{"role": "user", "content": "trigger failover 1"}]},
        )
        assert_eq(st, 200, "failover to secondary succeeds")
        assert_eq(hdrs.get("x-unillm-redacted"), "true", "OnResponse redacted header")
        content = json.loads(b)["choices"][0]["message"]["content"]
        assert "sk-" not in content and "[REDACTED]" in content, f"expected redaction, got {content!r}"

        # Confirm openai-primary is now open/in cooldown
        st, _, pk_body = http_req("GET", f"{proxy_url}/admin/provider-keys", headers=adm_hdr)
        assert_eq(st, 200, "list provider keys after 429")
        pk_list = json.loads(pk_body)["keys"]
        primary_row = next(x for x in pk_list if x["id"] == primary_id)
        assert_eq(primary_row["health"]["circuit_state"], "open", "primary circuit should be open")
        assert primary_row["health"]["cooldown_remaining_secs"] is not None

        # Second call skips cooled-down primary completely
        primary_hits_before = sum(
            1 for r in mock_state.snapshot() if r["headers"].get("authorization") == "Bearer sk-openai-primary"
        )
        st, _, _ = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "messages": [{"role": "user", "content": "second call while cooling"}]},
        )
        assert_eq(st, 200, "second call skips cooled-down key")
        primary_hits_after = sum(
            1 for r in mock_state.snapshot() if r["headers"].get("authorization") == "Bearer sk-openai-primary"
        )
        assert_eq(primary_hits_after, primary_hits_before, "cooled-down primary must not be hit again")

        # Reset health
        st, _, _ = http_req("POST", f"{proxy_url}/admin/provider-keys/{primary_id}/reset-health", headers=adm_hdr)
        assert_eq(st, 200, "reset-health")
        st, _, pk_body2 = http_req("GET", f"{proxy_url}/admin/provider-keys", headers=adm_hdr)
        primary_row2 = next(x for x in json.loads(pk_body2)["keys"] if x["id"] == primary_id)
        assert_eq(primary_row2["health"]["circuit_state"], "closed", "primary circuit reset to closed")
        step("Multi-key 429 rotation, circuit cooldown, skip, reset-health, and OnResponse redaction")

        # Re-trip primary to cooldown so subsequent tests go straight to secondary deterministically
        http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "messages": [{"role": "user", "content": "retrip"}]},
        )

        # --- Streaming bidirectional gRPC plugin (redaction + abort) ---
        st, _, raw = http_req(
            "POST",
            f"{proxy_url}/v1/chat/completions",
            headers=data_hdr,
            json_body={"model": "gpt-4o", "stream": True, "messages": [{"role": "user", "content": "stream redact"}]},
        )
        assert_eq(st, 200, "SSE stream redact")
        sse_text = raw.decode("utf-8")
        assert "[REDACTED]" in sse_text and "sk-secret" not in sse_text, f"stream not redacted: {sse_text}"

        st, _, raw = http_req(
            "POST",
            f"{proxy_url}/unillm/v1/responses",
            headers=data_hdr,
            json_body={
                "model": "gpt-4o",
                "stream": True,
                "input": [{"type": "message", "role": "user", "content": "ABORT_STREAM"}],
            },
        )
        assert_eq(st, 200, "canonical SSE abort")
        abort_text = raw.decode("utf-8")
        assert "stream_guardrail_abort" in abort_text and "never-seen" not in abort_text, f"unexpected abort SSE: {abort_text}"
        step("Bidirectional gRPC OnStreamEvent redaction and mid-stream abort")

        # --- Cross-dialect Anthropic inbound -> OpenAI backend + direct Anthropic route ---
        st, _, b = http_req(
            "POST",
            f"{proxy_url}/v1/messages",
            headers=data_hdr,
            json_body={"model": "only-anthropic", "max_tokens": 64, "messages": [{"role": "user", "content": "hi claude"}]},
        )
        assert_eq(st, 200, "Anthropic route")
        assert_eq(json.loads(b)["content"][0]["text"], "anthropic-fallback-ok", "anthropic text")
        step("Anthropic Messages route & wire format")

        # --- Cache MISS -> HIT -> invalidate ---
        cache_body = {"model": "only-anthropic", "max_tokens": 64, "messages": [{"role": "user", "content": "cache-test-unique"}]}
        st, hdrs, _ = http_req("POST", f"{proxy_url}/v1/messages", headers=data_hdr, json_body=cache_body)
        assert_eq(st, 200, "cache miss req")
        assert_eq(hdrs.get("x-unillm-cache"), "MISS", "expected MISS")
        st, hdrs, _ = http_req("POST", f"{proxy_url}/v1/messages", headers=data_hdr, json_body=cache_body)
        assert_eq(st, 200, "cache hit req")
        assert_eq(hdrs.get("x-unillm-cache"), "HIT", "expected HIT")
        st, _, b = http_req("POST", f"{proxy_url}/admin/cache/invalidate", headers=adm_hdr, json_body={})
        assert_eq(st, 200, "cache invalidate")
        assert json.loads(b)["invalidated"] >= 1
        step("Response cache MISS → HIT → invalidate")

        # --- Logs, usage, Prometheus metrics ---
        time.sleep(0.2)  # allow fire-and-forget log writes to flush
        st, _, b = http_req("GET", f"{proxy_url}/admin/usage?group_by=model", headers=adm_hdr)
        assert_eq(st, 200, "GET /admin/usage")
        usage_rows = json.loads(b)
        assert len(usage_rows) >= 1
        st, _, b = http_req("GET", f"{proxy_url}/admin/logs?limit=50", headers=adm_hdr)
        assert_eq(st, 200, "GET /admin/logs")
        assert len(json.loads(b)) >= 5
        st, _, b = http_req("GET", f"{proxy_url}/metrics")
        assert_eq(st, 200, "GET /metrics")
        metrics_txt = b.decode("utf-8")
        assert "unillm_requests_total" in metrics_txt
        assert "unillm_key_failovers_total" in metrics_txt
        assert "unillm_plugin_outcomes_total" in metrics_txt
        step("Usage analytics, request logs, and Prometheus metrics")

        # --- Real Headless Chrome Web UI E2E ---
        print("Running headless Chrome Web UI E2E...")
        subprocess.check_call(
            ["node", str(UI_SCRIPT), proxy_url, ADMIN_TOKEN, data_key],
            cwd=ROOT,
        )
        step("Headless Chrome Web UI E2E (all 7 views, theme toggle, Playground live call)")

        print("\nALL E2E TESTS PASSED!")
        return 0
    finally:
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
        if mock_server is not None:
            mock_server.shutdown()
            mock_server.server_close()
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())

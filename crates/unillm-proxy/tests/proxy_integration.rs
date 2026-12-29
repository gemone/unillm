//! Proxy integration tests: the full HTTP path through the axum server against wiremock upstreams.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use unillm_core::retry::RetryPolicy;
use unillm_core::{Client as CoreClient, ProviderConfig, ProviderId};
use unillm_plugin::{
    FailureMode, PluginConfig, PluginHook, PluginManager, pb, serve_plugin_on_listener,
};
use unillm_proxy::config::RequestLimits;
use unillm_proxy::metrics::Metrics;
use unillm_proxy::middleware::cache::CacheConfig;
use unillm_proxy::provider_pool::{CooldownConfig, ProviderKeySpec, ProviderRegistry};
use unillm_proxy::server::{AppState, Stores, build_app};
use unillm_storage::model::FallbackTarget;
use unillm_storage::{
    InMemoryCache, InMemoryRateLimiter, KeyStore, LogStore, ModelStore, NewModel, NewRoute,
    NewVirtualKey, PluginStore, ProviderKeyStore, ProviderStore, RequestLog, RouteStore,
    SqliteStore,
};

const PEPPER: &str = "test-pepper";

fn default_limits() -> RequestLimits {
    RequestLimits {
        max_input_items: 1000,
        max_tools: 128,
        max_output_tokens: 16_384,
    }
}

/// A cache-enabled config for the cache-hit tests (60s TTL).
fn cache_on() -> CacheConfig {
    CacheConfig {
        enabled: true,
        ttl: std::time::Duration::from_secs(60),
    }
}

/// Fresh in-proc SQLite store (migrations applied).
async fn mem_store() -> Arc<SqliteStore> {
    Arc::new(SqliteStore::connect("sqlite::memory:").await.unwrap())
}

/// Seed a key with `scopes` (no model allowlist), returning its raw secret.
async fn seed_key(store: &Arc<SqliteStore>, scopes: &[&str]) -> String {
    seed_key_with(store, scopes, None, None).await
}

/// Seed a key with full control over scopes/allowlist/expiry, returning its raw secret.
async fn seed_key_with(
    store: &Arc<SqliteStore>,
    scopes: &[&str],
    allowlist: Option<Vec<&str>>,
    expires_at: Option<OffsetDateTime>,
) -> String {
    let secret = unillm_storage::generate_secret();
    store
        .create_key(NewVirtualKey {
            key_hash: unillm_storage::hash_secret(&secret, PEPPER),
            key_prefix: unillm_storage::key_prefix(&secret),
            tenant_id: Uuid::new_v4(),
            scopes: scopes.iter().map(|s| (*s).to_string()).collect(),
            model_allowlist: allowlist.map(|a| a.into_iter().map(String::from).collect()),
            budget_daily_tokens: None,
            rpm: None,
            tpm: None,
            max_concurrency: None,
            expires_at,
        })
        .await
        .unwrap();
    secret
}

/// Seed a global (tenant-less) route with optional fallback chain.
async fn seed_route(
    store: &Arc<SqliteStore>,
    alias: &str,
    provider: &str,
    native_model: &str,
    fallback: Vec<FallbackTarget>,
) {
    store
        .upsert_route(NewRoute {
            alias: alias.into(),
            tenant_id: None,
            provider: provider.into(),
            native_model: native_model.into(),
            fallback,
            priority: 0,
            enabled: true,
        })
        .await
        .unwrap();
}

/// Seed a `data`-scoped key with rate/concurrency/budget limits set.
async fn seed_key_rl(
    store: &Arc<SqliteStore>,
    rpm: Option<i32>,
    conc: Option<i32>,
    budget: Option<i64>,
) -> String {
    let secret = unillm_storage::generate_secret();
    store
        .create_key(NewVirtualKey {
            key_hash: unillm_storage::hash_secret(&secret, PEPPER),
            key_prefix: unillm_storage::key_prefix(&secret),
            tenant_id: Uuid::new_v4(),
            scopes: vec!["data".into()],
            model_allowlist: None,
            budget_daily_tokens: budget,
            rpm,
            tpm: None,
            max_concurrency: conc,
            expires_at: None,
        })
        .await
        .unwrap();
    secret
}

/// Start the proxy on an ephemeral port; return its base URL. The response cache is disabled.
async fn start_proxy(
    clients: HashMap<ProviderId, Arc<CoreClient>>,
    store: Arc<SqliteStore>,
    admin_token: Option<String>,
    limits: RequestLimits,
) -> String {
    start_proxy_with_cache(clients, store, admin_token, limits, CacheConfig::disabled()).await
}

/// Start the proxy with an explicit response-cache config (for the cache-hit tests).
async fn start_proxy_with_cache(
    clients: HashMap<ProviderId, Arc<CoreClient>>,
    store: Arc<SqliteStore>,
    admin_token: Option<String>,
    limits: RequestLimits,
    cache_cfg: CacheConfig,
) -> String {
    let keys: Arc<dyn KeyStore> = store.clone();
    let routes: Arc<dyn RouteStore> = store.clone();
    let models: Arc<dyn ModelStore> = store.clone();
    let logs: Arc<dyn LogStore> = store.clone();
    let providers_store: Arc<dyn ProviderStore> = store.clone();
    let provider_keys: Arc<dyn ProviderKeyStore> = store.clone();
    let plugins: Arc<dyn PluginStore> = store.clone();
    let stores = Stores {
        keys,
        routes,
        models,
        logs,
        providers_store,
        provider_keys,
        plugins,
        rate_limiter: Arc::new(InMemoryRateLimiter::new()),
        cache: Arc::new(InMemoryCache::new()),
    };
    let app = build_app(AppState::new(
        clients,
        stores,
        PEPPER.into(),
        admin_token,
        limits,
        cache_cfg,
        Arc::new(Metrics::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

/// Start the proxy with a freshly-seeded `data`-scoped key and the given global routes; returns
/// `(base_url, secret)`.
async fn authed_proxy(
    clients: HashMap<ProviderId, Arc<CoreClient>>,
    routes: &[(&str, &str, &str)],
) -> (String, String) {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    for (alias, provider, native_model) in routes {
        seed_route(&store, alias, provider, native_model, vec![]).await;
    }
    let url = start_proxy(clients, store, None, default_limits()).await;
    (url, secret)
}

fn client_for(provider: ProviderId, base_url: String) -> Arc<CoreClient> {
    let mut pc = ProviderConfig::new(provider, "sk-test");
    pc.base_url = base_url;
    Arc::new(CoreClient::new(pc).unwrap().with_retry(RetryPolicy::none()))
}

fn http() -> reqwest::Client {
    reqwest::Client::builder().build().unwrap()
}

const CC_SSE: &str = concat!(
    "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hel\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n",
);

const ANTHROPIC_SSE: &str = concat!(
    "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n",
    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hel\"}}\n\n",
    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"lo\"}}\n\n",
    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n",
    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
);

/// A CC stream that emits `reasoning_content` before the answer (DeepSeek reasoner / v4-flash).
const REASONING_SSE: &str = concat!(
    "data: {\"id\":\"c1\",\"model\":\"deepseek-reasoner\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"想\"}}]}\n\n",
    "data: {\"id\":\"c1\",\"model\":\"deepseek-reasoner\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"好了\"}}]}\n\n",
    "data: {\"id\":\"c1\",\"model\":\"deepseek-reasoner\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"答案\"}}]}\n\n",
    "data: {\"id\":\"c1\",\"model\":\"deepseek-reasoner\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n",
);

async fn mount_sse(server: &MockServer, p: &str, body: &'static str) {
    Mock::given(method("POST"))
        .and(path(p))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.as_bytes(), "text/event-stream"))
        .mount(server)
        .await;
}

// --- health / ready (no auth) ----------------------------------------------------

#[tokio::test]
async fn health_ok() {
    let url = start_proxy(HashMap::new(), mem_store().await, None, default_limits()).await;
    let resp = http().get(format!("{url}/health")).send().await.unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn ready_reflects_configured_clients() {
    let url = start_proxy(HashMap::new(), mem_store().await, None, default_limits()).await;
    let resp = http().get(format!("{url}/ready")).send().await.unwrap();
    assert_eq!(resp.status(), 503);
}

// --- auth (M4.2) -----------------------------------------------------------------

#[tokio::test]
async fn data_plane_rejects_missing_key() {
    let store = mem_store().await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn data_plane_rejects_invalid_key() {
    let store = mem_store().await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", "Bearer sk-unillm-bogus")
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn data_plane_rejects_revoked_key() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let key = store
        .find_by_hash(&unillm_storage::hash_secret(&secret, PEPPER))
        .await
        .unwrap()
        .unwrap();
    store.revoke_key(key.id).await.unwrap();
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn data_plane_rejects_expired_key() {
    let store = mem_store().await;
    let secret = seed_key_with(
        &store,
        &["data"],
        None,
        Some(OffsetDateTime::now_utc() - Duration::seconds(5)),
    )
    .await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn data_plane_rejects_wrong_scope() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["read-usage"]).await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn data_plane_rejects_query_param_key() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions?key={secret}"))
        .json(&json!({"model": "x", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn admin_rejects_when_unconfigured() {
    let url = start_proxy(HashMap::new(), mem_store().await, None, default_limits()).await;
    assert_eq!(
        http()
            .get(format!("{url}/admin/keys"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn admin_rejects_missing_token() {
    let url = start_proxy(
        HashMap::new(),
        mem_store().await,
        Some("admin-secret".into()),
        default_limits(),
    )
    .await;
    assert_eq!(
        http()
            .get(format!("{url}/admin/keys"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn admin_rejects_data_key_as_admin() {
    let store = mem_store().await;
    let data_secret = seed_key(&store, &["data"]).await;
    let url = start_proxy(
        HashMap::new(),
        store,
        Some("admin-secret".into()),
        default_limits(),
    )
    .await;
    assert_eq!(
        http()
            .get(format!("{url}/admin/keys"))
            .header("authorization", format!("Bearer {data_secret}"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

// --- validation: caps + allowlist + catalog (M4.3) -------------------------------

#[tokio::test]
async fn caps_reject_max_tokens() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let limits = RequestLimits {
        max_output_tokens: 100,
        ..default_limits()
    };
    let url = start_proxy(HashMap::new(), store, None, limits).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "max_tokens": 99999, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn caps_reject_too_many_input_items() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let limits = RequestLimits {
        max_input_items: 2,
        ..default_limits()
    };
    let url = start_proxy(HashMap::new(), store, None, limits).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [
            {"role": "user", "content": "a"},
            {"role": "user", "content": "b"},
            {"role": "user", "content": "c"}
        ]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn caps_reject_too_many_tools() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let limits = RequestLimits {
        max_tools: 1,
        ..default_limits()
    };
    let url = start_proxy(HashMap::new(), store, None, limits).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(
            &json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "tools": [
                {"type": "function", "function": {"name": "a", "parameters": {}}},
                {"type": "function", "function": {"name": "b", "parameters": {}}}
            ]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn allowlist_rejects_unlisted_model() {
    let store = mem_store().await;
    let secret = seed_key_with(&store, &["data"], Some(vec!["gpt-4o"]), None).await;
    seed_route(&store, "claude", "anthropic", "claude-sonnet-4-6", vec![]).await;
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "claude", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn allowlist_allows_listed_model() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key_with(&store, &["data"], Some(vec!["gpt-4o"]), None).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn disabled_model_in_catalog_is_rejected() {
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o".into(),
            context_window: None,
            max_output: None,
            price_in: None,
            price_out: None,
            price_cache_read: None,
            enabled: false,
        })
        .await
        .unwrap();
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn db_route_tenant_scoped_overrides_global() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg_1", "model": "claude", "content": [{"type": "text", "text": "tenant hit"}],
            "stop_reason": "end_turn", "usage": {"input_tokens": 1, "output_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Anthropic,
        client_for(ProviderId::Anthropic, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let tenant = store
        .find_by_hash(&unillm_storage::hash_secret(&secret, PEPPER))
        .await
        .unwrap()
        .unwrap()
        .tenant_id;
    // Global default → OpenAI; tenant override → Anthropic.
    seed_route(&store, "fast", "openai", "gpt-4o-mini", vec![]).await;
    store
        .upsert_route(NewRoute {
            alias: "fast".into(),
            tenant_id: Some(tenant),
            provider: "anthropic".into(),
            native_model: "claude".into(),
            fallback: vec![],
            priority: 0,
            enabled: true,
        })
        .await
        .unwrap();
    let url = start_proxy(clients, store, None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/messages"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "fast", "max_tokens": 10, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["content"][0]["text"], "tenant hit");
}

// --- data plane (authenticated, DB routes) ---------------------------------------

#[tokio::test]
async fn cc_inbound_to_openai() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "hello");
}

#[tokio::test]
async fn anthropic_inbound_openai_backend_cross_dialect() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi from gpt"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("claude-sonnet-4-6", "openai", "gpt-4o")]).await;

    let resp = http()
        .post(format!("{url}/v1/messages"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "claude-sonnet-4-6", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["content"][0]["text"], "hi from gpt");
}

#[tokio::test]
async fn fallback_on_500() {
    let primary = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(500).set_body_json(json!({"error": {"message": "boom"}})),
        )
        .mount(&primary)
        .await;
    let fallback = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c2", "model": "deepseek-chat", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "fallback ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        })))
        .mount(&fallback)
        .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(
        &store,
        "m",
        "openai",
        "gpt-4o",
        vec![FallbackTarget {
            provider: "deepseek".into(),
            native_model: "deepseek-chat".into(),
        }],
    )
    .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, primary.uri()),
    );
    clients.insert(
        ProviderId::Deepseek,
        client_for(ProviderId::Deepseek, fallback.uri()),
    );
    let url = start_proxy(clients, store, None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "fallback ok");
}

#[tokio::test]
async fn unknown_alias_is_not_found() {
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, "http://127.0.0.1:1".into()),
    );
    let (url, secret) = authed_proxy(clients, &[]).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "nope", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

// --- streaming (DB routes, authenticated) ----------------------------------------

#[tokio::test]
async fn stream_cc_inbound_to_cc_backend() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(
        resp.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"content\":\"Hel\""));
    assert!(body.ends_with("data: [DONE]\n\n"));
}

#[tokio::test]
async fn stream_anthropic_inbound_cc_backend_cross_dialect() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("claude", "openai", "gpt-4o")]).await;

    let resp = http()
        .post(format!("{url}/v1/messages"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "claude", "max_tokens": 100, "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("event: message_start"));
    assert!(body.contains("event: message_stop"));
}

#[tokio::test]
async fn stream_cc_inbound_anthropic_backend_cross_dialect() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/messages", ANTHROPIC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Anthropic,
        client_for(ProviderId::Anthropic, upstream.uri()),
    );
    let (url, secret) =
        authed_proxy(clients, &[("gpt-4o", "anthropic", "claude-sonnet-4-6")]).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("chat.completion.chunk"));
    assert!(body.contains("data: [DONE]"));
}

#[tokio::test]
async fn stream_anthropic_inbound_passthrough() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/messages", ANTHROPIC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Anthropic,
        client_for(ProviderId::Anthropic, upstream.uri()),
    );
    let (url, secret) =
        authed_proxy(clients, &[("claude", "anthropic", "claude-sonnet-4-6")]).await;

    let resp = http()
        .post(format!("{url}/v1/messages"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "claude", "max_tokens": 100, "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    let message_start = body.split("\n\n").next().unwrap();
    assert!(message_start.contains("event: message_start"));
    assert!(message_start.contains("\"input_tokens\":10"));
    assert!(body.contains("event: message_stop"));
}

#[tokio::test]
async fn stream_falls_back_on_primary_500() {
    let primary = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(500).set_body_json(json!({"error": {"message": "boom"}})),
        )
        .mount(&primary)
        .await;
    let fallback = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "data: {\"id\":\"c2\",\"model\":\"deepseek-chat\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"fallback ok\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"c2\",\"model\":\"deepseek-chat\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ).as_bytes(),
            "text/event-stream",
        ))
        .mount(&fallback)
        .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(
        &store,
        "m",
        "openai",
        "gpt-4o",
        vec![FallbackTarget {
            provider: "deepseek".into(),
            native_model: "deepseek-chat".into(),
        }],
    )
    .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, primary.uri()),
    );
    clients.insert(
        ProviderId::Deepseek,
        client_for(ProviderId::Deepseek, fallback.uri()),
    );
    let url = start_proxy(clients, store, None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(
            &json!({"model": "m", "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"content\":\"fallback ok\""));
    assert!(body.contains("data: [DONE]"));
}

#[tokio::test]
async fn stream_canonical_inbound_emits_canonical_events() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;

    let resp = http()
        .post(format!("{url}/unillm/v1/responses"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "input": [{"type": "message", "role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"type\":\"created\""));
    assert!(body.contains("\"type\":\"completed\""));
}

#[tokio::test]
async fn stream_routes_every_cc_dialect_provider() {
    for provider in [ProviderId::Deepseek, ProviderId::Openrouter] {
        let upstream = MockServer::start().await;
        mount_sse(&upstream, "/chat/completions", CC_SSE).await;
        let mut clients = HashMap::new();
        clients.insert(provider, client_for(provider, upstream.uri()));
        let prov = match provider {
            ProviderId::Deepseek => "deepseek",
            ProviderId::Openrouter => "openrouter",
            _ => unreachable!(),
        };
        let (url, secret) = authed_proxy(clients, &[("m", prov, "cc-model")]).await;

        let resp = http()
            .post(format!("{url}/v1/chat/completions"))
            .header("authorization", format!("Bearer {secret}"))
            .json(&json!({"model": "m", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "{provider:?}: expected 200");
        let body = resp.text().await.unwrap();
        assert!(
            body.contains("data: [DONE]"),
            "{provider:?}: missing [DONE]"
        );
    }
}

// --- rate limiting & concurrency (M4.4) ------------------------------------------

#[tokio::test]
async fn rpm_third_request_is_429_with_retry_after() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key_rl(&store, Some(2), None, None).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    let req = || {
        http()
            .post(format!("{url}/v1/chat/completions"))
            .header("authorization", format!("Bearer {secret}"))
            .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
    };
    assert_eq!(req().send().await.unwrap().status(), 200);
    assert_eq!(req().send().await.unwrap().status(), 200);
    let third = req().send().await.unwrap();
    assert_eq!(third.status(), 429);
    assert!(third.headers().contains_key("retry-after"));
}

#[tokio::test]
async fn concurrency_one_blocks_second_parallel() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(std::time::Duration::from_millis(300))
                .set_body_json(json!({
                    "id": "c1", "model": "gpt-4o", "object": "chat.completion",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 1}
                })),
        )
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key_rl(&store, None, Some(1), None).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    let body = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
    let hdr = format!("Bearer {secret}");
    // Two simultaneous in-flight requests against a concurrency-1 key: one wins (200), one is
    // denied (429). The 300ms upstream delay keeps the winner's slot held while the loser acquires.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send();
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send();
    let (r1, r2) = tokio::join!(r1, r2);
    let codes = [r1.unwrap().status().as_u16(), r2.unwrap().status().as_u16()];
    assert!(codes.contains(&429), "expected one 429, got {codes:?}");
    assert!(codes.contains(&200), "expected one 200, got {codes:?}");
}

#[tokio::test]
async fn budget_exhausts_then_429() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 80, "completion_tokens": 10}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    // budget=100; one request reconciles 90 actual tokens, exhausting it for the next.
    let secret = seed_key_rl(&store, None, None, Some(100)).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    // max_tokens=4 keeps the pre-call estimate (~prompt + 4) under the budget so the first is admitted.
    let body = json!({"model": "gpt-4o", "max_tokens": 4, "messages": [{"role": "user", "content": "hi"}]});
    let hdr = format!("Bearer {secret}");
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 429);
}

#[tokio::test]
async fn stream_slot_released_after_completion() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key_rl(&store, None, Some(1), None).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    let body =
        json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]});
    let hdr = format!("Bearer {secret}");
    // First stream: drain the body so the ReleaseGuard drops and the concurrency slot releases.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await.unwrap();
    // Second stream: the slot was freed, so this is admitted (200), not 429.
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
}

// --- M4.5 logging -------------------------------------------------------------

/// Regression (M5 review): an early-return error path after rate-limit acquire must release the
/// concurrency slot. With concurrency=1, a leaked slot would lock the key out after one error —
/// the second request here would be 429 instead of 404.
#[tokio::test]
async fn concurrency_slot_released_on_error_path() {
    let store = mem_store().await;
    let secret = seed_key_rl(&store, None, Some(1), None).await; // concurrency = 1
    // No route seeded → "nope" is an unknown alias → 404 after acquiring the slot.
    let url = start_proxy(HashMap::new(), store, None, default_limits()).await;
    let hdr = format!("Bearer {secret}");
    let body = json!({"model": "nope", "messages": []});

    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 404);

    // If the 404 leaked the slot, this acquire sees in_flight=1 → 429. After the fix it's 404 again.
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(
        r2.status(),
        404,
        "concurrency slot leaked on the error path"
    );
}

/// Poll until at least one request log exists (the write is fire-and-forget).
async fn await_log(store: &SqliteStore) -> Vec<RequestLog> {
    for _ in 0..100 {
        let logs = store.list_logs(None, None, 10).await.unwrap();
        if !logs.is_empty() {
            return logs;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("no request log written within ~1s");
}

#[tokio::test]
async fn data_plane_logs_request_and_usage() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    // Priced model so the logger computes a cost from the catalog.
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o".into(),
            context_window: None,
            max_output: None,
            price_in: Some(2.0),
            price_out: Some(6.0),
            price_cache_read: None,
            enabled: true,
        })
        .await
        .unwrap();
    // Keep a store handle for assertions (the proxy gets a clone of the same pool).
    let url = start_proxy(clients, store.clone(), None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let logs = await_log(&store).await;
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.status, 200);
    assert_eq!(log.provider, "openai");
    assert_eq!(log.model, "gpt-4o");
    assert_eq!(log.inbound_format, "openai_chat");
    assert_eq!(log.outbound_format, "openai_chat");
    assert!(!log.cached);
    assert!(log.latency_ms.is_some());

    // Usage + cost: input 10 × $2/1M + output 5 × $6/1M = $0.00005.
    let usage = store
        .usage_summary(None, None, None, None, None)
        .await
        .unwrap();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].requests, 1);
    assert_eq!(usage[0].input_tokens, 10);
    assert_eq!(usage[0].output_tokens, 5);
    let cost = usage[0].cost_usd.expect("cost computed from catalog");
    assert!((cost - 0.00005).abs() < 1e-9, "cost was {cost}");
}

#[tokio::test]
async fn stream_logs_request_at_completion() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store.clone(), None, default_limits()).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // Drain the body: the generator runs to completion, which fires the log write.
    let _ = resp.text().await.unwrap();

    let logs = await_log(&store).await;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].status, 200);
    assert_eq!(logs[0].provider, "openai");
}

// --- M4.5 admin REST ----------------------------------------------------------

const ADMIN: &str = "admin-secret";

fn admin_hdr() -> reqwest::header::HeaderValue {
    reqwest::header::HeaderValue::from_str(&format!("Bearer {ADMIN}")).unwrap()
}

#[tokio::test]
async fn admin_requires_token() {
    let url = start_proxy(
        HashMap::new(),
        mem_store().await,
        Some(ADMIN.into()),
        default_limits(),
    )
    .await;
    // No token → 401.
    let r = http()
        .get(format!("{url}/admin/keys"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    // Wrong token → 401.
    let r = http()
        .get(format!("{url}/admin/keys"))
        .header("authorization", "Bearer wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    // Correct token → 200 (empty list).
    let r = http()
        .get(format!("{url}/admin/keys"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

/// Gate (§M4.5): create a key via admin → call the data plane → request logged + usage recorded →
/// `/admin/usage` and `/admin/logs` return the row.
#[tokio::test]
async fn admin_end_to_end_create_call_usage() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );

    let store = mem_store().await;
    let url = start_proxy(clients, store.clone(), Some(ADMIN.into()), default_limits()).await;
    let tenant = Uuid::new_v4();

    // Seed a route via admin.
    let r = http()
        .post(format!("{url}/admin/routes"))
        .header("authorization", admin_hdr())
        .json(&json!({"alias": "gpt-4o", "provider": "openai", "native_model": "gpt-4o"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // Create a key via admin; capture the one-time secret.
    let r = http()
        .post(format!("{url}/admin/keys"))
        .header("authorization", admin_hdr())
        .json(&json!({"tenant_id": tenant, "scopes": ["data"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let key: Value = r.json().await.unwrap();
    let secret = key["key"].as_str().unwrap().to_string();
    assert!(!secret.is_empty());

    // Use it on the data plane.
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    await_log(&store).await; // wait for the fire-and-forget write

    // /admin/usage returns the aggregated row.
    let r = http()
        .get(format!("{url}/admin/usage"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let buckets: Vec<Value> = r.json().await.unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0]["requests"], 1);
    assert_eq!(buckets[0]["input_tokens"], 7);
    assert_eq!(buckets[0]["output_tokens"], 3);

    // /admin/logs returns the request row.
    let r = http()
        .get(format!("{url}/admin/logs"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let logs: Vec<Value> = r.json().await.unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["status"], 200);
    assert_eq!(logs[0]["model"], "gpt-4o");
}

#[tokio::test]
async fn admin_keys_crud() {
    let store = mem_store().await;
    let url = start_proxy(
        HashMap::new(),
        store.clone(),
        Some(ADMIN.into()),
        default_limits(),
    )
    .await;
    let tenant = Uuid::new_v4();

    let r = http()
        .post(format!("{url}/admin/keys"))
        .header("authorization", admin_hdr())
        .json(&json!({"tenant_id": tenant, "scopes": ["data"], "rpm": 10}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let key: Value = r.json().await.unwrap();
    let id = Uuid::parse_str(key["id"].as_str().unwrap()).unwrap();

    let r = http()
        .get(format!("{url}/admin/keys"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["rpm"], 10);
    assert!(list[0]["key"].is_null()); // secret never returned on list

    // PATCH updates scopes.
    let r = http()
        .patch(format!("{url}/admin/keys/{id}"))
        .header("authorization", admin_hdr())
        .json(&json!({"scopes": ["data", "read-usage"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let updated: Value = r.json().await.unwrap();
    assert!(
        updated["scopes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s == "read-usage")
    );

    // DELETE revokes (sets revoked_at).
    let r = http()
        .delete(format!("{url}/admin/keys/{id}"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    let r = http()
        .get(format!("{url}/admin/keys"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert!(list[0]["revoked_at"].is_string());
}

#[tokio::test]
async fn admin_models_crud() {
    let store = mem_store().await;
    let url = start_proxy(
        HashMap::new(),
        store.clone(),
        Some(ADMIN.into()),
        default_limits(),
    )
    .await;

    let r = http()
        .post(format!("{url}/admin/models"))
        .header("authorization", admin_hdr())
        .json(&json!({"provider": "openai", "native_model": "gpt-test", "display_name": "Test", "price_in": 1.0, "price_out": 2.0}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    let r = http()
        .get(format!("{url}/admin/models"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert_eq!(list.len(), 1);

    let r = http()
        .delete(format!("{url}/admin/models/openai/gpt-test"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    let r = http()
        .get(format!("{url}/admin/models"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert!(list.is_empty());
}

#[tokio::test]
async fn admin_routes_crud() {
    let store = mem_store().await;
    let url = start_proxy(
        HashMap::new(),
        store.clone(),
        Some(ADMIN.into()),
        default_limits(),
    )
    .await;

    let r = http()
        .post(format!("{url}/admin/routes"))
        .header("authorization", admin_hdr())
        .json(&json!({"alias": "gpt-4o", "provider": "openai", "native_model": "gpt-4o"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    let r = http()
        .get(format!("{url}/admin/routes"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert_eq!(list.len(), 1);

    let r = http()
        .delete(format!("{url}/admin/routes/gpt-4o"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    let r = http()
        .get(format!("{url}/admin/routes"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let list: Vec<Value> = r.json().await.unwrap();
    assert!(list.is_empty());
}

// --- M5.1 response cache -------------------------------------------------------

/// Mount a deterministic CC completion mock that allows at most `n` upstream calls.
async fn mount_cc_completion(server: &MockServer, n: u64) {
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "cached!"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 1}
        })))
        .expect(n)
        .mount(server)
        .await;
}

/// Poll until at least one request log with `cached = true` exists.
async fn await_cached_log(store: &SqliteStore) {
    for _ in 0..100 {
        let logs = store.list_logs(None, None, 20).await.unwrap();
        if logs.iter().any(|l| l.cached) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("no cached request log written within ~1s");
}

#[tokio::test]
async fn cache_hit_short_circuits_with_header() {
    let upstream = MockServer::start().await;
    mount_cc_completion(&upstream, 1).await; // only the miss may reach upstream
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url =
        start_proxy_with_cache(clients, store.clone(), None, default_limits(), cache_on()).await;

    let body = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
    let hdr = format!("Bearer {secret}");

    // First call: miss, populates the cache.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(r1.headers().get("x-unillm-cache").unwrap(), "MISS");

    // Second identical call: hit, no upstream contact, same body.
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(r2.headers().get("x-unillm-cache").unwrap(), "HIT");
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["choices"][0]["message"]["content"], "cached!");

    await_cached_log(&store).await; // the hit is logged with cached = true
}

#[tokio::test]
async fn cache_key_is_scoped_to_virtual_key() {
    let upstream = MockServer::start().await;
    mount_cc_completion(&upstream, 2).await; // key A miss + key B miss; key A's 2nd is a hit
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret_a = seed_key(&store, &["data"]).await;
    let secret_b = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_with_cache(clients, store, None, default_limits(), cache_on()).await;

    let body = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});

    // Key A: miss.
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret_a}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers().get("x-unillm-cache").unwrap(), "MISS");

    // Key B: same body, different key → NOT a hit (scope isolation, no cross-key leakage).
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret_b}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers().get("x-unillm-cache").unwrap(), "MISS");

    // Key A again: now a hit.
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret_a}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers().get("x-unillm-cache").unwrap(), "HIT");
}

#[tokio::test]
async fn cache_invalidate_flushes_entries() {
    let upstream = MockServer::start().await;
    // miss, then a second miss after invalidation (the hit between them does not call upstream).
    mount_cc_completion(&upstream, 2).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_with_cache(
        clients,
        store,
        Some(ADMIN.into()),
        default_limits(),
        cache_on(),
    )
    .await;

    let body = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
    let hdr = format!("Bearer {secret}");

    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.headers().get("x-unillm-cache").unwrap(), "MISS");
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.headers().get("x-unillm-cache").unwrap(), "HIT");

    // Flush the cache via the admin endpoint.
    let r = http()
        .post(format!("{url}/admin/cache/invalidate"))
        .header("authorization", admin_hdr())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let inv: Value = r.json().await.unwrap();
    assert!(inv["invalidated"].as_u64().unwrap() >= 1);

    // Next request is a miss again.
    let r3 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r3.headers().get("x-unillm-cache").unwrap(), "MISS");
}

#[tokio::test]
async fn stream_bypasses_cache() {
    let upstream = MockServer::start().await;
    mount_sse(&upstream, "/chat/completions", CC_SSE).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_with_cache(clients, store, None, default_limits(), cache_on()).await;

    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    // Streams never touch the cache → no X-Unillm-Cache header.
    assert!(r.headers().get("x-unillm-cache").is_none());
    let _ = r.text().await.unwrap();
}

// --- M5.2 metrics --------------------------------------------------------------

#[tokio::test]
async fn metrics_endpoint_counts_requests() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, None, default_limits()).await;

    // Before any request, /metrics is already valid Prometheus exposition.
    let m0 = http().get(format!("{url}/metrics")).send().await.unwrap();
    assert_eq!(m0.status(), 200);
    assert!(
        m0.text()
            .await
            .unwrap()
            .contains("# TYPE unillm_requests_total counter")
    );

    // Make one data-plane request (cache disabled → cache outcome "none").
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // /metrics now reflects the request, its tokens, and a latency observation.
    let body = http()
        .get(format!("{url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains(
        "unillm_requests_total{provider=\"openai\",model=\"gpt-4o\",status=\"200\",cache=\"none\"} 1"
    ));
    assert!(
        body.contains(
            "unillm_tokens_total{provider=\"openai\",model=\"gpt-4o\",kind=\"input\"} 10"
        )
    );
    assert!(
        body.contains(
            "unillm_request_duration_seconds_count{provider=\"openai\",model=\"gpt-4o\"} 1"
        )
    );
}

// --- M5.3 OpenAPI --------------------------------------------------------------

#[tokio::test]
async fn openapi_and_docs_are_served() {
    let url = start_proxy(HashMap::new(), mem_store().await, None, default_limits()).await;

    let r = http()
        .get(format!("{url}/openapi.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let spec: Value = r.json().await.unwrap();
    assert_eq!(spec["openapi"], "3.0.3");
    assert!(
        spec["paths"]
            .as_object()
            .unwrap()
            .contains_key("/admin/keys")
    );

    let r = http().get(format!("{url}/docs")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(
        r.text()
            .await
            .unwrap()
            .contains("data-url=\"/openapi.json\"")
    );
}

// --- combination / 1.0-readiness coverage --------------------------------------

#[tokio::test]
async fn cache_replays_tool_call_on_hit() {
    // A tool-call response must round-trip through the cache intact.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{\"q\":\"sf\"}"}}
            ]}, "finish_reason": "tool_calls"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1}
        })))
        .expect(1)
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_with_cache(clients, store, None, default_limits(), cache_on()).await;
    let body = json!({"model":"gpt-4o","messages":[{"role":"user","content":"weather?"}],
        "tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}]});
    let hdr = format!("Bearer {secret}");
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.headers().get("x-unillm-cache").unwrap(), "MISS");
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.headers().get("x-unillm-cache").unwrap(), "HIT");
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(
        b2["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "get_weather"
    );
}

#[tokio::test]
async fn fallback_logs_answering_target() {
    // Primary 500 → fallback answers; the request log must record the FALLBACK provider/model.
    let primary = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(500).set_body_json(json!({"error": {"message": "boom"}})),
        )
        .mount(&primary)
        .await;
    let fallback = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c", "model": "deepseek-chat", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
        })))
        .mount(&fallback)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, primary.uri()),
    );
    clients.insert(
        ProviderId::Deepseek,
        client_for(ProviderId::Deepseek, fallback.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(
        &store,
        "m",
        "openai",
        "gpt-4o",
        vec![FallbackTarget {
            provider: "deepseek".into(),
            native_model: "deepseek-chat".into(),
        }],
    )
    .await;
    let url = start_proxy(clients, store.clone(), None, default_limits()).await;
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"m","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let logs = await_log(&store).await;
    assert_eq!(logs[0].provider, "deepseek"); // the fallback answered, not the primary openai
    assert_eq!(logs[0].model, "deepseek-chat");
}

#[tokio::test]
async fn cache_hit_serves_requested_outbound_format() {
    // The cached value is canonical; a hit re-translates to whatever outbound format the client asks
    // for (proves cross-format caching — the key excludes outbound format by design).
    let upstream = MockServer::start().await;
    mount_cc_completion(&upstream, 1).await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_with_cache(clients, store, None, default_limits(), cache_on()).await;
    let body = json!({"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]});
    let hdr = format!("Bearer {secret}");
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.headers().get("x-unillm-cache").unwrap(), "MISS");
    // Hit, but request Anthropic outbound → the cached canonical response is re-translated.
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .header("x-unillm-response-format", "anthropic")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.headers().get("x-unillm-cache").unwrap(), "HIT");
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["type"], "message"); // Anthropic shape, not CC choices[]
    assert_eq!(b2["content"][0]["text"], "cached!");
}

#[tokio::test]
async fn usage_grouped_by_model() {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 4, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    // Two distinct models → two group_by=model buckets.
    seed_route(&store, "a", "openai", "gpt-4o", vec![]).await;
    seed_route(&store, "b", "openai", "gpt-4o-mini", vec![]).await;
    let url = start_proxy(clients, store.clone(), Some(ADMIN.into()), default_limits()).await;
    let hdr = format!("Bearer {secret}");
    for m in ["a", "b"] {
        http()
            .post(format!("{url}/v1/chat/completions"))
            .header("authorization", &hdr)
            .json(&json!({"model": m, "messages": [{"role": "user", "content": "hi"}]}))
            .send()
            .await
            .unwrap();
    }
    await_log(&store).await;
    let r = http()
        .get(format!("{url}/admin/usage?group_by=model"))
        .header("authorization", admin_hdr())
        .send()
        .await
        .unwrap();
    let buckets: Vec<Value> = r.json().await.unwrap();
    let models: Vec<String> = buckets
        .iter()
        .map(|b| b["key"].as_str().unwrap().to_string())
        .collect();
    assert!(models.contains(&"gpt-4o".to_string()));
    assert!(models.contains(&"gpt-4o-mini".to_string()));
}

// --- dialect matrix gaps + error paths (production-relevant) -------------------

#[tokio::test]
async fn anthropic_inbound_tool_use_cross_dialect() {
    // Anthropic-shaped tools → CC backend returns tool_calls → proxy re-translates to an Anthropic
    // `tool_use` content block. Exercises the full tool round-trip across dialects.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{\"q\":\"sf\"}"}}
            ]}, "finish_reason": "tool_calls"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("fast", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/v1/messages"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"fast","max_tokens":100,
            "messages":[{"role":"user","content":"weather in sf?"}],
            "tools":[{"name":"get_weather","description":"weather","input_schema":{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["stop_reason"], "tool_use");
    let block = &body["content"].as_array().unwrap()[0];
    assert_eq!(block["type"], "tool_use");
    assert_eq!(block["name"], "get_weather");
    assert_eq!(block["input"], json!({"q": "sf"}));
}

#[tokio::test]
async fn upstream_4xx_forwarded_not_retried() {
    // §10.7: an upstream 4xx (except 429) is forwarded to the client, not retried.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(json!({"error": {"message": "bad"}})),
        )
        .expect(1) // not retried → exactly one upstream call
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn upstream_unreachable_is_502() {
    // A connection failure (io) maps to 502 (`DESIGN.md` §15.1/§10.7).
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, "http://127.0.0.1:1".into()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502);
}

#[tokio::test]
async fn canonical_inbound_non_stream() {
    // /unillm/v1/responses (canonical) → CC backend → canonical Response egress.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/unillm/v1/responses"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"gpt-4o","input":[{"type":"message","role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"][0]["type"], "message");
    assert_eq!(body["output"][0]["role"], "assistant");
    assert_eq!(body["output"][0]["content"], "hello");
    assert_eq!(body["stop_reason"], "end_turn");
    assert_eq!(body["usage"]["input_tokens"], 3);
}

#[tokio::test]
async fn multi_turn_tool_loop_translates_history() {
    // §8: a prior assistant tool_call + its output must be translated into the CC `tool_calls` +
    // `tool` messages for the next turn. The mock only matches when those fragments are present.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(body_string_contains("\"role\":\"tool\""))
        .and(body_string_contains("\"tool_calls\""))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "c1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "sunny"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 1}
        })))
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/unillm/v1/responses"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"gpt-4o","input":[
            {"type":"message","role":"user","content":"weather in sf?"},
            {"type":"function_call","id":"call_1","name":"get_weather","arguments":"{\"q\":\"sf\"}"},
            {"type":"function_call_output","call_id":"call_1","output":"sunny"}
        ]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"][0]["content"], "sunny");
}

#[tokio::test]
async fn stream_reasoning_surfaces_in_sse() {
    // A reasoning model's stream (`reasoning_content` then `content`) is re-emitted on the CC
    // outbound as `delta.reasoning_content` before the answer deltas.
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(REASONING_SSE.as_bytes(), "text/event-stream"),
        )
        .mount(&upstream)
        .await;
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let (url, secret) = authed_proxy(clients, &[("gpt-4o", "openai", "gpt-4o")]).await;
    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"think then answer"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"reasoning_content\":\"想"));
    assert!(body.contains("\"content\":\"答案"));
    assert!(body.ends_with("data: [DONE]\n\n"));
}

#[tokio::test]
async fn request_id_is_echoed_and_accepted() {
    // §17: an inbound X-Unillm-Request-Id is preserved; without one, a fresh id is echoed back.
    let (url, secret) = authed_proxy(HashMap::new(), &[]).await;
    let hdr = format!("Bearer {secret}");
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&json!({"model":"nope","messages":[]})) // 404 (no route) — still echoes the id
        .send()
        .await
        .unwrap();
    let echoed = r
        .headers()
        .get("x-unillm-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        !echoed.is_empty(),
        "a request id should be generated and echoed"
    );

    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .header("x-unillm-request-id", "client-req-123")
        .json(&json!({"model":"nope","messages":[]}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r.headers().get("x-unillm-request-id").unwrap(),
        "client-req-123"
    );
}

#[tokio::test]
async fn malformed_json_body_is_400() {
    // A client-side malformed body is a 400 invalid_request, not a 500.
    let (url, secret) = authed_proxy(HashMap::new(), &[]).await;
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .header("content-type", "application/json")
        .body("{not valid json")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
}

#[tokio::test]
async fn cache_hit_respects_disabled_model() {
    // A model disabled in the catalog after the miss must not be served from cache.
    let upstream = MockServer::start().await;
    mount_cc_completion(&upstream, 1).await; // only the miss reaches upstream
    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o".into(),
            context_window: None,
            max_output: None,
            price_in: None,
            price_out: None,
            price_cache_read: None,
            enabled: true,
        })
        .await
        .unwrap();
    let url =
        start_proxy_with_cache(clients, store.clone(), None, default_limits(), cache_on()).await;
    let body = json!({"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]});
    let hdr = format!("Bearer {secret}");
    // Miss → cached.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.headers().get("x-unillm-cache").unwrap(), "MISS");
    // Disable the model in the catalog.
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o".into(),
            context_window: None,
            max_output: None,
            price_in: None,
            price_out: None,
            price_cache_read: None,
            enabled: false,
        })
        .await
        .unwrap();
    // Second request: should be 400 (model disabled), NOT a cache HIT serving the old response.
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", &hdr)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(
        r2.status(),
        400,
        "disabled model should not be served from cache"
    );
}

// =============================================================================
// Multi-key provider pool (Bifrost-inspired) + Proto/gRPC plugins (agentgateway-inspired)
// =============================================================================

async fn start_proxy_full(
    providers: Arc<ProviderRegistry>,
    plugin_manager: Arc<PluginManager>,
    store: Arc<SqliteStore>,
    admin_token: Option<String>,
) -> String {
    let stores = Stores {
        keys: store.clone(),
        routes: store.clone(),
        models: store.clone(),
        logs: store.clone(),
        providers_store: store.clone(),
        provider_keys: store.clone(),
        plugins: store.clone(),
        rate_limiter: Arc::new(InMemoryRateLimiter::new()),
        cache: Arc::new(InMemoryCache::new()),
    };
    let app = build_app(AppState::with_providers_and_plugins(
        providers,
        plugin_manager,
        stores,
        PEPPER.into(),
        admin_token,
        default_limits(),
        CacheConfig::disabled(),
        Arc::new(Metrics::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn cc_ok_body(text: &str) -> Value {
    json!({
        "id": "chatcmpl-pool",
        "object": "chat.completion",
        "model": "gpt-4o",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": text },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 5, "completion_tokens": 3 }
    })
}

fn pool_key(
    id: &str,
    name: &str,
    provider: ProviderId,
    secret: &str,
    base_url: &str,
    weight: f64,
) -> ProviderKeySpec {
    ProviderKeySpec {
        id: id.into(),
        name: name.into(),
        provider_name: unillm_proxy::provider_pool::provider_snake(provider).to_string(),
        provider,
        api_key: secret.into(),
        base_url: Some(base_url.into()),
        models: vec![],
        weight,
        extra_headers: HashMap::new(),
        enabled: true,
        source: "test".into(),
    }
}

#[tokio::test]
async fn multi_key_429_rotates_and_cools_down_failing_key() {
    let server = MockServer::start().await;
    // key-1 always returns 429 with Retry-After: 60
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer sk-key-1",
        ))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "60")
                .set_body_json(json!({"error": {"message": "rate limited"}})),
        )
        .mount(&server)
        .await;
    // key-2 succeeds
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer sk-key-2",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("from-key-2")))
        .mount(&server)
        .await;

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig {
        rate_limit_cooldown: std::time::Duration::from_secs(60),
        max_transient_retries: 0,
        ..CooldownConfig::default()
    }));
    // key-1 has much higher weight so it's likely picked first; key-2 is backup (weight 0.0!)
    providers
        .upsert_key(pool_key(
            "k1",
            "primary",
            ProviderId::Openai,
            "sk-key-1",
            &server.uri(),
            1.0,
        ))
        .await
        .unwrap();
    providers
        .upsert_key(pool_key(
            "k2",
            "backup",
            ProviderId::Openai,
            "sk-key-2",
            &server.uri(),
            0.0,
        ))
        .await
        .unwrap();

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(
        providers.clone(),
        Arc::new(PluginManager::new()),
        store,
        Some("adm".into()),
    )
    .await;

    // First call hits k1 (429), immediately rotates to zero-weight backup k2 (200).
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["choices"][0]["message"]["content"], "from-key-2");

    // Verify k1 circuit is now open with cooldown remaining.
    let health = providers.list_health(Some("openai")).await;
    let k1h = health.iter().find(|h| h.id == "k1").unwrap();
    assert_eq!(k1h.circuit_state, "open");
    assert!(k1h.cooldown_remaining_secs.is_some());

    // Second call skips cooled-down k1 entirely (still only 1 request hit k1).
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi2"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);

    let received = server.received_requests().await.unwrap();
    let k1_hits = received
        .iter()
        .filter(|req| {
            req.headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                == Some("Bearer sk-key-1")
        })
        .count();
    let k2_hits = received
        .iter()
        .filter(|req| {
            req.headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                == Some("Bearer sk-key-2")
        })
        .count();
    assert_eq!(
        k1_hits, 1,
        "cooled-down key must not be retried on second request"
    );
    assert_eq!(k2_hits, 2);

    // Reset health via admin API.
    let rst = http()
        .post(format!("{url}/admin/provider-keys/k1/reset-health"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap();
    assert_eq!(rst.status(), 200);
    let health2 = providers.list_health(Some("openai")).await;
    assert_eq!(
        health2.iter().find(|h| h.id == "k1").unwrap().circuit_state,
        "closed"
    );
}

#[tokio::test]
async fn multi_key_weighted_distribution_uses_multiple_keys() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("ok")))
        .mount(&server)
        .await;

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "k1",
            "a",
            ProviderId::Openai,
            "sk-pool-a",
            &server.uri(),
            0.5,
        ))
        .await
        .unwrap();
    providers
        .upsert_key(pool_key(
            "k2",
            "b",
            ProviderId::Openai,
            "sk-pool-b",
            &server.uri(),
            0.5,
        ))
        .await
        .unwrap();

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(providers, Arc::new(PluginManager::new()), store, None).await;

    for i in 0..20 {
        let r = http()
            .post(format!("{url}/v1/chat/completions"))
            .header("authorization", format!("Bearer {secret}"))
            .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": format!("m{i}")}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    let received = server.received_requests().await.unwrap();
    let a_hits = received
        .iter()
        .filter(|req| {
            req.headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                == Some("Bearer sk-pool-a")
        })
        .count();
    let b_hits = received
        .iter()
        .filter(|req| {
            req.headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                == Some("Bearer sk-pool-b")
        })
        .count();
    assert!(
        a_hits > 0 && b_hits > 0,
        "expected both keys to receive traffic: a={a_hits}, b={b_hits}"
    );
}

#[tokio::test]
async fn multi_key_stream_failover_rotates_on_429() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header("authorization", "Bearer sk-s1"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({"error": {"message": "rl"}})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header("authorization", "Bearer sk-s2"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(CC_SSE.as_bytes(), "text/event-stream"),
        )
        .mount(&server)
        .await;

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "s1",
            "bad",
            ProviderId::Openai,
            "sk-s1",
            &server.uri(),
            1.0,
        ))
        .await
        .unwrap();
    providers
        .upsert_key(pool_key(
            "s2",
            "good",
            ProviderId::Openai,
            "sk-s2",
            &server.uri(),
            0.0,
        ))
        .await
        .unwrap();

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(providers, Arc::new(PluginManager::new()), store, None).await;

    let resp = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("Hel") && body.contains("lo"),
        "unexpected SSE body: {body}"
    );
}

#[tokio::test]
async fn multi_key_all_exhausted_falls_back_to_next_provider() {
    let openai_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(json!({"error": {"message": "bad key"}})),
        )
        .mount(&openai_srv)
        .await;
    let anthropic_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg_fb",
            "model": "claude-sonnet-4-6",
            "content": [{"type": "text", "text": "from-anthropic"}],
            "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 3}
        })))
        .mount(&anthropic_srv)
        .await;

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "oa1",
            "oa",
            ProviderId::Openai,
            "sk-bad",
            &openai_srv.uri(),
            1.0,
        ))
        .await
        .unwrap();
    providers
        .upsert_key(pool_key(
            "an1",
            "an",
            ProviderId::Anthropic,
            "sk-good",
            &anthropic_srv.uri(),
            1.0,
        ))
        .await
        .unwrap();

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(
        &store,
        "smart",
        "openai",
        "gpt-4o",
        vec![FallbackTarget {
            provider: "anthropic".into(),
            native_model: "claude-sonnet-4-6".into(),
        }],
    )
    .await;
    let url = start_proxy_full(providers, Arc::new(PluginManager::new()), store, None).await;

    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "smart", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let b: Value = r.json().await.unwrap();
    assert_eq!(b["choices"][0]["message"]["content"], "from-anthropic");
}

#[tokio::test]
async fn admin_provider_keys_crud_masks_secret_and_hot_reloads() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer sk-hot-secret-9999",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("hot-ok")))
        .mount(&server)
        .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(
        Arc::new(ProviderRegistry::default()),
        Arc::new(PluginManager::new()),
        store,
        Some("adm".into()),
    )
    .await;

    // Create provider key via admin API.
    let create = http()
        .post(format!("{url}/admin/provider-keys"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "provider": "openai",
            "name": "hot-key",
            "api_key": "sk-hot-secret-9999",
            "base_url": server.uri(),
            "weight": 1.0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), 201);
    let created: Value = create.json().await.unwrap();
    let created_str = created.to_string();
    assert!(
        !created_str.contains("sk-hot-secret-9999"),
        "secret must be masked"
    );
    assert_eq!(created["key_masked"], "sk-h...9999");
    let pk_id = created["id"].as_str().unwrap().to_string();

    // Immediately callable on data plane (hot-reloaded).
    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // Invalid weight rejected with 400.
    let bad = http()
        .post(format!("{url}/admin/provider-keys"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "provider": "openai",
            "name": "neg",
            "api_key": "sk-x",
            "weight": -1.0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);

    // Delete removes it from pool.
    let del = http()
        .delete(format!("{url}/admin/provider-keys/{pk_id}"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 204);
}

struct ProxyTestGrpcPlugin;

#[tonic::async_trait]
impl pb::plugin_service_server::PluginService for ProxyTestGrpcPlugin {
    type OnStreamEventStream =
        futures::stream::BoxStream<'static, Result<pb::StreamHookDecision, tonic::Status>>;

    async fn get_metadata(
        &self,
        _req: tonic::Request<pb::PluginMetadataRequest>,
    ) -> Result<tonic::Response<pb::PluginMetadataResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::PluginMetadataResponse {
            name: "proxy-test".into(),
            version: "0.1.0".into(),
            description: "integration test plugin".into(),
            supported_hooks: vec![
                pb::HookPhase::OnRequest as i32,
                pb::HookPhase::OnResponse as i32,
                pb::HookPhase::OnStreamEvent as i32,
            ],
        }))
    }

    async fn on_request(
        &self,
        req: tonic::Request<pb::RequestHookInput>,
    ) -> Result<tonic::Response<pb::RequestHookDecision>, tonic::Status> {
        let input = req.into_inner();
        let text = input
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        if text.contains("BLOCK_ME") {
            return Ok(tonic::Response::new(pb::RequestHookDecision {
                action: Some(pb::request_hook_decision::Action::Reject(
                    pb::RejectAction {
                        status_code: 403,
                        error_kind: "guardrail_blocked".into(),
                        message: "blocked by proto plugin".into(),
                        response_headers: HashMap::from([("x-plugin-blocked".into(), "1".into())]),
                    },
                )),
            }));
        }
        if text.contains("IMMEDIATE_ME") {
            let canned = unillm_core::Response {
                id: "imm-proxy".into(),
                model: input.model,
                provider: ProviderId::Openai,
                output: vec![unillm_core::Item::Message {
                    role: unillm_core::Role::Assistant,
                    content: unillm_core::Content::Text("from-plugin-immediate".into()),
                }],
                stop_reason: unillm_core::StopReason::EndTurn,
                usage: unillm_core::Usage::zero(),
            };
            return Ok(tonic::Response::new(pb::RequestHookDecision {
                action: Some(pb::request_hook_decision::Action::Immediate(
                    pb::ImmediateResponseAction {
                        canonical_response_json: serde_json::to_vec(&canned).unwrap(),
                        response_headers: HashMap::from([(
                            "x-plugin-immediate".into(),
                            "1".into(),
                        )]),
                        metadata_mutations: HashMap::new(),
                    },
                )),
            }));
        }
        Ok(tonic::Response::new(pb::RequestHookDecision {
            action: Some(pb::request_hook_decision::Action::Mutate(
                pb::MutateRequestAction {
                    canonical_request_json: None,
                    model_override: None,
                    instructions_override: Some("plugin-injected-system".into()),
                    provider_key_override: Some("pinned-key".into()),
                    metadata_mutations: HashMap::new(),
                    upstream_header_mutations: HashMap::from([(
                        "x-from-plugin".into(),
                        "hello".into(),
                    )]),
                },
            )),
        }))
    }

    async fn on_response(
        &self,
        req: tonic::Request<pb::ResponseHookInput>,
    ) -> Result<tonic::Response<pb::ResponseHookDecision>, tonic::Status> {
        let input = req.into_inner();
        let mut resp: unillm_core::Response =
            serde_json::from_slice(&input.canonical_response_json).unwrap();
        for item in &mut resp.output {
            if let unillm_core::Item::Message {
                content: unillm_core::Content::Text(t),
                ..
            } = item
            {
                *t = t.replace("SECRET", "[REDACTED]");
            }
        }
        Ok(tonic::Response::new(pb::ResponseHookDecision {
            action: Some(pb::response_hook_decision::Action::Mutate(
                pb::MutateResponseAction {
                    canonical_response_json: Some(serde_json::to_vec(&resp).unwrap()),
                    response_headers: HashMap::from([(
                        "x-plugin-response".into(),
                        "mutated".into(),
                    )]),
                    metadata_mutations: HashMap::new(),
                },
            )),
        }))
    }

    async fn on_stream_event(
        &self,
        req: tonic::Request<tonic::Streaming<pb::StreamHookInput>>,
    ) -> Result<tonic::Response<Self::OnStreamEventStream>, tonic::Status> {
        let mut inbound = req.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            while let Ok(Some(ev)) = inbound.message().await {
                let dec = if let Some(d) = ev.text_delta {
                    if d.contains("BAD_TOK") {
                        pb::StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Abort(
                                pb::AbortStreamAction {
                                    error_kind: "stream_blocked".into(),
                                    message: "aborted by plugin".into(),
                                },
                            )),
                        }
                    } else {
                        pb::StreamHookDecision {
                            sequence: ev.sequence,
                            action: Some(pb::stream_hook_decision::Action::Mutate(
                                pb::MutateStreamEventAction {
                                    canonical_event_json: None,
                                    text_delta_override: Some(d.to_uppercase()),
                                    reasoning_delta_override: None,
                                },
                            )),
                        }
                    }
                } else {
                    pb::StreamHookDecision {
                        sequence: ev.sequence,
                        action: Some(pb::stream_hook_decision::Action::Pass(
                            pb::PassAction::default(),
                        )),
                    }
                };
                if tx.send(Ok(dec)).await.is_err() {
                    break;
                }
            }
        });
        let out = futures::stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(tonic::Response::new(Box::pin(out)))
    }

    async fn on_error(
        &self,
        _req: tonic::Request<pb::ErrorHookInput>,
    ) -> Result<tonic::Response<pb::ErrorHookDecision>, tonic::Status> {
        Ok(tonic::Response::new(pb::ErrorHookDecision::default()))
    }
}

#[tokio::test]
async fn grpc_proto_plugin_end_to_end_proxy_hooks() {
    // Start upstream wiremock.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer sk-pinned",
        ))
        .and(wiremock::matchers::header("x-from-plugin", "hello"))
        .and(body_string_contains("plugin-injected-system"))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("reply with SECRET")))
        .mount(&server)
        .await;

    // Start gRPC plugin server.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plugin_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = serve_plugin_on_listener(listener, ProxyTestGrpcPlugin).await;
    });

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "default-k",
            "default-key",
            ProviderId::Openai,
            "sk-default",
            &server.uri(),
            1.0,
        ))
        .await
        .unwrap();
    providers
        .upsert_key(pool_key(
            "pinned-k",
            "pinned-key",
            ProviderId::Openai,
            "sk-pinned",
            &server.uri(),
            0.0,
        ))
        .await
        .unwrap();

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(
        providers,
        Arc::new(PluginManager::new()),
        store,
        Some("adm".into()),
    )
    .await;

    // Register plugin via admin API (tests hot-reload too!).
    let reg = http()
        .post(format!("{url}/admin/plugins"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "name": "test-guardrail",
            "endpoint": format!("http://{plugin_addr}"),
            "enabled": true,
            "priority": 1,
            "timeout_ms": 3000,
            "failure_mode": "fail_closed",
            "hooks": ["on_request", "on_response", "on_stream_event"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), 200);

    // 1) Request mutation + provider_key_override + upstream header + response redaction.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(r1.headers().get("x-plugin-response").unwrap(), "mutated");
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(
        b1["choices"][0]["message"]["content"],
        "reply with [REDACTED]"
    );

    // 2) Reject (403).
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "BLOCK_ME"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 403);
    assert_eq!(r2.headers().get("x-plugin-blocked").unwrap(), "1");

    // 3) Immediate short-circuit (upstream NOT called again).
    let before = server.received_requests().await.unwrap().len();
    let r3 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(
            &json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "IMMEDIATE_ME"}]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 200);
    assert_eq!(r3.headers().get("x-plugin-immediate").unwrap(), "1");
    let b3: Value = r3.json().await.unwrap();
    assert_eq!(
        b3["choices"][0]["message"]["content"],
        "from-plugin-immediate"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), before);
}

#[tokio::test]
async fn grpc_proto_plugin_stream_mutate_and_abort() {
    let server = MockServer::start().await;
    let sse_body = concat!(
        "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hel\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"BAD_TOK\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"never\"},\"finish_reason\":null}]}\n\n",
        "data: [DONE]\n\n",
    );
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse_body.as_bytes(), "text/event-stream"),
        )
        .mount(&server)
        .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plugin_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = serve_plugin_on_listener(listener, ProxyTestGrpcPlugin).await;
    });

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "k1",
            "k",
            ProviderId::Openai,
            "sk-1",
            &server.uri(),
            1.0,
        ))
        .await
        .unwrap();
    let pm = Arc::new(PluginManager::new());
    pm.upsert_config(PluginConfig {
        id: "sp1".into(),
        name: "stream-guard".into(),
        endpoint: format!("http://{plugin_addr}"),
        enabled: true,
        priority: 1,
        timeout_ms: 3000,
        failure_mode: FailureMode::FailClosed,
        hooks: vec![PluginHook::OnStreamEvent],
        model_filter: vec![],
        config: json!({}),
    })
    .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(providers, pm, store, None).await;

    let r = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body = r.text().await.unwrap();
    assert!(
        body.contains("HEL"),
        "expected mutated uppercase delta: {body}"
    );
    assert!(
        body.contains("[DONE]"),
        "expected graceful CC termination after abort: {body}"
    );
    assert!(
        !body.contains("BAD_TOK") && !body.contains("never"),
        "stream must stop at aborted event: {body}"
    );

    // On canonical /unillm/v1/responses format, the abort error message is surfaced verbatim.
    let r_canon = http()
        .post(format!("{url}/unillm/v1/responses"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({
            "model": "gpt-4o",
            "stream": true,
            "input": [{"type": "message", "role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_canon.status(), 200);
    let body_canon = r_canon.text().await.unwrap();
    assert!(
        body_canon.contains("HEL") && body_canon.contains("stream_blocked"),
        "expected canonical abort error event: {body_canon}"
    );
    assert!(
        !body_canon.contains("never"),
        "canonical stream must stop after abort: {body_canon}"
    );
}

#[tokio::test]
async fn grpc_plugin_fail_open_vs_fail_closed() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("upstream-ok")))
        .mount(&server)
        .await;

    let providers = Arc::new(ProviderRegistry::new(CooldownConfig::default()));
    providers
        .upsert_key(pool_key(
            "k1",
            "k",
            ProviderId::Openai,
            "sk-1",
            &server.uri(),
            1.0,
        ))
        .await
        .unwrap();
    let pm = Arc::new(PluginManager::new());
    // Unreachable port
    pm.upsert_config(PluginConfig {
        id: "fo".into(),
        name: "down-open".into(),
        endpoint: "http://127.0.0.1:1".into(),
        enabled: true,
        priority: 1,
        timeout_ms: 200,
        failure_mode: FailureMode::FailOpen,
        hooks: vec![PluginHook::OnRequest],
        model_filter: vec![],
        config: json!({}),
    })
    .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy_full(providers, pm.clone(), store, None).await;

    // FailOpen succeeds even though plugin is unreachable.
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);

    // Switch to FailClosed -> request must fail.
    pm.upsert_config(PluginConfig {
        id: "fo".into(),
        name: "down-closed".into(),
        endpoint: "http://127.0.0.1:1".into(),
        enabled: true,
        priority: 1,
        timeout_ms: 200,
        failure_mode: FailureMode::FailClosed,
        hooks: vec![PluginHook::OnRequest],
        model_filter: vec![],
        config: json!({}),
    })
    .await;
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 500);
}

#[tokio::test]
async fn web_ui_assets_are_served() {
    let store = mem_store().await;
    let url = start_proxy_full(
        Arc::new(ProviderRegistry::default()),
        Arc::new(PluginManager::new()),
        store,
        Some("adm".into()),
    )
    .await;

    // Root redirects to /ui.
    let no_redirect = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let root = no_redirect.get(format!("{url}/")).send().await.unwrap();
    assert!(root.status().is_redirection());
    assert_eq!(root.headers().get("location").unwrap(), "/ui");

    let html = http().get(format!("{url}/ui")).send().await.unwrap();
    assert_eq!(html.status(), 200);
    assert!(
        html.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/html")
    );
    assert!(html.text().await.unwrap().contains("unillm Console"));

    let css = http()
        .get(format!("{url}/ui/styles.css"))
        .send()
        .await
        .unwrap();
    assert_eq!(css.status(), 200);
    assert!(
        css.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/css")
    );

    let js = http().get(format!("{url}/ui/app.js")).send().await.unwrap();
    assert_eq!(js.status(), 200);
    assert!(
        js.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("javascript")
    );
}

#[tokio::test]
async fn admin_plugins_runtime_lists_registered_plugins() {
    let pm = Arc::new(PluginManager::new());
    pm.upsert_config(PluginConfig {
        id: "env-demo".into(),
        name: "demo-runtime".into(),
        endpoint: "http://127.0.0.1:50051".into(),
        enabled: true,
        priority: 5,
        timeout_ms: 2000,
        failure_mode: FailureMode::FailOpen,
        hooks: vec![PluginHook::OnRequest],
        model_filter: vec!["*".into()],
        config: json!({}),
    })
    .await;

    let store = mem_store().await;
    let url = start_proxy_full(
        Arc::new(ProviderRegistry::default()),
        pm,
        store,
        Some("adm".into()),
    )
    .await;

    // Requires admin auth.
    let unauth = http()
        .get(format!("{url}/admin/plugins/runtime"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // Authorized call returns runtime plugins.
    let resp = http()
        .get(format!("{url}/admin/plugins/runtime"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let list: Value = resp.json().await.unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["name"], "demo-runtime");
}

#[tokio::test]
async fn admin_providers_hierarchy_custom_provider_with_multiple_keys() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header("authorization", "Bearer sk-p1"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({"error": {"message": "rl"}})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::header("authorization", "Bearer sk-p2"))
        .and(wiremock::matchers::header("x-prov-shared", "yes"))
        .respond_with(ResponseTemplate::new(200).set_body_json(cc_ok_body("from-custom-prov")))
        .mount(&server)
        .await;

    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let url = start_proxy_full(
        Arc::new(ProviderRegistry::default()),
        Arc::new(PluginManager::new()),
        store,
        Some("adm".into()),
    )
    .await;

    // 1) Create a custom named Provider owning shared base_url + default_headers + initial key.
    let create_p = http()
        .post(format!("{url}/admin/providers"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "name": "local-qwen",
            "provider_type": "openai",
            "base_url": server.uri(),
            "default_headers": { "x-prov-shared": "yes" },
            "max_retries": 1,
            "keys": [{ "name": "k1", "api_key": "sk-p1", "weight": 1.0 }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_p.status(), 200);
    let pv: Value = create_p.json().await.unwrap();
    assert_eq!(pv["name"], "local-qwen");
    assert_eq!(pv["keys"].as_array().unwrap().len(), 1);
    assert!(
        !pv.to_string().contains("sk-p1"),
        "key secret must be masked"
    );

    // 2) Add a second key under local-qwen WITHOUT repeating base_url or headers (inherits!).
    let add_k2 = http()
        .post(format!("{url}/admin/providers/local-qwen/keys"))
        .header("authorization", "Bearer adm")
        .json(&json!({ "name": "k2", "api_key": "sk-p2", "weight": 0.0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_k2.status(), 201);

    // 3) Route alias to custom provider "local-qwen".
    let rt = http()
        .post(format!("{url}/admin/routes"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "alias": "qwen-custom",
            "provider": "local-qwen",
            "native_model": "qwen4-35b-a3b"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rt.status(), 200);

    // 4) Call succeeds via failover k1 (429) -> k2 (200), inheriting base_url & x-prov-shared!
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({
            "model": "qwen-custom",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["choices"][0]["message"]["content"], "from-custom-prov");

    // 5) Disabling the parent provider blocks traffic immediately (503).
    let dis = http()
        .patch(format!("{url}/admin/providers/local-qwen"))
        .header("authorization", "Bearer adm")
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(dis.status(), 200);
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({
            "model": "qwen-custom",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 503);

    // 6) Delete provider cascades to its nested keys.
    let del = http()
        .delete(format!("{url}/admin/providers/local-qwen"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 204);
    let list: Value = http()
        .get(format!("{url}/admin/providers"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(list.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn metrics_token_rate_model_usage_and_runtime_config() {
    let upstream = MockServer::start().await;
    // Non-stream response
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::body_string_contains("nonstream"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "m1", "model": "gpt-4o", "object": "chat.completion",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 10}
        })))
        .mount(&upstream)
        .await;
    // Streaming response with delta + usage chunk
    let sse_body = concat!(
        "data: {\"id\":\"s1\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"s1\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":15,\"completion_tokens\":25}}\n\n",
        "data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(wiremock::matchers::body_string_contains("\"stream\":true"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_body),
        )
        .mount(&upstream)
        .await;

    let mut clients = HashMap::new();
    clients.insert(
        ProviderId::Openai,
        client_for(ProviderId::Openai, upstream.uri()),
    );
    let store = mem_store().await;
    let secret = seed_key(&store, &["data"]).await;
    let key_prefix = unillm_storage::key_prefix(&secret);
    seed_route(&store, "gpt-4o", "openai", "gpt-4o", vec![]).await;
    let url = start_proxy(clients, store, Some("adm".into()), default_limits()).await;

    // 1) Non-stream request
    let r1 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": false, "messages": [{"role": "user", "content": "nonstream"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);

    // 2) Streaming request (consume full body so StreamLogger::finish runs)
    let r2 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await.unwrap();

    // 3) Check Prometheus exposition for model usage + token rate + TTFT
    let body = http()
        .get(format!("{url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains(
        "unillm_model_calls_total{provider=\"openai\",model=\"gpt-4o\",status=\"200\",stream=\"false\"} 1"
    ));
    assert!(body.contains(
        "unillm_model_calls_total{provider=\"openai\",model=\"gpt-4o\",status=\"200\",stream=\"true\"} 1"
    ));
    assert!(body.contains(
        "unillm_model_tokens_total{provider=\"openai\",model=\"gpt-4o\",kind=\"total\"} 70"
    ));
    assert!(body.contains(
        "unillm_token_rate_per_second{provider=\"openai\",model=\"gpt-4o\",kind=\"total\"}"
    ));
    assert!(body.contains(
        "unillm_token_rate_per_minute{provider=\"openai\",model=\"gpt-4o\",kind=\"total\"}"
    ));
    assert!(body.contains(
        "unillm_tokens_per_second_count{provider=\"openai\",model=\"gpt-4o\",kind=\"output\"} 2"
    ));
    assert!(body.contains(
        "unillm_last_tokens_per_second{provider=\"openai\",model=\"gpt-4o\",kind=\"output\"}"
    ));
    assert!(body.contains(
        "unillm_time_to_first_token_seconds_count{provider=\"openai\",model=\"gpt-4o\"} 1"
    ));

    // 4) Check JSON summary endpoint
    let summary: Value = http()
        .get(format!("{url}/admin/metrics/summary"))
        .header("authorization", "Bearer adm")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let row = summary["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["model"] == "gpt-4o")
        .expect("gpt-4o summary row");
    assert_eq!(row["calls"], 2);
    assert_eq!(row["stream_calls"], 1);
    assert_eq!(row["total_tokens"], 70);
    assert!(row["total_tokens_per_second"].as_f64().unwrap() > 0.0);

    // 5) Hot-update config via PATCH /admin/metrics/config
    let patched: Value = http()
        .patch(format!("{url}/admin/metrics/config"))
        .header("authorization", "Bearer adm")
        .json(&json!({
            "prefix": "customgw",
            "token_rate_enabled": false,
            "include_key_label": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["prefix"], "customgw");
    assert_eq!(patched["token_rate_enabled"], false);
    assert_eq!(patched["include_key_label"], true);

    // Trigger one request with key_prefix enabled
    let r3 = http()
        .post(format!("{url}/v1/chat/completions"))
        .header("authorization", format!("Bearer {secret}"))
        .json(&json!({"model": "gpt-4o", "stream": false, "messages": [{"role": "user", "content": "nonstream"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 200);

    let custom_body = http()
        .get(format!("{url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(custom_body.contains(&format!(
        "customgw_model_calls_total{{provider=\"openai\",model=\"gpt-4o\",status=\"200\",stream=\"false\",key_prefix=\"{key_prefix}\"}} 1"
    )));
    assert!(!custom_body.contains("customgw_token_rate_per_second"));

    // 6) Disabling metrics returns 404 on /metrics
    let dis = http()
        .patch(format!("{url}/admin/metrics/config"))
        .header("authorization", "Bearer adm")
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(dis.status(), 200);
    let m_off = http().get(format!("{url}/metrics")).send().await.unwrap();
    assert_eq!(m_off.status(), 404);
}

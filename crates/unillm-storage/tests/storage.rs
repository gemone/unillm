//! M4.1 gate: CRUD round-trips on in-proc SQLite (keys, models, routes).

use std::collections::HashMap;
use time::OffsetDateTime;
use uuid::Uuid;

use unillm_storage::model::{
    FallbackTarget, NewModel, NewPlugin, NewProvider, NewProviderKey, NewRoute, NewVirtualKey,
    UpdatePlugin, UpdateProvider, UpdateProviderKey,
};
use unillm_storage::{
    KeyStore, ModelStore, PluginStore, ProviderKeyStore, ProviderStore, RouteStore, SqliteStore,
};

async fn mem() -> SqliteStore {
    SqliteStore::connect("sqlite::memory:").await.unwrap()
}

#[tokio::test]
async fn key_create_find_list_revoke() {
    let store = mem().await;
    let tenant = Uuid::new_v4();
    let k = store
        .create_key(NewVirtualKey {
            key_hash: "h1".into(),
            key_prefix: "sk-uni".into(),
            tenant_id: tenant,
            scopes: vec!["data".into()],
            model_allowlist: Some(vec!["gpt-4o".into()]),
            budget_daily_tokens: Some(1000),
            rpm: Some(10),
            tpm: None,
            max_concurrency: Some(2),
            expires_at: None,
        })
        .await
        .unwrap();
    assert!(k.is_active(OffsetDateTime::now_utc()));

    let found = store.find_by_hash("h1").await.unwrap().unwrap();
    assert_eq!(found.id, k.id);
    assert_eq!(found.scopes, vec!["data".to_string()]);
    assert_eq!(found.model_allowlist, Some(vec!["gpt-4o".to_string()]));
    assert_eq!(found.rpm, Some(10));
    assert_eq!(found.max_concurrency, Some(2));
    assert_eq!(found.budget_daily_tokens, Some(1000));
    assert!(found.revoked_at.is_none());

    assert!(store.find_by_hash("missing").await.unwrap().is_none());
    assert_eq!(store.list_keys(Some(tenant)).await.unwrap().len(), 1);
    assert_eq!(store.list_keys(None).await.unwrap().len(), 1);

    store.revoke_key(k.id).await.unwrap();
    let revoked = store.find_by_hash("h1").await.unwrap().unwrap();
    assert!(!revoked.is_active(OffsetDateTime::now_utc()));
    assert!(revoked.revoked_at.is_some());

    assert!(matches!(
        store.revoke_key(Uuid::new_v4()).await,
        Err(unillm_storage::StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn model_upsert_get_list() {
    let store = mem().await;
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o".into(),
            context_window: Some(128_000),
            max_output: Some(16_384),
            price_in: Some(2.5),
            price_out: Some(10.0),
            price_cache_read: Some(1.25),
            enabled: true,
        })
        .await
        .unwrap();

    let m = store.get_model("openai", "gpt-4o").await.unwrap().unwrap();
    assert_eq!(m.display_name, "GPT-4o");
    assert_eq!(m.context_window, Some(128_000));
    assert_eq!(m.price_out, Some(10.0));
    assert!(m.enabled);

    assert!(
        store
            .get_model("openai", "missing")
            .await
            .unwrap()
            .is_none()
    );

    // Upsert updates the same (provider, native_model) row.
    store
        .upsert_model(NewModel {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
            display_name: "GPT-4o (2024)".into(),
            context_window: None,
            max_output: None,
            price_in: None,
            price_out: None,
            price_cache_read: None,
            enabled: false,
        })
        .await
        .unwrap();
    let updated = store.get_model("openai", "gpt-4o").await.unwrap().unwrap();
    assert_eq!(updated.display_name, "GPT-4o (2024)");
    assert!(!updated.enabled);
    assert_eq!(store.list_models().await.unwrap().len(), 1);
}

#[tokio::test]
async fn route_resolve_tenant_then_global() {
    let store = mem().await;
    let t = Uuid::new_v4();

    store
        .upsert_route(NewRoute {
            alias: "fast".into(),
            tenant_id: None,
            provider: "openai".into(),
            native_model: "gpt-4o-mini".into(),
            fallback: vec![],
            plugins: vec![],
            priority: 0,
            enabled: true,
        })
        .await
        .unwrap();
    store
        .upsert_route(NewRoute {
            alias: "fast".into(),
            tenant_id: Some(t),
            provider: "anthropic".into(),
            native_model: "claude".into(),
            fallback: vec![FallbackTarget {
                provider: "openai".into(),
                native_model: "gpt-4o-mini".into(),
            }],
            plugins: vec!["p-route-a".into(), "p-route-b".into()],
            priority: 0,
            enabled: true,
        })
        .await
        .unwrap();

    let tenant_route = store.resolve("fast", Some(t)).await.unwrap().unwrap();
    assert_eq!(tenant_route.provider, "anthropic");
    assert_eq!(tenant_route.fallback.len(), 1);
    assert_eq!(tenant_route.plugins, vec!["p-route-a", "p-route-b"]);

    let global_route = store.resolve("fast", None).await.unwrap().unwrap();
    assert_eq!(global_route.provider, "openai");
    assert!(global_route.fallback.is_empty());

    assert!(store.resolve("missing", None).await.unwrap().is_none());
    assert_eq!(store.list_routes(None).await.unwrap().len(), 2);
}

#[tokio::test]
async fn migrations_are_idempotent() {
    // Connecting applies migrations; a second run over the same pool is a no-op.
    let store = mem().await;
    unillm_storage::migrate::run_sqlite(store.pool())
        .await
        .unwrap();
}

#[tokio::test]
async fn provider_key_crud_round_trip() {
    let store = mem().await;
    let pk = store
        .create_provider_key(NewProviderKey {
            provider: "openai".into(),
            name: "primary".into(),
            api_key: "sk-secret-123456".into(),
            base_url: Some("https://api.openai.com/v1".into()),
            models: vec!["gpt-*".into()],
            weight: 0.7,
            extra_headers: HashMap::from([("x-org".into(), "acme".into())]),
            enabled: true,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .list_provider_keys(Some("openai"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .list_provider_keys(Some("anthropic"))
            .await
            .unwrap()
            .len(),
        0
    );

    let updated = store
        .update_provider_key(
            pk.id,
            UpdateProviderKey {
                weight: Some(0.3),
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!((updated.weight - 0.3).abs() < f64::EPSILON);
    assert!(!updated.enabled);

    store.delete_provider_key(pk.id).await.unwrap();
    assert!(store.get_provider_key(pk.id).await.unwrap().is_none());
}

#[tokio::test]
async fn plugin_crud_round_trip() {
    let store = mem().await;
    let p = store
        .upsert_plugin(NewPlugin {
            name: "guardrail".into(),
            endpoint: "http://127.0.0.1:50051".into(),
            enabled: true,
            priority: 10,
            timeout_ms: 3000,
            failure_mode: "fail_closed".into(),
            scope: "global".into(),
            hooks: vec!["on_request".into(), "on_response".into()],
            model_filter: vec!["*".into()],
            config: serde_json::json!({"strict": true}),
        })
        .await
        .unwrap();
    assert_eq!(p.scope, "global");
    assert_eq!(store.list_plugins().await.unwrap().len(), 1);

    let updated = store
        .update_plugin(
            p.id,
            UpdatePlugin {
                enabled: Some(false),
                priority: Some(5),
                scope: Some("scoped".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!updated.enabled);
    assert_eq!(updated.priority, 5);
    assert_eq!(updated.scope, "scoped");

    // Upsert by same name updates in place.
    let up = store
        .upsert_plugin(NewPlugin {
            name: "guardrail".into(),
            endpoint: "http://127.0.0.1:50052".into(),
            enabled: true,
            priority: 1,
            timeout_ms: 2000,
            failure_mode: "fail_open".into(),
            scope: "scoped".into(),
            hooks: vec!["on_request".into()],
            model_filter: vec![],
            config: serde_json::json!({}),
        })
        .await
        .unwrap();
    assert_eq!(up.endpoint, "http://127.0.0.1:50052");
    assert_eq!(up.scope, "scoped");
    assert_eq!(store.list_plugins().await.unwrap().len(), 1);

    store.delete_plugin(up.id).await.unwrap();
    assert!(store.list_plugins().await.unwrap().is_empty());
}

#[tokio::test]
async fn provider_crud_and_cascade_delete() {
    let store = mem().await;
    let p = store
        .upsert_provider(NewProvider {
            name: "macmini-qwen".into(),
            provider_type: "openai".into(),
            base_url: "http://192.168.50.119:3001/v1".into(),
            default_headers: HashMap::from([("x-env".into(), "lab".into())]),
            timeout_secs: Some(60),
            max_retries: 3,
            plugins: vec!["p-auth".into()],
            enabled: true,
        })
        .await
        .unwrap();
    assert_eq!(p.name, "macmini-qwen");
    assert_eq!(p.plugins, vec!["p-auth"]);
    assert_eq!(store.list_providers().await.unwrap().len(), 1);

    let updated = store
        .update_provider(
            "macmini-qwen",
            UpdateProvider {
                enabled: Some(false),
                max_retries: Some(1),
                plugins: Some(vec!["p-auth".into(), "p-audit".into()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!updated.enabled);
    assert_eq!(updated.max_retries, 1);
    assert_eq!(updated.plugins, vec!["p-auth", "p-audit"]);

    store
        .create_provider_key(NewProviderKey {
            provider: "macmini-qwen".into(),
            name: "k1".into(),
            api_key: "sk-1234".into(),
            base_url: None,
            models: vec![],
            weight: 1.0,
            extra_headers: HashMap::new(),
            enabled: true,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .list_provider_keys(Some("macmini-qwen"))
            .await
            .unwrap()
            .len(),
        1
    );

    store.delete_provider("macmini-qwen").await.unwrap();
    assert!(store.get_provider("macmini-qwen").await.unwrap().is_none());
    assert!(
        store
            .list_provider_keys(Some("macmini-qwen"))
            .await
            .unwrap()
            .is_empty()
    );
}

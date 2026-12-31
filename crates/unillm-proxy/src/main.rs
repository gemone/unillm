//! unillm-proxy entrypoint: load env/file config, open storage + seed a dev key, load first-class
//! Providers + multi-key pools + proto/gRPC plugins, serve.

use std::sync::Arc;

use clap::Parser;
use unillm_plugin::PluginManager;
use unillm_storage::{
    InMemoryCache, InMemoryRateLimiter, KeyStore, LogStore, ModelStore, NewVirtualKey, PluginStore,
    ProviderKeyStore, ProviderStore, RouteStore, SqliteStore, hash_secret, key_prefix,
};
use uuid::Uuid;

use unillm_proxy::admin::{row_to_plugin_config, row_to_provider_key_spec, row_to_provider_spec};
use unillm_proxy::cli::{Cli, TopCmd};
use unillm_proxy::config;
use unillm_proxy::metrics::Metrics;
use unillm_proxy::provider_pool::ProviderRegistry;
use unillm_proxy::server::{AppState, Stores, build_app};

const SEED_SCOPES: &[&str] = &["data", "admin", "read-usage"];

fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_writer(std::io::stdout)
        .with_env_filter(filter)
        .json()
        .init();
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    match cli.command {
        Some(TopCmd::Init { output, force }) => match unillm_proxy::cli::run_init(&output, force) {
            Ok(guide) => print!("{guide}"),
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        },
        Some(TopCmd::Connect {
            target,
            proxy_url,
            model,
            models,
            api_key,
            api,
            write,
            output,
            force,
        }) => match unillm_proxy::cli::run_connect(
            &target,
            proxy_url,
            model,
            models,
            api_key,
            api,
            write,
            output.as_deref(),
            force,
        ) {
            Ok(text) => print!("{text}"),
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        },
        Some(TopCmd::Admin {
            url,
            token,
            output,
            cmd,
        }) => {
            if let Err(e) = unillm_proxy::cli::run_admin_with(cmd, url, token, output).await {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        Some(TopCmd::Serve) | None => {
            init_tracing();
            serve().await;
        }
    }
}

type StoreArcs = (
    Arc<dyn KeyStore>,
    Arc<dyn RouteStore>,
    Arc<dyn ModelStore>,
    Arc<dyn LogStore>,
    Arc<dyn ProviderStore>,
    Arc<dyn ProviderKeyStore>,
    Arc<dyn PluginStore>,
);

async fn open_stores(url: &str, run_migrations: bool) -> Result<StoreArcs, String> {
    if url.starts_with("postgres") {
        open_postgres(url, run_migrations).await
    } else {
        open_sqlite(url, run_migrations).await
    }
}

#[cfg(feature = "postgres")]
async fn open_postgres(url: &str, run_migrations: bool) -> Result<StoreArcs, String> {
    let s = if run_migrations {
        unillm_storage::PostgresStore::connect(url).await
    } else {
        unillm_storage::PostgresStore::connect_without_migrations(url).await
    }
    .map_err(|e| e.to_string())?;
    let s = Arc::new(s);
    Ok((
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s,
    ))
}

#[cfg(not(feature = "postgres"))]
async fn open_postgres(url: &str, _run_migrations: bool) -> Result<StoreArcs, String> {
    Err(format!(
        "database_url '{url}' is PostgreSQL but the proxy was built without the `postgres` feature; \
         rebuild with --features postgres"
    ))
}

async fn open_sqlite(url: &str, run_migrations: bool) -> Result<StoreArcs, String> {
    let s = if run_migrations {
        SqliteStore::connect(url).await
    } else {
        SqliteStore::connect_without_migrations(url).await
    }
    .map_err(|e| e.to_string())?;
    let s = Arc::new(s);
    Ok((
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s.clone(),
        s,
    ))
}

async fn serve() {
    let cfg = config::from_env();

    let (keys, routes, models, logs, providers_store, provider_keys, plugins) =
        match open_stores(&cfg.database_url, cfg.run_migrations).await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("could not open storage at {}: {e}", cfg.database_url);
                return;
            }
        };

    if let Some(secret) = &cfg.seed_key {
        let hash = hash_secret(secret, &cfg.key_pepper);
        if keys.find_by_hash(&hash).await.unwrap_or(None).is_none() {
            let scopes = SEED_SCOPES.iter().map(|s| (*s).to_string()).collect();
            match keys
                .create_key(NewVirtualKey {
                    key_hash: hash,
                    key_prefix: key_prefix(secret),
                    tenant_id: Uuid::new_v4(),
                    scopes,
                    model_allowlist: None,
                    budget_daily_tokens: None,
                    rpm: None,
                    tpm: None,
                    max_concurrency: None,
                    expires_at: None,
                })
                .await
            {
                Ok(_) => tracing::info!(secret = %secret, "seeded dev key"),
                Err(e) => tracing::warn!("could not seed dev key: {e}"),
            }
        }
    }

    // 1) Load parent Providers (env/file first, then DB).
    let providers = Arc::new(ProviderRegistry::new(cfg.cooldown));
    for pspec in cfg.providers {
        if let Err(e) = providers.upsert_provider(pspec).await {
            tracing::warn!("could not register env/file provider: {e}");
        }
    }
    match providers_store.list_providers().await {
        Ok(rows) => {
            for row in rows {
                match row_to_provider_spec(&row) {
                    Ok(pspec) => {
                        if let Err(e) = providers.upsert_provider(pspec).await {
                            tracing::warn!(name = %row.name, "could not register DB provider: {e}");
                        }
                    }
                    Err(e) => tracing::warn!(name = %row.name, "skipping invalid DB provider: {e}"),
                }
            }
        }
        Err(e) => tracing::warn!("failed to load DB providers: {e}"),
    }

    // 2) Load child Keys (env/file first, then DB).
    for spec in cfg.provider_keys {
        if let Err(e) = providers.upsert_key(spec).await {
            tracing::warn!("could not register env/file provider key: {e}");
        }
    }
    match provider_keys.list_provider_keys(None).await {
        Ok(rows) => {
            for row in rows {
                match row_to_provider_key_spec(&row, &providers).await {
                    Ok(spec) => {
                        if let Err(e) = providers.upsert_key(spec).await {
                            tracing::warn!(name = %row.name, "could not register DB provider key: {e}");
                        }
                    }
                    Err(e) => {
                        tracing::warn!(name = %row.name, "skipping invalid DB provider key: {e}");
                    }
                }
            }
        }
        Err(e) => tracing::warn!("failed to load DB provider keys: {e}"),
    }
    if !providers.has_any_enabled_key().await {
        tracing::warn!(
            "no enabled upstream provider keys configured (add a Provider + Key via /ui or /admin/providers)"
        );
    }

    // 3) Load proto/gRPC plugins (env/file + DB) and discover plugin providers + custom routes.
    let plugin_manager = Arc::new(PluginManager::new());
    providers.set_plugin_manager(plugin_manager.clone()).await;
    for pcfg in cfg.plugins {
        plugin_manager.upsert_config(pcfg).await;
    }
    match plugins.list_plugins().await {
        Ok(rows) => {
            for row in rows {
                match row_to_plugin_config(&row) {
                    Ok(pcfg) => plugin_manager.upsert_config(pcfg).await,
                    Err(e) => tracing::warn!(name = %row.name, "skipping invalid DB plugin: {e}"),
                }
            }
        }
        Err(e) => tracing::warn!("failed to load DB plugins: {e}"),
    }
    plugin_manager.refresh_custom_routes().await;
    providers.sync_plugin_providers().await;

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
    let state = AppState::with_providers_and_plugins(
        providers,
        plugin_manager,
        stores,
        cfg.key_pepper,
        cfg.admin_token,
        cfg.limits,
        cfg.cache,
        Arc::new(Metrics::with_config(cfg.metrics)),
    );
    let app = build_app(state);
    let listener = tokio::net::TcpListener::bind(cfg.bind)
        .await
        .expect("failed to bind");
    tracing::info!("unillm-proxy listening on {}", cfg.bind);
    axum::serve(listener, app).await.expect("server error");
}

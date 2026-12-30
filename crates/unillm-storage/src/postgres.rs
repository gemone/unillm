//! PostgreSQL backend (`DESIGN.md` §11.2 primary) — mirrors [`crate::SqliteStore`] against native
//! PG types. Available with the `postgres` feature. JSON columns bind/decode via `sqlx::types::Json`
//! (JSONB); UUID/BOOLEAN/NUMERIC/TIMESTAMPTZ are native. Static SQL uses `$N` placeholders;
//! dynamic SQL (filters, partial key update) uses `QueryBuilder`, which numbers placeholders per
//! backend.

use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json as SqlxJson;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::StoreError;
use crate::migrate::run_postgres;
use crate::model::{
    GroupBy, ModelRow, NewModel, NewPlugin, NewProvider, NewProviderKey, NewRequestLog, NewRoute,
    NewUsage, NewVirtualKey, PluginRow, ProviderKeyRow, ProviderRow, RequestLog, RouteRow,
    UpdateKey, UpdatePlugin, UpdateProvider, UpdateProviderKey, UsageBucket, VirtualKey,
};
use crate::store::{
    KeyStore, LogStore, ModelStore, PluginStore, ProviderKeyStore, ProviderStore, RouteStore,
};

/// A PostgreSQL-backed store holding a connection pool.
#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
    /// Open a pool at `url` and apply migrations.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new().max_connections(5).connect(url).await?;
        Self::from_pool(pool).await
    }

    /// Adopt an existing pool and apply migrations.
    pub async fn from_pool(pool: PgPool) -> Result<Self, StoreError> {
        run_postgres(&pool).await?;
        Ok(Self { pool })
    }

    /// Like [`connect`](Self::connect) but skips migrations — for prod where migrations run via
    /// `sqlx migrate run` in CI (`UNILLM_RUN_MIGRATIONS=false`, `DESIGN.md` §21).
    pub async fn connect_without_migrations(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new().max_connections(5).connect(url).await?;
        Ok(Self { pool })
    }
}

// --- row mapping --------------------------------------------------------------

fn json_col<T: serde::de::DeserializeOwned>(row: &PgRow, col: &str) -> Result<T, StoreError> {
    Ok(row.try_get::<SqlxJson<T>, _>(col)?.0)
}

fn opt_json_col<T: serde::de::DeserializeOwned>(
    row: &PgRow,
    col: &str,
) -> Result<Option<T>, StoreError> {
    Ok(row.try_get::<Option<SqlxJson<T>>, _>(col)?.map(|j| j.0))
}

fn key_from_row(row: &PgRow) -> Result<VirtualKey, StoreError> {
    Ok(VirtualKey {
        id: row.try_get("id")?,
        key_hash: row.try_get("key_hash")?,
        key_prefix: row.try_get("key_prefix")?,
        tenant_id: row.try_get("tenant_id")?,
        scopes: json_col(row, "scopes")?,
        model_allowlist: opt_json_col(row, "model_allowlist")?,
        budget_daily_tokens: row.try_get("budget_daily_tokens")?,
        rpm: row.try_get("rpm")?,
        tpm: row.try_get("tpm")?,
        max_concurrency: row.try_get("max_concurrency")?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
        revoked_at: row.try_get("revoked_at")?,
    })
}

fn model_from_row(row: &PgRow) -> Result<ModelRow, StoreError> {
    Ok(ModelRow {
        id: row.try_get("id")?,
        provider: row.try_get("provider")?,
        native_model: row.try_get("native_model")?,
        display_name: row.try_get("display_name")?,
        context_window: row.try_get("context_window")?,
        max_output: row.try_get("max_output")?,
        price_in: row.try_get("price_in")?,
        price_out: row.try_get("price_out")?,
        price_cache_read: row.try_get("price_cache_read")?,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
    })
}

fn route_from_row(row: &PgRow) -> Result<RouteRow, StoreError> {
    Ok(RouteRow {
        alias: row.try_get("alias")?,
        tenant_id: row.try_get("tenant_id")?,
        provider: row.try_get("provider")?,
        native_model: row.try_get("native_model")?,
        fallback: json_col(row, "fallback")?,
        plugins: json_col(row, "plugins")?,
        priority: row.try_get("priority")?,
        enabled: row.try_get("enabled")?,
    })
}

fn log_from_row(row: &PgRow) -> Result<RequestLog, StoreError> {
    Ok(RequestLog {
        id: row.try_get("id")?,
        request_id: row.try_get("request_id")?,
        virtual_key_id: row.try_get("virtual_key_id")?,
        tenant_id: row.try_get("tenant_id")?,
        provider: row.try_get("provider")?,
        model: row.try_get("model")?,
        inbound_format: row.try_get("inbound_format")?,
        outbound_format: row.try_get("outbound_format")?,
        status: row.try_get("status")?,
        cached: row.try_get("cached")?,
        latency_ms: row.try_get("latency_ms")?,
        created_at: row.try_get("created_at")?,
    })
}

fn provider_from_row(row: &PgRow) -> Result<ProviderRow, StoreError> {
    Ok(ProviderRow {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        provider_type: row.try_get("provider_type")?,
        base_url: row.try_get("base_url")?,
        default_headers: json_col(row, "default_headers")?,
        timeout_secs: row.try_get("timeout_secs")?,
        max_retries: row.try_get("max_retries")?,
        plugins: json_col(row, "plugins")?,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn provider_key_from_row(row: &PgRow) -> Result<ProviderKeyRow, StoreError> {
    Ok(ProviderKeyRow {
        id: row.try_get("id")?,
        provider: row.try_get("provider")?,
        name: row.try_get("name")?,
        api_key: row.try_get("api_key")?,
        base_url: row.try_get("base_url")?,
        models: json_col(row, "models")?,
        weight: row.try_get("weight")?,
        extra_headers: json_col(row, "extra_headers")?,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn plugin_from_row(row: &PgRow) -> Result<PluginRow, StoreError> {
    Ok(PluginRow {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        endpoint: row.try_get("endpoint")?,
        enabled: row.try_get("enabled")?,
        priority: row.try_get("priority")?,
        timeout_ms: row.try_get("timeout_ms")?,
        failure_mode: row.try_get("failure_mode")?,
        scope: row.try_get("scope")?,
        hooks: json_col(row, "hooks")?,
        model_filter: json_col(row, "model_filter")?,
        config: json_col(row, "config")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

// --- KeyStore -----------------------------------------------------------------

#[async_trait::async_trait]
impl KeyStore for PostgresStore {
    async fn create_key(&self, new: NewVirtualKey) -> Result<VirtualKey, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let row = sqlx::query(
            "INSERT INTO virtual_keys
               (id, key_hash, key_prefix, tenant_id, scopes, model_allowlist,
                budget_daily_tokens, rpm, tpm, max_concurrency, created_at, expires_at, revoked_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULL)
             RETURNING *",
        )
        .bind(id)
        .bind(&new.key_hash)
        .bind(&new.key_prefix)
        .bind(new.tenant_id)
        .bind(SqlxJson(&new.scopes))
        .bind(new.model_allowlist.as_ref().map(SqlxJson))
        .bind(new.budget_daily_tokens)
        .bind(new.rpm)
        .bind(new.tpm)
        .bind(new.max_concurrency)
        .bind(now)
        .bind(new.expires_at)
        .fetch_one(&self.pool)
        .await?;
        key_from_row(&row)
    }

    async fn find_by_hash(&self, key_hash: &str) -> Result<Option<VirtualKey>, StoreError> {
        let row = sqlx::query("SELECT * FROM virtual_keys WHERE key_hash = $1")
            .bind(key_hash)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(key_from_row).transpose()
    }

    async fn list_keys(&self, tenant: Option<Uuid>) -> Result<Vec<VirtualKey>, StoreError> {
        let rows = match tenant {
            Some(t) => {
                sqlx::query("SELECT * FROM virtual_keys WHERE tenant_id = $1 ORDER BY created_at")
                    .bind(t)
                    .fetch_all(&self.pool)
                    .await?
            }
            None => {
                sqlx::query("SELECT * FROM virtual_keys ORDER BY created_at")
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        rows.iter().map(key_from_row).collect()
    }

    async fn get_key(&self, id: Uuid) -> Result<Option<VirtualKey>, StoreError> {
        let row = sqlx::query("SELECT * FROM virtual_keys WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(key_from_row).transpose()
    }

    async fn update_key(&self, id: Uuid, update: UpdateKey) -> Result<VirtualKey, StoreError> {
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE virtual_keys SET ");
        let mut sep = "";
        if let Some(scopes) = &update.scopes {
            qb.push(sep).push(" scopes = ").push_bind(scopes.clone());
            sep = ", ";
        }
        if let Some(allow) = &update.model_allowlist {
            qb.push(sep)
                .push(" model_allowlist = ")
                .push_bind(allow.clone());
            sep = ", ";
        }
        if let Some(b) = update.budget_daily_tokens {
            qb.push(sep).push(" budget_daily_tokens = ").push_bind(b);
            sep = ", ";
        }
        if let Some(rpm) = update.rpm {
            qb.push(sep).push(" rpm = ").push_bind(rpm);
            sep = ", ";
        }
        if let Some(tpm) = update.tpm {
            qb.push(sep).push(" tpm = ").push_bind(tpm);
            sep = ", ";
        }
        if let Some(c) = update.max_concurrency {
            qb.push(sep).push(" max_concurrency = ").push_bind(c);
            sep = ", ";
        }
        if let Some(exp) = update.expires_at {
            qb.push(sep).push(" expires_at = ").push_bind(exp);
            sep = ", ";
        }
        if let Some(revoked) = update.revoked {
            let when: Option<OffsetDateTime> = if revoked {
                Some(OffsetDateTime::now_utc())
            } else {
                None
            };
            qb.push(sep).push(" revoked_at = ").push_bind(when);
            sep = ", ";
        }
        if sep.is_empty() {
            return self
                .get_key(id)
                .await?
                .ok_or_else(|| StoreError::NotFound(format!("key {id}")));
        }
        qb.push(" WHERE id = ").push_bind(id);
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("key {id}")));
        }
        self.get_key(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("key {id}")))
    }

    async fn revoke_key(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("UPDATE virtual_keys SET revoked_at = $1 WHERE id = $2")
            .bind(OffsetDateTime::now_utc())
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!("key {id}")))
        } else {
            Ok(())
        }
    }
}

// --- ModelStore ---------------------------------------------------------------

#[async_trait::async_trait]
impl ModelStore for PostgresStore {
    async fn upsert_model(&self, new: NewModel) -> Result<ModelRow, StoreError> {
        let row = sqlx::query(
            "INSERT INTO models
               (id, provider, native_model, display_name, context_window, max_output,
                price_in, price_out, price_cache_read, enabled, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             ON CONFLICT (provider, native_model) DO UPDATE SET
               display_name    = EXCLUDED.display_name,
               context_window  = EXCLUDED.context_window,
               max_output      = EXCLUDED.max_output,
               price_in        = EXCLUDED.price_in,
               price_out       = EXCLUDED.price_out,
               price_cache_read = EXCLUDED.price_cache_read,
               enabled         = EXCLUDED.enabled
             RETURNING *",
        )
        .bind(Uuid::new_v4())
        .bind(&new.provider)
        .bind(&new.native_model)
        .bind(&new.display_name)
        .bind(new.context_window)
        .bind(new.max_output)
        .bind(new.price_in)
        .bind(new.price_out)
        .bind(new.price_cache_read)
        .bind(new.enabled)
        .bind(OffsetDateTime::now_utc())
        .fetch_one(&self.pool)
        .await?;
        model_from_row(&row)
    }

    async fn get_model(
        &self,
        provider: &str,
        native_model: &str,
    ) -> Result<Option<ModelRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM models WHERE provider = $1 AND native_model = $2")
            .bind(provider)
            .bind(native_model)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(model_from_row).transpose()
    }

    async fn list_models(&self) -> Result<Vec<ModelRow>, StoreError> {
        let rows = sqlx::query("SELECT * FROM models ORDER BY provider, native_model")
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(model_from_row).collect()
    }

    async fn delete_model(&self, provider: &str, native_model: &str) -> Result<(), StoreError> {
        let res = sqlx::query("DELETE FROM models WHERE provider = $1 AND native_model = $2")
            .bind(provider)
            .bind(native_model)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!(
                "model {provider}/{native_model}"
            )))
        } else {
            Ok(())
        }
    }
}

// --- RouteStore ---------------------------------------------------------------

#[async_trait::async_trait]
impl RouteStore for PostgresStore {
    async fn upsert_route(&self, new: NewRoute) -> Result<RouteRow, StoreError> {
        // Replace any existing row for this (alias, tenant_id), mirroring the SQLite impl.
        match new.tenant_id {
            Some(t) => {
                sqlx::query("DELETE FROM routes WHERE alias = $1 AND tenant_id = $2")
                    .bind(&new.alias)
                    .bind(t)
                    .execute(&self.pool)
                    .await?;
            }
            None => {
                sqlx::query("DELETE FROM routes WHERE alias = $1 AND tenant_id IS NULL")
                    .bind(&new.alias)
                    .execute(&self.pool)
                    .await?;
            }
        }
        let row = sqlx::query(
            "INSERT INTO routes
               (alias, tenant_id, provider, native_model, fallback, plugins, priority, enabled)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             RETURNING *",
        )
        .bind(&new.alias)
        .bind(new.tenant_id)
        .bind(&new.provider)
        .bind(&new.native_model)
        .bind(SqlxJson(&new.fallback))
        .bind(SqlxJson(&new.plugins))
        .bind(new.priority)
        .bind(new.enabled)
        .fetch_one(&self.pool)
        .await?;
        route_from_row(&row)
    }

    async fn resolve(
        &self,
        alias: &str,
        tenant: Option<Uuid>,
    ) -> Result<Option<RouteRow>, StoreError> {
        let tenant_row = match tenant {
            Some(t) => {
                sqlx::query(
                    "SELECT * FROM routes
                     WHERE alias = $1 AND tenant_id = $2 AND enabled = TRUE
                     ORDER BY priority LIMIT 1",
                )
                .bind(alias)
                .bind(t)
                .fetch_optional(&self.pool)
                .await?
            }
            None => None,
        };
        let row = match tenant_row {
            Some(r) => Some(r),
            None => {
                sqlx::query(
                    "SELECT * FROM routes
                     WHERE alias = $1 AND tenant_id IS NULL AND enabled = TRUE
                     ORDER BY priority LIMIT 1",
                )
                .bind(alias)
                .fetch_optional(&self.pool)
                .await?
            }
        };
        row.as_ref().map(route_from_row).transpose()
    }

    async fn list_routes(&self, tenant: Option<Uuid>) -> Result<Vec<RouteRow>, StoreError> {
        let rows = match tenant {
            Some(t) => {
                sqlx::query("SELECT * FROM routes WHERE tenant_id = $1 ORDER BY alias, priority")
                    .bind(t)
                    .fetch_all(&self.pool)
                    .await?
            }
            None => {
                sqlx::query("SELECT * FROM routes ORDER BY alias, priority")
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        rows.iter().map(route_from_row).collect()
    }

    async fn delete_route(&self, alias: &str, tenant: Option<Uuid>) -> Result<(), StoreError> {
        let res = match tenant {
            Some(t) => {
                sqlx::query("DELETE FROM routes WHERE alias = $1 AND tenant_id = $2")
                    .bind(alias)
                    .bind(t)
                    .execute(&self.pool)
                    .await?
            }
            None => {
                sqlx::query("DELETE FROM routes WHERE alias = $1 AND tenant_id IS NULL")
                    .bind(alias)
                    .execute(&self.pool)
                    .await?
            }
        };
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!("route {alias}")))
        } else {
            Ok(())
        }
    }
}

// --- LogStore -----------------------------------------------------------------

#[async_trait::async_trait]
impl LogStore for PostgresStore {
    async fn insert_request_log(
        &self,
        log: NewRequestLog,
        usage: Option<NewUsage>,
    ) -> Result<Uuid, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO request_logs
               (id, request_id, virtual_key_id, tenant_id, provider, model,
                inbound_format, outbound_format, status, cached, latency_ms, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(id)
        .bind(&log.request_id)
        .bind(log.virtual_key_id)
        .bind(log.tenant_id)
        .bind(&log.provider)
        .bind(&log.model)
        .bind(&log.inbound_format)
        .bind(&log.outbound_format)
        .bind(log.status)
        .bind(log.cached)
        .bind(log.latency_ms)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        if let Some(u) = usage {
            sqlx::query(
                "INSERT INTO usage
                   (request_log_id, input_tokens, output_tokens, cache_read, cache_creation, cost_usd)
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(id)
            .bind(u.input_tokens)
            .bind(u.output_tokens)
            .bind(u.cache_read)
            .bind(u.cache_creation)
            .bind(u.cost_usd)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    async fn list_logs(
        &self,
        key_id: Option<Uuid>,
        before: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<RequestLog>, StoreError> {
        let mut qb =
            sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT * FROM request_logs WHERE 1=1");
        if let Some(k) = key_id {
            qb.push(" AND virtual_key_id = ").push_bind(k);
        }
        if let Some(b) = before {
            qb.push(" AND created_at < ").push_bind(b);
        }
        qb.push(" ORDER BY created_at DESC LIMIT ").push_bind(limit);
        let rows = qb.build().fetch_all(&self.pool).await?;
        rows.iter().map(log_from_row).collect()
    }

    async fn usage_summary(
        &self,
        key_id: Option<Uuid>,
        model: Option<&str>,
        from: Option<OffsetDateTime>,
        to: Option<OffsetDateTime>,
        group_by: Option<GroupBy>,
    ) -> Result<Vec<UsageBucket>, StoreError> {
        let group_expr: Option<&'static str> = match group_by {
            Some(GroupBy::Key) => Some("l.virtual_key_id::text"),
            Some(GroupBy::Model) => Some("l.model"),
            Some(GroupBy::Provider) => Some("l.provider"),
            Some(GroupBy::Day) => Some("l.created_at::date::text"),
            None => None,
        };
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
        if let Some(g) = group_expr {
            qb.push(g);
        } else {
            qb.push("NULL");
        }
        qb.push(
            " AS k, COUNT(*) AS requests,
              COALESCE(SUM(u.input_tokens), 0)::BIGINT  AS input_tokens,
              COALESCE(SUM(u.output_tokens), 0)::BIGINT AS output_tokens,
              COALESCE(SUM(u.cache_read), 0)::BIGINT    AS cache_read,
              COALESCE(SUM(u.cache_creation), 0)::BIGINT AS cache_creation,
              SUM(u.cost_usd)::DOUBLE PRECISION         AS cost_usd
             FROM request_logs l LEFT JOIN usage u ON u.request_log_id = l.id WHERE 1=1",
        );
        if let Some(k) = key_id {
            qb.push(" AND l.virtual_key_id = ").push_bind(k);
        }
        if let Some(m) = model {
            qb.push(" AND l.model = ").push_bind(m);
        }
        if let Some(f) = from {
            qb.push(" AND l.created_at >= ").push_bind(f);
        }
        if let Some(t) = to {
            qb.push(" AND l.created_at < ").push_bind(t);
        }
        if let Some(g) = group_expr {
            qb.push(" GROUP BY ").push(g).push(" ORDER BY ").push(g);
        }
        let rows = qb.build().fetch_all(&self.pool).await?;
        rows.iter()
            .map(|row| {
                Ok(UsageBucket {
                    key: row.try_get::<Option<String>, _>("k")?,
                    requests: row.try_get("requests")?,
                    input_tokens: row.try_get("input_tokens")?,
                    output_tokens: row.try_get("output_tokens")?,
                    cache_read: row.try_get("cache_read")?,
                    cache_creation: row.try_get("cache_creation")?,
                    cost_usd: row.try_get("cost_usd")?,
                })
            })
            .collect()
    }
}

// --- ProviderKeyStore ---------------------------------------------------------

#[async_trait::async_trait]
impl ProviderKeyStore for PostgresStore {
    async fn create_provider_key(&self, new: NewProviderKey) -> Result<ProviderKeyRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let row = sqlx::query(
            "INSERT INTO provider_keys
               (id, provider, name, api_key, base_url, models, weight, extra_headers, enabled,
                created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             RETURNING *",
        )
        .bind(Uuid::new_v4())
        .bind(&new.provider)
        .bind(&new.name)
        .bind(&new.api_key)
        .bind(&new.base_url)
        .bind(SqlxJson(&new.models))
        .bind(new.weight)
        .bind(SqlxJson(&new.extra_headers))
        .bind(new.enabled)
        .bind(now)
        .bind(now)
        .fetch_one(&self.pool)
        .await?;
        provider_key_from_row(&row)
    }

    async fn get_provider_key(&self, id: Uuid) -> Result<Option<ProviderKeyRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM provider_keys WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(provider_key_from_row).transpose()
    }

    async fn list_provider_keys(
        &self,
        provider: Option<&str>,
    ) -> Result<Vec<ProviderKeyRow>, StoreError> {
        let rows = match provider {
            Some(p) => {
                sqlx::query(
                    "SELECT * FROM provider_keys WHERE provider = $1 ORDER BY created_at, name",
                )
                .bind(p)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query("SELECT * FROM provider_keys ORDER BY provider, created_at, name")
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        rows.iter().map(provider_key_from_row).collect()
    }

    async fn update_provider_key(
        &self,
        id: Uuid,
        update: UpdateProviderKey,
    ) -> Result<ProviderKeyRow, StoreError> {
        let mut qb =
            sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE provider_keys SET updated_at = ");
        qb.push_bind(OffsetDateTime::now_utc());
        if let Some(name) = &update.name {
            qb.push(", name = ").push_bind(name.clone());
        }
        if let Some(api_key) = &update.api_key {
            qb.push(", api_key = ").push_bind(api_key.clone());
        }
        if let Some(base_url) = &update.base_url {
            qb.push(", base_url = ").push_bind(base_url.clone());
        }
        if let Some(models) = &update.models {
            qb.push(", models = ").push_bind(SqlxJson(models.clone()));
        }
        if let Some(weight) = update.weight {
            qb.push(", weight = ").push_bind(weight);
        }
        if let Some(headers) = &update.extra_headers {
            qb.push(", extra_headers = ")
                .push_bind(SqlxJson(headers.clone()));
        }
        if let Some(enabled) = update.enabled {
            qb.push(", enabled = ").push_bind(enabled);
        }
        qb.push(" WHERE id = ").push_bind(id);
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("provider_key {id}")));
        }
        self.get_provider_key(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("provider_key {id}")))
    }

    async fn delete_provider_key(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("DELETE FROM provider_keys WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!("provider_key {id}")))
        } else {
            Ok(())
        }
    }
}

// --- PluginStore --------------------------------------------------------------

#[async_trait::async_trait]
impl PluginStore for PostgresStore {
    async fn upsert_plugin(&self, new: NewPlugin) -> Result<PluginRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let row = sqlx::query(
            "INSERT INTO plugins
               (id, name, endpoint, enabled, priority, timeout_ms, failure_mode, scope, hooks,
                model_filter, config, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT (name) DO UPDATE SET
               endpoint     = EXCLUDED.endpoint,
               enabled      = EXCLUDED.enabled,
               priority     = EXCLUDED.priority,
               timeout_ms   = EXCLUDED.timeout_ms,
               failure_mode = EXCLUDED.failure_mode,
               scope        = EXCLUDED.scope,
               hooks        = EXCLUDED.hooks,
               model_filter = EXCLUDED.model_filter,
               config       = EXCLUDED.config,
               updated_at   = EXCLUDED.updated_at
             RETURNING *",
        )
        .bind(Uuid::new_v4())
        .bind(&new.name)
        .bind(&new.endpoint)
        .bind(new.enabled)
        .bind(new.priority)
        .bind(new.timeout_ms)
        .bind(&new.failure_mode)
        .bind(&new.scope)
        .bind(SqlxJson(&new.hooks))
        .bind(SqlxJson(&new.model_filter))
        .bind(SqlxJson(&new.config))
        .bind(now)
        .bind(now)
        .fetch_one(&self.pool)
        .await?;
        plugin_from_row(&row)
    }

    async fn get_plugin(&self, id: Uuid) -> Result<Option<PluginRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM plugins WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(plugin_from_row).transpose()
    }

    async fn list_plugins(&self) -> Result<Vec<PluginRow>, StoreError> {
        let rows = sqlx::query("SELECT * FROM plugins ORDER BY priority, name")
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(plugin_from_row).collect()
    }

    async fn update_plugin(&self, id: Uuid, update: UpdatePlugin) -> Result<PluginRow, StoreError> {
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE plugins SET updated_at = ");
        qb.push_bind(OffsetDateTime::now_utc());
        if let Some(endpoint) = &update.endpoint {
            qb.push(", endpoint = ").push_bind(endpoint.clone());
        }
        if let Some(enabled) = update.enabled {
            qb.push(", enabled = ").push_bind(enabled);
        }
        if let Some(priority) = update.priority {
            qb.push(", priority = ").push_bind(priority);
        }
        if let Some(timeout_ms) = update.timeout_ms {
            qb.push(", timeout_ms = ").push_bind(timeout_ms);
        }
        if let Some(failure_mode) = &update.failure_mode {
            qb.push(", failure_mode = ").push_bind(failure_mode.clone());
        }
        if let Some(scope) = &update.scope {
            qb.push(", scope = ").push_bind(scope.clone());
        }
        if let Some(hooks) = &update.hooks {
            qb.push(", hooks = ").push_bind(SqlxJson(hooks.clone()));
        }
        if let Some(filter) = &update.model_filter {
            qb.push(", model_filter = ")
                .push_bind(SqlxJson(filter.clone()));
        }
        if let Some(cfg) = &update.config {
            qb.push(", config = ").push_bind(SqlxJson(cfg.clone()));
        }
        qb.push(" WHERE id = ").push_bind(id);
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("plugin {id}")));
        }
        self.get_plugin(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("plugin {id}")))
    }

    async fn delete_plugin(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("DELETE FROM plugins WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!("plugin {id}")))
        } else {
            Ok(())
        }
    }
}

// --- ProviderStore ------------------------------------------------------------

#[async_trait::async_trait]
impl ProviderStore for PostgresStore {
    async fn upsert_provider(&self, new: NewProvider) -> Result<ProviderRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let row = sqlx::query(
            "INSERT INTO providers
               (id, name, provider_type, base_url, default_headers, timeout_secs, max_retries,
                plugins, enabled, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             ON CONFLICT (name) DO UPDATE SET
               provider_type   = EXCLUDED.provider_type,
               base_url        = EXCLUDED.base_url,
               default_headers = EXCLUDED.default_headers,
               timeout_secs    = EXCLUDED.timeout_secs,
               max_retries     = EXCLUDED.max_retries,
               plugins         = EXCLUDED.plugins,
               enabled         = EXCLUDED.enabled,
               updated_at      = EXCLUDED.updated_at
             RETURNING *",
        )
        .bind(Uuid::new_v4())
        .bind(&new.name)
        .bind(&new.provider_type)
        .bind(&new.base_url)
        .bind(SqlxJson(&new.default_headers))
        .bind(new.timeout_secs)
        .bind(new.max_retries)
        .bind(SqlxJson(&new.plugins))
        .bind(new.enabled)
        .bind(now)
        .bind(now)
        .fetch_one(&self.pool)
        .await?;
        provider_from_row(&row)
    }

    async fn get_provider(&self, name: &str) -> Result<Option<ProviderRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM providers WHERE name = $1")
            .bind(name)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(provider_from_row).transpose()
    }

    async fn list_providers(&self) -> Result<Vec<ProviderRow>, StoreError> {
        let rows = sqlx::query("SELECT * FROM providers ORDER BY name")
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(provider_from_row).collect()
    }

    async fn update_provider(
        &self,
        name: &str,
        update: UpdateProvider,
    ) -> Result<ProviderRow, StoreError> {
        let mut qb =
            sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE providers SET updated_at = ");
        qb.push_bind(OffsetDateTime::now_utc());
        if let Some(pt) = &update.provider_type {
            qb.push(", provider_type = ").push_bind(pt.clone());
        }
        if let Some(url) = &update.base_url {
            qb.push(", base_url = ").push_bind(url.clone());
        }
        if let Some(headers) = &update.default_headers {
            qb.push(", default_headers = ")
                .push_bind(SqlxJson(headers.clone()));
        }
        if let Some(t) = update.timeout_secs {
            qb.push(", timeout_secs = ").push_bind(t);
        }
        if let Some(r) = update.max_retries {
            qb.push(", max_retries = ").push_bind(r);
        }
        if let Some(plugins) = &update.plugins {
            qb.push(", plugins = ").push_bind(SqlxJson(plugins.clone()));
        }
        if let Some(enabled) = update.enabled {
            qb.push(", enabled = ").push_bind(enabled);
        }
        qb.push(" WHERE name = ").push_bind(name);
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("provider {name}")));
        }
        self.get_provider(name)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("provider {name}")))
    }

    async fn delete_provider(&self, name: &str) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM provider_keys WHERE provider = $1")
            .bind(name)
            .execute(&self.pool)
            .await?;
        let res = sqlx::query("DELETE FROM providers WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            Err(StoreError::NotFound(format!("provider {name}")))
        } else {
            Ok(())
        }
    }
}

//! SQLite backend (`DESIGN.md` §11.2 fallback/dev) for the config tables.
//!
//! UUIDs and JSON columns are stored as `TEXT` (§11.3 SQLite shapes); this module parses them back
//! to typed Rust at the row boundary. Timestamps bind via sqlx's `time` support (RFC3339 `TEXT`).

use async_trait::async_trait;
use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use std::str::FromStr;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::StoreError;
use crate::migrate::run_sqlite;
use crate::model::{
    GroupBy, ModelRow, NewModel, NewPlugin, NewProvider, NewProviderKey, NewRequestLog, NewRoute,
    NewUsage, NewVirtualKey, PluginRow, ProviderKeyRow, ProviderRow, RequestLog, RouteRow,
    UpdateKey, UpdatePlugin, UpdateProvider, UpdateProviderKey, UsageBucket, VirtualKey,
};
use crate::store::{
    KeyStore, LogStore, ModelStore, PluginStore, ProviderKeyStore, ProviderStore, RouteStore,
};

/// A SQLite-backed store holding a connection pool.
#[derive(Clone)]
pub struct SqliteStore {
    pool: SqlitePool,
}

impl SqliteStore {
    /// Open a pool at `url` (e.g. `sqlite::memory:` or `sqlite://./unillm.db`) and apply migrations.
    ///
    /// sqlx 0.9 defaults to `create_if_missing(false)`, so a missing file errors with
    /// `SQLITE_CANTOPEN` (code 14). The SQLite dev backend is expected to create the file, so we
    /// force it on here; `sqlite::memory:` is unaffected. Callers therefore don't need `?mode=rwc`.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        Self::from_pool(pool_at(url).await?).await
    }

    /// Like [`connect`](Self::connect) but skips migrations — for prod where migrations run via
    /// `sqlx migrate run` in CI (`UNILLM_RUN_MIGRATIONS=false`, `DESIGN.md` §21).
    pub async fn connect_without_migrations(url: &str) -> Result<Self, StoreError> {
        Ok(Self {
            pool: pool_at(url).await?,
        })
    }

    /// Adopt an existing pool and apply migrations (useful for tests / shared pools).
    pub async fn from_pool(pool: SqlitePool) -> Result<Self, StoreError> {
        run_sqlite(&pool).await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

/// Open a `SqlitePool` at `url` with `create_if_missing(true)` (the dev backend creates the file).
async fn pool_at(url: &str) -> Result<SqlitePool, StoreError> {
    let opts = SqliteConnectOptions::from_str(url)?.create_if_missing(true);
    Ok(SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(opts)
        .await?)
}

// --- row mapping (TEXT/JSON → typed Rust) -------------------------------------

/// Serialize `v` as JSON, falling back to an empty JSON array on failure (every call site binds an
/// array column).
fn json_str<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "[]".into())
}

fn uuid_col(row: &SqliteRow, col: &str) -> Result<Uuid, StoreError> {
    Uuid::parse_str(&row.try_get::<String, _>(col)?)
        .map_err(|e| StoreError::Invalid(format!("{col}: {e}")))
}

fn opt_uuid_col(row: &SqliteRow, col: &str) -> Result<Option<Uuid>, StoreError> {
    row.try_get::<Option<String>, _>(col)?
        .map(|s| Uuid::parse_str(&s).map_err(|e| StoreError::Invalid(format!("{col}: {e}"))))
        .transpose()
}

fn json_col<T: serde::de::DeserializeOwned>(row: &SqliteRow, col: &str) -> Result<T, StoreError> {
    serde_json::from_str(&row.try_get::<String, _>(col)?)
        .map_err(|e| StoreError::Invalid(format!("{col}: {e}")))
}

fn opt_json_col<T: serde::de::DeserializeOwned>(
    row: &SqliteRow,
    col: &str,
) -> Result<Option<T>, StoreError> {
    row.try_get::<Option<String>, _>(col)?
        .map(|s| serde_json::from_str(&s).map_err(|e| StoreError::Invalid(format!("{col}: {e}"))))
        .transpose()
}

fn key_from_row(row: &SqliteRow) -> Result<VirtualKey, StoreError> {
    Ok(VirtualKey {
        id: uuid_col(row, "id")?,
        key_hash: row.try_get("key_hash")?,
        key_prefix: row.try_get("key_prefix")?,
        tenant_id: uuid_col(row, "tenant_id")?,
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

fn model_from_row(row: &SqliteRow) -> Result<ModelRow, StoreError> {
    Ok(ModelRow {
        id: uuid_col(row, "id")?,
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

fn route_from_row(row: &SqliteRow) -> Result<RouteRow, StoreError> {
    Ok(RouteRow {
        alias: row.try_get("alias")?,
        tenant_id: opt_uuid_col(row, "tenant_id")?,
        provider: row.try_get("provider")?,
        native_model: row.try_get("native_model")?,
        fallback: json_col(row, "fallback")?,
        plugins: json_col(row, "plugins")?,
        priority: row.try_get("priority")?,
        enabled: row.try_get("enabled")?,
    })
}

fn provider_from_row(row: &SqliteRow) -> Result<ProviderRow, StoreError> {
    Ok(ProviderRow {
        id: uuid_col(row, "id")?,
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

fn provider_key_from_row(row: &SqliteRow) -> Result<ProviderKeyRow, StoreError> {
    Ok(ProviderKeyRow {
        id: uuid_col(row, "id")?,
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

fn plugin_from_row(row: &SqliteRow) -> Result<PluginRow, StoreError> {
    Ok(PluginRow {
        id: uuid_col(row, "id")?,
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

// --- KeyStore ----------------------------------------------------------------

#[async_trait]
impl KeyStore for SqliteStore {
    async fn create_key(&self, new: NewVirtualKey) -> Result<VirtualKey, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let scopes = json_str(&new.scopes);
        let allow = new.model_allowlist.as_ref().map(json_str);
        sqlx::query(
            "INSERT INTO virtual_keys
               (id, key_hash, key_prefix, tenant_id, scopes, model_allowlist,
                budget_daily_tokens, rpm, tpm, max_concurrency, created_at, expires_at, revoked_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
        )
        .bind(id.to_string())
        .bind(&new.key_hash)
        .bind(&new.key_prefix)
        .bind(new.tenant_id.to_string())
        .bind(&scopes)
        .bind(&allow)
        .bind(new.budget_daily_tokens)
        .bind(new.rpm)
        .bind(new.tpm)
        .bind(new.max_concurrency)
        .bind(now)
        .bind(new.expires_at)
        .execute(&self.pool)
        .await?;
        Ok(VirtualKey {
            id,
            key_hash: new.key_hash,
            key_prefix: new.key_prefix,
            tenant_id: new.tenant_id,
            scopes: new.scopes,
            model_allowlist: new.model_allowlist,
            budget_daily_tokens: new.budget_daily_tokens,
            rpm: new.rpm,
            tpm: new.tpm,
            max_concurrency: new.max_concurrency,
            created_at: now,
            expires_at: new.expires_at,
            revoked_at: None,
        })
    }

    async fn find_by_hash(&self, key_hash: &str) -> Result<Option<VirtualKey>, StoreError> {
        let row = sqlx::query("SELECT * FROM virtual_keys WHERE key_hash = ?")
            .bind(key_hash)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(key_from_row).transpose()
    }

    async fn list_keys(&self, tenant: Option<Uuid>) -> Result<Vec<VirtualKey>, StoreError> {
        let rows = match tenant {
            Some(t) => {
                sqlx::query("SELECT * FROM virtual_keys WHERE tenant_id = ? ORDER BY created_at")
                    .bind(t.to_string())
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
        let row = sqlx::query("SELECT * FROM virtual_keys WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(key_from_row).transpose()
    }

    async fn update_key(&self, id: Uuid, update: UpdateKey) -> Result<VirtualKey, StoreError> {
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new("UPDATE virtual_keys SET ");
        let mut sep = "";
        if let Some(scopes) = &update.scopes {
            qb.push(sep).push(" scopes = ").push_bind(json_str(scopes));
            sep = ", ";
        }
        if let Some(allow) = &update.model_allowlist {
            qb.push(sep)
                .push(" model_allowlist = ")
                .push_bind(json_str(allow));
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
            // No fields to update.
            return self
                .get_key(id)
                .await?
                .ok_or_else(|| StoreError::NotFound(format!("key {id}")));
        }
        qb.push(" WHERE id = ").push_bind(id.to_string());
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("key {id}")));
        }
        self.get_key(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("key {id}")))
    }

    async fn revoke_key(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("UPDATE virtual_keys SET revoked_at = ? WHERE id = ?")
            .bind(OffsetDateTime::now_utc())
            .bind(id.to_string())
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

#[async_trait]
impl ModelStore for SqliteStore {
    async fn upsert_model(&self, new: NewModel) -> Result<ModelRow, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        sqlx::query(
            "INSERT INTO models
               (id, provider, native_model, display_name, context_window, max_output,
                price_in, price_out, price_cache_read, enabled, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(provider, native_model) DO UPDATE SET
               display_name = excluded.display_name,
               context_window = excluded.context_window,
               max_output    = excluded.max_output,
               price_in      = excluded.price_in,
               price_out     = excluded.price_out,
               price_cache_read = excluded.price_cache_read,
               enabled       = excluded.enabled",
        )
        .bind(id.to_string())
        .bind(&new.provider)
        .bind(&new.native_model)
        .bind(&new.display_name)
        .bind(new.context_window)
        .bind(new.max_output)
        .bind(new.price_in)
        .bind(new.price_out)
        .bind(new.price_cache_read)
        .bind(new.enabled)
        .bind(now)
        .execute(&self.pool)
        .await?;
        self.get_model(&new.provider, &new.native_model)
            .await?
            .ok_or_else(|| StoreError::Invalid("upsert did not produce a row".into()))
    }

    async fn get_model(
        &self,
        provider: &str,
        native_model: &str,
    ) -> Result<Option<ModelRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM models WHERE provider = ? AND native_model = ?")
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
        let res = sqlx::query("DELETE FROM models WHERE provider = ? AND native_model = ?")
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

#[async_trait]
impl RouteStore for SqliteStore {
    async fn upsert_route(&self, new: NewRoute) -> Result<RouteRow, StoreError> {
        let fallback = json_str(&new.fallback);
        let plugins = json_str(&new.plugins);
        // Replace any existing row for this (alias, tenant_id). NULL tenant_id compares via IS NULL.
        match new.tenant_id {
            Some(t) => {
                sqlx::query("DELETE FROM routes WHERE alias = ? AND tenant_id = ?")
                    .bind(&new.alias)
                    .bind(t.to_string())
                    .execute(&self.pool)
                    .await?;
            }
            None => {
                sqlx::query("DELETE FROM routes WHERE alias = ? AND tenant_id IS NULL")
                    .bind(&new.alias)
                    .execute(&self.pool)
                    .await?;
            }
        }
        sqlx::query(
            "INSERT INTO routes
               (alias, tenant_id, provider, native_model, fallback, plugins, priority, enabled)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&new.alias)
        .bind(new.tenant_id.map(|t| t.to_string()))
        .bind(&new.provider)
        .bind(&new.native_model)
        .bind(&fallback)
        .bind(&plugins)
        .bind(new.priority)
        .bind(new.enabled)
        .execute(&self.pool)
        .await?;
        self.resolve(&new.alias, new.tenant_id)
            .await?
            .ok_or_else(|| StoreError::Invalid("upsert did not produce a row".into()))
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
                     WHERE alias = ? AND tenant_id = ? AND enabled = 1
                     ORDER BY priority LIMIT 1",
                )
                .bind(alias)
                .bind(t.to_string())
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
                     WHERE alias = ? AND tenant_id IS NULL AND enabled = 1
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
                sqlx::query("SELECT * FROM routes WHERE tenant_id = ? ORDER BY alias, priority")
                    .bind(t.to_string())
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
                sqlx::query("DELETE FROM routes WHERE alias = ? AND tenant_id = ?")
                    .bind(alias)
                    .bind(t.to_string())
                    .execute(&self.pool)
                    .await?
            }
            None => {
                sqlx::query("DELETE FROM routes WHERE alias = ? AND tenant_id IS NULL")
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

// --- LogStore ----------------------------------------------------------------

fn log_from_row(row: &SqliteRow) -> Result<RequestLog, StoreError> {
    Ok(RequestLog {
        id: uuid_col(row, "id")?,
        request_id: row.try_get("request_id")?,
        virtual_key_id: uuid_col(row, "virtual_key_id")?,
        tenant_id: uuid_col(row, "tenant_id")?,
        provider: row.try_get("provider")?,
        model: row.try_get("model")?,
        inbound_format: row.try_get("inbound_format")?,
        outbound_format: row.try_get("outbound_format")?,
        status: row.try_get("status")?,
        cached: row.try_get::<i64, _>("cached")? != 0,
        latency_ms: row.try_get("latency_ms")?,
        created_at: row.try_get("created_at")?,
    })
}

#[async_trait]
impl LogStore for SqliteStore {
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
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(id.to_string())
        .bind(&log.request_id)
        .bind(log.virtual_key_id.to_string())
        .bind(log.tenant_id.to_string())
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
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(id.to_string())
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
        // QueryBuilder keeps every value bound (never interpolated) while letting filters compose.
        let mut qb =
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT * FROM request_logs WHERE 1=1");
        if let Some(k) = key_id {
            qb.push(" AND virtual_key_id = ").push_bind(k.to_string());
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
        // The group expression is chosen from a fixed enum (never user text), so pushing it is safe;
        // all filter values bind as parameters.
        let group_expr: Option<&'static str> = match group_by {
            Some(GroupBy::Key) => Some("l.virtual_key_id"),
            Some(GroupBy::Model) => Some("l.model"),
            Some(GroupBy::Provider) => Some("l.provider"),
            Some(GroupBy::Day) => Some("substr(l.created_at, 1, 10)"),
            None => None,
        };
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT ");
        if let Some(g) = group_expr {
            qb.push(g);
        } else {
            qb.push("NULL");
        }
        qb.push(
            " AS k, COUNT(*) AS requests,
              COALESCE(SUM(u.input_tokens), 0)  AS input_tokens,
              COALESCE(SUM(u.output_tokens), 0) AS output_tokens,
              COALESCE(SUM(u.cache_read), 0)    AS cache_read,
              COALESCE(SUM(u.cache_creation), 0) AS cache_creation,
              SUM(u.cost_usd)                   AS cost_usd
             FROM request_logs l LEFT JOIN usage u ON u.request_log_id = l.id WHERE 1=1",
        );
        if let Some(k) = key_id {
            qb.push(" AND l.virtual_key_id = ").push_bind(k.to_string());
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

#[async_trait]
impl ProviderKeyStore for SqliteStore {
    async fn create_provider_key(&self, new: NewProviderKey) -> Result<ProviderKeyRow, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let models = json_str(&new.models);
        let headers = serde_json::to_string(&new.extra_headers).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT INTO provider_keys
               (id, provider, name, api_key, base_url, models, weight, extra_headers, enabled,
                created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(id.to_string())
        .bind(&new.provider)
        .bind(&new.name)
        .bind(&new.api_key)
        .bind(&new.base_url)
        .bind(&models)
        .bind(new.weight)
        .bind(&headers)
        .bind(new.enabled)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(ProviderKeyRow {
            id,
            provider: new.provider,
            name: new.name,
            api_key: new.api_key,
            base_url: new.base_url,
            models: new.models,
            weight: new.weight,
            extra_headers: new.extra_headers,
            enabled: new.enabled,
            created_at: now,
            updated_at: now,
        })
    }

    async fn get_provider_key(&self, id: Uuid) -> Result<Option<ProviderKeyRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM provider_keys WHERE id = ?")
            .bind(id.to_string())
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
                    "SELECT * FROM provider_keys WHERE provider = ? ORDER BY created_at, name",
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
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("UPDATE provider_keys SET updated_at = ");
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
            qb.push(", models = ").push_bind(json_str(models));
        }
        if let Some(weight) = update.weight {
            qb.push(", weight = ").push_bind(weight);
        }
        if let Some(headers) = &update.extra_headers {
            let s = serde_json::to_string(headers).unwrap_or_else(|_| "{}".into());
            qb.push(", extra_headers = ").push_bind(s);
        }
        if let Some(enabled) = update.enabled {
            qb.push(", enabled = ").push_bind(enabled);
        }
        qb.push(" WHERE id = ").push_bind(id.to_string());
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("provider_key {id}")));
        }
        self.get_provider_key(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("provider_key {id}")))
    }

    async fn delete_provider_key(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("DELETE FROM provider_keys WHERE id = ?")
            .bind(id.to_string())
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

#[async_trait]
impl PluginStore for SqliteStore {
    async fn upsert_plugin(&self, new: NewPlugin) -> Result<PluginRow, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let hooks = json_str(&new.hooks);
        let filter = json_str(&new.model_filter);
        let cfg = serde_json::to_string(&new.config).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT INTO plugins
               (id, name, endpoint, enabled, priority, timeout_ms, failure_mode, scope, hooks,
                model_filter, config, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(name) DO UPDATE SET
               endpoint     = excluded.endpoint,
               enabled      = excluded.enabled,
               priority     = excluded.priority,
               timeout_ms   = excluded.timeout_ms,
               failure_mode = excluded.failure_mode,
               scope        = excluded.scope,
               hooks        = excluded.hooks,
               model_filter = excluded.model_filter,
               config       = excluded.config,
               updated_at   = excluded.updated_at",
        )
        .bind(id.to_string())
        .bind(&new.name)
        .bind(&new.endpoint)
        .bind(new.enabled)
        .bind(new.priority)
        .bind(new.timeout_ms)
        .bind(&new.failure_mode)
        .bind(&new.scope)
        .bind(&hooks)
        .bind(&filter)
        .bind(&cfg)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        let row = sqlx::query("SELECT * FROM plugins WHERE name = ?")
            .bind(&new.name)
            .fetch_one(&self.pool)
            .await?;
        plugin_from_row(&row)
    }

    async fn get_plugin(&self, id: Uuid) -> Result<Option<PluginRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM plugins WHERE id = ?")
            .bind(id.to_string())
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
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new("UPDATE plugins SET updated_at = ");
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
            qb.push(", hooks = ").push_bind(json_str(hooks));
        }
        if let Some(filter) = &update.model_filter {
            qb.push(", model_filter = ").push_bind(json_str(filter));
        }
        if let Some(cfg) = &update.config {
            let s = serde_json::to_string(cfg).unwrap_or_else(|_| "{}".into());
            qb.push(", config = ").push_bind(s);
        }
        qb.push(" WHERE id = ").push_bind(id.to_string());
        let res = qb.build().execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("plugin {id}")));
        }
        self.get_plugin(id)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("plugin {id}")))
    }

    async fn delete_plugin(&self, id: Uuid) -> Result<(), StoreError> {
        let res = sqlx::query("DELETE FROM plugins WHERE id = ?")
            .bind(id.to_string())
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

#[async_trait]
impl ProviderStore for SqliteStore {
    async fn upsert_provider(&self, new: NewProvider) -> Result<ProviderRow, StoreError> {
        let id = Uuid::new_v4();
        let now = OffsetDateTime::now_utc();
        let headers = serde_json::to_string(&new.default_headers).unwrap_or_else(|_| "{}".into());
        let plugins = json_str(&new.plugins);
        sqlx::query(
            "INSERT INTO providers
               (id, name, provider_type, base_url, default_headers, timeout_secs, max_retries,
                plugins, enabled, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(name) DO UPDATE SET
               provider_type   = excluded.provider_type,
               base_url        = excluded.base_url,
               default_headers = excluded.default_headers,
               timeout_secs    = excluded.timeout_secs,
               max_retries     = excluded.max_retries,
               plugins         = excluded.plugins,
               enabled         = excluded.enabled,
               updated_at      = excluded.updated_at",
        )
        .bind(id.to_string())
        .bind(&new.name)
        .bind(&new.provider_type)
        .bind(&new.base_url)
        .bind(&headers)
        .bind(new.timeout_secs)
        .bind(new.max_retries)
        .bind(&plugins)
        .bind(new.enabled)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        let row = sqlx::query("SELECT * FROM providers WHERE name = ?")
            .bind(&new.name)
            .fetch_one(&self.pool)
            .await?;
        provider_from_row(&row)
    }

    async fn get_provider(&self, name: &str) -> Result<Option<ProviderRow>, StoreError> {
        let row = sqlx::query("SELECT * FROM providers WHERE name = ?")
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
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new("UPDATE providers SET updated_at = ");
        qb.push_bind(OffsetDateTime::now_utc());
        if let Some(pt) = &update.provider_type {
            qb.push(", provider_type = ").push_bind(pt.clone());
        }
        if let Some(url) = &update.base_url {
            qb.push(", base_url = ").push_bind(url.clone());
        }
        if let Some(headers) = &update.default_headers {
            let s = serde_json::to_string(headers).unwrap_or_else(|_| "{}".into());
            qb.push(", default_headers = ").push_bind(s);
        }
        if let Some(t) = update.timeout_secs {
            qb.push(", timeout_secs = ").push_bind(t);
        }
        if let Some(r) = update.max_retries {
            qb.push(", max_retries = ").push_bind(r);
        }
        if let Some(plugins) = &update.plugins {
            qb.push(", plugins = ").push_bind(json_str(plugins));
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
        sqlx::query("DELETE FROM provider_keys WHERE provider = ?")
            .bind(name)
            .execute(&self.pool)
            .await?;
        let res = sqlx::query("DELETE FROM providers WHERE name = ?")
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

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use crate::SqliteStore;
    use crate::model::{FallbackTarget, GroupBy, NewRequestLog, NewUsage};
    use crate::store::{KeyStore, LogStore};

    #[test]
    fn fallback_target_round_trips_json() {
        let f = FallbackTarget {
            provider: "openai".into(),
            native_model: "gpt-4o".into(),
        };
        let s = serde_json::to_string(&vec![f.clone()]).unwrap();
        let back: Vec<FallbackTarget> = serde_json::from_str(&s).unwrap();
        assert_eq!(back, vec![f]);
    }

    fn log(req: &str, key: Uuid, tenant: Uuid, model: &str, status: i16) -> NewRequestLog {
        NewRequestLog {
            request_id: req.into(),
            virtual_key_id: key,
            tenant_id: tenant,
            provider: "openai".into(),
            model: model.into(),
            inbound_format: "openai_chat".into(),
            outbound_format: "openai_chat".into(),
            status,
            cached: false,
            latency_ms: Some(42),
        }
    }

    #[tokio::test]
    async fn connect_without_migrations_skips_tables() {
        // §21: the no-migrations path opens the pool but does NOT create the schema.
        let store = SqliteStore::connect_without_migrations("sqlite::memory:")
            .await
            .unwrap();
        assert!(
            store.list_keys(None).await.is_err(),
            "tables should not exist"
        );
    }

    #[tokio::test]
    async fn log_store_inserts_lists_and_aggregates() {
        let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let tenant = Uuid::new_v4();

        // key A: one success with usage, one error without usage (same model).
        store
            .insert_request_log(
                log("req-1", a, tenant, "gpt-4o", 200),
                Some(NewUsage {
                    input_tokens: 100,
                    output_tokens: 50,
                    cache_read: 0,
                    cache_creation: 0,
                    cost_usd: Some(0.001),
                }),
            )
            .await
            .unwrap();
        store
            .insert_request_log(log("req-2", a, tenant, "gpt-4o", 500), None)
            .await
            .unwrap();
        // key B: one success with a different model.
        store
            .insert_request_log(
                log("req-3", b, tenant, "claude-3", 200),
                Some(NewUsage {
                    input_tokens: 200,
                    output_tokens: 100,
                    cache_read: 10,
                    cache_creation: 0,
                    cost_usd: Some(0.002),
                }),
            )
            .await
            .unwrap();

        // list_logs filters by key.
        assert_eq!(store.list_logs(Some(a), None, 10).await.unwrap().len(), 2);
        assert_eq!(store.list_logs(Some(b), None, 10).await.unwrap().len(), 1);
        assert_eq!(store.list_logs(None, None, 10).await.unwrap().len(), 3);

        // Ungrouped usage for key A: 2 requests, only req-1 had tokens.
        let total = store
            .usage_summary(Some(a), None, None, None, None)
            .await
            .unwrap();
        assert_eq!(total.len(), 1);
        assert_eq!(total[0].requests, 2);
        assert_eq!(total[0].input_tokens, 100);
        assert_eq!(total[0].output_tokens, 50);
        assert_eq!(total[0].cost_usd, Some(0.001));
        assert_eq!(total[0].key, None);

        // Grouped by model across all keys: two distinct models.
        let by_model = store
            .usage_summary(None, None, None, None, Some(GroupBy::Model))
            .await
            .unwrap();
        assert_eq!(by_model.len(), 2);
        let claude = by_model
            .iter()
            .find(|x| x.key.as_deref() == Some("claude-3"))
            .unwrap();
        assert_eq!(claude.input_tokens, 200);
        assert_eq!(claude.cache_read, 10);

        // Filter by model.
        let gpt = store
            .usage_summary(None, Some("gpt-4o"), None, None, None)
            .await
            .unwrap();
        assert_eq!(gpt.len(), 1);
        assert_eq!(gpt[0].requests, 2);
    }
}

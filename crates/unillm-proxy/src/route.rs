//! Routing & alias resolution (`DESIGN.md` §10.2).
//!
//! A model alias resolves — via `RouteStore` — to an ordered chain of [`RouteTarget`]s: the
//! primary followed by its fallbacks. Each target identifies a **Provider** by name (built-in like
//! `"openai"` or custom like `"macmini-qwen"`) plus its underlying protocol `ProviderId`.

use serde_json::Value;
use unillm_core::ir::ModelRef;
use unillm_core::{CoreError, ProviderId};
use unillm_storage::RouteRow;

use crate::provider_pool::{ProviderRegistry, provider_snake};

/// A single backend target referencing a named Provider pool and model.
#[derive(Debug, Clone)]
pub struct RouteTarget {
    /// Logical provider name (matches `providers.name`, e.g. `"openai"`, `"macmini-qwen"`).
    pub provider_name: String,
    /// Wire protocol type (`openai` / `anthropic` / `openrouter` / `deepseek`).
    pub provider: ProviderId,
    pub native_model: String,
}

impl RouteTarget {
    pub fn builtin(provider: ProviderId, native_model: String) -> Self {
        Self {
            provider_name: provider_snake(provider).to_string(),
            provider,
            native_model,
        }
    }

    pub fn effective_provider_name(&self) -> String {
        if self.provider_name.trim().is_empty() {
            provider_snake(self.provider).to_string()
        } else {
            self.provider_name.to_ascii_lowercase()
        }
    }
}

/// Parse a built-in provider string (snake_case `ProviderId`) into the enum.
fn parse_provider(s: &str) -> Result<ProviderId, CoreError> {
    serde_json::from_value::<ProviderId>(Value::String(s.to_ascii_lowercase())).map_err(|_| {
        CoreError::InvalidRequest {
            message: format!("unknown provider '{s}'"),
        }
    })
}

/// Flatten a [`RouteRow`] using only built-in provider names.
pub fn row_to_chain(row: &RouteRow) -> Result<Vec<RouteTarget>, CoreError> {
    let mut chain = vec![RouteTarget {
        provider_name: row.provider.to_ascii_lowercase(),
        provider: parse_provider(&row.provider)?,
        native_model: row.native_model.clone(),
    }];
    for f in &row.fallback {
        chain.push(RouteTarget {
            provider_name: f.provider.to_ascii_lowercase(),
            provider: parse_provider(&f.provider)?,
            native_model: f.native_model.clone(),
        });
    }
    Ok(chain)
}

async fn resolve_one(
    name: &str,
    model: &str,
    registry: &ProviderRegistry,
) -> Result<RouteTarget, CoreError> {
    let lower = name.to_ascii_lowercase();
    let pid = match registry.provider_type(&lower).await {
        Some(p) => p,
        None => parse_provider(&lower)?,
    };
    Ok(RouteTarget {
        provider_name: lower,
        provider: pid,
        native_model: model.to_string(),
    })
}

/// Flatten a [`RouteRow`], resolving custom named Providers through [`ProviderRegistry`] first.
pub async fn row_to_chain_with_registry(
    row: &RouteRow,
    registry: &ProviderRegistry,
) -> Result<Vec<RouteTarget>, CoreError> {
    let mut chain = vec![resolve_one(&row.provider, &row.native_model, registry).await?];
    for f in &row.fallback {
        chain.push(resolve_one(&f.provider, &f.native_model, registry).await?);
    }
    Ok(chain)
}

/// The client-facing model identifier of a [`ModelRef`].
pub fn model_id(model: &ModelRef) -> String {
    match model {
        ModelRef::Alias(alias) => alias.clone(),
        ModelRef::Explicit { model, .. } => model.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use unillm_storage::model::FallbackTarget;

    #[test]
    fn row_flattens_to_primary_then_fallbacks() {
        let row = RouteRow {
            alias: "fast".into(),
            tenant_id: None,
            provider: "openai".into(),
            native_model: "gpt-4o-mini".into(),
            fallback: vec![FallbackTarget {
                provider: "anthropic".into(),
                native_model: "claude".into(),
            }],
            plugins: vec![],
            priority: 0,
            enabled: true,
        };
        let chain = row_to_chain(&row).unwrap();
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[0].provider, ProviderId::Openai);
        assert_eq!(chain[0].provider_name, "openai");
        assert_eq!(chain[1].provider, ProviderId::Anthropic);
    }

    #[test]
    fn unknown_provider_is_invalid_request() {
        let row = RouteRow {
            alias: "x".into(),
            tenant_id: None,
            provider: "not-a-provider".into(),
            native_model: "m".into(),
            fallback: vec![],
            plugins: vec![],
            priority: 0,
            enabled: true,
        };
        assert!(matches!(
            row_to_chain(&row),
            Err(CoreError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn model_id_alias_vs_explicit() {
        assert_eq!(model_id(&ModelRef::Alias("gpt-4o".into())), "gpt-4o");
        assert_eq!(
            model_id(&ModelRef::Explicit {
                provider: ProviderId::Openai,
                model: "gpt-4o".into()
            }),
            "gpt-4o"
        );
    }
}

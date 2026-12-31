//! unillm-proxy: the universal bidirectional translator (`DESIGN.md` §10).
//!
//! Accepts any inbound client format (OpenAI Chat Completions, Anthropic Messages, or canonical),
//! normalizes to the canonical IR, routes to a backend via [`unillm_core`], and returns any outbound
//! format. In-memory only (no DB/Redis/keys/RL — M4).

pub mod admin;
pub mod cli;
pub mod cli_format;
pub mod config;
pub mod inbound;
pub mod metrics;
pub mod middleware;
pub mod openapi;
pub mod outbound;
pub mod plugin_provider;
pub mod presets;
pub mod provider_pool;
pub mod route;
pub mod server;
pub mod ui;

pub use inbound::{Format, detect_format, parse_request};
pub use outbound::build_response;
pub use provider_pool::{
    CooldownConfig, KeyHealthSnapshot, ProviderBackendKind, ProviderKeySpec, ProviderRegistry,
    ProviderSnapshot, ProviderSpec,
};
pub use route::{RouteTarget, row_to_chain, row_to_chain_with_registry};
pub use server::{AppState, build_app};

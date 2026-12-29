//! unillm-core: the canonical IR, error model, provider adapters, SSE codec, and cache logic.
//!
//! Shared by the Python SDK and the proxy so all normalization lives in exactly one place
//! (`DESIGN.md` §3). This milestone (M0) implements the canonical data model (`DESIGN.md` §4) and
//! error catalog (`DESIGN.md` §15); provider adapters, the SSE codec, and cache logic arrive in M1.

pub mod cache;
pub mod error;
pub mod http;
pub mod ir;
pub mod provider;
pub mod providers;
pub mod retry;
pub mod sse;
pub mod stream;
pub mod stream_decode;

pub use cache::normalize_usage;
pub use error::CoreError;
pub use http::{Client, UpstreamFailure, parse_retry_after};
pub use ir::{
    Breakpoint, CacheControl, CacheStrategy, Content, ContentBlock, ImageSource, Item, ModelRef,
    ProviderId, Request, Response, Role, StopReason, ToolChoice, ToolDef, Ttl, Usage,
};
pub use provider::{Dialect, Provider, ProviderConfig, default_base_url};
pub use providers::{Anthropic, ChatCompletions};
pub use retry::{ErrorClass, RetryPolicy, classify_error};
pub use sse::{SseFrame, SseParser, parse_sse};
pub use stream::{ResponseHeader, StreamEvent};
pub use stream_decode::{
    AnthropicDecoder, CcDecoder, StreamDecoder, decode_all, decode_anthropic, decode_cc,
};

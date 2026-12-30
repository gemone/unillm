//! Bridge between plugin-implemented providers (`unillm.plugin.v1.PluginService`) and
//! `unillm`'s canonical IR + 3-dialect converter (`openai_chat`, `anthropic`, `canonical`).
//!
//! A plugin only needs to convert its upstream (or custom native) protocol into **any one** of the
//! 3 supported formats; `unillm` handles cross-conversion across all client-facing endpoints.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

use unillm_core::http::{UpstreamFailure, parse_retry_after};
use unillm_core::ir::{Request as CanonicalRequest, Response as CanonicalResponse};
use unillm_core::provider::Provider as CoreProvider;
use unillm_core::providers::{Anthropic, ChatCompletions};
use unillm_core::sse::{SseFrame, SseParser};
use unillm_core::stream::StreamEvent;
use unillm_core::stream_decode::{AnthropicDecoder, CcDecoder, StreamDecoder};
use unillm_core::{CoreError, ProviderId};
use unillm_plugin::{Plugin, PluginConfig, pb};

use crate::inbound::Format;

/// Map a protobuf `WireFormat` enum to `unillm_proxy::Format`.
pub fn wire_format_to_format(wf: i32) -> Format {
    match pb::WireFormat::try_from(wf).unwrap_or(pb::WireFormat::OpenaiChat) {
        pb::WireFormat::Anthropic => Format::Anthropic,
        pb::WireFormat::Canonical => Format::Unillm,
        _ => Format::OpenaiChat,
    }
}

/// Map `unillm_proxy::Format` to protobuf `WireFormat`.
pub fn format_to_wire_format(fmt: Format) -> pb::WireFormat {
    match fmt {
        Format::OpenaiChat => pb::WireFormat::OpenaiChat,
        Format::Anthropic => pb::WireFormat::Anthropic,
        Format::OpenaiResponses | Format::Unillm => pb::WireFormat::Canonical,
    }
}

/// Pre-render a canonical request in all 3 formats so a plugin can pick whichever is easiest.
pub fn build_provider_request_input(
    context: pb::RequestContext,
    provider_name: &str,
    base_url: &str,
    api_key: &str,
    provider_headers: HashMap<String, String>,
    canonical: &CanonicalRequest,
) -> pb::ProviderRequestInput {
    let canonical_json = serde_json::to_vec(canonical).unwrap_or_default();
    let cc_val = ChatCompletions::new(ProviderId::Openai).build_payload(canonical);
    let openai_chat_json = serde_json::to_vec(&cc_val).unwrap_or_default();
    let ant_val = Anthropic.build_payload(canonical);
    let anthropic_json = serde_json::to_vec(&ant_val).unwrap_or_default();
    pb::ProviderRequestInput {
        context: Some(context),
        provider_name: provider_name.to_string(),
        base_url: base_url.to_string(),
        api_key: api_key.to_string(),
        provider_headers,
        stream: canonical.stream,
        canonical_request_json: canonical_json,
        openai_chat_request_json: openai_chat_json,
        anthropic_request_json: anthropic_json,
    }
}

/// Decode a provider response payload from **any one** of the 3 formats into canonical `Response`.
pub fn decode_provider_response(
    format: i32,
    payload: &[u8],
) -> Result<CanonicalResponse, CoreError> {
    let wf = pb::WireFormat::try_from(format).unwrap_or(pb::WireFormat::OpenaiChat);
    match wf {
        pb::WireFormat::Canonical => {
            serde_json::from_slice(payload).map_err(|e| CoreError::Serde {
                message: format!("invalid canonical provider response JSON: {e}"),
            })
        }
        pb::WireFormat::Anthropic => {
            let v: Value = serde_json::from_slice(payload).map_err(|e| CoreError::Serde {
                message: format!("invalid anthropic provider response JSON: {e}"),
            })?;
            Anthropic.parse_response(&v)
        }
        _ => {
            let v: Value = serde_json::from_slice(payload).map_err(|e| CoreError::Serde {
                message: format!("invalid openai_chat provider response JSON: {e}"),
            })?;
            ChatCompletions::new(ProviderId::Openai).parse_response(&v)
        }
    }
}

/// Decode a single streaming chunk/event from any one of the 3 formats into canonical `StreamEvent`s.
pub fn decode_stream_chunk(
    format: i32,
    sse_event: &str,
    payload: &[u8],
    is_done: bool,
    cc_dec: &mut CcDecoder,
    ant_dec: &mut AnthropicDecoder,
) -> Result<Vec<StreamEvent>, CoreError> {
    let wf = pb::WireFormat::try_from(format).unwrap_or(pb::WireFormat::OpenaiChat);
    match wf {
        pb::WireFormat::Canonical => {
            if is_done && payload.is_empty() {
                return Ok(vec![]);
            }
            let ev: StreamEvent =
                serde_json::from_slice(payload).map_err(|e| CoreError::Serde {
                    message: format!("invalid canonical stream event JSON: {e}"),
                })?;
            Ok(vec![ev])
        }
        pb::WireFormat::Anthropic => {
            if is_done && payload.is_empty() {
                return Ok(ant_dec.finish());
            }
            let frame = SseFrame {
                event: if sse_event.is_empty() {
                    None
                } else {
                    Some(sse_event.to_string())
                },
                data: String::from_utf8_lossy(payload).to_string(),
            };
            let mut out = ant_dec.feed_frame(&frame);
            if is_done {
                out.extend(ant_dec.finish());
            }
            Ok(out)
        }
        _ => {
            if is_done && payload.is_empty() {
                return Ok(cc_dec.finish());
            }
            let frame = SseFrame {
                event: if sse_event.is_empty() {
                    None
                } else {
                    Some(sse_event.to_string())
                },
                data: String::from_utf8_lossy(payload).to_string(),
            };
            let mut out = cc_dec.feed_frame(&frame);
            if is_done {
                out.extend(cc_dec.finish());
            }
            Ok(out)
        }
    }
}

fn is_disallowed_unpinned_host(url: &reqwest::Url) -> bool {
    let Some(raw_host) = url.host_str() else {
        return true;
    };
    let lower = raw_host.to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower == "metadata.google.internal"
        || lower == "metadata.goog"
    {
        return true;
    }
    let ip_str = lower.trim_matches(|c| c == '[' || c == ']');
    if let Ok(ip) = ip_str.parse::<std::net::IpAddr>() {
        return is_disallowed_ip(ip);
    }
    false
}

fn is_disallowed_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            let oct = v4.octets();
            v4.is_loopback()
                || v4.is_unspecified()
                || v4.is_link_local()
                || v4.is_private()
                || v4.is_multicast()
                || v4.is_broadcast()
                || (oct[0] == 100 && (oct[1] & 0b1100_0000) == 64)
        }
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_disallowed_ip(std::net::IpAddr::V4(v4));
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (seg0 & 0xfe00) == 0xfc00
                || (seg0 & 0xffc0) == 0xfe80
        }
    }
}

fn resolve_target_url(base_url: &str, raw_url: &str) -> Result<String, UpstreamFailure> {
    let trimmed = raw_url.trim();
    let bad_url = |msg: String| UpstreamFailure {
        error: CoreError::ProviderError {
            status: 502,
            message: msg,
            raw: None,
        },
        retry_after: None,
    };

    let candidate = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let parsed = reqwest::Url::parse(trimmed)
            .map_err(|e| bad_url(format!("invalid plugin provider URL '{trimmed}': {e}")))?;
        if parsed.host_str().is_none() {
            return Err(bad_url(format!(
                "plugin provider URL '{trimmed}' missing host"
            )));
        }
        if !base_url.trim().is_empty() {
            let base = reqwest::Url::parse(base_url.trim())
                .map_err(|e| bad_url(format!("invalid provider base_url '{base_url}': {e}")))?;
            if parsed.scheme() != base.scheme()
                || parsed.host_str() != base.host_str()
                || parsed.port_or_known_default() != base.port_or_known_default()
            {
                return Err(bad_url(format!(
                    "plugin provider URL '{trimmed}' origin does not match configured base_url '{base_url}'"
                )));
            }
        } else if is_disallowed_unpinned_host(&parsed) {
            return Err(bad_url(format!(
                "plugin provider URL '{trimmed}' targets a disallowed internal/metadata host without a pinned base_url"
            )));
        }
        parsed.to_string()
    } else if trimmed.contains("://") {
        return Err(bad_url(format!(
            "unsupported scheme in plugin provider URL '{trimmed}'"
        )));
    } else if trimmed.is_empty() {
        base_url.trim_end_matches('/').to_string()
    } else {
        let sep = if trimmed.starts_with('/') { "" } else { "/" };
        format!("{}{sep}{trimmed}", base_url.trim_end_matches('/'))
    };

    let final_url = reqwest::Url::parse(&candidate)
        .map_err(|e| bad_url(format!("invalid resolved plugin URL '{candidate}': {e}")))?;
    if !matches!(final_url.scheme(), "http" | "https") || final_url.host_str().is_none() {
        return Err(bad_url(format!(
            "plugin provider URL '{candidate}' must use http or https with a valid host"
        )));
    }
    Ok(final_url.to_string())
}

fn headers_to_map(headers: &HeaderMap) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for (k, v) in headers {
        if let Ok(val) = v.to_str() {
            map.insert(k.as_str().to_ascii_lowercase(), val.to_string());
        }
    }
    map
}

fn apply_map_headers(
    mut rb: reqwest::RequestBuilder,
    map: &HashMap<String, String>,
) -> reqwest::RequestBuilder {
    for (k, v) in map {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            rb = rb.header(name, val);
        }
    }
    rb
}

fn map_http_error(status: u16, message: String, retry_after: Option<Duration>) -> UpstreamFailure {
    let error = match status {
        401 | 403 => CoreError::Unauthorized { message },
        404 => CoreError::NotFound { message },
        429 => CoreError::RateLimited { message },
        400 | 422 => CoreError::InvalidRequest { message },
        _ => CoreError::ProviderError {
            status,
            message,
            raw: None,
        },
    };
    UpstreamFailure { error, retry_after }
}

const MAX_PLUGIN_HTTP_BODY: usize = 32 * 1024 * 1024;
const MAX_PLUGIN_ERROR_BODY: usize = 64 * 1024;
const MAX_PLUGIN_STREAM_LINE: usize = 4 * 1024 * 1024;

async fn read_bounded_bytes(resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>, String> {
    let mut stream = resp.bytes_stream();
    let mut buf = Vec::new();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.map_err(|e| e.to_string())?;
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "plugin provider response exceeded {max_bytes} bytes limit"
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn build_plugin_context(
    base_ctx: Option<&pb::RequestContext>,
    key_id: &str,
    plugin_cfg: &PluginConfig,
    provider_name: &str,
    model: &str,
    upstream_headers: &HashMap<String, String>,
) -> pb::RequestContext {
    let (
        request_id,
        tenant_id,
        virtual_key_id,
        inbound_format,
        outbound_format,
        model_requested,
        headers,
        metadata,
    ) = match base_ctx {
        Some(c) => (
            c.request_id.clone(),
            c.tenant_id.clone(),
            c.virtual_key_id.clone(),
            c.inbound_format.clone(),
            c.outbound_format.clone(),
            if c.model_requested.is_empty() {
                model.to_string()
            } else {
                c.model_requested.clone()
            },
            c.headers.clone(),
            c.metadata.clone(),
        ),
        None => (
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            model.to_string(),
            upstream_headers.clone(),
            HashMap::new(),
        ),
    };
    pb::RequestContext {
        request_id,
        tenant_id,
        virtual_key_id,
        inbound_format,
        outbound_format,
        model_requested,
        provider: provider_name.to_string(),
        native_model: model.to_string(),
        provider_key_id: key_id.to_string(),
        headers,
        metadata,
        plugin_config_json: serde_json::to_vec(&plugin_cfg.config).unwrap_or_default(),
    }
}

fn fallback_body(plan: &pb::HttpDispatchPlan, input: &pb::ProviderRequestInput) -> Vec<u8> {
    if !plan.body.is_empty() {
        return plan.body.clone();
    }
    match pb::WireFormat::try_from(plan.request_format).unwrap_or(pb::WireFormat::OpenaiChat) {
        pb::WireFormat::Canonical => input.canonical_request_json.clone(),
        pb::WireFormat::Anthropic => input.anthropic_request_json.clone(),
        _ => input.openai_chat_request_json.clone(),
    }
}

fn parse_provider_output(
    out: pb::ProviderResponseOutput,
) -> Result<(CanonicalResponse, HashMap<String, String>), UpstreamFailure> {
    let status = if out.status_code == 0 {
        200
    } else {
        out.status_code.min(599) as u16
    };
    if status >= 400 {
        let msg = out.error_message.unwrap_or_else(|| {
            String::from_utf8_lossy(&out.payload_json)
                .chars()
                .take(512)
                .collect()
        });
        let retry_after = out.retry_after_ms.map(Duration::from_millis);
        return Err(map_http_error(status, msg, retry_after));
    }
    let resp = decode_provider_response(out.format, &out.payload_json).map_err(|error| {
        UpstreamFailure {
            error,
            retry_after: None,
        }
    })?;
    Ok((resp, out.response_headers))
}

/// Execute a non-streaming request through a plugin-implemented provider.
#[allow(clippy::too_many_arguments)]
pub async fn execute_plugin_create(
    http: &reqwest::Client,
    plugin_cfg: &PluginConfig,
    plugin: Arc<dyn Plugin>,
    provider_name: &str,
    base_url: &str,
    api_key: &str,
    provider_headers: HashMap<String, String>,
    timeout_secs: Option<u64>,
    key_id: &str,
    base_ctx: Option<&pb::RequestContext>,
    canonical: &CanonicalRequest,
) -> Result<(CanonicalResponse, HashMap<String, String>), UpstreamFailure> {
    let mut req = canonical.clone();
    req.stream = false;
    let model_name = crate::route::model_id(&req.model);
    let ctx = build_plugin_context(
        base_ctx,
        key_id,
        plugin_cfg,
        provider_name,
        &model_name,
        &provider_headers,
    );
    let input = build_provider_request_input(
        ctx.clone(),
        provider_name,
        base_url,
        api_key,
        provider_headers,
        &req,
    );

    let plan = plugin
        .prepare_provider_request(input.clone())
        .await
        .map_err(|e| UpstreamFailure {
            error: CoreError::ProviderError {
                status: 502,
                message: format!(
                    "plugin '{}' prepare_provider_request failed: {e}",
                    plugin_cfg.name
                ),
                raw: None,
            },
            retry_after: None,
        })?;

    match plan.mode {
        Some(pb::provider_request_plan::Mode::Direct(_)) => {
            let out = plugin
                .invoke_provider(input)
                .await
                .map_err(|e| UpstreamFailure {
                    error: CoreError::ProviderError {
                        status: 502,
                        message: format!(
                            "plugin '{}' invoke_provider failed: {e}",
                            plugin_cfg.name
                        ),
                        raw: None,
                    },
                    retry_after: None,
                })?;
            parse_provider_output(out)
        }
        Some(pb::provider_request_plan::Mode::Http(http_plan)) => {
            let url = resolve_target_url(base_url, &http_plan.url)?;
            let method = Method::from_bytes(if http_plan.method.trim().is_empty() {
                b"POST"
            } else {
                http_plan.method.trim().as_bytes()
            })
            .unwrap_or(Method::POST);
            let body = fallback_body(&http_plan, &input);
            let mut rb = http.request(method, &url).body(body);
            if let Some(secs) = timeout_secs {
                rb = rb.timeout(Duration::from_secs(secs));
            }
            let has_ct = http_plan
                .headers
                .keys()
                .any(|k| k.eq_ignore_ascii_case("content-type"));
            if !has_ct {
                rb = rb.header("content-type", "application/json");
            }
            rb = apply_map_headers(rb, &http_plan.headers);
            let resp = rb.send().await.map_err(|e| UpstreamFailure {
                error: CoreError::ProviderError {
                    status: 502,
                    message: format!("plugin provider HTTP error ({url}): {e}"),
                    raw: None,
                },
                retry_after: None,
            })?;
            let status = resp.status().as_u16();
            let resp_headers = headers_to_map(resp.headers());
            let retry_after = parse_retry_after(resp.headers());
            let bytes = read_bounded_bytes(resp, MAX_PLUGIN_HTTP_BODY)
                .await
                .map_err(|e| UpstreamFailure {
                    error: CoreError::ProviderError {
                        status: 502,
                        message: format!("plugin provider read error: {e}"),
                        raw: None,
                    },
                    retry_after: None,
                })?;

            if http_plan.transform_response {
                let out = plugin
                    .transform_provider_response(pb::ProviderResponseInput {
                        context: Some(ctx),
                        provider_name: provider_name.to_string(),
                        status_code: status as u32,
                        headers: resp_headers,
                        body: bytes,
                    })
                    .await
                    .map_err(|e| UpstreamFailure {
                        error: CoreError::ProviderError {
                            status: 502,
                            message: format!(
                                "plugin '{}' transform_provider_response failed: {e}",
                                plugin_cfg.name
                            ),
                            raw: None,
                        },
                        retry_after: None,
                    })?;
                return parse_provider_output(out);
            }

            if status >= 400 {
                let msg = String::from_utf8_lossy(&bytes).chars().take(512).collect();
                return Err(map_http_error(status, msg, retry_after));
            }
            let decoded =
                decode_provider_response(http_plan.response_format, &bytes).map_err(|error| {
                    UpstreamFailure {
                        error,
                        retry_after: None,
                    }
                })?;
            Ok((decoded, HashMap::new()))
        }
        None => Err(UpstreamFailure {
            error: CoreError::ProviderError {
                status: 502,
                message: format!(
                    "plugin '{}' returned empty ProviderRequestPlan",
                    plugin_cfg.name
                ),
                raw: None,
            },
            retry_after: None,
        }),
    }
}

/// Execute a streaming request through a plugin-implemented provider.
#[allow(clippy::too_many_arguments)]
pub async fn execute_plugin_stream(
    http: &reqwest::Client,
    plugin_cfg: &PluginConfig,
    plugin: Arc<dyn Plugin>,
    provider_name: &str,
    base_url: &str,
    api_key: &str,
    provider_headers: HashMap<String, String>,
    timeout_secs: Option<u64>,
    key_id: &str,
    base_ctx: Option<&pb::RequestContext>,
    canonical: &CanonicalRequest,
) -> Result<
    (
        StreamEvent,
        BoxStream<'static, Result<StreamEvent, CoreError>>,
    ),
    UpstreamFailure,
> {
    let mut req = canonical.clone();
    req.stream = true;
    let model_name = crate::route::model_id(&req.model);
    let ctx = build_plugin_context(
        base_ctx,
        key_id,
        plugin_cfg,
        provider_name,
        &model_name,
        &provider_headers,
    );
    let input = build_provider_request_input(
        ctx.clone(),
        provider_name,
        base_url,
        api_key,
        provider_headers,
        &req,
    );

    let plan = plugin
        .prepare_provider_request(input.clone())
        .await
        .map_err(|e| UpstreamFailure {
            error: CoreError::ProviderError {
                status: 502,
                message: format!(
                    "plugin '{}' prepare_provider_request failed: {e}",
                    plugin_cfg.name
                ),
                raw: None,
            },
            retry_after: None,
        })?;

    let mut events_stream: BoxStream<'static, Result<StreamEvent, CoreError>> = match plan.mode {
        Some(pb::provider_request_plan::Mode::Direct(_)) => {
            let mut chunk_stream =
                plugin
                    .invoke_provider_stream(input)
                    .await
                    .map_err(|e| UpstreamFailure {
                        error: CoreError::ProviderError {
                            status: 502,
                            message: format!(
                                "plugin '{}' invoke_provider_stream failed: {e}",
                                plugin_cfg.name
                            ),
                            raw: None,
                        },
                        retry_after: None,
                    })?;
            Box::pin(async_stream::stream! {
                let mut cc_dec = CcDecoder::new(ProviderId::Openai);
                let mut ant_dec = AnthropicDecoder::new();
                while let Some(item) = chunk_stream.next().await {
                    let chunk = match item {
                        Ok(c) => c,
                        Err(e) => {
                            yield Err(CoreError::ProviderError {
                                status: 502,
                                message: format!("plugin stream error: {e}"),
                                raw: None,
                            });
                            break;
                        }
                    };
                    if let Some(msg) = chunk.error_message {
                        yield Err(CoreError::ProviderError {
                            status: 502,
                            message: msg,
                            raw: None,
                        });
                        break;
                    }
                    if chunk.drop {
                        continue;
                    }
                    match decode_stream_chunk(
                        chunk.format,
                        &chunk.sse_event,
                        &chunk.payload_json,
                        chunk.is_done,
                        &mut cc_dec,
                        &mut ant_dec,
                    ) {
                        Ok(evs) => {
                            for ev in evs {
                                yield Ok(ev);
                            }
                        }
                        Err(e) => {
                            yield Err(e);
                            break;
                        }
                    }
                    if chunk.is_done {
                        break;
                    }
                }
            })
        }
        Some(pb::provider_request_plan::Mode::Http(http_plan)) => {
            let url = resolve_target_url(base_url, &http_plan.url)?;
            let method = Method::from_bytes(if http_plan.method.trim().is_empty() {
                b"POST"
            } else {
                http_plan.method.trim().as_bytes()
            })
            .unwrap_or(Method::POST);
            let body = fallback_body(&http_plan, &input);
            let mut rb = http.request(method, &url).body(body);
            if let Some(secs) = timeout_secs {
                rb = rb.timeout(Duration::from_secs(secs));
            }
            let has_ct = http_plan
                .headers
                .keys()
                .any(|k| k.eq_ignore_ascii_case("content-type"));
            if !has_ct {
                rb = rb.header("content-type", "application/json");
            }
            rb = apply_map_headers(rb, &http_plan.headers);
            let resp = rb.send().await.map_err(|e| UpstreamFailure {
                error: CoreError::ProviderError {
                    status: 502,
                    message: format!("plugin provider stream HTTP error ({url}): {e}"),
                    raw: None,
                },
                retry_after: None,
            })?;
            let status = resp.status().as_u16();
            let retry_after = parse_retry_after(resp.headers());
            if status >= 400 {
                let bytes = read_bounded_bytes(resp, MAX_PLUGIN_ERROR_BODY)
                    .await
                    .unwrap_or_default();
                let msg = String::from_utf8_lossy(&bytes).chars().take(512).collect();
                return Err(map_http_error(status, msg, retry_after));
            }
            let is_sse = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
                .unwrap_or(true);
            let mut byte_stream = resp.bytes_stream();
            let transform_session = if http_plan.transform_response {
                Some(plugin.open_provider_transform_stream().await.map_err(|e| {
                    UpstreamFailure {
                        error: CoreError::ProviderError {
                            status: 502,
                            message: format!(
                                "plugin '{}' open_provider_transform_stream failed: {e}",
                                plugin_cfg.name
                            ),
                            raw: None,
                        },
                        retry_after: None,
                    }
                })?)
            } else {
                None
            };
            let provider_name = provider_name.to_string();
            let default_fmt = http_plan.response_format;

            Box::pin(async_stream::stream! {
                let mut parser = SseParser::new();
                let mut line_buf = String::new();
                let mut cc_dec = CcDecoder::new(ProviderId::Openai);
                let mut ant_dec = AnthropicDecoder::new();
                let mut seq: u64 = 0;
                let mut session = transform_session;

                let mut pending_frames: Vec<(String, Vec<u8>)> = Vec::new();
                while let Some(chunk_res) = byte_stream.next().await {
                    let bytes = match chunk_res {
                        Ok(b) => b,
                        Err(e) => {
                            yield Err(CoreError::ProviderError {
                                status: 502,
                                message: format!("plugin stream read error: {e}"),
                                raw: None,
                            });
                            break;
                        }
                    };
                    if is_sse {
                        for frame in parser.feed(&bytes) {
                            pending_frames.push((
                                frame.event.unwrap_or_default(),
                                frame.data.into_bytes(),
                            ));
                        }
                    } else {
                        line_buf.push_str(&String::from_utf8_lossy(&bytes));
                        while let Some(nl) = line_buf.find('\n') {
                            let line = line_buf[..nl].trim().to_string();
                            line_buf.drain(..=nl);
                            if !line.is_empty() {
                                pending_frames.push((String::new(), line.into_bytes()));
                            }
                        }
                        if line_buf.len() > MAX_PLUGIN_STREAM_LINE {
                            yield Err(CoreError::ProviderError {
                                status: 502,
                                message: "plugin stream NDJSON line exceeded 4 MiB limit".into(),
                                raw: None,
                            });
                            return;
                        }
                    }

                    for (ev_name, data) in pending_frames.drain(..) {
                        if let Some(sess) = session.as_mut() {
                            seq += 1;
                            let out = match sess
                                .process(pb::ProviderStreamChunkInput {
                                    context: Some(ctx.clone()),
                                    provider_name: provider_name.clone(),
                                    sequence: seq,
                                    sse_event: ev_name,
                                    data,
                                    is_eof: false,
                                })
                                .await
                            {
                                Ok(o) => o,
                                Err(e) => {
                                    yield Err(CoreError::ProviderError {
                                        status: 502,
                                        message: format!("plugin transform_provider_stream error: {e}"),
                                        raw: None,
                                    });
                                    return;
                                }
                            };
                            if let Some(msg) = out.error_message {
                                yield Err(CoreError::ProviderError {
                                    status: 502,
                                    message: msg,
                                    raw: None,
                                });
                                return;
                            }
                            if out.drop {
                                continue;
                            }
                            match decode_stream_chunk(
                                out.format,
                                &out.sse_event,
                                &out.payload_json,
                                out.is_done,
                                &mut cc_dec,
                                &mut ant_dec,
                            ) {
                                Ok(evs) => {
                                    for ev in evs {
                                        yield Ok(ev);
                                    }
                                }
                                Err(e) => {
                                    yield Err(e);
                                    return;
                                }
                            }
                            if out.is_done {
                                if let Some(mut s) = session.take() {
                                    s.close().await;
                                }
                                return;
                            }
                        } else {
                            let is_done = data.trim_ascii() == b"[DONE]";
                            match decode_stream_chunk(
                                default_fmt,
                                &ev_name,
                                if is_done { &[] } else { &data },
                                is_done,
                                &mut cc_dec,
                                &mut ant_dec,
                            ) {
                                Ok(evs) => {
                                    for ev in evs {
                                        yield Ok(ev);
                                    }
                                }
                                Err(e) => {
                                    yield Err(e);
                                    return;
                                }
                            }
                            if is_done {
                                return;
                            }
                        }
                    }
                }

                // Flush EOF frames
                let mut eof_frames: Vec<(String, Vec<u8>)> = Vec::new();
                if is_sse {
                    for frame in parser.finish() {
                        eof_frames.push((
                            frame.event.unwrap_or_default(),
                            frame.data.into_bytes(),
                        ));
                    }
                } else if !line_buf.trim().is_empty() {
                    eof_frames.push((String::new(), line_buf.trim().as_bytes().to_vec()));
                }

                for (ev_name, data) in eof_frames {
                    if let Some(sess) = session.as_mut() {
                        seq += 1;
                        let out = match sess
                            .process(pb::ProviderStreamChunkInput {
                                context: Some(ctx.clone()),
                                provider_name: provider_name.clone(),
                                sequence: seq,
                                sse_event: ev_name,
                                data,
                                is_eof: false,
                            })
                            .await
                        {
                            Ok(o) => o,
                            Err(e) => {
                                yield Err(CoreError::ProviderError {
                                    status: 502,
                                    message: format!("plugin transform_provider_stream EOF error: {e}"),
                                    raw: None,
                                });
                                return;
                            }
                        };
                        if let Some(msg) = out.error_message {
                            yield Err(CoreError::ProviderError {
                                status: 502,
                                message: msg,
                                raw: None,
                            });
                            return;
                        }
                        if out.drop {
                            continue;
                        }
                        match decode_stream_chunk(
                            out.format,
                            &out.sse_event,
                            &out.payload_json,
                            out.is_done,
                            &mut cc_dec,
                            &mut ant_dec,
                        ) {
                            Ok(evs) => {
                                for ev in evs {
                                    yield Ok(ev);
                                }
                            }
                            Err(e) => {
                                yield Err(e);
                                return;
                            }
                        }
                        if out.is_done {
                            if let Some(mut s) = session.take() {
                                s.close().await;
                            }
                            return;
                        }
                    } else {
                        let is_done = data.trim_ascii() == b"[DONE]";
                        match decode_stream_chunk(
                            default_fmt,
                            &ev_name,
                            if is_done { &[] } else { &data },
                            is_done,
                            &mut cc_dec,
                            &mut ant_dec,
                        ) {
                            Ok(evs) => {
                                for ev in evs {
                                    yield Ok(ev);
                                }
                            }
                            Err(e) => {
                                yield Err(e);
                                return;
                            }
                        }
                        if is_done {
                            return;
                        }
                    }
                }

                if let Some(mut sess) = session.take() {
                    seq += 1;
                    let proc_res = sess
                        .process(pb::ProviderStreamChunkInput {
                            context: Some(ctx),
                            provider_name,
                            sequence: seq,
                            sse_event: String::new(),
                            data: Vec::new(),
                            is_eof: true,
                        })
                        .await;
                    sess.close().await;
                    let out = match proc_res {
                        Ok(o) => o,
                        Err(e) => {
                            yield Err(CoreError::ProviderError {
                                status: 502,
                                message: format!("plugin transform_provider_stream EOF error: {e}"),
                                raw: None,
                            });
                            return;
                        }
                    };
                    if let Some(msg) = out.error_message {
                        yield Err(CoreError::ProviderError {
                            status: 502,
                            message: msg,
                            raw: None,
                        });
                        return;
                    }
                    if !out.drop {
                        match decode_stream_chunk(
                            out.format,
                            &out.sse_event,
                            &out.payload_json,
                            true,
                            &mut cc_dec,
                            &mut ant_dec,
                        ) {
                            Ok(evs) => {
                                for ev in evs {
                                    yield Ok(ev);
                                }
                            }
                            Err(e) => {
                                yield Err(e);
                                return;
                            }
                        }
                    }
                } else {
                    match pb::WireFormat::try_from(default_fmt).unwrap_or(pb::WireFormat::OpenaiChat)
                    {
                        pb::WireFormat::Anthropic => {
                            for ev in ant_dec.finish() {
                                yield Ok(ev);
                            }
                        }
                        pb::WireFormat::Canonical => {}
                        _ => {
                            for ev in cc_dec.finish() {
                                yield Ok(ev);
                            }
                        }
                    }
                }
            })
        }
        None => {
            return Err(UpstreamFailure {
                error: CoreError::ProviderError {
                    status: 502,
                    message: format!(
                        "plugin '{}' returned empty ProviderRequestPlan",
                        plugin_cfg.name
                    ),
                    raw: None,
                },
                retry_after: None,
            });
        }
    };

    // Peek the first event so connection/initial errors can still trigger key rotation/fallback.
    match events_stream.next().await {
        Some(Ok(first)) => Ok((first, events_stream)),
        Some(Err(error)) => Err(UpstreamFailure {
            error,
            retry_after: None,
        }),
        None => Err(UpstreamFailure {
            error: CoreError::ProviderError {
                status: 502,
                message: "plugin provider stream closed before emitting any event".into(),
                raw: None,
            },
            retry_after: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_target_url_enforces_origin_and_scheme() {
        assert_eq!(
            resolve_target_url("http://127.0.0.1:8080/v1", "/chat/completions").unwrap(),
            "http://127.0.0.1:8080/v1/chat/completions"
        );
        assert_eq!(
            resolve_target_url("http://127.0.0.1:8080/v1", "http://127.0.0.1:8080/custom").unwrap(),
            "http://127.0.0.1:8080/custom"
        );
        assert!(
            resolve_target_url(
                "https://api.example.com/v1",
                "http://169.254.169.254/latest"
            )
            .is_err()
        );
        assert!(
            resolve_target_url("https://api.example.com/v1", "https://evil.example/v1").is_err()
        );
        assert!(resolve_target_url("", "file:///etc/passwd").is_err());
        assert!(resolve_target_url("", "http://127.0.0.1:8080/admin").is_err());
        assert!(resolve_target_url("", "http://localhost:8080/admin").is_err());
        assert!(resolve_target_url("", "http://169.254.169.254/latest/meta-data").is_err());
        assert!(resolve_target_url("", "http://10.0.0.1/secret").is_err());
        assert!(resolve_target_url("", "http://[::1]:8080/admin").is_err());
        assert_eq!(
            resolve_target_url("", "https://api.example.com/v1/infer").unwrap(),
            "https://api.example.com/v1/infer"
        );
    }

    #[test]
    fn build_plugin_context_preserves_requested_model_and_inbound_headers() {
        let mut inbound_headers = HashMap::new();
        inbound_headers.insert("x-trace".into(), "abc".into());
        let mut upstream_headers = HashMap::new();
        upstream_headers.insert("authorization".into(), "Bearer secret".into());
        let base = pb::RequestContext {
            request_id: "req-1".into(),
            tenant_id: "t-1".into(),
            virtual_key_id: "vk-1".into(),
            inbound_format: "openai_responses".into(),
            outbound_format: "openai_responses".into(),
            model_requested: "alias-model".into(),
            provider: String::new(),
            native_model: String::new(),
            provider_key_id: String::new(),
            headers: inbound_headers,
            metadata: HashMap::new(),
            plugin_config_json: Vec::new(),
        };
        let cfg = PluginConfig {
            id: "p1".into(),
            name: "p1".into(),
            endpoint: "native://p1".into(),
            enabled: true,
            priority: 0,
            timeout_ms: 1000,
            failure_mode: unillm_plugin::FailureMode::FailOpen,
            scope: unillm_plugin::PluginScope::Scoped,
            hooks: vec![unillm_plugin::PluginHook::Provider],
            model_filter: vec![],
            config: serde_json::json!({"k": "v"}),
        };
        let ctx = build_plugin_context(
            Some(&base),
            "key-1",
            &cfg,
            "my-prov",
            "native-model",
            &upstream_headers,
        );
        assert_eq!(ctx.model_requested, "alias-model");
        assert_eq!(ctx.native_model, "native-model");
        assert_eq!(ctx.provider_key_id, "key-1");
        assert_eq!(ctx.headers.get("x-trace").map(String::as_str), Some("abc"));
        assert!(!ctx.headers.contains_key("authorization"));
    }
}

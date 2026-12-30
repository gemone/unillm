//! Outbound: canonical `Response` → OpenAI Responses API (`POST /v1/responses`) JSON body.

use serde_json::{Value, json};

use unillm_core::ir::{Content, ContentBlock, Item, Response, Role, StopReason, Usage};

/// Build an OpenAI Responses API object (`object: "response"`) from a canonical [`Response`].
pub fn build_responses_response(resp: &Response) -> Value {
    let id = if resp.id.is_empty() {
        "resp_0"
    } else {
        resp.id.as_str()
    };
    let (status, incomplete_details) = responses_status(resp.stop_reason);

    let mut output: Vec<Value> = Vec::new();
    for (idx, item) in resp.output.iter().enumerate() {
        match item {
            Item::Reasoning { summary, encrypted } => {
                let mut obj = json!({
                    "id": format!("rs_{idx}"),
                    "type": "reasoning",
                    "status": "completed",
                    "summary": [{ "type": "summary_text", "text": summary }],
                });
                if let Some(enc) = encrypted {
                    obj["encrypted_content"] = json!(enc);
                }
                output.push(obj);
            }
            Item::Message {
                role: Role::Assistant,
                content,
            } => {
                let text = extract_text(content);
                output.push(json!({
                    "id": format!("msg_{idx}"),
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{
                        "type": "output_text",
                        "text": text,
                        "annotations": [],
                    }],
                }));
            }
            Item::FunctionCall {
                id: call_id,
                name,
                arguments,
            } => {
                output.push(json!({
                    "id": format!("fc_{idx}"),
                    "type": "function_call",
                    "call_id": call_id,
                    "name": name,
                    "arguments": arguments,
                    "status": "completed",
                }));
            }
            _ => {}
        }
    }

    json!({
        "id": id,
        "object": "response",
        "created_at": now_unix_secs(),
        "status": status,
        "error": Value::Null,
        "incomplete_details": incomplete_details,
        "model": resp.model,
        "output": output,
        "usage": responses_usage(&resp.usage),
    })
}

pub(crate) fn now_unix_secs() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

fn extract_text(content: &Content) -> String {
    match content {
        Content::Text(s) => s.clone(),
        Content::Blocks(blocks) => {
            let mut out = String::new();
            for b in blocks {
                if let ContentBlock::Text { text, .. } = b {
                    out.push_str(text);
                }
            }
            out
        }
    }
}

/// Map canonical [`StopReason`] to OpenAI Responses `(status, incomplete_details)`.
pub(crate) fn responses_status(sr: StopReason) -> (&'static str, Value) {
    match sr {
        StopReason::MaxTokens => ("incomplete", json!({ "reason": "max_output_tokens" })),
        StopReason::Refusal => ("incomplete", json!({ "reason": "content_filter" })),
        _ => ("completed", Value::Null),
    }
}

/// Build the OpenAI Responses API `usage` object.
pub(crate) fn responses_usage(u: &Usage) -> Value {
    let input = u.total_input();
    let output = u.output_tokens;
    json!({
        "input_tokens": input,
        "input_tokens_details": { "cached_tokens": u.cache_read },
        "output_tokens": output,
        "output_tokens_details": { "reasoning_tokens": 0 },
        "total_tokens": input + output,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use unillm_core::ProviderId;

    #[test]
    fn builds_text_reasoning_and_tool_call_output() {
        let resp = Response {
            id: "resp_abc".into(),
            model: "gpt-5.3-codex".into(),
            provider: ProviderId::Openai,
            output: vec![
                Item::Reasoning {
                    summary: "thinking".into(),
                    encrypted: Some("enc_1".into()),
                },
                Item::Message {
                    role: Role::Assistant,
                    content: Content::Text("done".into()),
                },
                Item::FunctionCall {
                    id: "call_1".into(),
                    name: "shell".into(),
                    arguments: "{\"cmd\":\"ls\"}".into(),
                },
            ],
            stop_reason: StopReason::ToolUse,
            usage: Usage {
                input_tokens: 10,
                output_tokens: 5,
                cache_read: 2,
                ..Usage::zero()
            },
        };
        let out = build_responses_response(&resp);
        assert_eq!(out["id"], "resp_abc");
        assert_eq!(out["object"], "response");
        assert_eq!(out["status"], "completed");
        assert_eq!(out["output"][0]["type"], "reasoning");
        assert_eq!(out["output"][0]["summary"][0]["text"], "thinking");
        assert_eq!(out["output"][0]["encrypted_content"], "enc_1");
        assert_eq!(out["output"][1]["type"], "message");
        assert_eq!(out["output"][1]["content"][0]["text"], "done");
        assert_eq!(out["output"][2]["type"], "function_call");
        assert_eq!(out["output"][2]["call_id"], "call_1");
        assert_eq!(out["usage"]["input_tokens"], 12);
        assert_eq!(out["usage"]["input_tokens_details"]["cached_tokens"], 2);
        assert_eq!(out["usage"]["output_tokens"], 5);
        assert_eq!(out["usage"]["total_tokens"], 17);
    }

    #[test]
    fn max_tokens_maps_to_incomplete() {
        let resp = Response {
            id: String::new(),
            model: "claude-sonnet-4-6".into(),
            provider: ProviderId::Anthropic,
            output: vec![Item::Message {
                role: Role::Assistant,
                content: Content::Text("partial".into()),
            }],
            stop_reason: StopReason::MaxTokens,
            usage: Usage::zero(),
        };
        let out = build_responses_response(&resp);
        assert_eq!(out["id"], "resp_0");
        assert_eq!(out["status"], "incomplete");
        assert_eq!(out["incomplete_details"]["reason"], "max_output_tokens");
    }
}

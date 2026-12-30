//! Inbound: OpenAI Responses API (`POST /v1/responses`, Codex compatible) → canonical `Request`.

use std::collections::HashMap;

use serde_json::Value;

use super::get_str;
use unillm_core::ir::{
    Content, ContentBlock, ImageSource, Item, ModelRef, Request, Role, ToolChoice, ToolDef,
};

pub fn parse_responses_request(body: &Value) -> Result<Request, unillm_core::CoreError> {
    let model = body.get("model").and_then(|v| v.as_str()).ok_or_else(|| {
        unillm_core::CoreError::InvalidRequest {
            message: "responses request missing 'model'".into(),
        }
    })?;

    let instructions = body
        .get("instructions")
        .and_then(|v| v.as_str())
        .map(String::from);

    let mut input = Vec::new();
    match body.get("input") {
        Some(Value::String(s)) => {
            input.push(Item::Message {
                role: Role::User,
                content: Content::Text(s.clone()),
            });
        }
        Some(Value::Array(items)) => {
            for item in items {
                if let Some(parsed) = parse_input_item(item) {
                    input.push(parsed);
                }
            }
        }
        _ => {
            return Err(unillm_core::CoreError::InvalidRequest {
                message: "responses request 'input' must be a string or array".into(),
            });
        }
    }

    let max_tokens = body
        .get("max_output_tokens")
        .or_else(|| body.get("max_tokens"))
        .and_then(|v| v.as_u64())
        .map(|x| u32::try_from(x).unwrap_or(u32::MAX));
    let temperature = body
        .get("temperature")
        .and_then(|v| v.as_f64())
        .map(|x| x as f32);
    let top_p = body.get("top_p").and_then(|v| v.as_f64()).map(|x| x as f32);
    let stream = body
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    Ok(Request {
        model: ModelRef::Alias(model.to_string()),
        instructions,
        input,
        max_tokens,
        temperature,
        top_p,
        stop: body.get("stop").map(parse_stop),
        tools: body
            .get("tools")
            .and_then(|v| v.as_array())
            .and_then(|arr| {
                let parsed: Vec<ToolDef> = arr.iter().filter_map(parse_tool).collect();
                if parsed.is_empty() {
                    None
                } else {
                    Some(parsed)
                }
            }),
        tool_choice: body.get("tool_choice").map(parse_tool_choice),
        stream,
        cache: unillm_core::CacheStrategy::Auto,
        metadata: HashMap::new(),
    })
}

fn parse_input_item(item: &Value) -> Option<Item> {
    let item_type = item.get("type").and_then(|v| v.as_str());
    match item_type {
        Some("function_call") => {
            let id = item
                .get("call_id")
                .or_else(|| item.get("id"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let name = get_str(item, "name");
            let arguments = match item.get("arguments") {
                Some(Value::String(s)) => s.clone(),
                Some(other) if !other.is_null() => other.to_string(),
                _ => "{}".to_string(),
            };
            Some(Item::FunctionCall {
                id,
                name,
                arguments,
            })
        }
        Some("function_call_output") => {
            let call_id = get_str(item, "call_id");
            let output = match item.get("output") {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Array(parts)) => parts
                    .iter()
                    .filter_map(|p| {
                        p.get("text")
                            .and_then(|v| v.as_str())
                            .or_else(|| p.as_str())
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
                Some(other) if !other.is_null() => other.to_string(),
                _ => String::new(),
            };
            Some(Item::FunctionCallOutput { call_id, output })
        }
        Some("reasoning") => {
            let summary = match item.get("summary") {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Array(parts)) => parts
                    .iter()
                    .filter_map(|p| p.get("text").and_then(|v| v.as_str()))
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => String::new(),
            };
            let encrypted = item
                .get("encrypted_content")
                .and_then(|v| v.as_str())
                .map(String::from);
            Some(Item::Reasoning { summary, encrypted })
        }
        Some("message") => Some(parse_message_item(item)),
        None if item.get("role").is_some() => Some(parse_message_item(item)),
        _ => None, // Skip auxiliary items like item_reference gracefully.
    }
}

fn parse_message_item(item: &Value) -> Item {
    let role = match item.get("role").and_then(|v| v.as_str()).unwrap_or("user") {
        "system" | "developer" => Role::System,
        "assistant" => Role::Assistant,
        "tool" => Role::Tool,
        _ => Role::User,
    };
    let content = parse_content(item.get("content").unwrap_or(&Value::Null));
    Item::Message { role, content }
}

fn parse_content(content: &Value) -> Content {
    match content {
        Value::String(s) => Content::Text(s.clone()),
        Value::Array(parts) => Content::Blocks(parts.iter().filter_map(parse_part).collect()),
        Value::Null => Content::Text(String::new()),
        other => Content::Text(other.to_string()),
    }
}

fn parse_part(p: &Value) -> Option<ContentBlock> {
    match p
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("input_text")
    {
        "input_text" | "output_text" | "text" => Some(ContentBlock::Text {
            text: get_str(p, "text"),
            cache_control: None,
        }),
        "refusal" => Some(ContentBlock::Text {
            text: get_str(p, "refusal"),
            cache_control: None,
        }),
        "input_image" | "image_url" => {
            let url = match p.get("image_url") {
                Some(Value::String(s)) => s.as_str(),
                Some(obj) => obj.get("url").and_then(|v| v.as_str()).unwrap_or(""),
                None => "",
            };
            Some(ContentBlock::Image {
                source: parse_image_url(url),
                cache_control: None,
            })
        }
        _ => None,
    }
}

fn parse_image_url(url: &str) -> ImageSource {
    if let Some(rest) = url.strip_prefix("data:")
        && let Some((media, data)) = rest.split_once(";base64,")
    {
        return ImageSource::Base64 {
            media_type: media.to_string(),
            data: data.to_string(),
        };
    }
    ImageSource::Url {
        url: url.to_string(),
    }
}

fn parse_stop(v: &Value) -> Vec<String> {
    match v {
        Value::String(s) => vec![s.clone()],
        Value::Array(arr) => arr
            .iter()
            .filter_map(|x| x.as_str().map(String::from))
            .collect(),
        _ => Vec::new(),
    }
}

fn parse_tool(t: &Value) -> Option<ToolDef> {
    let t_type = t.get("type").and_then(|v| v.as_str()).unwrap_or("function");
    if t_type != "function" {
        return None;
    }
    // Support both flat Responses API shape (`{type:"function",name,description,parameters}`)
    // and nested Chat Completions shape (`{type:"function",function:{name,...}}`).
    let src = t.get("function").unwrap_or(t);
    let name = get_str(src, "name");
    if name.is_empty() {
        return None;
    }
    Some(ToolDef {
        name,
        description: src
            .get("description")
            .and_then(|v| v.as_str())
            .map(String::from),
        input_schema: src
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default())),
        cache_control: None,
    })
}

fn parse_tool_choice(v: &Value) -> ToolChoice {
    if let Some(s) = v.as_str() {
        return match s {
            "none" => ToolChoice::None,
            "required" => ToolChoice::Required,
            _ => ToolChoice::Auto,
        };
    }
    let name = v.get("name").and_then(|v| v.as_str()).or_else(|| {
        v.get("function")
            .and_then(|f| f.get("name"))
            .and_then(|v| v.as_str())
    });
    if let Some(n) = name {
        return ToolChoice::Named {
            name: n.to_string(),
        };
    }
    ToolChoice::Auto
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_string_input_and_max_output_tokens() {
        let req = parse_responses_request(&json!({
            "model": "gpt-5.3-codex",
            "instructions": "Be brief",
            "input": "hello codex",
            "max_output_tokens": 256,
            "stream": true
        }))
        .unwrap();
        assert!(matches!(req.model, ModelRef::Alias(ref s) if s == "gpt-5.3-codex"));
        assert_eq!(req.instructions.as_deref(), Some("Be brief"));
        assert_eq!(req.max_tokens, Some(256));
        assert!(req.stream);
        assert_eq!(
            req.input,
            vec![Item::Message {
                role: Role::User,
                content: Content::Text("hello codex".into()),
            }]
        );
    }

    #[test]
    fn parse_array_input_developer_image_and_reasoning() {
        let req = parse_responses_request(&json!({
            "model": "gpt-5.3-codex",
            "input": [
                {"role": "developer", "content": "system rule"},
                {"type": "reasoning", "summary": [{"type": "summary_text", "text": "step 1"}], "encrypted_content": "enc"},
                {"role": "user", "content": [
                    {"type": "input_text", "text": "describe"},
                    {"type": "input_image", "image_url": "data:image/png;base64,AAAA"}
                ]},
                {"type": "item_reference", "id": "ignored"}
            ]
        }))
        .unwrap();
        assert_eq!(req.input.len(), 3);
        assert!(matches!(
            req.input[0],
            Item::Message {
                role: Role::System,
                ..
            }
        ));
        assert!(matches!(
            &req.input[1],
            Item::Reasoning { summary, encrypted } if summary == "step 1" && encrypted.as_deref() == Some("enc")
        ));
        match &req.input[2] {
            Item::Message {
                role: Role::User,
                content: Content::Blocks(blocks),
            } => {
                assert_eq!(blocks.len(), 2);
                assert!(matches!(
                    &blocks[1],
                    ContentBlock::Image { source: ImageSource::Base64 { media_type, data }, .. }
                    if media_type == "image/png" && data == "AAAA"
                ));
            }
            other => panic!("unexpected item: {other:?}"),
        }
    }

    #[test]
    fn parse_codex_tools_and_function_call_loop() {
        let req = parse_responses_request(&json!({
            "model": "gpt-5.3-codex",
            "input": [
                {"type": "function_call", "call_id": "call_1", "name": "shell", "arguments": "{\"cmd\":\"ls\"}"},
                {"type": "function_call_output", "call_id": "call_1", "output": "Cargo.toml"}
            ],
            "tools": [
                {"type": "function", "name": "shell", "description": "run cmd", "parameters": {"type": "object"}},
                {"type": "web_search"}
            ],
            "tool_choice": {"type": "function", "name": "shell"}
        }))
        .unwrap();
        assert_eq!(
            req.input[0],
            Item::FunctionCall {
                id: "call_1".into(),
                name: "shell".into(),
                arguments: "{\"cmd\":\"ls\"}".into(),
            }
        );
        assert_eq!(
            req.input[1],
            Item::FunctionCallOutput {
                call_id: "call_1".into(),
                output: "Cargo.toml".into(),
            }
        );
        let tools = req.tools.unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "shell");
        assert_eq!(
            req.tool_choice,
            Some(ToolChoice::Named {
                name: "shell".into()
            })
        );
    }

    #[test]
    fn rejects_missing_or_invalid_input() {
        assert!(parse_responses_request(&json!({ "model": "gpt-5.3-codex" })).is_err());
        assert!(
            parse_responses_request(&json!({ "model": "gpt-5.3-codex", "input": 123 })).is_err()
        );
        assert!(
            parse_responses_request(&json!({ "model": "gpt-5.3-codex", "input": null })).is_err()
        );
    }

    #[test]
    fn saturates_huge_max_output_tokens_and_drops_empty_tools() {
        let req = parse_responses_request(&json!({
            "model": "gpt-5.3-codex",
            "input": "hi",
            "max_output_tokens": 4294967296u64,
            "tools": [{ "type": "web_search" }]
        }))
        .unwrap();
        assert_eq!(req.max_tokens, Some(u32::MAX));
        assert!(req.tools.is_none());
    }
}

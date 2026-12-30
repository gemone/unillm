//! Outbound streaming: canonical `StreamEvent` → outbound SSE wire lines (`DESIGN.md` §10.5).
//!
//! Mirror of the core decoders (`unillm-core/src/stream_decode.rs`) in reverse: each canonical event
//! is re-translated into the client's outbound wire format and emitted as one or more complete,
//! self-terminated SSE frames. The HTTP handler owns a single [`StreamEncoder`] for the lifetime of a
//! stream and feeds it events as they arrive from the backend — no whole-response buffering.

use std::collections::HashMap;

use serde_json::{Value, json};

use unillm_core::ir::Item;
use unillm_core::stream::StreamEvent;

use crate::inbound::Format;

/// Translate a canonical [`StreamEvent`] into zero or more outbound SSE wire frames.
///
/// Each returned `String` is a complete SSE frame (`data: …\n\n`, or — for Anthropic —
/// `event: …\ndata: …\n\n`), ready to flush verbatim to the client.
pub trait StreamEncoder: Send {
    fn encode_event(&mut self, event: &StreamEvent) -> Vec<String>;
}

/// Select the encoder for an outbound [`Format`] (`DESIGN.md` §10.4, §10.5).
pub fn encoder_for(format: Format) -> Box<dyn StreamEncoder> {
    match format {
        Format::OpenaiChat => Box::new(CcStreamEncoder::new()),
        Format::OpenaiResponses => Box::new(ResponsesStreamEncoder::new()),
        Format::Anthropic => Box::new(AnthropicStreamEncoder::new()),
        // Canonical outbound: each event is serialized verbatim (it is already internally tagged).
        Format::Unillm => Box::new(UnillmStreamEncoder),
    }
}

/// A `data:`-only SSE frame (CC chunks and the canonical/unillm stream use no `event:` line).
fn data_frame(v: &Value) -> String {
    format!("data: {v}\n\n")
}

/// An Anthropic `event:` + `data:` frame.
fn event_frame(event: &str, v: &Value) -> String {
    format!("event: {event}\ndata: {v}\n\n")
}

const DONE: &str = "data: [DONE]\n\n";

// -------------------------------------------------------------------------------------------------
// Chat Completions encoder (DESIGN.md §6.3, inverse)
// -------------------------------------------------------------------------------------------------

/// Emits OpenAI Chat Completions streaming chunks (`object: "chat.completion.chunk"`), ending with
/// `data: [DONE]`.
struct CcStreamEncoder {
    id: String,
    model: String,
    /// Canonical tool-call `id` → CC `tool_calls[].index` (CC numbers tool calls positionally).
    tools: HashMap<String, usize>,
    next_tool_index: usize,
    done: bool,
}

impl CcStreamEncoder {
    fn new() -> Self {
        Self {
            id: String::new(),
            model: String::new(),
            tools: HashMap::new(),
            next_tool_index: 0,
            done: false,
        }
    }

    /// A chunk carrying `delta` and (optionally) a terminal `finish_reason`, plus the stream header.
    fn chunk(&self, delta: Value, finish_reason: Option<&str>) -> Value {
        let mut choices = json!([{ "index": 0, "delta": delta }]);
        choices[0]["finish_reason"] = match finish_reason {
            Some(fr) => json!(fr),
            None => Value::Null,
        };
        json!({
            "id": self.id,
            "object": "chat.completion.chunk",
            // Canonical `Response` carries no timestamp; `created` is not meaningful (see outbound/cc.rs).
            "created": 0,
            "model": self.model,
            "choices": choices,
        })
    }

    /// The CC positional index for a tool-call id, assigning the next one on first sight.
    fn tool_index(&mut self, id: &str) -> usize {
        if let Some(&i) = self.tools.get(id) {
            i
        } else {
            let i = self.next_tool_index;
            self.next_tool_index += 1;
            self.tools.insert(id.to_string(), i);
            i
        }
    }
}

impl StreamEncoder for CcStreamEncoder {
    fn encode_event(&mut self, event: &StreamEvent) -> Vec<String> {
        if self.done {
            return Vec::new();
        }
        let mut out = Vec::new();
        match event {
            StreamEvent::Created { response } => {
                self.id = response.id.clone();
                self.model = response.model.clone();
                out.push(data_frame(
                    &self.chunk(json!({ "role": "assistant" }), None),
                ));
            }
            StreamEvent::OutputItemAdded { item, .. } => {
                if let Item::FunctionCall { id, name, .. } = item {
                    let idx = self.tool_index(id);
                    out.push(data_frame(&self.chunk(
                        json!({
                            "tool_calls": [{
                                "index": idx,
                                "id": id,
                                "type": "function",
                                "function": { "name": name, "arguments": "" }
                            }]
                        }),
                        None,
                    )));
                }
                // An assistant-message add is implicit: the role left in `Created`, text arrives as deltas.
            }
            StreamEvent::TextDelta { text } => {
                out.push(data_frame(&self.chunk(json!({ "content": text }), None)));
            }
            StreamEvent::ReasoningDelta { text } => {
                // CC reasoning models stream `reasoning_content` deltas (DeepSeek reasoner / v4-flash).
                out.push(data_frame(
                    &self.chunk(json!({ "reasoning_content": text }), None),
                ));
            }
            StreamEvent::ToolCallDelta {
                id,
                name,
                arguments_delta,
            } => {
                let is_new = !self.tools.contains_key(id);
                let idx = self.tool_index(id);
                let tc = if is_new {
                    json!({
                        "index": idx,
                        "id": id,
                        "type": "function",
                        "function": { "name": name, "arguments": arguments_delta }
                    })
                } else {
                    json!({ "index": idx, "function": { "arguments": arguments_delta } })
                };
                out.push(data_frame(&self.chunk(json!({ "tool_calls": [tc] }), None)));
            }
            StreamEvent::OutputItemDone { .. } => {} // CC has no per-item done signal.
            StreamEvent::Completed { response } => {
                let mut chunk = self.chunk(
                    json!({}),
                    Some(super::cc::cc_finish_reason(response.stop_reason)),
                );
                chunk["usage"] = super::cc::cc_usage(&response.usage);
                out.push(data_frame(&chunk));
                out.push(DONE.to_string());
                self.done = true;
            }
            StreamEvent::Error { .. } => {
                // CC defines no in-stream error frame; terminate gracefully with `[DONE]`.
                out.push(DONE.to_string());
                self.done = true;
            }
        }
        out
    }
}

// -------------------------------------------------------------------------------------------------
// Anthropic Messages encoder (DESIGN.md §6.4, inverse)
// -------------------------------------------------------------------------------------------------

/// Emits the Anthropic SSE lifecycle (`message_start` → `content_block_*` → `message_delta` →
/// `message_stop`).
struct AnthropicStreamEncoder {
    id: String,
    model: String,
    /// Index of the content block currently being streamed (set on `*_start`, cleared on `_stop`).
    cur_block: Option<u32>,
    done: bool,
}

impl AnthropicStreamEncoder {
    fn new() -> Self {
        Self {
            id: String::new(),
            model: String::new(),
            cur_block: None,
            done: false,
        }
    }
}

impl StreamEncoder for AnthropicStreamEncoder {
    fn encode_event(&mut self, event: &StreamEvent) -> Vec<String> {
        if self.done {
            return Vec::new();
        }
        let mut out = Vec::new();
        match event {
            StreamEvent::Created { response } => {
                self.id = response.id.clone();
                self.model = response.model.clone();
                // Echo any input usage the backend reported at open (Anthropic `message_start`).
                // When none is known yet (CC dialect), emit zeros; the authoritative counts arrive
                // in `message_delta` from `Completed`. Output is unknown at open in either case.
                let (input, cache_read, cache_creation) = match &response.input_usage {
                    Some(u) => (u.input_tokens, u.cache_read, u.cache_creation),
                    None => (0, 0, 0),
                };
                out.push(event_frame(
                    "message_start",
                    &json!({
                        "type": "message_start",
                        "message": {
                            "id": self.id,
                            "type": "message",
                            "role": "assistant",
                            "model": self.model,
                            "content": [],
                            "stop_reason": Value::Null,
                            "stop_sequence": Value::Null,
                            "usage": {
                                "input_tokens": input,
                                "cache_read_input_tokens": cache_read,
                                "cache_creation_input_tokens": cache_creation,
                                "output_tokens": 0,
                            }
                        }
                    }),
                ));
            }
            StreamEvent::OutputItemAdded { index, item } => {
                // Anthropic content blocks are strictly sequential — close any open block before the
                // next opens (the CC decoder emits no per-item Done, so transitions must close).
                if let Some(prev) = self.cur_block.take() {
                    out.push(event_frame(
                        "content_block_stop",
                        &json!({ "type": "content_block_stop", "index": prev }),
                    ));
                }
                self.cur_block = Some(*index);
                let block = match item {
                    Item::FunctionCall { id, name, .. } => {
                        json!({ "type": "tool_use", "id": id, "name": name, "input": {} })
                    }
                    Item::Reasoning { .. } => json!({ "type": "thinking", "thinking": "" }),
                    // Any message (or other) item opens a text block.
                    _ => json!({ "type": "text", "text": "" }),
                };
                out.push(event_frame(
                    "content_block_start",
                    &json!({
                        "type": "content_block_start",
                        "index": index,
                        "content_block": block
                    }),
                ));
            }
            StreamEvent::TextDelta { text } => {
                let idx = self.cur_block.unwrap_or(0);
                out.push(event_frame(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "text_delta", "text": text }
                    }),
                ));
            }
            StreamEvent::ReasoningDelta { text } => {
                let idx = self.cur_block.unwrap_or(0);
                out.push(event_frame(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "thinking_delta", "thinking": text }
                    }),
                ));
            }
            StreamEvent::ToolCallDelta {
                arguments_delta, ..
            } => {
                let idx = self.cur_block.unwrap_or(0);
                out.push(event_frame(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "input_json_delta", "partial_json": arguments_delta }
                    }),
                ));
            }
            StreamEvent::OutputItemDone { index, .. } => {
                out.push(event_frame(
                    "content_block_stop",
                    &json!({ "type": "content_block_stop", "index": index }),
                ));
                self.cur_block = None;
            }
            StreamEvent::Completed { response } => {
                // Close any still-open block (CC-sourced streams emit no per-item Done).
                if let Some(prev) = self.cur_block.take() {
                    out.push(event_frame(
                        "content_block_stop",
                        &json!({ "type": "content_block_stop", "index": prev }),
                    ));
                }
                out.push(event_frame(
                    "message_delta",
                    &json!({
                        "type": "message_delta",
                        "delta": {
                            "stop_reason": super::anthropic::anthropic_stop_reason(response.stop_reason),
                            "stop_sequence": Value::Null
                        },
                        "usage": super::anthropic::anthropic_usage(&response.usage),
                    }),
                ));
                out.push(event_frame(
                    "message_stop",
                    &json!({ "type": "message_stop" }),
                ));
                self.done = true;
            }
            StreamEvent::Error { error } => {
                out.push(event_frame(
                    "error",
                    &json!({
                        "type": "error",
                        "error": { "type": "api_error", "message": error.to_string() }
                    }),
                ));
                self.done = true;
            }
        }
        out
    }
}

// -------------------------------------------------------------------------------------------------
// OpenAI Responses API encoder (`POST /v1/responses`, Codex CLI compatible)
// -------------------------------------------------------------------------------------------------

enum ActiveResponsesItem {
    Message {
        item_id: String,
        output_index: u32,
        text: String,
    },
    Reasoning {
        item_id: String,
        output_index: u32,
        text: String,
    },
    FunctionCall {
        item_id: String,
        call_id: String,
        name: String,
        output_index: u32,
        arguments: String,
    },
}

struct ResponsesStreamEncoder {
    id: String,
    model: String,
    created_emitted: bool,
    seq: u64,
    next_output_index: u32,
    active: Option<ActiveResponsesItem>,
    done: bool,
}

impl ResponsesStreamEncoder {
    fn new() -> Self {
        Self {
            id: "resp_0".into(),
            model: String::new(),
            created_emitted: false,
            seq: 0,
            next_output_index: 0,
            active: None,
            done: false,
        }
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.seq;
        self.seq += 1;
        s
    }

    fn shell_response(&self, status: &str) -> Value {
        json!({
            "id": self.id,
            "object": "response",
            "created_at": super::responses::now_unix_secs(),
            "status": status,
            "error": Value::Null,
            "incomplete_details": Value::Null,
            "model": self.model,
            "output": [],
            "usage": Value::Null,
        })
    }

    fn ensure_created(&mut self, out: &mut Vec<String>) {
        if self.created_emitted {
            return;
        }
        self.created_emitted = true;
        let seq = self.next_seq();
        out.push(event_frame(
            "response.created",
            &json!({
                "type": "response.created",
                "sequence_number": seq,
                "response": self.shell_response("in_progress"),
            }),
        ));
        let seq = self.next_seq();
        out.push(event_frame(
            "response.in_progress",
            &json!({
                "type": "response.in_progress",
                "sequence_number": seq,
                "response": self.shell_response("in_progress"),
            }),
        ));
    }

    fn open_message(&mut self, out: &mut Vec<String>) {
        let output_index = self.next_output_index;
        self.next_output_index += 1;
        let item_id = format!("msg_{output_index}");
        let seq = self.next_seq();
        out.push(event_frame(
            "response.output_item.added",
            &json!({
                "type": "response.output_item.added",
                "sequence_number": seq,
                "output_index": output_index,
                "item": {
                    "id": item_id,
                    "type": "message",
                    "role": "assistant",
                    "status": "in_progress",
                    "content": [],
                },
            }),
        ));
        let seq = self.next_seq();
        out.push(event_frame(
            "response.content_part.added",
            &json!({
                "type": "response.content_part.added",
                "sequence_number": seq,
                "item_id": item_id,
                "output_index": output_index,
                "content_index": 0,
                "part": { "type": "output_text", "text": "", "annotations": [] },
            }),
        ));
        self.active = Some(ActiveResponsesItem::Message {
            item_id,
            output_index,
            text: String::new(),
        });
    }

    fn open_reasoning(&mut self, out: &mut Vec<String>) {
        let output_index = self.next_output_index;
        self.next_output_index += 1;
        let item_id = format!("rs_{output_index}");
        let seq = self.next_seq();
        out.push(event_frame(
            "response.output_item.added",
            &json!({
                "type": "response.output_item.added",
                "sequence_number": seq,
                "output_index": output_index,
                "item": {
                    "id": item_id,
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                },
            }),
        ));
        let seq = self.next_seq();
        out.push(event_frame(
            "response.reasoning_summary_part.added",
            &json!({
                "type": "response.reasoning_summary_part.added",
                "sequence_number": seq,
                "item_id": item_id,
                "output_index": output_index,
                "summary_index": 0,
                "part": { "type": "summary_text", "text": "" },
            }),
        ));
        self.active = Some(ActiveResponsesItem::Reasoning {
            item_id,
            output_index,
            text: String::new(),
        });
    }

    fn open_function_call(&mut self, call_id: String, name: String, out: &mut Vec<String>) {
        let output_index = self.next_output_index;
        self.next_output_index += 1;
        let item_id = format!("fc_{output_index}");
        let seq = self.next_seq();
        out.push(event_frame(
            "response.output_item.added",
            &json!({
                "type": "response.output_item.added",
                "sequence_number": seq,
                "output_index": output_index,
                "item": {
                    "id": item_id,
                    "type": "function_call",
                    "call_id": call_id,
                    "name": name,
                    "arguments": "",
                    "status": "in_progress",
                },
            }),
        ));
        self.active = Some(ActiveResponsesItem::FunctionCall {
            item_id,
            call_id,
            name,
            output_index,
            arguments: String::new(),
        });
    }

    fn close_active(&mut self, out: &mut Vec<String>) {
        let Some(active) = self.active.take() else {
            return;
        };
        match active {
            ActiveResponsesItem::Message {
                item_id,
                output_index,
                text,
            } => {
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.output_text.done",
                    &json!({
                        "type": "response.output_text.done",
                        "sequence_number": seq,
                        "item_id": item_id,
                        "output_index": output_index,
                        "content_index": 0,
                        "text": text,
                    }),
                ));
                let part = json!({ "type": "output_text", "text": text, "annotations": [] });
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.content_part.done",
                    &json!({
                        "type": "response.content_part.done",
                        "sequence_number": seq,
                        "item_id": item_id,
                        "output_index": output_index,
                        "content_index": 0,
                        "part": part.clone(),
                    }),
                ));
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.output_item.done",
                    &json!({
                        "type": "response.output_item.done",
                        "sequence_number": seq,
                        "output_index": output_index,
                        "item": {
                            "id": item_id,
                            "type": "message",
                            "role": "assistant",
                            "status": "completed",
                            "content": [part],
                        },
                    }),
                ));
            }
            ActiveResponsesItem::Reasoning {
                item_id,
                output_index,
                text,
            } => {
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.reasoning_summary_text.done",
                    &json!({
                        "type": "response.reasoning_summary_text.done",
                        "sequence_number": seq,
                        "item_id": item_id,
                        "output_index": output_index,
                        "summary_index": 0,
                        "text": text,
                    }),
                ));
                let part = json!({ "type": "summary_text", "text": text });
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.reasoning_summary_part.done",
                    &json!({
                        "type": "response.reasoning_summary_part.done",
                        "sequence_number": seq,
                        "item_id": item_id,
                        "output_index": output_index,
                        "summary_index": 0,
                        "part": part.clone(),
                    }),
                ));
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.output_item.done",
                    &json!({
                        "type": "response.output_item.done",
                        "sequence_number": seq,
                        "output_index": output_index,
                        "item": {
                            "id": item_id,
                            "type": "reasoning",
                            "status": "completed",
                            "summary": [part],
                        },
                    }),
                ));
            }
            ActiveResponsesItem::FunctionCall {
                item_id,
                call_id,
                name,
                output_index,
                arguments,
            } => {
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.function_call_arguments.done",
                    &json!({
                        "type": "response.function_call_arguments.done",
                        "sequence_number": seq,
                        "item_id": item_id,
                        "output_index": output_index,
                        "arguments": arguments,
                    }),
                ));
                let seq = self.next_seq();
                out.push(event_frame(
                    "response.output_item.done",
                    &json!({
                        "type": "response.output_item.done",
                        "sequence_number": seq,
                        "output_index": output_index,
                        "item": {
                            "id": item_id,
                            "type": "function_call",
                            "call_id": call_id,
                            "name": name,
                            "arguments": arguments,
                            "status": "completed",
                        },
                    }),
                ));
            }
        }
    }
}

impl StreamEncoder for ResponsesStreamEncoder {
    fn encode_event(&mut self, event: &StreamEvent) -> Vec<String> {
        if self.done {
            return Vec::new();
        }
        let mut out = Vec::new();
        match event {
            StreamEvent::Created { response } => {
                if !response.id.is_empty() {
                    self.id = response.id.clone();
                }
                self.model = response.model.clone();
                self.ensure_created(&mut out);
            }
            StreamEvent::OutputItemAdded { item, .. } => {
                self.ensure_created(&mut out);
                self.close_active(&mut out);
                match item {
                    Item::FunctionCall { id, name, .. } => {
                        self.open_function_call(id.clone(), name.clone(), &mut out);
                    }
                    Item::Reasoning { .. } => self.open_reasoning(&mut out),
                    _ => self.open_message(&mut out),
                }
            }
            StreamEvent::TextDelta { text } => {
                self.ensure_created(&mut out);
                if !matches!(self.active, Some(ActiveResponsesItem::Message { .. })) {
                    self.close_active(&mut out);
                    self.open_message(&mut out);
                }
                if let Some(ActiveResponsesItem::Message {
                    item_id,
                    output_index,
                    text: acc,
                }) = self.active.as_mut()
                {
                    let item_id = item_id.clone();
                    let output_index = *output_index;
                    acc.push_str(text);
                    let seq = self.next_seq();
                    out.push(event_frame(
                        "response.output_text.delta",
                        &json!({
                            "type": "response.output_text.delta",
                            "sequence_number": seq,
                            "item_id": item_id,
                            "output_index": output_index,
                            "content_index": 0,
                            "delta": text,
                        }),
                    ));
                }
            }
            StreamEvent::ReasoningDelta { text } => {
                self.ensure_created(&mut out);
                if !matches!(self.active, Some(ActiveResponsesItem::Reasoning { .. })) {
                    self.close_active(&mut out);
                    self.open_reasoning(&mut out);
                }
                if let Some(ActiveResponsesItem::Reasoning {
                    item_id,
                    output_index,
                    text: acc,
                }) = self.active.as_mut()
                {
                    let item_id = item_id.clone();
                    let output_index = *output_index;
                    acc.push_str(text);
                    let seq = self.next_seq();
                    out.push(event_frame(
                        "response.reasoning_summary_text.delta",
                        &json!({
                            "type": "response.reasoning_summary_text.delta",
                            "sequence_number": seq,
                            "item_id": item_id,
                            "output_index": output_index,
                            "summary_index": 0,
                            "delta": text,
                        }),
                    ));
                }
            }
            StreamEvent::ToolCallDelta {
                id,
                name,
                arguments_delta,
            } => {
                self.ensure_created(&mut out);
                let same_call = matches!(
                    self.active.as_ref(),
                    Some(ActiveResponsesItem::FunctionCall { call_id, .. }) if call_id == id
                );
                if !same_call {
                    self.close_active(&mut out);
                    self.open_function_call(id.clone(), name.clone(), &mut out);
                }
                if let Some(ActiveResponsesItem::FunctionCall {
                    item_id,
                    output_index,
                    arguments,
                    ..
                }) = self.active.as_mut()
                {
                    let item_id = item_id.clone();
                    let output_index = *output_index;
                    arguments.push_str(arguments_delta);
                    let seq = self.next_seq();
                    out.push(event_frame(
                        "response.function_call_arguments.delta",
                        &json!({
                            "type": "response.function_call_arguments.delta",
                            "sequence_number": seq,
                            "item_id": item_id,
                            "output_index": output_index,
                            "delta": arguments_delta,
                        }),
                    ));
                }
            }
            StreamEvent::OutputItemDone { .. } => {
                self.close_active(&mut out);
            }
            StreamEvent::Completed { response } => {
                if !response.id.is_empty() {
                    self.id = response.id.clone();
                }
                if !response.model.is_empty() {
                    self.model = response.model.clone();
                }
                self.ensure_created(&mut out);
                self.close_active(&mut out);
                let built = super::responses::build_responses_response(response);
                let (ev_name, _) = if built["status"] == "incomplete" {
                    ("response.incomplete", "incomplete")
                } else {
                    ("response.completed", "completed")
                };
                let seq = self.next_seq();
                out.push(event_frame(
                    ev_name,
                    &json!({
                        "type": ev_name,
                        "sequence_number": seq,
                        "response": built,
                    }),
                ));
                self.done = true;
            }
            StreamEvent::Error { error } => {
                let seq = self.next_seq();
                out.push(event_frame(
                    "error",
                    &json!({
                        "type": "error",
                        "sequence_number": seq,
                        "error": {
                            "type": error.kind(),
                            "message": error.to_string(),
                        },
                    }),
                ));
                self.done = true;
            }
        }
        out
    }
}

// -------------------------------------------------------------------------------------------------
// Canonical/unillm encoder
// -------------------------------------------------------------------------------------------------

/// Emits each canonical [`StreamEvent`] verbatim — the wire format *is* canonical (`DESIGN.md` §10.1).
struct UnillmStreamEncoder;

impl StreamEncoder for UnillmStreamEncoder {
    fn encode_event(&mut self, event: &StreamEvent) -> Vec<String> {
        match serde_json::to_value(event) {
            Ok(v) => vec![data_frame(&v)],
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use unillm_core::ProviderId;
    use unillm_core::ir::{Content, Response, Role, StopReason, Usage};
    use unillm_core::stream::ResponseHeader;

    fn header() -> ResponseHeader {
        ResponseHeader {
            id: "c1".into(),
            model: "gpt-4o".into(),
            provider: ProviderId::Openai,
            input_usage: None,
        }
    }

    fn completed() -> Response {
        Response {
            id: "c1".into(),
            model: "gpt-4o".into(),
            provider: ProviderId::Openai,
            output: vec![],
            stop_reason: StopReason::EndTurn,
            usage: Usage {
                input_tokens: 6,
                output_tokens: 2,
                cache_read: 4,
                cache_creation: 0,
                cost_usd: None,
            },
        }
    }

    #[test]
    fn cc_encodes_full_text_stream() {
        let mut enc = CcStreamEncoder::new();
        let frames = enc.encode_event(&StreamEvent::Created { response: header() });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].contains("\"role\":\"assistant\""));
        assert!(frames[0].contains("chat.completion.chunk"));

        let frames = enc.encode_event(&StreamEvent::TextDelta { text: "Hi".into() });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].contains("\"content\":\"Hi\""));

        let frames = enc.encode_event(&StreamEvent::Completed {
            response: completed(),
        });
        // terminal chunk + [DONE]
        assert_eq!(frames.len(), 2);
        assert!(frames[0].contains("\"finish_reason\":\"stop\""));
        assert!(frames[0].contains("\"prompt_tokens\":10")); // input(6) + cache_read(4)
        assert_eq!(frames[1], DONE);

        // Once done, no further frames.
        assert!(
            enc.encode_event(&StreamEvent::TextDelta { text: "x".into() })
                .is_empty()
        );
    }

    #[test]
    fn anthropic_encodes_full_text_stream() {
        let mut enc = AnthropicStreamEncoder::new();
        // `message_start` echoes the input usage the backend reported at open.
        let hdr = ResponseHeader {
            id: "msg_1".into(),
            model: "claude".into(),
            provider: ProviderId::Anthropic,
            input_usage: Some(Usage {
                input_tokens: 10,
                output_tokens: 0,
                cache_read: 2,
                cache_creation: 1,
                cost_usd: None,
            }),
        };
        let frames = enc.encode_event(&StreamEvent::Created { response: hdr });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].contains("event: message_start"));
        assert!(frames[0].contains("\"input_tokens\":10"));
        assert!(frames[0].contains("\"cache_read_input_tokens\":2"));

        let msg = Item::Message {
            role: Role::Assistant,
            content: Content::Text(String::new()),
        };
        let frames = enc.encode_event(&StreamEvent::OutputItemAdded {
            index: 0,
            item: msg.clone(),
        });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].starts_with("event: content_block_start"));

        let frames = enc.encode_event(&StreamEvent::TextDelta { text: "Hi".into() });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].contains("text_delta"));
        assert!(frames[0].contains("\"text\":\"Hi\""));

        enc.encode_event(&StreamEvent::OutputItemDone {
            index: 0,
            item: msg,
        });

        let frames = enc.encode_event(&StreamEvent::Completed {
            response: completed(),
        });
        // message_delta + message_stop
        assert_eq!(frames.len(), 2);
        assert!(frames[0].starts_with("event: message_delta"));
        assert!(frames[0].contains("\"stop_reason\":\"end_turn\""));
        assert_eq!(
            frames[1],
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
        );
    }

    #[test]
    fn unillm_encodes_canonical_events_verbatim() {
        let mut enc = UnillmStreamEncoder;
        let frames = enc.encode_event(&StreamEvent::Created { response: header() });
        assert_eq!(frames.len(), 1);
        assert!(frames[0].contains("\"type\":\"created\""));
        assert!(frames[0].contains("\"id\":\"c1\""));
        assert!(frames[0].ends_with("\n\n"));
    }

    #[test]
    fn cc_encodes_reasoning_stream() {
        let mut enc = CcStreamEncoder::new();
        enc.encode_event(&StreamEvent::Created { response: header() });
        enc.encode_event(&StreamEvent::OutputItemAdded {
            index: 0,
            item: Item::Reasoning {
                summary: String::new(),
                encrypted: None,
            },
        });
        let f = enc.encode_event(&StreamEvent::ReasoningDelta { text: "想".into() });
        assert_eq!(f.len(), 1);
        assert!(f[0].contains("\"reasoning_content\":\"想\""));
        // Answer text follows in its own item.
        enc.encode_event(&StreamEvent::OutputItemAdded {
            index: 1,
            item: Item::Message {
                role: Role::Assistant,
                content: Content::Text(String::new()),
            },
        });
        let f = enc.encode_event(&StreamEvent::TextDelta { text: "答".into() });
        assert!(f[0].contains("\"content\":\"答\""));
    }

    #[test]
    fn anthropic_encodes_reasoning_stream() {
        let mut enc = AnthropicStreamEncoder::new();
        enc.encode_event(&StreamEvent::Created { response: header() });
        // Thinking block opens.
        let f = enc.encode_event(&StreamEvent::OutputItemAdded {
            index: 0,
            item: Item::Reasoning {
                summary: String::new(),
                encrypted: None,
            },
        });
        assert!(f[0].contains("content_block_start"));
        assert!(f[0].contains("\"type\":\"thinking\""));
        let f = enc.encode_event(&StreamEvent::ReasoningDelta { text: "想".into() });
        assert!(f[0].contains("thinking_delta"));
        assert!(f[0].contains("\"thinking\":\"想\""));
        // Transitioning to the text block auto-closes the thinking block.
        let f = enc.encode_event(&StreamEvent::OutputItemAdded {
            index: 1,
            item: Item::Message {
                role: Role::Assistant,
                content: Content::Text(String::new()),
            },
        });
        assert!(
            f.iter()
                .any(|s| s.contains("content_block_stop") && s.contains("\"index\":0"))
        );
        assert!(
            f.iter()
                .any(|s| s.contains("content_block_start") && s.contains("\"type\":\"text\""))
        );
        enc.encode_event(&StreamEvent::TextDelta { text: "答".into() });
        // Completed closes the still-open text block.
        let f = enc.encode_event(&StreamEvent::Completed {
            response: completed(),
        });
        assert!(
            f.iter()
                .any(|s| s.contains("content_block_stop") && s.contains("\"index\":1"))
        );
        assert!(f.iter().any(|s| s.contains("message_stop")));
    }

    #[test]
    fn responses_encodes_reasoning_text_tool_and_error_streams() {
        let mut enc = ResponsesStreamEncoder::new();
        let f = enc.encode_event(&StreamEvent::Created { response: header() });
        assert!(f.iter().any(|s| s.contains("event: response.created")));
        assert!(f.iter().any(|s| s.contains("event: response.in_progress")));

        let f = enc.encode_event(&StreamEvent::ReasoningDelta {
            text: "plan".into(),
        });
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.reasoning_summary_text.delta"))
        );

        let f = enc.encode_event(&StreamEvent::TextDelta {
            text: "hello".into(),
        });
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.reasoning_summary_text.done"))
        );
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.output_text.delta"))
        );

        let f = enc.encode_event(&StreamEvent::ToolCallDelta {
            id: "call_1".into(),
            name: "shell".into(),
            arguments_delta: "{\"cmd\":\"ls\"}".into(),
        });
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.output_text.done"))
        );
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.function_call_arguments.delta"))
        );

        let f = enc.encode_event(&StreamEvent::Completed {
            response: completed(),
        });
        assert!(
            f.iter()
                .any(|s| s.contains("event: response.function_call_arguments.done"))
        );
        assert!(f.iter().any(|s| s.contains("event: response.completed")));
        assert!(
            enc.encode_event(&StreamEvent::TextDelta {
                text: "late".into()
            })
            .is_empty()
        );

        let mut err_enc = ResponsesStreamEncoder::new();
        let ef = err_enc.encode_event(&StreamEvent::Error {
            error: unillm_core::CoreError::Stream {
                message: "boom".into(),
            },
        });
        assert_eq!(ef.len(), 1);
        assert!(ef[0].contains("event: error"));
        assert!(ef[0].contains("boom"));
    }

    #[test]
    fn cc_encoder_includes_tool_id_and_name_even_without_prior_item_added() {
        let mut enc = CcStreamEncoder::new();
        let _ = enc.encode_event(&StreamEvent::Created { response: header() });
        let f1 = enc.encode_event(&StreamEvent::ToolCallDelta {
            id: "call_defensive".into(),
            name: "bash".into(),
            arguments_delta: "{\"cmd\":".into(),
        });
        assert_eq!(f1.len(), 1);
        let j1: Value = serde_json::from_str(f1[0].trim().strip_prefix("data: ").unwrap()).unwrap();
        let tc1 = &j1["choices"][0]["delta"]["tool_calls"][0];
        assert_eq!(tc1["index"], 0);
        assert_eq!(tc1["id"], "call_defensive");
        assert_eq!(tc1["type"], "function");
        assert_eq!(tc1["function"]["name"], "bash");
        assert_eq!(tc1["function"]["arguments"], "{\"cmd\":");

        let f2 = enc.encode_event(&StreamEvent::ToolCallDelta {
            id: "call_defensive".into(),
            name: "bash".into(),
            arguments_delta: "\"ls\"}".into(),
        });
        assert_eq!(f2.len(), 1);
        let j2: Value = serde_json::from_str(f2[0].trim().strip_prefix("data: ").unwrap()).unwrap();
        let tc2 = &j2["choices"][0]["delta"]["tool_calls"][0];
        assert_eq!(tc2["index"], 0);
        assert!(tc2.get("id").is_none());
        assert_eq!(tc2["function"]["arguments"], "\"ls\"}");
    }
}

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::{Result, Tool};
use crate::ai::providers::openai_compatible::{CompletedToolCall, ToolCallAssembler, admission};
use crate::db::entities::{ChatFinishReason, NormalizedUsage, Timestamp};

const MAX_TEXT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum PartKind {
    Text,
    Reasoning,
    Refusal,
}

struct Part {
    kind: PartKind,
    block: u32,
    id: String,
    text: String,
}

impl Part {
    fn content(&self) -> Value {
        match self.kind {
            PartKind::Text => json!({"type":"output_text","text":self.text,"annotations":[]}),
            PartKind::Reasoning => json!({"type":"reasoning_text","text":self.text}),
            PartKind::Refusal => json!({"type":"refusal","refusal":self.text}),
        }
    }

    fn item(&self, status: &str, content: Vec<Value>) -> Value {
        match self.kind {
            PartKind::Text | PartKind::Refusal => {
                json!({"type":"message","id":self.id,"role":"assistant","status":status,"content":content})
            }
            PartKind::Reasoning => {
                json!({"type":"reasoning","id":self.id,"status":status,"summary":[],"content":content})
            }
        }
    }

    fn event_prefix(&self) -> &'static str {
        match self.kind {
            PartKind::Text => "response.output_text",
            PartKind::Reasoning => "response.reasoning_text",
            PartKind::Refusal => "response.refusal",
        }
    }
}

fn id(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::now_v7().simple())
}

pub(in super::super) struct ResponseStream {
    response_id: String,
    created: i64,
    model: String,
    names: BTreeMap<String, Tool>,
    tools: Vec<Value>,
    tool_choice: Value,
    parallel_tool_calls: bool,
    omitted_tools: Option<String>,
    calls: ToolCallAssembler,
    output: Vec<Value>,
    part: Option<Part>,
    text_bytes: usize,
    sequence: u64,
    finish_reason: Option<ChatFinishReason>,
    usage: Value,
}

impl ResponseStream {
    pub(super) fn new(
        model: &str,
        names: BTreeMap<String, Tool>,
        tools: Vec<Value>,
        tool_choice: Value,
        parallel_tool_calls: bool,
        omitted_tools: Option<String>,
    ) -> Self {
        Self {
            response_id: id("resp"),
            created: Timestamp::now().as_unix_micros() / 1_000_000,
            model: model.to_owned(),
            names,
            tools,
            tool_choice,
            parallel_tool_calls,
            omitted_tools,
            calls: ToolCallAssembler::default(),
            output: Vec::new(),
            part: None,
            text_bytes: 0,
            sequence: 0,
            finish_reason: None,
            usage: Value::Null,
        }
    }

    fn response(&self, status: &str, output: &[Value]) -> Value {
        let mut response = json!({"id":self.response_id,"object":"response","created_at":self.created,"status":status,"model":self.model,
            "output":output,"usage":self.usage,"error":null,"incomplete_details":null,
            "tools":self.tools,"tool_choice":self.tool_choice,"parallel_tool_calls":self.parallel_tool_calls});
        if let Some(omitted_tools) = &self.omitted_tools {
            response["metadata"] = json!({"ocg_omitted_tools":omitted_tools});
        }
        response
    }

    fn number(&mut self, mut events: Vec<Value>) -> Vec<Value> {
        for event in &mut events {
            event["sequence_number"] = json!(self.sequence);
            self.sequence += 1;
        }
        events
    }

    pub(in super::super) fn start(&mut self) -> Option<Value> {
        let kind = match self.sequence {
            0 => "response.created",
            1 => "response.in_progress",
            _ => return None,
        };
        let response = self.response("in_progress", &[]);
        let event = json!({"type":kind,"response":response,"sequence_number":self.sequence});
        self.sequence += 1;
        Some(event)
    }

    fn close_part(&mut self, events: &mut Vec<Value>, status: &str) {
        let Some(part) = self.part.take() else {
            return;
        };
        let index = self.output.len();
        let mut done = json!({"type":format!("{}.done",part.event_prefix()),"output_index":index,"item_id":part.id,"content_index":0});
        let field = if part.kind == PartKind::Refusal {
            "refusal"
        } else {
            "text"
        };
        done[field] = json!(part.text);
        if part.kind == PartKind::Text {
            done["logprobs"] = json!([]);
        }
        events.push(done);
        let content = part.content();
        if part.kind != PartKind::Reasoning {
            events.push(json!({"type":"response.content_part.done","output_index":index,"item_id":part.id,"content_index":0,"part":content}));
        }
        let item = part.item(status, vec![content]);
        events.push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
        self.output.push(item);
    }

    fn append(
        &mut self,
        kind: PartKind,
        block: u32,
        delta: &Value,
        events: &mut Vec<Value>,
    ) -> Result<()> {
        if delta.is_null() {
            return Ok(());
        }
        let text = delta.as_str().ok_or("provider returned a non-text delta")?;
        if text.is_empty() {
            return Ok(());
        }
        self.text_bytes = self.text_bytes.saturating_add(text.len());
        if self.text_bytes > MAX_TEXT_BYTES {
            return Err("provider response exceeded the gateway output limit");
        }
        if self
            .part
            .as_ref()
            .is_none_or(|part| part.kind != kind || part.block != block)
        {
            self.close_part(events, "completed");
            if self.output.len() >= 256 {
                return Err("provider emitted too many response items");
            }
            let part = Part {
                kind,
                block,
                id: id(if kind == PartKind::Reasoning {
                    "rs"
                } else {
                    "msg"
                }),
                text: String::new(),
            };
            events.push(json!({"type":"response.output_item.added","output_index":self.output.len(),"item":part.item("in_progress",vec![])}));
            if kind != PartKind::Reasoning {
                events.push(json!({"type":"response.content_part.added","output_index":self.output.len(),"item_id":part.id,"content_index":0,"part":part.content()}));
            }
            self.part = Some(part);
        }
        let part = self.part.as_mut().ok_or("response item is unavailable")?;
        part.text.push_str(text);
        let mut event = json!({"type":format!("{}.delta",part.event_prefix()),"output_index":self.output.len(),"content_index":0,"item_id":part.id,"delta":text});
        if kind == PartKind::Text {
            event["logprobs"] = json!([]);
        }
        events.push(event);
        Ok(())
    }

    /// Uses the provider's own response id, so that its records can be matched.
    pub(in super::super) fn identify(&mut self, id: &str) {
        self.response_id = id.to_owned();
    }

    pub(in super::super) fn text(&mut self, block: u32, delta: &str) -> Result<Vec<Value>> {
        let mut events = Vec::new();
        self.append(PartKind::Text, block, &json!(delta), &mut events)?;
        Ok(self.number(events))
    }

    pub(in super::super) fn report(&mut self, usage: &NormalizedUsage) {
        if !usage.has_counts() {
            return;
        }
        let input = u64::from(usage.input_tokens.unwrap_or(0));
        let output = u64::from(usage.output_tokens.unwrap_or(0));
        self.usage = json!({"input_tokens":input,"output_tokens":output,"total_tokens":input.saturating_add(output),
            "input_tokens_details":{
                "cached_tokens":usage.cache_read_tokens.unwrap_or(0),
                "cache_write_tokens":usage.cache_write_tokens.unwrap_or(0)
            },
            "output_tokens_details":{"reasoning_tokens":usage.reasoning_tokens.unwrap_or(0)}});
    }

    pub(in super::super) fn fail(&mut self, code: &str, message: &str) -> Vec<Value> {
        let mut events = Vec::new();
        self.close_part(&mut events, "incomplete");
        let mut response = self.response("failed", &self.output);
        response["error"] = json!({"code":code,"message":message});
        events.push(json!({"type":"response.failed","response":response}));
        self.number(events)
    }

    pub(in super::super) fn chunk(&mut self, chunk: &Value) -> Result<(Vec<Value>, bool)> {
        if !chunk["error"].is_null() {
            return Err("Chat Completions provider returned an error");
        }
        let usage = chunk["usage"].as_object();
        if let Some(usage) = usage {
            let input = usage
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let output = usage
                .get("completion_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let total = usage
                .get("total_tokens")
                .and_then(Value::as_u64)
                .unwrap_or_else(|| input.saturating_add(output));
            self.usage = json!({"input_tokens":input,"output_tokens":output,"total_tokens":total,
                "input_tokens_details":{
                    "cached_tokens":usage.get("prompt_tokens_details").and_then(|details| details["cached_tokens"].as_u64()).unwrap_or(0),
                    "cache_write_tokens":usage.get("prompt_tokens_details").and_then(|details| details["cache_write_tokens"].as_u64()).unwrap_or(0)
                },
                "output_tokens_details":{"reasoning_tokens":chunk["usage"]["completion_tokens_details"]["reasoning_tokens"].as_u64().unwrap_or(0)}});
        }
        let choices = match &chunk["choices"] {
            Value::Array(choices) => choices,
            Value::Null if usage.is_some() => return Ok((Vec::new(), false)),
            _ => return Err("provider stream has no choices"),
        };
        let choice = match choices.as_slice() {
            [] => return Ok((Vec::new(), false)),
            [choice] if choice["index"].as_u64().unwrap_or(0) == 0 => choice,
            _ => return Err("provider returned multiple choices for one response"),
        };
        let delta = &choice["delta"];
        let reason = &choice["finish_reason"];
        if let Some(finished) = self.finish_reason {
            let empty_delta = delta.is_null()
                || delta
                    .as_object()
                    .is_some_and(|fields| fields.values().all(Value::is_null));
            let same_reason = reason.is_null()
                || matches!(reason.as_str(), Some(""))
                || reason.as_str() == Some(finished.as_str());
            if usage.is_some() && empty_delta && same_reason {
                return Ok((Vec::new(), false));
            }
            return Err("provider sent another choice after its finish reason");
        }
        let mut events = Vec::new();
        self.append(
            PartKind::Reasoning,
            0,
            &delta["reasoning_content"],
            &mut events,
        )?;
        self.append(PartKind::Text, 0, &delta["content"], &mut events)?;
        self.append(PartKind::Refusal, 0, &delta["refusal"], &mut events)?;
        let prior_tool_bytes = self.calls.bytes();
        self.calls
            .apply(&delta["tool_calls"])
            .map_err(|_| "provider sent an invalid tool call")?;
        if let Some(reason) = reason.as_str().filter(|reason| !reason.is_empty()) {
            self.finish_reason = Some(match reason {
                "stop" => ChatFinishReason::Stop,
                "tool_calls" => ChatFinishReason::ToolCalls,
                "length" => ChatFinishReason::Length,
                "content_filter" => ChatFinishReason::ContentFilter,
                _ => return Err("provider stream ended with an unsupported finish reason"),
            });
        }
        let progress = !events.is_empty()
            || self.calls.bytes() > prior_tool_bytes
            || self.finish_reason.is_some();
        Ok((self.number(events), progress))
    }

    pub(in super::super) fn finish(&mut self) -> Result<Vec<Value>> {
        let reason = self
            .finish_reason
            .take()
            .ok_or("provider stream ended without a finish reason")?;
        let calls = std::mem::take(&mut self.calls);
        let mut events = Vec::new();
        for call in self.checked_calls(reason, calls)? {
            events.extend(self.call(call)?);
        }
        events.extend(self.complete(reason)?);
        Ok(events)
    }

    pub(in super::super) fn checked_calls(
        &self,
        reason: ChatFinishReason,
        calls: ToolCallAssembler,
    ) -> Result<Vec<CompletedToolCall>> {
        if !matches!(reason, ChatFinishReason::Stop | ChatFinishReason::ToolCalls) {
            return Ok(Vec::new());
        }
        let (mut calls, refused) = calls
            .finish(Some(reason))
            .map_err(|_| "provider tool call was incomplete")?;
        if self.tool_choice == "none" && !calls.is_empty() {
            return Err("provider returned a call despite tool_choice=none");
        }
        if !self.parallel_tool_calls {
            calls.truncate(1);
        }
        if refused
            .iter()
            .any(|error| calls.iter().any(|call| error.index == Some(call.index)))
        {
            return Err("provider returned invalid function arguments");
        }
        Ok(calls)
    }

    pub(in super::super) fn schema_error(&self, calls: &[CompletedToolCall]) -> Option<String> {
        calls.iter().find_map(|call| {
            let tool = self.names.get(&call.name)?;
            let validator = tool.validator.as_ref()?;
            admission::admit_arguments(call.index, &tool.name, &call.arguments, validator)
                .err()
                .map(|_| {
                    format!(
                        "Provider arguments violate the parameter schema for tool {}",
                        tool.name
                    )
                })
        })
    }

    pub(in super::super) fn call(&mut self, call: CompletedToolCall) -> Result<Vec<Value>> {
        let mut events = Vec::new();
        self.close_part(&mut events, "completed");
        if self.output.len() >= 256 {
            return Err("provider emitted too many response items");
        }
        let tool = self
            .names
            .get(&call.name)
            .ok_or("provider selected a tool that was not offered")?;
        let index = self.output.len();
        let (kind, field, prefix, arg) = if tool.custom {
            let object: Value = serde_json::from_str(&call.arguments)
                .map_err(|_| "invalid custom tool arguments")?;
            let input = object["input"]
                .as_str()
                .ok_or("custom tool requires a string input")?
                .to_owned();
            (
                "custom_tool_call",
                "input",
                "response.custom_tool_call_input",
                input,
            )
        } else {
            (
                "function_call",
                "arguments",
                "response.function_call_arguments",
                call.arguments,
            )
        };
        let item_id = id(if tool.custom { "ctc" } else { "fc" });
        let mut item = json!({"type":kind,"id":item_id,"call_id":call.id,"name":tool.name,"status":"in_progress",field:""});
        if let Some(namespace) = &tool.namespace {
            item["namespace"] = json!(namespace);
        }
        events.push(json!({"type":"response.output_item.added","output_index":index,"item":item}));
        events.push(json!({"type":format!("{prefix}.delta"),"item_id":item_id,"output_index":index,"delta":arg}));
        events.push(json!({"type":format!("{prefix}.done"),"item_id":item_id,"output_index":index,field:arg,"name":tool.name}));
        item[field] = Value::String(arg);
        item["status"] = json!("completed");
        events.push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
        self.output.push(item);
        Ok(self.number(events))
    }

    pub(in super::super) fn complete(&mut self, reason: ChatFinishReason) -> Result<Vec<Value>> {
        let incomplete = match reason {
            ChatFinishReason::Length => Some("max_output_tokens"),
            ChatFinishReason::ContentFilter => Some("content_filter"),
            ChatFinishReason::Stop | ChatFinishReason::ToolCalls => None,
            ChatFinishReason::Error | ChatFinishReason::Other => {
                return Err("provider did not complete this response");
            }
        };
        let status = if incomplete.is_some() {
            "incomplete"
        } else {
            "completed"
        };
        let mut events = Vec::new();
        self.close_part(&mut events, status);
        let mut response = self.response(status, &self.output);
        if let Some(reason) = incomplete {
            response["incomplete_details"] = json!({"reason":reason});
        }
        events.push(json!({"type":format!("response.{status}"),"response":response}));
        Ok(self.number(events))
    }
}

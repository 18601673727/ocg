use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aws_lc_rs::digest::{SHA256, digest};
use jsonschema::Validator;
use serde_json::{Value, json};

use crate::ai::providers::openai_compatible::admission;
use crate::db::entities::is_function_name;

mod stream;
pub(super) use stream::ResponseStream;

type Result<T> = std::result::Result<T, &'static str>;

struct Tool {
    name: String,
    namespace: Option<String>,
    custom: bool,
    validator: Option<Arc<Validator>>,
}

fn required<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value[field]
        .as_str()
        .ok_or("missing or invalid Responses string field")
}

fn wire_name(name: &str, namespace: Option<&str>) -> Result<String> {
    if name.trim().is_empty() || namespace.is_some_and(|namespace| namespace.trim().is_empty()) {
        return Err("Responses tool names and namespaces must not be empty");
    }
    if namespace.is_none() && is_function_name(name) {
        return Ok(name.to_owned());
    }
    let hash = digest(
        &SHA256,
        format!("{}\0{name}", namespace.unwrap_or_default()).as_bytes(),
    );
    let suffix = hash.as_ref()[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let prefix: String = namespace
        .into_iter()
        .flat_map(|value| value.chars().chain(['_', '_']))
        .chain(name.chars())
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(40)
        .collect();
    Ok(format!("ocg_{prefix}_{suffix}"))
}

fn functions<'a>(
    tools: &'a [Value],
    namespace: Option<&str>,
    declarations: &mut Vec<Value>,
    names: &mut BTreeMap<String, Tool>,
    omitted: &mut BTreeSet<&'a str>,
) -> Result<Vec<Value>> {
    let mut response_tools = Vec::new();
    for tool in tools {
        let kind = required(tool, "type")?;
        match kind {
            "namespace" if namespace.is_none() => {
                let name = required(tool, "name")?;
                let tools = functions(
                    tool["tools"].as_array().ok_or("namespace has no tools")?,
                    Some(name),
                    declarations,
                    names,
                    omitted,
                )?;
                if !tools.is_empty() {
                    response_tools.push(json!({
                        "type": "namespace",
                        "name": name,
                        "description": tool["description"].as_str().unwrap_or_default(),
                        "tools": tools,
                    }));
                }
            }
            "function" | "custom" => {
                let name = required(tool, "name")?;
                let alias = wire_name(name, namespace)?;
                let custom = kind == "custom";
                let mut function = json!({"name":alias});
                if let Some(text) = tool["description"].as_str() {
                    function["description"] = json!(text);
                }
                if custom {
                    let grammar = tool["format"]["definition"].as_str().unwrap_or("");
                    function["parameters"] = json!({"type":"object","properties":{"input":{"type":"string","description":grammar}},"required":["input"],"additionalProperties":false});
                } else {
                    for field in ["parameters", "strict"] {
                        if let Some(value) = tool.get(field) {
                            function[field] = value.clone();
                        }
                    }
                }
                declarations.push(json!({"type":"function","function":function}));
                if names
                    .insert(
                        alias,
                        Tool {
                            name: name.to_owned(),
                            namespace: namespace.map(str::to_owned),
                            custom,
                            validator: None,
                        },
                    )
                    .is_some()
                {
                    return Err("duplicate function name in Responses tools");
                }
                response_tools.push(tool.clone());
            }
            // Codex can offer these optionally, including on Chat Completions models.
            "web_search" | "web_search_preview" | "tool_search" => {
                omitted.insert(kind);
            }
            _ => return Err("this Responses tool is unsupported by this model"),
        }
    }
    Ok(response_tools)
}

fn message_content(content: &Value, role: &str, tool_images: bool) -> Result<Value> {
    if content.is_string() {
        return Ok(content.clone());
    }
    let mut parts = Vec::new();
    for part in content
        .as_array()
        .ok_or("invalid Responses message content")?
    {
        let next = match required(part, "type")? {
            "input_text" | "output_text" | "text" => {
                json!({"type":"text","text":required(part,"text")?})
            }
            "refusal" if role == "assistant" => {
                json!({"type":"refusal","refusal":required(part,"refusal")?})
            }
            "input_image" if role == "user" || (role == "tool" && tool_images) => {
                let mut image = json!({"url":required(part,"image_url")?});
                if !part["detail"].is_null() {
                    image["detail"] = json!(part["detail"].as_str().ok_or("invalid image detail")?);
                }
                json!({"type":"image_url","image_url":image})
            }
            _ => return Err("message content cannot be sent to this model"),
        };
        parts.push(next);
    }
    if parts.iter().all(|part| part["type"] == "text") {
        return Ok(json!(
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    Ok(Value::Array(parts))
}

fn flush_calls(messages: &mut Vec<Value>, calls: &mut Vec<Value>, reasoning: &mut String) {
    if calls.is_empty() {
        return;
    }
    // Responses emits the text and tool calls from one assistant turn as separate items.
    let mut assistant = messages
        .pop_if(|last| last["role"] == "assistant" && last["tool_calls"].is_null())
        .unwrap_or_else(|| json!({"role":"assistant","content":null}));
    assistant["tool_calls"] = Value::Array(std::mem::take(calls));
    if !reasoning.is_empty() {
        if let Some(Value::String(existing)) = assistant.get_mut("reasoning_content") {
            existing.push_str(reasoning);
            reasoning.clear();
        } else {
            assistant["reasoning_content"] = Value::String(std::mem::take(reasoning));
        }
    }
    messages.push(assistant);
}

pub(super) enum HistoryFormat {
    Chat,
    Messages { tool_images: bool },
}

fn append_assistant_content(previous: &mut Value, next: Value) {
    if let (Value::String(text), Value::String(more)) = (&mut *previous, &next) {
        if !text.is_empty() && !more.is_empty() {
            text.push('\n');
        }
        text.push_str(more);
        return;
    }
    // Assistant refusals use content parts even when adjacent text is a string.
    let parts = |content| match content {
        Value::Array(parts) => parts,
        text => vec![json!({"type":"text","text":text})],
    };
    let mut combined = parts(previous.take());
    combined.extend(parts(next));
    *previous = Value::Array(combined);
}

pub(super) fn history(body: &Value, format: HistoryFormat) -> Result<Vec<Value>> {
    let tool_images = matches!(format, HistoryFormat::Messages { tool_images: true });
    let mut messages = Vec::new();
    if let Some(instructions) = body["instructions"].as_str() {
        messages.push(json!({"role":"system","content":instructions}));
    }
    if let Some(text) = body["input"].as_str() {
        messages.push(json!({"role":"user","content":text}));
        return Ok(messages);
    }
    let mut reasoning = String::new();
    let mut calls = Vec::new();
    for item in body["input"]
        .as_array()
        .ok_or("input must be a string or Responses item list")?
    {
        let kind = item["type"].as_str().unwrap_or("message");
        if matches!(kind, "function_call" | "custom_tool_call") {
            let alias = wire_name(required(item, "name")?, item["namespace"].as_str())?;
            let arguments = if kind == "custom_tool_call" {
                json!({"input":required(item,"input")?}).to_string()
            } else {
                required(item, "arguments")?.to_owned()
            };
            calls.push(json!({"id":required(item,"call_id")?,"type":"function","function":{"name":alias,"arguments":arguments}}));
            continue;
        }
        // Chat requires the results immediately after a single assistant turn.
        // Messages can replay the original interleaving of text and tool blocks.
        let pending = matches!(format, HistoryFormat::Chat)
            && !calls.is_empty()
            && (kind == "reasoning" || (kind == "message" && item["role"] == "assistant"));
        if !pending {
            flush_calls(&mut messages, &mut calls, &mut reasoning);
        }
        match kind {
            "message" => {
                let role = match required(item, "role")? {
                    "developer" | "system" => "system",
                    "assistant" => "assistant",
                    "user" => "user",
                    _ => return Err("unsupported Responses message role"),
                };
                let content = message_content(&item["content"], role, tool_images)?;
                if pending
                    && let Some(previous) = messages.last_mut()
                    && previous["role"] == "assistant"
                {
                    append_assistant_content(&mut previous["content"], content);
                    continue;
                }
                let mut message = json!({"role":role,"content":content});
                if role == "assistant" && !reasoning.is_empty() {
                    message["reasoning_content"] = json!(std::mem::take(&mut reasoning));
                } else if role != "assistant" {
                    reasoning.clear();
                }
                messages.push(message);
            }
            "function_call_output" | "custom_tool_call_output" => {
                let output = message_content(&item["output"], "tool", tool_images)?;
                messages.push(json!({"role":"tool","tool_call_id":required(item,"call_id")?,"content":output}));
            }
            "reasoning" => {
                for part in item["content"].as_array().into_iter().flatten() {
                    if part["type"] == "reasoning_text" {
                        reasoning.push_str(required(part, "text")?);
                    }
                }
            }
            _ => return Err("Responses input item cannot be replayed by this model"),
        }
    }
    flush_calls(&mut messages, &mut calls, &mut reasoning);
    Ok(messages)
}

/// The client's tools as Chat function declarations, with what is needed to name its calls.
pub(super) struct Offer {
    pub(super) declarations: Vec<Value>,
    names: BTreeMap<String, Tool>,
    response_tools: Vec<Value>,
    offered: bool,
    omitted_tools: Option<String>,
}

impl Offer {
    pub(super) fn new(body: &Value, supports_tools: bool) -> Result<Self> {
        let mut names = BTreeMap::new();
        let mut declarations = Vec::new();
        let mut omitted = BTreeSet::new();
        let offered = match body.get("tools") {
            Some(tools) => tools.as_array().ok_or("tools must be an array")?.as_slice(),
            None => &[],
        };
        let response_tools = if supports_tools {
            functions(offered, None, &mut declarations, &mut names, &mut omitted)?
        } else {
            Vec::new()
        };
        let omitted_tools = if !supports_tools && !offered.is_empty() {
            Some("all".to_owned())
        } else if omitted.is_empty() {
            None
        } else {
            Some(omitted.into_iter().collect::<Vec<_>>().join(","))
        };
        Ok(Self {
            declarations,
            names,
            response_tools,
            offered: !offered.is_empty(),
            omitted_tools,
        })
    }

    pub(super) fn enforce_schema(
        &mut self,
        name: &str,
        schema: &Value,
    ) -> std::result::Result<(), String> {
        let tool = self
            .names
            .get_mut(name)
            .ok_or_else(|| format!("Unknown function {name}"))?;
        // Gateway clients can use older drafts and extension keywords. Never
        // load references from outside the request or relax OCG Job admission.
        tool.validator = admission::compile_parameters(schema).ok().or_else(|| {
            jsonschema::options()
                .offline()
                .should_validate_formats(true)
                .should_ignore_unknown_formats(true)
                .with_pattern_options(jsonschema::PatternOptions::regex())
                .build(schema)
                .ok()
                .map(Arc::new)
        });
        if tool.validator.is_none() {
            log::debug!("Skipping unsupported gateway parameter schema for tool {name}");
        }
        Ok(())
    }

    /// The Responses events for this request, reporting its model and tool settings.
    pub(super) fn into_stream(self, body: &Value) -> Result<ResponseStream> {
        let parallel_tool_calls = !self.response_tools.is_empty()
            && body["parallel_tool_calls"].as_bool().unwrap_or(true);
        let tool_choice = body
            .get("tool_choice")
            .cloned()
            .unwrap_or_else(|| json!(if self.offered { "auto" } else { "none" }));
        Ok(ResponseStream::new(
            required(body, "model")?,
            self.names,
            self.response_tools,
            tool_choice,
            parallel_tool_calls,
            self.omitted_tools,
        ))
    }
}

pub(super) fn request(
    body: &Value,
    model: &str,
    supports_tools: bool,
) -> Result<(Value, ResponseStream)> {
    if !body["previous_response_id"].is_null() || !body["conversation"].is_null() {
        return Err("Chat Completions requires complete input history for every request");
    }
    let mut offer = Offer::new(body, supports_tools)?;
    let declarations = std::mem::take(&mut offer.declarations);
    let names = &offer.names;
    let mut request = json!({"model":model,"messages":history(body, HistoryFormat::Chat)?,"stream":true,"stream_options":{"include_usage":true}});
    if !declarations.is_empty() {
        request["tools"] = Value::Array(declarations);
        if let Some(value) = body.get("parallel_tool_calls") {
            request["parallel_tool_calls"] = value.clone();
        }
    }
    if let Some(choice) = body.get("tool_choice") {
        match choice.as_str() {
            Some("auto" | "none") if names.is_empty() => {}
            Some("required") if names.is_empty() => {
                return Err("tool_choice=required needs a tool available through Chat Completions");
            }
            Some("auto" | "none" | "required") => request["tool_choice"] = choice.clone(),
            None if matches!(choice["type"].as_str(), Some("function" | "custom")) => {
                let name = required(choice, "name")?;
                let namespace = choice["namespace"].as_str();
                let alias = wire_name(name, namespace)?;
                let custom = choice["type"] == "custom";
                if !names.get(&alias).is_some_and(|tool| {
                    tool.name == name
                        && tool.namespace.as_deref() == namespace
                        && tool.custom == custom
                }) {
                    return Err("the selected tool is not available through Chat Completions");
                }
                request["tool_choice"] = json!({"type":"function","function":{"name":alias}});
            }
            None if matches!(
                choice["type"].as_str(),
                Some("web_search" | "web_search_preview" | "tool_search")
            ) =>
            {
                return Err("the selected hosted tool is not available through Chat Completions");
            }
            _ => return Err("unsupported tool choice for Chat Completions"),
        }
    }
    for (source, target) in [
        ("max_output_tokens", "max_completion_tokens"),
        ("temperature", "temperature"),
        ("top_p", "top_p"),
    ] {
        if let Some(value) = body.get(source) {
            request[target] = value.clone();
        }
    }
    if let Some(effort) = body["reasoning"]["effort"].as_str() {
        request["reasoning_effort"] = json!(effort);
    }
    if let Some(format) = body["text"].get("format") {
        request["response_format"] = match format["type"].as_str() {
            Some("json_schema") => {
                let mut schema = format.clone();
                schema
                    .as_object_mut()
                    .ok_or("invalid JSON output schema")?
                    .remove("type");
                json!({"type":"json_schema","json_schema":schema})
            }
            Some("text" | "json_object") => format.clone(),
            _ => return Err("unsupported output format for Chat Completions"),
        };
    }
    let stream = offer.into_stream(body)?;
    Ok((request, stream))
}

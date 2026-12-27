//! Serves a Responses request with a Messages provider.

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use serde_json::{Value, json};

use super::chat::{self, ResponseStream};
use crate::ai::providers::anthropic::{self, Event, Stream};
use crate::ai::providers::openai_compatible::{
    ChatConversation, ChatMessage, ChatRole, ContentPartWire, MessageContentWire, image,
};
use crate::ai::providers::{OutputSinkError, ProviderExecutionError, ProviderOutputSink};
use crate::db::entities::{
    ChatFinishReason, FrozenLlmConfig, IntermediateOutputKind, ModelCapability,
};

const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const INVALID_STREAM: &str = "Provider sent an invalid Messages stream";

pub(super) fn request(
    body: &Value,
    llm: &FrozenLlmConfig,
    supports_tools: bool,
) -> Result<(Value, MessagesStream), String> {
    let output_schema = match body["text"].get("format") {
        None => None,
        Some(format) if format["type"] == "text" => None,
        Some(format) if format["type"] == "json_schema" => Some(
            format["schema"]
                .as_object()
                .filter(|schema| !schema.is_empty())
                .ok_or("text.format.schema must be a non-empty object")?,
        ),
        Some(_) => return Err("unsupported output format for Messages".to_owned()),
    };
    let choice = match body.get("tool_choice") {
        None => "auto",
        Some(choice) => match choice.as_str() {
            Some(choice @ ("auto" | "none")) => choice,
            _ => {
                return Err(
                    "This model cannot be forced to call a tool; use tool_choice auto or none"
                        .to_owned(),
                );
            }
        },
    };
    let mut offer = chat::Offer::new(body, supports_tools)?;
    let tool_images = llm
        .config
        .declared_capabilities
        .contains(&ModelCapability::Vision);
    let mut messages = chat::history(body, chat::HistoryFormat::Messages { tool_images })?;
    messages.iter_mut().for_each(narrow);
    let invalid = |_| "Responses input cannot be sent to this model".to_owned();
    let mut conversation = ChatConversation {
        messages: messages
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()
            .map_err(invalid)?,
        tools: std::mem::take(&mut offer.declarations)
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()
            .map_err(invalid)?,
        ..ChatConversation::default()
    };
    fit_history_images(&mut conversation.messages)?;
    let empty_parameters = json!({"type":"object","additionalProperties":false});
    for tool in &mut conversation.tools {
        let function = &mut tool.function;
        // Only explicit strict mode promises schema-valid calls to the client.
        if function.strict == Some(true) {
            offer.enforce_schema(
                &function.name,
                function.parameters.as_ref().unwrap_or(&empty_parameters),
            )?;
        }
        if let Some(Value::Object(schema)) = &mut function.parameters {
            describe_root_constraints(schema);
        }
    }

    let mut llm = llm.clone();
    let parameters = &mut llm.config.parameters;
    // The smaller of the client's and the profile's output bounds applies.
    let limit = body["max_output_tokens"]
        .as_u64()
        .map(|value| u32::try_from(value).unwrap_or(u32::MAX))
        .into_iter()
        .chain(parameters.max_tokens)
        .chain(parameters.max_completion_tokens.take())
        .min();
    parameters.max_tokens = limit;
    // As on the other protocols, a profile setting replaces the client's.
    if parameters.reasoning_effort.is_none() {
        parameters.reasoning_effort = body["reasoning"]["effort"].as_str().map(str::to_owned);
    }
    if parameters.temperature.is_none() && parameters.top_p.is_none() {
        if let Some(value) = body["temperature"].as_f64() {
            parameters.temperature = Some(value.clamp(0.0, anthropic::MAX_TEMPERATURE));
        } else if let Some(value) = body["top_p"].as_f64() {
            parameters.top_p = Some(value.clamp(0.0, 1.0));
        }
    }

    let mut request =
        anthropic::messages_body(&llm, &conversation).map_err(|error| match error {
            ProviderExecutionError::Build { message } => message,
            other => other.to_string(),
        })?;
    if let Some(schema) = output_schema {
        // Preserve the provider's effort setting. Only the schema belongs in this format.
        request["output_config"]["format"] = json!({"type":"json_schema","schema":schema});
    }
    for message in request["messages"].as_array_mut().into_iter().flatten() {
        if let Some(content) = message["content"].as_array_mut() {
            // Tool results must lead the user turn that answers the calls.
            content.sort_by_key(|block| block["type"] != "tool_result");
        }
    }
    if request["tools"].is_array() {
        request["tool_choice"] = json!({"type": choice});
        if choice == "auto" && body["parallel_tool_calls"] == false {
            request["tool_choice"]["disable_parallel_tool_use"] = json!(true);
        }
    }
    let stream = MessagesStream {
        response: offer.into_stream(body)?,
        upstream: Stream::new(200, None, MAX_OUTPUT_BYTES),
    };
    Ok((request, stream))
}

fn describe_root_constraints(schema: &mut serde_json::Map<String, Value>) {
    // Messages rejects these keywords at the root. Keep their meaning in the
    // model's input description without changing the client's tool definition.
    let constraints: serde_json::Map<_, _> = anthropic::UNSUPPORTED_ROOT_KEYWORDS
        .into_iter()
        .filter_map(|key| schema.remove(key).map(|value| (key.to_owned(), value)))
        .collect();
    if constraints.is_empty() {
        return;
    }
    schema.entry("type").or_insert_with(|| json!("object"));
    let mut description = match schema.remove("description") {
        Some(Value::String(text)) => text,
        _ => String::new(),
    };
    if !description.is_empty() {
        description.push('\n');
    }
    description.push_str("Apply these additional JSON Schema constraints to the arguments. ");
    description.push_str(&Value::Object(constraints).to_string());
    schema.insert("description".to_owned(), Value::String(description));
}

fn fit_history_images(messages: &mut [ChatMessage]) -> Result<(), String> {
    // Consecutive user messages and tool results can belong to the same turn.
    let mut current_turn = true;
    let mut remaining = image::MAX_REQUEST_IMAGES;
    let mut bytes_left = image::MAX_REQUEST_IMAGE_BYTES;
    for message in messages.iter_mut().rev() {
        if message.role == ChatRole::Assistant {
            current_turn = false;
        }
        let Some(MessageContentWire::Parts(parts)) = &mut message.content else {
            continue;
        };
        for part in parts.iter_mut().rev() {
            let ContentPartWire::ImageUrl { image_url } = part else {
                continue;
            };
            let text = match image::check_data_url(&image_url.url) {
                Ok(bytes) if remaining > 0 && bytes <= bytes_left => {
                    remaining -= 1;
                    bytes_left -= bytes;
                    continue;
                }
                Ok(_) if !current_turn => "[Earlier image omitted to fit the request]".to_owned(),
                Ok(_) if remaining == 0 => format!(
                    "[Image not sent because this turn exceeds the limit of {} images.]",
                    image::MAX_REQUEST_IMAGES
                ),
                Ok(_) => format!(
                    "[Image not sent because it would exceed the {} MiB total image limit.]",
                    image::MAX_REQUEST_IMAGE_BYTES / (1024 * 1024)
                ),
                Err(_) if !current_turn => "[Earlier invalid image omitted]".to_owned(),
                // The gateway accepts only inline image data. Keep rejecting remote URLs.
                Err(error @ image::ImageError::NotDataUrl) => return Err(error.to_string()),
                Err(image::ImageError::TooLarge) => format!(
                    "[Image not sent because it exceeds the {} MiB per-image limit.]",
                    image::MAX_IMAGE_BYTES / (1024 * 1024)
                ),
                Err(image::ImageError::Mismatch(mime)) => {
                    format!("[Image not sent because its signature does not match {mime}.]")
                }
                Err(error) => format!("[Image not sent because {error}.]"),
            };
            *part = ContentPartWire::Text { text };
        }
    }
    Ok(())
}

/// Narrows a message from `chat::history` to what Messages can carry.
fn narrow(message: &mut Value) {
    let Some(fields) = message.as_object_mut() else {
        return;
    };
    // Earlier reasoning cannot be replayed without the provider's signature.
    fields.remove("reasoning_content");
    let tool_result = fields.get("role").and_then(Value::as_str) == Some("tool");
    let Some(content) = fields.get_mut("content") else {
        return;
    };
    match content {
        Value::String(text) if !tool_result && text.trim().is_empty() => *content = Value::Null,
        Value::Array(parts) => parts.retain_mut(|part| {
            if part["type"] == "refusal" {
                *part = json!({"type": "text", "text": part["refusal"]});
            }
            if let Some(image) = part.get_mut("image_url").and_then(Value::as_object_mut) {
                image.remove("detail");
            }
            part["type"] != "text"
                || part["text"]
                    .as_str()
                    .is_some_and(|text| !text.trim().is_empty())
        }),
        _ => {}
    }
}

/// Collects answer text. Thinking is not forwarded to the client.
#[derive(Default)]
struct Answer(Vec<(u32, String)>);

impl ProviderOutputSink for Answer {
    fn append<'a>(
        &'a mut self,
        kind: IntermediateOutputKind,
        (_, block): (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        if kind == IntermediateOutputKind::Progress {
            self.0.push((block, text.to_owned()));
        }
        Box::pin(async { Ok(()) })
    }
}

/// The parser is asynchronous for sinks that store output. `Answer` never waits.
fn now<T>(future: impl Future<Output = T>) -> Option<T> {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

pub(super) struct Step {
    pub(super) events: Vec<Value>,
    pub(super) progress: bool,
    pub(super) ended: bool,
}

pub(super) struct MessagesStream {
    response: ResponseStream,
    upstream: Stream<'static>,
}

impl MessagesStream {
    pub(super) fn event(&mut self, event: &Value) -> Result<Step, &'static str> {
        if event["type"] == "error" {
            return Err(match event["error"]["type"].as_str() {
                Some("overloaded_error") => "Model provider is overloaded",
                _ => "Model provider returned an error",
            });
        }
        let mut answer = Answer::default();
        let outcome = now(self.upstream.event(event, &mut answer))
            .ok_or("Provider event processing is unavailable")?
            .map_err(|_| INVALID_STREAM)?;
        let mut events = Vec::new();
        // The response opens only once the provider has named it.
        if event["type"] == "message_start" {
            if let Some(id) = event["message"]["id"]
                .as_str()
                .filter(|id| !id.is_empty() && id.len() <= 256)
            {
                self.response.identify(id);
            }
            events.extend(std::iter::from_fn(|| self.response.start()));
        }
        // A call is only safe to publish at message_stop. The parser retains
        // the blocks following it, so defer that suffix to keep output order.
        if self.upstream.calls.is_empty() {
            for (block, text) in answer.0 {
                events.extend(self.response.text(block, &text)?);
            }
        }
        let (progress, ended) = match outcome {
            Event::Ignore => (false, false),
            Event::Progress => (true, false),
            Event::Stop => {
                events.extend(self.stop()?);
                (true, true)
            }
        };
        Ok(Step {
            events,
            progress,
            ended,
        })
    }

    fn stop(&mut self) -> Result<Vec<Value>, &'static str> {
        self.response.report(&self.upstream.usage);
        let failure = self.upstream.stop_failure();
        let (reason, raw) = self.upstream.reason.as_ref().ok_or(INVALID_STREAM)?;
        let calls = self
            .response
            .checked_calls(*reason, std::mem::take(&mut self.upstream.calls))?;
        if let Some(message) = self.response.schema_error(&calls) {
            return Ok(self.response.fail("invalid_tool_arguments", &message));
        }
        let mut calls = calls.into_iter();
        let mut events = Vec::new();
        for (index, block) in self
            .upstream
            .blocks
            .iter()
            .enumerate()
            .skip_while(|(_, block)| block["type"] != "tool_use")
        {
            match block["type"].as_str() {
                Some("tool_use") => {
                    // Truncated responses have no calls, and a serial request keeps only the first.
                    if let Some(call) = calls.next() {
                        events.extend(self.response.call(call)?);
                    }
                }
                Some("text") => {
                    let index = u32::try_from(index).map_err(|_| INVALID_STREAM)?;
                    let text = block["text"].as_str().ok_or(INVALID_STREAM)?;
                    events.extend(self.response.text(index, text)?);
                }
                _ => {}
            }
        }
        match reason {
            ChatFinishReason::Stop
            | ChatFinishReason::ToolCalls
            | ChatFinishReason::Length
            | ChatFinishReason::ContentFilter => {
                events.extend(self.response.complete(*reason)?);
            }
            ChatFinishReason::Error | ChatFinishReason::Other => {
                let message = failure.map(|failure| failure.message).unwrap_or_default();
                events.extend(self.response.fail(raw, &message));
            }
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thinking_block_counts_as_progress_and_a_ping_does_not() {
        let mut stream = MessagesStream {
            response: chat::Offer::new(&json!({}), false)
                .and_then(|offer| offer.into_stream(&json!({"model":"ocg-1"})))
                .unwrap(),
            upstream: Stream::new(200, None, MAX_OUTPUT_BYTES),
        };
        let mut progress = |event: Value| stream.event(&event).unwrap().progress;
        assert!(!progress(
            json!({"type":"message_start","message":{"type":"message","id":"msg_1"}})
        ));
        assert!(!progress(json!({"type":"ping"})));
        assert!(progress(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}})
        ));
    }
}

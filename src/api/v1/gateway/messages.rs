//! Serves a Responses request with a Messages provider.

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use serde_json::{Value, json};

use super::chat::{self, ResponseStream};
use crate::ai::providers::anthropic::{self, Event, Stream};
use crate::ai::providers::openai_compatible::ChatConversation;
use crate::ai::providers::{OutputSinkError, ProviderExecutionError, ProviderOutputSink};
use crate::db::entities::{ChatFinishReason, FrozenLlmConfig, IntermediateOutputKind};

const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const INVALID_STREAM: &str = "Provider sent an invalid Messages stream";

pub(super) fn request(
    body: &Value,
    llm: &FrozenLlmConfig,
    supports_tools: bool,
) -> Result<(Value, MessagesStream), String> {
    if !matches!(body["text"]["format"]["type"].as_str(), None | Some("text")) {
        return Err("This model does not support structured output".to_owned());
    }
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
    let mut messages = chat::history(body)?;
    messages.iter_mut().for_each(narrow);
    let invalid = |_| "Responses input cannot be sent to this model".to_owned();
    let conversation = ChatConversation {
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
    parameters.temperature = parameters.temperature.or(body["temperature"].as_f64());
    parameters.top_p = parameters.top_p.or(body["top_p"].as_f64());

    let mut request =
        anthropic::messages_body(&llm, &conversation).map_err(|error| match error {
            ProviderExecutionError::Build { message } => message,
            other => other.to_string(),
        })?;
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
struct Answer(Vec<String>);

impl ProviderOutputSink for Answer {
    fn append<'a>(
        &'a mut self,
        kind: IntermediateOutputKind,
        _part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        if kind == IntermediateOutputKind::Progress {
            self.0.push(text.to_owned());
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
        for text in answer.0 {
            events.extend(self.response.text(&text)?);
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
        match reason {
            ChatFinishReason::Stop
            | ChatFinishReason::ToolCalls
            | ChatFinishReason::Length
            | ChatFinishReason::ContentFilter => {
                let reason = *reason;
                let calls = std::mem::take(&mut self.upstream.calls);
                self.response.conclude(reason, calls)
            }
            ChatFinishReason::Error | ChatFinishReason::Other => {
                let message = failure.map(|failure| failure.message).unwrap_or_default();
                Ok(self.response.fail(raw, &message))
            }
        }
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

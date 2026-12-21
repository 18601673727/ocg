use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

use serde::{Serialize, Serializer};

use super::openai_compatible::ChatConversation;
use super::{OutputSinkError, Timestamp, Value, json};
use crate::db::entities::{
    AttachmentId, ContentDigest, JobId, MessageBody, RequestNumber, SentRequest,
};

#[derive(Default)]
pub struct RequestRecorder {
    messages: Vec<ContentDigest>,
    first_message_count: usize,
    stored: BTreeSet<ContentDigest>,
    tools: Option<Box<(Weak<Value>, MessageBody)>>,
    sent: bool,
    anthropic: bool,
}

pub struct SentRequestState {
    messages: Vec<ContentDigest>,
    stored: Vec<ContentDigest>,
}

impl RequestRecorder {
    pub(crate) fn for_transport(transport: Option<crate::db::entities::LlmTransport>) -> Self {
        Self {
            anthropic: transport == Some(crate::db::entities::LlmTransport::AnthropicMessages),
            ..Self::default()
        }
    }

    pub(crate) fn cache_tools(&mut self, request: Arc<Value>) -> Result<(), OutputSinkError> {
        self.tools = match request.get("tools") {
            Some(tools) => Some(Box::new((Arc::downgrade(&request), message_body(tools)?))),
            None => None,
        };
        Ok(())
    }

    pub(crate) fn cached_tools(&self, tools: &Value) -> Option<&MessageBody> {
        let (cached, body) = self.tools.as_deref()?;
        let request = cached.upgrade()?;
        let original = request.get("tools")?;
        (std::ptr::eq(tools, original) || same_encoding(tools, original)).then_some(body)
    }

    pub fn prepare(
        &self,
        job: JobId,
        request: RequestNumber,
        body: &Value,
        conversation: &ChatConversation,
        dropped_turns: u32,
        compacted: bool,
    ) -> Result<(SentRequest, SentRequestState), OutputSinkError> {
        let mut bodies = Vec::new();
        let mut pending = BTreeSet::new();
        let responses = body.get("input").is_some();
        let messages = body
            .get(if responses { "input" } else { "messages" })
            .and_then(Value::as_array)
            .ok_or_else(|| record_error("request has no messages"))?;
        if !compacted && !self.anthropic && conversation.messages.len() < self.messages.len() {
            return Err(record_error("recorded messages must only be appended"));
        }
        let mut digests = Vec::with_capacity(conversation.messages.len());
        let mut keep_message = |message: MessageBody| {
            digests.push(self.keep(Cow::Owned(message), &mut bodies, &mut pending));
        };
        if self.anthropic {
            record_anthropic_messages(messages, conversation, keep_message)?;
        } else {
            record_chat_messages(messages, conversation, responses, &mut keep_message)?;
        }
        // Only intra-turn compaction may replace an already recorded continuation.
        // The initial input remains the replay boundary for every request in this Turn.
        let prefix = if compacted {
            if !self.sent {
                return Err(record_error(
                    "the first request cannot compact tool exchanges",
                ));
            }
            &self.messages[..self.first_message_count]
        } else {
            &self.messages
        };
        if (compacted || responses || self.anthropic) && !digests.starts_with(prefix) {
            return Err(record_error(
                "recorded request must preserve its input prefix",
            ));
        }
        let tools = if let Some(tools) = body.get("tools") {
            let encoded = match self.cached_tools(tools) {
                Some(message) => Cow::Borrowed(message),
                None => Cow::Owned(message_body(tools)?),
            };
            Some(self.keep(encoded, &mut bodies, &mut pending))
        } else {
            None
        };
        let parameters = body
            .as_object()
            .ok_or_else(|| record_error("request is not an object"))?;
        let parameters = self.keep(
            Cow::Owned(message_body(&RequestParameters(parameters))?),
            &mut bodies,
            &mut pending,
        );
        let required_messages = digests
            .iter()
            .copied()
            .chain(tools)
            .chain([parameters])
            .filter(|digest| !self.stored.contains(digest))
            .collect();
        let state = SentRequestState {
            messages: digests.clone(),
            stored: pending.into_iter().collect(),
        };
        Ok((
            SentRequest {
                job,
                request,
                observed_at: Timestamp::now(),
                messages: digests,
                tools,
                parameters,
                dropped_turns: (!self.sent).then_some(dropped_turns),
                bodies,
                required_messages,
            },
            state,
        ))
    }

    pub fn remember_sent(&mut self, state: SentRequestState) {
        if !self.sent {
            self.first_message_count = state.messages.len();
        }
        self.messages = state.messages;
        self.stored.extend(state.stored);
        self.sent = true;
    }

    fn keep(
        &self,
        body: Cow<'_, MessageBody>,
        bodies: &mut Vec<MessageBody>,
        pending: &mut BTreeSet<ContentDigest>,
    ) -> ContentDigest {
        let digest = body.digest();
        if !self.stored.contains(&digest) && pending.insert(digest) {
            bodies.push(body.into_owned());
        }
        digest
    }

    pub fn remember_response(&mut self, digest: ContentDigest) {
        self.messages.push(digest);
        self.stored.insert(digest);
    }
}

fn same_encoding(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((k, v), (key, value))| k == key && same_encoding(v, value))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_encoding(a, b))
        }
        (Value::Number(a), Value::Number(b)) if a.is_f64() || b.is_f64() => {
            a.is_f64() && b.is_f64() && a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits)
        }
        _ => left == right,
    }
}

struct RequestParameters<'a>(&'a serde_json::Map<String, Value>);

impl Serialize for RequestParameters<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.0
                .iter()
                .filter(|(key, _)| !matches!(key.as_str(), "messages" | "input" | "tools")),
        )
    }
}

fn message_body(value: &impl Serialize) -> Result<MessageBody, OutputSinkError> {
    MessageBody::new_exact(value).map_err(|error| record_error(error.to_string()))
}

fn record_chat_messages(
    messages: &[Value],
    conversation: &ChatConversation,
    responses: bool,
    mut keep_message: impl FnMut(MessageBody),
) -> Result<(), OutputSinkError> {
    let mut wire = messages;
    for (index, message) in conversation.messages.iter().enumerate() {
        let attachments = conversation
            .image_attachments
            .get(&index)
            .map_or(&[][..], Vec::as_slice);
        let group = message.response_items.as_deref().filter(|_| responses);
        let count = group.map_or(1, <[Value]>::len);
        let (items, remaining) = wire
            .split_at_checked(count)
            .ok_or_else(|| record_error("request input differs from its conversation"))?;
        wire = remaining;
        let body = if let Some(group) = group {
            if group != items || !attachments.is_empty() {
                return Err(record_error(
                    "request replay differs from its recorded output",
                ));
            }
            message_body(&BTreeMap::from([("output", items)]))?
        } else {
            message_body(replace_images(&items[0], attachments)?.as_ref())?
        };
        keep_message(body);
    }
    if !wire.is_empty() {
        return Err(record_error(
            "recorded request must preserve its input prefix",
        ));
    }
    Ok(())
}

fn record_anthropic_messages(
    messages: &[Value],
    conversation: &ChatConversation,
    mut keep_message: impl FnMut(MessageBody),
) -> Result<(), OutputSinkError> {
    use super::openai_compatible::{ContentPartWire, MessageContentWire};
    let mut attachments = conversation.image_attachments.values().flatten();
    let mut images = conversation
        .messages
        .iter()
        .filter_map(|message| match &message.content {
            Some(MessageContentWire::Parts(parts)) => Some(parts.iter()),
            Some(MessageContentWire::Text(_)) | None => None,
        })
        .flatten()
        .filter_map(|part| match part {
            ContentPartWire::ImageUrl { image_url } => Some(image_url.url.as_str()),
            ContentPartWire::Text { .. } => None,
        });
    for original in messages {
        let mut message = Cow::Borrowed(original);
        let parts = original["content"]
            .as_array()
            .ok_or_else(|| record_error("Anthropic message has no content blocks"))?;
        for (index, part) in parts
            .iter()
            .enumerate()
            .filter(|(_, part)| part["type"] == "image")
        {
            let source = &part["source"];
            let image = images
                .next()
                .and_then(|url| url.strip_prefix("data:"))
                .and_then(|url| url.split_once(";base64,"));
            let media_type = source["media_type"].as_str();
            if source["type"] != "base64"
                || image.is_none()
                || media_type.zip(source["data"].as_str()) != image
            {
                return Err(record_error(
                    "Anthropic image differs from its prepared Attachment",
                ));
            }
            let attachment = attachments
                .next()
                .ok_or_else(|| record_error("request image has no stored Attachment"))?;
            message.to_mut()["content"][index]["source"]["data"] =
                json!({"attachment": attachment.to_string()});
        }
        keep_message(message_body(message.as_ref())?);
    }
    if attachments.next().is_some() || images.next().is_some() {
        return Err(record_error(
            "request does not carry all its stored Attachments",
        ));
    }
    Ok(())
}

fn record_error(message: impl Into<String>) -> OutputSinkError {
    OutputSinkError {
        message: message.into(),
    }
}

fn replace_images<'a>(
    original: &'a Value,
    attachments: &[AttachmentId],
) -> Result<Cow<'a, Value>, OutputSinkError> {
    let mut value = Cow::Borrowed(original);
    let Some(parts) = original.get("content").and_then(Value::as_array) else {
        return if attachments.is_empty() {
            Ok(value)
        } else {
            Err(record_error(
                "request message has Attachments but no content parts",
            ))
        };
    };
    let mut attachments = attachments.iter();
    for (index, part) in parts.iter().enumerate() {
        let url = match part.get("type").and_then(Value::as_str) {
            Some("image_url") => part.get("image_url").and_then(|image| image.get("url")),
            Some("input_image") => part.get("image_url"),
            _ => continue,
        };
        let Some(url) = url else {
            return Err(record_error("request image has no URL"));
        };
        if !url
            .as_str()
            .is_some_and(|url| url.starts_with("data:image/"))
        {
            return Err(record_error("request image is not a data URL"));
        }
        let attachment = attachments
            .next()
            .ok_or_else(|| record_error("request image has no stored Attachment"))?;
        let part = &mut value.to_mut()["content"][index];
        let url = if part["type"] == "image_url" {
            &mut part["image_url"]["url"]
        } else {
            &mut part["image_url"]
        };
        *url = json!({"attachment": attachment.to_string()});
    }
    if attachments.next().is_some() {
        return Err(record_error(
            "request does not carry all its stored Attachments",
        ));
    }
    Ok(value)
}

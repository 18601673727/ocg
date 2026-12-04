use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ntex::util::Bytes;
use serde_json::Value;

use crate::ai::providers::observe::Redactor;
use crate::support::secrets::SecretStream;

const MAX_CHANNELS: usize = 256;
const MAX_HELD_FRAMES: usize = 1024;
const MAX_HELD_BYTES: usize = 32 * 1024 * 1024;
const UNSAFE_OUTPUT: &str = "The provider returned protected credential material";

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Channel {
    event: String,
    item: String,
    output_index: Option<u64>,
    part_index: Option<u64>,
}

impl Channel {
    fn new(event: &Value, kind: &str) -> Result<Self, &'static str> {
        let output_index = event["output_index"].as_u64();
        let item = if output_index.is_some() {
            ""
        } else {
            event["item_id"]
                .as_str()
                .or_else(|| event["call_id"].as_str())
                .unwrap_or_default()
        };
        if kind.len() > 128 || item.len() > 512 {
            return Err("The provider returned an oversized delta channel identifier");
        }
        Ok(Self {
            event: kind.to_owned(),
            item: item.to_owned(),
            output_index,
            part_index: event["content_index"]
                .as_u64()
                .or_else(|| event["summary_index"].as_u64()),
        })
    }
}

#[derive(Default)]
struct ChannelPosition {
    scanned: usize,
    safe_through: usize,
}

struct DeltaPosition {
    channel: usize,
    channel_end: usize,
    stream_end: usize,
}

struct Frame {
    bytes: Bytes,
    delta: Option<DeltaPosition>,
    sequence: Option<u64>,
}

pub(super) struct OutputGuard {
    scanner: SecretStream<'static, usize>,
    channels: BTreeMap<Channel, usize>,
    positions: BTreeMap<usize, ChannelPosition>,
    finished: BTreeSet<Channel>,
    next_channel: usize,
    scanned: usize,
    safe_through: usize,
    complete: bool,
    held: VecDeque<Frame>,
    held_bytes: usize,
}

impl OutputGuard {
    pub(super) fn new(redactor: Redactor) -> Self {
        Self {
            scanner: redactor.into_secret_stream(),
            channels: BTreeMap::new(),
            positions: BTreeMap::new(),
            finished: BTreeSet::new(),
            next_channel: 0,
            scanned: 0,
            safe_through: 0,
            complete: false,
            held: VecDeque::new(),
            held_bytes: 0,
        }
    }

    pub(super) fn push(&mut self, event: &Value) -> Result<(), &'static str> {
        let kind = event["type"]
            .as_str()
            .ok_or("Expected a provider event type")?;
        let mut delta = None;
        if !self.scanner.is_empty() {
            let fields = event.as_object().ok_or("Expected a provider event")?;
            for (key, value) in fields {
                if self.scanner.contains(key)
                    || (!(key == "delta" && value.is_string()) && self.contains_secret(value))
                {
                    return Err(UNSAFE_OUTPUT);
                }
            }
            if let Some(text) = event["delta"].as_str().filter(|text| !text.is_empty()) {
                delta = Some(self.scan_delta(event, kind, text)?);
            } else if let Some(part) = kind.strip_suffix(".done") {
                let key = Channel::new(event, part)?;
                if let Some(channel) = self.channels.remove(&key) {
                    self.positions.remove(&channel);
                    self.scanner.forget_kind(channel);
                    // A completed wire identity must not resume a previously released channel.
                    self.finished.insert(key);
                }
            }
        }
        match kind {
            "response.completed" | "response.incomplete" => self.complete = true,
            "response.failed" | "response.cancelled" | "error" => self.discard(),
            _ => {}
        }
        let bytes = encode(kind, event);
        self.held_bytes += bytes.len();
        self.held.push_back(Frame {
            bytes,
            delta,
            sequence: event["sequence_number"].as_u64(),
        });
        if self.held.front().is_some_and(|frame| !self.ready(frame))
            && (self.held.len() > MAX_HELD_FRAMES || self.held_bytes > MAX_HELD_BYTES)
        {
            return Err("The provider stream exceeded the protected output buffer limit");
        }
        Ok(())
    }

    fn scan_delta(
        &mut self,
        event: &Value,
        kind: &str,
        text: &str,
    ) -> Result<DeltaPosition, &'static str> {
        let key = Channel::new(event, kind.strip_suffix(".delta").unwrap_or(kind))?;
        if self.finished.contains(&key) {
            return Err("The provider reused a finished delta channel");
        }
        let channel = match self.channels.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry)
                if self.positions.len() < MAX_CHANNELS =>
            {
                let index = self.next_channel;
                self.next_channel += 1;
                self.positions.insert(index, ChannelPosition::default());
                *entry.insert(index)
            }
            std::collections::btree_map::Entry::Vacant(_) => {
                return Err("The provider returned too many delta channels");
            }
        };
        let position = self
            .positions
            .get_mut(&channel)
            .ok_or("Provider delta channel is unavailable")?;
        if self.scanner.push(channel, text.as_bytes()) {
            return Err(UNSAFE_OUTPUT);
        }
        let (stream_prefix, channel_prefix) = self.scanner.pending_prefix(channel);
        self.scanned += text.len();
        position.scanned += text.len();
        self.safe_through = self.scanned - stream_prefix;
        position.safe_through = position.scanned - channel_prefix;
        Ok(DeltaPosition {
            channel,
            stream_end: self.scanned,
            channel_end: position.scanned,
        })
    }

    fn ready(&self, frame: &Frame) -> bool {
        // Hold complete events in wire order if either scanner can still complete a
        // protected spelling that starts within the event.
        self.complete
            || frame.delta.as_ref().is_none_or(|position| {
                position.stream_end <= self.safe_through
                    && self
                        .positions
                        .get(&position.channel)
                        .is_none_or(|channel| position.channel_end <= channel.safe_through)
            })
    }

    pub(super) fn pop_ready(&mut self) -> Option<(Bytes, Option<u64>)> {
        if !self.ready(self.held.front()?) {
            return None;
        }
        let frame = self.held.pop_front()?;
        self.held_bytes -= frame.bytes.len();
        Some((frame.bytes, frame.sequence))
    }

    pub(super) fn discard(&mut self) {
        self.held.clear();
        self.held_bytes = 0;
    }

    fn contains_secret(&self, value: &Value) -> bool {
        match value {
            Value::Object(fields) => fields
                .iter()
                .any(|(key, value)| self.scanner.contains(key) || self.contains_secret(value)),
            Value::Array(values) => values.iter().any(|value| self.contains_secret(value)),
            Value::String(text) => self.scanner.contains(text),
            Value::Number(number) => self.scanner.contains(&number.to_string()),
            Value::Bool(_) | Value::Null => false,
        }
    }
}

pub(super) fn encode(kind: &str, event: &Value) -> Bytes {
    Bytes::from(format!("event: {kind}\ndata: {event}\n\n"))
}

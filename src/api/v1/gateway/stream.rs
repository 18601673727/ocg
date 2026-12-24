use super::Admission;
use super::chat::ResponseStream;
use super::guard::{OutputGuard, encode};
use super::messages::MessagesStream;
use crate::ai::providers::observe::Redactor;
use crate::api::v1::{HttpResponse, events};
use ntex::http::Payload;
use ntex::io::IoRef;
use ntex::util::Bytes;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const MAX_FRAME: usize = 16 * 1024 * 1024;
const MAX_WIRE_BYTES: usize = 64 * 1024 * 1024;

pub(super) enum Protocol {
    Responses { alias: String },
    Chat(Box<ResponseStream>),
    Messages(Box<MessagesStream>),
}

#[derive(Default)]
struct Frames {
    chunk: Bytes,
    line: Vec<u8>,
    data: Vec<u8>,
    seen_line: bool,
    skip_lf: bool,
}

impl Frames {
    // Keep partial lines across chunks and deliver at most one SSE event per poll.
    fn next(&mut self) -> Result<Option<Vec<u8>>, &'static str> {
        while !self.chunk.is_empty() {
            if std::mem::take(&mut self.skip_lf) && self.chunk.starts_with(b"\n") {
                let _ = self.chunk.split_to(1);
                if self.chunk.is_empty() {
                    break;
                }
            }
            let newline = memchr::memchr2(b'\r', b'\n', &self.chunk);
            let part = self.chunk.split_to(newline.unwrap_or(self.chunk.len()));
            if self.line.len() + part.len() > MAX_FRAME {
                return Err("Provider event stream exceeded the line limit");
            }
            self.line.extend_from_slice(&part);
            if newline.is_none() {
                break;
            }
            self.skip_lf = self.chunk.split_to(1)[0] == b'\r';
            let mut line = self.line.as_slice();
            if !std::mem::replace(&mut self.seen_line, true) {
                line = line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(line);
            }
            let boundary = line.is_empty();
            let data = if line == b"data" {
                Some(&[][..])
            } else {
                line.strip_prefix(b"data:")
            };
            if let Some(data) = data {
                if self.data.len() + data.len() + 1 > MAX_FRAME {
                    return Err("Provider event exceeded the size limit");
                }
                self.data
                    .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                self.data.push(b'\n');
            }
            self.line.clear();
            if boundary && !self.data.is_empty() {
                self.data.pop();
                return Ok(Some(std::mem::take(&mut self.data)));
            }
        }
        Ok(None)
    }
}

struct Transform {
    protocol: Protocol,
    guard: OutputGuard,
    frames: Frames,
    pending: VecDeque<Value>,
    ended: bool,
    has_progress: bool,
}

pub(super) struct Timing {
    pub(super) first_output: Instant,
    pub(super) idle: Duration,
}

struct Feed {
    payload: Payload,
    transform: Option<Transform>,
    eof: bool,
    remaining_bytes: usize,
    next_sequence: u64,
    deadline: Instant,
    last_read: Instant,
    heartbeat: Duration,
    timing: Timing,
    admission: Admission,
    _slot: events::Slot,
}

pub(super) fn response(
    admission: Admission,
    io: Option<IoRef>,
    payload: Payload,
    protocol: Protocol,
    redactor: Redactor,
    slot: events::Slot,
    timing: Timing,
) -> HttpResponse {
    let start = Instant::now();
    let limits = admission.0.stream_limits;
    let closing = admission.0.closing.clone();
    let feed = Feed {
        payload,
        transform: Some(Transform {
            protocol,
            guard: OutputGuard::new(redactor),
            pending: VecDeque::new(),
            frames: Frames::default(),
            ended: false,
            has_progress: false,
        }),
        eof: false,
        remaining_bytes: MAX_WIRE_BYTES,
        next_sequence: 0,
        deadline: start + limits.lifetime,
        last_read: start,
        heartbeat: limits.heartbeat,
        timing,
        admission,
        _slot: slot,
    };
    events::response(io, start, limits.stall, Some(closing), feed, Feed::next)
}

impl Transform {
    fn next(&mut self, eof: bool) -> Result<Option<(Bytes, Option<u64>)>, &'static str> {
        loop {
            if let Some(bytes) = self.guard.pop_ready() {
                return Ok(Some(bytes));
            }
            if let Protocol::Chat(state) = &mut self.protocol
                && let Some(event) = state.start()
            {
                self.guard.push(&event)?;
            } else if let Some(value) = self.pending.pop_front() {
                self.guard.push(&value)?;
            } else if self.ended {
                return Ok(None);
            } else if let Some(frame) = self.frames.next()? {
                self.frame(&frame)?;
            } else if eof {
                self.finish()?;
            } else {
                return Ok(None);
            }
        }
    }

    fn finish(&mut self) -> Result<(), &'static str> {
        match &mut self.protocol {
            Protocol::Responses { .. } => {
                return Err("Provider stream ended without a terminal Responses event");
            }
            Protocol::Chat(state) => self.pending.extend(state.finish()?),
            Protocol::Messages(_) => {
                return Err("Provider stream ended without message_stop");
            }
        }
        self.ended = true;
        Ok(())
    }

    fn frame(&mut self, data: &[u8]) -> Result<(), &'static str> {
        if data.iter().all(u8::is_ascii_whitespace) {
            return Ok(());
        }
        if data == b"[DONE]" {
            return self.finish();
        }
        let mut event: Value = serde_json::from_slice(data)
            .map_err(|_| "Provider sent invalid JSON in its event stream")?;
        match &mut self.protocol {
            Protocol::Responses { alias } => {
                let kind = event["type"]
                    .as_str()
                    .ok_or("Provider sent an event without a type")?;
                if kind.is_empty()
                    || kind.len() > 128
                    || !kind
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                {
                    return Err("Provider sent an invalid event type");
                }
                self.ended = matches!(
                    kind,
                    "response.completed"
                        | "response.incomplete"
                        | "response.failed"
                        | "response.cancelled"
                        | "error"
                );
                self.has_progress |=
                    self.ended || kind.ends_with(".delta") || kind.ends_with(".done");
                if let Some(model) = event.get_mut("response").and_then(|r| r.get_mut("model")) {
                    *model = Value::String(alias.clone());
                }
                self.pending.push_back(event);
            }
            Protocol::Chat(state) => {
                let (translated, progress) = state.chunk(&event)?;
                self.has_progress |= progress;
                self.pending.extend(translated);
            }
            Protocol::Messages(state) => {
                let step = state.event(&event)?;
                self.has_progress |= step.progress;
                self.ended = step.ended;
                self.pending.extend(step.events);
            }
        }
        Ok(())
    }
}

impl Feed {
    async fn next(self) -> Option<(Bytes, Self)> {
        let closing = self.admission.0.closing.clone();
        match ntex::util::select(closing.recv_async(), self.advance()).await {
            ntex::util::Either::Left(_) => None,
            ntex::util::Either::Right(output) => output,
        }
    }

    async fn advance(mut self) -> Option<(Bytes, Self)> {
        loop {
            let state = self.transform.take()?;
            if Instant::now() >= self.expires(state.has_progress) {
                return Some(self.fail("Provider stream timed out"));
            }
            let eof = self.eof;
            let outcome = self
                .admission
                .0
                .gateway_workers
                .run(move || {
                    let mut state = state;
                    state.next(eof).map(|output| (state, output))
                })
                .await;
            let (state, output) = match outcome {
                Some(Ok(result)) => result,
                Some(Err(reason)) => return Some(self.fail(reason)),
                None => return Some(self.fail("Provider event processing is unavailable")),
            };
            let ended = state.ended;
            let expires = self.expires(state.has_progress);
            self.transform = Some(state);
            if let Some((bytes, sequence)) = output {
                self.next_sequence = sequence
                    .unwrap_or(self.next_sequence)
                    .max(self.next_sequence)
                    .saturating_add(1);
                return Some((bytes, self));
            }
            if ended {
                return None;
            }
            let wait = self
                .heartbeat
                .min(expires.saturating_duration_since(Instant::now()));
            if wait.is_zero() {
                return Some(self.fail("Provider stream timed out"));
            }
            match ntex::time::timeout(wait, self.payload.recv()).await {
                Err(()) if Instant::now() >= expires => {
                    return Some(self.fail("Provider stream timed out"));
                }
                Err(()) => return Some((Bytes::from_static(b": keepalive\n\n"), self)),
                Ok(None) => self.eof = true,
                Ok(Some(Err(_))) => {
                    return Some(self.fail("Provider connection closed while streaming"));
                }
                Ok(Some(Ok(bytes))) => {
                    self.last_read = Instant::now();
                    let Some(remaining) = self.remaining_bytes.checked_sub(bytes.len()) else {
                        return Some(self.fail("Provider response exceeded the stream size limit"));
                    };
                    self.remaining_bytes = remaining;
                    self.transform.as_mut()?.frames.chunk = bytes;
                }
            }
        }
    }

    fn expires(&self, has_progress: bool) -> Instant {
        self.deadline.min(if has_progress {
            self.last_read + self.timing.idle
        } else {
            self.timing.first_output
        })
    }

    fn fail(mut self, reason: &'static str) -> (Bytes, Self) {
        self.transform = None;
        let error = json!({"type":"error","code":"upstream_stream_error","message":reason,
            "sequence_number":self.next_sequence,"param":null});
        (encode("error", &error), self)
    }
}

use super::{
    HttpResponse, INVALID_REQUEST, Refusal, Shared, StatusCode, events,
    wire::{LimitedBody, json_bytes_response, while_connected},
};
use crate::ai::providers::{self, GatewayPrepareError, ProviderExecutionConfig, observe};
use crate::db::entities::{
    ConfigId, FrozenLlmConfig, LlmTransport, ModelCapability, ProfileId, parse_entity_id,
};
use ntex::client::ClientResponse;
use ntex::http::header;
use ntex::io::IoRef;
use serde_json::{Map, Value, json};
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

pub(super) mod catalog;
mod chat;
mod guard;
mod messages;
mod stream;

pub(super) const MAX_REQUEST_BYTES: usize = 24 * 1024 * 1024;
const UNKNOWN_MODEL: Refusal = Refusal::new(
    StatusCode::NOT_FOUND,
    "model_not_found",
    "Choose an available model from the OCG provider catalog",
);
const INVALID_BODY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_request",
    "Expected a streaming Responses API request with a model and input",
);

const MAX_ACTIVE_REQUESTS: usize = 8;
const MAX_BLOCKING_WORKERS: usize = 4;
const BODY_TIMEOUT: Duration = Duration::from_secs(15);
const OVERLOADED: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "gateway_busy",
    "The gateway has reached its concurrent request limit",
);

pub(super) struct Workers {
    release: flume::Sender<()>,
    acquire: flume::Receiver<()>,
}

impl Workers {
    pub(super) fn new() -> Self {
        let (release, acquire) = flume::bounded(MAX_BLOCKING_WORKERS);
        for _ in 0..MAX_BLOCKING_WORKERS {
            let _ = release.try_send(());
        }
        Self { release, acquire }
    }

    async fn run<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
        self.acquire.recv_async().await.ok()?;
        let permit = WorkerPermit(self.release.clone());
        ntex::rt::spawn_blocking(move || {
            let _permit = permit;
            work()
        })
        .await
        .ok()
    }
}

struct WorkerPermit(flume::Sender<()>);

impl Drop for WorkerPermit {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

struct Admission(Arc<Shared>);

impl Admission {
    fn take(shared: &Arc<Shared>) -> Result<Self, Refusal> {
        shared
            .gateway_requests
            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < MAX_ACTIVE_REQUESTS).then_some(count + 1)
            })
            .map_err(|_| OVERLOADED)?;
        Ok(Self(shared.clone()))
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.0.gateway_requests.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) fn catalog_cursor(query: &str) -> Result<Option<ConfigId>, Refusal> {
    let mut before = None;
    let mut client_version = false;
    if !query.is_empty() {
        for field in query.split('&') {
            let (key, value) = field.split_once('=').ok_or(INVALID_REQUEST)?;
            match key {
                "client_version" if !client_version && !value.is_empty() => client_version = true,
                "before" if before.is_none() => {
                    before = Some(ConfigId::new(
                        parse_entity_id(value).ok_or(INVALID_REQUEST)?,
                    ))
                }
                _ => return Err(INVALID_REQUEST),
            }
        }
    }
    Ok(before)
}

pub(super) async fn respond(
    shared: &Arc<Shared>,
    io: Option<IoRef>,
    body: LimitedBody,
) -> HttpResponse {
    while_connected(&shared.closing, io.as_ref(), open(shared, io.clone(), body))
        .await
        .and_then(|result| result)
        .unwrap_or_else(|error| error.response())
}

struct ParsedRequest {
    request: Value,
    profile: ProfileId,
    alias: String,
}

impl ParsedRequest {
    fn parse(bytes: &[u8]) -> Result<Self, Refusal> {
        let mut request: Value = serde_json::from_slice(bytes).map_err(|_| INVALID_BODY)?;
        let alias = request["model"].as_str().ok_or(INVALID_BODY)?.to_owned();
        let profile = alias
            .strip_prefix("ocg-")
            .and_then(parse_entity_id)
            .map(ProfileId::new)
            .ok_or(UNKNOWN_MODEL)?;
        if request["stream"] != true
            || !(request["input"].is_array() || request["input"].is_string())
        {
            return Err(INVALID_BODY);
        }
        let fields = request.as_object_mut().ok_or(INVALID_BODY)?;
        normalize_options(fields)?;
        if fields.contains_key("previous_response_id")
            || fields.contains_key("conversation")
            || fields.get("background") == Some(&Value::Bool(true))
        {
            return Err(INVALID_BODY.with_message(
                "Send the conversation history in input on each request to this stateless gateway",
            ));
        }
        Ok(Self {
            request,
            profile,
            alias,
        })
    }

    fn prepare(
        self,
        llm: &FrozenLlmConfig,
    ) -> Result<(providers::PreparedGatewayRequest, stream::Protocol), Refusal> {
        let Self {
            mut request, alias, ..
        } = self;
        let supports_tools = llm
            .config
            .declared_capabilities
            .contains(&ModelCapability::Tools);
        if !supports_tools
            && request
                .get("tool_choice")
                .is_some_and(|choice| !matches!(choice.as_str(), Some("none" | "auto")))
        {
            return Err(INVALID_BODY
                .with_message("This OCG model profile does not support a required tool call"));
        }
        let (body, protocol) = match llm.provider.transport {
            LlmTransport::OpenAiResponses => {
                if !supports_tools {
                    // Codex can include optional tools when its selected model is text-only.
                    let fields = request.as_object_mut().ok_or(INVALID_BODY)?;
                    fields.remove("tool_choice");
                    fields.remove("tools");
                    fields.remove("parallel_tool_calls");
                }
                request["store"] = Value::Bool(false);
                (request, stream::Protocol::Responses { alias })
            }
            LlmTransport::OpenAiChatCompletions => {
                let (body, state) = chat::request(&request, &llm.config.model, supports_tools)
                    .map_err(|message| INVALID_BODY.with_message(message))?;
                (body, stream::Protocol::Chat(Box::new(state)))
            }
            LlmTransport::AnthropicMessages => {
                let (body, state) = messages::request(&request, llm, supports_tools)
                    .map_err(|message| INVALID_BODY.with_reason(message))?;
                (body, stream::Protocol::Messages(Box::new(state)))
            }
        };
        let body = providers::prepare_gateway(llm, body).map_err(|error| match error {
            GatewayPrepareError::Client(message) => INVALID_BODY.with_message(message),
            GatewayPrepareError::Configuration => UPSTREAM_UNAVAILABLE,
        })?;
        Ok((body, protocol))
    }
}

fn optional_field(
    fields: &mut Map<String, Value>,
    name: &str,
    valid: impl FnOnce(&Value) -> bool,
) -> Result<(), Refusal> {
    match fields.get(name) {
        Some(Value::Null) => {
            fields.remove(name);
        }
        Some(value) if !valid(value) => {
            return Err(INVALID_BODY.with_reason(format!("Invalid value for {name}")));
        }
        _ => {}
    }
    Ok(())
}

fn normalize_tools(tools: &mut [Value]) -> Result<(), Refusal> {
    for tool in tools {
        let fields = tool.as_object_mut().ok_or(INVALID_BODY)?;
        let kind = fields.get("type").and_then(Value::as_str);
        if matches!(kind, Some("function" | "custom" | "namespace"))
            && fields
                .get("name")
                .and_then(Value::as_str)
                .is_none_or(|name| name.trim().is_empty())
        {
            return Err(INVALID_BODY.with_message("Responses tool names must not be empty"));
        }
        if kind == Some("function") {
            optional_field(fields, "description", Value::is_string)?;
            optional_field(fields, "parameters", Value::is_object)?;
            optional_field(fields, "strict", Value::is_boolean)?;
        }
        if fields.get("type").and_then(Value::as_str) == Some("namespace")
            && let Some(Value::Array(tools)) = fields.get_mut("tools")
        {
            normalize_tools(tools)?;
        }
    }
    Ok(())
}

fn normalize_options(fields: &mut Map<String, Value>) -> Result<(), Refusal> {
    for field in ["instructions", "previous_response_id"] {
        optional_field(fields, field, Value::is_string)?;
    }
    for field in ["background", "parallel_tool_calls", "store"] {
        optional_field(fields, field, Value::is_boolean)?;
    }
    for field in ["temperature", "top_p"] {
        optional_field(fields, field, Value::is_number)?;
    }
    optional_field(fields, "conversation", |value| {
        value.is_string() || value.is_object()
    })?;
    optional_field(fields, "tools", Value::is_array)?;
    optional_field(fields, "tool_choice", |value| {
        value.is_object() || matches!(value.as_str(), Some("auto" | "none" | "required"))
    })?;
    optional_field(fields, "max_output_tokens", Value::is_u64)?;
    optional_field(fields, "include", |value| {
        value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string))
    })?;
    optional_field(fields, "reasoning", Value::is_object)?;
    optional_field(fields, "text", Value::is_object)?;
    if let Some(Value::Object(reasoning)) = fields.get_mut("reasoning") {
        optional_field(reasoning, "effort", |value| {
            value.as_str().is_some_and(|effort| {
                providers::openai_compatible::request::parse_reasoning_effort(effort).is_ok()
            })
        })?;
        optional_field(reasoning, "summary", Value::is_string)?;
    }
    if let Some(Value::Object(text)) = fields.get_mut("text") {
        optional_field(text, "format", Value::is_object)?;
        optional_field(text, "verbosity", Value::is_string)?;
        if let Some(Value::Object(format)) = text.get_mut("format") {
            optional_field(format, "strict", Value::is_boolean)?;
        }
    }
    if let Some(Value::Array(tools)) = fields.get_mut("tools") {
        normalize_tools(tools)?;
    }
    Ok(())
}

const UPSTREAM_UNAVAILABLE: Refusal = Refusal::new(
    StatusCode::BAD_GATEWAY,
    "upstream_unavailable",
    "OCG could not open a request to the configured model provider",
);

async fn open(
    shared: &Arc<Shared>,
    io: Option<IoRef>,
    payload: LimitedBody,
) -> Result<HttpResponse, Refusal> {
    let admission = Admission::take(shared)?;
    let bytes = ntex::time::timeout(BODY_TIMEOUT, payload.read())
        .await
        .map_err(|()| {
            Refusal::new(
                StatusCode::REQUEST_TIMEOUT,
                "body_timeout",
                "The gateway request body did not arrive in time",
            )
        })??;
    let parsed = shared
        .gateway_workers
        .run(move || ParsedRequest::parse(&bytes))
        .await
        .ok_or(UPSTREAM_UNAVAILABLE)??;
    let target = shared
        .database
        .gateway_model(parsed.profile)
        .await?
        .ok_or(UNKNOWN_MODEL)?;
    let llm = target.llm.clone();
    let (body, protocol) = shared
        .gateway_workers
        .run(move || parsed.prepare(&llm))
        .await
        .ok_or(UPSTREAM_UNAVAILABLE)??;
    let slot = events::Slot::take(shared)?;
    let config = ProviderExecutionConfig::default().for_model(&target.llm);
    let (upstream, started, redactor) = providers::send_gateway(&target, body, &config)
        .await
        .map_err(|_| UPSTREAM_UNAVAILABLE)?;
    if !upstream.status().is_success() {
        return Ok(upstream_error(upstream, &redactor, target.llm.provider.transport).await);
    }
    if !upstream
        .header("content-type")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
    {
        return Err(Refusal::new(
            StatusCode::BAD_GATEWAY,
            "upstream_protocol_error",
            "The provider did not return an event stream",
        ));
    }
    Ok(stream::response(
        admission,
        io,
        upstream.take_payload(),
        protocol,
        redactor,
        slot,
        stream::Timing {
            first_output: started + config.first_delta_timeout.unwrap_or(config.timeout),
            idle: config.timeout,
        },
    ))
}

async fn upstream_error(
    upstream: ClientResponse,
    redactor: &observe::Redactor,
    transport: LlmTransport,
) -> HttpResponse {
    let status = upstream.status();
    let status_for_client = if status.is_redirection()
        || matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
    {
        StatusCode::BAD_GATEWAY
    } else if transport == LlmTransport::AnthropicMessages && status.as_u16() == 529 {
        // Messages reports overload with a status that clients do not know to retry.
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        status
    };
    let retry_after = upstream
        .header(header::RETRY_AFTER)
        .filter(|value| {
            let bytes = value.as_bytes();
            !bytes.is_empty() && bytes.len() <= 10 && bytes.iter().all(u8::is_ascii_digit)
        })
        .cloned();
    let bytes = ntex::time::timeout(
        Duration::from_secs(5),
        observe::bounded_bytes(upstream, providers::MAX_PROVIDER_ERROR_BYTES),
    )
    .await;
    let (detail, code) = bytes
        .ok()
        .flatten()
        .and_then(|bytes| observe::parse_provider_error(std::str::from_utf8(&bytes).ok()?))
        .unwrap_or_default();
    let detail: String = redactor.text(&detail).chars().take(2048).collect();
    let message = if detail.is_empty() {
        format!("Model provider returned HTTP {status}")
    } else {
        format!("Model provider returned HTTP {status}: {detail}")
    };
    let code = code
        .filter(|code| code.len() <= 128)
        .unwrap_or_else(|| "upstream_error".to_owned());
    let body = json!({"error":{"message":message,"code":redactor.text(&code)}});
    let mut reply = json_bytes_response(status_for_client, body.to_string().into_bytes());
    if let Some(value) = retry_after {
        reply.headers_mut().insert(header::RETRY_AFTER, value);
    }
    reply
}

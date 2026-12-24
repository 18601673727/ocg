use std::time::{Duration, Instant};
use std::{future::Future, pin::Pin};

use ntex::client::{ClientResponse, error::ClientError};

use ntex::http::header::{ACCEPT, CONTENT_TYPE};
use ntex::url::Url;
use ntex::util::{Either, select};
use serde_json::{Value, json};

use crate::db::entities::{
    FrozenExecutionConfig, FrozenHeaders, IntermediateOutputKind, Timestamp, UsageFinality,
};
use crate::db::entities::{NormalizedUsage, ProviderFailure};
use openai_compatible::{CompletedToolCall, InvalidToolCall};

pub(crate) const MAX_SSE_LINE_BYTES: usize = 64 * 1024;
pub(crate) const MAX_PROVIDER_ERROR_BYTES: usize = 64 * 1024;
const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);
pub(super) const INPUT_TOKEN_COUNT_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) mod anthropic;
mod credentials;
pub(crate) mod headers;
mod models;
pub(crate) mod observe;
pub mod openai_compatible;
mod record;
pub(crate) mod responses;
pub use record::{RequestRecorder, SentRequestState};
mod transport;
mod types;
pub(crate) mod usage;

pub use crate::support::cancellation::CancellationToken;
pub(crate) use observe::announce;
use observe::announce_at;
pub(crate) use observe::unannounced_fact;
pub(crate) fn model_endpoint(endpoint: &str) -> Result<Url, ProviderExecutionError> {
    self::endpoint(endpoint, "models")
}
pub(crate) use models::{ModelListError, ModelListRejection, list_models};
pub use observe::{error_observations, metrics, result_value, success_observation};
pub use types::{
    CredentialResolver, DestinationPolicy, EnvironmentCredentialResolver, OutputSinkError,
    ProviderExecutionConfig, ProviderExecutionError, ProviderExecutionResult, ProviderFact,
    ProviderObservation, ProviderOutputSink, ResponseFacts,
};

pub(crate) use types::incomplete_tool_calls;
mod speech;
pub(crate) use speech::{SpeechError, speech_request, synthesize_speech};
pub(crate) use usage::UsageCapture;

pub(crate) fn endpoint(endpoint: &str, resource: &str) -> Result<Url, ProviderExecutionError> {
    let endpoint = endpoint.trim_end_matches('/');
    let base = endpoint
        .strip_suffix("/chat/completions")
        .or_else(|| endpoint.strip_suffix("/responses"))
        .or_else(|| endpoint.strip_suffix("/messages"))
        .or_else(|| endpoint.strip_suffix("/systemone"))
        .or_else(|| endpoint.strip_suffix("/models"))
        .unwrap_or(endpoint);
    let url = format!("{base}/{resource}");
    provider_uri(&url).ok_or_else(|| ProviderExecutionError::Build {
        message:
            "provider endpoint must use https (or http on localhost, 127.0.0.1 or ::1) without credentials, query or fragment"
                .to_owned(),
    })
}

pub(crate) fn provider_uri(url: &str) -> Option<ntex::url::Url> {
    let uri = url.parse::<ntex::url::Url>().ok()?;
    let supported_scheme = uri.scheme_str() == Some("https")
        || (uri.scheme_str() == Some("http")
            && matches!(
                uri.host(),
                Some("localhost" | "127.0.0.1" | "::1" | "[::1]")
            ));
    (supported_scheme
        && uri.host().is_some_and(|host| !host.is_empty())
        && uri
            .authority()
            .is_some_and(|authority| !authority.as_str().contains('@'))
        && uri.query().is_none()
        && !url.contains('#'))
    .then_some(uri)
}

pub(crate) fn provider_origins_match(
    left_endpoint: Option<&str>,
    left_transport: crate::db::entities::LlmTransport,
    right_endpoint: Option<&str>,
    right_transport: crate::db::entities::LlmTransport,
) -> bool {
    let left = left_transport.effective_endpoint(left_endpoint);
    let right = right_transport.effective_endpoint(right_endpoint);
    let Some(left) = provider_uri(left) else {
        return false;
    };
    let Some(right) = provider_uri(right) else {
        return false;
    };
    left.scheme_str() == right.scheme_str()
        && left.host().zip(right.host()).is_some_and(|(left, right)| {
            crate::network::http::bare_host(left) == crate::network::http::bare_host(right)
        })
        && left.port_u16().unwrap_or_else(|| {
            if left.scheme_str() == Some("http") {
                80
            } else {
                443
            }
        }) == right.port_u16().unwrap_or_else(|| {
            if right.scheme_str() == Some("http") {
                80
            } else {
                443
            }
        })
}

pub(crate) struct PreparedGatewayRequest {
    url: Url,
    bytes: Vec<u8>,
}

pub(crate) enum GatewayPrepareError {
    Client(&'static str),
    Configuration,
}

pub(crate) fn prepare_gateway(
    llm: &crate::db::entities::FrozenLlmConfig,
    mut body: Value,
) -> Result<PreparedGatewayRequest, GatewayPrepareError> {
    use crate::db::entities::LlmTransport;

    let provider = &llm.provider;
    let object = body.as_object_mut().ok_or(GatewayPrepareError::Client(
        "Expected a model request object",
    ))?;
    object.insert("model".to_owned(), json!(llm.config.model));
    let parameters = &llm.config.parameters;
    let (resource, cap_field, requested) = match provider.transport {
        LlmTransport::OpenAiResponses => {
            if object
                .get("reasoning")
                .is_some_and(|value| !value.is_object())
            {
                return Err(GatewayPrepareError::Client("reasoning must be an object"));
            }
            let requested = object.get("max_output_tokens").and_then(Value::as_u64);
            responses::apply_profile_parameters(object, llm)
                .map_err(|_| GatewayPrepareError::Configuration)?;
            if object.get("store") == Some(&Value::Bool(false))
                && (llm
                    .config
                    .declared_capabilities
                    .contains(&crate::db::entities::ModelCapability::Reasoning)
                    || object
                        .get("reasoning")
                        .and_then(|r| r.get("effort"))
                        .and_then(Value::as_str)
                        .is_some_and(|effort| effort != "none"))
            {
                let include = object
                    .entry("include")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
                    .ok_or(GatewayPrepareError::Client("include must be an array"))?;
                if !include
                    .iter()
                    .any(|item| item == "reasoning.encrypted_content")
                {
                    include.push(json!("reasoning.encrypted_content"));
                }
            }
            ("responses", "max_output_tokens", requested)
        }
        LlmTransport::OpenAiChatCompletions => {
            let requested = object
                .remove("max_completion_tokens")
                .and_then(|value| value.as_u64());
            super::generative_model::apply_chat_parameters(object, parameters)
                .map_err(|_| GatewayPrepareError::Configuration)?;
            object.remove("max_tokens");
            object.remove("max_completion_tokens");
            let cap_field =
                if parameters.max_completion_tokens.is_none() && parameters.max_tokens.is_some() {
                    "max_tokens"
                } else {
                    "max_completion_tokens"
                };
            ("chat/completions", cap_field, requested)
        }
        LlmTransport::AnthropicMessages => {
            // The gateway translation has already applied the profile to this body.
            let requested = object.get("max_tokens").and_then(Value::as_u64);
            ("messages", "max_tokens", requested)
        }
    };
    // Preserve a client's smaller output bound when the profile also specifies a limit.
    if let Some(limit) = requested
        .into_iter()
        .chain(parameters.max_tokens.map(u64::from))
        .chain(parameters.max_completion_tokens.map(u64::from))
        .min()
    {
        object.insert(cap_field.to_owned(), json!(limit));
    }
    let url = endpoint(provider.effective_endpoint(), resource)
        .map_err(|_| GatewayPrepareError::Configuration)?;
    let bytes = serde_json::to_vec(&body).map_err(|_| GatewayPrepareError::Configuration)?;
    Ok(PreparedGatewayRequest { url, bytes })
}

pub(crate) async fn send_gateway(
    model: &crate::db::GatewayModel,
    prepared: PreparedGatewayRequest,
    config: &ProviderExecutionConfig,
) -> Result<(ClientResponse, Instant, observe::Redactor), ProviderExecutionError> {
    let provider = &model.llm.provider;
    send_body(
        prepared.url,
        (provider.credential_ref.as_deref(), &provider.headers),
        model,
        config,
        ProviderBody::EncodedStreaming(prepared.bytes),
        Some(provider.transport),
    )
    .await
}

/// The lowercased host and path of a provider reached over HTTPS on port 443.
fn https_target(provider: &crate::db::entities::ProviderSnapshot) -> Option<(String, String)> {
    let target = provider_uri(provider.effective_endpoint())?;
    if target.scheme_str() != Some("https") || target.port_u16().unwrap_or(443) != 443 {
        return None;
    }
    let host = target.host()?.to_ascii_lowercase();
    let path = target.path().as_str().trim_end_matches('/').to_owned();
    Some((host, path))
}

fn is_official_anthropic(provider: &crate::db::entities::ProviderSnapshot) -> bool {
    provider.transport == crate::db::entities::LlmTransport::AnthropicMessages
        && https_target(provider).is_some_and(|(host, path)| {
            host == "api.anthropic.com" && matches!(path.as_str(), "/v1" | "/v1/messages")
        })
}

pub(super) fn input_token_count_endpoint(
    provider: &crate::db::entities::ProviderSnapshot,
) -> Option<Url> {
    use crate::db::entities::LlmTransport;
    let (host, path) = https_target(provider)?;
    let resource = match (provider.transport, host.as_str(), path.as_str()) {
        (
            LlmTransport::OpenAiResponses,
            "api.openai.com" | "us.api.openai.com" | "eu.api.openai.com",
            "/v1" | "/v1/responses",
        ) => "responses/input_tokens",
        (LlmTransport::AnthropicMessages, _, _) if is_official_anthropic(provider) => {
            "messages/count_tokens"
        }
        (
            LlmTransport::OpenAiResponses
            | LlmTransport::AnthropicMessages
            | LlmTransport::OpenAiChatCompletions,
            _,
            _,
        ) => return None,
    };
    endpoint(provider.effective_endpoint(), resource).ok()
}

#[derive(Clone, Copy)]
pub(super) enum InputTokenCount {
    Counted(u64),
    RequestUnavailable,
    EndpointUnavailable,
}

pub(super) async fn count_input_tokens(
    endpoint: Url,
    provider: &crate::db::entities::ProviderSnapshot,
    resolver: &dyn CredentialResolver,
    request: &Value,
    cancellation: &CancellationToken,
    deadline: Instant,
) -> InputTokenCount {
    use crate::db::entities::LlmTransport;
    use InputTokenCount::{EndpointUnavailable, RequestUnavailable};

    let Some(timeout) = deadline.checked_duration_since(Instant::now()) else {
        return EndpointUnavailable;
    };
    let fields: &[&str] = match provider.transport {
        LlmTransport::OpenAiResponses => &[
            "model",
            "input",
            "instructions",
            "tools",
            "tool_choice",
            "truncation",
            "previous_response_id",
            "conversation",
            "reasoning",
            "text",
        ],
        LlmTransport::AnthropicMessages => &[
            "model",
            "messages",
            "system",
            "tools",
            "tool_choice",
            "thinking",
            "output_config",
        ],
        LlmTransport::OpenAiChatCompletions => return EndpointUnavailable,
    };
    let input = Value::Object(
        fields
            .iter()
            .filter_map(|&field| {
                request
                    .get(field)
                    .map(|value| (field.to_owned(), value.clone()))
            })
            .collect(),
    );
    let config = ProviderExecutionConfig {
        timeout,
        cancellation: cancellation.clone(),
        ..ProviderExecutionConfig::default()
    };
    let count = async {
        let (response, _, _) = send(
            endpoint,
            (provider.credential_ref.as_deref(), &provider.headers),
            resolver,
            &config,
            &input,
            None,
            Some(provider.transport),
        )
        .await
        .map_err(|error| {
            let outcome = if matches!(error, ProviderExecutionError::Build { .. }) {
                EndpointUnavailable
            } else {
                RequestUnavailable
            };
            (
                outcome,
                "request failed before a count was received".to_owned(),
            )
        })?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let outcome = match status {
                401 | 405 | 501 => EndpointUnavailable,
                // A 404 can also refer to an earlier provider-side resource in the request.
                404 if input["previous_response_id"].is_null()
                    && input["conversation"].is_null() =>
                {
                    EndpointUnavailable
                }
                403 => {
                    let denied = observe::bounded_bytes(response, 4096)
                        .await
                        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                        .is_some_and(|body| {
                            ["/error/code", "/error/type"].into_iter().any(|field| {
                                matches!(
                                    body.pointer(field).and_then(Value::as_str),
                                    Some(
                                        "permission_error"
                                            | "permission_denied"
                                            | "insufficient_permissions"
                                    )
                                )
                            })
                        });
                    if denied {
                        EndpointUnavailable
                    } else {
                        RequestUnavailable
                    }
                }
                _ => RequestUnavailable,
            };
            return Err((outcome, format!("HTTP {status}")));
        }
        let tokens = observe::bounded_bytes(response, 4096)
            .await
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|body| body["input_tokens"].as_u64());
        tokens.ok_or_else(|| {
            (
                RequestUnavailable,
                "response did not contain a valid token count".to_owned(),
            )
        })
    };
    let result = match select(
        cancellation.cancelled(),
        ntex::time::timeout(timeout, count),
    )
    .await
    {
        Either::Left(()) => return EndpointUnavailable,
        Either::Right(Ok(result)) => result,
        Either::Right(Err(_)) => Err((EndpointUnavailable, "request timed out".to_owned())),
    };
    match result {
        Ok(tokens) => InputTokenCount::Counted(tokens),
        Err((outcome, reason)) => {
            log::info!(
                "{} input token count unavailable: {reason}",
                provider.transport.as_str(),
            );
            outcome
        }
    }
}

pub(super) async fn send(
    endpoint: Url,
    (credential_ref, frozen_headers): (Option<&str>, &FrozenHeaders),
    resolver: &dyn CredentialResolver,
    config: &ProviderExecutionConfig,
    body: &Value,
    sink: Option<&mut dyn ProviderOutputSink>,
    transport: Option<crate::db::entities::LlmTransport>,
) -> Result<(ClientResponse, Instant, observe::Redactor), ProviderExecutionError> {
    send_body(
        endpoint,
        (credential_ref, frozen_headers),
        resolver,
        config,
        ProviderBody::Json { body, sink },
        transport,
    )
    .await
}

enum ProviderBody<'body, 'sink> {
    Json {
        body: &'body Value,
        sink: Option<&'sink mut dyn ProviderOutputSink>,
    },
    EncodedStreaming(Vec<u8>),
}

async fn send_body(
    endpoint: Url,
    (credential_ref, frozen_headers): (Option<&str>, &FrozenHeaders),
    resolver: &dyn CredentialResolver,
    config: &ProviderExecutionConfig,
    mut body: ProviderBody<'_, '_>,
    transport: Option<crate::db::entities::LlmTransport>,
) -> Result<(ClientResponse, Instant, observe::Redactor), ProviderExecutionError> {
    use self::headers::{credential_header, resolve_request_headers};
    use self::transport::provider_client_for;

    let stream = match &body {
        ProviderBody::Json { body, .. } => transport.is_some() && body["stream"] == true,
        ProviderBody::EncodedStreaming(_) => true,
    };
    let anthropic = transport == Some(crate::db::entities::LlmTransport::AnthropicMessages);
    let operation = if transport.is_some() {
        "provider"
    } else {
        "decision"
    };
    let credential = resolver.resolve(credential_ref).await?;
    let mut headers = resolve_request_headers(frozen_headers, resolver).await?;
    if anthropic
        && matches!(&body, ProviderBody::Json { body, .. }
            if !body["thinking"]["block_binding"].is_null())
    {
        headers.add_anthropic_beta(anthropic::BINDING_CONTROLS_BETA)?;
    }
    let redactor = observe::Redactor::new(credential.as_deref()).with_secrets(headers.secrets());
    let authorization = credential_header(credential.as_deref(), anthropic)?;
    let cancelled = || ProviderExecutionError::NotDelivered {
        message: format!("{operation} execution was cancelled before sending"),
    };
    if config.cancellation.is_cancelled() {
        return Err(cancelled());
    }
    let timeout = config.handshake_timeout(stream);
    let client = provider_client_for(&config.destination, &endpoint).await?;
    let session = config
        .session_id
        .filter(|_| stream && endpoint.host() == Some("opencode.ai"))
        .map(|id| format!("ocg-{}", id.get()));
    let accept = if stream {
        "text/event-stream"
    } else {
        "application/json"
    };
    let request = headers
        .apply(client.post(endpoint).timeout(timeout))
        .set_header(CONTENT_TYPE, "application/json")
        .set_header(ACCEPT, accept)
        .if_some(stream.then_some("no-cache"), |value, request| {
            request.set_header("Cache-Control", value)
        })
        .if_some(session, |session, request| {
            request.set_header("x-opencode-session", session)
        })
        .if_some(
            anthropic.then_some(anthropic::API_VERSION),
            |version, request| request.set_header("anthropic-version", version),
        )
        .if_some(authorization, |(name, value), request| {
            request.set_header(name, value)
        });
    if config.cancellation.is_cancelled() {
        return Err(cancelled());
    }
    if let ProviderBody::Json {
        body,
        sink: Some(sink),
    } = &mut body
    {
        // Borrow the sink mutably without consuming the request body.
        sink.sending(body)
            .await
            .map_err(|error| ProviderExecutionError::NotDelivered {
                message: error.message,
            })?;
    }
    // Cancellation during the send-record write can leave evidence even before network I/O.
    if config.cancellation.is_cancelled() {
        return Err(ProviderExecutionError::Interrupted {
            message: format!("{operation} execution was cancelled at the send boundary"),
        });
    }
    let started = Instant::now();
    let send = async {
        match body {
            ProviderBody::Json { body, .. } => request.send_json(body).await,
            ProviderBody::EncodedStreaming(bytes) => request.send_body(bytes).await,
        }
    };
    let sent = select(
        config.cancellation.cancelled(),
        ntex::time::timeout(timeout, send),
    )
    .await;
    let response = match sent {
        Either::Left(()) => {
            return Err(ProviderExecutionError::Interrupted {
                message: format!("{operation} execution was cancelled before a response arrived"),
            });
        }
        Either::Right(sent) => sent,
    }
    .map_err(|_| ProviderExecutionError::Unknown {
        message: format!("{operation} request timed out after it may have been delivered"),
        facts: None,
        finished: false,
    })?
    .map_err(|error| observe::classify_client_error(error.into_error()))?;
    Ok((response, started, redactor))
}

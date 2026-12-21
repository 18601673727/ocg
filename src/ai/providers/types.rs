use super::{
    CancellationToken, CompletedToolCall, DEFAULT_TIMEOUT, Duration, FrozenExecutionConfig, Future,
    IntermediateOutputKind, InvalidToolCall, MAX_OUTPUT_BYTES, NormalizedUsage, Pin,
    ProviderFailure, Timestamp, UsageFinality, Value,
};
use crate::db::entities::{ChatFinishReason, FinalResult, LlmTransport};
use crate::network::http::LoopbackProxy;

pub trait CredentialResolver: Send + Sync {
    fn resolve<'a>(
        &'a self,
        credential_ref: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, ProviderExecutionError>> + Send + 'a>>;
}

pub trait ProviderOutputSink {
    fn append<'a>(
        &'a mut self,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>>;

    fn append_observed<'a>(
        &'a mut self,
        observation: ProviderObservation,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        Box::pin(async move {
            self.observe(observation).await;
            self.append(kind, part, text).await
        })
    }

    fn finish_stream<'a>(
        &'a mut self,
        observation: ProviderObservation,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        if !text.is_empty() {
            return self.append_observed(observation, kind, part, text);
        }
        Box::pin(async move {
            self.observe(observation).await;
            Ok(())
        })
    }

    fn sending<'a>(
        &'a mut self,
        _body: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn observe<'a>(
        &'a mut self,
        _observation: ProviderObservation,
    ) -> Pin<Box<dyn Future<Output = ()> + 'a>> {
        Box::pin(async {})
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderObservation {
    pub observed_at: Timestamp,
    pub fact: ProviderFact,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ProviderFact {
    NotDelivered,
    Delivered,
    Usage {
        usage: NormalizedUsage,
        finality: UsageFinality,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSinkError {
    pub message: String,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct EnvironmentCredentialResolver;

impl CredentialResolver for EnvironmentCredentialResolver {
    fn resolve<'a>(
        &'a self,
        credential_ref: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, ProviderExecutionError>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(name) = credential_ref else {
                return Ok(None);
            };
            std::env::var(name).map(Some).map_err(|error| match error {
                std::env::VarError::NotPresent => ProviderExecutionError::Build {
                    message: format!("credential reference `{name}` is not present"),
                },
                std::env::VarError::NotUnicode(_) => ProviderExecutionError::Build {
                    message: format!("credential reference `{name}` is not valid UTF-8"),
                },
            })
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum DestinationPolicy {
    #[default]
    Standard,
    ApprovedHttps {
        request_url: String,
        proxy: LoopbackProxy,
    },
}

impl DestinationPolicy {
    pub(crate) fn scheduled_external(
        policy: &crate::db::entities::ScheduledExternalPolicyConfig,
    ) -> Self {
        Self::ApprovedHttps {
            request_url: policy.endpoint().to_owned(),
            proxy: policy.proxy(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProviderExecutionConfig {
    pub session_id: Option<crate::db::entities::JobId>,
    pub timeout: Duration,
    pub first_delta_timeout: Option<Duration>,
    pub max_output_bytes: usize,
    pub cancellation: CancellationToken,
    pub destination: DestinationPolicy,
}

impl ProviderExecutionConfig {
    pub(crate) fn for_profile(&self, frozen: &FrozenExecutionConfig) -> Self {
        self.for_model(&frozen.llm)
    }

    pub(crate) fn for_model(&self, model: &crate::db::entities::FrozenLlmConfig) -> Self {
        let mut config = self.clone();
        if model
            .config
            .declared_capabilities
            .contains(&crate::db::entities::ModelCapability::Reasoning)
        {
            config.first_delta_timeout = Some(Duration::from_secs(600));
        }
        config
    }

    pub(super) fn handshake_timeout(&self, stream: bool) -> Duration {
        if stream {
            self.first_delta_timeout.unwrap_or(self.timeout)
        } else {
            self.timeout
        }
    }
}

impl Default for ProviderExecutionConfig {
    fn default() -> Self {
        Self {
            session_id: None,
            timeout: DEFAULT_TIMEOUT,
            first_delta_timeout: None,
            max_output_bytes: MAX_OUTPUT_BYTES,
            cancellation: CancellationToken::default(),
            destination: DestinationPolicy::Standard,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProviderExecutionResult {
    pub text: String,
    pub tool_calls: Vec<CompletedToolCall>,
    pub refused: Vec<InvalidToolCall>,
    pub usage: NormalizedUsage,
    pub finish_reason: Option<ChatFinishReason>,
    pub raw_finish_reason: Option<String>,
    pub status_code: u16,
    pub request_id: Option<String>,
    pub ttfb: Duration,
    pub finished_in: Duration,
    pub(crate) response_output: Option<super::responses::ResponseOutput>,
    pub(crate) failure: Option<ProviderFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseFacts {
    pub status_code: u16,
    pub finish_reason: Option<ChatFinishReason>,
    pub raw_finish_reason: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderExecutionError {
    #[error("provider request could not be built: {message}")]
    Build { message: String },
    #[error("provider request failed before delivery: {message}")]
    NotDelivered { message: String },
    #[error("provider response failed after possible delivery: {message}")]
    Unknown {
        message: String,
        facts: Option<ResponseFacts>,
        finished: bool,
    },
    #[error("provider response failed after possible delivery: {failure}")]
    StreamFailure {
        failure: Box<ProviderFailure>,
        facts: ResponseFacts,
        finished: bool,
    },
    #[error("provider rejected the request: {failure}")]
    Rejected { failure: ProviderFailure },
    #[error("provider stream was incomplete: {message}")]
    Incomplete {
        message: String,
        facts: ResponseFacts,
    },
    #[error("provider execution was interrupted locally: {message}")]
    Interrupted { message: String },
    #[error("provider execution stopped locally: {message}")]
    Stopped {
        message: String,
        facts: ResponseFacts,
    },
    #[error("{stream}; additionally, streamed output could not be persisted: {message}")]
    OutputPersistence {
        message: String,
        stream: Box<ProviderExecutionError>,
    },
    #[error("provider response completed but its output could not be persisted: {message}")]
    CompletionUnpersisted {
        message: String,
        result: Box<ProviderExecutionResult>,
    },
}

impl From<crate::network::http::HttpError> for ProviderExecutionError {
    fn from(error: crate::network::http::HttpError) -> Self {
        Self::Build {
            message: error.message,
        }
    }
}

impl ProviderExecutionResult {
    pub(crate) fn terminal_failure(&self, transport: LlmTransport) -> Option<FinalResult> {
        let failure = self.failure.as_ref()?;
        let code = match transport {
            LlmTransport::OpenAiResponses => "responses_terminal_failure",
            LlmTransport::OpenAiChatCompletions | LlmTransport::AnthropicMessages => {
                "provider_terminal_failure"
            }
        };
        Some(FinalResult {
            summary: Some(failure.message.clone()),
            code: Some(code.to_owned()),
            goal_reached: Some(false),
            value: Some(serde_json::json!({
                "text": self.text,
                "finish_reason": self.raw_finish_reason,
                "provider_code": failure.provider_code,
                "request_id": failure.request_id,
            })),
        })
    }

    pub fn admitted(self) -> Result<Self, ProviderExecutionError> {
        if let Some(refusal) = self.refused.iter().min_by_key(|refusal| refusal.index) {
            return Err(incomplete_tool_calls(
                refusal.clone(),
                ResponseFacts {
                    status_code: self.status_code,
                    finish_reason: self.finish_reason,
                    raw_finish_reason: self.raw_finish_reason,
                },
            ));
        }
        Ok(self)
    }

    #[must_use]
    pub fn requests_tools(&self) -> bool {
        !self.tool_calls.is_empty()
    }
}

impl ProviderExecutionError {
    pub fn failure(&self) -> Option<&ProviderFailure> {
        match self {
            Self::Rejected { failure } => Some(failure),
            Self::OutputPersistence { stream, .. } => stream.failure(),
            Self::Build { .. }
            | Self::NotDelivered { .. }
            | Self::Unknown { .. }
            | Self::StreamFailure { .. }
            | Self::Incomplete { .. }
            | Self::Interrupted { .. }
            | Self::Stopped { .. }
            | Self::CompletionUnpersisted { .. } => None,
        }
    }
}

pub(crate) fn incomplete_tool_calls(
    error: InvalidToolCall,
    facts: ResponseFacts,
) -> ProviderExecutionError {
    ProviderExecutionError::Incomplete {
        message: error.to_string(),
        facts,
    }
}

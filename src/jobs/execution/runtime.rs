use std::borrow::Cow;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::tools::tool_loop::{
    CallAnswers, CallSite, REQUEST_COMMAND_TOOL_NAME, ToolExecution, ToolLoopStop, answer_calls,
};
use crate::ai::compact::{ContextLimits, ToolContext};
use crate::ai::development::DevelopmentExecution;
use crate::ai::providers::openai_compatible::{ChatConversation, ChatMessage, ChatToolCallWire};
use crate::ai::providers::{
    self, CancellationToken, DestinationPolicy, OutputSinkError, ProviderExecutionConfig,
    ProviderExecutionError, ProviderExecutionResult, ProviderFact, ProviderObservation,
    ProviderOutputSink,
};
use crate::db::entities::{
    AnswerUsage, AppendedOutput, AvailabilityStat, FinalResult, IntermediateOutputKind,
    JobFinalization, JobOutput, Measurements, MessageBody, Metrics, RequestNumber, StreamUsage,
    Timestamp, TokenAnnotation, Violation,
};
use crate::db::{DatabaseError, DatabaseHandle};
use crate::jobs::authorization::scheduled::ScheduledExternalGrant;
use crate::support::cancellation::CancellationReason;
use crate::support::secrets::SecretStream;

#[derive(Clone, Copy)]
pub(crate) enum EndpointPolicy<'a> {
    Configured,
    ScheduledExternal(&'a ScheduledExternalGrant),
}

impl EndpointPolicy<'_> {
    pub(crate) fn from_model_endpoint(endpoint: &str) -> Option<Self> {
        providers::provider_uri(endpoint).map(|_| Self::Configured)
    }

    fn permits(self, endpoint: &str, config: &ProviderExecutionConfig) -> bool {
        match self {
            EndpointPolicy::Configured => {
                providers::provider_uri(endpoint).is_some()
                    && config.destination == DestinationPolicy::Standard
            }
            EndpointPolicy::ScheduledExternal(grant) => {
                grant.permits_endpoint(endpoint) && grant.permits_destination(&config.destination)
            }
        }
    }

    fn refusal(self) -> &'static str {
        match self {
            EndpointPolicy::Configured => "valid configured Provider endpoint required",
            EndpointPolicy::ScheduledExternal(_) => {
                "the durable scheduled external endpoint is required"
            }
        }
    }
}

pub(crate) async fn supervise_speech(
    database: &DatabaseHandle,
    handoff: &crate::db::DevelopmentHandoff,
    config: &ProviderExecutionConfig,
    policy: EndpointPolicy<'_>,
) -> Result<AppendedOutput, DatabaseError> {
    use crate::db::entities::{SpeechParameters, UncertaintyReason};
    use providers::SpeechError;

    let invalid =
        || DatabaseError::Rejected(Violation::InvalidValue("handoff", "Speech Job required"));
    let text = handoff.speech_text().ok_or_else(invalid)?;
    let (frozen, request, _) = handoff.generative_inputs().ok_or_else(invalid)?;
    if handoff.contains_secret(text) {
        return settle_development_unsent(
            database,
            handoff,
            RequestNumber::FIRST,
            handoff.first_output_sequence(),
            None,
            SpeechParameters::CREDENTIAL_BLOCKED_CODE,
            SpeechParameters::CREDENTIAL_BLOCKED_MESSAGE,
        )
        .await;
    }
    let result = if policy.permits(frozen.llm.provider.effective_endpoint(), config) {
        providers::synthesize_speech(frozen, text, request, handoff, config).await
    } else {
        Err(SpeechError::Unsent)
    };
    let (code, message) = match result {
        Ok(audio) if !handoff.contains_secret(&audio.model) => {
            return database
                .finalize_speech_job(handoff, audio.bytes, audio.duration_ms, audio.model)
                .await;
        }
        Err(SpeechError::Uncertain) => {
            database
                .record_development_uncertain(
                    handoff,
                    cancellation_uncertainty(
                        config.cancellation.reason(),
                        UncertaintyReason::RequestPossiblySent,
                    ),
                    None,
                )
                .await?;
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "speech",
                "provider delivery is uncertain; the request was not sent again",
            )));
        }
        Err(SpeechError::Unsent) => {
            return settle_development_unsent(
                database,
                handoff,
                RequestNumber::FIRST,
                handoff.first_output_sequence(),
                config.cancellation.reason(),
                "speech_not_sent",
                "The speech request could not be sent. Check the configured OpenAI Connection.",
            )
            .await;
        }
        Err(SpeechError::Rejected(401)) => (
            "speech_provider_unauthenticated",
            "OpenAI rejected the stored Connection credential (HTTP 401).",
        ),
        Err(SpeechError::Rejected(403 | 404)) => (
            "speech_model_access_denied",
            "OpenAI denied access to the configured speech model (HTTP 403 or 404).",
        ),
        Err(SpeechError::Rejected(429)) => (
            "speech_provider_rate_limit",
            "OpenAI rejected the speech request due to rate limits or quota (HTTP 429).",
        ),
        Err(SpeechError::Rejected(_)) => (
            "speech_provider_rejected",
            "OpenAI rejected the speech request.",
        ),
        Err(SpeechError::TranscriptMismatch) => (
            "speech_transcript_mismatch",
            "The generated audio transcript differs from the script. No audio was published.",
        ),
        Ok(_) | Err(SpeechError::InvalidAudio) => (
            "speech_invalid_audio",
            "The provider did not return a usable MP3 and model identity.",
        ),
    };
    database
        .finalize_development_job(
            handoff,
            handoff.first_output_sequence(),
            JobFinalization::Failed(FinalResult {
                summary: Some(message.to_owned()),
                code: Some(code.to_owned()),
                goal_reached: Some(false),
                value: None,
            }),
        )
        .await
}

fn incomplete_evidence() -> DatabaseError {
    DatabaseError::Rejected(Violation::InvalidValue(
        "execution",
        "incomplete execution evidence; ownership remains held",
    ))
}

pub(crate) async fn supervise_development_generative(
    database: &DatabaseHandle,
    mut execution: DevelopmentExecution,
    config: &ProviderExecutionConfig,
    policy: EndpointPolicy<'_>,
    mut tools: Option<ToolExecution>,
) -> Result<AppendedOutput, DatabaseError> {
    let handoff = &execution.handoff;
    let (frozen, prepared, token) =
        handoff
            .generative_inputs()
            .ok_or(DatabaseError::Rejected(Violation::InvalidValue(
                "handoff",
                "generative handoff required",
            )))?;
    let mut conversation = execution
        .conversation
        .take()
        .ok_or(DatabaseError::Rejected(Violation::InvalidValue(
            "handoff",
            "generative handoff required",
        )))?;
    let mut output_seq = handoff.first_output_sequence();
    let local_rejection =
        if config.max_output_bytes == 0 || config.max_output_bytes > 16 * 1024 * 1024 {
            Some("loopback output limit is invalid")
        } else if !policy.permits(frozen.llm.provider.effective_endpoint(), config) {
            Some(policy.refusal())
        } else {
            offer_mismatch(&conversation, tools.as_ref())
        };
    if let Some(message) = local_rejection {
        return settle_development_unsent(
            database,
            handoff,
            RequestNumber::FIRST,
            output_seq,
            None,
            NOT_SENT,
            message,
        )
        .await;
    }
    let limits = ContextLimits::for_profile(&frozen.llm);
    let max_requests = tools
        .as_ref()
        .map_or(1, |tools| tools.limits.max_provider_requests);
    let mut context = tools
        .as_ref()
        .map(|_| ToolContext::new(&conversation, limits, execution.chat_tool_bytes()));
    let mut compacted = false;
    let mut body = Cow::Borrowed(prepared);
    let mut request = RequestNumber::FIRST;
    loop {
        let mut sink = DevelopmentLoopbackSink {
            database,
            execution: &execution,
            request,
            prepared: &body,
            conversation: Some(&conversation),
            compacted,
            cancellation: &config.cancellation,
            destination: &config.destination,
            output_seq,
            sent: false,
            evidence_incomplete: false,
            persisted_usage: false,
            stream_end: None,
            secret_stream: handoff.secret_stream(),
        };
        let result = crate::ai::generative_model::execute_conversation(
            frozen,
            &conversation,
            &body,
            handoff,
            config,
            Some(&mut sink),
        )
        .await;
        let result = match result {
            Ok(result) if tools.is_none() => result.admitted(),
            other => other,
        };
        let result = match result {
            Ok(result) if tools.is_some() || !result.requests_tools() => result,
            Ok(_) => {
                sink.flush_stream_end()
                    .await
                    .map_err(|_| incomplete_evidence())?;
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "execution",
                    "the response requested tools, which this execution does not run; ownership remains held",
                )));
            }
            Err(error) => {
                let error = match sink.flush_stream_end().await {
                    Ok(()) => error,
                    Err(output) => ProviderExecutionError::OutputPersistence {
                        message: output.message,
                        stream: Box::new(error),
                    },
                };
                if sink.evidence_incomplete {
                    return Err(incomplete_evidence());
                }
                return settle_development_error(
                    database,
                    handoff,
                    request,
                    sink.output_seq,
                    config,
                    sink.sent,
                    error,
                )
                .await;
            }
        };
        if !sink.sent || sink.evidence_incomplete {
            return Err(incomplete_evidence());
        }
        let recorded = record_answered_request(&sink, &result, frozen.llm.provider.transport).await;
        if matches!(
            recorded,
            Err(DatabaseError::Rejected(_) | DatabaseError::InsufficientSpace { .. })
        ) {
            sink.flush_stream_end()
                .await
                .map_err(|_| incomplete_evidence())?;
        }
        recorded?;
        output_seq = sink.output_seq;
        drop(sink);
        if let Some(failure) = result.terminal_failure(frozen.llm.provider.transport) {
            return database
                .finalize_development_failure(
                    handoff,
                    output_seq,
                    JobFinalization::Failed(failure),
                    None,
                )
                .await;
        }
        let Some((tools, context)) = tools
            .as_mut()
            .zip(context.as_mut())
            .filter(|_| result.requests_tools())
        else {
            let mut value = providers::result_value(&result);
            #[cfg(unix)]
            if let Some(workspace) = tools.as_ref().and_then(|tools| tools.workspace.as_ref()) {
                attach_file_snapshots(&mut value, workspace, &result.text).await;
            }
            let finalization = JobFinalization::Completed(FinalResult {
                summary: None,
                code: None,
                goal_reached: None,
                value: Some(value),
            });
            return database
                .finalize_development_job(handoff, output_seq, finalization)
                .await;
        };
        let site = CallSite {
            database,
            handoff,
            request,
        };
        let (answers, temporary_commands) = match answer_calls(
            tools,
            &site,
            &conversation,
            &result.tool_calls,
            &result.refused,
            &config.cancellation,
        )
        .await
        {
            Ok(CallAnswers::Answered {
                answers,
                temporary_commands,
            }) => (answers, temporary_commands),
            Ok(CallAnswers::Awaiting(awaiting)) => {
                let finalization = JobFinalization::Completed(FinalResult {
                    summary: Some(awaiting_summary(&result, &awaiting)),
                    code: Some(crate::db::entities::AWAITING_TOOL_DECISION.to_owned()),
                    goal_reached: None,
                    value: Some(providers::result_value(&result)),
                });
                return database
                    .finalize_development_job(handoff, output_seq, finalization)
                    .await;
            }
            Err(stop) => {
                return settle_tool_stop(database, handoff, output_seq, Some(&result), stop).await;
            }
        };
        if !temporary_commands.is_empty() {
            #[cfg(unix)]
            let offer_changed = match tools.add_temporary_commands(temporary_commands) {
                Ok(changed) => changed,
                Err(error) => {
                    let stop = ToolLoopStop::ResponseUnserializable {
                        message: error.to_string(),
                    };
                    return settle_tool_stop(database, handoff, output_seq, Some(&result), stop)
                        .await;
                }
            };
            #[cfg(not(unix))]
            let offer_changed = false;
            if offer_changed {
                conversation.tools = tools.offer.wires();
                context.tools_changed(&conversation);
            }
        }
        let next = request
            .next()
            .filter(|next| next.get() <= max_requests)
            .ok_or(ToolLoopStop::RequestLimit {
                limit: max_requests,
            });
        let next = match next {
            Ok(next) => next,
            Err(stop) => {
                return settle_tool_stop(database, handoff, output_seq, Some(&result), stop).await;
            }
        };
        let compaction = context.record_batch(
            &mut conversation,
            request,
            &result,
            assistant_message(&result, frozen.llm.provider.transport),
            answers,
        );
        compacted = compaction.is_some();
        if let Some((before, after)) = compaction {
            log::info!(
                "compacted tool context for job {} after request {}: {before} -> {after} estimated tokens",
                handoff.job(),
                request.get(),
            );
        }
        if !tools.unattended
            && limits
                .context_window
                .is_some_and(|window| context.tokens() > u64::from(window))
        {
            return settle_tool_stop(
                database,
                handoff,
                output_seq,
                Some(&result),
                ToolLoopStop::ContextWindow,
            )
            .await;
        }
        body = match crate::ai::generative_model::request_body(&frozen.llm, &conversation) {
            Ok(body) => Cow::Owned(body),
            Err(error) => {
                let stop = ToolLoopStop::ResponseUnserializable {
                    message: error.to_string(),
                };
                return settle_tool_stop(database, handoff, output_seq, Some(&result), stop).await;
            }
        };
        if matches!(policy, EndpointPolicy::ScheduledExternal(_)) {
            let recheck = match ScheduledExternalGrant::load(database, token).await {
                Ok(Some(live_grant)) => {
                    let body_bytes = crate::db::serialized_len(body.as_ref()).unwrap_or(usize::MAX);
                    let ep_ok = live_grant
                        .permits_endpoint(frozen.llm.provider.effective_endpoint())
                        && live_grant.permits_destination(&config.destination);
                    if !ep_ok {
                        Err("the scheduled external endpoint or route is no longer authorized")
                    } else if body_bytes > live_grant.limits().max_request_bytes {
                        Err("the multi-turn request exceeds the scheduled external byte limit")
                    } else {
                        Ok(())
                    }
                }
                Ok(None) | Err(_) => {
                    Err("the scheduled external policy was revoked or changed mid-execution")
                }
            };
            if let Err(reason) = recheck {
                let stop = ToolLoopStop::AdmissionRefused {
                    index: 0,
                    violation: Violation::InvalidValue("scheduled_external_policy", reason),
                };
                return settle_tool_stop(database, handoff, output_seq, Some(&result), stop).await;
            }
        }
        request = next;
    }
}

#[cfg(unix)]
async fn capture_file_snapshots(
    workspace: crate::workspace::files::read::Workspace,
    text: String,
) -> Vec<serde_json::Value> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ACTIVE: AtomicUsize = AtomicUsize::new(0);
    static LINKS: std::sync::LazyLock<Result<regex::Regex, regex::Error>> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"\]\(\s*<?([^\s)>]+)"));
    static LINES: std::sync::LazyLock<Result<regex::Regex, regex::Error>> =
        std::sync::LazyLock::new(|| {
            regex::Regex::new(r"(?i)(?::(\d+)(?:-\d+)?|#L(\d+)(?:-L?\d+)?)$")
        });
    if ACTIVE
        .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
            (count < 4).then_some(count + 1)
        })
        .is_err()
    {
        return Vec::new();
    }
    struct Slot;
    impl Drop for Slot {
        fn drop(&mut self) {
            ACTIVE.fetch_sub(1, Ordering::AcqRel);
        }
    }
    let slot = Slot;
    let work = crate::workspace::blocking::run(crate::workspace::blocking::Kind::File, move || {
        let _slot = slot;
        let Ok(links) = LINKS.as_ref() else {
            return Vec::new();
        };
        let Ok(lines) = LINES.as_ref() else {
            return Vec::new();
        };
        let stamp = crate::workspace::files::read::mutation_stamp();
        let mut snapshots: Vec<serde_json::Value> = Vec::new();
        for link in links.captures_iter(&text).take(32) {
            let Some(target) = link.get(1).map(|value| value.as_str()) else {
                continue;
            };
            if target.contains("://") || target.starts_with('#') || target.starts_with("//") {
                continue;
            }
            let (path, line) = if let Some(location) = lines.captures(target) {
                let Some(matched) = location.get(0) else {
                    continue;
                };
                let line = location
                    .get(1)
                    .or_else(|| location.get(2))
                    .and_then(|value| value.as_str().parse::<u64>().ok())
                    .unwrap_or(1);
                (&target[..matched.start()], line.max(1))
            } else {
                (target, 1)
            };
            let path_obj = std::path::Path::new(path);
            let reference_path = if path_obj.is_absolute() {
                path.to_owned()
            } else {
                path.trim_start_matches("./").to_owned()
            };
            let relative_owned;
            let rel_path = if path_obj.is_absolute() {
                if let Ok(relative) = path_obj.strip_prefix(workspace.root()) {
                    relative
                } else if let Ok(resolved_path) = path_obj.canonicalize() {
                    let Ok(relative) = resolved_path.strip_prefix(workspace.root()) else {
                        continue;
                    };
                    relative_owned = relative.to_path_buf();
                    relative_owned.as_path()
                } else {
                    continue;
                }
            } else {
                path_obj
            };
            let Some(rel_str) = rel_path.to_str() else {
                continue;
            };
            let rel_str = rel_str.trim_start_matches("./");
            let already_covered = snapshots.iter().any(|existing| {
                existing.get("path").and_then(serde_json::Value::as_str)
                    == Some(reference_path.as_str())
                    && existing
                        .get("start_line")
                        .and_then(serde_json::Value::as_u64)
                        .is_some_and(|start| start <= line)
                    && existing
                        .get("end_line")
                        .and_then(serde_json::Value::as_u64)
                        .is_some_and(|end| end >= line)
            });
            if already_covered {
                continue;
            }
            if let Ok(mut snapshot) = workspace.snapshot_range(rel_str, line) {
                let unchanged = snapshot
                    .get("content")
                    .and_then(|value| value.as_str())
                    .is_some_and(|content| {
                        matches!(
                            crate::db::entities::output_filter::text(content),
                            std::borrow::Cow::Borrowed(_)
                        )
                    });
                if !unchanged {
                    continue;
                }
                if let Some(object) = snapshot.as_object_mut() {
                    object.insert("path".into(), serde_json::Value::String(reference_path));
                }
                snapshots.push(snapshot);
                if snapshots.len() == 4 {
                    break;
                }
            }
        }
        if stamp.is_dirty() {
            Vec::new()
        } else {
            snapshots
        }
    });
    match ntex::util::select(work, ntex::time::sleep(std::time::Duration::from_secs(1))).await {
        ntex::util::Either::Left(Ok(snapshots)) => snapshots,
        ntex::util::Either::Left(Err(_)) | ntex::util::Either::Right(_) => Vec::new(),
    }
}

#[cfg(unix)]
async fn attach_file_snapshots(
    value: &mut serde_json::Value,
    workspace: &crate::workspace::files::read::Workspace,
    text: &str,
) {
    if text.len() > 256 * 1024 || !text.contains("](") {
        return;
    }
    let snapshots = capture_file_snapshots(workspace.clone(), text.to_owned()).await;
    if snapshots.is_empty() {
        return;
    }
    let Some(object) = value.as_object_mut() else {
        return;
    };
    object.insert("file_snapshots".into(), serde_json::Value::Array(snapshots));
    if crate::db::serialized_len(&*value).map_or(true, |bytes| bytes > 512 * 1024)
        && let Some(object) = value.as_object_mut()
    {
        object.remove("file_snapshots");
    }
}

fn awaiting_summary(result: &ProviderExecutionResult, awaiting: &[u32]) -> String {
    let mut summary = String::new();
    for call in result
        .tool_calls
        .iter()
        .filter(|call| awaiting.contains(&call.index))
    {
        if !summary.is_empty() {
            summary.push('\n');
        }
        let arguments = serde_json::from_str::<serde_json::Value>(&call.arguments).ok();
        let text = |key: &str| {
            arguments
                .as_ref()
                .and_then(|value| value.get(key)?.as_str())
                .unwrap_or_default()
        };
        if call.name == REQUEST_COMMAND_TOOL_NAME {
            let argv = arguments
                .as_ref()
                .and_then(|value| value.get("argv")?.as_array().map(Vec::as_slice))
                .unwrap_or_default()
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect::<Vec<_>>()
                .join(" ");
            let _ = write!(
                summary,
                "I ask your approval to add the command `{}` ({argv}) to this Project. {}",
                text("name"),
                text("reason"),
            );
        } else {
            summary.push_str(text("question"));
        }
    }
    summary
}

fn offer_mismatch(
    conversation: &crate::ai::providers::openai_compatible::ChatConversation,
    tools: Option<&ToolExecution>,
) -> Option<&'static str> {
    match tools {
        None if conversation.tools.is_empty() => None,
        None => Some("the prepared request offers tools this execution does not hold"),
        Some(tools) if tools.offer.matches_wires(&conversation.tools) => None,
        Some(_) => Some("the tools changed since the request was prepared"),
    }
}

async fn record_answered_request(
    sink: &DevelopmentLoopbackSink<'_>,
    result: &ProviderExecutionResult,
    transport: crate::db::entities::LlmTransport,
) -> Result<(), DatabaseError> {
    let response = if let Some(output) = &result.response_output {
        match transport {
            crate::db::entities::LlmTransport::AnthropicMessages => {
                MessageBody::new_exact(&providers::anthropic::assistant_content(&output.items))
            }
            crate::db::entities::LlmTransport::OpenAiChatCompletions
            | crate::db::entities::LlmTransport::OpenAiResponses => MessageBody::new_exact(
                &std::collections::BTreeMap::from([("output", &output.items)]),
            ),
        }
    } else {
        serde_json::to_value(assistant_message(result, transport))
            .and_then(|message| MessageBody::new_exact(&message))
    }
    .map_err(|_| {
        DatabaseError::Rejected(Violation::InvalidValue(
            "response",
            "response cannot be recorded",
        ))
    })?;
    sink.execution
        .record_answer(
            sink.database,
            crate::db::entities::ProviderAnswer {
                stat: AvailabilityStat {
                    job: sink.execution.handoff.job(),
                    request: sink.request,
                    observed_at: Timestamp::now(),
                    observation: providers::success_observation(result),
                },
                measurements: providers::metrics(result),
                response,
            },
            sink.stream_end.clone().map(AnswerUsage::Stream),
        )
        .await
}

async fn settle_tool_stop(
    database: &DatabaseHandle,
    handoff: &crate::db::DevelopmentHandoff,
    expected_seq: u32,
    last: Option<&ProviderExecutionResult>,
    stop: ToolLoopStop,
) -> Result<AppendedOutput, DatabaseError> {
    let cancellation = match &stop {
        ToolLoopStop::Interrupted { reason, .. } => Some(*reason),
        _ => None,
    };
    if stop.is_unknown() {
        database
            .record_development_uncertain(
                handoff,
                cancellation_uncertainty(cancellation, crate::db::entities::UncertaintyReason::StopRequestedWithoutConfirmedTermination),
                None,
            )
            .await?;
        return Err(DatabaseError::Rejected(Violation::InvalidValue(
            "execution",
            "the tool loop stopped with a call's effect unknown; the outcome is unknown",
        )));
    }
    let result = FinalResult {
        summary: Some(stop.to_string()),
        code: Some(
            cancellation
                .map_or(TOOL_LOOP_STOPPED, |reason| cancellation_output(reason).0)
                .to_owned(),
        ),
        goal_reached: Some(false),
        value: last.map(providers::result_value),
    };
    database
        .finalize_development_failure(
            handoff,
            expected_seq,
            if cancellation == Some(CancellationReason::UserStop) {
                JobFinalization::Cancelled(result)
            } else {
                JobFinalization::Failed(result)
            },
            None,
        )
        .await
}

pub(crate) async fn supervise_development_decision(
    database: &DatabaseHandle,
    execution: DevelopmentExecution,
    config: &ProviderExecutionConfig,
    policy: EndpointPolicy<'_>,
) -> Result<AppendedOutput, DatabaseError> {
    let handoff = &execution.handoff;
    let (frozen, request, body) =
        handoff
            .decision_inputs()
            .ok_or(DatabaseError::Rejected(Violation::InvalidValue(
                "handoff",
                "Decision handoff required",
            )))?;
    let conversation = execution.conversation.as_ref();
    let job = handoff.job();
    let first_output = handoff.first_output_sequence();
    let local_rejection = match frozen.endpoint() {
        None => Some("explicit endpoint required"),
        Some(endpoint) if !policy.permits(endpoint, config) => Some(policy.refusal()),
        Some(_) => None,
    };
    if let Some(message) = local_rejection {
        return settle_development_unsent(
            database,
            handoff,
            RequestNumber::FIRST,
            first_output,
            None,
            NOT_SENT,
            message,
        )
        .await;
    }
    let mut sink = DevelopmentLoopbackSink {
        database,
        execution: &execution,
        request: RequestNumber::FIRST,
        prepared: body,
        conversation,
        compacted: false,
        cancellation: &config.cancellation,
        destination: &config.destination,
        output_seq: first_output,
        sent: false,
        evidence_incomplete: false,
        persisted_usage: false,
        stream_end: None,
        secret_stream: handoff.secret_stream(),
    };
    let result = crate::ai::decisive_model::execute_decision_with_sink(
        frozen,
        request,
        (body, conversation),
        handoff,
        config,
        crate::db::entities::RequestRef {
            job,
            request: RequestNumber::FIRST,
        },
        &mut sink,
    )
    .await;
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            if sink.evidence_incomplete {
                return Err(incomplete_evidence());
            }
            return settle_development_error(
                database,
                handoff,
                RequestNumber::FIRST,
                sink.output_seq,
                config,
                sink.sent,
                error,
            )
            .await;
        }
    };
    if !sink.sent || sink.evidence_incomplete {
        return Err(DatabaseError::Rejected(Violation::InvalidValue(
            "execution",
            "Decision request evidence incomplete; ownership remains held",
        )));
    }
    let response = MessageBody::new_exact(&result.raw).map_err(|_| {
        DatabaseError::Rejected(Violation::InvalidValue(
            "response",
            "Decision response cannot be recorded",
        ))
    })?;
    let usage = if !sink.persisted_usage && result.usage.has_counts() {
        Some(AnswerUsage::Decision {
            expected_seq: 5,
            metrics: Metrics {
                job,
                request: RequestNumber::FIRST,
                observed_at: Timestamp::now(),
                measurements: Measurements {
                    usage: result.usage,
                    ..Measurements::default()
                },
                token: Some(TokenAnnotation::eligible(
                    crate::db::entities::UsageFinality::Final,
                )),
            },
        })
    } else {
        None
    };
    execution
        .record_answer(
            database,
            crate::db::entities::ProviderAnswer {
                stat: AvailabilityStat {
                    job,
                    request: RequestNumber::FIRST,
                    observed_at: Timestamp::now(),
                    observation: result.availability,
                },
                measurements: Measurements {
                    request_finished_in_ms: Some(
                        result.finished_in.as_millis().min(u128::from(u64::MAX)) as u64,
                    ),
                    ..Measurements::default()
                },
                response,
            },
            usage,
        )
        .await?;
    match result.result {
        Ok(decision) => {
            database
                .finalize_development_decision(handoff, sink.output_seq, decision)
                .await
        }
        Err(failure) => {
            database
                .finalize_development_failure(
                    handoff,
                    sink.output_seq,
                    JobFinalization::Failed(failure),
                    None,
                )
                .await
        }
    }
}

enum DevelopmentSettlement {
    Unsent {
        code: &'static str,
        message: String,
    },
    Refused {
        failure: Box<crate::db::entities::ProviderFailure>,
        observation: crate::db::entities::AvailabilityObservation,
    },
    Held(crate::db::entities::UncertaintyReason),
}

fn development_settlement(error: &ProviderExecutionError, sent: bool) -> DevelopmentSettlement {
    use crate::db::entities::{AvailabilityClassification, UncertaintyReason};
    match error {
        ProviderExecutionError::Build { .. } if !sent => DevelopmentSettlement::Unsent {
            code: BUILD_FAILED,
            message: error.to_string(),
        },
        ProviderExecutionError::NotDelivered { .. } if !sent => DevelopmentSettlement::Unsent {
            code: NOT_DELIVERED,
            message: error.to_string(),
        },
        ProviderExecutionError::Rejected { failure } if sent => {
            let observation = providers::error_observations(error).into_iter().next();
            match observation {
                Some(observation)
                    if matches!(
                        observation.classification(),
                        AvailabilityClassification::Rejected(_)
                    ) =>
                {
                    DevelopmentSettlement::Refused {
                        failure: Box::new(failure.clone()),
                        observation,
                    }
                }
                _ => DevelopmentSettlement::Held(UncertaintyReason::ResponseIncompleteOrInvalid),
            }
        }
        other => DevelopmentSettlement::Held(uncertainty_reason(other)),
    }
}

fn uncertainty_reason(error: &ProviderExecutionError) -> crate::db::entities::UncertaintyReason {
    use crate::db::entities::UncertaintyReason;
    match error {
        ProviderExecutionError::Build { .. }
        | ProviderExecutionError::NotDelivered { .. }
        | ProviderExecutionError::Unknown { facts: None, .. }
        | ProviderExecutionError::Interrupted { .. } => UncertaintyReason::RequestPossiblySent,
        ProviderExecutionError::Unknown { facts: Some(_), .. }
        | ProviderExecutionError::StreamFailure { .. } => UncertaintyReason::ConnectionInterrupted,
        ProviderExecutionError::Rejected { .. }
        | ProviderExecutionError::Incomplete { .. }
        | ProviderExecutionError::CompletionUnpersisted { .. } => {
            UncertaintyReason::ResponseIncompleteOrInvalid
        }
        ProviderExecutionError::Stopped { .. } => {
            UncertaintyReason::StopRequestedWithoutConfirmedTermination
        }
        ProviderExecutionError::OutputPersistence { stream, .. } => uncertainty_reason(stream),
    }
}

async fn settle_development_error(
    database: &DatabaseHandle,
    handoff: &crate::db::DevelopmentHandoff,
    request: RequestNumber,
    expected_seq: u32,
    config: &ProviderExecutionConfig,
    sent: bool,
    error: ProviderExecutionError,
) -> Result<AppendedOutput, DatabaseError> {
    match development_settlement(&error, sent) {
        DevelopmentSettlement::Unsent { code, message } => {
            settle_development_unsent(
                database,
                handoff,
                request,
                expected_seq,
                if code == NOT_DELIVERED {
                    config.cancellation.reason()
                } else {
                    None
                },
                code,
                &message,
            )
            .await
        }
        DevelopmentSettlement::Refused {
            failure,
            observation,
        } => {
            let result = FinalResult {
                summary: Some(format!(
                    "{error}. A complete HTTP response was received; OCG cannot prove that the provider or an intermediary performed no work or incurred no charge."
                )),
                code: Some(PROVIDER_REJECTED.to_owned()),
                goal_reached: Some(false),
                value: Some(serde_json::json!({
                    "status_code": failure.status_code,
                    "provider_code": failure.provider_code,
                    "request_id": failure.request_id,
                    "retryable": failure.retryable,
                })),
            };
            database
                .finalize_development_failure(
                    handoff,
                    expected_seq,
                    JobFinalization::Failed(result),
                    Some((request, Timestamp::now(), observation)),
                )
                .await
        }
        DevelopmentSettlement::Held(reason) => {
            let cancellation = config.cancellation.reason();
            let failure = matches!(&error, ProviderExecutionError::Rejected { .. })
                .then(|| providers::error_observations(&error).into_iter().next())
                .flatten()
                .map(|observation| AvailabilityStat {
                    job: handoff.token().job,
                    request,
                    observed_at: Timestamp::now(),
                    observation,
                });
            database
                .record_development_uncertain(
                    handoff,
                    cancellation_uncertainty(cancellation, reason),
                    failure,
                )
                .await?;
            Err(DatabaseError::Rejected(Violation::InvalidValue(
                "execution",
                match cancellation {
                    Some(CancellationReason::HostShutdown) => {
                        "host shut down after the request may have been sent; the outcome is unknown"
                    }
                    Some(CancellationReason::Deadline) => {
                        "dispatch deadline expired after the request may have been sent; the outcome is unknown"
                    }
                    Some(
                        CancellationReason::UserStop
                        | CancellationReason::Unspecified
                        | CancellationReason::EvidenceUnavailable,
                    )
                    | None => {
                        "provider exchange did not return a supported result; the outcome is unknown"
                    }
                },
            )))
        }
    }
}

async fn settle_development_unsent(
    database: &DatabaseHandle,
    handoff: &crate::db::DevelopmentHandoff,
    request: RequestNumber,
    expected_seq: u32,
    cancellation: Option<CancellationReason>,
    code: &'static str,
    message: &str,
) -> Result<AppendedOutput, DatabaseError> {
    if cancellation.is_some() && request != RequestNumber::FIRST {
        use crate::db::entities::UncertaintyReason;
        database
            .record_development_uncertain(
                handoff,
                cancellation_uncertainty(cancellation, UncertaintyReason::RequestPossiblySent),
                None,
            )
            .await?;
        return Err(DatabaseError::Rejected(Violation::InvalidValue(
            "execution",
            "the tool loop was interrupted after a request; the outcome is unknown",
        )));
    }
    let (code, message) = match cancellation {
        Some(reason) => cancellation_output(reason),
        None => (code, message),
    };
    let summary = if handoff.contains_secret(message) {
        "Execution could not start the provider request.".to_owned()
    } else {
        message.to_owned()
    };
    let result = FinalResult {
        summary: Some(summary),
        code: Some(code.to_owned()),
        goal_reached: Some(false),
        value: None,
    };
    database
        .finalize_development_failure(
            handoff,
            expected_seq,
            if cancellation == Some(CancellationReason::UserStop) {
                JobFinalization::Cancelled(result)
            } else {
                JobFinalization::Failed(result)
            },
            None,
        )
        .await
}

pub(super) fn cancellation_output(reason: CancellationReason) -> (&'static str, &'static str) {
    match reason {
        CancellationReason::UserStop => ("user_stop", "Execution stopped at the user's request."),
        CancellationReason::HostShutdown => (
            "host_shutdown",
            "The host shut down before execution finished.",
        ),
        CancellationReason::Deadline => ("deadline_exceeded", "The dispatch deadline expired."),
        CancellationReason::EvidenceUnavailable => (
            "evidence_unavailable",
            "Execution evidence was unavailable.",
        ),
        CancellationReason::Unspecified => ("interrupted", "Execution was interrupted."),
    }
}

fn cancellation_uncertainty(
    reason: Option<CancellationReason>,
    fallback: crate::db::entities::UncertaintyReason,
) -> crate::db::entities::UncertaintyReason {
    use crate::db::entities::UncertaintyReason;
    match reason {
        Some(CancellationReason::UserStop) => {
            UncertaintyReason::StopRequestedWithoutConfirmedTermination
        }
        Some(CancellationReason::HostShutdown) => UncertaintyReason::HostShutdown,
        Some(CancellationReason::Deadline) => UncertaintyReason::DeadlineExceeded,
        Some(CancellationReason::EvidenceUnavailable) => {
            UncertaintyReason::WorkerAckPendingOrAmbiguous
        }
        Some(CancellationReason::Unspecified) | None => fallback,
    }
}

struct DevelopmentLoopbackSink<'a> {
    database: &'a DatabaseHandle,
    execution: &'a DevelopmentExecution,
    request: RequestNumber,
    prepared: &'a serde_json::Value,
    conversation: Option<&'a ChatConversation>,
    compacted: bool,
    cancellation: &'a CancellationToken,
    destination: &'a DestinationPolicy,
    output_seq: u32,
    sent: bool,
    evidence_incomplete: bool,
    persisted_usage: bool,
    stream_end: Option<StreamUsage>,
    secret_stream: SecretStream<'a, IntermediateOutputKind>,
}

impl ProviderOutputSink for DevelopmentLoopbackSink<'_> {
    fn sending<'a>(
        &'a mut self,
        body: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        Box::pin(async move {
            if self.sent || (!std::ptr::eq(body, self.prepared) && body != self.prepared) {
                return Err(OutputSinkError {
                    message: "prepared request mismatch".into(),
                });
            }
            // The reservation fixes the binding for this allocation generation. Both
            // supervisors checked the destination against that binding before starting.
            let destination_permitted = match self.destination {
                DestinationPolicy::Standard => true,
                DestinationPolicy::ApprovedHttps { .. } => {
                    use ntex::util::{Either, select};
                    match select(
                        self.cancellation.cancelled(),
                        ScheduledExternalGrant::load(self.database, self.execution.handoff.token()),
                    )
                    .await
                    {
                        Either::Left(()) => {
                            return Err(OutputSinkError {
                                message: "provider execution was cancelled during authorization"
                                    .into(),
                            });
                        }
                        Either::Right(result) => result
                            .map_err(|_| OutputSinkError {
                                message:
                                    "scheduled external authorization is unavailable or changed"
                                        .into(),
                            })?
                            .is_some_and(|grant| grant.permits_destination(self.destination)),
                    }
                }
            };
            if !destination_permitted {
                return Err(OutputSinkError {
                    message: "the request destination does not match the Allocation binding".into(),
                });
            }
            if self.cancellation.is_cancelled() {
                return Err(OutputSinkError {
                    message: "provider execution was cancelled before recording the request".into(),
                });
            }
            match self
                .execution
                .record_request(
                    self.database,
                    self.request,
                    body,
                    self.conversation,
                    self.compacted,
                    self.cancellation,
                )
                .await
            {
                Ok(()) => {}
                Err(DatabaseError::Rejected(Violation::InvalidValue("execution", reason)))
                    if reason == crate::db::entities::STOPPED_BEFORE_SEND =>
                {
                    self.cancellation.cancel_for(CancellationReason::UserStop);
                    return Err(OutputSinkError {
                        message: "a stop was requested before the request was sent".into(),
                    });
                }
                Err(error) => {
                    self.evidence_incomplete =
                        matches!(error, DatabaseError::OutcomeUnknown { .. });
                    return Err(OutputSinkError {
                        message: "request evidence unavailable".into(),
                    });
                }
            }
            self.sent = true;
            Ok(())
        })
    }
    fn append<'a>(
        &'a mut self,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        Box::pin(self.append_progress(None, kind, part, text))
    }

    fn finish_stream<'a>(
        &'a mut self,
        observation: ProviderObservation,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OutputSinkError>> + 'a>> {
        Box::pin(self.append_progress(Some(observation), kind, part, text))
    }

    fn observe<'a>(
        &'a mut self,
        observation: ProviderObservation,
    ) -> Pin<Box<dyn Future<Output = ()> + 'a>> {
        Box::pin(async move {
            if let Some(metrics) = self.usage_metrics(observation) {
                self.persist_usage(metrics).await;
            }
        })
    }
}

impl DevelopmentLoopbackSink<'_> {
    fn usage_metrics(&self, observation: ProviderObservation) -> Option<Metrics> {
        let ProviderFact::Usage { usage, finality } = observation.fact else {
            return None;
        };
        usage.has_counts().then(|| Metrics {
            job: self.execution.handoff.job(),
            request: self.request,
            observed_at: observation.observed_at,
            measurements: Measurements {
                usage,
                ..Measurements::default()
            },
            token: Some(TokenAnnotation::eligible(finality)),
        })
    }

    async fn persist_usage(&mut self, metrics: Metrics) {
        let result = self
            .database
            .record_development_partial_usage(
                &self.execution.handoff,
                self.request,
                StreamUsage {
                    metrics,
                    output: None,
                },
            )
            .await;
        self.note_usage(result.is_ok());
    }

    fn note_usage(&mut self, committed: bool) {
        if committed {
            self.persisted_usage = true;
        } else {
            self.evidence_incomplete = true;
            self.cancellation
                .cancel_for(CancellationReason::EvidenceUnavailable);
        }
    }

    async fn append_progress(
        &mut self,
        observation: Option<ProviderObservation>,
        kind: IntermediateOutputKind,
        part: (u32, u32),
        text: &str,
    ) -> Result<(), OutputSinkError> {
        if !text.is_empty() && self.secret_stream.push(kind, text.as_bytes()) {
            if let Some(observation) = observation {
                self.observe(observation).await;
            }
            return Err(OutputSinkError {
                message: "output contains credential material".into(),
            });
        }
        let output = (!text.is_empty()).then(|| {
            (
                self.output_seq,
                JobOutput {
                    part: Some((self.request.get(), part.0, part.1)),
                    kind,
                    summary: Some(text.to_owned()),
                    code: None,
                    goal_reached: None,
                    value: None,
                },
            )
        });
        let next_seq = self
            .output_seq
            .checked_add(u32::from(output.is_some()))
            .ok_or(OutputSinkError {
                message: "output sequence exhausted".into(),
            })?;
        if let Some(metrics) = observation.and_then(|obs| self.usage_metrics(obs)) {
            self.stream_end = Some(StreamUsage { metrics, output });
            if !self.sent
                || self.evidence_incomplete
                || self.execution.handoff.generative_inputs().is_none()
            {
                self.flush_stream_end().await?;
            }
        } else if let Some((seq, output)) = output {
            self.persist_output(seq, output).await?;
        }
        self.output_seq = next_seq;
        Ok(())
    }

    async fn flush_stream_end(&mut self) -> Result<(), OutputSinkError> {
        let Some(usage) = self.stream_end.take() else {
            return Ok(());
        };
        let Some((seq, output)) = &usage.output else {
            self.persist_usage(usage.metrics).await;
            return Ok(());
        };
        match self
            .database
            .record_development_partial_usage(&self.execution.handoff, self.request, usage.clone())
            .await
        {
            Ok(()) => self.note_usage(true),
            Err(DatabaseError::Rejected(_) | DatabaseError::InsufficientSpace { .. }) => {
                self.persist_usage(usage.metrics).await;
                self.persist_output(*seq, output.clone()).await?;
            }
            Err(_) => {
                self.note_usage(false);
                return Err(OutputSinkError {
                    message: "output evidence unavailable".into(),
                });
            }
        }
        Ok(())
    }

    async fn persist_output(&mut self, seq: u32, output: JobOutput) -> Result<(), OutputSinkError> {
        if self
            .database
            .append_development_output(&self.execution.handoff, seq, output)
            .await
            .is_err()
        {
            self.output_seq = seq;
            return Err(OutputSinkError {
                message: "output evidence unavailable".into(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionRuntimeError {
    #[error("scheduler worker stopped")]
    SchedulerStopped,
    #[error("database operation failed: {0}")]
    Database(#[from] DatabaseError),
    #[error("execution worker panicked")]
    WorkerPanicked,
    #[error("the execution runtime is shutting down")]
    ShuttingDown,
}

#[derive(Clone, Debug)]
pub(crate) struct WorkspaceTools {
    data_directory: Arc<crate::host::data_directory::DataDirectory>,
}

impl WorkspaceTools {
    pub(crate) fn new(data_directory: crate::host::data_directory::DataDirectory) -> Self {
        Self {
            data_directory: Arc::new(data_directory),
        }
    }

    pub(crate) fn data_directory(&self) -> &crate::host::data_directory::DataDirectory {
        &self.data_directory
    }
}

const TOOL_LOOP_STOPPED: &str = "tool_loop_stopped";
const PROVIDER_REJECTED: &str = "provider_rejected";
const NOT_DELIVERED: &str = "not_delivered";
const BUILD_FAILED: &str = "build_failed";
const NOT_SENT: &str = "not_sent";
fn assistant_message(
    result: &ProviderExecutionResult,
    transport: crate::db::entities::LlmTransport,
) -> ChatMessage {
    if let Some(output) = &result.response_output
        && transport == crate::db::entities::LlmTransport::OpenAiResponses
    {
        return ChatMessage::responses(output.items.clone());
    }
    let mut message = ChatMessage::assistant(
        Some(result.text.clone()).filter(|text| !text.is_empty()),
        result
            .tool_calls
            .iter()
            .map(ChatToolCallWire::from)
            .collect(),
    );
    message.response_items = result
        .response_output
        .as_ref()
        .map(|output| output.items.clone());
    message
}

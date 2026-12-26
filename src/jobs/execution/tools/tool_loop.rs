use std::borrow::Cow;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use ntex::util::{Either, select};

use super::registry::{
    FailureCertainty, Registration, ToolFailure, ToolFuture, ToolOffer, ToolStart,
};
use crate::ai::providers::CancellationToken;
use crate::ai::providers::openai_compatible::{
    ChatConversation, CompletedToolCall, InvalidToolCall,
};
use crate::db::entities::ToolCallRefusal;
use crate::db::entities::{
    AutomaticToolAnswer, ContentDigest, JobToolCall, MAX_STORED_TOOL_ARGUMENTS_BYTES,
    NotInvokedReason, ProjectCommand, RequestNumber, ToolAdmission, ToolCallRef, ToolDecision,
    ToolEffect, ToolEvidence, ToolOutcome, ToolOutcomeKind, ToolPayload, UncertainCause, Violation,
    WithheldReason,
};
use crate::db::{DatabaseError, DatabaseHandle, DevelopmentHandoff};
use crate::support::cancellation::CancellationReason;

const DEFAULT_MAX_PROVIDER_REQUESTS: u32 = 2048;
const TOOL_RESULT_BYTES: usize = 12 * 1024;
const TOOL_BATCH_RESULT_BYTES: usize = 32 * 1024;

const HANDLER_TIMEOUT: Duration = crate::workspace::command::COMMAND_TIMEOUT
    .saturating_add(crate::workspace::process::STOP_GRACE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ToolLoopLimits {
    pub(crate) handler_timeout: Duration,
    pub(crate) max_provider_requests: u32,
}

impl Default for ToolLoopLimits {
    fn default() -> Self {
        Self {
            handler_timeout: HANDLER_TIMEOUT,
            max_provider_requests: DEFAULT_MAX_PROVIDER_REQUESTS,
        }
    }
}

pub(crate) struct ToolExecution {
    pub(crate) decider: bool,
    pub(crate) unattended: bool,
    pub(crate) offer: ToolOffer,
    pub(crate) limits: ToolLoopLimits,
    pub(crate) stops: crate::db::NativeStops,
    pub(crate) workspace: Option<crate::workspace::files::read::Workspace>,
    #[cfg(unix)]
    pub(super) command_runner: Option<std::sync::Arc<super::workspace::command::RunCommand>>,
}

#[cfg(unix)]
impl ToolExecution {
    pub(crate) fn add_temporary_commands(
        &mut self,
        commands: Vec<ProjectCommand>,
    ) -> Result<bool, super::registry::ToolRegistryError> {
        use crate::workspace::command::TOOL_NAME;

        let Some(runner) = &self.command_runner else {
            return Err(super::registry::ToolRegistryError::Unauthorized(
                TOOL_NAME.to_owned(),
            ));
        };
        if commands.is_empty() || !runner.add_temporary_commands(commands) {
            return Ok(false);
        }
        let mut registry = super::registry::ToolRegistry::default();
        runner.register(&mut registry, true)?;
        self.offer.replace(TOOL_NAME, registry)?;
        Ok(true)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ToolLoopStop {
    RequestLimit {
        limit: u32,
    },
    Refused(InvalidToolCall),
    AdmissionRefused {
        index: u32,
        violation: Violation,
    },
    HandlerUncertain {
        index: u32,
        message: String,
    },
    ResultUnserializable {
        index: u32,
    },
    ResponseUnserializable {
        message: String,
    },
    TimedOut {
        index: u32,
    },
    Interrupted {
        reason: CancellationReason,
        effect_unknown: bool,
    },
    EvidenceNotRecorded {
        index: u32,
        outcome: Option<ToolOutcomeKind>,
    },
    ContextWindow,
}

impl ToolLoopStop {
    pub(crate) fn is_unknown(&self) -> bool {
        match self {
            Self::TimedOut { .. }
            | Self::HandlerUncertain { .. }
            | Self::EvidenceNotRecorded { .. } => true,
            Self::Interrupted { effect_unknown, .. } => *effect_unknown,
            Self::RequestLimit { .. }
            | Self::Refused(_)
            | Self::AdmissionRefused { .. }
            | Self::ResultUnserializable { .. }
            | Self::ResponseUnserializable { .. }
            | Self::ContextWindow => false,
        }
    }
}

impl std::fmt::Display for ToolLoopStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => write!(formatter, "a tool call was refused: {refusal}"),
            Self::AdmissionRefused { index, violation } => write!(
                formatter,
                "the admission of tool call {index} was refused: {violation}"
            ),
            Self::HandlerUncertain { index, message } => write!(
                formatter,
                "tool call {index} failed and its effect is uncertain: {message}"
            ),
            Self::ResultUnserializable { index } => write!(
                formatter,
                "the result of tool call {index} cannot be serialized"
            ),
            Self::ResponseUnserializable { message } => write!(
                formatter,
                "the assistant response could not be recorded: {message}"
            ),
            Self::TimedOut { index } => write!(formatter, "tool call {index} timed out"),
            Self::Interrupted { reason, .. } => {
                formatter.write_str(super::super::runtime::cancellation_output(*reason).1)
            }
            Self::EvidenceNotRecorded { index, .. } => write!(
                formatter,
                "the evidence of tool call {index} could not be recorded"
            ),
            Self::RequestLimit { limit } => write!(
                formatter,
                "the Provider request budget of {limit} was exhausted"
            ),
            Self::ContextWindow => {
                formatter.write_str("the conversation exceeds the model's context window")
            }
        }
    }
}

pub(crate) const ASK_USER_TOOL_NAME: &str = "ask_user";

pub(crate) const REQUEST_COMMAND_TOOL_NAME: &str = "workspace_request_command";

enum PreparedCall<'a> {
    Refused(Cow<'a, InvalidToolCall>),
    NoDecider,
    Awaiting(&'a Registration, fn(ToolAdmission) -> ToolDecision),
    Execute(&'a Registration, Target),
}

enum Target {
    Job(Option<JobToolCall>),
    Handler(serde_json::Value),
}

impl<'a> PreparedCall<'a> {
    fn new(
        name: &str,
        tool: &'a Registration,
        arguments: serde_json::Value,
        decider: bool,
    ) -> Self {
        let target = if JobToolCall::is_job_tool(name) {
            Target::Job(JobToolCall::from_arguments(name, arguments))
        } else {
            Target::Handler(arguments)
        };
        let decide: fn(ToolAdmission) -> ToolDecision = match name {
            ASK_USER_TOOL_NAME | "job_dispatch" | "job_ask_parent" => ToolDecision::AwaitingAnswer,
            REQUEST_COMMAND_TOOL_NAME | "job_assign" => ToolDecision::AwaitingApproval,
            "job_plan" if matches!(&target, Target::Job(Some(job)) if job.routes_plan()) => {
                ToolDecision::AwaitingAnswer
            }
            _ => return Self::Execute(tool, target),
        };
        if decider || name == "job_ask_parent" {
            Self::Awaiting(tool, decide)
        } else {
            Self::NoDecider
        }
    }
}

#[derive(Debug)]
pub(crate) enum CallAnswers {
    Answered {
        answers: Vec<String>,
        temporary_commands: Vec<ProjectCommand>,
    },
    Awaiting(Vec<u32>),
}

pub(crate) struct CallSite<'a> {
    pub(crate) database: &'a DatabaseHandle,
    pub(crate) handoff: &'a DevelopmentHandoff,
    pub(crate) request: RequestNumber,
}

impl CallSite<'_> {
    fn call(&self, call: &CompletedToolCall) -> ToolCallRef {
        ToolCallRef {
            job: self.handoff.job(),
            request: self.request,
            index: call.index,
        }
    }
}

struct CatchPanic(ToolFuture<'static>);

impl Future for CatchPanic {
    type Output = Result<serde_json::Value, ToolFailure>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let call = &mut self.0;
        match catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(context))) {
            Ok(polled) => polled,
            Err(_) => Poll::Ready(Err(ToolFailure::uncertain("the tool handler panicked"))),
        }
    }
}

fn refusal_answer(refusal: &InvalidToolCall) -> String {
    serde_json::json!({"refused": refusal.kind.as_str(), "reason": refusal.message}).to_string()
}

async fn prepare_calls<'a>(
    tools: &'a ToolExecution,
    site: &CallSite<'_>,
    conversation: &ChatConversation,
    calls: &[CompletedToolCall],
    refused: &'a [InvalidToolCall],
) -> Result<Vec<PreparedCall<'a>>, ToolLoopStop> {
    let earlier = conversation
        .messages
        .iter()
        .filter_map(|message| message.tool_calls.as_deref())
        .flatten()
        .map(|call| call.id.as_str())
        .collect::<std::collections::HashSet<_>>();
    let mut prepared = Vec::with_capacity(calls.len());
    for call in calls {
        if earlier.contains(call.id.as_str()) {
            return Err(ToolLoopStop::Refused(InvalidToolCall::at(
                ToolCallRefusal::ConflictingIdentity,
                call.index,
                format!("tool call {} repeats the id of an earlier call", call.index),
            )));
        }
        if let Some(refusal) = refused
            .iter()
            .find(|refusal| refusal.index == Some(call.index))
        {
            prepared.push(PreparedCall::Refused(Cow::Borrowed(refusal)));
            continue;
        }
        let (tool, arguments) = match tools.offer.resolve(call) {
            Ok(resolved) => resolved,
            Err(refusal) if tools.unattended => {
                prepared.push(PreparedCall::Refused(Cow::Owned(refusal)));
                continue;
            }
            Err(refusal) => return Err(refuse(site, call, refusal).await),
        };
        if call.arguments.len() > MAX_STORED_TOOL_ARGUMENTS_BYTES {
            let refusal = InvalidToolCall::at(
                ToolCallRefusal::LimitExceeded,
                call.index,
                format!(
                    "tool call {} has arguments beyond what OCG records",
                    call.index
                ),
            );
            if tools.unattended {
                prepared.push(PreparedCall::Refused(Cow::Owned(refusal)));
                continue;
            }
            return Err(refuse(site, call, refusal).await);
        }
        prepared.push(PreparedCall::new(
            &call.name,
            tool,
            arguments,
            tools.decider,
        ));
    }

    Ok(prepared)
}

fn check_cancelled(cancellation: &CancellationToken) -> Result<(), ToolLoopStop> {
    if let Some(reason) = cancellation.reason() {
        return Err(ToolLoopStop::Interrupted {
            reason,
            effect_unknown: false,
        });
    }
    Ok(())
}

pub(crate) async fn answer_calls(
    tools: &ToolExecution,
    site: &CallSite<'_>,
    conversation: &ChatConversation,
    calls: &[CompletedToolCall],
    refused: &[InvalidToolCall],
    cancellation: &CancellationToken,
) -> Result<CallAnswers, ToolLoopStop> {
    check_cancelled(cancellation)?;
    let prepared = prepare_calls(tools, site, conversation, calls, refused).await?;
    // Keep read-only results when a user decision may pause the Turn before the next request.
    let retain_results = prepared
        .iter()
        .any(|item| matches!(item, PreparedCall::Awaiting(..)));
    let result_limit = TOOL_RESULT_BYTES.min(TOOL_BATCH_RESULT_BYTES / calls.len().max(1));
    let mut answers = Vec::with_capacity(calls.len());
    let mut awaiting = Vec::new();
    let mut temporary_commands = Vec::new();
    for (call, prepared) in calls.iter().zip(prepared) {
        check_cancelled(cancellation)?;
        let (tool, target) = match prepared {
            PreparedCall::Execute(tool, target) => (tool, target),
            PreparedCall::Refused(refusal) => {
                answers.push(limit_result(
                    record_refusal(site, call, &refusal).await?,
                    result_limit,
                ));
                continue;
            }
            PreparedCall::NoDecider => {
                record_decision(
                    site,
                    call,
                    ToolDecision::Refused(ToolCallRefusal::NoDecider),
                )
                .await?;
                answers.push(
                    serde_json::json!({"refused": "no_decider", "reason": "no user decides for this execution"})
                        .to_string(),
                );
                continue;
            }
            PreparedCall::Awaiting(tool, decide) => {
                match record_decision(site, call, decide(tool.admission(call))).await {
                    Ok(None) => awaiting.push(call.index),
                    Ok(Some(answer)) => {
                        answers.push(limit_result(answer.value, result_limit));
                        temporary_commands.extend(answer.temporary_command);
                    }
                    Err(ToolLoopStop::AdmissionRefused { violation, .. }) => {
                        let refusal = InvalidToolCall::at(
                            ToolCallRefusal::Unauthorized,
                            call.index,
                            violation.to_string(),
                        );
                        answers.push(limit_result(
                            record_refusal(site, call, &refusal).await?,
                            result_limit,
                        ));
                    }
                    Err(error) => return Err(error),
                }
                continue;
            }
        };
        let reference = site.call(call);
        let mut admission = tool.admission(call);
        if matches!(&target, Target::Job(Some(job)) if job.reads_limits()) {
            admission.effect = ToolEffect::ReadOnly;
        }
        let mut starting = admission
            .spawns()
            .then(|| site.database.command_start(site.handoff, reference));
        if let Some(starting) = &mut starting {
            starting.admission_pending();
        }
        if let Err(error) = record_decision(site, call, ToolDecision::Admitted(admission)).await {
            if let ToolLoopStop::AdmissionRefused { violation, .. } = &error {
                if let Some(starting) = &mut starting {
                    starting.admission_refused();
                }
                let can_plan_locally = matches!(
                    violation,
                    Violation::PlanRequired | Violation::PlanRequiredLowConfidence
                );
                if can_plan_locally
                    || matches!(violation, Violation::DelegationRequired)
                    || tools.unattended
                {
                    let message = if can_plan_locally {
                        format!(
                            "{violation}. Submit job_plan before retrying side-effecting tools. To do the work yourself, submit exactly one step without route."
                        )
                    } else {
                        violation.to_string()
                    };
                    let refusal =
                        InvalidToolCall::at(ToolCallRefusal::Unauthorized, call.index, message);
                    answers.push(limit_result(
                        record_refusal(site, call, &refusal).await?,
                        result_limit,
                    ));
                    continue;
                }
            }
            return Err(error);
        }
        let admitted = AdmittedCall {
            site,
            reference,
            retain_results,
            result_limit,
        };
        if let Some(reason) = cancellation.reason() {
            return Err(admitted.cancelled_before_invocation(reason).await);
        }
        let answer = match target {
            Target::Job(job) => admitted.apply_job(tools, job).await?,
            Target::Handler(arguments) => {
                admitted
                    .invoke(
                        tool,
                        arguments,
                        ToolStart::with_starting(starting),
                        tools.limits.handler_timeout,
                        cancellation,
                    )
                    .await?
            }
        };
        answers.push(limit_result(answer, result_limit));
    }
    Ok(if awaiting.is_empty() {
        CallAnswers::Answered {
            answers,
            temporary_commands,
        }
    } else {
        CallAnswers::Awaiting(awaiting)
    })
}

struct AdmittedCall<'a> {
    site: &'a CallSite<'a>,
    reference: ToolCallRef,
    retain_results: bool,
    result_limit: usize,
}

fn limit_result(content: String, limit: usize) -> String {
    if content.len() <= limit {
        return content;
    }
    // The input is already JSON. Allow for its quotes and backslashes being escaped again.
    let excerpt = limit.saturating_sub(92);
    let preview = |bytes: usize| {
        let head = content.floor_char_boundary(bytes * 2 / 3);
        let tail = content.ceil_char_boundary(content.len() - bytes / 3);
        serde_json::json!({
            "truncated": true,
            "original_bytes": content.len(),
            "head": &content[..head],
            "tail": &content[tail..],
        })
        .to_string()
    };
    let result = preview(excerpt);
    if result.len() <= limit {
        result
    } else {
        preview(excerpt / 2)
    }
}

impl AdmittedCall<'_> {
    async fn apply_job(
        &self,
        tools: &ToolExecution,
        job: Option<JobToolCall>,
    ) -> Result<String, ToolLoopStop> {
        let Some(job) = job else {
            return self
                .not_applied("the arguments do not fit the job tool".to_owned())
                .await;
        };
        let site = self.site;
        match site
            .database
            .apply_development_job_tool(
                site.handoff,
                self.reference,
                job,
                self.retain_results,
                self.result_limit,
            )
            .await
        {
            Ok(applied) => {
                for token in applied.running {
                    tools.stops.cancel(token);
                }
                if let Err(error) = site.database.settle_child_turns(applied.ended).await {
                    log::warn!("the parents of the turns a job tool ended were not told: {error}");
                }
                Ok(applied.value.to_string())
            }
            Err(DatabaseError::Rejected(violation)) => {
                self.not_applied(violation.to_string()).await
            }
            Err(_) => Err(ToolLoopStop::EvidenceNotRecorded {
                index: self.reference.index,
                outcome: None,
            }),
        }
    }

    async fn invoke(
        &self,
        tool: &Registration,
        arguments: serde_json::Value,
        start: ToolStart,
        timeout: Duration,
        cancellation: &CancellationToken,
    ) -> Result<String, ToolLoopStop> {
        let reference = self.reference;
        let read_only = tool.effect == ToolEffect::ReadOnly;
        let index = reference.index;
        let handler = tool.handler.clone();
        let invocation_start = start.clone();
        let invocation = CatchPanic(Box::pin(async move {
            handler
                .call_with_start(reference, arguments, invocation_start)
                .await
        }));
        let timed = async {
            let expires = async {
                start.wait().await;
                ntex::time::sleep(start.remaining(timeout)).await;
            };
            match select(invocation, expires).await {
                Either::Left(result) => Ok(result),
                Either::Right(()) => Err(()),
            }
        };
        let ran = select(cancellation.cancelled(), timed).await;

        if !matches!(&ran, Either::Right(Ok(Ok(_))))
            && tool.handler.spawns()
            && let Err(failure) = tool.handler.stop(reference.job).await
        {
            return Err(ToolLoopStop::HandlerUncertain {
                index,
                message: failure.message,
            });
        }
        let (outcome, stop) = match ran {
            Either::Left(()) => {
                let reason = cancellation
                    .reason()
                    .unwrap_or(CancellationReason::Unspecified);
                let effect_unknown = start.has_started();
                let outcome = if effect_unknown {
                    ToolOutcome::Uncertain {
                        cause: if reason == CancellationReason::Deadline {
                            UncertainCause::TimedOut
                        } else {
                            UncertainCause::Cancelled
                        },
                        message: None,
                    }
                } else {
                    ToolOutcome::NotApplied {
                        message: "cancelled before the handler started".into(),
                    }
                };
                (
                    outcome,
                    ToolLoopStop::Interrupted {
                        reason,
                        effect_unknown,
                    },
                )
            }
            Either::Right(Err(())) => {
                if read_only {
                    let message = "the call did not finish within its time limit";
                    let answer = failed_answer("timed_out", message);
                    return self
                        .record_answer(
                            ToolOutcome::NotApplied {
                                message: message.to_owned(),
                            },
                            answer,
                        )
                        .await;
                }
                let outcome = ToolOutcome::Uncertain {
                    cause: UncertainCause::TimedOut,
                    message: None,
                };
                (outcome, ToolLoopStop::TimedOut { index })
            }
            Either::Right(Ok(Err(failure))) => match failure.certainty {
                FailureCertainty::NotApplied => {
                    return self.not_applied(failure.message).await;
                }
                FailureCertainty::Uncertain => {
                    if read_only {
                        let answer = failed_answer("failed", &failure.message);
                        return self
                            .record_answer(
                                ToolOutcome::NotApplied {
                                    message: failure.message,
                                },
                                answer,
                            )
                            .await;
                    }
                    let outcome = ToolOutcome::Uncertain {
                        cause: UncertainCause::HandlerReported,
                        message: Some(failure.message.clone()),
                    };
                    (
                        outcome,
                        ToolLoopStop::HandlerUncertain {
                            index,
                            message: failure.message,
                        },
                    )
                }
            },
            Either::Right(Ok(Ok(value))) => match serde_json::to_string(&value) {
                Err(_) => (
                    ToolOutcome::CompletedWithheld {
                        reason: WithheldReason::Unserializable,
                    },
                    ToolLoopStop::ResultUnserializable { index },
                ),
                Ok(content) => {
                    // The full result cannot be recovered from a preview in the next request.
                    let outcome = if read_only
                        && !self.retain_results
                        && content.len() <= self.result_limit
                    {
                        ToolOutcome::CompletedElided {
                            bytes: content.len() as u64,
                            digest: ContentDigest::of(content.as_bytes()),
                        }
                    } else {
                        ToolOutcome::Completed {
                            result: ToolPayload::new(content.clone()),
                        }
                    };
                    return self.record_answer(outcome, content).await;
                }
            },
        };
        Err(self.conclude(outcome, stop).await)
    }

    async fn not_applied(&self, message: String) -> Result<String, ToolLoopStop> {
        let answer = failed_answer("not_applied", &message);
        self.record_answer(ToolOutcome::NotApplied { message }, answer)
            .await
    }

    async fn record_outcome(&self, outcome: ToolOutcome) -> Result<(), ToolLoopStop> {
        let kind = outcome.kind();
        self.site
            .database
            .record_development_tool_outcome(self.site.handoff, self.reference, outcome)
            .await
            .map_err(|_| ToolLoopStop::EvidenceNotRecorded {
                index: self.reference.index,
                outcome: Some(kind),
            })
    }

    async fn record_answer(
        &self,
        outcome: ToolOutcome,
        answer: String,
    ) -> Result<String, ToolLoopStop> {
        self.record_outcome(outcome).await?;
        Ok(answer)
    }

    async fn cancelled_before_invocation(&self, reason: CancellationReason) -> ToolLoopStop {
        let outcome = ToolOutcome::NotInvoked {
            reason: NotInvokedReason::Cancelled,
        };
        self.conclude(
            outcome,
            ToolLoopStop::Interrupted {
                reason,
                effect_unknown: false,
            },
        )
        .await
    }

    async fn conclude(&self, outcome: ToolOutcome, stop: ToolLoopStop) -> ToolLoopStop {
        match self.record_outcome(outcome).await {
            Ok(()) => stop,
            Err(_) if stop.is_unknown() => stop,
            Err(error) => error,
        }
    }
}

async fn record_decision(
    site: &CallSite<'_>,
    call: &CompletedToolCall,
    decision: ToolDecision,
) -> Result<Option<AutomaticToolAnswer>, ToolLoopStop> {
    let evidence = ToolEvidence {
        call: site.call(call),
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        spawns: matches!(&decision, ToolDecision::Admitted(admission) if admission.spawns()),
        decision,
    };
    match site
        .database
        .record_development_tool_decision(site.handoff, evidence)
        .await
    {
        Ok(answer) => Ok(answer),
        Err(DatabaseError::Rejected(violation)) => Err(ToolLoopStop::AdmissionRefused {
            index: call.index,
            violation,
        }),
        Err(_) => Err(ToolLoopStop::EvidenceNotRecorded {
            index: call.index,
            outcome: None,
        }),
    }
}

fn failed_answer(failed: &str, reason: &str) -> String {
    serde_json::json!({"failed": failed, "reason": reason}).to_string()
}

async fn refuse(
    site: &CallSite<'_>,
    call: &CompletedToolCall,
    refusal: InvalidToolCall,
) -> ToolLoopStop {
    let _ = record_decision(site, call, ToolDecision::Refused(refusal.kind)).await;
    ToolLoopStop::Refused(refusal)
}

async fn record_refusal(
    site: &CallSite<'_>,
    call: &CompletedToolCall,
    refusal: &InvalidToolCall,
) -> Result<String, ToolLoopStop> {
    record_decision(site, call, ToolDecision::Refused(refusal.kind))
        .await
        .map_err(|_| ToolLoopStop::Refused(refusal.clone()))?;
    Ok(refusal_answer(refusal))
}

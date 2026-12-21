use std::sync::Mutex;
use std::time::Instant;

use crate::ai::providers::{
    CancellationToken, CredentialResolver, INPUT_TOKEN_COUNT_TIMEOUT, InputTokenCount,
    RequestRecorder, count_input_tokens, input_token_count_endpoint,
    openai_compatible::{ChatConversation, ChatMessage, ContentPartWire, MessageContentWire},
};
use crate::db::entities::{
    self, AnswerUsage, DevelopmentCandidate, DevelopmentDecisionContext,
    DevelopmentExecutionContext, ProviderAnswer, RequestNumber, Timestamp, UnstartedCause,
    Violation,
};
use crate::db::{
    AttachmentError, DatabaseError, DatabaseHandle, DevelopmentHandoff, DevelopmentHandoffError,
    PreparedDevelopmentHandoff, classify_unstarted,
};

pub(crate) struct PreparedDevelopmentExecution {
    pub(crate) evidence: PreparedDevelopmentHandoff,
    pub(crate) conversation: Option<ChatConversation>,
    pub(crate) recorder: RequestRecorder,
}

#[derive(Default)]
struct ContextTokenProbeCounts {
    counts: std::collections::BTreeMap<entities::ContentDigest, InputTokenCount>,
    endpoint_unavailable: bool,
}

impl ContextTokenProbeCounts {
    async fn count(
        &self,
        probe: &(ntex::url::Url, &CancellationToken, Instant),
        provider: &entities::ProviderSnapshot,
        resolver: &dyn CredentialResolver,
        request: &serde_json::Value,
    ) -> Result<(entities::ContentDigest, InputTokenCount), DatabaseError> {
        let bytes = serde_json::to_vec(request).map_err(|_| unavailable())?;
        let digest = entities::ContentDigest::of(&bytes);
        let (endpoint, cancellation, deadline) = probe;
        let count = match self.counts.get(&digest) {
            Some(count) => *count,
            None if self.endpoint_unavailable => InputTokenCount::EndpointUnavailable,
            None => {
                count_input_tokens(
                    endpoint.clone(),
                    provider,
                    resolver,
                    request,
                    cancellation,
                    *deadline,
                )
                .await
            }
        };
        Ok((digest, count))
    }

    fn remember(
        &mut self,
        (digest, count): (entities::ContentDigest, InputTokenCount),
    ) -> Option<u64> {
        self.counts.insert(digest, count);
        match count {
            InputTokenCount::Counted(tokens) => Some(tokens),
            InputTokenCount::RequestUnavailable => None,
            InputTokenCount::EndpointUnavailable => {
                self.endpoint_unavailable = true;
                None
            }
        }
    }
}

impl PreparedDevelopmentExecution {
    fn without_tools(
        candidate: DevelopmentCandidate,
        request: serde_json::Value,
        conversation: Option<ChatConversation>,
    ) -> Self {
        let evidence = PreparedDevelopmentHandoff::new(candidate, Vec::new(), request, false);
        let transport = evidence
            .generative_configuration()
            .map(|c| c.llm.provider.transport);
        Self {
            evidence,
            conversation,
            recorder: RequestRecorder::for_transport(transport),
        }
    }
}

pub(crate) struct DevelopmentExecution {
    pub(crate) handoff: DevelopmentHandoff,
    pub(crate) conversation: Option<ChatConversation>,
    recorder: Mutex<RequestRecorder>,
}

impl DevelopmentExecution {
    pub(crate) fn new(
        handoff: DevelopmentHandoff,
        conversation: Option<ChatConversation>,
        recorder: RequestRecorder,
    ) -> Self {
        Self {
            handoff,
            conversation,
            recorder: Mutex::new(recorder),
        }
    }

    fn recorder(&self) -> std::sync::MutexGuard<'_, RequestRecorder> {
        self.recorder
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn chat_tool_bytes(&self) -> Option<usize> {
        let (frozen, request, _) = self.handoff.generative_inputs()?;
        if frozen.llm.provider.transport != entities::LlmTransport::OpenAiChatCompletions {
            return None;
        }
        let tools = request.get("tools")?;
        let bytes = self.recorder().cached_tools(tools)?.byte_length();
        bytes.checked_sub(tools.as_array()?.len().saturating_sub(1) + 2)
    }

    pub(crate) async fn record_request(
        &self,
        database: &DatabaseHandle,
        request_number: RequestNumber,
        body: &serde_json::Value,
        conversation: Option<&ChatConversation>,
        compacted: bool,
        cancellation: &CancellationToken,
    ) -> Result<(), DatabaseError> {
        let observed_at = Timestamp::now();
        database
            .record_development_request(
                &self.handoff,
                body,
                cancellation,
                || {
                    let decision = self.handoff.generative_inputs().is_none();
                    let mut pending_state = None;
                    let mut sent = if decision {
                        let body = entities::MessageBody::new_exact(
                            &serde_json::json!({"decision": body}),
                        )
                        .map_err(|_| {
                            DatabaseError::Rejected(Violation::InvalidValue(
                                "request",
                                "prepared decision cannot be recorded",
                            ))
                        })?;
                        let digest = body.digest();
                        entities::SentRequest {
                            job: self.handoff.job(),
                            request: request_number,
                            observed_at,
                            messages: vec![digest],
                            tools: None,
                            parameters: digest,
                            dropped_turns: None,
                            bodies: vec![body],
                            required_messages: Vec::new(),
                        }
                    } else {
                        let recorder = self.recorder();
                        let conversation = conversation.ok_or(DatabaseError::Rejected(
                            Violation::InvalidValue("request", "prepared conversation missing"),
                        ))?;
                        let (sent, state) = recorder
                            .prepare(
                                self.handoff.job(),
                                request_number,
                                body,
                                conversation,
                                0,
                                compacted,
                            )
                            .map_err(|_| {
                                DatabaseError::Rejected(Violation::InvalidValue(
                                    "request",
                                    "prepared request cannot be recorded",
                                ))
                            })?;
                        pending_state = Some(state);
                        sent
                    };
                    sent.observed_at = observed_at;
                    Ok((sent, pending_state))
                },
                |state| {
                    if let Some(state) = state {
                        self.recorder().remember_sent(state);
                    }
                },
            )
            .await
    }

    pub(crate) async fn record_answer(
        &self,
        database: &DatabaseHandle,
        answer: ProviderAnswer,
        usage: Option<AnswerUsage>,
    ) -> Result<(), DatabaseError> {
        database
            .record_development_provider_answer(&self.handoff, answer, usage, |digest| {
                self.recorder().remember_response(digest);
            })
            .await
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DevelopmentToolOffer {
    pub(crate) wires: Vec<crate::ai::providers::openai_compatible::ToolWire>,
    pub(crate) grant: Option<&'static str>,
    pub(crate) agents_md: Option<String>,
}

pub(crate) struct DevelopmentResolvedContext {
    pub snapshot: DevelopmentExecutionContext,
    images: Vec<ResolvedImage>,
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum DevelopmentResolvedCandidate {
    Generative(DevelopmentResolvedContext),
    Decision(DevelopmentDecisionContext),
}

pub(crate) async fn resolve_development_candidate(
    database: &DatabaseHandle,
    snapshot: DevelopmentCandidate,
) -> Result<DevelopmentResolvedCandidate, DevelopmentHandoffError> {
    let snapshot = match snapshot {
        DevelopmentCandidate::Generative(snapshot) => snapshot,
        DevelopmentCandidate::Decision(snapshot) => {
            return Ok(DevelopmentResolvedCandidate::Decision(snapshot));
        }
    };
    let mut images = Vec::new();
    resolve_context_images(database, &snapshot, &mut images).await?;
    Ok(DevelopmentResolvedCandidate::Generative(
        DevelopmentResolvedContext { snapshot, images },
    ))
}

struct ResolvedImage {
    record: entities::AttachmentRecord,
    image: crate::ai::providers::openai_compatible::ImageInput,
}

async fn resolve_context_images(
    database: &DatabaseHandle,
    snapshot: &DevelopmentExecutionContext,
    images: &mut Vec<ResolvedImage>,
) -> Result<(), DevelopmentHandoffError> {
    use crate::ai::providers::openai_compatible::image::{
        ImageInput, ImageMime, MAX_IMAGE_BYTES, MAX_REQUEST_IMAGE_BYTES, MAX_REQUEST_IMAGES,
    };

    let unavailable = |detail: &str| DevelopmentHandoffError::NotStarted {
        cause: UnstartedCause::InputUnavailable,
        detail: detail.to_owned(),
    };
    let records: Vec<_> = snapshot.request_attachments().collect();
    if records.len() > MAX_REQUEST_IMAGES {
        return Err(unavailable("context has too many images"));
    }
    let mut total = 0u64;
    for record in records {
        let mime = ImageMime::from_mime(&record.mime)
            .ok_or_else(|| unavailable("context Attachment is not a supported image"))?;
        if record.byte_length > MAX_IMAGE_BYTES as u64 {
            return Err(unavailable("context image exceeds the per-image limit"));
        }
        total = total.saturating_add(record.byte_length);
        if total > MAX_REQUEST_IMAGE_BYTES as u64 {
            return Err(unavailable("context images exceed the request limit"));
        }
        if images.iter().any(|image| image.record == *record) {
            continue;
        }
        let content =
            database
                .attachment_content(record.id)
                .await
                .map_err(|error| match error {
                    AttachmentError::Database(error) => classify_unstarted(error),
                    _ => unavailable("context Attachment content is unavailable"),
                })?;
        if content.record != *record {
            return Err(unavailable("context Attachment changed after the snapshot"));
        }
        let image = ImageInput::new(mime, content.bytes)
            .map_err(|_| unavailable("context Attachment content is not a valid image"))?;
        images.push(ResolvedImage {
            record: content.record,
            image,
        });
    }
    Ok(())
}

pub(crate) async fn prepare_development_handoff(
    resolved: DevelopmentResolvedCandidate,
    offer: Option<&DevelopmentToolOffer>,
    database: &DatabaseHandle,
    token_probe: Option<&CancellationToken>,
) -> Result<PreparedDevelopmentExecution, DevelopmentHandoffError> {
    use crate::ai::compact::ContextLimits;
    match resolved {
        DevelopmentResolvedCandidate::Decision(context) => {
            let entities::MutableJobContent::Decision { request, .. } = &context.job.input.content
            else {
                return Err(classify_unstarted(unavailable()));
            };
            let (request, conversation) =
                crate::ai::decisive_model::prepare_request(&context.configuration, request)
                    .map_err(|_| classify_unstarted(unavailable()))?;
            Ok(PreparedDevelopmentExecution::without_tools(
                DevelopmentCandidate::Decision(context),
                request,
                conversation,
            ))
        }
        DevelopmentResolvedCandidate::Generative(context) => {
            let snapshot = &context.snapshot;
            let frozen = &snapshot.configuration;
            if let Some(speech) = snapshot.job.speech {
                let request =
                    super::providers::speech_request(frozen, snapshot.job.input.text(), speech);
                return Ok(PreparedDevelopmentExecution::without_tools(
                    DevelopmentCandidate::Generative(context.snapshot),
                    request,
                    None,
                ));
            }
            let responses =
                frozen.llm.provider.transport == entities::LlmTransport::OpenAiResponses;
            let is_summary = snapshot.is_summary_work();
            if is_summary {
                let mut combined = String::new();
                for input in &snapshot.covered_inputs {
                    combined.push_str(&input.text);
                }
                let conversation = super::compact::summary_conversation(
                    &frozen.llm,
                    &combined,
                    snapshot.job.input.text(),
                );
                let limits = ContextLimits::for_profile(&frozen.llm);
                if let Some(window) = limits.context_window {
                    let tokens = super::compact::small_request_input_estimate(&conversation);
                    if tokens.saturating_add(limits.max_tokens) > window {
                        return Err(classify_unstarted(DatabaseError::Rejected(
                            Violation::InvalidValue(
                                "context",
                                entities::UnstartedCause::CONTEXT_BUDGET_DETAIL,
                            ),
                        )));
                    }
                }
                let mut request =
                    crate::ai::generative_model::request_body(&frozen.llm, &conversation)
                        .map_err(|_| classify_unstarted(unavailable()))?;
                if responses {
                    request["text"] = serde_json::json!({"format": {"type": "json_object"}});
                }
                return Ok(PreparedDevelopmentExecution::without_tools(
                    DevelopmentCandidate::Generative(context.snapshot),
                    request,
                    Some(conversation),
                ));
            }
            // Keep the provider count requests out of the scheduler task's inline future.
            Box::pin(prepare_context_selection(
                context,
                offer,
                database,
                token_probe,
            ))
            .await
        }
    }
}

fn unavailable() -> DatabaseError {
    DatabaseError::Rejected(Violation::InvalidValue(
        "handoff",
        "execution context or policy cannot be safely prepared",
    ))
}

async fn prepare_context_selection(
    context: DevelopmentResolvedContext,
    offer: Option<&DevelopmentToolOffer>,
    database: &DatabaseHandle,
    token_probe: Option<&CancellationToken>,
) -> Result<PreparedDevelopmentExecution, DevelopmentHandoffError> {
    use crate::ai::compact::ContextLimits;
    use entities::MutableContextSelection;
    use std::collections::VecDeque;

    let DevelopmentResolvedContext {
        mut snapshot,
        mut images,
    } = context;
    let (request, mut selected) =
        assemble_development_request(&snapshot, &images, offer).map_err(classify_unstarted)?;
    let limits = ContextLimits::for_profile(&snapshot.configuration.llm);
    let provider = snapshot.configuration.llm.provider.clone();
    let has_predecessor = snapshot.job.previous.is_some();
    let baseline_unavailable = snapshot.baseline_unavailable;
    let mut search_remaining = has_predecessor && !snapshot.alternatives_scanned;
    let token = snapshot.allocation.token;
    let mut considered = vec![snapshot.context_selection];
    let mut candidates = VecDeque::from(std::mem::take(&mut snapshot.compaction_candidates));
    let image_ids = snapshot
        .request_attachments()
        .map(|image| image.id)
        .collect();
    let fits = |input: u64| {
        limits.context_window.is_some_and(|window| {
            input.saturating_add(u64::from(limits.max_tokens)) <= u64::from(window)
        })
    };
    let mut evidence = PreparedDevelopmentHandoff::new(
        DevelopmentCandidate::Generative(snapshot),
        image_ids,
        request,
        offer.is_some(),
    );
    let mut recorder = RequestRecorder::for_transport(Some(provider.transport));
    recorder
        .cache_tools(evidence.shared_request())
        .map_err(|_| classify_unstarted(unavailable()))?;
    let estimate = |job, request: &serde_json::Value, conversation: &ChatConversation| {
        estimated_input_tokens(&recorder, job, request, conversation).map_err(classify_unstarted)
    };
    let estimated_before = estimate(token.job, evidence.request(), &selected)?;
    let mut token_counts = ContextTokenProbeCounts::default();
    let probe = match token_probe {
        Some(cancellation)
            if !candidates.is_empty()
                || baseline_unavailable
                || (search_remaining && !fits(estimated_before)) =>
        {
            if let Some(endpoint) = input_token_count_endpoint(&provider)
                && database
                    .load_handoff_credentials(&mut evidence)
                    .await
                    .is_ok()
            {
                Some((
                    endpoint,
                    cancellation,
                    Instant::now() + INPUT_TOKEN_COUNT_TIMEOUT,
                ))
            } else {
                None
            }
        }
        _ => None,
    };
    let mut selected_tokens = estimated_before;
    if baseline_unavailable && let Some(probe) = &probe {
        let count = token_counts
            .count(probe, &provider, &evidence, evidence.request())
            .await
            .map_err(classify_unstarted)?;
        selected_tokens = token_counts.remember(count).unwrap_or(estimated_before);
    }
    let mut counted_before = None;
    let mut tried_comparison = baseline_unavailable;
    loop {
        if baseline_unavailable && fits(selected_tokens) {
            break;
        }
        if candidates.is_empty() && !fits(selected_tokens) && search_remaining {
            search_remaining = false;
            let fresh = database
                .development_execution_context(
                    token,
                    &super::compact::DevelopmentContextBudget,
                    true,
                )
                .await
                .map_err(classify_unstarted)?;
            let DevelopmentCandidate::Generative(mut fresh) = fresh else {
                return Err(classify_unstarted(unavailable()));
            };
            evidence
                .check_fallback_context(&fresh)
                .map_err(classify_unstarted)?;
            let additional = std::mem::take(&mut fresh.compaction_candidates);
            candidates.extend(
                std::iter::once(fresh)
                    .chain(additional)
                    .filter(|candidate| {
                        matches!(
                            candidate.context_selection,
                            MutableContextSelection::AdoptedSummary { .. }
                        ) && !considered.contains(&candidate.context_selection)
                    }),
            );
        }
        let Some(candidate) = candidates.pop_front() else {
            break;
        };
        considered.push(candidate.context_selection);
        resolve_context_images(database, &candidate, &mut images).await?;
        let (request, conversation) =
            assemble_development_request(&candidate, &images, offer).map_err(classify_unstarted)?;
        let counted_after = match &probe {
            Some(probe) if !tried_comparison => {
                let (before, after) = ntex::util::join(
                    token_counts.count(probe, &provider, &evidence, evidence.request()),
                    token_counts.count(probe, &provider, &evidence, &request),
                )
                .await;
                counted_before = token_counts.remember(before.map_err(classify_unstarted)?);
                selected_tokens = counted_before.unwrap_or(estimated_before);
                token_counts.remember(after.map_err(classify_unstarted)?)
            }
            Some(probe) if baseline_unavailable || counted_before.is_some() => {
                let count = token_counts
                    .count(probe, &provider, &evidence, &request)
                    .await
                    .map_err(classify_unstarted)?;
                token_counts.remember(count)
            }
            _ => None,
        };
        tried_comparison = true;
        if baseline_unavailable {
            let after = match counted_after {
                Some(tokens) => tokens,
                None => estimate(candidate.job.id, &request, &conversation)?,
            };
            if fits(after) {
                selected_tokens = after;
                // The baseline could not be assembled, so there is no before count to record.
                evidence.replace_generative_context(candidate, request, None);
                selected = conversation;
                break;
            }
            continue;
        }
        let (before, after, method) = match counted_before.zip(counted_after) {
            Some((before, after)) => (
                before,
                after,
                entities::CompactionTokenMethod::ProviderCount,
            ),
            None => (
                estimated_before,
                estimate(candidate.job.id, &request, &conversation)?,
                entities::CompactionTokenMethod::LocalEstimate,
            ),
        };
        let MutableContextSelection::AdoptedSummary { producer, .. } = candidate.context_selection
        else {
            return Err(classify_unstarted(unavailable()));
        };
        let check =
            match check_summary_adoption(&candidate, limits, producer, before, after, method) {
                Ok(check) => check,
                Err(rejection) => {
                    if evidence.compaction_rejection.is_none() {
                        evidence.compaction_rejection = Some(rejection);
                        evidence
                            .compared_contexts
                            .push(DevelopmentCandidate::Generative(candidate));
                    }
                    if fits(selected_tokens) {
                        break;
                    }
                    continue;
                }
            };
        selected_tokens = after;
        evidence.replace_generative_context(candidate, request, Some(check));
        selected = conversation;
        break;
    }
    let fits = fits(selected_tokens);
    if !fits && (limits.context_window.is_none() || !has_predecessor) {
        return Err(classify_unstarted(DatabaseError::Rejected(
            Violation::InvalidValue("context", UnstartedCause::CONTEXT_BUDGET_DETAIL),
        )));
    }
    if let Some(tools) = evidence.request().get("tools")
        && recorder.cached_tools(tools).is_none()
    {
        recorder
            .cache_tools(evidence.shared_request())
            .map_err(|_| classify_unstarted(unavailable()))?;
    }
    evidence.fits_context_window = fits;
    Ok(PreparedDevelopmentExecution {
        evidence,
        conversation: Some(selected),
        recorder,
    })
}

fn check_summary_adoption(
    candidate: &DevelopmentExecutionContext,
    limits: crate::ai::compact::ContextLimits,
    producer: entities::JobId,
    before_tokens: u64,
    after_tokens: u64,
    method: entities::CompactionTokenMethod,
) -> Result<entities::SummaryAdoptionCheck, entities::SummaryRejection> {
    use entities::{
        CompactionMode, JobQueuePriority, SummaryAdoptionCheck, SummaryRejection,
        SummaryRejectionReason,
    };

    let policy = &candidate.compaction.policy;
    let bounds = limits
        .context_window
        .and_then(|window| window.checked_sub(limits.max_tokens))
        .map(|input_limit| {
            let manual = candidate
                .adopted_summary
                .as_ref()
                .is_some_and(|summary| summary.priority == JobQueuePriority::Foreground);
            let overflow = before_tokens > u64::from(input_limit);
            if manual || overflow || policy.mode == CompactionMode::Off {
                return (input_limit, 1);
            }
            crate::ai::compact::resolve_compaction_recipe(policy, limits)
                .map_or((input_limit, 1), |recipe| {
                    (recipe.target.min(input_limit), recipe.minimum_savings)
                })
        });
    let reason = match bounds {
        None => SummaryRejectionReason::PolicyUnavailable,
        Some((target, _)) if after_tokens > u64::from(target) => {
            SummaryRejectionReason::AboveTarget
        }
        Some((_, minimum))
            if before_tokens < after_tokens
                || before_tokens.saturating_sub(after_tokens) < u64::from(minimum) =>
        {
            SummaryRejectionReason::InsufficientSavings
        }
        Some((target_tokens, minimum_savings_tokens)) => {
            return Ok(SummaryAdoptionCheck {
                method,
                before_tokens,
                after_tokens,
                target_tokens,
                minimum_savings_tokens,
            });
        }
    };
    Err(SummaryRejection {
        producer,
        reason,
        method,
        before_tokens,
        after_tokens,
        target_tokens: bounds.map(|(target, _)| target),
        minimum_savings_tokens: bounds.map(|(_, minimum)| minimum),
    })
}

fn estimated_input_tokens(
    recorder: &RequestRecorder,
    job: entities::JobId,
    request: &serde_json::Value,
    conversation: &ChatConversation,
) -> Result<u64, DatabaseError> {
    let (sent, _) = recorder
        .prepare(job, RequestNumber::FIRST, request, conversation, 0, false)
        .map_err(|_| unavailable())?;
    let bodies: std::collections::BTreeMap<_, _> = sent
        .bodies
        .iter()
        .map(|body| (body.digest(), body.bytes.as_slice()))
        .collect();
    let body = |digest| bodies.get(&digest).copied().ok_or_else(unavailable);
    let mut estimate = crate::ai::compact::RecordedContextEstimate::default();
    estimate
        .add_parameters(body(sent.parameters)?)
        .map_err(|_| unavailable())?;
    if let Some(tools) = sent.tools {
        estimate.add_tools(body(tools)?.len());
    }
    for digest in sent.messages {
        estimate
            .add_message(body(digest)?)
            .map_err(|_| unavailable())?;
    }
    Ok(estimate.tokens())
}

fn assemble_development_request(
    snapshot: &DevelopmentExecutionContext,
    images: &[ResolvedImage],
    offer: Option<&DevelopmentToolOffer>,
) -> Result<(serde_json::Value, ChatConversation), DatabaseError> {
    let frozen = &snapshot.configuration;
    let image_for = |record: &entities::AttachmentRecord| {
        images
            .iter()
            .find(|image| image.record == *record)
            .map(|image| &image.image)
            .ok_or_else(unavailable)
    };
    let user_message = |text: &str, records: &[entities::AttachmentRecord]| {
        records
            .iter()
            .map(image_for)
            .collect::<Result<Vec<_>, _>>()
            .map(|inputs| super::generative_model::objective_message(text, inputs))
    };
    // The comparison includes all selected messages, even when a version is too large to send.
    let tools = offer.map(|offer| offer.wires.clone()).unwrap_or_default();
    let mut messages = super::compact::system_messages(
        frozen,
        snapshot.project.as_ref(),
        offer.and_then(|offer| offer.grant),
        offer.and_then(|offer| offer.agents_md.as_deref()),
        &tools,
    );
    if let Some(summary) = &snapshot.adopted_summary {
        messages.push(ChatMessage::user(format!(
            "{}{}",
            super::compact::ADOPTED_SUMMARY_NOTICE,
            summary.summary.context_text()
        )));
    }
    for input in &snapshot.covered_inputs {
        if snapshot.includes_turn_input(input.job) {
            messages.push(user_message(&input.text, &input.attachments)?);
        }
    }
    for turn in &snapshot.history {
        if !snapshot.includes_turn_input(turn.record.job.id) {
            continue;
        }
        messages.push(user_message(&turn.input_text, &turn.attachments)?);
        let replay_start = messages.len();
        for message in &turn.response_replay {
            if frozen.llm.provider.transport == entities::LlmTransport::AnthropicMessages {
                super::providers::anthropic::replay(message, &mut messages)
                    .map_err(|_| unavailable())?;
            } else if let Some(items) = message["output"]
                .as_array()
                .filter(|items| !items.is_empty())
            {
                messages.push(ChatMessage::responses(items.clone()));
            } else if message["type"] == "function_call_output"
                && let (Some(id), Some(output)) =
                    (message["call_id"].as_str(), message["output"].as_str())
            {
                messages.push(ChatMessage::tool(id, output));
            } else if message["role"] == "assistant"
                && let Some(text) = message["content"].as_str()
            {
                messages.push(ChatMessage::assistant(Some(text.to_owned()), Vec::new()));
            } else if message["role"] == "user"
                && message["content"] == super::compact::TOOL_CONTEXT_RESUME
            {
                messages.push(ChatMessage::user(super::compact::TOOL_CONTEXT_RESUME));
            } else {
                return Err(unavailable());
            }
        }
        let mut answer = if turn
            .record
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome.kind == entities::OutcomeKind::Cancelled)
            || turn.record.job.phase != entities::MutableJobPhase::Executing
            || (messages.len() > replay_start && turn.awaiting_batch.is_empty())
        {
            None
        } else {
            turn.answer_text
                .clone()
                .or_else(|| {
                    turn.outputs
                        .last()
                        .and_then(entities::JobOutputRecord::display_text)
                })
                .filter(|text| !text.is_empty())
        };
        if !turn.awaiting_batch.is_empty() {
            let context = paused_tool_context(&turn.awaiting_batch);
            let answer = answer.get_or_insert_with(String::new);
            if !answer.is_empty() {
                answer.push_str("\n\n");
            }
            answer.push_str(&context);
        }
        if let Some(answer) = answer {
            messages.push(ChatMessage::assistant(Some(answer), Vec::new()));
        }
    }
    messages.push(user_message(&snapshot.input_text, &snapshot.attachments)?);
    let mut conversation = ChatConversation {
        messages,
        tools,
        ..Default::default()
    };
    let request = crate::ai::generative_model::request_body(&frozen.llm, &conversation)
        .map_err(|_| unavailable())?;
    let mut verified = snapshot.request_attachments();
    for (index, message) in conversation.messages.iter().enumerate() {
        let mut ids = Vec::new();
        if let Some(MessageContentWire::Parts(parts)) = &message.content {
            for part in parts {
                let ContentPartWire::ImageUrl { image_url } = part else {
                    continue;
                };
                let record = verified.next().ok_or_else(unavailable)?;
                let image = image_for(record)?;
                if !matches!(image.part(), ContentPartWire::ImageUrl { image_url: expected } if expected == *image_url)
                {
                    return Err(unavailable());
                }
                ids.push(record.id);
            }
        }
        if !ids.is_empty() {
            conversation.image_attachments.insert(index, ids);
        }
    }
    if verified.next().is_some() {
        return Err(unavailable());
    }
    Ok((request, conversation))
}

fn paused_tool_context(batch: &[entities::ToolEvidenceRecord]) -> String {
    use entities::{ToolDecision, ToolOutcome};
    use serde_json::json;

    // Render prior calls as transcript text so a later Turn sees their recorded state.
    let calls = batch.iter().map(|call| {
        let data = match (&call.decision.fact, call.outcome.as_ref().map(|outcome| &outcome.fact)) {
            (ToolDecision::AwaitingApproval(_), _) => json!({"state": "awaited_approval"}),
            (ToolDecision::AwaitingAnswer(_), _) => json!({"state": "awaited_answer"}),
            (ToolDecision::Refused(reason), _) => json!({"state": "refused", "reason": reason.as_str()}),
            (ToolDecision::Admitted(_), Some(outcome)) => match outcome {
                ToolOutcome::Completed { result } => json!({"state": "completed", "result": result.as_str()}),
                ToolOutcome::NotApplied { message } => json!({"state": "not_applied", "reason": message}),
                ToolOutcome::NotInvoked { .. } => json!({"state": "not_invoked"}),
                ToolOutcome::CompletedElided { .. } | ToolOutcome::CompletedWithheld { .. } => {
                    json!({"state": "completed", "result_unavailable": true})
                }
                ToolOutcome::Uncertain { .. } => json!({"state": "uncertain"}),
            },
            (ToolDecision::Admitted(_), None) => json!({"state": "outcome_unavailable"}),
        };
        json!({"call_id": call.tool_call_id, "tool": call.name, "request": call.call.request.get(), "index": call.call.index, "evidence": data})
    }).collect::<Vec<_>>();
    format!(
        "Recorded tool calls from the previous Turn. Use completed results as history. Calls that awaited a decision did not run here. Follow only decisions supplied by the user.\n{}",
        json!(calls)
    )
}

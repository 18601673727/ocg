use std::sync::Mutex;
use std::time::Instant;

use crate::ai::providers::{
    CancellationToken, CredentialResolver, INPUT_TOKEN_COUNT_TIMEOUT, InputTokenCount,
    RequestRecorder, count_input_tokens, input_token_count_endpoint,
    openai_compatible::{ChatConversation, ChatMessage, ContentPartWire, MessageContentWire},
};
use crate::db::entities::{
    self, AttachmentId, DevelopmentCandidate, DevelopmentDecisionContext,
    DevelopmentExecutionContext, Metrics, ProviderAnswer, RequestNumber, Timestamp, UnstartedCause,
    Violation,
};
use crate::db::{
    AttachmentError, DatabaseError, DatabaseHandle, DevelopmentHandoff, DevelopmentHandoffError,
    PreparedDevelopmentHandoff, classify_unstarted,
};

pub(crate) struct PreparedDevelopmentExecution {
    pub(crate) evidence: PreparedDevelopmentHandoff,
    pub(crate) conversation: Option<ChatConversation>,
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
    fn new(
        candidate: DevelopmentCandidate,
        image_ids: Vec<AttachmentId>,
        request: serde_json::Value,
        conversation: Option<ChatConversation>,
        offers_tools: bool,
    ) -> Self {
        Self {
            evidence: PreparedDevelopmentHandoff::new(candidate, image_ids, request, offers_tools),
            conversation,
        }
    }
}

pub(crate) struct DevelopmentExecution {
    pub(crate) handoff: DevelopmentHandoff,
    pub(crate) conversation: Option<ChatConversation>,
    recorder: Mutex<RequestRecorder>,
}

impl DevelopmentExecution {
    pub(crate) fn new(handoff: DevelopmentHandoff, conversation: Option<ChatConversation>) -> Self {
        let transport = handoff
            .generative_inputs()
            .map(|(frozen, _, _)| frozen.llm.provider.transport);
        Self {
            handoff,
            conversation,
            recorder: Mutex::new(RequestRecorder::for_transport(transport)),
        }
    }

    pub(crate) async fn record_request(
        &self,
        database: &DatabaseHandle,
        request_number: RequestNumber,
        body: &serde_json::Value,
        conversation: Option<&ChatConversation>,
        observed_at: Timestamp,
        cancellation: &CancellationToken,
    ) -> Result<(), DatabaseError> {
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
                        let recorder = self
                            .recorder
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let conversation = conversation.ok_or(DatabaseError::Rejected(
                            Violation::InvalidValue("request", "prepared conversation missing"),
                        ))?;
                        let (sent, state) = recorder
                            .prepare(self.handoff.job(), request_number, body, conversation, 0)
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
                        self.recorder
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .remember_sent(state);
                    }
                },
            )
            .await
    }

    pub(crate) async fn record_answer(
        &self,
        database: &DatabaseHandle,
        answer: ProviderAnswer,
        usages: Vec<(u32, Metrics)>,
    ) -> Result<(), DatabaseError> {
        database
            .record_development_provider_answer(&self.handoff, answer, usages, |digest| {
                self.recorder
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remember_response(digest);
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
            Ok(PreparedDevelopmentExecution::new(
                DevelopmentCandidate::Decision(context),
                Vec::new(),
                request,
                conversation,
                false,
            ))
        }
        DevelopmentResolvedCandidate::Generative(context) => {
            let snapshot = &context.snapshot;
            let frozen = &snapshot.configuration;
            if let Some(speech) = snapshot.job.speech {
                let request =
                    super::providers::speech_request(frozen, snapshot.job.input.text(), speech);
                return Ok(PreparedDevelopmentExecution::new(
                    DevelopmentCandidate::Generative(context.snapshot),
                    Vec::new(),
                    request,
                    None,
                    false,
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
                return Ok(PreparedDevelopmentExecution::new(
                    DevelopmentCandidate::Generative(context.snapshot),
                    Vec::new(),
                    request,
                    Some(conversation),
                    false,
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
    let (request, conversation) =
        assemble_development_request(&snapshot, &images, offer).map_err(classify_unstarted)?;
    let limits = ContextLimits::for_profile(&snapshot.configuration.llm);
    let provider = snapshot.configuration.llm.provider.clone();
    let has_predecessor = snapshot.job.previous.is_some();
    let baseline_unavailable = snapshot.baseline_unavailable;
    let mut search_remaining = has_predecessor && !snapshot.alternatives_scanned;
    let token = snapshot.allocation.token;
    let mut considered = vec![snapshot.context_selection];
    let mut candidates = VecDeque::from(std::mem::take(&mut snapshot.compaction_candidates));
    let estimated_before =
        estimated_input_tokens(&snapshot, &request, &conversation).map_err(classify_unstarted)?;
    let image_ids = snapshot
        .request_attachments()
        .map(|image| image.id)
        .collect();
    let fits = |input: u64| {
        limits.context_window.is_some_and(|window| {
            input.saturating_add(u64::from(limits.max_tokens)) <= u64::from(window)
        })
    };
    let mut prepared = PreparedDevelopmentExecution::new(
        DevelopmentCandidate::Generative(snapshot),
        image_ids,
        request,
        Some(conversation),
        offer.is_some(),
    );
    let mut token_counts = ContextTokenProbeCounts::default();
    let probe = match token_probe {
        Some(cancellation)
            if !candidates.is_empty()
                || baseline_unavailable
                || (search_remaining && !fits(estimated_before)) =>
        {
            if let Some(endpoint) = input_token_count_endpoint(&provider)
                && database
                    .load_handoff_credentials(&mut prepared.evidence)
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
            .count(
                probe,
                &provider,
                &prepared.evidence,
                prepared.evidence.request(),
            )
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
            prepared
                .evidence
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
                    token_counts.count(
                        probe,
                        &provider,
                        &prepared.evidence,
                        prepared.evidence.request(),
                    ),
                    token_counts.count(probe, &provider, &prepared.evidence, &request),
                )
                .await;
                counted_before = token_counts.remember(before.map_err(classify_unstarted)?);
                selected_tokens = counted_before.unwrap_or(estimated_before);
                token_counts.remember(after.map_err(classify_unstarted)?)
            }
            Some(probe) if baseline_unavailable || counted_before.is_some() => {
                let count = token_counts
                    .count(probe, &provider, &prepared.evidence, &request)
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
                None => estimated_input_tokens(&candidate, &request, &conversation)
                    .map_err(classify_unstarted)?,
            };
            if fits(after) {
                selected_tokens = after;
                // The baseline could not be assembled, so there is no before count to record.
                prepared
                    .evidence
                    .replace_generative_context(candidate, request, None);
                prepared.conversation = Some(conversation);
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
                estimated_input_tokens(&candidate, &request, &conversation)
                    .map_err(classify_unstarted)?,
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
                    if prepared.evidence.compaction_rejection.is_none() {
                        prepared.evidence.compaction_rejection = Some(rejection);
                        prepared
                            .evidence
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
        prepared
            .evidence
            .replace_generative_context(candidate, request, Some(check));
        prepared.conversation = Some(conversation);
        break;
    }
    let fits = fits(selected_tokens);
    if !fits && (limits.context_window.is_none() || !has_predecessor) {
        return Err(classify_unstarted(DatabaseError::Rejected(
            Violation::InvalidValue("context", UnstartedCause::CONTEXT_BUDGET_DETAIL),
        )));
    }
    prepared.evidence.fits_context_window = fits;
    Ok(prepared)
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
    snapshot: &DevelopmentExecutionContext,
    request: &serde_json::Value,
    conversation: &ChatConversation,
) -> Result<u64, DatabaseError> {
    let (sent, _) =
        RequestRecorder::for_transport(Some(snapshot.configuration.llm.provider.transport))
            .prepare(
                snapshot.job.id,
                RequestNumber::FIRST,
                request,
                conversation,
                0,
            )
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
    use crate::ai::compact::{ContextLimits, ContextNotices, fit_with_notices};
    use crate::ai::providers::openai_compatible::ImageInput;
    let frozen = &snapshot.configuration;
    let images_for =
        |records: &[entities::AttachmentRecord]| -> Result<Vec<ImageInput>, DatabaseError> {
            records
                .iter()
                .map(|record| {
                    images
                        .iter()
                        .find(|image| image.record == *record)
                        .map(|image| image.image.clone())
                        .ok_or_else(unavailable)
                })
                .collect()
        };
    let mut prior = Vec::new();
    if let Some(summary) = &snapshot.adopted_summary {
        prior.push((
            Some(format!(
                "{}{}",
                super::compact::ADOPTED_SUMMARY_NOTICE,
                summary.summary.context_text()
            )),
            Vec::new(),
            Vec::new(),
        ));
    }
    for input in &snapshot.covered_inputs {
        if !snapshot.includes_turn_input(input.job) {
            continue;
        }
        prior.push((
            Some(input.text.clone()),
            images_for(&input.attachments)?,
            Vec::new(),
        ));
    }
    for turn in &snapshot.history {
        if !snapshot.includes_turn_input(turn.record.job.id) {
            continue;
        }
        let mut replay = Vec::new();
        for message in &turn.response_replay {
            if frozen.llm.provider.transport == entities::LlmTransport::AnthropicMessages {
                super::providers::anthropic::replay(message, &mut replay)
                    .map_err(|_| unavailable())?;
            } else if let Some(items) = message["output"]
                .as_array()
                .filter(|items| !items.is_empty())
            {
                replay.push(ChatMessage::responses(items.clone()));
            } else if message["type"] == "function_call_output"
                && let (Some(id), Some(output)) =
                    (message["call_id"].as_str(), message["output"].as_str())
            {
                replay.push(ChatMessage::tool(id, output));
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
            || (!replay.is_empty() && turn.awaiting_batch.is_empty())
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
            replay.push(ChatMessage::assistant(Some(answer), Vec::new()));
        }
        prior.push((
            Some(turn.input_text.clone()),
            images_for(&turn.attachments)?,
            replay,
        ));
    }
    let current_images = images_for(&snapshot.attachments)?;
    // The comparison includes all selected messages, even when a version is too large to send.
    let limits = ContextLimits {
        context_window: None,
        max_tokens: 0,
    };
    let mut conversation = fit_with_notices(
        frozen,
        prior,
        Some(&snapshot.input_text),
        &current_images,
        snapshot.project.as_ref(),
        offer.and_then(|offer| offer.grant),
        offer.and_then(|offer| offer.agents_md.as_deref()),
        offer.map(|offer| offer.wires.clone()).unwrap_or_default(),
        limits,
        ContextNotices::default(),
    )
    .ok_or_else(unavailable)?;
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
                let image = images
                    .iter()
                    .find(|image| image.record == *record)
                    .map(|image| &image.image)
                    .ok_or_else(unavailable)?;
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

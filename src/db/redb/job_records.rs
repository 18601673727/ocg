use super::reads::execution_context::{
    NativeSourceError, summary_history_job, summary_job_state, summary_turn_head,
    superseded_summary_inputs,
};
use super::{StorageError, TxRead, jobs};
use crate::db::entities::ToolCallRef;
use crate::db::entities::{
    AttachmentId, AttachmentRecord, ConfigId, ContentDigest, DependencyCondition,
    FrozenExecutionConfig, JobId, JobLifecycle, JobSpec, JobState, MessageBody, Origin,
    PredictiveCompaction, ProjectId, ProjectRecord, RecordRef, RequestNumber, SubmissionKey,
    SubmissionRecord, TokenCount, ToolEvidenceRecord,
};
use crate::db::entities::{
    ConfigBody, ConfigKind, ExecutionConfiguration, OutcomeKind, Submission, Violation,
};
use crate::db::redb::batch::{Batch, BatchError, Failure};
use crate::db::redb::codec::Code;
use crate::db::redb::rows::{
    decode_attachment, decode_project, decode_project_root, decode_submission,
    decode_tool_evidence, encode_attachment, encode_project, encode_tool_evidence, tool_call_key,
};
use crate::db::redb::schema::{
    ATTACHMENTS, CHILDREN, CONVERSATIONS, DEPENDENCY_WAITERS, EXECUTORS, JOB_OBSERVATIONS,
    JOB_OUTPUTS, JOB_RUNTIME, JOBS, LIVE_CHILDREN, MESSAGES, MUTABLE_READY, P_MAX, PENDING,
    POOL_ALLOCATIONS, POOLS, PROJECTS, REQUEST_EVENTS, SUBMISSIONS, TOOL_CALLS,
};
use crate::db::redb::{allocations, indexes, reads, reservations, rows, state};
use ::redb::ReadableTable;
use ::redb::ReadableTableMetadata;
use std::collections::BTreeSet;

pub(super) fn prediction_preparation_submission(
    conversation: JobId,
    prediction: JobId,
) -> Submission {
    let mut key = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
    key.update(b"native-predictive-compaction");
    key.update(&conversation.get().to_le_bytes());
    key.update(&prediction.get().to_le_bytes());
    let digest = *ContentDigest::finish(key).as_bytes();
    Submission {
        key: SubmissionKey::from_digest(digest),
        fingerprint: crate::db::entities::RequestFingerprint::from_digest(digest),
    }
}

pub(super) fn preparation_for_prediction(
    submissions: &impl ReadableTable<&'static [u8], &'static [u8]>,
    conversation: JobId,
    prediction: JobId,
) -> Result<Option<JobId>, StorageError> {
    let key = prediction_preparation_submission(conversation, prediction).key;
    let bytes = key.as_bytes().as_slice();
    submissions
        .get(bytes)?
        .map(|row| decode_submission(bytes, row.value()).map(|record| record.job))
        .transpose()
}

pub(super) struct PreparationCapacity {
    requests: u32,
    tokens: u32,
}

impl PreparationCapacity {
    pub(super) fn available(&self) -> bool {
        self.requests > 0 && self.tokens > 0
    }
}

struct PreparationPlan {
    output: u32,
    windows: Vec<u32>,
}

impl PreparationPlan {
    fn new(
        model: &crate::db::entities::FrozenLlmConfig,
        source: &str,
        chunks: &[(MessageBody, String)],
        producer: &str,
        window: u32,
        target: u32,
        budget: u32,
    ) -> Option<Self> {
        use crate::ai::compact::{small_request_input_estimate, summary_conversation};

        let mut inputs = chunks
            .iter()
            .map(|(_, prompt)| {
                small_request_input_estimate(&summary_conversation(model, "", prompt))
            })
            .collect::<Vec<_>>();
        // Include the merged input-message framing. Actual chunk output is checked again
        // against the frozen merge budget before sending the request.
        let producer_source = if chunks.is_empty() { source } else { " " };
        let producer_input =
            small_request_input_estimate(&summary_conversation(model, producer_source, producer));
        inputs.push(producer_input);
        let base = inputs
            .iter()
            .try_fold(0u32, |total, &input| total.checked_add(input))?;
        let chunk_count = u32::try_from(chunks.len()).ok()?;
        // Replaying provider output as UTF-8 can cost more under the local estimator
        // than the provider's output token count.
        let replay_multiplier = chunk_count.checked_mul(2)?;
        let output = target
            .min(
                budget.checked_sub(base)?
                    / (1u32
                        .checked_add(chunk_count)?
                        .checked_add(replay_multiplier)?),
            )
            .min(window.checked_sub(producer_input)? / (1u32.checked_add(replay_multiplier)?))
            .min(window.checked_sub(*inputs.iter().max()?)?);
        if output == 0 {
            return None;
        }
        let mut windows = inputs
            .into_iter()
            .map(|input| input.checked_add(output))
            .collect::<Option<Vec<_>>>()?;
        let last = windows.last_mut()?;
        *last = last.checked_add(replay_multiplier.checked_mul(output)?)?;
        Some(Self { output, windows })
    }
}

impl Batch {
    pub(super) fn remaining_preparation_capacity(
        &mut self,
        conversation: JobId,
        policy: &PredictiveCompaction,
    ) -> Result<PreparationCapacity, BatchError> {
        use super::observations::CompactionObservation::{
            PreparationActive, PreparationProducer, PreparationSettled,
        };
        use crate::db::entities::MutableFrozenConfiguration;

        let cutoff = self
            .now
            .as_unix_micros()
            .saturating_sub(PredictiveCompaction::HOUR_MICROS);
        self.read_summary_source(|tx| {
            let index = tx.table(JOB_OBSERVATIONS)?;
            let jobs = tx.table(JOBS)?;
            let states = tx.table(JOB_RUNTIME)?;
            let events = tx.table(REQUEST_EVENTS)?;
            let active = PreparationActive
                .jobs(&index, conversation.get(), None)?
                .map(|id| id.map(|id| (id, true)));
            let settled = PreparationSettled
                .jobs(&index, conversation.get(), Some(cutoff))?
                .map(|id| id.map(|id| (id, false)));
            let mut active_plans = BTreeSet::new();
            let mut plans = BTreeSet::new();
            let mut requests = 0u32;
            let mut tokens = 0u32;
            for part in active.chain(settled) {
                let (id, is_active) = part?;
                let producer = PreparationProducer
                    .jobs(&index, id.get(), None)?
                    .next()
                    .transpose()?
                    .ok_or_else(|| StorageError::corrupted("preparation part has no producer"))?;
                if is_active {
                    active_plans.insert(producer);
                }
                plans.insert(producer);
                if active_plans.len() >= policy.max_preparations as usize
                    || plans.len() >= policy.max_preparations_per_hour as usize
                {
                    return Ok(PreparationCapacity {
                        requests: 0,
                        tokens: 0,
                    });
                }
                let outcome = summary_job_state(&states, id)?.outcome;
                if is_active != outcome.is_none()
                    || outcome
                        .as_ref()
                        .is_some_and(|outcome| outcome.at.as_unix_micros() <= cutoff)
                {
                    return Err(StorageError::corrupted(
                        "preparation activity disagrees with its Job",
                    )
                    .into());
                }
                if outcome.is_some() && !super::observations::first_request_was_sent(&events, id)? {
                    continue;
                }
                requests = requests.saturating_add(1);
                if requests >= policy.max_requests_per_hour {
                    return Ok(PreparationCapacity {
                        requests: 0,
                        tokens: 0,
                    });
                }
                let row = jobs
                    .get(id.get())?
                    .ok_or_else(|| StorageError::corrupted("preparation activity has no Job"))?;
                let job = NativeSourceError::decoded(
                    id,
                    jobs::decode_mutable_job(id.get(), row.value()),
                )?;
                let reserved = match job.frozen {
                    Some(MutableFrozenConfiguration::Generative(config)) => {
                        config.llm.config.context_window
                    }
                    Some(MutableFrozenConfiguration::Decision(_)) | None => None,
                }
                .unwrap_or(policy.max_preparation_tokens);
                let final_usage = if outcome.is_some() {
                    super::observations::request_token_sample(&events, id, RequestNumber::FIRST)?
                } else {
                    None
                };
                let used = match final_usage.map(|sample| (sample.input, sample.output)) {
                    Some((TokenCount::Final(input), TokenCount::Final(output))) => {
                        input.saturating_add(output)
                    }
                    Some((
                        TokenCount::Missing | TokenCount::Provisional(_) | TokenCount::Conflicted,
                        _,
                    ))
                    | Some((
                        TokenCount::Final(_),
                        TokenCount::Missing | TokenCount::Provisional(_) | TokenCount::Conflicted,
                    ))
                    | None => reserved,
                };
                tokens = tokens.saturating_add(used);
            }
            Ok(PreparationCapacity {
                requests: policy.max_requests_per_hour.saturating_sub(requests),
                tokens: policy.max_tokens_per_hour.saturating_sub(tokens),
            })
        })
    }

    pub(crate) fn request_compaction(
        &mut self,
        conversation: JobId,
        model: ConfigId,
        submission: Submission,
    ) -> Result<crate::db::entities::CompactionRequest, BatchError> {
        if self.job_lifecycle(conversation)?.hidden_at.is_some() {
            return self.reject(Violation::InvalidValue(
                "compaction_unavailable",
                "conversation cannot admit a compaction child now",
            ));
        }
        self.request_compaction_for(conversation, model, submission, None)
    }
    pub(super) fn request_compaction_for(
        &mut self,
        conversation: JobId,
        model: ConfigId,
        submission: Submission,
        automatic: Option<crate::db::entities::ResolvedCompaction>,
    ) -> Result<crate::db::entities::CompactionRequest, BatchError> {
        self.request_preparation(conversation, model, submission, automatic, None, None)
    }
    pub(super) fn request_preparation(
        &mut self,
        conversation: JobId,
        model: ConfigId,
        submission: Submission,
        automatic: Option<crate::db::entities::ResolvedCompaction>,
        prediction: Option<&PredictiveCompaction>,
        recovery_output: Option<u32>,
    ) -> Result<crate::db::entities::CompactionRequest, BatchError> {
        use crate::db::entities::{
            AllocationPhase, ComposerContextId, JobQueuePriority, MutableContextSelection,
            MutableFrozenConfiguration, MutableJob, MutableJobContent, MutableJobInput,
            MutableJobPhase, NativeSummaryManifest, SummarizationStage,
        };
        macro_rules! refuse {
            ($code:literal, $reason:literal) => {
                if automatic.is_some() {
                    return Ok(crate::db::entities::CompactionRequest::Noop { reason: $reason });
                } else {
                    return self.reject(Violation::InvalidValue($code, $reason));
                }
            };
        }
        self.require_allocation_durability()?;
        if let Some(record) = self.submission(submission.key)? {
            if record.fingerprint != submission.fingerprint {
                return self.reject(Violation::SubmissionKeyUsed {
                    job: record.job,
                    same_request: false,
                });
            }
            let Some(job) = self.mutable_job(record.job)? else {
                return self.corrupted("compaction submission references missing Job".into());
            };
            let Some(source) = job.summary_source else {
                return self.corrupted("compaction key names non-summary work".into());
            };
            if job.parent_id != conversation {
                return self.reject(Violation::SubmissionKeyUsed {
                    job: record.job,
                    same_request: false,
                });
            }
            let manifest: NativeSummaryManifest = self.step(|tx| {
                let messages = tx.open_table(MESSAGES)?;
                let bytes = messages
                    .get(source.as_bytes().as_slice())?
                    .ok_or_else(|| StorageError::corrupted("summary manifest missing"))?;
                serde_json::from_slice(bytes.value())
                    .map_err(|_| StorageError::corrupted("malformed summary manifest"))
            })?;
            let subsequent =
                self.step(|tx| Ok(reads::jobs::active_job_in(tx, conversation)?.is_some()))?;
            return Ok(crate::db::entities::CompactionRequest::Prepared {
                job: record.job,
                conversation,
                through: manifest.through_job,
                subsequent,
                already: true,
            });
        }
        let row = self.require_mutable_conversation(conversation)?;
        if self.step(|tx| super::job_tree::prerequisite_context_lost(tx, &row))? {
            return if automatic.is_some() {
                Ok(crate::db::entities::CompactionRequest::Noop {
                    reason: super::job_tree::PREREQUISITE_CONTEXT_LOST,
                })
            } else {
                self.reject(Violation::InvalidValue(
                    "prerequisite_context",
                    super::job_tree::PREREQUISITE_CONTEXT_LOST,
                ))
            };
        }
        if row.is_chunk_group() || row.is_standalone_decision_group() {
            refuse!(
                "compaction_unavailable",
                "this Group does not support conversation compaction"
            );
        }
        if automatic.is_none() {
            let (settings, _, _) = self.step(|tx| {
                let tip = reads::jobs::turn_head(tx, conversation)?;
                let foreground = reads::conversations::foreground_context(tx, tip)?;
                reads::catalog::effective_compaction_settings(tx, &row, foreground.as_ref())
            })?;
            let policy = settings.policy;
            let allowed_by_policy = policy.summarization_model == Some(model);
            let allowed_by_agent = match row.agent {
                Some(agent_id) => match self.require_config_kind(agent_id, ConfigKind::Agent)?.body
                {
                    ConfigBody::Agent(body) => body.models.contains(&model),
                    ConfigBody::Connection(_)
                    | ConfigBody::Model(_)
                    | ConfigBody::DecisionModel(_)
                    | ConfigBody::DecisionAgent(_) => false,
                },
                None => false,
            };
            if !allowed_by_policy && !allowed_by_agent {
                return self.reject(Violation::InvalidValue(
                    "summarizer_not_allowed",
                    "use the compaction setting's Model or one the conversation's Agent lists",
                ));
            }
        }
        let model_row = self.require_config_kind(model, ConfigKind::Model)?;
        let ConfigBody::Model(model_body) = model_row.body else {
            return self.corrupted(format!("{model} has a mismatched body"));
        };
        let Some(window) = model_body.context_window else {
            refuse!(
                "summarizer_window_unknown",
                "the summarizer has no context window, so its source cannot be fitted"
            );
        };
        let reserve = model_body
            .parameters
            .max_completion_tokens
            .or(model_body.parameters.max_tokens)
            .unwrap_or(crate::db::entities::SUMMARIZER_OUTPUT_RESERVE)
            .max(1);
        let Some(budget) = window.checked_sub(reserve) else {
            refuse!(
                "summarizer_window_too_small",
                "the summarizer window cannot hold its reserved summary"
            );
        };
        let (limits, depth) = self.group_limits(conversation)?;
        let root = self.root_group(conversation)?;
        if self.job_lifecycle(conversation)?.closing.is_some()
            || self.require_job_state(conversation)?.outcome.is_some()
            || depth.saturating_add(1) > limits.max_depth
            || self.live_children(conversation)?.len() >= super::job_tree::MAX_LIVE_CHILDREN
            || self.live_subtree(root)?.len() >= super::job_tree::MAX_LIVE_SUBTREE
        {
            refuse!(
                "compaction_unavailable",
                "conversation cannot admit a compaction child now"
            );
        }
        let active = self.step(|tx| Ok(reads::jobs::active_job_in(tx, conversation)?.is_some()))?;
        let tip = self.read_summary_source(|tx| summary_turn_head(tx, conversation))?;
        let Some(mut through) = tip else {
            return Ok(crate::db::entities::CompactionRequest::Noop {
                reason: "no settled source",
            });
        };
        loop {
            let (candidate, state) = self.read_summary_source(|tx| {
                let candidate = summary_history_job(&tx.table(JOBS)?, through, conversation)?;
                let state = summary_job_state(&tx.table(JOB_RUNTIME)?, through)?;
                Ok((candidate, state))
            })?;
            if candidate.summary_source.is_none()
                && state
                    .outcome
                    .as_ref()
                    .is_some_and(|o| o.kind == OutcomeKind::Completed)
            {
                break;
            }
            let Some(prev) = candidate.previous else {
                return Ok(crate::db::entities::CompactionRequest::Noop {
                    reason: "no settled source",
                });
            };
            through = prev;
        }
        if let Some(recipe) = &automatic {
            for _ in 0..recipe.preserve_recent_turns {
                let job = self.read_summary_source(|tx| {
                    summary_history_job(&tx.table(JOBS)?, through, conversation)
                })?;
                let Some(prev) = job.previous else {
                    return Ok(crate::db::entities::CompactionRequest::Noop {
                        reason: "recent turns are protected",
                    });
                };
                through = prev;
            }
        }
        let sealed = self.read_summary_source(|tx| {
            let tables = reads::execution_context::NativeSummaryTables {
                jobs: tx.table(JOBS)?,
                conversations: tx.table(CONVERSATIONS)?,
                request_events: tx.table(REQUEST_EVENTS)?,
                messages: tx.table(MESSAGES)?,
                states: tx.table(JOB_RUNTIME)?,
                allocations: tx.table(POOL_ALLOCATIONS)?,
                outputs: tx.table(JOB_OUTPUTS)?,
                attachments: tx.table(ATTACHMENTS)?,
                tools: tx.table(TOOL_CALLS)?,
                pools: tx.table(POOLS)?,
                executors: tx.table(EXECUTORS)?,
            };
            let mut summary_budget = reads::execution_context::SummaryBudget {
                bytes: 0,
                outputs: 0,
            };
            let mut boundaries = Vec::new();
            let mut cursor = Some(through);
            while let Some(id) = cursor {
                let (boundary, prev) = match reads::execution_context::native_source_boundary(
                    &tables,
                    id,
                    conversation,
                    &mut summary_budget,
                ) {
                    Ok(pair) => pair,
                    Err(NativeSourceError::Unavailable(reason)) => {
                        log::debug!("compaction source {id} unavailable: {reason}");
                        return Ok(Err(reason));
                    }
                    Err(
                        error @ (NativeSourceError::Corrupt { .. } | NativeSourceError::Storage(_)),
                    ) => {
                        return Err(error);
                    }
                };
                boundaries.push(boundary);
                cursor = prev;
            }
            if boundaries.is_empty() {
                return Ok(Err("no settled source"));
            }
            boundaries.reverse();
            let mut text = String::new();
            let mut context_tokens = 0usize;
            let superseded = superseded_summary_inputs(&tables.jobs, conversation, &boundaries)?;
            for boundary in boundaries
                .iter()
                .filter(|boundary| !superseded.contains(&boundary.job))
            {
                let job = summary_history_job(&tables.jobs, boundary.job, conversation)?;
                let input_text = jobs::execution_input_text(&tables.jobs, &job)?;
                let mut turn_text = format!("User: {input_text}\n");
                for entry in tables
                    .outputs
                    .range((boundary.job.get(), 0)..=(boundary.job.get(), u32::MAX))?
                {
                    let (key, val) = entry?;
                    let out = NativeSourceError::decoded(
                        boundary.job,
                        crate::db::redb::rows::decode_output(key.value(), val.value()),
                    )?;
                    if out.kind != crate::db::entities::OutputKind::Result {
                        continue;
                    }
                    let answer = super::observations::answer_text_in(
                        &tables.jobs,
                        &tables.states,
                        &tables.conversations,
                        &tables.request_events,
                        &tables.messages,
                        boundary.job,
                        &out,
                    )?;
                    if let Some(t) = answer
                        .or_else(|| out.display_text())
                        .filter(|text| !text.is_empty())
                    {
                        turn_text.push_str("Assistant: ");
                        turn_text.push_str(&t);
                        turn_text.push('\n');
                    }
                }
                if text.len().saturating_add(turn_text.len()) > 7 * 256 * 1024 {
                    return Ok(Err("summary source text exceeds byte limit"));
                }
                context_tokens =
                    context_tokens.saturating_add(turn_text.len().saturating_add(3) / 4);
                text.push_str(&turn_text);
            }
            Ok(Ok((
                NativeSummaryManifest {
                    conversation,
                    through_job: through,
                    sources: boundaries,
                },
                text,
                context_tokens,
            )))
        })?;
        let (manifest, source_text, source_context_tokens) = match sealed {
            Ok(source) => source,
            Err(reason) => return Ok(crate::db::entities::CompactionRequest::Noop { reason }),
        };
        let manifest_body =
            MessageBody::new_exact(&serde_json::to_value(&manifest).map_err(|_| {
                BatchError(Failure::Storage(StorageError::corrupted(
                    "summary manifest serialization failed",
                )))
            })?)
            .map_err(|e| BatchError(Failure::Storage(StorageError::corrupted(e.to_string()))))?;
        let source_digest = manifest_body.digest();
        let existing = self.read_summary_source(|tx| {
            use super::observations::CompactionObservation::{SummaryCompleted, SummarySource};

            let index = tx.table(JOB_OBSERVATIONS)?;
            let jobs = tx.table(JOBS)?;
            let states = tx.table(JOB_RUNTIME)?;
            let allocations = tx.table(POOL_ALLOCATIONS)?;
            let check_completed = |job: &MutableJob| -> Result<(), StorageError> {
                let child_id = job.id;
                let row = allocations.get(child_id.get())?.ok_or_else(|| {
                    StorageError::corrupted(format!(
                        "completed summary producer {child_id} has no Allocation"
                    ))
                })?;
                let allocation = allocations::decode_pool_allocation(child_id.get(), row.value())?;
                if allocation.phase != AllocationPhase::Released
                    || allocation.job_revision != job.revision
                {
                    return Err(StorageError::corrupted(format!(
                        "completed summary producer {child_id} contradicts its Allocation"
                    )));
                }
                Ok(())
            };
            for id in SummarySource
                .jobs(
                    &index,
                    super::observations::CompactionObservation::source_owner(source_digest),
                    None,
                )?
                .rev()
            {
                let child_id = id?;
                let row = jobs.get(child_id.get())?.ok_or_else(|| {
                    StorageError::corrupted("summary source index has no producer")
                })?;
                let job = NativeSourceError::decoded(
                    child_id,
                    jobs::decode_mutable_job(child_id.get(), row.value()),
                )?;
                if job.summary_source != Some(source_digest) || job.parent_id != conversation {
                    continue;
                }
                let state = summary_job_state(&states, child_id)?;
                match state.outcome.as_ref().map(|o| o.kind) {
                    None => return Ok(Some((child_id, None))),
                    Some(OutcomeKind::Completed) => {
                        check_completed(&job)?;
                        if recovery_output.is_none() {
                            return Ok(Some((child_id, None)));
                        }
                    }
                    Some(OutcomeKind::Failed | OutcomeKind::Cancelled | OutcomeKind::Unknown) => {}
                }
            }
            if recovery_output.is_some() {
                return Ok(None);
            }

            // A format upgrade can change the fingerprints of byte-identical source
            // facts. Sealed Job revisions and final output positions still identify
            // the immutable results that were supplied to the summary producer.
            let messages = tx.table(MESSAGES)?;
            for id in SummaryCompleted
                .jobs(&index, conversation.get(), None)?
                .rev()
            {
                let id = id?;
                if id <= through {
                    break;
                }
                let job = summary_history_job(&jobs, id, conversation)?;
                let source = job.summary_source.ok_or_else(|| {
                    StorageError::corrupted("completed summary is missing its source")
                })?;
                let row = messages
                    .get(source.as_bytes().as_slice())?
                    .ok_or_else(|| StorageError::corrupted("summary manifest missing"))?;
                let prior: NativeSummaryManifest = serde_json::from_slice(row.value())
                    .map_err(|_| StorageError::corrupted("malformed summary manifest"))?;
                prior.validate().map_err(StorageError::corrupted)?;
                if manifest.covers_same_results(&prior) {
                    check_completed(&job)?;
                    return Ok(Some((id, Some(source))));
                }
            }
            Ok(None)
        })?;
        let existing = match existing {
            Some((id, Some(source))) => self
                .verify_summary_source(|tx| {
                    reads::execution_context::verify_native_summary_in(
                        tx,
                        conversation,
                        through,
                        id,
                        source,
                    )
                })?
                .map(|_| id),
            Some((id, None)) => Some(id),
            None => None,
        };
        if let Some(existing_job) = existing {
            return Ok(crate::db::entities::CompactionRequest::Prepared {
                job: existing_job,
                conversation,
                through,
                subsequent: active,
                already: true,
            });
        }
        let source_tokens = source_text.len().saturating_add(768).div_ceil(3);
        if automatic.is_some_and(|recipe| source_context_tokens < recipe.minimum_source as usize) {
            return Ok(crate::db::entities::CompactionRequest::Noop {
                reason: "source is below the configured minimum",
            });
        }
        let chunk_capacity = (budget as usize)
            .saturating_sub(512)
            .saturating_mul(3)
            .min(256 * 1024);
        let stages = if source_tokens <= budget as usize {
            vec![SummarizationStage::Direct]
        } else {
            let Some(stages) = crate::db::entities::summary_chunks(&source_text, chunk_capacity)
            else {
                refuse!(
                    "source_exceeds_summarizer",
                    "source cannot fit a bounded compaction tree; no source is truncated"
                );
            };
            stages
        };
        let chunked = !matches!(stages.first(), Some(SummarizationStage::Direct));
        let work_count = stages.len() + usize::from(chunked);
        if self
            .live_children(conversation)?
            .len()
            .saturating_add(work_count)
            > super::job_tree::MAX_LIVE_CHILDREN
            || self.live_subtree(root)?.len().saturating_add(work_count)
                > super::job_tree::MAX_LIVE_SUBTREE
            || self
                .step(|tx| Ok(tx.open_table(PENDING)?.len()?))?
                .saturating_add(work_count as u64)
                > P_MAX
        {
            refuse!(
                "compaction_unavailable",
                "conversation cannot admit this compaction tree now"
            );
        }
        let configuration = ExecutionConfiguration {
            reasoning_effort: None,
            agent_profile: None,
            llm_profile: model.into(),
        };
        let frozen = match self.freeze_system_configuration(configuration)? {
            crate::db::entities::FrozenConfiguration::Generative(frozen) => frozen,
            crate::db::entities::FrozenConfiguration::Decision(_) => {
                return self.corrupted("summarizer is not generative".into());
            }
        };
        if let Some(reason) = frozen.provider_refusal() {
            return self.reject(Violation::InvalidValue("configuration", reason));
        }
        let mut target = recovery_output.map_or(reserve, |limit| reserve.min(limit));
        if let Some(recipe) = automatic {
            if source_context_tokens <= recipe.minimum_savings as usize {
                return Ok(crate::db::entities::CompactionRequest::Noop {
                    reason: "protected context leaves no useful summary budget",
                });
            }
            target = target.min(recipe.target);
        }
        let priority = if prediction.is_some() {
            JobQueuePriority::Speculative
        } else if automatic.is_some() {
            JobQueuePriority::Automatic
        } else {
            JobQueuePriority::Foreground
        };
        let mut chunks = Vec::new();
        if chunked {
            for (idx, stage) in stages.iter().enumerate() {
                if let SummarizationStage::Chunk { start, end, .. } = *stage {
                    let slice = &source_text[start as usize..end as usize];
                    let message = MessageBody::new_exact(&serde_json::json!({
                        "source": source_digest,
                        "chunk_index": idx,
                        "text": slice,
                    }))
                    .map_err(|error| {
                        BatchError(Failure::Storage(StorageError::corrupted(error.to_string())))
                    })?;
                    let prompt = format!(
                        "Summarize chunk {} (digest {}) for source {} into a JSON object matching {{\"summary\":\"...\",\"omitted_details\":[...]}}. Target <= {} tokens.\n\n{}",
                        idx + 1,
                        message.digest(),
                        source_digest,
                        target,
                        slice,
                    );
                    chunks.push((message, prompt));
                }
            }
        }
        let mut producer_prompt = if chunked {
            format!(
                "Merge {} chunk summaries for source {} into a single JSON object matching {{\"source\":\"{}\",\"summary\":\"...\",\"omitted_details\":[...]}}. Target <= {} tokens.",
                chunks.len(),
                source_digest,
                source_digest,
                target,
            )
        } else {
            format!(
                "Summarize conversation source {} into a single JSON object matching {{\"source\":\"{}\",\"summary\":\"...\",\"omitted_details\":[...]}}. Target <= {} tokens. Output ONLY valid JSON.",
                source_digest, source_digest, target,
            )
        };
        let plan = if let Some(prediction) = prediction {
            let capacity = self.remaining_preparation_capacity(conversation, prediction)?;
            if u32::try_from(work_count).unwrap_or(u32::MAX) > capacity.requests {
                return Ok(crate::db::entities::CompactionRequest::Noop {
                    reason: "predictive preparation has no room for all summary requests",
                });
            }
            let Some(plan) = PreparationPlan::new(
                &frozen.llm,
                &source_text,
                &chunks,
                &producer_prompt,
                window,
                target,
                prediction.max_preparation_tokens.min(capacity.tokens),
            ) else {
                return Ok(crate::db::entities::CompactionRequest::Noop {
                    reason: "predictive preparation does not fit its token budget",
                });
            };
            if plan.output < target {
                let old_target = format!("Target <= {target} tokens.");
                let target = format!("Target <= {} tokens.", plan.output);
                producer_prompt = producer_prompt.replacen(&old_target, &target, 1);
                for (_, prompt) in &mut chunks {
                    *prompt = prompt.replacen(&old_target, &target, 1);
                }
            }
            Some(plan)
        } else {
            None
        };
        let execution_for = |index: usize| {
            let mut execution = frozen.clone();
            if let Some(plan) = &plan {
                let window = plan.windows.get(index).copied().ok_or_else(|| {
                    StorageError::corrupted("summary request does not have a token reservation")
                })?;
                crate::ai::compact::constrain_request(&mut execution.llm, window, plan.output);
            } else if recovery_output.is_some() {
                crate::ai::compact::constrain_request(&mut execution.llm, window, target);
            }
            Ok::<_, StorageError>(execution)
        };
        self.atomic(|batch| {
            batch.put_message(&manifest_body)?;
            let producer_id = JobId::new(batch.next_id()?);
            let mut dependency_ids = Vec::new();
            if chunked {
                let chunk_group = JobId::new(batch.next_id()?);
                let group_row = JobSpec {
                    id: chunk_group,
                    created_at: batch.now,
                    parent_id: Some(conversation),
                    agent: None,
                    project: None,
                    origin: Origin::System,
                    keep_open: false,
                };
                batch.insert(
                    CONVERSATIONS,
                    chunk_group.get(),
                    group_row.encode().as_slice(),
                )?;
                batch.put_job_state(chunk_group, &JobState::new(chunk_group))?;
                batch.put_job_lifecycle(chunk_group, &JobLifecycle::default())?;
                batch.step(|tx| state::set_pending(tx, chunk_group, Some((0, 0))))?;
                batch.insert(CHILDREN, (conversation.get(), chunk_group.get()), ())?;
                batch.link_job_group(conversation, chunk_group)?;
                batch.adjust_open_children(conversation, 1)?;
                for (index, (message, prompt)) in chunks.into_iter().enumerate() {
                    batch.put_message(&message)?;
                    let chunk_id = JobId::new(batch.next_id()?);
                    let execution = execution_for(index)?;
                    let chunk_job = MutableJob {
                        id: chunk_id,
                        parent_id: chunk_group,
                        previous: None,
                        submitted_by: crate::db::entities::Actor::Auto,
                        retry: None,
                        composer_context: ComposerContextId::new(batch.next_id()?),
                        created_at: batch.now,
                        submitted_at: Some(batch.now),
                        revision: 1,
                        phase: MutableJobPhase::Queued,
                        input: MutableJobInput {
                            priority,
                            content: MutableJobContent::Generative {
                                text: prompt,
                                attachments: Vec::new(),
                                configuration: Some(configuration),
                            },
                        },
                        context_selection: MutableContextSelection::FullHistory,
                        summary_source: None,
                        frozen: Some(MutableFrozenConfiguration::Generative(execution.clone())),
                        child_results: Vec::new(),
                        child_notice: None,
                        prerequisite_context: None,
                        speech: None,
                    };
                    batch.insert_native_summary_job(&chunk_job, &execution, 0, true)?;
                    batch.insert(
                        DEPENDENCY_WAITERS,
                        (chunk_id.get(), producer_id.get()),
                        DependencyCondition::Success.code(),
                    )?;
                    dependency_ids.push(chunk_id);
                }
            }
            let execution = execution_for(dependency_ids.len())?;
            let producer_job = MutableJob {
                id: producer_id,
                parent_id: conversation,
                previous: None,
                submitted_by: crate::db::entities::Actor::Auto,
                retry: None,
                composer_context: ComposerContextId::new(batch.next_id()?),
                created_at: batch.now,
                submitted_at: Some(batch.now),
                revision: 1,
                phase: MutableJobPhase::Queued,
                input: MutableJobInput {
                    priority,
                    content: MutableJobContent::Generative {
                        text: producer_prompt,
                        attachments: Vec::new(),
                        configuration: Some(configuration),
                    },
                },
                context_selection: MutableContextSelection::FullHistory,
                summary_source: Some(source_digest),
                frozen: Some(MutableFrozenConfiguration::Generative(execution.clone())),
                child_results: Vec::new(),
                child_notice: None,
                prerequisite_context: None,
                speech: None,
            };
            batch.insert_native_summary_job(
                &producer_job,
                &execution,
                dependency_ids.len() as u32,
                dependency_ids.is_empty(),
            )?;
            for prerequisite in &dependency_ids {
                batch.record_execution_event(
                    producer_id,
                    crate::db::entities::ExecutionEventKind::DependencyAdded {
                        prerequisite: *prerequisite,
                        condition: DependencyCondition::Success,
                    },
                )?;
            }
            batch.step(|tx| super::observations::index_compaction_activity(tx, &producer_job))?;
            batch.record_mutable_submission(&SubmissionRecord {
                key: submission.key,
                fingerprint: submission.fingerprint,
                job: producer_id,
                seq: 1,
                recorded_at: batch.now,
            })?;
            Ok(crate::db::entities::CompactionRequest::Prepared {
                job: producer_id,
                conversation,
                through,
                subsequent: active,
                already: false,
            })
        })
    }

    fn insert_native_summary_job(
        &mut self,
        job: &crate::db::entities::MutableJob,
        frozen: &FrozenExecutionConfig,
        unsettled_deps: u32,
        ready_now: bool,
    ) -> Result<(), BatchError> {
        let submitted = job.submitted_at.unwrap_or(job.created_at);
        self.store_mutable_job(job)?;
        self.put_job_state(job.id, &JobState::new(job.id))?;
        self.step(|tx| {
            if ready_now {
                tx.open_table(MUTABLE_READY)?.insert(
                    (
                        jobs::mutable_priority(job.input.priority),
                        submitted.as_unix_micros(),
                        job.id.get(),
                        reservations::execution_requirement(frozen),
                    ),
                    (),
                )?;
            }
            tx.open_table(PENDING)?.insert(job.id.get(), ())?;
            // Summary producers and parallel Chunks are children outside the Turn sequence.
            tx.open_table(CHILDREN)?
                .insert((job.parent_id.get(), job.id.get()), ())?;
            state::set_pending(tx, job.id, Some((unsettled_deps, 0)))?;
            Ok(())
        })?;
        self.adjust_open_children(job.parent_id, 1)?;
        Ok(())
    }

    pub(crate) fn group_head(&mut self, conversation: JobId) -> Result<Option<JobId>, BatchError> {
        self.step(|tx| reads::jobs::turn_head(tx, conversation))
    }

    pub(crate) fn live_children(&mut self, conversation: JobId) -> Result<Vec<JobId>, BatchError> {
        self.step(|tx| {
            let table = tx.open_table(LIVE_CHILDREN)?;
            table
                .range((conversation.get(), 0)..=(conversation.get(), u128::MAX))?
                .map(|entry| Ok(JobId::new(entry?.0.value().1)))
                .collect()
        })
    }
}

impl Batch {
    pub(crate) fn submission(
        &mut self,
        key: SubmissionKey,
    ) -> Result<Option<SubmissionRecord>, BatchError> {
        self.get(SUBMISSIONS, key.as_bytes().as_slice(), |bytes| {
            decode_submission(key.as_bytes(), bytes)
        })
    }

    pub(crate) fn require_attachment(
        &mut self,
        id: AttachmentId,
    ) -> Result<AttachmentRecord, BatchError> {
        let record = self.get(ATTACHMENTS, id.get(), |bytes| {
            decode_attachment(id.get(), bytes)
        })?;
        match record {
            Some(record) => Ok(record),
            None => self.reject(Violation::NotFound(RecordRef::Attachment(id))),
        }
    }

    pub(crate) fn insert_attachment(
        &mut self,
        record: &AttachmentRecord,
    ) -> Result<(), BatchError> {
        self.step(|tx| {
            let previous = tx
                .open_table(ATTACHMENTS)?
                .get(record.id.get())?
                .map(|bytes| decode_attachment(record.id.get(), bytes.value()))
                .transpose()?;
            indexes::content_reference(tx, record, previous.as_ref())?;
            tx.open_table(ATTACHMENTS)?
                .insert(record.id.get(), encode_attachment(record).as_slice())?;
            Ok(())
        })
    }

    pub(crate) fn require_project(&mut self, id: ProjectId) -> Result<(), BatchError> {
        let exists = self.step(|tx| Ok(tx.open_table(PROJECTS)?.get(id.get())?.is_some()))?;
        if exists {
            Ok(())
        } else {
            self.reject(Violation::NotFound(RecordRef::Project(id)))
        }
    }

    pub(crate) fn insert_project(&mut self, record: &ProjectRecord) -> Result<(), BatchError> {
        self.catalog_changed = true;
        self.insert(PROJECTS, record.id.get(), encode_project(record).as_slice())
    }

    pub(crate) fn save_project_update(
        &mut self,
        mut record: ProjectRecord,
    ) -> Result<ProjectRecord, BatchError> {
        // Concurrent operations can share a batch timestamp, and the system clock can go back.
        let Some(next) = record.updated_at.as_unix_micros().checked_add(1) else {
            return self.reject(Violation::ValueOutOfRange("Project update timestamp"));
        };
        record.updated_at = self
            .now
            .max(crate::db::entities::Timestamp::from_unix_micros(next));
        self.insert_project(&record)?;
        Ok(record)
    }

    pub(super) fn project_decisions_enabled(
        &mut self,
        project: Option<ProjectId>,
    ) -> Result<bool, BatchError> {
        match project {
            Some(id) => Ok(self
                .require_project_record(id)?
                .decision_policy()
                .is_enabled()),
            None => Ok(true),
        }
    }

    pub(crate) fn require_project_record(
        &mut self,
        id: ProjectId,
    ) -> Result<ProjectRecord, BatchError> {
        let record = self.get(PROJECTS, id.get(), |bytes| decode_project(id.get(), bytes))?;
        match record {
            Some(record) => Ok(record),
            None => self.reject(Violation::NotFound(RecordRef::Project(id))),
        }
    }

    pub(crate) fn project_roots(&mut self) -> Result<Vec<(ProjectId, String)>, BatchError> {
        self.step(|tx| {
            let mut roots = Vec::new();
            for entry in tx.open_table(PROJECTS)?.iter()? {
                let (key, bytes) = entry?;
                roots.push(decode_project_root(key.value(), bytes.value())?);
            }
            Ok(roots)
        })
    }
}

impl Batch {
    pub(crate) fn tool_evidence(
        &mut self,
        call: ToolCallRef,
    ) -> Result<Option<ToolEvidenceRecord>, BatchError> {
        self.get(TOOL_CALLS, tool_call_key(call), |bytes| {
            decode_tool_evidence(call, bytes)
        })
    }

    pub(crate) fn put_tool_evidence(
        &mut self,
        record: &ToolEvidenceRecord,
    ) -> Result<(), BatchError> {
        self.catalog_changed = true;
        self.insert(
            TOOL_CALLS,
            tool_call_key(record.call),
            encode_tool_evidence(record).as_slice(),
        )
    }

    pub(crate) fn put_message(
        &mut self,
        body: &crate::db::entities::MessageBody,
    ) -> Result<(), BatchError> {
        self.step(|tx| {
            let mut table = tx.open_table(MESSAGES)?;
            {
                if let Some(existing) = table.get(body.digest.as_bytes().as_slice())? {
                    if existing.value() != body.bytes.as_slice() {
                        return Err(StorageError::corrupted("message digest collision"));
                    }
                    return Ok(());
                }
            }
            table.insert(body.digest.as_bytes().as_slice(), body.bytes.as_slice())?;
            Ok(())
        })
    }

    pub(crate) fn require_messages(
        &mut self,
        digests: impl Iterator<Item = ContentDigest>,
    ) -> Result<(), BatchError> {
        let missing = self.step(|tx| {
            let table = tx.open_table(MESSAGES)?;
            for digest in digests {
                if table.get(digest.as_bytes().as_slice())?.is_none() {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if missing {
            return self.reject(Violation::InvalidValue(
                "messages",
                "request references a missing message",
            ));
        }
        Ok(())
    }

    pub(crate) fn request_observed(
        &mut self,
        job: JobId,
        request: RequestNumber,
    ) -> Result<bool, BatchError> {
        self.step(|tx| {
            let events = tx.open_table(REQUEST_EVENTS)?;
            let observed = events
                .range((job.get(), request.get(), 0)..=(job.get(), request.get(), u32::MAX))?
                .next()
                .is_some();
            Ok(observed)
        })
    }
}

impl Batch {
    pub(crate) fn previous_tool_evidence(
        &mut self,
        call: ToolCallRef,
    ) -> Result<Vec<ToolEvidenceRecord>, BatchError> {
        self.step(|tx| {
            tx.open_table(TOOL_CALLS)?
                .range((call.job.get(), 0, 0)..(call.job.get(), call.request.get(), call.index))?
                .map(|entry| {
                    let (key, bytes) = entry?;
                    rows::decode_tool_evidence(rows::tool_call_ref(key.value())?, bytes.value())
                })
                .collect()
        })
    }
}

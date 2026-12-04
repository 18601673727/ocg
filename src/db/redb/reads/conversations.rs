use std::ops::Bound;

use super::catalog::conversation_compaction_policy;
use super::jobs::tool_evidence;
use crate::db::entities::JobId;
use crate::db::entities::{
    Actor, ChildConversationEntry, ChildNotice, ChildResultReport, CompactionTrigger,
    ContextChunkState, ContextPreparationStage, ContextState, ContextWorkDetails, ContextWorkState,
    ConversationEntry, ConversationSearchMatch, ConversationSearchScope, ConversationsPage,
    JobLifecycle, JobLimits, JobSpec, MutableConversationPage, MutableConversationTurn, Origin,
    OutputKind, Recurrence, SummaryAdoption, SummaryAdoptionCheck,
};
use crate::db::entities::{
    ConfigId, FrozenExecutionConfig, JobQueuePriority, MutableContextSelection,
    MutableFrozenConfiguration, MutableJob, MutableJobContent, MutableJobPhase, OutcomeKind,
};
use crate::db::redb::jobs::{decode_mutable_job, mutable_job_in};
use crate::db::redb::observations::{
    CompactionObservation, SentContextUsage, first_request_sent_at, sent_context_usage,
    summary_rejection,
};
use crate::db::redb::reads::execution_context::{
    SummarySourceError, summary_chunk_jobs, verify_native_summary_in,
};
use crate::db::redb::reads::jobs::{
    active_job_in, first_entry_text, mutable_job_details_in, mutable_job_record_in,
    project_planning_target, read_conversation_row, read_job_lifecycle, read_state, turn_first,
    turn_head,
};
use crate::db::redb::reads::read;
use crate::db::redb::rows::decode_output;
use crate::db::redb::schema::MAX_PAGE;
use crate::db::redb::schema::{
    ATTACHMENTS, CHILD_GROUPS, CHILDREN, CONVERSATION_SEARCH, CONVERSATIONS, JOB_OBSERVATIONS,
    JOB_OUTPUTS, JOB_RUNTIME, JOBS, MESSAGES, OPEN_APPROVALS, RECURRENCES, REQUEST_EVENTS,
    TOOL_CALLS, TURNS,
};
use crate::db::redb::{StorageError, TxRead};
use crate::db::redb::{indexes, rows, state};
use ::redb::{Database, ReadOnlyTable, ReadTransaction, ReadableTable};
use std::collections::BTreeSet;

pub(crate) fn read_mutable_conversation_turn_page(
    database: &Database,
    conversation: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Option<MutableConversationPage>, StorageError> {
    let rx = read(database)?;
    if read_conversation_row(&rx, conversation)?.is_none() {
        return Ok(None);
    }
    if let Some(before) = before {
        if rx
            .open_table(TURNS)?
            .get((conversation.get(), before.get()))?
            .is_none()
        {
            return Ok(Some(MutableConversationPage {
                turns: Vec::new(),
                has_more: false,
            }));
        }
        let valid = mutable_job_record_in(&rx, before)?.is_some_and(|row| {
            row.job.parent_id == conversation
                && row.job.phase != crate::db::entities::MutableJobPhase::Unsubmitted
        });
        if !valid {
            return Ok(Some(MutableConversationPage {
                turns: Vec::new(),
                has_more: false,
            }));
        }
    }
    let bounds = (
        Bound::Included((conversation.get(), 0)),
        before.map_or(Bound::Included((conversation.get(), u128::MAX)), |id| {
            Bound::Excluded((conversation.get(), id.get()))
        }),
    );
    let turns = rx.open_table(TURNS)?;
    let mut rows = Vec::new();
    for entry in turns
        .range(bounds)?
        .rev()
        .take(limit.saturating_add(1).min(MAX_PAGE + 1))
    {
        let (key, _) = entry?;
        let details = mutable_job_details_in(&rx, JobId::new(key.value().1), None, false)?
            .ok_or_else(|| StorageError::corrupted("turn projection has no source Job"))?;
        if details.record.job.parent_id != conversation
            || details.record.job.phase == crate::db::entities::MutableJobPhase::Unsubmitted
        {
            return Err(StorageError::corrupted(
                "turn projection disagrees with source Job",
            ));
        }
        let id = details.record.job.id;
        let mut outputs = Vec::new();
        let mut pieces = super::super::observations::PieceReader::default();
        for entry in rx
            .open_table(JOB_OUTPUTS)?
            .range((id.get(), 0)..=(id.get(), u32::MAX))?
            .take(TURN_PAGE_OUTPUTS)
        {
            let (key, bytes) = entry?;
            let mut output = decode_output(key.value(), bytes.value())?;
            if let Some(result) = details
                .result
                .as_ref()
                .filter(|result| result.id == output.id)
            {
                output = result.clone();
            } else {
                pieces.project(&rx, &mut output)?;
                super::super::observations::project_answer(&rx, id, &mut output)?;
            }
            outputs.push(output);
        }
        let outputs_truncated = outputs.len() == TURN_PAGE_OUTPUTS
            && outputs
                .last()
                .is_some_and(|output| output.kind != OutputKind::Result);
        if outputs_truncated && let Some(result) = &details.result {
            outputs.push(result.clone());
        }
        let evidence = if details
            .record
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome.kind == OutcomeKind::Unknown)
        {
            tool_evidence(&rx, id, None, TURN_PAGE_OUTPUTS)?
        } else {
            Vec::new()
        };
        rows.push(MutableConversationTurn {
            compaction: None,
            planning_target: project_planning_target(&rx, &details.record.job)?,
            child_results: child_results(&rx, &details.record.job)?,
            child_notice: child_notice(&rx, &details.record.job)?,
            details,
            outputs,
            outputs_truncated,
            evidence,
        });
    }
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    project_turn_compactions(&rx, conversation, &mut rows)?;
    Ok(Some(MutableConversationPage {
        turns: rows,
        has_more,
    }))
}

fn last_shadow_prediction(
    rx: &ReadTransaction,
    conversation: JobId,
) -> Result<Option<crate::db::entities::ContextShadowPrediction>, StorageError> {
    use crate::db::entities::{
        ContextShadowPrediction, DecisionAnswer, DecisionOutcome, DecisionResult,
    };
    let Some(id) = CompactionObservation::Shadow.latest(rx, conversation)? else {
        return Ok(None);
    };
    let job = mutable_job_in(rx, id)?
        .filter(|job| job.parent_id == conversation)
        .ok_or_else(|| StorageError::corrupted("shadow observation has no prediction Job"))?;
    let outputs = rx.open_table(JOB_OUTPUTS)?;
    let outcome = read_state(rx, id)?.outcome.map(|outcome| outcome.kind);
    let mut projection = ContextShadowPrediction {
        job: id,
        state: summary_job_state_label(&job, outcome),
        selected: None,
        probability: None,
        confidence: None,
    };
    if outcome == Some(OutcomeKind::Completed)
        && let Some((key, row)) = outputs
            .range((id.get(), 0)..=(id.get(), u32::MAX))?
            .next_back()
            .transpose()?
    {
        let output = decode_output(key.value(), row.value())?;
        if let Some(result) = output
            .value
            .and_then(|mut value| value.get_mut("decision").map(std::mem::take))
        {
            let result = serde_json::from_value::<DecisionResult>(result).map_err(|error| {
                StorageError::corrupted(format!("invalid shadow prediction: {error}"))
            })?;
            if let DecisionOutcome::Answer {
                answer:
                    DecisionAnswer::Choice {
                        selected,
                        distribution,
                        confidence,
                    },
            } = result.outcome
            {
                projection.selected = Some(selected);
                projection.probability =
                    distribution.and_then(|values| values.get("prepare").copied());
                projection.confidence = confidence.map(|value| value.value);
            }
        }
    }
    Ok(Some(projection))
}

fn summary_trigger(priority: JobQueuePriority) -> CompactionTrigger {
    match priority {
        JobQueuePriority::Foreground => CompactionTrigger::Manual,
        JobQueuePriority::Automatic => CompactionTrigger::RuleBased,
        JobQueuePriority::Speculative => CompactionTrigger::Predictive,
    }
}

fn project_turn_compactions(
    rx: &ReadTransaction,
    conversation: JobId,
    turns: &mut [MutableConversationTurn],
) -> Result<(), StorageError> {
    let events = rx.open_table(REQUEST_EVENTS)?;
    let index = rx.open_table(JOB_OBSERVATIONS)?;
    for turn in turns {
        let job = &turn.details.record.job;
        if index
            .get(CompactionObservation::Transition.key(conversation, job.id))?
            .is_none()
        {
            continue;
        }
        let adoption = confirmed_adoption(&events, job)?;
        let summary = mutable_job_in(rx, adoption.producer)?
            .filter(|job| job.parent_id == conversation && job.summary_source.is_some())
            .ok_or_else(|| {
                StorageError::corrupted("adopted summary has no producer in the conversation")
            })?;
        turn.compaction = Some((adoption, summary_trigger(summary.input.priority)));
    }
    Ok(())
}

fn confirmed_adoption(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    job: &MutableJob,
) -> Result<SummaryAdoption, StorageError> {
    let invalid = || StorageError::corrupted("compaction observation has no confirmed adoption");
    let MutableContextSelection::AdoptedSummary { producer, .. } = job.context_selection else {
        return Err(invalid());
    };
    let sent_at = first_request_sent_at(events, job.id)?.ok_or_else(invalid)?;
    Ok(SummaryAdoption {
        turn: job.id,
        producer,
        sent_at,
        check: None,
    })
}

fn indexed_adoption(
    rx: &ReadTransaction,
    kind: CompactionObservation,
    owner: JobId,
) -> Result<Option<SummaryAdoption>, StorageError> {
    let Some(turn) = kind.latest(rx, owner)? else {
        return Ok(None);
    };
    let job = mutable_job_in(rx, turn)?
        .ok_or_else(|| StorageError::corrupted("compaction observation has no Turn"))?;
    let mut adoption = confirmed_adoption(&rx.open_table(REQUEST_EVENTS)?, &job)?;
    let outputs = rx.open_table(JOB_OUTPUTS)?;
    // Adoption evidence precedes request output, and a rejection may precede it.
    for seq in 1..=2 {
        let key = (turn.get(), seq);
        let Some(row) = outputs.get(key)? else {
            break;
        };
        if rows::output_kind(row.value())? != OutputKind::Evaluation {
            break;
        }
        let output = decode_output(key, row.value())?;
        if output.code.as_deref() == Some(SummaryAdoptionCheck::CODE) {
            let value = output
                .value
                .ok_or_else(|| StorageError::corrupted("missing summary adoption check"))?;
            adoption.check = Some(serde_json::from_value(value).map_err(|error| {
                StorageError::corrupted(format!("invalid summary adoption check: {error}"))
            })?);
            break;
        }
    }
    Ok(Some(adoption))
}

fn indexed_rejection(
    rx: &ReadTransaction,
    producer: JobId,
) -> Result<Option<(JobId, crate::db::entities::SummaryRejection)>, StorageError> {
    let Some(turn) = CompactionObservation::Rejection.latest(rx, producer)? else {
        return Ok(None);
    };
    let outputs = rx.open_table(JOB_OUTPUTS)?;
    let key = (turn.get(), 1);
    let invalid = || StorageError::corrupted("compaction observation has no rejection output");
    let row = outputs.get(key)?.ok_or_else(invalid)?;
    let rejection = summary_rejection(&decode_output(key, row.value())?)?
        .filter(|rejection| rejection.producer == producer)
        .ok_or_else(invalid)?;
    Ok(Some((turn, rejection)))
}

fn summary_job_state_label(job: &MutableJob, outcome: Option<OutcomeKind>) -> &'static str {
    match outcome {
        None => match job.phase {
            MutableJobPhase::Unsubmitted | MutableJobPhase::Queued => "queued",
            MutableJobPhase::Executing => "preparing",
        },
        Some(OutcomeKind::Completed) => "completed",
        Some(OutcomeKind::Failed) => "failed",
        Some(OutcomeKind::Cancelled) => "cancelled",
        Some(OutcomeKind::Unknown) => "unknown",
    }
}

fn summary_request_window(job: &MutableJob) -> u32 {
    match &job.frozen {
        Some(MutableFrozenConfiguration::Generative(config)) => {
            config.llm.config.context_window.unwrap_or(0)
        }
        Some(MutableFrozenConfiguration::Decision(_)) | None => 0,
    }
}

fn child_notice(
    rx: &ReadTransaction,
    job: &crate::db::entities::MutableJob,
) -> Result<Option<ChildNotice>, StorageError> {
    let Some(call) = job.child_notice else {
        return Ok(None);
    };
    let Actor::Agent { conversation } = job.submitted_by else {
        return Err(StorageError::corrupted(
            "child notice turn has non-Agent author",
        ));
    };
    let calls = rx.open_table(TOOL_CALLS)?;
    let record = calls
        .get(rows::tool_call_key(call))?
        .ok_or_else(|| StorageError::corrupted("child notice tool call missing"))?;
    let evidence = rows::decode_tool_evidence(call, record.value())?;
    let kind = crate::db::redb::job_tree::pending_child_notice_kind(&evidence)?;
    let title = conversation_title(
        rx,
        conversation,
        &state::require(rx, conversation)?.lifecycle,
    )?;
    let (envelope, _) = job
        .input
        .text()
        .split_once("\n\n")
        .ok_or_else(|| StorageError::corrupted("child notice turn missing body separator"))?;
    Ok(Some(ChildNotice {
        conversation,
        title,
        kind,
        text_start_utf16: (envelope.encode_utf16().count() + 2) as u32,
    }))
}

struct Utf16Cursor<'a> {
    text: &'a str,
    byte_pos: usize,
    utf16_pos: usize,
}

impl<'a> Utf16Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            byte_pos: 0,
            utf16_pos: 0,
        }
    }

    fn at(&mut self, target_byte: usize) -> u32 {
        if target_byte < self.byte_pos {
            self.byte_pos = 0;
            self.utf16_pos = 0;
        }
        if target_byte > self.byte_pos {
            self.utf16_pos += self.text[self.byte_pos..target_byte].encode_utf16().count();
            self.byte_pos = target_byte;
        }
        u32::try_from(self.utf16_pos).unwrap_or(u32::MAX)
    }
}

fn child_results(
    rx: &ReadTransaction,
    job: &crate::db::entities::MutableJob,
) -> Result<Vec<ChildResultReport>, StorageError> {
    if job.child_results.is_empty() {
        return Ok(Vec::new());
    }
    let mut cursor = Utf16Cursor::new(job.input.text());
    let mut results = Vec::with_capacity(job.child_results.len());
    for result in &job.child_results {
        let title = conversation_title(
            rx,
            result.child,
            &state::require(rx, result.child)?.lifecycle,
        )?;
        results.push(ChildResultReport {
            conversation: result.child,
            title,
            state: result.outcome,
            answer_start_utf16: cursor.at(result.answer_start as usize),
            answer_end_utf16: cursor.at(result.answer_end as usize),
        });
    }
    Ok(results)
}

fn conversation_job_state(
    rx: &ReadTransaction,
    runtime: &state::JobRuntime,
    tip: Option<JobId>,
) -> Result<&'static str, StorageError> {
    if let Some(outcome) = &runtime.state.outcome {
        return Ok(outcome_label(outcome.kind));
    }
    let conversation = runtime.state.job_id;
    for entry in rx.open_table(OPEN_APPROVALS)?.range(
        (conversation.get(), 0, 0, 0)..=(conversation.get(), u128::MAX, u32::MAX, u32::MAX),
    )? {
        let (_, state) = entry?;
        if state.value() == 0 {
            return Ok("waiting_for_user");
        }
    }
    let active = active_job_in(rx, conversation)?;
    let turn = active
        .as_ref()
        .map(|job| job.id)
        .or(tip)
        .map(|id| state::require(rx, id))
        .transpose()?;
    let runtime = turn.as_ref().unwrap_or(runtime);
    Ok(match &runtime.state.outcome {
        Some(outcome) => outcome_label(outcome.kind),
        None if active.is_some_and(|job| job.phase == MutableJobPhase::Executing) => "running",
        None if runtime
            .pending
            .is_some_and(|(dependencies, _)| dependencies > 0) =>
        {
            "waiting"
        }
        None => "queued",
    })
}

fn outcome_label(kind: OutcomeKind) -> &'static str {
    match kind {
        OutcomeKind::Completed => "completed",
        OutcomeKind::Failed => "failed",
        OutcomeKind::Cancelled => "cancelled",
        OutcomeKind::Unknown => "unknown",
    }
}

fn has_visible_child(rx: &ReadTransaction, conversation: JobId) -> Result<bool, StorageError> {
    for entry in rx
        .open_table(CHILD_GROUPS)?
        .range((conversation.get(), 0)..=(conversation.get(), u128::MAX))?
    {
        let child = JobId::new(entry?.0.value().1);
        if let Some(row) = read_conversation_row(rx, child)?
            && matches!(row.origin, Origin::User | Origin::Agent { .. })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn conversation_title(
    rx: &ReadTransaction,
    conversation: JobId,
    metadata: &JobLifecycle,
) -> Result<String, StorageError> {
    Ok(match &metadata.title {
        Some(title) => title.clone(),
        None => match turn_first(&rx.open_table(TURNS)?, conversation)? {
            Some(first) => first_entry_text(rx, first)?,
            None => String::new(),
        },
    })
}

pub(crate) fn conversation_summary(
    rx: &ReadTransaction,
    row: &JobSpec,
    tip: Option<JobId>,
) -> Result<ConversationEntry, StorageError> {
    let conversation = row.id;
    let runtime = state::require(rx, conversation)?;
    let metadata = &runtime.lifecycle;
    let title = conversation_title(rx, conversation, metadata)?;
    let on_hold = metadata.on_hold.map(|code| {
        if code == super::job_tree::HELD_BY_AGENT {
            Actor::Agent {
                conversation: row.parent_id.unwrap_or(conversation),
            }
        } else {
            Actor::User
        }
    });
    let outcome = runtime.state.outcome.as_ref().map(|outcome| outcome.kind);
    let (tip_outcome, tip_created_at) = match tip {
        Some(tip) => {
            let record = mutable_job_record_in(rx, tip)?
                .ok_or_else(|| StorageError::corrupted("missing tip"))?;
            (
                record.outcome.map(|outcome| outcome.kind),
                record.job.created_at,
            )
        }
        None => (outcome, row.created_at),
    };
    let job_state =
        if outcome == Some(OutcomeKind::Cancelled) && tip_outcome == Some(OutcomeKind::Unknown) {
            outcome_label(OutcomeKind::Unknown)
        } else {
            conversation_job_state(rx, &runtime, tip)?
        };
    Ok(ConversationEntry {
        search_match: None,
        root_job: conversation,
        tip_job: tip.unwrap_or(conversation),
        agent: row.agent,
        project: row.project,
        title,
        state: if outcome.is_some() {
            "settled"
        } else if metadata.closing.is_some() {
            "closing"
        } else {
            "open"
        }
        .to_owned(),
        on_hold,
        tip_settlement_state: tip_outcome.map_or("unsettled", outcome_label).to_owned(),
        tip_created_at,
        job_state: job_state.to_owned(),
        has_children: has_visible_child(rx, conversation)?,
    })
}

pub(crate) fn conversation_tip(
    rx: &ReadTransaction,
    row: &JobSpec,
) -> Result<Option<JobId>, StorageError> {
    if row.is_chunk_group() {
        return Ok(None);
    }
    turn_head(rx, row.id)?
        .map(Some)
        .ok_or_else(|| StorageError::corrupted(format!("{} has no tip", row.id)))
}

pub(crate) fn read_conversation_children(
    database: &Database,
    parent: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Option<Vec<ChildConversationEntry>>, StorageError> {
    let rx = read(database)?;
    if read_conversation_row(&rx, parent)?.is_none() {
        return Ok(None);
    }
    state::require(&rx, parent)?;
    let mut children = Vec::new();
    for entry in rx
        .open_table(CHILD_GROUPS)?
        .range((parent.get(), 0)..(parent.get(), before.map_or(u128::MAX, JobId::get)))?
        .rev()
        .take(limit.min(MAX_PAGE))
    {
        let child = JobId::new(entry?.0.value().1);
        let row = read_conversation_row(&rx, child)?
            .ok_or_else(|| StorageError::corrupted("child conversation missing"))?;
        let conversation = conversation_summary(&rx, &row, conversation_tip(&rx, &row)?)?;
        children.push(ChildConversationEntry {
            conversation,
            origin: row.origin,
            keep_open: row.keep_open,
            recurrence: rx
                .open_table(RECURRENCES)?
                .get(child.get())?
                .map(|bytes| Recurrence::decode(bytes.value()))
                .transpose()?,
        });
    }
    Ok(Some(children))
}

pub(crate) fn read_conversations(
    database: &Database,
    before: Option<JobId>,
    limit: usize,
    archived: bool,
    scope: ConversationSearchScope,
) -> Result<ConversationsPage, StorageError> {
    conversation_page(database, before, limit, &[], archived, scope)
}

pub(crate) fn read_conversation_search(
    database: &Database,
    terms: &[String],
    before: Option<JobId>,
    limit: usize,
    scope: ConversationSearchScope,
) -> Result<ConversationsPage, StorageError> {
    conversation_page(database, before, limit, terms, false, scope)
}

fn conversation_page(
    database: &Database,
    before: Option<JobId>,
    limit: usize,
    terms: &[String],
    archived: bool,
    scope: ConversationSearchScope,
) -> Result<ConversationsPage, StorageError> {
    let rx = read(database)?;
    let groups = rx.open_table(CONVERSATIONS)?;
    let tables = if terms.is_empty() {
        None
    } else {
        Some(SearchTables::open(&rx)?)
    };
    let term_specs: Vec<(&str, u64)> = terms
        .iter()
        .map(|term| {
            let chars = term.chars().take(3).collect::<Vec<_>>();
            (term.as_str(), indexes::search_gram(&chars))
        })
        .collect();
    let bounded = archived || tables.is_some() || scope != ConversationSearchScope::All;
    let limit = limit.clamp(1, 100);
    let mut conversations = Vec::new();
    let mut last = None;
    let mut last_examined = None;
    let mut has_more = false;
    let mut items = groups
        .range(..before.map_or(u128::MAX, JobId::get))?
        .rev()
        .enumerate()
        .peekable();
    while let Some((examined, item)) = items.next() {
        if bounded && examined == 5_000 {
            has_more = true;
            last = last_examined;
            break;
        }
        let (key, bytes) = item?;
        let conversation = JobId::new(key.value());
        last_examined = Some(conversation);
        let row = JobSpec::decode_at(key.value(), bytes.value())?;
        if !indexes::searchable_conversation(&row) {
            continue;
        }
        let in_scope = match scope {
            ConversationSearchScope::All => true,
            ConversationSearchScope::Conversations => row.project.is_none(),
            ConversationSearchScope::Project(project) => row.project == Some(project),
        };
        if !in_scope {
            continue;
        }
        let metadata = read_job_lifecycle(&rx, conversation)?;
        if metadata.hidden_at.is_some() != archived {
            continue;
        }
        let Some(tip) = turn_head(&rx, conversation)? else {
            continue;
        };
        let search_match = if let Some(tables) = &tables {
            let custom_title_lower = metadata.title.as_deref().map(str::to_lowercase);
            let Some(search_match) = conversation_matches(
                tables,
                conversation,
                custom_title_lower.as_deref(),
                &term_specs,
            )?
            else {
                continue;
            };
            search_match
        } else {
            None
        };
        if conversations.len() == limit {
            has_more = true;
            break;
        }
        last = Some(conversation);
        let mut summary = conversation_summary(&rx, &row, Some(tip))?;
        summary.search_match = search_match;
        conversations.push(summary);
        if bounded && conversations.len() == limit {
            has_more = items.peek().is_some();
            break;
        }
    }
    Ok(ConversationsPage {
        conversations,
        next_before: last.filter(|_| has_more),
        has_more,
    })
}

struct SearchTables {
    index: ReadOnlyTable<crate::db::redb::schema::ConversationSearchKey, ()>,
    outputs: ReadOnlyTable<(u128, u32), &'static [u8]>,
    attachments: ReadOnlyTable<u128, &'static [u8]>,
    jobs: ReadOnlyTable<u128, &'static [u8]>,
    states: ReadOnlyTable<u128, &'static [u8]>,
    events: ReadOnlyTable<(u128, u32, u32), &'static [u8]>,
    messages: ReadOnlyTable<&'static [u8], &'static [u8]>,
}

impl SearchTables {
    fn open(rx: &ReadTransaction) -> Result<Self, StorageError> {
        Ok(Self {
            index: rx.open_table(CONVERSATION_SEARCH)?,
            outputs: rx.open_table(JOB_OUTPUTS)?,
            attachments: rx.open_table(ATTACHMENTS)?,
            jobs: rx.open_table(JOBS)?,
            states: rx.open_table(JOB_RUNTIME)?,
            events: rx.open_table(REQUEST_EVENTS)?,
            messages: rx.open_table(MESSAGES)?,
        })
    }
}

fn match_excerpt_lower(text: &str, lower: &str, term: &str) -> Option<String> {
    let offset = lower.find(term)?;
    // Lowercasing can expand a source character. Translate the match back
    // to the original text before selecting a window for display.
    let mut folded_bytes = 0;
    let (start, _) = text.char_indices().find(|(_, ch)| {
        folded_bytes += ch.to_lowercase().map(char::len_utf8).sum::<usize>();
        folded_bytes > offset
    })?;
    let clean = text.split_whitespace().collect::<Vec<_>>().join(" ");
    const MAX: usize = 140;
    let length = clean.chars().count();
    if length <= MAX {
        return Some(clean);
    }
    let prefix = &text[..start];
    let mut position = 0usize;
    let mut words = 0usize;
    for word in prefix.split_whitespace() {
        if words > 0 {
            position += 1;
        }
        position += word.chars().count();
        words += 1;
    }
    if words > 0 && prefix.chars().last().is_some_and(char::is_whitespace) {
        position += 1;
    }
    let left = position.saturating_sub(MAX / 2).min(length - (MAX - 2));
    let mut excerpt = String::new();
    if left > 0 {
        excerpt.push('…');
    }
    excerpt.extend(clean.chars().skip(left).take(MAX - 2));
    if left + MAX - 2 < length {
        excerpt.push('…');
    }
    Some(excerpt)
}

struct CachedSearchTurn {
    id: JobId,
    is_generative: bool,
    input_text: String,
    input_lower: String,
    outputs: Option<Vec<(String, String)>>,
}

impl CachedSearchTurn {
    fn load(tables: &SearchTables, conversation: JobId, turn: u128) -> Result<Self, StorageError> {
        let bytes = tables
            .jobs
            .get(turn)?
            .ok_or_else(|| StorageError::corrupted("search turn missing"))?;
        let job = crate::db::redb::jobs::decode_mutable_job(turn, bytes.value())?;
        if job.parent_id != conversation || job.phase == MutableJobPhase::Unsubmitted {
            return Err(StorageError::corrupted(
                "search turn has invalid conversation",
            ));
        }
        let is_generative = job.summary_source.is_none()
            && matches!(
                job.input.content,
                crate::db::entities::MutableJobContent::Generative { .. }
            );
        let input_text = indexes::search_input_text(&tables.attachments, &job.input)?;
        let input_lower = input_text.to_lowercase();
        Ok(Self {
            id: job.id,
            is_generative,
            input_text,
            input_lower,
            outputs: None,
        })
    }

    fn outputs(&mut self, tables: &SearchTables) -> Result<&[(String, String)], StorageError> {
        if self.outputs.is_none() {
            let turn = self.id.get();
            let state = tables
                .states
                .get(turn)?
                .ok_or_else(|| StorageError::corrupted("search turn state missing"))?;
            let completed = state::decode_state(turn, state.value())?
                .outcome
                .is_some_and(|outcome| outcome.kind == OutcomeKind::Completed);
            let mut texts = Vec::new();
            for output in tables.outputs.range((turn, 0)..=(turn, u32::MAX))? {
                let (key, bytes) = output?;
                if rows::output_kind(bytes.value())? != OutputKind::Result {
                    continue;
                }
                let output = rows::decode_output(key.value(), bytes.value())?;
                let answer = super::super::observations::answer_text_for_turn(
                    &tables.events,
                    &tables.messages,
                    self.id,
                    &output,
                    self.is_generative,
                    true,
                    completed,
                )?;
                if let Some(text) = answer
                    .or_else(|| indexes::search_output_text(&output, completed).map(str::to_owned))
                {
                    let lower = text.to_lowercase();
                    texts.push((text, lower));
                }
            }
            self.outputs = Some(texts);
        }
        Ok(self.outputs.as_deref().unwrap_or(&[]))
    }
}

fn conversation_matches(
    tables: &SearchTables,
    conversation: JobId,
    custom_title_lower: Option<&str>,
    terms: &[(&str, u64)],
) -> Result<Option<Option<ConversationSearchMatch>>, StorageError> {
    // Probe index existence for every non-title term before decoding any turns.
    for &(term, gram) in terms {
        if custom_title_lower.is_some_and(|title| title.contains(term)) {
            continue;
        }
        if tables
            .index
            .range((conversation.get(), gram, 0)..=(conversation.get(), gram, u128::MAX))?
            .next()
            .transpose()?
            .is_none()
        {
            return Ok(None);
        }
    }
    let mut cache: std::collections::HashMap<u128, CachedSearchTurn> =
        std::collections::HashMap::new();
    let mut search_match = None;
    for &(term, gram) in terms {
        let in_title = custom_title_lower.is_some_and(|title| title.contains(term));
        if in_title && search_match.is_some() {
            continue;
        }
        let mut body_match = None;
        for candidate in tables
            .index
            .range((conversation.get(), gram, 0)..=(conversation.get(), gram, u128::MAX))?
        {
            let (_, _, turn) = candidate?.0.value();
            let cached = match cache.entry(turn) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(CachedSearchTurn::load(tables, conversation, turn)?)
                }
            };
            if let Some(snippet) =
                match_excerpt_lower(&cached.input_text, &cached.input_lower, term)
            {
                body_match = Some(ConversationSearchMatch {
                    turn: cached.id,
                    answer: false,
                    snippet,
                });
                break;
            }
            for (text, lower) in cached.outputs(tables)? {
                if let Some(snippet) = match_excerpt_lower(text, lower, term) {
                    body_match = Some(ConversationSearchMatch {
                        turn: cached.id,
                        answer: true,
                        snippet,
                    });
                    break;
                }
            }
            if body_match.is_some() {
                break;
            }
        }
        if !in_title && body_match.is_none() {
            return Ok(None);
        }
        search_match = search_match.or(body_match);
    }
    Ok(Some(search_match))
}

const TURN_PAGE_OUTPUTS: usize = 1000;

pub(crate) fn read_conversation_limits(
    database: &Database,
    conversation: JobId,
) -> Result<Option<(JobLimits, u8)>, StorageError> {
    conversation_limits(&read(database)?, conversation)
}

pub(in crate::db::redb) fn conversation_limits(
    tx: &impl TxRead,
    conversation: JobId,
) -> Result<Option<(JobLimits, u8)>, StorageError> {
    let mut current = conversation;
    let mut limits = JobLimits::CEILING;
    for depth in 0..=crate::db::entities::MAX_JOB_DEPTH {
        let Some(row) = read_conversation_row(tx, current)? else {
            return Ok(None);
        };
        let own = state::require(tx, current)?.lifecycle.limits;
        if let Some(own) = own {
            limits = limits.intersect(own);
        }
        match row.parent_id {
            Some(parent) => current = parent,
            None => return Ok(Some((limits.intersect(own.unwrap_or_default()), depth))),
        }
    }
    Err(StorageError::corrupted(
        "conversation ancestry exceeds the hard depth limit",
    ))
}

fn mutable_context_usage(
    tx: &impl TxRead,
    conversation: JobId,
    tip: Option<JobId>,
) -> Result<(Option<SentContextUsage>, u32), StorageError> {
    let mut cursor = tip;
    let mut seen = BTreeSet::new();
    let mut latest: Option<SentContextUsage> = None;
    while let Some(turn) = cursor {
        if !seen.insert(turn) {
            return Err(StorageError::corrupted("context ancestry cycle"));
        }
        if seen.len() > 4096 {
            break;
        }
        let Some(job) = crate::db::redb::jobs::mutable_job_in(tx, turn)? else {
            return Err(StorageError::corrupted("context turn missing"));
        };
        if job.parent_id != conversation || job.phase == MutableJobPhase::Unsubmitted {
            return Err(StorageError::corrupted("invalid context turn relationship"));
        }
        cursor = job.previous;
        if matches!(job.input.content, MutableJobContent::Generative { .. })
            && let Some(usage) = sent_context_usage(tx, turn)?
        {
            if let Some(recent) = &latest {
                let growth = recent.tokens.saturating_sub(usage.tokens);
                return Ok((latest, u32::try_from(growth).unwrap_or(u32::MAX)));
            }
            latest = Some(usage);
        }
    }
    Ok((latest, 0))
}

pub(in crate::db::redb) fn foreground_context(
    tx: &impl TxRead,
    mut tip: Option<JobId>,
) -> Result<Option<FrozenExecutionConfig>, StorageError> {
    let mut conversation = None;
    for _ in 0..4096 {
        let Some(id) = tip else {
            return Ok(None);
        };
        let job = mutable_job_in(tx, id)?
            .ok_or_else(|| StorageError::corrupted("context turn missing"))?;
        if conversation.is_some_and(|parent| job.parent_id != parent)
            || job.phase == MutableJobPhase::Unsubmitted
        {
            return Err(StorageError::corrupted("invalid context turn relationship"));
        }
        conversation = Some(job.parent_id);
        if let Some(MutableFrozenConfiguration::Generative(configuration)) = job.frozen
            && matches!(job.input.content, MutableJobContent::Generative { .. })
        {
            return Ok(Some(configuration));
        }
        tip = job.previous;
    }
    if tip.is_none() {
        Ok(None)
    } else {
        Err(StorageError {
            kind: crate::db::redb::StorageErrorKind::Other,
            os_error: None,
            detail: "context ancestry exceeds the foreground lookup limit".to_owned(),
        })
    }
}

pub(crate) fn read_context_state(
    database: &Database,
    conversation: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Option<ContextState>, StorageError> {
    let rx = read(database)?;
    let Some(owner) = read_conversation_row(&rx, conversation)? else {
        return Ok(None);
    };
    let tip = turn_head(&rx, conversation)?;
    let active = foreground_context(&rx, tip)?;
    let resolved = conversation_compaction_policy(&rx, &owner, active.as_ref())?;
    let predictor = resolved
        .prediction
        .as_ref()
        .ok()
        .map(|frozen| frozen.profile_ref().id);
    let predictor_model = resolved
        .prediction
        .as_ref()
        .ok()
        .map(|frozen| frozen.model_ref().id);
    let prediction_unavailable = resolved.prediction.err();
    let (usage, growth) = mutable_context_usage(&rx, conversation, tip)?;
    let limit = limit.clamp(1, 100);
    let mut summaries = Vec::new();
    let model = active.map(|frozen| frozen.llm);
    let jobs = rx.open_table(JOBS)?;
    let children = rx.open_table(CHILDREN)?;
    let mut entries = children
        .range((conversation.get(), 0)..(conversation.get(), before.map_or(u128::MAX, JobId::get)))?
        .rev();
    let mut last_scanned = None;
    let mut scanned = 0;
    let next_before = loop {
        if scanned == MAX_PAGE {
            break last_scanned;
        }
        let Some(entry) = entries.next() else {
            break None;
        };
        let child_id = JobId::new(entry?.0.value().1);
        if summaries.len() == limit {
            break last_scanned;
        }
        scanned += 1;
        last_scanned = Some(child_id);
        let Some(bytes) = jobs.get(child_id.get())? else {
            continue;
        };
        let job = decode_mutable_job(child_id.get(), bytes.value())?;
        if let Some(source) = job.summary_source {
            summaries.push((job, source));
        }
    };
    let mut work = Vec::with_capacity(summaries.len());
    for (job, source) in summaries {
        let child_id = job.id;
        let state = read_state(&rx, child_id)?;
        let messages = rx.open_table(MESSAGES)?;
        let manifest_bytes = messages.get(source.as_bytes().as_slice())?.ok_or_else(|| {
            StorageError::corrupted(format!("summary manifest for {child_id} is missing"))
        })?;
        let manifest = serde_json::from_slice::<crate::db::entities::NativeSummaryManifest>(
            manifest_bytes.value(),
        )
        .map_err(|_| {
            StorageError::corrupted(format!("summary manifest for {child_id} is malformed"))
        })?;
        manifest.validate().map_err(StorageError::corrupted)?;
        let (Some(first_b), Some(last_b)) = (manifest.sources.first(), manifest.sources.last())
        else {
            continue;
        };
        let prediction = CompactionObservation::Prediction.latest(&rx, child_id)?;
        let trigger = summary_trigger(job.input.priority);
        let last_adoption = indexed_adoption(&rx, CompactionObservation::Adoption, child_id)?;
        let mut chain = None;
        let mut chunks = Vec::new();
        let mut reserved_tokens = summary_request_window(&job);
        for chunk in summary_chunk_jobs(&rx, conversation, child_id)? {
            let chunk_job = mutable_job_in(&rx, chunk)?
                .ok_or_else(|| StorageError::corrupted("summary chunk is missing"))?;
            chain.get_or_insert(chunk_job.parent_id);
            reserved_tokens = reserved_tokens.saturating_add(summary_request_window(&chunk_job));
            let outcome = read_state(&rx, chunk)?.outcome.map(|outcome| outcome.kind);
            chunks.push(ContextChunkState {
                job: chunk,
                state: summary_job_state_label(&chunk_job, outcome),
            });
        }
        let stage = if chunks.is_empty() {
            ContextPreparationStage::Direct
        } else if job.phase == MutableJobPhase::Executing
            || chunks.iter().all(|chunk| chunk.state == "completed")
        {
            ContextPreparationStage::Merge
        } else {
            ContextPreparationStage::Chunk
        };
        let outcome = state.outcome.as_ref().map(|outcome| outcome.kind);
        let label = match outcome {
            Some(OutcomeKind::Completed) if last_adoption.is_some() => "adopted",
            Some(OutcomeKind::Completed) => {
                if let Some(tip) = tip
                    && verify_native_summary_in(&rx, conversation, tip, child_id, source)
                        .map_err(SummarySourceError::into_storage)?
                        .is_some()
                {
                    "completed"
                } else {
                    "stale"
                }
            }
            None if chunks.iter().any(|chunk| chunk.state != "queued") => "preparing",
            _ => summary_job_state_label(&job, outcome),
        };
        let failure = if matches!(label, "failed" | "cancelled" | "unknown") {
            rx.open_table(JOB_OUTPUTS)?
                .range((child_id.get(), 0)..=(child_id.get(), u32::MAX))?
                .next_back()
                .transpose()?
                .map(|(k, b)| decode_output(k.value(), b.value()))
                .transpose()?
                .and_then(|o| o.summary)
        } else {
            None
        };
        let summarizer = match &job.frozen {
            Some(crate::db::entities::MutableFrozenConfiguration::Generative(f)) => f.llm.model.id,
            _ => ConfigId::new(0),
        };
        let boundary =
            |b: &crate::db::entities::NativeSummaryBoundary| crate::db::entities::SourceBoundary {
                turn: b.job,
                input_through: u32::try_from(b.revision).unwrap_or(u32::MAX),
                output_through: b.output_through,
                content: b.content,
            };
        let reserved_requests = if trigger == CompactionTrigger::Predictive
            && job.input.priority == JobQueuePriority::Speculative
        {
            1 + u32::try_from(chunks.len()).unwrap_or(u32::MAX - 1)
        } else {
            reserved_tokens = 0;
            0
        };
        work.push(ContextWorkState {
            job: child_id,
            conversation,
            state: label,
            details: ContextWorkDetails::Summary {
                summarizer,
                failure,
                trigger,
                stage,
                chain,
                chunks,
                last_adoption,
                last_rejection: indexed_rejection(&rx, child_id)?,
                prediction,
                reserved_tokens,
                reserved_requests,
                source,
                first: boundary(first_b),
                through: boundary(last_b),
                turn_count: manifest.sources.len(),
            },
        });
    }
    Ok(Some(ContextState {
        steer_blocked_by: None,
        policy: resolved.policy,
        stored_override: resolved.stored_override,
        policy_source: resolved.policy_source,
        revision: resolved.revision,
        model,
        estimated_tokens: usage.as_ref().map(|usage| usage.tokens),
        estimate_method: usage.map_or("unavailable", |usage| usage.method),
        growth,
        predictor,
        predictor_model,
        prediction_unavailable,
        last_shadow_prediction: last_shadow_prediction(&rx, conversation)?,
        last_use: indexed_adoption(&rx, CompactionObservation::Transition, conversation)?,
        work,
        next_before,
    }))
}

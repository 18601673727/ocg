use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, OnceLock};

use super::rows::decode_request_event;
use super::{StorageError, TxRead, jobs, state};
use crate::db::entities::{
    AvailabilityObservation, AvailabilityStatRecord, DecisionTarget, MetricsRecord,
    ObservationCursor, ObservationFilter, ObservationPage, RequestEventRecord, RequestPayload,
    TokenAnnotation,
};
use crate::db::entities::{
    AvailabilityStatId, ContentDigest, JobId, JobOutputRecord, JobQueuePriority, LlmTarget,
    Measurements, MetricsId, MutableContextSelection, MutableJob, MutableJobContent, OutcomeKind,
    OutcomeRecord, OutputKind, ProviderRequestRecord, ProviderResponse, ProviderResponsesPage,
    RequestNumber, SummaryRejection, Timestamp,
};
use crate::db::redb::reads::read;
use crate::db::redb::rows::ConfigRow;
use crate::db::redb::schema::{
    CONFIGS, CONVERSATIONS, JOB_OBSERVATIONS, JOB_OUTPUTS, JOB_RUNTIME, JOBS, JobObservationKey,
    MAX_PAGE, MESSAGES, REQUEST_EVENTS, REQUEST_TIMELINE, RequestTimelineKey, SUBMISSIONS,
};
use ::redb::{Database, ReadTransaction, ReadableTable};
use serde_json::{Value, value::RawValue};

#[derive(Clone)]
enum ObservationTarget {
    Llm(Box<LlmTarget>),
    Decision(DecisionTarget),
}

fn frozen_observation_target(
    rx: &ReadTransaction,
    job: JobId,
) -> Result<Option<ObservationTarget>, StorageError> {
    use crate::db::entities::MutableFrozenConfiguration;
    let jobs = rx.open_table(JOBS)?;
    let Some(bytes) = jobs.get(job.get())? else {
        return Ok(None);
    };
    let row = jobs::decode_mutable_job(job.get(), bytes.value())?;
    match row.frozen {
        Some(MutableFrozenConfiguration::Generative(frozen)) => {
            Ok(Some(ObservationTarget::Llm(Box::new(LlmTarget {
                llm_profile: frozen.llm.model.id.into(),
                frozen: frozen.llm,
            }))))
        }
        Some(MutableFrozenConfiguration::Decision(frozen)) => {
            let provider = frozen.connection_ref;
            let provider_name = rx
                .open_table(CONFIGS)?
                .get(provider.id.get())?
                .map(|bytes| ConfigRow::decode_at(provider.id.get(), bytes.value()))
                .transpose()?
                .map(|row| row.name)
                .unwrap_or_else(|| provider.id.to_string());
            Ok(Some(ObservationTarget::Decision(DecisionTarget {
                provider,
                model: frozen.model_ref,
                model_name: frozen.model.model,
                provider_name,
            })))
        }
        None => Ok(None),
    }
}

fn event_at_key(
    table: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    job: JobId,
    request: RequestNumber,
    seq: u32,
) -> Result<Option<RequestEventRecord>, StorageError> {
    table
        .get((job.get(), request.get(), seq))?
        .map(|bytes| decode_request_event(job, request, seq, bytes.value()))
        .transpose()
}

fn paired(measurement: &RequestEventRecord, token: &RequestEventRecord) -> bool {
    matches!(measurement.payload, RequestPayload::Measurement { .. })
        && matches!(token.payload, RequestPayload::Token { .. })
        && measurement.request == token.request
        && measurement.seq.checked_add(1) == Some(token.seq)
        && measurement.observed_at == token.observed_at
        && measurement.recorded_at == token.recorded_at
}

fn observation_kind(
    table: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    event: &RequestEventRecord,
) -> Result<Option<u8>, StorageError> {
    match event.payload {
        RequestPayload::Measurement { .. } => Ok(Some(1)),
        RequestPayload::Availability { .. } => Ok(Some(2)),
        RequestPayload::Token { .. } => {
            let previous = event
                .seq
                .checked_sub(1)
                .map(|seq| event_at_key(table, event.job_id, event.request, seq))
                .transpose()?
                .flatten();
            Ok((!previous
                .as_ref()
                .is_some_and(|previous| paired(previous, event)))
            .then_some(1))
        }
        RequestPayload::Sent { .. } | RequestPayload::Received { .. } => Ok(None),
    }
}

pub(super) fn request_observation_key(
    table: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    event: &RequestEventRecord,
) -> Result<Option<JobObservationKey>, StorageError> {
    Ok(observation_kind(table, event)?.map(|kind| (event.job_id.get(), kind, 0, event.id.get())))
}

fn metric_record_with_target(
    table: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    target: Option<&ObservationTarget>,
    event: &RequestEventRecord,
) -> Result<Option<MetricsRecord>, StorageError> {
    let (llm_target, decision_target) = match target {
        Some(ObservationTarget::Llm(llm)) => (Some(llm.as_ref()), None),
        Some(ObservationTarget::Decision(decision)) => (None, Some(decision)),
        None => (None, None),
    };
    let mut record = metric_record(table, llm_target, event)?;
    if let Some(record) = &mut record {
        record.decision_target = decision_target.cloned();
    }
    Ok(record)
}

pub(super) fn metric_record(
    table: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    target: Option<&LlmTarget>,
    event: &RequestEventRecord,
) -> Result<Option<MetricsRecord>, StorageError> {
    let (measurements, token) = match &event.payload {
        RequestPayload::Measurement { measurements } => {
            let next = event
                .seq
                .checked_add(1)
                .map(|seq| event_at_key(table, event.job_id, event.request, seq))
                .transpose()?
                .flatten();
            let token =
                next.filter(|next| paired(event, next))
                    .and_then(|next| match next.payload {
                        RequestPayload::Token {
                            eligibility,
                            finality,
                        } => Some(TokenAnnotation {
                            eligibility,
                            finality,
                        }),
                        RequestPayload::Measurement { .. }
                        | RequestPayload::Availability { .. }
                        | RequestPayload::Sent { .. }
                        | RequestPayload::Received { .. } => None,
                    });
            (measurements.clone(), token)
        }
        RequestPayload::Token {
            eligibility,
            finality,
        } => {
            if observation_kind(table, event)? != Some(1) {
                return Ok(None);
            }
            (
                Measurements::default(),
                Some(TokenAnnotation {
                    eligibility: *eligibility,
                    finality: *finality,
                }),
            )
        }
        RequestPayload::Availability { .. }
        | RequestPayload::Sent { .. }
        | RequestPayload::Received { .. } => return Ok(None),
    };
    Ok(Some(MetricsRecord {
        id: MetricsId::new(event.id.get()),
        job: event.job_id,
        request: event.request,
        target: target.cloned(),
        decision_target: None,
        observed_at: event.observed_at,
        measurements,
        token,
        recorded_at: event.recorded_at,
    }))
}

pub(super) use crate::db::entities::usage_sample_of;

fn availability_of(
    job: JobId,
    target: ObservationTarget,
    event: RequestEventRecord,
) -> Option<AvailabilityStatRecord> {
    let RequestPayload::Availability {
        status_code,
        finish_reason,
        raw_finish_reason,
        failure,
    } = event.payload
    else {
        return None;
    };
    let (target, decision_target) = match target {
        ObservationTarget::Llm(llm) => (Some(*llm), None),
        ObservationTarget::Decision(decision) => (None, Some(decision)),
    };
    Some(AvailabilityStatRecord {
        id: AvailabilityStatId::new(event.id.get()),
        job,
        request: event.request,
        target,
        decision_target,
        observed_at: event.observed_at,
        observation: AvailabilityObservation {
            status_code,
            finish_reason,
            raw_finish_reason,
            failure,
        },
        recorded_at: event.recorded_at,
    })
}

fn read_job_observations<T>(
    database: &Database,
    job: JobId,
    kind: u8,
    after: u128,
    limit: usize,
    mut build: impl FnMut(
        &redb::ReadOnlyTable<(u128, u32, u32), &'static [u8]>,
        Option<&ObservationTarget>,
        RequestEventRecord,
    ) -> Result<T, StorageError>,
) -> Result<Vec<T>, StorageError> {
    let rx = read(database)?;
    let target = frozen_observation_target(&rx, job)?;
    let events = rx.open_table(REQUEST_EVENTS)?;
    let index = rx.open_table(JOB_OBSERVATIONS)?;
    let mut records = Vec::new();
    for entry in index
        .range((
            Bound::Excluded((job.get(), kind, 0, after)),
            Bound::Included((job.get(), kind, 0, u128::MAX)),
        ))?
        .take(limit.min(MAX_PAGE))
    {
        let (_, position) = entry?;
        let (request, seq) = position.value();
        let request = RequestNumber::new(request)
            .ok_or_else(|| StorageError::corrupted("invalid observation request"))?;
        let event = event_at_key(&events, job, request, seq)?
            .ok_or_else(|| StorageError::corrupted("observation event missing"))?;
        records.push(build(&events, target.as_ref(), event)?);
    }
    Ok(records)
}

pub(crate) fn read_job_metrics(
    database: &Database,
    job: JobId,
    after: Option<MetricsId>,
    limit: usize,
) -> Result<Vec<MetricsRecord>, StorageError> {
    read_job_observations(
        database,
        job,
        1,
        after.map_or(0, MetricsId::get),
        limit,
        |events, target, event| {
            metric_record_with_target(events, target, &event)?
                .ok_or_else(|| StorageError::corrupted("invalid metrics index"))
        },
    )
}

pub(crate) fn read_job_availability(
    database: &Database,
    job: JobId,
    after: Option<AvailabilityStatId>,
    limit: usize,
) -> Result<Vec<AvailabilityStatRecord>, StorageError> {
    read_job_observations(
        database,
        job,
        2,
        after.map_or(0, AvailabilityStatId::get),
        limit,
        |_, target, event| {
            let target = target
                .cloned()
                .ok_or_else(|| StorageError::corrupted("invalid availability index"))?;
            availability_of(job, target, event)
                .ok_or_else(|| StorageError::corrupted("invalid availability index"))
        },
    )
}

fn cursor_key(cursor: &ObservationCursor) -> RequestTimelineKey {
    (
        cursor.observed_at.as_unix_micros(),
        cursor.job.get(),
        cursor.request.get(),
        cursor.seq,
    )
}

fn key_cursor((observed_at, job, request, seq): RequestTimelineKey) -> ObservationCursor {
    ObservationCursor {
        observed_at: Timestamp::from_unix_micros(observed_at),
        job: JobId::new(job),
        request: RequestNumber::new(request).unwrap_or(RequestNumber::FIRST),
        seq,
    }
}

fn walk_timeline(
    rx: &ReadTransaction,
    filter: &ObservationFilter,
    after: Option<&ObservationCursor>,
    max_scan: usize,
    mut visit: impl FnMut(RequestTimelineKey) -> Result<bool, StorageError>,
) -> Result<Option<RequestTimelineKey>, StorageError> {
    let table = rx.open_table(REQUEST_TIMELINE)?;
    let from_micros = filter.observed.from.as_unix_micros();
    let until_micros = filter.observed.until.as_unix_micros();
    let first = (from_micros, 0, 0, 0);
    let upper = after
        .map(cursor_key)
        .unwrap_or((until_micros, 0, 0, 0))
        .min((until_micros, 0, 0, 0));
    if from_micros >= until_micros || max_scan == 0 || upper <= first {
        return Ok(None);
    }

    let range = table.range((Bound::Included(first), Bound::Excluded(upper)))?;
    let mut examined = 0usize;
    for entry in range.rev() {
        let key = entry?.0.value();
        examined += 1;
        if !visit(key)? || examined >= max_scan {
            return Ok(Some(key));
        }
    }
    Ok(None)
}

fn target_matches(
    rx: &ReadTransaction,
    filter: &ObservationFilter,
    job: JobId,
    cache: &mut HashMap<JobId, Option<ObservationTarget>>,
) -> Result<Option<ObservationTarget>, StorageError> {
    let target = match cache.get(&job) {
        Some(target) => target.clone(),
        None => {
            let target = frozen_observation_target(rx, job)?;
            cache.insert(job, target.clone());
            target
        }
    };
    Ok(target.filter(|target| match target {
        ObservationTarget::Llm(target) => {
            filter
                .llm_profile
                .is_none_or(|profile| profile == target.llm_profile)
                && filter
                    .provider
                    .is_none_or(|provider| provider == target.frozen.provider.id)
                && filter
                    .model
                    .as_deref()
                    .is_none_or(|model| model == target.frozen.config.model)
        }
        ObservationTarget::Decision(decision) => {
            filter.llm_profile.is_none()
                && filter
                    .provider
                    .is_none_or(|provider| provider == decision.provider.id.into())
                && filter
                    .model
                    .as_deref()
                    .is_none_or(|model| model == decision.model_name)
        }
    }))
}

fn event_at_parts(
    rx: &ReadTransaction,
    job: u128,
    request: u32,
    seq: u32,
) -> Result<Option<RequestEventRecord>, StorageError> {
    let events = rx.open_table(REQUEST_EVENTS)?;
    let Some(bytes) = events.get((job, request, seq))? else {
        return Ok(None);
    };
    let request = RequestNumber::new(request)
        .ok_or_else(|| StorageError::corrupted("a stored request number is 0"))?;
    Ok(Some(decode_request_event(
        JobId::new(job),
        request,
        seq,
        bytes.value(),
    )?))
}

fn event_at_timeline(
    rx: &ReadTransaction,
    key: RequestTimelineKey,
) -> Result<Option<RequestEventRecord>, StorageError> {
    let (_, job, request, seq) = key;
    event_at_parts(rx, job, request, seq)
}

fn read_observation_page<T>(
    database: &Database,
    filter: &ObservationFilter,
    cursor: Option<ObservationCursor>,
    limit: usize,
    max_scan: usize,
    mut project: impl FnMut(
        &ReadTransaction,
        JobId,
        ObservationTarget,
        RequestEventRecord,
    ) -> Result<Option<T>, StorageError>,
) -> Result<ObservationPage<T>, StorageError> {
    let rx = read(database)?;
    let limit = limit.clamp(1, MAX_PAGE);
    let mut cache = HashMap::new();
    let mut records = Vec::new();
    let stopped = walk_timeline(&rx, filter, cursor.as_ref(), max_scan, |key| {
        let job = JobId::new(key.1);
        let Some(target) = target_matches(&rx, filter, job, &mut cache)? else {
            return Ok(true);
        };
        if let Some(event) = event_at_timeline(&rx, key)?
            && let Some(record) = project(&rx, job, target, event)?
        {
            records.push(record);
        }
        Ok(records.len() < limit)
    })?;
    Ok(ObservationPage {
        records,
        next: stopped.map(key_cursor),
    })
}

pub(crate) fn read_metrics(
    database: &Database,
    filter: &ObservationFilter,
    cursor: Option<ObservationCursor>,
    limit: usize,
    max_scan: usize,
) -> Result<ObservationPage<MetricsRecord>, StorageError> {
    read_observation_page(
        database,
        filter,
        cursor,
        limit,
        max_scan,
        |rx, _, target, event| {
            let ObservationTarget::Llm(target) = target else {
                return Ok(None);
            };
            if !matches!(
                event.payload,
                RequestPayload::Measurement { .. } | RequestPayload::Token { .. }
            ) {
                return Ok(None);
            }
            metric_record(&rx.open_table(REQUEST_EVENTS)?, Some(&target), &event)
        },
    )
}

pub(crate) fn read_availability_stats(
    database: &Database,
    filter: &ObservationFilter,
    cursor: Option<ObservationCursor>,
    limit: usize,
    max_scan: usize,
) -> Result<ObservationPage<AvailabilityStatRecord>, StorageError> {
    read_observation_page(
        database,
        filter,
        cursor,
        limit,
        max_scan,
        |_, job, target, event| Ok(availability_of(job, target, event)),
    )
}

#[derive(Clone)]
struct DecodedMessage {
    text: Arc<str>,
    requests_tools: bool,
    escaped_len: usize,
}

impl DecodedMessage {
    fn answer(&self) -> Option<&str> {
        (!self.requests_tools).then_some(self.text.as_ref())
    }
}

pub(super) fn answer_text(
    tx: &impl TxRead,
    id: JobId,
    output: &crate::db::entities::JobOutputRecord,
) -> Result<Option<String>, StorageError> {
    if output.answer_request.is_none() {
        return Ok(None);
    }
    let jobs = tx.table(JOBS)?;
    let states = tx.table(JOB_RUNTIME)?;
    let conversations = tx.table(CONVERSATIONS)?;
    let events = tx.table(REQUEST_EVENTS)?;
    let messages = tx.table(MESSAGES)?;
    answer_text_in(
        &jobs,
        &states,
        &conversations,
        &events,
        &messages,
        id,
        output,
    )
}

pub(super) fn project_answer(
    tx: &impl TxRead,
    id: JobId,
    output: &mut crate::db::entities::JobOutputRecord,
) -> Result<(), StorageError> {
    if let Some(text) = answer_text(tx, id, output)? {
        let value = output.value.get_or_insert_with(|| serde_json::json!({}));
        let object = value
            .as_object_mut()
            .ok_or_else(|| StorageError::corrupted("answer Result value is not an object"))?;
        object.insert("text".to_owned(), serde_json::Value::String(text));
    } else if output.kind == crate::db::entities::OutputKind::Result
        && let Some(value) = output
            .value
            .as_ref()
            .filter(|v| v.get("producer_job").is_some() && v.get("omitted_details").is_none())
    {
        let link = serde::Deserialize::deserialize(value)
            .map_err(|_| StorageError::corrupted("invalid summary result link"))?;
        let summary = linked_summary(tx, id, link)?;
        let omissions = summary
            .omitted_details
            .iter()
            .map(|detail| crate::db::entities::output_filter::text(detail).into_owned())
            .collect::<Vec<_>>();
        output.summary.get_or_insert_with(|| {
            crate::db::entities::output_filter::text(&summary.summary).into_owned()
        });
        if let Some(object) = output.value.as_mut().and_then(Value::as_object_mut) {
            object.insert("omitted_details".to_owned(), serde_json::json!(omissions));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn answer_text_for_turn(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    messages: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: JobId,
    output: &crate::db::entities::JobOutputRecord,
    is_generative: bool,
    not_chunk_group: bool,
    completed: bool,
) -> Result<Option<String>, StorageError> {
    use crate::db::entities::OutputKind;
    if !is_generative
        || !not_chunk_group
        || !completed
        || output.kind != OutputKind::Result
        || output.code.is_some()
        || output
            .value
            .as_ref()
            .and_then(|value| value.get("finish_reason"))
            .and_then(|value| value.as_str())
            == Some("tool_calls")
    {
        return Ok(None);
    }
    let Some(number) = output.answer_request else {
        return Ok(None);
    };
    if latest_request(events, id)? != Some(number) {
        return Ok(None);
    }
    let Some(digest) = received_digest(events, id, number)? else {
        return Ok(None);
    };
    let body = messages
        .get(digest.as_bytes().as_slice())?
        .ok_or_else(|| StorageError::corrupted("response references a missing message"))?;
    let decoded = decode_message(digest, body.value())?;
    Ok(decoded.answer().map(str::to_owned))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn answer_text_in(
    jobs: &impl ReadableTable<u128, &'static [u8]>,
    states: &impl ReadableTable<u128, &'static [u8]>,
    conversations: &impl ReadableTable<u128, &'static [u8]>,
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    messages: &impl ReadableTable<&'static [u8], &'static [u8]>,
    id: JobId,
    output: &crate::db::entities::JobOutputRecord,
) -> Result<Option<String>, StorageError> {
    use crate::db::entities::{JobSpec, MutableJobContent, OutcomeKind, OutputKind};
    if output.kind != OutputKind::Result
        || output.code.is_some()
        || output
            .value
            .as_ref()
            .and_then(|value| value.get("finish_reason"))
            .and_then(|value| value.as_str())
            == Some("tool_calls")
    {
        return Ok(None);
    }
    let Some(row) = jobs.get(id.get())? else {
        return Ok(None);
    };
    let job = jobs::decode_mutable_job(id.get(), row.value())?;
    let is_generative = job.summary_source.is_none()
        && matches!(job.input.content, MutableJobContent::Generative { .. });
    if !is_generative {
        return Ok(None);
    }
    let Some(parent) = conversations.get(job.parent_id.get())? else {
        return Ok(None);
    };
    let not_chunk_group =
        !JobSpec::decode_at(job.parent_id.get(), parent.value())?.is_chunk_group();
    if !not_chunk_group {
        return Ok(None);
    }
    let Some(runtime) = states.get(id.get())? else {
        return Ok(None);
    };
    let completed = state::decode_state(id.get(), runtime.value())?
        .outcome
        .is_some_and(|outcome| outcome.kind == OutcomeKind::Completed);
    answer_text_for_turn(
        events,
        messages,
        id,
        output,
        is_generative,
        not_chunk_group,
        completed,
    )
}

pub(super) fn latest_request(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    id: JobId,
) -> Result<Option<u32>, StorageError> {
    Ok(events
        .range((id.get(), 0, 0)..=(id.get(), u32::MAX, u32::MAX))?
        .next_back()
        .transpose()?
        .map(|(key, _)| key.value().1))
}

pub(super) struct SentContextUsage {
    pub tokens: u64,
    pub method: &'static str,
}

pub(super) fn request_token_sample(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    job: JobId,
    request: RequestNumber,
) -> Result<Option<crate::db::entities::TokenRequestSample>, StorageError> {
    use crate::db::entities::{TokenEvidence, TokenObservation};

    let mut evidence = TokenEvidence::default();
    for entry in
        events.range((job.get(), request.get(), 2)..=(job.get(), request.get(), u32::MAX))?
    {
        let (key, bytes) = entry?;
        let event = decode_request_event(job, request, key.value().2, bytes.value())?;
        if let RequestPayload::Measurement { .. } = event.payload
            && let Some(record) = metric_record(events, None, &event)?
            && let Some(observation) = TokenObservation::from_record(&record)
        {
            evidence
                .add(observation)
                .map_err(|error| StorageError::corrupted(error.to_string()))?;
        }
    }
    Ok(evidence.sample())
}

pub(super) fn first_request_was_sent(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    job: JobId,
) -> Result<bool, StorageError> {
    Ok(first_request_sent_at(events, job)?.is_some())
}

pub(super) fn first_request_sent_at(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    job: JobId,
) -> Result<Option<Timestamp>, StorageError> {
    Ok(event_at_key(events, job, RequestNumber::FIRST, 1)?
        .filter(|event| matches!(event.payload, RequestPayload::Sent { .. }))
        .map(|event| event.observed_at))
}

#[derive(Clone, Copy)]
pub(super) enum CompactionObservation {
    Transition = 3,
    Adoption = 4,
    Rejection = 5,
    Shadow = 6,
    Prediction = 7,
    SummaryCreated = 8,
    SummaryActive = 9,
    SummaryCompleted = 10,
    SummarySource = 11,
    PredictionCreated = 12,
    PredictionActive = 13,
    ShadowCreated = 14,
    PreparationProducer = 15,
    PreparationActive = 16,
    PreparationSettled = 17,
}

impl CompactionObservation {
    pub(super) fn key(self, owner: JobId, job: JobId) -> JobObservationKey {
        self.timed_key(owner.get(), 0, job)
    }

    fn timed_key(self, owner: u128, at: i64, job: JobId) -> JobObservationKey {
        (owner, self as u8, at, job.get())
    }

    pub(super) fn jobs<'a>(
        self,
        index: &'a impl ReadableTable<JobObservationKey, (u32, u32)>,
        owner: u128,
        after: Option<i64>,
    ) -> Result<impl DoubleEndedIterator<Item = Result<JobId, StorageError>> + 'a, StorageError>
    {
        let start = match after {
            Some(at) => Bound::Excluded((owner, self as u8, at, u128::MAX)),
            None => Bound::Included((owner, self as u8, i64::MIN, 0)),
        };
        Ok(index
            .range((
                start,
                Bound::Included((owner, self as u8, i64::MAX, u128::MAX)),
            ))?
            .map(|row| Ok(JobId::new(row?.0.value().3))))
    }

    pub(super) fn source_owner(source: ContentDigest) -> u128 {
        u128::from_be_bytes(std::array::from_fn(|index| source.as_bytes()[index]))
    }

    pub(super) fn latest(
        self,
        tx: &impl TxRead,
        owner: JobId,
    ) -> Result<Option<JobId>, StorageError> {
        self.jobs(&tx.table(JOB_OBSERVATIONS)?, owner.get(), None)?
            .next_back()
            .transpose()
    }
}

pub(super) fn summary_rejection(
    output: &JobOutputRecord,
) -> Result<Option<SummaryRejection>, StorageError> {
    summary_rejection_pointer(output)
        .and_then(|path| output.value.as_ref()?.pointer(path))
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|error| {
                StorageError::corrupted(format!("invalid compaction rejection: {error}"))
            })
        })
        .transpose()
}

pub(super) fn summary_rejection_pointer(output: &JobOutputRecord) -> Option<&'static str> {
    match (output.kind, output.code.as_deref()) {
        (OutputKind::Evaluation, Some(SummaryRejection::CODE)) => Some(""),
        (OutputKind::Result, Some(code))
            if code == crate::db::entities::UnstartedCause::InputContextTooLarge.code() =>
        {
            Some("/compaction_rejection")
        }
        _ => None,
    }
}

const MAX_CONTEXT_PREDECESSORS: usize = 4096;

pub(super) enum CompactionHistory {
    Bounded,
    // Full verification and migration share the computed ancestry across Jobs.
    Cached(std::collections::BTreeMap<JobId, (JobId, MutableContextSelection)>),
}

pub(super) fn previous_sent_context(
    tx: &impl TxRead,
    job: &MutableJob,
    history: &mut CompactionHistory,
) -> Result<MutableContextSelection, StorageError> {
    let events = tx.table(REQUEST_EVENTS)?;
    let rows = tx.table(JOBS)?;
    let mut current = job.id;
    let mut previous = job.previous;
    let mut hops = 0;
    let mut path = Vec::new();
    let selection = loop {
        let Some(id) = previous else {
            break MutableContextSelection::FullHistory;
        };
        let invalid = || StorageError::corrupted("invalid compaction predecessor");
        if id >= current {
            return Err(invalid());
        }
        match history {
            CompactionHistory::Bounded if hops == MAX_CONTEXT_PREDECESSORS => {
                return Err(StorageError {
                    kind: super::StorageErrorKind::Other,
                    os_error: None,
                    detail: "conversation history exceeds context limit".to_owned(),
                });
            }
            CompactionHistory::Cached(cache) => {
                if let Some(&(parent, selection)) = cache.get(&id) {
                    if parent != job.parent_id {
                        return Err(invalid());
                    }
                    break selection;
                }
                path.push(id);
            }
            CompactionHistory::Bounded => {}
        }
        let row = rows.get(id.get())?.ok_or_else(invalid)?;
        let prior = jobs::decode_mutable_job(id.get(), row.value())?;
        if prior.parent_id != job.parent_id
            || prior.phase == crate::db::entities::MutableJobPhase::Unsubmitted
        {
            return Err(invalid());
        }
        if matches!(prior.input.content, MutableJobContent::Generative { .. })
            && first_request_was_sent(&events, id)?
        {
            break prior.context_selection;
        }
        hops += 1;
        current = id;
        previous = prior.previous;
    };
    if let CompactionHistory::Cached(cache) = history {
        cache.extend(path.into_iter().map(|id| (id, (job.parent_id, selection))));
    }
    Ok(selection)
}

fn compaction_observation_keys(
    tx: &impl TxRead,
    job: &MutableJob,
    history: &mut CompactionHistory,
) -> Result<Vec<JobObservationKey>, StorageError> {
    use crate::db::entities::{DecisionQuestion, JobQueuePriority};
    use CompactionObservation::{Adoption, Prediction, Rejection, Shadow, Transition};

    let mut keys = Vec::new();
    match &job.input.content {
        MutableJobContent::Generative { .. }
            if job.previous.is_some() && job.summary_source.is_none() =>
        {
            if let Some(row) = tx.table(JOB_OUTPUTS)?.get((job.id.get(), 1))?
                && let kind = super::rows::output_kind(row.value())?
                && (kind == OutputKind::Evaluation
                    || (kind == OutputKind::Result
                        && job.phase == crate::db::entities::MutableJobPhase::Queued))
                && let Some(rejection) = summary_rejection(&crate::db::redb::rows::decode_output(
                    (job.id.get(), 1),
                    row.value(),
                )?)?
            {
                keys.push(Rejection.key(rejection.producer, job.id));
            }
            if let MutableContextSelection::AdoptedSummary { producer, .. } = job.context_selection
                && first_request_was_sent(&tx.table(REQUEST_EVENTS)?, job.id)?
                && previous_sent_context(tx, job, history)? != job.context_selection
            {
                keys.push(Transition.key(job.parent_id, job.id));
                keys.push(Adoption.key(producer, job.id));
            }
        }
        MutableJobContent::Decision { request, .. }
            if matches!(request.question, DecisionQuestion::Choice { .. })
                && jobs::is_predictive_helper(tx, job)? =>
        {
            match request.state["mode"].as_str() {
                Some("shadow") => keys.push(Shadow.key(job.parent_id, job.id)),
                Some("prepare") => {
                    let submissions = tx.table(SUBMISSIONS)?;
                    if let Some(producer) = super::job_records::preparation_for_prediction(
                        &submissions,
                        job.parent_id,
                        job.id,
                    )? && jobs::mutable_job_in(tx, producer)?.is_some_and(|summary| {
                        summary.summary_source.is_some()
                            && summary.parent_id == job.parent_id
                            && summary.input.priority == JobQueuePriority::Speculative
                    }) {
                        keys.push(Prediction.key(producer, job.id));
                    }
                }
                _ => {}
            }
        }
        MutableJobContent::Generative { .. } | MutableJobContent::Decision { .. } => {}
    }
    Ok(keys)
}

pub(super) fn index_compaction_job(
    tx: &::redb::WriteTransaction,
    id: JobId,
) -> Result<(), StorageError> {
    if let Some(job) = jobs::mutable_job_in(tx, id)? {
        index_compaction_keys(tx, &job, &mut CompactionHistory::Bounded)?;
    }
    Ok(())
}

pub(super) fn index_compaction_keys(
    tx: &::redb::WriteTransaction,
    job: &MutableJob,
    history: &mut CompactionHistory,
) -> Result<(), StorageError> {
    let keys = compaction_observation_keys(tx, job, history)?;
    if !keys.is_empty() {
        let mut index = tx.open_table(JOB_OBSERVATIONS)?;
        for key in keys {
            index.insert(key, (0, 0))?;
        }
    }
    Ok(())
}

pub(super) fn verify_request_observations(tx: &ReadTransaction) -> Result<(), StorageError> {
    let events = tx.open_table(REQUEST_EVENTS)?;
    let index = tx.open_table(JOB_OBSERVATIONS)?;
    let mut expected = 0u64;
    for entry in events.iter()? {
        let (key, bytes) = entry?;
        let (job, number, seq) = key.value();
        let request = RequestNumber::new(number)
            .ok_or_else(|| StorageError::corrupted("invalid request number in request_event"))?;
        let event = decode_request_event(JobId::new(job), request, seq, bytes.value())?;
        let Some(key) = request_observation_key(&events, &event)? else {
            continue;
        };
        let row = index
            .get(key)?
            .ok_or_else(|| StorageError::corrupted("missing request observation"))?;
        if row.value() != (number, seq) {
            return Err(StorageError::corrupted(
                "Job observation refers to an incorrect request event",
            ));
        }
        expected += 1;
    }

    // Each matched row points to a distinct event, so any additional rows are extraneous.
    let mut actual = 0u64;
    for entry in index.iter()? {
        let (key, _) = entry?;
        if matches!(key.value().1, 1 | 2) {
            actual += 1;
        }
    }
    if actual != expected {
        return Err(StorageError::corrupted("unexpected request observation"));
    }
    Ok(())
}

pub(super) fn verify_compaction_observations(tx: &ReadTransaction) -> Result<(), StorageError> {
    let index = tx.open_table(JOB_OBSERVATIONS)?;
    let mut history = CompactionHistory::Cached(std::collections::BTreeMap::new());
    let mut expected_keys = |job: &MutableJob| -> Result<Vec<JobObservationKey>, StorageError> {
        let mut keys = compaction_observation_keys(tx, job, &mut history)?;
        keys.extend(compaction_activity_keys(tx, job)?);
        Ok(keys)
    };
    for entry in tx.open_table(JOBS)?.iter()? {
        let (key, bytes) = entry?;
        let job = jobs::decode_mutable_job(key.value(), bytes.value())?;
        for key in expected_keys(&job)? {
            if index.get(key)?.is_none_or(|row| row.value() != (0, 0)) {
                return Err(StorageError::corrupted(
                    "missing or incorrect compaction observation",
                ));
            }
        }
    }
    for entry in index.iter()? {
        let (key, value) = entry?;
        let key = key.value();
        match key.1 {
            1 | 2 => continue,
            kind if kind == CompactionObservation::PreparationActive as u8
                || kind == CompactionObservation::PreparationSettled as u8 =>
            {
                let mut found = false;
                for producer in
                    CompactionObservation::PreparationProducer.jobs(&index, key.3, None)?
                {
                    if let Some(job) = jobs::mutable_job_in(tx, producer?)?
                        && expected_keys(&job)?.contains(&key)
                    {
                        found = true;
                        break;
                    }
                }
                if found {
                    continue;
                }
            }
            _ => {
                if let Some(job) = jobs::mutable_job_in(tx, JobId::new(key.3))?
                    && expected_keys(&job)?.contains(&key)
                {
                    continue;
                }
            }
        }
        return Err(StorageError::corrupted(format!(
            "unexpected compaction observation (kind {}, value {:?})",
            key.1,
            value.value()
        )));
    }
    Ok(())
}

fn preparation_activity_key(
    conversation: JobId,
    part: JobId,
    outcome: Option<&OutcomeRecord>,
) -> JobObservationKey {
    use CompactionObservation::{PreparationActive, PreparationSettled};
    match outcome {
        Some(outcome) => {
            PreparationSettled.timed_key(conversation.get(), outcome.at.as_unix_micros(), part)
        }
        None => PreparationActive.key(conversation, part),
    }
}

fn compaction_status_keys(
    job: &MutableJob,
    predictive: bool,
    preparation: Option<JobId>,
    outcome: Option<&OutcomeRecord>,
) -> Vec<JobObservationKey> {
    use CompactionObservation::{PredictionActive, SummaryActive, SummaryCompleted, SummarySource};
    let mut keys = Vec::new();
    if let Some(source) = job.summary_source {
        let index = match outcome.map(|outcome| outcome.kind) {
            None => Some(SummaryActive),
            Some(OutcomeKind::Completed) => Some(SummaryCompleted),
            Some(OutcomeKind::Failed | OutcomeKind::Cancelled | OutcomeKind::Unknown) => None,
        };
        if let Some(index) = index {
            keys.push(index.key(job.parent_id, job.id));
            keys.push(SummarySource.timed_key(
                CompactionObservation::source_owner(source),
                0,
                job.id,
            ));
        }
    }
    if predictive && outcome.is_none() {
        keys.push(PredictionActive.key(job.parent_id, job.id));
    }
    if let Some(conversation) = preparation {
        keys.push(preparation_activity_key(conversation, job.id, outcome));
    }
    keys
}

pub(super) fn compaction_activity_keys(
    tx: &impl TxRead,
    job: &MutableJob,
) -> Result<Vec<JobObservationKey>, StorageError> {
    use super::reads::execution_context::summary_chunk_jobs;
    use CompactionObservation::{
        PredictionCreated, PreparationProducer, ShadowCreated, SummaryCreated,
    };

    let predictive = jobs::is_predictive_helper(tx, job)?;
    if job.summary_source.is_none() && !predictive {
        return Ok(Vec::new());
    }
    let outcome = state::require(tx, job.id)?.state.outcome;
    let mut keys = compaction_status_keys(job, predictive, None, outcome.as_ref());
    let created = job.created_at.as_unix_micros();
    if job.summary_source.is_some() {
        keys.push(SummaryCreated.timed_key(job.parent_id.get(), created, job.id));
        if job.input.priority == JobQueuePriority::Speculative {
            let mut parts = if job.input.text().starts_with("Merge ") {
                summary_chunk_jobs(tx, job.parent_id, job.id)?
            } else {
                Vec::new()
            };
            parts.push(job.id);
            for part in parts {
                keys.push(PreparationProducer.key(part, job.id));
                let part_outcome = state::require(tx, part)?.state.outcome;
                keys.push(preparation_activity_key(
                    job.parent_id,
                    part,
                    part_outcome.as_ref(),
                ));
            }
        }
    }
    if predictive {
        keys.push(PredictionCreated.timed_key(job.parent_id.get(), created, job.id));
        if matches!(&job.input.content, MutableJobContent::Decision { request, .. }
            if request.state["mode"].as_str() == Some("shadow"))
        {
            keys.push(ShadowCreated.timed_key(job.parent_id.get(), created, job.id));
        }
    }
    Ok(keys)
}

pub(super) fn index_compaction_activity(
    tx: &::redb::WriteTransaction,
    job: &MutableJob,
) -> Result<(), StorageError> {
    let keys = compaction_activity_keys(tx, job)?;
    let mut index = tx.open_table(JOB_OBSERVATIONS)?;
    for key in keys {
        index.insert(key, (0, 0))?;
    }
    Ok(())
}

pub(super) fn update_compaction_outcome(
    tx: &::redb::WriteTransaction,
    id: JobId,
    previous: Option<&OutcomeRecord>,
    next: Option<&OutcomeRecord>,
) -> Result<(), StorageError> {
    let Some(job) = jobs::mutable_job_in(tx, id)? else {
        return Ok(());
    };
    let predictive = jobs::is_predictive_helper(tx, &job)?;
    let preparation = if job.input.priority == JobQueuePriority::Speculative {
        CompactionObservation::PreparationProducer
            .latest(tx, id)?
            .map(|producer| {
                jobs::mutable_job_in(tx, producer)?
                    .filter(|producer| {
                        producer.summary_source.is_some()
                            && producer.input.priority == JobQueuePriority::Speculative
                    })
                    .map(|producer| producer.parent_id)
                    .ok_or_else(|| StorageError::corrupted("preparation has no summary producer"))
            })
            .transpose()?
    } else {
        None
    };
    let old = compaction_status_keys(&job, predictive, preparation, previous);
    let new = compaction_status_keys(&job, predictive, preparation, next);
    if old != new {
        let mut index = tx.open_table(JOB_OBSERVATIONS)?;
        for key in old {
            index.remove(key)?;
        }
        for key in new {
            index.insert(key, (0, 0))?;
        }
    }
    Ok(())
}

pub(super) fn exceeded_request_budget(
    tx: &impl TxRead,
    job: JobId,
    total: u32,
    output: u32,
) -> Result<bool, StorageError> {
    let sample = request_token_sample(&tx.table(REQUEST_EVENTS)?, job, RequestNumber::FIRST)?;
    Ok(sample.is_some_and(|sample| {
        let returned = sample.output.value().unwrap_or(0);
        returned > output || sample.input.value().unwrap_or(0).saturating_add(returned) > total
    }))
}

pub(super) fn sent_context_usage(
    tx: &impl TxRead,
    job: JobId,
) -> Result<Option<SentContextUsage>, StorageError> {
    use crate::db::entities::TokenCount;

    let events = tx.table(REQUEST_EVENTS)?;
    let Some(request) = latest_request(&events, job)?.and_then(RequestNumber::new) else {
        return Ok(None);
    };
    let Some(RequestPayload::Sent {
        messages,
        tools,
        parameters,
        ..
    }) = event_at_key(&events, job, request, 1)?.map(|event| event.payload)
    else {
        return Ok(None);
    };
    if let Some(sample) = request_token_sample(&events, job, request)?
        && let TokenCount::Final(tokens) = sample.input
    {
        return Ok(Some(SentContextUsage {
            tokens: u64::from(tokens),
            method: "provider_input_tokens",
        }));
    }

    let stored = tx.table(MESSAGES)?;
    let body = |digest: ContentDigest| {
        stored
            .get(digest.as_bytes().as_slice())?
            .ok_or_else(|| StorageError::corrupted("sent context references a missing message"))
    };
    let invalid_json =
        |error| StorageError::corrupted(format!("invalid sent context JSON: {error}"));
    let mut estimate = crate::ai::compact::RecordedContextEstimate::default();
    estimate
        .add_parameters(body(parameters)?.value())
        .map_err(invalid_json)?;
    if let Some(tools) = tools {
        estimate.add_tools(body(tools)?.value().len());
    }
    for digest in messages {
        estimate
            .add_message(body(digest)?.value())
            .map_err(invalid_json)?;
    }
    Ok(Some(SentContextUsage {
        tokens: estimate.tokens(),
        method: "recorded_request_bytes_and_image_allowance",
    }))
}

pub(super) fn completed_reply_tokens(tx: &impl TxRead, job: JobId) -> Result<u64, StorageError> {
    use crate::db::entities::TokenCount;

    {
        let events = tx.table(REQUEST_EVENTS)?;
        if let Some(request) = latest_request(&events, job)?.and_then(RequestNumber::new)
            && let Some(sample) = request_token_sample(&events, job, request)?
            && let TokenCount::Final(tokens) = sample.output
        {
            return Ok(u64::from(tokens));
        }
    }
    let outputs = tx.table(crate::db::redb::schema::JOB_OUTPUTS)?;
    let Some((key, bytes)) = outputs
        .range((job.get(), 0)..=(job.get(), u32::MAX))?
        .next_back()
        .transpose()?
    else {
        return Ok(0);
    };
    let output = crate::db::redb::rows::decode_output(key.value(), bytes.value())?;
    let text = answer_text(tx, job, &output)?.or_else(|| output.display_text());
    Ok(text.map_or(0, |text| text.len().div_ceil(3) as u64))
}

fn received_digest(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    id: JobId,
    number: u32,
) -> Result<Option<ContentDigest>, StorageError> {
    let request =
        RequestNumber::new(number).ok_or_else(|| StorageError::corrupted("zero request number"))?;
    for entry in events
        .range((id.get(), number, 0)..=(id.get(), number, u32::MAX))?
        .rev()
    {
        let (key, value) = entry?;
        if let RequestPayload::Received { digest } =
            decode_request_event(id, request, key.value().2, value.value())?.payload
        {
            return Ok(Some(digest));
        }
    }
    Ok(None)
}

pub(super) fn received_body(
    tx: &impl TxRead,
    job: JobId,
    number: u32,
) -> Result<Option<Value>, StorageError> {
    let Some(digest) = received_digest(&tx.table(REQUEST_EVENTS)?, job, number)? else {
        return Ok(None);
    };
    let messages = tx.table(MESSAGES)?;
    let body = messages
        .get(digest.as_bytes().as_slice())?
        .ok_or_else(|| StorageError::corrupted("response references a missing message"))?;
    serde_json::from_slice(body.value())
        .map(Some)
        .map_err(|e| StorageError::corrupted(format!("invalid response JSON: {e}")))
}

fn raw_answer(body: &Value) -> Option<String> {
    if let Some(items) = body["output"].as_array() {
        let mut text = String::new();
        for item in items
            .iter()
            .filter(|item| item["type"] == "message" && item["role"] == "assistant")
        {
            for part in item["content"].as_array()? {
                text.push_str(
                    part[if part["type"] == "refusal" {
                        "refusal"
                    } else {
                        "text"
                    }]
                    .as_str()?,
                );
            }
        }
        Some(text)
    } else if body["role"] == "assistant" {
        if let Some(parts) = body["content"].as_array() {
            anthropic_text(parts)
        } else {
            body["content"].as_str().map(str::to_owned)
        }
    } else {
        None
    }
}

pub(super) fn received_part(
    body: &Value,
    kind: crate::db::entities::OutputKind,
    output: u32,
    part: u32,
) -> Option<&str> {
    use crate::db::entities::OutputKind;
    if let Some(items) = body["output"].as_array() {
        let item = items.get(output as usize)?;
        match kind {
            OutputKind::Progress if item["type"] == "message" && item["role"] == "assistant" => {
                let part = &item["content"][part as usize];
                match part["type"].as_str()? {
                    "output_text" => part["text"].as_str(),
                    "refusal" => part["refusal"].as_str(),
                    _ => None,
                }
            }
            OutputKind::Reasoning if item["type"] == "reasoning" => {
                item["summary"][part as usize]["text"].as_str()
            }
            _ => None,
        }
    } else if let Some(parts) = body["content"].as_array()
        && output == 0
        && body["role"] == "assistant"
    {
        let block = parts.get(part as usize)?;
        match (kind, block["type"].as_str()?) {
            (OutputKind::Progress, "text") => block["text"].as_str(),
            (OutputKind::Reasoning, "thinking") => block["thinking"].as_str(),
            _ => None,
        }
    } else if kind == OutputKind::Progress
        && (output, part) == (0, 0)
        && body["role"] == "assistant"
    {
        body["content"].as_str()
    } else {
        None
    }
}

pub(super) fn context_output_bytes(
    tx: &impl TxRead,
    row: &crate::db::entities::JobOutputRecord,
    stored_len: usize,
    counted: &mut std::collections::BTreeSet<u32>,
) -> Result<usize, StorageError> {
    let request = row
        .answer_request
        .or_else(|| row.span.and(row.part).map(|part| part.0));
    let Some(n) = request.filter(|n| counted.insert(*n)) else {
        return Ok(stored_len);
    };
    let digest = received_digest(&tx.table(REQUEST_EVENTS)?, row.job, n)?
        .ok_or_else(|| StorageError::corrupted("answered request has no response"))?;
    let messages = tx.table(MESSAGES)?;
    let body = messages
        .get(digest.as_bytes().as_slice())?
        .ok_or_else(|| StorageError::corrupted("answered request has no message"))?;
    let decoded = decode_message(digest, body.value())?;
    Ok(stored_len.saturating_add(decoded.answer().map_or(0, str::len)))
}

pub(super) fn received_summary(
    tx: &impl TxRead,
    job: JobId,
    request: RequestNumber,
    source: ContentDigest,
) -> Result<Option<crate::db::entities::SummarizationResult>, StorageError> {
    Ok(
        received_body(tx, job, request.get())?
            .and_then(|body| summary_from_response(&body, source)),
    )
}

pub(super) fn summary_from_response(
    body: &Value,
    source: ContentDigest,
) -> Option<crate::db::entities::SummarizationResult> {
    if requests_tools(body) {
        return None;
    }
    raw_answer(body)
        .and_then(|text| {
            serde_json::from_str::<crate::db::entities::SummarizationResult>(&text).ok()
        })
        .filter(|summary| summary.source == source && summary.validate().is_ok())
}

pub(super) fn linked_summary(
    tx: &impl TxRead,
    job: JobId,
    link: crate::db::entities::NativeSummaryResultLink,
) -> Result<crate::db::entities::SummarizationResult, StorageError> {
    use crate::db::entities::NativeSummaryResultLink;
    match link {
        NativeSummaryResultLink::Received {
            source,
            answer_request,
            ..
        } => received_summary(tx, job, answer_request, source)?
            .ok_or_else(|| StorageError::corrupted("invalid or missing recorded summary answer")),
        NativeSummaryResultLink::Payload {
            source, payload, ..
        } => {
            let messages = tx.table(MESSAGES)?;
            let bytes = messages
                .get(payload.as_bytes().as_slice())?
                .ok_or_else(|| StorageError::corrupted("summary payload missing"))?;
            let summary: crate::db::entities::SummarizationResult =
                serde_json::from_slice(bytes.value())
                    .map_err(|_| StorageError::corrupted("malformed summary payload"))?;
            summary.validate().map_err(StorageError::corrupted)?;
            if summary.source != source {
                return Err(StorageError::corrupted(
                    "summary payload names another source",
                ));
            }
            Ok(summary)
        }
    }
}

#[derive(Default)]
pub(crate) struct PieceReader {
    latest_request: Option<u32>,
    filters: std::collections::BTreeMap<
        (crate::db::entities::OutputKind, (u32, u32, u32)),
        crate::db::entities::output_filter::TextFilter,
    >,
    bodies: HashMap<u32, Value>,
}

impl PieceReader {
    pub(super) fn project(
        &mut self,
        tx: &impl TxRead,
        row: &mut crate::db::entities::JobOutputRecord,
    ) -> Result<(), StorageError> {
        use crate::db::redb::{rows::decode_output, schema::JOB_OUTPUTS};
        let Some(part @ (number, output, index)) = row.part else {
            return Ok(());
        };
        if self.latest_request.is_none_or(|latest| number > latest) {
            self.filters.retain(|(_, part), _| part.0 >= number);
            self.bodies.retain(|request, _| *request >= number);
            self.latest_request = Some(number);
        }
        let job = row.job;
        let key = (row.kind, part);
        let seq = u32::try_from(row.seq)
            .map_err(|_| StorageError::corrupted("invalid output sequence"))?;
        let first = !self.filters.contains_key(&key);
        let filter = self.filters.entry(key).or_default();
        let text = if let Some((offset, len)) = row.span {
            let body = match self.bodies.entry(number) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(received_body(tx, job, number)?.ok_or_else(|| {
                        StorageError::corrupted("piece references missing response")
                    })?)
                }
            };
            let part_text = received_part(body, row.kind, output, index)
                .ok_or_else(|| StorageError::corrupted("piece references missing response part"))?;
            let end = offset
                .checked_add(len)
                .ok_or_else(|| StorageError::corrupted("piece offset overflow"))?
                as usize;
            let offset = offset as usize;
            let piece = part_text
                .get(offset..end)
                .ok_or_else(|| StorageError::corrupted("piece outside response part"))?;
            if first && offset > 0 {
                filter.consume(&part_text[..offset], false);
            }
            filter.consume(piece, end == part_text.len())
        } else {
            let table = tx.table(JOB_OUTPUTS)?;
            if first && seq > 1 {
                let mut pieces = Vec::new();
                let mut expected = seq;
                for entry in table.range((job.get(), 0)..(job.get(), seq))?.rev() {
                    let (k, v) = entry?;
                    if k.value().1.checked_add(1) != Some(expected) {
                        break;
                    }
                    expected = k.value().1;
                    let prior = decode_output(k.value(), v.value())?;
                    match prior.part {
                        Some((request, _, _)) if request < number => break,
                        None => break,
                        Some(_) => {}
                    }
                    if (prior.kind, prior.part) == (row.kind, Some(part)) {
                        pieces.push(
                            prior
                                .summary
                                .ok_or_else(|| StorageError::corrupted("piece text missing"))?,
                        );
                    }
                }
                for piece in pieces.into_iter().rev() {
                    filter.consume(&piece, false);
                }
            }
            let raw = row
                .summary
                .as_deref()
                .ok_or_else(|| StorageError::corrupted("piece text missing"))?;
            let mut text = filter.consume(raw, false);
            if filter.has_pending() {
                let mut finished = received_digest(&tx.table(REQUEST_EVENTS)?, job, number)?
                    .is_some()
                    || state::read(tx, job)?.is_some_and(|state| state.state.outcome.is_some());
                if finished {
                    for entry in table.range((
                        Bound::Excluded((job.get(), seq)),
                        Bound::Included((job.get(), u32::MAX)),
                    ))? {
                        let (k, v) = entry?;
                        let later = decode_output(k.value(), v.value())?;
                        if (later.kind, later.part) == (row.kind, Some(part)) {
                            finished = false;
                            break;
                        }
                    }
                    if finished {
                        text.push_str(&filter.consume("", true));
                    }
                }
            }
            text
        };
        row.summary = Some(text);
        Ok(())
    }
}

const MESSAGE_CACHE_BYTES: usize = 8 * 1024 * 1024;
const MESSAGE_CACHE_ENTRIES: usize = 1_024;

#[derive(Default)]
struct MessageCache {
    entries: HashMap<[u8; 32], (u64, DecodedMessage)>,
    bytes: usize,
    clock: u64,
}

fn message_cache() -> &'static Mutex<MessageCache> {
    static CACHE: OnceLock<Mutex<MessageCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(MessageCache::default()))
}

fn lock_message_cache() -> std::sync::MutexGuard<'static, MessageCache> {
    message_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn evict_least_recently_used(cache: &mut MessageCache) -> bool {
    let Some(key) = cache
        .entries
        .iter()
        .min_by_key(|(_, (used, _))| *used)
        .map(|(key, _)| *key)
    else {
        return false;
    };
    if let Some((_, decoded)) = cache.entries.remove(&key) {
        cache.bytes = cache.bytes.saturating_sub(decoded.text.len());
        true
    } else {
        false
    }
}

fn anthropic_text(parts: &[Value]) -> Option<String> {
    parts
        .iter()
        .filter(|part| part["type"] == "text")
        .map(|part| part["text"].as_str())
        .collect()
}

fn requests_tools(message: &Value) -> bool {
    message["output"].as_array().is_some_and(|items| {
        items.iter().any(|item| {
            item["type"] == "function_call"
                || item["content"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_use"))
        })
    }) || (message["role"] == "assistant"
        && message["content"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_use")))
        || message
            .get("tool_calls")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|calls| !calls.is_empty())
}

fn decode_message(digest: ContentDigest, body: &[u8]) -> Result<DecodedMessage, StorageError> {
    {
        let mut cache = lock_message_cache();
        let clock = cache.clock.wrapping_add(1);
        cache.clock = clock;
        if let Some((used, decoded)) = cache.entries.get_mut(digest.as_bytes()) {
            *used = clock;
            return Ok(decoded.clone());
        }
    }

    let mut message: serde_json::Value = serde_json::from_slice(body)
        .map_err(|error| StorageError::corrupted(format!("invalid response JSON: {error}")))?;
    let requests_tools = requests_tools(&message);
    let text = match message.get_mut("content").map(Value::take) {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(text)) => text,
        Some(Value::Array(parts)) if message["role"] == "assistant" => anthropic_text(&parts)
            .ok_or_else(|| StorageError::corrupted("invalid Anthropic text block"))?,
        Some(_) => return Err(StorageError::corrupted("response content is not text")),
    };
    let output = message.get("output").and_then(serde_json::Value::as_array);
    let text = if let Some(output) = output {
        let mut text = String::new();
        for item in output {
            if item["type"] == "message"
                && item["role"] == "assistant"
                && let Some(parts) = item["content"].as_array()
            {
                for part in parts {
                    let value = if part["type"] == "refusal" {
                        part["refusal"].as_str()
                    } else {
                        part["text"].as_str()
                    };
                    if let Some(value) = value {
                        text.push_str(value);
                    }
                }
            }
        }
        text
    } else {
        text
    };
    let text = match crate::db::entities::output_filter::text(&text) {
        std::borrow::Cow::Borrowed(_) => text,
        std::borrow::Cow::Owned(filtered) => filtered,
    };
    let decoded = DecodedMessage {
        escaped_len: text
            .chars()
            .map(crate::db::entities::escaped_json_char_cost)
            .sum(),
        text: Arc::from(text),
        requests_tools,
    };

    let mut cache = lock_message_cache();

    let clock = cache.clock.wrapping_add(1);
    cache.clock = clock;
    if let Some((used, existing)) = cache.entries.get_mut(digest.as_bytes()) {
        *used = clock;
        return Ok(existing.clone());
    }
    let size = decoded.text.len();
    if size > MESSAGE_CACHE_BYTES {
        cache.entries.clear();
        cache.bytes = 0;
    } else {
        while cache.bytes + size > MESSAGE_CACHE_BYTES
            || cache.entries.len() >= MESSAGE_CACHE_ENTRIES
        {
            if !evict_least_recently_used(&mut cache) {
                break;
            }
        }
    }
    cache
        .entries
        .insert(*digest.as_bytes(), (clock, decoded.clone()));
    cache.bytes += size;
    Ok(decoded)
}

pub(crate) fn read_provider_responses(
    database: &Database,
    job: JobId,
    after: Option<RequestNumber>,
    limit: usize,
    max_text_bytes: usize,
) -> Result<ProviderResponsesPage, StorageError> {
    let rx = read(database)?;
    let events = rx.open_table(REQUEST_EVENTS)?;
    let messages = rx.open_table(MESSAGES)?;
    let bounds = (
        Bound::Excluded((job.get(), after.map_or(0, RequestNumber::get), u32::MAX)),
        Bound::Included((job.get(), u32::MAX, u32::MAX)),
    );
    let mut responses = Vec::new();
    let mut text_bytes = 0;
    let mut has_more = false;
    for entry in events.range(bounds)? {
        let (key, bytes) = entry?;
        let (_, number, seq) = key.value();
        let request = RequestNumber::new(number)
            .ok_or_else(|| StorageError::corrupted("zero request number"))?;
        let event = decode_request_event(job, request, seq, bytes.value())?;
        let RequestPayload::Received { digest } = event.payload else {
            continue;
        };
        if responses.len() == limit || text_bytes >= max_text_bytes {
            has_more = true;
            break;
        }
        let body = messages
            .get(digest.as_bytes().as_slice())?
            .ok_or_else(|| StorageError::corrupted("response references a missing message"))?;
        let message = decode_message(digest, body.value())?;
        text_bytes += message.escaped_len;
        responses.push(ProviderResponse {
            request,
            text: message.text,
            requests_tools: message.requests_tools,
            recorded_at: event.recorded_at,
        });
    }
    Ok(ProviderResponsesPage {
        responses,
        has_more,
    })
}

pub(crate) trait RequestJson: serde::de::DeserializeOwned + Send + 'static {
    fn decode_tools(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

impl RequestJson for Value {}

impl RequestJson for Box<RawValue> {
    fn decode_tools(bytes: &[u8]) -> serde_json::Result<Self> {
        const MAX_CACHED_BYTES: usize = 64 * 1024;
        thread_local! {
            static LAST_TOOLS: RefCell<Option<Box<RawValue>>> = const { RefCell::new(None) };
        }
        LAST_TOOLS.with_borrow_mut(|cached| {
            if let Some(tools) = cached
                && tools.get().as_bytes() == bytes
            {
                return Ok(tools.clone());
            }
            let tools: Self = serde_json::from_slice(bytes)?;
            if bytes.len() <= MAX_CACHED_BYTES {
                *cached = Some(tools.clone());
            }
            Ok(tools)
        })
    }
}

pub(crate) fn read_provider_request<T: RequestJson>(
    database: &Database,
    job: JobId,
    request: RequestNumber,
) -> Result<Option<ProviderRequestRecord<T>>, StorageError> {
    let rx = read(database)?;
    let events = rx.open_table(REQUEST_EVENTS)?;
    let messages = rx.open_table(MESSAGES)?;
    let decode = |digest: ContentDigest, parse: fn(&[u8]) -> serde_json::Result<T>| {
        let bytes = messages
            .get(digest.as_bytes().as_slice())?
            .ok_or_else(|| StorageError::corrupted("request references a missing message"))?;
        parse(bytes.value())
            .map_err(|error| StorageError::corrupted(format!("invalid message JSON: {error}")))
    };
    let value = |digest| decode(digest, |bytes| serde_json::from_slice(bytes));
    let mut sent = None;
    let mut response = None;
    for entry in
        events.range((job.get(), request.get(), 0)..=(job.get(), request.get(), u32::MAX))?
    {
        let (key, bytes) = entry?;
        let event = decode_request_event(job, request, key.value().2, bytes.value())?;
        match event.payload {
            RequestPayload::Sent {
                messages,
                tools,
                parameters,
                dropped_turns,
            } => {
                if sent.is_some() {
                    return Err(StorageError::corrupted("request has multiple Sent events"));
                }
                sent = Some(ProviderRequestRecord {
                    parameters: value(parameters)?,
                    messages: messages.into_iter().map(&value).collect::<Result<_, _>>()?,
                    tools: tools
                        .map(|digest| decode(digest, T::decode_tools))
                        .transpose()?,
                    dropped_turns: dropped_turns.unwrap_or_default(),
                    response: None,
                });
            }
            RequestPayload::Received { digest } => response = Some(value(digest)?),
            RequestPayload::Measurement { .. }
            | RequestPayload::Availability { .. }
            | RequestPayload::Token { .. } => {}
        }
    }
    let Some(mut record) = sent else {
        return Ok(None);
    };
    if request != RequestNumber::FIRST
        && let Some(RequestPayload::Sent { dropped_turns, .. }) =
            event_at_key(&events, job, RequestNumber::FIRST, 1)?.map(|event| event.payload)
    {
        record.dropped_turns = dropped_turns.unwrap_or_default();
    }
    record.response = response;
    Ok(Some(record))
}

pub(super) fn next_request_tool_results(
    events: &impl ReadableTable<(u128, u32, u32), &'static [u8]>,
    bodies: &impl ReadableTable<&'static [u8], &'static [u8]>,
    job: JobId,
    request: RequestNumber,
) -> Result<HashMap<String, String>, StorageError> {
    let mut results = HashMap::new();
    let Some(next) = request.next() else {
        return Ok(results);
    };
    let Some(RequestPayload::Sent { messages, .. }) =
        event_at_key(events, job, next, 1)?.map(|event| event.payload)
    else {
        return Ok(results);
    };
    let mut bytes = 0usize;
    for digest in messages
        .into_iter()
        .rev()
        .take(crate::ai::providers::openai_compatible::MAX_TOOL_CALLS)
    {
        let body = bodies.get(digest.as_bytes().as_slice())?.ok_or_else(|| {
            StorageError::corrupted("tool result request references a missing message")
        })?;
        bytes = bytes.saturating_add(body.value().len());
        if bytes > 8 * 1024 * 1024 {
            break;
        }
        let value: Value = serde_json::from_slice(body.value()).map_err(|error| {
            StorageError::corrupted(format!("invalid tool result JSON: {error}"))
        })?;
        let fields = match (value["type"].as_str(), value["role"].as_str()) {
            (Some("function_call_output"), _) => Some(("call_id", "output")),
            (_, Some("tool")) => Some(("tool_call_id", "content")),
            (_, Some("user")) => {
                if let Some(parts) = value["content"].as_array() {
                    for part in parts.iter().filter(|part| part["type"] == "tool_result") {
                        if let (Some(call), Some(content)) =
                            (part["tool_use_id"].as_str(), part["content"].as_str())
                        {
                            results.insert(call.to_owned(), content.to_owned());
                        }
                    }
                }
                break;
            }
            _ => None,
        };
        let Some((id, content)) = fields else { break };
        if let (Some(call), Some(content)) = (value[id].as_str(), value[content].as_str()) {
            results.insert(call.to_owned(), content.to_owned());
        }
    }
    Ok(results)
}

pub(super) fn read_responses_replay(
    rx: &impl TxRead,
    job: JobId,
    include_last_answer: bool,
    budget: &mut usize,
) -> Result<Vec<Value>, StorageError> {
    let events = rx.table(REQUEST_EVENTS)?;
    let messages = rx.table(MESSAGES)?;
    let mut first: Option<Vec<ContentDigest>> = None;
    let mut tail = Vec::new();
    let mut answer = None;
    for entry in events.range((job.get(), 1, 0)..=(job.get(), u32::MAX, u32::MAX))? {
        let (key, bytes) = entry?;
        let (_, number, seq) = key.value();
        let request = RequestNumber::new(number)
            .ok_or_else(|| StorageError::corrupted("zero request number"))?;
        match decode_request_event(job, request, seq, bytes.value())?.payload {
            RequestPayload::Sent { mut messages, .. } => {
                answer = None;
                if let Some(prefix) = &first {
                    if !messages.starts_with(prefix) {
                        return Err(StorageError::corrupted(
                            "Responses request changed its initial input",
                        ));
                    }
                    messages.drain(..prefix.len());
                    tail = messages;
                } else {
                    first = Some(messages);
                }
            }
            RequestPayload::Received { digest } => answer = Some(digest),
            RequestPayload::Availability { .. }
            | RequestPayload::Measurement { .. }
            | RequestPayload::Token { .. } => {}
        }
    }
    if include_last_answer {
        tail.extend(answer);
    }
    tail.into_iter()
        .map(|digest| {
            let body = messages.get(digest.as_bytes().as_slice())?.ok_or_else(|| {
                StorageError::corrupted("Responses history references a missing message")
            })?;
            *budget = budget.saturating_add(body.value().len());
            if *budget > 8 * 1024 * 1024 {
                return Err(StorageError {
                    kind: super::StorageErrorKind::Other,
                    os_error: None,
                    detail: "selected Responses history exceeds execution context limit".to_owned(),
                });
            }
            serde_json::from_slice(body.value()).map_err(|error| {
                StorageError::corrupted(format!("invalid Responses history JSON: {error}"))
            })
        })
        .collect()
}

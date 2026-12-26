use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::contracts::envelope;
use aws_lc_rs::digest::{Context, SHA256};
use ntex::http::StatusCode;
use ntex::http::header::HeaderMap;
use serde::Deserialize;
use serde_json::Value;

use super::{DATABASE_BUSY, DATABASE_UNAVAILABLE, INTERNAL, Refusal, Reply, SHUTTING_DOWN, Shared};
use crate::db::DatabaseError;
use crate::db::entities::{
    ConfigId, ExecutionConfiguration, JobId, ProfileId, RequestFingerprint, Submission,
    SubmissionKey, SubmissionRecord, Violation,
};

pub(super) const IDEMPOTENCY_KEY: &str = "idempotency-key";
pub(super) const MIN_KEY_CHARS: usize = 16;
pub(super) const MAX_KEY_CHARS: usize = 128;
pub(super) const MAX_NAME_BYTES: usize = 128;
const MAX_UNRESOLVED: usize = 256;

const KEY_DOMAIN: &[u8] = b"ocg.api.idempotency-key.v1\n";
const DECISION_REQUEST_DOMAIN: &[u8] = b"ocg.api.decision-submission.v2\n";

pub(super) const KEY_REQUIRED: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "idempotency_key_required",
    "the request must carry one Idempotency-Key header",
);
pub(super) const INVALID_KEY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_idempotency_key",
    "the Idempotency-Key must be 16 to 128 characters of A-Z, a-z, 0-9, '-', '.', '_', '~', ':', '+', '/' or '=', given once",
);
pub(super) const INVALID_BODY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_body",
    "the body is not a Job submission this API accepts",
);
const INVALID_ROUTE_BODY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_body",
    "the body is not a request this route accepts",
);
const KEY_CONFLICT: Refusal = Refusal::new(
    StatusCode::CONFLICT,
    "idempotency_key_conflict",
    "the Idempotency-Key was used for a different request; nothing was submitted",
);
const DRAFT_NOT_ADMISSION: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "draft_receipt_not_admission",
    "this key identifies draft creation, not execution admission; replay POST /api/v1/jobs with the original body and Composer context, or read the draft through the Jobs endpoint",
);
const UNCERTAIN: Refusal = Refusal::new(
    StatusCode::INTERNAL_SERVER_ERROR,
    "admission_uncertain",
    "whether the Job was admitted is unknown; it is not submitted again; look the key up later",
);
const TOO_MANY_UNRESOLVED: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "too_many_submissions",
    "too many submissions are unresolved; nothing was submitted; retry later",
);
const PROJECT_REQUIRED: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "project_required",
    "the selected Agent has Workspace access, which needs a Project; nothing was submitted",
);
const PROJECT_MISMATCH: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "project_mismatch",
    "a conversation keeps the Project of its first turn; nothing was submitted",
);
const CONFIGURATION_REFUSED: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "configuration_refused",
    "the selected configuration cannot run this Job; nothing was admitted",
);

const PENDING_LIMIT_REACHED: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "pending_limit_reached",
    "OCG holds as many pending Jobs as it admits at once; nothing was admitted; retry after pending work drains",
);
const STORAGE_REFUSED: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "storage_refused",
    "storage refused the Job; nothing was admitted",
);
const TOOLS_NOT_SUPPORTED: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "tools_not_supported",
    "the selected LLM Profile does not declare the tools capability, but the Agent has a Workspace tool grant; nothing was submitted",
);
const ATTACHMENT_NOT_FOUND: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "attachment_not_found",
    "no such uploaded image Attachment; nothing was submitted",
);
const ATTACHMENT_UNAVAILABLE: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "attachment_unavailable",
    "an Attachment's content is no longer available; nothing was submitted",
);

pub(super) fn text(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty()
        && value.len() <= max_bytes
        && !value
            .chars()
            .any(|character| character.is_control() && !matches!(character, '\t' | '\n' | '\r'))
}

fn sha256(context: Context) -> [u8; 32] {
    context
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 has 32 bytes")
}

pub(super) fn idempotency_key(headers: &HeaderMap) -> Result<SubmissionKey, Refusal> {
    let mut values = headers.get_all(IDEMPOTENCY_KEY);
    let value = values.next().ok_or(KEY_REQUIRED)?;
    let key = value.as_bytes();
    if values.next().is_some()
        || !(MIN_KEY_CHARS..=MAX_KEY_CHARS).contains(&key.len())
        || !key
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~:+/=".contains(byte))
    {
        return Err(INVALID_KEY);
    }
    Ok(digest_key(key))
}

pub(super) fn digest_key(key: &[u8]) -> SubmissionKey {
    let mut context = Context::new(&SHA256);
    context.update(KEY_DOMAIN);
    context.update(key);
    SubmissionKey::from_digest(sha256(context))
}

#[derive(Clone, Debug)]
enum Outcome {
    Admitted { job: JobId, created: bool },
    Conflict,
    Refused(Refusal),
    Uncertain,
}

struct Unresolved {
    fingerprint: RequestFingerprint,
    generation: u64,
    phase: Phase,
}

struct Waiter {
    fingerprint: RequestFingerprint,
    outcome: flume::Sender<Outcome>,
}

enum Phase {
    Resolving(Vec<Waiter>),
    Admitting(Vec<Waiter>),
    Uncertain { epoch: u64 },
}

fn join(waiters: &mut Vec<Waiter>, fingerprint: RequestFingerprint) -> flume::Receiver<Outcome> {
    waiters.retain(|waiter| !waiter.outcome.is_disconnected());
    let (sender, outcome) = flume::bounded(1);
    waiters.push(Waiter {
        fingerprint,
        outcome: sender,
    });
    outcome
}

#[derive(Default)]
struct State {
    unresolved: HashMap<SubmissionKey, Unresolved>,
    next_generation: u64,
}

#[derive(Default)]
pub(super) struct Registry {
    state: Mutex<State>,
}

enum Claim {
    Owner {
        generation: u64,
        outcome: flume::Receiver<Outcome>,
    },
    Waiting(flume::Receiver<Outcome>),
    Conflict,
    Uncertain {
        generation: u64,
        epoch: u64,
    },
    TooMany,
}

enum Local {
    Resolving,
    Admitting,
    Uncertain { generation: u64, epoch: u64 },
}

impl Registry {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn claim(&self, key: SubmissionKey, fingerprint: RequestFingerprint) -> Claim {
        let mut state = self.state();
        if let Some(entry) = state.unresolved.get_mut(&key) {
            return match &mut entry.phase {
                Phase::Resolving(waiters) => Claim::Waiting(join(waiters, fingerprint)),
                _ if entry.fingerprint != fingerprint => Claim::Conflict,
                Phase::Admitting(waiters) => Claim::Waiting(join(waiters, fingerprint)),
                Phase::Uncertain { epoch } => Claim::Uncertain {
                    generation: entry.generation,
                    epoch: *epoch,
                },
            };
        }
        if state.unresolved.len() >= MAX_UNRESOLVED {
            return Claim::TooMany;
        }
        state.next_generation += 1;
        let generation = state.next_generation;
        let mut waiters = Vec::new();
        let outcome = join(&mut waiters, fingerprint);
        state.unresolved.insert(
            key,
            Unresolved {
                fingerprint,
                generation,
                phase: Phase::Resolving(waiters),
            },
        );
        Claim::Owner {
            generation,
            outcome,
        }
    }

    fn local(&self, key: SubmissionKey) -> Option<Local> {
        self.state()
            .unresolved
            .get(&key)
            .map(|entry| match entry.phase {
                Phase::Resolving(_) => Local::Resolving,
                Phase::Admitting(_) => Local::Admitting,
                Phase::Uncertain { epoch } => Local::Uncertain {
                    generation: entry.generation,
                    epoch,
                },
            })
    }

    fn finish(
        &self,
        key: SubmissionKey,
        generation: u64,
        outcome: impl Fn(RequestFingerprint) -> Outcome,
    ) {
        let mut state = self.state();
        if state
            .unresolved
            .get(&key)
            .is_some_and(|entry| entry.generation == generation)
            && let Some(entry) = state.unresolved.remove(&key)
            && let Phase::Resolving(waiters) | Phase::Admitting(waiters) = entry.phase
        {
            for waiter in waiters {
                waiter.outcome.try_send(outcome(waiter.fingerprint)).ok();
            }
        }
    }

    fn admitting(&self, key: SubmissionKey, generation: u64) -> bool {
        let mut state = self.state();
        let Some(entry) = state.unresolved.get_mut(&key) else {
            return false;
        };
        if entry.generation != generation {
            return false;
        }
        let Phase::Resolving(waiters) = &mut entry.phase else {
            return false;
        };
        let owner = entry.fingerprint;
        let (kept, refused): (Vec<_>, Vec<_>) = std::mem::take(waiters)
            .into_iter()
            .partition(|waiter| waiter.fingerprint == owner);
        for waiter in refused {
            waiter.outcome.try_send(Outcome::Conflict).ok();
        }
        entry.phase = Phase::Admitting(kept);
        true
    }

    fn uncertain(&self, key: SubmissionKey, generation: u64, epoch: u64) {
        let mut state = self.state();
        if let Some(entry) = state.unresolved.get_mut(&key)
            && entry.generation == generation
        {
            let phase = std::mem::replace(&mut entry.phase, Phase::Uncertain { epoch });
            if let Phase::Resolving(waiters) | Phase::Admitting(waiters) = phase {
                for waiter in waiters {
                    waiter.outcome.try_send(Outcome::Uncertain).ok();
                }
            }
        }
    }

    fn forget(&self, key: SubmissionKey, generation: u64) {
        let mut state = self.state();
        if state.unresolved.get(&key).is_some_and(|entry| {
            entry.generation == generation && matches!(entry.phase, Phase::Uncertain { .. })
        }) {
            state.unresolved.remove(&key);
        }
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(tag = "status", rename_all = "snake_case")]
#[ts(rename = "Admission")]
pub(crate) enum AdmissionView {
    Admitted {
        job: String,
        conversation: Option<String>,
        seq: u32,
        joined: bool,
        model: String,
        kept: bool,
    },
    Pending {
        job: Option<String>,
    },
    Uncertain {
        job: Option<String>,
    },
    NotFound {
        job: Option<String>,
    },
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "AdmissionResponse")]
pub(crate) struct AdmissionResponseView {
    admission: AdmissionView,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Append")]
pub(crate) struct AppendView {
    conversation: String,
    turn: String,
    seq: u32,
    joined: bool,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Stop")]
pub(crate) struct StopView {
    conversation: String,
    status: String,
    record_seq: Option<u32>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Compaction")]
pub(crate) struct CompactionView {
    conversation: String,
    status: String,
    job: Option<String>,
    system_conversation: Option<String>,
    through: Option<String>,
    subsequent: bool,
    reason: Option<String>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ApprovalDecision")]
pub(crate) struct ApprovalDecisionView {
    approval: (String, u32, u32),
    decision: String,
    turn: String,
    seq: u32,
    joined: bool,
}

#[derive(serde::Deserialize, serde::Serialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename = "ApprovalAssessmentState")]
pub(crate) enum ApprovalAssessmentStateView {
    Pending,
    Running,
    Completed,
    Failed,
    Unavailable,
}

#[derive(serde::Deserialize, serde::Serialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
#[ts(rename = "ApprovalAssessment")]
pub(crate) struct ApprovalAssessmentView {
    state: ApprovalAssessmentStateView,
    confidence: Option<f64>,
    minimum_confidence: f64,
}

#[derive(serde::Deserialize, serde::Serialize, ts_rs::TS)]
#[ts(rename = "RecoveryTarget")]
pub(crate) struct RecoveryTargetView {
    provider: String,
    model: String,
    destination: Option<String>,
    effort: Option<String>,
    confirmation: String,
}

#[derive(serde::Deserialize, serde::Serialize, ts_rs::TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[ts(rename = "Card")]
pub(crate) enum CardView {
    Paused {
        conversation: String,
        parent: Option<String>,
        waiting: Vec<String>,
    },
    Dispatch {
        conversation: String,
        parent: Option<String>,
        approval: (String, u32, u32),
        tool: String,
        arguments: String,
    },
    RoutedPlan {
        conversation: String,
        parent: Option<String>,
        approval: (String, u32, u32),
        tool: String,
        arguments: String,
        confirmation: Option<String>,
        routing_error: Option<String>,
    },
    RoutedRecovery {
        conversation: String,
        parent: Option<String>,
        turn: String,
        title: String,
        failure: String,
        outcome_unknown: bool,
        retry_original: bool,
        alternate: Option<RecoveryTargetView>,
    },
    Approval {
        conversation: String,
        parent: Option<String>,
        approval: (String, u32, u32),
        tool: String,
        arguments: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        assessment: Option<ApprovalAssessmentView>,
    },
    Question {
        conversation: String,
        parent: Option<String>,
        approval: (String, u32, u32),
        tool: String,
        question: String,
    },
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Cards")]
pub(crate) struct CardsView {
    conversation: String,
    cards: Vec<CardView>,
}

fn admission(admission: AdmissionView) -> Value {
    envelope(serde_json::json!(AdmissionResponseView { admission }))
}

pub(super) async fn submit_decision(
    shared: &Arc<Shared>,
    key: SubmissionKey,
    request: DecisionJobRequest,
) -> Result<Reply, Refusal> {
    let fingerprint = request.fingerprint();
    let admission_value =
        move |job: JobId| async move { admitted_job_value(shared, key, job).await };
    for _ in 0..2 {
        let (outcome, owner) = match shared.submissions.claim(key, fingerprint) {
            Claim::Conflict => return Err(KEY_CONFLICT),
            Claim::TooMany => return Err(TOO_MANY_UNRESOLVED),
            Claim::Uncertain { generation, epoch } => {
                match reconcile(shared, key, generation, epoch).await {
                    Reconciled::Recorded(record) if record.fingerprint == fingerprint => {
                        return Ok(Reply::new(
                            StatusCode::OK,
                            admission_value(record.job).await?,
                        ));
                    }
                    Reconciled::Recorded(_) => return Err(KEY_CONFLICT),
                    Reconciled::Absent => continue,
                    Reconciled::Unresolved => return Err(UNCERTAIN),
                }
            }
            Claim::Waiting(outcome) => (outcome, false),
            Claim::Owner {
                generation,
                outcome,
            } => {
                ntex::rt::spawn(admit(shared.clone(), key, generation, fingerprint, request));
                (outcome, true)
            }
        };
        let waited = ntex::time::timeout(shared.admission_wait, outcome.recv_async()).await;
        return match waited {
            Ok(Ok(Outcome::Admitted { job, created })) => Ok(Reply::new(
                if created && owner {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                admission_value(job).await?,
            )),
            Ok(Ok(Outcome::Conflict)) => Err(KEY_CONFLICT),
            Ok(Ok(Outcome::Refused(refusal))) => Err(refusal),
            Ok(Ok(Outcome::Uncertain) | Err(_)) => Err(UNCERTAIN),
            Err(()) => Ok(Reply::new(
                StatusCode::ACCEPTED,
                admission(AdmissionView::Pending { job: None }),
            )),
        };
    }
    Err(UNCERTAIN)
}

pub(super) async fn lookup(shared: &Shared, key: SubmissionKey) -> Result<Reply, Refusal> {
    let found = match shared.submissions.local(key) {
        Some(Local::Resolving) => match shared.database.submission(key).await? {
            Some(record) => Some(record),
            None => {
                return Ok(Reply::ok(admission(AdmissionView::Pending { job: None })));
            }
        },
        Some(Local::Admitting) => {
            return Ok(Reply::ok(admission(AdmissionView::Pending { job: None })));
        }
        Some(Local::Uncertain { generation, epoch }) => {
            match reconcile(shared, key, generation, epoch).await {
                Reconciled::Recorded(record) => Some(record),
                Reconciled::Absent => None,
                Reconciled::Unresolved => {
                    return Ok(Reply::ok(admission(AdmissionView::Uncertain { job: None })));
                }
            }
        }
        None => shared.database.submission(key).await?,
    };
    if found.as_ref().is_some_and(|record| record.seq == 0) {
        return Err(DRAFT_NOT_ADMISSION);
    }
    Ok(Reply::ok(match found {
        Some(record) => admitted_job_value(shared, key, record.job).await?,
        None => admission(AdmissionView::NotFound { job: None }),
    }))
}

enum Reconciled {
    Recorded(SubmissionRecord),
    Absent,
    Unresolved,
}

async fn reconcile(shared: &Shared, key: SubmissionKey, generation: u64, epoch: u64) -> Reconciled {
    // A newer epoch rules out a late commit by the worker that received this submission.
    let reading_in = shared.database.epoch();
    match shared.database.submission(key).await {
        Ok(Some(record)) => {
            shared.submissions.forget(key, generation);
            Reconciled::Recorded(record)
        }
        Ok(None) if reading_in > epoch => {
            shared.submissions.forget(key, generation);
            Reconciled::Absent
        }
        Ok(None) | Err(_) => Reconciled::Unresolved,
    }
}

async fn admit(
    shared: Arc<Shared>,
    key: SubmissionKey,
    generation: u64,
    fingerprint: RequestFingerprint,
    request: DecisionJobRequest,
) {
    let registry = &shared.submissions;
    let finish = |outcome: Outcome| registry.finish(key, generation, |_| outcome.clone());
    let recorded = shared.database.submission(key).await;

    match recorded {
        Ok(Some(record)) => {
            return registry.finish(key, generation, |request| {
                if request == record.fingerprint {
                    Outcome::Admitted {
                        job: record.job,
                        created: false,
                    }
                } else {
                    Outcome::Conflict
                }
            });
        }
        Ok(None) => {
            if !registry.admitting(key, generation) {
                return;
            }
        }
        Err(error) => {
            let refusal = Refusal::from(error);
            return finish(Outcome::Refused(refusal));
        }
    }
    admit_decision(&shared, key, generation, fingerprint, request, finish).await
}

const DECISION_CAPABILITY_UNSATISFIABLE: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "decision_capability_unsatisfiable",
    "no Pool Executor supports this Decision capability; nothing was submitted",
);
const INVALID_DECISION_REQUEST: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "invalid_decision_request",
    "the request is not a typed decision this API accepts",
);

#[derive(Clone, Debug, PartialEq)]
pub(super) struct DecisionJobRequest {
    reasoning_effort: Option<crate::db::entities::ReasoningEffort>,
    decision_agent: ProfileId,
    decision_model: ProfileId,
    request: crate::db::entities::DecisionRequest,
    name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecisionSubmissionInput {
    reasoning_effort: Option<String>,
    decision_agent: String,
    decision_model: String,
    request: crate::db::entities::DecisionRequest,
    #[serde(default)]
    name: Option<String>,
}

impl DecisionJobRequest {
    pub(super) fn parse(body: &[u8]) -> Result<Self, Refusal> {
        let wire: DecisionSubmissionInput =
            serde_json::from_slice(body).map_err(|_| INVALID_DECISION_REQUEST)?;
        let decision_agent = crate::db::entities::parse_entity_id(&wire.decision_agent)
            .map(ProfileId::new)
            .ok_or(INVALID_DECISION_REQUEST)?;
        let decision_model = crate::db::entities::parse_entity_id(&wire.decision_model)
            .map(ProfileId::new)
            .ok_or(INVALID_DECISION_REQUEST)?;
        if wire
            .name
            .as_deref()
            .is_some_and(|name| !text(name, MAX_NAME_BYTES))
        {
            return Err(INVALID_DECISION_REQUEST);
        }
        let request = wire.request;
        if serde_json::to_vec(&request)
            .map(|bytes| bytes.len() > crate::db::entities::MAX_DECISION_REQUEST_BYTES)
            .unwrap_or(true)
        {
            return Err(INVALID_DECISION_REQUEST);
        }
        let reasoning_effort = wire
            .reasoning_effort
            .as_deref()
            .map(|value| {
                crate::db::entities::ReasoningEffort::parse(value).ok_or(INVALID_DECISION_REQUEST)
            })
            .transpose()?;
        Ok(Self {
            reasoning_effort,
            decision_agent,
            decision_model,
            request,
            name: wire.name,
        })
    }

    fn fingerprint(&self) -> RequestFingerprint {
        let mut context = Context::new(&SHA256);
        context.update(DECISION_REQUEST_DOMAIN);
        context.update(&self.decision_agent.get().to_le_bytes());
        context.update(&self.decision_model.get().to_le_bytes());
        match &self.name {
            None => context.update(&[0]),
            Some(name) => {
                context.update(&[1]);
                context.update(&(name.len() as u64).to_le_bytes());
                context.update(name.as_bytes());
            }
        }
        let request = serde_json::to_vec(&self.request).unwrap_or_default();
        context.update(&(request.len() as u64).to_le_bytes());
        context.update(&request);
        if let Some(effort) = self.reasoning_effort {
            context.update(&[2]);
            context.update(effort.as_str().as_bytes());
        }
        RequestFingerprint::from_digest(sha256(context))
    }
}

async fn admit_decision(
    shared: &Arc<Shared>,
    key: SubmissionKey,
    generation: u64,
    fingerprint: RequestFingerprint,
    request: DecisionJobRequest,
    finish: impl Fn(Outcome),
) {
    let submission = Some(Submission { key, fingerprint });
    let configuration = ExecutionConfiguration {
        reasoning_effort: request.reasoning_effort,
        agent_profile: Some(request.decision_agent),
        llm_profile: request.decision_model,
    };
    let admitted = shared
        .database
        .submit_decision(
            request.name.clone(),
            configuration,
            request.request.clone(),
            submission,
        )
        .await;
    match admitted {
        Ok((_, appended)) => finish(Outcome::Admitted {
            job: appended.turn,
            created: true,
        }),
        Err(DatabaseError::Rejected(Violation::SubmissionKeyUsed { job, same_request })) => {
            finish(if same_request {
                Outcome::Admitted {
                    job,
                    created: false,
                }
            } else {
                Outcome::Conflict
            })
        }
        Err(DatabaseError::Rejected(Violation::InvalidValue("capability_unsatisfiable", _))) => {
            finish(Outcome::Refused(DECISION_CAPABILITY_UNSATISFIABLE))
        }
        Err(DatabaseError::OutcomeUnknown { operation, .. }) => {
            shared
                .submissions
                .uncertain(key, generation, operation.epoch())
        }
        Err(error) => finish(Outcome::Refused(not_admitted(&error))),
    }
}

fn not_admitted(error: &DatabaseError) -> Refusal {
    match error {
        DatabaseError::Rejected(Violation::ToolsNotSupported) => TOOLS_NOT_SUPPORTED,
        DatabaseError::Rejected(Violation::ProjectRequired) => PROJECT_REQUIRED,
        DatabaseError::Rejected(Violation::ProjectMismatch) => PROJECT_MISMATCH,
        DatabaseError::Rejected(Violation::InvalidValue("dependencies", _)) => Refusal::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "job_dependencies_refused",
            "the new turn cannot depend on the selected Jobs; nothing was admitted",
        ),
        DatabaseError::Rejected(Violation::PendingJobsLimit { .. }) => PENDING_LIMIT_REACHED,
        DatabaseError::Rejected(violation) => match violation {
            Violation::InvalidValue(field, reason) => {
                Refusal::new(StatusCode::UNPROCESSABLE_ENTITY, field, reason)
            }
            Violation::PlanRequired => Refusal::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "job_plan",
                "project decision policy requires job_plan before side-effecting tools",
            ),
            Violation::DelegationRequired => Refusal::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "job_plan",
                "project decision policy requires delegation through job_plan",
            ),
            Violation::PlanRequiredLowConfidence => Refusal::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "job_plan",
                "planning decision confidence is missing or below the policy minimum. Call job_plan first",
            ),
            Violation::NotFound(_) => Refusal::new(
                StatusCode::NOT_FOUND,
                "record_not_found",
                "a referenced record was not found",
            )
            .with_reason(violation.to_string()),
            Violation::ConnectionHeaders { .. }
            | Violation::WrongConfigKind { .. }
            | Violation::NotAConfiguredTarget { .. } => {
                CONFIGURATION_REFUSED.with_reason(violation.to_string())
            }
            violation => Refusal::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "submission_refused",
                "the Job submission was refused",
            )
            .with_reason(violation.to_string()),
        },
        DatabaseError::ShuttingDown => SHUTTING_DOWN,
        DatabaseError::QueueFull | DatabaseError::ReadQueueFull => DATABASE_BUSY,
        DatabaseError::DiskProtected(_)
        | DatabaseError::RefusedByDiskProtection { .. }
        | DatabaseError::InsufficientSpace { .. }
        | DatabaseError::RolledBack(_)
        | DatabaseError::NeverExecuted { .. } => STORAGE_REFUSED,
        DatabaseError::ReadsClosed
        | DatabaseError::ReadsStorageFailed(_)
        | DatabaseError::ReadInterrupted
        | DatabaseError::ReadPoolStopped
        | DatabaseError::Read(_) => DATABASE_UNAVAILABLE,
        DatabaseError::MaintenanceQueueFull
        | DatabaseError::StorageUnavailable(_)
        | DatabaseError::OutcomeUnknown { .. }
        | DatabaseError::UnknownOperation(_)
        | DatabaseError::Startup(_)
        | DatabaseError::Configuration(_)
        | DatabaseError::InsufficientStartupSpace(_)
        | DatabaseError::Open(_)
        | DatabaseError::AttachmentStore(_)
        | DatabaseError::WorkerPanicked => INTERNAL,
    }
}

fn conversation_refusal(code: &'static str) -> Refusal {
    Refusal::new(
        if matches!(code, "conversation_not_found" | "approval_not_found") {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::UNPROCESSABLE_ENTITY
        },
        code,
        "conversation action refused",
    )
}

pub(super) async fn compact(
    shared: &Shared,
    conversation: JobId,
    key: SubmissionKey,
    body: &[u8],
) -> Result<Reply, Refusal> {
    let value: Value = serde_json::from_slice(body).map_err(|_| INVALID_ROUTE_BODY)?;
    let object = value.as_object().ok_or(INVALID_ROUTE_BODY)?;
    if object.len() != 1 {
        return Err(INVALID_ROUTE_BODY);
    }
    let model = object
        .get("model")
        .and_then(Value::as_str)
        .ok_or(INVALID_ROUTE_BODY)?;
    let model = crate::db::entities::parse_entity_id(model).ok_or(INVALID_ROUTE_BODY)?;
    let fingerprint = RequestFingerprint::from_digest({
        let mut context = Context::new(&SHA256);
        context.update(conversation.to_string().as_bytes());
        context.update(&[0]);
        context.update(&model.to_le_bytes());
        sha256(context)
    });
    let result = shared
        .database
        .request_compaction(
            conversation,
            ConfigId::new(model),
            Submission { key, fingerprint },
        )
        .await
        .map_err(action_error)?;
    let wire = match result {
        crate::db::entities::CompactionRequest::Prepared {
            job,
            conversation: child,
            through,
            subsequent,
            already,
        } => CompactionView {
            conversation: conversation.to_string(),
            status: if already { "already" } else { "queued" }.to_owned(),
            job: Some(job.to_string()),
            system_conversation: Some(child.to_string()),
            through: Some(through.to_string()),
            subsequent,
            reason: None,
        },
        crate::db::entities::CompactionRequest::Noop { reason } => CompactionView {
            conversation: conversation.to_string(),
            status: "noop".to_owned(),
            job: None,
            system_conversation: None,
            through: None,
            subsequent: false,
            reason: Some(reason.to_owned()),
        },
    };
    Ok(Reply::ok(envelope(serde_json::json!(wire))))
}

pub(super) async fn stop_compaction(
    shared: &Shared,
    conversation: JobId,
    summary: JobId,
    body: &[u8],
) -> Result<Reply, Refusal> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Stop {}

    let Stop {} = serde_json::from_slice(body).map_err(|_| INVALID_ROUTE_BODY)?;
    let result = shared
        .database
        .stop_compaction(conversation, summary)
        .await
        .map_err(|error| match error {
            DatabaseError::Rejected(Violation::NotFound(crate::db::entities::RecordRef::Job(
                _,
            ))) => super::JOB_NOT_FOUND,
            other => action_error(other),
        })?;
    for &token in &result.running {
        shared.native_stops.cancel(token);
    }
    let requested = !result.running.is_empty() || !result.ended.is_empty();
    Ok(Reply::new(
        if requested {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        },
        envelope(serde_json::json!(StopView {
            conversation: conversation.to_string(),
            status: if requested {
                "requested"
            } else {
                "already_settled"
            }
            .to_owned(),
            record_seq: None,
        })),
    ))
}

pub(super) async fn action(
    shared: &Shared,
    conversation: JobId,
    action: &str,
    body: &[u8],
) -> Result<Reply, Refusal> {
    use crate::db::entities::Actor;
    let value: Value = serde_json::from_slice(body).map_err(|_| INVALID_ROUTE_BODY)?;
    let object = value.as_object().ok_or(INVALID_ROUTE_BODY)?;
    if action == "retry" {
        let confirmation = object
            .get("recovery_confirmation")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| {
                        value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
                    .ok_or(INVALID_ROUTE_BODY)
            })
            .transpose()?;
        if object.len() != 1 + usize::from(confirmation.is_some()) {
            return Err(INVALID_ROUTE_BODY);
        }
        let turn = super::routing::job_id(
            object
                .get("turn")
                .and_then(Value::as_str)
                .ok_or(INVALID_ROUTE_BODY)?,
        )?;
        let appended = match confirmation {
            Some(confirmation) => {
                shared
                    .database
                    .retry_routed_target(conversation, turn, confirmation.to_owned())
                    .await
            }
            None => shared.database.retry(conversation, turn, Actor::User).await,
        }
        .map_err(action_error)?;
        return Ok(Reply::ok(envelope(serde_json::json!(AppendView {
            conversation: conversation.to_string(),
            turn: appended.turn.to_string(),
            seq: appended.seq,
            joined: appended.joined,
        }))));
    }
    let failed_turn = object
        .get("failed_turn")
        .map(|value| super::routing::job_id(value.as_str().ok_or(INVALID_ROUTE_BODY)?))
        .transpose()?;
    if object.len() != usize::from(action == "close" && failed_turn.is_some()) {
        return Err(INVALID_ROUTE_BODY);
    }
    let result = match action {
        "stop" => shared.database.stop_turn(conversation, Actor::User).await,
        "close" => match failed_turn {
            Some(turn) => {
                shared
                    .database
                    .finish_routed_failure(conversation, turn)
                    .await
            }
            None => shared.database.close(conversation, Actor::User).await,
        },
        "hold" => shared.database.hold(conversation, Actor::User).await,
        "unhold" => shared.database.unhold(conversation, Actor::User).await,
        _ => return Err(INVALID_ROUTE_BODY),
    }
    .map_err(action_error)?;
    for token in &result.running {
        shared.native_stops.cancel(*token);
    }
    if let Err(error) = shared
        .database
        .settle_child_turns(result.ended.clone())
        .await
    {
        log::warn!("the parents of the turns an action ended were not told: {error}");
    }
    if result.already {
        return Ok(Reply::ok(envelope(serde_json::json!(StopView {
            conversation: conversation.to_string(),
            status: if result.settled {
                "already_settled"
            } else {
                "already_closing"
            }
            .to_owned(),
            record_seq: result.record_seq,
        }))));
    }
    let changed = action != "stop" || !result.running.is_empty() || !result.ended.is_empty();
    Ok(Reply::new(
        if changed {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        },
        envelope(serde_json::json!(StopView {
            conversation: conversation.to_string(),
            status: if changed {
                "requested"
            } else {
                "already_settled"
            }
            .to_owned(),
            record_seq: result.record_seq,
        })),
    ))
}
fn action_error(error: DatabaseError) -> Refusal {
    match error {
        DatabaseError::Rejected(Violation::ProjectRequired) => PROJECT_REQUIRED,
        DatabaseError::Rejected(reason @ Violation::SummarySourceCorrupt { .. }) => Refusal::new(
            StatusCode::CONFLICT,
            "summary_source_corrupt",
            "The stored source cannot be used for a summary.",
        )
        .with_reason(reason.to_string()),
        DatabaseError::Rejected(Violation::NotFound(
            crate::db::entities::RecordRef::Attachment(_),
        )) => ATTACHMENT_NOT_FOUND,
        DatabaseError::Rejected(Violation::AttachmentCleanedUp(_)) => ATTACHMENT_UNAVAILABLE,
        DatabaseError::Rejected(Violation::InvalidValue("turn_input" | "queued_message", _)) => {
            Refusal::new(
                StatusCode::CONFLICT,
                "queued_message_unavailable",
                "the queued message has started, settled, or been withdrawn; refresh the conversation",
            )
        }
        DatabaseError::Rejected(Violation::InvalidValue(code, reason)) => {
            conversation_refusal(code).with_message(reason)
        }
        DatabaseError::Rejected(Violation::NotFound(_)) => {
            conversation_refusal("conversation_not_found")
        }
        error => error.into(),
    }
}

async fn admitted_job_value(
    shared: &Shared,
    key: SubmissionKey,
    job: JobId,
) -> Result<Value, Refusal> {
    let record = shared.database.submission(key).await?.ok_or(INTERNAL)?;
    let Some(details) = shared.database.mutable_job_details(job, None).await? else {
        return Err(INTERNAL);
    };
    let model = match details.record.job.frozen.as_ref().ok_or(INTERNAL)? {
        crate::db::entities::MutableFrozenConfiguration::Generative(frozen) => {
            frozen.llm.config.model.clone()
        }
        crate::db::entities::MutableFrozenConfiguration::Decision(frozen) => {
            frozen.model.model.clone()
        }
    };
    let kept = details
        .record
        .outcome
        .as_ref()
        .is_some_and(|outcome| outcome.kind == crate::db::entities::OutcomeKind::Cancelled);
    Ok(admission(AdmissionView::Admitted {
        job: job.to_string(),
        conversation: Some(details.record.job.parent_id.to_string()),
        seq: record.seq,
        joined: record.seq > 1,
        model,
        kept,
    }))
}

pub(super) async fn decide(
    shared: &Shared,
    approval: crate::db::entities::ToolCallRef,
    body: &[u8],
) -> Result<Reply, Refusal> {
    use crate::db::entities::ApprovalDecision;
    let value: Value = serde_json::from_slice(body).map_err(|_| INVALID_ROUTE_BODY)?;
    let object = value
        .as_object()
        .filter(|object| object.len() == 1)
        .ok_or(INVALID_ROUTE_BODY)?;
    let (decision, name) = if let Some(answer) = object.get("answer") {
        (
            ApprovalDecision::Answered {
                text: answer.as_str().ok_or(INVALID_ROUTE_BODY)?.to_owned(),
            },
            "answered",
        )
    } else {
        match object.get("decision").and_then(Value::as_str) {
            Some("approve") => (ApprovalDecision::Approved, "approved"),
            Some("reject") => (ApprovalDecision::Rejected, "rejected"),
            _ => return Err(INVALID_ROUTE_BODY),
        }
    };
    let appended = shared
        .database
        .decide_approval(approval, decision)
        .await
        .map_err(action_error)?;
    Ok(Reply::ok(envelope(serde_json::json!(
        ApprovalDecisionView {
            approval: (
                approval.job.to_string(),
                approval.request.get(),
                approval.index,
            ),
            decision: name.to_owned(),
            turn: appended.turn.to_string(),
            seq: appended.seq,
            joined: appended.joined,
        }
    ))))
}

pub(super) async fn cards(shared: &Shared, conversation: JobId) -> Result<Reply, Refusal> {
    let cards = shared
        .database
        .conversation_cards(conversation)
        .await?
        .ok_or_else(|| conversation_refusal("conversation_not_found"))?
        .into_iter()
        .map(serde_json::from_value)
        .collect::<Result<Vec<CardView>, _>>()
        .map_err(|_| INTERNAL)?;
    Ok(Reply::ok(envelope(serde_json::json!(CardsView {
        conversation: conversation.to_string(),
        cards,
    }))))
}

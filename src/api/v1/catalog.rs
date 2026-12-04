use super::contracts::{CompactionPolicyInput, compaction_policy_view, envelope};
use ntex::web::HttpRequest;
use serde_json::Value;

use super::{
    INCONSISTENT_RECORD, INVALID_REQUEST, JOB_NOT_FOUND, NOT_FOUND, Refusal, Reply, Shared,
    dashboard, decimal, profiles, routing, submissions,
};
use crate::ai::compact::reserved_output_tokens;
use crate::db::entities::{
    ConfigBody, ConfigKind, ConversationSearchScope, DependencyCondition, DependencyState, JobEdit,
    JobId, JobTree, LlmTransport, ProfileId, RecordRef, Recurrence, TreeFacts, TreeNode, Violation,
};
use crate::db::{DatabaseError, DatabaseHandle};

pub(super) const MAX_CONVERSATION_PAGE: usize = 100;
const DEFAULT_CONVERSATION_PAGE: usize = 20;

pub(super) fn page_query<T>(
    query: &str,
    parse_before: impl Fn(&str) -> Result<T, Refusal>,
) -> Result<(Option<T>, usize), Refusal> {
    page_query_with(
        query,
        parse_before,
        DEFAULT_CONVERSATION_PAGE,
        MAX_CONVERSATION_PAGE,
        |_, _| Err(INVALID_REQUEST),
    )
}

fn page_query_with<T>(
    query: &str,
    parse_before: impl Fn(&str) -> Result<T, Refusal>,
    default_limit: usize,
    max_limit: usize,
    mut extra: impl FnMut(&str, &str) -> Result<(), Refusal>,
) -> Result<(Option<T>, usize), Refusal> {
    let (mut before, mut limit) = (None, None);
    if !query.is_empty() {
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').ok_or(INVALID_REQUEST)?;
            match key {
                "before" if before.is_none() => {
                    before = Some(parse_before(value)?);
                }
                "limit" if limit.is_none() => {
                    limit = Some(
                        decimal::<usize>(value)
                            .filter(|limit| (1..=max_limit).contains(limit))
                            .ok_or(INVALID_REQUEST)?,
                    );
                }
                _ => extra(key, value)?,
            }
        }
    }
    Ok((before, limit.unwrap_or(default_limit)))
}

const MAX_SEARCH_QUERY_BYTES: usize = 500;
const MAX_SEARCH_TERMS: usize = 10;

pub(super) struct ConversationQuery {
    pub(super) terms: Vec<String>,
    pub(super) before: Option<JobId>,
    pub(super) limit: usize,
    pub(super) scope: ConversationSearchScope,
}

pub(super) fn conversation_query(
    query: &str,
    search: bool,
    archived: bool,
) -> Result<ConversationQuery, Refusal> {
    let mut terms = None;
    let mut scope = None;
    let parse_extra = |key: &str, value: &str| {
        match key {
            "query" if search && terms.is_none() => terms = Some(search_terms(value)?),
            "scope" if !archived && scope.is_none() => {
                let decoded = decode_query_value(value).ok_or(INVALID_REQUEST)?;
                scope = Some(match decoded.as_str() {
                    "all" => ConversationSearchScope::All,
                    "conversations" => ConversationSearchScope::Conversations,
                    value => ConversationSearchScope::Project(super::projects::project_id(
                        value.strip_prefix("project:").ok_or(INVALID_REQUEST)?,
                    )?),
                });
            }
            _ => return Err(INVALID_REQUEST),
        }
        Ok(())
    };
    let (before, limit) = page_query_with(
        query,
        routing::job_id,
        DEFAULT_CONVERSATION_PAGE,
        MAX_CONVERSATION_PAGE,
        parse_extra,
    )?;
    Ok(ConversationQuery {
        terms: if search {
            terms.ok_or(INVALID_REQUEST)?
        } else {
            Vec::new()
        },
        before,
        limit,
        scope: scope.unwrap_or_default(),
    })
}

pub(super) fn search_terms(raw: &str) -> Result<Vec<String>, Refusal> {
    let decoded = decode_query_value(raw).ok_or(INVALID_REQUEST)?;
    if decoded.len() > MAX_SEARCH_QUERY_BYTES {
        return Err(INVALID_REQUEST);
    }
    let mut terms = Vec::new();
    let mut term = String::new();
    let mut quoted = false;
    for ch in decoded.chars() {
        if ch == '"' {
            quoted = !quoted;
        } else if ch.is_whitespace() && !quoted {
            if !term.is_empty() {
                terms.push(std::mem::take(&mut term).to_lowercase());
            }
        } else {
            term.push(ch);
        }
    }
    if quoted {
        return Err(INVALID_REQUEST);
    }
    if !term.is_empty() {
        terms.push(term.to_lowercase());
    }
    if terms.iter().any(|term| term.trim().is_empty()) {
        return Err(INVALID_REQUEST);
    }
    if terms.is_empty() || terms.len() > MAX_SEARCH_TERMS {
        return Err(INVALID_REQUEST);
    }
    terms.sort();
    terms.dedup();
    if terms.iter().any(|term| term.chars().count() > 50) {
        return Err(INVALID_REQUEST);
    }
    Ok(terms)
}

fn decode_query_value(value: &str) -> Option<String> {
    let mut decoded = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'+' {
            decoded.push(b' ');
        } else if byte == b'%' {
            let high = bytes.next()?;
            let low = bytes.next()?;
            let digit = |byte: u8| (byte as char).to_digit(16).map(|digit| digit as u8);
            decoded.push(digit(high)? * 16 + digit(low)?);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).ok()
}

const MAX_TREE_PAGE: usize = 100;
const DEFAULT_TREE_PAGE: usize = 50;
const MAX_TREE_DEPTH: u8 = 4;
const DEFAULT_TREE_DEPTH: u8 = 2;

pub(super) fn tree_query(query: &str) -> Result<(Option<JobId>, usize, u8), Refusal> {
    let (mut after, mut limit, mut depth) = (None, None, None);
    if !query.is_empty() {
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').ok_or(INVALID_REQUEST)?;
            match key {
                "after" if after.is_none() => {
                    after = Some(routing::job_id(value)?);
                }
                "limit" if limit.is_none() => {
                    limit = Some(
                        decimal::<usize>(value)
                            .filter(|limit| (1..=MAX_TREE_PAGE).contains(limit))
                            .ok_or(INVALID_REQUEST)?,
                    );
                }
                "depth" if depth.is_none() => {
                    depth = Some(
                        decimal::<u8>(value)
                            .filter(|depth| (1..=MAX_TREE_DEPTH).contains(depth))
                            .ok_or(INVALID_REQUEST)?,
                    );
                }
                _ => return Err(INVALID_REQUEST),
            }
        }
    }
    Ok((
        after,
        limit.unwrap_or(DEFAULT_TREE_PAGE),
        depth.unwrap_or(DEFAULT_TREE_DEPTH),
    ))
}

pub(super) const MAX_PROFILE_PAGE: usize = 100;
const DEFAULT_PROFILE_PAGE: usize = 50;

pub(super) fn agent_profile_query(query: &str) -> Result<(Option<ProfileId>, usize), Refusal> {
    page_query_with(
        query,
        profiles::profile_id,
        DEFAULT_PROFILE_PAGE,
        MAX_PROFILE_PAGE,
        |_, _| Err(INVALID_REQUEST),
    )
}

pub(super) async fn job_input(
    database: &DatabaseHandle,
    job: JobId,
    request: &HttpRequest,
) -> Result<Reply, Refusal> {
    {
        let context = super::mutable_jobs::optional_context(request)?;
        match database.mutable_job_details(job, context).await? {
            Some(details) => {
                let record = details.record;
                let configuration = details.configuration.map(ConfigurationView::from);
                let mut body = envelope(serde_json::json!(JobInputView {
                    job: job.to_string(),
                    input: InputView {
                        id: job.to_string(),
                        objective: match &record.job.input.content {
                            crate::db::entities::MutableJobContent::Generative { text, .. } =>
                                Some(text.clone()),
                            crate::db::entities::MutableJobContent::Decision { .. } => None,
                        },
                        submitted_at_us: record.job.submitted_at.map(|time| time.as_unix_micros()),
                        attachments: record
                            .job
                            .input
                            .attachments()
                            .iter()
                            .map(ToString::to_string)
                            .collect(),
                        configuration,
                    },
                }));
                body["input"]["revision"] = serde_json::json!(record.job.revision);
                if let crate::db::entities::MutableJobContent::Decision {
                    request, profile, ..
                } = &record.job.input.content
                {
                    body["input"]["kind"] = serde_json::json!("decision");
                    body["input"]["decision_request"] = serde_json::json!(request);
                    body["input"]["decision_profile"] = serde_json::json!(profile.to_string());
                }
                body["input"]["project"] =
                    serde_json::json!(record.project.map(|project| project.to_string()));
                body["input"]["execution_requirements"] = serde_json::json!(
                    record.job.input.configuration().map(|selection| serde_json::json!({
                        "llm_profile": selection.llm_profile.to_string(),
                        "agent_profile": selection.agent_profile.map(|id| id.to_string()),
                        "reasoning_effort": selection.reasoning_effort.map(|effort| effort.as_str()),
                    }))
                );
                Ok(Reply::ok(body))
            }
            None => Err(JOB_NOT_FOUND),
        }
    }
}

pub(super) fn actor_view(actor: &crate::db::entities::Actor) -> ActorView {
    use crate::db::entities::Actor;
    match actor {
        Actor::Auto => ActorView::Auto,
        Actor::User => ActorView::User,
        Actor::Loop => ActorView::Loop,
        Actor::Agent { conversation } => ActorView::Agent {
            conversation: conversation.to_string(),
        },
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[ts(rename = "TurnEntryKind")]
pub(crate) enum TurnEntryKindView {
    UserMessage {
        text: String,
        attachments: Vec<String>,
    },
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ChildResult")]
pub(crate) struct ChildResultView {
    conversation: String,
    title: String,
    state: super::jobs::SettlementState,
    answer_start_utf16: u32,
    answer_end_utf16: u32,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename = "ChildNoticeKind")]
enum ChildNoticeKindView {
    Progress,
    Help,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ChildNotice")]
pub(crate) struct ChildNoticeView {
    conversation: String,
    title: String,
    kind: ChildNoticeKindView,
    text_start_utf16: u32,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "TurnEntry")]
pub(crate) struct TurnEntryView {
    seq: u32,
    at_us: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    child_results: Option<Vec<ChildResultView>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    child_notice: Option<ChildNoticeView>,
    #[serde(flatten)]
    entry: TurnEntryKindView,
}

pub(super) async fn conversation_children(
    database: &DatabaseHandle,
    conversation: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Reply, Refusal> {
    let records = database
        .conversation_children(conversation, before, limit + 1)
        .await?
        .ok_or(JOB_NOT_FOUND)?;
    let has_more = records.len() > limit;
    let mut children = Vec::new();
    for record in records.iter().take(limit) {
        let c = &record.conversation;
        children.push(ChildView {
            id: c.root_job.to_string(),
            title: c.title.clone(),
            agent: c.agent.map(|id| ProfileId::from(id).to_string()),
            state: c.state.clone(),
            job_state: c.job_state.clone(),
            on_hold: c.on_hold.as_ref().map(|by| HoldView { by: actor_view(by) }),
            keep_open: record.keep_open,
            recurrence: record.recurrence.as_ref().map(recurrence_json),
            origin: match record.origin {
                crate::db::entities::Origin::User => "user",
                crate::db::entities::Origin::Agent { .. } => "agent",
                crate::db::entities::Origin::System => "system",
            }
            .to_owned(),
        });
    }
    Ok(Reply::ok(envelope(serde_json::json!(ChildrenView {
        conversation: conversation.to_string(),
        children,
        has_more,
        next_before: if has_more {
            records
                .get(limit.saturating_sub(1))
                .map(|record| record.conversation.root_job.to_string())
        } else {
            None
        },
    }))))
}
fn recurrence_json(row: &Recurrence) -> RecurrenceView {
    use crate::db::entities::RecurrencePhase;
    let (phase, due) = match row.phase {
        RecurrencePhase::Active => ("active", None),
        RecurrencePhase::WaitingDue { due } => ("waiting_due", Some(due)),
        RecurrencePhase::Halted { .. } => ("halted", None),
    };
    RecurrenceView {
        interval_s: row.interval_s,
        phase: phase.to_owned(),
        due_us: due,
    }
}

fn dependency_views(
    depends_on: &[(JobId, DependencyCondition, DependencyState)],
) -> Vec<DependencyView> {
    depends_on
        .iter()
        .map(|(job, condition, state)| DependencyView {
            job: job.to_string(),
            condition: match condition {
                DependencyCondition::Success => "success",
                DependencyCondition::Settled => "settled",
            }
            .to_owned(),
            state: match state {
                DependencyState::Waiting => "waiting",
                DependencyState::Satisfied => "satisfied",
                DependencyState::Impossible => "impossible",
            }
            .to_owned(),
        })
        .collect()
}

fn tree_node_json(node: &TreeNode, tree: &JobTree) -> TreeNodeView {
    let mut value = TreeNodeView {
        id: node.id.to_string(),
        kind: super::jobs::JobKindView::Turn,
        parent: node.parent_id.map(|id| id.to_string()),
        title: String::new(),
        state: String::new(),
        created_at_us: node.created_at.as_unix_micros(),
        agent: node
            .agent
            .as_ref()
            .map(|(id, _)| ProfileId::from(*id).to_string()),
        agent_name: node.agent.as_ref().and_then(|(_, name)| name.clone()),
        model: None,
        on_hold: None,
        origin: None,
        keep_open: None,
        active_turn: None,
        recurrence: None,
        conversation: None,
        previous: None,
        depends_on: Vec::new(),
        children: node.children.as_ref().map(|children| {
            children
                .iter()
                .map(|index| tree_node_json(&tree.nodes[*index], tree))
                .collect()
        }),
        has_more_children: node.has_more_children,
        next_after: node.next_after.map(|id| id.to_string()),
    };
    match &node.facts {
        TreeFacts::Conversation {
            title,
            state,
            on_hold,
            origin,
            keep_open,
            active_turn,
            recurrence,
            depends_on,
        } => {
            value.kind = super::jobs::JobKindView::Conversation;
            value.depends_on = dependency_views(depends_on);
            value.title = title.clone();
            value.state = (*state).to_owned();
            value.on_hold = on_hold.as_ref().map(|by| HoldView { by: actor_view(by) });
            value.origin = Some((*origin).to_owned());
            value.keep_open = Some(*keep_open);
            value.active_turn = active_turn.as_ref().map(|(id, _, _)| id.to_string());
            value.recurrence = recurrence.as_ref().map(recurrence_json);
            value.model = active_turn.as_ref().map(|(_, llm, model)| ModelView {
                llm_profile: ProfileId::from(*llm).to_string(),
                model: model.clone(),
            });
        }
        TreeFacts::Turn {
            title,
            state,
            conversation,
            previous,
            model,
            depends_on,
        } => {
            value.title = title.clone();
            value.state = (*state).to_owned();
            value.model = Some(ModelView {
                llm_profile: ProfileId::from(model.0).to_string(),
                model: model.1.clone(),
            });
            value.conversation = conversation.map(|id| id.to_string());
            value.previous = previous.map(|id| id.to_string());
            value.depends_on = dependency_views(depends_on);
        }
    }
    value
}

pub(super) async fn job_tree(
    shared: &Shared,
    job: JobId,
    after: Option<JobId>,
    limit: usize,
    depth: u8,
) -> Result<Reply, Refusal> {
    if let Some(details) = shared.database.mutable_job_details(job, None).await? {
        return dashboard::bounded(shared, envelope(serde_json::json!(native_tree(&details))));
    }
    let tree = shared
        .database
        .job_tree(job, after, limit, depth)
        .await?
        .ok_or(JOB_NOT_FOUND)?;
    let root = tree_node_json(&tree.nodes[0], &tree);
    dashboard::bounded(
        shared,
        envelope(serde_json::json!(TreeView {
            job: job.to_string(),
            ancestors: tree.ancestors.iter().map(ToString::to_string).collect(),
            root,
        })),
    )
}

fn native_tree(details: &crate::db::entities::MutableJobDetails) -> TreeView {
    let record = &details.record;
    let job = &record.job;
    let title = super::jobs::mutable_title(job);
    let state = match super::mutable_jobs::phase(record) {
        "executing" => "running",
        other => other,
    };
    TreeView {
        job: job.id.to_string(),
        ancestors: vec![job.parent_id.to_string()],
        root: TreeNodeView {
            id: job.id.to_string(),
            kind: super::jobs::JobKindView::Turn,
            parent: Some(job.parent_id.to_string()),
            title,
            state: state.to_owned(),
            created_at_us: job.created_at.as_unix_micros(),
            agent: None,
            agent_name: None,
            model: details
                .configuration
                .as_ref()
                .map(|configuration| ModelView {
                    llm_profile: configuration.selection.llm_profile.to_string(),
                    model: configuration.model.clone(),
                }),
            on_hold: None,
            origin: None,
            keep_open: None,
            active_turn: None,
            recurrence: None,
            conversation: Some(job.parent_id.to_string()),
            previous: job.previous.map(|id| id.to_string()),
            depends_on: Vec::new(),
            children: Some(Vec::new()),
            has_more_children: false,
            next_after: None,
        },
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "UncertainCall")]
pub(crate) struct UncertainCallView {
    request: u32,
    index: u32,
    tool: String,
    argv: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "CompactionUse")]
pub(crate) struct CompactionUseView {
    artifact: String,
    kind: crate::db::entities::CompactionTrigger,
    at_us: i64,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename = "TurnContentKind")]
enum TurnContentKind {
    Generative,
    Decision,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Turn")]
pub(crate) struct TurnView {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    compaction: Option<CompactionUseView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    native_decision: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    planning_target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    content_kind: Option<TurnContentKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    submitted_at_us: Option<i64>,
    job: super::jobs::JobView,
    entries: Vec<TurnEntryView>,
    configuration: Option<ConfigurationView>,
    outputs: Vec<super::outputs::OutputView>,
    uncertain_calls: Vec<UncertainCallView>,
    outputs_truncated: bool,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Turns")]
pub(crate) struct TurnsView {
    conversation: String,
    turns: Vec<TurnView>,
    has_more: bool,
    next_before: Option<String>,
}

pub(super) async fn conversation_turns(
    database: &DatabaseHandle,
    conversation: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Reply, Refusal> {
    {
        let page = database
            .mutable_conversation_turn_page(conversation, before, limit)
            .await?
            .ok_or(Refusal::new(
                ntex::http::StatusCode::NOT_FOUND,
                "conversation_not_found",
                "conversation does not exist",
            ))?;
        let next_before = page
            .turns
            .last()
            .filter(|_| page.has_more)
            .map(|turn| turn.details.record.job.id.to_string());
        let turns = page
            .turns
            .into_iter()
            .map(|item| {
                let turn = &item.details.record;
                let at = turn
                    .job
                    .submitted_at
                    .ok_or(INCONSISTENT_RECORD)?
                    .as_unix_micros();
                let decision = match &turn.job.input.content {
                    crate::db::entities::MutableJobContent::Generative { .. } => None,
                    crate::db::entities::MutableJobContent::Decision { request, .. } => {
                        let result = item.details.result.as_ref().and_then(|output| output.value.as_ref()).and_then(|value| value.get("decision")).cloned().map(|value| {
                            serde_json::from_value::<crate::db::entities::DecisionResult>(value).map_err(|_| INCONSISTENT_RECORD)
                        }).transpose()?;
                        let skipped = turn.job.submitted_by == crate::db::entities::Actor::Auto
                            && item.details.result.as_ref().and_then(|output| output.code.as_deref())
                                == Some(crate::db::entities::ProjectDecisionConfig::DISABLED_CODE);
                        if turn.outcome.as_ref().is_some_and(|outcome| outcome.kind == crate::db::entities::OutcomeKind::Completed)
                            && result.is_none() && !skipped {
                            return Err(INCONSISTENT_RECORD);
                        }
                        let failure = turn.outcome.as_ref().filter(|outcome| outcome.kind == crate::db::entities::OutcomeKind::Failed).and(item.details.result.as_ref()).and_then(|output| output.summary.as_deref());
                        Some(serde_json::json!({"kind": "decision", "request": request, "result": result, "failure": failure, "skipped": skipped}))
                    }
                };
                let entry = TurnEntryView {
                    seq: 1,
                    at_us: at,
                    child_results: (!item.child_results.is_empty()).then(|| {
                        item.child_results.into_iter().map(|result| ChildResultView {
                            conversation: result.conversation.to_string(),
                            title: result.title,
                            state: result.state.into(),
                            answer_start_utf16: result.answer_start_utf16,
                            answer_end_utf16: result.answer_end_utf16,
                        }).collect()
                    }),
                    child_notice: item.child_notice.map(|notice| ChildNoticeView {
                        conversation: notice.conversation.to_string(),
                        title: notice.title,
                        kind: match notice.kind {
                            crate::db::entities::ChildNoticeKind::Progress => ChildNoticeKindView::Progress,
                            crate::db::entities::ChildNoticeKind::Help => ChildNoticeKindView::Help,
                        },
                        text_start_utf16: notice.text_start_utf16,
                    }),
                    entry: TurnEntryKindView::UserMessage {
                        text: turn.job.input.text().to_owned(),
                        attachments: turn
                            .job
                            .input
                            .attachments()
                            .iter()
                            .map(ToString::to_string)
                            .collect(),
                    },
                };
                Ok(TurnView {
                    compaction: item.compaction.map(|(adoption, trigger)| CompactionUseView {
                        artifact: adoption.producer.to_string(),
                        kind: trigger,
                        at_us: adoption.sent_at.as_unix_micros(),
                    }),
                    content_kind: Some(if decision.is_some() { TurnContentKind::Decision } else { TurnContentKind::Generative }),
                    submitted_at_us: turn.job.submitted_at.map(|at| at.as_unix_micros()),
                    native_decision: decision.clone(),
                    planning_target: item.planning_target.map(|job| job.to_string()),
                    job: super::jobs::mutable_job_view(
                        turn,
                        item.details.allocation.as_ref(),
                        item.details.activity.last_activity_at_us(),
                    ),
                    entries: if decision.is_some() { Vec::new() } else { vec![entry] },
                    configuration: item.details.configuration.map(ConfigurationView::from),
                    outputs: item
                        .outputs
                        .iter()
                        .map(super::outputs::output_view)
                        .collect(),
                    uncertain_calls: item
                        .evidence
                        .into_iter()
                        .filter_map(|call| {
                            let admission = call.admission()?;
                            if call.outcome.as_ref().is_some_and(|outcome| {
                                !matches!(
                                    outcome.fact,
                                    crate::db::entities::ToolOutcome::Uncertain { .. }
                                )
                            }) {
                                return None;
                            }
                            Some(UncertainCallView {
                                request: call.call.request.get(),
                                index: call.call.index,
                                tool: call.name.clone(),
                                argv: admission.arguments.as_str().to_owned(),
                            })
                        })
                        .collect(),
                    outputs_truncated: item.outputs_truncated,
                })
            })
            .collect::<Result<Vec<_>, Refusal>>()?;
        Ok(Reply::ok(envelope(serde_json::json!(TurnsView {
            conversation: conversation.to_string(),
            turns,
            has_more: page.has_more,
            next_before,
        }))))
    }
}
pub(super) fn bound_conversation_turns(shared: &Shared, mut body: Value) -> Result<Reply, Refusal> {
    let mut has_more = body["has_more"].as_bool().ok_or(INCONSISTENT_RECORD)?;
    let records = std::mem::take(
        body.get_mut("turns")
            .and_then(Value::as_array_mut)
            .ok_or(INCONSISTENT_RECORD)?,
    );
    body["has_more"] = Value::Bool(false);
    body["next_before"] = body["conversation"].clone();
    let mut size = dashboard::serialized_len(&body)?;
    let mut turns = Vec::new();
    let mut next_before = Value::Null;
    for mut turn in records {
        let mut cost = dashboard::serialized_len(&turn)? + 1;
        if size + cost > shared.response_bytes {
            if !turns.is_empty() {
                has_more = true;
                break;
            }
            let outputs = std::mem::take(
                turn.get_mut("outputs")
                    .and_then(Value::as_array_mut)
                    .ok_or(INCONSISTENT_RECORD)?,
            );
            turn["outputs_truncated"] = Value::Bool(true);
            cost = dashboard::serialized_len(&turn)? + 1;
            if size + cost > shared.response_bytes {
                return Err(super::OUTPUT_TOO_LARGE);
            }
            let preview = turn
                .get_mut("outputs")
                .and_then(Value::as_array_mut)
                .ok_or(INCONSISTENT_RECORD)?;
            for output in outputs {
                let output_cost = dashboard::serialized_len(&output)? + 1;
                if size + cost + output_cost > shared.response_bytes {
                    break;
                }
                cost += output_cost;
                preview.push(output);
            }
        }
        size += cost;
        next_before = turn["job"]["id"].clone();
        turns.push(turn);
    }
    body["turns"] = Value::Array(turns);
    body["has_more"] = Value::Bool(has_more);
    body["next_before"] = if has_more { next_before } else { Value::Null };
    dashboard::bounded(shared, body)
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "LlmTarget")]
pub(crate) struct LlmTargetView {
    reasoning_efforts: Option<Vec<String>>,
    id: String,
    name: String,
    model: String,
    context_window: Option<u32>,
    parameters: crate::db::entities::LlmParameters,
    declared_capabilities: Vec<String>,
    executors: Vec<String>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "AgentProfile")]
pub(crate) struct AgentProfileView {
    id: String,
    name: String,
    capabilities: std::collections::BTreeSet<crate::db::entities::AgentCapability>,
    llm_targets: Vec<LlmTargetView>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "AgentProfiles")]
pub(crate) struct AgentProfilesView {
    agent_profiles: Vec<AgentProfileView>,
    has_more: bool,
    next_before: Option<String>,
}

pub(super) async fn agent_profiles(
    database: &DatabaseHandle,
    before: Option<ProfileId>,
    limit: usize,
) -> Result<Reply, Refusal> {
    let configs = database
        .configs(Some(ConfigKind::Agent), before.map(Into::into), limit)
        .await?;
    let next_before = configs.next.map(|id| ProfileId::from(id).to_string());
    let records = configs.records;
    let targets = records
        .iter()
        .filter_map(|record| match &record.body {
            ConfigBody::Agent(agent) if record.archived_at.is_none() => {
                Some(agent.models.iter().copied())
            }
            _ => None,
        })
        .flatten()
        .collect();
    let mut models = database.agent_model_configs(targets).await?.into_iter();
    let mut agent_profiles = Vec::new();
    for record in records {
        let ConfigBody::Agent(agent) = record.body else {
            return Err(INCONSISTENT_RECORD);
        };
        if record.archived_at.is_some() {
            continue;
        }
        let mut llm_targets = Vec::with_capacity(agent.models.len());
        for _ in &agent.models {
            let model_config = models.next().ok_or(INCONSISTENT_RECORD)?;
            let llm = model_config.config.ok_or(INCONSISTENT_RECORD)?;
            let executors = model_config.executors;
            if !llm.model_enabled || llm.archived_at.is_some() {
                continue;
            }
            let ConfigBody::Model(model) = llm.body else {
                continue;
            };
            llm_targets.push(LlmTargetView {
                id: ProfileId::from(llm.id).to_string(),
                name: llm.name,
                model: model.model,
                context_window: model.context_window,
                reasoning_efforts: if model_config.protocol == Some(LlmTransport::AnthropicMessages)
                {
                    Some(Vec::new())
                } else {
                    model.reasoning_efforts
                },
                parameters: model.parameters,
                declared_capabilities: model
                    .declared_capabilities
                    .iter()
                    .map(|declared| declared.as_str().to_owned())
                    .collect(),
                executors: executors.iter().map(ToString::to_string).collect(),
            });
        }
        agent_profiles.push(AgentProfileView {
            id: ProfileId::from(record.id).to_string(),
            name: record.name,
            capabilities: agent.capabilities,
            llm_targets,
        });
    }
    Ok(Reply::ok(page(agent_profiles, next_before)))
}

fn page(agent_profiles: Vec<AgentProfileView>, next_before: Option<String>) -> Value {
    envelope(serde_json::json!(AgentProfilesView {
        has_more: next_before.is_some(),
        agent_profiles,
        next_before,
    }))
}

pub(super) async fn conversations(
    database: &DatabaseHandle,
    before: Option<JobId>,
    limit: usize,
    archived: bool,
    scope: ConversationSearchScope,
) -> Result<Reply, Refusal> {
    let page = database
        .conversations(before, limit, archived, scope)
        .await?;
    Ok(Reply::ok(envelope(conversation_page(page))))
}

pub(super) async fn search_conversations(
    database: &DatabaseHandle,
    scope: ConversationSearchScope,
    terms: Vec<String>,
    before: Option<JobId>,
    limit: usize,
) -> Result<Reply, Refusal> {
    let page = database
        .search_conversations(scope, terms, before, limit)
        .await?;
    Ok(Reply::ok(envelope(conversation_page(page))))
}

fn conversation_page(page: crate::db::entities::ConversationsPage) -> serde_json::Value {
    let items = page
        .conversations
        .into_iter()
        .map(|c| ConversationView {
            job_state: c.job_state,
            has_children: c.has_children,
            root_job: c.root_job.to_string(),
            tip_job: c.tip_job.to_string(),
            agent: c.agent.map(|id| ProfileId::from(id).to_string()),
            title: c.title,
            search_match: c
                .search_match
                .as_ref()
                .map(|hit| ConversationSearchMatchView {
                    turn: hit.turn.to_string(),
                    answer: hit.answer,
                }),
            snippet: c.search_match.map(|hit| hit.snippet),
            project: c.project.map(|id| id.to_string()),
            state: c.state,
            on_hold: c.on_hold.as_ref().map(|by| HoldView { by: actor_view(by) }),
            tip_settlement_state: c.tip_settlement_state,
            tip_created_at_us: c.tip_created_at.as_unix_micros(),
        })
        .collect::<Vec<_>>();
    serde_json::json!(ConversationsView {
        conversations: items,
        has_more: page.has_more,
        next_before: page.next_before.map(|j| j.to_string()),
    })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConversationEditInput {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    hidden: Option<bool>,
    limits: Option<crate::db::entities::JobLimits>,
    #[serde(default, deserialize_with = "profiles::optional_value")]
    compaction_policy: Option<Option<CompactionPolicyInput>>,
}

pub(super) async fn group_limits(
    database: &DatabaseHandle,
    conversation: JobId,
) -> Result<Reply, Refusal> {
    let (limits, depth) = database
        .group_limits(conversation)
        .await?
        .ok_or(NOT_FOUND)?;
    Ok(Reply::ok(envelope(serde_json::json!(
        ConversationLimitsView {
            conversation: conversation.to_string(),
            depth,
            remaining_depth: limits.max_depth.saturating_sub(depth),
            max_depth: limits.max_depth,
            max_auto_turns: limits.max_auto_turns,
            max_iterations: limits.max_iterations,
        }
    ))))
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextModel")]
pub(crate) struct ContextModelView {
    profile: String,
    edit_seq: u32,
    model: String,
    capacity: Option<u32>,
    capacity_source: String,
    reserved_output_tokens: u32,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextUse")]
pub(crate) struct ContextUseView {
    turn: String,
    seq: u32,
    artifact: Option<String>,
    at_us: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    check: Option<crate::db::entities::SummaryAdoptionCheck>,
}

impl From<crate::db::entities::SummaryAdoption> for ContextUseView {
    fn from(adoption: crate::db::entities::SummaryAdoption) -> Self {
        Self {
            turn: adoption.turn.to_string(),
            seq: crate::db::entities::RequestNumber::FIRST.get(),
            artifact: Some(adoption.producer.to_string()),
            at_us: adoption.sent_at.as_unix_micros(),
            check: adoption.check,
        }
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextRejection")]
pub(crate) struct ContextRejectionView {
    turn: String,
    reason: crate::db::entities::SummaryRejectionReason,
    method: crate::db::entities::CompactionTokenMethod,
    #[ts(type = "number")]
    before_tokens: u64,
    #[ts(type = "number")]
    after_tokens: u64,
    target_tokens: Option<u32>,
    minimum_savings_tokens: Option<u32>,
}

impl
    From<(
        crate::db::entities::JobId,
        crate::db::entities::SummaryRejection,
    )> for ContextRejectionView
{
    fn from(
        (turn, rejection): (
            crate::db::entities::JobId,
            crate::db::entities::SummaryRejection,
        ),
    ) -> Self {
        Self {
            turn: turn.to_string(),
            reason: rejection.reason,
            method: rejection.method,
            before_tokens: rejection.before_tokens,
            after_tokens: rejection.after_tokens,
            target_tokens: rejection.target_tokens,
            minimum_savings_tokens: rejection.minimum_savings_tokens,
        }
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextBoundary")]
pub(crate) struct ContextBoundaryView {
    turn: String,
    input_through: u32,
    output_through: u32,
    fingerprint: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextSource")]
pub(crate) struct ContextSourceView {
    digest: String,
    first: ContextBoundaryView,
    through: ContextBoundaryView,
    turn_count: usize,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextChunk")]
pub(crate) struct ContextChunkView {
    job: String,
    state: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[ts(rename = "ContextWork")]
pub(crate) enum ContextWorkView {
    Summarization {
        job: String,
        conversation: String,
        state: String,
        summarizer: String,
        failure: Option<String>,
        automatic: bool,
        trigger: crate::db::entities::CompactionTrigger,
        stage: crate::db::entities::ContextPreparationStage,
        chain: Option<String>,
        chunks: Vec<ContextChunkView>,
        last_adoption: Option<ContextUseView>,
        last_rejection: Option<ContextRejectionView>,
        prediction: Option<String>,
        reserved_tokens: u32,
        reserved_requests: u32,
        source: ContextSourceView,
    },
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextShadowPrediction")]
pub(crate) struct ContextShadowPredictionView {
    job: String,
    state: String,
    selected: Option<String>,
    probability: Option<f64>,
    confidence: Option<f64>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ContextStatus")]
pub(crate) struct ContextStatusView {
    conversation: String,
    mode: String,
    summarizer: Option<String>,
    predictive: bool,
    predictive_unavailable: Option<String>,
    revision: u64,
    uncalibrated: bool,
    policy: CompactionPolicyInput,
    policy_override: Option<CompactionPolicyInput>,
    policy_source: String,
    predictor: Option<String>,
    predictor_model: Option<String>,
    prediction_mode: String,
    predictive_preparation_enabled: bool,
    last_shadow_prediction: Option<ContextShadowPredictionView>,
    foreground_model: Option<ContextModelView>,
    estimated_tokens: Option<u64>,
    estimate_method: String,
    recent_growth_tokens: u32,
    last_context_use: Option<ContextUseView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    steer_blocked_by: Option<String>,
    work: Vec<ContextWorkView>,
    has_more: bool,
    next_before: Option<String>,
}

pub(super) async fn conversation_context(
    database: &DatabaseHandle,
    conversation: JobId,
    before: Option<JobId>,
    limit: usize,
) -> Result<Reply, Refusal> {
    let state = database
        .context_state(conversation, before, limit)
        .await?
        .ok_or(NOT_FOUND)?;
    let policy_json = compaction_policy_view(state.policy.clone());
    let mode = match &state.policy.mode {
        crate::db::entities::CompactionMode::Off => "disabled",
        crate::db::entities::CompactionMode::Auto { preset } => match preset {
            crate::db::entities::CompactionPreset::Conservative => "conservative",
            crate::db::entities::CompactionPreset::Balanced => "balanced",
            crate::db::entities::CompactionPreset::Aggressive => "aggressive",
        },
        crate::db::entities::CompactionMode::Custom { .. } => "custom",
    };
    let summarizer = state
        .policy
        .summarization_model
        .or_else(|| state.model.as_ref().map(|model| model.model.id));
    let prediction_mode = match state.policy.predictive.as_ref().map(|binding| binding.mode) {
        Some(crate::db::entities::PredictionMode::Shadow)
            if state.prediction_unavailable.is_none() =>
        {
            "shadow"
        }
        Some(crate::db::entities::PredictionMode::Prepare)
            if state.prediction_unavailable.is_none() =>
        {
            "prepare"
        }
        Some(
            crate::db::entities::PredictionMode::Shadow
            | crate::db::entities::PredictionMode::Prepare,
        )
        | None => "disabled",
    };
    let predictive_preparation_enabled = prediction_mode == "prepare";
    let boundary = |source: crate::db::entities::SourceBoundary| ContextBoundaryView {
        turn: source.turn.to_string(),
        input_through: source.input_through,
        output_through: source.output_through,
        fingerprint: source.content.to_string(),
    };
    Ok(Reply::ok(envelope(serde_json::json!(ContextStatusView {
        conversation: conversation.to_string(),
        mode: mode.to_owned(),
        summarizer: summarizer.map(|id| id.to_string()),
        predictive: prediction_mode != "disabled",
        predictive_unavailable: state.prediction_unavailable,
        revision: state.revision,
        uncalibrated: true,
        policy: policy_json,
        policy_override: state.stored_override.map(compaction_policy_view),
        policy_source: state.policy_source.to_owned(),
        predictor: state.predictor.map(|id| id.to_string()),
        predictor_model: state.predictor_model.map(|id| id.to_string()),
        prediction_mode: prediction_mode.to_owned(),
        predictive_preparation_enabled,
        last_shadow_prediction: state.last_shadow_prediction.map(|prediction| {
            ContextShadowPredictionView {
                job: prediction.job.to_string(),
                state: prediction.state.to_owned(),
                selected: prediction.selected,
                probability: prediction.probability,
                confidence: prediction.confidence,
            }
        }),
        foreground_model: state.model.map(|model| ContextModelView {
            profile: model.model.id.to_string(),
            edit_seq: model.model.edit_seq,
            model: model.config.model,
            capacity: model.config.context_window,
            capacity_source: if model.config.context_window.is_some() {
                "frozen_model_configuration"
            } else {
                "unknown"
            }
            .to_owned(),
            reserved_output_tokens: reserved_output_tokens(
                model.provider.transport,
                &model.config.parameters,
            ),
        }),
        estimated_tokens: state.estimated_tokens,
        estimate_method: state.estimate_method.to_owned(),
        recent_growth_tokens: state.growth,
        last_context_use: state.last_use.map(ContextUseView::from),
        steer_blocked_by: state.steer_blocked_by.map(str::to_owned),
        work: state
            .work
            .into_iter()
            .map(|work| match work.details {
                crate::db::entities::ContextWorkDetails::Summary {
                    summarizer,
                    failure,
                    trigger,
                    stage,
                    chain,
                    chunks,
                    last_adoption,
                    last_rejection,
                    prediction,
                    reserved_tokens,
                    reserved_requests,
                    source,
                    first,
                    through,
                    turn_count,
                } => ContextWorkView::Summarization {
                    job: work.job.to_string(),
                    conversation: work.conversation.to_string(),
                    state: work.state.to_owned(),
                    summarizer: summarizer.to_string(),
                    failure,
                    automatic: trigger != crate::db::entities::CompactionTrigger::Manual,
                    trigger,
                    stage,
                    chain: chain.map(|id| id.to_string()),
                    chunks: chunks
                        .into_iter()
                        .map(|chunk| ContextChunkView {
                            job: chunk.job.to_string(),
                            state: chunk.state.to_owned(),
                        })
                        .collect(),
                    last_adoption: last_adoption.map(ContextUseView::from),
                    last_rejection: last_rejection.map(ContextRejectionView::from),
                    prediction: prediction.map(|id| id.to_string()),
                    reserved_tokens,
                    reserved_requests,
                    source: ContextSourceView {
                        digest: source.to_string(),
                        first: boundary(first),
                        through: boundary(through),
                        turn_count,
                    },
                },
            })
            .collect(),
        has_more: state.next_before.is_some(),
        next_before: state.next_before.map(|id| id.to_string()),
    }))))
}

pub(super) async fn edit_conversation(
    shared: &Shared,
    root: JobId,
    body: &[u8],
) -> Result<Reply, Refusal> {
    let wire: ConversationEditInput = serde_json::from_slice(body).map_err(|_| INVALID_REQUEST)?;
    let edit = match (wire.title, wire.hidden, wire.limits, wire.compaction_policy) {
        (Some(title), None, None, None)
            if submissions::text(&title, submissions::MAX_NAME_BYTES) =>
        {
            JobEdit::Title(title)
        }
        (None, Some(true), None, None) => JobEdit::Hide,
        (None, Some(false), None, None) => JobEdit::Unhide,
        (None, None, Some(limits), None) => JobEdit::Limits(limits),
        (None, None, None, Some(policy)) => {
            JobEdit::CompactionPolicy(policy.map(CompactionPolicyInput::into_policy).transpose()?)
        }
        _ => return Err(INVALID_REQUEST),
    };
    let map_error = |error| match error {
        DatabaseError::Rejected(Violation::NotFound(RecordRef::Job(_))) => NOT_FOUND,
        other => profiles::map_mutation_error(other),
    };
    if matches!(edit, JobEdit::Hide) {
        let action = shared
            .database
            .hide_conversation(root)
            .await
            .map_err(map_error)?;
        for token in &action.running {
            shared.native_stops.cancel(*token);
        }
        if let Err(error) = shared.database.settle_child_turns(action.ended).await {
            log::warn!("the parents of the turns hiding ended were not told: {error}");
        }
    } else {
        shared
            .database
            .set_conversation(root, edit)
            .await
            .map_err(map_error)?;
    }
    Ok(Reply::ok(envelope(serde_json::json!(
        ConversationEditedView {
            conversation: root.to_string(),
        }
    ))))
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ConversationEdited")]
pub(crate) struct ConversationEditedView {
    conversation: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[ts(rename = "Actor")]
pub(crate) enum ActorView {
    Auto,
    User,
    Loop,
    Agent { conversation: String },
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Hold")]
pub(crate) struct HoldView {
    by: ActorView,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ConversationSearchMatch")]
pub(crate) struct ConversationSearchMatchView {
    turn: String,
    answer: bool,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Conversation")]
pub(crate) struct ConversationView {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    snippet: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    search_match: Option<ConversationSearchMatchView>,
    job_state: String,
    has_children: bool,
    root_job: String,
    tip_job: String,
    agent: Option<String>,
    title: String,
    project: Option<String>,
    state: String,
    on_hold: Option<HoldView>,
    tip_settlement_state: String,
    tip_created_at_us: i64,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Conversations")]
pub(crate) struct ConversationsView {
    conversations: Vec<ConversationView>,
    has_more: bool,
    next_before: Option<String>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ConversationLimits")]
pub(crate) struct ConversationLimitsView {
    conversation: String,
    depth: u8,
    remaining_depth: u8,
    max_depth: u8,
    max_auto_turns: u8,
    max_iterations: u32,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Configuration")]
pub(crate) struct ConfigurationView {
    agent_profile: Option<String>,
    llm_profile: String,
    model: String,
    context_window: Option<u32>,
    reasoning_effort: Option<String>,
}

impl From<crate::db::entities::MutableConfiguration> for ConfigurationView {
    fn from(configuration: crate::db::entities::MutableConfiguration) -> Self {
        let selection = configuration.selection;
        Self {
            agent_profile: selection.agent_profile.map(|id| id.to_string()),
            llm_profile: selection.llm_profile.to_string(),
            model: configuration.model,
            context_window: configuration.context_window,
            reasoning_effort: selection
                .reasoning_effort
                .map(|effort| effort.as_str().to_owned()),
        }
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Input")]
pub(crate) struct InputView {
    id: String,
    objective: Option<String>,
    submitted_at_us: Option<i64>,
    attachments: Vec<String>,
    configuration: Option<ConfigurationView>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "JobInput")]
pub(crate) struct JobInputView {
    job: String,
    input: InputView,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Recurrence")]
pub(crate) struct RecurrenceView {
    interval_s: u32,
    phase: String,
    due_us: Option<i64>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Child")]
pub(crate) struct ChildView {
    job_state: String,
    id: String,
    origin: String,
    title: String,
    agent: Option<String>,
    state: String,
    on_hold: Option<HoldView>,
    keep_open: bool,
    recurrence: Option<RecurrenceView>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Children")]
pub(crate) struct ChildrenView {
    conversation: String,
    children: Vec<ChildView>,
    has_more: bool,
    next_before: Option<String>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Model")]
pub(crate) struct ModelView {
    llm_profile: String,
    model: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Dependency")]
pub(crate) struct DependencyView {
    job: String,
    condition: String,
    state: String,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "TreeNode")]
pub(crate) struct TreeNodeView {
    id: String,
    kind: super::jobs::JobKindView,
    parent: Option<String>,
    title: String,
    state: String,
    created_at_us: i64,
    agent: Option<String>,
    agent_name: Option<String>,
    model: Option<ModelView>,
    on_hold: Option<HoldView>,
    origin: Option<String>,
    keep_open: Option<bool>,
    active_turn: Option<String>,
    recurrence: Option<RecurrenceView>,
    conversation: Option<String>,
    previous: Option<String>,
    depends_on: Vec<DependencyView>,
    children: Option<Vec<TreeNodeView>>,
    has_more_children: bool,
    next_after: Option<String>,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Tree")]
pub(crate) struct TreeView {
    job: String,
    ancestors: Vec<String>,
    root: TreeNodeView,
}

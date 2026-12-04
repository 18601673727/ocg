use std::time::Duration;

use ntex::util::{Either, select};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::super::{Shared, mutable_jobs, submissions};
use crate::db::DatabaseError;
use crate::db::entities::{
    AllocationPhase, ConfigBody, ConfigId, ConfigKind, ContentDigest, JobId, ModelCapability,
    OutcomeKind, ProfileId, RequestFingerprint, Submission, SubmissionKey,
};

pub(super) enum ToolCallError {
    UnknownTool,
    InvalidArguments,
    Execution(String),
}

impl From<DatabaseError> for ToolCallError {
    fn from(error: DatabaseError) -> Self {
        match error {
            DatabaseError::Rejected(reason) => Self::Execution(reason.to_string()),
            other @ (DatabaseError::MaintenanceQueueFull
            | DatabaseError::QueueFull
            | DatabaseError::ShuttingDown
            | DatabaseError::DiskProtected(_)
            | DatabaseError::StorageUnavailable(_)
            | DatabaseError::RolledBack(_)
            | DatabaseError::NeverExecuted { .. }
            | DatabaseError::RefusedByDiskProtection { .. }
            | DatabaseError::InsufficientSpace { .. }
            | DatabaseError::OutcomeUnknown { .. }
            | DatabaseError::UnknownOperation(_)
            | DatabaseError::ReadQueueFull
            | DatabaseError::ReadsClosed
            | DatabaseError::ReadsStorageFailed(_)
            | DatabaseError::ReadInterrupted
            | DatabaseError::ReadPoolStopped
            | DatabaseError::Read(_)
            | DatabaseError::Startup(_)
            | DatabaseError::Configuration(_)
            | DatabaseError::InsufficientStartupSpace(_)
            | DatabaseError::Open(_)
            | DatabaseError::AttachmentStore(_)
            | DatabaseError::WorkerPanicked) => {
                Self::Execution(super::super::Refusal::from(other).message.to_owned())
            }
        }
    }
}

pub(super) fn list() -> Value {
    let request_id = json!({
        "type": "string", "pattern": "^[A-Za-z0-9._~-]{16,128}$",
        "description": "Unique request key. Reuse the same key only to retry the same prompt and model."
    });
    json!([
        {
            "name": "ocg_list_models",
            "description": "List configured OCG chat models with an enabled executor. Pass next_before as before to continue, including when a page is empty.",
            "inputSchema": {"type": "object", "properties": {"before": {"type": "string"}}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true, "openWorldHint": false}
        },
        {
            "name": "ocg_ask",
            "description": "Ask a chosen OCG model for a text answer, code review or coding advice. Sends only the supplied prompt to that provider. Include relevant code and prior context in the prompt. OCG records a new job and the provider may charge for inference. Use ocg_result with the returned request_id if pending or if next_offset is present.",
            "inputSchema": {"type": "object", "properties": {
                "model": {"type": "string", "description": "Model profile ID returned by ocg_list_models."},
                "prompt": {"type": "string", "minLength": 1, "description": "Question or task with its context, up to 32 KiB of UTF-8 text."},
                "request_id": request_id
            }, "required": ["model", "prompt"], "additionalProperties": false},
            "annotations": {"readOnlyHint": false, "destructiveHint": false, "openWorldHint": true}
        },
        {
            "name": "ocg_result",
            "description": "Retrieve a previously submitted OCG model answer by its request_id. While queued or executing, call again later. Pass next_offset as offset to continue reading a long answer.",
            "inputSchema": {"type": "object", "properties": {
                "request_id": request_id,
                "offset": {"type": "integer", "minimum": 0}
            }, "required": ["request_id"], "additionalProperties": false},
            "annotations": {"readOnlyHint": true, "openWorldHint": false}
        }
    ])
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListModels {
    before: Option<ConfigId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ask {
    model: ProfileId,
    prompt: String,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultQuery {
    request_id: String,
    #[serde(default)]
    offset: usize,
}

pub(super) async fn call(
    shared: &Shared,
    name: &str,
    arguments: Map<String, Value>,
) -> Result<Value, ToolCallError> {
    let args = Value::Object(arguments);
    let invalid = |_| ToolCallError::InvalidArguments;
    match name {
        "ocg_list_models" => {
            let ListModels { before } = serde_json::from_value(args).map_err(invalid)?;
            list_models(shared, before).await
        }
        "ocg_ask" => ask(shared, serde_json::from_value(args).map_err(invalid)?).await,
        "ocg_result" => {
            let ResultQuery { request_id, offset } =
                serde_json::from_value(args).map_err(invalid)?;
            validate_request_id(&request_id)?;
            let receipt = shared
                .database
                .submission(key("submit", &request_id))
                .await?
                .ok_or_else(|| ToolCallError::Execution("Unknown model request ID".to_owned()))?;
            result(shared, receipt.job, &request_id, offset).await
        }
        _ => Err(ToolCallError::UnknownTool),
    }
}

fn content(value: Value) -> Value {
    json!({"content": [{"type": "text", "text": value.to_string()}]})
}

async fn list_models(shared: &Shared, before: Option<ConfigId>) -> Result<Value, ToolCallError> {
    let database = &shared.database;
    let page = database
        .configs(Some(ConfigKind::Model), before, 40)
        .await?;
    let ids = page.records.into_iter().map(|record| record.id).collect();
    let mut models = Vec::new();
    for target in database.agent_model_configs(ids).await? {
        let Some(provider) = target.provider_name else {
            continue;
        };
        let Some(record) = target.config else {
            continue;
        };
        let ConfigBody::Model(model) = record.body else {
            continue;
        };
        if record.model_enabled
            && record.archived_at.is_none()
            && !target.executors.is_empty()
            && model.context_window.is_some()
            && model.declared_capabilities.contains(&ModelCapability::Chat)
        {
            models.push(json!({"id": record.id, "name": record.name, "provider": provider, "model": model.model, "context_window": model.context_window}));
        }
    }
    Ok(content(json!({"models": models, "next_before": page.next})))
}

fn validate_request_id(id: &str) -> Result<(), ToolCallError> {
    if (16..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~".contains(&byte))
    {
        Ok(())
    } else {
        Err(ToolCallError::InvalidArguments)
    }
}

fn key(stage: &str, request_id: &str) -> SubmissionKey {
    let identity = format!("ocg.mcp.ask.{stage}.v1\n{request_id}");
    SubmissionKey::from_digest(*ContentDigest::of(identity.as_bytes()).as_bytes())
}

async fn ask(shared: &Shared, ask: Ask) -> Result<Value, ToolCallError> {
    if !submissions::text(&ask.prompt, crate::db::entities::MAX_INPUT_BYTES) {
        return Err(ToolCallError::InvalidArguments);
    }
    let request_id = ask
        .request_id
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
    validate_request_id(&request_id)?;
    let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
    digest.update(&ask.model.get().to_le_bytes());
    digest.update(ask.prompt.as_bytes());
    let fingerprint = RequestFingerprint::from_digest(*ContentDigest::finish(digest).as_bytes());
    let submission = |stage| Submission {
        key: key(stage, &request_id),
        fingerprint,
    };
    let job = shared.database.submit_model_prompt(ask.model, ask.prompt, submission("create"), submission("submit"))
        .await.map_err(|error| {
            if let DatabaseError::OutcomeUnknown { .. } = error {
                ToolCallError::Execution(format!("Admission is uncertain. Check ocg_result with request_id {request_id} before retrying."))
            } else {
                ToolCallError::from(error)
            }
        })?;
    result(shared, job, &request_id, 0).await
}

async fn result(
    shared: &Shared,
    job: JobId,
    request_id: &str,
    offset: usize,
) -> Result<Value, ToolCallError> {
    let database = &shared.database;
    let outputs = database.subscribe_outputs(job);
    let catalog = database.subscribe_catalog();
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        let item = database
            .native_job(job)
            .await?
            .ok_or_else(|| ToolCallError::Execution("Model job is unavailable".to_owned()))?;
        let state = mutable_jobs::phase(&item.record);
        if item
            .allocation
            .is_some_and(|allocation| allocation.phase == AllocationPhase::Uncertain)
        {
            return Err(ToolCallError::Execution(format!(
                "The outcome of model request {request_id} is uncertain. Check the held allocation in OCG before submitting another request."
            )));
        }
        if let Some(outcome) = &item.record.outcome {
            let output = database.latest_output(job).await?;
            if outcome.kind != OutcomeKind::Completed {
                let message = output
                    .as_ref()
                    .and_then(|output| output.summary.as_deref())
                    .unwrap_or("No additional details");
                return Err(ToolCallError::Execution(format!(
                    "OCG model job {state}: {message}"
                )));
            }
            let text = output
                .as_ref()
                .and_then(|output| output.model_text())
                .unwrap_or_default();
            const PAGE_BYTES: usize = 24 * 1024;
            if !text.is_char_boundary(offset) {
                return Err(ToolCallError::InvalidArguments);
            }
            let end = text.floor_char_boundary(offset.saturating_add(PAGE_BYTES).min(text.len()));
            return Ok(content(
                json!({"request_id": request_id, "state": state, "text": &text[offset..end],
                "next_offset": (end < text.len()).then_some(end)}),
            ));
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Ok(content(json!({"request_id": request_id, "state": state})));
        }
        if let Ok(Either::Left(Err(_)) | Either::Right(Err(_))) =
            ntex::time::timeout(remaining, select(outputs.changed(), catalog.changed())).await
        {
            return Err(ToolCallError::Execution(
                "Model job updates are unavailable".to_owned(),
            ));
        }
    }
}

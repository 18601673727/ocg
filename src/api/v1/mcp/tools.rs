use std::time::Duration;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::super::{Shared, mutable_jobs, speech, submissions};
use crate::db::entities::{
    AllocationPhase, ConfigId, ContentDigest, JobId, OutcomeKind, ProfileId, RequestFingerprint,
    Submission, SubmissionKey,
};
use crate::db::{ChatCatalog, DatabaseError, JobChange};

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
    let speech_key = json!({
        "type": "string", "pattern": "^[A-Za-z0-9._~:+/=\\-]{16,128}$",
        "description": "Idempotency key for this synthesis. Reuse it with identical inputs after a lost response."
    });
    json!([
        {
            "name": "ocg_list_models",
            "description": "List executable OCG chat models. Pass next_before as before to continue, including when a page is empty.",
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
        },
        {
            "name": "ocg_list_speech_models",
            "description": "List configured Mandarin speech models, voices and paces. Pass next_before as before to continue.",
            "inputSchema": {"type": "object", "properties": {"before": {"type": "string"}}, "additionalProperties": false},
            "annotations": {"readOnlyHint": true, "openWorldHint": false}
        },
        {
            "name": "ocg_synthesize_speech",
            "description": "Submit a Mandarin script for MP3 synthesis. The provider may charge for generation. Poll ocg_speech_result with the returned job_id.",
            "inputSchema": {"type": "object", "properties": {
                "model": {"type": "string", "description": "Speech model profile ID from ocg_list_speech_models."},
                "text": {"type": "string", "minLength": 1, "description": "Exact script, up to 4096 UTF-8 bytes."},
                "parameters": {"type": "object", "properties": {
                    "voice": {"type": "string", "enum": ["marin", "cedar"], "default": "marin"},
                    "pace": {"type": "string", "enum": ["slow", "normal"], "default": "slow"}
                }, "additionalProperties": false},
                "request_id": speech_key
            }, "required": ["model", "text", "request_id"], "additionalProperties": false},
            "annotations": {"readOnlyHint": false, "destructiveHint": false, "openWorldHint": true}
        },
        {
            "name": "ocg_speech_result",
            "description": "Read a speech Job's status, original script, generation parameters and MP3 metadata. Download the completed artifact from download_path on the OCG server using the existing bearer token.",
            "inputSchema": {"type": "object", "properties": {"job_id": {"type": "string"}}, "required": ["job_id"], "additionalProperties": false},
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpeechResultQuery {
    job_id: JobId,
}

pub(super) async fn call(
    shared: &Shared,
    name: &str,
    arguments: Map<String, Value>,
) -> Result<Value, ToolCallError> {
    let mut args = Value::Object(arguments);
    let invalid = |_| ToolCallError::InvalidArguments;
    let refusal = |error: super::super::Refusal| ToolCallError::Execution(error.message.to_owned());
    match name {
        "ocg_list_speech_models" => {
            let ListModels { before } = serde_json::from_value(args).map_err(invalid)?;
            speech::models(&shared.database, before)
                .await
                .map(content)
                .map_err(refusal)
        }
        "ocg_synthesize_speech" => {
            let id = args
                .as_object_mut()
                .and_then(|args| args.remove("request_id"))
                .ok_or(ToolCallError::InvalidArguments)?;
            let key = speech::mcp_key(id.as_str().ok_or(ToolCallError::InvalidArguments)?)
                .map_err(|_| ToolCallError::InvalidArguments)?;
            let input = serde_json::from_value(args).map_err(invalid)?;
            let job = speech::submit(&shared.database, input, key)
                .await
                .map_err(refusal)?;
            Ok(content(json!({"job_id": job})))
        }
        "ocg_speech_result" => {
            let SpeechResultQuery { job_id } = serde_json::from_value(args).map_err(invalid)?;
            speech::status(&shared.database, job_id)
                .await
                .map(content)
                .map_err(refusal)
        }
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
    let page = shared
        .database
        .available_models(ChatCatalog::Mcp, before)
        .await?;
    let models: Vec<_> = page
        .records
        .into_iter()
        .map(|record| {
            json!({
                "id": record.id,
                "name": record.name,
                "provider": record.provider,
                "model": record.model.model,
                "context_window": record.model.context_window,
            })
        })
        .collect();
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
    let job = shared.database.submit_model_prompt(ask.model, ask.prompt, None, submission("create"), submission("submit"))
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
    let changes = database.subscribe_job(job);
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
        let refresh = async {
            while let JobChange::Sequence(_) = changes.changed().await? {}
            Ok::<_, flume::RecvError>(())
        };
        if let Ok(Err(_)) = ntex::time::timeout(remaining, refresh).await {
            return Err(ToolCallError::Execution(
                "Model job updates are unavailable".to_owned(),
            ));
        }
    }
}

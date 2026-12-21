use ntex::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{INTERNAL, JOB_NOT_FOUND, Refusal, submissions};
use crate::db::entities::{
    AttachmentId, AttachmentOrigin, ConfigId, ContentDigest, JobId, MutableFrozenConfiguration,
    MutableJobPhase, OutcomeKind, ProfileId, RequestFingerprint, SpeechPace, SpeechParameters,
    SpeechVoice, Submission, SubmissionKey, Violation,
};
use crate::db::{ChatCatalog, DatabaseError, DatabaseHandle};

pub(super) const MAX_BODY: usize = 32 * 1024;
pub(super) const INVALID_BODY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_speech_request",
    "provide a speech model ID and a nonempty script within the model's max_text_bytes limit",
);
const SCRIPT_BLOCKED: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    SpeechParameters::CREDENTIAL_BLOCKED_CODE,
    SpeechParameters::CREDENTIAL_BLOCKED_MESSAGE,
);
pub(super) const KEY_CONFLICT: Refusal = Refusal::new(
    StatusCode::CONFLICT,
    "idempotency_key_conflict",
    "this idempotency key belongs to a different speech request",
);
const MODEL_UNAVAILABLE: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "speech_model_unavailable",
    "select a speech model from the catalog with an enabled OpenAI executor and a stored credential",
);
const ADMISSION_UNCERTAIN: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "admission_uncertain",
    "retry this same speech request with the same idempotency key",
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SpeechInput {
    model: ProfileId,
    text: String,
    #[serde(default)]
    parameters: SpeechParameters,
}

pub(super) async fn models(
    database: &DatabaseHandle,
    before: Option<ConfigId>,
) -> Result<Value, Refusal> {
    let page = database
        .available_models(ChatCatalog::Speech, before)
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
                "language": SpeechParameters::LANGUAGE,
                "format": "mp3",
                "voices": [SpeechVoice::Marin, SpeechVoice::Cedar],
                "paces": [SpeechPace::Slow, SpeechPace::Normal],
                "defaults": SpeechParameters::default(),
                "max_text_bytes": SpeechParameters::MAX_TEXT_BYTES,
            })
        })
        .collect();
    Ok(json!({"models": models, "next_before": page.next}))
}

pub(super) async fn submit(
    database: &DatabaseHandle,
    input: SpeechInput,
    request_key: SubmissionKey,
) -> Result<JobId, Refusal> {
    let parameters = serde_json::to_vec(&input.parameters).map_err(|_| INTERNAL)?;
    let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
    digest.update(b"ocg.speech.request.v1\n");
    digest.update(&input.model.get().to_le_bytes());
    digest.update(&parameters);
    digest.update(input.text.as_bytes());
    let fingerprint = RequestFingerprint::from_digest(*ContentDigest::finish(digest).as_bytes());
    let submission = |stage: &str| {
        let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        digest.update(b"ocg.speech.idempotency.v1\n");
        digest.update(stage.as_bytes());
        digest.update(request_key.as_bytes());
        Submission {
            key: SubmissionKey::from_digest(*ContentDigest::finish(digest).as_bytes()),
            fingerprint,
        }
    };
    database
        .submit_model_prompt(
            input.model,
            input.text,
            Some(input.parameters),
            submission("create"),
            submission("submit"),
        )
        .await
        .map_err(|error| match error {
            DatabaseError::Rejected(Violation::SubmissionKeyUsed { .. }) => KEY_CONFLICT,
            DatabaseError::Rejected(Violation::InvalidValue(
                "text",
                SpeechParameters::CREDENTIAL_BLOCKED_MESSAGE,
            )) => SCRIPT_BLOCKED,
            DatabaseError::Rejected(Violation::InvalidValue("text", _)) => INVALID_BODY,
            DatabaseError::Rejected(
                Violation::InvalidValue("model", _) | Violation::NotFound(_),
            ) => MODEL_UNAVAILABLE,
            DatabaseError::OutcomeUnknown { .. } => ADMISSION_UNCERTAIN,
            DatabaseError::QueueFull | DatabaseError::ReadQueueFull => super::DATABASE_BUSY,
            DatabaseError::MaintenanceQueueFull
            | DatabaseError::ShuttingDown
            | DatabaseError::DiskProtected(_)
            | DatabaseError::StorageUnavailable(_)
            | DatabaseError::Rejected(_)
            | DatabaseError::RolledBack(_)
            | DatabaseError::NeverExecuted { .. }
            | DatabaseError::RefusedByDiskProtection { .. }
            | DatabaseError::InsufficientSpace { .. }
            | DatabaseError::UnknownOperation(_)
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
            | DatabaseError::WorkerPanicked => error.into(),
        })
}

pub(super) fn mcp_key(text: &str) -> Result<SubmissionKey, Refusal> {
    if !(submissions::MIN_KEY_CHARS..=submissions::MAX_KEY_CHARS).contains(&text.len())
        || !text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~:+/=".contains(&b))
    {
        return Err(submissions::INVALID_KEY);
    }
    Ok(submissions::digest_key(text.as_bytes()))
}

#[derive(Deserialize)]
struct SpeechOutput {
    artifact_id: AttachmentId,
    duration_ms: u64,
    model: String,
}

pub(super) async fn status(database: &DatabaseHandle, id: JobId) -> Result<Value, Refusal> {
    let details = database
        .mutable_job_details(id, None)
        .await?
        .ok_or(JOB_NOT_FOUND)?;
    let job = details.record.job;
    let parameters = job.speech.ok_or(JOB_NOT_FOUND)?;
    let Some(MutableFrozenConfiguration::Generative(frozen)) = job.frozen else {
        return Err(INTERNAL);
    };
    let state = match details.record.outcome.map(|outcome| outcome.kind) {
        Some(OutcomeKind::Completed) => "completed",
        Some(OutcomeKind::Failed) => "failed",
        Some(OutcomeKind::Cancelled) => "cancelled",
        Some(OutcomeKind::Unknown) => "unknown",
        None => match job.phase {
            MutableJobPhase::Queued => "queued",
            MutableJobPhase::Executing => "executing",
            MutableJobPhase::Unsubmitted => return Err(INTERNAL),
        },
    };
    let mut status = json!({
        "job_id": id,
        "status": state,
        "model_profile_id": frozen.llm.model.id,
        "requested_model": frozen.llm.config.model,
        "language": SpeechParameters::LANGUAGE,
        "parameters": parameters,
    });
    if state == "completed" {
        // Older queued Jobs may still have scripts that have not passed credential protection.
        status["text"] = json!(job.input.text());
        let output: SpeechOutput = details
            .result
            .and_then(|result| result.value)
            .and_then(|value| serde_json::from_value(value).ok())
            .ok_or(INTERNAL)?;
        let artifact = database
            .attachment(output.artifact_id)
            .await?
            .filter(|record| {
                record.origin == AttachmentOrigin::ModelProduced
                    && record.mime == SpeechParameters::MIME
            })
            .ok_or(INTERNAL)?;
        status["model"] = json!(output.model);
        status["artifact"] = json!({
            "id": artifact.id,
            "mime": artifact.mime,
            "duration_ms": output.duration_ms,
            "byte_length": artifact.byte_length,
            "sha256": artifact.sha256.to_string(),
            "available": artifact.is_available(),
            "download_path": format!("/api/v1/attachments/{}/content", artifact.id),
        });
    } else if let Some(result) = details.result {
        status["error"] = json!({"code": result.code, "message": result.summary});
    } else if let Some(reason) = details.unknown_reason {
        status["error"] = json!({"code": reason});
    }
    Ok(status)
}

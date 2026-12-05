use super::contracts::envelope;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ntex::http::StatusCode;
use ntex::http::header::{self, HeaderValue};
use ntex::web::HttpResponse;
use serde::Deserialize;

use super::{INTERNAL, INVALID_REQUEST, Refusal, Reply};
use crate::ai::providers::openai_compatible::image::MAX_IMAGE_BYTES;
use crate::ai::providers::openai_compatible::{ImageError, ImageInput, ImageMime};
use crate::db::attachments::AttachmentError;
use crate::db::entities::{
    Attachment, AttachmentId, AttachmentOrigin, AttachmentRecord, SpeechParameters,
};
use crate::db::{DatabaseError, DatabaseHandle};

const INVALID_UPLOAD: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_body",
    "the body is not an image upload this API accepts",
);
const UNSUPPORTED_IMAGE_TYPE: Refusal = Refusal::new(
    StatusCode::UNSUPPORTED_MEDIA_TYPE,
    "unsupported_image_type",
    "only image/png, image/jpeg, image/gif and image/webp images are accepted; nothing was stored",
);
const MALFORMED_IMAGE_DATA: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "malformed_image_data",
    "data_base64 is not standard padded base64; nothing was stored",
);
const IMAGE_TOO_LARGE: Refusal = Refusal::new(
    StatusCode::PAYLOAD_TOO_LARGE,
    "image_too_large",
    "the image is larger than 4 MiB; nothing was stored",
);
const IMAGE_EMPTY: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "image_empty",
    "the image is empty; nothing was stored",
);
const IMAGE_MISMATCH: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "image_type_mismatch",
    "the image's content is not the type it declares; nothing was stored",
);
const ATTACHMENT_NOT_STORED: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "attachment_not_stored",
    "the image could not be stored; nothing was stored",
);
pub(super) const ATTACHMENT_NOT_FOUND: Refusal = Refusal::new(
    StatusCode::NOT_FOUND,
    "attachment_not_found",
    "no such Attachment",
);
const ATTACHMENT_UNAVAILABLE: Refusal = Refusal::new(
    StatusCode::GONE,
    "attachment_unavailable",
    "the Attachment's content is no longer available",
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadInput {
    mime: String,
    data_base64: String,
    #[serde(default)]
    display_name: Option<String>,
}

pub(super) fn attachment_id(text: &str) -> Result<AttachmentId, Refusal> {
    crate::db::entities::parse_entity_id(text)
        .map(AttachmentId::new)
        .ok_or(INVALID_REQUEST)
}

fn image_refusal(error: ImageError) -> Refusal {
    match error {
        ImageError::UnsupportedType | ImageError::NotDataUrl => UNSUPPORTED_IMAGE_TYPE,
        ImageError::MalformedBase64 => MALFORMED_IMAGE_DATA,
        ImageError::Empty => IMAGE_EMPTY,
        ImageError::TooLarge => IMAGE_TOO_LARGE,
        ImageError::Mismatch(_) => IMAGE_MISMATCH,
    }
}

fn attachment_refusal(error: AttachmentError) -> Refusal {
    match error {
        AttachmentError::Database(DatabaseError::Rejected(_)) => INVALID_UPLOAD,
        AttachmentError::Database(error) => error.into(),
        AttachmentError::NotFound(_) => ATTACHMENT_NOT_FOUND,
        AttachmentError::CleanedUp { .. } => ATTACHMENT_UNAVAILABLE,
        AttachmentError::Content { .. } => ATTACHMENT_UNAVAILABLE,
        AttachmentError::NotStored(_) => ATTACHMENT_NOT_STORED,
    }
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "Attachment")]
pub(crate) struct AttachmentView {
    id: String,
    mime: String,
    byte_length: u64,
    sha256: String,
    display_name: Option<String>,
    created_at_us: i64,
    available: bool,
}

fn attachment_json(record: &AttachmentRecord) -> AttachmentView {
    AttachmentView {
        id: record.id.to_string(),
        mime: record.mime.clone(),
        byte_length: record.byte_length,
        sha256: record.sha256.to_string(),
        display_name: record.display_name.clone(),
        created_at_us: record.created_at.as_unix_micros(),
        available: record.is_available(),
    }
}

pub(super) async fn upload(database: &DatabaseHandle, body: &[u8]) -> Result<Reply, Refusal> {
    let wire: UploadInput = serde_json::from_slice(body).map_err(|_| INVALID_UPLOAD)?;
    let mime = ImageMime::from_mime(&wire.mime).ok_or(UNSUPPORTED_IMAGE_TYPE)?;
    if wire.data_base64.len() > MAX_IMAGE_BYTES.div_ceil(3) * 4 {
        return Err(IMAGE_TOO_LARGE);
    }
    let bytes = STANDARD
        .decode(wire.data_base64.as_bytes())
        .map_err(|_| MALFORMED_IMAGE_DATA)?;
    let image = ImageInput::new(mime, bytes).map_err(image_refusal)?;
    let id = database
        .create_user_attachment(Attachment {
            content: image.into_bytes(),
            mime: mime.as_str().to_owned(),
            display_name: wire.display_name,
        })
        .await
        .map_err(attachment_refusal)?;
    let record = database.attachment(id).await?.ok_or(INTERNAL)?;
    log::info!("API server stored {id} ({} bytes)", record.byte_length);
    Ok(Reply::new(
        StatusCode::CREATED,
        envelope(serde_json::json!({
            "attachment": attachment_json(&record),
        })),
    ))
}

async fn downloadable_record(
    database: &DatabaseHandle,
    id: AttachmentId,
) -> Result<AttachmentRecord, Refusal> {
    let record = database.attachment(id).await?.ok_or(ATTACHMENT_NOT_FOUND)?;
    match record.origin {
        AttachmentOrigin::UserProvided if ImageMime::from_mime(&record.mime).is_some() => {
            Ok(record)
        }
        AttachmentOrigin::ModelProduced if record.mime == SpeechParameters::MIME => Ok(record),
        AttachmentOrigin::UserProvided | AttachmentOrigin::ModelProduced => {
            Err(ATTACHMENT_NOT_FOUND)
        }
    }
}

pub(super) async fn metadata(
    database: &DatabaseHandle,
    id: AttachmentId,
) -> Result<Reply, Refusal> {
    let record = downloadable_record(database, id).await?;
    Ok(Reply::ok(envelope(serde_json::json!({
        "attachment": attachment_json(&record),
    }))))
}

pub(super) async fn content(
    database: &DatabaseHandle,
    id: AttachmentId,
) -> Result<HttpResponse, Refusal> {
    let record = downloadable_record(database, id).await?;
    let content = database
        .attachment_content(id)
        .await
        .map_err(attachment_refusal)?;
    let (mime, disposition, bytes) = match record.origin {
        AttachmentOrigin::ModelProduced => (SpeechParameters::MIME, "attachment", content.bytes),
        AttachmentOrigin::UserProvided => {
            let mime = ImageMime::from_mime(&record.mime).ok_or(ATTACHMENT_NOT_FOUND)?;
            let image = ImageInput::new(mime, content.bytes).map_err(|_| ATTACHMENT_UNAVAILABLE)?;
            (mime.as_str(), "inline", image.into_bytes())
        }
    };
    let mut response = HttpResponse::builder(StatusCode::OK)
        .header(header::CACHE_CONTROL, "private, no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_DISPOSITION, disposition)
        .body(bytes);
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    Ok(response)
}

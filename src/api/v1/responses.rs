use super::contracts::envelope;
use super::{
    API_VERSION, HttpResponse, INVALID_REQUEST, JobId, NOT_FOUND, OUTPUT_TOO_LARGE, Refusal,
    RequestNumber, Shared, StatusCode, Value, catalog, dashboard, routing, wire,
};
use serde_json::value::RawValue;

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ProviderResponse")]
pub(crate) struct ProviderResponseView {
    request: u32,
    text: String,
    text_offset: u32,
    text_complete: bool,
    requests_tools: bool,
    created_at_us: i64,
}

#[derive(serde::Serialize, ts_rs::TS)]
#[ts(rename = "ProviderResponses")]
pub(crate) struct ProviderResponsesView {
    job: String,
    responses: Vec<ProviderResponseView>,
    next_after: Option<u32>,
    next_text_offset: Option<u32>,
    has_more: bool,
}

pub(super) async fn provider_request(
    shared: &Shared,
    job: JobId,
    request: RequestNumber,
) -> Result<HttpResponse, Refusal> {
    #[derive(serde::Serialize)]
    struct ProviderRequestView {
        api_version: u32,
        dropped_turns: u32,
        job: String,
        messages: Vec<Box<RawValue>>,
        parameters: Box<RawValue>,
        request: u32,
        response: Option<Box<RawValue>>,
        tools: Option<Box<RawValue>>,
    }

    let record = shared
        .database
        .provider_request_as(job, request)
        .await?
        .ok_or(NOT_FOUND)?;
    let view = ProviderRequestView {
        api_version: API_VERSION,
        dropped_turns: record.dropped_turns,
        job: job.to_string(),
        messages: record.messages,
        parameters: record.parameters,
        request: request.get(),
        response: record.response,
        tools: record.tools,
    };
    let bytes = wire::bounded_json(&view, shared.response_bytes)?;
    Ok(wire::json_bytes_response(StatusCode::OK, bytes))
}

pub(super) async fn provider_responses(
    shared: &Shared,
    job: JobId,
    after: Option<RequestNumber>,
    limit: usize,
    text_offset: u32,
) -> Result<Value, Refusal> {
    if super::outputs::require_output_job(&shared.database, job).await? {
        return Err(Refusal::new(
            ntex::http::StatusCode::SERVICE_UNAVAILABLE,
            "decision_response_unavailable",
            "Decision evidence is available through typed history",
        ));
    }
    let read_after = if text_offset > 0 {
        after.and_then(|request| RequestNumber::new(request.get() - 1))
    } else {
        after
    };
    let records = shared
        .database
        .provider_responses(job, read_after, limit, shared.response_bytes)
        .await?;
    provider_response_page(job, after, text_offset, records, shared.response_bytes)
}

fn provider_response_page(
    job: JobId,
    after: Option<RequestNumber>,
    text_offset: u32,
    records: crate::db::entities::ProviderResponsesPage,
    response_bytes: usize,
) -> Result<Value, Refusal> {
    if text_offset > 0 && records.responses.first().map(|response| response.request) != after {
        return Err(INVALID_REQUEST);
    }
    let envelope =
        |responses: Vec<ProviderResponseView>, next_after, next_text_offset, has_more| {
            envelope(serde_json::json!(ProviderResponsesView {
                job: job.to_string(),
                responses,
                next_after,
                next_text_offset,
                has_more,
            }))
        };
    let mut size =
        dashboard::serialized_len(&envelope(Vec::new(), Some(u32::MAX), Some(u32::MAX), true))?;
    let mut page = Vec::new();
    let mut more = records.has_more;
    let mut next = None;
    let mut next_offset = 0;
    for record in records.responses {
        let offset = if page.is_empty() {
            text_offset as usize
        } else {
            0
        };
        if offset > record.text.len() || !record.text.is_char_boundary(offset) {
            return Err(INVALID_REQUEST);
        }
        let mut response = ProviderResponseView {
            request: record.request.get(),
            text: String::new(),
            text_offset: offset as u32,
            text_complete: false,
            requests_tools: record.requests_tools,
            created_at_us: record.recorded_at.as_unix_micros(),
        };
        let base = dashboard::serialized_len(&response)? + 1;
        let available = response_bytes.saturating_sub(size + base);
        let mut bytes = 0;
        let mut end = offset;
        for character in record.text[offset..].chars() {
            let cost = crate::db::entities::escaped_json_char_cost(character);
            if bytes + cost > available {
                break;
            }
            bytes += cost;
            end += character.len_utf8();
        }
        if size + base > response_bytes || (end == offset && offset < record.text.len()) {
            if page.is_empty() {
                return Err(OUTPUT_TOO_LARGE);
            }
            more = true;
            break;
        }
        response.text = record.text[offset..end].to_owned();
        let text_complete = end == record.text.len();
        response.text_complete = text_complete;
        size += base + bytes;
        next = Some(record.request.get());
        next_offset = if text_complete { 0 } else { end as u32 };
        let partial = !text_complete;
        page.push(response);
        if partial {
            more = true;
            break;
        }
    }
    Ok(envelope(
        page,
        if more { next } else { None },
        if more { Some(next_offset) } else { None },
        more,
    ))
}

pub(super) fn responses_query(query: &str) -> Result<(Option<RequestNumber>, usize, u32), Refusal> {
    let mut offset = None;
    let (after, limit) = catalog::page_query_with(
        query,
        "after",
        |value| {
            routing::decimal::<u32>(value)
                .and_then(RequestNumber::new)
                .ok_or(INVALID_REQUEST)
        },
        super::DEFAULT_OUTPUT_PAGE,
        super::MAX_OUTPUT_PAGE,
        |key, value| {
            if key != "text_offset" || offset.is_some() {
                return Err(INVALID_REQUEST);
            }
            offset = Some(
                routing::decimal::<u32>(value)
                    .filter(|offset| *offset > 0)
                    .ok_or(INVALID_REQUEST)?,
            );
            Ok(())
        },
    )?;
    if offset.is_some() && after.is_none() {
        return Err(INVALID_REQUEST);
    }
    Ok((after, limit, offset.unwrap_or(0)))
}

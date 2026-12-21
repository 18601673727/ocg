use ntex::io::IoRef;
use ntex::util::{Either, select};
use std::future::Future;

use super::contracts::envelope;
use super::{
    ApiRequest, Arc, DatabaseError, HeaderMap, HeaderValue, HttpRequest, HttpResponse, Route,
    Shared, StatusCode, Value, admit, assets, attachments, authorize, decimal, events, header,
    respond, submissions, subscriptions, web,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(super) status: StatusCode,
    pub(super) code: &'static str,
    pub(super) message: &'static str,
    pub(super) allow: &'static str,
    reason: Option<std::sync::Arc<str>>,
}

impl Refusal {
    pub(crate) const fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            allow: "GET",
            reason: None,
        }
    }

    pub(super) const fn with_message(mut self, message: &'static str) -> Self {
        self.message = message;
        self
    }

    const fn with_allow(mut self, allow: &'static str) -> Self {
        self.allow = allow;
        self
    }

    pub(super) fn with_reason(mut self, reason: String) -> Self {
        self.reason = Some(reason.into());
        self
    }

    pub(super) fn response(&self) -> HttpResponse {
        let body = envelope(serde_json::json!({
            "error": serde_json::json!({
                "code": self.code.to_owned(),
                "message": self.reason.as_deref().unwrap_or(self.message),
            }),
        }));
        let mut response = json_response(self.status, &body);
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if self.status == StatusCode::METHOD_NOT_ALLOWED {
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static(self.allow));
        }
        response
    }
}

pub(crate) struct Reply {
    pub(super) status: StatusCode,
    pub(super) body: Value,
    cookie: Option<String>,
    bearer_challenge: bool,
}

impl Reply {
    pub(crate) fn new(status: StatusCode, body: Value) -> Self {
        Self {
            status,
            body,
            cookie: None,
            bearer_challenge: false,
        }
    }

    pub(crate) fn ok(body: Value) -> Self {
        Self::new(StatusCode::OK, body)
    }

    pub(super) fn with_cookie(status: StatusCode, body: Value, cookie: String) -> Self {
        Self {
            cookie: Some(cookie),
            ..Self::new(status, body)
        }
    }

    pub(super) fn with_bearer_challenge(mut self) -> Self {
        self.bearer_challenge = true;
        self
    }

    pub(super) fn into_response(self, response_bytes: usize) -> HttpResponse {
        let body = match bounded_json(&self.body, response_bytes) {
            Ok(body) => body,
            Err(refusal) => return refusal.response(),
        };
        let mut response = json_bytes_response(self.status, body);
        if self.bearer_challenge {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if let Some(cookie) = &self.cookie {
            match HeaderValue::from_str(cookie) {
                Ok(value) => {
                    response.headers_mut().insert(header::SET_COOKIE, value);
                }
                Err(_) => return INTERNAL.response(),
            }
        }
        response
    }
}

pub(crate) const INVALID_REQUEST: Refusal = Refusal::new(
    StatusCode::BAD_REQUEST,
    "invalid_request",
    "the request's path or query is not one this API accepts",
);
pub(super) const UNAUTHENTICATED: Refusal = Refusal::new(
    StatusCode::UNAUTHORIZED,
    "unauthenticated",
    "a valid bearer token is required",
);
pub(super) const FORBIDDEN_HOST: Refusal = Refusal::new(
    StatusCode::FORBIDDEN,
    "forbidden_host",
    "the Host header does not name this listener",
);
pub(super) const FORBIDDEN_ORIGIN: Refusal = Refusal::new(
    StatusCode::FORBIDDEN,
    "forbidden_origin",
    "cross-origin requests are refused",
);
pub(super) const NOT_FOUND: Refusal =
    Refusal::new(StatusCode::NOT_FOUND, "not_found", "no such resource");
pub(super) const JOB_NOT_FOUND: Refusal =
    Refusal::new(StatusCode::NOT_FOUND, "job_not_found", "no such Job");
pub(super) const METHOD_NOT_ALLOWED: Refusal = Refusal::new(
    StatusCode::METHOD_NOT_ALLOWED,
    "method_not_allowed",
    "only GET is accepted",
);
pub(super) const ONLY_POST: Refusal = METHOD_NOT_ALLOWED
    .with_message("only POST is accepted")
    .with_allow("POST");
pub(super) const SESSION_METHODS: Refusal = METHOD_NOT_ALLOWED
    .with_message("only GET or DELETE is accepted")
    .with_allow("GET, DELETE");
pub(super) const PROFILE_METHODS: Refusal = METHOD_NOT_ALLOWED
    .with_message("only POST or DELETE is accepted")
    .with_allow("POST, DELETE");
pub(super) const URI_TOO_LONG: Refusal = Refusal::new(
    StatusCode::URI_TOO_LONG,
    "uri_too_long",
    "the request's path or query is too long",
);
pub(super) const HEADERS_TOO_LARGE: Refusal = Refusal::new(
    StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
    "headers_too_large",
    "the request's headers are too large",
);
pub(super) const BODY_NOT_ACCEPTED: Refusal = Refusal::new(
    StatusCode::PAYLOAD_TOO_LARGE,
    "body_not_accepted",
    "a request may not carry a body",
);
pub(super) const BODY_TOO_LARGE: Refusal = Refusal::new(
    StatusCode::PAYLOAD_TOO_LARGE,
    "body_too_large",
    "the body is larger than a submission may be",
);
pub(super) const LENGTH_REQUIRED: Refusal = Refusal::new(
    StatusCode::LENGTH_REQUIRED,
    "length_required",
    "a submission must declare its one Content-Length and no Transfer-Encoding",
);
pub(super) const UNSUPPORTED_MEDIA_TYPE: Refusal = Refusal::new(
    StatusCode::UNSUPPORTED_MEDIA_TYPE,
    "unsupported_media_type",
    "a submission must be application/json",
);
pub(super) const OUTPUT_TOO_LARGE: Refusal = Refusal::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    "output_too_large",
    "the next output is larger than a response may be; it is not truncated",
);
pub(crate) const DATABASE_BUSY: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "database_busy",
    "the database is busy; retry later",
);
pub(crate) const DATABASE_UNAVAILABLE: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "database_unavailable",
    "the database cannot be read now",
);
pub(crate) const SHUTTING_DOWN: Refusal = Refusal::new(
    StatusCode::SERVICE_UNAVAILABLE,
    "shutting_down",
    "OCG is shutting down",
);
pub(crate) const INCONSISTENT_RECORD: Refusal = Refusal::new(
    StatusCode::INTERNAL_SERVER_ERROR,
    "inconsistent_record",
    "the Job's record cannot be described truthfully",
);
pub(crate) const INTERNAL: Refusal = Refusal::new(
    StatusCode::INTERNAL_SERVER_ERROR,
    "internal",
    "the request could not be answered",
);

impl From<DatabaseError> for Refusal {
    fn from(error: DatabaseError) -> Self {
        match error {
            DatabaseError::ReadQueueFull => DATABASE_BUSY,
            DatabaseError::ReadsClosed => SHUTTING_DOWN,
            DatabaseError::ReadsStorageFailed(_)
            | DatabaseError::ReadInterrupted
            | DatabaseError::ReadPoolStopped
            | DatabaseError::Read(_) => DATABASE_UNAVAILABLE,
            _ => INTERNAL,
        }
    }
}

fn json_response(status: StatusCode, body: &Value) -> HttpResponse {
    json_bytes_response(status, body.to_string().into_bytes())
}

fn uncached_response(status: StatusCode) -> ntex::web::HttpResponseBuilder {
    let mut response = HttpResponse::builder(status);
    response
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    response
}

pub(super) fn empty_response(status: StatusCode) -> HttpResponse {
    uncached_response(status).build()
}

pub(super) fn json_bytes_response(status: StatusCode, body: Vec<u8>) -> HttpResponse {
    uncached_response(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
}

pub(super) fn bounded_json(body: &impl serde::Serialize, limit: usize) -> Result<Vec<u8>, Refusal> {
    struct Body {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for Body {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("response byte limit exceeded"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Body {
        bytes: Vec::with_capacity(limit.min(4096)),
        limit,
    };
    serde_json::to_writer(&mut output, body).map_err(|_| OUTPUT_TOO_LARGE)?;
    Ok(output.bytes)
}

pub(super) async fn answer(
    shared: &web::AppState<Arc<Shared>>,
    _: (),
    request: HttpRequest,
    payload: web::types::Payload,
) -> HttpResponse {
    match admit(
        &request,
        shared.port,
        &shared.token,
        &shared.browser,
        shared.assets.is_some(),
    ) {
        Err(refusal) => refusal.response(),
        Ok(None) => {
            let served = match shared.assets.as_ref() {
                Some(assets) => assets.serve(request.path()).await,
                None => Err(NOT_FOUND),
            };
            match served {
                Ok(asset) => assets::response(asset),
                Err(refusal) => refusal.response(),
            }
        }
        Ok(Some(ApiRequest {
            caller,
            route,
            body_limit: limit,
        })) => match authorize(&caller, route) {
            Ok(Route::GatewayResponse) => {
                super::gateway::respond(
                    shared,
                    request.io().cloned(),
                    LimitedBody { payload, limit },
                )
                .await
            }
            Ok(Route::Mcp) => while_connected(&shared.closing, request.io(), async {
                match (LimitedBody { payload, limit }).read().await {
                    Ok(body) => super::mcp::answer(shared, request.headers(), &body).await,
                    Err(refusal) => refusal.response(),
                }
            })
            .await
            .unwrap_or_else(|refusal| refusal.response()),
            Ok(Route::Events { job, after_seq }) => {
                events::open(shared, request.io().cloned(), job, after_seq)
                    .await
                    .unwrap_or_else(|refusal| refusal.response())
            }
            Ok(Route::Subscription(topic)) => {
                subscriptions::open(shared, request.io().cloned(), topic)
                    .unwrap_or_else(|refusal| refusal.response())
            }
            Ok(Route::ProviderRequest(job, request)) => {
                super::responses::provider_request(shared, job, request)
                    .await
                    .unwrap_or_else(|refusal| refusal.response())
            }
            Ok(Route::AttachmentContent(attachment)) => {
                attachments::content(&shared.database, attachment)
                    .await
                    .unwrap_or_else(|refusal| refusal.response())
            }
            Ok(route) => match respond(
                route,
                &caller,
                &request,
                LimitedBody { payload, limit },
                shared,
            )
            .await
            {
                Ok(reply) => reply.into_response(shared.response_bytes),
                Err(refusal) => refusal.response(),
            },
            Err(refusal) => refusal.response(),
        },
    }
}

pub(super) fn submission_body(headers: &HeaderMap, limit: usize) -> Result<(), Refusal> {
    let mut lengths = headers.get_all(header::CONTENT_LENGTH);
    let length = match (lengths.next(), lengths.next()) {
        (Some(length), None) if !headers.contains_key(header::TRANSFER_ENCODING) => length,
        _ => return Err(LENGTH_REQUIRED),
    };
    let length = length
        .to_str()
        .ok()
        .and_then(decimal::<usize>)
        .ok_or(LENGTH_REQUIRED)?;
    if length > limit {
        return Err(BODY_TOO_LARGE);
    }
    let json = single(headers, &header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            let mut parts = value.split(';').map(str::trim);
            parts
                .next()
                .is_some_and(|media| media.eq_ignore_ascii_case("application/json"))
                && parts.all(|parameter| parameter.eq_ignore_ascii_case("charset=utf-8"))
        });
    if json {
        Ok(())
    } else {
        Err(UNSUPPORTED_MEDIA_TYPE)
    }
}

pub(super) async fn while_connected<T>(
    closing: &flume::Receiver<()>,
    io: Option<&IoRef>,
    work: impl Future<Output = T>,
) -> Result<T, Refusal> {
    let interrupted = async {
        if let Some(io) = io {
            match select(closing.recv_async(), io.on_disconnect()).await {
                Either::Left(_) => SHUTTING_DOWN,
                Either::Right(()) => Refusal::new(
                    StatusCode::REQUEST_TIMEOUT,
                    "client_disconnected",
                    "The client disconnected",
                ),
            }
        } else {
            let _ = closing.recv_async().await;
            SHUTTING_DOWN
        }
    };
    match select(interrupted, work).await {
        Either::Left(refusal) => Err(refusal),
        Either::Right(value) => Ok(value),
    }
}

pub(super) struct LimitedBody {
    payload: web::types::Payload,
    limit: usize,
}

impl LimitedBody {
    pub(super) async fn read(mut self) -> Result<Vec<u8>, Refusal> {
        let mut body = Vec::new();
        while let Some(chunk) = self.payload.recv().await {
            let chunk = chunk.map_err(|_| submissions::INVALID_BODY)?;
            if body.len() + chunk.len() > self.limit {
                return Err(BODY_TOO_LARGE);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

pub(super) fn single<'a>(
    headers: &'a HeaderMap,
    name: &header::HeaderName,
) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name);
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

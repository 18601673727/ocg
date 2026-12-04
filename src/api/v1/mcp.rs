use super::{HeaderMap, HttpResponse, Shared, StatusCode, wire};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};

mod tools;

const CURRENT: &str = "2026-07-28";
const HANDSHAKE: &str = "2025-11-25";
const VERSIONS: [&str; 3] = [CURRENT, HANDSHAKE, "2025-06-18"];
const INSTRUCTIONS: &str = "Use the OCG model catalog to choose a configured target. Include the question and any relevant project excerpts in the request.";

struct RpcError {
    status: StatusCode,
    error: Value,
}

impl RpcError {
    fn new(status: StatusCode, code: i32, message: &str) -> Self {
        Self {
            status,
            error: json!({"code": code, "message": message}),
        }
    }

    fn invalid_params() -> Self {
        Self::new(StatusCode::BAD_REQUEST, -32602, "Invalid method parameters")
    }

    fn invalid_request() -> Self {
        Self::new(StatusCode::BAD_REQUEST, -32600, "Invalid JSON-RPC request")
    }

    fn mismatch() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            -32020,
            "MCP request headers do not match the request body",
        )
    }

    fn method_response(mut self, protocol: &Protocol, id: &Value) -> HttpResponse {
        if matches!(protocol, Protocol::Handshake) {
            self.status = StatusCode::OK;
        }
        self.response(id)
    }

    fn response(self, id: &Value) -> HttpResponse {
        let body = json!({"jsonrpc": "2.0", "id": id, "error": self.error});
        wire::json_bytes_response(self.status, body.to_string().into_bytes())
    }
}

fn header<'a>(headers: &'a HeaderMap, key: &'static str) -> Result<Option<&'a str>, RpcError> {
    let mut values = headers.get_all(key);
    let first = values
        .next()
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| RpcError::mismatch())?;
    if values.next().is_some() {
        return Err(RpcError::mismatch());
    }
    Ok(first)
}

fn name_matches(header: &str, name: &str) -> bool {
    match header
        .strip_prefix("=?base64?")
        .and_then(|body| body.strip_suffix("?="))
    {
        Some(encoded) => STANDARD
            .decode(encoded)
            .is_ok_and(|bytes| bytes == name.as_bytes()),
        None => header == name,
    }
}

enum Protocol {
    Handshake,
    Modern,
}

impl Protocol {
    fn from_request(headers: &HeaderMap, method: &str, params: &Value) -> Result<Self, RpcError> {
        let version = header(headers, "mcp-protocol-version")?;
        let meta = &params["_meta"];
        let body_version = meta.get("io.modelcontextprotocol/protocolVersion");
        if let Some(version) = version
            && !VERSIONS.contains(&version)
        {
            let mut error = RpcError::new(
                StatusCode::BAD_REQUEST,
                -32022,
                "Unsupported protocol version",
            );
            error.error["data"] = json!({"requested": version, "supported": VERSIONS});
            return Err(error);
        }
        if version != Some(CURRENT) && body_version.is_none() {
            return Ok(Self::Handshake);
        }
        if version != Some(CURRENT)
            || body_version.and_then(Value::as_str) != version
            || header(headers, "mcp-method")? != Some(method)
        {
            return Err(RpcError::mismatch());
        }
        if !meta["io.modelcontextprotocol/clientCapabilities"].is_object() {
            return Err(RpcError::invalid_params());
        }
        let name = match method {
            "tools/call" | "prompts/get" => params.get("name"),
            "resources/read" => params.get("uri"),
            _ => None,
        };
        match (header(headers, "mcp-name")?, name) {
            (Some(mirrored), Some(Value::String(name))) if name_matches(mirrored, name) => {}
            (None, None) => {}
            _ => return Err(RpcError::mismatch()),
        }
        Ok(Self::Modern)
    }

    async fn dispatch(
        &self,
        shared: &Shared,
        method: &str,
        mut params: Value,
    ) -> Result<Value, RpcError> {
        let info = json!({"name": "ocg", "version": env!("CARGO_PKG_VERSION")});
        let capabilities = json!({"tools": {}});
        let mut result = match method {
            "initialize" if matches!(self, Self::Handshake) => {
                let requested = params["protocolVersion"]
                    .as_str()
                    .ok_or_else(RpcError::invalid_params)?;
                if !params["capabilities"].is_object()
                    || !params["clientInfo"]["name"].is_string()
                    || !params["clientInfo"]["version"].is_string()
                {
                    return Err(RpcError::invalid_params());
                }
                let version = if VERSIONS[1..].contains(&requested) {
                    requested
                } else {
                    HANDSHAKE
                };
                json!({"protocolVersion": version, "capabilities": capabilities, "serverInfo": info, "instructions": INSTRUCTIONS})
            }
            "server/discover" if matches!(self, Self::Modern) => {
                json!({"supportedVersions": VERSIONS, "capabilities": capabilities, "instructions": INSTRUCTIONS})
            }
            "ping" => json!({}),
            "tools/list" => {
                if params.get("cursor").is_some() {
                    return Err(RpcError::invalid_params());
                }
                json!({"tools": tools::list()})
            }
            "tools/call" => {
                let arguments = match params
                    .as_object_mut()
                    .and_then(|map| map.remove("arguments"))
                {
                    None => Map::new(),
                    Some(Value::Object(arguments)) => arguments,
                    _ => return Err(RpcError::invalid_params()),
                };
                let name = params["name"]
                    .as_str()
                    .ok_or_else(RpcError::invalid_params)?;
                match tools::call(shared, name, arguments).await {
                    Ok(result) => result,
                    Err(tools::ToolCallError::UnknownTool) => {
                        return Err(RpcError::new(
                            StatusCode::BAD_REQUEST,
                            -32602,
                            "Unknown tool",
                        ));
                    }
                    Err(tools::ToolCallError::InvalidArguments) => {
                        return Err(RpcError::invalid_params());
                    }
                    Err(tools::ToolCallError::Execution(text)) => {
                        json!({"content": [{"type": "text", "text": text}], "isError": true})
                    }
                }
            }
            _ => {
                return Err(RpcError::new(
                    StatusCode::NOT_FOUND,
                    -32601,
                    "Method not found",
                ));
            }
        };
        if matches!(self, Self::Modern) {
            result["resultType"] = json!("complete");
            result["_meta"]["io.modelcontextprotocol/serverInfo"] = info;
        }
        Ok(result)
    }
}

pub(super) async fn answer(shared: &Shared, headers: &HeaderMap, bytes: &[u8]) -> HttpResponse {
    let mut message: Value = match serde_json::from_slice(bytes) {
        Ok(message) => message,
        Err(_) => {
            return RpcError::new(StatusCode::BAD_REQUEST, -32700, "Invalid JSON")
                .response(&Value::Null);
        }
    };
    let Some(object) = message.as_object_mut() else {
        return RpcError::invalid_request().response(&Value::Null);
    };
    let id = object.remove("id");
    if id
        .as_ref()
        .is_some_and(|id| !(id.is_i64() || id.is_u64() || id.is_string()))
        || object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || object.contains_key("result")
        || object.contains_key("error")
    {
        return RpcError::invalid_request().response(&Value::Null);
    }
    let params = object.remove("params").unwrap_or_else(|| json!({}));
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        return RpcError::invalid_request().response(id.as_ref().unwrap_or(&Value::Null));
    };
    let protocol = Protocol::from_request(headers, method, &params);
    let Some(id) = id else {
        let status = match protocol {
            Ok(_) if params.is_object() => StatusCode::ACCEPTED,
            Ok(_) => StatusCode::BAD_REQUEST,
            Err(error) => error.status,
        };
        return wire::empty_response(status);
    };
    let protocol = match protocol {
        Ok(protocol) => protocol,
        Err(error) => return error.response(&id),
    };
    if !params.is_object() {
        return RpcError::invalid_params().method_response(&protocol, &id);
    }
    match protocol.dispatch(shared, method, params).await {
        Ok(result) => {
            let response = json!({"jsonrpc": "2.0", "id": id, "result": result});
            match wire::bounded_json(&response, shared.response_bytes) {
                Ok(bytes) => wire::json_bytes_response(StatusCode::OK, bytes),
                Err(_) => RpcError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    -32603,
                    "MCP response exceeds the server size limit",
                )
                .method_response(&protocol, &id),
            }
        }
        Err(error) => error.method_response(&protocol, &id),
    }
}

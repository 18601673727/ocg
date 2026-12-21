use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ntex::url::Url as Uri;
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};

use super::registry::{
    ToolFailure, ToolFuture, ToolHandler, ToolRegistry, ToolRegistryError, register_static,
};
use crate::db::entities::ToolEffect;

pub(crate) const NAMES: [&str; 2] = ["web_fetch", "web_search"];
const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
const MAX_REDIRECTS: usize = 10;
const DEFAULT_ACCEPT: &str = "text/html, application/json, application/xml, text/plain, */*";
const SEARCH_URL_VARIABLE: &str = "OCG_WEB_SEARCH_URL";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FetchArguments {
    url: String,
    #[serde(default)]
    start_char: usize,
    #[serde(default = "default_max_chars")]
    max_chars: usize,
    #[serde(default)]
    format: FetchFormat,
}

fn default_max_chars() -> usize {
    8000
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FetchFormat {
    #[default]
    Text,
    Html,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArguments {
    query: String,
    #[serde(default = "default_search_limit")]
    limit: usize,
}

fn default_search_limit() -> usize {
    5
}

struct Fetch;

struct Search;

struct Response {
    url: Uri,
    status: u16,
    content_type: String,
    body: Vec<u8>,
    truncated: bool,
}

fn parse_url(url: &str) -> Result<Uri, ToolFailure> {
    let url = url.split('#').next().unwrap_or(url);
    url.parse::<Uri>()
        .ok()
        .filter(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https"))
                && uri.host().is_some_and(|host| !host.is_empty())
                && uri
                    .authority()
                    .is_some_and(|authority| !authority.as_str().contains('@'))
        })
        .ok_or_else(|| {
            ToolFailure::not_applied("use an absolute HTTP or HTTPS URL without credentials")
        })
}

fn redirect_url(current: &Uri, location: &str) -> Result<Uri, ToolFailure> {
    let location = location.split('#').next().unwrap_or(location);
    if location.contains("://") {
        return parse_url(location);
    }
    let scheme = current.scheme_str().unwrap_or("https");
    let authority = current.authority().map_or("", |value| value.as_str());
    if location.starts_with("//") {
        return parse_url(&format!("{scheme}:{location}"));
    }
    let path = if location.is_empty() {
        current.path_and_query().as_str().to_owned()
    } else if location.starts_with('?') {
        format!("{}{location}", current.path().as_str())
    } else if location.starts_with('/') {
        location.to_owned()
    } else {
        let directory = current
            .path()
            .as_str()
            .rsplit_once('/')
            .map_or("", |(directory, _)| directory);
        format!("{directory}/{location}")
    };
    let (path, query) = path
        .split_once('?')
        .map_or((path.as_str(), None), |(path, query)| (path, Some(query)));
    let mut segments = Vec::new();
    for segment in path.split('/').skip(1) {
        match segment {
            "." => {}
            ".." => {
                segments.pop();
            }
            segment => segments.push(segment),
        }
    }
    if path.ends_with("/.") || path.ends_with("/..") {
        segments.push("");
    }
    let path = segments.join("/");
    let query = query.map_or_else(String::new, |query| format!("?{query}"));
    parse_url(&format!("{scheme}://{authority}/{path}{query}"))
}

async fn request(url: &str, accept: &str) -> Result<Response, ToolFailure> {
    let mut url = parse_url(url)?;
    ntex::time::timeout(TIMEOUT, async {
        let non_public = Arc::new(AtomicBool::new(false));
        let client = crate::network::http::web_client(TIMEOUT, non_public.clone())
            .await
            .map_err(|_| ToolFailure::not_applied("HTTP client could not be initialized"))?;
        for redirects in 0..=MAX_REDIRECTS {
            non_public.store(false, Ordering::SeqCst);
            let response = client
                .get(url.clone())
                .set_header("Accept", accept)
                .set_header("Accept-Encoding", "identity")
                .send()
                .await
                .map_err(|_| {
                    if non_public.load(Ordering::SeqCst) {
                        ToolFailure::not_applied("address is not public")
                    } else {
                        ToolFailure::not_applied("HTTP request failed")
                    }
                })?;
            let status = response.status().as_u16();
            if matches!(status, 301 | 302 | 303 | 307 | 308)
                && let Some(location) = response.header("location")
            {
                if redirects == MAX_REDIRECTS {
                    return Err(ToolFailure::not_applied("HTTP redirect limit exceeded"));
                }
                let location = location.to_str().map_err(|_| {
                    ToolFailure::not_applied("HTTP redirect has an invalid location")
                })?;
                url = redirect_url(&url, location)?;
                continue;
            }
            let content_type = response
                .header("content-type")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .chars()
                .take(256)
                .collect();
            let mut payload = response.take_payload();
            let mut body = Vec::new();
            let mut truncated = false;
            while let Some(chunk) = payload.recv().await {
                let chunk = chunk.map_err(|_| {
                    ToolFailure::not_applied("HTTP response body could not be read")
                })?;
                let remaining = MAX_BODY_BYTES.saturating_sub(body.len());
                body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if chunk.len() > remaining {
                    truncated = true;
                    break;
                }
            }
            return Ok(Response {
                url,
                status,
                content_type,
                body,
                truncated,
            });
        }
        Err(ToolFailure::not_applied("HTTP redirect limit exceeded"))
    })
    .await
    .map_err(|_| ToolFailure::not_applied("HTTP request timed out"))?
}

fn decode_entities(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut remaining = text;
    while let Some(start) = remaining.find('&') {
        output.push_str(&remaining[..start]);
        remaining = &remaining[start..];
        let entity = remaining
            .find(';')
            .filter(|end| *end <= 32)
            .map(|end| (&remaining[1..end], end));
        let decoded = entity.and_then(|(name, _)| match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" | "#39" => Some('\''),
            "nbsp" => Some(' '),
            name => name
                .strip_prefix("#x")
                .or_else(|| name.strip_prefix("#X"))
                .and_then(|number| u32::from_str_radix(number, 16).ok())
                .or_else(|| {
                    name.strip_prefix('#')
                        .and_then(|number| number.parse().ok())
                })
                .and_then(char::from_u32),
        });
        if let (Some(character), Some((_, end))) = (decoded, entity) {
            output.push(character);
            remaining = &remaining[end + 1..];
        } else {
            output.push('&');
            remaining = &remaining[1..];
        }
    }
    output.push_str(remaining);
    output
}

fn html_text(html: &str) -> Result<String, ToolFailure> {
    static HIDDEN: std::sync::LazyLock<Result<Regex, regex::Error>> =
        std::sync::LazyLock::new(|| {
            Regex::new(
                r"(?is)<!--.*?-->|<script\b[^>]*>.*?</script\s*>|<style\b[^>]*>.*?</style\s*>",
            )
        });
    static TAGS: std::sync::LazyLock<Result<Regex, regex::Error>> =
        std::sync::LazyLock::new(|| Regex::new(r"(?s)<[^>]*>"));
    let hidden = HIDDEN
        .as_ref()
        .map_err(|_| ToolFailure::not_applied("HTML text extraction could not be initialized"))?;
    let tags = TAGS
        .as_ref()
        .map_err(|_| ToolFailure::not_applied("HTML text extraction could not be initialized"))?;
    let visible = hidden.replace_all(html, "");
    let text = decode_entities(&tags.replace_all(&visible, "\n"));
    Ok(text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n"))
}

impl ToolHandler for Fetch {
    fn version(&self) -> &str {
        "web_fetch-1"
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let arguments: FetchArguments = serde_json::from_value(arguments)
                .map_err(|_| ToolFailure::not_applied("invalid web_fetch arguments"))?;
            let response = request(&arguments.url, DEFAULT_ACCEPT).await?;
            crate::workspace::blocking::run(crate::workspace::blocking::Kind::Cpu, move || {
                let source = String::from_utf8_lossy(&response.body);
                let text = match arguments.format {
                    FetchFormat::Text
                        if response.content_type.to_ascii_lowercase().contains("html") =>
                    {
                        html_text(&source)?
                    }
                    FetchFormat::Text | FetchFormat::Html => source.into_owned(),
                };
                let total_chars = text.chars().count();
                let mut result = json!({
                    "url": response.url.to_string(), "status": response.status,
                    "content_type": response.content_type, "content": "",
                    "start_char": arguments.start_char, "total_chars": total_chars,
                    "next_start": null, "body_truncated": response.truncated,
                });
                let content = text
                    .chars()
                    .skip(arguments.start_char)
                    .take(arguments.max_chars)
                    .collect::<String>();
                let next = arguments.start_char.saturating_add(content.chars().count());
                result["content"] = json!(content);
                if next < total_chars {
                    result["next_start"] = json!(next);
                }
                Ok(result)
            })
            .await
            .map_err(|_| ToolFailure::not_applied("HTTP content could not be processed"))?
        })
    }
}

fn encode_query(query: &str) -> String {
    let mut encoded = String::new();
    for byte in query.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            const HEX: &[u8] = b"0123456789ABCDEF";
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    encoded
}

fn xml_field(item: &str, name: &str) -> Option<String> {
    let (_, tail) = item.split_once(&format!("<{name}>"))?;
    let (value, _) = tail.split_once(&format!("</{name}>"))?;
    let value = value
        .strip_prefix("<![CDATA[")
        .and_then(|value| value.strip_suffix("]]>"))
        .unwrap_or(value);
    Some(decode_entities(value))
}

fn configured_search_url(endpoint: &str, query: &str) -> Result<String, ToolFailure> {
    let endpoint = endpoint.split('#').next().unwrap_or(endpoint);
    if let Some((prefix, _)) = endpoint.split_once("{query}") {
        if !prefix
            .split_once("://")
            .is_some_and(|(_, rest)| rest.contains(['/', '?']))
        {
            return Err(ToolFailure::not_applied(
                "the search query placeholder must be in the endpoint path or query",
            ));
        }
        return Ok(endpoint.replace("{query}", query));
    }
    let url = parse_url(endpoint)?;
    let separator = if url.query().is_some() { '&' } else { '?' };
    Ok(format!("{url}{separator}format=json&q={query}"))
}

fn json_search_results(body: &[u8], limit: usize) -> Result<Value, ToolFailure> {
    #[derive(Deserialize)]
    struct SearchResponse {
        results: Vec<SearchResult>,
    }
    #[derive(Deserialize)]
    struct SearchResult {
        title: String,
        url: String,
        content: Option<String>,
        snippet: Option<String>,
    }
    let response: SearchResponse = serde_json::from_slice(body).map_err(|_| {
        ToolFailure::not_applied("configured search returned an invalid JSON result")
    })?;
    let truncated = response.results.len() > limit;
    let mut results = Vec::new();
    for item in response.results.into_iter().take(limit) {
        parse_url(&item.url)?;
        results.push(json!({
            "title": item.title, "url": item.url,
            "snippet": item.content.or(item.snippet).unwrap_or_default(),
        }));
    }
    Ok(json!({"provider":"configured", "results":results, "truncated":truncated}))
}

impl ToolHandler for Search {
    fn version(&self) -> &str {
        "web_search-1"
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    fn call(&self, arguments: Value) -> ToolFuture<'_> {
        Box::pin(async move {
            let arguments: SearchArguments = serde_json::from_value(arguments)
                .map_err(|_| ToolFailure::not_applied("invalid web_search arguments"))?;
            if arguments.query.trim().is_empty() {
                return Err(ToolFailure::not_applied("search query must not be empty"));
            }
            let query = encode_query(&arguments.query);
            let endpoint = std::env::var_os(SEARCH_URL_VARIABLE);
            let (url, accept) = match &endpoint {
                Some(endpoint) => (
                    configured_search_url(
                        endpoint.to_str().ok_or_else(|| {
                            ToolFailure::not_applied("the configured search URL must be UTF-8")
                        })?,
                        &query,
                    )?,
                    "application/json",
                ),
                None => (
                    format!("https://www.bing.com/search?format=rss&q={query}"),
                    DEFAULT_ACCEPT,
                ),
            };
            let response = request(&url, accept).await?;
            if !(200..300).contains(&response.status) {
                return Err(ToolFailure::not_applied(format!(
                    "public search returned HTTP {}",
                    response.status
                )));
            }
            if endpoint.is_some() {
                if response.truncated {
                    return Err(ToolFailure::not_applied(
                        "configured search response exceeds the body limit",
                    ));
                }
                return json_search_results(&response.body, arguments.limit);
            }
            let source = String::from_utf8_lossy(&response.body);
            if response.truncated || !source.contains("<rss") || !source.contains("</rss>") {
                return Err(ToolFailure::not_applied(
                    "public search did not return a complete RSS result; try again or use web_fetch with a known URL",
                ));
            }
            let mut results = Vec::new();
            let mut truncated = false;
            for item in source.split("<item>").skip(1) {
                let item = item.split_once("</item>").map_or(item, |(item, _)| item);
                let (Some(title), Some(url)) = (xml_field(item, "title"), xml_field(item, "link"))
                else {
                    return Err(ToolFailure::not_applied(
                        "public search returned an invalid result",
                    ));
                };
                parse_url(&url)?;
                let entry = json!({"title": title, "url": url, "snippet": xml_field(item, "description").unwrap_or_default()});
                results.push(entry);
                if results.len() > arguments.limit {
                    results.pop();
                    truncated = true;
                    break;
                }
            }
            Ok(json!({"provider":"bing", "results":results, "truncated":truncated}))
        })
    }
}

pub(crate) fn register(registry: &mut ToolRegistry) -> Result<(), ToolRegistryError> {
    register_static!(
        registry,
        "web_fetch",
        Some(
            "Access the internet: GET an HTTP or HTTPS webpage or API using OCG's configured proxy. Private and local addresses are refused. Returns the final URL, HTTP status, content type and UTF-8 content. HTML becomes readable text by default; format=html returns source. Follow next_start with start_char to read more (the URL is fetched again). body_truncated means the downloaded body exceeded 2 MiB; use a smaller resource or the site's pagination. No JavaScript execution. Use URLs without credentials."
        ),
        json!({
            "type":"object", "additionalProperties":false,
            "properties":{
                "url":{"type":"string", "minLength":1, "maxLength":2048},
                "start_char":{"type":"integer", "minimum":0, "maximum":MAX_BODY_BYTES},
                "max_chars":{"type":"integer", "minimum":1, "maximum":16000},
                "format":{"type":"string", "enum":["text", "html"]}
            }, "required":["url"]
        }),
        Arc::new(Fetch)
    )?;
    register_static!(
        registry,
        "web_search",
        Some(
            "Search the public web through OCG's configured proxy using the configured JSON search endpoint or Bing RSS by default. Returns titles, source URLs and snippets. Use web_fetch on result URLs to read and verify sources."
        ),
        json!({
            "type":"object", "additionalProperties":false,
            "properties":{
                "query":{"type":"string", "minLength":1, "maxLength":512},
                "limit":{"type":"integer", "minimum":1, "maximum":10}
            }, "required":["query"]
        }),
        Arc::new(Search)
    )?;
    for name in NAMES {
        registry.authorize(name)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{parse_url, redirect_url};

    #[test]
    fn url_and_redirect_validation_rejects_credentials() {
        assert!(parse_url("https://user:password@example.com/path").is_err());
        assert!(parse_url("file:///tmp/example").is_err());
        let current = parse_url("https://example.com/a/b?old=1").unwrap();
        assert_eq!(
            redirect_url(&current, "../c?new=2").unwrap().as_str(),
            "https://example.com/c?new=2"
        );
        assert!(redirect_url(&current, "//user:password@example.com/").is_err());
    }
}

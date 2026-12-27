//! The Responses gateway in front of a local stand-in for a Messages provider.

use super::{api::Api, host::Directory, host::Host, run};
use ntex::util::Bytes;
use ntex::web::{self, App, HttpRequest, HttpResponse};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const PNG: &str = "data:image/png;base64,iVBORw0KGgo=";

type Seen = Arc<Mutex<Vec<(Value, Vec<(String, String)>)>>>;

fn start(id: &str) -> Value {
    json!({"type":"message_start","message":{"type":"message","id":id,
        "usage":{"input_tokens":10,"cache_read_input_tokens":4,"cache_creation_input_tokens":2,"output_tokens":1}}})
}
fn block(index: u32, content: Value) -> Value {
    json!({"type":"content_block_start","index":index,"content_block":content})
}
fn delta(index: u32, delta: Value) -> Value {
    json!({"type":"content_block_delta","index":index,"delta":delta})
}
fn end(index: u32) -> Value {
    json!({"type":"content_block_stop","index":index})
}
fn text(index: u32, parts: &[&str]) -> Vec<Value> {
    let mut events = vec![block(index, json!({"type":"text","text":""}))];
    events.extend(
        parts
            .iter()
            .map(|part| delta(index, json!({"type":"text_delta","text":part}))),
    );
    events.push(end(index));
    events
}
fn thinking(index: u32) -> Vec<Value> {
    vec![
        block(index, json!({"type":"thinking","thinking":""})),
        delta(
            index,
            json!({"type":"thinking_delta","thinking":"private reasoning"}),
        ),
        delta(index, json!({"type":"signature_delta","signature":"sig"})),
        end(index),
    ]
}
fn tool(index: u32, id: &str, name: &str, fragments: &[&str]) -> Vec<Value> {
    let mut events = vec![block(
        index,
        json!({"type":"tool_use","id":id,"name":name,"input":{}}),
    )];
    events.extend(fragments.iter().map(|part| {
        delta(
            index,
            json!({"type":"input_json_delta","partial_json":part}),
        )
    }));
    events.push(end(index));
    events
}
fn stop(reason: &str) -> Vec<Value> {
    vec![
        // Cumulative counts: the last value replaces earlier ones.
        json!({"type":"message_delta","delta":{"stop_reason":reason},
            "usage":{"output_tokens":7,"output_tokens_details":{"thinking_tokens":3}}}),
        json!({"type":"message_stop"}),
    ]
}

fn report_schema() -> Value {
    fn object(properties: Value) -> Value {
        let mut required: Vec<_> = properties.as_object().unwrap().keys().collect();
        // Keep required keys sorted regardless of serde_json's preserve_order feature.
        required.sort_unstable();
        json!({"type":"object","additionalProperties":false,"properties":properties,"required":required})
    }
    let section = object(
        json!({"title":{"type":"string"},"notes":{"type":"array","items":{"type":"string"}}}),
    );
    let sections = json!({"type":"array","items":section});
    let issue = object(json!({
        "kind":{"type":"string","enum":["layout","spelling","grammar","links","images","other"]},
        "problem":section,"suggestion":section
    }));
    let task = object(json!({
        "id":{"type":"string"},"priority":{"type":"integer","enum":[1,2,3]},
        "goal":section,"steps":section,"result":section
    }));
    object(json!({
        "summary":section,"scope":section,"audience":section,"style":section,
        "highlights":sections,"comments":sections,"issues":{"type":"array","items":issue},
        "conclusion":section,"tasks":{"type":"array","items":task},"appendices":sections
    }))
}

fn report() -> Value {
    let section = json!({"title":"示例章节","notes":["Check headings"]});
    let tasks = [1, 2, 3].map(|priority| {
        json!({"id":format!("task-{priority}"),"priority":priority,
            "goal":section,"steps":section,"result":section})
    });
    json!({
        "summary":section,"scope":section,"audience":section,"style":section,
        "highlights":[section],"comments":[section],"issues":[],
        "conclusion":section,"tasks":tasks,"appendices":[section]
    })
}

/// The provider's reply for the case named in the first user message.
fn script(case: &str, offered: &str) -> Vec<Value> {
    let mut events = vec![start(&format!("msg_{case}")), json!({"type":"ping"})];
    match case {
        "report" => {
            events.extend(thinking(0));
            events.extend(text(1, &[&report().to_string()]));
            events.extend(stop("end_turn"));
        }
        "report_refusal" | "report_max_tokens" | "report_schema_enforcement_failed" => {
            events.extend(text(0, &["{\"summary\":"]));
            events.extend(stop(case.strip_prefix("report_").unwrap()));
        }
        "text" => {
            events.extend(thinking(0));
            events.extend(text(1, &["Hello", " world"]));
            events.extend(stop("end_turn"));
        }
        "one_tool" => {
            events.extend(tool(0, "toolu_1", offered, &["{\"sku\":", "\"A12\"}"]));
            events.extend(stop("tool_use"));
        }
        "two_tools" => {
            events.extend(text(0, &["Looking"]));
            events.extend(tool(1, "toolu_1", offered, &["{\"sku\":\"A12\"}"]));
            events.extend(tool(2, "toolu_2", offered, &[]));
            events.extend(stop("tool_use"));
        }
        "max_tokens" | "model_context_window_exceeded" => {
            events.extend(text(0, &["Partial"]));
            events.extend(tool(1, "toolu_1", offered, &["{\"sku\":"]));
            events.extend(stop(case));
        }
        "refusal" => {
            events.extend(text(0, &["I"]));
            events.extend(tool(1, "toolu_1", offered, &["{}"]));
            events.extend(stop("refusal"));
        }
        "pause_turn" => {
            events.extend(text(0, &["Waiting"]));
            events.extend(stop("pause_turn"));
        }
        "thinking_only" => {
            events.extend(thinking(0));
            events.extend(stop("end_turn"));
        }
        "error" => {
            events.extend(text(0, &["Partial"]));
            events.push(
                json!({"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}),
            );
        }
        "cut" => events.extend(text(0, &["Partial"])),
        _ => {
            events.extend(text(0, &["ok"]));
            events.extend(stop("end_turn"));
        }
    }
    events
}

fn case_of(body: &Value) -> String {
    body["messages"][0]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|block| block["text"].as_str()?.strip_prefix("case:"))
        .unwrap_or("plain")
        .to_owned()
}

fn chat_reply() -> HttpResponse {
    let frames = [
        json!({"choices":[{"index":0,"delta":{"role":"assistant","content":"chat answer"},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}),
    ];
    let body: String = frames.iter().map(|f| format!("data: {f}\n\n")).collect();
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .body(format!("{body}data: [DONE]\n\n"))
}

fn provider(seen: Seen) -> web::test::TestServer {
    web::test::server(async move |_| {
        let messages = seen.clone();
        App::new()
            .service(web::resource("/v1/messages").route(web::post().to(
                async move |request: HttpRequest, body: Bytes| {
                    let body: Value = serde_json::from_slice(&body).unwrap();
                    let headers = request
                        .headers()
                        .iter()
                        .map(|(name, value)| {
                            (
                                name.as_str().to_owned(),
                                value.to_str().unwrap_or_default().to_owned(),
                            )
                        })
                        .collect();
                    let case = case_of(&body);
                    let offered = body["tools"][0]["name"].as_str().unwrap_or("").to_owned();
                    messages.lock().unwrap().push((body, headers));
                    if let Some(status) = case.strip_prefix("status_") {
                        let status = ntex::http::StatusCode::from_u16(status.parse().unwrap()).unwrap();
                        return HttpResponse::builder(status)
                            .header("retry-after", "7")
                            .json(&json!({"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}));
                    }
                    let body: String = script(&case, &offered)
                        .iter()
                        .map(|event| format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap()))
                        .collect();
                    HttpResponse::Ok()
                        .content_type("text/event-stream")
                        .body(body)
                },
            )))
            .service(
                web::resource("/v1/chat/completions")
                    .route(web::post().to(async || chat_reply())),
            )
    })
}

async fn model(api: &Api, endpoint: &str, protocol: &str, name: &str, parameters: Value) -> String {
    let created = api
        .post(
            "profiles",
            json!({
                "kind":"llm", "name":name, "model":name, "endpoint":endpoint, "protocol":protocol,
                "credential_ref":name, "credential":format!("local-{}", Uuid::now_v7()),
                "declared_capabilities":["chat","tools","vision","reasoning"],
                "context_window":65536, "parameters":parameters
            }),
        )
        .await;
    format!("ocg-{}", created["profile_id"].as_str().unwrap())
}

fn user(text: &str) -> Value {
    json!({"type":"message","role":"user","content":[{"type":"input_text","text":text}]})
}
fn inventory() -> Value {
    json!({"type":"function","name":"inventory.count","description":"Count","strict":true,
        "parameters":{"type":"object","properties":{"sku":{"type":"string"}},"anyOf":[{}]}})
}
fn ask(alias: &str, case: &str) -> Value {
    json!({"model":alias,"stream":true,"input":[user(&format!("case:{case}"))],"tools":[inventory()]})
}

fn events(body: &str) -> Vec<Value> {
    body.split("\n\n")
        .filter_map(|frame| {
            let data = frame.lines().find_map(|line| line.strip_prefix("data: "))?;
            Some(serde_json::from_str(data).unwrap())
        })
        .collect()
}
fn kinds(events: &[Value]) -> Vec<&str> {
    events.iter().map(|e| e["type"].as_str().unwrap()).collect()
}
async fn answer(api: &Api, request: &Value) -> Vec<Value> {
    let (status, _, body) = api.respond(request).await;
    assert_eq!(status, 200, "{body}");
    events(&body)
}
fn terminal(events: &[Value]) -> &Value {
    &events.last().unwrap()["response"]
}
fn output_types(response: &Value) -> Vec<&str> {
    response["output"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["type"].as_str().unwrap())
        .collect()
}

async fn structured_output(api: &Api, open: &str, pinned: &str, seen: &Seen) {
    let schema = report_schema();
    let format = json!({"type":"json_schema","schema":schema});
    let mut request = json!({
        "model":open,"stream":true,"store":false,"instructions":"Generate a report.",
        "input":"case:report","max_output_tokens":6200,
        "text":{"format":{"type":"json_schema","name":"review_report","strict":true,"schema":schema}}
    });
    let last = || seen.lock().unwrap().last().unwrap().0.clone();
    let events = answer(api, &request).await;
    let sent = last();
    assert_eq!(sent["max_tokens"], 6200);
    assert_eq!(sent["output_config"], json!({"format":format}));
    assert!(sent.get("text").is_none());
    assert_eq!(events.last().unwrap()["type"], "response.completed");
    let response = terminal(&events);
    assert_eq!(response["status"], "completed");
    assert_eq!(output_types(response), ["message"]);
    let part = &response["output"][0]["content"][0];
    assert_eq!(part["type"], "output_text");
    let parsed: Value = serde_json::from_str(part["text"].as_str().unwrap()).unwrap();
    assert_eq!(parsed, report());
    assert!(
        jsonschema::options()
            .offline()
            .build(&schema)
            .unwrap()
            .is_valid(&parsed)
    );

    request["reasoning"] = json!({"effort":"high"});
    for (model, effort) in [(pinned, "low"), (open, "high")] {
        request["model"] = json!(model);
        answer(api, &request).await;
        assert_eq!(
            last()["output_config"],
            json!({"format":format,"effort":effort})
        );
    }

    for (reason, status, detail) in [
        ("refusal", "incomplete", "content_filter"),
        ("max_tokens", "incomplete", "max_output_tokens"),
        (
            "schema_enforcement_failed",
            "failed",
            "schema_enforcement_failed",
        ),
    ] {
        request["input"] = json!(format!("case:report_{reason}"));
        let events = answer(api, &request).await;
        assert!(!kinds(&events).contains(&"response.completed"), "{reason}");
        assert_eq!(events.last().unwrap()["type"], format!("response.{status}"));
        let response = terminal(&events);
        assert_eq!(response["status"], status);
        assert_eq!(response["usage"]["output_tokens"], 7);
        if status == "failed" {
            assert_eq!(response["error"]["code"], detail);
        } else {
            assert_eq!(response["incomplete_details"]["reason"], detail);
        }
    }
}

#[test]
fn responses_requests_are_served_by_a_messages_provider() {
    run(async {
        let seen = Seen::default();
        let server = provider(seen.clone());
        let endpoint = server.url("/v1");
        let dir = Directory::new();
        let mut host = Host::start(&dir.0).await;
        let api = Api::new(&host);
        let pool = Uuid::now_v7().to_string();
        api.post(
            "pools",
            json!({"id":pool,"name":"gateway","capacity":2,"enabled":true}),
        )
        .await;
        for protocol in ["anthropic_messages", "openai_chat_completions"] {
            api.post(
                "executors",
                json!({"id":Uuid::now_v7().to_string(),"pool":pool,"name":protocol,
                "enabled":true,"capabilities":[{"operation":"llm_request","protocol":protocol}]}),
            )
            .await;
        }
        let pinned = model(
            &api,
            &endpoint,
            "anthropic_messages",
            "pinned",
            json!({"reasoning_effort":"low","max_tokens":512}),
        )
        .await;
        let open = model(&api, &endpoint, "anthropic_messages", "open", json!({})).await;
        let chat = model(
            &api,
            &endpoint,
            "openai_chat_completions",
            "chat",
            json!({}),
        )
        .await;
        let last = || seen.lock().unwrap().last().unwrap().clone();

        // The catalog names each model's protocol.
        let catalog = api.get("models").await;
        let transport = |slug: &str| {
            let entry = catalog["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["slug"] == slug)
                .unwrap_or_else(|| panic!("{slug}: {catalog}"));
            entry["transport"].as_str().unwrap().to_owned()
        };
        assert_eq!(transport(&pinned), "anthropic_messages");
        assert_eq!(transport(&chat), "openai_chat_completions");

        // Text only, with cached input and thinking that is not forwarded.
        let mut request = ask(&pinned, "text");
        request["instructions"] = json!("rules");
        request["input"].as_array_mut().unwrap().insert(
            0,
            json!({"type":"message","role":"developer","content":"more rules"}),
        );
        request["max_output_tokens"] = json!(100);
        request["reasoning"] = json!({"effort":"high"});
        let (status, _, raw) = api.respond(&request).await;
        assert_eq!(status, 200, "{raw}");
        assert!(!raw.contains("private reasoning"), "{raw}");
        let events = answer(&api, &request).await;
        assert_eq!(
            kinds(&events),
            [
                "response.created",
                "response.in_progress",
                "response.output_item.added",
                "response.content_part.added",
                "response.output_text.delta",
                "response.output_text.delta",
                "response.output_text.done",
                "response.content_part.done",
                "response.output_item.done",
                "response.completed",
            ]
        );
        for (sequence, event) in events.iter().enumerate() {
            assert_eq!(event["sequence_number"], sequence);
        }
        assert_eq!(events[0]["response"]["id"], "msg_text");
        let response = terminal(&events);
        assert_eq!(response["id"], "msg_text");
        assert_eq!(response["model"], pinned.as_str());
        assert_eq!(response["output"][0]["content"][0]["text"], "Hello world");
        assert_eq!(
            response["usage"],
            json!({"input_tokens":16,"output_tokens":7,"total_tokens":23,
            "input_tokens_details":{"cached_tokens":4,"cache_write_tokens":2},
            "output_tokens_details":{"reasoning_tokens":3}})
        );
        let (sent, headers) = last();
        assert_eq!(sent["model"], "pinned");
        assert_eq!(sent["stream"], true);
        assert_eq!(sent["system"], "rules\n\nmore rules");
        assert_eq!(sent["max_tokens"], 100);
        assert_eq!(sent["output_config"], json!({"effort":"low"}));
        assert_eq!(sent["tool_choice"], json!({"type":"auto"}));
        for absent in ["thinking", "cache_control", "temperature", "top_p"] {
            assert!(sent.get(absent).is_none(), "{absent}: {sent}");
        }
        assert_eq!(sent["tools"][0]["description"], "Count");
        assert!(sent["tools"][0].get("strict").is_none());
        assert!(sent["tools"][0]["input_schema"].get("anyOf").is_none());
        let header = |name: &str| {
            headers
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(header("anthropic-version"), Some("2023-06-01"));
        assert!(header("x-api-key").is_some());
        assert!(header("authorization").is_none());

        // The profile's bound caps a larger client value; without either, the default applies.
        request["max_output_tokens"] = json!(4000);
        answer(&api, &request).await;
        assert_eq!(last().0["max_tokens"], 512);
        let mut request = ask(&open, "plain");
        request["reasoning"] = json!({"effort":"high"});
        answer(&api, &request).await;
        assert_eq!(last().0["max_tokens"], 16_384);
        assert_eq!(last().0["output_config"], json!({"effort":"high"}));
        structured_output(&api, &open, &pinned, &seen).await;

        // One tool call, under the provider's safe alias and the client's own name.
        let events = answer(&api, &ask(&pinned, "one_tool")).await;
        let alias = last().0["tools"][0]["name"].as_str().unwrap().to_owned();
        assert!(alias.starts_with("ocg_inventory_count_"), "{alias}");
        let response = terminal(&events);
        assert_eq!(response["status"], "completed");
        assert_eq!(output_types(response), ["function_call"]);
        assert_eq!(response["output"][0]["name"], "inventory.count");
        assert_eq!(response["output"][0]["call_id"], "toolu_1");
        assert_eq!(response["output"][0]["arguments"], "{\"sku\":\"A12\"}");
        assert!(kinds(&events).contains(&"response.function_call_arguments.done"));

        // Text and two calls; a call without input has an empty object.
        let events = answer(&api, &ask(&pinned, "two_tools")).await;
        let response = terminal(&events);
        assert_eq!(
            output_types(response),
            ["message", "function_call", "function_call"]
        );
        assert_eq!(response["output"][2]["arguments"], "{}");

        // The results return in one user turn, ahead of anything else the user says.
        let call = |id: &str, arguments: &str| json!({"type":"function_call","call_id":id,"name":"inventory.count","arguments":arguments});
        let result = |id: &str, output: &str| json!({"type":"function_call_output","call_id":id,"output":output});
        let mut request = ask(&pinned, "results");
        request["input"] = json!([
            user("case:results"),
            {"type":"reasoning","content":[{"type":"reasoning_text","text":"dropped"}]},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"Looking"}]},
            call("toolu_1", "{\"sku\":\"A12\"}"), call("toolu_2", "{}"),
            result("toolu_1", "100"), result("toolu_2", ""),
            user("and then?"),
        ]);
        request["tool_choice"] = json!("none");
        request["parallel_tool_calls"] = json!(false);
        answer(&api, &request).await;
        let sent = last().0;
        assert_eq!(sent["tool_choice"], json!({"type":"none"}));
        assert_eq!(sent["tools"][0]["name"], alias.as_str());
        let block = |text: &str| json!({"type":"text","text":text});
        assert_eq!(
            sent["messages"],
            json!([
                {"role":"user","content":[block("case:results")]},
                {"role":"assistant","content":[block("Looking"),
                    {"type":"tool_use","id":"toolu_1","name":alias,"input":{"sku":"A12"}},
                    {"type":"tool_use","id":"toolu_2","name":alias,"input":{}}]},
                {"role":"user","content":[
                    {"type":"tool_result","tool_use_id":"toolu_1","content":"100"},
                    {"type":"tool_result","tool_use_id":"toolu_2","content":""},
                    block("and then?")]},
            ])
        );
        request["tool_choice"] = json!("auto");
        answer(&api, &request).await;
        assert_eq!(
            last().0["tool_choice"],
            json!({"type":"auto","disable_parallel_tool_use":true})
        );

        // A message between a call and its result still follows the result.
        request["input"] = json!([
            user("case:results"),
            call("toolu_1", "{}"),
            user("meanwhile"),
            result("toolu_1", "100")
        ]);
        answer(&api, &request).await;
        assert_eq!(
            last().0["messages"][2],
            json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_1","content":"100"}, block("meanwhile")]})
        );

        // Images become base64 blocks and empty text is dropped.
        let mut request = ask(&pinned, "image");
        request["input"] = json!([{"type":"message","role":"user","content":[
            {"type":"input_text","text":"case:image"}, {"type":"input_text","text":""},
            {"type":"input_image","image_url":PNG,"detail":"low"}]}]);
        answer(&api, &request).await;
        assert_eq!(
            last().0["messages"][0]["content"],
            json!([block("case:image"),
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}])
        );

        // Truncation and refusal keep the text, and run no tool.
        for (case, reason) in [
            ("max_tokens", "max_output_tokens"),
            ("model_context_window_exceeded", "max_output_tokens"),
            ("refusal", "content_filter"),
        ] {
            let events = answer(&api, &ask(&pinned, case)).await;
            assert_eq!(
                events.last().unwrap()["type"],
                "response.incomplete",
                "{case}"
            );
            let response = terminal(&events);
            assert_eq!(response["incomplete_details"]["reason"], reason, "{case}");
            assert_eq!(output_types(response), ["message"], "{case}");
            assert_eq!(response["output"][0]["status"], "incomplete");
            assert_eq!(response["usage"]["output_tokens"], 7);
        }

        // Another stop reason fails the response and still reports usage.
        let events = answer(&api, &ask(&pinned, "pause_turn")).await;
        assert_eq!(events.last().unwrap()["type"], "response.failed");
        let response = terminal(&events);
        assert_eq!(response["status"], "failed");
        assert_eq!(response["error"]["code"], "pause_turn");
        assert_eq!(response["usage"]["total_tokens"], 23);

        // Thinking without any answer text.
        let events = answer(&api, &ask(&pinned, "thinking_only")).await;
        assert_eq!(
            kinds(&events),
            [
                "response.created",
                "response.in_progress",
                "response.completed"
            ]
        );
        assert_eq!(terminal(&events)["output"], json!([]));

        // An error event, and a stream that ends before message_stop.
        for case in ["error", "cut"] {
            let events = answer(&api, &ask(&pinned, case)).await;
            assert_eq!(
                events.last().unwrap()["type"],
                "error",
                "{case}: {events:?}"
            );
            assert!(!kinds(&events).contains(&"response.completed"), "{case}");
        }

        // Overload is retryable for clients; other statuses keep their mapping.
        for (upstream, expected) in [("529", 503), ("429", 429), ("401", 502)] {
            let (status, retry_after, body) = api
                .respond(&ask(&pinned, &format!("status_{upstream}")))
                .await;
            assert_eq!(status, expected, "{body}");
            assert_eq!(retry_after.as_deref(), Some("7"));
        }

        // Refused before anything is sent to the provider.
        let sent = seen.lock().unwrap().len();
        let with = |alias: &str, field: &str, value: Value| {
            let mut request = ask(alias, "plain");
            request[field] = value;
            request
        };
        for request in [
            with(&open, "text", json!({"format":{"type":"json_object"}})),
            with(&open, "text", json!({"format":{"type":"xml"}})),
            with(
                &open,
                "text",
                json!({"format":{"type":"json_schema","name":"x","strict":true}}),
            ),
            with(
                &open,
                "text",
                json!({"format":{"type":"json_schema","name":"x","strict":true,"schema":[]}}),
            ),
            with(&pinned, "tool_choice", json!("required")),
            with(
                &pinned,
                "tool_choice",
                json!({"type":"function","name":"inventory.count"}),
            ),
            with(
                &pinned,
                "text",
                json!({"format":{"type":"json_schema","name":"x","schema":{}}}),
            ),
            with(&pinned, "input", json!([user("x"), call("toolu_1", "[1]")])),
            with(
                &pinned,
                "input",
                json!([{"type":"message","role":"assistant","content":"hello"}]),
            ),
            with(
                &pinned,
                "input",
                json!([{"type":"message","role":"user","content":[
                {"type":"input_image","image_url":"https://example.com/a.png"}]}]),
            ),
            with(&open, "reasoning", json!({"effort":"minimal"})),
        ] {
            let (status, _, body) = api.respond(&request).await;
            assert_eq!(status, 400, "{request}: {body}");
        }
        assert_eq!(seen.lock().unwrap().len(), sent);

        // A Chat Completions model is served as before.
        let events = answer(&api, &ask(&chat, "plain")).await;
        assert_eq!(
            terminal(&events)["output"][0]["content"][0]["text"],
            "chat answer"
        );
        assert!(
            terminal(&events)["id"]
                .as_str()
                .unwrap()
                .starts_with("resp_")
        );

        host.stop().await;
    });
}

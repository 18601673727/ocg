use super::host::TIMEOUT;
use ntex::web::{self, App, HttpResponse, HttpServer};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

pub const REPORT: &str = "The conversations you opened have finished.";
pub const DISPATCHED: &str = "I selected the target.";
pub const PLANNED: &str = "I confirmed the routed plan.";

#[derive(Clone)]
pub struct Gate {
    count: Arc<AtomicUsize>,
    sender: flume::Sender<()>,
    receiver: flume::Receiver<()>,
}
impl Gate {
    pub fn new() -> Self {
        let (sender, receiver) = flume::bounded(16);
        Self {
            count: Arc::default(),
            sender,
            receiver,
        }
    }
    pub async fn wait(&self, n: usize) {
        let until = std::time::Instant::now() + TIMEOUT;
        while self.count.load(Ordering::SeqCst) < n {
            assert!(
                std::time::Instant::now() < until,
                "only {} of {n} held requests arrived",
                self.count.load(Ordering::SeqCst)
            );
            ntex::time::sleep(Duration::from_millis(10)).await;
        }
    }
    pub fn release(&self, n: usize) {
        for _ in 0..n {
            self.sender.try_send(()).unwrap();
        }
    }
}

pub enum Reply {
    Sse {
        text: String,
        calls: Vec<(&'static str, Value)>,
    },
    Fail(u16),
    Held(Gate, Box<Reply>),
}
impl Reply {
    pub fn text(s: impl Into<String>) -> Self {
        Self::Sse {
            text: s.into(),
            calls: vec![],
        }
    }
    pub fn calls(calls: Vec<(&'static str, Value)>) -> Self {
        Self::Sse {
            text: String::new(),
            calls,
        }
    }
    pub fn tool(name: &'static str, args: Value) -> Self {
        Self::calls(vec![(name, args)])
    }
    pub fn hold(self, g: &Gate) -> Self {
        Self::Held(g.clone(), Box::new(self))
    }
}

type Respond = Box<dyn FnMut(&str, &str) -> Option<Reply> + Send>;
#[derive(Default)]
pub struct Script(Vec<(String, Respond)>);
impl Script {
    pub fn rule(
        &mut self,
        marker: &str,
        f: impl FnMut(&str, &str) -> Option<Reply> + Send + 'static,
    ) {
        self.0.push((marker.to_string(), Box::new(f)));
    }
    pub fn user(
        &mut self,
        marker: &str,
        needle: &str,
        mut reply: impl FnMut() -> Reply + Send + 'static,
    ) {
        let needle = needle.to_string();
        self.rule(marker, move |role, last| {
            (role == "user" && last.contains(&needle)).then(&mut reply)
        });
    }
    pub fn answer(&mut self, marker: &str, needle: &str, text: &str) {
        let text = text.to_owned();
        self.user(marker, needle, move || Reply::text(&text));
    }
}
struct State {
    script: Mutex<Script>,
    requests: Mutex<Vec<Value>>,
    errors: Mutex<Vec<String>>,
}

impl State {
    async fn respond(&self, body: Value) -> HttpResponse {
        let messages = body["messages"].as_array().expect("chat messages");
        let last = messages
            .iter()
            .rev()
            .find(|m| matches!(m["role"].as_str(), Some("user" | "tool")))
            .expect("last user or tool message");
        let role = last["role"].as_str().unwrap();
        let content = last["content"].as_str().expect("acceptance message text");
        let sequence = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(body.clone());
            requests.len()
        };
        let reply = self
            .script
            .lock()
            .unwrap()
            .0
            .iter_mut()
            .find_map(|(marker, rule)| {
                let matches = messages.iter().any(|m| {
                    m["role"] == "user"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains(marker.as_str()))
                });
                matches.then(|| rule(role, content)).flatten()
            });
        let Some(mut reply) = reply else {
            let detail = format!("unmatched request {sequence} ({role}): {content}");
            self.errors.lock().unwrap().push(detail.clone());
            eprintln!("{detail}");
            return HttpResponse::BadRequest().json(&json!({"error": {"message": detail}}));
        };
        while let Reply::Held(gate, next) = reply {
            gate.count.fetch_add(1, Ordering::SeqCst);
            if gate.receiver.recv_async().await.is_err() {
                return HttpResponse::InternalServerError().build();
            }
            reply = *next;
        }
        match reply {
            Reply::Fail(code) => {
                HttpResponse::builder(ntex::http::StatusCode::from_u16(code).unwrap())
                    .json(&json!({"error": {"message": "scripted provider rejection"}}))
            }
            Reply::Sse { text, calls } => stream_reply(sequence, text, calls),
            Reply::Held(_, _) => unreachable!(),
        }
    }
}

fn stream_reply(sequence: usize, text: String, calls: Vec<(&str, Value)>) -> HttpResponse {
    let mut delta = json!({"role": "assistant", "content": text});
    let reason = if calls.is_empty() {
        "stop"
    } else {
        let calls = calls
            .into_iter()
            .enumerate()
            .map(|(index, (name, args))| {
                json!({
                    "index": index,
                    "id": format!("call-{sequence}-{index}"),
                    "type": "function",
                    "function": {"name": name, "arguments": args.to_string()}
                })
            })
            .collect();
        delta["tool_calls"] = Value::Array(calls);
        "tool_calls"
    };
    let event = json!({"choices":[{"index":0, "delta":delta, "finish_reason":null}]});
    let finish = json!({
        "choices":[{"index":0, "delta":{}, "finish_reason":reason}],
        "usage":{"prompt_tokens":20, "completion_tokens":8, "total_tokens":28}
    });
    let frames = vec![
        format!("data: {event}\n\n"),
        format!("data: {finish}\n\n"),
        "data: [DONE]\n\n".into(),
    ];
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(Frames(frames.into_iter()))
}

pub struct Mock {
    pub endpoint: String,
    state: Arc<State>,
    server: ntex::server::Server,
}
impl Mock {
    pub fn start(script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let state = Arc::new(State {
            script: Mutex::new(script),
            requests: Mutex::default(),
            errors: Mutex::default(),
        });
        let shared = state.clone();
        let server = HttpServer::new(async move |_| {
            let state = shared.clone();
            let chat = web::post().to(async move |body: web::types::Json<Value>| {
                state.respond(body.into_inner()).await
            });
            App::new().service(web::resource("/v1/chat/completions").route(chat))
        })
        .workers(1)
        .disable_signals()
        .listen(listener, ntex::SharedCfg::default())
        .unwrap()
        .run();
        ntex::rt::spawn(server.clone());
        Self {
            endpoint,
            state,
            server,
        }
    }
    pub fn requests(&self) -> Vec<Value> {
        self.state.requests.lock().unwrap().clone()
    }
    pub async fn finish(&self) {
        self.server.stop(false).await;
        let errors = self.state.errors.lock().unwrap();
        assert!(
            errors.is_empty(),
            "unexpected provider requests: {errors:?}"
        );
    }
}

struct Frames(std::vec::IntoIter<String>);
impl ntex::util::Stream for Frames {
    type Item = Result<ntex::util::Bytes, std::io::Error>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.0.next().map(|s| Ok(s.into())))
    }
}

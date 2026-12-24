use super::host::{Host, TIMEOUT, project};
use ntex::client::Client;
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use uuid::Uuid;
fn client(timeout: Duration) -> Client {
    let connector = ntex::service::fn_service_st(
        async move |cfg: &ntex::SharedCfg, target: ntex::connect::Connect<ntex::url::Url>| {
            let result: Result<_, ntex::connect::ConnectError> = async {
                let ip = target
                    .host()
                    .parse()
                    .map_err(|_| ntex::connect::ConnectError::InvalidInput)?;
                let address = std::net::SocketAddr::new(ip, target.port());
                if !address.ip().is_loopback() {
                    return Err(ntex::connect::ConnectError::InvalidInput);
                }
                let stream = ntex::rt::spawn_blocking(move || {
                    let stream = std::net::TcpStream::connect_timeout(&address, timeout)?;
                    stream.set_nodelay(true)?;
                    Ok::<_, std::io::Error>(stream)
                })
                .await
                .map_err(|error| ntex::connect::ConnectError::Io(std::io::Error::other(error)))??;
                ntex::rt::from_tcp_stream(stream, cfg.clone())
                    .map_err(ntex::connect::ConnectError::Io)
            }
            .await;
            result.map_err(ntex::Error::from_err)
        },
    );
    let config = ntex::client::ClientConfig::new().set_response_timeout(ntex::time::Millis(
        timeout.as_millis().min(u128::from(u32::MAX)) as u32,
    ));
    Client::builder()
        .connector(connector)
        .build(ntex::SharedCfg::new("acceptance").add(config))
}
pub fn string(value: &Value) -> &str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("expected string: {value}"))
}
pub fn list<'a>(value: &'a Value, key: &str) -> &'a Vec<Value> {
    value[key]
        .as_array()
        .unwrap_or_else(|| panic!("missing {key}: {value}"))
}
pub struct Api {
    address: String,
    token: String,
    client: Client,
}
pub struct Targets {
    pub agent: String,
    pub model: String,
    pub projects: Vec<String>,
}

pub enum Action<'a> {
    Stop,
    Close { failed_turn: Option<&'a str> },
    Hold,
    Unhold,
    Retry { turn: &'a str },
}

impl Api {
    pub fn new(host: &Host) -> Self {
        Self {
            address: host.address.clone(),
            token: host.token.clone(),
            client: client(TIMEOUT),
        }
    }
    async fn request(
        &self,
        path: &str,
        body: Option<&Value>,
        context: Option<&str>,
    ) -> (u16, Value) {
        let url = format!("{}/api/v1/{path}", self.address);
        let mut req = if body.is_some() {
            self.client.post(url)
        } else {
            self.client.get(url)
        }
        .set_header("Authorization", format!("Bearer {}", self.token));
        if let Some(ctx) = context {
            req = req
                .set_header("X-OCG-Composer-Context", ctx)
                .set_header("Idempotency-Key", Uuid::now_v7().to_string());
        }
        ntex::time::timeout(TIMEOUT, async {
            let resp = if let Some(body) = body {
                req.send_json(body).await
            } else {
                req.send().await
            }
            .unwrap_or_else(|e| panic!("{path}: {e}"));
            let status = resp.status().as_u16();
            let bytes = resp.body().limit(8 * 1024 * 1024).await.unwrap();
            let value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|e| panic!("{path}: {e}: {}", String::from_utf8_lossy(&bytes)));
            (status, value)
        })
        .await
        .unwrap_or_else(|_| panic!("HTTP timeout on {path}"))
    }
    /// Calls the Responses gateway, returning the status, `Retry-After` and raw body.
    pub async fn respond(&self, body: &Value) -> (u16, Option<String>, String) {
        let url = format!("{}/api/v1/responses", self.address);
        let request = self
            .client
            .post(url)
            .set_header("Authorization", format!("Bearer {}", self.token));
        ntex::time::timeout(TIMEOUT, async {
            let resp = request.send_json(body).await.unwrap();
            let status = resp.status().as_u16();
            let retry_after = resp
                .header("retry-after")
                .map(|value| value.to_str().unwrap().to_owned());
            let bytes = resp.body().limit(8 * 1024 * 1024).await.unwrap();
            (
                status,
                retry_after,
                String::from_utf8(bytes.to_vec()).unwrap(),
            )
        })
        .await
        .unwrap_or_else(|_| panic!("HTTP timeout on responses"))
    }
    fn ok(path: &str, (status, value): (u16, Value)) -> Value {
        assert!(
            (200..300).contains(&status),
            "{path}: HTTP {status}: {value}"
        );
        value
    }
    pub async fn get(&self, path: &str) -> Value {
        Self::ok(path, self.request(path, None, None).await)
    }
    pub async fn post(&self, path: &str, body: Value) -> Value {
        Self::ok(path, self.request(path, Some(&body), None).await)
    }
    pub async fn poll(&self, path: &str, mut predicate: impl FnMut(&Value) -> bool) -> Value {
        let until = Instant::now() + TIMEOUT;
        loop {
            let v = self.get(path).await;
            if predicate(&v) {
                return v;
            }
            assert!(Instant::now() < until, "timed out on {path}: {v}");
            ntex::time::sleep(Duration::from_millis(20)).await;
        }
    }
    pub async fn setup(&self, root: &Path, endpoint: &str, n: usize) -> Targets {
        let id = || Uuid::now_v7().to_string();
        let pool = id();
        self.post(
            "pools",
            json!({"id":pool,"name":"acceptance","capacity":4,"enabled":true}),
        )
        .await;
        for i in 0..4 {
            self.post("executors", json!({
                "id": id(), "pool": pool, "name": format!("executor-{i}"), "enabled": true,
                "capabilities": [{"operation":"llm_request","protocol":"openai_chat_completions"}]
            })).await;
        }
        let model = self
            .post(
                "profiles",
                json!({
                    "kind":"llm", "name":"Acceptance model", "model":"acceptance",
                    "endpoint":endpoint, "protocol":"openai_chat_completions",
                    "credential_ref":"ACCEPTANCE", "credential":format!("local-{}",id()),
                    "declared_capabilities":["chat","tools","reasoning"],
                    "context_window":65536, "parameters":{"max_tokens":512}
                }),
            )
            .await;
        let model = string(&model["profile_id"]).to_owned();
        let agent = self
            .post(
                "profiles",
                json!({
                    "kind":"agent", "name":"Acceptance agent",
                    "capabilities":["chat","coding"], "llm_targets":[model]
                }),
            )
            .await;
        let mut projects = vec![];
        for i in 0..n {
            let v = self
                .post(
                    "projects",
                    json!({"name":format!("Acceptance project {i}"),"root":project(root,i)}),
                )
                .await;
            let id = string(&v["project"]["id"]).to_owned();
            self.post(
                &format!("projects/{id}/decision"),
                json!({"enabled":false,"decision_profile":null,"minimum_confidence":0.6}),
            )
            .await;
            projects.push(id);
        }
        Targets {
            agent: string(&agent["profile_id"]).to_owned(),
            model,
            projects,
        }
    }
    pub async fn submit(&self, t: &Targets, conversation: Option<&str>, text: &str) -> String {
        let ctx = Uuid::now_v7().to_string();
        let mut body = json!({"kind":"generative","text":text,"configuration":{"agent_profile":t.agent,"llm_profile":t.model}});
        if let Some(c) = conversation {
            body["conversation"] = json!(c)
        } else {
            body["project"] = json!(t.projects[0])
        }
        let v = Self::ok(
            "create",
            self.request("jobs", Some(&body), Some(&ctx)).await,
        );
        let id = string(&v["job"]["id"]).to_owned();
        let path = format!("jobs/{id}/submit");
        Self::ok(
            &path,
            self.request(
                &path,
                Some(&json!({"revision":v["job"]["revision"]})),
                Some(&ctx),
            )
            .await,
        );
        id
    }
    pub async fn card(&self, c: &str, kind: &str) -> Value {
        let matches = |v: &Value| v["kind"] == kind;
        let v = self
            .poll(&format!("conversations/{c}/cards"), |v| {
                list(v, "cards").iter().any(matches)
            })
            .await;
        list(&v, "cards")
            .iter()
            .find(|v| matches(v))
            .unwrap()
            .clone()
    }
    pub async fn decide(&self, card: &Value, body: Value) -> (u16, Value) {
        let a = &card["approval"];
        let path = format!("approvals/{}/{}/{}", string(&a[0]), a[1], a[2]);
        self.request(&path, Some(&body), None).await
    }
    pub async fn dispatch(&self, c: &str, t: &Targets, projects: &[String]) -> Value {
        let card = self.card(c, "dispatch").await;
        let selection = json!({"model":t.model,"agent":t.agent,"projects":projects});
        Self::ok(
            "dispatch",
            self.decide(&card, json!({"answer":selection.to_string()}))
                .await,
        )
    }
    pub async fn approve_plan(&self, c: &str) {
        let card = self.card(c, "routed_plan").await;
        let confirmation = string(&card["confirmation"]);
        Self::ok(
            "confirm plan",
            self.decide(&card, json!({"answer":confirmation})).await,
        );
    }
    pub async fn action(&self, c: &str, action: Action<'_>) -> (u16, Value) {
        let (action, body) = match action {
            Action::Stop => ("stop", json!({})),
            Action::Hold => ("hold", json!({})),
            Action::Unhold => ("unhold", json!({})),
            Action::Close { failed_turn: None } => ("close", json!({})),
            Action::Close {
                failed_turn: Some(turn),
            } => ("close", json!({"failed_turn":turn})),
            Action::Retry { turn } => ("retry", json!({"turn":turn})),
        };
        self.request(&format!("conversations/{c}/{action}"), Some(&body), None)
            .await
    }
    pub async fn children(&self, c: &str, n: usize) -> Vec<String> {
        let v = self
            .poll(&format!("conversations/{c}/children?limit=100"), |v| {
                list(v, "children").len() == n
            })
            .await;
        list(&v, "children")
            .iter()
            .map(|x| string(&x["id"]).to_owned())
            .collect()
    }
    pub async fn turns(&self, c: &str) -> Vec<Value> {
        list(
            &self
                .get(&format!("conversations/{c}/turns?limit=100"))
                .await,
            "turns",
        )
        .clone()
    }
    pub async fn settled(&self, id: &str) -> Value {
        self.poll(&format!("jobs/{id}"), |v| {
            !v["job"]["settlement"]["state"].is_null()
                && matches!(
                    v["job"]["settlement"]["state"].as_str(),
                    Some("completed" | "failed" | "cancelled" | "unknown")
                )
        })
        .await
    }
    pub async fn result(&self, id: &str) -> String {
        let v = self.settled(id).await;
        assert_eq!(v["job"]["settlement"]["state"], "completed", "{v}");
        string(&v["result"]["value"]["text"]).to_owned()
    }
    pub async fn exchange(&self, id: &str, n: u32) -> Value {
        self.get(&format!("jobs/{id}/requests/{n}")).await
    }
    pub async fn tools(&self, id: &str) -> Vec<Value> {
        list(
            &self.get(&format!("jobs/{id}/tools?limit=100")).await,
            "tools",
        )
        .clone()
    }
}

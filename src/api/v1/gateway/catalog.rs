use serde_json::{Value, json};

use super::super::{OUTPUT_TOO_LARGE, Refusal, Reply, Shared, dashboard::serialized_len};
use crate::db::entities::{ConfigId, ModelCapability};
use crate::db::{ChatCatalog, ChatCatalogModel};

pub(in crate::api::v1) async fn models(
    shared: &Shared,
    before: Option<ConfigId>,
) -> Result<Reply, Refusal> {
    let envelope =
        |models: Vec<Value>, next: Option<ConfigId>| json!({"models": models, "next_before": next});
    let mut size = serialized_len(&envelope(Vec::new(), Some(ConfigId::default())))?;
    let page = shared
        .database
        .available_models(ChatCatalog::Gateway, before)
        .await?;
    let mut last_model = None;
    let mut models = Vec::new();
    for record in page.records {
        let id = record.id;
        let model = entry(record)?;
        let cost = serialized_len(&model)? + 1;
        if size + cost > shared.response_bytes {
            if models.is_empty() {
                return Err(OUTPUT_TOO_LARGE);
            }
            return Ok(Reply::ok(envelope(models, last_model)));
        }
        size += cost;
        models.push(model);
        last_model = Some(id);
    }
    Ok(Reply::ok(envelope(models, page.next)))
}

fn entry(record: ChatCatalogModel) -> Result<Value, Refusal> {
    let ChatCatalogModel {
        id,
        name,
        provider,
        model,
        transport,
    } = record;
    let window = model
        .context_window
        .ok_or(super::super::INCONSISTENT_RECORD)?;

    let tools = model
        .declared_capabilities
        .contains(&ModelCapability::Tools);
    let modalities = if model
        .declared_capabilities
        .contains(&ModelCapability::Vision)
    {
        &["text", "image"][..]
    } else {
        &["text"][..]
    };
    let reasoning = model
        .declared_capabilities
        .contains(&ModelCapability::Reasoning);
    let pinned = model
        .parameters
        .reasoning_effort
        .as_ref()
        .filter(|_| reasoning);
    let offered: &[String] = match pinned {
        Some(effort) => std::slice::from_ref(effort),
        None if reasoning => model.reasoning_efforts.as_deref().unwrap_or_default(),
        None => &[],
    };
    let efforts: Vec<_> = offered
        .iter()
        .filter(|effort| !effort.is_empty())
        .map(|effort| json!({"effort": effort, "description": effort}))
        .collect();
    let name = if name.to_lowercase().contains(&model.model.to_lowercase()) {
        name
    } else {
        format!("{} · {name}", model.model)
    };
    let instructions = "Assist the user with their questions and coding tasks. Follow the workspace instructions and respect the user's permissions.";
    Ok(json!({
        "slug": format!("ocg-{id}"),
        "transport": transport.as_str(),
        "display_name": format!("{name} ({provider})"),
        "description": format!("{} via {provider}. OCG profile {}.", model.model, id),
        "base_instructions": instructions,
        "supported_reasoning_levels": efforts,
        "default_reasoning_level": pinned,
        "supports_reasoning_summary_parameter": false,
        "shell_type": if tools { "unified_exec" } else { "disabled" },
        "visibility": "list",
        "supported_in_api": true,
        "priority": 0,
        "support_verbosity": false,
        "supports_parallel_tool_calls": false,
        "tool_mode": "direct",
        "node_repl_disabled": true,
        "include_apps_usage_instructions": false,
        "truncation_policy": {"mode": "tokens", "limit": 10000},
        "experimental_supported_tools": [],
        "input_modalities": modalities,
        "context_window": window,
        "max_context_window": window
    }))
}

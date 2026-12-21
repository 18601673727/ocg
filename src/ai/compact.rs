use super::generative_model::{CHART_INSTRUCTIONS, agent_instructions, ground_project};
use super::providers::anthropic;
use super::providers::openai_compatible::{
    ChatConversation, ChatMessage, ContentPartWire, MessageContentWire, ToolWire,
};
use crate::db::entities::{
    DevelopmentContextRequirements, FrozenExecutionConfig, FrozenLlmConfig, LlmParameters,
    LlmTransport, ProjectRecord, VerifiedNativeSummary,
};

pub(super) const ADOPTED_SUMMARY_NOTICE: &str = "Generated context summary (advisory, not an original user instruction). Originals remain available:\n";

const INTERNET_NOTICE: &str = "Internet access is available during execution through web_search and web_fetch, using OCG's configured proxy. Workspace filesystem path restrictions do not restrict these web tools.";
const COMMAND_REQUEST_NOTICE: &str = "If a needed command is absent from the initial list, call workspace_request_command with its exact argv. After approval, run the returned command name with workspace_run_command.";
const UNATTENDED_NOTICE: &str = "This Project is in unattended mode (0%). Eligible command requests receive a temporary authorization for the current turn, without a user approval step. \
    Use the currently offered tools and their actual results to check what is possible. Earlier approval cards or messages describing a blocker may reflect a previous configuration. \
    On a tool refusal or command failure, correct the call or try an authorized alternative, then continue the remaining work. Use a routed job_plan when dispatch would require manual target selection. Follow the project rules and the user's authorization.";

pub(crate) const IMAGE_TOKEN_WEIGHT: u64 = 1600;

fn is_response_image(item: &serde_json::Value) -> bool {
    matches!(
        item.get("type").and_then(serde_json::Value::as_str),
        Some("image" | "input_image" | "image_url")
    )
}

pub(crate) fn response_item_images(items: &[serde_json::Value]) -> usize {
    let mut images: usize = 0;
    for item in items {
        if is_response_image(item) {
            images = images.saturating_add(1);
        }
        if let Some(content) = item["content"].as_array() {
            for part in content {
                if is_response_image(part) {
                    images = images.saturating_add(1);
                }
            }
        }
    }
    images
}

#[derive(Default)]
pub(crate) struct RecordedContextEstimate {
    bytes: usize,
    images: usize,
}

impl RecordedContextEstimate {
    pub(crate) fn add_parameters(&mut self, bytes: &[u8]) -> Result<(), serde_json::Error> {
        let parameters: serde_json::Value = serde_json::from_slice(bytes)?;
        for value in ["system", "instructions"]
            .into_iter()
            .filter_map(|key| parameters.get(key))
        {
            self.add_tools(crate::db::serialized_len(value)?);
        }
        Ok(())
    }

    pub(crate) fn add_tools(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(crate) fn add_message(&mut self, bytes: &[u8]) -> Result<(), serde_json::Error> {
        let value: serde_json::Value = serde_json::from_slice(bytes)?;
        let items = value
            .get("output")
            .and_then(serde_json::Value::as_array)
            .map_or_else(|| std::slice::from_ref(&value), Vec::as_slice);
        self.images = self.images.saturating_add(response_item_images(items));
        self.bytes = self.bytes.saturating_add(bytes.len());
        Ok(())
    }

    pub(crate) fn tokens(&self) -> u64 {
        (self.bytes.div_ceil(3) as u64)
            .saturating_add((self.images as u64).saturating_mul(IMAGE_TOKEN_WEIGHT))
    }
}

fn message_weights(message: &ChatMessage) -> (usize, usize) {
    if let Some(items) = &message.response_items {
        return (
            crate::db::serialized_len(items).unwrap_or(usize::MAX),
            response_item_images(items),
        );
    }
    let mut bytes: usize = 0;
    let mut images: usize = 0;

    if let Some(content) = &message.content {
        match content {
            MessageContentWire::Text(text) => {
                bytes = bytes.saturating_add(text.len());
            }
            MessageContentWire::Parts(parts) => {
                for part in parts {
                    match part {
                        ContentPartWire::Text { text } => {
                            bytes = bytes.saturating_add(text.len());
                        }
                        ContentPartWire::ImageUrl { .. } => {
                            images = images.saturating_add(1);
                        }
                    }
                }
            }
        }
    }
    if let Some(reasoning) = &message.reasoning_content {
        bytes = bytes.saturating_add(reasoning.len());
    }
    if let Some(calls) = &message.tool_calls {
        for call in calls {
            bytes = bytes.saturating_add(call.function.name.len());
            bytes = bytes.saturating_add(call.function.arguments.len());
        }
    }

    (bytes, images)
}

pub(crate) fn estimate_request_tokens(conversation: &ChatConversation, max_tokens: u32) -> u64 {
    ContextEstimate::new(conversation, max_tokens, None).tokens()
}

/// Incremental form of `estimate_request_tokens` for a conversation that only
/// grows by appended messages: weigh each new message once instead of
/// re-serializing the whole history on every provider round.
pub(crate) struct ContextEstimate {
    bytes: usize,
    images: usize,
    weighed: usize,
    max_tokens: u32,
}

impl ContextEstimate {
    pub(crate) fn new(
        conversation: &ChatConversation,
        max_tokens: u32,
        tool_bytes: Option<usize>,
    ) -> Self {
        let mut estimate = Self {
            bytes: tool_bytes.unwrap_or_else(|| {
                conversation
                    .tools
                    .iter()
                    .map(|tool| crate::db::serialized_len(tool).unwrap_or(0))
                    .fold(0, usize::saturating_add)
            }),
            images: 0,
            weighed: 0,
            max_tokens,
        };
        estimate.extend(conversation);
        estimate
    }

    pub(crate) fn extend(&mut self, conversation: &ChatConversation) {
        for message in conversation.messages.iter().skip(self.weighed) {
            let (bytes, images) = message_weights(message);
            self.bytes = self.bytes.saturating_add(bytes);
            self.images = self.images.saturating_add(images);
        }
        self.weighed = conversation.messages.len();
    }

    pub(crate) fn tokens(&self) -> u64 {
        (self.bytes.div_ceil(3) as u64)
            .saturating_add((self.images as u64).saturating_mul(IMAGE_TOKEN_WEIGHT))
            .saturating_add(u64::from(self.max_tokens))
    }
}

pub(crate) const DEFAULT_CONTEXT_WINDOW: u32 = 128_000;

pub(crate) fn reserved_output_tokens(transport: LlmTransport, parameters: &LlmParameters) -> u32 {
    match transport {
        LlmTransport::AnthropicMessages => anthropic::max_tokens(parameters),
        LlmTransport::OpenAiChatCompletions | LlmTransport::OpenAiResponses => parameters
            .max_completion_tokens
            .or(parameters.max_tokens)
            .unwrap_or(4096),
    }
}

pub(crate) fn constrain_request(model: &mut FrozenLlmConfig, context_window: u32, max_output: u32) {
    model.config.context_window = Some(context_window);
    let parameters = &mut model.config.parameters;
    match model.provider.transport {
        LlmTransport::OpenAiChatCompletions if parameters.max_completion_tokens.is_some() => {
            parameters.max_completion_tokens = Some(max_output);
            parameters.max_tokens = None;
        }
        LlmTransport::OpenAiChatCompletions | LlmTransport::AnthropicMessages => {
            parameters.max_tokens = Some(max_output);
            parameters.max_completion_tokens = None;
        }
        LlmTransport::OpenAiResponses => {
            parameters.max_completion_tokens = Some(max_output);
            parameters.max_tokens = None;
        }
    }
}

pub(crate) fn summary_conversation(
    model: &FrozenLlmConfig,
    source: &str,
    instruction: &str,
) -> ChatConversation {
    let prompt = "You are a context summarizer. Return ONLY valid JSON matching {\"source\":\"...\",\"summary\":\"...\",\"omitted_details\":[...]}. Do not use tools, Markdown fences, or extra prose.";
    let mut messages = vec![
        if model.provider.transport == LlmTransport::OpenAiResponses {
            ChatMessage::developer(prompt)
        } else {
            ChatMessage::system(prompt)
        },
    ];
    if !source.is_empty() {
        messages.push(ChatMessage::user(source.to_owned()));
    }
    messages.push(ChatMessage::user(instruction.to_owned()));
    ChatConversation {
        messages,
        ..Default::default()
    }
}

pub(crate) fn small_request_input_estimate(conversation: &ChatConversation) -> u32 {
    let estimate = estimate_request_tokens(conversation, 0)
        .saturating_add(32)
        .saturating_add(8 * conversation.messages.len() as u64);
    u32::try_from(estimate).unwrap_or(u32::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ContextLimits {
    pub(crate) context_window: Option<u32>,
    pub(crate) max_tokens: u32,
}

impl ContextLimits {
    pub(crate) fn for_profile(model: &FrozenLlmConfig) -> Self {
        Self {
            context_window: model.config.context_window,
            max_tokens: reserved_output_tokens(model.provider.transport, &model.config.parameters),
        }
    }
}

pub(crate) fn resolve_compaction_recipe(
    policy: &crate::db::entities::CompactionPolicy,
    limits: ContextLimits,
) -> Result<crate::db::entities::ResolvedCompaction, &'static str> {
    policy.recipe(limits.context_window, limits.max_tokens, 1024, 0)
}

pub(super) fn system_messages(
    frozen: &FrozenExecutionConfig,
    project: Option<&ProjectRecord>,
    grant: Option<&str>,
    agents_md: Option<&str>,
    tools: &[ToolWire],
) -> Vec<ChatMessage> {
    let mut messages = Vec::new();
    let responses = frozen.llm.provider.transport == LlmTransport::OpenAiResponses;
    let instructions = agent_instructions(frozen);
    if responses {
        let mut stable = CHART_INSTRUCTIONS.to_owned();
        if let Some(instructions) = instructions {
            stable.push_str("\n\n");
            stable.push_str(instructions);
        }
        messages.push(ChatMessage::developer(stable));
    }
    if tools.iter().any(|tool| tool.function.name == "web_fetch") {
        messages.push(ChatMessage::system(INTERNET_NOTICE));
    }
    if let Some(project) = project {
        if grant.is_none() {
            messages.push(ChatMessage::system(format!(
                "You work in the Project {:?}. Its workspace root is {}. No workspace access is available for this execution; do not claim to read or change project files.",
                project.name, project.root
            )));
        } else {
            messages.push(ground_project(project, grant));
        }
    }
    if tools
        .iter()
        .any(|tool| tool.function.name == "workspace_request_command")
    {
        messages.push(ChatMessage::system(COMMAND_REQUEST_NOTICE));
    }
    if !tools.is_empty() && project.is_some_and(|project| project.decision_policy().is_unattended())
    {
        messages.push(ChatMessage::system(UNATTENDED_NOTICE));
    }
    if !responses {
        messages.push(ChatMessage::system(CHART_INSTRUCTIONS));
        if let Some(instructions) = instructions {
            messages.push(ChatMessage::system(instructions));
        }
    }
    if let Some(agents_md) = agents_md.filter(|content| !content.is_empty()) {
        messages.push(ChatMessage::system(agents_md));
    }
    messages
}

pub(crate) struct DevelopmentContextBudget;

impl DevelopmentContextRequirements for DevelopmentContextBudget {
    fn max_images(&self) -> usize {
        super::providers::openai_compatible::image::MAX_REQUEST_IMAGES
    }
    fn prompt_bytes(
        &self,
        configuration: &FrozenExecutionConfig,
        project: Option<&ProjectRecord>,
        summary: Option<&VerifiedNativeSummary>,
    ) -> Result<usize, serde_json::Error> {
        let summary_bytes = summary.map_or(0, |summary| {
            summary
                .summary
                .context_text()
                .len()
                .saturating_add(ADOPTED_SUMMARY_NOTICE.len())
        });
        let mut bytes = summary_bytes
            .saturating_add(CHART_INSTRUCTIONS.len())
            .saturating_add(agent_instructions(configuration).map_or(0, str::len));
        if let Some(project) = project {
            let grant = configuration
                .agent
                .as_ref()
                .and_then(|agent| agent.workspace_grant());
            let grounding = ground_project(project, grant);
            bytes = bytes.saturating_add(crate::db::serialized_len(&grounding)?);
            if grant == Some("code") {
                bytes = bytes.saturating_add(COMMAND_REQUEST_NOTICE.len());
            }
            if project.decision_policy().is_unattended() {
                bytes = bytes.saturating_add(UNATTENDED_NOTICE.len());
            }
        }
        Ok(bytes)
    }

    fn admits_tokens(
        &self,
        model: &FrozenLlmConfig,
        selected_bytes: usize,
        image_count: usize,
    ) -> bool {
        let limits = ContextLimits::for_profile(model);
        let estimated_tokens = (selected_bytes.div_ceil(3) as u64)
            .saturating_add((image_count as u64).saturating_mul(IMAGE_TOKEN_WEIGHT))
            .saturating_add(u64::from(limits.max_tokens));
        let window = limits.context_window.unwrap_or(DEFAULT_CONTEXT_WINDOW);
        estimated_tokens <= u64::from(window)
    }
}

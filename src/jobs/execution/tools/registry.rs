use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use jsonschema::Validator;
use serde_json::Value;

use crate::ai::providers::openai_compatible::admission;
use crate::ai::providers::openai_compatible::{
    CompletedToolCall, FunctionDefinitionWire, InvalidToolCall, ToolWire,
};
use crate::db::entities::{
    AuthorizationBasis, JobId, MAX_TOOL_DEFINITION_BYTES, ToolAdmission, ToolCallRef,
    ToolCallRefusal, ToolEffect, ToolPayload, is_function_name, is_handler_version,
};

pub(crate) type ToolFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, ToolFailure>> + 'a>>;

pub(crate) use crate::workspace::process::ToolStart;

pub(crate) trait ToolHandler: Send + Sync {
    fn version(&self) -> &str;

    fn effect(&self) -> ToolEffect;

    fn spawns(&self) -> bool {
        false
    }

    fn call(&self, arguments: Value) -> ToolFuture<'_>;

    fn call_for(&self, _call: ToolCallRef, arguments: Value) -> ToolFuture<'_> {
        self.call(arguments)
    }

    fn call_with_start(
        &self,
        call: ToolCallRef,
        arguments: Value,
        start: ToolStart,
    ) -> ToolFuture<'_> {
        start.mark_started();
        self.call_for(call, arguments)
    }

    fn stop(&self, _job: JobId) -> Pin<Box<dyn Future<Output = Result<(), ToolFailure>> + '_>> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureCertainty {
    NotApplied,
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub(crate) struct ToolFailure {
    pub(crate) message: String,
    pub(crate) certainty: FailureCertainty,
}

impl ToolFailure {
    pub(crate) fn not_applied(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            certainty: FailureCertainty::NotApplied,
        }
    }

    pub(crate) fn uncertain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            certainty: FailureCertainty::Uncertain,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ToolRegistryError {
    #[error("`{0}` is not a valid function name")]
    InvalidName(String),
    #[error("tool `{0}` declares an invalid handler version")]
    InvalidVersion(String),
    #[error("a tool named `{0}` is already registered")]
    Duplicate(String),
    #[error("tool `{0}` has a parameter schema that cannot be enforced: {1}")]
    UnsupportedSchema(String, String),
    #[error("no tool named `{0}` is registered")]
    Unregistered(String),
    #[error("tool `{0}` is not authorized")]
    Unauthorized(String),
    #[error("tool `{0}` is selected more than once")]
    SelectedTwice(String),
    #[error("tool `{0}` was registered again after it was offered")]
    Changed(String),
    #[error("tool `{0}` cannot be granted: {1}")]
    Disabled(String, String),
}

pub(crate) struct ToolSpec {
    wire: ToolWire,
    schema: String,
    validator: Arc<Validator>,
}

impl ToolSpec {
    pub(crate) fn compile(
        name: &str,
        description: Option<&str>,
        parameters: Value,
    ) -> Result<Arc<Self>, ToolRegistryError> {
        if !is_function_name(name) {
            return Err(ToolRegistryError::InvalidName(name.to_owned()));
        }
        let schema = parameters.to_string();
        if schema.len() > MAX_TOOL_DEFINITION_BYTES {
            return Err(ToolRegistryError::UnsupportedSchema(
                name.to_owned(),
                format!("is larger than {MAX_TOOL_DEFINITION_BYTES} bytes"),
            ));
        }
        let validator = admission::compile_parameters(&parameters)
            .map_err(|problem| ToolRegistryError::UnsupportedSchema(name.to_owned(), problem))?;
        Ok(Arc::new(Self {
            wire: ToolWire {
                tool_type: "function".to_owned(),
                function: FunctionDefinitionWire {
                    name: name.to_owned(),
                    description: description.map(str::to_owned),
                    parameters: Some(parameters),
                    strict: None,
                },
            },
            schema,
            validator,
        }))
    }
}

// Each declaration owns one specification. Its handler and authorization remain per registry.
macro_rules! register_static {
    ($registry:expr, $name:expr, $description:expr, $parameters:expr, $handler:expr $(,)?) => {{
        use $crate::jobs::execution::tools::registry::{ToolRegistryError, ToolSpec};
        static SPEC: std::sync::LazyLock<Result<std::sync::Arc<ToolSpec>, ToolRegistryError>> =
            std::sync::LazyLock::new(|| ToolSpec::compile($name, $description, $parameters));
        $registry.register_spec(SPEC.clone()?, $handler)
    }};
}
pub(crate) use register_static;

pub(super) struct Registration {
    spec: Arc<ToolSpec>,
    version: String,
    pub(super) effect: ToolEffect,
    pub(super) handler: Arc<dyn ToolHandler>,
    authorized: bool,
}

impl Registration {
    pub(super) fn admission(&self, call: &CompletedToolCall) -> ToolAdmission {
        ToolAdmission {
            handler_version: self.version.clone(),
            effect: self.effect,
            parameters: self.spec.schema.clone(),
            arguments: ToolPayload::new(call.arguments.clone()),
            authorization: AuthorizationBasis::RegistryGrant,
        }
    }
}

#[derive(Default)]
pub(crate) struct ToolRegistry {
    tools: BTreeMap<String, Registration>,
}

impl ToolRegistry {
    pub(crate) fn register(
        &mut self,
        name: &str,
        description: Option<&str>,
        parameters: Value,
        handler: Arc<dyn ToolHandler>,
    ) -> Result<(), ToolRegistryError> {
        let spec = ToolSpec::compile(name, description, parameters)?;
        self.register_spec(spec, handler)
    }

    pub(crate) fn register_spec(
        &mut self,
        spec: Arc<ToolSpec>,
        handler: Arc<dyn ToolHandler>,
    ) -> Result<(), ToolRegistryError> {
        let name = spec.wire.function.name.as_str();
        let version = handler.version().to_owned();
        if !is_handler_version(&version) {
            return Err(ToolRegistryError::InvalidVersion(name.to_owned()));
        }
        let effect = handler.effect();
        if self.tools.contains_key(name) {
            return Err(ToolRegistryError::Duplicate(name.to_owned()));
        }
        self.tools.insert(
            name.to_owned(),
            Registration {
                spec,
                version,
                effect,
                handler,
                authorized: false,
            },
        );
        Ok(())
    }

    pub(crate) fn authorize(&mut self, name: &str) -> Result<(), ToolRegistryError> {
        let tool = self
            .tools
            .get_mut(name)
            .ok_or_else(|| ToolRegistryError::Unregistered(name.to_owned()))?;
        tool.authorized = true;
        Ok(())
    }

    pub(crate) fn offer(mut self, names: &[&str]) -> Result<ToolOffer, ToolRegistryError> {
        let mut tools: Vec<Registration> = Vec::with_capacity(names.len());
        for &name in names {
            if tools
                .iter()
                .any(|tool| tool.spec.wire.function.name == name)
            {
                return Err(ToolRegistryError::SelectedTwice(name.to_owned()));
            }
            let tool = self
                .tools
                .remove(name)
                .ok_or_else(|| ToolRegistryError::Unregistered(name.to_owned()))?;
            if !tool.authorized {
                return Err(ToolRegistryError::Unauthorized(name.to_owned()));
            }
            tools.push(tool);
        }
        Ok(ToolOffer { tools })
    }
}

// Consuming the registry fixes the authorized tool names and their order for this execution.
pub(crate) struct ToolOffer {
    tools: Vec<Registration>,
}

impl ToolOffer {
    #[cfg(unix)]
    pub(super) fn replace(
        &mut self,
        name: &str,
        mut registry: ToolRegistry,
    ) -> Result<(), ToolRegistryError> {
        let current = self
            .tools
            .iter_mut()
            .find(|tool| tool.spec.wire.function.name == name)
            .ok_or_else(|| ToolRegistryError::Unregistered(name.to_owned()))?;
        let mut replacement = registry
            .tools
            .remove(name)
            .ok_or_else(|| ToolRegistryError::Unregistered(name.to_owned()))?;
        replacement.authorized = current.authorized;
        *current = replacement;
        Ok(())
    }

    pub(crate) fn wires(&self) -> Vec<ToolWire> {
        self.tools
            .iter()
            .map(|tool| tool.spec.wire.clone())
            .collect()
    }

    pub(crate) fn matches_wires(&self, wires: &[ToolWire]) -> bool {
        self.tools.iter().map(|tool| &tool.spec.wire).eq(wires)
    }

    pub(super) fn resolve(
        &self,
        call: &CompletedToolCall,
    ) -> Result<(&Registration, Value), InvalidToolCall> {
        let index = call.index;
        let Some(tool) = self
            .tools
            .iter()
            .find(|tool| tool.spec.wire.function.name == call.name)
        else {
            return Err(InvalidToolCall::at(
                ToolCallRefusal::Unauthorized,
                index,
                format!(
                    "tool call {index} names `{}`, which OCG did not offer",
                    call.name
                ),
            ));
        };
        let arguments =
            admission::admit_arguments(index, &call.name, &call.arguments, &tool.spec.validator)?;
        Ok((tool, arguments))
    }
}

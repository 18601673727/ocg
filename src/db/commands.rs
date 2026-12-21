use super::TRANSACTION_ALLOWANCE_BYTES;
use crate::db::entities::{Config, ConfigBody, OperationId, OperationKind, ProjectCommand};
use crate::db::errors::{CompactionOutcome, DatabaseError, MaintenanceError};
use crate::db::protection::ProtectionReason;
use crate::db::redb;
use crate::db::redb::{BatchError, Commit};
use crate::db::shared::Shared;
use crate::db::worker::{Executed, run};
use ::redb::Database;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) type Reply<T> = oneshot::Sender<Result<T, DatabaseError>>;

pub(super) enum Message {
    Run(Box<Envelope>),
    Shutdown,
}

pub(super) enum Maintenance {
    FilesystemFailure { reason: ProtectionReason },
    CompactStorage(oneshot::Sender<Result<CompactionOutcome, MaintenanceError>>),
}

impl Maintenance {
    pub(super) fn refuse_policy(self, stopped: bool) {
        match self {
            Self::FilesystemFailure { .. } => {}
            Self::CompactStorage(reply) => {
                reply
                    .send(Err(if stopped {
                        MaintenanceError::WorkerStopped
                    } else {
                        MaintenanceError::ShuttingDown
                    }))
                    .ok();
            }
        }
    }
}

pub(super) struct InFlightCommand(Arc<Shared>);

impl InFlightCommand {
    pub(super) fn new(shared: Arc<Shared>) -> Self {
        shared.in_flight_commands.fetch_add(1, Ordering::SeqCst);
        Self(shared)
    }
}

impl Drop for InFlightCommand {
    fn drop(&mut self) {
        self.0.in_flight_commands.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(super) struct Envelope {
    pub(super) operation: OperationId,
    pub(super) started: Arc<AtomicBool>,
    pub(super) command: Command,
    pub(super) in_flight: InFlightCommand,
}

pub(super) struct Command {
    action: Box<dyn PendingCommand>,
}

trait PendingCommand: Send {
    fn expected_write_bytes(&self) -> u64;
    fn execute(
        self: Box<Self>,
        database: &Database,
        operation: OperationId,
        commit: Commit,
    ) -> Executed;
    fn refuse(self: Box<Self>, error: DatabaseError);
}

struct CommandData<P, T, F> {
    payload: P,
    reply: Reply<T>,
    expected_bytes: u64,
    execute: F,
}

impl<
    P: Send + 'static,
    T: Send + 'static,
    F: FnOnce(P, Reply<T>, &Database, OperationId, Commit) -> Executed + Send + 'static,
> PendingCommand for CommandData<P, T, F>
{
    fn expected_write_bytes(&self) -> u64 {
        self.expected_bytes
    }
    fn execute(
        self: Box<Self>,
        database: &Database,
        operation: OperationId,
        commit: Commit,
    ) -> Executed {
        (self.execute)(self.payload, self.reply, database, operation, commit)
    }
    fn refuse(self: Box<Self>, error: DatabaseError) {
        self.reply.send(Err(error)).ok();
    }
}

impl Command {
    pub(super) fn new<P: Send + 'static, T: Send + 'static>(
        payload: P,
        reply: Reply<T>,
        estimate: impl FnOnce(&P) -> u64,
        kind: OperationKind,
        body: impl FnOnce(P, &mut redb::Batch) -> Result<T, BatchError> + Send + 'static,
    ) -> Self {
        Self::custom(
            payload,
            reply,
            estimate,
            move |payload, reply, database, operation, commit| {
                run(database, operation, commit, kind, reply, |batch| {
                    body(payload, batch)
                })
            },
        )
    }
    pub(super) fn custom<P: Send + 'static, T: Send + 'static>(
        payload: P,
        reply: Reply<T>,
        estimate: impl FnOnce(&P) -> u64,
        execute: impl FnOnce(P, Reply<T>, &Database, OperationId, Commit) -> Executed + Send + 'static,
    ) -> Self {
        let expected_bytes = estimate(&payload)
            .saturating_mul(2)
            .saturating_add(TRANSACTION_ALLOWANCE_BYTES);
        Self {
            action: Box::new(CommandData {
                payload,
                reply,
                expected_bytes,
                execute,
            }),
        }
    }
    pub(super) fn expected_write_bytes(&self) -> u64 {
        self.action.expected_write_bytes()
    }
    pub(super) fn execute(
        self,
        database: &Database,
        operation: OperationId,
        commit: Commit,
    ) -> Executed {
        self.action.execute(database, operation, commit)
    }
    pub(super) fn refuse(self, error: impl Fn() -> DatabaseError) {
        self.action.refuse(error());
    }
}

pub(super) fn search_index_bytes(text: &str) -> u64 {
    byte_count(text.chars().flat_map(char::to_lowercase).count())
        .saturating_mul(3)
        .saturating_mul(64)
}

pub(super) fn compaction_bytes(policy: Option<&crate::db::entities::CompactionPolicy>) -> u64 {
    policy.map_or(0, |policy| {
        256u64.saturating_add(
            policy
                .predictive
                .as_ref()
                .and_then(|prediction| prediction.acceptance.as_ref())
                .map_or(0, |pin| {
                    byte_count(pin.reported_model.len())
                        .saturating_add(byte_count(pin.confidence_semantics.len()))
                }),
        )
    })
}

pub(super) fn command_bytes(commands: &[ProjectCommand]) -> u64 {
    commands.iter().fold(0, |total, command| {
        command.argv.iter().fold(
            total
                .saturating_add(byte_count(command.name.len()))
                .saturating_add(19),
            |total, entry| total.saturating_add(byte_count(entry.len())),
        )
    })
}

pub(super) fn byte_count(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

pub(super) fn debug_bytes(value: &impl std::fmt::Debug) -> u64 {
    struct Counter(u64);
    impl std::fmt::Write for Counter {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 = self.0.saturating_add(byte_count(text.len()));
            Ok(())
        }
    }
    let mut counter = Counter(0);
    std::fmt::write(&mut counter, format_args!("{value:?}")).map_or(u64::MAX, |()| counter.0)
}

pub(crate) fn serialized_len(value: &impl serde::Serialize) -> Result<usize, serde_json::Error> {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value)?;
    usize::try_from(counter.bytes).map_err(|_| {
        serde_json::Error::io(std::io::Error::other("serialized byte count overflowed"))
    })
}

pub(super) fn text_bytes(text: Option<&str>) -> u64 {
    text.map_or(0, |text| byte_count(text.len()))
}

pub(super) fn json_bytes(value: Option<&serde_json::Value>) -> u64 {
    value.map_or(0, |value| counted_json_bytes(value, ByteCounter::default()))
}

pub(super) fn counted_json_bytes(value: &serde_json::Value, mut counter: ByteCounter) -> u64 {
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => counter.bytes,
        Err(_) => u64::MAX,
    }
}

#[derive(Default)]
pub(super) struct ByteCounter {
    pub(super) bytes: u64,
}

impl Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(byte_count(buf.len()))
            .ok_or_else(|| std::io::Error::other("serialized byte count overflowed"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn output_bytes(
    summary: Option<&str>,
    code: Option<&str>,
    value: Option<&serde_json::Value>,
) -> u64 {
    text_bytes(summary)
        .saturating_add(text_bytes(code))
        .saturating_add(json_bytes(value))
}

pub(super) fn config_bytes(config: &Config) -> u64 {
    byte_count(config.name.len()).saturating_add(match &config.body {
        ConfigBody::Agent(agent) => text_bytes(agent.instructions.as_deref())
            .saturating_add(compaction_bytes(agent.compaction_policy.as_ref()))
            .saturating_add(byte_count(agent.models.len()).saturating_mul(8)),
        ConfigBody::Model(model) => byte_count(model.model.len()),
        ConfigBody::Connection(connection) => text_bytes(connection.endpoint.as_deref())
            .saturating_add(text_bytes(connection.credential_ref.as_deref())),
        ConfigBody::DecisionModel(dm) => byte_count(dm.model.len())
            .saturating_add(2048)
            .saturating_add(16)
            .saturating_add(byte_count(dm.declared_capabilities.len()))
            .saturating_add(32),
        ConfigBody::DecisionAgent(da) => text_bytes(da.instructions.as_deref())
            .saturating_add(byte_count(da.models.len().saturating_mul(16)))
            .saturating_add(32),
    })
}

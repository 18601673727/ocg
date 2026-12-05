use crate::db::entities::{
    AgentModelConfig, AttachmentRecord, CredentialSecret, CursorPage, ExecutionOperation,
    FrozenLlmConfig, LlmTransport, ProfileId, ProfilePageRecord, ProfilePageRecords, ProjectRecord,
    ProviderSnapshot, SpeechParameters, SubmissionKey, SubmissionRecord, Violation,
};
use crate::db::entities::{AttachmentId, ExecutorId, ProjectId};
use crate::db::entities::{
    CompactionMode, CompactionPolicy, DecisionCapability, FrozenDecisionConfig,
    FrozenExecutionConfig, JobSpec, PredictionMode, ResolvedCompaction,
};
use crate::db::entities::{ConfigBody, ConfigId, ConfigKind, ConfigRecord};
use crate::db::redb::StorageError;
use crate::db::redb::TxRead;
use crate::db::redb::allocations;
use crate::db::redb::batch::{BatchError, Failure};
use crate::db::redb::codec::{Dec, TAG_GLOBAL_COMPACTION, TAG_GLOBAL_HEADERS};
use crate::db::redb::configs::{
    ConfigurationResolver, chat_executor_available, standalone_chat_configuration,
    standalone_speech_model,
};
use crate::db::redb::reads::read;
use crate::db::redb::rows::{
    ConfigRow, CredentialKey, decode_attachment, decode_credential, decode_project,
    decode_submission,
};
use crate::db::redb::schema::MAX_PAGE;
use crate::db::redb::schema::{
    ATTACHMENTS, CONFIGS, CREDENTIALS, EXECUTORS, META, POOLS, PROJECTS, SUBMISSIONS,
};
use crate::db::{ChatCatalogModel, GatewayModel};
use ::redb::{Database, ReadableTable};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn read_submission(
    database: &Database,
    key: SubmissionKey,
) -> Result<Option<SubmissionRecord>, StorageError> {
    let rx = read(database)?;
    rx.open_table(SUBMISSIONS)?
        .get(key.as_bytes().as_slice())?
        .map(|bytes| decode_submission(key.as_bytes(), bytes.value()))
        .transpose()
}

pub(crate) fn read_attachment(
    database: &Database,
    id: AttachmentId,
) -> Result<Option<AttachmentRecord>, StorageError> {
    attachment(&read(database)?, id)
}

pub(in crate::db::redb) fn attachment(
    tx: &impl TxRead,
    id: AttachmentId,
) -> Result<Option<AttachmentRecord>, StorageError> {
    tx.table(ATTACHMENTS)?
        .get(id.get())?
        .map(|bytes| decode_attachment(id.get(), bytes.value()))
        .transpose()
}

pub(crate) fn read_project(
    database: &Database,
    id: ProjectId,
) -> Result<Option<ProjectRecord>, StorageError> {
    let rx = read(database)?;
    rx.open_table(PROJECTS)?
        .get(id.get())?
        .map(|bytes| decode_project(id.get(), bytes.value()))
        .transpose()
}

pub(crate) fn read_projects(
    database: &Database,
    before: Option<ProjectId>,
    limit: usize,
) -> Result<Vec<ProjectRecord>, StorageError> {
    let rx = read(database)?;
    let table = rx.open_table(PROJECTS)?;
    let end = before.map_or(u128::MAX, ProjectId::get);
    let mut records = Vec::new();
    for entry in table.range(..end)?.rev().take(limit.min(MAX_PAGE)) {
        let (key, bytes) = entry?;
        records.push(decode_project(key.value(), bytes.value())?);
    }
    Ok(records)
}

pub(crate) fn config_record(row: ConfigRow) -> ConfigRecord {
    ConfigRecord {
        id: row.id,
        kind: row.kind,
        name: row.name,
        edit_seq: row.edit_seq,
        created_at: row.created_at,
        updated_at: row.updated_at,
        archived_at: row.archived_at,
        model_enabled: row.model_enabled,
        discovery_visible: row.discovery_visible,
        body: row.body,
    }
}

pub(crate) fn read_config(
    database: &Database,
    id: ConfigId,
) -> Result<Option<ConfigRecord>, StorageError> {
    config(&read(database)?, id)
}

pub(crate) fn config(rx: &impl TxRead, id: ConfigId) -> Result<Option<ConfigRecord>, StorageError> {
    rx.table(CONFIGS)?
        .get(id.get())?
        .map(|bytes| ConfigRow::decode_at(id.get(), bytes.value()))
        .transpose()
        .map(|row| row.map(config_record))
}

/// Credential references held by Connections that a live (unarchived) Model uses.
pub(crate) fn live_credential_refs(
    tx: &impl TxRead,
) -> Result<std::collections::BTreeSet<String>, StorageError> {
    let mut connection_refs = std::collections::BTreeMap::new();
    let mut live_connections = std::collections::BTreeSet::new();
    for entry in tx.table(CONFIGS)?.iter()? {
        let (key, bytes) = entry?;
        let row = ConfigRow::decode_at(key.value(), bytes.value())?;
        match &row.body {
            ConfigBody::Connection(connection) => {
                connection_refs.insert(
                    row.id,
                    connection
                        .credential_refs()
                        .map(str::to_owned)
                        .collect::<Vec<_>>(),
                );
            }
            ConfigBody::Model(model) if row.archived_at.is_none() => {
                live_connections.insert(model.connection_id);
            }
            ConfigBody::DecisionModel(model) if row.archived_at.is_none() => {
                live_connections.insert(model.connection_id);
            }
            ConfigBody::Model(_)
            | ConfigBody::DecisionModel(_)
            | ConfigBody::Agent(_)
            | ConfigBody::DecisionAgent(_) => {}
        }
    }
    Ok(live_connections
        .iter()
        .filter_map(|id| connection_refs.remove(id))
        .flatten()
        .collect())
}

pub(crate) fn read_credential_ref_origin_matches(
    database: &Database,
    reference: &str,
    endpoint: &str,
    live_only: bool,
) -> Result<Option<bool>, StorageError> {
    let tx = read(database)?;
    let mut connections = BTreeMap::new();
    let mut known_connections = BTreeMap::new();
    let mut live_connections = BTreeMap::new();
    for entry in tx.open_table(CONFIGS)?.iter()? {
        let (key, bytes) = entry?;
        let row = ConfigRow::decode_at(key.value(), bytes.value())?;
        match row.body {
            ConfigBody::Connection(connection) => {
                connections.insert(row.id, connection);
            }
            ConfigBody::Model(model) => {
                known_connections.insert(model.connection_id, true);
                if row.archived_at.is_none() {
                    live_connections.insert(model.connection_id, true);
                }
            }
            ConfigBody::DecisionModel(model) => {
                known_connections
                    .entry(model.connection_id)
                    .or_insert(false);
                if row.archived_at.is_none() {
                    live_connections.entry(model.connection_id).or_insert(false);
                }
            }
            ConfigBody::Agent(_) | ConfigBody::DecisionAgent(_) => {}
        }
    }
    let relevant_connections = if live_only {
        &live_connections
    } else {
        &known_connections
    };
    let mut in_use = false;
    for (connection, use_default_endpoint) in relevant_connections
        .iter()
        .filter_map(|(id, use_default_endpoint)| {
            connections
                .get(id)
                .map(|connection| (connection, *use_default_endpoint))
        })
        .filter(|(connection, _)| connection.credential_refs().any(|value| value == reference))
    {
        in_use = true;
        if (connection.endpoint.is_some() || use_default_endpoint)
            && crate::ai::providers::provider_origins_match(
                connection.endpoint.as_deref(),
                connection.protocol,
                Some(endpoint),
                connection.protocol,
            )
        {
            return Ok(Some(true));
        }
    }
    Ok(in_use.then_some(false))
}

pub(crate) fn read_configs(
    database: &Database,
    kind: Option<ConfigKind>,
    before: Option<ConfigId>,
    limit: usize,
) -> Result<CursorPage<ConfigRecord, ConfigId>, StorageError> {
    let rx = read(database)?;
    configs_in(&rx, kind, before, limit)
}

fn configs_in(
    tx: &impl TxRead,
    kind: Option<ConfigKind>,
    before: Option<ConfigId>,
    limit: usize,
) -> Result<CursorPage<ConfigRecord, ConfigId>, StorageError> {
    let table = tx.table(CONFIGS)?;
    let end = before.map_or(u128::MAX, ConfigId::get);
    let limit = limit.clamp(1, MAX_PAGE);
    let mut records = Vec::new();
    let mut last = None;
    let mut more = false;
    for (scanned, entry) in table.range(..end)?.rev().enumerate() {
        if scanned == MAX_PAGE {
            more = true;
            break;
        }
        let (key, bytes) = entry?;
        let row = ConfigRow::decode_at(key.value(), bytes.value())?;
        if kind.is_none_or(|kind| kind == row.kind) {
            if records.len() == limit {
                more = true;
                break;
            }
            records.push(config_record(row));
        }
        last = Some(ConfigId::new(key.value()));
    }
    Ok(CursorPage {
        records,
        next: last.filter(|_| more),
    })
}

pub(crate) enum StoredCredential {
    Absent,
    Decrypted(CredentialSecret),
    Undecryptable,
}

pub(crate) fn read_provider_model_kind(
    database: &Database,
    provider: ConfigId,
) -> Result<Option<ConfigKind>, StorageError> {
    let rx = read(database)?;
    let models = crate::db::redb::configs::provider_models_in(&rx, provider)?;
    Ok(if models.iter().any(|row| row.kind == ConfigKind::Model) {
        Some(ConfigKind::Model)
    } else {
        models.first().map(|row| row.kind)
    })
}

pub(crate) fn read_handoff_credential(
    database: &Database,
    reference: &str,
    key: Option<&CredentialKey>,
) -> Result<Option<(CredentialSecret, Vec<u8>)>, StorageError> {
    let rx = read(database)?;
    let table = rx.open_table(CREDENTIALS)?;
    let Some(value) = table.get(reference)? else {
        return Ok(None);
    };
    let bytes = value.value();
    let Some(key) = key else {
        decode_credential(reference, bytes)?;
        return Ok(None);
    };
    Ok(key
        .decrypt(reference, bytes)?
        .map(|secret| (secret, bytes.to_vec())))
}

pub(crate) fn read_credential(
    database: &Database,
    reference: &str,
    key: Option<&CredentialKey>,
) -> Result<StoredCredential, StorageError> {
    credential(&read(database)?, reference, key)
}

fn credential(
    tx: &impl TxRead,
    reference: &str,
    key: Option<&CredentialKey>,
) -> Result<StoredCredential, StorageError> {
    let table = tx.table(CREDENTIALS)?;
    let Some(bytes) = table.get(reference)? else {
        return Ok(StoredCredential::Absent);
    };
    let Some(key) = key else {
        decode_credential(reference, bytes.value())?;
        return Ok(StoredCredential::Undecryptable);
    };
    match key.decrypt(reference, bytes.value())? {
        Some(secret) => Ok(StoredCredential::Decrypted(secret)),
        None => Ok(StoredCredential::Undecryptable),
    }
}

pub(crate) fn credential_count(database: &Database) -> Result<u64, StorageError> {
    use ::redb::ReadableTableMetadata;
    let rx = read(database)?;
    Ok(rx.open_table(CREDENTIALS)?.len()?)
}

pub(crate) fn read_profile_page(
    database: &Database,
    key: Option<&CredentialKey>,
    before: Option<ConfigId>,
    limit: usize,
    scan: usize,
) -> Result<ProfilePageRecords, StorageError> {
    let rx = read(database)?;
    let configs = rx.open_table(CONFIGS)?;
    let executors = rx.open_table(EXECUTORS)?;
    let pools = rx.open_table(POOLS)?;
    let end = before.map_or(u128::MAX, ConfigId::get);
    let limit = limit.max(1);
    let scan = scan.max(limit);
    let mut records = Vec::new();
    let mut last = None;
    let mut config_rows = configs.range(..end)?.rev();
    let mut executor_rows = executors.range(..end)?.rev();
    let mut next_config = config_rows.next().transpose()?;
    let mut next_executor = executor_rows.next().transpose()?;
    for _ in 0..scan {
        if records.len() >= limit {
            break;
        }
        let is_executor = match (&next_config, &next_executor) {
            (Some((config, _)), Some((executor, _))) => executor.value() > config.value(),
            (None, Some(_)) => true,
            (Some(_), None) => false,
            (None, None) => break,
        };
        let Some((key, bytes)) = (if is_executor {
            next_executor.take()
        } else {
            next_config.take()
        }) else {
            break;
        };
        if is_executor {
            next_executor = executor_rows.next().transpose()?;
        } else {
            next_config = config_rows.next().transpose()?;
        }
        let id = key.value();
        last = Some(ConfigId::new(id));
        if is_executor {
            let executor = allocations::decode_allocation_executor(id, bytes.value())?;
            let pool_bytes = pools
                .get(executor.pool.get())?
                .ok_or_else(|| StorageError::corrupted("Executor references a missing Pool"))?;
            let pool =
                allocations::decode_allocation_pool(executor.pool.get(), pool_bytes.value())?;
            if executor.enabled && !executor.archived && pool.enabled && !pool.archived {
                records.push(ProfilePageRecord::Executor(executor));
            }
            continue;
        }
        let row = ConfigRow::decode_at(id, bytes.value())?;
        if matches!(
            row.body,
            ConfigBody::Model(_)
                | ConfigBody::Agent(_)
                | ConfigBody::DecisionModel(_)
                | ConfigBody::DecisionAgent(_)
        ) && row.archived_at.is_none()
        {
            records.push(ProfilePageRecord::Config(config_record(row)));
        }
    }
    let more = next_config.is_some() || next_executor.is_some();
    let next_before = more.then_some(last).flatten();

    let mut connections = BTreeMap::new();
    for record in &records {
        let record = match record {
            ProfilePageRecord::Config(record) => record,
            ProfilePageRecord::Executor(_) => continue,
        };
        let connection_id = match &record.body {
            ConfigBody::Model(model) => model.connection_id,
            ConfigBody::DecisionModel(model) => model.connection_id,
            ConfigBody::Agent(_) | ConfigBody::DecisionAgent(_) | ConfigBody::Connection(_) => {
                continue;
            }
        };
        if connections.contains_key(&connection_id) {
            continue;
        }
        let Some(bytes) = configs.get(connection_id.get())? else {
            continue;
        };
        let row = ConfigRow::decode_at(connection_id.get(), bytes.value())?;
        if let ConfigBody::Connection(connection) = row.body {
            connections.insert(connection_id, (row.name, connection, row.discovery_visible));
        }
    }
    let mut credentials = BTreeSet::new();
    if let Some(key) = key {
        let table = rx.open_table(CREDENTIALS)?;
        let references: BTreeSet<&str> = connections
            .values()
            .flat_map(|(_, connection, _)| connection.credential_refs())
            .map(str::trim)
            .filter(|reference| !reference.is_empty())
            .collect();
        let mut warned = false;
        for reference in references {
            let Some(bytes) = table.get(reference)? else {
                continue;
            };
            match key.holds(reference, bytes.value()) {
                Ok(true) => {
                    credentials.insert(reference.to_owned());
                }
                Ok(false) => {}
                Err(_) if warned => {}
                Err(_) => {
                    warned = true;
                    log::warn!("credential record {reference} could not be decoded");
                }
            }
        }
    }
    Ok(ProfilePageRecords {
        records,
        connections,
        credentials,
        next_before,
    })
}

#[derive(Clone, Copy)]
enum ChatCatalog {
    Gateway,
    Mcp,
    Speech,
}

struct ChatModelLookup<'a, Tx> {
    tx: &'a Tx,
    key: Option<&'a CredentialKey>,
    executors: BTreeMap<LlmTransport, bool>,
    credentials: BTreeMap<String, Option<CredentialSecret>>,
}

impl<'a, Tx: TxRead> ChatModelLookup<'a, Tx> {
    fn new(tx: &'a Tx, key: Option<&'a CredentialKey>) -> Self {
        Self {
            tx,
            key,
            executors: BTreeMap::new(),
            credentials: BTreeMap::new(),
        }
    }

    fn available(
        &mut self,
        profile: ProfileId,
        catalog: ChatCatalog,
    ) -> Result<Option<FrozenLlmConfig>, StorageError> {
        let frozen = match catalog {
            ChatCatalog::Gateway | ChatCatalog::Mcp => {
                standalone_chat_configuration(self.tx, profile)
            }
            ChatCatalog::Speech => standalone_speech_model(self.tx, profile),
        };
        let mut llm = match frozen {
            Ok(frozen) => frozen.llm,
            Err(BatchError(Failure::Rejected(_))) => return Ok(None),
            Err(BatchError(Failure::Storage(error))) => return Err(error),
        };
        let transport = llm.provider.transport;
        if matches!(catalog, ChatCatalog::Gateway) {
            if !transport.supports_responses_gateway() {
                return Ok(None);
            }
            llm.provider.credential_ref =
                llm.provider.credential_ref.take().and_then(|reference| {
                    let reference = reference.trim();
                    (!reference.is_empty()).then(|| reference.to_owned())
                });
        }
        let available = match self.executors.entry(transport) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => *entry.insert(chat_executor_available(self.tx, transport)?),
        };
        Ok((available && self.has_credentials(&llm.provider)?).then_some(llm))
    }

    fn has_credentials(&mut self, provider: &ProviderSnapshot) -> Result<bool, StorageError> {
        for reference in provider
            .credential_ref
            .as_deref()
            .into_iter()
            .chain(provider.headers.secret_refs())
        {
            let secret = match self.credentials.entry(reference.to_owned()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(match credential(self.tx, reference, self.key)? {
                        StoredCredential::Decrypted(secret) => Some(secret),
                        StoredCredential::Absent | StoredCredential::Undecryptable => None,
                    })
                }
            };
            if secret.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(in crate::db::redb) fn validate_model_prompt_credentials(
    tx: &impl TxRead,
    provider: &ProviderSnapshot,
    key: Option<&CredentialKey>,
    speech_text: Option<&str>,
) -> Result<(), BatchError> {
    let mut lookup = ChatModelLookup::new(tx, key);
    if !lookup.has_credentials(provider)? {
        return Err(Violation::InvalidValue(
            "model",
            "a stored credential required by the Model is unavailable",
        )
        .into());
    }
    if let Some(text) = speech_text
        && lookup
            .credentials
            .values()
            .flatten()
            .any(|secret| crate::support::secrets::Spellings::new(secret.as_str()).found_in(text))
    {
        return Err(
            Violation::InvalidValue("text", SpeechParameters::CREDENTIAL_BLOCKED_MESSAGE).into(),
        );
    }
    Ok(())
}

pub(crate) fn read_gateway_model(
    database: &Database,
    profile: ProfileId,
    key: Option<&CredentialKey>,
) -> Result<Option<GatewayModel>, StorageError> {
    let tx = read(database)?;
    let mut lookup = ChatModelLookup::new(&tx, key);
    let Some(llm) = lookup.available(profile, ChatCatalog::Gateway)? else {
        return Ok(None);
    };
    let credentials = lookup
        .credentials
        .into_iter()
        .filter_map(|(reference, secret)| secret.map(|secret| (reference, secret)))
        .collect();
    Ok(Some(GatewayModel { llm, credentials }))
}

pub(crate) fn read_gateway_models(
    database: &Database,
    before: Option<ConfigId>,
    key: Option<&CredentialKey>,
) -> Result<CursorPage<ChatCatalogModel, ConfigId>, StorageError> {
    read_available_chat_models(database, before, MAX_PAGE, key, ChatCatalog::Gateway)
}

pub(crate) fn read_mcp_chat_models(
    database: &Database,
    before: Option<ConfigId>,
    key: Option<&CredentialKey>,
) -> Result<CursorPage<ChatCatalogModel, ConfigId>, StorageError> {
    read_available_chat_models(database, before, 40, key, ChatCatalog::Mcp)
}

pub(crate) fn read_speech_models(
    database: &Database,
    before: Option<ConfigId>,
    key: Option<&CredentialKey>,
) -> Result<CursorPage<ChatCatalogModel, ConfigId>, StorageError> {
    read_available_chat_models(database, before, 40, key, ChatCatalog::Speech)
}

fn read_available_chat_models(
    database: &Database,
    before: Option<ConfigId>,
    limit: usize,
    key: Option<&CredentialKey>,
    catalog: ChatCatalog,
) -> Result<CursorPage<ChatCatalogModel, ConfigId>, StorageError> {
    let tx = read(database)?;
    let page = configs_in(&tx, Some(ConfigKind::Model), before, limit)?;
    let mut lookup = ChatModelLookup::new(&tx, key);
    let mut records = Vec::new();
    for record in page.records {
        if !record.model_enabled || record.archived_at.is_some() {
            continue;
        }
        let ConfigBody::Model(model) = record.body else {
            return Err(StorageError::corrupted(
                "Catalog Model has an unexpected configuration",
            ));
        };
        if let Some(llm) = lookup.available(record.id.into(), catalog)? {
            records.push(ChatCatalogModel {
                id: record.id,
                name: record.name,
                provider: llm.provider.name,
                model,
            });
        }
    }
    Ok(CursorPage {
        records,
        next: page.next,
    })
}

pub(crate) fn read_agent_model_configs(
    database: &Database,
    ids: &[ConfigId],
) -> Result<Vec<AgentModelConfig>, StorageError> {
    let rx = read(database)?;
    let mut executors_by_protocol = BTreeMap::<_, Vec<ExecutorId>>::new();
    ids.iter()
        .map(|id| {
            let record = config(&rx, *id)?;
            let (protocol, executors) = if let Some(ConfigRecord {
                body: ConfigBody::Model(model),
                model_enabled: true,
                archived_at: None,
                ..
            }) = &record
            {
                let connection = config(&rx, model.connection_id)?.ok_or_else(|| {
                    StorageError::corrupted("Model references a missing Connection")
                })?;
                let ConfigBody::Connection(connection) = connection.body else {
                    return Err(StorageError::corrupted(
                        "Model references a non-Connection configuration",
                    ));
                };
                use std::collections::btree_map::Entry;
                let executors = match executors_by_protocol.entry(connection.protocol) {
                    Entry::Occupied(entry) => entry.get().clone(),
                    Entry::Vacant(entry) => entry
                        .insert(allocations::pools_offering_capability(
                            &rx,
                            ExecutionOperation::LlmRequest,
                            Some(connection.protocol),
                        )?)
                        .clone(),
                };
                (Some(connection.protocol), executors)
            } else {
                (None, Vec::new())
            };
            Ok(AgentModelConfig {
                config: record,
                protocol,
                executors,
            })
        })
        .collect()
}

pub(crate) fn global_compaction_settings(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<crate::db::entities::GlobalCompactionSettings, StorageError> {
    let bytes = meta
        .get("compaction_settings")?
        .ok_or_else(|| StorageError::corrupted("global compaction settings missing"))?;
    let mut d = Dec::new(bytes.value(), TAG_GLOBAL_COMPACTION)?;
    let settings = crate::db::entities::GlobalCompactionSettings {
        revision: d.u64()?,
        prediction_enabled: d.bool()?,
        policy: d.compaction_policy()?,
    };
    d.end()?;
    Ok(settings)
}

pub(crate) fn global_outbound_headers(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<crate::db::entities::GlobalHeaders, StorageError> {
    let Some(bytes) = meta.get("outbound_headers")? else {
        return Ok(crate::db::entities::GlobalHeaders::default());
    };
    let mut d = Dec::new(bytes.value(), TAG_GLOBAL_HEADERS)?;
    let headers = crate::db::entities::GlobalHeaders {
        revision: d.u32()?,
        fields: d.outbound_headers()?,
    };
    d.end()?;
    Ok(headers)
}

pub(crate) fn read_global_outbound_headers(
    database: &Database,
) -> Result<crate::db::entities::GlobalHeaders, StorageError> {
    global_outbound_headers(&read(database)?.open_table(META)?)
}

pub(crate) fn read_global_compaction_settings(
    database: &Database,
) -> Result<crate::db::entities::GlobalCompactionSettings, StorageError> {
    global_compaction_settings(&read(database)?.open_table(META)?)
}

pub(in crate::db::redb) fn effective_compaction_settings(
    tx: &impl TxRead,
    conversation: &JobSpec,
    foreground: Option<&FrozenExecutionConfig>,
) -> Result<
    (
        crate::db::entities::GlobalCompactionSettings,
        &'static str,
        Option<CompactionPolicy>,
    ),
    StorageError,
> {
    let mut settings = global_compaction_settings(&tx.table(META)?)?;
    let lifecycle = super::super::state::require(tx, conversation.id)?.lifecycle;
    if let Some(policy) = lifecycle.compaction_policy {
        settings.revision = lifecycle.compaction_revision;
        settings.policy = policy.clone();
        return Ok((settings, "conversation", Some(policy)));
    }
    if let Some(foreground) = foreground {
        if let Some(policy) = foreground
            .agent
            .as_ref()
            .and_then(|agent| agent.compaction_policy.as_ref())
        {
            settings.policy = policy.clone();
            if let Some(agent) = foreground.agent_ref {
                settings.revision = u64::from(agent.edit_seq);
            }
            return Ok((settings, "agent", None));
        }
    } else if let Some(id) = conversation.agent {
        let configs = tx.table(CONFIGS)?;
        if let Some(bytes) = configs.get(id.get())? {
            let row = ConfigRow::decode_at(id.get(), bytes.value())?;
            if let ConfigBody::Agent(agent) = row.body
                && let Some(policy) = agent.compaction_policy
            {
                settings.policy = policy;
                settings.revision = u64::from(row.edit_seq);
                return Ok((settings, "agent", None));
            }
        }
    }
    Ok((settings, "global", None))
}

pub(in crate::db::redb) struct ConversationCompactionPolicy {
    pub policy: CompactionPolicy,
    pub revision: u64,
    pub policy_source: &'static str,
    pub stored_override: Option<CompactionPolicy>,
    pub prediction_trigger: Option<u32>,
    pub recipe: Option<ResolvedCompaction>,
    pub prediction: Result<FrozenDecisionConfig, String>,
}

pub(in crate::db::redb) fn conversation_compaction_policy(
    tx: &impl TxRead,
    conversation: &JobSpec,
    foreground: Option<&FrozenExecutionConfig>,
) -> Result<ConversationCompactionPolicy, StorageError> {
    let (settings, policy_source, stored_override) =
        effective_compaction_settings(tx, conversation, foreground)?;
    let mut policy = settings.policy;
    let recipe = foreground.and_then(|foreground| {
        let llm = &foreground.llm;
        let limits = crate::ai::compact::ContextLimits::for_profile(llm);
        let mut recipe = crate::ai::compact::resolve_compaction_recipe(&policy, limits).ok()?;
        recipe.summarization_model.get_or_insert(llm.model.id);
        Some(recipe)
    });
    let prediction_trigger = recipe
        .as_ref()
        .and_then(|recipe| recipe.trigger)
        .or_else(|| {
            let foreground = foreground?;
            if policy.predictive.as_ref()?.mode != PredictionMode::Shadow
                || policy.mode != CompactionMode::Off
            {
                return None;
            }
            crate::ai::compact::resolve_compaction_recipe(
                &crate::db::entities::GlobalCompactionSettings::default().policy,
                crate::ai::compact::ContextLimits::for_profile(&foreground.llm),
            )
            .ok()?
            .trigger
        });
    let prediction = resolve_context_prediction(
        tx,
        conversation,
        foreground,
        settings.prediction_enabled,
        &mut policy,
        prediction_trigger,
    )?;
    Ok(ConversationCompactionPolicy {
        policy,
        revision: settings.revision,
        policy_source,
        stored_override,
        prediction_trigger,
        recipe,
        prediction,
    })
}

fn resolve_context_prediction(
    tx: &impl TxRead,
    conversation: &JobSpec,
    foreground: Option<&FrozenExecutionConfig>,
    enabled: bool,
    policy: &mut CompactionPolicy,
    trigger: Option<u32>,
) -> Result<Result<FrozenDecisionConfig, String>, StorageError> {
    let configured = policy.predictive.clone();
    let shadow = configured
        .as_ref()
        .is_some_and(|binding| binding.mode == PredictionMode::Shadow);
    if !enabled || (policy.mode == CompactionMode::Off && !shadow) {
        let reason = if enabled {
            "automatic compaction is disabled"
        } else {
            "prediction is disabled in global settings"
        };
        return Ok(Err(reason.to_owned()));
    }
    if conversation.parent_id.is_some() || conversation.is_standalone_decision_group() {
        return Ok(Err(
            "predictive compaction requires a top-level chat".to_owned()
        ));
    }
    let decision = if let Some(id) = conversation.project {
        let projects = tx.table(PROJECTS)?;
        let bytes = projects
            .get(id.get())?
            .ok_or_else(|| StorageError::corrupted("context project missing"))?;
        decode_project(id.get(), bytes.value())?.decision_policy()
    } else {
        Default::default()
    };
    if !decision.is_enabled() {
        return Ok(Err(
            "prediction is disabled by the project decision configuration".to_owned(),
        ));
    }
    let Some(foreground) = foreground else {
        return Ok(Err("foreground model is unavailable".to_owned()));
    };
    if foreground.llm.config.context_window.is_none() {
        return Ok(Err("foreground model capacity is unknown".to_owned()));
    }
    if trigger.is_none() {
        return Ok(Err(
            "automatic compaction budgets do not fit the foreground model".to_owned(),
        ));
    }
    let mut resolver = ConfigurationResolver::for_execution(tx)?;
    let prediction = if let Some(binding) = &configured {
        resolver
            .freeze_decision_profile(binding.decision_agent)
            .map(Some)
    } else {
        resolver.project_decision(&decision, foreground)
    };
    let frozen = match prediction {
        Ok(Some(frozen)) => frozen,
        Ok(None) => {
            return Ok(Err(
                "prediction is disabled by the project decision configuration".to_owned(),
            ));
        }
        Err(BatchError(Failure::Rejected(violation))) => return Ok(Err(violation.to_string())),
        Err(BatchError(Failure::Storage(error))) => return Err(error),
    };
    if !frozen.capabilities().contains(&DecisionCapability::Choice) {
        return Ok(Err(
            "project decision model does not support Choice".to_owned()
        ));
    }
    let (operation, protocol) = match &frozen {
        FrozenDecisionConfig::Native(_) => (ExecutionOperation::Decision, None),
        FrozenDecisionConfig::Generative(config, _) => (
            ExecutionOperation::LlmRequest,
            Some(config.llm.provider.transport),
        ),
    };
    if allocations::pools_offering_capability(tx, operation, protocol)?.is_empty() {
        return Ok(Err(
            "no enabled Executor offers the project decision model".to_owned()
        ));
    }
    if configured.is_none() {
        policy.bind_prediction(&frozen);
    }
    Ok(Ok(frozen))
}

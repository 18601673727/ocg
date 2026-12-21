use crate::db::ObservationChange;
use crate::db::attachments::AttachmentError;
use crate::db::commands::Command;
use crate::db::commands::{
    byte_count, debug_bytes, json_bytes, output_bytes, search_index_bytes, text_bytes,
};
use crate::db::entities::JobId;
use crate::db::entities::{
    AnswerUsage, AppendedOutput, AutomaticToolAnswer, ChildHelpStatus, JobFinalization, JobOutput,
    OperationKind, ProviderAnswer, ProviderRequestRecord, RequestNumber, StreamUsage, ToolCallRef,
    ToolEvidence, ToolEvidenceRecord, ToolOutcome, Violation,
};
use crate::db::errors::{CommandOutcome, DatabaseError, OperationStatus};
use crate::db::handoff::{
    DevelopmentHandoff, DevelopmentHandoffError, DevelopmentOutputGuard,
    DevelopmentUsageCheckpoint, DevelopmentWriteProof, PreparedDevelopmentHandoff,
    classify_unstarted, development_contains_secret,
};
use crate::db::redb::StorageErrorKind;
use crate::db::worker::{DatabaseHandle, run, settle};
use crate::db::{entities, mutations, redb};
use crate::support::cancellation::CancellationToken;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

const CANCELLED_BEFORE_CLAIM: &str = "execution cancelled before claim";
const SPEECH_WRITE_GRACE: Duration = Duration::from_secs(30);

async fn retry_speech_write(error: &DatabaseError, deadline: Instant) -> bool {
    let delay = if matches!(error, DatabaseError::QueueFull) {
        Duration::from_millis(100)
    } else if matches!(
        error,
        DatabaseError::DiskProtected(_)
            | DatabaseError::RefusedByDiskProtection { .. }
            | DatabaseError::InsufficientSpace { .. }
    ) {
        Duration::from_secs(1)
    } else {
        return false;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    ntex::time::sleep(delay.min(remaining)).await;
    Instant::now() < deadline
}

fn job_output_bytes(output: &JobOutput) -> u64 {
    output_bytes(
        output.summary.as_deref(),
        output.code.as_deref(),
        output.value.as_ref(),
    )
}

fn stream_usage_bytes(usage: &StreamUsage) -> u64 {
    json_bytes(usage.metrics.measurements.usage.raw.as_ref()).saturating_add(
        usage
            .output
            .as_ref()
            .map_or(0, |(_, output)| job_output_bytes(output)),
    )
}

fn finalization_bytes(finalization: &JobFinalization) -> u64 {
    let result = finalization.result();
    output_bytes(
        result.summary.as_deref(),
        result.code.as_deref(),
        result.value.as_ref(),
    )
}

impl DatabaseHandle {
    pub(crate) async fn provider_responses(
        &self,
        job: JobId,
        after: Option<RequestNumber>,
        limit: usize,
        max_text_bytes: usize,
    ) -> Result<crate::db::entities::ProviderResponsesPage, DatabaseError> {
        self.read(move |database| {
            redb::read_provider_responses(database, job, after, limit, max_text_bytes)
        })
        .await
    }

    pub async fn provider_request(
        &self,
        job: JobId,
        request: RequestNumber,
    ) -> Result<Option<ProviderRequestRecord>, DatabaseError> {
        self.provider_request_as(job, request).await
    }

    pub(crate) async fn provider_request_as<T: redb::RequestJson>(
        &self,
        job: JobId,
        request: RequestNumber,
    ) -> Result<Option<ProviderRequestRecord<T>>, DatabaseError> {
        self.read(move |database| redb::read_provider_request(database, job, request))
            .await
    }

    pub async fn tool_evidence(
        &self,
        job: JobId,
        after: Option<(RequestNumber, u32)>,
        limit: usize,
    ) -> Result<Vec<ToolEvidenceRecord>, DatabaseError> {
        self.read(move |database| redb::read_tool_evidence(database, job, after, limit))
            .await
    }

    pub(crate) async fn tool_evidence_with_child_help(
        &self,
        job: JobId,
        after: Option<(RequestNumber, u32)>,
        limit: usize,
    ) -> Result<Vec<(ToolEvidenceRecord, Option<ChildHelpStatus>)>, DatabaseError> {
        self.read(move |database| {
            redb::read_tool_evidence_with_child_help(database, job, after, limit)
        })
        .await
    }

    pub(crate) async fn development_trial_job(
        &self,
        job: entities::JobId,
    ) -> Result<Option<entities::TrialJob>, DatabaseError> {
        self.read(move |database| redb::read_trial_job(database, job))
            .await
    }

    pub(crate) async fn load_handoff_credentials(
        &self,
        prepared: &mut PreparedDevelopmentHandoff,
    ) -> Result<(), DevelopmentHandoffError> {
        let references: Vec<String> = prepared
            .credential_references()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if prepared.credentials.items.len() == references.len()
            && prepared
                .credential_evidence()
                .all(|(loaded, _)| references.iter().any(|reference| reference == loaded))
        {
            return Ok(());
        }
        let mut credentials = crate::db::handoff::DevelopmentHandoffCredentials::default();
        for reference in references {
            if !crate::db::entities::valid_credential_ref(&reference) {
                return Err(classify_unstarted(DatabaseError::Rejected(
                    Violation::InvalidValue("credential", "invalid credential reference"),
                )));
            }
            let key = self.shared.credential_key();
            let lookup = reference.clone();
            let resolved = self
                .read(move |database| {
                    redb::read_handoff_credential(database, &lookup, key.as_deref())
                })
                .await
                .map_err(|error| match &error {
                    DatabaseError::Read(storage)
                        if storage.kind == StorageErrorKind::Other
                            && storage.os_error.is_none() =>
                    {
                        DevelopmentHandoffError::NotStarted {
                            cause: entities::UnstartedCause::FrozenSecretUnavailable,
                            detail: error.to_string(),
                        }
                    }
                    _ => classify_unstarted(error),
                })?;
            let Some((secret, encrypted)) = resolved else {
                return Err(classify_unstarted(DatabaseError::Rejected(
                    Violation::InvalidValue("credential", "stored credential is unavailable"),
                )));
            };
            credentials.push(reference, secret, encrypted);
        }
        prepared.credentials = credentials;
        Ok(())
    }

    pub(crate) async fn start_development_handoff(
        &self,
        prepared: PreparedDevelopmentHandoff,
        cancellation: &CancellationToken,
    ) -> Result<Option<DevelopmentHandoff>, DevelopmentHandoffError> {
        let owner = self.shared.clone();
        let stops = self.native_stops();
        let cancellation = cancellation.clone();
        let result = self
            .submit(|reply| {
                Command::custom(
                    prepared,
                    reply,
                    |prepared| {
                        byte_count(
                            crate::db::serialized_len(prepared.request()).unwrap_or(usize::MAX),
                        )
                        .saturating_add(64 * 1024)
                    },
                    move |prepared, reply, db, operation, commit| {
                        let mut prepared = Some(prepared);
                        let mut start =
                            |batch: &mut redb::Batch, recovery_rejected: Option<&mut bool>| {
                                batch.native_stops = Some(stops.clone());
                                if cancellation.is_cancelled() {
                                    return batch.reject(Violation::InvalidValue(
                                        "handoff",
                                        CANCELLED_BEFORE_CLAIM,
                                    ));
                                }
                                let Some(evidence) = prepared.as_ref() else {
                                    return batch
                                        .corrupted("handoff evidence was already consumed".into());
                                };
                                let Some((started, first_output_sequence)) =
                                    batch.start_mutable_job(evidence, recovery_rejected)?
                                else {
                                    return Ok(None);
                                };
                                let Some(prepared) = prepared.take() else {
                                    return batch.corrupted("handoff evidence is missing".into());
                                };
                                Ok(Some(DevelopmentHandoff {
                                    prepared,
                                    started,
                                    first_output_sequence,
                                    owner: owner.clone(),
                                    output_busy: AtomicBool::new(false),
                                    output_uncertain: AtomicBool::new(false),
                                    usage_checkpoint: std::sync::Mutex::new(
                                        DevelopmentUsageCheckpoint::default(),
                                    ),
                                }))
                            };
                        let mut recovery_rejected = false;
                        let mut outcome =
                            redb::run_batch_with(db, operation.epoch, commit, |batch| {
                                start(batch, Some(&mut recovery_rejected))
                            });
                        if recovery_rejected
                            && matches!(outcome.result, Err(redb::BatchFailure::Rejected(_)))
                            && outcome.storage_failure.is_none()
                        {
                            // The rejected batch published nothing. Commit the original overflow
                            // result with the same reservation and without the optional retry.
                            let needs_full_verification = outcome.needs_full_verification;
                            outcome = redb::run_batch_with(db, operation.epoch, commit, |batch| {
                                start(batch, None)
                            });
                            outcome.needs_full_verification |= needs_full_verification;
                        }
                        settle(
                            operation,
                            commit,
                            OperationKind::ClaimExecution,
                            reply,
                            outcome,
                            false,
                        )
                    },
                )
            })
            .await;
        match result {
            Ok(handoff) => Ok(handoff),
            Err(error) => match &error {
                DatabaseError::Rejected(Violation::InvalidValue(
                    "handoff",
                    CANCELLED_BEFORE_CLAIM,
                )) => Err(DevelopmentHandoffError::CancelledBeforeClaim),
                DatabaseError::OutcomeUnknown { operation, .. } => {
                    let reconciliation =
                        self.reconcile_operation(*operation).await.map_err(Box::new);
                    Err(DevelopmentHandoffError::OutcomeUnknown {
                        error: Box::new(error),
                        reconciliation,
                    })
                }
                _ => Err(classify_unstarted(error)),
            },
        }
    }

    pub(crate) async fn append_development_output(
        &self,
        handoff: &DevelopmentHandoff,
        expected_seq: u32,
        output: JobOutput,
    ) -> Result<AppendedOutput, DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let result = self
            .write_sized(
                (proof, expected_seq, output),
                |(_, _, output)| job_output_bytes(output),
                OperationKind::AppendJobOutput,
                |batch, (proof, expected_seq, output)| {
                    batch.append_development_output(&proof, expected_seq, output)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn record_development_request<S>(
        &self,
        handoff: &DevelopmentHandoff,
        body: &serde_json::Value,
        cancellation: &CancellationToken,
        prepare: impl FnOnce() -> Result<(entities::SentRequest, S), DatabaseError>,
        remember: impl FnOnce(S),
    ) -> Result<(), DatabaseError> {
        if !Arc::ptr_eq(&self.shared, &handoff.owner) {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "handoff",
                "different database worker",
            )));
        }
        if handoff
            .prepared
            .credentials
            .spellings
            .as_ref()
            .is_some_and(|secret| development_contains_secret(body, secret))
        {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "request",
                "request evidence contains credential material",
            )));
        }
        let (sent, state) = prepare()?;
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let attachments = match &handoff.prepared.candidate {
            crate::db::entities::DevelopmentCandidate::Generative(context) => context
                .covered_inputs
                .iter()
                .flat_map(|input| input.attachments.iter())
                .chain(
                    context
                        .history
                        .iter()
                        .flat_map(|turn| turn.attachments.iter()),
                )
                .chain(context.attachments.iter())
                .cloned()
                .collect::<Vec<_>>(),
            crate::db::entities::DevelopmentCandidate::Decision(_) => Vec::new(),
        };
        let result = self
            .write_sized(
                (proof, sent, attachments, cancellation.clone()),
                |(_, sent, _, _)| {
                    sent.bodies.iter().fold(0u64, |size, body| {
                        size.saturating_add(byte_count(body.byte_length()))
                    })
                },
                OperationKind::RecordSentRequest,
                |batch, (proof, sent, attachments, cancellation)| {
                    if cancellation.is_cancelled() {
                        return batch.reject(Violation::InvalidValue(
                            "execution",
                            "execution cancelled before recording the Provider request",
                        ));
                    }
                    batch.record_development_sent_request(&proof, sent, &attachments)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        if result.is_ok() {
            remember(state);
        }
        result
    }

    pub(crate) async fn record_development_partial_usage(
        &self,
        handoff: &DevelopmentHandoff,
        request: entities::RequestNumber,
        usage: StreamUsage,
    ) -> Result<(), DatabaseError> {
        if let Some(secret) = &handoff.prepared.credentials.spellings
            && usage
                .metrics
                .measurements
                .usage
                .raw
                .as_ref()
                .is_some_and(|raw| development_contains_secret(raw, secret))
        {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "usage",
                "usage evidence contains credential material",
            )));
        }
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let checkpoint = handoff
            .usage_checkpoint
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .for_request(request);
        let result = self
            .submit(|reply| {
                Command::custom(
                    (proof, request, usage, checkpoint),
                    reply,
                    |(_, _, usage, _)| stream_usage_bytes(usage),
                    |(proof, request, usage, checkpoint), reply, database, operation, commit| {
                        let mut ids = None;
                        let mut result = run(
                            database,
                            operation,
                            commit,
                            OperationKind::ConsumeTokenUsage,
                            reply,
                            |batch| {
                                let (usage_id, next_checkpoint) = batch
                                    .record_development_partial_usage(
                                        &proof, request, usage, checkpoint,
                                    )?;
                                ids = Some(usage_id);
                                Ok(next_checkpoint)
                            },
                        );
                        if result.committed
                            && let Some(usage_id) = ids
                        {
                            result
                                .observations
                                .push(ObservationChange::Metrics(proof.token.job, usage_id));
                        }
                        result
                    },
                )
            })
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result.map(|next_checkpoint| {
            *handoff
                .usage_checkpoint
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = next_checkpoint.of_request(request);
        })
    }

    pub(crate) async fn record_development_provider_answer(
        &self,
        handoff: &DevelopmentHandoff,
        answer: ProviderAnswer,
        usage: Option<AnswerUsage>,
        remember: impl FnOnce(entities::ContentDigest),
    ) -> Result<(), DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let response: serde_json::Value =
            serde_json::from_slice(&answer.response.bytes).map_err(|_| {
                DatabaseError::Rejected(Violation::InvalidValue(
                    "response",
                    "invalid response JSON",
                ))
            })?;
        if let Some(secret) = &handoff.prepared.credentials.spellings {
            let observation = &answer.stat.observation;
            let failure_has_secret = observation.failure.as_ref().is_some_and(|f| {
                [
                    Some(f.message.as_str()),
                    f.provider_code.as_deref(),
                    f.response_body.as_deref(),
                    f.request_id.as_deref(),
                ]
                .into_iter()
                .flatten()
                .any(|s| secret.found_in(s))
            });
            if development_contains_secret(&response, secret)
                || answer
                    .measurements
                    .usage
                    .raw
                    .as_ref()
                    .is_some_and(|v| development_contains_secret(v, secret))
                || observation
                    .raw_finish_reason
                    .as_deref()
                    .is_some_and(|s| secret.found_in(s))
                || failure_has_secret
            {
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "answer",
                    "answer evidence contains credential material",
                )));
            }
            if usage.as_ref().is_some_and(|usage| {
                usage
                    .metrics()
                    .measurements
                    .usage
                    .raw
                    .as_ref()
                    .is_some_and(|raw| development_contains_secret(raw, secret))
            }) {
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "usage",
                    "usage evidence contains credential material",
                )));
            }
        }
        let request = answer.stat.request;
        let has_usage = usage.is_some();
        let checkpoint = handoff
            .usage_checkpoint
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .for_request(request);
        let response_digest = answer.response.digest();
        let result = self
            .submit(|reply| {
                Command::custom(
                    (proof, answer, usage, checkpoint),
                    reply,
                    |(_, answer, usage, _)| {
                        let base = byte_count(answer.response.byte_length())
                            .saturating_add(json_bytes(answer.measurements.usage.raw.as_ref()));
                        base.saturating_add(usage.as_ref().map_or(0, |usage| match usage {
                            AnswerUsage::Stream(stream) => stream_usage_bytes(stream),
                            AnswerUsage::Decision { metrics, .. } => {
                                json_bytes(metrics.measurements.usage.raw.as_ref())
                            }
                        }))
                    },
                    move |(proof, answer, usage, checkpoint),
                          reply,
                          database,
                          operation,
                          commit| {
                        let stream = matches!(usage, Some(AnswerUsage::Stream(_)));
                        let mut ids = None;
                        let mut result = run(
                            database,
                            operation,
                            commit,
                            OperationKind::RecordProviderAnswer,
                            reply,
                            |batch| {
                                let (metrics, availability, usage_id, next_checkpoint) = batch
                                    .record_development_provider_answer(
                                        &proof, answer, &response, usage, checkpoint,
                                    )?;
                                ids = Some((metrics, availability, usage_id));
                                Ok(next_checkpoint)
                            },
                        );
                        if result.committed
                            && let Some((metrics, availability, usage_id)) = ids
                        {
                            let job = proof.token.job;
                            let usage = usage_id.map(|id| ObservationChange::Metrics(job, id));
                            if stream {
                                result.observations.extend(usage);
                            }
                            result
                                .observations
                                .push(ObservationChange::Metrics(job, metrics));
                            result
                                .observations
                                .push(ObservationChange::Availability(job, availability));
                            if !stream {
                                result.observations.extend(usage);
                            }
                        }
                        result
                    },
                )
            })
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result.map(|next_checkpoint| {
            remember(response_digest);
            if has_usage {
                *handoff
                    .usage_checkpoint
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = next_checkpoint.of_request(request);
            }
        })
    }

    pub(crate) async fn finalize_development_job(
        &self,
        handoff: &DevelopmentHandoff,
        expected_seq: u32,
        finalization: JobFinalization,
    ) -> Result<AppendedOutput, DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        if let Some(secret) = &handoff.prepared.credentials.spellings {
            let result = finalization.result();
            if result
                .summary
                .as_deref()
                .is_some_and(|s| secret.found_in(s))
                || result.code.as_deref().is_some_and(|s| secret.found_in(s))
                || result
                    .value
                    .as_ref()
                    .is_some_and(|v| development_contains_secret(v, secret))
            {
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "outcome",
                    "result contains credential material",
                )));
            }
        }
        let result = self
            .write_sized(
                (proof, expected_seq, finalization),
                |(_, _, finalization)| {
                    let notice = matches!(
                        finalization,
                        JobFinalization::Completed(result)
                            if result.code.as_deref()
                                == Some(entities::AWAITING_TOOL_DECISION)
                    );
                    finalization_bytes(finalization).saturating_add(if notice {
                        1024 * 1024
                    } else {
                        0
                    })
                },
                OperationKind::FinalizeJob,
                |batch, (proof, expected_seq, finalization)| {
                    batch.finalize_development_job(&proof, expected_seq, finalization)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn finalize_speech_job(
        &self,
        handoff: &DevelopmentHandoff,
        bytes: Vec<u8>,
        duration_ms: u64,
        model: String,
    ) -> Result<AppendedOutput, DatabaseError> {
        let (mut guard, DevelopmentWriteProof { token, revision }) =
            self.begin_development_write(handoff)?;
        let expected_seq = handoff.first_output_sequence();
        let attachment = Arc::new(entities::Attachment {
            mime: entities::SpeechParameters::MIME.to_owned(),
            display_name: Some(format!("{}.mp3", handoff.job())),
            content: bytes,
        });
        let model = model.as_str();
        let deadline = Instant::now() + SPEECH_WRITE_GRACE;
        let result = loop {
            let result = self
                .publish_attachment(
                    attachment.clone(),
                    entities::AttachmentOrigin::ModelProduced,
                    |published, submitted| async move {
                        // Keep the staged file pinned while retrying its database publication.
                        loop {
                            let submitted = submitted.clone();
                            let result = self
                                .write_sized(
                                    (
                                        DevelopmentWriteProof { token, revision },
                                        published.clone(),
                                        model.to_owned(),
                                    ),
                                    |(_, _, model)| 4096 + byte_count(model.len()),
                                    OperationKind::FinalizeJob,
                                    move |batch, (proof, published, model)| {
                                        submitted.store(true, Ordering::Release);
                                        batch.finalize_speech_job(
                                            &proof,
                                            expected_seq,
                                            published,
                                            duration_ms,
                                            model,
                                        )
                                    },
                                )
                                .await;
                            match result {
                                Err(ref error) if retry_speech_write(error, deadline).await => {}
                                Err(DatabaseError::OutcomeUnknown { operation, .. })
                                    if matches!(
                                        self.reconcile_operation(operation).await,
                                        Ok(OperationStatus::Committed)
                                    ) =>
                                {
                                    if let Ok(Some(output)) = self.latest_output(token.job).await
                                        && output.seq == i64::from(expected_seq)
                                        && output.kind == entities::OutputKind::Result
                                        && output.code.as_deref()
                                            == Some(entities::SpeechParameters::COMPLETED_CODE)
                                    {
                                        return Ok(AppendedOutput {
                                            output: output.id,
                                            seq: output.seq,
                                        });
                                    }
                                    return result;
                                }
                                result => return result,
                            }
                        }
                    },
                )
                .await;
            if let Err(AttachmentError::Database(error)) = &result
                && retry_speech_write(error, deadline).await
            {
                continue;
            }
            break result;
        };
        guard.known = !matches!(
            result,
            Err(AttachmentError::Database(
                DatabaseError::OutcomeUnknown { .. }
            ))
        );
        drop(guard);
        match result {
            Ok(output) => return Ok(output),
            Err(AttachmentError::NotStored(_)) => {}
            Err(AttachmentError::Database(error))
                if matches!(
                    error.command_outcome(),
                    Some(CommandOutcome::NotAccepted | CommandOutcome::NotCommitted)
                ) => {}
            Err(AttachmentError::Database(error)) => return Err(error),
            Err(
                AttachmentError::NotFound(_)
                | AttachmentError::CleanedUp { .. }
                | AttachmentError::Content { .. },
            ) => {
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "attachment",
                    "unexpected attachment read error during publication",
                )));
            }
        }

        let deadline = Instant::now() + SPEECH_WRITE_GRACE;
        let failure = JobFinalization::Failed(entities::FinalResult {
            summary: Some("The audio was generated but its file could not be stored.".to_owned()),
            code: Some("speech_artifact_store_failed".to_owned()),
            goal_reached: Some(false),
            value: None,
        });
        loop {
            let result = self
                .finalize_development_job(handoff, expected_seq, failure.clone())
                .await;
            match result {
                Err(ref error) if retry_speech_write(error, deadline).await => {}
                result => return result,
            }
        }
    }

    pub(crate) async fn finalize_development_decision(
        &self,
        handoff: &DevelopmentHandoff,
        expected_seq: u32,
        result: entities::DecisionResult,
    ) -> Result<AppendedOutput, DatabaseError> {
        if !matches!(
            &handoff.prepared.candidate,
            crate::db::entities::DevelopmentCandidate::Decision(_)
        ) {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "handoff",
                "Decision handoff required",
            )));
        }
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let value = serde_json::to_value(&result).map_err(|_| {
            DatabaseError::Rejected(Violation::InvalidValue(
                "decision",
                "result cannot be serialized",
            ))
        })?;
        if handoff
            .prepared
            .credentials
            .spellings
            .as_ref()
            .is_some_and(|secret| development_contains_secret(&value, secret))
        {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "decision",
                "result contains credential material",
            )));
        }
        let result = self
            .write_sized(
                (proof, expected_seq, result),
                |(_, _, result)| debug_bytes(result),
                OperationKind::FinalizeJob,
                |batch, (proof, expected_seq, decision)| {
                    batch.finalize_development_decision(&proof, expected_seq, decision)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn finalize_development_failure(
        &self,
        handoff: &DevelopmentHandoff,
        expected_seq: u32,
        finalization: JobFinalization,
        rejection: Option<(
            entities::RequestNumber,
            entities::Timestamp,
            entities::AvailabilityObservation,
        )>,
    ) -> Result<AppendedOutput, DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let token = proof.token;
        if let Some(secret) = &handoff.prepared.credentials.spellings {
            let result = finalization.result();
            let failure = rejection
                .as_ref()
                .and_then(|(_, _, observation)| observation.failure.as_ref());
            if [
                result.summary.as_deref(),
                result.code.as_deref(),
                failure.map(|failure| failure.message.as_str()),
                failure.and_then(|failure| failure.provider_code.as_deref()),
                failure.and_then(|failure| failure.response_body.as_deref()),
                failure.and_then(|failure| failure.request_id.as_deref()),
            ]
            .into_iter()
            .flatten()
            .any(|text| secret.found_in(text))
                || result
                    .value
                    .as_ref()
                    .is_some_and(|value| development_contains_secret(value, secret))
            {
                return Err(DatabaseError::Rejected(Violation::InvalidValue(
                    "outcome",
                    "failure evidence contains credential material",
                )));
            }
        }
        let rejection =
            rejection.map(
                |(request, observed_at, observation)| entities::AvailabilityStat {
                    job: token.job,
                    request,
                    observed_at,
                    observation,
                },
            );
        let result = self
            .write_sized(
                (proof, expected_seq, finalization, rejection),
                |(_, _, finalization, rejection)| {
                    finalization_bytes(finalization).saturating_add(
                        rejection
                            .as_ref()
                            .map_or(0, |stat| debug_bytes(&stat.observation)),
                    )
                },
                OperationKind::FinalizeJob,
                |batch, (proof, expected_seq, finalization, rejection)| {
                    batch.finalize_development_failure(
                        &proof,
                        expected_seq,
                        finalization,
                        rejection,
                    )
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn fail_unstarted_development_reservation(
        &self,
        token: entities::AllocationToken,
        cause: entities::UnstartedCause,
    ) -> Result<AppendedOutput, DatabaseError> {
        self.write_sized(
            (token, cause),
            |(_, cause)| output_bytes(Some(cause.summary()), Some(cause.code()), None),
            OperationKind::FinalizeJob,
            |batch, (token, cause)| batch.fail_unstarted_reservation(token, cause),
        )
        .await
    }

    pub(crate) async fn record_development_uncertain(
        &self,
        handoff: &DevelopmentHandoff,
        cause: entities::UncertaintyReason,
        mut failure: Option<entities::AvailabilityStat>,
    ) -> Result<(), DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        if let Some(secret) = &handoff.prepared.credentials.spellings
            && let Some(observation) = failure.as_ref().map(|stat| &stat.observation)
            && [
                observation.raw_finish_reason.as_deref(),
                observation
                    .failure
                    .as_ref()
                    .map(|failure| failure.message.as_str()),
                observation
                    .failure
                    .as_ref()
                    .and_then(|failure| failure.provider_code.as_deref()),
                observation
                    .failure
                    .as_ref()
                    .and_then(|failure| failure.response_body.as_deref()),
                observation
                    .failure
                    .as_ref()
                    .and_then(|failure| failure.request_id.as_deref()),
            ]
            .into_iter()
            .flatten()
            .any(|text| secret.found_in(text))
        {
            log::warn!(
                "dropping failure evidence for job {} because it contains credential material",
                proof.token().job
            );
            failure = None;
        }
        let result = self
            .write_sized(
                (proof, cause, failure),
                |(_, _, failure)| failure.as_ref().map_or(0, debug_bytes),
                OperationKind::FinalizeJob,
                |batch, (proof, cause, failure)| {
                    batch.record_development_uncertain(&proof, cause, failure)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn development_execution_context(
        &self,
        token: entities::AllocationToken,
        requirements: &'static dyn entities::DevelopmentContextRequirements,
        alternatives: bool,
    ) -> Result<crate::db::entities::DevelopmentCandidate, DatabaseError> {
        self.read(move |database| {
            redb::read_development_execution_context(database, token, requirements, alternatives)
        })
        .await
    }

    pub(crate) async fn apply_development_job_tool(
        &self,
        handoff: &DevelopmentHandoff,
        call: ToolCallRef,
        tool: entities::JobToolCall,
        retain_read_only_result: bool,
        result_limit: usize,
    ) -> Result<redb::JobToolApplied, DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let result = self
            .write_sized(
                (proof, call, tool, retain_read_only_result, result_limit),
                |(_, _, tool, _, _)| {
                    use entities::JobToolCall;
                    let search = match tool {
                        JobToolCall::JobPlan { steps, .. } => steps
                            .iter()
                            .map(|step| {
                                search_index_bytes(&step.objective).saturating_add(64 * 1024)
                            })
                            .sum(),
                        JobToolCall::JobAssign { objective, .. }
                        | JobToolCall::JobDispatch { objective, .. } => {
                            search_index_bytes(objective)
                        }
                        JobToolCall::JobMessage { text, .. }
                        | JobToolCall::JobReportProgress { text }
                        | JobToolCall::JobAnswerChild { text, .. } => search_index_bytes(text),
                        JobToolCall::JobLimits { .. }
                        | JobToolCall::JobAgents { .. }
                        | JobToolCall::JobWorkers { .. }
                        | JobToolCall::JobAskParent { .. }
                        | JobToolCall::JobStop { .. }
                        | JobToolCall::JobClose { .. }
                        | JobToolCall::JobHold { .. }
                        | JobToolCall::JobUnhold { .. }
                        | JobToolCall::JobRetry { .. } => 0,
                    };
                    debug_bytes(tool)
                        .saturating_add(4096)
                        .saturating_add(search)
                        .saturating_add(match tool {
                            JobToolCall::JobAssign { objective, .. }
                            | JobToolCall::JobDispatch { objective, .. }
                                if objective.len() <= 64 * 1024 =>
                            {
                                byte_count(objective.len())
                                    .saturating_mul(6)
                                    .saturating_add(64 * 1024)
                            }
                            JobToolCall::JobMessage { text, .. }
                            | JobToolCall::JobReportProgress { text }
                            | JobToolCall::JobAnswerChild { text, .. }
                                if text.len() <= 64 * 1024 =>
                            {
                                byte_count(text.len())
                                    .saturating_mul(6)
                                    .saturating_add(64 * 1024)
                            }
                            _ => 0,
                        })
                },
                OperationKind::ApplyJobTool,
                |batch, (proof, call, tool, retain, limit)| {
                    batch.apply_job_tool(&proof, call, tool, retain, limit)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    fn begin_development_write<'a>(
        &self,
        handoff: &'a DevelopmentHandoff,
    ) -> Result<(DevelopmentOutputGuard<'a>, DevelopmentWriteProof), DatabaseError> {
        if !Arc::ptr_eq(&self.shared, &handoff.owner) {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "handoff",
                "different database worker",
            )));
        }
        let token = handoff.prepared.candidate.allocation().token;
        if handoff.output_uncertain.load(Ordering::SeqCst)
            || handoff
                .output_busy
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return Err(DatabaseError::Rejected(Violation::InvalidValue(
                "execution",
                "write is pending or requires reconciliation",
            )));
        }
        let guard = DevelopmentOutputGuard {
            handoff,
            known: false,
        };
        let proof = DevelopmentWriteProof {
            token,
            revision: handoff.started.revision,
        };
        Ok((guard, proof))
    }

    pub(crate) fn command_start(
        &self,
        handoff: &DevelopmentHandoff,
        call: ToolCallRef,
    ) -> crate::workspace::process::StartingCall {
        let database = self.clone();
        let proof = DevelopmentWriteProof {
            token: handoff.token(),
            revision: handoff.started.revision,
        };
        let (send, groups) = flume::bounded(1);
        let (reply, committed) = flume::bounded(1);
        ntex::rt::spawn(async move {
            if let Ok(group) = groups.recv_async().await {
                let result = database
                    .write(
                        0,
                        OperationKind::RecordCommandGroup,
                        (proof, call, group),
                        |batch, (proof, call, group)| {
                            batch.record_command_group(&proof, call, group)
                        },
                    )
                    .await;
                if let Err(error) = &result {
                    log::error!("cannot record command group for {call}: {error}");
                }
                let _ = reply.send_async(result.is_ok()).await;
            }
        });
        // Called synchronously only on the dedicated command thread, before reaping.
        crate::workspace::process::begin_call(call, move |group| {
            send.send(group).is_ok() && committed.recv() == Ok(true)
        })
    }

    pub(crate) async fn record_development_tool_decision(
        &self,
        handoff: &DevelopmentHandoff,
        evidence: ToolEvidence,
    ) -> Result<Option<AutomaticToolAnswer>, DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let result = self
            .write_sized(
                (proof, Box::new(evidence)),
                |(_, evidence)| {
                    let identity = byte_count(evidence.tool_call_id.len())
                        .saturating_add(byte_count(evidence.name.len()));
                    match evidence.decision.stored_admission() {
                        None => identity,
                        Some(admission) => identity
                            .saturating_add(byte_count(admission.handler_version.len()))
                            .saturating_add(byte_count(admission.parameters.len()))
                            .saturating_add(byte_count(admission.arguments.len())),
                    }
                },
                OperationKind::RecordToolDecision,
                |batch, (proof, evidence)| {
                    mutations::record_tool_decision(batch, &proof, *evidence)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }

    pub(crate) async fn record_development_tool_outcome(
        &self,
        handoff: &DevelopmentHandoff,
        call: ToolCallRef,
        outcome: ToolOutcome,
    ) -> Result<(), DatabaseError> {
        let (mut guard, proof) = self.begin_development_write(handoff)?;
        let result = self
            .write_sized(
                (proof, call, Box::new(outcome)),
                |(_, _, outcome)| match outcome.as_ref() {
                    ToolOutcome::Completed { result } => byte_count(result.len()),
                    ToolOutcome::NotApplied { message } => byte_count(message.len()),
                    ToolOutcome::Uncertain { message, .. } => text_bytes(message.as_deref()),
                    ToolOutcome::CompletedWithheld { .. }
                    | ToolOutcome::CompletedElided { .. }
                    | ToolOutcome::NotInvoked { .. } => 0,
                },
                OperationKind::RecordToolOutcome,
                |batch, (proof, call, outcome)| {
                    mutations::record_tool_outcome(batch, &proof, call, *outcome)
                },
            )
            .await;
        guard.known = !matches!(result, Err(DatabaseError::OutcomeUnknown { .. }));
        result
    }
}

//! Operator repair: apply captured writes to a workflow whose history diverges from the active code.

use crate::activity::cancel_registry::CancelRegistry;
use crate::cancellation_driver::{ReconstructError, ReconstructedJoinSets, reconstruct_join_sets};
use crate::workflow::replay_db_proxy::{InternalCapturedWrite, apply_writes};
use concepts::{
    ExecutionId, ExecutionMetadata, FunctionFqn, FunctionMetadata, FunctionRegistry, JoinSetId,
    Params,
    component_id::Digest,
    persisted_value::compact_json_sha256,
    prefixed_ulid::{DeploymentId, ExecutionIdDerived},
    storage::{
        AppendRequest, CapturedDbWrite, CreateRequest, DbConnection, DbErrorRead, DbErrorWrite,
        DbPool, ExecutionLog, ExecutionRequest, HistoryEvent, HistoryEventScheduleAt,
        JoinSetRequest, PendingState, PersistedParams, StubRetVal, StubRetValHash, Version,
    },
};
use db_common::{JoinSetOpenTrackerError, JoinSetResponseId};
use jiff::Timestamp;
use std::collections::{HashMap, HashSet};

#[derive(Debug, thiserror::Error)]
pub enum RepairError {
    #[error("no writes supplied")]
    NoWrites,
    #[error("version mismatch: expected {expected}")]
    VersionMismatch { expected: Version },
    #[error("execution is {0}")]
    IllegalState(&'static str),
    #[error("invalid write at index {index}: {reason}")]
    InvalidWrite { index: usize, reason: String },
    #[error("return value does not match the return type of `{0}`")]
    ReturnTypeMismatch(FunctionFqn),
    #[error("cannot finish with unawaited join set members: {}", format_members(.0))]
    Unawaited(Vec<JoinSetResponseId>),
    #[error(transparent)]
    OpenTracker(#[from] JoinSetOpenTrackerError),
    #[error(transparent)]
    DbError(#[from] DbErrorWrite),
}

fn format_members(members: &[JoinSetResponseId]) -> String {
    members
        .iter()
        .map(|member| match member {
            JoinSetResponseId::ChildExecutionId(id) => id.to_string(),
            JoinSetResponseId::DelayId(id) => id.to_string(),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

impl From<DbErrorRead> for RepairError {
    fn from(err: DbErrorRead) -> Self {
        Self::DbError(DbErrorWrite::from(err))
    }
}

impl From<ReconstructError> for RepairError {
    fn from(err: ReconstructError) -> Self {
        match err {
            ReconstructError::Read(err) => Self::from(err),
            ReconstructError::OpenTracker(err) => Self::OpenTracker(err),
        }
    }
}

pub(crate) struct RepairEnv<'a> {
    pub(crate) db_pool: &'a dyn DbPool,
    pub(crate) cancel_registry: &'a CancelRegistry,
    pub(crate) fn_registry: &'a dyn FunctionRegistry,
    /// Exports of the active workflow, used to type check `AppendFinished`.
    pub(crate) exports: &'a [FunctionMetadata],
    pub(crate) deployment_id: DeploymentId,
    pub(crate) now: Timestamp,
}

/// Apply operator-supplied writes, in the shape produced by replay, to `execution_id`.
///
/// Every write is validated before any is applied: writes must target this execution
/// (or a stub child of it), follow its version, carry only history events, and create
/// exactly the executions their events request. Components are resolved from the
/// registry. Return values must match their function's return type, and `AppendFinished`
/// is accepted only when every child and delay has been awaited, so no child outlives
/// the repaired workflow. Timestamps and backtraces in the supplied writes are ignored.
pub(crate) async fn repair(
    env: RepairEnv<'_>,
    execution_id: ExecutionId,
    writes: Vec<CapturedDbWrite>,
) -> Result<(), RepairError> {
    if writes.is_empty() {
        return Err(RepairError::NoWrites);
    }
    let conn = env.db_pool.connection().await.map_err(DbErrorWrite::from)?;
    let log = conn.get(&execution_id).await?;
    match &log.pending_state {
        PendingState::Finished(_) => return Err(RepairError::IllegalState("finished")),
        PendingState::Cancelling(_) => return Err(RepairError::IllegalState("cancelling")),
        _ => {}
    }
    let mut checker = Checker {
        env: &env,
        conn: conn.as_ref(),
        log: &log,
        execution_id: &execution_id,
        next_version: log.next_version.clone(),
        history: Vec::new(),
        stub_responses: HashMap::new(),
    };
    let last = writes.len() - 1;
    let mut validated = Vec::with_capacity(writes.len());
    for (index, write) in writes.into_iter().enumerate() {
        let write = checker.check(index, index == last, write).await?;
        validated.push(InternalCapturedWrite::new(write));
    }
    apply_writes(
        conn.as_ref(),
        env.cancel_registry,
        None,
        validated,
        log.next_version.clone(),
    )
    .await?;
    Ok(())
}

/// An execution that a history event requests, to be matched with a `CreateRequest`.
enum ExpectedCreate {
    Child {
        execution_id: ExecutionIdDerived,
        join_set_id: JoinSetId,
        ffqn: FunctionFqn,
        params_hash: Digest,
    },
    Scheduled {
        execution_id: ExecutionId,
        schedule_at: HistoryEventScheduleAt,
        params_hash: Option<Digest>,
    },
}

impl ExpectedCreate {
    fn execution_id(&self) -> ExecutionId {
        match self {
            ExpectedCreate::Child { execution_id, .. } => {
                ExecutionId::Derived(execution_id.clone())
            }
            ExpectedCreate::Scheduled { execution_id, .. } => execution_id.clone(),
        }
    }
}

struct Checker<'a> {
    env: &'a RepairEnv<'a>,
    conn: &'a dyn DbConnection,
    log: &'a ExecutionLog,
    execution_id: &'a ExecutionId,
    next_version: Version,
    /// History events appended by the writes checked so far.
    history: Vec<HistoryEvent>,
    /// Stub responses written by the writes checked so far.
    stub_responses: HashMap<ExecutionIdDerived, StubRetValHash>,
}

impl Checker<'_> {
    async fn check(
        &mut self,
        index: usize,
        is_last: bool,
        write: CapturedDbWrite,
    ) -> Result<CapturedDbWrite, RepairError> {
        let invalid = |reason: &str| RepairError::InvalidWrite {
            index,
            reason: reason.to_string(),
        };
        let now = self.env.now;
        match write {
            CapturedDbWrite::Append {
                execution_id,
                version,
                req,
                backtraces: _,
            } => {
                let mut batch = vec![req];
                let expected = self
                    .check_batch(index, &execution_id, &version, &mut batch)
                    .await?;
                if !expected.is_empty() {
                    return Err(invalid(
                        "events requesting an execution must use `append_batch_create_new_execution`",
                    ));
                }
                Ok(CapturedDbWrite::Append {
                    execution_id,
                    version,
                    req: batch.pop().expect("batch has one event"),
                    backtraces: Vec::new(),
                })
            }
            CapturedDbWrite::AppendBatch {
                current_time: _,
                mut batch,
                execution_id,
                version,
                backtraces: _,
            } => {
                let expected = self
                    .check_batch(index, &execution_id, &version, &mut batch)
                    .await?;
                if !expected.is_empty() {
                    return Err(invalid(
                        "events requesting an execution must use `append_batch_create_new_execution`",
                    ));
                }
                Ok(CapturedDbWrite::AppendBatch {
                    current_time: now,
                    batch,
                    execution_id,
                    version,
                    backtraces: Vec::new(),
                })
            }
            CapturedDbWrite::AppendBatchWithDelayResponse {
                current_time: _,
                mut batch,
                execution_id,
                version,
                join_set_id,
                delay_id,
                backtraces: _,
            } => {
                let requests_delay = batch.iter().any(|req| {
                    matches!(&req.event, ExecutionRequest::HistoryEvent {
                        event: HistoryEvent::JoinSetRequest {
                            join_set_id: found_join_set_id,
                            request: JoinSetRequest::DelayRequest { delay_id: found_delay_id, .. },
                        },
                    } if *found_join_set_id == join_set_id && *found_delay_id == delay_id)
                });
                if !requests_delay {
                    return Err(invalid(
                        "the delay response must answer a delay requested in the same batch",
                    ));
                }
                let expected = self
                    .check_batch(index, &execution_id, &version, &mut batch)
                    .await?;
                if !expected.is_empty() {
                    return Err(invalid(
                        "events requesting an execution must use `append_batch_create_new_execution`",
                    ));
                }
                Ok(CapturedDbWrite::AppendBatchWithDelayResponse {
                    current_time: now,
                    batch,
                    execution_id,
                    version,
                    join_set_id,
                    delay_id,
                    backtraces: Vec::new(),
                })
            }
            CapturedDbWrite::AppendBatchCreateNewExecution {
                current_time: _,
                mut batch,
                execution_id,
                version,
                child_req,
                backtraces: _,
            } => {
                let expected = self
                    .check_batch(index, &execution_id, &version, &mut batch)
                    .await?;
                let child_req = self.check_creates(index, &expected, child_req)?;
                Ok(CapturedDbWrite::AppendBatchCreateNewExecution {
                    current_time: now,
                    batch,
                    execution_id,
                    version,
                    child_req,
                    backtraces: Vec::new(),
                })
            }
            CapturedDbWrite::AppendStubResponse {
                mut events,
                mut response,
                current_time: _,
                backtraces: _,
            } => {
                let ExecutionId::Derived(stub_id) = &events.execution_id else {
                    return Err(invalid("stub execution must be a child of this execution"));
                };
                let (parent_id, join_set_id) = stub_id.split_to_parts();
                if parent_id != *self.execution_id
                    || response.parent_execution_id != *self.execution_id
                    || response.join_set_id != join_set_id
                    || response.child_execution_id != *stub_id
                {
                    return Err(invalid("stub execution must be a child of this execution"));
                }
                let [
                    AppendRequest {
                        event: ExecutionRequest::Finished { retval, .. },
                        created_at,
                    },
                ] = events.batch.as_mut_slice()
                else {
                    return Err(invalid(
                        "stub response must contain exactly one `Finished` event",
                    ));
                };
                if *retval != response.result {
                    return Err(invalid("stub `Finished` must match the response"));
                }
                // Stubs have no execution log except the `Created` event.
                if events.version != Version::new(1) || response.finished_version != Version::new(1)
                {
                    return Err(invalid("stub `Finished` must be at version 1"));
                }
                *created_at = now;
                let Some(stub_ffqn) = self.requested_child_ffqn(stub_id) else {
                    return Err(invalid(
                        "stub execution was not requested by this execution",
                    ));
                };
                let conforms = self
                    .env
                    .fn_registry
                    .get_by_exported_function(&stub_ffqn)
                    .is_some_and(|(metadata, _)| {
                        response.result.conforms_to(&metadata.return_type)
                    });
                if !conforms {
                    return Err(RepairError::ReturnTypeMismatch(stub_ffqn));
                }
                self.stub_responses.insert(
                    stub_id.clone(),
                    StubRetVal::Typed(response.result.clone()).hash(),
                );
                response.created_at = now;
                Ok(CapturedDbWrite::AppendStubResponse {
                    events,
                    response,
                    current_time: now,
                    backtraces: Vec::new(),
                })
            }
            CapturedDbWrite::AppendFinished {
                execution_id,
                version,
                current_time: _,
                retval,
                parent,
            } => {
                if !is_last {
                    return Err(invalid("`append_finished` must be the last write"));
                }
                self.check_target(index, &execution_id, &version)?;
                if parent != self.log.parent() {
                    return Err(invalid("parent does not match the execution"));
                }
                let ffqn = self.log.ffqn();
                let conforms = self
                    .env
                    .exports
                    .iter()
                    .find(|metadata| metadata.ffqn == *ffqn)
                    .is_some_and(|metadata| retval.conforms_to(&metadata.return_type));
                if !conforms {
                    return Err(RepairError::ReturnTypeMismatch(ffqn.clone()));
                }
                let unawaited = unawaited_members(self.conn, self.log, &self.history).await?;
                if !unawaited.is_empty() {
                    return Err(RepairError::Unawaited(unawaited));
                }
                Ok(CapturedDbWrite::AppendFinished {
                    execution_id,
                    version,
                    current_time: now,
                    retval,
                    parent,
                })
            }
        }
    }

    fn check_target(
        &self,
        index: usize,
        execution_id: &ExecutionId,
        version: &Version,
    ) -> Result<(), RepairError> {
        if execution_id != self.execution_id {
            return Err(RepairError::InvalidWrite {
                index,
                reason: "write targets another execution".to_string(),
            });
        }
        if *version == self.next_version {
            Ok(())
        } else if self.next_version == self.log.next_version {
            Err(RepairError::VersionMismatch {
                expected: self.log.next_version.clone(),
            })
        } else {
            Err(RepairError::InvalidWrite {
                index,
                reason: format!("version must be {}", self.next_version),
            })
        }
    }

    /// Check a batch appended to this execution, returning the executions its events request.
    async fn check_batch(
        &mut self,
        index: usize,
        execution_id: &ExecutionId,
        version: &Version,
        batch: &mut [AppendRequest],
    ) -> Result<Vec<ExpectedCreate>, RepairError> {
        let invalid = |reason: &str| RepairError::InvalidWrite {
            index,
            reason: reason.to_string(),
        };
        self.check_target(index, execution_id, version)?;
        if batch.is_empty() {
            return Err(invalid("batch must not be empty"));
        }
        let mut expected = Vec::new();
        for req in batch.iter_mut() {
            req.created_at = self.env.now;
            let ExecutionRequest::HistoryEvent { event } = &req.event else {
                return Err(invalid(
                    "only history events can be appended, finish with `append_finished`",
                ));
            };
            match event {
                HistoryEvent::JoinSetRequest {
                    join_set_id,
                    request:
                        JoinSetRequest::ChildExecutionRequest {
                            child_execution_id,
                            target_ffqn,
                            params,
                            params_hash,
                            result: Ok(()),
                        },
                } => {
                    let PersistedParams::Inline(params) = params else {
                        return Err(invalid("a requested child must have inline params"));
                    };
                    let hash = compact_json_sha256(params);
                    if params_hash
                        .as_ref()
                        .is_some_and(|params_hash| *params_hash != hash)
                    {
                        return Err(invalid("child params do not match `params_hash`"));
                    }
                    expected.push(ExpectedCreate::Child {
                        execution_id: child_execution_id.clone(),
                        join_set_id: join_set_id.clone(),
                        ffqn: target_ffqn.clone(),
                        params_hash: hash,
                    });
                }
                HistoryEvent::Schedule {
                    execution_id,
                    schedule_at,
                    params_hash,
                    result: Ok(()),
                } => expected.push(ExpectedCreate::Scheduled {
                    execution_id: execution_id.clone(),
                    schedule_at: *schedule_at,
                    params_hash: params_hash.clone(),
                }),
                HistoryEvent::Stub {
                    target_execution_id,
                    retval_hash,
                    result: Ok(()),
                } => {
                    if target_execution_id.split_to_parts().0 != *self.execution_id {
                        return Err(invalid("stub execution must be a child of this execution"));
                    }
                    if self.stub_retval_hash(target_execution_id).await.as_ref()
                        != Some(retval_hash)
                    {
                        return Err(invalid(
                            "stub event requires a matching stub response, written earlier or by `append_stub_response`",
                        ));
                    }
                }
                _ => {}
            }
            self.history.push(event.clone());
        }
        let count = u32::try_from(batch.len()).expect("batch fits in u32");
        self.next_version = Version::new(self.next_version.0 + count);
        Ok(expected)
    }

    /// Match `child_req` one to one with `expected`, rebuilding each from the registry.
    fn check_creates(
        &self,
        index: usize,
        expected: &[ExpectedCreate],
        child_req: Vec<CreateRequest>,
    ) -> Result<Vec<CreateRequest>, RepairError> {
        let invalid = |reason: String| RepairError::InvalidWrite { index, reason };
        if expected.len() != child_req.len() {
            return Err(invalid(
                "`child_requests` must create exactly the executions requested by the events"
                    .to_string(),
            ));
        }
        let mut seen = HashSet::new();
        child_req
            .into_iter()
            .map(|req| {
                let Some(expected) = expected
                    .iter()
                    .find(|expected| expected.execution_id() == req.execution_id)
                else {
                    return Err(invalid(format!(
                        "`{}` is not requested by the events",
                        req.execution_id
                    )));
                };
                if !seen.insert(req.execution_id.clone()) {
                    return Err(invalid(format!("`{}` is created twice", req.execution_id)));
                }
                let (parent, scheduled_by, scheduled_at) = match expected {
                    ExpectedCreate::Child {
                        join_set_id,
                        ffqn,
                        params_hash,
                        ..
                    } => {
                        if req.ffqn != *ffqn || compact_json_sha256(&req.params) != *params_hash {
                            return Err(invalid(format!(
                                "`{}` must match the child request",
                                req.execution_id
                            )));
                        }
                        (
                            Some((self.execution_id.clone(), join_set_id.clone())),
                            None,
                            self.env.now,
                        )
                    }
                    ExpectedCreate::Scheduled {
                        schedule_at,
                        params_hash,
                        ..
                    } => {
                        if params_hash
                            .as_ref()
                            .is_some_and(|hash| *hash != compact_json_sha256(&req.params))
                        {
                            return Err(invalid(format!(
                                "`{}` must match the schedule request",
                                req.execution_id
                            )));
                        }
                        let scheduled_at = schedule_at
                            .as_date_time(self.env.now)
                            .map_err(|err| invalid(err.to_string()))?;
                        (None, Some(self.execution_id.clone()), scheduled_at)
                    }
                };
                let Some((metadata, component_id)) =
                    self.env.fn_registry.get_by_exported_function(&req.ffqn)
                else {
                    return Err(invalid(format!("function `{}` not found", req.ffqn)));
                };
                typecheck_params(&req.params, &metadata)
                    .map_err(|reason| invalid(format!("`{}` params: {reason}", req.ffqn)))?;
                Ok(CreateRequest {
                    created_at: self.env.now,
                    execution_id: req.execution_id,
                    ffqn: req.ffqn,
                    params: req.params,
                    parent,
                    scheduled_at,
                    component_id,
                    deployment_id: self.env.deployment_id,
                    metadata: ExecutionMetadata::empty(),
                    scheduled_by,
                    paused: req.paused,
                    max_persisted_value_size_bytes: self.log.max_persisted_value_size_bytes(),
                })
            })
            .collect()
    }

    fn requested_child_ffqn(&self, child_id: &ExecutionIdDerived) -> Option<FunctionFqn> {
        self.log
            .event_history()
            .map(|(event, _version)| event)
            .chain(self.history.iter().cloned())
            .find_map(|event| match event {
                HistoryEvent::JoinSetRequest {
                    request:
                        JoinSetRequest::ChildExecutionRequest {
                            child_execution_id,
                            target_ffqn,
                            result: Ok(()),
                            ..
                        },
                    ..
                } if child_execution_id == *child_id => Some(target_ffqn),
                _ => None,
            })
    }

    /// Hash of the stub's return value, written by an earlier write or already in the database.
    async fn stub_retval_hash(&self, stub_id: &ExecutionIdDerived) -> Option<StubRetValHash> {
        if let Some(hash) = self.stub_responses.get(stub_id) {
            return Some(hash.clone());
        }
        let log = self
            .conn
            .get(&ExecutionId::Derived(stub_id.clone()))
            .await
            .ok()?;
        log.as_finished_result()
            .map(|retval| StubRetVal::Typed(retval).hash())
    }
}

fn typecheck_params(params: &Params, metadata: &FunctionMetadata) -> Result<(), String> {
    let serde_json::Value::Array(values) =
        serde_json::to_value(params).map_err(|err| err.to_string())?
    else {
        return Err("params must be an array".to_string());
    };
    Params::from_json_values(
        values.into(),
        metadata
            .parameter_types
            .0
            .iter()
            .map(|param| &param.type_wrapper),
    )
    .map(|_| ())
    .map_err(|err| err.to_string())
}

/// Children and delays that are either not awaited, or closed without a response.
async fn unawaited_members(
    conn: &dyn DbConnection,
    log: &ExecutionLog,
    history: &[HistoryEvent],
) -> Result<Vec<JoinSetResponseId>, RepairError> {
    let ReconstructedJoinSets { tracker, responses } =
        reconstruct_join_sets(conn, log, history).await?;
    let mut unawaited: Vec<JoinSetResponseId> = tracker
        .open_join_sets()
        .values()
        .flat_map(|members| members.keys().cloned())
        .collect();
    // A closing `JoinNext` drops its whole join set, so check responses separately.
    let responded: HashSet<JoinSetResponseId> = responses.into_iter().collect();
    let requested = log
        .event_history()
        .map(|(event, _version)| event)
        .chain(history.iter().cloned())
        .filter_map(|event| match event {
            HistoryEvent::JoinSetRequest {
                request:
                    JoinSetRequest::ChildExecutionRequest {
                        child_execution_id,
                        result: Ok(()),
                        ..
                    },
                ..
            } => Some(JoinSetResponseId::ChildExecutionId(child_execution_id)),
            HistoryEvent::JoinSetRequest {
                request: JoinSetRequest::DelayRequest { delay_id, .. },
                ..
            } => Some(JoinSetResponseId::DelayId(delay_id)),
            _ => None,
        });
    for member in requested {
        if !responded.contains(&member) && !unawaited.contains(&member) {
            unawaited.push(member);
        }
    }
    Ok(unawaited)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing_fn_registry::fn_registry_dummy;
    use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;
    use concepts::storage::{
        AppendEventsToExecution, AppendResponseToExecution, Created, DbPoolCloseable,
    };
    use concepts::time::ClockFn;
    use concepts::{
        ComponentId, JoinSetKind, ParameterTypes, RETURN_TYPE_DUMMY,
        SUPPORTED_RETURN_VALUE_OK_EMPTY, StrVariant, SupportedFunctionReturnValue,
    };
    use db_tests::{CANCELLABLE_FFQN, Database};
    use test_utils::sim_clock::SimClock;
    use val_json::{type_wrapper::TypeWrapper, wast_val::WastVal, wast_val::WastValWithType};

    fn history(event: HistoryEvent, now: Timestamp) -> AppendRequest {
        AppendRequest {
            created_at: now,
            event: ExecutionRequest::HistoryEvent { event },
        }
    }

    fn child_request(join_set_id: &JoinSetId, child_id: &ExecutionIdDerived) -> HistoryEvent {
        HistoryEvent::JoinSetRequest {
            join_set_id: join_set_id.clone(),
            request: JoinSetRequest::ChildExecutionRequest {
                child_execution_id: child_id.clone(),
                target_ffqn: CANCELLABLE_FFQN,
                params: PersistedParams::Inline(Params::empty()),
                params_hash: None,
                result: Ok(()),
            },
        }
    }

    fn closing(join_set_id: &JoinSetId, now: Timestamp) -> HistoryEvent {
        HistoryEvent::JoinNext {
            join_set_id: join_set_id.clone(),
            run_expires_at: now,
            requested_ffqn: None,
            closing: true,
        }
    }

    /// Components, parents and timestamps of created children come from the server, a
    /// stub response must precede its `Stub` event, nothing is applied when any write is
    /// invalid, and the parent may finish only after every child responded.
    #[tokio::test]
    async fn repair_creates_children_and_rejects_unawaited_or_wrong_type() {
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let conn = db_pool.connection().await.unwrap();
        let now = sim_clock.now();
        let cancel_registry = CancelRegistry::new();
        let fn_registry = fn_registry_dummy(&[CANCELLABLE_FFQN]);
        let exports = [FunctionMetadata {
            ffqn: CANCELLABLE_FFQN,
            parameter_types: ParameterTypes(Vec::new()),
            return_type: RETURN_TYPE_DUMMY,
            extension: None,
            submittable: true,
        }];
        // Fields the server must override.
        let create = |execution_id: ExecutionId| CreateRequest {
            created_at: Timestamp::UNIX_EPOCH,
            execution_id,
            ffqn: CANCELLABLE_FFQN,
            params: Params::empty(),
            parent: None,
            metadata: ExecutionMetadata::empty(),
            scheduled_at: Timestamp::UNIX_EPOCH,
            component_id: ComponentId::dummy_workflow(),
            deployment_id: DEPLOYMENT_ID_DUMMY,
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: u64::MAX,
        };
        let parent_id = ExecutionId::generate();
        conn.create(create(parent_id.clone())).await.unwrap();
        let join_set_id = JoinSetId::new(JoinSetKind::OneOff, StrVariant::empty()).unwrap();
        let child_id = parent_id.next_level(&join_set_id);
        let stub_join_set_id =
            JoinSetId::new(JoinSetKind::Named, StrVariant::Static("stub")).unwrap();
        let stub_id = parent_id.next_level(&stub_join_set_id);
        let next_version = |execution_id: ExecutionId| {
            let conn = &conn;
            async move { conn.get(&execution_id).await.unwrap().next_version }
        };
        let repair_writes = |execution_id: ExecutionId, writes: Vec<CapturedDbWrite>| {
            let env = RepairEnv {
                db_pool: db_pool.as_ref(),
                cancel_registry: &cancel_registry,
                fn_registry: fn_registry.as_ref(),
                exports: &exports,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                now,
            };
            repair(env, execution_id, writes)
        };
        let batch = |version: Version, batch: Vec<HistoryEvent>| CapturedDbWrite::AppendBatch {
            current_time: now,
            batch: batch.into_iter().map(|event| history(event, now)).collect(),
            execution_id: parent_id.clone(),
            version,
            backtraces: Vec::new(),
        };
        let create_children =
            |version: Version, batch: Vec<HistoryEvent>, child_req: Vec<CreateRequest>| {
                CapturedDbWrite::AppendBatchCreateNewExecution {
                    current_time: now,
                    batch: batch.into_iter().map(|event| history(event, now)).collect(),
                    execution_id: parent_id.clone(),
                    version,
                    child_req,
                    backtraces: Vec::new(),
                }
            };
        let finish = |execution_id: ExecutionId,
                      version: Version,
                      retval: SupportedFunctionReturnValue,
                      parent: Option<(ExecutionId, JoinSetId)>| {
            CapturedDbWrite::AppendFinished {
                execution_id,
                version,
                current_time: now,
                retval,
                parent,
            }
        };

        // Requesting a child.
        let version = next_version(parent_id.clone()).await;
        let request_child = vec![
            HistoryEvent::JoinSetCreate {
                join_set_id: join_set_id.clone(),
            },
            child_request(&join_set_id, &child_id),
        ];
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![batch(version.clone(), request_child.clone())]
            )
            .await,
            Err(RepairError::InvalidWrite { index: 0, .. })
        );
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![create_children(
                    version.clone(),
                    request_child.clone(),
                    Vec::new()
                )]
            )
            .await,
            Err(RepairError::InvalidWrite { index: 0, .. })
        );
        repair_writes(
            parent_id.clone(),
            vec![create_children(
                version,
                request_child,
                vec![create(ExecutionId::Derived(child_id.clone()))],
            )],
        )
        .await
        .unwrap();
        let child_log = conn
            .get(&ExecutionId::Derived(child_id.clone()))
            .await
            .unwrap();
        assert_eq!(
            Some((parent_id.clone(), join_set_id.clone())),
            child_log.parent()
        );
        assert_matches::assert_matches!(
            &child_log.events[0].event,
            ExecutionRequest::Created(Created { component_id, .. })
                if *component_id == ComponentId::dummy_activity()
        );

        // Stubbing a child: the response is written before the `Stub` event.
        let version = next_version(parent_id.clone()).await;
        let stub_response =
            |retval: SupportedFunctionReturnValue| CapturedDbWrite::AppendStubResponse {
                events: AppendEventsToExecution {
                    execution_id: ExecutionId::Derived(stub_id.clone()),
                    version: Version::new(1),
                    batch: vec![AppendRequest {
                        created_at: now,
                        event: ExecutionRequest::Finished {
                            retval: retval.clone(),
                            http_client_traces: None,
                            http_response: None,
                        },
                    }],
                },
                response: AppendResponseToExecution {
                    parent_execution_id: parent_id.clone(),
                    created_at: now,
                    join_set_id: stub_join_set_id.clone(),
                    child_execution_id: stub_id.clone(),
                    finished_version: Version::new(1),
                    result: retval,
                },
                current_time: now,
                backtraces: Vec::new(),
            };
        let request_stub = create_children(
            version.clone(),
            vec![
                HistoryEvent::JoinSetCreate {
                    join_set_id: stub_join_set_id.clone(),
                },
                child_request(&stub_join_set_id, &stub_id),
            ],
            vec![create(ExecutionId::Derived(stub_id.clone()))],
        );
        let stub_event = |version: Version| {
            batch(
                version,
                vec![HistoryEvent::Stub {
                    target_execution_id: stub_id.clone(),
                    retval_hash: StubRetVal::Typed(SUPPORTED_RETURN_VALUE_OK_EMPTY).hash(),
                    result: Ok(()),
                }],
            )
        };
        let after_stub_request = Version::new(version.0 + 2);
        let wrong_type = SupportedFunctionReturnValue::Ok(Some(WastValWithType {
            r#type: TypeWrapper::U32,
            value: WastVal::U32(1),
        }));
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![request_stub.clone(), stub_response(wrong_type.clone())]
            )
            .await,
            Err(RepairError::ReturnTypeMismatch(_))
        );
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![request_stub.clone(), stub_event(after_stub_request.clone())]
            )
            .await,
            Err(RepairError::InvalidWrite { index: 1, .. })
        );
        assert_eq!(
            version,
            next_version(parent_id.clone()).await,
            "nothing applied"
        );
        repair_writes(
            parent_id.clone(),
            vec![
                request_stub,
                stub_response(SUPPORTED_RETURN_VALUE_OK_EMPTY),
                stub_event(after_stub_request),
            ],
        )
        .await
        .unwrap();

        // Finishing the parent.
        let version = next_version(parent_id.clone()).await;
        let close_all = |version: Version| {
            batch(
                version,
                vec![closing(&join_set_id, now), closing(&stub_join_set_id, now)],
            )
        };
        let after_close = Version::new(version.0 + 2);
        let unawaited = vec![JoinSetResponseId::ChildExecutionId(child_id.clone())];
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![finish(parent_id.clone(), version.clone(), wrong_type, None)]
            )
            .await,
            Err(RepairError::ReturnTypeMismatch(_))
        );
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![finish(parent_id.clone(), version.clone(), SUPPORTED_RETURN_VALUE_OK_EMPTY, None)]
            )
            .await,
            Err(RepairError::Unawaited(members)) if members.contains(&unawaited[0])
        );
        // Closing the join set does not finish the still running child.
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![
                    close_all(version.clone()),
                    finish(parent_id.clone(), after_close.clone(), SUPPORTED_RETURN_VALUE_OK_EMPTY, None),
                ]
            )
            .await,
            Err(RepairError::Unawaited(members)) if members == unawaited
        );

        // Finishing the child responds to the parent.
        let child = ExecutionId::Derived(child_id.clone());
        repair_writes(
            child.clone(),
            vec![finish(
                child.clone(),
                next_version(child).await,
                SUPPORTED_RETURN_VALUE_OK_EMPTY,
                Some((parent_id.clone(), join_set_id.clone())),
            )],
        )
        .await
        .unwrap();
        assert_matches::assert_matches!(
            repair_writes(parent_id.clone(), vec![close_all(Version::new(0))]).await,
            Err(RepairError::VersionMismatch { .. })
        );
        repair_writes(
            parent_id.clone(),
            vec![
                close_all(version.clone()),
                finish(
                    parent_id.clone(),
                    after_close,
                    SUPPORTED_RETURN_VALUE_OK_EMPTY,
                    None,
                ),
            ],
        )
        .await
        .unwrap();
        assert_matches::assert_matches!(
            conn.get(&parent_id).await.unwrap().pending_state,
            PendingState::Finished(_)
        );
        assert_matches::assert_matches!(
            repair_writes(
                parent_id.clone(),
                vec![finish(
                    parent_id.clone(),
                    version,
                    SUPPORTED_RETURN_VALUE_OK_EMPTY,
                    None
                )]
            )
            .await,
            Err(RepairError::IllegalState("finished"))
        );
        drop(conn);
        db_close.close().await;
    }
}

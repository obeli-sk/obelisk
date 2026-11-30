//! A workflow database proxy for replay that captures all write operations in memory
//! instead of persisting them. This allows `replay_internal` to collect the operations
//! that the workflow would produce next.

use super::caching_db_connection::{CacheableDbEvent, WorkflowDbConnection};
use crate::{
    activity::cancel_registry::CancelRegistry,
    workflow::{event_history::UpsertStubOrReplayInterrupt, replay_advance::is_closing_join_next},
};
use async_trait::async_trait;
use concepts::storage::DbErrorStubResponse;
use concepts::{
    ComponentId, ExecutionId, JoinSetId,
    prefixed_ulid::{DelayId, ExecutionIdDerived},
    storage::{
        self, AppendEventsToExecution, AppendRequest, AppendResponseToExecution, BacktraceInfo,
        CapturedDbWrite, CreateRequest, Created, DbConnection, DbErrorRead, DbErrorWrite,
        DbErrorWriteNonRetriable, ExecutionRequest, LogInfoAppendRow, ResponseCursor,
        ResponseSubscriptionEnd, ResponseWithCursor, SubscribeToResponsesError, Version,
    },
};
use db_common::{JoinSetCancellable, JoinSetCloseCancellations};
use jiff::Timestamp;
use std::pin::Pin;
use std::{any::Any, future::Future};
use tokio::sync::mpsc;
use tracing::warn;

#[derive(Debug, Clone)]
pub(crate) struct InternalCapturedWrite {
    pub(crate) write: CapturedDbWrite,
    cancellations: Option<JoinSetCloseCancellations>,
    pub(crate) logs: Vec<LogInfoAppendRow>,
}

impl InternalCapturedWrite {
    /// A write without logs; `cancellations` are applied before it.
    pub(crate) fn new(
        write: CapturedDbWrite,
        cancellations: Option<JoinSetCloseCancellations>,
    ) -> Self {
        Self {
            write,
            cancellations,
            logs: Vec::new(),
        }
    }
}

#[cfg(test)]
impl InternalCapturedWrite {
    pub(crate) fn new_for_test(write: CapturedDbWrite, logs: Vec<LogInfoAppendRow>) -> Self {
        Self {
            write,
            cancellations: None,
            logs,
        }
    }
}

#[derive(Debug, Default)]
struct ReplayEventCollector {
    preview: Vec<InternalCapturedWrite>,
    backtraces: Vec<BacktraceInfo>,
    // Logs emitted during replay belong to the next captured write, which
    // corresponds to the next user-code step that would be persisted.
    pending_logs: Vec<LogInfoAppendRow>,
}

impl ReplayEventCollector {
    fn into_parts(self) -> (Vec<InternalCapturedWrite>, Vec<BacktraceInfo>) {
        if !self.pending_logs.is_empty() {
            let pending_messages: Vec<_> = self
                .pending_logs
                .iter()
                .map(|row| format!("{:?}", row.log_entry))
                .collect();
            warn!(
                pending_logs = self.pending_logs.len(),
                ?pending_messages,
                "Replay finished with pending application logs that were not attached to a captured write"
            );
        }
        debug_assert!(
            self.pending_logs.is_empty(),
            "replay must not finish with unattached application logs: {:?}",
            self.pending_logs
        );
        (self.preview, self.backtraces)
    }

    fn push_write(&mut self, write: CapturedDbWrite) {
        self.preview.push(InternalCapturedWrite {
            write,
            cancellations: None,
            logs: std::mem::take(&mut self.pending_logs),
        });
    }

    fn push_write_with_cancellations(
        &mut self,
        write: CapturedDbWrite,
        cancellations: Option<JoinSetCloseCancellations>,
    ) {
        self.preview.push(InternalCapturedWrite {
            write,
            cancellations,
            logs: std::mem::take(&mut self.pending_logs),
        });
    }

    fn push_log(&mut self, row: LogInfoAppendRow) {
        self.pending_logs.push(row);
    }

    fn push_backtrace(&mut self, backtrace: BacktraceInfo) {
        self.backtraces.push(backtrace);
    }
}

pub(crate) async fn apply_writes(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    log_forwarder_sender: Option<&mpsc::Sender<LogInfoAppendRow>>,
    actual: Vec<InternalCapturedWrite>,
    old_version: Version,
) -> Result<Version, DbErrorWrite> {
    let mut version = old_version; // In case `actual` is empty, just return the old version.
    for write in &actual {
        if let Some(v) = apply_captured_write(write, conn, cancel_registry).await? {
            version = v;
        }
        if let Some(log_forwarder_sender) = log_forwarder_sender {
            for row in &write.logs {
                if let Err(err) = log_forwarder_sender.try_send(row.clone()) {
                    warn!("Dropping captured workflow log message: {err:?}");
                }
            }
        }
    }
    Ok(version)
}

pub(crate) fn bump_versions_for_execution(
    actual: &mut [InternalCapturedWrite],
    target_execution_id: &ExecutionId,
) {
    for write in actual {
        match &mut write.write {
            CapturedDbWrite::Append {
                execution_id,
                version,
                ..
            }
            | CapturedDbWrite::AppendBatch {
                execution_id,
                version,
                ..
            }
            | CapturedDbWrite::AppendBatchWithDelayResponse {
                execution_id,
                version,
                ..
            }
            | CapturedDbWrite::AppendBatchCreateNewExecution {
                execution_id,
                version,
                ..
            }
            | CapturedDbWrite::AppendFinished {
                execution_id,
                version,
                ..
            } => {
                if execution_id == target_execution_id {
                    *version = version.increment();
                }
            }
            CapturedDbWrite::AppendStubResponse {
                events, response, ..
            } => {
                if events.execution_id == *target_execution_id {
                    events.version = events.version.increment();
                    response.finished_version = response.finished_version.increment();
                }
            }
        }
    }
}

async fn apply_captured_write(
    write: &InternalCapturedWrite,
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
) -> Result<Option<Version>, DbErrorWrite> {
    if let Some(cancellations) = &write.cancellations {
        for cancellable in cancellations.iterate_in_cancellation_order() {
            match cancellable {
                JoinSetCancellable::Activity(execution_id) => {
                    cancel_registry
                        .request_activity_cancellation(
                            conn,
                            &ExecutionId::Derived(execution_id.clone()),
                            cancellations.cancelled_at,
                        )
                        .await?;
                }
                JoinSetCancellable::Stub(stub_execution_id) => {
                    storage::cancel_stub_execution_ignoring_conflict(
                        conn,
                        stub_execution_id.clone(),
                        cancellations.cancelled_at,
                    )
                    .await?;
                }
                JoinSetCancellable::Delay(delay_id) => {
                    storage::cancel_delay(conn, delay_id.clone(), cancellations.cancelled_at)
                        .await?;
                }
            }
        }
        // Append lifecycle change requesting `cancelled` for cancellable child workflows.
        // The `CancellationDriver` drives their close and their response wakes our JoinNext wait.
        for child_id in cancellations.cancellable_child_workflow_ids() {
            conn.append_cancel_workflow_requested_with_retries(
                &ExecutionId::Derived(child_id.clone()),
                cancellations.cancelled_at,
            )
            .await?;
        }
    }

    match write.write.clone() {
        CapturedDbWrite::Append {
            execution_id,
            version,
            req,
            backtraces,
        } => {
            let result = conn.append(execution_id, version, req).await?;
            if !backtraces.is_empty() {
                conn.append_backtrace_batch(backtraces).await?;
            }
            Ok(Some(result))
        }
        CapturedDbWrite::AppendBatch {
            current_time,
            batch,
            execution_id,
            version,
            backtraces,
        } => {
            let result = conn
                .append_batch(current_time, batch, execution_id, version)
                .await?;
            if !backtraces.is_empty() {
                conn.append_backtrace_batch(backtraces).await?;
            }
            Ok(Some(result))
        }
        CapturedDbWrite::AppendBatchWithDelayResponse {
            current_time,
            batch,
            execution_id,
            version,
            join_set_id,
            delay_id,
            backtraces,
        } => {
            let result = conn
                .append_batch_with_delay_response(
                    current_time,
                    batch,
                    execution_id,
                    version,
                    join_set_id,
                    delay_id,
                )
                .await?;
            if !backtraces.is_empty() {
                conn.append_backtrace_batch(backtraces).await?;
            }
            Ok(Some(result))
        }
        CapturedDbWrite::AppendBatchCreateNewExecution {
            current_time,
            batch,
            execution_id,
            version,
            child_req,
            backtraces,
        } => conn
            .append_batch_create_new_execution(
                current_time,
                batch,
                execution_id,
                version,
                child_req,
                backtraces,
            )
            .await
            .map(Some),
        CapturedDbWrite::AppendStubResponse {
            events,
            response,
            current_time,
            backtraces: _,
        } => {
            let mut batch = events.batch;
            let req = batch.pop().expect("stub batch must have exactly one item");
            debug_assert!(batch.is_empty(), "stub batch must have exactly one item");
            let ExecutionId::Derived(derived_id) = events.execution_id else {
                panic!("stub execution_id must be derived");
            };
            conn.upsert_stub_response(derived_id, events.version, req, response, current_time)
                .await
                .map_err(|err| match err {
                    DbErrorStubResponse::StubConflict => {
                        DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict)
                    }
                    DbErrorStubResponse::Write(db_err) => db_err,
                })?;
            Ok(None)
        }
        CapturedDbWrite::AppendFinished {
            execution_id,
            version,
            current_time,
            retval,
            parent,
        } => {
            if let Some((parent_execution_id, parent_join_set)) = parent {
                let ExecutionId::Derived(child_execution_id) = execution_id.clone() else {
                    panic!("AppendFinished with parent must have a derived execution_id")
                };
                let events = AppendEventsToExecution {
                    execution_id,
                    version: version.clone(),
                    batch: vec![AppendRequest {
                        created_at: current_time,
                        event: ExecutionRequest::Finished {
                            retval: retval.clone(),
                            http_client_traces: None,
                            http_response: None,
                        },
                    }],
                };
                let response = AppendResponseToExecution {
                    parent_execution_id,
                    created_at: current_time,
                    join_set_id: parent_join_set,
                    child_execution_id,
                    finished_version: version,
                    result: retval,
                };
                conn.append_batch_respond_to_parent(events, response, current_time)
                    .await
                    .map(Some)
            } else {
                conn.append(
                    execution_id,
                    version,
                    AppendRequest {
                        created_at: current_time,
                        event: ExecutionRequest::Finished {
                            retval,
                            http_client_traces: None,
                            http_response: None,
                        },
                    },
                )
                .await
                .map(Some)
            }
        }
    }
}

/// A `WorkflowDbConnection` that captures write operations instead of persisting them.
/// Read operations are delegated to the real database connection.
pub(crate) struct ReplayWorkflowDbConnection {
    execution_id: ExecutionId,
    collector: ReplayEventCollector,
    real_connection: Box<dyn DbConnection>,
    parent: Option<(ExecutionId, JoinSetId)>,
}

impl ReplayWorkflowDbConnection {
    pub(crate) fn new(
        execution_id: ExecutionId,
        real_connection: Box<dyn DbConnection>,
        parent: Option<(ExecutionId, JoinSetId)>,
    ) -> Self {
        Self {
            execution_id,
            collector: ReplayEventCollector::default(),
            real_connection,
            parent,
        }
    }
    pub(crate) fn into_parts(
        self,
    ) -> (
        Vec<InternalCapturedWrite>,
        Vec<BacktraceInfo>,
        Box<dyn DbConnection>,
    ) {
        let (writes, backtraces) = self.collector.into_parts();
        (writes, backtraces, self.real_connection)
    }

    /// Push a captured write.
    pub(crate) fn push_write(&mut self, write: CapturedDbWrite) {
        self.collector.push_write(write);
    }

    pub(crate) fn push_log(&mut self, row: LogInfoAppendRow) {
        self.collector.push_log(row);
    }

    pub(crate) fn push_backtrace(&mut self, backtrace: BacktraceInfo) {
        self.collector.push_backtrace(backtrace);
    }

    pub(crate) fn execution_id(&self) -> &ExecutionId {
        &self.execution_id
    }

    pub(crate) fn parent(&self) -> Option<(ExecutionId, JoinSetId)> {
        self.parent.clone()
    }
}

fn make_backtrace(
    execution_id: &ExecutionId,
    component_id: &ComponentId,
    version: &Version,
    next_version: &Version,
    wasm_backtrace: Option<storage::WasmBacktrace>,
) -> Vec<BacktraceInfo> {
    wasm_backtrace
        .map(|wasm_backtrace| BacktraceInfo {
            execution_id: execution_id.clone(),
            component_id: component_id.clone(),
            version_min_including: version.clone(),
            version_max_excluding: next_version.clone(),
            wasm_backtrace,
        })
        .into_iter()
        .collect()
}

fn next_version(curr_version: &Version, batch_size: usize) -> Version {
    Version::new(
        curr_version.0
            + u32::try_from(batch_size).expect("batch size is always just a couple of items"),
    )
}

/// Extract the `AppendRequest` and `Version` from a `CacheableDbEvent`, collecting
/// the history event and recording the appropriate `CapturedDbWrite`.
fn cacheable_event_parts(
    event: CacheableDbEvent,
) -> (
    AppendRequest,
    Version,
    Option<CreateRequest>,
    Option<BacktraceInfo>,
) {
    match event {
        CacheableDbEvent::SubmitChildExecution {
            request,
            version,
            child_req,
            backtrace,
        }
        | CacheableDbEvent::Schedule {
            request,
            version,
            child_req,
            backtrace,
        } => (request, version, Some(child_req), backtrace),
        CacheableDbEvent::SubmitChildExecutionError {
            request,
            version,
            backtrace,
        }
        | CacheableDbEvent::ScheduleError {
            request,
            version,
            backtrace,
        }
        | CacheableDbEvent::JoinSetCreate {
            request,
            version,
            backtrace,
        }
        | CacheableDbEvent::Persist {
            request,
            version,
            backtrace,
        }
        | CacheableDbEvent::SubmitDelay {
            request,
            version,
            backtrace,
        }
        | CacheableDbEvent::JoinNextTry {
            request,
            version,
            backtrace,
        } => (request, version, None, backtrace),
    }
}

impl ReplayWorkflowDbConnection {
    async fn get_schedule_create_request(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<(Timestamp, Created), DbErrorRead> {
        if let Some(request) =
            self.collector
                .preview
                .iter()
                .rev()
                .find_map(|captured| match &captured.write {
                    CapturedDbWrite::AppendBatchCreateNewExecution { child_req, .. } => child_req
                        .iter()
                        .find(|req| &req.execution_id == execution_id)
                        .cloned(),
                    _ => None,
                })
        {
            return Ok((request.created_at, Created::from(request)));
        }
        let event = self
            .real_connection
            .get_execution_event(execution_id, &Version::new(0))
            .await?;
        let ExecutionRequest::Created(created) = event.event else {
            unreachable!("first event must be Created")
        };
        Ok((event.created_at, created))
    }
}

#[async_trait]
impl WorkflowDbConnection for ReplayWorkflowDbConnection {
    fn as_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn execution_id(&self) -> &ExecutionId {
        &self.execution_id
    }

    fn try_defer_application_log(&mut self, row: LogInfoAppendRow) -> bool {
        self.push_log(row);
        true
    }

    async fn append_backtrace(&mut self, backtrace: BacktraceInfo) -> Result<(), DbErrorWrite> {
        self.push_backtrace(backtrace);
        Ok(())
    }

    async fn append_schedule(
        &mut self,
        mut request: AppendRequest,
        version: Version,
        mut child_req: CreateRequest,
        backtrace: Option<BacktraceInfo>,
    ) -> Result<Result<(), storage::ScheduleRequestError>, DbErrorWrite> {
        let schedule_at = match &request.event {
            storage::ExecutionRequest::HistoryEvent {
                event: storage::HistoryEvent::Schedule { schedule_at, .. },
            } => *schedule_at,
            _ => unreachable!("expected schedule event"),
        };
        child_req.normalize_schedule_timestamps(schedule_at)?;
        let (result, child_req) = if !child_req.execution_id.is_top_level() {
            (
                Err(storage::ScheduleRequestError::ExecutionIdMustBeTopLevel),
                None,
            )
        } else {
            match self
                .get_schedule_create_request(&child_req.execution_id)
                .await
            {
                Ok((created_at, existing)) => {
                    let result = if storage::schedule_matches(
                        &existing,
                        created_at,
                        &child_req,
                        schedule_at,
                    ) {
                        Ok(())
                    } else {
                        Err(storage::ScheduleRequestError::Conflict)
                    };
                    (result, None)
                }
                Err(DbErrorRead::NotFound) => (Ok(()), Some(child_req)),
                Err(err) => return Err(err.into()),
            }
        };
        if let storage::ExecutionRequest::HistoryEvent {
            event:
                storage::HistoryEvent::Schedule {
                    result: stored_result,
                    ..
                },
        } = &mut request.event
        {
            stored_result.clone_from(&result);
        }
        let called_at = request.created_at;
        let event = match child_req {
            Some(child_req) => CacheableDbEvent::Schedule {
                request,
                version,
                child_req,
                backtrace,
            },
            None => CacheableDbEvent::ScheduleError {
                request,
                version,
                backtrace,
            },
        };
        self.append_non_blocking(event, called_at).await?;
        Ok(result)
    }

    async fn append_non_blocking(
        &mut self,
        non_blocking_event: CacheableDbEvent,
        _called_at: Timestamp,
    ) -> Result<(), DbErrorWrite> {
        let (request, version, child_req, backtrace) = cacheable_event_parts(non_blocking_event);
        assert!(
            !is_closing_join_next(&request),
            "closing join next is not appended using `append_non_blocking`"
        );

        if let Some(child_req) = child_req {
            self.collector
                .push_write(CapturedDbWrite::AppendBatchCreateNewExecution {
                    current_time: _called_at,
                    batch: vec![request],
                    execution_id: self.execution_id.clone(),
                    version: version.clone(),
                    child_req: vec![child_req],
                    backtraces: backtrace.into_iter().collect(),
                });
        } else {
            self.collector.push_write(CapturedDbWrite::Append {
                execution_id: self.execution_id.clone(),
                version: version.clone(),
                req: request,
                backtraces: backtrace.into_iter().collect(),
            });
        }
        Ok(())
    }

    async fn append_blocking(
        &mut self,
        version: Version,
        execution_id: ExecutionId,
        req: AppendRequest,
        wasm_backtrace: Option<storage::WasmBacktrace>,
        component_id: &ComponentId,
    ) -> Result<(), DbErrorWrite> {
        assert_eq!(self.execution_id, execution_id);
        let next_version = Version::new(version.0 + 1);
        let backtraces = make_backtrace(
            &execution_id,
            component_id,
            &version,
            &next_version,
            wasm_backtrace,
        );
        self.collector.push_write(CapturedDbWrite::Append {
            execution_id,
            version: version.clone(),
            req,
            backtraces,
        });
        Ok(())
    }

    async fn append_join_set_close(
        &mut self,
        version: Version,
        _cancel_registry: &CancelRegistry,
        execution_id: ExecutionId,
        req: AppendRequest,
        cancellations: Option<JoinSetCloseCancellations>,
        wasm_backtrace: Option<storage::WasmBacktrace>,
        component_id: &ComponentId,
    ) -> Result<(), DbErrorWrite> {
        assert_eq!(self.execution_id, execution_id);
        assert!(
            is_closing_join_next(&req),
            "append_join_set_close must append JoinNext(closing=true)"
        );
        // only CachingDbConnection can assert the flush outcome as here `flush_non_blocking_event_cache` is stateless.
        let next_version = Version::new(version.0 + 1);
        let backtraces = make_backtrace(
            &execution_id,
            component_id,
            &version,
            &next_version,
            wasm_backtrace,
        );

        self.collector.push_write_with_cancellations(
            CapturedDbWrite::Append {
                execution_id,
                version: version.clone(),
                req,
                backtraces,
            },
            cancellations,
        );
        Ok(())
    }

    async fn append_batch(
        &mut self,
        version: Version,
        current_time: Timestamp,
        batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        wasm_backtrace: Option<storage::WasmBacktrace>,
        component_id: &ComponentId,
    ) -> Result<(), DbErrorWrite> {
        assert_eq!(self.execution_id, execution_id);
        let next = next_version(&version, batch.len());
        for request in &batch {
            assert!(
                !is_closing_join_next(request),
                "closing join next is not appended using `append_batch`"
            );
        }
        let backtraces =
            make_backtrace(&execution_id, component_id, &version, &next, wasm_backtrace);
        self.collector.push_write(CapturedDbWrite::AppendBatch {
            current_time,
            batch,
            execution_id,
            version,
            backtraces,
        });
        Ok(())
    }

    async fn append_batch_with_delay_response(
        &mut self,
        version: Version,
        current_time: Timestamp,
        batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        join_set_id: JoinSetId,
        delay_id: DelayId,
        wasm_backtrace: Option<storage::WasmBacktrace>,
        component_id: &ComponentId,
    ) -> Result<(), DbErrorWrite> {
        assert_eq!(self.execution_id, execution_id);
        let next = next_version(&version, batch.len());
        for request in &batch {
            assert!(
                !is_closing_join_next(request),
                "closing join next is not appended using `append_batch_with_delay_response`"
            );
        }
        let backtraces =
            make_backtrace(&execution_id, component_id, &version, &next, wasm_backtrace);
        self.collector
            .push_write(CapturedDbWrite::AppendBatchWithDelayResponse {
                current_time,
                batch,
                execution_id,
                version,
                join_set_id,
                delay_id,
                backtraces,
            });
        Ok(())
    }

    async fn append_batch_create_new_execution(
        &mut self,
        version: Version,
        current_time: Timestamp,
        batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        child_req: Vec<CreateRequest>,
        wasm_backtrace: Option<storage::WasmBacktrace>,
        component_id: &ComponentId,
    ) -> Result<(), DbErrorWrite> {
        assert_eq!(self.execution_id, execution_id);
        let next = next_version(&version, batch.len());
        for request in &batch {
            assert!(
                !is_closing_join_next(request),
                "closing join next is not appended using `append_batch_create_new_execution`"
            );
        }
        let backtraces =
            make_backtrace(&execution_id, component_id, &version, &next, wasm_backtrace);
        self.collector
            .push_write(CapturedDbWrite::AppendBatchCreateNewExecution {
                current_time,
                batch,
                execution_id,
                version,
                child_req,
                backtraces,
            });
        Ok(())
    }

    async fn upsert_stub_response(
        &mut self,
        execution_id: ExecutionIdDerived,
        version: Version,
        req: AppendRequest,
        response: AppendResponseToExecution,
        current_time: Timestamp,
        stub_backtrace: Option<BacktraceInfo>,
    ) -> Result<(), UpsertStubOrReplayInterrupt> {
        let execution_id = ExecutionId::Derived(execution_id);
        // Query the database first.
        let stub_finished_version = Version::new(1); // Stub activities have no execution log except Created event.
        if let Ok(found_stub) = self
            .real_connection
            .get_execution_event(&execution_id, &stub_finished_version)
            .await
        {
            match found_stub.event {
                ExecutionRequest::Finished { retval, .. } if retval == response.result => {
                    // Same value already written — idempotent success.
                    return Ok(());
                }
                ExecutionRequest::Finished { .. } => {
                    // Different value — conflict.
                    return Err(UpsertStubOrReplayInterrupt::StubConflict);
                }
                _ => {
                    // This must not be a stub execution.
                    return Err(UpsertStubOrReplayInterrupt::DbError(
                        DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict),
                    ));
                }
            }
        }

        self.collector
            .push_write(CapturedDbWrite::AppendStubResponse {
                events: AppendEventsToExecution {
                    execution_id,
                    version,
                    batch: vec![req],
                },
                response,
                current_time,
                // Display-only; the caller keys it to the parent's stub-event version, not `version` (the child's).
                backtraces: stub_backtrace.into_iter().collect(),
            });
        // no idea about the response
        Err(UpsertStubOrReplayInterrupt::ReplayInterrupt)
    }

    // Replay assumes it is the only writer to its own and its children's exec log so it can read uncomitted `CreateRequest` from memory.
    async fn get_stub_create_request(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Created, DbErrorRead> {
        if let Some(create_req) =
            self.collector
                .preview
                .iter()
                .rev()
                .find_map(|captured| match &captured.write {
                    CapturedDbWrite::AppendBatchCreateNewExecution { child_req, .. } => child_req
                        .iter()
                        .find(|create_req| &create_req.execution_id == execution_id)
                        .cloned(),
                    _ => None,
                })
        {
            return Ok(Created::from(create_req));
        }
        self.real_connection.get_create_request(execution_id).await
    }

    async fn subscribe_to_next_responses(
        &self,
        _execution_id: &ExecutionId,
        _last_response: ResponseCursor,
        _subscription_end_fut: Pin<Box<dyn Future<Output = ResponseSubscriptionEnd> + Send>>,
    ) -> Result<Vec<ResponseWithCursor>, SubscribeToResponsesError> {
        // During replay, there are no new responses to subscribe to.
        Err(SubscribeToResponsesError::SubscriptionEnded(
            ResponseSubscriptionEnd::LockDeadlineReached,
        ))
    }

    async fn flush_non_blocking_event_cache(
        &mut self,
        _current_time: Timestamp,
    ) -> Result<(), DbErrorWrite> {
        // noop
        Ok(())
    }

    fn captured_writes_collected(&self) -> Option<usize> {
        Some(self.collector.preview.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow::caching_db_connection::{CachingBuffer, CachingDbConnection};
    use crate::workflow::workflow_worker::JoinNextBlockingStrategy;
    use concepts::{ComponentType, FunctionFqn, Params};
    use db_common::{JoinSetMember, JoinSetResponseId};
    use rstest::rstest;

    #[tokio::test]
    async fn schedule_with_id_replay_captures_one_creation_and_conflicts() {
        use concepts::storage::{
            DbPoolCloseable, HistoryEvent, HistoryEventScheduleAt, ScheduleRequestError,
        };
        use std::time::Duration;
        let (_guard, pool, close) = db_tests::Database::Sqlite.set_up().await;
        let conn = pool.connection().await.unwrap();
        let created_at = Timestamp::UNIX_EPOCH + Duration::from_nanos(123_456_789);
        let request = |id| CreateRequest {
            created_at,
            execution_id: id,
            ffqn: FunctionFqn::new_static("test:schedule/activity", "run"),
            params: Params::empty(),
            parent: None,
            scheduled_at: created_at,
            component_id: ComponentId::dummy_activity(),
            deployment_id: concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY,
            metadata: concepts::ExecutionMetadata::empty(),
            scheduled_by: None,
            paused: true,
            max_persisted_value_size_bytes: u64::MAX,
        };
        let parent = ExecutionId::generate();
        let mut version = conn.create(request(parent.clone())).await.unwrap();
        let first_version = version.clone();
        let child_id = ExecutionId::generate();
        let mut replay = ReplayWorkflowDbConnection::new(parent.clone(), conn, None);
        for (offset, expected) in [
            (0, Ok(())),
            (1, Ok(())),
            (2, Err(ScheduleRequestError::Conflict)),
        ] {
            let mut child = request(child_id.clone());
            child.created_at += Duration::from_secs(offset);
            let schedule_at =
                HistoryEventScheduleAt::In(Duration::from_secs(if offset == 2 { 61 } else { 60 }));
            let event = AppendRequest {
                created_at: child.created_at,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::Schedule {
                        execution_id: child_id.clone(),
                        schedule_at,
                        params_hash: Some(concepts::persisted_value::compact_json_sha256(
                            &child.params,
                        )),
                        result: Ok(()),
                    },
                },
            };
            assert_eq!(
                replay
                    .append_schedule(event, version.clone(), child, None)
                    .await
                    .unwrap(),
                expected
            );
            version = version.increment();
        }
        let (writes, _, conn) = replay.into_parts();
        assert_eq!(writes.len(), 3);
        assert_eq!(writes.iter().filter(|write| matches!(&write.write, CapturedDbWrite::AppendBatchCreateNewExecution { child_req, .. } if !child_req.is_empty())).count(), 1);
        assert!(matches!(
            conn.get(&child_id).await,
            Err(DbErrorRead::NotFound)
        ));
        apply_writes(
            conn.as_ref(),
            &CancelRegistry::new(),
            None,
            writes,
            first_version,
        )
        .await
        .unwrap();
        let mut replay = ReplayWorkflowDbConnection::new(parent, conn, None);
        let child = request(child_id.clone());
        let event = AppendRequest {
            created_at,
            event: ExecutionRequest::HistoryEvent {
                event: HistoryEvent::Schedule {
                    execution_id: child_id,
                    schedule_at: HistoryEventScheduleAt::In(Duration::from_secs(60)),
                    params_hash: Some(concepts::persisted_value::compact_json_sha256(
                        &child.params,
                    )),
                    result: Ok(()),
                },
            },
        };
        assert_eq!(
            replay
                .append_schedule(event, version, child, None)
                .await
                .unwrap(),
            Ok(())
        );
        let (writes, _, conn) = replay.into_parts();
        assert!(matches!(&writes[0].write, CapturedDbWrite::Append { .. }));
        drop(conn);
        close.close().await;
    }

    enum ConnectionMode {
        Caching,
        Replay,
    }

    #[rstest]
    #[case::caching(ConnectionMode::Caching)]
    #[case::replay(ConnectionMode::Replay)]
    #[tokio::test]
    async fn get_stub_create_request_reads_from_captured_writes(#[case] mode: ConnectionMode) {
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let real_connection = db_pool.connection().await.unwrap();
        let parent_execution_id = ExecutionId::from_parts(0, 0);
        let child_execution_id = ExecutionId::from_parts(0, 1);
        let created_at = Timestamp::UNIX_EPOCH;
        let parent_version = real_connection
            .create(CreateRequest {
                created_at,
                execution_id: parent_execution_id.clone(),
                ffqn: FunctionFqn::new_static(
                    "testing:integration/workflow-call-stub",
                    "call-stub",
                ),
                params: Params::from_json_values_test(vec![serde_json::json!(123_u64)]),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: ComponentId::dummy_workflow(),
                deployment_id: concepts::prefixed_ulid::DeploymentId::generate(),
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        let create_request = CreateRequest {
            created_at,
            execution_id: child_execution_id.clone(),
            ffqn: FunctionFqn::new_static("testing:integration/stubs", "my-stub"),
            params: Params::from_json_values_test(vec![serde_json::json!(123_u64)]),
            parent: Some((
                parent_execution_id.clone(),
                concepts::JoinSetId::new(
                    concepts::JoinSetKind::Generated,
                    concepts::StrVariant::Static("1"),
                )
                .unwrap(),
            )),
            metadata: concepts::ExecutionMetadata::empty(),
            scheduled_at: created_at,
            component_id: ComponentId::dummy_activity(),
            deployment_id: concepts::prefixed_ulid::DeploymentId::generate(),
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: u64::MAX,
        };
        let mut connection: Box<dyn WorkflowDbConnection> = match mode {
            ConnectionMode::Caching => Box::new(CachingDbConnection::new(
                real_connection,
                parent_execution_id.clone(),
                CachingBuffer::new(JoinNextBlockingStrategy::Await {
                    non_blocking_event_batching: 100,
                    subscription_interruption: None,
                }),
            )),
            ConnectionMode::Replay => Box::new(ReplayWorkflowDbConnection::new(
                parent_execution_id.clone(),
                real_connection,
                None, // test helper, no parent
            )),
        };
        connection
            .append_batch_create_new_execution(
                parent_version,
                created_at,
                vec![AppendRequest {
                    created_at,
                    event: concepts::storage::ExecutionRequest::HistoryEvent {
                        event: concepts::storage::HistoryEvent::Persist {
                            value: Some(vec![1]),
                            value_hash: None,
                            kind: concepts::storage::PersistKind::ExecutionId,
                        },
                    },
                }],
                parent_execution_id,
                vec![create_request.clone()],
                None,
                &ComponentId::dummy_activity(),
            )
            .await
            .unwrap();

        let found = connection
            .get_stub_create_request(&child_execution_id)
            .await
            .unwrap();

        assert_eq!(found, Created::from(create_request));
    }

    /// `append_join_set_close` must signal a cancellable child workflow the same way
    /// whether the write lands directly (`CachingDbConnection`) or is captured during
    /// replay and applied afterwards (`ReplayWorkflowDbConnection`). Regression test for
    /// a bug where the replay path silently dropped the signal.
    #[rstest]
    #[case::caching(ConnectionMode::Caching)]
    #[case::replay(ConnectionMode::Replay)]
    #[tokio::test]
    async fn join_set_close_signals_cancellable_child_workflow_in_both_modes(
        #[case] mode: ConnectionMode,
    ) {
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let query_conn = db_pool.connection().await.unwrap();
        let created_at = Timestamp::UNIX_EPOCH;
        let cancel_registry = CancelRegistry::new();

        let parent_execution_id = ExecutionId::from_parts(0, 0);
        let join_set_id = concepts::JoinSetId::new(
            concepts::JoinSetKind::Named,
            concepts::StrVariant::from("js"),
        )
        .unwrap();
        let child_execution_id = parent_execution_id.next_level(&join_set_id);
        let cancellable_ffqn =
            FunctionFqn::new_static("testing:integration/workflow", "child-cancellable");

        let parent_version = query_conn
            .create(CreateRequest {
                created_at,
                execution_id: parent_execution_id.clone(),
                ffqn: FunctionFqn::new_static("testing:integration/workflow", "parent"),
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: ComponentId::dummy_workflow(),
                deployment_id: concepts::prefixed_ulid::DeploymentId::generate(),
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        query_conn
            .create(CreateRequest {
                created_at,
                execution_id: ExecutionId::Derived(child_execution_id.clone()),
                ffqn: cancellable_ffqn.clone(),
                params: Params::empty(),
                parent: Some((parent_execution_id.clone(), join_set_id.clone())),
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: ComponentId::dummy_workflow(),
                deployment_id: concepts::prefixed_ulid::DeploymentId::generate(),
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let cancellations = JoinSetCloseCancellations::classify(
            std::iter::once((
                JoinSetResponseId::ChildExecutionId(child_execution_id.clone()),
                JoinSetMember::Child {
                    component_type: ComponentType::Workflow,
                    target_ffqn: cancellable_ffqn,
                },
            )),
            created_at,
        )
        .expect("one cancellable child makes this non-empty");
        let closing_join_next = AppendRequest {
            created_at,
            event: ExecutionRequest::HistoryEvent {
                event: concepts::storage::HistoryEvent::JoinNext {
                    join_set_id: join_set_id.clone(),
                    run_expires_at: created_at,
                    requested_ffqn: None,
                    closing: true,
                },
            },
        };

        let op_conn = db_pool.connection().await.unwrap();
        let mut connection: Box<dyn WorkflowDbConnection> = match mode {
            ConnectionMode::Caching => Box::new(CachingDbConnection::new(
                op_conn,
                parent_execution_id.clone(),
                None,
            )),
            ConnectionMode::Replay => Box::new(ReplayWorkflowDbConnection::new(
                parent_execution_id.clone(),
                op_conn,
                None,
            )),
        };
        connection
            .append_join_set_close(
                parent_version.clone(),
                &cancel_registry,
                parent_execution_id.clone(),
                closing_join_next,
                Some(cancellations),
                None,
                &ComponentId::dummy_workflow(),
            )
            .await
            .unwrap();
        if matches!(mode, ConnectionMode::Replay) {
            let connection = connection
                .as_any()
                .downcast::<ReplayWorkflowDbConnection>()
                .unwrap();
            let (writes, _backtraces, real_connection) = connection.into_parts();
            apply_writes(
                real_connection.as_ref(),
                &cancel_registry,
                None,
                writes,
                parent_version,
            )
            .await
            .unwrap();
        }

        let child_log = query_conn
            .get(&ExecutionId::Derived(child_execution_id))
            .await
            .unwrap();
        assert_matches::assert_matches!(
            child_log.events.last().unwrap().event,
            ExecutionRequest::CancellationRequested,
            "join-set close must signal the cancellable child the same way in both modes"
        );
    }
}

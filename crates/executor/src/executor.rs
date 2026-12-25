use crate::worker::{
    ExecutionYieldReason, RunFinished, Worker, WorkerContext, WorkerError, WorkerResult,
    WorkerResultOk,
};
use assert_matches::assert_matches;
use concepts::prefixed_ulid::{DeploymentId, RunId};
use concepts::storage::{
    AppendEventsToExecution, AppendRequest, AppendResponseToExecution, DbConnection, DbErrorWrite,
    DbErrorWriteNonRetriable, DbExecutor, DbPool, ExecutionLog, LockedExecution, Unlocked,
};
use concepts::time::{ClockFn, Sleep};
use concepts::{
    ComponentId, ComponentRetryConfig, ComponentType, FunctionMetadata, StrVariant,
    SupportedFunctionReturnValue,
};
use concepts::{ExecutionFailureKind, JoinSetId};
use concepts::{ExecutionId, FunctionFqn, prefixed_ulid::ExecutorId};
use concepts::{
    FinishedExecutionFailure,
    storage::{ExecutionRequest, Version, http_client_trace::HttpClientTrace},
};
use jiff::Timestamp;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;
use tracing::{Instrument, Level, Span, debug, error, info, info_span, instrument, trace, warn};

#[derive(Debug, Clone)]
pub struct ExecConfig {
    pub lock_expiry: Duration,
    pub tick_sleep: Duration,
    pub batch_size: u32,
    pub component_id: ComponentId,
    pub task_limiter_cell: Option<Arc<tokio::sync::Semaphore>>,
    pub executor_id: ExecutorId,
    pub retry_config: ComponentRetryConfig,
    pub locking_strategy: LockingStrategy,
}

pub struct ExecTask {
    worker: Arc<dyn Worker>,
    pub config: ExecConfig,
    clock_fn: Box<dyn ClockFn>, // Used for obtaining current time when the execution finishes.
    db_pool: Arc<dyn DbPool>,
    locking_strategy_holder: LockingStrategyHolder,
    worker_count_tx: tokio::sync::watch::Sender<usize>,
    execution_interrupt_watcher: tokio::sync::watch::Receiver<bool>,
}

#[derive(derive_more::Debug, Default)]
pub struct ExecutionProgress {
    #[debug(skip)]
    #[allow(dead_code)]
    executions: Vec<(ExecutionId, JoinHandle<()>)>,
}

impl ExecutionProgress {
    #[cfg(feature = "test")]
    pub async fn wait_for_tasks(self) -> Vec<ExecutionId> {
        let mut vec = Vec::new();
        for (exe, join_handle) in self.executions {
            vec.push(exe);
            join_handle.await.unwrap();
        }
        vec
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerType {
    Activity,
    Workflow,
}

#[derive(derive_more::Debug)]
pub struct ExecutorTaskHandle {
    // Signals close() -> event loop to shut down
    #[debug(skip)]
    is_closing: Arc<AtomicBool>,
    #[debug(skip)]
    join_handle: JoinHandle<()>,
    component_id: ComponentId,
    pending_execution_filter: concepts::storage::PendingExecutionFilter,
    executor_id: ExecutorId,
    deployment_id: DeploymentId,
    // Signals close() -> workers to shut down
    execution_interrupt_sender: tokio::sync::watch::Sender<bool>,
    /// Tracks the number of worker tasks currently in-flight.
    worker_count_rx: tokio::sync::watch::Receiver<usize>,
}

pub struct WorkerTasksHandle {
    component_id: ComponentId,
    executor_id: ExecutorId,
    deployment_id: DeploymentId,
    // Signals close() -> workers to shut down
    execution_interrupt_sender: tokio::sync::watch::Sender<bool>,
    /// Tracks the number of worker tasks currently in-flight.
    worker_count_rx: tokio::sync::watch::Receiver<usize>,
}

impl ExecutorTaskHandle {
    #[must_use]
    pub fn pending_execution_filter(&self) -> &concepts::storage::PendingExecutionFilter {
        &self.pending_execution_filter
    }

    /// Shut down the executor task, return worker tasks handle untouched.
    #[instrument(name = "executor.close", skip_all, fields(executor_id = %self.executor_id, component_id = %self.component_id,
        deployment_id = %self.deployment_id))]
    pub async fn close_outer_task(mut self) -> WorkerTasksHandle {
        debug!("Gracefully closing executor task");
        self.is_closing.store(true, Ordering::Relaxed);

        loop {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    info!("Waiting for executor to shut down");
                }
                _ = &mut self.join_handle => {
                    break;
                }
            }
        }
        let worker_tasks = *self.worker_count_rx.borrow();
        debug!("Gracefully closed executor task, {worker_tasks} workers are in progress");
        WorkerTasksHandle {
            component_id: self.component_id,
            executor_id: self.executor_id,
            deployment_id: self.deployment_id,
            execution_interrupt_sender: self.execution_interrupt_sender,
            worker_count_rx: self.worker_count_rx,
        }
    }

    #[must_use]
    pub fn component_id(&self) -> &ComponentId {
        &self.component_id
    }
}

impl WorkerTasksHandle {
    /// Signal to worker tasks, then wait for all tasks to finish.
    #[instrument(name = "WorkerTasksHandle.close", skip_all, fields(executor_id = %self.executor_id, component_id = %self.component_id,
        deployment_id = %self.deployment_id))]
    pub async fn close(self) {
        debug!("Signaling worker tasks to unlock");
        let _ = self.execution_interrupt_sender.send(true);
        let mut worker_count_rx = self.worker_count_rx.clone();
        loop {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(1)) => {
                    info!("Waiting for {} workers to shut down", *self.worker_count_rx.borrow());
                }
                _ = worker_count_rx.wait_for(|&count| count == 0) => {
                    break;
                }
            }
        }
        debug!("All worker tasks are finished");
    }
}

#[cfg(feature = "test")]
pub fn extract_exported_ffqns_noext_test(worker: &dyn Worker) -> Arc<[FunctionFqn]> {
    extract_exported_ffqns_noext(worker)
}

fn extract_exported_ffqns_noext(worker: &dyn Worker) -> Arc<[FunctionFqn]> {
    worker
        .exported_functions_noext()
        .iter()
        .map(|FunctionMetadata { ffqn, .. }| ffqn.clone())
        .collect::<Arc<_>>()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockingStrategy {
    ByFfqns,
    ByComponentDigest,
    Auto,
}
impl LockingStrategy {
    fn holder(&self, ffqns: Arc<[FunctionFqn]>) -> LockingStrategyHolder {
        match self {
            LockingStrategy::ByFfqns => LockingStrategyHolder::ByFfqns(ffqns),
            LockingStrategy::ByComponentDigest => LockingStrategyHolder::ByComponentDigest,
            LockingStrategy::Auto => LockingStrategyHolder::Auto { ffqns },
        }
    }
}

enum LockingStrategyHolder {
    ByFfqns(Arc<[FunctionFqn]>),
    ByComponentDigest,
    Auto { ffqns: Arc<[FunctionFqn]> },
}

/// One slot in this executor's (workload, runtime) cell, shared with the worker as
/// `WorkerContext::instance_permit` so a native V8 isolate runs under it instead of taking a second.
type TaskLimiterPermit = Option<Arc<tokio::sync::OwnedSemaphorePermit>>;

impl ExecTask {
    #[cfg(feature = "test")]
    pub fn new_test(
        config: ExecConfig,
        worker: Arc<dyn Worker>,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        ffqns: Arc<[FunctionFqn]>,
    ) -> (Self, tokio::sync::watch::Sender<bool>) {
        let (worker_count_tx, _) = tokio::sync::watch::channel(0usize);
        let (close_tx, execution_interrupt_watcher) = tokio::sync::watch::channel(false);
        (
            ExecTask {
                worker,
                locking_strategy_holder: config.locking_strategy.holder(ffqns),
                config,
                clock_fn,
                db_pool,
                worker_count_tx,
                execution_interrupt_watcher,
            },
            close_tx,
        )
    }

    #[cfg(feature = "test")]
    pub fn new_all_ffqns_test(
        worker: Arc<dyn Worker>,
        config: ExecConfig,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
    ) -> (Self, tokio::sync::watch::Sender<bool>) {
        let ffqns = extract_exported_ffqns_noext(worker.as_ref());
        let (worker_count_tx, _) = tokio::sync::watch::channel(0usize);
        let (close_tx, execution_interrupt_watcher) = tokio::sync::watch::channel(false);
        (
            Self {
                worker,
                locking_strategy_holder: config.locking_strategy.holder(ffqns),
                config,
                clock_fn,
                db_pool,
                worker_count_tx,
                execution_interrupt_watcher,
            },
            close_tx,
        )
    }

    #[cfg(feature = "test")]
    pub fn new_all_ffqns_test_with_interrupt_watcher(
        worker: Arc<dyn Worker>,
        config: ExecConfig,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        execution_interrupt_watcher: tokio::sync::watch::Receiver<bool>,
    ) -> Self {
        let ffqns = extract_exported_ffqns_noext(worker.as_ref());
        let (worker_count_tx, _) = tokio::sync::watch::channel(0usize);
        Self {
            worker,
            locking_strategy_holder: config.locking_strategy.holder(ffqns),
            config,
            clock_fn,
            db_pool,
            worker_count_tx,
            execution_interrupt_watcher,
        }
    }

    /// Spawn new tokio worker locking executions and starting worker tasks.
    pub fn spawn_new(
        deployment_id: DeploymentId,
        worker: Arc<dyn Worker>,
        config: ExecConfig,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        sleep: impl Sleep + Clone + 'static,
    ) -> ExecutorTaskHandle {
        let is_closing = Arc::new(AtomicBool::default());
        let is_closing_inner = is_closing.clone();
        let ffqns = extract_exported_ffqns_noext(worker.as_ref());
        let component_id = config.component_id.clone();
        let pending_execution_filter = match config.locking_strategy {
            LockingStrategy::ByFfqns => {
                concepts::storage::PendingExecutionFilter::ByFfqns(ffqns.clone())
            }
            LockingStrategy::ByComponentDigest => {
                concepts::storage::PendingExecutionFilter::ByComponentDigest(
                    component_id.component_digest.clone(),
                )
            }
            LockingStrategy::Auto => concepts::storage::PendingExecutionFilter::Auto {
                ffqns: ffqns.clone(),
                current_digest: component_id.component_digest.clone(),
            },
        };
        let executor_id = config.executor_id;
        let (worker_count_tx, worker_count_rx) = tokio::sync::watch::channel(0);
        let (execution_interrupt_sender, execution_interrupt_watcher) =
            tokio::sync::watch::channel(false);
        let join_handle = utils::spawn::spawn_named(
            &format!("executor {component_id} {executor_id}"),
            async move {
                debug!(executor_id = %config.executor_id, component_id = %config.component_id, "Spawned executor");
                let lock_strategy_holder = config.locking_strategy.holder(ffqns);
                let task = ExecTask {
                    worker,
                    config,
                    db_pool,
                    locking_strategy_holder: lock_strategy_holder,
                    clock_fn: clock_fn.clone_box(),
                    worker_count_tx,
                    execution_interrupt_watcher,
                };
                let mut old_err = None;
                let mut old_tick_err = None;
                while !is_closing_inner.load(Ordering::Relaxed) {
                    let res = task.db_pool.db_exec_conn().await;
                    let res = log_err_if_new(res, &mut old_err);
                    if let Ok(db_exec) = res {
                        let tick_res = task
                            .tick(
                                db_exec.as_ref(),
                                clock_fn.now(),
                                RunId::generate(),
                                deployment_id,
                            )
                            .await
                            .map(drop);
                        if log_err_if_new(tick_res, &mut old_tick_err).is_ok() {
                            let timeout_fut = {
                                let sleep = sleep.clone();
                                Box::pin(async move { sleep.sleep(task.config.tick_sleep).await })
                            };
                            match &task.locking_strategy_holder {
                                LockingStrategyHolder::ByFfqns(ffqns) => {
                                    db_exec
                                        .wait_for_pending_by_ffqn(
                                            clock_fn.now(),
                                            ffqns.clone(),
                                            None,
                                            timeout_fut,
                                        )
                                        .await;
                                }
                                LockingStrategyHolder::ByComponentDigest => {
                                    db_exec
                                        .wait_for_pending_by_component_digest(
                                            clock_fn.now(),
                                            &task.config.component_id.component_digest,
                                            timeout_fut,
                                        )
                                        .await;
                                }
                                LockingStrategyHolder::Auto { ffqns } => {
                                    db_exec
                                        .wait_for_pending_by_ffqn(
                                            clock_fn.now(),
                                            ffqns.clone(),
                                            Some(task.config.component_id.component_digest.clone()),
                                            timeout_fut,
                                        )
                                        .await;
                                }
                            }
                        } else {
                            // Waiting would find the pending work and return at once, spinning on the failing write.
                            sleep.sleep(task.config.tick_sleep).await;
                        }
                    } else {
                        sleep.sleep(task.config.tick_sleep).await;
                    }
                }
            },
        );
        ExecutorTaskHandle {
            is_closing,
            join_handle,
            component_id,
            pending_execution_filter,
            executor_id,
            deployment_id,
            execution_interrupt_sender,
            worker_count_rx,
        }
    }

    fn acquire_task_permits(&self) -> Vec<TaskLimiterPermit> {
        let mut locks = Vec::with_capacity(
            usize::try_from(self.config.batch_size).expect("16 bit systems are unsupported"),
        );
        for _ in 0..self.config.batch_size {
            match &self.config.task_limiter_cell {
                Some(cell) => {
                    if let Ok(cell) = cell.clone().try_acquire_owned() {
                        locks.push(Some(Arc::new(cell)));
                    } else {
                        break;
                    }
                }
                None => locks.push(None),
            }
        }
        locks
    }

    #[cfg(feature = "test")]
    pub async fn tick_test(&self, executed_at: Timestamp, run_id: RunId) -> ExecutionProgress {
        use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;

        let db_exec = self.db_pool.db_exec_conn().await.unwrap();
        self.tick(db_exec.as_ref(), executed_at, run_id, DEPLOYMENT_ID_DUMMY)
            .await
            .unwrap()
    }

    #[cfg(feature = "test")]
    pub async fn tick_test_await(&self, executed_at: Timestamp, run_id: RunId) -> Vec<ExecutionId> {
        use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;

        let db_exec = self.db_pool.db_exec_conn().await.unwrap();
        self.tick(db_exec.as_ref(), executed_at, run_id, DEPLOYMENT_ID_DUMMY)
            .await
            .unwrap()
            .wait_for_tasks()
            .await
    }

    #[instrument(level = Level::TRACE, name = "executor.tick" skip_all, fields(executor_id = %self.config.executor_id, component_id = %self.config.component_id))]
    async fn tick(
        &self,
        db_exec: &dyn DbExecutor,
        executed_at: Timestamp,
        run_id: RunId,
        deployment_id: DeploymentId,
    ) -> Result<ExecutionProgress, DbErrorWrite> {
        let locked_executions = {
            let mut permits = self.acquire_task_permits();
            if permits.is_empty() {
                return Ok(ExecutionProgress::default());
            }
            let lock_expires_at = executed_at + self.config.lock_expiry;
            let batch_size = u32::try_from(permits.len()).expect("ExecConfig.batch_size is u32");
            let locked_executions = match &self.locking_strategy_holder {
                LockingStrategyHolder::Auto { ffqns } => {
                    db_exec
                        .lock_pending_by_ffqns_auto(
                            batch_size,
                            executed_at, // fetch expiring before now
                            ffqns.clone(),
                            executed_at, // created at
                            self.config.component_id.clone(),
                            deployment_id,
                            self.config.executor_id,
                            lock_expires_at,
                            run_id,
                            self.config.retry_config,
                        )
                        .await?
                }
                LockingStrategyHolder::ByFfqns(ffqns) => {
                    db_exec
                        .lock_pending_by_ffqns(
                            batch_size,
                            executed_at, // fetch expiring before now
                            ffqns.clone(),
                            executed_at, // created at
                            self.config.component_id.clone(),
                            deployment_id,
                            self.config.executor_id,
                            lock_expires_at,
                            run_id,
                            self.config.retry_config,
                        )
                        .await?
                }
                LockingStrategyHolder::ByComponentDigest => {
                    db_exec
                        .lock_pending_by_component_digest(
                            batch_size,
                            executed_at, // pending_at_or_sooner
                            &self.config.component_id,
                            deployment_id,
                            executed_at, // created at
                            self.config.executor_id,
                            lock_expires_at,
                            run_id,
                            self.config.retry_config,
                        )
                        .await?
                }
            };
            // Drop permits if too many were allocated.
            while permits.len() > locked_executions.len() {
                permits.pop();
            }
            assert_eq!(permits.len(), locked_executions.len());
            locked_executions.into_iter().zip(permits)
        };

        let mut executions = Vec::with_capacity(locked_executions.len());
        for (locked_execution, permit) in locked_executions {
            let execution_id = locked_execution.execution_id.clone();
            let task_name = format!("worker {run_id}");
            let join_handle = {
                let worker = self.worker.clone();
                let db_pool = self.db_pool.clone();
                let clock_fn = self.clock_fn.clone_box();
                let worker_span = info_span!(parent: None, "worker",
                    "otel.name" = format!("worker {}", locked_execution.ffqn),
                    %execution_id, %run_id,
                    ffqn = %locked_execution.ffqn,
                    executor_id = %self.config.executor_id,
                    component_id = %self.config.component_id,
                    %deployment_id,
                );
                locked_execution.metadata.enrich(&worker_span);
                let component_type = self.config.component_id.component_type;
                let worker_count_tx = self.worker_count_tx.clone();
                worker_count_tx.send_modify(|n| *n += 1);
                let execution_interrupt_watcher = self.execution_interrupt_watcher.clone();
                utils::spawn::spawn_named(&task_name, {
                    let worker_span2 = worker_span.clone();
                    let retry_config = self.config.retry_config;
                    async move {
                        let instance_permit = permit;
                        if component_type != ComponentType::Workflow {
                            // Activities have side effects outside of the database: their lock
                            // must survive a host crash. Workflows are replayed deterministically.
                            db_pool
                                .wait_durable(std::slice::from_ref(&locked_execution.execution_id))
                                .await;
                        }
                        let res = Self::run_worker(
                            component_type,
                            worker,
                            db_pool,
                            clock_fn,
                            locked_execution,
                            retry_config,
                            worker_span2,
                            execution_interrupt_watcher,
                            instance_permit,
                        )
                        .await;
                        debug!("run_worker finished with {res:?}");
                        if let Err(db_error) = res {
                            error!("Got db error `{db_error:?}`, expecting watcher to mark execution as timed out");
                        }
                        worker_count_tx.send_modify(|n| *n -= 1);
                    }
                    .instrument(worker_span)
                })
            };
            executions.push((execution_id, join_handle));
        }
        Ok(ExecutionProgress { executions })
    }

    #[expect(clippy::too_many_arguments)]
    async fn run_worker(
        component_type: ComponentType,
        worker: Arc<dyn Worker>,
        db_pool: Arc<dyn DbPool>,
        clock_fn: Box<dyn ClockFn>,
        locked_execution: LockedExecution,
        retry_config: ComponentRetryConfig,
        worker_span: Span,
        execution_interrupt_watcher: tokio::sync::watch::Receiver<bool>,
        instance_permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    ) -> Result<(), DbErrorWrite> {
        debug!("Worker::run starting");
        trace!(
            version = %locked_execution.next_version,
            params = ?locked_execution.params,
            event_history = ?locked_execution.event_history,
            "Worker::run starting"
        );
        let can_be_retried = ExecutionLog::can_be_retried_after(
            locked_execution.intermittent_event_count + 1,
            retry_config.max_retries,
            retry_config.retry_exp_backoff,
        );
        let unlock_expiry_on_limit_reached =
            ExecutionLog::compute_retry_duration_when_retrying_forever(
                locked_execution.intermittent_event_count + 1,
                retry_config.retry_exp_backoff,
            );
        let parent = locked_execution.parent.clone();
        let execution_id = locked_execution.execution_id.clone();
        let ffqn = locked_execution.ffqn.clone();
        let max_persisted_value_size_bytes = locked_execution.max_persisted_value_size_bytes;
        let mut metadata = locked_execution.metadata;
        metadata
            .set_max_persisted_value_size_bytes(locked_execution.max_persisted_value_size_bytes);
        let ctx = WorkerContext {
            execution_id: locked_execution.execution_id.clone(),
            metadata,
            component_digest: locked_execution.component_digest,
            ffqn: locked_execution.ffqn,
            params: locked_execution.params,
            event_history: locked_execution.event_history,
            responses: locked_execution.responses,
            parent: parent.clone(),
            version: locked_execution.next_version,
            can_be_retried: can_be_retried.is_some(),
            locked_event: locked_execution.locked_event,
            worker_span,
            execution_interrupt_watcher,
            instance_permit,
        };
        let worker_result = Self::enforce_worker_result_limit(
            worker.run(ctx).await,
            max_persisted_value_size_bytes,
            &execution_id,
            &ffqn,
            component_type,
        );
        debug!("Worker::run finished {worker_result:?}");
        let result_obtained_at = clock_fn.now();
        let worker_result = match worker_result {
            WorkerResult::Err(WorkerError::ActivityCancelled {
                http_client_traces, ..
            }) => {
                let db_conn = db_pool.connection().await?;
                if let Some(append) = Self::cancelled_activity_to_append(
                    db_conn.as_ref(),
                    execution_id,
                    result_obtained_at,
                    http_client_traces,
                )
                .await?
                {
                    trace!("Appending activity cancellation {append:?}");
                    append.append(db_conn.as_ref()).await?;
                }
                return Ok(());
            }
            worker_result => worker_result,
        };
        match Self::worker_result_to_execution_event(
            component_type,
            execution_id,
            worker_result,
            result_obtained_at,
            parent,
            can_be_retried,
            unlock_expiry_on_limit_reached,
        )? {
            Some(mut append) => {
                append.enforce_failure_diagnostic_limit(
                    max_persisted_value_size_bytes,
                    &ffqn,
                    component_type,
                );
                debug!("Appending {append:?}");
                let execution_id = append.execution_id.clone();
                let version_after_cancellation_request = append.version.increment();
                let http_client_traces = append.http_client_traces().cloned();
                let db_conn = db_pool.connection().await?;
                let res = append.append(db_conn.as_ref()).await;
                if component_type == ComponentType::Activity
                    && let Err(DbErrorWrite::NonRetriable(
                        DbErrorWriteNonRetriable::VersionConflict { .. },
                    )) = &res
                {
                    match db_conn.get(&execution_id).await {
                        Ok(log)
                            if log.pending_state.is_cancelling()
                                && log.next_version == version_after_cancellation_request =>
                        {
                            let append = Self::cancelled_activity_append(
                                &log,
                                result_obtained_at,
                                http_client_traces,
                            );
                            debug!(
                                "Discarding the activity result that happened after cancel request was persisted, appending cancellation {append:?}"
                            );
                            return append.append(db_conn.as_ref()).await;
                        }
                        Ok(_) => {
                            // Something else than cancel request was appended, e.g. timeout.
                        }
                        Err(err) => warn!("Cannot check for a cancellation request - {err:?}"),
                    }
                }
                res
            }
            None => Ok(()),
        }
    }

    async fn cancelled_activity_to_append(
        db_conn: &dyn DbConnection,
        execution_id: ExecutionId,
        result_obtained_at: Timestamp,
        http_client_traces: Option<Vec<HttpClientTrace>>,
    ) -> Result<Option<Append>, DbErrorWrite> {
        let log = db_conn
            .get(&execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        if log.is_finished() {
            return Ok(None);
        }
        if !log.pending_state.is_cancelling() {
            warn!(
                %execution_id,
                "Activity reported cancellation after teardown, but storage is not cancelling"
            );
            return Ok(None);
        }
        Ok(Some(Self::cancelled_activity_append(
            &log,
            result_obtained_at,
            http_client_traces,
        )))
    }

    fn cancelled_activity_append(
        log: &ExecutionLog,
        result_obtained_at: Timestamp,
        http_client_traces: Option<Vec<HttpClientTrace>>,
    ) -> Append {
        let result = SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
            reason: None,
            kind: ExecutionFailureKind::Cancelled,
            detail: None,
        });
        let child_finished =
            log.parent().map(
                |(parent_execution_id, parent_join_set)| ChildFinishedResponse {
                    parent_execution_id,
                    parent_join_set,
                    result: result.clone(),
                },
            );
        Append {
            created_at: result_obtained_at,
            primary_event: AppendRequest {
                created_at: result_obtained_at,
                event: ExecutionRequest::Finished {
                    retval: result,
                    http_client_traces,
                    http_response: None,
                },
            },
            execution_id: log.execution_id.clone(),
            version: log.next_version.clone(),
            child_finished,
        }
    }

    fn enforce_worker_result_limit(
        worker_result: WorkerResult,
        max_persisted_value_size_bytes: u64,
        execution_id: &ExecutionId,
        ffqn: &FunctionFqn,
        component_type: ComponentType,
    ) -> WorkerResult {
        worker_result.map(|worker_result| match worker_result {
            WorkerResultOk::RunFinished(mut finished) => {
                if let Err(exceeded) =
                    concepts::persisted_value::EncodedSizeLimit::new(max_persisted_value_size_bytes)
                        .unwrap_or(concepts::persisted_value::EncodedSizeLimit::LEGACY_UNLIMITED)
                        .validate(&finished.retval)
                {
                    let value_class = if matches!(
                        finished.retval,
                        SupportedFunctionReturnValue::ExecutionFailure(_)
                    ) {
                        concepts::persisted_value::PersistedValueClass::FailureDetail
                    } else {
                        concepts::persisted_value::PersistedValueClass::Result
                    };
                    concepts::persisted_value::report_rejection(
                        Some(execution_id),
                        Some(ffqn),
                        value_class,
                        persisted_value_origin(component_type),
                        exceeded,
                    );
                }
                finished.retval = concepts::persisted_value::enforce_return_value_limit(
                    finished.retval,
                    max_persisted_value_size_bytes,
                );
                WorkerResultOk::RunFinished(finished)
            }
            WorkerResultOk::DbUpdatedByWorkerOrWatcher => {
                WorkerResultOk::DbUpdatedByWorkerOrWatcher
            }
        })
    }

    fn retry_or_finish_activity(
        reason: String,
        detail: Option<String>,
        http_client_traces: Option<Vec<HttpClientTrace>>,
        version: Version,
        can_be_retried: Option<Duration>,
        result_obtained_at: Timestamp,
        parent: Option<(ExecutionId, JoinSetId)>,
    ) -> (ExecutionRequest, Option<ChildFinishedResponse>, Version) {
        if let Some(duration) = can_be_retried {
            let expires_at = result_obtained_at + duration;
            debug!("Retrying activity after {duration:?} at {expires_at} - {reason}");
            (
                ExecutionRequest::TemporarilyFailed {
                    reason: StrVariant::from(reason),
                    backoff_expires_at: expires_at,
                    detail,
                    http_client_traces,
                },
                None,
                version,
            )
        } else {
            info!("Activity marked as permanent failure - {reason}");
            let result = SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                reason: Some(reason),
                kind: ExecutionFailureKind::Uncategorized,
                detail,
            });
            let child_finished =
                parent.map(
                    |(parent_execution_id, parent_join_set)| ChildFinishedResponse {
                        parent_execution_id,
                        parent_join_set,
                        result: result.clone(),
                    },
                );
            (
                ExecutionRequest::Finished {
                    retval: result,
                    http_client_traces,
                    http_response: None,
                },
                child_finished,
                version,
            )
        }
    }

    /// Map the `WorkerError` to an optional append event
    fn worker_result_to_execution_event(
        component_type: ComponentType,
        execution_id: ExecutionId,
        worker_result: WorkerResult,
        result_obtained_at: Timestamp,
        parent: Option<(ExecutionId, JoinSetId)>,
        can_be_retried: Option<Duration>,
        unlock_expiry_on_limit_reached: Duration,
    ) -> Result<Option<Append>, DbErrorWrite> {
        Ok(match worker_result {
            WorkerResult::Ok(WorkerResultOk::RunFinished(RunFinished {
                retval: ref retval @ SupportedFunctionReturnValue::Err(ref result_err),
                version,
                http_client_traces,
            })) if component_type == ComponentType::Activity
                && can_be_retried.is_some()
                && !retval.is_permanent_variant() =>
            {
                // Interpret returned `err` variant as a retry request, unless it is a permanent variant
                let detail = serde_json::to_string(result_err)
                    .expect("SupportedFunctionReturnValue should be serializable to JSON");
                let duration = can_be_retried.expect(
                    "ActivityReturnedError must not be returned when retries are exhausted",
                );
                let expires_at = result_obtained_at + duration;
                debug!("Retrying ActivityReturnedError after {duration:?} at {expires_at}");
                let primary_event = ExecutionRequest::TemporarilyFailed {
                    backoff_expires_at: expires_at,
                    reason: StrVariant::Static("activity finished with error"),
                    detail: Some(detail),
                    http_client_traces,
                };
                Some(Append {
                    created_at: result_obtained_at,
                    primary_event: AppendRequest {
                        created_at: result_obtained_at,
                        event: primary_event,
                    },
                    execution_id,
                    version,
                    child_finished: None,
                })
            }

            WorkerResult::Ok(WorkerResultOk::RunFinished(RunFinished {
                retval: result,
                version,
                http_client_traces,
            })) => {
                info!("Execution finished: {result}");
                let child_finished =
                    parent.map(
                        |(parent_execution_id, parent_join_set)| ChildFinishedResponse {
                            parent_execution_id,
                            parent_join_set,
                            result: result.clone(),
                        },
                    );
                let primary_event = AppendRequest {
                    created_at: result_obtained_at,
                    event: ExecutionRequest::Finished {
                        retval: result,
                        http_client_traces,
                        http_response: None,
                    },
                };

                Some(Append {
                    created_at: result_obtained_at,
                    primary_event,
                    execution_id,
                    version,
                    child_finished,
                })
            }

            WorkerResult::Ok(WorkerResultOk::DbUpdatedByWorkerOrWatcher) => None,

            WorkerResult::Err(err) => {
                let reason_generic = err.to_string(); // Override with err's reason if no information is lost.

                let (primary_event, child_finished, version) = match err {
                    WorkerError::ExecutionYielded { version, reason } => {
                        let primary_event = ExecutionRequest::Unlocked(Unlocked {
                            unlocked_at: result_obtained_at,
                            reason: match reason {
                                ExecutionYieldReason::ExecutorClosing => "executor closing".into(),
                                ExecutionYieldReason::WorkflowEventLimitReached => {
                                    "workflow event limit reached".into()
                                }
                            },
                        });
                        (primary_event, None, version)
                    }
                    WorkerError::TemporaryTimeout {
                        http_client_traces,
                        version,
                    } => {
                        if let Some(duration) = can_be_retried {
                            let backoff_expires_at = result_obtained_at + duration;
                            info!(
                                "Temporary timeout, retrying after {duration:?} at {backoff_expires_at}"
                            );
                            (
                                ExecutionRequest::TemporarilyTimedOut {
                                    backoff_expires_at,
                                    http_client_traces,
                                },
                                None,
                                version,
                            )
                        } else {
                            info!("Execution timed out");
                            let result = SupportedFunctionReturnValue::ExecutionFailure(
                                FinishedExecutionFailure {
                                    kind: ExecutionFailureKind::TimedOut,
                                    reason: None,
                                    detail: None,
                                },
                            );
                            let child_finished =
                                parent.map(|(parent_execution_id, parent_join_set)| {
                                    ChildFinishedResponse {
                                        parent_execution_id,
                                        parent_join_set,
                                        result: result.clone(),
                                    }
                                });
                            (
                                ExecutionRequest::Finished {
                                    retval: result,
                                    http_client_traces,
                                    http_response: None,
                                },
                                child_finished,
                                version,
                            )
                        }
                    }
                    WorkerError::DbError(db_error) => {
                        return Err(db_error);
                    }
                    // reason_generic contains trap_kind + reason
                    WorkerError::ActivityTrap {
                        detail,
                        version,
                        http_client_traces,
                        ..
                    } => Self::retry_or_finish_activity(
                        reason_generic,
                        detail,
                        http_client_traces,
                        version,
                        can_be_retried,
                        result_obtained_at,
                        parent,
                    ),
                    WorkerError::ActivityInterrupted {
                        version,
                        http_client_traces,
                    } => Self::retry_or_finish_activity(
                        reason_generic,
                        None,
                        http_client_traces,
                        version,
                        can_be_retried,
                        result_obtained_at,
                        parent,
                    ),
                    WorkerError::LimitReached {
                        reason,
                        version: new_version,
                    } => {
                        let expires_at = result_obtained_at + unlock_expiry_on_limit_reached;
                        warn!(
                            "Limit reached: {reason}, unlocking after {unlock_expiry_on_limit_reached:?} at {expires_at}"
                        );
                        (
                            ExecutionRequest::Unlocked(Unlocked {
                                unlocked_at: expires_at,
                                reason: StrVariant::from(reason),
                            }),
                            None,
                            new_version,
                        )
                    }
                    WorkerError::ActivityCancelled { .. } => {
                        unreachable!("handled before converting the result")
                    }
                    WorkerError::FatalError(fatal_error, version) => {
                        warn!("Fatal worker error - {fatal_error:?}");
                        let result = SupportedFunctionReturnValue::ExecutionFailure(
                            FinishedExecutionFailure::from(fatal_error),
                        );
                        let child_finished =
                            parent.map(|(parent_execution_id, parent_join_set)| {
                                ChildFinishedResponse {
                                    parent_execution_id,
                                    parent_join_set,
                                    result: result.clone(),
                                }
                            });
                        (
                            ExecutionRequest::Finished {
                                retval: result,
                                http_client_traces: None,
                                http_response: None,
                            },
                            child_finished,
                            version,
                        )
                    }
                };
                Some(Append {
                    created_at: result_obtained_at,
                    primary_event: AppendRequest {
                        created_at: result_obtained_at,
                        event: primary_event,
                    },
                    execution_id,
                    version,
                    child_finished,
                })
            }
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ChildFinishedResponse {
    pub(crate) parent_execution_id: ExecutionId,
    pub(crate) parent_join_set: JoinSetId,
    pub(crate) result: SupportedFunctionReturnValue,
}

#[derive(Debug, Clone)]
pub(crate) struct Append {
    pub(crate) created_at: Timestamp,
    pub(crate) primary_event: AppendRequest,
    pub(crate) execution_id: ExecutionId,
    pub(crate) version: Version,
    pub(crate) child_finished: Option<ChildFinishedResponse>,
}

const fn persisted_value_origin(
    component_type: ComponentType,
) -> concepts::persisted_value::PersistedValueOrigin {
    match component_type {
        ComponentType::Activity | ComponentType::ActivityStub => {
            concepts::persisted_value::PersistedValueOrigin::Activity
        }
        ComponentType::WebhookEndpoint => concepts::persisted_value::PersistedValueOrigin::Webhook,
        ComponentType::Workflow | ComponentType::Cron => {
            concepts::persisted_value::PersistedValueOrigin::Workflow
        }
    }
}

impl Append {
    fn http_client_traces(&self) -> Option<&Vec<HttpClientTrace>> {
        match &self.primary_event.event {
            ExecutionRequest::Finished {
                http_client_traces, ..
            }
            | ExecutionRequest::TemporarilyFailed {
                http_client_traces, ..
            }
            | ExecutionRequest::TemporarilyTimedOut {
                http_client_traces, ..
            } => http_client_traces.as_ref(),
            _ => None,
        }
    }

    fn enforce_failure_diagnostic_limit(
        &mut self,
        limit: u64,
        ffqn: &FunctionFqn,
        component_type: ComponentType,
    ) {
        match &mut self.primary_event.event {
            ExecutionRequest::TemporarilyFailed { reason, detail, .. } => {
                let mut bounded_reason = Some(reason.to_string());
                if let Err(exceeded) = concepts::persisted_value::validate_failure_diagnostics(
                    &bounded_reason,
                    detail,
                    limit,
                ) {
                    concepts::persisted_value::report_rejection(
                        Some(&self.execution_id),
                        Some(ffqn),
                        concepts::persisted_value::PersistedValueClass::FailureDetail,
                        persisted_value_origin(component_type),
                        exceeded,
                    );
                }
                concepts::persisted_value::truncate_failure_diagnostics(
                    &mut bounded_reason,
                    detail,
                    limit,
                );
                *reason = StrVariant::from(bounded_reason.unwrap_or_default());
            }
            ExecutionRequest::Finished { retval, .. } => {
                if let Err(exceeded) = concepts::persisted_value::EncodedSizeLimit::new(limit)
                    .unwrap_or(concepts::persisted_value::EncodedSizeLimit::LEGACY_UNLIMITED)
                    .validate(retval)
                {
                    concepts::persisted_value::report_rejection(
                        Some(&self.execution_id),
                        Some(ffqn),
                        concepts::persisted_value::PersistedValueClass::FailureDetail,
                        persisted_value_origin(component_type),
                        exceeded,
                    );
                }
                *retval =
                    concepts::persisted_value::enforce_return_value_limit(retval.clone(), limit);
                if let Some(child_finished) = &mut self.child_finished {
                    child_finished.result = retval.clone();
                }
            }
            _ => {}
        }
    }

    pub(crate) async fn append(self, db_exec: &dyn DbExecutor) -> Result<(), DbErrorWrite> {
        if let Some(child_finished) = self.child_finished {
            assert_matches!(
                &self.primary_event,
                AppendRequest {
                    event: ExecutionRequest::Finished { .. },
                    ..
                }
            );
            let child_execution_id = assert_matches!(self.execution_id.clone(), ExecutionId::Derived(derived) => derived);
            let events = AppendEventsToExecution {
                execution_id: self.execution_id,
                version: self.version.clone(),
                batch: vec![self.primary_event],
            };
            let response = AppendResponseToExecution {
                parent_execution_id: child_finished.parent_execution_id,
                created_at: self.created_at,
                join_set_id: child_finished.parent_join_set,
                child_execution_id,
                finished_version: self.version, // Since self.primary_event is a finished event, the version will remain the same.
                result: child_finished.result,
            };

            db_exec
                .append_batch_respond_to_parent(events, response, self.created_at)
                .await
                .map(|_| ())
        } else {
            let res = db_exec
                .append(self.execution_id, self.version, self.primary_event)
                .await;
            match res {
                Ok(_) => Ok(()),
                Err(DbErrorWrite::NonRetriable(
                    DbErrorWriteNonRetriable::UnlockedCannotBeAppended(reason),
                )) => {
                    // Ignore unsuccessful `Unlocked`
                    debug!("Ignoring unlock failed - {reason}");
                    Ok(())
                }
                Err(err) => Err(err),
            }
        }
    }
}

fn log_err_if_new<T, E: PartialEq + std::fmt::Debug>(
    res: Result<T, E>,
    old_err: &mut Option<E>,
) -> Result<T, ()> {
    match (res, &old_err) {
        (Ok(ok), _) => {
            *old_err = None;
            Ok(ok)
        }
        (Err(err), Some(old)) if err == *old => Err(()),
        (Err(err), _) => {
            warn!("Tick failed: {err:?}");
            *old_err = Some(err);
            Err(())
        }
    }
}

#[cfg(any(test, feature = "test"))]
pub mod simple_worker {
    use crate::worker::{Worker, WorkerContext, WorkerResult};
    use async_trait::async_trait;
    use concepts::{
        FunctionFqn, FunctionMetadata, ParameterTypes, RETURN_TYPE_DUMMY,
        storage::{HistoryEvent, Version},
    };
    use indexmap::IndexMap;
    use std::sync::Arc;
    use tracing::trace;

    pub(crate) const FFQN_SOME: FunctionFqn = FunctionFqn::new_static("ns:pkg/ifc", "fn");
    pub type SimpleWorkerResultMap =
        Arc<std::sync::Mutex<IndexMap<Version, (Vec<HistoryEvent>, WorkerResult)>>>;

    #[derive(Clone, Debug)]
    pub struct SimpleWorker {
        pub worker_results_rev: SimpleWorkerResultMap,
        pub ffqn: FunctionFqn,
        exported: [FunctionMetadata; 1],
    }

    impl SimpleWorker {
        #[must_use]
        pub fn with_single_result(res: WorkerResult) -> Self {
            Self::with_worker_results_rev(Arc::new(std::sync::Mutex::new(IndexMap::from([(
                Version::new(2),
                (vec![], res),
            )]))))
        }

        #[must_use]
        pub fn with_ffqn(self, ffqn: FunctionFqn) -> Self {
            Self {
                worker_results_rev: self.worker_results_rev,
                exported: [FunctionMetadata {
                    ffqn: ffqn.clone(),
                    parameter_types: ParameterTypes::default(),
                    return_type: RETURN_TYPE_DUMMY,
                    extension: None,
                    submittable: true,
                }],
                ffqn,
            }
        }

        #[must_use]
        pub fn with_worker_results_rev(worker_results_rev: SimpleWorkerResultMap) -> Self {
            Self {
                worker_results_rev,
                ffqn: FFQN_SOME,
                exported: [FunctionMetadata {
                    ffqn: FFQN_SOME,
                    parameter_types: ParameterTypes::default(),
                    return_type: RETURN_TYPE_DUMMY,
                    extension: None,
                    submittable: true,
                }],
            }
        }
    }

    #[async_trait]
    impl Worker for SimpleWorker {
        async fn run(&self, ctx: WorkerContext) -> WorkerResult {
            let (expected_version, (expected_eh, worker_result)) =
                self.worker_results_rev.lock().unwrap().pop().unwrap();
            trace!(%expected_version, version = %ctx.version, ?expected_eh, eh = ?ctx.event_history, "Running SimpleWorker");
            assert_eq!(expected_version, ctx.version);
            assert_eq!(
                expected_eh,
                ctx.event_history
                    .iter()
                    .map(|(event, _version)| event.clone())
                    .collect::<Vec<_>>()
            );
            worker_result
        }

        fn exported_functions_noext(&self) -> &[FunctionMetadata] {
            &self.exported
        }
    }
}

#[cfg(test)]
mod tests {
    use self::simple_worker::SimpleWorker;
    use super::*;
    use crate::{
        expired_timers_watcher,
        worker::{FatalError, WorkerResult},
    };
    use assert_matches::assert_matches;
    use async_trait::async_trait;
    use concepts::component_id::ComponentDigest;
    use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;
    use concepts::storage::CancelOutcome;
    use concepts::storage::LockPendingResponse;
    use concepts::storage::http_client_trace::RequestTrace;
    use concepts::storage::{
        CreateRequest, DbConnectionTest, JoinSetRequest, JoinSetResponse, JoinSetResponseEvent,
    };
    use concepts::storage::{DbPoolCloseable, LockedBy};
    use concepts::storage::{
        ExecutionEvent, ExecutionRequest, HistoryEvent, PendingState, PendingStatePendingAt,
    };
    use concepts::time::ConstClock;
    use concepts::{
        FunctionMetadata, JoinSetKind, ParameterTypes, Params, RETURN_TYPE_DUMMY,
        SUPPORTED_RETURN_VALUE_OK_EMPTY, StrVariant, SupportedFunctionReturnValue, TrapKind,
    };
    use db_tests::Database;
    use indexmap::IndexMap;
    use rstest::rstest;
    use simple_worker::FFQN_SOME;
    use std::{fmt::Debug, future::Future, ops::Deref, pin::Pin, sync::Arc};
    use test_db_macro::expand_enum_database;
    use test_utils::set_up;
    use test_utils::sim_clock::SimClock;
    use val_json::{
        type_wrapper::TypeWrapper,
        wast_val::{WastVal, WastValWithType},
    };

    pub(crate) const FFQN_CHILD: FunctionFqn = FunctionFqn::new_static("ns:pkg/ifc", "fn-child");

    #[derive(Clone)]
    struct CountingSleep(Arc<std::sync::atomic::AtomicUsize>);

    impl Sleep for CountingSleep {
        fn sleep(&self, _duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(tokio::task::yield_now())
        }
    }

    // Reports pending work like the real database, while every lock write fails.
    #[derive(Clone)]
    struct FailingLockDb(Arc<std::sync::atomic::AtomicUsize>);

    impl FailingLockDb {
        async fn fail_lock(&self) -> Result<LockPendingResponse, DbErrorWrite> {
            self.0.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Err(concepts::storage::DbErrorGeneric::Full.into())
        }
    }

    #[async_trait]
    impl DbPool for FailingLockDb {
        async fn db_exec_conn(
            &self,
        ) -> Result<Box<dyn DbExecutor>, concepts::storage::DbErrorGeneric> {
            Ok(Box::new(self.clone()))
        }
        async fn connection(
            &self,
        ) -> Result<Box<dyn DbConnection>, concepts::storage::DbErrorGeneric> {
            unreachable!()
        }
        async fn external_api_conn(
            &self,
        ) -> Result<Box<dyn concepts::storage::DbExternalApi>, concepts::storage::DbErrorGeneric>
        {
            unreachable!()
        }
        async fn admin_conn(
            &self,
        ) -> Result<Box<dyn concepts::storage::DbAdmin>, concepts::storage::DbErrorGeneric>
        {
            unreachable!()
        }
        async fn cas_conn(
            &self,
        ) -> Result<Box<dyn concepts::cas::Cas>, concepts::storage::DbErrorGeneric> {
            unreachable!()
        }
        async fn cas_gc_conn(
            &self,
        ) -> Result<Box<dyn concepts::storage::CasGc>, concepts::storage::DbErrorGeneric> {
            unreachable!()
        }
        async fn connection_test(
            &self,
        ) -> Result<Box<dyn DbConnectionTest>, concepts::storage::DbErrorGeneric> {
            unreachable!()
        }
    }

    #[async_trait]
    impl DbExecutor for FailingLockDb {
        async fn lock_pending_by_ffqns(
            &self,
            _: u32,
            _: Timestamp,
            _: Arc<[FunctionFqn]>,
            _: Timestamp,
            _: ComponentId,
            _: DeploymentId,
            _: ExecutorId,
            _: Timestamp,
            _: RunId,
            _: ComponentRetryConfig,
        ) -> Result<LockPendingResponse, DbErrorWrite> {
            self.fail_lock().await
        }
        async fn lock_pending_by_ffqns_auto(
            &self,
            _: u32,
            _: Timestamp,
            _: Arc<[FunctionFqn]>,
            _: Timestamp,
            _: ComponentId,
            _: DeploymentId,
            _: ExecutorId,
            _: Timestamp,
            _: RunId,
            _: ComponentRetryConfig,
        ) -> Result<LockPendingResponse, DbErrorWrite> {
            unreachable!()
        }
        async fn lock_pending_by_component_digest(
            &self,
            _: u32,
            _: Timestamp,
            _: &ComponentId,
            _: DeploymentId,
            _: Timestamp,
            _: ExecutorId,
            _: Timestamp,
            _: RunId,
            _: ComponentRetryConfig,
        ) -> Result<LockPendingResponse, DbErrorWrite> {
            unreachable!()
        }
        async fn lock_one(
            &self,
            _: Timestamp,
            _: ComponentId,
            _: DeploymentId,
            _: &ExecutionId,
            _: RunId,
            _: Version,
            _: ExecutorId,
            _: Timestamp,
            _: ComponentRetryConfig,
        ) -> Result<LockedExecution, DbErrorWrite> {
            unreachable!()
        }
        async fn append(
            &self,
            _: ExecutionId,
            _: Version,
            _: AppendRequest,
        ) -> Result<concepts::storage::AppendResponse, DbErrorWrite> {
            unreachable!()
        }
        async fn append_batch_respond_to_parent(
            &self,
            _: AppendEventsToExecution,
            _: AppendResponseToExecution,
            _: Timestamp,
        ) -> Result<concepts::storage::AppendBatchResponse, DbErrorWrite> {
            unreachable!()
        }
        async fn wait_for_pending_by_ffqn(
            &self,
            _: Timestamp,
            _: Arc<[FunctionFqn]>,
            _: Option<ComponentDigest>,
            _: Pin<Box<dyn Future<Output = ()> + Send>>,
        ) {
        }
        async fn wait_for_pending_by_component_digest(
            &self,
            _: Timestamp,
            _: &ComponentDigest,
            _: Pin<Box<dyn Future<Output = ()> + Send>>,
        ) {
        }
        async fn append_cancel_workflow_requested(
            &self,
            _: &ExecutionId,
            _: Timestamp,
        ) -> Result<concepts::storage::CancelOutcome, DbErrorWrite> {
            unreachable!()
        }
        async fn get_last_execution_event(
            &self,
            _: &ExecutionId,
        ) -> Result<ExecutionEvent, concepts::storage::DbErrorRead> {
            unreachable!()
        }
        async fn append_activity_cancellation_requested(
            &self,
            _: &ExecutionId,
            _: Timestamp,
        ) -> Result<concepts::storage::CancelOutcome, DbErrorWrite> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn failed_tick_sleeps_instead_of_spinning() {
        set_up();
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sleeps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let handle = ExecTask::spawn_new(
            DEPLOYMENT_ID_DUMMY,
            Arc::new(SimpleWorker::with_single_result(WorkerResult::Ok(
                WorkerResultOk::RunFinished(RunFinished {
                    retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                    version: Version::new(2),
                    http_client_traces: None,
                }),
            ))),
            ExecConfig {
                batch_size: 1,
                lock_expiry: Duration::from_secs(1),
                tick_sleep: Duration::from_millis(100),
                component_id: ComponentId::dummy_activity(),
                task_limiter_cell: None,
                executor_id: ExecutorId::generate(),
                retry_config: ComponentRetryConfig::ZERO,
                locking_strategy: LockingStrategy::ByFfqns,
            },
            Box::new(ConstClock(Timestamp::UNIX_EPOCH)),
            Arc::new(FailingLockDb(attempts.clone())),
            CountingSleep(sleeps.clone()),
        );
        while attempts.load(Ordering::Relaxed) < 3 {
            tokio::task::yield_now().await;
        }
        handle.close_outer_task().await.close().await;
        assert!(sleeps.load(Ordering::Relaxed) >= attempts.load(Ordering::Relaxed) - 1);
    }

    #[test]
    fn oversized_activity_result_is_a_permanent_failure() {
        let execution_id = ExecutionId::generate();
        let result = SupportedFunctionReturnValue::Err(Some(WastValWithType {
            value: WastVal::String("secret-result".to_owned()),
            r#type: TypeWrapper::String,
        }));

        let worker_result = ExecTask::enforce_worker_result_limit(
            Ok(WorkerResultOk::RunFinished(RunFinished {
                retval: result,
                version: Version::new(2),
                http_client_traces: None,
            })),
            20,
            &execution_id,
            &FFQN_CHILD,
            ComponentType::Activity,
        );
        let append = ExecTask::worker_result_to_execution_event(
            ComponentType::Activity,
            execution_id.clone(),
            worker_result,
            Timestamp::UNIX_EPOCH,
            None,
            Some(Duration::from_secs(1)),
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap();

        assert_eq!(append.execution_id, execution_id);
        assert_matches!(
            append.primary_event.event,
            ExecutionRequest::Finished {
                retval: SupportedFunctionReturnValue::ExecutionFailure(
                    FinishedExecutionFailure {
                        kind: ExecutionFailureKind::ValueTooLarge,
                        reason: Some(reason),
                        detail: Some(detail),
                    }
                ),
                ..
            } => {
                assert_eq!(reason, "function result exceeds the persisted value limit");
                assert_eq!(detail, "limit: 20 bytes");
            }
        );
    }

    #[test]
    fn oversized_persist_error_is_a_compact_permanent_failure() {
        let failure = FinishedExecutionFailure::from(FatalError::PersistedValueTooLarge {
            value_kind: "persisted history value",
            limit: 512,
        });

        assert_eq!(failure.kind, ExecutionFailureKind::ValueTooLarge);
        assert_eq!(
            failure.reason.as_deref(),
            Some("persisted history value exceeds the persisted value limit")
        );
        assert_eq!(failure.detail.as_deref(), Some("limit: 512 bytes"));
    }

    #[test]
    fn temporary_failure_diagnostics_are_utf8_safely_bounded() {
        let mut append = ExecTask::worker_result_to_execution_event(
            ComponentType::Activity,
            ExecutionId::generate(),
            Err(WorkerError::ActivityTrap {
                reason: "😀".repeat(100),
                trap_kind: TrapKind::Trap,
                detail: Some("secret-detail".repeat(100)),
                version: Version::new(2),
                http_client_traces: None,
            }),
            Timestamp::UNIX_EPOCH,
            None,
            Some(Duration::from_secs(1)),
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap();
        append.enforce_failure_diagnostic_limit(128, &FFQN_CHILD, ComponentType::Activity);

        let (reason, detail) = assert_matches!(
            append.primary_event.event,
            ExecutionRequest::TemporarilyFailed { reason, detail, .. } => (reason, detail)
        );
        let reason = reason.to_string();
        assert!(
            concepts::persisted_value::validate_failure_diagnostics(
                &Some(reason.clone()),
                &detail,
                128,
            )
            .is_ok()
        );
        assert!(reason.contains("...[truncated; original UTF-8 bytes:"));
        assert!(detail.is_none());
    }

    async fn tick_fn<W: Worker + Debug>(
        config: ExecConfig,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        worker: Arc<W>,
        executed_at: Timestamp,
    ) -> Vec<ExecutionId> {
        trace!("Ticking with {worker:?}");
        let ffqns = super::extract_exported_ffqns_noext(worker.as_ref());
        let (executor, _close_tx) = ExecTask::new_test(config, worker, clock_fn, db_pool, ffqns);
        executor
            .tick_test_await(executed_at, RunId::generate())
            .await
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn execute_simple_lifecycle_tick_based(
        database: Database,
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        set_up();
        let created_at = Timestamp::UNIX_EPOCH;
        let (_guard, db_pool, db_close) = database.set_up().await;
        let db_connection = db_pool.connection_test().await.unwrap();
        execute_simple_lifecycle_tick_based_inner(
            db_connection.as_ref(),
            db_pool.clone(),
            Box::new(ConstClock(created_at)),
            locking_strategy,
        )
        .await;
        drop(db_connection);
        db_close.close().await;
    }

    async fn execute_simple_lifecycle_tick_based_inner(
        db_connection: &dyn DbConnectionTest,
        db_pool: Arc<dyn DbPool>,
        clock_fn: Box<dyn ClockFn>,
        locking_strategy: LockingStrategy,
    ) {
        let created_at = clock_fn.now();
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: Duration::from_secs(1),
            tick_sleep: Duration::from_millis(100),
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::ZERO,
            locking_strategy,
        };

        let execution_log = create_and_tick(
            CreateAndTickConfig {
                execution_id: ExecutionId::generate(),
                created_at,
                executed_at: created_at,
            },
            clock_fn,
            db_connection,
            db_pool,
            exec_config,
            Arc::new(SimpleWorker::with_single_result(WorkerResult::Ok(
                WorkerResultOk::RunFinished(RunFinished {
                    retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                    version: Version::new(2),
                    http_client_traces: None,
                }),
            ))),
            tick_fn,
        )
        .await;
        assert_matches!(
            execution_log.events.get(2).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Finished {
                    retval: SupportedFunctionReturnValue::Ok(None),
                    http_client_traces: None,
                    http_response: None
                },
                created_at: _,
                backtrace_id: None,
                version: Version(2),
            }
        );
    }

    #[rstest]
    #[tokio::test]
    async fn execute_simple_lifecycle_task_based_mem(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        set_up();
        let created_at = Timestamp::UNIX_EPOCH;
        let clock_fn = Box::new(ConstClock(created_at));
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: Duration::from_secs(1),
            tick_sleep: Duration::ZERO,
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::ZERO,
            locking_strategy,
        };

        let worker = Arc::new(SimpleWorker::with_single_result(WorkerResult::Ok(
            WorkerResultOk::RunFinished(RunFinished {
                retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                version: Version::new(2),
                http_client_traces: None,
            }),
        )));
        let db_connection = db_pool.connection_test().await.unwrap();

        let execution_log = create_and_tick(
            CreateAndTickConfig {
                execution_id: ExecutionId::generate(),
                created_at,
                executed_at: created_at,
            },
            clock_fn,
            db_connection.as_ref(),
            db_pool,
            exec_config,
            worker,
            tick_fn,
        )
        .await;
        assert_matches!(
            execution_log.events.get(2).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Finished {
                    retval: SupportedFunctionReturnValue::Ok(None),
                    http_client_traces: None,
                    http_response: None
                },
                created_at: _,
                backtrace_id: None,
                version: Version(2),
            }
        );
        db_close.close().await;
    }

    /// The cell is acquired before the lock query, so an executor at capacity locks nothing and
    /// the work stays pending. Locking first and then waiting for capacity would burn the lease
    /// on an execution that never starts.
    #[tokio::test]
    async fn saturated_cell_must_leave_executions_pending() {
        set_up();
        let created_at = Timestamp::UNIX_EPOCH;
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::generate();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: FFQN_SOME,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let cell = Arc::new(tokio::sync::Semaphore::new(1));
        let _occupied = cell.clone().try_acquire_owned().unwrap();
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: Duration::from_secs(1),
            tick_sleep: Duration::ZERO,
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: Some(cell),
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::ZERO,
            locking_strategy: LockingStrategy::ByFfqns,
        };
        let worker = Arc::new(SimpleWorker::with_single_result(WorkerResult::Ok(
            WorkerResultOk::RunFinished(RunFinished {
                retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                version: Version::new(2),
                http_client_traces: None,
            }),
        )));
        tick_fn(
            exec_config,
            Box::new(ConstClock(created_at)),
            db_pool.clone(),
            worker,
            created_at,
        )
        .await;

        let execution_log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(
            1,
            execution_log.events.len(),
            "a saturated cell must not lock: {execution_log:?}"
        );
        assert_matches!(
            execution_log.pending_state,
            concepts::storage::PendingState::PendingAt(_)
        );
        drop(db_connection);
        db_close.close().await;
    }

    struct CreateAndTickConfig {
        execution_id: ExecutionId,
        created_at: Timestamp,
        executed_at: Timestamp,
    }

    async fn create_and_tick<
        W: Worker,
        T: FnMut(ExecConfig, Box<dyn ClockFn>, Arc<dyn DbPool>, Arc<W>, Timestamp) -> F,
        F: Future<Output = Vec<ExecutionId>>,
    >(
        config: CreateAndTickConfig,
        clock_fn: Box<dyn ClockFn>,
        db_connection: &dyn DbConnectionTest,
        db_pool: Arc<dyn DbPool>,
        exec_config: ExecConfig,
        worker: Arc<W>,
        mut tick: T,
    ) -> ExecutionLog {
        // Create an execution
        db_connection
            .create(CreateRequest {
                created_at: config.created_at,
                execution_id: config.execution_id.clone(),
                ffqn: FFQN_SOME,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: config.created_at,
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        // execute!
        tick(exec_config, clock_fn, db_pool, worker, config.executed_at).await;
        let execution_log = db_connection.get(&config.execution_id).await.unwrap();
        debug!("Execution history after tick: {execution_log:?}");
        // check that DB contains Created and Locked events.
        let actually_created_at = assert_matches!(
            execution_log.events.first().unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Created(_),
                created_at: actually_created_at,
                backtrace_id: None,
                version: Version(0),
            }
            => *actually_created_at
        );
        assert_eq!(config.created_at, actually_created_at);
        let locked_at = assert_matches!(
            execution_log.events.get(1).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Locked { .. },
                created_at: locked_at,
                backtrace_id: None,
                version: Version(1),
            } if config.created_at <= *locked_at
            => *locked_at
        );
        assert_matches!(execution_log.events.get(2).unwrap(), ExecutionEvent {
            event: _,
            created_at: executed_at,
            backtrace_id: None,
            version: Version(2),
        } if *executed_at >= locked_at);
        execution_log
    }

    #[rstest]
    #[tokio::test]
    async fn activity_trap_should_trigger_an_execution_retry(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        set_up();
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let retry_exp_backoff = Duration::from_millis(100);
        let retry_config = ComponentRetryConfig {
            max_retries: Some(1),
            retry_exp_backoff,
        };
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: Duration::from_secs(1),
            tick_sleep: Duration::ZERO,
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config,
            locking_strategy,
        };
        let expected_reason = "error reason";
        let expected_detail = "error detail";
        let worker = Arc::new(SimpleWorker::with_single_result(WorkerResult::Err(
            WorkerError::ActivityTrap {
                reason: expected_reason.to_string(),
                trap_kind: concepts::TrapKind::Trap,
                detail: Some(expected_detail.to_string()),
                version: Version::new(2),
                http_client_traces: None,
            },
        )));
        debug!(now = %sim_clock.now(), "Creating an execution that should fail");
        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_log = create_and_tick(
            CreateAndTickConfig {
                execution_id: ExecutionId::generate(),
                created_at: sim_clock.now(),
                executed_at: sim_clock.now(),
            },
            sim_clock.clone_box(),
            db_connection.as_ref(),
            db_pool.clone(),
            exec_config.clone(),
            worker,
            tick_fn,
        )
        .await;
        assert_eq!(3, execution_log.events.len());
        {
            let (reason, detail, at, expires_at) = assert_matches!(
                &execution_log.events.get(2).unwrap(),
                ExecutionEvent {
                    event: ExecutionRequest::TemporarilyFailed {
                        reason,
                        detail,
                        backoff_expires_at,
                        http_client_traces: None,
                    },
                    created_at: at,
                    backtrace_id: None,
                    version: Version(2),
                }
                => (reason, detail, *at, *backoff_expires_at)
            );
            assert_eq!(format!("activity trap: {expected_reason}"), reason.deref());
            assert_eq!(Some(expected_detail), detail.as_deref());
            assert_eq!(at, sim_clock.now());
            assert_eq!(sim_clock.now() + retry_config.retry_exp_backoff, expires_at);
        }
        let worker = Arc::new(SimpleWorker::with_worker_results_rev(Arc::new(
            std::sync::Mutex::new(IndexMap::from([(
                Version::new(4),
                (
                    vec![],
                    WorkerResult::Ok(WorkerResultOk::RunFinished(RunFinished {
                        retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                        version: Version::new(4),
                        http_client_traces: None,
                    })),
                ),
            )])),
        )));
        // noop until `retry_exp_backoff` expires
        assert!(
            tick_fn(
                exec_config.clone(),
                sim_clock.clone_box(),
                db_pool.clone(),
                worker.clone(),
                sim_clock.now(),
            )
            .await
            .is_empty()
        );
        // tick again to finish the execution
        sim_clock.move_time_forward(retry_config.retry_exp_backoff);
        tick_fn(
            exec_config,
            sim_clock.clone_box(),
            db_pool.clone(),
            worker,
            sim_clock.now(),
        )
        .await;
        let execution_log = {
            let db_connection = db_pool.connection_test().await.unwrap();
            db_connection
                .get(&execution_log.execution_id)
                .await
                .unwrap()
        };
        debug!(now = %sim_clock.now(), "Execution history after second tick: {execution_log:?}");
        assert_matches!(
            execution_log.events.get(3).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Locked { .. },
                created_at: at,
                backtrace_id: None,
                version: Version(3),
            } if *at == sim_clock.now()
        );
        assert_matches!(
            execution_log.events.get(4).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Finished {
                    retval: SupportedFunctionReturnValue::Ok(None),
                    http_client_traces: None,
                    http_response: None
                },
                created_at: finished_at,
                backtrace_id: None,
                version: Version(4),
            } if *finished_at == sim_clock.now()
        );
        db_close.close().await;
    }

    #[rstest]
    #[tokio::test]
    async fn activity_trap_should_not_be_retried_if_no_retries_are_set(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        set_up();
        let created_at = Timestamp::UNIX_EPOCH;
        let clock_fn = Box::new(ConstClock(created_at));
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: Duration::from_secs(1),
            tick_sleep: Duration::ZERO,
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::ZERO,
            locking_strategy,
        };

        let reason = "error reason";
        let expected_reason = format!("activity trap: {reason}");
        let expected_detail = "error detail";
        let worker = Arc::new(SimpleWorker::with_single_result(WorkerResult::Err(
            WorkerError::ActivityTrap {
                reason: reason.to_string(),
                trap_kind: concepts::TrapKind::Trap,
                detail: Some(expected_detail.to_string()),
                version: Version::new(2),
                http_client_traces: None,
            },
        )));
        let execution_log = create_and_tick(
            CreateAndTickConfig {
                execution_id: ExecutionId::generate(),
                created_at,
                executed_at: created_at,
            },
            clock_fn,
            db_pool.connection_test().await.unwrap().as_ref(),
            db_pool.clone(),
            exec_config.clone(),
            worker,
            tick_fn,
        )
        .await;
        assert_eq!(3, execution_log.events.len());
        let (reason, kind, detail) = assert_matches!(
            &execution_log.events.get(2).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::Finished{
                    retval: SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure{reason, kind, detail}),
                    http_client_traces: None,
                    http_response: None
                },
                created_at: at,
                backtrace_id: None,
                version: Version(2),
            } if *at == created_at
            => (reason, kind, detail)
        );

        assert_eq!(Some(expected_reason), *reason);
        assert_eq!(Some(expected_detail), detail.as_deref());
        assert_eq!(ExecutionFailureKind::Uncategorized, *kind);

        db_close.close().await;
    }

    #[rstest]
    #[tokio::test]
    async fn child_execution_permanently_failed_should_notify_parent_permanent_failure(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        let worker_error = WorkerError::ActivityTrap {
            reason: "error reason".to_string(),
            trap_kind: TrapKind::Trap,
            detail: Some("detail".to_string()),
            version: Version::new(2),
            http_client_traces: None,
        };
        let expected_child_err = FinishedExecutionFailure {
            kind: ExecutionFailureKind::Uncategorized,
            reason: Some("activity trap: error reason".to_string()),
            detail: Some("detail".to_string()),
        };
        child_execution_permanently_failed_should_notify_parent(
            WorkerResult::Err(worker_error),
            expected_child_err,
            locking_strategy,
        )
        .await;
    }

    #[rstest]
    #[tokio::test]
    async fn child_execution_permanently_failed_handled_by_watcher_should_notify_parent_timeout(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        let expected_child_err = FinishedExecutionFailure {
            kind: ExecutionFailureKind::TimedOut,
            reason: None,
            detail: None,
        };
        child_execution_permanently_failed_should_notify_parent(
            WorkerResult::Ok(WorkerResultOk::DbUpdatedByWorkerOrWatcher),
            expected_child_err,
            locking_strategy,
        )
        .await;
    }

    async fn child_execution_permanently_failed_should_notify_parent(
        worker_result: WorkerResult,
        expected_child_err: FinishedExecutionFailure,
        locking_strategy: LockingStrategy,
    ) {
        use concepts::storage::JoinSetResponseEventOuter;
        const LOCK_EXPIRY: Duration = Duration::from_secs(1);

        set_up();
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;

        let parent_worker = Arc::new(SimpleWorker::with_single_result(WorkerResult::Ok(
            WorkerResultOk::DbUpdatedByWorkerOrWatcher,
        )));
        let parent_execution_id = ExecutionId::generate();
        db_pool
            .connection()
            .await
            .unwrap()
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: parent_execution_id.clone(),
                ffqn: FFQN_SOME,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        let parent_executor_id = ExecutorId::generate();
        tick_fn(
            ExecConfig {
                batch_size: 1,
                lock_expiry: LOCK_EXPIRY,
                tick_sleep: Duration::ZERO,
                component_id: ComponentId::dummy_activity(),
                task_limiter_cell: None,
                executor_id: parent_executor_id,
                retry_config: ComponentRetryConfig::ZERO,
                locking_strategy,
            },
            sim_clock.clone_box(),
            db_pool.clone(),
            parent_worker,
            sim_clock.now(),
        )
        .await;

        let join_set_id = JoinSetId::new(JoinSetKind::OneOff, StrVariant::empty()).unwrap();
        let child_execution_id = parent_execution_id.next_level(&join_set_id);
        // executor does not append anything, this should have been written by the worker:
        {
            let params = Params::empty();
            let child = CreateRequest {
                created_at: sim_clock.now(),
                execution_id: ExecutionId::Derived(child_execution_id.clone()),
                ffqn: FFQN_CHILD,
                params: params.clone(),
                parent: Some((parent_execution_id.clone(), join_set_id.clone())),
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            };
            let current_time = sim_clock.now();
            let join_set = AppendRequest {
                created_at: current_time,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetCreate {
                        join_set_id: join_set_id.clone(),
                    },
                },
            };
            let child_exec_req = AppendRequest {
                created_at: current_time,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetRequest {
                        join_set_id: join_set_id.clone(),
                        request: JoinSetRequest::ChildExecutionRequest {
                            child_execution_id: child_execution_id.clone(),
                            target_ffqn: FFQN_CHILD,
                            params: concepts::storage::PersistedParams::Inline(params),
                            params_hash: None,
                            result: Ok(()),
                        },
                    },
                },
            };
            let join_next = AppendRequest {
                created_at: current_time,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinNext {
                        join_set_id: join_set_id.clone(),
                        run_expires_at: sim_clock.now(),
                        closing: false,
                        requested_ffqn: Some(FFQN_CHILD),
                    },
                },
            };
            db_pool
                .connection()
                .await
                .unwrap()
                .append_batch_create_new_execution(
                    current_time,
                    vec![join_set, child_exec_req, join_next],
                    parent_execution_id.clone(),
                    Version::new(2),
                    vec![child],
                    vec![],
                )
                .await
                .unwrap();
        }

        let child_worker =
            Arc::new(SimpleWorker::with_single_result(worker_result).with_ffqn(FFQN_CHILD));

        // execute the child
        tick_fn(
            ExecConfig {
                batch_size: 1,
                lock_expiry: LOCK_EXPIRY,
                tick_sleep: Duration::ZERO,
                component_id: ComponentId::dummy_activity(),
                task_limiter_cell: None,
                executor_id: ExecutorId::generate(),
                retry_config: ComponentRetryConfig::ZERO,
                locking_strategy,
            },
            sim_clock.clone_box(),
            db_pool.clone(),
            child_worker,
            sim_clock.now(),
        )
        .await;
        if matches!(expected_child_err.kind, ExecutionFailureKind::TimedOut) {
            // In case of timeout, let the timers watcher handle it
            sim_clock.move_time_forward(LOCK_EXPIRY);
            expired_timers_watcher::tick(
                db_pool.connection().await.unwrap().as_ref(),
                sim_clock.now(),
            )
            .await
            .unwrap();
        }
        let child_log = db_pool
            .connection_test()
            .await
            .unwrap()
            .get(&ExecutionId::Derived(child_execution_id.clone()))
            .await
            .unwrap();
        assert!(child_log.pending_state.is_finished());
        assert_eq!(
            Version(2),
            child_log.next_version,
            "created = 0, locked = 1, with_single_result = 2"
        );
        assert_eq!(
            ExecutionRequest::Finished {
                retval: SupportedFunctionReturnValue::ExecutionFailure(expected_child_err),
                http_client_traces: None,
                http_response: None,
            },
            child_log.last_event().event
        );
        let parent_log = db_pool
            .connection_test()
            .await
            .unwrap()
            .get(&parent_execution_id)
            .await
            .unwrap();
        assert_matches!(
            parent_log.pending_state,
            PendingState::PendingAt(PendingStatePendingAt {
                scheduled_at,
                last_lock: Some(LockedBy { executor_id: found_executor_id, run_id: _}),
            }) if scheduled_at == sim_clock.now() && found_executor_id == parent_executor_id,
            "parent should be back to pending"
        );
        let (found_join_set_id, found_child_execution_id, child_finished_version, found_result) = assert_matches!(
            parent_log.responses.last().map(|resp| &resp.event),
            Some(JoinSetResponseEventOuter{
                created_at: at,
                event: JoinSetResponseEvent{
                    join_set_id: found_join_set_id,
                    event: JoinSetResponse::ChildExecutionFinished {
                        child_execution_id: found_child_execution_id,
                        finished_version,
                        result: found_result,
                    }
                }
            })
             if *at == sim_clock.now()
            => (found_join_set_id, found_child_execution_id, finished_version, found_result)
        );
        assert_eq!(join_set_id, *found_join_set_id);
        assert_eq!(child_execution_id, *found_child_execution_id);
        assert_eq!(child_log.next_version, *child_finished_version);
        assert_matches!(
            found_result,
            SupportedFunctionReturnValue::ExecutionFailure(_)
        );

        db_close.close().await;
    }

    #[derive(Clone, Debug)]
    struct SleepyWorker {
        duration: Duration,
        result: SupportedFunctionReturnValue,
        exported: [FunctionMetadata; 1],
    }

    #[async_trait]
    impl Worker for SleepyWorker {
        async fn run(&self, ctx: WorkerContext) -> WorkerResult {
            tokio::time::sleep(self.duration).await;
            WorkerResult::Ok(WorkerResultOk::RunFinished(RunFinished {
                retval: self.result.clone(),
                version: ctx.version,
                http_client_traces: None,
            }))
        }

        fn exported_functions_noext(&self) -> &[FunctionMetadata] {
            &self.exported
        }
    }

    #[rstest]
    #[tokio::test]
    async fn hanging_lock_should_be_cleaned_and_execution_retried(
        #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
        locking_strategy: LockingStrategy,
    ) {
        set_up();
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let lock_expiry = Duration::from_millis(100);
        let timeout_duration = Duration::from_millis(300);
        let retry_config = ComponentRetryConfig {
            max_retries: Some(1),
            retry_exp_backoff: timeout_duration,
        };
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry,
            tick_sleep: Duration::ZERO,
            component_id: ComponentId::dummy_activity(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config,
            locking_strategy,
        };

        let worker = Arc::new(SleepyWorker {
            duration: lock_expiry + Duration::from_millis(1), // sleep more than allowed by the lock expiry
            result: SUPPORTED_RETURN_VALUE_OK_EMPTY,
            exported: [FunctionMetadata {
                ffqn: FFQN_SOME,
                parameter_types: ParameterTypes::default(),
                return_type: RETURN_TYPE_DUMMY,
                extension: None,
                submittable: true,
            }],
        });
        // Create an execution
        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: FFQN_SOME,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let ffqns = super::extract_exported_ffqns_noext(worker.as_ref());
        let (executor, _close_tx) = ExecTask::new_test(
            exec_config.clone(),
            worker,
            sim_clock.clone_box(),
            db_pool.clone(),
            ffqns,
        );
        let db_exec = db_pool.db_exec_conn().await.unwrap();
        let mut first_execution_progress = executor
            .tick(
                db_exec.as_ref(),
                sim_clock.now(),
                RunId::generate(),
                DEPLOYMENT_ID_DUMMY,
            )
            .await
            .unwrap();
        assert_eq!(1, first_execution_progress.executions.len());
        // Started hanging, wait for lock expiry.
        sim_clock.move_time_forward(lock_expiry);
        // cleanup should be called
        let now_after_first_lock_expiry = sim_clock.now();
        {
            debug!(now = %now_after_first_lock_expiry, "Expecting an expired lock");
            let cleanup_progress = executor
                .tick(
                    db_pool.db_exec_conn().await.unwrap().as_ref(),
                    now_after_first_lock_expiry,
                    RunId::generate(),
                    DEPLOYMENT_ID_DUMMY,
                )
                .await
                .unwrap();
            assert!(cleanup_progress.executions.is_empty());
        }
        {
            let expired_locks = expired_timers_watcher::tick(
                db_pool.connection().await.unwrap().as_ref(),
                now_after_first_lock_expiry,
            )
            .await
            .unwrap()
            .expired_locks;
            assert_eq!(1, expired_locks);
        }
        assert!(
            !first_execution_progress
                .executions
                .pop()
                .unwrap()
                .1
                .is_finished()
        );

        let execution_log = db_connection.get(&execution_id).await.unwrap();
        let expected_first_timeout_expiry = now_after_first_lock_expiry + timeout_duration;
        assert_matches!(
            &execution_log.events.get(2).unwrap(),
            ExecutionEvent {
                event: ExecutionRequest::TemporarilyTimedOut { backoff_expires_at, .. },
                created_at: at,
                backtrace_id: None,
                version: Version(2),
            } if *at == now_after_first_lock_expiry && *backoff_expires_at == expected_first_timeout_expiry
        );
        assert_matches!(
            execution_log.pending_state,
            PendingState::PendingAt(PendingStatePendingAt {
                scheduled_at: found_scheduled_by,
                last_lock: Some(LockedBy {
                    executor_id: found_executor_id,
                    run_id: _,
                }),
            }) if found_scheduled_by == expected_first_timeout_expiry && found_executor_id == exec_config.executor_id
        );
        sim_clock.move_time_forward(timeout_duration);
        let now_after_first_timeout = sim_clock.now();
        debug!(now = %now_after_first_timeout, "Second execution should hang again and result in a permanent timeout");

        let mut second_execution_progress = executor
            .tick(
                db_pool.db_exec_conn().await.unwrap().as_ref(),
                now_after_first_timeout,
                RunId::generate(),
                DEPLOYMENT_ID_DUMMY,
            )
            .await
            .unwrap();
        assert_eq!(1, second_execution_progress.executions.len());

        // Started hanging, wait for lock expiry.
        sim_clock.move_time_forward(lock_expiry);
        // cleanup should be called
        let now_after_second_lock_expiry = sim_clock.now();
        debug!(now = %now_after_second_lock_expiry, "Expecting the second lock to be expired");
        {
            let cleanup_progress = executor
                .tick(
                    db_pool.db_exec_conn().await.unwrap().as_ref(),
                    now_after_second_lock_expiry,
                    RunId::generate(),
                    DEPLOYMENT_ID_DUMMY,
                )
                .await
                .unwrap();
            assert!(cleanup_progress.executions.is_empty());
        }
        {
            let expired_locks = expired_timers_watcher::tick(
                db_pool.connection().await.unwrap().as_ref(),
                now_after_second_lock_expiry,
            )
            .await
            .unwrap()
            .expired_locks;
            assert_eq!(1, expired_locks);
        }
        assert!(
            !second_execution_progress
                .executions
                .pop()
                .unwrap()
                .1
                .is_finished()
        );

        drop(db_connection);
        drop(executor);
        db_close.close().await;
    }

    /// Its cancellation is requested once it can no longer be interrupted.
    struct CancelledWhileFinishingWorker {
        db_pool: Arc<dyn DbPool>,
        cancelled_at: Timestamp,
        result: SupportedFunctionReturnValue,
        http_client_traces: Vec<HttpClientTrace>,
        exported: [FunctionMetadata; 1],
    }

    #[async_trait]
    impl Worker for CancelledWhileFinishingWorker {
        async fn run(&self, ctx: WorkerContext) -> WorkerResult {
            let outcome = self
                .db_pool
                .connection()
                .await
                .unwrap()
                .append_activity_cancellation_requested(&ctx.execution_id, self.cancelled_at)
                .await
                .unwrap();
            assert_eq!(CancelOutcome::CancelRequested, outcome);
            WorkerResult::Ok(WorkerResultOk::RunFinished(RunFinished {
                retval: self.result.clone(),
                version: ctx.version,
                http_client_traces: Some(self.http_client_traces.clone()),
            }))
        }

        fn exported_functions_noext(&self) -> &[FunctionMetadata] {
            &self.exported
        }
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn activity_cancelled_while_finishing_should_not_wait_for_lock_expiry(
        database: Database,
        #[values(
            SUPPORTED_RETURN_VALUE_OK_EMPTY,
            SupportedFunctionReturnValue::Err(None)
        )]
        result: SupportedFunctionReturnValue,
    ) {
        set_up();
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let http_client_traces = vec![HttpClientTrace {
            req: RequestTrace {
                sent_at: sim_clock.now(),
                uri: "http://localhost/".to_string(),
                method: "POST".to_string(),
            },
            resp: None,
        }];
        let worker = Arc::new(CancelledWhileFinishingWorker {
            db_pool: db_pool.clone(),
            cancelled_at: sim_clock.now(),
            result,
            http_client_traces: http_client_traces.clone(),
            exported: [FunctionMetadata {
                ffqn: FFQN_SOME,
                parameter_types: ParameterTypes::default(),
                return_type: RETURN_TYPE_DUMMY,
                extension: None,
                submittable: true,
            }],
        });
        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: FFQN_SOME,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: ComponentId::dummy_activity(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        let ffqns = super::extract_exported_ffqns_noext(worker.as_ref());
        let (executor, _close_tx) = ExecTask::new_test(
            ExecConfig {
                batch_size: 1,
                lock_expiry: Duration::from_secs(120),
                tick_sleep: Duration::ZERO,
                component_id: ComponentId::dummy_activity(),
                task_limiter_cell: None,
                executor_id: ExecutorId::generate(),
                retry_config: ComponentRetryConfig {
                    max_retries: Some(1),
                    retry_exp_backoff: Duration::from_secs(1),
                },
                locking_strategy: LockingStrategy::ByFfqns,
            },
            worker,
            sim_clock.clone_box(),
            db_pool.clone(),
            ffqns,
        );
        let executed = executor
            .tick_test_await(sim_clock.now(), RunId::generate())
            .await;
        assert_eq!(vec![execution_id.clone()], executed);

        let log = db_connection.get(&execution_id).await.unwrap();
        assert_matches!(
            log.last_event().event,
            ExecutionRequest::Finished {
                retval: SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                    kind: ExecutionFailureKind::Cancelled,
                    ..
                }),
                http_client_traces: Some(ref found),
                ..
            } if *found == http_client_traces
        );

        drop(db_connection);
        drop(executor);
        db_close.close().await;
    }
}

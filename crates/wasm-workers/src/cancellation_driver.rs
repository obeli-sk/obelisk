//! Cancellation driver: advances `cancelling` executions to `Finished(Cancelled)`.
//!
//! A cancelling row bars every WASM worker (the pick-up queries filter it out), so
//! its structured-concurrency close cannot be worker-run. This singleton,
//! digest-agnostic tick-poll task advances each one out of band, purely from the
//! persisted log (it runs no WASM, so it also works on stuck executions).
//!
//! Per cancelling workflow, one close-step: reconstruct the open child executions
//! and delays from the log, cancel leaf activities/delays and signal cancellable
//! children, and once every child or delay has a response append
//! `Finished(Cancelled)` (responding to the parent). Cancelling activities are
//! finalized here only when not locked, or after their lock lease expires; the
//! local activity worker owns the prompt path.

use crate::activity::cancel_registry::CancelRegistry;
use concepts::{
    ComponentType, ExecutionFailureKind, ExecutionId, FinishedExecutionFailure,
    SupportedFunctionReturnValue,
    prefixed_ulid::ExecutionIdDerived,
    storage::{
        self, AppendEventsToExecution, AppendRequest, AppendResponseToExecution, DbConnection,
        DbErrorRead, DbErrorWrite, DbPool, ExecutionLog, ExecutionRequest, HistoryEvent,
        JoinSetRequest, PendingState, PendingStateCancelling, Version,
    },
    time::{ClockFn, Sleep},
};
use db_common::{
    JoinSetCancellable, JoinSetCloseCancellations, JoinSetOpenTracker, JoinSetOpenTrackerError,
    JoinSetResponseId,
};
use executor::AbortOnDropHandle;
use jiff::Timestamp;
use std::{collections::HashMap, collections::HashSet, sync::Arc, time::Duration};
use tracing::{debug, warn};

#[derive(Debug, thiserror::Error)]
enum CloseStepError {
    #[error(transparent)]
    Read(#[from] DbErrorRead),
    #[error(transparent)]
    Write(#[from] DbErrorWrite),
    #[error(transparent)]
    Reconstruct(#[from] ReconstructError),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ReconstructError {
    #[error(transparent)]
    Read(#[from] DbErrorRead),
    #[error("open join-set reconstruction failed: {0}")]
    OpenTracker(#[from] JoinSetOpenTrackerError),
}

/// Join-set state rebuilt from the persisted log without running WASM.
pub(crate) struct ReconstructedJoinSets {
    /// Still-unawaited members per join set.
    pub(crate) tracker: JoinSetOpenTracker,
    /// Responses in cursor order.
    pub(crate) responses: Vec<JoinSetResponseId>,
}

/// Rebuild open join sets from the log's history followed by `extra_history`.
pub(crate) async fn reconstruct_join_sets(
    conn: &dyn DbConnection,
    log: &ExecutionLog,
    extra_history: &[HistoryEvent],
) -> Result<ReconstructedJoinSets, ReconstructError> {
    let history: Vec<HistoryEvent> = log
        .event_history()
        .map(|(event, _version)| event)
        .chain(extra_history.iter().cloned())
        .collect();
    let mut responses = Vec::with_capacity(log.responses.len());
    let mut tracker_responses = Vec::with_capacity(log.responses.len());
    for response in &log.responses {
        let response_id = JoinSetResponseId::from(&response.event.event.event);
        responses.push(response_id.clone());
        tracker_responses.push((response.event.event.join_set_id.clone(), response_id));
    }
    // Resolve each child's component type (activity vs workflow) from its Created event.
    let child_component_types = resolve_child_component_types(conn, &history).await?;
    let tracker = JoinSetOpenTracker::reconstruct(history, tracker_responses, |child_id| {
        *child_component_types
            .get(child_id)
            .expect("every open child was resolved above")
    })?;
    Ok(ReconstructedJoinSets { tracker, responses })
}

pub struct CancellationDriver;

impl CancellationDriver {
    #[must_use]
    pub fn spawn(
        db_pool: Arc<dyn DbPool>,
        cancel_registry: CancelRegistry,
        clock_fn: Box<dyn ClockFn>,
        sleep: impl Sleep + Clone + 'static,
        tick_sleep: Duration,
        batch_size: u32,
    ) -> AbortOnDropHandle {
        AbortOnDropHandle::new(
            utils::spawn::spawn_named("cancellation_driver", async move {
                debug!("Spawned the cancellation driver");
                // Child executions (activities/workflows) whose cancellation was
                // already requested by this process. Avoids needless DB interactions as further cancellation
                // requests are skipped.
                let mut cancellation_requested_inflight: HashSet<ExecutionIdDerived> =
                    HashSet::new();
                loop {
                    match db_pool.connection().await {
                        Ok(conn) => {
                            tick(
                                conn.as_ref(),
                                &cancel_registry,
                                clock_fn.now(),
                                batch_size,
                                &mut cancellation_requested_inflight,
                            )
                            .await;
                        }
                        Err(err) => warn!("Cannot obtain a db connection - {err:?}"),
                    }
                    sleep.sleep(tick_sleep).await;
                }
            })
            .abort_handle(),
        )
    }
}

async fn tick(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    now: Timestamp,
    batch_size: u32,
    cancellation_requested_inflight: &mut HashSet<ExecutionIdDerived>,
) {
    let ids = match conn.get_cancelling(batch_size).await {
        Ok(ids) => ids,
        Err(err) => {
            warn!("Cannot select cancelling executions - {err:?}");
            return;
        }
    };
    for execution_id in ids {
        if let Err(err) = close_step(
            conn,
            cancel_registry,
            &execution_id,
            now,
            cancellation_requested_inflight,
        )
        .await
        {
            debug!(%execution_id, "Cancellation close-step failed, retrying next tick - {err:?}");
        }
    }
}

#[cfg(test)]
pub(crate) async fn tick_test(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    now: Timestamp,
) {
    let mut cancellation_requested = HashSet::new();
    tick(conn, cancel_registry, now, 10, &mut cancellation_requested).await;
}

/// Advance one cancelling execution by a single close-step.
async fn close_step(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    execution_id: &ExecutionId,
    now: Timestamp,
    cancellation_requested_inflight: &mut HashSet<ExecutionIdDerived>,
) -> Result<(), CloseStepError> {
    let log = conn.get(execution_id).await?;
    if log.component_type.is_activity() {
        activity_finish_if_expired(conn, &log, now).await
    } else {
        close_workflow_step(
            conn,
            cancel_registry,
            &log,
            now,
            cancellation_requested_inflight,
        )
        .await
    }
}

async fn activity_finish_if_expired(
    conn: &dyn DbConnection,
    log: &ExecutionLog,
    now: Timestamp,
) -> Result<(), CloseStepError> {
    if let PendingState::Cancelling(PendingStateCancelling::Locked(locked)) = &log.pending_state
        && locked.lock_expires_at > now
    {
        return Ok(());
    }
    append_finish_cancelled(conn, log, Vec::new(), now).await?;
    Ok(())
}

async fn close_workflow_step(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    log: &ExecutionLog,
    now: Timestamp,
    cancellation_requested_inflight: &mut HashSet<ExecutionIdDerived>,
) -> Result<(), CloseStepError> {
    let ReconstructedJoinSets { tracker, responses } =
        reconstruct_join_sets(conn, log, &[]).await?;
    let responded: HashSet<JoinSetResponseId> = responses.into_iter().collect();

    let mut unresponded = Vec::new();
    for members in tracker.open_join_sets().values() {
        for (response_id, member) in members {
            if responded.contains(response_id) {
                // Response landed.
                if let JoinSetResponseId::ChildExecutionId(child_id) = response_id {
                    cancellation_requested_inflight.remove(child_id);
                }
            } else {
                unresponded.push((response_id.clone(), member.clone()));
            }
        }
    }

    if !unresponded.is_empty() {
        let cancellations = JoinSetCloseCancellations::classify(unresponded.into_iter(), now);
        let Some(cancellations) = &cancellations else {
            unreachable!("checked that unresponded is not empty")
        };
        for cancellable in cancellations.iterate_in_cancellation_order() {
            cancel_or_finish_delays_and_activities(
                conn,
                cancel_registry,
                cancellable,
                now,
                cancellation_requested_inflight,
            )
            .await?;
        }
        for child_id in cancellations.cancellable_child_workflow_ids() {
            signal_cancellable_child_workflow(conn, child_id, now, cancellation_requested_inflight)
                .await?;
        }
        Ok(())
    } else {
        // Done. Pair each response driven during cancellation with a synthetic closing `JoinNext`.
        let closing_join_nexts = build_closing_join_nexts(&tracker, now);
        append_finish_cancelled(conn, log, closing_join_nexts, now)
            .await
            .map_err(CloseStepError::from)
    }
}

/// One closing `JoinNext` per still-open join-set member, matching the per-member
/// count a worker-run close appends so responses pair 1:1.
fn build_closing_join_nexts(tracker: &JoinSetOpenTracker, now: Timestamp) -> Vec<AppendRequest> {
    let mut reqs = Vec::new();
    for (join_set_id, members) in tracker.open_join_sets() {
        for _ in 0..members.len() {
            reqs.push(AppendRequest {
                created_at: now,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinNext {
                        join_set_id: join_set_id.clone(),
                        run_expires_at: now,
                        requested_ffqn: None,
                        closing: true,
                    },
                },
            });
        }
    }
    reqs
}

async fn resolve_child_component_types(
    conn: &dyn DbConnection,
    history: &[HistoryEvent],
) -> Result<HashMap<ExecutionIdDerived, ComponentType>, DbErrorRead> {
    let mut types = HashMap::new();
    for event in history {
        if let HistoryEvent::JoinSetRequest {
            request:
                JoinSetRequest::ChildExecutionRequest {
                    child_execution_id,
                    result: Ok(()),
                    ..
                },
            ..
        } = event
            && !types.contains_key(child_execution_id)
        {
            let create_req = conn
                .get_create_request(&ExecutionId::Derived(child_execution_id.clone()))
                .await?;
            types.insert(
                child_execution_id.clone(),
                create_req.component_id.component_type,
            );
        }
    }
    Ok(types)
}

/// Only `Activity` is asynchronous (the locked worker owns the finish), so only it
/// is deduped via `cancellation_requested_inflight`; delay/stub cancellation
/// resolves inline in this same call.
async fn cancel_or_finish_delays_and_activities(
    conn: &dyn DbConnection,
    cancel_registry: &CancelRegistry,
    cancellable: &JoinSetCancellable,
    now: Timestamp,
    cancellation_requested_inflight: &mut HashSet<ExecutionIdDerived>,
) -> Result<(), DbErrorWrite> {
    match cancellable {
        JoinSetCancellable::Delay(delay_id) => {
            storage::cancel_delay(conn, delay_id.clone(), now).await?;
        }
        JoinSetCancellable::Activity(child_id) => {
            if !cancellation_requested_inflight.contains(child_id) {
                let child = ExecutionId::Derived(child_id.clone());
                cancel_registry
                    .request_activity_cancellation(conn, &child, now)
                    .await?;
                cancellation_requested_inflight.insert(child_id.clone());
            } // avoid needless db interaction if cancellation was already requested.
        }
        JoinSetCancellable::Stub(execution_id) => {
            storage::cancel_stub_execution_ignoring_conflict(conn, execution_id.clone(), now)
                .await?;
        }
    }
    Ok(())
}

/// Signal one cancellable workflow child. It is not finished here; its own
/// cancellation close will append the response that lets this workflow finish.
async fn signal_cancellable_child_workflow(
    conn: &dyn DbConnection,
    child_id: &ExecutionIdDerived,
    now: Timestamp,
    cancellation_requested: &mut HashSet<ExecutionIdDerived>,
) -> Result<(), DbErrorWrite> {
    if cancellation_requested.contains(child_id) {
        return Ok(());
    }
    let child = ExecutionId::Derived(child_id.clone());
    conn.append_cancel_workflow_requested_with_retries(&child, now)
        .await?;
    cancellation_requested.insert(child_id.clone());
    Ok(())
}

/// Append the synthetic closing `JoinNext`s followed by `Finished(Cancelled)` in a
/// single atomic batch, responding to the parent if this is a child. Batching keeps
/// the terminal transition all-or-nothing: a partial write would leave the row still
/// `Cancelling` and the next tick would append the `JoinNext`s again.
async fn append_finish_cancelled(
    conn: &dyn DbConnection,
    log: &ExecutionLog,
    closing_join_nexts: Vec<AppendRequest>,
    now: Timestamp,
) -> Result<(), DbErrorWrite> {
    let retval = SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
        reason: None,
        kind: ExecutionFailureKind::Cancelled,
        detail: None,
    });
    let batch_start_version = log.next_version.clone();
    // `Finished` is appended after the closing `JoinNext`s, so the parent response
    // points at that later version.
    let finished_version = Version(
        batch_start_version.0
            + u32::try_from(closing_join_nexts.len()).expect("open member count fits in u32"),
    );
    let mut batch = closing_join_nexts;
    batch.push(AppendRequest {
        created_at: now,
        event: ExecutionRequest::Finished {
            retval: retval.clone(),
            http_client_traces: None,
            http_response: None,
        },
    });
    if let ExecutionId::Derived(derived) = &log.execution_id {
        let (parent_execution_id, join_set_id) = derived.split_to_parts();
        conn.append_batch_respond_to_parent(
            AppendEventsToExecution {
                execution_id: log.execution_id.clone(),
                version: batch_start_version,
                batch,
            },
            AppendResponseToExecution {
                parent_execution_id,
                created_at: now,
                join_set_id,
                child_execution_id: derived.clone(),
                finished_version,
                result: retval,
            },
            now,
        )
        .await?;
    } else {
        conn.append_batch(now, batch, log.execution_id.clone(), batch_start_version)
            .await?;
    }
    debug!(execution_id = %log.execution_id, "Cancellation finished");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use concepts::prefixed_ulid::{DEPLOYMENT_ID_DUMMY, ExecutorId, RunId};
    use concepts::storage::{CreateRequest, DbPoolCloseable, JoinSetRequest, Locked, PendingState};
    use concepts::{ComponentId, ComponentRetryConfig, JoinSetId, JoinSetKind, Params, StrVariant};
    use db_tests::{CANCELLABLE_FFQN, Database};
    use test_utils::sim_clock::SimClock;

    /// A cancelling parent recursively cancels its child and finishes only once the
    /// child's `Cancelled` response lands: the driver advances a whole subtree across
    /// ticks with no worker running any WASM.
    #[tokio::test]
    async fn driver_cancels_subtree_and_finishes_cancelled() {
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let conn = db_pool.connection().await.unwrap();
        let cancel_registry = CancelRegistry::new();
        let now = sim_clock.now();

        let create = |execution_id: ExecutionId| CreateRequest {
            created_at: now,
            execution_id,
            ffqn: CANCELLABLE_FFQN,
            params: Params::empty(),
            parent: None,
            metadata: concepts::ExecutionMetadata::empty(),
            scheduled_at: now,
            component_id: ComponentId::dummy_workflow(),
            deployment_id: DEPLOYMENT_ID_DUMMY,
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: u64::MAX,
        };

        // Cancellable parent blocked on a join set holding a cancellable child.
        let parent_id = ExecutionId::generate();
        let version = conn.create(create(parent_id.clone())).await.unwrap();
        let join_set_id = JoinSetId::new(JoinSetKind::OneOff, StrVariant::empty()).unwrap();
        let version = conn
            .append(
                parent_id.clone(),
                version,
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::HistoryEvent {
                        event: HistoryEvent::JoinSetCreate {
                            join_set_id: join_set_id.clone(),
                        },
                    },
                },
            )
            .await
            .unwrap();
        let child_id = parent_id.next_level(&join_set_id);
        let version = conn
            .append(
                parent_id.clone(),
                version,
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::HistoryEvent {
                        event: HistoryEvent::JoinSetRequest {
                            join_set_id: join_set_id.clone(),
                            request: JoinSetRequest::ChildExecutionRequest {
                                child_execution_id: child_id.clone(),
                                target_ffqn: CANCELLABLE_FFQN,
                                params: concepts::storage::PersistedParams::Inline(Params::empty()),
                                params_hash: Some(concepts::persisted_value::compact_json_sha256(
                                    &Params::empty(),
                                )),
                                result: Ok(()),
                            },
                        },
                    },
                },
            )
            .await
            .unwrap();
        conn.create(create(ExecutionId::Derived(child_id.clone())))
            .await
            .unwrap();
        conn.append(
            parent_id.clone(),
            version,
            AppendRequest {
                created_at: now,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinNext {
                        join_set_id: join_set_id.clone(),
                        run_expires_at: now,
                        closing: false,
                        requested_ffqn: Some(CANCELLABLE_FFQN),
                    },
                },
            },
        )
        .await
        .unwrap();
        conn.append_cancel_workflow_requested(&parent_id, now)
            .await
            .unwrap();

        // A handful of ticks drives: parent signals child, child finishes and responds,
        // parent then finishes.
        let mut cancellation_requested = HashSet::new();
        for _ in 0..5 {
            tick(
                conn.as_ref(),
                &cancel_registry,
                now,
                10,
                &mut cancellation_requested,
            )
            .await;
        }

        for id in [ExecutionId::Derived(child_id), parent_id] {
            let log = conn.get(&id).await.unwrap();
            assert_matches::assert_matches!(
                log.pending_state,
                PendingState::Finished(_),
                "{id} should be finished"
            );
            assert_matches::assert_matches!(
                log.as_finished_result(),
                Some(SupportedFunctionReturnValue::ExecutionFailure(
                    FinishedExecutionFailure {
                        kind: ExecutionFailureKind::Cancelled,
                        ..
                    }
                )),
                "{id} should be cancelled"
            );
        }
        assert!(conn.get_cancelling(10).await.unwrap().is_empty());
        drop(conn);
        db_close.close().await;
    }

    /// A cancelling workflow with an unawaited join-set member gets a synthetic
    /// closing `JoinNext` appended alongside `Finished(Cancelled)`, so every response
    /// driven during cancellation pairs 1:1 with a `JoinNext` (what the UI zips on).
    #[tokio::test]
    async fn driver_appends_closing_join_next_for_unawaited_member() {
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let conn = db_pool.connection().await.unwrap();
        let cancel_registry = CancelRegistry::new();
        let now = sim_clock.now();

        let create = |execution_id: ExecutionId| CreateRequest {
            created_at: now,
            execution_id,
            ffqn: CANCELLABLE_FFQN,
            params: Params::empty(),
            parent: None,
            metadata: concepts::ExecutionMetadata::empty(),
            scheduled_at: now,
            component_id: ComponentId::dummy_workflow(),
            deployment_id: DEPLOYMENT_ID_DUMMY,
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: u64::MAX,
        };

        // Parent with two cancellable children in one join set, awaiting only the
        // first: the second is unawaited, so its Cancelled response has no `JoinNext`.
        let parent_id = ExecutionId::generate();
        let mut version = conn.create(create(parent_id.clone())).await.unwrap();
        let join_set_id = JoinSetId::new(JoinSetKind::Named, StrVariant::from("js")).unwrap();
        version = conn
            .append(
                parent_id.clone(),
                version,
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::HistoryEvent {
                        event: HistoryEvent::JoinSetCreate {
                            join_set_id: join_set_id.clone(),
                        },
                    },
                },
            )
            .await
            .unwrap();
        let child_ids = [
            parent_id.next_level(&join_set_id),
            parent_id.next_level(&join_set_id).get_incremented(),
        ];
        for child_id in &child_ids {
            version = conn
                .append(
                    parent_id.clone(),
                    version,
                    AppendRequest {
                        created_at: now,
                        event: ExecutionRequest::HistoryEvent {
                            event: HistoryEvent::JoinSetRequest {
                                join_set_id: join_set_id.clone(),
                                request: JoinSetRequest::ChildExecutionRequest {
                                    child_execution_id: child_id.clone(),
                                    target_ffqn: CANCELLABLE_FFQN,
                                    params: concepts::storage::PersistedParams::Inline(
                                        Params::empty(),
                                    ),
                                    params_hash: Some(
                                        concepts::persisted_value::compact_json_sha256(
                                            &Params::empty(),
                                        ),
                                    ),
                                    result: Ok(()),
                                },
                            },
                        },
                    },
                )
                .await
                .unwrap();
            conn.create(create(ExecutionId::Derived(child_id.clone())))
                .await
                .unwrap();
        }
        // Await only the first child.
        conn.append(
            parent_id.clone(),
            version,
            AppendRequest {
                created_at: now,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinNext {
                        join_set_id: join_set_id.clone(),
                        run_expires_at: now,
                        closing: false,
                        requested_ffqn: Some(CANCELLABLE_FFQN),
                    },
                },
            },
        )
        .await
        .unwrap();
        conn.append_cancel_workflow_requested(&parent_id, now)
            .await
            .unwrap();

        let mut cancellation_requested = HashSet::new();
        for _ in 0..10 {
            tick(
                conn.as_ref(),
                &cancel_registry,
                now,
                10,
                &mut cancellation_requested,
            )
            .await;
        }

        let log = conn.get(&parent_id).await.unwrap();
        assert_matches::assert_matches!(log.pending_state, PendingState::Finished(_));
        assert_matches::assert_matches!(
            log.as_finished_result(),
            Some(SupportedFunctionReturnValue::ExecutionFailure(
                FinishedExecutionFailure {
                    kind: ExecutionFailureKind::Cancelled,
                    ..
                }
            ))
        );

        // Both children responded, and each response pairs with a `JoinNext`: the
        // pre-existing `closing:false` await plus one synthetic `closing:true`.
        let join_next_count = log
            .event_history()
            .filter(|(event, _)| matches!(event, HistoryEvent::JoinNext { .. }))
            .count();
        let closing_join_next_count = log
            .event_history()
            .filter(|(event, _)| matches!(event, HistoryEvent::JoinNext { closing: true, .. }))
            .count();
        assert_eq!(2, log.responses.len(), "both children responded");
        assert_eq!(
            2, join_next_count,
            "one JoinNext per response for UI pairing"
        );
        assert_eq!(1, closing_join_next_count, "one synthetic closing JoinNext");

        assert!(conn.get_cancelling(10).await.unwrap().is_empty());
        drop(conn);
        db_close.close().await;
    }

    #[tokio::test]
    async fn driver_finalizes_locked_activity_only_after_lease_expiry() {
        let sim_clock = SimClock::default();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let conn = db_pool.connection().await.unwrap();
        let cancel_registry = CancelRegistry::new();
        let now = sim_clock.now();
        let execution_id = ExecutionId::generate();
        let component_id = ComponentId::dummy_activity();
        let version = conn
            .create(CreateRequest {
                created_at: now,
                execution_id: execution_id.clone(),
                ffqn: CANCELLABLE_FFQN,
                params: Params::empty(),
                parent: None,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_at: now,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();
        let lock_expires_at = now + Duration::from_secs(30);
        let version = conn
            .append(
                execution_id.clone(),
                version,
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::Locked(Locked {
                        component_id,
                        executor_id: ExecutorId::generate(),
                        deployment_id: DEPLOYMENT_ID_DUMMY,
                        run_id: RunId::generate(),
                        lock_expires_at,
                        retry_config: ComponentRetryConfig::ZERO,
                    }),
                },
            )
            .await
            .unwrap();
        conn.append(
            execution_id.clone(),
            version,
            AppendRequest {
                created_at: now,
                event: ExecutionRequest::CancellationRequested,
            },
        )
        .await
        .unwrap();

        let mut cancellation_requested = HashSet::new();
        tick(
            conn.as_ref(),
            &cancel_registry,
            now,
            10,
            &mut cancellation_requested,
        )
        .await;
        let log = conn.get(&execution_id).await.unwrap();
        assert_matches::assert_matches!(
            log.pending_state,
            PendingState::Cancelling(PendingStateCancelling::Locked(_))
        );

        tick(
            conn.as_ref(),
            &cancel_registry,
            lock_expires_at + Duration::from_millis(1),
            10,
            &mut cancellation_requested,
        )
        .await;
        let log = conn.get(&execution_id).await.unwrap();
        assert_matches::assert_matches!(log.pending_state, PendingState::Finished(_));
        assert_matches::assert_matches!(
            log.as_finished_result(),
            Some(SupportedFunctionReturnValue::ExecutionFailure(
                FinishedExecutionFailure {
                    kind: ExecutionFailureKind::Cancelled,
                    ..
                }
            ))
        );

        drop(conn);
        db_close.close().await;
    }
}

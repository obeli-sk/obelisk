//! `outdated` / `upgrade_failed` execution filters and their deployment summary counts.

use concepts::component_id::{ComponentDigest, Digest};
use concepts::prefixed_ulid::{DeploymentId, ExecutorId, RunId};
use concepts::storage::{
    AppendRequest, ComponentMetadataRecord, ComponentUpgradeOutcome, CreateRequest,
    DbConnectionTest, DbExternalApi, DbPoolCloseable, DeploymentComponentRecord,
    DeploymentExecutionCounts, DeploymentRecord, DeploymentStatus, ExecutionListPagination,
    ExecutionRequest, ListExecutionsFilter, Pagination, Unlocked, Version, WitOrigin,
};
use concepts::time::ClockFn;
use concepts::{
    ComponentId, ComponentRetryConfig, ComponentType, ExecutionId, Params,
    SUPPORTED_RETURN_VALUE_OK_EMPTY, StrVariant,
};
use obeli_db_tests::{Database, SOME_FFQN};
use rstest::rstest;
use std::num::NonZeroU16;
use std::time::Duration;
use test_db_macro::expand_enum_database;
use test_utils::set_up;
use test_utils::sim_clock::SimClock;

fn digest(byte: u8) -> ComponentDigest {
    ComponentDigest(Digest([byte; 32]))
}

fn component(component_type: ComponentType, name: &str, digest: &ComponentDigest) -> ComponentId {
    ComponentId::new(
        component_type,
        StrVariant::from(name.to_string()),
        digest.clone(),
    )
    .unwrap()
}

async fn insert_deployment(
    api_conn: &dyn DbExternalApi,
    deployment_id: DeploymentId,
    components: &[ComponentId],
    now: jiff::Timestamp,
) {
    api_conn
        .insert_deployment_with_components(
            DeploymentRecord {
                deployment_id,
                description: None,
                digest: DeploymentRecord::compute_digest(&deployment_id.to_string()),
                created_at: now,
                updated_at: now,
                last_active_at: None,
                last_active_app_config_digest: None,
                status: DeploymentStatus::Inactive,
                deployment_toml: "{}".to_string(),
                obelisk_version: "0.0.0-test".to_string(),
                created_by: None,
                files: Vec::new(),
            },
            components
                .iter()
                .map(|component| ComponentMetadataRecord {
                    component_digest: component.component_digest.clone(),
                    imports: Vec::new(),
                    exports: Vec::new(),
                    wit: String::new(),
                    wit_origin: WitOrigin::Authored,
                })
                .collect(),
            components
                .iter()
                .map(|component| DeploymentComponentRecord {
                    deployment_id,
                    component_name: component.name.clone(),
                    component_digest: component.component_digest.clone(),
                    component_type: component.component_type,
                })
                .collect(),
            Vec::new(),
        )
        .await
        .unwrap();
}

async fn create(
    db_connection: &dyn DbConnectionTest,
    component_id: &ComponentId,
    deployment_id: DeploymentId,
    sim_clock: &SimClock,
) -> ExecutionId {
    let execution_id = ExecutionId::generate();
    db_connection
        .create(CreateRequest {
            created_at: sim_clock.now(),
            execution_id: execution_id.clone(),
            ffqn: SOME_FFQN,
            params: Params::empty(),
            parent: None,
            metadata: concepts::ExecutionMetadata::empty(),
            scheduled_at: sim_clock.now(),
            component_id: component_id.clone(),
            deployment_id,
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: u64::MAX,
        })
        .await
        .unwrap();
    execution_id
}

async fn lock(
    db_connection: &dyn DbConnectionTest,
    execution_id: &ExecutionId,
    component_id: &ComponentId,
    deployment_id: DeploymentId,
    sim_clock: &SimClock,
) -> Version {
    db_connection
        .lock_one(
            sim_clock.now(),
            component_id.clone(),
            deployment_id,
            execution_id,
            RunId::generate(),
            Version::new(1),
            ExecutorId::generate(),
            sim_clock.now() + Duration::from_mins(1),
            ComponentRetryConfig {
                retry_exp_backoff: Duration::ZERO,
                max_retries: Some(0),
            },
        )
        .await
        .unwrap()
        .next_version
}

/// Lock the execution, then record a failed upgrade to `target` like auto-upgrade does.
async fn fail_upgrade(
    db_connection: &dyn DbConnectionTest,
    execution_id: &ExecutionId,
    component_id: &ComponentId,
    deployment_id: DeploymentId,
    target: &ComponentDigest,
    sim_clock: &SimClock,
) {
    let version = lock(
        db_connection,
        execution_id,
        component_id,
        deployment_id,
        sim_clock,
    )
    .await;
    let now = sim_clock.now();
    db_connection
        .append_batch(
            now,
            vec![
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::ComponentUpgradeFinished {
                        component_digest: target.clone(),
                        deployment_id,
                        outcome: ComponentUpgradeOutcome::Failed {
                            reason: "replay failed".into(),
                        },
                    },
                },
                AppendRequest {
                    created_at: now,
                    event: ExecutionRequest::Unlocked(Unlocked {
                        unlocked_at: now,
                        reason: "auto-upgrade failed".into(),
                    }),
                },
            ],
            execution_id.clone(),
            version,
        )
        .await
        .unwrap();
}

#[expand_enum_database]
#[rstest]
#[tokio::test]
async fn outdated_and_upgrade_failed_are_relative_to_active_deployment(database: Database) {
    set_up();
    let sim_clock = SimClock::default();
    let (_guard, db_pool, db_close) = database.set_up().await;
    let db_connection = db_pool.connection_test().await.unwrap();
    let api_conn = db_pool.external_api_conn().await.unwrap();

    let workflow_old = component(ComponentType::Workflow, "wf", &digest(1));
    let workflow_new = component(ComponentType::Workflow, "wf", &digest(2));
    let webhook = component(ComponentType::WebhookEndpoint, "hook", &digest(3));
    let removed_activity = component(ComponentType::Activity, "gone", &digest(4));
    let superseded_digest = digest(5);

    let deployment_old = DeploymentId::generate();
    let deployment_new = DeploymentId::generate();
    insert_deployment(
        api_conn.as_ref(),
        deployment_old,
        &[
            workflow_old.clone(),
            webhook.clone(),
            removed_activity.clone(),
        ],
        sim_clock.now(),
    )
    .await;
    insert_deployment(
        api_conn.as_ref(),
        deployment_new,
        &[workflow_new.clone(), webhook.clone()],
        sim_clock.now(),
    )
    .await;

    let db = db_connection.as_ref();
    // An unchanged component keeps the old deployment id until its next lock, yet is current.
    let unchanged_webhook = create(db, &webhook, deployment_old, &sim_clock).await;
    let not_yet_upgraded = create(db, &workflow_old, deployment_old, &sim_clock).await;
    let failed = create(db, &workflow_old, deployment_old, &sim_clock).await;
    fail_upgrade(
        db,
        &failed,
        &workflow_old,
        deployment_old,
        &workflow_new.component_digest,
        &sim_clock,
    )
    .await;
    // Failed against a digest that is no longer active: retried by the next poll.
    let failed_superseded = create(db, &workflow_old, deployment_old, &sim_clock).await;
    fail_upgrade(
        db,
        &failed_superseded,
        &workflow_old,
        deployment_old,
        &superseded_digest,
        &sim_clock,
    )
    .await;
    let removed = create(db, &removed_activity, deployment_old, &sim_clock).await;
    let finished = create(db, &workflow_old, deployment_old, &sim_clock).await;
    let version = lock(db, &finished, &workflow_old, deployment_old, &sim_clock).await;
    db.append(
        finished.clone(),
        version,
        AppendRequest {
            created_at: sim_clock.now(),
            event: ExecutionRequest::Finished {
                retval: SUPPORTED_RETURN_VALUE_OK_EMPTY,
                http_client_traces: None,
                http_response: None,
            },
        },
    )
    .await
    .unwrap();

    let list = async |filter: ListExecutionsFilter| {
        let mut ids: Vec<_> = api_conn
            .list_executions(filter, ExecutionListPagination::default())
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.execution_id)
            .collect();
        ids.sort();
        ids
    };
    let sorted = |mut ids: Vec<ExecutionId>| {
        ids.sort();
        ids
    };
    let outdated = ListExecutionsFilter {
        outdated: true,
        ..Default::default()
    };
    let upgrade_failed = ListExecutionsFilter {
        upgrade_failed: true,
        ..Default::default()
    };

    // No active deployment: nothing is outdated relative to it.
    assert!(list(outdated.clone()).await.is_empty());
    assert!(list(upgrade_failed.clone()).await.is_empty());

    api_conn
        .activate_deployment(deployment_new, sim_clock.now(), None)
        .await
        .unwrap();

    assert_eq!(
        sorted(vec![
            not_yet_upgraded.clone(),
            failed.clone(),
            failed_superseded.clone(),
            removed.clone()
        ]),
        list(outdated.clone()).await
    );
    assert_eq!(vec![failed.clone()], list(upgrade_failed.clone()).await);
    assert_eq!(
        sorted(vec![
            not_yet_upgraded.clone(),
            failed.clone(),
            failed_superseded.clone(),
            removed.clone(),
            finished.clone()
        ]),
        list(ListExecutionsFilter {
            exclude_component_types: vec![ComponentType::WebhookEndpoint],
            ..Default::default()
        })
        .await
    );
    assert!(
        list(ListExecutionsFilter {
            exclude_component_types: vec![ComponentType::Workflow, ComponentType::Activity],
            ..Default::default()
        })
        .await
        .contains(&unchanged_webhook)
    );

    let deployments = api_conn
        .list_deployment_states(
            sim_clock.now(),
            Pagination::OlderThan {
                length: NonZeroU16::new(10).unwrap(),
                cursor: None,
                including_cursor: false,
            },
            false,
            DeploymentExecutionCounts::Count {
                include_derived: false,
            },
        )
        .await
        .unwrap();
    let find = |id| deployments.iter().find(|d| d.deployment_id == id).unwrap();
    assert_eq!(
        (4, 1),
        (
            find(deployment_new).outdated,
            find(deployment_new).upgrade_failed
        )
    );
    assert_eq!(
        (0, 0),
        (
            find(deployment_old).outdated,
            find(deployment_old).upgrade_failed
        )
    );

    drop(api_conn);
    drop(db_connection);
    db_close.close().await;
}

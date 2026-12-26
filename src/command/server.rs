pub(super) mod cache_gc;
mod config_prepass;
mod maintenance_gc;

use crate::ServerStartup;
use crate::args::shadow;
use crate::args::shadow::PKG_VERSION;
use crate::command::termination_notifier::termination_notifier;
use crate::config::app::{AppConfigDigest, AppPolicyV1};
use crate::config::config_holder::ConfigHolder;
use crate::config::config_holder::PathPrefixes;
use crate::config::content_digest_to_wasm_file;
use crate::config::deployment::ActivityExecComponentConfigResolvedExt as _;
use crate::config::deployment::ActivityExecConfigVerified;
use crate::config::deployment::ActivityExternalComponentConfigResolved;
use crate::config::deployment::ActivityExternalComponentConfigResolvedExt as _;
use crate::config::deployment::ActivityExternalConfigVerified;
use crate::config::deployment::ActivityJsComponentConfigResolvedExt as _;
use crate::config::deployment::ActivityJsConfigVerified;
use crate::config::deployment::ActivityStubComponentConfigResolved;
use crate::config::deployment::ActivityStubComponentConfigResolvedExt as _;
use crate::config::deployment::ActivityStubConfigVerified;
use crate::config::deployment::ActivityStubExtConfigVerified;
use crate::config::deployment::ActivityStubExtInlineConfigVerified;
use crate::config::deployment::ActivityWasmComponentConfigTomlExt as _;
use crate::config::deployment::ActivityWasmConfigVerified;
use crate::config::deployment::ComponentCommon;
#[cfg(all(
    not(feature = "embed-js-runtimes"),
    any(
        not(feature = "activity-js-local"),
        not(feature = "workflow-js-local"),
        not(feature = "webhook-js-local")
    )
))]
use crate::config::deployment::ComponentLocationFetchExt as _;
use crate::config::deployment::ComponentLocationToml;
use crate::config::deployment::ComponentStdOutputToml;
use crate::config::deployment::ConfigName;
use crate::config::deployment::CronComponentConfigTomlExt as _;
use crate::config::deployment::CronConfigVerified;
use crate::config::deployment::DeploymentManifest;
use crate::config::deployment::DeploymentManifestFile;
use crate::config::deployment::DeploymentResolved;
use crate::config::deployment::LogLevelToml;
use crate::config::deployment::WebhookJsComponentConfigResolvedExt as _;
use crate::config::deployment::WebhookJsConfigVerified;
use crate::config::deployment::WebhookRoute;
use crate::config::deployment::WebhookRouteVerified;
use crate::config::deployment::WebhookWasmComponentConfigResolvedExt as _;
use crate::config::deployment::WebhookWasmComponentConfigVerified;
use crate::config::deployment::WorkflowConfigVerified;
use crate::config::deployment::WorkflowJsComponentConfigResolvedExt as _;
use crate::config::deployment::WorkflowJsConfigVerified;
use crate::config::deployment::WorkflowWasmComponentConfigResolvedExt as _;
use crate::config::deployment::prepare_deployment_manifest_from_disk;
use crate::config::deployment::resolve_allowed_hosts;
use crate::config::deployment::resolve_manifest;
use crate::config::deployment::{AllowedHostToml, MethodsInput, MethodsInputStar};
use crate::config::env_var::EnvVarConfig;
use crate::config::secret_registry::EnvVarSecretsCleanup;
use crate::config::secret_registry::MissingRuntimeValues;
use crate::config::secret_registry::SecretRegistry;
use crate::config::server::AllowExecActivities;
use crate::config::server::CancelWatcherTomlConfig;
use crate::config::server::ComponentCells;
use crate::config::server::DatabaseConfigToml;
use crate::config::server::GarbageCollectionTomlConfig;
use crate::config::server::SQLITE_FILE_NAME;
use crate::config::server::ServerConfigToml;
use crate::config::server::TimersWatcherTomlConfig;
use crate::config::server::WasmtimeAllocatorConfig;
use crate::config::server::audit_exec_activities;
use crate::config::server::{HTTP_SERVER_NAME_WEBUI, HttpServer};
use crate::config::wasm_cache_metadata_dir;
use crate::init;
use crate::init::Guard;
use crate::prepare_server_startup;
use crate::server::web_api_server::WebApiState;
use crate::server::web_api_server::app_router;
use anyhow::Context;
use anyhow::bail;
use anyhow::ensure;
use concepts::ComponentId;
use concepts::ComponentType;
use concepts::ContentDigest;
use concepts::ExecutionId;
use concepts::FnName;
use concepts::FunctionExtension;
use concepts::FunctionFqn;
use concepts::FunctionRegistry;
use concepts::IfcFqnName;
use concepts::ParameterType;
use concepts::Params;
use concepts::ReturnTypeExtendable;
use concepts::SUFFIX_FN_SCHEDULE;
use concepts::StrVariant;
use concepts::cas::Cas;
use concepts::cas::InMemoryCas;
use concepts::component_id::ComponentDigest;
use concepts::component_id::Digest;
use concepts::prefixed_ulid::{DeploymentId, NodeRunId, SystemEventId};
use concepts::storage::CreateRequest;
use concepts::storage::DbErrorGeneric;
use concepts::storage::DbErrorWrite;
use concepts::storage::DbErrorWriteNonRetriable;
use concepts::storage::DbExternalApi;
use concepts::storage::DbPool;
use concepts::storage::DbPoolCloseable;
use concepts::storage::DeploymentComponentFileRecord;
use concepts::storage::DeploymentComponentRecord;
use concepts::storage::DeploymentFileRecord;
use concepts::storage::EnqueueOutcome;
use concepts::storage::LogInfoAppendRow;
use concepts::storage::LogLevel;
use concepts::storage::{
    ComponentMetadataRecord, DeploymentRecord, DeploymentStatus, SourceMapping, SystemEvent,
};
use concepts::time::ClockFn;
use concepts::time::Now;
use concepts::time::TokioSleep;
pub(crate) use config_prepass::MissingRuntimeConfigError;
use db_postgres::postgres_dao::PostgresPool;
use db_sqlite::sqlite_dao::{SqliteConfig, SqlitePool};
use directories::BaseDirs;
use executor::AbortOnDropHandle;
use executor::executor::ExecutorTaskHandle;
use executor::executor::WorkerTasksHandle;
use executor::executor::{ExecConfig, ExecTask};
use executor::expired_timers_watcher;
use executor::expired_timers_watcher::TimersWatcherConfig;
use executor::worker::Worker;
use futures_util::future::OptionFuture;
use hashbrown::HashMap;
use indexmap::IndexMap;
use jiff::Timestamp;
use schemars::JsonSchema;
use secrecy::ExposeSecret as _;
use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::future::Future;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::TryAcquireError;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use toml_edit::{DocumentMut, Item, Table, value};
use tracing::Instrument;
use tracing::Span;
use tracing::error;
use tracing::info_span;
use tracing::instrument;
use tracing::warn;
use tracing::{debug, info, trace};
use utils::wasm_tools::WasmComponent;
use val_json::wast_val::WastValWithType;
use wasm_workers::RunnableComponent;
use wasm_workers::activity::activity_exec_worker::ActivityExecWorkerCompiled;
use wasm_workers::activity::activity_js_worker::{ActivityJsRuntime, ActivityJsWorkerCompiled};
use wasm_workers::activity::activity_worker::ActivityWorkerCompiled;
use wasm_workers::activity::cancel_registry::CancelRegistry;
use wasm_workers::component_logger::LogStrageConfig;
use wasm_workers::cron::cron_worker;
use wasm_workers::cron::cron_worker::CronOrOnce;
use wasm_workers::cron::cron_worker::CronOverlap;
use wasm_workers::cron::cron_worker::CronWorker;
use wasm_workers::engines::EngineConfig;
use wasm_workers::engines::Engines;
use wasm_workers::engines::PoolingConfig;
use wasm_workers::epoch_ticker::EpochTicker;
use wasm_workers::http_client::OutboundHttpClient;
use wasm_workers::http_hooks::SystemEventSink;
use wasm_workers::http_request_policy::{AllowedHostConfig, GlobalHttpConfig};
use wasm_workers::js_imports::{WEBHOOK_BUILTIN_MODULES, WORKFLOW_BUILTIN_MODULES};
use wasm_workers::log_db_forwarder;
use wasm_workers::registry::ComponentConfig;
use wasm_workers::registry::ComponentConfigImportable;
use wasm_workers::registry::ComponentConfigRegistry;
use wasm_workers::registry::ComponentConfigRegistryRO;
use wasm_workers::registry::ReplayWorker;
use wasm_workers::registry::ReplayWorkerRegistry;
use wasm_workers::registry::WitOrigin;
use wasm_workers::v8_executor::V8Executor;
use wasm_workers::v8_interrupt_ticker::V8InterruptTicker;
use wasm_workers::webhook::public_origin::PublicOrigin;
use wasm_workers::webhook::webhook_registry::WebhookRegistry;
use wasm_workers::webhook::webhook_trigger;
use wasm_workers::webhook::webhook_trigger::MethodAwareRouter;
use wasm_workers::webhook::webhook_trigger::WebhookEndpointCompiled;
use wasm_workers::webhook::webhook_trigger::WebhookEndpointConfig;
use wasm_workers::webhook::webhook_trigger::WebhookEndpointInstanceLinked;
use wasm_workers::webhook::webhook_trigger::WebhookEndpointJsConfig;
use wasm_workers::webhook::webhook_trigger::WebhookJsRuntime;
use wasm_workers::webhook::webhook_trigger::WebhookServerState;
use wasm_workers::workflow::deadline_tracker::DeadlineTrackerFactory;
use wasm_workers::workflow::host_exports::history_event_schedule_at_from_wast_val;
use wasm_workers::workflow::workflow_js_worker::WorkflowJsRuntimeExt;
use wasm_workers::workflow::workflow_js_worker::WorkflowJsWorkerLinked;
use wasm_workers::workflow::workflow_js_worker::{WorkflowJsRuntime, WorkflowJsWorkerCompiled};
use wasm_workers::workflow::workflow_worker::WorkflowConfig;
use wasm_workers::workflow::workflow_worker::WorkflowConfigMode;
use wasm_workers::workflow::workflow_worker::WorkflowWorkerCompiled;
use wasm_workers::workflow::workflow_worker::WorkflowWorkerLinked;
use wasmtime::Engine;

const REQUEST_CANCELLATION_GRACE_PERIOD: Duration = Duration::from_secs(1);
const HTTP_SERVER_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct DeploymentContext {
    pub(crate) deployment_id: DeploymentId,
    pub(crate) deployment_digest: ContentDigest,
    _cache_lease: Option<Arc<cache_gc::Lease>>,
    pub(crate) component_registry_ro: wasm_workers::registry::ComponentConfigRegistryRO,
    pub(crate) exec_task_handles: Vec<ExecutorTaskHandle>,
    pub(crate) replay_workers: Arc<ReplayWorkerRegistry>,
    /// Names of HTTP servers this deployment attaches webhook routes to.
    pub(crate) http_servers_with_routes: hashbrown::HashSet<String>,
    pub(crate) closed: bool,
}

pub(crate) type DeploymentContextHandle = Arc<tokio::sync::RwLock<DeploymentContext>>;

struct PreparedDeploymentSwitch {
    deployment_id: DeploymentId,
    digest: ContentDigest,
    compiled_linked: ServerCompiledLinked,
}

#[derive(Clone)]
pub(crate) struct DeploymentSwitchManagerHandle {
    inner: Arc<DeploymentSwitchManager>,
}

/// Permit for the switch lane (hot redeploy / enqueue), held for its `Drop` which releases
/// the slot. A distinct type from [`SubmitPermit`] so the two lanes cannot be mixed up.
struct SwitchPermit(#[expect(dead_code)] OwnedSemaphorePermit);

/// Permit for the submit lane, held for its `Drop` which releases a slot.
struct SubmitPermit {
    _permit: OwnedSemaphorePermit,
    in_flight: Option<Arc<std::sync::Mutex<Option<DeploymentId>>>>,
}

impl Drop for SubmitPermit {
    fn drop(&mut self) {
        if let Some(in_flight) = &self.in_flight {
            *in_flight.lock().unwrap() = None;
        }
    }
}

struct DeploymentSwitchManager {
    /// Independent lane for submit, so a long hot switch does not block submissions.
    /// Holds `submit_concurrency` permits; `close()` drains all of them.
    submit_lane: Arc<Semaphore>,
    /// Serializes hot redeploys and cold switch/enqueue: at most one in flight,
    /// surplus requests get `Busy`. Must stay at exactly 1 permit: `close()` drains this
    /// lane with a single `acquire_owned()`, which only accounts for one permit.
    switch_gate: Arc<Semaphore>,
    /// Permit count of `submit_gate`, retained so `close()` can drain every permit.
    submit_concurrency: u32,
    /// Deployment ID of the submit holding the submit lane, so a retry of it can wait instead of failing with `Busy`.
    in_flight_submit: Arc<std::sync::Mutex<Option<DeploymentId>>>,
    /// Successful switches since startup, changed only while holding the switch lane.
    switch_count: Arc<AtomicU64>,
    latest_prepared: Mutex<Option<PreparedDeploymentSwitch>>,
    server_verified: ServerVerified,
    prepared_dirs: PreparedDirs,
    db_pool: Arc<dyn DbPool>,
    termination_watcher: watch::Receiver<()>,
    deployment_ctx: DeploymentContextHandle,
    webhook_registry: Arc<WebhookRegistry>,
    cancel_registry: CancelRegistry,
    log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
}

impl DeploymentSwitchManagerHandle {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        server_verified: ServerVerified,
        prepared_dirs: PreparedDirs,
        db_pool: Arc<dyn DbPool>,
        termination_watcher: watch::Receiver<()>,
        deployment_ctx: DeploymentContextHandle,
        webhook_registry: Arc<WebhookRegistry>,
        cancel_registry: CancelRegistry,
        log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
        submit_concurrency: u32,
    ) -> Self {
        Self {
            inner: Arc::new(DeploymentSwitchManager {
                submit_lane: Arc::new(Semaphore::new(submit_concurrency as usize)),
                switch_gate: Arc::new(Semaphore::new(1)), // at most 1
                submit_concurrency,
                in_flight_submit: Arc::default(),
                switch_count: Arc::default(),
                latest_prepared: Mutex::new(None),
                server_verified,
                prepared_dirs,
                db_pool,
                termination_watcher,
                deployment_ctx,
                webhook_registry,
                cancel_registry,
                log_forwarder_sender,
            }),
        }
    }

    pub(crate) fn switch_count(&self) -> u64 {
        self.inner.switch_count.load(Ordering::SeqCst)
    }

    /// A switch that changes state checks this while holding the switch permit, so the count cannot change in between.
    async fn check_switch_precondition(
        &self,
        expected: SwitchPrecondition,
    ) -> Result<(), SwitchError> {
        let precondition = SwitchPrecondition {
            node_run_id: concepts::storage::initialize_node_run_id(),
            switch_count: self.switch_count(),
        };
        if expected == precondition {
            return Ok(());
        }
        let enqueued_deployment_id = self
            .current_deployment()
            .await?
            .filter(|record| record.status == DeploymentStatus::Enqueued)
            .map(|record| record.deployment_id);
        Err(SwitchError::PreconditionFailed(Box::new(SwitchState {
            precondition,
            deployment_id: self.inner.deployment_ctx.read().await.deployment_id,
            enqueued_deployment_id,
        })))
    }

    /// The Enqueued deployment if present, otherwise the Active one.
    async fn current_deployment(&self) -> Result<Option<DeploymentRecord>, SwitchError> {
        self.inner
            .db_pool
            .external_api_conn()
            .await
            .map_err(|e| SwitchError::Other(e.into()))?
            .get_current_deployment()
            .await
            .map_err(|e| SwitchError::Other(e.into()))
    }

    fn try_acquire_switch_permit(&self) -> Result<SwitchPermit, SwitchError> {
        match self.inner.switch_gate.clone().try_acquire_owned() {
            Ok(permit) => Ok(SwitchPermit(permit)),
            Err(TryAcquireError::NoPermits) => Err(SwitchError::Busy),
            Err(TryAcquireError::Closed) => Err(SwitchError::Other(anyhow::anyhow!(
                "server is being shut down"
            ))),
        }
    }

    fn try_acquire_submit_permit(&self) -> Result<SubmitPermit, SubmitDeploymentError> {
        match self.inner.submit_lane.clone().try_acquire_owned() {
            Ok(permit) => Ok(SubmitPermit {
                _permit: permit,
                in_flight: None,
            }),
            Err(TryAcquireError::NoPermits) => Err(SubmitDeploymentError::Busy),
            Err(TryAcquireError::Closed) => Err(Self::submit_lane_closed()),
        }
    }

    /// Like [`Self::try_acquire_submit_permit`], but a retry of the in-flight submit with the
    /// same deployment ID waits for it instead of failing with `Busy`.
    async fn acquire_submit_permit(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<SubmitPermit, SubmitDeploymentError> {
        let permit = match self.inner.submit_lane.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => {
                if *self.inner.in_flight_submit.lock().unwrap() != Some(deployment_id) {
                    return Err(SubmitDeploymentError::Busy);
                }
                info!("Waiting for the in-flight submit of the same deployment");
                self.inner
                    .submit_lane
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Self::submit_lane_closed())?
            }
            Err(TryAcquireError::Closed) => return Err(Self::submit_lane_closed()),
        };
        *self.inner.in_flight_submit.lock().unwrap() = Some(deployment_id);
        Ok(SubmitPermit {
            _permit: permit,
            in_flight: Some(self.inner.in_flight_submit.clone()),
        })
    }

    fn submit_lane_closed() -> SubmitDeploymentError {
        SubmitDeploymentError::Other(anyhow::anyhow!("server is being shut down"))
    }

    pub(crate) async fn gc_cas(
        &self,
        dry_run: bool,
        batch_size: u32,
        uploaded_before: jiff::Timestamp,
    ) -> Result<concepts::storage::CasGcResult, SubmitDeploymentError> {
        let _permit = self.try_acquire_submit_permit()?;
        self.inner
            .db_pool
            .cas_gc_conn()
            .await
            .map_err(|err| SubmitDeploymentError::Other(err.into()))?
            .gc_cas(dry_run, batch_size, uploaded_before)
            .await
            .map_err(|err| SubmitDeploymentError::Other(err.into()))
    }

    /// Returns the active deployment, which cannot change while both lanes are held.
    async fn gc_cache(&self) -> anyhow::Result<Option<(DeploymentId, cache_gc::Stats)>> {
        let Ok(switch_permit) = self.inner.switch_gate.clone().try_acquire_owned() else {
            return Ok(None);
        };
        let Ok(submit_permits) = self
            .inner
            .submit_lane
            .clone()
            .try_acquire_many_owned(self.inner.submit_concurrency)
        else {
            return Ok(None);
        };
        let deployment_id = self.inner.deployment_ctx.read().await.deployment_id;
        let dirs = self.inner.prepared_dirs.clone();
        tokio::task::spawn_blocking(move || {
            // Keep both lanes closed to mutations even if the awaiting GC task is cancelled.
            let _permits = (switch_permit, submit_permits);
            cache_gc::sweep(&dirs.wasm_cache_dir, dirs.wasm_cache_max_size)
        })
        .await?
        .map(|stats| Some((deployment_id, stats)))
    }

    async fn take_latest_prepared(
        &self,
        deployment_id: DeploymentId,
        digest: &ContentDigest,
    ) -> Option<PreparedDeploymentSwitch> {
        let mut latest = self.inner.latest_prepared.lock().await;
        if latest.as_ref().is_some_and(|prepared| {
            prepared.deployment_id == deployment_id && &prepared.digest == digest
        }) {
            latest.take()
        } else {
            None
        }
    }

    async fn store_latest_prepared(&self, prepared: PreparedDeploymentSwitch) {
        let mut latest = self.inner.latest_prepared.lock().await;
        *latest = Some(prepared);
    }

    async fn spawn_critical_hot_switch(
        &self,
        prepared: Option<PreparedDeploymentSwitch>,
        deployment_id: DeploymentId,
        switch_permit: SwitchPermit,
    ) -> Result<SwitchOutcome, SwitchError> {
        let (tx, rx) = oneshot::channel();
        let db_pool = self.inner.db_pool.clone();
        let deployment_ctx = self.inner.deployment_ctx.clone();
        let webhook_registry = self.inner.webhook_registry.clone();
        let cancel_registry = self.inner.cancel_registry.clone();
        let log_forwarder_sender = self.inner.log_forwarder_sender.clone();
        let app_config_digest = self.inner.server_verified.app_config_digest.to_string();
        let server_configuration_event_id =
            self.inner.server_verified.server_configuration_event_id;
        let switch_count = self.inner.switch_count.clone();
        // Keep the activation and worker swap alive if the request is cancelled.
        utils::spawn::spawn_named("deployment_switch", async move {
            let _switch_permit = switch_permit;
            let result = async {
                let db_conn = db_pool
                    .external_api_conn()
                    .await
                    .map_err(|e| SwitchError::Other(e.into()))?;
                if let Some(prepared) = prepared {
                    prepared
                        .compiled_linked
                        .register_crons(&db_pool, deployment_id)
                        .await?;
                    db_conn
                        .activate_deployment(
                            deployment_id,
                            jiff::Timestamp::now(),
                            Some(&app_config_digest),
                        )
                        .await
                        .map_err(|err| SwitchError::Other(err.into()))?;
                    switch_count.fetch_add(1, Ordering::SeqCst);
                    switch_hot_redeploy(
                        prepared.compiled_linked,
                        deployment_id,
                        prepared.digest,
                        db_pool,
                        deployment_ctx,
                        webhook_registry,
                        cancel_registry,
                        log_forwarder_sender,
                        server_configuration_event_id,
                    )
                    .await
                } else {
                    db_conn
                        .activate_deployment(
                            deployment_id,
                            jiff::Timestamp::now(),
                            Some(&app_config_digest),
                        )
                        .await
                        .map_err(|err| SwitchError::Other(err.into()))?;
                    Ok(SwitchOutcome::Switched)
                }
            }
            .await;
            let _ = tx.send(result);
        });
        rx.await.map_err(|_| {
            SwitchError::Other(anyhow::anyhow!("deployment switch critical task exited"))
        })?
    }

    pub(crate) async fn close(&self) {
        // Drain both lanes: an in-flight operation holds its lane's permit(s) until it
        // completes (the hot switch holds the switch permit through its critical task), so
        // acquiring waits for completion. The switch lane has exactly one permit; the
        // submit lane has `submit_concurrency`, so drain all of them. Then close the gates
        // so no new work is accepted; once closed, `try_acquire_*` returns the shutdown
        // error atomically (no separate flag).
        let _switch_permit = self.inner.switch_gate.clone().acquire_owned().await;
        let _submit_permits = self
            .inner
            .submit_lane
            .clone()
            .acquire_many_owned(self.inner.submit_concurrency)
            .await;
        self.inner.switch_gate.close();
        self.inner.submit_lane.close();
    }
}

const EPOCH_MILLIS: u64 = 10;
/// Number of cancelling executions the cancellation driver advances per tick.
const CANCELLATION_DRIVER_BATCH_SIZE: u32 = 100;
/// Default number of concurrent deployment submits the switch manager accepts.
const DEFAULT_SUBMIT_CONCURRENCY: u32 = 1;
#[cfg(not(feature = "embed-webui"))]
const WEBUI_LOCATION: &str = embedded_assets::WEBUI_LOCATION;
#[cfg(all(not(feature = "activity-js-local"), not(feature = "embed-js-runtimes")))]
pub(crate) const ACTIVITY_JS_LOCATION: &str = embedded_assets::ACTIVITY_JS_RUNTIME_LOCATION;
#[cfg(all(not(feature = "workflow-js-local"), not(feature = "embed-js-runtimes")))]
pub(crate) const WORKFLOW_JS_LOCATION: &str = embedded_assets::WORKFLOW_JS_RUNTIME_LOCATION;
#[cfg(all(not(feature = "webhook-js-local"), not(feature = "embed-js-runtimes")))]
pub(crate) const WEBHOOK_JS_LOCATION: &str = embedded_assets::WEBHOOK_JS_RUNTIME_LOCATION;

/// Component name of the operator-owned web UI webhook injected when the web UI is enabled.
const COMPONENT_NAME_WEBUI: &str = "obelisk_webui";

/// Settings passed to the built-in Web UI webhook.
#[derive(Clone, Debug)]
struct WebuiWebhook {
    api_addr: String,
    deployment_switch: bool,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SubmitError {
    #[error("must be a top-level execution id")]
    ExecutionIdMustBeTopLevel,
    #[error("function not found")]
    FunctionNotFound,
    #[error("{0}")]
    ParamsInvalid(String),
    #[error("execution parameters exceed the {limit}-byte persisted value limit")]
    ValueTooLarge { limit: u64 },
    #[error("execution already exists with the same id and different parameters")]
    Conflict,
    #[error(transparent)]
    DbErrorWrite(DbErrorWrite),
}

pub(crate) enum SubmitOutcome {
    Created,
    ExistsWithSameParameters,
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn submit(
    deployment_id: DeploymentId,
    db_connection: &dyn DbExternalApi,
    execution_id: ExecutionId,
    ffqn: FunctionFqn,
    mut params: Vec<serde_json::Value>,
    paused: bool,
    component_registry_ro: &ComponentConfigRegistryRO,
    max_persisted_value_size_bytes: u64,
    origin: concepts::persisted_value::PersistedValueOrigin,
) -> Result<SubmitOutcome, SubmitError> {
    let span = Span::current();
    span.record("execution_id", tracing::field::display(&execution_id));
    if !execution_id.is_top_level() {
        return Err(SubmitError::ExecutionIdMustBeTopLevel);
    }
    // Check that ffqn exists
    let Some((component_id, fn_metadata)) =
        component_registry_ro.find_by_exported_ffqn_submittable(&ffqn)
    else {
        return Err(SubmitError::FunctionNotFound);
    };
    span.record("component_id", tracing::field::display(component_id));

    // Extract `scheduled_at`
    let created_at = Now.now();
    let (scheduled_at, params, fn_metadata) = if fn_metadata.extension
        == Some(FunctionExtension::Schedule)
    {
        // First parameter must be `schedule-at`
        let Some(schedule_at) = params.drain(0..1).next() else {
            return Err(SubmitError::ParamsInvalid(
                "`params` must be an array with first value of type `schedule-at`".to_string(),
            ));
        };
        let schedule_at_type_wrapper = fn_metadata
            .parameter_types
            .iter()
            .map(|ParameterType { type_wrapper, .. }| type_wrapper.clone())
            .next()
            .expect("checked that `fn_metadata` is FunctionExtension::Schedule");
        let wast_val_with_type = json!({
            "type": schedule_at_type_wrapper,
            "value": schedule_at,
        });
        let wast_val_with_type: WastValWithType = serde_json::from_value(wast_val_with_type)
            .map_err(|serde_err| {
                SubmitError::ParamsInvalid(format!(
                    "`params` must be an array with first value of type `schedule-at` - {serde_err}"
                ))
            })?;
        let schedule_at = history_event_schedule_at_from_wast_val(&wast_val_with_type.value)
            .map_err(|serde_err| {
                SubmitError::ParamsInvalid(format!("cannot convert `schedule-at` - {serde_err}"))
            })?;
        // Find the target fn_metadata of the scheduled fn. No need to change the `component_id` as they belong to the same component.
        let ffqn = FunctionFqn {
            ifc_fqn: IfcFqnName::from_parts(
                fn_metadata.ffqn.ifc_fqn.namespace(),
                fn_metadata
                    .ffqn
                    .ifc_fqn
                    .package_strip_obelisk_schedule_suffix()
                    .expect("checked that the ifc is ext"),
                fn_metadata.ffqn.ifc_fqn.ifc_name(),
                fn_metadata.ffqn.ifc_fqn.version(),
            ),
            function_name: FnName::from(
                fn_metadata
                    .ffqn
                    .function_name
                    .to_string()
                    .strip_suffix(SUFFIX_FN_SCHEDULE)
                    .expect("checked that the function is FunctionExtension::Schedule")
                    .to_string(),
            ),
        };
        let (_component_id, fn_metadata) = component_registry_ro
            .find_by_exported_ffqn_submittable(&ffqn)
            .expect("-schedule must have the original counterpart in the component registry");

        (
            schedule_at.as_date_time(created_at).map_err(|err| {
                SubmitError::ParamsInvalid(format!("schedule-at conversion error - {err}"))
            })?,
            params,
            fn_metadata,
        )
    } else {
        assert!(fn_metadata.extension.is_none());
        (created_at, params, fn_metadata)
    };

    let ffqn = &fn_metadata.ffqn;
    span.record("ffqn", tracing::field::display(ffqn));

    let params = Params::from_json_values(
        Arc::from(params),
        fn_metadata
            .parameter_types
            .iter()
            .map(|ParameterType { type_wrapper, .. }| type_wrapper),
    )
    .map_err(|err| SubmitError::ParamsInvalid(format!("argument `params` invalid - {err}")))?;
    concepts::persisted_value::EncodedSizeLimit::new(max_persisted_value_size_bytes)
        .expect("verified server value limit is positive")
        .validate(&params)
        .map_err(|exceeded| {
            concepts::persisted_value::report_rejection(
                Some(&execution_id),
                Some(ffqn),
                concepts::persisted_value::PersistedValueClass::Params,
                origin,
                exceeded,
            );
            SubmitError::ValueTooLarge {
                limit: max_persisted_value_size_bytes,
            }
        })?;

    // Associate the (root) request execution with the request span. Makes possible to find the trace by execution id.
    let metadata = concepts::ExecutionMetadata::from_parent_span(&span);
    let res = db_connection
        .create(CreateRequest {
            created_at,
            execution_id: execution_id.clone(),
            metadata,
            ffqn: ffqn.clone(),
            params: params.clone(),
            parent: None,
            scheduled_at,
            component_id: component_id.clone(),
            deployment_id,
            scheduled_by: None,
            paused,
            max_persisted_value_size_bytes,
        })
        .await;
    match res {
        Ok(_) => Ok(SubmitOutcome::Created),
        Err(DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict)) => {
            let create_req = db_connection
                .get_create_request(&execution_id)
                .await
                .map_err(|err| SubmitError::DbErrorWrite(err.into()))?;
            if create_req.params == params {
                Ok(SubmitOutcome::ExistsWithSameParameters)
            } else {
                Err(SubmitError::Conflict)
            }
        }
        Err(err) => Err(SubmitError::DbErrorWrite(err)),
    }
}

pub(crate) struct RunParams {
    pub(crate) dir_params: PrepareDirsParams,
    pub(crate) clean_sqlite_directory: bool,
    pub(crate) suppress_type_checking_errors: bool,
    pub(crate) api_token: Option<SecretString>,
    pub(crate) js_runtime: JsRuntimeMode,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsRuntimeMode {
    BoaWasm,
    #[default]
    V8,
}

pub(crate) async fn run(
    config_holder: ConfigHolder,
    config: ServerConfigToml,
    deployment: Option<PathBuf>,
    deployment_empty: bool,
    description: Option<String>,
    params: RunParams,
    secret_registry: Arc<SecretRegistry>,
) -> anyhow::Result<()> {
    let node_run_id = concepts::storage::initialize_node_run_id();
    concepts::storage::initialize_app_config_digest(config.app_policy.digest().to_string());
    let _guard: Guard = init::init(&config)?;
    info!(%node_run_id, "Starting Obelisk {}", shadow::LONG_VERSION);
    let deployment = if let Some(deployment_path) = deployment {
        Some(LocalDeployment::from_path(&deployment_path).await?)
    } else if deployment_empty {
        Some(LocalDeployment::empty())
    } else {
        None
    };
    if description.is_some() && deployment.is_none() {
        anyhow::bail!("--description requires --deployment or --empty-deployment");
    }

    let (termination_sender, termination_watcher) = watch::channel(());
    let termination_notifier = utils::spawn::spawn_named("termination_notifier", async move {
        termination_notifier(termination_sender).await;
    });
    let _termination_notifier_abort = AbortOnDropHandle::new(termination_notifier.abort_handle());

    let prepared_dirs = prepare_dirs(
        &config,
        &params.dir_params,
        &config_holder.path_prefixes,
        &secret_registry,
    )
    .await?;
    Box::pin(run_internal(
        config,
        deployment,
        description,
        config_holder.path_prefixes,
        params,
        prepared_dirs,
        termination_watcher,
        secret_registry,
    ))
    .await?;
    Ok(())
}

/// Policy for runtime requirements that may be unavailable on the current server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeConfigAvailability {
    /// Missing values, declarations and approvals are all errors; required for activation.
    Strict,
    /// Tolerate missing env/secret values; declarations and approvals are still checked.
    AllowMissingValues,
    /// Also tolerate missing declarations and approvals, deferring them to activation.
    AllowUnavailable,
}
impl RuntimeConfigAvailability {
    fn assert_strict(self) {
        assert!(
            self == Self::Strict,
            "cannot activate a deployment verified with unavailable runtime config allowed"
        );
    }
}

/// The global allowlist to enforce for a webhook. A `self_authorize` webhook (only
/// the framework-injected, operator-owned web UI) is bounded by its own component
/// allowlist rather than requiring an explicit server.toml entry; every other
/// webhook is bound by the operator global allowlist.
fn webhook_global_http_allowlist(
    self_authorize: bool,
    allowed_hosts: &Arc<[AllowedHostConfig]>,
    operator_global: &GlobalHttpConfig,
) -> GlobalHttpConfig {
    if self_authorize {
        GlobalHttpConfig::from(allowed_hosts.clone())
            .with_client(operator_global.client().clone())
            .with_integration_origins(operator_global.integration_origins().clone())
    } else {
        operator_global.clone()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct VerifyParams {
    pub(crate) dir_params: PrepareDirsParams,
    pub(crate) runtime_config_availability: RuntimeConfigAvailability,
    pub(crate) suppress_type_checking_errors: bool,
    pub(crate) suppress_linking_errors: bool,
    pub(crate) js_runtime: JsRuntimeMode,
    /// `--dev`, kept when `server verify` reloads the configuration after repairs.
    pub(crate) dev: bool,
}

fn webhook_http_server_names(deployment: &DeploymentResolved) -> BTreeSet<String> {
    deployment
        .webhooks_wasm
        .iter()
        .map(|webhook| webhook.http_server.to_string())
        .chain(
            deployment
                .webhooks_js
                .iter()
                .map(|webhook| webhook.http_server.to_string()),
        )
        .collect()
}

pub(crate) async fn verify_deployment(path: PathBuf, params: VerifyParams) -> anyhow::Result<()> {
    let mut config_holder = ConfigHolder::new(crate::project_dirs(), BaseDirs::new(), None)?;
    config_holder.path_prefixes.app_name = "deployment-verify".to_string();
    let mut config = ServerConfigToml::default();
    config.disable_built_in_http_servers();
    config.api.enabled = false;
    let _guard = init::init(&config)?;
    let (deployment, cas) = resolve_deployment_offline(&path).await?;
    let names = webhook_http_server_names(&deployment);
    // Referenced servers replace the disabled built-in entries. Without app.toml and server.toml
    // only the deployment is checked, so every referenced server counts as public.
    config.public_http_servers.clone_from(&names);
    config.http_servers.extend(names.into_iter().map(|name| {
        (
            name,
            crate::config::server::HttpServerToml {
                enabled: true,
                listening_addr: Some("127.0.0.1:0".parse().unwrap()),
                public_url: None,
                oidc: Vec::new(),
                api_auth: false,
            },
        )
    }));
    let registry = Arc::new(SecretRegistry::resolve(
        crate::config::secret_registry::SecretsToml::default(),
        crate::config::secret_registry::PublicEnvToml::default(),
        EnvVarSecretsCleanup::Noop,
        RuntimeConfigAvailability::AllowUnavailable,
        &crate::config::env_var::StartupEnvVars::capture(),
    )?);
    let prepared_dirs = prepare_dirs(
        &config,
        &params.dir_params,
        &config_holder.path_prefixes,
        &registry,
    )
    .await?;
    let engines = create_engines(&config, &prepared_dirs)?;
    let server = Box::pin(server_verify(config, engines, registry, params.js_runtime)).await?;
    let (_sender, mut watcher) = watch::channel(());
    deployment_verify_config_compile_link(
        server,
        &prepared_dirs,
        deployment,
        cas,
        DeploymentId::generate(),
        params,
        &mut watcher,
    )
    .await?;
    Ok(())
}

/// Verify server and app configuration against a deployment.
pub(crate) async fn verify(
    config_holder: ConfigHolder,
    config: ServerConfigToml,
    deployment: Option<PathBuf>, // None if `server verify` contains no explicit `deployment.toml` - verify current active deployment.
    verify_params: VerifyParams,
    skip_db: bool,
    fixes: crate::args::VerifyFixArgs,
    secret_registry: Arc<SecretRegistry>,
) -> Result<(), anyhow::Error> {
    let dev = verify_params.dev;
    let deployment_path_for_fix = deployment.clone();
    let startup_deployment_id = config.startup_deployment_id;
    ensure!(
        !skip_db || deployment.is_some(),
        "cannot skip database when deployment TOML file is not specified"
    );
    let _guard: Guard = init::init(&config)?;
    let deployment_opt = if let Some(deployment_path) = deployment {
        // Create a in-memory CAS with the deployment referenced files.
        Some(resolve_deployment_offline(&deployment_path).await?)
    } else {
        None
    };
    // Split the offline result into the resolved deployment and its ephemeral in-memory CAS.
    let (deployment_opt, offline_cas): (Option<DeploymentResolved>, Option<Arc<dyn Cas>>) =
        match deployment_opt {
            Some((resolved, cas)) => (Some(resolved), Some(cas)),
            None => (None, None),
        };

    let (config_holder, config, secret_registry) = if fixes.app_declarations()
        && let Some(app_config_path) = config_holder.app_source.as_deref()
    {
        let mut unregistered_secrets = config_prepass::SecretFindings::default();
        let mut undeclared_public_env = BTreeSet::new();
        let mut required_public_env = BTreeSet::new();
        config_prepass::collect_server_allowed_host_secrets(
            &config.outbound_http.allowed_hosts,
            &secret_registry,
            &mut unregistered_secrets,
        );
        config_prepass::collect_unregistered_public_env_from_allowed_hosts(
            &config.outbound_http.allowed_hosts,
            &secret_registry,
            &mut undeclared_public_env,
        );
        config_prepass::collect_required_public_env_from_allowed_hosts(
            &config.outbound_http.allowed_hosts,
            &mut required_public_env,
        );
        if let Some(deployment) = deployment_opt.as_ref() {
            config_prepass::collect_deployment_secrets(
                deployment,
                &secret_registry,
                &mut unregistered_secrets,
            );
            config_prepass::collect_deployment_unregistered_public_env(
                deployment,
                &secret_registry,
                &mut undeclared_public_env,
            );
            config_prepass::collect_deployment_required_public_env(
                deployment,
                &mut required_public_env,
            );
        }
        if !unregistered_secrets.unregistered.is_empty() || !undeclared_public_env.is_empty() {
            let optional_public_env = undeclared_public_env
                .difference(&required_public_env)
                .cloned()
                .collect();
            config_prepass::fix_app_runtime_config_scaffolds(
                app_config_path,
                &undeclared_public_env,
                &optional_public_env,
                &unregistered_secrets,
            )
            .await?;

            warn!(
                "Scaffolded runtime configuration in {}: public_env={undeclared_public_env:?}, secrets={:?}",
                app_config_path.display(),
                unregistered_secrets.unregistered,
            );
            // Reload server config
            let ServerStartup {
                config_holder,
                config,
                secret_registry,
                js_runtime: _,
            } = crate::prepare_server_startup_with_exec_policy(
                config_holder.config_source,
                config_holder.app_source,
                EnvVarSecretsCleanup::Noop,
                RuntimeConfigAvailability::AllowMissingValues,
                false,
                dev,
            )?;
            (config_holder, config, secret_registry)
        } else {
            (config_holder, config, secret_registry)
        }
    } else {
        (config_holder, config, secret_registry)
    };

    let (config_holder, config, secret_registry) = if fixes.app_http_permissions()
        && let (Some(app_config_path), Some(deployment)) =
            (config_holder.app_source.as_deref(), deployment_opt.as_ref())
    {
        config_prepass::fix_app_outbound_hosts(
            app_config_path,
            &config.outbound_http.allowed_hosts,
            deployment,
            &secret_registry,
            verify_params.runtime_config_availability,
        )
        .await?;
        let ServerStartup {
            config_holder,
            config,
            secret_registry,
            js_runtime: _,
        } = crate::prepare_server_startup_with_exec_policy(
            config_holder.config_source,
            config_holder.app_source,
            EnvVarSecretsCleanup::Noop,
            RuntimeConfigAvailability::AllowMissingValues,
            false,
            dev,
        )?;
        (config_holder, config, secret_registry)
    } else {
        (config_holder, config, secret_registry)
    };

    if fixes.digest_repairs()
        && let Some(deployment_path) = deployment_path_for_fix.as_deref()
    {
        let outputs = Box::pin(generate_secret_config_digests_with_server_config(
            deployment_path,
            None,
            secret_registry.clone(),
            &config_holder,
            config.clone(),
            verify_params.js_runtime,
        ))
        .await?;
        if fixes.app_exec_permissions() || fixes.app_secret_exposure() {
            fix_app_digest_permissions(
                config_holder
                    .app_source
                    .as_deref()
                    .context("app repairs require --app-config")?,
                &outputs,
                fixes.app_exec_permissions(),
                fixes.app_secret_exposure(),
            )
            .await?;
        }
        if fixes.fix_server_exec_permissions {
            fix_platform_exec_permissions(
                config_holder
                    .config_source
                    .as_deref()
                    .context("platform repairs require --server-config")?,
                &outputs,
                &config.allowed_exec_activities,
            )
            .await?;
        }
    }
    let (config_holder, mut config, secret_registry) = if fixes.any() {
        let startup = prepare_server_startup(
            config_holder.config_source,
            config_holder.app_source,
            EnvVarSecretsCleanup::Noop,
            verify_params.runtime_config_availability,
            dev,
        )?;
        (
            startup.config_holder,
            startup.config,
            startup.secret_registry,
        )
    } else {
        (config_holder, config, secret_registry)
    };
    // Reloading the configuration after repairs drops `--deployment-id`.
    config.startup_deployment_id = startup_deployment_id;

    let (termination_sender, mut termination_watcher) = watch::channel(());
    let prepared_dirs = prepare_dirs(
        &config,
        &verify_params.dir_params,
        &config_holder.path_prefixes,
        &secret_registry,
    )
    .await?;
    let engines = create_engines(&config, &prepared_dirs)?;
    let termination_notifier = utils::spawn::spawn_named("termination_notifier", async move {
        termination_notifier(termination_sender).await;
    });
    let _termination_notifier_abort = AbortOnDropHandle::new(termination_notifier.abort_handle());
    let db_pool = if !skip_db {
        Some(
            verify_db_schema(
                &config.database,
                &config_holder.path_prefixes,
                &secret_registry,
            )
            .await?,
        )
    } else {
        None
    };
    let can_suggest_fix = !fixes.any()
        && config_holder.app_source.is_some()
        && deployment_opt
            .as_ref()
            .is_some_and(|deployment| deployment.source_path.is_some());
    let (deployment, deployment_id) = if let Some(deployment) = deployment_opt {
        (deployment, DeploymentId::generate())
    } else {
        // No deployment TOML implies `!skip_db` (checked at fn top), so the pool is set.
        let (pool, _) = db_pool
            .as_ref()
            .expect("db pool is set when no deployment TOML is provided");
        if let Some(id) = config.startup_deployment_id {
            let record = pool
                .external_api_conn()
                .await?
                .get_deployment(id)
                .await?
                .with_context(|| format!("deployment {id} not found"))?;
            (
                deployment_resolved_from_manifest(pool.as_ref(), &record.deployment_toml).await?,
                id,
            )
        } else {
            get_deployment_resolved_from_db(pool.as_ref()).await?
        }
    };
    config_prepass::preflight_runtime_config(
        &config.outbound_http.allowed_hosts,
        Some(&deployment),
        &secret_registry,
        verify_params.runtime_config_availability,
    )
    .map_err(|err| {
        if can_suggest_fix {
            anyhow::anyhow!("{err}\nRun again with `--fix` to update app.toml.")
        } else {
            err.into()
        }
    })?;
    let server_verified = Box::pin(server_verify(
        config,
        engines,
        secret_registry,
        verify_params.js_runtime,
    ))
    .await?;
    config_prepass::preflight(
        &server_verified,
        Some(&deployment),
        verify_params.runtime_config_availability,
    )
    .map_err(|err| {
        if can_suggest_fix
            && let config_prepass::PreflightError::MissingRuntimeConfig(config_err) = &err
        {
            anyhow::anyhow!("{config_err}\nRun again with `--fix` to update app.toml.")
        } else {
            err.into()
        }
    })?;
    // The offline `-d` path resolved into an in-memory CAS; the DB path reads blobs from the
    // pool's CAS. Resolution and WASM materialization always have a CAS.
    let cas: Arc<dyn Cas> = if let Some(cas) = offline_cas {
        cas
    } else if let Some((pool, _)) = db_pool.as_ref() {
        pool.cas_conn().await?.into()
    } else {
        unreachable!(
            "skip_db == true && deployment.is_none() is disallowed at the start of this function"
        );
    };
    deployment_verify_config_compile_link(
        server_verified,
        &prepared_dirs,
        deployment,
        cas,
        deployment_id,
        verify_params,
        &mut termination_watcher,
    )
    .await?;
    if let Some((_, db_close)) = db_pool {
        db_close.await;
    }
    Ok(())
}

fn ignore_not_found(err: std::io::Error) -> Result<(), std::io::Error> {
    if err.kind() == std::io::ErrorKind::NotFound {
        Ok(())
    } else {
        Err(err)
    }
}

type VerifiedDbPool = (Arc<dyn DbPool>, Pin<Box<dyn Future<Output = ()> + Send>>);

async fn verify_db_schema(
    db_config_toml: &DatabaseConfigToml,
    path_prefixes: &PathPrefixes,
    secret_registry: &SecretRegistry,
) -> Result<VerifiedDbPool, anyhow::Error> {
    match db_config_toml {
        DatabaseConfigToml::Sqlite(sqlite_config_toml) => {
            let db_dir = sqlite_config_toml
                .get_sqlite_dir(path_prefixes, secret_registry)
                .await?;
            let sqlite_config = sqlite_config_toml.as_sqlite_config();
            let sqlite_file = db_dir.join(SQLITE_FILE_NAME);
            // Create and migrate a missing database, mirroring `server run` and Postgres
            // `provision_policy = "auto"`; opening the pool applies the embedded migrations.
            let db_pool = Arc::new(
                SqlitePool::new(&sqlite_file, sqlite_config)
                    .await
                    .with_context(|| format!("cannot open sqlite file {sqlite_file:?}"))?,
            );
            info!("SQLite database schema verified");
            let db_close = Box::pin({
                let db_pool = db_pool.clone();
                async move { db_pool.close().await }
            });
            Ok((db_pool, db_close))
        }
        DatabaseConfigToml::Postgres(postgres_config_toml) => {
            let db_pool = Arc::new(
                PostgresPool::new(
                    postgres_config_toml.as_config(secret_registry)?,
                    postgres_config_toml.as_provision_policy(),
                )
                .await
                .context("cannot initialize postgres connection pool")?,
            );
            info!("PostgreSQL database schema verified");
            let db_close = Box::pin({
                let db_pool = db_pool.clone();
                async move { db_pool.close().await }
            });
            Ok((db_pool, db_close))
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PrepareDirsParams {
    pub(crate) clean_cache: bool,
    pub(crate) clean_codegen_cache: bool,
}

pub(crate) async fn prepare_dirs(
    config: &ServerConfigToml,
    params: &PrepareDirsParams,
    path_prefixes: &PathPrefixes,
    secret_registry: &SecretRegistry,
) -> Result<PreparedDirs, anyhow::Error> {
    let wasm_cache_dir = config
        .wasm_global_config
        .get_wasm_cache_directory(path_prefixes, secret_registry)
        .await?;
    let codegen_cache_dir = config
        .wasm_global_config
        .codegen_cache
        .get_directory(path_prefixes, secret_registry)
        .await?;
    debug!("Using codegen cache? {codegen_cache_dir:?}");
    if params.clean_cache {
        tokio::fs::remove_dir_all(&wasm_cache_dir)
            .await
            .or_else(ignore_not_found)
            .with_context(|| format!("cannot delete wasm cache directory {wasm_cache_dir:?}"))?;
    }
    if (params.clean_cache || params.clean_codegen_cache)
        && let Some(codegen_cache) = &codegen_cache_dir
    {
        // delete codegen_cache
        tokio::fs::remove_dir_all(codegen_cache)
            .await
            .or_else(ignore_not_found)
            .with_context(|| format!("cannot delete codegen cache directory {codegen_cache:?}"))?;
        tokio::fs::create_dir_all(codegen_cache)
            .await
            .with_context(|| format!("cannot create codegen cache directory {codegen_cache:?}"))?;
    }
    tokio::fs::create_dir_all(&wasm_cache_dir)
        .await
        .with_context(|| format!("cannot create wasm cache directory {wasm_cache_dir:?}"))?;
    let metadata_dir = wasm_cache_metadata_dir(&wasm_cache_dir);
    tokio::fs::create_dir_all(&metadata_dir)
        .await
        .with_context(|| format!("cannot create wasm metadata directory {metadata_dir:?}"))?;
    Ok(PreparedDirs {
        wasm_cache_max_size: config.wasm_global_config.cache_max_size.into(),
        codegen_cache_dir: codegen_cache_dir.map(Arc::from),
        wasm_cache_dir: Arc::from(wasm_cache_dir),
        metadata_dir: Arc::from(metadata_dir),
    })
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedDirs {
    wasm_cache_max_size: u64,
    codegen_cache_dir: Option<Arc<Path>>,
    wasm_cache_dir: Arc<Path>,
    metadata_dir: Arc<Path>,
}

/// Verifies configuration without database schema check.
#[instrument(skip_all)]
pub(crate) async fn server_verify(
    config: ServerConfigToml,
    engines: Engines,
    secret_registry: Arc<SecretRegistry>,
    js_runtime: JsRuntimeMode,
) -> Result<ServerVerified, anyhow::Error> {
    info!("Verifying server configuration");
    // Check obelisk-version compatibility if specified
    if let Some(version_req_str) = &config.obelisk_version {
        let version_req = semver::VersionReq::parse(version_req_str)
            .with_context(|| format!("Invalid obelisk-version requirement: {version_req_str}"))?;
        let current_version = semver::Version::parse(PKG_VERSION)
            .with_context(|| format!("Invalid current version: {PKG_VERSION}"))?;
        if !version_req.matches(&current_version) {
            bail!(
                "Obelisk version mismatch: config requires {version_req_str}, but running version is {PKG_VERSION}",
            );
        }
        info!("Obelisk version {PKG_VERSION} matches requirement {version_req_str}",);
    }
    // Verify server
    Box::pin(ServerVerified::new(
        engines,
        config,
        secret_registry,
        js_runtime,
    ))
    .await
}

/// Verifies configuration without database schema check.
#[instrument(skip_all, fields(%deployment_id))]
pub(crate) async fn deployment_verify_config_compile_link(
    server_verified: ServerVerified,
    prepared_dirs: &PreparedDirs,
    deployment: DeploymentResolved,
    cas: Arc<dyn Cas>,
    deployment_id: DeploymentId,
    params: VerifyParams,
    termination_watcher: &mut watch::Receiver<()>,
) -> Result<ServerCompiledLinked, anyhow::Error> {
    info!("Verifying deployment configuration, compiling WASM components");
    let deployment_verified = deployment_verify_config(
        &server_verified,
        prepared_dirs,
        deployment,
        cas,
        params.clone(),
        termination_watcher,
    )
    .await?;
    deployment_compile_link(
        server_verified,
        deployment_verified,
        deployment_id,
        params,
        termination_watcher,
    )
    .await
}

#[instrument(skip_all, fields(%deployment_id))]
pub(crate) async fn deployment_compile_link(
    server_verified: ServerVerified,
    deployment_verified: DeploymentVerified,
    deployment_id: DeploymentId,
    params: VerifyParams,
    termination_watcher: &mut watch::Receiver<()>,
) -> Result<ServerCompiledLinked, anyhow::Error> {
    let compiled_and_linked = ServerCompiledLinked::new(
        deployment_id,
        deployment_verified,
        server_verified.launch,
        termination_watcher,
        params.suppress_type_checking_errors,
        params.suppress_linking_errors,
    )
    .await?;
    if compiled_and_linked.supressed_errors.is_none() {
        info!("Obelisk configuration was verified");
    } else {
        warn!("Obelisk configuration was verified with supressed errors");
    }
    Ok(compiled_and_linked)
}

#[instrument(skip_all)]
pub(crate) async fn deployment_verify_config(
    server_verified: &ServerVerified,
    prepared_dirs: &PreparedDirs,
    deployment: DeploymentResolved,
    cas: Arc<dyn Cas>,
    params: VerifyParams,
    termination_watcher: &mut watch::Receiver<()>,
) -> Result<DeploymentVerified, anyhow::Error> {
    let _cache_lock = cache_gc::lock_for_use(prepared_dirs.wasm_cache_dir.to_path_buf()).await?;
    let secret_registry =
        if params.runtime_config_availability == RuntimeConfigAvailability::AllowUnavailable {
            let mut undeclared_public_env = BTreeSet::new();
            config_prepass::collect_deployment_unregistered_public_env(
                &deployment,
                &server_verified.secret_registry,
                &mut undeclared_public_env,
            );
            Arc::new(
                server_verified
                    .secret_registry
                    .as_ref()
                    .clone()
                    .allow_unavailable_public_env(undeclared_public_env),
            )
        } else {
            server_verified.secret_registry.clone()
        };
    // Materialize deployment-owned WASM blobs from the CAS onto disk before compiling.
    let deployment =
        DeploymentRunnable::resolve(deployment, cas.as_ref(), &prepared_dirs.wasm_cache_dir)
            .await?;
    let mut deployment_verified = Box::pin(DeploymentVerified::fetch_and_verify_all(
        deployment,
        server_verified.http_servers.clone(),
        &server_verified.closed_http_servers,
        prepared_dirs.wasm_cache_dir.clone(),
        prepared_dirs.metadata_dir.clone(),
        params.runtime_config_availability,
        params.js_runtime,
        server_verified.component_cells.clone(),
        server_verified.fuel,
        termination_watcher,
        server_verified.database_subscription_interruption,
        server_verified.workflows_max_events_per_run,
        server_verified.workflows_response_refresh_interval,
        server_verified.webui.clone(),
        secret_registry,
        server_verified.global_http_config.clone(),
    ))
    .await?;
    deployment_verified.cache_lease = Some(Arc::new(cache_gc::pin(
        &prepared_dirs.wasm_cache_dir,
        &deployment_verified.cache_paths,
    )?));
    if params.runtime_config_availability != RuntimeConfigAvailability::AllowUnavailable {
        verify_exec_authorization(server_verified, &deployment_verified)?;
        verify_secret_exposure_authorization(server_verified, &deployment_verified)?;
    }
    trace!("Verified deployment: {deployment_verified:#?}");
    Ok(deployment_verified)
}

fn verify_exec_authorization(
    server: &ServerVerified,
    deployment: &DeploymentVerified,
) -> anyhow::Result<()> {
    let mut rejected = Vec::new();
    for exec in &deployment.activities_exec {
        let name = exec.component_id.name.as_ref();
        let digest = &exec.secret_exposure_digest;
        if !server
            .allowed_exec_activities
            .get(name)
            .is_some_and(|digests| digests.contains(digest))
        {
            rejected.push(format!(
                "exec activity `{name}` is not authorized:\n[allowed_exec_activities]\n\"{name}\" = \"{digest}\""
            ));
        }
    }
    ensure!(
        rejected.is_empty(),
        "deployment requests unauthorized native execution:\n\n{}",
        rejected.join("\n\n")
    );
    Ok(())
}

fn verify_secret_exposure_authorization(
    server: &ServerVerified,
    deployment: &DeploymentVerified,
) -> anyhow::Result<()> {
    let mut rejected = Vec::new();
    for activity in &deployment.activities_wasm {
        collect_rejected_secret_exposures(
            &server.secret_registry,
            activity.component_id().name.as_ref(),
            &activity.secret_exposure_digest,
            &activity.activity_config.exposed_secrets,
            &mut rejected,
        );
    }
    for activity in &deployment.activities_js {
        collect_rejected_secret_exposures(
            &server.secret_registry,
            activity.component_id().name.as_ref(),
            &activity.secret_exposure_digest,
            &activity.activity_config.exposed_secrets,
            &mut rejected,
        );
    }
    for exec in &deployment.activities_exec {
        let name = exec.component_id.name.as_ref();
        let digest = &exec.secret_exposure_digest;
        collect_rejected_secret_exposures(
            &server.secret_registry,
            name,
            digest,
            exec.secrets.as_ref().map_or(&[], |secrets| &secrets.names),
            &mut rejected,
        );
    }
    for webhook in deployment.webhooks_wasm_by_names.values() {
        collect_rejected_secret_exposures(
            &server.secret_registry,
            webhook.component_id.name.as_ref(),
            &webhook.secret_exposure_digest,
            &webhook.exposed_secrets,
            &mut rejected,
        );
    }
    for webhook in deployment.webhooks_js_by_names.values() {
        collect_rejected_secret_exposures(
            &server.secret_registry,
            webhook.component_id.name.as_ref(),
            &webhook.secret_exposure_digest,
            &webhook.exposed_secrets,
            &mut rejected,
        );
    }
    ensure!(
        rejected.is_empty(),
        "deployment requests unauthorized native execution or secret exposure:\n\n{}",
        rejected.join("\n\n")
    );
    Ok(())
}

fn collect_rejected_secret_exposures(
    registry: &SecretRegistry,
    component_name: &str,
    digest: &concepts::component_id::SecretExposureDigest,
    secrets: &[String],
    rejected: &mut Vec<String>,
) {
    for secret in secrets {
        if !registry.exposure_allowed(secret, component_name, digest) {
            rejected.push(format!(
                "secret `{secret}` is not exposed to component `{component_name}`:\n\
                 [secrets.{secret}.exposed_to]\n\"{component_name}\" = \"{digest}\""
            ));
        }
    }
}

fn append_digest_value(item: &mut Item, digest: &str) -> anyhow::Result<()> {
    let value = item
        .as_value_mut()
        .context("secret exposure authorization must be a digest or digest array")?;
    match value {
        toml_edit::Value::String(current) => {
            if current.value() != digest {
                let mut values = toml_edit::Array::new();
                values.push(current.value());
                values.push(digest);
                *value = toml_edit::Value::Array(values);
            }
        }
        toml_edit::Value::Array(values) => {
            let found = values.iter().any(|value| value.as_str() == Some(digest));
            if !found {
                values.push(digest);
            }
        }
        _ => bail!("secret exposure authorization must be a digest or digest array"),
    }
    Ok(())
}

pub(crate) async fn fix_app_digest_permissions(
    app_config_path: &Path,
    outputs: &[SecretConfigDigestOutput],
    exec_permissions: bool,
    secret_exposure: bool,
) -> anyhow::Result<()> {
    let source = tokio::fs::read_to_string(app_config_path)
        .await
        .with_context(|| format!("cannot read app config {app_config_path:?}"))?;
    let mut doc = source
        .parse::<DocumentMut>()
        .context("cannot parse app config as TOML")?;
    for output in outputs {
        let name = &output.component_name;
        let digest = output.secret_exposure_digest.to_string();
        if exec_permissions && output.component_kind == "activity_exec" {
            if doc.get("allowed_exec_activities").is_none() {
                doc.insert("allowed_exec_activities", Item::Table(Table::new()));
            }
            let table = doc["allowed_exec_activities"]
                .as_table_like_mut()
                .context("allowed_exec_activities must be a table")?;
            let before = table.get(name).map(ToString::to_string);
            if let Some(item) = table.get_mut(name) {
                append_digest_value(item, &digest)?;
            } else {
                table.insert(name, value(&digest));
            }
            if before != table.get(name).map(ToString::to_string) {
                warn!(
                    "Added app exec approval for `{name}` ({digest}) in {}",
                    app_config_path.display()
                );
            }
        }
        for secret in output.exposed_secrets.iter().filter(|_| secret_exposure) {
            let secret_item = doc
                .get_mut("secrets")
                .and_then(Item::as_table_mut)
                .and_then(|secrets| secrets.get_mut(secret))
                .with_context(|| format!("secret `{secret}` is not registered"))?;
            let before = secret_item.to_string();
            if let Some(inline) = secret_item.as_inline_table_mut() {
                if !inline.contains_key("exposed_to") {
                    inline.insert(
                        "exposed_to",
                        toml_edit::Value::InlineTable(toml_edit::InlineTable::new()),
                    );
                }
                let exposed_to = inline
                    .get_mut("exposed_to")
                    .and_then(toml_edit::Value::as_inline_table_mut)
                    .context("secret exposed_to must be a table")?;
                if let Some(current) = exposed_to.get_mut(name) {
                    let mut item = Item::Value(current.clone());
                    append_digest_value(&mut item, &digest)?;
                    *current = item.into_value().expect("value preserved");
                } else {
                    exposed_to.insert(name, digest.clone().into());
                }
            } else {
                let secret_table = secret_item
                    .as_table_mut()
                    .context("secret configuration must be a table")?;
                if !secret_table.contains_key("exposed_to") {
                    secret_table.insert("exposed_to", Item::Table(Table::new()));
                }
                let exposed_to = secret_table["exposed_to"]
                    .as_table_mut()
                    .context("secret exposed_to must be a table")?;
                if let Some(item) = exposed_to.get_mut(name) {
                    append_digest_value(item, &digest)?;
                } else {
                    exposed_to.insert(name, value(&digest));
                }
            }
            if secret_item.to_string() != before {
                warn!(
                    "Added exposure of secret `{secret}` to `{name}` ({digest}) in {}",
                    app_config_path.display()
                );
            }
        }
    }
    tokio::fs::write(app_config_path, doc.to_string())
        .await
        .with_context(|| format!("cannot write app config {app_config_path:?}"))?;
    Ok(())
}

async fn fix_platform_exec_permissions(
    path: &Path,
    outputs: &[SecretConfigDigestOutput],
    app_permissions: &AllowExecActivities,
) -> anyhow::Result<()> {
    let source = tokio::fs::read_to_string(path).await?;
    let mut doc = source.parse::<DocumentMut>()?;
    if doc.get("allowed_exec_activities").and_then(Item::as_str) == Some("*") {
        return Ok(());
    }
    let mut required: std::collections::BTreeMap<_, Vec<_>> = app_permissions
        .iter()
        .map(|(name, digests)| (name.clone(), digests.iter().cloned().collect()))
        .collect();
    for output in outputs
        .iter()
        .filter(|output| output.component_kind == "activity_exec")
    {
        required
            .entry(output.component_name.clone())
            .or_default()
            .push(output.secret_exposure_digest.clone());
    }
    if !required.is_empty() {
        if doc
            .get("allowed_exec_activities")
            .is_none_or(|item| item.as_table_like().is_none())
        {
            doc["allowed_exec_activities"] = Item::Table(Table::new());
        }
        let table = doc["allowed_exec_activities"]
            .as_table_like_mut()
            .expect("table initialized");
        for (name, digests) in required {
            for digest in &digests {
                let before = table.get(&name).map(ToString::to_string);
                if let Some(item) = table.get_mut(&name) {
                    append_digest_value(item, &digest.to_string())?;
                } else {
                    table.insert(&name, value(digest.to_string()));
                }
                if before != table.get(&name).map(ToString::to_string) {
                    warn!(
                        "Added platform exec approval for `{name}` ({digest}) in {}",
                        path.display()
                    );
                }
            }
        }
        let updated = doc.to_string();
        if updated != source {
            tokio::fs::write(path, updated).await?;
            warn!("Added platform exec permissions in {}", path.display());
        }
    }
    Ok(())
}

/// Look up the current deployment from the database.
/// Prefers Enqueued over Active; errors if neither exists.
async fn get_deployment_resolved_from_db(
    db_pool: &dyn DbPool,
) -> anyhow::Result<(DeploymentResolved, DeploymentId)> {
    let conn = db_pool
        .external_api_conn()
        .await
        .context("cannot get db connection for deployment lookup")?;
    let record = conn
        .get_current_deployment()
        .await
        .context("cannot query current deployment")?;
    let record = record
        .context("no Enqueued or Active deployment found in database; provide --deployment")?;
    let deployment = deployment_resolved_from_manifest(db_pool, &record.deployment_toml)
        .await
        .with_context(|| {
            format!(
                "cannot resolve deployment manifest for {:?}",
                record.deployment_id
            )
        })?;
    Ok((deployment, record.deployment_id))
}

/// A deployment authored locally and passed via `server run -d <toml>` / `--empty-deployment`.
pub(crate) struct LocalDeployment {
    processed_deployment_toml: String,
    files: Vec<DeploymentManifestFile>,
}

impl LocalDeployment {
    pub(crate) async fn from_path(deployment_path: &Path) -> anyhow::Result<Self> {
        let prepared = prepare_deployment_manifest_from_disk(deployment_path).await?;
        Ok(Self {
            processed_deployment_toml: prepared.deployment_toml,
            files: prepared.files,
        })
    }

    pub(crate) fn empty() -> Self {
        Self {
            processed_deployment_toml: String::new(),
            files: Vec::new(),
        }
    }
}

/// Root for parsing a stored manifest for resolution against the CAS.
///
/// Empty on purpose: a stored (processed) manifest has no submitter host to anchor relative paths
/// to. Deployment-owned references are addressed by content digest in the CAS, so a relative
/// path validated against an empty root stays relative: a logical filename,
/// never a storage address. Those become concrete on-disk paths only later, in
/// [`DeploymentRunnable::resolve`], which materializes their blobs from the CAS.
pub(crate) fn cas_deployment_dir() -> std::path::PathBuf {
    std::path::PathBuf::new()
}

/// Offline resolution for `deployment verify`: prepare the manifest from disk,
/// then insert all of its files into an in-memory CAS.
async fn resolve_deployment_offline(
    deployment_path: &Path,
) -> anyhow::Result<(DeploymentResolved, Arc<dyn Cas>)> {
    let prepared = prepare_deployment_manifest_from_disk(deployment_path).await?;
    let cas = Arc::new(InMemoryCas::default());
    for file in &prepared.files {
        let stored = cas
            .write_blob(&file.bytes)
            .await
            .with_context(|| format!("cannot store deployment file `{}`", file.path))?;
        ensure!(
            stored == file.digest,
            "prepared blob digest mismatch for `{}`: expected {}, got {stored}",
            file.path,
            file.digest
        );
    }
    let cas: Arc<dyn Cas> = cas;
    let mut resolved = resolve_manifest(&prepared.deployment_toml, cas.as_ref())
        .await
        .with_context(|| format!("cannot resolve deployment {deployment_path:?}"))?;
    resolved.source_path = Some(deployment_path.to_path_buf());
    Ok((resolved, cas))
}

/// Resolve a stored processed manifest by reading its referenced blobs from the CAS.
///
/// `${...}` env vars and secrets resolve here, in the server's environment.
async fn deployment_resolved_from_manifest(
    db_pool: &dyn concepts::storage::DbPool,
    deployment_toml: &str,
) -> anyhow::Result<DeploymentResolved> {
    let cas: Arc<dyn Cas> = db_pool
        .cas_conn()
        .await
        .context("cannot get CAS connection for deployment resolution")?
        .into();
    resolve_manifest(deployment_toml, cas.as_ref())
        .await
        .context("cannot resolve deployment manifest from the content-addressed store")
}

/// Transient server state whose every WASM component location is a concrete, runnable
/// reference: an absolute on-disk path or an OCI image.
///
/// `DeploymentResolved` is host-independent: a deployment-owned WASM is a *relative* path
/// addressed by content digest in the CAS (a stored manifest carries no submitter host).
/// Compiling/linking needs real files, so [`Self::resolve`] materializes each deployment-owned
/// blob from the CAS into the wasm cache and rewrites its location to that path. OCI
/// references already are concrete and pass through unchanged.
///
/// The inner value is private so the only way to obtain one is `resolve`; that makes it
/// impossible to feed an unresolved (relative-path) `DeploymentResolved` into compilation.
pub(crate) struct DeploymentRunnable {
    deployment: DeploymentResolved,
}

impl DeploymentRunnable {
    /// Resolve every deployment-owned WASM location against the CAS.
    pub(crate) async fn resolve(
        mut deployment: DeploymentResolved,
        cas: &dyn Cas,
        wasm_cache_dir: &Path,
    ) -> anyhow::Result<Self> {
        for c in &mut deployment.activities_wasm {
            materialize_wasm_location(
                &mut c.common.location,
                c.content_digest.as_ref(),
                cas,
                wasm_cache_dir,
            )
            .await?;
        }
        for c in &mut deployment.activities_stub {
            if let ActivityStubComponentConfigResolved::File(f) = c {
                materialize_wasm_location(
                    &mut f.common.location,
                    f.content_digest.as_ref(),
                    cas,
                    wasm_cache_dir,
                )
                .await?;
            }
        }
        for c in &mut deployment.activities_external {
            if let ActivityExternalComponentConfigResolved::File(f) = c {
                materialize_wasm_location(
                    &mut f.common.location,
                    f.content_digest.as_ref(),
                    cas,
                    wasm_cache_dir,
                )
                .await?;
            }
        }
        for c in &mut deployment.workflows_wasm {
            materialize_wasm_location(
                &mut c.common.location,
                c.content_digest.as_ref(),
                cas,
                wasm_cache_dir,
            )
            .await?;
        }
        for c in &mut deployment.webhooks_wasm {
            materialize_wasm_location(
                &mut c.common.location,
                c.content_digest.as_ref(),
                cas,
                wasm_cache_dir,
            )
            .await?;
        }
        Ok(Self { deployment })
    }

    fn into_resolved(self) -> DeploymentResolved {
        self.deployment
    }
}

/// Turn a single WASM component location into a concrete on-disk path.
///
/// - `Oci` and already-materialized absolute `Path`s are concrete and left untouched.
/// - A relative `Path` is deployment-owned: its bytes live in the CAS under `content_digest`.
///   Materialize them into `wasm_cache_dir` (keyed by digest, mirroring the OCI pull cache)
///   and rewrite the location to that absolute path.
async fn materialize_wasm_location(
    location: &mut ComponentLocationToml,
    content_digest: Option<&ContentDigest>,
    cas: &dyn Cas,
    wasm_cache_dir: &Path,
) -> anyhow::Result<()> {
    let ComponentLocationToml::Path(path) = location else {
        return Ok(()); // OCI reference: pulled later, during fetch.
    };
    if Path::new(path).is_absolute() {
        return Ok(()); // External file, read from disk at runtime.
    }
    let digest = content_digest.with_context(|| {
        format!("deployment-owned WASM component `{path}` is missing a content digest")
    })?;
    let target = content_digest_to_wasm_file(wasm_cache_dir, digest);
    // A corrupt file, e.g. one truncated by a full disk before writes were atomic, is deleted.
    if crate::oci::verify_cached_file(&target, digest)
        .await
        .is_err()
    {
        let bytes = cas.read_blob(digest).await?.with_context(|| {
            format!("blob {digest} for WASM component `{path}` not present in the CAS")
        })?;
        // The temp file is removed on failure, so a full disk leaves no partial blob behind.
        let tmp = tempfile::NamedTempFile::new_in(wasm_cache_dir)
            .with_context(|| format!("cannot create temp file in {wasm_cache_dir:?}"))?;
        tokio::fs::write(tmp.path(), &bytes)
            .await
            .with_context(|| format!("cannot write WASM blob to cache file {target:?}"))?;
        tmp.persist(&target)
            .map_err(|err| err.error)
            .with_context(|| format!("cannot persist WASM blob to cache file {target:?}"))?;
    }
    *location = ComponentLocationToml::Path(target.to_string_lossy().into_owned());
    Ok(())
}

/// Upload a new deployment's file blobs to the CAS and build its Inactive [`DeploymentRecord`]
/// without inserting it. Deferring the insert until after a successful
/// compile with [`DbExternalApi::insert_deployment_with_components`]
/// means startup, like submit, never persists a deployment that failed verification.
async fn write_to_cas_prepare_deployment_record(
    db_pool: &dyn concepts::storage::DbPool,
    deployment_id: DeploymentId,
    deployment_toml: String,
    files: Vec<DeploymentManifestFile>,
    description: Option<String>,
) -> anyhow::Result<(DeploymentRecord, Vec<DeploymentComponentFileRecord>)> {
    // Upload referenced blobs to the CAS first, so a later restart can resolve from it.
    let cas = db_pool
        .cas_conn()
        .await
        .context("cannot get CAS connection for deployment file upload")?;
    let mut file_records = Vec::with_capacity(files.len());
    for file in files {
        cas.write_blob(&file.bytes)
            .await
            .with_context(|| format!("cannot upload deployment file `{}`", file.path))?;
        file_records.push(DeploymentFileRecord {
            path: file.path,
            digest: file.digest,
            size: u64::try_from(file.bytes.len()).expect("file length fits u64"),
        });
    }

    let now = Timestamp::now();
    let digest = DeploymentRecord::compute_digest(&deployment_toml);
    let component_files =
        DeploymentManifest::try_from_toml(&deployment_toml, &cas_deployment_dir())?
            .component_file_records();
    Ok((
        DeploymentRecord {
            deployment_id,
            description: description.filter(|description| !description.is_empty()),
            digest,
            created_at: now,
            updated_at: now,
            last_active_at: None,
            last_active_app_config_digest: None,
            status: DeploymentStatus::Inactive,
            deployment_toml,
            obelisk_version: PKG_VERSION.to_string(),
            created_by: Some("server".to_string()),
            files: file_records,
        },
        component_files,
    ))
}

type DbClose = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) fn create_engines(
    config: &ServerConfigToml,
    prepared_dirs: &PreparedDirs,
) -> Result<Engines, anyhow::Error> {
    let fuel: Option<u64> = config.wasm_global_config.fuel.into();
    let consume_fuel = fuel.is_some();
    let engine_config = EngineConfig {
        codegen_cache_dir: prepared_dirs.codegen_cache_dir.clone(),
        codegen_cache_max_size: Some(config.wasm_global_config.codegen_cache.max_size.into()),
        consume_fuel,
        parallel_compilation: config.wasm_global_config.parallel_compilation,
        debug: config.wasm_global_config.debug,
        pooling_config: match config.wasm_global_config.allocator_config {
            WasmtimeAllocatorConfig::OnDemand => PoolingConfig::OnDemand,
            WasmtimeAllocatorConfig::Pooling => {
                PoolingConfig::Pooling(config.wasm_global_config.wasmtime_pooling_config.into())
            }
            WasmtimeAllocatorConfig::Auto => PoolingConfig::PoolingWithFallback(
                config.wasm_global_config.wasmtime_pooling_config.into(),
            ),
        },
    };
    Ok(Engines::new(engine_config)?)
}

/// What to persist once the deployment has compiled and verified. Deferring activation past
/// verification keeps a broken deployment from being marked active.
enum DeploymentPersist {
    AlreadyActive,
    ActivateEnqueued,
    /// The content is already stored under this ID; replace its description and bump `updated_at`.
    Refresh {
        description: Option<String>,
    },
    Insert {
        record: Box<DeploymentRecord>,
        component_files: Vec<DeploymentComponentFileRecord>,
    },
}

struct StartupDeployment {
    deployment_id: DeploymentId,
    digest: ContentDigest,
    resolved: DeploymentResolved,
    persist: DeploymentPersist,
}

async fn resolve_startup_deployment(
    db_pool: &dyn DbPool,
    deployment: Option<LocalDeployment>,
    description: Option<String>,
    selected: Option<DeploymentId>,
    span: &Span,
) -> Result<StartupDeployment, anyhow::Error> {
    if let Some(deployment) = deployment {
        // --deployment or `--deployment-empty` provided: prepare, insert+activate after verify.
        if let Some(id) = selected {
            // `--empty-deployment --deployment-id`: reuse or create the empty deployment under `id`.
            assert!(
                deployment.processed_deployment_toml.is_empty(),
                "--deployment-id conflicts with --deployment"
            );
            span.record("deployment_id", tracing::field::display(&id));
            let existing = db_pool
                .external_api_conn()
                .await
                .context("cannot get db connection for deployment lookup")?
                .get_deployment(id)
                .await?;
            if let Some(record) = existing {
                ensure!(
                    record.deployment_toml.is_empty(),
                    "deployment {id} is not empty"
                );
                info!("Empty deployment already stored, reusing it");
                return Ok(StartupDeployment {
                    deployment_id: id,
                    digest: record.digest,
                    resolved: DeploymentResolved::default(),
                    persist: DeploymentPersist::Refresh { description },
                });
            }
            if let Some(stored_id) = stored_deployment_id(db_pool, "").await? {
                bail!("the empty deployment is already stored as {stored_id}, not {id}");
            }
            let (record, component_files) = write_to_cas_prepare_deployment_record(
                db_pool,
                id,
                String::new(),
                Vec::new(),
                description,
            )
            .await?;
            return Ok(StartupDeployment {
                deployment_id: id,
                digest: record.digest.clone(),
                resolved: DeploymentResolved::default(),
                persist: DeploymentPersist::Insert {
                    record: Box::new(record),
                    component_files,
                },
            });
        }
        if let Some(stored_id) =
            stored_deployment_id(db_pool, &deployment.processed_deployment_toml).await?
        {
            span.record("deployment_id", tracing::field::display(&stored_id));
            info!("Deployment content already stored, reusing it");
            let resolved =
                deployment_resolved_from_manifest(db_pool, &deployment.processed_deployment_toml)
                    .await?;
            return Ok(StartupDeployment {
                deployment_id: stored_id,
                digest: DeploymentRecord::compute_digest(&deployment.processed_deployment_toml),
                resolved,
                persist: DeploymentPersist::Refresh { description },
            });
        }
        let new_deployment_id = DeploymentId::generate();
        span.record("deployment_id", tracing::field::display(&new_deployment_id));
        let (record, component_files) = write_to_cas_prepare_deployment_record(
            db_pool,
            new_deployment_id,
            deployment.processed_deployment_toml,
            deployment.files,
            description,
        )
        .await?;
        // Same as if `DeploymentRecord` was in DB already.
        let resolved = deployment_resolved_from_manifest(db_pool, &record.deployment_toml).await?;
        Ok(StartupDeployment {
            deployment_id: new_deployment_id,
            digest: record.digest.clone(),
            resolved,
            persist: DeploymentPersist::Insert {
                record: Box::new(record),
                component_files,
            },
        })
    } else {
        // No --deployment: pick up from the DB. An Enqueued deployment (queued for this
        // restart) is activated only after it verifies; see the post-verify block below.
        let conn = db_pool
            .external_api_conn()
            .await
            .context("cannot get db connection for deployment lookup")?;
        let record = if let Some(id) = selected {
            Some(
                conn.get_deployment(id)
                    .await?
                    .with_context(|| format!("deployment {id} not found"))?,
            )
        } else {
            conn.get_current_deployment()
                .await
                .context("cannot query current deployment")?
        };
        if let Some(record) = record {
            let resolved =
                deployment_resolved_from_manifest(db_pool, &record.deployment_toml).await?;
            span.record(
                "deployment_id",
                tracing::field::display(&record.deployment_id),
            );
            let persist = if record.status != DeploymentStatus::Active {
                info!("Verifying enqueued deployment before activation");
                DeploymentPersist::ActivateEnqueued
            } else {
                info!("Using the currently active deployment");
                DeploymentPersist::AlreadyActive
            };
            Ok(StartupDeployment {
                deployment_id: record.deployment_id,
                digest: record.digest,
                resolved,
                persist,
            })
        } else {
            // empty db
            if let Some(stored_id) = stored_deployment_id(db_pool, "").await? {
                span.record("deployment_id", tracing::field::display(&stored_id));
                info!("No current deployment; activating the stored empty deployment");
                return Ok(StartupDeployment {
                    deployment_id: stored_id,
                    digest: DeploymentRecord::compute_digest(""),
                    resolved: DeploymentResolved::default(),
                    persist: DeploymentPersist::Refresh { description: None },
                });
            }
            let new_deployment_id = DeploymentId::generate();
            span.record("deployment_id", tracing::field::display(&new_deployment_id));
            info!("No deployment found in DB; starting with empty deployment");
            let (record, component_files) = write_to_cas_prepare_deployment_record(
                db_pool,
                new_deployment_id,
                String::new(),
                Vec::new(),
                None,
            )
            .await?;
            Ok(StartupDeployment {
                deployment_id: new_deployment_id,
                digest: record.digest.clone(),
                resolved: DeploymentResolved::default(),
                persist: DeploymentPersist::Insert {
                    record: Box::new(record),
                    component_files,
                },
            })
        }
    }
}

/// The deployment storing this processed manifest, as digests are unique.
async fn stored_deployment_id(
    db_pool: &dyn DbPool,
    deployment_toml: &str,
) -> Result<Option<DeploymentId>, anyhow::Error> {
    db_pool
        .external_api_conn()
        .await
        .context("cannot get db connection for deployment lookup")?
        .get_deployment_id_by_digest(&DeploymentRecord::compute_digest(deployment_toml))
        .await
        .context("cannot look up deployment by digest")
}

async fn persist_startup_deployment(
    db_pool: &dyn DbPool,
    deployment_id: DeploymentId,
    persist: DeploymentPersist,
    component_registry_ro: &ComponentConfigRegistryRO,
) -> Result<(), anyhow::Error> {
    match persist {
        DeploymentPersist::AlreadyActive | DeploymentPersist::ActivateEnqueued => {}
        DeploymentPersist::Refresh { description } => {
            let api_conn = db_pool
                .external_api_conn()
                .await
                .context("cannot get db connection for deployment refresh")?;
            allow_full_database(
                api_conn
                    .refresh_deployment(deployment_id, description, Timestamp::now())
                    .await
                    .context("cannot refresh deployment"),
            )?;
        }
        DeploymentPersist::Insert {
            record,
            component_files,
        } => {
            let api_conn = db_pool
                .external_api_conn()
                .await
                .context("cannot get db connection for deployment insertion")?;
            let (component_metadata, deployment_components) =
                build_component_metadata_records(deployment_id, component_registry_ro);
            api_conn
                .insert_deployment_with_components(
                    *record,
                    component_metadata,
                    deployment_components,
                    component_files,
                )
                .await
                .context("cannot insert deployment")?;
        }
    }
    Ok(())
}

/// Startup writes must not stop the server: freeing space takes a running server.
fn allow_full_database<T>(result: Result<T, anyhow::Error>) -> Result<Option<T>, anyhow::Error> {
    match result {
        Ok(ok) => Ok(Some(ok)),
        Err(err)
            if matches!(
                err.downcast_ref::<DbErrorWrite>(),
                Some(DbErrorWrite::Generic(DbErrorGeneric::Full))
            ) =>
        {
            error!("Starting with a full database: {err:#}");
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// Persists a `server.startup.failed` event so a failed start is visible to operators, who
/// otherwise only see the process exit.
async fn record_startup_failed<T>(
    db_pool: &dyn DbPool,
    stage: &str,
    deployment_id: Option<DeploymentId>,
    result: Result<T, anyhow::Error>,
) -> Result<T, anyhow::Error> {
    let Err(err) = result else {
        return result;
    };
    let (error, error_truncated) = bounded_system_event_text(&format!("{err:#}"));
    let mut details = serde_json::json!({
        "stage": stage,
        "error": error,
        "error_truncated": error_truncated,
    });
    if let Some(missing) = err.downcast_ref::<MissingRuntimeValues>() {
        details["missing_secrets"] = serde_json::json!(missing.secrets);
        details["missing_env"] = serde_json::json!(missing.public_env);
    }
    crate::server::system_event_writer::record(
        db_pool,
        concepts::storage::SystemEventCode::ServerStartupFailed,
        None,
        deployment_id,
        details,
    )
    .await;
    Err(err)
}

#[instrument(skip_all, name = "init", fields(deployment_id))]
#[expect(clippy::too_many_arguments)]
pub(crate) async fn run_internal(
    config: ServerConfigToml,
    deployment: Option<LocalDeployment>,
    description: Option<String>,
    path_prefixes: PathPrefixes,
    params: RunParams,
    prepared_dirs: PreparedDirs,
    mut termination_watcher: watch::Receiver<()>,
    secret_registry: Arc<SecretRegistry>,
) -> anyhow::Result<()> {
    let api_listening_addr = config.api.enabled.then_some(config.api.listening_addr);
    config.idle_report.validate(&config.database)?;
    let idle_config = config.idle_report.clone();
    let health_listening_addr = config.health.listening_addr;
    let mut idle_db = None;
    let selected_deployment = config.startup_deployment_id;
    let dev = config.dev;
    let api_auth = api_listening_addr
        .map(|_| crate::server::auth::ApiAuth::new(&config.api, params.api_token.clone()))
        .transpose()?
        .map(Arc::new);

    let secret_registry = Arc::new(
        secret_registry.with_internal_token(api_auth.as_ref().map(|auth| auth.startup_token()))?,
    );

    let timers_watcher = config.timers_watcher;
    let cancel_watcher = config.cancel_watcher;
    let maintenance_gc_config = config.maintenance.gc;
    let maintenance_gc = maintenance_gc_config
        .enabled
        .then(|| maintenance_gc::ValidatedConfig::new(maintenance_gc_config))
        .transpose()?;
    let database = config.database.clone();

    // Open the database pool before compilation so that in the no-deployment case
    // we can read the active/enqueued deployment from it.
    let (db_pool, db_close): (Arc<dyn DbPool>, DbClose) = match &database {
        DatabaseConfigToml::Sqlite(sqlite_config_toml) => {
            let db_dir = sqlite_config_toml
                .get_sqlite_dir(&path_prefixes, &secret_registry)
                .await?;
            let sqlite_config = SqliteConfig {
                litestream_socket: sqlite_config_toml
                    .get_litestream_socket(&path_prefixes, &secret_registry)?,
                litestream_sync: sqlite_config_toml.get_litestream_sync(),
                ..sqlite_config_toml.as_sqlite_config()
            };
            let sqlite_file = db_dir.join(SQLITE_FILE_NAME);
            if params.clean_sqlite_directory {
                warn!("Deleting sqlite directory {db_dir:?}");
                tokio::fs::remove_dir_all(&db_dir)
                    .await
                    .or_else(ignore_not_found)
                    .with_context(|| format!("cannot delete database directory `{db_dir:?}`"))?;
                tokio::fs::create_dir_all(&db_dir)
                    .await
                    .with_context(|| format!("cannot create database directory {db_dir:?}"))?;
            }
            let db_pool = Arc::new(
                SqlitePool::new(&sqlite_file, sqlite_config)
                    .await
                    .with_context(|| format!("cannot open sqlite file {sqlite_file:?}"))?,
            );
            let db_close = Box::pin({
                let db_pool = db_pool.clone();
                async move { db_pool.close().await }
            });
            idle_db = Some(db_pool.as_ref().clone());
            (db_pool, db_close)
        }
        DatabaseConfigToml::Postgres(postgres_config_toml) => {
            let db_pool = Arc::new(
                PostgresPool::new(
                    postgres_config_toml.as_config(&secret_registry)?,
                    postgres_config_toml.as_provision_policy(),
                )
                .await
                .context("canont initialize postgres connection pool")?,
            );
            let db_close = Box::pin({
                let db_pool = db_pool.clone();
                async move { db_pool.close().await }
            });
            (db_pool, db_close)
        }
    };
    // `server run` defers missing required values until they can be recorded.
    record_startup_failed(
        db_pool.as_ref(),
        "runtime_values",
        None,
        secret_registry
            .ensure_runtime_values()
            .map_err(anyhow::Error::from),
    )
    .await?;
    let runtime_config_availability = RuntimeConfigAvailability::Strict;
    let span = Span::current();
    let StartupDeployment {
        deployment_id: active_deployment_id,
        digest: deployment_digest,
        resolved: deployment_resolved,
        persist,
    } = record_startup_failed(
        db_pool.as_ref(),
        "deployment_resolve",
        None,
        resolve_startup_deployment(
            db_pool.as_ref(),
            deployment,
            description,
            selected_deployment,
            &span,
        )
        .await,
    )
    .await?;
    let engines = record_startup_failed(
        db_pool.as_ref(),
        "engines",
        Some(active_deployment_id),
        create_engines(&config, &prepared_dirs),
    )
    .await?;
    if let Err(err) = config_prepass::preflight_runtime_config(
        &config.outbound_http.allowed_hosts,
        Some(&deployment_resolved),
        &secret_registry,
        runtime_config_availability,
    ) {
        let (error, error_truncated) = bounded_system_event_text(&err.to_string());
        let missing_public_env_count = err.public_env.len();
        let missing_secret_count = err.secrets.len();
        crate::server::system_event_writer::record(
            db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerStartupFailed,
            None,
            Some(active_deployment_id),
            serde_json::json!({
                "stage": "deployment_preflight",
                "error": error,
                "error_truncated": error_truncated,
                "missing_public_env": err.public_env,
                "missing_public_env_count": missing_public_env_count,
                "missing_secrets": err.secrets,
                "missing_secret_count": missing_secret_count,
            }),
        )
        .await;
        return Err(err.into());
    }
    let server_verified = record_startup_failed(
        db_pool.as_ref(),
        "server_verify",
        Some(active_deployment_id),
        server_verify(config, engines, secret_registry, params.js_runtime).await,
    )
    .await?;
    if let Err(err) = config_prepass::preflight(
        &server_verified,
        Some(&deployment_resolved),
        runtime_config_availability,
    ) {
        let (error, error_truncated) = bounded_system_event_text(&err.to_string());
        crate::server::system_event_writer::record(
            db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerStartupFailed,
            None,
            Some(active_deployment_id),
            serde_json::json!({
                "stage": "deployment_preflight",
                "error": error,
                "error_truncated": error_truncated,
            }),
        )
        .await;
        return Err(err.into());
    }
    let cas: Arc<dyn Cas> = record_startup_failed(
        db_pool.as_ref(),
        "cas_open",
        Some(active_deployment_id),
        db_pool.cas_conn().await.map_err(anyhow::Error::from),
    )
    .await?
    .into();
    let compiled_and_linked = record_startup_failed(
        db_pool.as_ref(),
        "deployment_compile_link",
        Some(active_deployment_id),
        Box::pin(deployment_verify_config_compile_link(
            server_verified.clone(),
            &prepared_dirs,
            deployment_resolved,
            cas,
            active_deployment_id,
            VerifyParams {
                dir_params: PrepareDirsParams {
                    clean_cache: params.dir_params.clean_cache,
                    clean_codegen_cache: params.dir_params.clean_codegen_cache,
                },
                runtime_config_availability: RuntimeConfigAvailability::Strict,
                suppress_type_checking_errors: params.suppress_type_checking_errors,
                suppress_linking_errors: false,
                js_runtime: params.js_runtime,
                dev: false,
            },
            &mut termination_watcher,
        ))
        .instrument(span.clone())
        .await,
    )
    .await?;
    // Persist only now that the deployment has compiled and verified, matching the submit path.
    record_startup_failed(
        db_pool.as_ref(),
        "deployment_activate",
        Some(active_deployment_id),
        persist_startup_deployment(
            db_pool.as_ref(),
            active_deployment_id,
            persist,
            &compiled_and_linked.component_registry_ro,
        )
        .await,
    )
    .await?;

    let cancel_registry = CancelRegistry::new();
    let subscription_interruption = database.get_subscription_interruption();
    let webhooks_wasm_cell = server_verified.component_cells.webhooks_wasm.task_limiter();

    let server_init = record_startup_failed(
        db_pool.as_ref(),
        "spawn_tasks",
        Some(active_deployment_id),
        spawn_tasks_and_threads(
            server_verified,
            active_deployment_id,
            deployment_digest,
            db_pool.clone(),
            db_close,
            compiled_and_linked,
            webhooks_wasm_cell,
            timers_watcher,
            cancel_watcher,
            maintenance_gc_config,
            maintenance_gc,
            &cancel_registry,
            &termination_watcher,
            prepared_dirs.clone(),
            api_auth.as_ref(),
        )
        .instrument(span)
        .await,
    )
    .await?;
    let deployment_switch_manager = server_init.deployment_switch_manager.clone();
    let http_activity = server_init.server_verified.http_activity.clone();
    let _idle_task = if idle_config.url.is_some() {
        let db = idle_db.expect("idle configuration requires SQLite");
        let deployment_ctx = server_init.deployment_ctx.clone();
        Some(AbortOnDropHandle::new(
            utils::spawn::spawn_named(
                "idle_detector",
                crate::server::request_cancellation::until_terminated(
                    termination_watcher.clone(),
                    crate::server::idle::run(idle_config, db, http_activity.clone(), move || {
                        let deployment_ctx = deployment_ctx.clone();
                        async move {
                            deployment_ctx
                                .read()
                                .await
                                .exec_task_handles
                                .iter()
                                .map(|executor| executor.pending_execution_filter().clone())
                                .collect()
                        }
                    }),
                ),
            )
            .abort_handle(),
        ))
    } else {
        None
    };
    let _health_task = if let Some(health_listening_addr) = health_listening_addr {
        let listener = TcpListener::bind(health_listening_addr)
            .await
            .with_context(|| format!("cannot bind health listener to {health_listening_addr}"))?;
        info!("Serving health probes at http://{health_listening_addr}/health");
        Some(AbortOnDropHandle::new(
            utils::spawn::spawn_named(
                "health_server",
                crate::server::request_cancellation::until_terminated(
                    termination_watcher.clone(),
                    crate::server::health::serve(listener, server_init.db_pool.clone()),
                ),
            )
            .abort_handle(),
        ))
    } else {
        None
    };
    let app_router = app_router(WebApiState {
        server_verified: server_init.server_verified.clone(),
        deployment_ctx: server_init.deployment_ctx.clone(),
        db_pool: server_init.db_pool.clone(),
        cancel_registry,
        termination_watcher: termination_watcher.clone(),
        subscription_interruption,
        prepared_dirs: server_init.prepared_dirs.clone(),
        deployment_switch_manager: deployment_switch_manager.clone(),
        gc_info: maintenance_gc_config.server_info(),
        http_servers_info: server_init
            .server_verified
            .http_servers
            .iter()
            .map(|server| rest_types::server::ServerInfoHttpServer {
                name: server.name.to_string(),
                has_routes: false,
                public_url: server.public_url.clone(),
            })
            .collect(),
    });
    if let Some(api_listening_addr) = api_listening_addr {
        let app = app_router;
        let api_auth = api_auth.expect("enabled API has authentication");
        let app_svc = {
            if dev {
                // Keep credentials out of tracing sinks, which may ship logs elsewhere.
                eprintln!(
                    "API startup token: {}",
                    api_auth.startup_token().expose_secret()
                );
            }
            app.layer(axum::middleware::from_fn_with_state(
                api_auth,
                crate::server::auth::auth_middleware,
            ))
            .layer(axum::middleware::from_fn_with_state(
                http_activity.clone(),
                crate::server::idle::middleware,
            ))
            .into_make_service()
        };
        let listener = match TcpListener::bind(api_listening_addr).await {
            Ok(listener) => listener,
            Err(source) => {
                crate::server::system_event_writer::record(
                    server_init.db_pool.as_ref(),
                    concepts::storage::SystemEventCode::ServerStartupFailed,
                    None,
                    Some(active_deployment_id),
                    serde_json::json!({
                        "stage": "api_bind",
                        "api_listening_addr": api_listening_addr.to_string(),
                        "error": source.to_string(),
                    }),
                )
                .await;
                return Err(source).with_context(|| format!("cannot bind to {api_listening_addr}"));
            }
        };
        {
            let permit = deployment_switch_manager
                .try_acquire_switch_permit()
                .map_err(|err| anyhow::anyhow!("deployment activation unavailable: {err:?}"))?;
            deployment_switch_manager
                .spawn_critical_hot_switch(None, active_deployment_id, permit)
                .await
                .map_err(|err| anyhow::anyhow!("deployment activation failed: {err:?}"))?;
        }
        crate::server::system_event_writer::record(
            server_init.db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerStartupCompleted,
            None,
            Some(active_deployment_id),
            serde_json::json!({"api_listening_addr": api_listening_addr.to_string()}),
        )
        .await;

        let (graceful_shutdown_sender, graceful_shutdown_receiver) = oneshot::channel();
        let mut http_server = utils::spawn::spawn_named("api_server", async move {
            axum::serve(listener, app_svc)
                .with_graceful_shutdown(async move {
                    let _ = graceful_shutdown_receiver.await;
                })
                .await
        });
        let _http_server_abort = AbortOnDropHandle::new(http_server.abort_handle());
        info!("Serving API requests at {api_listening_addr}");
        obelisk_is_ready();

        let server_result = tokio::select! {
            server_result = &mut http_server => Some(server_result),
            _ = termination_watcher.changed() => None,
        };
        if let Some(server_result) = server_result {
            server_init.close().await;
            server_result
                .context("API server task failed")?
                .with_context(|| format!("server error listening on {api_listening_addr}"))?;
        } else {
            let _ = graceful_shutdown_sender.send(());
            if let Ok(server_result) =
                tokio::time::timeout(REQUEST_CANCELLATION_GRACE_PERIOD, &mut http_server).await
            {
                server_init.close().await;
                server_result
                    .context("API server task failed")?
                    .with_context(|| format!("server error listening on {api_listening_addr}"))?;
            } else {
                server_init.close().await;
                if let Ok(server_result) =
                    tokio::time::timeout(HTTP_SERVER_DRAIN_TIMEOUT, &mut http_server).await
                {
                    server_result
                        .context("API server task failed")?
                        .with_context(|| {
                            format!("server error listening on {api_listening_addr}")
                        })?;
                } else {
                    warn!("Aborting API server drain after shutdown timeout");
                    http_server.abort();
                    let _ = http_server.await;
                }
            }
        }
        debug!("Server {api_listening_addr} has been closed");
    } else {
        {
            let permit = deployment_switch_manager
                .try_acquire_switch_permit()
                .map_err(|err| anyhow::anyhow!("deployment activation unavailable: {err:?}"))?;
            deployment_switch_manager
                .spawn_critical_hot_switch(None, active_deployment_id, permit)
                .await
                .map_err(|err| anyhow::anyhow!("deployment activation failed: {err:?}"))?;
        }
        crate::server::system_event_writer::record(
            server_init.db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerStartupCompleted,
            None,
            Some(active_deployment_id),
            serde_json::json!({"api_listening_addr": null}),
        )
        .await;
        obelisk_is_ready();
        let _: Result<_, _> = termination_watcher.changed().await;
        server_init.close().await;
    }
    Ok(())
}

fn obelisk_is_ready() {
    info!("Obelisk {} is ready", shadow::LONG_VERSION);
}

#[derive(Clone)]
pub(crate) struct ServerVerified {
    pub(crate) api_max_stream_duration: Duration,
    http_activity: utils::http_activity::HttpActivity,
    pub(crate) app_toml: String,
    pub(crate) app_env_prefix: String,
    pub(crate) app_name: String,
    js_runtime: JsRuntimeMode,
    pub(crate) app_config_digest: AppConfigDigest,
    pub(crate) app_policy: AppPolicyV1,
    platform_exec_activities: crate::config::server::PlatformExecActivities,
    launch: ServerVerifiedLaunch,
    allowed_exec_activities: AllowExecActivities,
    http_servers: Vec<HttpServer>,
    /// Configured servers held closed by the credential or publicity gate.
    closed_http_servers: Vec<String>,
    ignored_public_http_servers: Vec<(String, crate::config::server::PublicHttpServerIgnored)>,
    fuel: Option<u64>,
    component_cells: ComponentCells,
    database_subscription_interruption: Option<Duration>,
    workflows_max_events_per_run: usize,
    workflows_response_refresh_interval: usize,
    webui: Option<WebuiWebhook>,
    max_deployment_file_bytes: u32,
    max_persisted_value_size_bytes: u64,
    max_transport_message_size_bytes: u64,
    global_http_config: GlobalHttpConfig,
    server_http_policy_audit: serde_json::Value,
    server_configuration_event_id: Option<SystemEventId>,
    environment_audit: serde_json::Value,
    /// The server's own `[[outbound_http.allowed_host]]` entries, verbatim. Kept so the
    /// `config_prepass::preflight` can report unregistered secret names before they are
    /// dropped by resolution, and locate its per-entry advisories in `source_path`.
    server_outbound_allowed_hosts: Vec<AllowedHostToml>,
    /// Path to the app.toml the policy was loaded from, if any. Used by the pre-pass to
    /// annotate `[[outbound_http.allowed_host]]` advisories with their source line.
    source_path: Option<PathBuf>,
    /// Operator-owned secret registry, resolved before the runtime started. Carried
    /// here so runtime redeploys/submits resolve deployment secret references without
    /// re-reading the (already wiped) process environment.
    secret_registry: Arc<SecretRegistry>,
}

#[derive(Clone)]
struct ServerVerifiedLaunch {
    engines: Engines,
    v8_executor: V8Executor,
    /// `limits.webhooks.wasm.memory`, applied to every WASM webhook store.
    webhooks_wasm_memory: Option<u64>,
    webhook_request_timeout: Duration,
    webhook_max_stream_duration: Duration,
    webhook_persist_on_outbound_http: bool,
    build_semaphore: Option<u64>,
    max_persisted_value_size_bytes: u64,
    /// Bound on captured writes collected during a single replay pass. See
    /// `WorkflowsGlobalConfigToml::max_replay_captured_writes`.
    workflows_max_replay_captured_writes: usize,
    workflow_js_runtime: WorkflowJsRuntime,
    activity_js_runtime: ActivityJsRuntime,
    webhook_js_runtime: WebhookJsRuntime,
}

impl ServerVerified {
    pub(crate) const fn max_persisted_value_size_bytes(&self) -> u64 {
        self.max_persisted_value_size_bytes
    }

    pub(crate) const fn max_deployment_file_bytes(&self) -> u32 {
        self.max_deployment_file_bytes
    }

    #[expect(clippy::cast_possible_truncation)]
    pub(crate) const fn max_transport_message_size_bytes(&self) -> usize {
        self.max_transport_message_size_bytes as usize
    }

    #[instrument(name = "ServerVerified::new", skip_all)]
    async fn new(
        engines: Engines,
        config: ServerConfigToml,
        secret_registry: Arc<SecretRegistry>,
        js_runtime: JsRuntimeMode,
    ) -> Result<ServerVerified, anyhow::Error> {
        debug!("Using server toml: {config:#?}");
        config.idle_report.validate(&config.database)?;
        let v8_config = config.v8;
        let webhook_request_timeout = config.webhooks.request_timeout.into();
        let concurrency_cells = config.limits.resolve_cells()?;
        let thread_stack_size = usize::try_from(u64::from(v8_config.thread_stack_size))
            .context("v8.thread_stack_size does not fit usize")?;
        anyhow::ensure!(
            thread_stack_size > 0,
            "`v8.thread_stack_size` must be greater than zero"
        );
        let v8_executor = V8Executor::new(concurrency_cells.v8_executor_config(thread_stack_size)?);
        let http_servers = config.enabled_http_servers()?;
        if let Some(server) = http_servers.iter().find(|server| server.api_auth) {
            ensure!(
                config.api.enabled,
                "`http_server.{}.api_auth` requires an enabled API",
                server.name
            );
        }
        let closed_http_servers = config.closed_http_servers();
        for name in &closed_http_servers {
            if name == "internal" {
                warn!(
                    "HTTP server `internal` does not start: configure `oidc` or `api_auth` in server.toml, or use `--dev` for local development"
                );
            } else {
                info!(
                    "HTTP server `{name}` does not start: it has no `oidc` or `api_auth`, and app.toml \
                 `public_http_servers` does not list it"
                );
            }
        }
        let ignored_public_http_servers = config.ignored_public_http_servers();
        let webui_enabled = http_servers
            .iter()
            .any(|server| &**server.name == HTTP_SERVER_NAME_WEBUI);
        if webui_enabled && !config.api.enabled {
            anyhow::bail!(
                "cannot expose webui without enabling the API (`api.enabled = false` is set)"
            );
        }
        let fuel: Option<u64> = config.wasm_global_config.fuel.into();
        let workflows_max_replay_captured_writes =
            config.workflows_global_config.max_replay_captured_writes;
        let (workflow_js_runtime, activity_js_runtime, webhook_js_runtime) =
            if js_runtime == JsRuntimeMode::V8 {
                (
                    WorkflowJsRuntime::V8,
                    ActivityJsRuntime::V8,
                    WebhookJsRuntime::V8,
                )
            } else {
                (
                    WorkflowJsRuntime::BoaWasm,
                    ActivityJsRuntime::BoaWasm,
                    WebhookJsRuntime::BoaWasm,
                )
            };
        let component_cells = concurrency_cells.for_js_runtime(js_runtime == JsRuntimeMode::V8);
        let workflows_max_events_per_run = config.workflows_global_config.max_events_per_run;
        if workflows_max_events_per_run == 0 {
            bail!("`workflows.max_events_per_run` must be greater than zero");
        }
        let size_limits = config.limits.resolve_sizes()?;
        let workflows_response_refresh_interval =
            config.workflows_global_config.response_refresh_interval;
        if workflows_response_refresh_interval == 0 {
            bail!("`workflows.response_refresh_interval` must be greater than zero");
        }
        if workflows_response_refresh_interval >= workflows_max_events_per_run {
            warn!(
                "`workflows.response_refresh_interval` should normally be lower than \
                 `workflows.max_events_per_run`; otherwise hot-run refreshes will usually be \
                 preempted by the run limit"
            );
        }
        let build_semaphore = config.wasm_global_config.build_semaphore.into();
        let database_subscription_interruption = config.database.get_subscription_interruption();
        // Unregistered secret names in these entries are reported by `config_prepass::preflight`
        // (which runs before this) using `server_outbound_allowed_hosts`; here they resolve to
        // nothing and are dropped.
        let server_outbound_allowed_hosts = config.outbound_http.allowed_hosts.clone();
        let source_path = config.app_source_path.clone();
        let (server_hosts, _advisories) =
            resolve_allowed_hosts(config.outbound_http.allowed_hosts, false, &secret_registry)
                .context("invalid app.toml `[[outbound_http.allowed_host]]` entry")?;
        let integration_origins = config
            .integrations
            .parse_origins()
            .context("invalid server.toml `integrations.origins`")?;
        let global_http_config = GlobalHttpConfig::from(server_hosts)
            .with_client(OutboundHttpClient::new(config.outbound_http_pool.into()))
            .with_integration_origins(integration_origins);
        let (server_policy_hash, server_policy) =
            wasm_workers::http_request_policy::audit_http_policy(global_http_config.entries());
        let webui_server_policy = if webui_enabled {
            let target_url = format!("http://{}", config.api.listening_addr);
            let (hosts, _advisories) = resolve_allowed_hosts(
                vec![AllowedHostToml {
                    pattern: Some(target_url),
                    url_prefix: None,
                    url_regex_suffix: None,
                    methods: Some(MethodsInput::Star(MethodsInputStar::default())),
                    request_url_regex: None,
                    secrets: Vec::new(),
                    replace_in: Vec::new(),
                }],
                false,
                &secret_registry,
            )?;
            let (hash, policy) = wasm_workers::http_request_policy::audit_http_policy(&hosts);
            Some((hash, policy["policy"].clone()))
        } else {
            None
        };
        let server_http_policy_audit = serde_json::json!({
            "format": "obelisk-http-policy-v1",
            "server_policy_hash": server_policy_hash,
            "server_policy": server_policy["policy"],
            "webui_server_policy_hash": webui_server_policy.as_ref().map(|(hash, _)| hash),
            "webui_server_policy": webui_server_policy.map(|(_, policy)| policy),
        });
        let environment_audit = secret_registry.environment_audit();

        Ok(Self {
            api_max_stream_duration: config.api.max_stream_duration.into(),
            http_activity: utils::http_activity::HttpActivity::default(),
            app_name: config.app_name.clone(),
            js_runtime,
            app_toml: config.app_toml.clone(),
            app_env_prefix: config.app_env_prefix.clone(),
            app_config_digest: config.app_policy.digest(),
            app_policy: config.app_policy.clone(),
            platform_exec_activities: config.platform_exec_activities.clone(),
            launch: ServerVerifiedLaunch {
                engines,
                v8_executor,
                webhooks_wasm_memory: component_cells.webhooks_wasm.memory(),
                webhook_request_timeout,
                webhook_max_stream_duration: config.webhooks.max_stream_duration.into(),
                webhook_persist_on_outbound_http: config.webhooks.persist_on_outbound_http,
                build_semaphore,
                max_persisted_value_size_bytes: size_limits.persisted_value,
                workflows_max_replay_captured_writes,
                workflow_js_runtime,
                activity_js_runtime,
                webhook_js_runtime,
            },
            allowed_exec_activities: config.allowed_exec_activities,
            http_servers,
            closed_http_servers,
            ignored_public_http_servers,
            fuel,
            component_cells,
            database_subscription_interruption,
            workflows_max_events_per_run,
            workflows_response_refresh_interval,
            webui: webui_enabled.then(|| WebuiWebhook {
                api_addr: config.api.listening_addr.to_string(), // `config.api.enabled` checked above
                deployment_switch: config.webui.unstable_deployment_switch,
            }),
            max_deployment_file_bytes: size_limits.deployment_file,
            max_persisted_value_size_bytes: size_limits.persisted_value,
            max_transport_message_size_bytes: size_limits.transport_message,
            global_http_config,
            server_http_policy_audit,
            server_configuration_event_id: None,
            environment_audit,
            server_outbound_allowed_hosts,
            source_path,
            secret_registry,
        })
    }
}

/// A backtrace source to persist for `GetBacktraceSource`, addressed either by inlined
/// `Content` (JS/exec sources, materialized into the CAS at startup) or by a CAS `Digest`
/// (WASM backtrace sources, already uploaded with the deployment files).
#[derive(Debug)]
pub(crate) enum FrameSource {
    Content(String),
    Digest(ContentDigest),
}

pub(crate) type FrameFilesToSource = HashMap<
    String, // file name, can contain `.../` prefix
    FrameSource,
>;

pub(crate) type HttpServersToWebhooksAndState = Vec<(
    HttpServer,
    (Vec<WebhookInstancesAndRoutes>, Arc<WebhookServerState>),
)>;

pub(crate) struct ServerCompiledLinked {
    cache_lease: Option<Arc<cache_gc::Lease>>,
    runtime_config_availability: RuntimeConfigAvailability,
    engines: Engines,
    pub(crate) component_registry_ro: ComponentConfigRegistryRO,
    pub(crate) workers_linked: Vec<WorkerLinked>,
    pub(crate) http_servers_to_webhooks_and_state: HttpServersToWebhooksAndState,
    supressed_errors: Option<String>,
    frame_files: Vec<(ComponentDigest, FrameFilesToSource)>,
    max_persisted_value_size_bytes: u64,
    policy_audit: serde_json::Value,
    /// Generated before linking so webhooks and activities can reference it before it is recorded.
    policy_event_id: SystemEventId,
}

impl ServerCompiledLinked {
    async fn new(
        deployment_id: DeploymentId,
        deployment_verified: DeploymentVerified,
        server_verified: ServerVerifiedLaunch,
        termination_watcher: &mut watch::Receiver<()>,
        suppress_type_checking_errors: bool,
        suppress_linking_errors: bool,
    ) -> Result<Self, anyhow::Error> {
        trace!("Verified deployment: {deployment_verified:#?}");
        let policy_audit = deployment_verified.policy_audit();
        let DeploymentVerified {
            cache_paths: _,
            cache_lease,
            runtime_config_availability,
            activities_wasm,
            activities_js,
            activities_exec,
            activities_stub_ext,
            activities_stub_ext_inline,
            workflows,
            workflows_js,
            webhooks_wasm_by_names,
            webhooks_js_by_names,
            crons,
            http_servers_to_webhook_names,
            fuel,
            global_http_config,
        } = deployment_verified;
        let linked = compile_and_link(
            &server_verified.engines,
            activities_wasm,
            activities_js,
            activities_exec,
            activities_stub_ext,
            activities_stub_ext_inline,
            workflows,
            workflows_js,
            webhooks_wasm_by_names,
            webhooks_js_by_names,
            crons,
            fuel,
            server_verified.webhooks_wasm_memory,
            global_http_config,
            server_verified.build_semaphore,
            server_verified.workflows_max_replay_captured_writes,
            server_verified.workflow_js_runtime,
            server_verified.activity_js_runtime,
            server_verified.webhook_js_runtime,
            server_verified.v8_executor,
            termination_watcher,
            suppress_linking_errors,
        )
        .await?;
        if !suppress_type_checking_errors && linked.supressed_errors.is_some() {
            bail!("type checking errors detected");
        }
        let policy_event_id = SystemEventId::generate();
        let http_server_len = http_servers_to_webhook_names.len();
        let http_servers_to_webhooks = Self::connect_http_servers_to_webhooks(
            &http_servers_to_webhook_names,
            linked.webhooks_wasm_by_names,
        );
        assert_eq!(
            http_server_len,
            http_servers_to_webhooks.len(),
            "must not omit empty http servers"
        );

        let fn_registry: Arc<dyn FunctionRegistry> =
            Arc::from(linked.component_registry_ro.clone());
        let http_servers_to_webhooks_and_state: Vec<_> = http_servers_to_webhooks
            .into_iter()
            .map(|(http_server, webhooks)| {
                let state = Arc::new(build_webhook_server_state(
                    deployment_id,
                    policy_event_id,
                    &webhooks,
                    fn_registry.clone(),
                    server_verified.max_persisted_value_size_bytes,
                    server_verified.webhook_request_timeout,
                    server_verified.webhook_max_stream_duration,
                    server_verified.webhook_persist_on_outbound_http,
                ));
                (http_server, (webhooks, state))
            })
            .collect();
        assert_eq!(
            http_server_len,
            http_servers_to_webhooks_and_state.len(),
            "must not omit empty http servers"
        );

        Ok(ServerCompiledLinked {
            cache_lease,
            runtime_config_availability,
            workers_linked: linked.workers,
            component_registry_ro: linked.component_registry_ro,
            engines: server_verified.engines,
            http_servers_to_webhooks_and_state,
            supressed_errors: linked.supressed_errors,
            frame_files: linked.all_frame_files,
            max_persisted_value_size_bytes: server_verified.max_persisted_value_size_bytes,
            policy_audit,
            policy_event_id,
        })
    }

    fn connect_http_servers_to_webhooks(
        http_servers_to_webhook_names: &[(HttpServer, Vec<ConfigName>)],
        mut webhooks_wasm_by_names: IndexMap<ConfigName, WebhookInstancesAndRoutes>,
    ) -> Vec<(HttpServer, Vec<WebhookInstancesAndRoutes>)> {
        http_servers_to_webhook_names
            .iter()
            .map(|(http_server, webhook_names)| {
                let instances = webhook_names
                    .iter()
                    .map(|name| {
                        webhooks_wasm_by_names
                            .shift_remove(name)
                            .expect("all webhooks must be verified")
                    })
                    .collect();
                (http_server.clone(), instances)
            })
            .collect()
    }

    async fn register_crons(
        &self,
        db_pool: &Arc<dyn DbPool>,
        deployment_id: DeploymentId,
    ) -> Result<(), anyhow::Error> {
        register_crons(
            db_pool,
            deployment_id,
            self.max_persisted_value_size_bytes,
            self.workers_linked.iter().filter_map(|worker_linked| {
                if let LinkedWorkerKind::Cron(cron_config) = &worker_linked.worker {
                    Some(cron_config.as_ref())
                } else {
                    None
                }
            }),
        )
        .await
    }
}

pub(crate) async fn upsert_backtrace_sources(
    conn: &dyn DbExternalApi,
    cas: &dyn concepts::cas::Cas,
    server_compiled_linked: &ServerCompiledLinked,
) {
    // Persist the (component, frame_key) -> digest mapping so GetBacktraceSource can serve
    // sources without filesystem access. WASM backtrace sources are already CAS blobs (a
    // digest reference); inlined JS/exec sources are written to the CAS here.
    let mut mappings = Vec::new();
    for (component_digest, frame_files) in &server_compiled_linked.frame_files {
        for (config_key, source) in frame_files {
            let digest = match source {
                FrameSource::Digest(digest) => Some(digest.clone()),
                FrameSource::Content(content) => cas
                    .write_blob(content.as_bytes())
                    .await
                    .inspect_err(|err| {
                        warn!("Cannot store backtrace source {config_key:?} in CAS: {err:?}");
                    })
                    .ok(),
            };
            if let Some(digest) = digest {
                // Keys starting with ".../" become suffix keys (strip "...", prepend "/").
                let (frame_key, is_suffix) = if let Some(stripped) = config_key.strip_prefix(".../")
                {
                    (format!("/{stripped}"), true)
                } else {
                    (config_key.clone(), false)
                };
                mappings.push(SourceMapping {
                    component_digest: component_digest.clone(),
                    frame_key,
                    is_suffix,
                    digest,
                });
            }
        }
    }
    if !mappings.is_empty()
        && let Err(err) = conn.upsert_source_mappings(&mappings).await
    {
        warn!("Cannot store backtrace source mappings in DB: {err:?}");
    }
}

fn build_component_metadata_records(
    deployment_id: DeploymentId,
    component_registry_ro: &ComponentConfigRegistryRO,
) -> (
    Vec<ComponentMetadataRecord>,   // List of components as stored in db
    Vec<DeploymentComponentRecord>, // List of relations to each component for the depoloyment ID.
) {
    let components = component_registry_ro.list(true);
    let mut metadata_by_digest = HashMap::<ComponentDigest, ComponentMetadataRecord>::new();
    let mut component_type_by_digest = HashMap::<ComponentDigest, ComponentType>::new();
    let mut deployment_components = Vec::with_capacity(components.len());
    for component in components {
        let component_type = component.component_id.component_type;
        let component_digest = component.component_id.component_digest.clone();
        let exports: Vec<concepts::storage::PersistedFunctionMetadata> = component
            .workflow_or_activity_config
            .as_ref()
            .map(|config| {
                config
                    .exports_ext
                    .clone()
                    .into_iter()
                    .map(Into::into)
                    .collect()
            })
            .unwrap_or_default();
        let imports = component
            .imports
            .clone()
            .into_iter()
            .map(Into::into)
            .collect();
        let wit_origin = component.wit_origin;
        match metadata_by_digest.entry(component_digest.clone()) {
            hashbrown::hash_map::Entry::Occupied(occupied) => {
                let existing = occupied.get();
                assert_eq!(
                    component_type_by_digest.get(&component_digest),
                    Some(&component_type),
                    "component digest reused across different component types"
                );
                assert_eq!(
                    existing.imports, imports,
                    "component digest reused with different imports"
                );
                assert_eq!(
                    existing.exports, exports,
                    "component digest reused with different exports"
                );
                assert_eq!(
                    existing.wit, component.wit,
                    "component digest reused with different WIT"
                );
                assert_eq!(
                    existing.wit_origin, wit_origin,
                    "component digest reused with different WIT origins"
                );
            }
            hashbrown::hash_map::Entry::Vacant(vacant) => {
                component_type_by_digest.insert(component_digest.clone(), component_type);
                vacant.insert(ComponentMetadataRecord {
                    component_digest: component_digest.clone(),
                    imports,
                    exports,
                    wit: component.wit.clone(),
                    wit_origin,
                });
            }
        }
        deployment_components.push(DeploymentComponentRecord {
            deployment_id,
            component_name: component.component_id.name,
            component_digest: component.component_id.component_digest,
            component_type,
        });
    }
    (
        metadata_by_digest.into_values().collect(),
        deployment_components,
    )
}

/// A deployment-owned blob attached to a submit request.
pub(crate) struct SuppliedFile {
    pub(crate) path: String,
    /// Optional client-computed digest; the server recomputes and uses its own value.
    pub(crate) supplied_digest: Option<String>,
    pub(crate) content: Vec<u8>,
}

/// A single file-set problem found while validating a submit package.
#[derive(Debug, Clone)]
pub(crate) struct SubmitFileIssue {
    pub(crate) section: String,
    pub(crate) component_name: Option<String>,
    pub(crate) field_path: String,
    pub(crate) path: Option<String>,
    pub(crate) digest: Option<String>,
    pub(crate) message: String,
}

#[derive(Debug, Clone)]
pub(crate) struct SubmitDigestMismatch {
    pub(crate) file: SubmitFileIssue,
    pub(crate) supplied_digest: String,
    pub(crate) actual_digest: String,
}

/// Structured file-set validation failure. No deployment is stored when returned.
#[derive(Debug, Default)]
pub(crate) struct SubmitPackageError {
    pub(crate) missing_digest_fields: Vec<SubmitFileIssue>,
    pub(crate) missing_files: Vec<SubmitFileIssue>,
    pub(crate) unexpected_files: Vec<SubmitFileIssue>,
    pub(crate) digest_mismatches: Vec<SubmitDigestMismatch>,
    pub(crate) oversized_files: Vec<SubmitFileIssue>,
}

impl SubmitPackageError {
    fn is_empty(&self) -> bool {
        self.missing_digest_fields.is_empty()
            && self.missing_files.is_empty()
            && self.unexpected_files.is_empty()
            && self.digest_mismatches.is_empty()
            && self.oversized_files.is_empty()
    }

    fn is_only_missing_files(&self) -> bool {
        !self.missing_files.is_empty()
            && self.missing_digest_fields.is_empty()
            && self.unexpected_files.is_empty()
            && self.digest_mismatches.is_empty()
            && self.oversized_files.is_empty()
    }
}

/// Submit failure: either a structured file-set error (no deployment stored) or any
/// other error (parse/idempotency/storage).
#[derive(Debug, derive_more::Display)]
pub(crate) enum SubmitDeploymentError {
    #[display("another deployment submit or switch is already running")]
    Busy,
    #[display("deployment ID conflicts with an existing deployment")]
    Conflict(anyhow::Error),
    #[display("deployment package validation failed")]
    Package(SubmitPackageError),
    #[display("deployment references missing server runtime configuration")]
    MissingRuntimeConfig(Box<config_prepass::MissingRuntimeConfigError>),
    #[display("deployment processing failed")]
    Other(anyhow::Error),
}

impl From<anyhow::Error> for SubmitDeploymentError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

impl SubmitDeploymentError {
    fn from_preflight(err: config_prepass::PreflightError) -> Self {
        match err {
            config_prepass::PreflightError::MissingRuntimeConfig(err) => {
                Self::MissingRuntimeConfig(err)
            }
            err @ (config_prepass::PreflightError::MissingSecretReplacements(_)
            | config_prepass::PreflightError::UncoveredOutboundHosts(_)) => Self::Other(err.into()),
        }
    }
}

fn issue_from_ref(
    file: &crate::config::deployment::DeploymentFileRef,
    message: &str,
) -> SubmitFileIssue {
    SubmitFileIssue {
        section: file.field.section.clone(),
        component_name: file.field.component_name.clone(),
        field_path: file.field.field_path.clone(),
        path: Some(file.path.clone()),
        digest: Some(file.digest.to_string()),
        message: message.to_string(),
    }
}

fn supplied_issue(path: &str, digest: &ContentDigest, message: &str) -> SubmitFileIssue {
    SubmitFileIssue {
        section: "files".to_string(),
        component_name: None,
        field_path: format!("files[path={path}]"),
        path: Some(path.to_string()),
        digest: Some(digest.to_string()),
        message: message.to_string(),
    }
}

/// Match attached blobs to the manifest's deployment-owned file refs. Returns the
/// blobs that must be written to the CAS (referenced, not already present, attached),
/// or a structured error pointing at each offending reference. Pure: no I/O.
fn validate_submit_package(
    expected: &[crate::config::deployment::DeploymentFileRef],
    supplied: Vec<SuppliedFile>,
    cas_present: &hashbrown::HashSet<ContentDigest>,
    max_bytes: u32,
) -> Result<Vec<DeploymentManifestFile>, SubmitPackageError> {
    use DeploymentManifestFile;

    let mut err = SubmitPackageError::default();
    // `expected` is already deduplicated by digest in `DeploymentManifest`.
    let expected_by_digest: HashMap<ContentDigest, ()> = expected
        .iter()
        .map(|file| (file.digest.clone(), ()))
        .collect();

    let mut provided: HashMap<ContentDigest, Vec<u8>> = HashMap::new();
    let max_bytes = max_bytes as usize; // widening, lossless on all supported targets
    for file in supplied {
        let actual = compute_content_digest(&file.content);
        if let Some(supplied_digest) = &file.supplied_digest
            && supplied_digest.parse::<ContentDigest>().ok().as_ref() != Some(&actual)
        {
            err.digest_mismatches.push(SubmitDigestMismatch {
                file: supplied_issue(
                    &file.path,
                    &actual,
                    "attached blob digest does not match the supplied digest",
                ),
                supplied_digest: supplied_digest.clone(),
                actual_digest: actual.to_string(),
            });
            continue;
        }
        if file.content.len() > max_bytes {
            err.oversized_files.push(supplied_issue(
                &file.path,
                &actual,
                &format!("attached blob exceeds the {max_bytes}-byte per-file limit"),
            ));
            continue;
        }
        if expected_by_digest.contains_key(&actual) {
            provided.insert(actual, file.content);
        } else {
            err.unexpected_files.push(supplied_issue(
                &file.path,
                &actual,
                "attached blob is not referenced by the manifest",
            ));
        }
    }

    let mut to_write = Vec::new();
    for file in expected {
        if cas_present.contains(&file.digest) {
            continue;
        }
        if let Some(bytes) = provided.remove(&file.digest) {
            to_write.push(DeploymentManifestFile {
                path: file.path.clone(),
                digest: file.digest.clone(),
                bytes,
            });
        } else {
            err.missing_files.push(issue_from_ref(
                file,
                "referenced file is neither attached nor present in the store",
            ));
        }
    }

    if err.is_empty() {
        Ok(to_write)
    } else {
        Err(err)
    }
}

/// Shared logic for submitting a deployment via the web API.
/// Validates the manifest and its file set as a package; persists only a complete
/// deployment. Compile/link verification still happens when the deployment is activated.
#[instrument(skip_all, fields(%deployment_id))]
#[expect(clippy::too_many_arguments)]
/// Returns the stored deployment's ID. Content stored under another ID is reused when
/// `id_generated`, otherwise it is a conflict, as digests are unique.
pub(crate) async fn submit_deployment(
    server_verified: ServerVerified,
    deployment_toml: &str,
    runtime_config_availability: RuntimeConfigAvailability,
    created_by: Option<String>,
    description: Option<String>,
    deployment_id: DeploymentId,
    id_generated: bool,
    prepared_dirs: &PreparedDirs,
    supplied_files: Vec<SuppliedFile>,
    db_pool: Arc<dyn DbPool>,
    termination_watcher: &mut watch::Receiver<()>,
    deployment_switch_manager: DeploymentSwitchManagerHandle,
) -> Result<DeploymentId, SubmitDeploymentError> {
    info!("Submitting deployment");
    crate::server::system_event_writer::record(
        db_pool.as_ref(),
        concepts::storage::SystemEventCode::DeploymentSubmitStarted,
        None,
        Some(deployment_id),
        serde_json::json!({
            "created_by": created_by.as_deref(),
            "runtime_config_availability": format!("{runtime_config_availability:?}"),
        }),
    )
    .await;
    let event_db_pool = db_pool.clone();

    let result = match deployment_switch_manager
        .acquire_submit_permit(deployment_id)
        .await
    {
        Ok(_submit_permit) => {
            match DeploymentManifest::try_from_toml(deployment_toml, &cas_deployment_dir())
                .context("cannot read deployment file references from manifest")
            {
                Ok(manifest) => {
                    submit_deployment_manifest(
                        server_verified,
                        manifest,
                        runtime_config_availability,
                        created_by,
                        description,
                        deployment_id,
                        id_generated,
                        prepared_dirs,
                        supplied_files,
                        db_pool,
                        termination_watcher,
                        deployment_switch_manager,
                    )
                    .await
                }
                Err(err) => Err(SubmitDeploymentError::Other(err)),
            }
        }
        Err(err) => Err(err),
    };

    match &result {
        Ok(stored_id) => {
            info!(outcome = "success", "Deployment submission finished");
            crate::server::system_event_writer::record(
                event_db_pool.as_ref(),
                concepts::storage::SystemEventCode::DeploymentSubmitCompleted,
                None,
                Some(*stored_id),
                serde_json::json!({}),
            )
            .await;
        }
        // The CLI probes without attachments to learn which files the server lacks.
        Err(SubmitDeploymentError::Package(pkg)) if pkg.is_only_missing_files() => {
            info!(
                outcome = "files_missing",
                missing_file_count = pkg.missing_files.len(),
                "Deployment submission finished"
            );
            crate::server::system_event_writer::record(
                event_db_pool.as_ref(),
                concepts::storage::SystemEventCode::DeploymentSubmitFilesMissing,
                None,
                Some(deployment_id),
                serde_json::json!({ "missing_file_count": pkg.missing_files.len() }),
            )
            .await;
        }
        Err(err) => {
            info!(outcome = "error", error = %err, "Deployment submission finished");
            debug!(error = ?err, "Deployment submission error details");
            let (kind, error, missing_secrets, missing_secret_count) = match err {
                SubmitDeploymentError::Busy => ("busy", err.to_string(), None, None),
                SubmitDeploymentError::Conflict(source) => {
                    ("conflict", format!("{source:#}"), None, None)
                }
                SubmitDeploymentError::Package(source) => {
                    ("package", format!("{source:?}"), None, None)
                }
                SubmitDeploymentError::MissingRuntimeConfig(missing) => (
                    "missing_runtime_config",
                    err.to_string(),
                    Some(missing.secrets.iter().collect::<Vec<_>>()),
                    Some(missing.secrets.len()),
                ),
                SubmitDeploymentError::Other(source) => {
                    ("validation", format!("{source:#}"), None, None)
                }
            };
            let (error, error_truncated) = bounded_system_event_text(&error);
            crate::server::system_event_writer::record(
                event_db_pool.as_ref(),
                concepts::storage::SystemEventCode::DeploymentSubmitFailed,
                None,
                Some(deployment_id),
                serde_json::json!({
                    "kind": kind,
                    "error": error,
                    "error_truncated": error_truncated,
                    "missing_secrets": missing_secrets,
                    "missing_secret_count": missing_secret_count,
                    "missing_public_env": match err {
                        SubmitDeploymentError::MissingRuntimeConfig(missing) => Some(missing.public_env.iter().collect::<Vec<_>>()),
                        _ => None,
                    },
                    "missing_public_env_count": match err {
                        SubmitDeploymentError::MissingRuntimeConfig(missing) => Some(missing.public_env.len()),
                        _ => None,
                    },
                }),
            )
            .await;
        }
    }
    result
}

#[expect(clippy::too_many_arguments)]
async fn submit_deployment_manifest(
    server_verified: ServerVerified,
    manifest: DeploymentManifest,
    runtime_config_availability: RuntimeConfigAvailability,
    created_by: Option<String>,
    description: Option<String>,
    deployment_id: DeploymentId,
    id_generated: bool,
    prepared_dirs: &PreparedDirs,
    supplied_files: Vec<SuppliedFile>,
    db_pool: Arc<dyn DbPool>,
    termination_watcher: &mut watch::Receiver<()>,
    deployment_switch_manager: DeploymentSwitchManagerHandle,
) -> Result<DeploymentId, SubmitDeploymentError> {
    // The deployment digest is the hash of the processed manifest stored with the deployment;
    // it covers every referenced file because the manifest embeds each file's content digest.
    let digest = manifest.digest.clone();

    let conn = db_pool
        .external_api_conn()
        .await
        .map_err(anyhow::Error::from)?;

    // Client-supplied deployment ID for idempotent submission; a matching resubmit keeps it from GC.
    if let Some(existing) = conn
        .get_deployment(deployment_id)
        .await
        .map_err(anyhow::Error::from)?
    {
        if existing.digest == digest {
            info!("Deployment already exists with matching digest, refreshing it");
            conn.refresh_deployment(deployment_id, description, jiff::Timestamp::now())
                .await
                .map_err(anyhow::Error::from)?;
            return Ok(deployment_id);
        }
        return Err(SubmitDeploymentError::Conflict(anyhow::anyhow!(
            "deployment {deployment_id} already exists with a different content digest \
             (existing {}, submitted {digest}); use a fresh deployment ID",
            existing.digest
        )));
    }
    if let Some(stored_id) = conn
        .get_deployment_id_by_digest(&digest)
        .await
        .map_err(anyhow::Error::from)?
    {
        if !id_generated {
            return Err(SubmitDeploymentError::Conflict(anyhow::anyhow!(
                "deployment content {digest} is already stored as {stored_id}; \
                 resubmit it under that ID"
            )));
        }
        info!(%stored_id, "Deployment content already stored, refreshing it");
        conn.refresh_deployment(stored_id, description, jiff::Timestamp::now())
            .await
            .map_err(anyhow::Error::from)?;
        return Ok(stored_id);
    }
    let description = description.filter(|description| !description.is_empty());

    // A referenced digest already in the CAS need not be attached to the request.
    let cas = db_pool.cas_conn().await.map_err(anyhow::Error::from)?;
    let mut cas_present = hashbrown::HashSet::new();
    for file in &manifest.files {
        if cas
            .contains_blob(&file.digest)
            .await
            .map_err(|err| anyhow::anyhow!("cannot query CAS for {}: {err}", file.digest))?
        {
            cas_present.insert(file.digest.clone());
        }
    }

    let to_write = validate_submit_package(
        &manifest.files,
        supplied_files,
        &cas_present,
        server_verified.max_deployment_file_bytes,
    )
    .map_err(SubmitDeploymentError::Package)?;

    // Write missing blobs to the CAS before inserting the deployment row, so the
    // stored deployment never references absent blobs. Orphan blobs from a later
    // failed insert are acceptable GC input.
    for file in &to_write {
        let stored = cas.write_blob(&file.bytes).await.map_err(|err| {
            anyhow::anyhow!("cannot store deployment file {}: {err}", file.digest)
        })?;
        if stored != file.digest {
            return Err(SubmitDeploymentError::Other(anyhow::anyhow!(
                "stored deployment file digest mismatch: expected {}, got {stored}",
                file.digest
            )));
        }
    }

    // Fully validate the deployment before persisting it, so a stored deployment is already
    // known-good: resolve from the CAS (resolving env vars/secrets), parse JS, validate
    // WIT/WASM, and compile + link every component. Activation no longer performs first-time
    // package validation. Any failure from here through the insert leaves the blobs just
    // written to the CAS as orphans, reclaimed by the best-effort sweep below; no deployment
    // row is inserted on failure.
    let validate_and_persist = {
        let db_pool_ref: &dyn DbPool = &*db_pool;
        let conn_ref = conn.as_ref();
        let manifest_ref = &manifest;
        let digest_ref = &digest;
        async move {
            let deployment_resolved =
                deployment_resolved_from_manifest(db_pool_ref, &manifest_ref.deployment_toml)
                    .await
                    .map_err(SubmitDeploymentError::Other)?;
            let cas_arc: Arc<dyn Cas> = db_pool_ref
                .cas_conn()
                .await
                .map_err(anyhow::Error::from)?
                .into();
            config_prepass::preflight(
                &server_verified,
                Some(&deployment_resolved),
                runtime_config_availability,
            )
            .map_err(SubmitDeploymentError::from_preflight)?;
            let js_runtime = server_verified.js_runtime;
            let compiled_linked = deployment_verify_config_compile_link(
                server_verified,
                prepared_dirs,
                deployment_resolved,
                cas_arc,
                deployment_id,
                VerifyParams {
                    dir_params: PrepareDirsParams {
                        clean_cache: false,
                        clean_codegen_cache: false,
                    },
                    runtime_config_availability,
                    suppress_type_checking_errors: false,
                    suppress_linking_errors: false,
                    js_runtime,
                    dev: false,
                },
                termination_watcher,
            )
            .await
            .map_err(SubmitDeploymentError::Other)?;

            let now = jiff::Timestamp::now();

            // Persist the deployment row together with its verified component metadata in a
            // single transaction so the DB-backed ListComponents / GetWit see this deployment
            // without waiting for a server restart, and so the submit is cancel-safe: the row
            // that makes a deployment queryable and its component rows must commit together or
            // not at all. Verification above already compiled and linked every component.
            let (component_metadata, deployment_components) = build_component_metadata_records(
                deployment_id,
                &compiled_linked.component_registry_ro,
            );
            conn_ref
                .insert_deployment_with_components(
                    DeploymentRecord {
                        deployment_id,
                        description,
                        digest: digest_ref.clone(),
                        created_at: now,
                        updated_at: now,
                        last_active_at: None,
                        last_active_app_config_digest: None,
                        status: DeploymentStatus::Inactive,
                        obelisk_version: crate::args::shadow::PKG_VERSION.to_string(),
                        created_by,
                        deployment_toml: manifest_ref.deployment_toml.clone(),
                        files: manifest_ref.file_records(),
                    },
                    component_metadata,
                    deployment_components,
                    manifest_ref.component_file_records(),
                )
                .await
                .map_err(anyhow::Error::from)?;
            Ok::<_, SubmitDeploymentError>(compiled_linked)
        }
    };
    let compiled_linked = match validate_and_persist.await {
        Ok(compiled_linked) => compiled_linked,
        Err(err) => {
            // Best-effort: reclaim the blobs this submit wrote. This is a global sweep of every
            // unreferenced blob, safe only because the submit lane serializes submits: with one
            // submit in flight, the only unreferenced blobs are this rejected submit's. If
            // `DEFAULT_SUBMIT_CONCURRENCY` is ever raised, a concurrent submit's not-yet-referenced
            // blobs would be swept too; delete exactly this submit's `to_write` digests instead.
            // The epoch cutoff keeps every blob uploaded through `PUT /v1/files/{digest}`.
            // Keep the original rejection reason regardless of the sweep's outcome.
            const { assert!(DEFAULT_SUBMIT_CONCURRENCY == 1) };
            let gc_result = match db_pool.cas_gc_conn().await {
                Ok(gc) => gc
                    .gc_cas(false, 10_000, jiff::Timestamp::UNIX_EPOCH)
                    .await
                    .map_err(anyhow::Error::from),
                Err(err) => Err(anyhow::Error::from(err)),
            };
            if let Err(gc_err) = gc_result {
                warn!(%deployment_id, "orphan blob GC after a rejected submit failed: {gc_err}");
            }
            return Err(err);
        }
    };

    // Backtrace sources are content-addressed and deployment-independent (keyed by component
    // digest), only consulted once a component runs and produces a backtrace, so they are
    // persisted outside the deployment transaction; a partial set self-heals on re-persist.
    upsert_backtrace_sources(conn.as_ref(), cas.as_ref(), &compiled_linked).await;

    // Only cache strict-verified artifacts. A hot redeploy is always strict, so an
    // artifact compiled while tolerating unavailable runtime config must not be
    // reused to satisfy a later strict switch; a strict artifact satisfies any consumer.
    if runtime_config_availability == RuntimeConfigAvailability::Strict {
        deployment_switch_manager
            .store_latest_prepared(PreparedDeploymentSwitch {
                deployment_id,
                digest,
                compiled_linked,
            })
            .await;
    }

    Ok(deployment_id)
}

fn compute_content_digest(content: &[u8]) -> ContentDigest {
    let hash: [u8; 32] = Sha256::digest(content).into();
    ContentDigest(Digest(hash))
}

/// Outcome of switching a deployment.
#[derive(Debug, Clone, Copy, derive_more::Display)]
pub(crate) enum SwitchOutcome {
    #[display("switched")]
    Switched,
    #[display("restart required")]
    RestartRequired,
}

/// Error returned by [`switch_deployment`].
#[derive(Debug)]
pub(crate) enum SwitchError {
    /// Another deployment submit/switch operation is queued or running.
    Busy,
    /// The requested deployment ID does not exist.
    NotFound,
    /// Public environment variables or secrets required by the deployment are undeclared.
    MissingRuntimeConfig(Box<MissingRuntimeConfigError>),
    /// The `If-Match` precondition does not match the current server run and switch count.
    PreconditionFailed(Box<SwitchState>),
    /// Any other failure (verification, compilation, DB write, etc.).
    Other(anyhow::Error),
}

impl From<anyhow::Error> for SwitchError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

/// State a client needs to retry a refused switch or to see that it is no longer needed.
#[derive(Debug)]
pub(crate) struct SwitchState {
    pub(crate) precondition: SwitchPrecondition,
    /// Deployment the server is running.
    pub(crate) deployment_id: DeploymentId,
    /// Deployment that becomes active on the next restart.
    pub(crate) enqueued_deployment_id: Option<DeploymentId>,
}

/// Server run and switch count a switch request expects, carried in `If-Match` as `"<node_run_id>:<switch_count>"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, derive_more::Display)]
#[display("\"{node_run_id}:{switch_count}\"")]
pub(crate) struct SwitchPrecondition {
    pub(crate) node_run_id: NodeRunId,
    pub(crate) switch_count: u64,
}
impl FromStr for SwitchPrecondition {
    type Err = ();
    fn from_str(etag: &str) -> Result<Self, ()> {
        let (node_run_id, switch_count) = etag
            .strip_prefix('"')
            .and_then(|etag| etag.strip_suffix('"'))
            .and_then(|etag| etag.split_once(':'))
            .ok_or(())?;
        Ok(Self {
            node_run_id: node_run_id.parse().map_err(|_| ())?,
            switch_count: switch_count.parse().map_err(|_| ())?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SwitchDeploymentAction {
    Activate,
    Enqueue(RuntimeConfigAvailability),
}
impl SwitchDeploymentAction {
    fn runtime_config_availability(self) -> RuntimeConfigAvailability {
        match self {
            SwitchDeploymentAction::Enqueue(availability) => availability,
            SwitchDeploymentAction::Activate => RuntimeConfigAvailability::Strict,
        }
    }
}

/// Enqueue `deployment_id` for the next restart, returning the DB-decided [`EnqueueOutcome`],
/// then release the switch permit needed for serializability.
async fn enqueue_deployment_and_release(
    deployment_switch_manager: &DeploymentSwitchManagerHandle,
    deployment_id: DeploymentId,
    switch_permit: SwitchPermit,
) -> Result<EnqueueOutcome, SwitchError> {
    let db_conn = deployment_switch_manager
        .inner
        .db_pool
        .external_api_conn()
        .await
        .map_err(|e| SwitchError::Other(e.into()))?;
    let outcome = db_conn
        .enqueue_deployment(deployment_id, jiff::Timestamp::now())
        .await
        .map_err(|e| SwitchError::Other(e.into()))?;
    deployment_switch_manager
        .inner
        .switch_count
        .fetch_add(1, Ordering::SeqCst);
    drop(switch_permit);
    Ok(outcome)
}

#[instrument(skip_all, fields(%deployment_id))]
pub(crate) async fn switch_deployment(
    deployment_switch_manager: DeploymentSwitchManagerHandle,
    deployment_id: DeploymentId,
    action: SwitchDeploymentAction,
    precondition: SwitchPrecondition,
) -> Result<SwitchOutcome, SwitchError> {
    let db_pool = deployment_switch_manager.inner.db_pool.clone();
    crate::server::system_event_writer::record(
        db_pool.as_ref(),
        concepts::storage::SystemEventCode::DeploymentSwitchStarted,
        None,
        Some(deployment_id),
        serde_json::json!({"action": format!("{action:?}")}),
    )
    .await;
    let result = switch_deployment_inner(
        deployment_switch_manager,
        deployment_id,
        action,
        precondition,
    )
    .await;
    let (code, details) = match &result {
        Ok(outcome) => (
            concepts::storage::SystemEventCode::DeploymentSwitchCompleted,
            serde_json::json!({"outcome": outcome.to_string()}),
        ),
        Err(err) => {
            if let SwitchError::MissingRuntimeConfig(missing) = err {
                let (error, error_truncated) = bounded_system_event_text(&missing.to_string());
                (
                    concepts::storage::SystemEventCode::DeploymentSwitchFailed,
                    serde_json::json!({
                        "kind": "missing_runtime_config",
                        "error": error,
                        "error_truncated": error_truncated,
                        "missing_public_env": missing.public_env.iter().collect::<Vec<_>>(),
                        "missing_public_env_count": missing.public_env.len(),
                        "missing_secrets": missing.secrets.iter().collect::<Vec<_>>(),
                        "missing_secret_count": missing.secrets.len(),
                    }),
                )
            } else {
                let (kind, error) = match err {
                    SwitchError::Busy => (
                        "busy",
                        "another deployment submit or switch is running".to_string(),
                    ),
                    SwitchError::NotFound => ("not_found", "deployment not found".to_string()),
                    SwitchError::PreconditionFailed(current) => (
                        "precondition_failed",
                        format!(
                            "precondition does not match the current {}",
                            current.precondition
                        ),
                    ),
                    SwitchError::MissingRuntimeConfig(_) => unreachable!(),
                    SwitchError::Other(source) => ("validation", format!("{source:#}")),
                };
                let (error, error_truncated) = bounded_system_event_text(&error);
                (
                    concepts::storage::SystemEventCode::DeploymentSwitchFailed,
                    serde_json::json!({
                        "kind": kind,
                        "error": error,
                        "error_truncated": error_truncated,
                    }),
                )
            }
        }
    };
    crate::server::system_event_writer::record(
        db_pool.as_ref(),
        code,
        None,
        Some(deployment_id),
        details,
    )
    .await;
    result
}

fn bounded_system_event_text(value: &str) -> (String, bool) {
    const MAX_CHARS: usize = 2_000;
    let truncated = value.chars().count() > MAX_CHARS;
    (value.chars().take(MAX_CHARS).collect(), truncated)
}

async fn switch_deployment_inner(
    deployment_switch_manager: DeploymentSwitchManagerHandle,
    deployment_id: DeploymentId,
    action: SwitchDeploymentAction,
    precondition: SwitchPrecondition,
) -> Result<SwitchOutcome, SwitchError> {
    let deployment_already_active = deployment_switch_manager
        .inner
        .deployment_ctx
        .read()
        .await
        .deployment_id
        == deployment_id;

    match action {
        SwitchDeploymentAction::Enqueue(_) => {
            // A request for the state already in effect succeeds whatever `If-Match` says
            // (RFC 9110 section 13.1.1), so a retry after a lost response sees the outcome.
            if let Some(current) = deployment_switch_manager.current_deployment().await?
                && current.deployment_id == deployment_id
            {
                info!(%deployment_id, "Deployment enqueue no-op: already {}", current.status.as_str());
                return Ok(match current.status {
                    DeploymentStatus::Enqueued => SwitchOutcome::RestartRequired,
                    _ => SwitchOutcome::Switched,
                });
            }
            let switch_permit = deployment_switch_manager.try_acquire_switch_permit()?;
            deployment_switch_manager
                .check_switch_precondition(precondition)
                .await?;
            if !deployment_already_active {
                // Validate (compile + link) so the queued deployment is known-good against
                // the current host before enqueuing. An already-active deployment is already
                // running, hence known-good, so this is skipped.
                let mut termination_watcher =
                    deployment_switch_manager.inner.termination_watcher.clone();
                prepare_switch_deployment(
                    &deployment_switch_manager,
                    deployment_id,
                    action,
                    &mut termination_watcher,
                )
                .await?;
            }
            // The outcome is decided inside the DB transaction, so it is authoritative even
            // if the active deployment changed since the read above.
            let outcome = enqueue_deployment_and_release(
                &deployment_switch_manager,
                deployment_id,
                switch_permit,
            )
            .await?;
            Ok(match outcome {
                EnqueueOutcome::Enqueued => {
                    info!(%deployment_id, "Deployment enqueued for next restart");
                    SwitchOutcome::RestartRequired
                }
                EnqueueOutcome::AlreadyActive => {
                    info!(%deployment_id, "Deployment already active; it will remain active after restart");
                    SwitchOutcome::Switched
                }
            })
        }
        SwitchDeploymentAction::Activate => {
            // Like enqueue, an already active deployment succeeds whatever `If-Match` says.
            if deployment_already_active {
                info!(%deployment_id, "Deployment switch no-op: deployment already active");
                return Ok(SwitchOutcome::Switched);
            }
            let switch_permit = deployment_switch_manager.try_acquire_switch_permit()?;
            deployment_switch_manager
                .check_switch_precondition(precondition)
                .await?;
            let mut termination_watcher =
                deployment_switch_manager.inner.termination_watcher.clone();
            // Cancellable: validation only. The durable commit and critical swap are owned by
            // the detached task spawned below, so they cannot be aborted by a dropped caller.
            let prepared = prepare_switch_deployment(
                &deployment_switch_manager,
                deployment_id,
                action,
                &mut termination_watcher,
            )
            .await?;
            deployment_switch_manager
                .spawn_critical_hot_switch(Some(prepared), deployment_id, switch_permit)
                .await
        }
    }
}

#[instrument(skip_all, fields(%deployment_id))]
async fn prepare_switch_deployment(
    deployment_switch_manager: &DeploymentSwitchManagerHandle,
    deployment_id: DeploymentId,
    action: SwitchDeploymentAction,
    termination_watcher: &mut watch::Receiver<()>,
) -> Result<PreparedDeploymentSwitch, SwitchError> {
    let db_conn = deployment_switch_manager
        .inner
        .db_pool
        .external_api_conn()
        .await
        .map_err(|e| SwitchError::Other(e.into()))?;

    let deployment_record = db_conn
        .get_deployment(deployment_id)
        .await
        .map_err(|e| SwitchError::Other(e.into()))?
        .ok_or(SwitchError::NotFound)?;

    if let Some(prepared) = deployment_switch_manager
        .take_latest_prepared(deployment_id, &deployment_record.digest)
        .await
    {
        debug!(%deployment_id, "Using cached prepared deployment artifact");
        return Ok(prepared);
    }

    let missing = db_conn
        .missing_digests(deployment_id)
        .await
        .map_err(|e| SwitchError::Other(e.into()))?;
    if !missing.is_empty() {
        return Err(SwitchError::Other(anyhow::anyhow!(
            "deployment {deployment_id} is missing {} referenced file blob(s): {}",
            missing.len(),
            missing
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    let target_deployment = deployment_resolved_from_manifest(
        &*deployment_switch_manager.inner.db_pool,
        &deployment_record.deployment_toml,
    )
    .await
    .map_err(SwitchError::Other)?;

    let cas: Arc<dyn Cas> = deployment_switch_manager
        .inner
        .db_pool
        .cas_conn()
        .await
        .map_err(|e| SwitchError::Other(e.into()))?
        .into();

    let verify_params = VerifyParams {
        dir_params: PrepareDirsParams {
            clean_cache: false,
            clean_codegen_cache: false,
        },
        runtime_config_availability: action.runtime_config_availability(),
        suppress_type_checking_errors: false,
        suppress_linking_errors: false,
        js_runtime: deployment_switch_manager.inner.server_verified.js_runtime,
        dev: false,
    };

    // Cold switch: validation (compile + link) always runs before enqueuing, so a
    // deployment queued for the next restart is known-good against the current host.
    config_prepass::preflight(
        &deployment_switch_manager.inner.server_verified,
        Some(&target_deployment),
        verify_params.runtime_config_availability,
    )
    .map_err(|err| match err {
        config_prepass::PreflightError::MissingRuntimeConfig(err) => {
            SwitchError::MissingRuntimeConfig(err)
        }
        other @ (config_prepass::PreflightError::MissingSecretReplacements(_)
        | config_prepass::PreflightError::UncoveredOutboundHosts(_)) => {
            SwitchError::Other(other.into())
        }
    })?;
    let compiled_linked = deployment_verify_config_compile_link(
        deployment_switch_manager.inner.server_verified.clone(),
        &deployment_switch_manager.inner.prepared_dirs,
        target_deployment,
        cas,
        deployment_id,
        verify_params,
        termination_watcher,
    )
    .await?;

    Ok(PreparedDeploymentSwitch {
        deployment_id,
        digest: deployment_record.digest,
        compiled_linked,
    })
}

/// Spawn the executor tasks for `deployment_id` and assemble its `DeploymentContext`.
/// Shared by initial startup ([`spawn_tasks_and_threads`]) and hot redeploy
/// ([`switch_hot_redeploy`]) so the two paths cannot drift. Webhook-registry wiring
/// (create vs swap) and where the context is stored differ and stay at the call sites.
#[expect(clippy::too_many_arguments)]
fn spawn_deployment_context(
    system_events: &SystemEventSink,
    deployment_digest: ContentDigest,
    cache_lease: Option<Arc<cache_gc::Lease>>,
    workers_linked: Vec<WorkerLinked>,
    component_registry_ro: ComponentConfigRegistryRO,
    cancel_registry: &CancelRegistry,
    log_forwarder_sender: &mpsc::Sender<LogInfoAppendRow>,
    http_servers_to_webhooks_and_state: &HttpServersToWebhooksAndState,
) -> DeploymentContext {
    let mut exec_task_handles: Vec<ExecutorTaskHandle> = Vec::with_capacity(workers_linked.len());
    let mut replay_workers = ReplayWorkerRegistry::default();
    for pre_spawn in workers_linked {
        let (handle, replay_entry) =
            pre_spawn.spawn(system_events, cancel_registry.clone(), log_forwarder_sender);
        exec_task_handles.push(handle);
        if let Some((component_id, worker)) = replay_entry {
            replay_workers.insert(component_id, worker);
        }
    }
    DeploymentContext {
        deployment_id: system_events.deployment_id,
        deployment_digest,
        _cache_lease: cache_lease,
        component_registry_ro,
        exec_task_handles,
        replay_workers: Arc::new(replay_workers),
        http_servers_with_routes: http_servers_to_webhooks_and_state
            .iter()
            .filter(|(_, (webhooks, _))| webhooks.iter().any(|(_, routes)| !routes.is_empty()))
            .map(|(http_server, _)| http_server.name.to_string())
            .collect(),
        closed: false,
    }
}

/// Write lock pretected switch to the new deployment
#[instrument(skip_all, fields(%deployment_id))]
#[expect(clippy::too_many_arguments)]
async fn switch_hot_redeploy(
    server_compiled_linked: ServerCompiledLinked,
    deployment_id: DeploymentId,
    deployment_digest: ContentDigest,
    db_pool: Arc<dyn DbPool>,
    deployment_ctx: DeploymentContextHandle,
    webhook_registry: Arc<WebhookRegistry>,
    cancel_registry: CancelRegistry,
    log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
    server_configuration_event_id: Option<SystemEventId>,
) -> Result<SwitchOutcome, SwitchError> {
    server_compiled_linked
        .runtime_config_availability
        .assert_strict();
    let mut write_guard_ctx = deployment_ctx.write().await;
    if write_guard_ctx.closed {
        return Err(SwitchError::Other(anyhow::anyhow!(
            "server is being shut down"
        )));
    }

    debug!("Closing old executors");
    let old = std::mem::take(&mut write_guard_ctx.exec_task_handles);
    let worker_tasks_handles =
        futures_util::future::join_all(old.into_iter().map(ExecutorTaskHandle::close_outer_task))
            .await;

    debug!("Waiting for workers");
    futures_util::future::join_all(
        worker_tasks_handles
            .into_iter()
            .map(WorkerTasksHandle::close),
    )
    .await;

    record_policy_audit(
        db_pool.as_ref(),
        deployment_id,
        server_compiled_linked.policy_event_id,
        &server_compiled_linked.policy_audit,
        server_configuration_event_id.as_ref(),
    )
    .await?;

    debug!("Swapping webhook registry");
    webhook_registry.swap(
        server_compiled_linked
            .http_servers_to_webhooks_and_state
            .iter()
            .map(|(http_server, (_instance, state))| (http_server.name.to_string(), state.clone())),
    );

    *write_guard_ctx = spawn_deployment_context(
        &SystemEventSink {
            deployment_id,
            policy_event_id: server_compiled_linked.policy_event_id,
            db_pool: db_pool.clone(),
        },
        deployment_digest,
        server_compiled_linked.cache_lease,
        server_compiled_linked.workers_linked,
        server_compiled_linked.component_registry_ro,
        &cancel_registry,
        &log_forwarder_sender,
        &server_compiled_linked.http_servers_to_webhooks_and_state,
    );
    drop(write_guard_ctx);

    info!(%deployment_id, "Switched to new deployment");
    Ok(SwitchOutcome::Switched)
}

async fn record_policy_audit(
    db_pool: &dyn DbPool,
    deployment_id: DeploymentId,
    event_id: SystemEventId,
    audit: &serde_json::Value,
    server_configuration_event_id: Option<&SystemEventId>,
) -> Result<(), anyhow::Error> {
    let bytes = serde_json::to_vec(audit).expect("deployment policy audit must encode");
    let digest = concepts::cas::content_digest(&bytes);
    let event = SystemEvent::new(
        concepts::storage::SystemEventCode::DeploymentPolicyApplied,
        None,
        Some(deployment_id),
        serde_json::json!({
            "server_configuration_event_id": server_configuration_event_id,
        }),
    )?
    .with_event_id(event_id)
    .with_cas_digest(digest);
    db_pool
        .admin_conn()
        .await?
        .append_system_event_with_cas(event, bytes)
        .await
        .context("cannot persist deployment policy audit")?;
    Ok(())
}

#[derive(Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerConfigurationAuditV3 {
    format: ServerConfigurationFormatV3,
    obelisk_version: String,
    app_config_digest: AppConfigDigest,
    app_policy: AppPolicyV1,
    environment: EnvironmentAuditV2,
    deployment_security: DeploymentSecurityAuditV2,
}

#[derive(Serialize, JsonSchema)]
enum ServerConfigurationFormatV3 {
    #[serde(rename = "obelisk-server-configuration-v3")]
    V3,
}

#[derive(Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct DeploymentSecurityAuditV2 {
    exec: ExecSecurityAuditV2,
    http: HttpSecurityAuditV2,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EnvironmentAuditV2 {
    public_env: BTreeMap<String, bool>,
    secrets: BTreeMap<String, SecretEnvironmentAuditV2>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SecretEnvironmentAuditV2 {
    present: bool,
    optional: bool,
    exposed_to: BTreeMap<String, AuditDigestSetV2>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
enum AuditDigestSetV2 {
    One(String),
    Many(Vec<String>),
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ExecSecurityAuditV2 {
    platform_mode: ExecPlatformModeAuditV2,
    platform_allowlist: Option<ExecAllowlistAuditV2>,
    app_allowlist: ExecAllowlistAuditV2,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ExecPlatformModeAuditV2 {
    Off,
    All,
    Allowlist,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ExecAllowlistAuditV2 {
    mode: ExecAllowlistModeAuditV2,
    entries: BTreeMap<String, Vec<String>>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ExecAllowlistModeAuditV2 {
    Deny,
    Allowlist,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HttpSecurityAuditV2 {
    format: HttpPolicyFormatAuditV2,
    server_policy_hash: String,
    server_policy: Vec<AllowedHostAuditV2>,
    webui_server_policy_hash: Option<String>,
    webui_server_policy: Option<Vec<AllowedHostAuditV2>>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
enum HttpPolicyFormatAuditV2 {
    #[serde(rename = "obelisk-http-policy-v1")]
    V1,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct AllowedHostAuditV2 {
    pattern: String,
    methods: AuditMethodsV2,
    request_url_regex: Option<String>,
    secrets: Vec<String>,
    replace_in: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
enum AuditMethodsV2 {
    All(String),
    Restricted(Vec<String>),
}

async fn record_server_configuration_audit(
    db_pool: &dyn DbPool,
    server_verified: &ServerVerified,
    maintenance_gc_config: GarbageCollectionTomlConfig,
) -> Result<SystemEventId, anyhow::Error> {
    let snapshot = ServerConfigurationAuditV3 {
        format: ServerConfigurationFormatV3::V3,
        obelisk_version: PKG_VERSION.to_owned(),
        app_config_digest: server_verified.app_config_digest.clone(),
        app_policy: server_verified.app_policy.clone(),
        environment: serde_json::from_value(server_verified.environment_audit.clone())
            .expect("environment audit must match its canonical schema"),
        deployment_security: DeploymentSecurityAuditV2 {
            exec: serde_json::from_value(serde_json::json!({
                "platform_mode": match &server_verified.platform_exec_activities {
                    crate::config::server::PlatformExecActivities::Disabled => "off",
                    crate::config::server::PlatformExecActivities::All => "all",
                    crate::config::server::PlatformExecActivities::Allowlist(_) => "allowlist",
                },
                "platform_allowlist": match &server_verified.platform_exec_activities {
                    crate::config::server::PlatformExecActivities::Allowlist(entries) => Some(audit_exec_activities(entries)),
                    _ => None,
                },
                "app_allowlist": audit_exec_activities(&server_verified.allowed_exec_activities),
            }))
            .expect("exec audit must match its canonical schema"),
            http: serde_json::from_value(server_verified.server_http_policy_audit.clone())
                .expect("HTTP audit must match its canonical schema"),
        },
    };
    let bytes = serde_json::to_vec(&snapshot).expect("server configuration audit must encode");
    let digest = concepts::cas::content_digest(&bytes);
    crate::server::system_event_writer::record_with_cas(
        db_pool,
        concepts::storage::SystemEventCode::ServerConfigurationResolved,
        None,
        None,
        serde_json::json!({
            "obelisk_version": PKG_VERSION,
            "app_name": server_verified.app_name,
            "app_config_digest": server_verified.app_config_digest,
            "maintenance": {
                "gc": maintenance_gc_config,
            },
        }),
        digest,
        bytes,
    )
    .await
}

// Register crons before starting their executors on every deployment switch.
async fn register_crons(
    db_pool: &Arc<dyn DbPool>,
    deployment_id: DeploymentId,
    max_persisted_value_size_bytes: u64,
    cron_configs: impl Iterator<Item = &ScheduleWorkerConfig>,
) -> Result<(), anyhow::Error> {
    let conn = db_pool.connection().await?;
    for cron_config in cron_configs {
        let now = jiff::Timestamp::now();
        // A new tracker waits for the first occurrence, otherwise it would submit on deploy.
        let scheduled_at = cron_config
            .cron_schedule
            .next_occurrence(now)
            .with_context(|| format!("invalid cron `{}`", cron_config.component_id.name))?
            .unwrap_or(now);
        conn.register_cron(
            CreateRequest {
                created_at: now,
                execution_id: ExecutionId::generate(),
                ffqn: cron_worker::cron_ffqn(&cron_config.target_ffqn),
                params: Params::empty(),
                parent: None,
                scheduled_at,
                component_id: cron_config.component_id.clone(),
                deployment_id,
                metadata: concepts::ExecutionMetadata::empty(),
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes,
            },
            matches!(cron_config.cron_schedule, CronOrOnce::Once),
        )
        .await
        .with_context(|| {
            format!(
                "failed to register cron `{}`",
                cron_config.component_id.name
            )
        })?;
    }
    Ok(())
}

#[instrument(skip_all)]
#[expect(clippy::too_many_arguments)]
async fn spawn_tasks_and_threads(
    mut server_verified: ServerVerified,
    deployment_id: DeploymentId,
    deployment_digest: ContentDigest,
    db_pool: Arc<dyn DbPool>,
    db_close: Pin<Box<dyn Future<Output = ()> + Send>>,
    server_compiled_linked: ServerCompiledLinked,
    webhooks_wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
    timers_watcher: TimersWatcherTomlConfig,
    cancel_watcher: CancelWatcherTomlConfig,
    maintenance_gc_config: GarbageCollectionTomlConfig,
    maintenance_gc: Option<maintenance_gc::ValidatedConfig>,
    cancel_registry: &CancelRegistry,
    termination_watcher: &watch::Receiver<()>,
    prepared_dirs: PreparedDirs,
    api_auth: Option<&Arc<crate::server::auth::ApiAuth>>,
) -> Result<ServerInit, anyhow::Error> {
    server_compiled_linked
        .runtime_config_availability
        .assert_strict();
    // Start tasks that do not require database
    let epoch_ticker = EpochTicker::spawn_new(
        server_compiled_linked.engines.weak_refs(),
        Duration::from_millis(EPOCH_MILLIS),
    );
    let v8_interrupt_ticker = V8InterruptTicker::spawn_new(Duration::from_millis(EPOCH_MILLIS));
    // Record startup event
    let server_configuration_event_id = allow_full_database(
        record_server_configuration_audit(
            db_pool.as_ref(),
            &server_verified,
            maintenance_gc_config,
        )
        .await
        .context("cannot persist server configuration audit"),
    )?;
    server_verified.server_configuration_event_id = server_configuration_event_id;
    for (http_server, reason) in &server_verified.ignored_public_http_servers {
        crate::server::system_event_writer::record(
            db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerPublicHttpServerIgnored,
            None,
            None,
            serde_json::json!({ "http_server": http_server, "reason": reason }),
        )
        .await;
    }
    allow_full_database(
        record_policy_audit(
            db_pool.as_ref(),
            deployment_id,
            server_compiled_linked.policy_event_id,
            &server_compiled_linked.policy_audit,
            server_configuration_event_id.as_ref(),
        )
        .await,
    )?;
    upsert_backtrace_sources(
        db_pool.external_api_conn().await?.as_ref(),
        db_pool.cas_conn().await?.as_ref(),
        &server_compiled_linked,
    )
    .await;

    // Start components requiring a database

    let timers_watcher = if timers_watcher.enabled {
        Some(expired_timers_watcher::spawn_new(
            db_pool.clone(),
            TimersWatcherConfig {
                tick_sleep: timers_watcher.tick_sleep.into(),
                clock_fn: Now.clone_box(),
                leeway: timers_watcher.leeway.into(),
            },
        ))
    } else {
        None
    };

    let cancellation_driver = wasm_workers::cancellation_driver::CancellationDriver::spawn(
        db_pool.clone(),
        cancel_registry.clone(),
        Now.clone_box(),
        TokioSleep,
        cancel_watcher.tick_sleep.into(),
        CANCELLATION_DRIVER_BATCH_SIZE,
    );
    let cancel_watcher = cancel_registry.spawn_cancel_watcher(cancel_watcher.tick_sleep.into());

    allow_full_database(
        server_compiled_linked
            .register_crons(&db_pool, deployment_id)
            .await,
    )?;

    // Spawn Log -> Db Forwarder
    let (log_forwarder_sender, log_db_forarder) = {
        let (log_forwarder_sender, receiver) = mpsc::channel(1000); // TODO: make configurable
        let log_db_forarder = log_db_forwarder::spawn_new(db_pool.clone(), receiver);
        (log_forwarder_sender, log_db_forarder)
    };

    let webhook_registry = WebhookRegistry::new(
        server_compiled_linked
            .http_servers_to_webhooks_and_state
            .iter()
            .map(|(http_server, (_instance, state))| (http_server.name.to_string(), state.clone())),
    );
    // Start webhook HTTP servers
    let http_servers = server_compiled_linked
        .http_servers_to_webhooks_and_state
        .iter()
        .map(|(http_server, _)| http_server);

    let webhook_tasks = tokio_util::task::TaskTracker::new();
    let http_servers_handles: Vec<AbortOnDropHandle> = start_http_servers(
        http_servers,
        &webhook_registry,
        &server_compiled_linked.engines,
        db_pool.clone(),
        webhooks_wasm_cell.clone(),
        termination_watcher,
        &log_forwarder_sender,
        &server_verified.http_activity,
        api_auth,
        &webhook_tasks,
    )
    .await?;
    let deployment_ctx: DeploymentContextHandle =
        Arc::new(tokio::sync::RwLock::new(spawn_deployment_context(
            &SystemEventSink {
                deployment_id,
                policy_event_id: server_compiled_linked.policy_event_id,
                db_pool: db_pool.clone(),
            },
            deployment_digest,
            server_compiled_linked.cache_lease,
            server_compiled_linked.workers_linked,
            server_compiled_linked.component_registry_ro,
            cancel_registry,
            &log_forwarder_sender,
            &server_compiled_linked.http_servers_to_webhooks_and_state,
        )));
    let webhook_registry = Arc::new(webhook_registry);
    let deployment_switch_manager = DeploymentSwitchManagerHandle::new(
        server_verified.clone(),
        prepared_dirs.clone(),
        db_pool.clone(),
        termination_watcher.clone(),
        deployment_ctx.clone(),
        webhook_registry.clone(),
        cancel_registry.clone(),
        log_forwarder_sender.clone(),
        DEFAULT_SUBMIT_CONCURRENCY,
    );
    let maintenance_gc = if let Some(config) = maintenance_gc {
        Some(maintenance_gc::spawn(
            db_pool.clone(),
            deployment_switch_manager.clone(),
            termination_watcher.clone(),
            config,
        ))
    } else {
        warn!("Periodic garbage collection is disabled");
        None
    };
    let server_init = ServerInit {
        server_verified,
        deployment_ctx,
        db_pool,
        db_close,
        timers_watcher,
        cancel_watcher,
        cancellation_driver,
        maintenance_gc,
        http_servers_handles,
        webhook_tasks,
        epoch_ticker,
        v8_interrupt_ticker,
        log_db_forarder,
        engines: server_compiled_linked.engines,
        log_forwarder_sender,
        webhook_registry,
        prepared_dirs,
        deployment_switch_manager,
    };
    Ok(server_init)
}

struct ServerInit {
    server_verified: ServerVerified,
    deployment_ctx: DeploymentContextHandle,
    db_pool: Arc<dyn DbPool>,
    db_close: Pin<Box<dyn Future<Output = ()> + Send>>,
    engines: Engines,
    timers_watcher: Option<AbortOnDropHandle>,
    cancel_watcher: AbortOnDropHandle,
    cancellation_driver: AbortOnDropHandle,
    maintenance_gc: Option<AbortOnDropHandle>,
    http_servers_handles: Vec<AbortOnDropHandle>,
    webhook_tasks: tokio_util::task::TaskTracker,
    epoch_ticker: EpochTicker,
    v8_interrupt_ticker: V8InterruptTicker,
    log_db_forarder: AbortOnDropHandle,
    log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
    webhook_registry: Arc<WebhookRegistry>,
    prepared_dirs: PreparedDirs,
    deployment_switch_manager: DeploymentSwitchManagerHandle,
}
impl ServerInit {
    async fn close(self) {
        info!("Server is shutting down");

        let ServerInit {
            server_verified,
            deployment_ctx,
            db_pool,
            db_close,
            engines,
            timers_watcher,
            cancel_watcher,
            cancellation_driver,
            maintenance_gc,
            http_servers_handles,
            webhook_tasks,
            epoch_ticker,
            v8_interrupt_ticker,
            log_db_forarder,
            log_forwarder_sender,
            webhook_registry,
            prepared_dirs: _,
            deployment_switch_manager,
        } = self;

        debug!("Shutdown: waiting for deployment operations");
        deployment_switch_manager.close().await;

        let deployment_id = deployment_ctx.read().await.deployment_id;
        debug!("Shutdown: recording shutdown request");
        crate::server::system_event_writer::record(
            db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerShutdownRequested,
            None,
            Some(deployment_id),
            serde_json::json!({"reason": "termination_requested"}),
        )
        .await;

        // Closing admission before the executors stop makes a worker that is waiting for V8
        // capacity fail fast instead of queueing behind isolates that are about to be interrupted.
        server_verified.launch.v8_executor.close();

        debug!("Shutdown: stopping executors");
        let executors = {
            let mut deployment_lock = deployment_ctx.write().await;
            deployment_lock.closed = true;
            std::mem::take(&mut deployment_lock.exec_task_handles)
        };
        let worker_tasks_handles = futures_util::future::join_all(
            executors
                .into_iter()
                .map(ExecutorTaskHandle::close_outer_task),
        )
        .await;
        debug!("Shutdown: waiting for workers");
        futures_util::future::join_all(
            worker_tasks_handles
                .into_iter()
                .map(WorkerTasksHandle::close),
        )
        .await;
        // Only webhook isolates can still be running here: they have no executor worker, so the
        // join above did not cover them. Their connection tasks are dropped below.
        debug!("Shutdown: waiting for native V8 webhook isolates");
        server_verified
            .launch
            .v8_executor
            .drain(wasm_workers::v8_executor::SHUTDOWN_GRACE)
            .await;
        // Webhook tasks observe the termination signal and append their `Finished` events.
        debug!("Shutdown: waiting for webhook executions to finish");
        webhook_tasks.close();
        if tokio::time::timeout(
            wasm_workers::v8_executor::SHUTDOWN_GRACE,
            webhook_tasks.wait(),
        )
        .await
        .is_err()
        {
            warn!(
                "Shutdown: {} webhook executions did not finish in time",
                webhook_tasks.len()
            );
        }
        // Explicit drop to avoid the pattern match footgun.
        // Close everything that is a dependency of executors or workers.
        debug!("Shutdown: stopping runtime services");
        drop(timers_watcher);
        drop(cancel_watcher);
        drop(cancellation_driver);
        drop(maintenance_gc);
        drop(http_servers_handles);
        drop(epoch_ticker);
        drop(v8_interrupt_ticker);
        drop(engines);
        drop(webhook_registry);
        drop(log_forwarder_sender);
        drop(log_db_forarder); // Some activity messages might not be stored.
        debug!("Shutdown: recording completion");
        crate::server::system_event_writer::record(
            db_pool.as_ref(),
            concepts::storage::SystemEventCode::ServerShutdownCompleted,
            None,
            Some(deployment_id),
            serde_json::json!({}),
        )
        .await;
        drop(db_pool);
        debug!("Shutdown: closing database");
        db_close.await;
        info!("Server shutdown complete");
    }
}

type WebhookInstancesAndRoutes = (WebhookEndpointInstanceLinked, Vec<WebhookRouteVerified>);

/// Build a `WebhookServerState` from a list of webhook instances and their routes.
/// Used both at startup and during hot-redeploy.
#[expect(clippy::too_many_arguments)]
pub(crate) fn build_webhook_server_state(
    deployment_id: DeploymentId,
    policy_event_id: SystemEventId,
    webhooks: &[WebhookInstancesAndRoutes],
    fn_registry: Arc<dyn FunctionRegistry>,
    max_persisted_value_size_bytes: u64,
    request_timeout: Duration,
    max_stream_duration: Duration,
    persist_on_outbound_http: bool,
) -> WebhookServerState {
    let mut router = MethodAwareRouter::default();
    for (webhook_instance_linked, routes) in webhooks {
        for route in routes {
            if route.methods.is_empty() {
                router.add(None, &route.route, webhook_instance_linked.clone());
            } else {
                for method in &route.methods {
                    router.add(
                        Some(method.clone()),
                        &route.route,
                        webhook_instance_linked.clone(),
                    );
                }
            }
        }
    }
    WebhookServerState {
        deployment_id,
        policy_event_id,
        router: Arc::new(router),
        fn_registry,
        max_persisted_value_size_bytes,
        request_timeout,
        max_stream_duration,
        persist_on_outbound_http,
    }
}

#[expect(clippy::too_many_arguments)]
async fn start_http_servers(
    http_servers: impl Iterator<Item = &HttpServer>,
    webhook_registry: &WebhookRegistry,
    engines: &Engines,
    db_pool: Arc<dyn DbPool>,
    webhooks_wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
    termination_watcher: &watch::Receiver<()>,
    log_forwarder_sender: &mpsc::Sender<LogInfoAppendRow>,
    http_activity: &utils::http_activity::HttpActivity,
    api_auth: Option<&Arc<crate::server::auth::ApiAuth>>,
    webhook_tasks: &tokio_util::task::TaskTracker,
) -> Result<Vec<AbortOnDropHandle>, anyhow::Error> {
    let mut abort_handles = Vec::new();
    let engine = &engines.webhook_engine;
    for http_server in http_servers {
        let state_watcher = webhook_registry
            .get_watcher(http_server.name.as_ref())
            .expect("wh_server_state_watcher must exist for every http_server");
        let tcp_listener = TcpListener::bind(&http_server.listening_addr)
            .await
            .with_context(|| {
                format!(
                    "cannot bind socket {} for `http_server` named `{}`",
                    http_server.listening_addr, http_server.name
                )
            })?;
        let server_addr = tcp_listener.local_addr()?;
        let server_auth = crate::server::auth::HttpServerAuth::new(http_server, api_auth)?;
        let public_origin = http_server
            .public_url
            .as_deref()
            .map(PublicOrigin::parse)
            .transpose()
            .with_context(|| format!("invalid `public_url` of `{}`", http_server.name))?
            .map(Arc::new);
        info!(
            "HTTP server `{}` is listening on http://{server_addr}{}",
            http_server.name,
            if server_auth.is_some() {
                ", credentials required"
            } else {
                ""
            },
        );
        let server = AbortOnDropHandle::new(
            utils::spawn::spawn_named(
                &format!("http_server {}", http_server.name),
                webhook_trigger::server(
                    http_server.name.to_string(),
                    tcp_listener,
                    engine.clone(),
                    state_watcher,
                    log_forwarder_sender.clone(),
                    db_pool.clone(),
                    Now.clone_box(),
                    Arc::new(TokioSleep),
                    webhooks_wasm_cell.clone(),
                    termination_watcher.clone(),
                    http_activity.clone(),
                    server_auth.map(|auth| auth as Arc<dyn webhook_trigger::WebhookRequestAuth>),
                    public_origin,
                    webhook_tasks.clone(),
                ),
            )
            .abort_handle(),
        );
        abort_handles.push(server);
    }
    Ok(abort_handles)
}

#[derive(Debug)]
pub(crate) struct DeploymentVerified {
    cache_paths: BTreeSet<PathBuf>,
    cache_lease: Option<Arc<cache_gc::Lease>>,
    runtime_config_availability: RuntimeConfigAvailability, // Allows asserting strictness on startup and hot redeploy.
    activities_wasm: Vec<ActivityWasmConfigVerified>,
    activities_js: Vec<ActivityJsConfigVerified>,
    activities_exec: Vec<ActivityExecConfigVerified>,
    activities_stub_ext: Vec<ActivityStubExtConfigVerified>,
    activities_stub_ext_inline: Vec<ActivityStubExtInlineConfigVerified>,
    workflows: Vec<WorkflowConfigVerified>,
    workflows_js: Vec<WorkflowJsConfigVerified>,
    webhooks_wasm_by_names: IndexMap<ConfigName, WebhookWasmComponentConfigVerified>,
    webhooks_js_by_names: IndexMap<ConfigName, WebhookJsConfigVerified>,
    crons: Vec<CronConfigVerified>,
    http_servers_to_webhook_names: Vec<(HttpServer, Vec<ConfigName>)>,
    fuel: Option<u64>,
    global_http_config: GlobalHttpConfig,
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct SecretConfigDigestOutput {
    pub(crate) component_name: String,
    pub(crate) component_kind: &'static str,
    pub(crate) secret_exposure_digest: concepts::component_id::SecretExposureDigest,
    pub(crate) exposed_secrets: Vec<String>,
}

impl DeploymentVerified {
    fn used_cache_paths(&self, root: &Path) -> BTreeSet<PathBuf> {
        let mut paths: BTreeSet<PathBuf> = self
            .activities_wasm
            .iter()
            .map(|c| c.wasm_path.clone())
            .chain(self.activities_stub_ext.iter().map(|c| c.wasm_path.clone()))
            .chain(self.workflows.iter().map(|c| c.wasm_path.clone()))
            .chain(
                self.webhooks_wasm_by_names
                    .values()
                    .map(|c| c.wasm_path.clone()),
            )
            .chain(self.activities_exec.iter().map(|c| c.program.clone()))
            .collect();
        for (runtime, entry_path, files) in self
            .activities_js
            .iter()
            .map(|c| (&c.wasm_path, &c.js_entry_path, &c.js_files))
            .chain(
                self.workflows_js
                    .iter()
                    .map(|c| (&c.wasm_path, &c.js_entry_path, &c.js_files)),
            )
            .chain(
                self.webhooks_js_by_names
                    .values()
                    .map(|c| (&c.wasm_path, &c.js_entry_path, &c.js_files)),
            )
        {
            paths.extend(runtime.iter().map(|p| p.to_path_buf()));
            if files.len() > 1 {
                let encoded = crate::javascript::graph::JsGraph::encode(entry_path, files);
                let digest = ContentDigest(concepts::component_id::Digest(
                    Sha256::digest(&encoded).into(),
                ));
                paths.insert(crate::config::content_digest_to_js_graph_file(
                    &root.join("js"),
                    &digest,
                ));
            }
            for content in files.values() {
                let digest = ContentDigest(concepts::component_id::Digest(
                    Sha256::digest(content.as_bytes()).into(),
                ));
                paths.insert(crate::config::content_digest_to_js_file(
                    &root.join("js"),
                    &digest,
                ));
            }
        }
        for path in paths.clone() {
            if let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix("_transformed.wasm"))
            {
                paths.insert(path.with_file_name(format!("{name}.wasm")));
            }
        }
        paths.retain(|p| p.starts_with(root));
        paths
    }

    fn secret_config_digests(&self) -> Vec<SecretConfigDigestOutput> {
        self.activities_wasm
            .iter()
            .filter(|activity| !activity.activity_config.exposed_secrets.is_empty())
            .map(|activity| SecretConfigDigestOutput {
                component_name: activity.component_id().name.to_string(),
                component_kind: "activity_wasm",
                secret_exposure_digest: activity.secret_exposure_digest.clone(),
                exposed_secrets: activity.activity_config.exposed_secrets.to_vec(),
            })
            .chain(
                self.activities_js
                    .iter()
                    .filter(|activity| !activity.activity_config.exposed_secrets.is_empty())
                    .map(|activity| SecretConfigDigestOutput {
                        component_name: activity.component_id().name.to_string(),
                        component_kind: "activity_js",
                        secret_exposure_digest: activity.secret_exposure_digest.clone(),
                        exposed_secrets: activity.activity_config.exposed_secrets.to_vec(),
                    }),
            )
            .chain(self.activities_exec.iter().map(|exec| {
                SecretConfigDigestOutput {
                    component_name: exec.component_id.name.to_string(),
                    component_kind: "activity_exec",
                    secret_exposure_digest: exec.secret_exposure_digest.clone(),
                    exposed_secrets: exec
                        .secrets
                        .as_ref()
                        .map_or_else(Vec::new, |secrets| secrets.names.clone()),
                }
            }))
            .chain(
                self.webhooks_wasm_by_names
                    .values()
                    .filter(|webhook| !webhook.exposed_secrets.is_empty())
                    .map(|webhook| SecretConfigDigestOutput {
                        component_name: webhook.component_id.name.to_string(),
                        component_kind: "webhook_endpoint_wasm",
                        secret_exposure_digest: webhook.secret_exposure_digest.clone(),
                        exposed_secrets: webhook.exposed_secrets.to_vec(),
                    }),
            )
            .chain(
                self.webhooks_js_by_names
                    .values()
                    .filter(|webhook| !webhook.exposed_secrets.is_empty())
                    .map(|webhook| SecretConfigDigestOutput {
                        component_name: webhook.component_id.name.to_string(),
                        component_kind: "webhook_endpoint_js",
                        secret_exposure_digest: webhook.secret_exposure_digest.clone(),
                        exposed_secrets: webhook.exposed_secrets.to_vec(),
                    }),
            )
            .collect()
    }
}

pub(crate) async fn generate_secret_config_digests(
    deployment_path: &Path,
    component_name: Option<&str>,
    secret_registry: Arc<SecretRegistry>,
) -> anyhow::Result<Vec<SecretConfigDigestOutput>> {
    let config_holder = ConfigHolder::new(crate::project_dirs(), BaseDirs::new(), None)?;
    let mut config = config_holder.load_config()?;
    let env_vars = crate::config::env_var::StartupEnvVars::capture();
    config.resolve_env_vars(&config_holder.path_prefixes, &env_vars)?;
    Box::pin(generate_secret_config_digests_with_server_config(
        deployment_path,
        component_name,
        secret_registry,
        &config_holder,
        config,
        JsRuntimeMode::default(),
    ))
    .await
}

async fn generate_secret_config_digests_with_server_config(
    deployment_path: &Path,
    component_name: Option<&str>,
    secret_registry: Arc<SecretRegistry>,
    config_holder: &ConfigHolder,
    mut config: ServerConfigToml,
    js_runtime: JsRuntimeMode,
) -> anyhow::Result<Vec<SecretConfigDigestOutput>> {
    let (deployment, cas) = resolve_deployment_offline(deployment_path).await?;
    // Digests depend on the deployment only; app.toml is not loaded, so let referenced servers start.
    config
        .public_http_servers
        .extend(webhook_http_server_names(&deployment));
    let mut undeclared_public_env = BTreeSet::new();
    config_prepass::collect_deployment_unregistered_public_env(
        &deployment,
        &secret_registry,
        &mut undeclared_public_env,
    );
    let secret_registry = Arc::new(
        secret_registry
            .as_ref()
            .clone()
            .allow_unavailable_public_env(undeclared_public_env),
    );
    let prepared_dirs = prepare_dirs(
        &config,
        &PrepareDirsParams {
            clean_cache: false,
            clean_codegen_cache: false,
        },
        &config_holder.path_prefixes,
        &secret_registry,
    )
    .await?;
    let engines = create_engines(&config, &prepared_dirs)?;
    let server_verified =
        Box::pin(server_verify(config, engines, secret_registry, js_runtime)).await?;
    let (_termination_sender, mut termination_watcher) = watch::channel(());
    let verified = deployment_verify_config(
        &server_verified,
        &prepared_dirs,
        deployment,
        cas,
        VerifyParams {
            dir_params: PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            runtime_config_availability: RuntimeConfigAvailability::AllowUnavailable,
            suppress_type_checking_errors: false,
            suppress_linking_errors: false,
            js_runtime,
            dev: false,
        },
        &mut termination_watcher,
    )
    .await?;
    let mut outputs = verified.secret_config_digests();
    if let Some(component_name) = component_name {
        outputs.retain(|output| output.component_name == component_name);
        ensure!(
            !outputs.is_empty(),
            "exec or secret-exposing component `{component_name}` not found"
        );
    }
    Ok(outputs)
}

impl DeploymentVerified {
    fn policy_audit(&self) -> serde_json::Value {
        fn audit(
            component_id: &ComponentId,
            allowed_hosts: &[AllowedHostConfig],
            global_http_config: &GlobalHttpConfig,
            server_policy_kind: &'static str,
        ) -> (String, serde_json::Value) {
            let (component_policy_hash, mut details) =
                wasm_workers::http_request_policy::audit_http_policy(allowed_hosts);
            let server_policy_hash =
                wasm_workers::http_request_policy::audit_http_policy(global_http_config.entries())
                    .0;
            let object = details
                .as_object_mut()
                .expect("HTTP policy audit details must be an object");
            object.insert(
                "component_policy_hash".to_string(),
                component_policy_hash.into(),
            );
            object.insert("server_policy_hash".to_string(), server_policy_hash.into());
            object.insert("server_policy_kind".to_string(), server_policy_kind.into());
            (component_id.name.to_string(), details)
        }

        // BTreeMap keeps the document canonical so unchanged policies share one CAS blob.
        let mut components: BTreeMap<String, serde_json::Map<String, serde_json::Value>> = self
            .activities_wasm
            .iter()
            .map(|activity| {
                audit(
                    activity.component_id(),
                    &activity.activity_config.allowed_hosts,
                    &activity.activity_config.global_http_config,
                    "server",
                )
            })
            .chain(self.activities_js.iter().map(|activity| {
                audit(
                    activity.component_id(),
                    &activity.activity_config.allowed_hosts,
                    &activity.activity_config.global_http_config,
                    "server",
                )
            }))
            .chain(self.webhooks_wasm_by_names.values().map(|webhook| {
                let global = webhook_global_http_allowlist(
                    webhook.is_webui,
                    &webhook.allowed_hosts,
                    &self.global_http_config,
                );
                audit(
                    &webhook.component_id,
                    &webhook.allowed_hosts,
                    &global,
                    if webhook.is_webui {
                        "webui_server"
                    } else {
                        "server"
                    },
                )
            }))
            .chain(self.webhooks_js_by_names.values().map(|webhook| {
                audit(
                    &webhook.component_id,
                    &webhook.allowed_hosts,
                    &self.global_http_config,
                    "server",
                )
            }))
            .map(|(name, http)| {
                (
                    name,
                    serde_json::Map::from_iter([("http".to_string(), http)]),
                )
            })
            .collect();
        for secrets in self.secret_config_digests() {
            components
                .entry(secrets.component_name)
                .or_default()
                .insert(
                    "secret_exposure".to_string(),
                    serde_json::json!({
                        "component_kind": secrets.component_kind,
                        "secret_exposure_digest": secrets.secret_exposure_digest,
                        "exposed_secrets": secrets.exposed_secrets,
                    }),
                );
        }
        serde_json::json!({
            "format": "obelisk-deployment-policy-v1",
            "components": components,
        })
    }

    fn validate_component_digests(&self) -> Result<(), anyhow::Error> {
        fn record_component_ids<'a>(
            component_ids_by_digest: &mut HashMap<ComponentDigest, ComponentId>,
            component_ids: impl IntoIterator<Item = &'a ComponentId>,
        ) -> Result<(), anyhow::Error> {
            for component_id in component_ids {
                if let Some(existing) = component_ids_by_digest
                    .insert(component_id.component_digest.clone(), component_id.clone())
                    && existing.component_type != component_id.component_type
                {
                    bail!(
                        "component digest `{}` is shared between component types `{}` ({}) and `{}` ({})",
                        component_id.component_digest,
                        existing.component_type,
                        existing.name,
                        component_id.component_type,
                        component_id.name,
                    );
                }
            }
            Ok(())
        }

        let mut component_ids_by_digest = HashMap::<ComponentDigest, ComponentId>::new();
        record_component_ids(
            &mut component_ids_by_digest,
            self.activities_wasm
                .iter()
                .map(ActivityWasmConfigVerified::component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.activities_js
                .iter()
                .map(ActivityJsConfigVerified::component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.activities_exec
                .iter()
                .map(ActivityExecConfigVerified::component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.activities_stub_ext
                .iter()
                .map(|activity| &activity.component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.activities_stub_ext_inline
                .iter()
                .map(|activity| &activity.component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.workflows
                .iter()
                .map(WorkflowConfigVerified::component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.workflows_js
                .iter()
                .map(WorkflowJsConfigVerified::component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.webhooks_wasm_by_names
                .values()
                .map(|webhook| &webhook.component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.webhooks_js_by_names
                .values()
                .map(|webhook| &webhook.component_id),
        )?;
        record_component_ids(
            &mut component_ids_by_digest,
            self.crons.iter().map(|cron| &cron.component_id),
        )?;
        Ok(())
    }

    fn verify_no_webui_server_bindings(
        deployment: &DeploymentResolved,
    ) -> Result<(), anyhow::Error> {
        let mut offending_webhooks = deployment
            .webhooks_wasm
            .iter()
            .filter(|webhook| &**webhook.http_server == HTTP_SERVER_NAME_WEBUI)
            .map(|webhook| &webhook.common.name)
            .chain(
                deployment
                    .webhooks_js
                    .iter()
                    .filter(|webhook| &**webhook.http_server == HTTP_SERVER_NAME_WEBUI)
                    .map(|webhook| &webhook.name),
            )
            .peekable();
        if offending_webhooks.peek().is_some() {
            bail!(
                "the `{HTTP_SERVER_NAME_WEBUI}` http_server is reserved for the web UI; \
                     the following webhook(s) must not attach to it: {:?}",
                offending_webhooks.collect::<Vec<_>>()
            );
        }
        Ok(())
    }

    #[instrument(skip_all)]
    #[expect(clippy::too_many_arguments)]
    async fn fetch_and_verify_all(
        deployment: DeploymentRunnable,
        http_servers: Vec<HttpServer>,
        closed_http_servers: &[String],
        wasm_cache_dir: Arc<Path>,
        metadata_dir: Arc<Path>,
        runtime_config_availability: RuntimeConfigAvailability,
        js_runtime: JsRuntimeMode,
        component_cells: ComponentCells,
        fuel: Option<u64>,
        termination_watcher: &mut watch::Receiver<()>,
        subscription_interruption: Option<Duration>,
        max_events_per_run: usize,
        response_refresh_interval: usize,
        webui: Option<WebuiWebhook>,
        secret_registry: Arc<SecretRegistry>,
        global_http_config: GlobalHttpConfig,
    ) -> Result<DeploymentVerified, anyhow::Error> {
        let ignore_missing_env_vars =
            runtime_config_availability != RuntimeConfigAvailability::Strict;
        let mut deployment = deployment.into_resolved();
        trace!("Using deployment toml: {deployment:#?}");
        // The outbound-HTTP allowlist pre-pass (unregistered secrets, uncovered hosts,
        // unauthorized secret replacements) runs in `config_prepass::preflight` before this
        // point; the authoritative per-request enforcement lives in `http_request_policy`.
        Self::verify_no_webui_server_bindings(&deployment)?;

        if let Some(webui) = webui {
            let target_url = format!("http://{}", webui.api_addr);
            deployment.webhooks_wasm.push(
                crate::config::deployment::WebhookWasmComponentConfigResolved {
                    common: ComponentCommon {
                        name: ConfigName::new(StrVariant::Static(COMPONENT_NAME_WEBUI)).unwrap(),
                        location: webui_location(&wasm_cache_dir).await?,
                    },
                    content_digest: None,
                    http_server: ConfigName::new(HTTP_SERVER_NAME_WEBUI.into()).unwrap(),
                    routes: vec![WebhookRoute::default()],
                    forward_stdout: ComponentStdOutputToml::default(),
                    forward_stderr: ComponentStdOutputToml::default(),
                    env_vars: vec![
                        EnvVarConfig::KeyValue {
                            key: "TARGET_URL".to_string(),
                            value: target_url.clone(),
                        },
                        EnvVarConfig::KeyValue {
                            key: "DEPLOYMENT_SWITCH".to_string(),
                            value: webui.deployment_switch.to_string(),
                        },
                    ],
                    exposed_secrets: Vec::new(),
                    backtrace: crate::config::deployment::ComponentBacktraceConfigResolved::default(
                    ),
                    backtrace_persist: false,
                    logs_store_min_level: LogLevelToml::Off,
                    allowed_hosts: vec![AllowedHostToml {
                        pattern: Some(target_url),
                        url_prefix: None,
                        url_regex_suffix: None,
                        methods: Some(MethodsInput::Star(MethodsInputStar::default())),
                        request_url_regex: None,
                        secrets: Vec::new(),
                        replace_in: Vec::new(),
                    }],
                    is_webui: true,
                },
            );
        }

        let http_servers_to_webhook_names = {
            let mut remaining_server_names_to_webhook_names = {
                let mut map: hashbrown::HashMap<ConfigName, Vec<ConfigName>> =
                    hashbrown::HashMap::default();
                for webhook in &deployment.webhooks_wasm {
                    map.entry(webhook.http_server.clone())
                        .or_default()
                        .push(webhook.common.name.clone());
                }
                for webhook_js in &deployment.webhooks_js {
                    map.entry(webhook_js.http_server.clone())
                        .or_default()
                        .push(webhook_js.name.clone());
                }
                map
            };
            let http_servers_len = http_servers.len();
            let http_servers_to_webhook_names = {
                let mut vec = Vec::new();
                for http_server in http_servers {
                    let webhooks = remaining_server_names_to_webhook_names
                        .remove(&http_server.name)
                        .unwrap_or_default();
                    vec.push((http_server, webhooks));
                }
                vec
            };
            // The app.toml activating the deployment may open a closed server, so activation checks it.
            if runtime_config_availability == RuntimeConfigAvailability::AllowUnavailable {
                remaining_server_names_to_webhook_names.retain(|name, _| {
                    !closed_http_servers
                        .iter()
                        .any(|closed| closed.as_str() == &***name)
                });
            }
            // Each webhook must be associated with an `http_server`.
            if !remaining_server_names_to_webhook_names.is_empty() {
                bail!(
                    "No started `http_server` found for some `webhook` configurations: {:?}. \
                     A server without `oidc` or `api_auth` in server.toml starts only when \
                     app.toml lists it in `public_http_servers`; `internal` instead requires \
                     credentials or `server run --dev` for local development",
                    remaining_server_names_to_webhook_names
                        .keys()
                        .collect::<Vec<_>>()
                );
            }
            assert_eq!(
                http_servers_len,
                http_servers_to_webhook_names.len(),
                "http servers with empty names must not be removed"
            );
            http_servers_to_webhook_names
        };

        // Fetch and verify components, each in its own tokio task.
        let activities_wasm = deployment
            .activities_wasm
            .into_iter()
            .map(|activity_wasm| {
                let wasm_cache_dir = wasm_cache_dir.clone();
                let metadata_dir = metadata_dir.clone();
                let cell = component_cells.activities_wasm.clone();
                let secret_registry = secret_registry.clone();
                let global_http_config = global_http_config.clone();
                tokio::spawn(
                    async move {
                        activity_wasm
                            .fetch_and_verify(
                                wasm_cache_dir,
                                metadata_dir,
                                ignore_missing_env_vars,
                                &secret_registry,
                                global_http_config,
                                cell,
                                fuel,
                            )
                            .await
                    }
                    .in_current_span(),
                )
            })
            .collect::<Vec<_>>();

        let activities_stub_tasks = deployment
            .activities_stub
            .into_iter()
            .map(|activity| {
                tokio::spawn(
                    activity
                        .fetch_and_verify(wasm_cache_dir.clone(), metadata_dir.clone())
                        .in_current_span(),
                )
            })
            .collect::<Vec<_>>();
        let activities_external_tasks = deployment
            .activities_external
            .into_iter()
            .map(|activity| {
                tokio::spawn(
                    activity
                        .fetch_and_verify(wasm_cache_dir.clone(), metadata_dir.clone())
                        .in_current_span(),
                )
            })
            .collect::<Vec<_>>();

        let workflows = deployment
            .workflows_wasm
            .into_iter()
            .map(|workflow| {
                tokio::spawn(
                    workflow
                        .fetch_and_verify(
                            wasm_cache_dir.clone(),
                            metadata_dir.clone(),
                            component_cells.workflows_wasm.clone(),
                            fuel,
                            subscription_interruption,
                            max_events_per_run,
                            response_refresh_interval,
                        )
                        .in_current_span(),
                )
            })
            .collect::<Vec<_>>();
        let webhooks_wasm_by_names = deployment
            .webhooks_wasm
            .into_iter()
            .map(|webhook| {
                let wasm_cache_dir = wasm_cache_dir.clone();
                let metadata_dir = metadata_dir.clone();
                let secret_registry = secret_registry.clone();
                tokio::spawn(
                    async move {
                        webhook
                            .fetch_and_verify(
                                wasm_cache_dir,
                                metadata_dir,
                                ignore_missing_env_vars,
                                &secret_registry,
                                subscription_interruption,
                            )
                            .await
                    }
                    .in_current_span(),
                )
            })
            .collect::<Vec<_>>();

        // The V8 engine runs JS natively, only Boa needs the runtime component.
        let activity_js_runtime_fetch: OptionFuture<_> =
            if deployment.activities_js.is_empty() || js_runtime != JsRuntimeMode::BoaWasm {
                None
            } else {
                Some(fetch_activity_js_runtime(
                    wasm_cache_dir.clone(),
                    metadata_dir.clone(),
                ))
            }
            .into();

        // The V8 engine runs JS natively, only Boa needs the runtime component.
        let workflow_js_runtime_fetch: OptionFuture<_> =
            if deployment.workflows_js.is_empty() || js_runtime != JsRuntimeMode::BoaWasm {
                None
            } else {
                Some(fetch_workflow_js_runtime(
                    wasm_cache_dir.clone(),
                    metadata_dir.clone(),
                ))
            }
            .into();

        // The V8 engine runs JS natively, only Boa needs the runtime component.
        let webhook_js_runtime_fetch: OptionFuture<_> =
            if deployment.webhooks_js.is_empty() || js_runtime != JsRuntimeMode::BoaWasm {
                None
            } else {
                Some(fetch_webhook_js_runtime(
                    wasm_cache_dir.clone(),
                    metadata_dir.clone(),
                ))
            }
            .into();

        // Abort/cancel safety:
        // If an error happens or Ctrl-C is pressed the whole process will shut down.
        // Downloading metadata and content must be robust enough to handle it.
        // We do not need to abort the tasks here.
        let all = futures_util::future::join3(
            futures_util::future::join5(
                futures_util::future::join_all(activities_wasm),
                futures_util::future::join(
                    futures_util::future::join_all(activities_stub_tasks),
                    futures_util::future::join_all(activities_external_tasks),
                ),
                futures_util::future::join_all(workflows),
                futures_util::future::join_all(webhooks_wasm_by_names),
                activity_js_runtime_fetch,
            ),
            workflow_js_runtime_fetch,
            webhook_js_runtime_fetch,
        );
        tokio::select! {
            ((activity_wasm_results, (activity_stub_task_results, activity_external_task_results), workflow_results, webhook_results, activity_js_runtime_result), workflow_js_runtime_result, webhook_js_runtime_result) = all => {
                let activities_wasm = activity_wasm_results.into_iter().collect::<Result<Result<Vec<_>, _>, _>>()??;
                let stub_results: Vec<ActivityStubConfigVerified> = activity_stub_task_results.into_iter().collect::<Result<Result<Vec<_>, _>, _>>()??;
                let external_results: Vec<ActivityExternalConfigVerified> = activity_external_task_results.into_iter().collect::<Result<Result<Vec<_>, _>, _>>()??;
                let mut activities_stub_ext: Vec<ActivityStubExtConfigVerified> = Vec::new();
                let mut activities_stub_ext_inline: Vec<ActivityStubExtInlineConfigVerified> = Vec::new();
                for result in stub_results {
                    match result {
                        ActivityStubConfigVerified::File(ext) => activities_stub_ext.push(ext),
                        ActivityStubConfigVerified::Inline(inline) => activities_stub_ext_inline.push(*inline),
                    }
                }
                for result in external_results {
                    match result {
                        ActivityExternalConfigVerified::File(ext) => activities_stub_ext.push(ext),
                        ActivityExternalConfigVerified::Inline(inline) => activities_stub_ext_inline.push(*inline),
                    }
                }
                let workflows = workflow_results.into_iter().collect::<Result<Result<Vec<_>, _>, _>>()??;
                let mut webhooks_wasm_by_names = IndexMap::new();
                for webhook in webhook_results {
                    let (k, v) = webhook??;
                    webhooks_wasm_by_names.insert(k, v);
                }

                let activities_js_verified = if !deployment.activities_js.is_empty() {
                    let activity_js_wasm_path: Option<Arc<Path>> = activity_js_runtime_result.transpose()?.map(Arc::from);
                    let mut activities_js_verified = Vec::with_capacity(deployment.activities_js.len());
                    for js in deployment.activities_js {
                        activities_js_verified.push(
                            js.fetch_and_verify(
                                activity_js_wasm_path.clone(),
                                wasm_cache_dir.clone(),
                                ignore_missing_env_vars,
                                &secret_registry,
                                global_http_config.clone(),
                                component_cells.activities_js.clone(),
                                fuel,
                            ).await?
                        );
                    }
                    activities_js_verified
                } else {
                    Vec::new()
                };

                let workflows_js_verified = if !deployment.workflows_js.is_empty() {
                    let workflow_js_wasm_path: Option<Arc<Path>> = workflow_js_runtime_result.transpose()?.map(Arc::from);
                    let mut workflows_js_verified = Vec::with_capacity(deployment.workflows_js.len());
                    for workflow_js in deployment.workflows_js {
                        workflows_js_verified.push(
                            workflow_js.fetch_and_verify(
                                workflow_js_wasm_path.clone(),
                                wasm_cache_dir.clone(),
                                component_cells.workflows_js.clone(),
                                fuel,
                                subscription_interruption,
                                max_events_per_run,
                                response_refresh_interval,
                            ).await?
                        );
                    }
                    workflows_js_verified
                } else {
                    Vec::new()
                };

                let mut webhooks_js_by_names = IndexMap::new();
                if !deployment.webhooks_js.is_empty() {
                    let webhook_js_wasm_path: Option<Arc<Path>> = webhook_js_runtime_result.transpose()?.map(Arc::from);
                    for webhook_js in deployment.webhooks_js {
                        let (k, v) = webhook_js.fetch_and_verify(
                            webhook_js_wasm_path.clone(),
                            wasm_cache_dir.clone(),
                            ignore_missing_env_vars,
                            &secret_registry,
                        ).await?;
                        webhooks_js_by_names.insert(k, v);
                    }
                }

                let mut activities_exec_verified = Vec::with_capacity(deployment.activities_exec.len());
                for exec in deployment.activities_exec {
                    let resolved_program = exec.resolve(&wasm_cache_dir).await?;
                    activities_exec_verified.push(
                        exec.fetch_and_verify(
                            resolved_program,
                            ignore_missing_env_vars,
                            &secret_registry,
                            component_cells.activities_process.clone(),
                        )?
                    );
                }
                let mut crons = Vec::with_capacity(deployment.crons.len());
                for cron in deployment.crons {
                    let name = cron.name.clone();
                    crons.push(cron.verify().with_context(|| {
                        format!("failed to verify cron `{name}`")
                    })?);
                }

                let mut deployment_verified = DeploymentVerified {
                    cache_paths: BTreeSet::new(),
                    cache_lease: None,
                    runtime_config_availability,
                    activities_wasm,
                    activities_js: activities_js_verified,
                    activities_exec: activities_exec_verified,
                    activities_stub_ext,
                    activities_stub_ext_inline,
                    workflows,
                    workflows_js: workflows_js_verified,
                    webhooks_wasm_by_names,
                    webhooks_js_by_names,
                    crons,
                    http_servers_to_webhook_names,
                    fuel,
                    global_http_config,
                };
                deployment_verified.validate_component_digests()?;
                deployment_verified.cache_paths = deployment_verified.used_cache_paths(&wasm_cache_dir);
                cache_gc::record_use(&deployment_verified.cache_paths);
                Ok(deployment_verified)
            },
            _ = termination_watcher.changed() => {
                warn!("Received SIGINT, cancelling while resolving the WASM files");
                anyhow::bail!("cancelling while resolving the WASM files")
            }
        }
    }
}

struct Linked {
    workers: Vec<WorkerLinked>,
    webhooks_wasm_by_names: IndexMap<ConfigName, WebhookInstancesAndRoutes>,
    component_registry_ro: ComponentConfigRegistryRO,
    supressed_errors: Option<String>,
    all_frame_files: Vec<(ComponentDigest, FrameFilesToSource)>,
}

#[expect(clippy::large_enum_variant)]
enum CompiledComponent {
    ActivityOrWorkflow {
        worker: WorkerCompiled,
        component_config: ComponentConfig,
        frame_files: FrameFilesToSource,
    },
    Webhook {
        webhook_name: ConfigName,
        webhook_compiled: WebhookEndpointCompiled,
        routes: Vec<WebhookRouteVerified>,
        frame_files: FrameFilesToSource,
    },
    ActivityStubOrExternal {
        component_config: ComponentConfig,
    },
}

#[instrument(skip_all)]
#[expect(clippy::too_many_arguments)]
async fn compile_and_link(
    engines: &Engines,
    activities_wasm: Vec<ActivityWasmConfigVerified>,
    activities_js: Vec<ActivityJsConfigVerified>,
    activities_exec: Vec<ActivityExecConfigVerified>,
    activities_stub_ext: Vec<ActivityStubExtConfigVerified>,
    activities_stub_ext_inline: Vec<ActivityStubExtInlineConfigVerified>,
    workflows: Vec<WorkflowConfigVerified>,
    workflows_js: Vec<WorkflowJsConfigVerified>,
    webhooks_wasm_by_names: IndexMap<ConfigName, WebhookWasmComponentConfigVerified>,
    webhooks_js_by_names: IndexMap<ConfigName, WebhookJsConfigVerified>,
    crons: Vec<CronConfigVerified>,
    fuel: Option<u64>,
    webhooks_wasm_memory: Option<u64>,
    global_http_config: GlobalHttpConfig,
    build_semaphore: Option<u64>,
    workflows_max_replay_captured_writes: usize,
    workflow_js_runtime: WorkflowJsRuntime,
    activity_js_runtime: ActivityJsRuntime,
    webhook_js_runtime: WebhookJsRuntime,
    v8_executor: V8Executor,
    termination_watcher: &mut watch::Receiver<()>,
    suppress_linking_errors: bool,
) -> Result<Linked, anyhow::Error> {
    let build_semaphore = build_semaphore.map(|permits| {
        semaphore::Semaphore::new(permits.try_into().expect("u64 must fit into usize"))
    });
    let parent_span = Span::current();

    // JS runtimes are compiled in parallel, then all other WASM components.
    let activity_js_runnable = if let Some(first_activity_js) = activities_js.first()
        && let Some(wasm_path) = first_activity_js.wasm_path.clone()
    {
        let engine = engines.activity_engine.clone();
        let build_semaphore = build_semaphore.clone();
        let parent_span = parent_span.clone();
        let component_type = first_activity_js.component_id().component_type;
        let runnable = tokio::task::spawn_blocking(move || {
            let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
            let span = info_span!(parent: parent_span, "activity_js_wasm_compile");
            span.in_scope(|| {
                debug!("Building activity-js-runtime");
                RunnableComponent::new(&wasm_path, &engine, component_type)
                    .context("cannot compile activity-js-runtime")
            })
        });
        Some(runnable)
    } else {
        None
    };
    let workflow_js_runnable = if let Some(first_workflow_js) = workflows_js.first()
        && let Some(wasm_path) = first_workflow_js.wasm_path.clone()
    {
        let engine = engines.workflow_engine.clone();
        let build_semaphore = build_semaphore.clone();
        let parent_span = parent_span.clone();
        let runnable = tokio::task::spawn_blocking(move || {
            let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
            let span = info_span!(parent: parent_span, "workflow_js_wasm_compile");
            span.in_scope(|| {
                debug!("Building workflow-js-runtime");
                RunnableComponent::new(&wasm_path, &engine, ComponentType::Workflow)
                    .context("cannot compile workflow-js-runtime")
            })
        });
        Some(runnable)
    } else {
        None
    };
    let webhook_js_runnable = if let Some((_, first_webhook_js)) = webhooks_js_by_names.first()
        && let Some(wasm_path) = first_webhook_js.wasm_path.clone()
    {
        let engine = engines.webhook_engine.clone();
        let build_semaphore = build_semaphore.clone();
        let parent_span = parent_span.clone();
        let runnable = tokio::task::spawn_blocking(move || {
            let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
            let span = info_span!(parent: parent_span, "webhook_js_wasm_compile");
            span.in_scope(|| {
                debug!("Building webhook-js-runtime");
                RunnableComponent::new(&wasm_path, &engine, ComponentType::WebhookEndpoint)
                    .context("cannot compile webhook-js-runtime")
            })
        });
        Some(runnable)
    } else {
        None
    };
    let activity_js_runnable = match activity_js_runnable {
        Some(wasm) => Some(wasm.await??),
        None => None,
    };
    let workflow_js_runnable = match workflow_js_runnable {
        Some(wasm) => Some(wasm.await??),
        None => None,
    };
    let webhook_js_runnable = match webhook_js_runnable {
        Some(wasm) => Some(wasm.await??),
        None => None,
    };
    let pre_spawns: Vec<tokio::task::JoinHandle<Result<CompiledComponent, anyhow::Error>>> = activities_wasm
        .into_iter()
        .map(|activity_wasm| {
            let engines = engines.clone();
            let build_semaphore = build_semaphore.clone();
            let parent_span = parent_span.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
                let span = info_span!(parent: parent_span, "activity_wasm_compile", component_id = %activity_wasm.component_id());
                span.in_scope(|| {
                    prespawn_activity_wasm(activity_wasm, &engines, suppress_linking_errors)
                })
            })
        })
        .chain(
            activities_js.into_iter().map(|activity_js| {
            // No build_semaphore as the WASM was already compiled.
            let engines = engines.clone();
            let parent_span = parent_span.clone();
            let v8_executor = v8_executor.clone();
            let activity_js_runnable = activity_js_runnable.clone();
            tokio::task::spawn_blocking(move || {
                let span = info_span!(parent: parent_span, "activity_js_compile", component_id = %activity_js.component_id());
                span.in_scope(|| {
                    prespawn_activity_js(activity_js, &engines, activity_js_runnable, activity_js_runtime, v8_executor).map(|(worker, component_config, frame_files)| {
                        CompiledComponent::ActivityOrWorkflow {
                            worker,
                            component_config,
                            frame_files,
                        }
                    })
                })
            })
        }))
        .chain(activities_exec.into_iter().map(|mut activity_exec| {
            // No build_semaphore and no WASM compilation needed for exec activities.
            let parent_span = parent_span.clone();
            tokio::task::spawn_blocking(move || {
                let span = info_span!(parent: parent_span, "activity_exec_compile", component_id = %activity_exec.component_id());
                let frame_files = std::mem::take(&mut activity_exec.frame_files_to_sources);
                span.in_scope(|| {
                    prespawn_activity_exec(activity_exec).map(|(worker, component_config)| {
                        CompiledComponent::ActivityOrWorkflow {
                            worker,
                            component_config,
                            frame_files,
                        }
                    })
                })
            })
        }))
        .chain(activities_stub_ext.into_iter().map(|activity_stub_ext| {
            // No build_semaphore as there is no WASM compilation.
            let span = info_span!("activity_stub_ext_init", component_id = %activity_stub_ext.component_id); // automatically associated with parent
            tokio::task::spawn_blocking(move || {
                span.in_scope(|| {
                    let wasm_component = WasmComponent::new(
                        activity_stub_ext.wasm_path,
                        activity_stub_ext.component_id.component_type,
                    )?;
                    let wit = wasm_component.wit();
                    let exports_ext = wasm_component.exim.get_exports(true).to_vec();
                    let exports_hierarchy_ext =
                        wasm_component.exim.get_exports_hierarchy_ext().to_vec();
                    let component_config_importable = ComponentConfigImportable {
                        exports_ext,
                        exports_hierarchy_ext,
                    };
                    let component_config = ComponentConfig {
                        component_id: activity_stub_ext.component_id,
                        imports: vec![],
                        workflow_or_activity_config: Some(component_config_importable),
                        wit,
                        wit_origin: WitOrigin::Wasm,
                    };
                    Ok(CompiledComponent::ActivityStubOrExternal { component_config })
                })
            })
        }))
        .chain(activities_stub_ext_inline.into_iter().map(|stub| {
            // No build_semaphore needed (no WASM compilation).
            let span = info_span!("activity_inline_init", component_id = %stub.component_id);
            tokio::task::spawn_blocking(move || {
                span.in_scope(|| {
                    let component_config = compile_activity_inline(
                        stub.component_id,
                        &stub.ffqn,
                        &stub.params,
                        &stub.return_type,
                        stub.user_wasm_component,
                    )?;
                    Ok(CompiledComponent::ActivityStubOrExternal { component_config })
                })
            })
        }))
        .chain(workflows.into_iter().map(|workflow| {
            let engines = engines.clone();
            let build_semaphore = build_semaphore.clone();
            let parent_span = parent_span.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
                let span = info_span!(parent: parent_span, "workflow_compile", component_id = %workflow.component_id());
                span.in_scope(|| {
                    prespawn_workflow_wasm(
                        workflow,
                        &engines,
                        workflows_max_replay_captured_writes,
                    )
                    .map(|(worker, component_config, frame_files)| {
                        CompiledComponent::ActivityOrWorkflow {
                            worker,
                            component_config,
                            frame_files,
                        }
                    })
                })
            })
        }))
        .chain(workflows_js.into_iter().map(|workflow_js| {
            // No build_semaphore as the WASM was already compiled.
            let engines = engines.clone();
            let parent_span = parent_span.clone();
            let v8_executor = v8_executor.clone();
            let workflow_js_runnable = workflow_js_runnable.clone();
            tokio::task::spawn_blocking(move || {
                let span = info_span!(parent: parent_span, "workflow_js_compile", component_id = %workflow_js.component_id());
                span.in_scope(|| {
                    prespawn_workflow_js(
                        workflow_js,
                        &engines,
                        workflow_js_runnable,
                        workflows_max_replay_captured_writes,
                        workflow_js_runtime,
                        v8_executor,
                    )
                        .map(|(worker, component_config, frame_files)| {
                            CompiledComponent::ActivityOrWorkflow {
                                worker,
                                component_config,
                                frame_files,
                            }
                        })
                })
            })
        }))
        .chain(
            webhooks_wasm_by_names
                .into_iter()
                .map(|(webhook_name, webhook)| {
                    let engines = engines.clone();
                    let build_semaphore = build_semaphore.clone();
                    let parent_span = parent_span.clone();
                    let global_http_config = global_http_config.clone();
                    tokio::task::spawn_blocking(move || {
                        let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
                        let span = info_span!(parent: parent_span, "webhook_compile", component_id = %webhook.component_id);
                        span.in_scope(|| {
                            let component_id = webhook.component_id;
                            let allowed_hosts = webhook.allowed_hosts;
                            let global_http_config = webhook_global_http_allowlist(
                                webhook.is_webui,
                                &allowed_hosts,
                                &global_http_config,
                            );
                            let config = WebhookEndpointConfig {
                                component_id,
                                forward_stdout: webhook.forward_stdout,
                                forward_stderr: webhook.forward_stderr,
                                env_vars: webhook.env_vars,
                                exposed_secrets: webhook.exposed_secrets,
                                fuel,
                                backtrace_persist: webhook.backtrace_persist,
                                subscription_interruption: webhook.subscription_interruption,
                                logs_store_min_level: webhook.logs_store_min_level,
                                allowed_hosts,
                                global_http_config,
                                secrets: webhook.secrets,
                                js_config: None,
                                config_section_hint: webhook.config_section_hint,
                                memory: webhooks_wasm_memory,
                            };
                             let runnable_component =
                                RunnableComponent::new(webhook.wasm_path, &engines.webhook_engine, ComponentType::WebhookEndpoint)?;
                            let webhook_compiled = webhook_trigger::WebhookEndpointCompiled::new(
                                config,
                                runnable_component,
                            )?;
                            Ok(CompiledComponent::Webhook {
                                webhook_name,
                                webhook_compiled,
                                routes: webhook.routes,
                                frame_files: webhook.frame_files_to_sources,
                            })
                        })
                    })
                }),
        )
        .chain(
            webhooks_js_by_names
                .into_iter()
                .map(|(webhook_name, webhook_js)| {
                    let build_semaphore = build_semaphore.clone();
                    let parent_span = parent_span.clone();
                    let global_http_config = global_http_config.clone();
                    let v8_executor = v8_executor.clone();
                    let webhook_js_runnable = webhook_js_runnable.clone();
                    tokio::task::spawn_blocking(move || {
                        let _permit = build_semaphore.map(semaphore::Semaphore::acquire);
                        let span = info_span!(parent: parent_span, "webhook_js_compile", component_id = %webhook_js.component_id);
                        span.in_scope(|| {
                            let frame_files = webhook_js.as_frame_sources();
                            let config = WebhookEndpointConfig {
                                component_id: webhook_js.component_id,
                                forward_stdout: webhook_js.forward_stdout,
                                forward_stderr: webhook_js.forward_stderr,
                                env_vars: webhook_js.env_vars,
                                exposed_secrets: webhook_js.exposed_secrets,
                                fuel,
                                backtrace_persist: webhook_js.backtrace_persist,
                                subscription_interruption: None,
                                logs_store_min_level: webhook_js.logs_store_min_level,
                                allowed_hosts: webhook_js.allowed_hosts,
                                global_http_config: global_http_config.clone(),
                                secrets: webhook_js.secrets,
                                js_config: Some(WebhookEndpointJsConfig {
                                    entry_path: webhook_js.js_entry_path,
                                    files: webhook_js.js_files,
                                }),
                                config_section_hint: webhook_js.config_section_hint,
                                memory: webhooks_wasm_memory,
                            };

                            let webhook_compiled = if let Some(webhook_js_runnable) = webhook_js_runnable {
                                webhook_trigger::WebhookEndpointCompiled::new(config, webhook_js_runnable)?
                                    .with_js_runtime(webhook_js_runtime)
                                    .with_v8_executor(v8_executor)
                            } else {
                                webhook_trigger::WebhookEndpointCompiled::new_native_js(config, v8_executor)
                            };
                            Ok(CompiledComponent::Webhook {
                                webhook_name,
                                webhook_compiled,
                                routes: webhook_js.routes,
                                frame_files,
                            })
                        })
                    })
                }),
        )
        .collect();

    // Abort/cancel safety:
    // If an error happens or Ctrl-C is pressed the whole process will shut down.
    let pre_spawns = futures_util::future::join_all(pre_spawns);
    let results_of_results = tokio::select! {
        results_of_results = pre_spawns => results_of_results,
        _ = termination_watcher.changed() => {
            warn!("Received SIGINT, cancelling while compiling the components");
            anyhow::bail!("cancelling while compiling the components")
        }
    };

    let mut component_registry = ComponentConfigRegistry::default();
    let mut workers_compiled = Vec::with_capacity(results_of_results.len());
    let mut webhooks_compiled_by_names = hashbrown::HashMap::new();
    let mut all_frame_files: Vec<(ComponentDigest, FrameFilesToSource)> = Vec::new();
    for handle in results_of_results {
        match handle?? {
            CompiledComponent::ActivityOrWorkflow {
                worker,
                component_config,
                frame_files,
            } => {
                if !frame_files.is_empty() {
                    all_frame_files.push((
                        component_config.component_id.component_digest.clone(),
                        frame_files,
                    ));
                }
                component_registry.insert(component_config)?;
                workers_compiled.push(worker);
            }
            CompiledComponent::Webhook {
                webhook_name,
                webhook_compiled,
                routes,
                frame_files,
            } => {
                if !frame_files.is_empty() {
                    all_frame_files.push((
                        webhook_compiled
                            .config
                            .component_id
                            .component_digest
                            .clone(),
                        frame_files,
                    ));
                }
                let component = ComponentConfig {
                    component_id: webhook_compiled.config.component_id.clone(),
                    imports: webhook_compiled.imports().to_vec(),
                    workflow_or_activity_config: None,
                    wit: webhook_compiled.wit(),
                    wit_origin: if webhook_compiled.config.js_config.is_some() {
                        WitOrigin::Synthesized
                    } else {
                        WitOrigin::Wasm
                    },
                };
                component_registry.insert(component)?;
                let old =
                    webhooks_compiled_by_names.insert(webhook_name, (webhook_compiled, routes));
                assert!(old.is_none());
            }
            CompiledComponent::ActivityStubOrExternal { component_config } => {
                component_registry.insert(component_config)?;
            }
        }
    }
    // Register cron components in the registry (no WASM or exports, the target is its only import)
    for cron in &crons {
        let component_config = ComponentConfig {
            component_id: cron.component_id.clone(),
            imports: vec![],
            workflow_or_activity_config: None,
            wit: String::new(), // does not matter, WIT is not exposed
            wit_origin: WitOrigin::Synthesized,
        };
        component_registry.insert(component_config)?; // Mostly just for name uniqueness checking
    }
    for cron in &crons {
        component_registry.resolve_cron_import(&cron.component_id.name, &cron.target_ffqn);
    }
    for worker in &workers_compiled {
        if let CompiledWorkerKind::WorkflowJs(workflow_js) = &worker.worker {
            component_registry.resolve_js_imports(
                &worker.exec_config.component_id.name,
                workflow_js.worker.js_files().values().map(String::as_str),
                WORKFLOW_BUILTIN_MODULES,
            );
        }
    }
    for (webhook_compiled, _) in webhooks_compiled_by_names.values() {
        if let Some(js_config) = &webhook_compiled.config.js_config {
            component_registry.resolve_js_imports(
                &webhook_compiled.config.component_id.name,
                js_config.files.values().map(String::as_str),
                WEBHOOK_BUILTIN_MODULES,
            );
        }
    }
    let (component_registry_ro, supressed_errors) = component_registry.verify_registry();
    let fn_registry: Arc<dyn FunctionRegistry> = Arc::from(component_registry_ro.clone());
    let mut workers_linked = workers_compiled
        .into_iter()
        .map(|worker| {
            let component_id = worker.exec_config.component_id.clone();
            worker
                .link(&fn_registry)
                .with_context(|| format!("cannot link {component_id}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Resolve cron target FFQNs, type-check params, and create WorkerLinked entries
    for cron in crons {
        let (target_component_id, target_fn_metadata) = component_registry_ro
            .find_by_exported_ffqn(&cron.target_ffqn)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "cron `{}` targets function `{}` which is not exported by any component",
                    cron.component_id.name,
                    cron.target_ffqn,
                )
            })?;
        // Parse and type-check params against the target function's parameter types
        let params = Params::from_json_values(
            Arc::from(cron.params_json),
            target_fn_metadata
                .parameter_types
                .iter()
                .map(|pt| &pt.type_wrapper),
        )
        .with_context(|| {
            format!(
                "cron `{}`: params do not match target function `{}` parameter types",
                cron.component_id.name, cron.target_ffqn,
            )
        })?;
        workers_linked.push(WorkerLinked {
            worker: LinkedWorkerKind::Cron(Box::new(ScheduleWorkerConfig {
                component_id: cron.component_id,
                target_ffqn: cron.target_ffqn,
                target_component_id: target_component_id.clone(),
                params,
                cron_schedule: cron.cron_schedule,
                overlap: cron.overlap,
            })),
            exec_config: cron.exec_config,
            logs_store_min_level: None,
        });
    }
    let webhooks_wasm_by_names = webhooks_compiled_by_names
        .into_iter()
        .map(|(name, (compiled, routes))| {
            let component_id = compiled.config.component_id.clone();
            compiled
                .link(&engines.webhook_engine, fn_registry.as_ref())
                .map(|instance| (name, (instance, routes)))
                .with_context(|| format!("cannot compile {component_id}"))
        })
        .collect::<Result<IndexMap<_, _>, _>>()?;
    Ok(Linked {
        workers: workers_linked,
        webhooks_wasm_by_names,
        component_registry_ro,
        supressed_errors,
        all_frame_files,
    })
}
/// Build a [`ComponentConfig`] for an inline-defined stub activity.
///
/// The function synthesizes a WIT string from `ffqn`, `params`, and `return_type`
/// (same approach as JS activities), then creates a virtual `WasmComponent` from
/// the WIT alone — no real WASM binary is required.
fn compile_activity_inline(
    component_id: ComponentId,
    ffqn: &FunctionFqn,
    params: &[ParameterType],
    return_type: &ReturnTypeExtendable,
    authored_component: Option<WasmComponent>,
) -> Result<ComponentConfig, utils::wasm_tools::DecodeError> {
    let (wasm_component, wit_origin) = match authored_component {
        Some(component) => (component, WitOrigin::Authored),
        None => (
            WasmComponent::new_from_fn_signature(
                ffqn,
                params,
                return_type,
                ComponentType::ActivityStub,
                "stub-activity",
            )?,
            WitOrigin::Synthesized,
        ),
    };
    let wit_text_with_extensions = wasm_component.wit();
    let exports_ext = wasm_component.exim.get_exports(true).to_vec();
    let exports_hierarchy_ext = wasm_component.exim.get_exports_hierarchy_ext().to_vec();
    let component_config_importable = ComponentConfigImportable {
        exports_ext,
        exports_hierarchy_ext,
    };
    Ok(ComponentConfig {
        component_id,
        imports: vec![],
        workflow_or_activity_config: Some(component_config_importable),
        wit: wit_text_with_extensions,
        wit_origin,
    })
}

mod semaphore {
    use std::sync::{Arc, Condvar, Mutex};

    pub(crate) struct Semaphore {
        mutex: Mutex<usize>,
        condvar: Condvar,
    }
    impl Semaphore {
        pub(crate) fn new(permits: usize) -> Arc<Semaphore> {
            Arc::new(Semaphore {
                mutex: Mutex::new(permits),
                condvar: Condvar::new(),
            })
        }
        pub(crate) fn acquire(self: Arc<Semaphore>) -> Permit {
            {
                let mut guard = self.mutex.lock().unwrap();
                while *guard == 0 {
                    guard = self.condvar.wait(guard).unwrap();
                }
                *guard -= 1;
            }
            Permit(self)
        }
    }

    pub(crate) struct Permit(Arc<Semaphore>);
    impl Drop for Permit {
        fn drop(&mut self) {
            {
                let mut guard = self.0.mutex.lock().unwrap();
                *guard += 1;
            }
            self.0.condvar.notify_one();
        }
    }
}

#[instrument(level = "debug", skip_all, fields(
    executor_id = %activity.exec_config.executor_id,
    component_id = %activity.exec_config.component_id,
    wasm_path = ?activity.wasm_path,
))]
fn prespawn_activity_wasm(
    activity: ActivityWasmConfigVerified,
    engines: &Engines,
    suppress_linking_errors: bool,
) -> Result<CompiledComponent, anyhow::Error> {
    let component_id = activity.component_id().clone();
    assert!(component_id.component_type == ComponentType::Activity);
    debug!("Instantiating activity");
    trace!(?activity, "Full configuration");
    let engine = engines.activity_engine.clone();
    let runnable_component =
        RunnableComponent::new(activity.wasm_path, &engine, component_id.component_type)?;
    let wit = runnable_component.wasm_component.wit();
    // Pre-extract WIT info before consuming runnable_component, so it is available
    // as a fallback if linking fails and suppress_linking_errors is set.
    let exports_ext = runnable_component
        .wasm_component
        .exim
        .get_exports(true)
        .to_vec();
    let exports_hierarchy_ext = runnable_component
        .wasm_component
        .exim
        .get_exports_hierarchy_ext()
        .to_vec();
    let imports_flat = runnable_component.wasm_component.exim.imports_flat.clone();

    match ActivityWorkerCompiled::new_with_config(
        runnable_component,
        activity.activity_config,
        engine,
        Now.clone_box(),
        Arc::new(TokioSleep),
    ) {
        Ok(worker) => {
            let (worker, component_config) = WorkerCompiled::new_activity(
                worker,
                activity.exec_config,
                wit,
                activity.logs_store_min_level,
            );
            Ok(CompiledComponent::ActivityOrWorkflow {
                worker,
                component_config,
                frame_files: activity.frame_files_to_sources,
            })
        }
        Err(err) if suppress_linking_errors => {
            warn!("Suppressing linking error for {component_id}: {err:#}");
            let component_config = ComponentConfig {
                component_id: activity.exec_config.component_id,
                workflow_or_activity_config: Some(ComponentConfigImportable {
                    exports_ext,
                    exports_hierarchy_ext,
                }),
                imports: imports_flat,
                wit,
                wit_origin: WitOrigin::Wasm,
            };
            Ok(CompiledComponent::ActivityStubOrExternal { component_config })
        }
        Err(err) => Err(err).with_context(|| format!("cannot compile {component_id}")),
    }
}

#[instrument(level = "debug", skip_all, fields(
    component_id = %activity_js.exec_config.component_id,
))]
fn prespawn_activity_js(
    activity_js: ActivityJsConfigVerified,
    engines: &Engines,
    runnable_component: Option<RunnableComponent>,
    runtime: ActivityJsRuntime,
    v8_executor: V8Executor,
) -> Result<(WorkerCompiled, ComponentConfig, FrameFilesToSource), anyhow::Error> {
    let component_id = activity_js.component_id().clone();
    assert!(component_id.component_type == ComponentType::Activity);
    let frame_files = activity_js.as_frame_sources();
    let inner = if let Some(runnable_component) = runnable_component {
        ActivityWorkerCompiled::new_with_config(
            runnable_component,
            activity_js.activity_config,
            engines.activity_engine.clone(),
            Now.clone_box(),
            Arc::new(TokioSleep),
        )
        .with_context(|| format!("cannot compile JS activity runtime for {component_id}"))?
    } else {
        ActivityWorkerCompiled::new_native_js(
            activity_js.activity_config,
            engines.activity_engine.clone(),
            Now.clone_box(),
            Arc::new(TokioSleep),
        )
    }
    .with_v8_executor(v8_executor);

    let wit_origin = if activity_js.user_wasm_component.is_some() {
        WitOrigin::Authored
    } else {
        WitOrigin::Synthesized
    };
    let worker = match activity_js.user_wasm_component {
        Some(component) => Ok(ActivityJsWorkerCompiled::new_graph_with_wasm_component(
            inner,
            activity_js.js_entry_path,
            activity_js.js_files,
            activity_js.ffqn,
            activity_js.params,
            activity_js.return_type,
            component,
        )),
        None => ActivityJsWorkerCompiled::new_graph(
            inner,
            activity_js.js_entry_path,
            activity_js.js_files,
            activity_js.ffqn,
            activity_js.params,
            activity_js.return_type,
        ),
    }
    .with_context(|| format!("cannot create JS activity worker for {component_id}"))?
    .with_runtime(runtime);
    let wit = worker.wit();

    Ok(WorkerCompiled::new_js_activity(
        worker,
        activity_js.exec_config,
        wit,
        activity_js.logs_store_min_level,
        frame_files,
        wit_origin,
    ))
}

fn prespawn_activity_exec(
    activity_exec: ActivityExecConfigVerified,
) -> Result<(WorkerCompiled, ComponentConfig), anyhow::Error> {
    let component_id = activity_exec.component_id().clone();
    assert_eq!(component_id.component_type, ComponentType::Activity);

    let program = activity_exec.program;

    // The worker resolves these declared secrets by name and nests them under the
    // `secrets` key of the stdin JSON document at execution time.
    let secrets = activity_exec.secrets;

    let wit_origin = if activity_exec.user_wasm_component.is_some() {
        WitOrigin::Authored
    } else {
        WitOrigin::Synthesized
    };
    let worker = match activity_exec.user_wasm_component {
        Some(component) => Ok(ActivityExecWorkerCompiled::new_with_wasm_component(
            program,
            activity_exec.ffqn,
            activity_exec.params,
            activity_exec.return_type,
            activity_exec.env_vars,
            activity_exec.max_output_bytes,
            activity_exec.forward_stdout,
            activity_exec.forward_stderr,
            secrets,
            activity_exec.params_via_stdin,
            component,
        )),
        None => ActivityExecWorkerCompiled::new(
            program,
            activity_exec.ffqn,
            activity_exec.params,
            activity_exec.return_type,
            activity_exec.env_vars,
            activity_exec.max_output_bytes,
            activity_exec.forward_stdout,
            activity_exec.forward_stderr,
            secrets,
            activity_exec.params_via_stdin,
        ),
    }
    .with_context(|| format!("cannot create exec activity worker for {component_id}"))?;
    let wit = worker.wit();

    Ok(WorkerCompiled::new_exec_activity(
        worker,
        activity_exec.exec_config,
        wit,
        activity_exec.logs_store_min_level,
        wit_origin,
    ))
}

/// Resolve the activity-js runtime WASM path from the local build.
#[cfg(feature = "activity-js-local")]
async fn fetch_activity_js_runtime(
    _wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    Ok(PathBuf::from(
        activity_js_runtime_builder::ACTIVITY_JS_RUNTIME,
    ))
}

/// Resolve the activity-js runtime WASM from the bytes embedded at build time.
#[cfg(all(not(feature = "activity-js-local"), feature = "embed-js-runtimes"))]
async fn fetch_activity_js_runtime(
    wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    write_embedded_runtime(embedded_assets::ACTIVITY_JS_RUNTIME_WASM, &wasm_cache_dir)
        .await
        .context("cannot materialize embedded activity-js runtime")
}

/// Fetch the activity-js runtime WASM from OCI.
#[cfg(all(not(feature = "activity-js-local"), not(feature = "embed-js-runtimes")))]
async fn fetch_activity_js_runtime(
    wasm_cache_dir: Arc<Path>,
    metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    let location: crate::config::deployment::ComponentLocationToml =
        ACTIVITY_JS_LOCATION
            .parse()
            .context("cannot parse built-in activity-js runtime location")?;
    let crate::config::deployment::FetchedWasm { wasm_path, .. } = location
        .fetch(&wasm_cache_dir, &metadata_dir)
        .await
        .context("cannot fetch activity-js runtime")?;
    Ok(wasm_path)
}

/// Resolve the workflow-js runtime WASM path from the local build.
#[cfg(feature = "workflow-js-local")]
async fn fetch_workflow_js_runtime(
    _wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    Ok(PathBuf::from(
        workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME,
    ))
}

/// Resolve the workflow-js runtime WASM from the bytes embedded at build time.
#[cfg(all(not(feature = "workflow-js-local"), feature = "embed-js-runtimes"))]
async fn fetch_workflow_js_runtime(
    wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    write_embedded_runtime(embedded_assets::WORKFLOW_JS_RUNTIME_WASM, &wasm_cache_dir)
        .await
        .context("cannot materialize embedded workflow-js runtime")
}

/// Fetch the workflow-js runtime WASM from OCI.
#[cfg(all(not(feature = "workflow-js-local"), not(feature = "embed-js-runtimes")))]
async fn fetch_workflow_js_runtime(
    wasm_cache_dir: Arc<Path>,
    metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    let location: crate::config::deployment::ComponentLocationToml =
        WORKFLOW_JS_LOCATION
            .parse()
            .context("cannot parse built-in workflow-js runtime location")?;
    let crate::config::deployment::FetchedWasm { wasm_path, .. } = location
        .fetch(&wasm_cache_dir, &metadata_dir)
        .await
        .context("cannot fetch workflow-js runtime")?;
    Ok(wasm_path)
}

/// Resolve the webhook-js runtime WASM path from the local build.
#[cfg(feature = "webhook-js-local")]
async fn fetch_webhook_js_runtime(
    _wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    Ok(PathBuf::from(
        webhook_js_runtime_builder::WEBHOOK_JS_RUNTIME,
    ))
}

/// Resolve the webhook-js runtime WASM from the bytes embedded at build time.
#[cfg(all(not(feature = "webhook-js-local"), feature = "embed-js-runtimes"))]
async fn fetch_webhook_js_runtime(
    wasm_cache_dir: Arc<Path>,
    _metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    write_embedded_runtime(embedded_assets::WEBHOOK_JS_RUNTIME_WASM, &wasm_cache_dir)
        .await
        .context("cannot materialize embedded webhook-js runtime")
}

/// Fetch the webhook-js runtime WASM from OCI.
#[cfg(all(not(feature = "webhook-js-local"), not(feature = "embed-js-runtimes")))]
#[instrument(skip_all)]
async fn fetch_webhook_js_runtime(
    wasm_cache_dir: Arc<Path>,
    metadata_dir: Arc<Path>,
) -> Result<PathBuf, anyhow::Error> {
    let location: crate::config::deployment::ComponentLocationToml = WEBHOOK_JS_LOCATION
        .parse()
        .context("cannot parse built-in webhook-js runtime location")?;
    let crate::config::deployment::FetchedWasm { wasm_path, .. } = location
        .fetch(&wasm_cache_dir, &metadata_dir)
        .await
        .context("cannot fetch webhook-js runtime")?;
    Ok(wasm_path)
}

/// Write an embedded WASM asset to the wasm cache under its content-digest filename
/// (idempotent) and return its path. Shared by the embedded JS runtime and web UI paths.
#[cfg(any(feature = "embed-webui", feature = "embed-js-runtimes"))]
async fn write_embedded_runtime(
    bytes: &[u8],
    wasm_cache_dir: &Path,
) -> Result<PathBuf, anyhow::Error> {
    use concepts::component_id::{ContentDigest, Digest};
    use sha2::Digest as _;
    let digest = ContentDigest(Digest(sha2::Sha256::digest(bytes).into()));
    let path = crate::config::content_digest_to_wasm_file(wasm_cache_dir, &digest);
    if crate::oci::verify_cached_file(&path, &digest).await.is_ok() {
        return Ok(path);
    }
    let parent = path
        .parent()
        .context("wasm cache path must have a parent")?;
    let _ = tokio::fs::create_dir_all(parent).await;
    let tmp = tempfile::NamedTempFile::new_in(parent)?;
    std::fs::write(tmp.path(), bytes)?;
    // Atomic rename within the cache dir; a racing writer producing identical bytes is fine.
    tmp.persist(&path)
        .map_err(|err| err.error)
        .context("persisting embedded runtime to wasm cache")?;
    Ok(path)
}

async fn webui_location(wasm_cache_dir: &Path) -> Result<ComponentLocationToml, anyhow::Error> {
    #[cfg(debug_assertions)]
    if let Some(wasm) = std::env::var_os("OBELISK_WEBUI_WASM").map(std::path::PathBuf::from) {
        warn!("Overriding web UI with {wasm:?}");
        ensure!(wasm.is_file(), "local web UI WASM is missing");
        return Ok(ComponentLocationToml::Path(
            wasm.to_string_lossy().into_owned(),
        ));
    }
    default_webui_location(wasm_cache_dir).await
}

#[cfg(not(feature = "embed-webui"))]
#[expect(clippy::unused_async)]
async fn default_webui_location(
    _wasm_cache_dir: &Path,
) -> Result<ComponentLocationToml, anyhow::Error> {
    WEBUI_LOCATION
        .parse()
        .context("hard-coded webui reference must be parsed")
}

#[cfg(feature = "embed-webui")]
async fn default_webui_location(
    wasm_cache_dir: &Path,
) -> Result<ComponentLocationToml, anyhow::Error> {
    let path = write_embedded_runtime(embedded_assets::WEBUI_WASM, wasm_cache_dir)
        .await
        .context("cannot materialize embedded web UI")?;
    Ok(ComponentLocationToml::Path(
        path.to_string_lossy().into_owned(),
    ))
}

#[instrument(level = "debug", skip_all, fields(
    executor_id = %workflow.exec_config.executor_id,
    component_id = %workflow.exec_config.component_id,
    wasm_path = ?workflow.wasm_path,
))]
fn prespawn_workflow_wasm(
    workflow: WorkflowConfigVerified,
    engines: &Engines,
    max_replay_captured_writes: usize,
) -> Result<(WorkerCompiled, ComponentConfig, FrameFilesToSource), anyhow::Error> {
    let component_id = workflow.component_id().clone();
    assert!(component_id.component_type == ComponentType::Workflow);
    debug!("Instantiating workflow");
    trace!(?workflow, "Full configuration");
    let engine = engines.workflow_engine.clone();
    let runnable_component =
        RunnableComponent::new(&workflow.wasm_path, &engine, component_id.component_type)?;
    let wit = runnable_component.wasm_component.wit();

    WorkerCompiled::new_workflow(
        runnable_component,
        engine,
        workflow,
        wit,
        max_replay_captured_writes,
    )
    .with_context(|| format!("cannot compile {component_id}"))
}

#[instrument(level = "debug", skip_all, fields(
    executor_id = %workflow_js.exec_config.executor_id,
    component_id = %workflow_js.exec_config.component_id,
    wasm_path = ?workflow_js.wasm_path,
))]
fn prespawn_workflow_js(
    workflow_js: WorkflowJsConfigVerified,
    engines: &Engines,
    runnable_component: Option<RunnableComponent>,
    max_replay_captured_writes: usize,
    workflow_js_runtime: WorkflowJsRuntime,
    v8_executor: V8Executor,
) -> Result<(WorkerCompiled, ComponentConfig, FrameFilesToSource), anyhow::Error> {
    let component_id = workflow_js.component_id().clone();
    assert!(component_id.component_type == ComponentType::Workflow);
    let engine = engines.workflow_engine.clone();
    let wit_origin = if workflow_js.user_wasm_component.is_some() {
        WitOrigin::Authored
    } else {
        WitOrigin::Synthesized
    };

    let compile = |runnable_component: Option<RunnableComponent>, config| match runnable_component {
        Some(runnable_component) => WorkflowWorkerCompiled::new_with_config(
            runnable_component,
            config,
            engine.clone(),
            Now.clone_box(),
        ),
        None => Ok(WorkflowWorkerCompiled::new_native_js(
            config,
            engine.clone(),
            Now.clone_box(),
        )),
    };
    let replay_inner = compile(
        runnable_component.clone(),
        replay_workflow_config(&workflow_js.workflow_config, max_replay_captured_writes),
    )
    .with_context(|| format!("cannot compile replay JS workflow runtime for {component_id}"))?;
    let replay_compiled = match &workflow_js.user_wasm_component {
        Some(component) => Ok(WorkflowJsWorkerCompiled::new_graph_with_wasm_component(
            replay_inner,
            workflow_js.js_entry_path.clone(),
            workflow_js.js_files.clone(),
            workflow_js.return_type.clone(),
            component.clone(),
        )),
        None => WorkflowJsWorkerCompiled::new_graph(
            replay_inner,
            workflow_js.js_entry_path.clone(),
            workflow_js.js_files.clone(),
            &workflow_js.ffqn,
            &workflow_js.params,
            workflow_js.return_type.clone(),
        ),
    }
    .with_context(|| format!("cannot create replay JS workflow worker for {component_id}"))?;

    let inner = compile(runnable_component, workflow_js.workflow_config)
        .with_context(|| format!("cannot compile JS workflow runtime for {component_id}"))?;

    let worker = match workflow_js.user_wasm_component {
        Some(component) => Ok(WorkflowJsWorkerCompiled::new_graph_with_wasm_component(
            inner,
            workflow_js.js_entry_path.clone(),
            workflow_js.js_files.clone(),
            workflow_js.return_type,
            component,
        )),
        None => WorkflowJsWorkerCompiled::new_graph(
            inner,
            workflow_js.js_entry_path.clone(),
            workflow_js.js_files.clone(),
            &workflow_js.ffqn,
            &workflow_js.params,
            workflow_js.return_type,
        ),
    }
    .with_context(|| format!("cannot create JS workflow worker for {component_id}"))?;
    let wit = worker.wit();
    Ok(WorkerCompiled::new_js_workflow(
        worker,
        replay_compiled,
        workflow_js.exec_config,
        workflow_js.logs_store_min_level,
        wit,
        workflow_js.js_files,
        wit_origin,
        workflow_js_runtime,
        v8_executor,
    ))
}

/// Replay-purposed [`WorkflowConfig`] derived from the real config: `Replay` mode (forces the
/// `Interrupt` strategy) bounded by `max_replay_captured_writes`, inheriting `stub_wasi` and `fuel`
/// from the real config so replay behaves like the real run.
fn replay_workflow_config(
    real_config: &WorkflowConfig,
    max_replay_captured_writes: usize,
) -> WorkflowConfig {
    WorkflowConfig {
        component_id: real_config.component_id.clone(),
        stub_wasi: real_config.stub_wasi,
        fuel: real_config.fuel,
        memory: real_config.memory,
        mode: WorkflowConfigMode::Replay {
            max_replay_captured_writes,
        },
    }
}

struct WorkflowWorkerCompiledWithConfig {
    worker: WorkflowWorkerCompiled,
    /// Replay-purposed compiled worker (Interrupt strategy and stubbed WASI).
    /// Linked alongside the production worker; spawned into a long-lived [`ReplayWorker`].
    replay_compiled: WorkflowWorkerCompiled,
}

struct WorkflowJsWorkerCompiledWithConfig {
    worker: WorkflowJsWorkerCompiled,
    replay_compiled: WorkflowJsWorkerCompiled,
    runtime: WorkflowJsRuntime,
    v8_executor: V8Executor,
}

enum CompiledWorkerKind {
    ActivityWasm(Box<ActivityWorkerCompiled>),
    ActivityJs(Box<ActivityJsWorkerCompiled>),
    ActivityExec(Box<ActivityExecWorkerCompiled>),
    WorkflowWasm(Box<WorkflowWorkerCompiledWithConfig>),
    WorkflowJs(Box<WorkflowJsWorkerCompiledWithConfig>),
}

struct WorkerCompiled {
    worker: CompiledWorkerKind,
    exec_config: ExecConfig,
    logs_store_min_level: Option<LogLevel>,
}

impl WorkerCompiled {
    fn new_activity(
        worker: ActivityWorkerCompiled,
        exec_config: ExecConfig,
        wit: String,
        logs_store_min_level: Option<LogLevel>,
    ) -> (WorkerCompiled, ComponentConfig) {
        let component = ComponentConfig {
            component_id: exec_config.component_id.clone(),
            workflow_or_activity_config: Some(ComponentConfigImportable {
                exports_ext: worker.exported_functions_ext().to_vec(),
                exports_hierarchy_ext: worker.exports_hierarchy_ext().to_vec(),
            }),
            imports: worker.imported_functions().to_vec(),
            wit,
            wit_origin: WitOrigin::Wasm,
        };
        (
            WorkerCompiled {
                worker: CompiledWorkerKind::ActivityWasm(Box::new(worker)),
                exec_config,
                logs_store_min_level,
            },
            component,
        )
    }

    fn new_js_activity(
        worker: ActivityJsWorkerCompiled,
        exec_config: ExecConfig,
        wit: String,
        logs_store_min_level: Option<LogLevel>,
        frame_files: FrameFilesToSource, // to be served by GetBacktraceSource
        wit_origin: WitOrigin,
    ) -> (WorkerCompiled, ComponentConfig, FrameFilesToSource) {
        let component = ComponentConfig {
            component_id: exec_config.component_id.clone(),
            workflow_or_activity_config: Some(ComponentConfigImportable {
                exports_ext: worker.exported_functions_ext().to_vec(),
                exports_hierarchy_ext: worker.exports_hierarchy_ext().to_vec(),
            }),
            imports: Vec::new(), // JS activities cannot import functions.
            wit,
            wit_origin,
        };
        (
            WorkerCompiled {
                worker: CompiledWorkerKind::ActivityJs(Box::new(worker)),
                exec_config,
                logs_store_min_level,
            },
            component,
            frame_files,
        )
    }

    fn new_exec_activity(
        worker: ActivityExecWorkerCompiled,
        exec_config: ExecConfig,
        wit: String,
        logs_store_min_level: Option<LogLevel>,
        wit_origin: WitOrigin,
    ) -> (WorkerCompiled, ComponentConfig) {
        let component = ComponentConfig {
            component_id: exec_config.component_id.clone(),
            workflow_or_activity_config: Some(ComponentConfigImportable {
                exports_ext: worker.exported_functions_ext().to_vec(),
                exports_hierarchy_ext: worker.exports_hierarchy_ext().to_vec(),
            }),
            imports: vec![],
            wit,
            wit_origin,
        };
        (
            WorkerCompiled {
                worker: CompiledWorkerKind::ActivityExec(Box::new(worker)),
                exec_config,
                logs_store_min_level,
            },
            component,
        )
    }

    fn new_workflow(
        runnable_component: RunnableComponent,
        engine: Arc<Engine>,
        workflow: WorkflowConfigVerified,
        wit: String,
        max_replay_captured_writes: usize,
    ) -> Result<(WorkerCompiled, ComponentConfig, FrameFilesToSource), utils::wasm_tools::DecodeError>
    {
        let replay_compiled = WorkflowWorkerCompiled::new_with_config(
            runnable_component.clone(),
            replay_workflow_config(&workflow.workflow_config, max_replay_captured_writes),
            engine.clone(),
            Now.clone_box(),
        )?;
        let worker = WorkflowWorkerCompiled::new_with_config(
            runnable_component,
            workflow.workflow_config,
            engine,
            Now.clone_box(),
        )?;
        let component = ComponentConfig {
            component_id: workflow.exec_config.component_id.clone(),
            workflow_or_activity_config: Some(ComponentConfigImportable {
                exports_ext: worker.exported_functions_ext().to_vec(),
                exports_hierarchy_ext: worker.exports_hierarchy_ext().to_vec(),
            }),
            imports: worker.imported_functions().to_vec(),
            wit,
            wit_origin: WitOrigin::Wasm,
        };
        Ok((
            WorkerCompiled {
                worker: CompiledWorkerKind::WorkflowWasm(Box::new(
                    WorkflowWorkerCompiledWithConfig {
                        worker,
                        replay_compiled,
                    },
                )),
                exec_config: workflow.exec_config,
                logs_store_min_level: workflow.logs_store_min_level,
            },
            component,
            workflow.frame_files_to_sources,
        ))
    }

    #[expect(clippy::too_many_arguments)]
    fn new_js_workflow(
        worker: WorkflowJsWorkerCompiled,
        replay_compiled: WorkflowJsWorkerCompiled,
        exec_config: ExecConfig,
        logs_store_min_level: Option<LogLevel>,
        wit: String,
        js_files: std::collections::BTreeMap<String, String>,
        wit_origin: WitOrigin,
        runtime: WorkflowJsRuntime,
        v8_executor: V8Executor,
    ) -> (WorkerCompiled, ComponentConfig, FrameFilesToSource) {
        let frame_files = WorkflowJsConfigVerified::frame_sources(js_files);
        let component = ComponentConfig {
            component_id: exec_config.component_id.clone(),
            workflow_or_activity_config: Some(ComponentConfigImportable {
                exports_ext: worker.exported_functions_ext().to_vec(),
                exports_hierarchy_ext: worker.exports_hierarchy_ext().to_vec(),
            }),
            imports: Vec::new(), // Filled in by `resolve_js_imports`.
            wit,
            wit_origin,
        };
        (
            WorkerCompiled {
                worker: CompiledWorkerKind::WorkflowJs(Box::new(
                    WorkflowJsWorkerCompiledWithConfig {
                        worker,
                        replay_compiled,
                        runtime,
                        v8_executor,
                    },
                )),
                exec_config,
                logs_store_min_level,
            },
            component,
            frame_files,
        )
    }

    #[instrument(skip_all, fields(component_id = %self.exec_config.component_id))]
    fn link(self, fn_registry: &Arc<dyn FunctionRegistry>) -> Result<WorkerLinked, anyhow::Error> {
        Ok(WorkerLinked {
            worker: match self.worker {
                CompiledWorkerKind::ActivityWasm(activity) => {
                    LinkedWorkerKind::ActivityWasm(activity)
                }
                CompiledWorkerKind::ActivityJs(js_activity) => {
                    LinkedWorkerKind::ActivityJs(js_activity)
                }
                CompiledWorkerKind::ActivityExec(exec_activity) => {
                    LinkedWorkerKind::ActivityExec(exec_activity)
                }
                CompiledWorkerKind::WorkflowWasm(workflow_compiled) => {
                    LinkedWorkerKind::WorkflowWasm(Box::new(WorkflowWorkerLinkedWithConfig {
                        worker: workflow_compiled.worker.link(fn_registry.clone())?,
                        replay_linked: workflow_compiled
                            .replay_compiled
                            .link(fn_registry.clone())?,
                    }))
                }
                CompiledWorkerKind::WorkflowJs(workflow_js_compiled) => {
                    let runtime = match workflow_js_compiled.runtime {
                        WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                        WorkflowJsRuntime::V8 => {
                            WorkflowJsRuntimeExt::V8(workflow_js_compiled.v8_executor)
                        }
                    };
                    LinkedWorkerKind::WorkflowJs(Box::new(WorkflowJsWorkerLinkedWithConfig {
                        worker: workflow_js_compiled
                            .worker
                            .link_with_runtime_and_pool(fn_registry.clone(), runtime.clone())?,
                        replay_linked: workflow_js_compiled
                            .replay_compiled
                            .link_with_runtime_and_pool(fn_registry.clone(), runtime)?,
                    }))
                }
            },
            exec_config: self.exec_config,
            logs_store_min_level: self.logs_store_min_level,
        })
    }
}

struct WorkflowWorkerLinkedWithConfig {
    worker: WorkflowWorkerLinked,
    replay_linked: WorkflowWorkerLinked,
}

struct WorkflowJsWorkerLinkedWithConfig {
    worker: WorkflowJsWorkerLinked,
    replay_linked: WorkflowJsWorkerLinked,
}

enum LinkedWorkerKind {
    ActivityWasm(Box<ActivityWorkerCompiled>),
    ActivityJs(Box<ActivityJsWorkerCompiled>),
    ActivityExec(Box<ActivityExecWorkerCompiled>),
    WorkflowWasm(Box<WorkflowWorkerLinkedWithConfig>),
    WorkflowJs(Box<WorkflowJsWorkerLinkedWithConfig>),
    Cron(Box<ScheduleWorkerConfig>),
}

/// Configuration carried through the pipeline to construct a [`ScheduleWorker`] at spawn time.
struct ScheduleWorkerConfig {
    component_id: ComponentId,
    target_ffqn: FunctionFqn,
    target_component_id: ComponentId,
    params: Params,
    cron_schedule: CronOrOnce,
    overlap: CronOverlap,
}

pub(crate) struct WorkerLinked {
    worker: LinkedWorkerKind,
    exec_config: ExecConfig,
    logs_store_min_level: Option<LogLevel>,
}
impl WorkerLinked {
    pub(crate) fn spawn(
        self,
        system_events: &SystemEventSink,
        cancel_registry: CancelRegistry,
        log_forwarder_sender: &mpsc::Sender<LogInfoAppendRow>,
    ) -> (ExecutorTaskHandle, Option<(ComponentId, ReplayWorker)>) {
        let deployment_id = system_events.deployment_id;
        let db_pool = &system_events.db_pool;
        let logs_storage_config = self.logs_store_min_level.map(|min_level| LogStrageConfig {
            min_level,
            log_sender: log_forwarder_sender.clone(),
        });
        let mut replay_entry: Option<(ComponentId, ReplayWorker)> = None;
        let worker: Arc<dyn Worker> = match self.worker {
            LinkedWorkerKind::ActivityWasm(activity_compiled) => {
                Arc::from(activity_compiled.into_worker_with_system_events(
                    cancel_registry,
                    log_forwarder_sender,
                    logs_storage_config,
                    Some(system_events.clone()),
                ))
            }
            LinkedWorkerKind::ActivityJs(js_activity_compiled) => {
                Arc::from(js_activity_compiled.into_worker_with_system_events(
                    cancel_registry,
                    log_forwarder_sender,
                    logs_storage_config,
                    Some(system_events.clone()),
                ))
            }
            LinkedWorkerKind::ActivityExec(exec_activity_compiled) => {
                Arc::from(exec_activity_compiled.into_worker(
                    cancel_registry,
                    log_forwarder_sender,
                    logs_storage_config,
                    Now.clone_box(),
                    Arc::new(TokioSleep),
                ))
            }
            LinkedWorkerKind::WorkflowWasm(workflow_linked) => {
                let factory = DeadlineTrackerFactory::new(Now.clone_box());
                let replay_worker = Arc::new(workflow_linked.replay_linked.into_worker(
                    deployment_id,
                    db_pool.clone(),
                    Arc::new(DeadlineTrackerFactory::for_replay()),
                    CancelRegistry::new(),
                    logs_storage_config.clone(),
                ));
                replay_entry = Some((
                    self.exec_config.component_id.clone(),
                    ReplayWorker::Wasm(replay_worker),
                ));
                Arc::from(workflow_linked.worker.into_worker(
                    deployment_id,
                    db_pool.clone(),
                    Arc::new(factory),
                    cancel_registry,
                    logs_storage_config,
                ))
            }
            LinkedWorkerKind::WorkflowJs(workflow_js_linked) => {
                let factory = DeadlineTrackerFactory::new(Now.clone_box());
                let replay_worker = Arc::new(workflow_js_linked.replay_linked.into_worker(
                    deployment_id,
                    db_pool.clone(),
                    Arc::new(DeadlineTrackerFactory::for_replay()),
                    CancelRegistry::new(),
                    logs_storage_config.clone(),
                ));
                replay_entry = Some((
                    self.exec_config.component_id.clone(),
                    ReplayWorker::Js(replay_worker),
                ));
                Arc::from(workflow_js_linked.worker.into_worker(
                    deployment_id,
                    db_pool.clone(),
                    Arc::new(factory),
                    cancel_registry,
                    logs_storage_config,
                ))
            }
            LinkedWorkerKind::Cron(config) => {
                let config = *config;
                Arc::from(CronWorker::new(
                    config.component_id,
                    config.target_ffqn,
                    config.target_component_id,
                    config.params,
                    config.cron_schedule,
                    config.overlap,
                    deployment_id,
                    db_pool.clone(),
                    Now.clone_box(),
                    log_forwarder_sender.clone(),
                ))
            }
        };
        let handle = ExecTask::spawn_new(
            deployment_id,
            worker,
            self.exec_config,
            Now.clone_box(),
            db_pool.clone(),
            TokioSleep,
        );
        (handle, replay_entry)
    }
}

pub(crate) fn gen_trace_id() -> String {
    use rand::SeedableRng;
    let mut rng = rand::rngs::SmallRng::from_os_rng();
    (0..5)
        .map(|_| rand::Rng::random_range(&mut rng, b'a'..=b'z') as char)
        .collect::<String>()
}

#[cfg(test)]
mod materialize_wasm_tests {
    use super::materialize_wasm_location;
    use crate::config::{content_digest_to_wasm_file, deployment::ComponentLocationToml};
    use concepts::cas::{Cas as _, InMemoryCas};

    #[tokio::test]
    async fn truncated_cache_file_is_replaced() {
        let cas = InMemoryCas::default();
        let bytes = b"\0asm wasm component bytes".to_vec();
        let digest = cas.write_blob(&bytes).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let target = content_digest_to_wasm_file(dir.path(), &digest);
        std::fs::write(&target, &bytes[..4]).unwrap();
        let mut location = ComponentLocationToml::Path("a.wasm".to_string());
        materialize_wasm_location(&mut location, Some(&digest), &cas, dir.path())
            .await
            .unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
        assert_matches::assert_matches!(location, ComponentLocationToml::Path(path) if path == target.to_string_lossy());
        // Only the blob remains, no temp file.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        command::server::{
            DeploymentRunnable, DeploymentVerified, JsRuntimeMode, PrepareDirsParams,
            RuntimeConfigAvailability, SecretConfigDigestOutput, ServerCompiledLinked,
            ServerVerified, VerifyParams, compile_activity_inline, compute_content_digest,
            config_prepass,
            config_prepass::{
                collect_outbound_http_secret_replacements, collect_uncovered_outbound_http_hosts,
                global_secret_replacements, host_allowlist_snippet,
                report_missing_outbound_http_secret_replacements,
            },
            create_engines, deployment_verify_config, fix_app_digest_permissions, prepare_dirs,
            resolve_deployment_offline, webhook_global_http_allowlist,
        },
        config::{
            config_holder::ConfigHolder,
            deployment::{
                AllowedHostToml, MethodsInput, MethodsInputStar, ReplaceIn, ScriptLocationResolved,
            },
            env_var::EnvVarConfig,
            secret_registry::SecretRegistry,
        },
    };
    use concepts::{ComponentId, FunctionFqn, prefixed_ulid::DeploymentId};
    use concepts::{
        ComponentType, ParameterType, ReturnType, StrVariant,
        component_id::{ComponentDigest, Digest},
    };
    use directories::BaseDirs;
    use rstest::rstest;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tokio::sync::watch;
    use wasm_workers::http_request_policy::GlobalHttpConfig;

    fn get_workspace_dir() -> PathBuf {
        PathBuf::from(std::env::var("CARGO_WORKSPACE_DIR").unwrap())
    }

    #[tokio::test]
    async fn cache_gc_preserves_verified_exec_program_until_deployment_is_dropped()
    -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("cache");
        let metadata = root.join("metadata");
        std::fs::create_dir_all(&metadata)?;
        let deployment_path = temp.path().join("deployment.toml");
        std::fs::write(
            &deployment_path,
            r##"
            [[activity_exec]]
            name = "script"
            content = "#!/bin/sh\necho null\n"
            ffqn = "test:cache/script.run"
        "##,
        )?;
        let (deployment, cas) = resolve_deployment_offline(&deployment_path).await?;
        let config = toml::from_str("webui.enabled = false")?;
        let server = ServerVerified::new(
            wasm_workers::engines::Engines::new(
                wasm_workers::engines::EngineConfig::on_demand_testing(),
            )?,
            config,
            Arc::new(SecretRegistry::empty()),
            JsRuntimeMode::V8,
        )
        .await?;
        let dirs = super::PreparedDirs {
            wasm_cache_max_size: 0,
            codegen_cache_dir: None,
            wasm_cache_dir: Arc::from(root.clone()),
            metadata_dir: Arc::from(metadata),
        };
        let (_sender, mut termination) = watch::channel(());
        let verified = deployment_verify_config(
            &server,
            &dirs,
            deployment,
            cas,
            VerifyParams {
                dir_params: PrepareDirsParams {
                    clean_cache: false,
                    clean_codegen_cache: false,
                },
                runtime_config_availability: RuntimeConfigAvailability::AllowUnavailable,
                suppress_type_checking_errors: false,
                suppress_linking_errors: false,
                js_runtime: JsRuntimeMode::V8,
                dev: false,
            },
            &mut termination,
        )
        .await?;
        let program = verified.activities_exec[0].program.clone();
        super::cache_gc::sweep(&root, 0)?;
        assert_eq!(std::fs::read_to_string(&program)?, "#!/bin/sh\necho null\n");
        drop(verified);
        super::cache_gc::sweep(&root, 0)?;
        assert!(!program.exists());
        server.launch.v8_executor.close();
        Ok(())
    }

    /// Registry matching the environment exposed by the integration test server.
    fn test_secret_registry() -> Arc<SecretRegistry> {
        Arc::new(
            SecretRegistry::from_test_values([(
                "MY_SECRET".to_string(),
                secrecy::SecretString::from("s3cret_value"),
            )])
            .with_public_env(["PATH".to_string()]),
        )
    }

    fn test_secret_registry_with_grants(
        grants: impl IntoIterator<Item = (String, concepts::component_id::SecretExposureDigest)>,
    ) -> Arc<SecretRegistry> {
        Arc::new(
            SecretRegistry::from_test_values([(
                "MY_SECRET".to_string(),
                secrecy::SecretString::from("s3cret_value"),
            )])
            .with_public_env(["PATH".to_string()])
            .with_exposure_grants("MY_SECRET", grants),
        )
    }

    #[test]
    fn strict_outbound_http_replacement_error_has_both_toml_entries() {
        let entry = AllowedHostToml {
            pattern: Some("api.example.com".to_string()),
            url_prefix: None,
            url_regex_suffix: None,
            methods: Some(MethodsInput::Star(MethodsInputStar::default())),
            request_url_regex: None,
            secrets: vec!["API_KEY".into()],
            replace_in: vec![ReplaceIn::Headers],
        };
        let component_name = crate::config::deployment::ConfigName::new("caller".into()).unwrap();
        let secret_registry = SecretRegistry::from_test_values([(
            "API_KEY".to_string(),
            secrecy::SecretString::from("value"),
        )]);
        let global_http_config = GlobalHttpConfig::default();

        let server_replacements = global_secret_replacements(&global_http_config);
        let mut missing = Vec::new();
        collect_outbound_http_secret_replacements(
            "activity_wasm",
            &component_name,
            &[entry],
            &server_replacements,
            &secret_registry,
            &mut missing,
        );
        let err = report_missing_outbound_http_secret_replacements(
            &missing,
            RuntimeConfigAvailability::Strict,
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains("[[outbound_http.allowed_host]]"));
        assert!(err.contains("[[activity_wasm.allowed_host]]"));
        assert!(err.contains("secrets = [\"API_KEY\"]"));
        assert!(err.contains("replace_in = [\"headers\"]"));
    }

    /// Every unregistered secret across several entries is gathered into one typed error.
    #[test]
    fn unregistered_secrets_collect_all_in_typed_error() {
        use crate::command::server::config_prepass::{
            SecretFindings, collect_server_allowed_host_secrets, report_missing_runtime_config,
        };
        let entry = |secret: &str| AllowedHostToml {
            pattern: Some("api.example.com".to_string()),
            url_prefix: None,
            url_regex_suffix: None,
            methods: Some(MethodsInput::Star(MethodsInputStar::default())),
            request_url_regex: None,
            secrets: vec![secret.into()],
            replace_in: vec![ReplaceIn::Headers],
        };
        let secret_registry = SecretRegistry::from_test_values([(
            "KNOWN".to_string(),
            secrecy::SecretString::from("v"),
        )]);
        let mut unregistered = SecretFindings::default();
        collect_server_allowed_host_secrets(
            &[entry("MISSING_B"), entry("KNOWN"), entry("MISSING_A")],
            &secret_registry,
            &mut unregistered,
        );
        let public_env =
            std::collections::BTreeSet::from(["PUBLIC_B".to_string(), "PUBLIC_A".to_string()]);
        let err = report_missing_runtime_config(
            &public_env,
            &unregistered,
            RuntimeConfigAvailability::Strict,
        )
        .unwrap_err();
        let message = err.to_string();

        assert_eq!(
            err.secrets,
            std::collections::BTreeSet::from(["MISSING_A".to_string(), "MISSING_B".to_string()])
        );
        assert_eq!(err.public_env, public_env);
        assert!(
            message.contains("PUBLIC_A = {}") && message.contains("PUBLIC_B = {}"),
            "{message}"
        );
        assert!(message.contains("`MISSING_A`, `MISSING_B`"), "{message}");
        assert!(!message.contains("KNOWN"), "{message}");
        assert!(!message.contains("--fix"), "{message}");
    }

    /// When unavailable runtime config is allowed, unregistered secrets are a warning,
    /// not a fatal error (activation re-checks strictly).
    #[test]
    fn unregistered_secrets_downgrade_to_warning_when_unavailable_allowed() {
        use crate::command::server::config_prepass::{
            SecretFindings, report_missing_runtime_config,
        };
        let mut unregistered = SecretFindings::default();
        unregistered
            .unregistered
            .insert("MISSING".to_string(), false);
        report_missing_runtime_config(
            &std::collections::BTreeSet::new(),
            &unregistered,
            RuntimeConfigAvailability::AllowUnavailable,
        )
        .expect("unavailable runtime config downgrades unregistered secrets to a warning");
    }

    /// `--fix` appends sorted public environment and secret scaffolds, marking a secret
    /// optional only when every reference to it is optional.
    #[tokio::test]
    async fn fix_app_runtime_config_scaffolds_appends_missing_sorted() {
        use crate::command::server::config_prepass::{
            SecretFindings, fix_app_runtime_config_scaffolds,
        };
        use crate::config::deployment::SecretRef;
        use std::io::Write as _;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        write!(file, "[secrets]\nEXISTING = {{}}\n").unwrap();
        let path = file.path();

        let public_env =
            std::collections::BTreeSet::from(["PUBLIC_B".to_string(), "PUBLIC_A".to_string()]);
        let optional = |name: &str| SecretRef {
            name: name.to_string(),
            optional: true,
        };
        let registry = SecretRegistry::empty();
        let mut secrets = SecretFindings::default();
        secrets.record(&optional("SECRET_B"), &registry);
        secrets.record(&optional("SECRET_A"), &registry);
        secrets.record(&"SECRET_A".into(), &registry);
        let optional_public_env = std::collections::BTreeSet::from(["PUBLIC_B".to_string()]);
        fix_app_runtime_config_scaffolds(path, &public_env, &optional_public_env, &secrets)
            .await
            .unwrap();

        let after = std::fs::read_to_string(path).unwrap();
        assert!(after.contains("EXISTING = {}"), "{after}");
        assert!(
            after.contains("PUBLIC_A = {}") && after.contains("PUBLIC_B = { optional = true }"),
            "{after}"
        );
        assert!(after.find("SECRET_A").unwrap() < after.find("SECRET_B").unwrap());
        assert!(after.contains("SECRET_A = {}"), "{after}");
        assert!(after.contains("SECRET_B = { optional = true }"), "{after}");
    }

    #[tokio::test]
    async fn fix_app_outbound_hosts_adds_only_uncovered_destinations() {
        let workspace = get_workspace_dir();
        let (deployment, _) =
            resolve_deployment_offline(&workspace.join("deployment-testing-js-local.toml"))
                .await
                .unwrap();
        let host = deployment.activities_js[1].allowed_hosts[0].clone();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "app_name = \"test\"\n").unwrap();

        config_prepass::fix_app_outbound_hosts(
            file.path(),
            &[],
            &deployment,
            &SecretRegistry::empty(),
            RuntimeConfigAvailability::AllowUnavailable,
        )
        .await
        .unwrap();
        let fixed = std::fs::read_to_string(file.path()).unwrap();
        assert_eq!(fixed.matches("[[outbound_http.allowed_host]]").count(), 1);
        assert!(fixed.contains("pattern = \"api.ipify.org\""));

        config_prepass::fix_app_outbound_hosts(
            file.path(),
            &[host],
            &deployment,
            &SecretRegistry::empty(),
            RuntimeConfigAvailability::AllowUnavailable,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), fixed);
    }

    #[tokio::test]
    async fn fix_app_outbound_hosts_preserves_url_prefix_and_environment() {
        let workspace = get_workspace_dir();
        let (mut deployment, _) =
            resolve_deployment_offline(&workspace.join("deployment-testing-js-local.toml"))
                .await
                .unwrap();
        let host: AllowedHostToml = toml::from_str(
            r#"
            url_prefix = "${OBELISK_TEST_FIX_LLM_URL:-https://llm.example/api}"
            methods = ["GET"]
            url_regex_suffix = "/v1/models$"
        "#,
        )
        .unwrap();
        deployment.activities_js[1].allowed_hosts = vec![host.clone()];
        let registry =
            SecretRegistry::empty_with_public_env(["OBELISK_TEST_FIX_LLM_URL".to_string()]);
        let mut required = std::collections::BTreeSet::new();
        config_prepass::collect_deployment_required_public_env(&deployment, &mut required);
        assert!(!required.contains("OBELISK_TEST_FIX_LLM_URL"));
        let mut undeclared = std::collections::BTreeSet::new();
        config_prepass::collect_deployment_unregistered_public_env(
            &deployment,
            &SecretRegistry::empty(),
            &mut undeclared,
        );
        assert!(undeclared.contains("OBELISK_TEST_FIX_LLM_URL"));
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "app_name = 'test'\n").unwrap();
        config_prepass::fix_app_outbound_hosts(
            file.path(),
            &[],
            &deployment,
            &registry,
            RuntimeConfigAvailability::AllowUnavailable,
        )
        .await
        .unwrap();
        let fixed = std::fs::read_to_string(file.path()).unwrap();
        let app: crate::config::app::AppConfigToml = toml::from_str(&fixed).unwrap();
        let entry = &app.outbound_http.allowed_hosts[0];
        assert_eq!(entry.url_prefix, host.url_prefix);
        assert_eq!(entry.url_regex_suffix, host.url_regex_suffix);
        assert!(entry.pattern.is_none());
        config_prepass::fix_app_outbound_hosts(
            file.path(),
            &app.outbound_http.allowed_hosts,
            &deployment,
            &registry,
            RuntimeConfigAvailability::AllowUnavailable,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), fixed);
    }

    /// Missing replacements from several components are gathered into one report,
    /// so the operator can add every allowlist entry to app.toml in a single edit.
    #[test]
    fn strict_outbound_http_replacement_error_collects_all_components() {
        let entry = |secret: &str| AllowedHostToml {
            pattern: Some("api.example.com".to_string()),
            url_prefix: None,
            url_regex_suffix: None,
            methods: Some(MethodsInput::Star(MethodsInputStar::default())),
            request_url_regex: None,
            secrets: vec![secret.into()],
            replace_in: vec![ReplaceIn::Headers],
        };
        let activity_name = crate::config::deployment::ConfigName::new("caller".into()).unwrap();
        let webhook_name = crate::config::deployment::ConfigName::new("hook".into()).unwrap();
        let secret_registry = SecretRegistry::from_test_values([
            (
                "API_KEY".to_string(),
                secrecy::SecretString::from("value-a"),
            ),
            (
                "OTHER_KEY".to_string(),
                secrecy::SecretString::from("value-b"),
            ),
        ]);
        let global_http_config = GlobalHttpConfig::default();
        let server_replacements = global_secret_replacements(&global_http_config);

        let mut missing = Vec::new();
        collect_outbound_http_secret_replacements(
            "activity_wasm",
            &activity_name,
            &[entry("API_KEY")],
            &server_replacements,
            &secret_registry,
            &mut missing,
        );
        collect_outbound_http_secret_replacements(
            "webhook_endpoint_js",
            &webhook_name,
            &[entry("OTHER_KEY")],
            &server_replacements,
            &secret_registry,
            &mut missing,
        );
        assert_eq!(missing.len(), 2);

        let err = report_missing_outbound_http_secret_replacements(
            &missing,
            RuntimeConfigAvailability::Strict,
        )
        .unwrap_err()
        .to_string();

        // A single report names both offending components and both secrets.
        assert!(
            err.contains("`caller`"),
            "missing activity component: {err}"
        );
        assert!(err.contains("`hook`"), "missing webhook component: {err}");
        assert!(err.contains("secrets = [\"API_KEY\"]"));
        assert!(err.contains("secrets = [\"OTHER_KEY\"]"));
    }

    /// A deployment destination the operator global allowlist covers is not flagged,
    /// while an uncovered one is collected with a destination-only server snippet.
    #[test]
    fn uncovered_outbound_http_host_collected_covered_skipped() {
        let host = |pattern: &str| AllowedHostToml {
            pattern: Some(pattern.to_string()),
            url_prefix: None,
            url_regex_suffix: None,
            methods: Some(MethodsInput::List(vec!["GET".to_string()])),
            request_url_regex: None,
            secrets: Vec::new(),
            replace_in: Vec::new(),
        };
        let registry =
            SecretRegistry::from_test_values(Vec::<(String, secrecy::SecretString)>::new());
        let global = GlobalHttpConfig::from(
            crate::config::deployment::resolve_allowed_hosts(
                vec![host("obeli.sk")],
                false,
                &registry,
            )
            .unwrap()
            .0,
        );
        let name = crate::config::deployment::ConfigName::new("caller".into()).unwrap();

        let mut uncovered = Vec::new();
        collect_uncovered_outbound_http_hosts(
            "activity_wasm",
            &name,
            &[host("obeli.sk"), host("example.com")],
            &global,
            &registry,
            false,
            &mut uncovered,
        );

        assert_eq!(uncovered.len(), 1, "only the uncovered host is collected");
        assert_eq!(uncovered[0].entry.pattern.as_deref(), Some("example.com"));
        assert!(
            crate::command::server::config_prepass::report_uncovered_outbound_http_hosts(
                &uncovered,
                RuntimeConfigAvailability::Strict,
            )
            .is_err()
        );
        assert!(
            crate::command::server::config_prepass::report_uncovered_outbound_http_hosts(
                &uncovered,
                RuntimeConfigAvailability::AllowUnavailable,
            )
            .is_ok()
        );

        let snippet = host_allowlist_snippet("outbound_http", &uncovered[0].entry);
        assert!(snippet.contains("[[outbound_http.allowed_host]]"));
        assert!(snippet.contains("pattern = \"example.com\""));
        assert!(snippet.contains("methods = [\"GET\"]"));
        assert!(!snippet.contains("secrets"), "snippet: {snippet}");
        assert!(!snippet.contains("replace_in"), "snippet: {snippet}");
        let mut app_host = host("obeli.sk");
        app_host.request_url_regex = Some("^GET https://obeli\\.sk/app/".to_string());
        let mut deployment_host = host("obeli.sk");
        deployment_host.request_url_regex = Some("^GET https://obeli\\.sk/deployment/".to_string());
        let app_with_regex = GlobalHttpConfig::from(
            crate::config::deployment::resolve_allowed_hosts(vec![app_host], false, &registry)
                .unwrap()
                .0,
        );
        let mut uncovered = Vec::new();
        collect_uncovered_outbound_http_hosts(
            "activity_wasm",
            &name,
            &[deployment_host],
            &app_with_regex,
            &registry,
            false,
            &mut uncovered,
        );
        assert!(
            uncovered.is_empty(),
            "URL regexes are applied independently"
        );
    }

    /// A self-authorizing webhook (the operator-owned web UI) is bounded by its own
    /// component allowlist, so an empty operator allowlist does not deny its egress;
    /// every other webhook stays bound by the operator allowlist.
    #[test]
    fn self_authorizing_webhook_uses_own_allowlist() {
        use wasm_workers::http_request_policy::{AllowedHostConfig, HostPattern, MethodsPattern};
        let target = AllowedHostConfig {
            pattern: HostPattern::parse_with_methods(
                "http://127.0.0.1:5005",
                MethodsPattern::AllMethods,
            )
            .unwrap(),
            request_url_regex: None,
            secret_names: Vec::new(),
            replace_in: hashbrown::HashSet::new(),
        };
        let allowed: Arc<[AllowedHostConfig]> = Arc::from(vec![target]);
        // Empty operator allowlist denies every destination on its own.
        let operator = GlobalHttpConfig::default();

        let self_auth = webhook_global_http_allowlist(true, &allowed, &operator);
        assert_eq!(
            self_auth.entries().len(),
            1,
            "self-authorized from own allowlist"
        );

        let bound = webhook_global_http_allowlist(false, &allowed, &operator);
        assert!(
            bound.entries().is_empty(),
            "other webhooks keep the operator allowlist"
        );
    }

    #[test]
    fn wit_includes_obelisk_extension_packages() {
        let component_id = ComponentId::new(
            ComponentType::ActivityStub,
            StrVariant::Static("test_stub"),
            ComponentDigest(Digest([0u8; 32])),
        )
        .unwrap();
        let ffqn = FunctionFqn::new_static("ns:pkg/ifc", "my-fn");
        let params = vec![ParameterType {
            name: StrVariant::Static("id"),
            type_wrapper: val_json::type_wrapper::TypeWrapper::U64,
            wit_type: StrVariant::Static("u64"),
        }];

        let ret_type = {
            let tw = val_json::type_wrapper::parse_wit_type("result<string, string>").unwrap();
            let ReturnType::Extendable(rt) =
                ReturnType::detect(tw, StrVariant::Static("result<string, string>"))
            else {
                unreachable!()
            };
            rt
        };

        let config = compile_activity_inline(component_id, &ffqn, &params, &ret_type, None)
            .expect("compile must succeed");

        // The synthesized WIT must re-parse: the world lives in a dedicated `root:component`
        // package so the extension packages do not form a package dependency cycle.
        let group =
            wit_parser::UnresolvedPackageGroup::parse(std::path::PathBuf::new(), &config.wit)
                .expect("synthesized WIT must parse");
        wit_parser::Resolve::new()
            .push_group(group)
            .expect("synthesized WIT must not contain a package dependency cycle");

        // The rebuilt WIT includes extension packages absent from the raw synthesized string.
        insta::assert_snapshot!(config.wit);
    }

    #[rstest]
    #[tokio::test]
    async fn server_verify(
        #[values(None, Some("server-testing-wasm-postgres.toml"))] server_toml: Option<
            &'static str,
        >,
        #[values(
            "deployment-testing-wasm-local.toml",
            "deployment-testing-wasm-oci.toml"
        )]
        deployment_toml: &'static str,
    ) -> Result<(), anyhow::Error> {
        test_utils::set_up();

        let workspace = get_workspace_dir();
        let project_dirs = crate::project_dirs();
        let base_dirs = BaseDirs::new();
        let config_holder = ConfigHolder::new(
            project_dirs,
            base_dirs,
            server_toml.map(|f| workspace.join(f)),
        )?
        .with_app_source(Some(workspace.join("app-testing-wasm.toml")))?;
        let mut config = config_holder.load_config()?;
        let app = config_holder.load_app_config()?;
        config.secrets = app.secrets;
        config.public_env = app.public_env;
        config.allowed_exec_activities = app.allowed_exec_activities;
        config.public_http_servers = app.public_http_servers;
        config.outbound_http = app.outbound_http;

        let fixture = crate::command::test_support::target_aware_deployment_fixture(
            &workspace,
            deployment_toml,
        )
        .await?;
        let (deployment, cas) = resolve_deployment_offline(fixture.path()).await?;

        let prepared_dirs = prepare_dirs(
            &config,
            &PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            &config_holder.path_prefixes,
            &SecretRegistry::empty(),
        )
        .await?;

        let (_termination_sender, mut termination_watcher) = watch::channel(());
        let engines = create_engines(&config, &prepared_dirs)?;
        let server_verified = Box::pin(ServerVerified::new(
            engines,
            config,
            test_secret_registry(),
            JsRuntimeMode::BoaWasm,
        ))
        .await?;
        let params = VerifyParams {
            dir_params: PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            runtime_config_availability: RuntimeConfigAvailability::Strict,
            suppress_type_checking_errors: false,
            suppress_linking_errors: false,
            js_runtime: JsRuntimeMode::BoaWasm,
            dev: false,
        };
        let webui_enabled = None;

        // Materialize deployment-owned WASM from the ephemeral CAS before compiling.
        let deployment =
            DeploymentRunnable::resolve(deployment, cas.as_ref(), &prepared_dirs.wasm_cache_dir)
                .await?;
        let deployment_verified = Box::pin(DeploymentVerified::fetch_and_verify_all(
            deployment,
            server_verified.http_servers,
            &server_verified.closed_http_servers,
            prepared_dirs.wasm_cache_dir.clone(),
            prepared_dirs.metadata_dir.clone(),
            params.runtime_config_availability,
            params.js_runtime,
            server_verified.component_cells,
            server_verified.fuel,
            &mut termination_watcher,
            server_verified.database_subscription_interruption,
            server_verified.workflows_max_events_per_run,
            server_verified.workflows_response_refresh_interval,
            webui_enabled,
            server_verified.secret_registry,
            server_verified.global_http_config,
        ))
        .await?;

        let _compiled_and_linked = ServerCompiledLinked::new(
            DeploymentId::generate(),
            deployment_verified,
            server_verified.launch,
            &mut termination_watcher,
            params.suppress_type_checking_errors,
            params.suppress_linking_errors,
        )
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn deployment_verify_allows_missing_exec_approvals_only_when_unavailable_allowed()
    -> Result<(), anyhow::Error> {
        test_utils::set_up();

        let server_toml_empty = tempfile::NamedTempFile::new().unwrap();
        let server_toml_empty_path = server_toml_empty.path();

        let workspace = get_workspace_dir();
        let config_holder = ConfigHolder::new(
            crate::project_dirs(),
            BaseDirs::new(),
            Some(server_toml_empty_path.to_path_buf()),
        )?;
        let config = config_holder.load_config()?;
        assert!(config.allowed_exec_activities.is_empty());
        let (mut deployment, cas) =
            resolve_deployment_offline(&workspace.join("deployment-testing-exec.toml")).await?;
        let prepared_dirs = prepare_dirs(
            &config,
            &PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            &config_holder.path_prefixes,
            &SecretRegistry::empty(),
        )
        .await?;
        let engines = create_engines(&config, &prepared_dirs)?;
        let server_verified = Box::pin(ServerVerified::new(
            engines,
            config,
            test_secret_registry(),
            JsRuntimeMode::BoaWasm,
        ))
        .await?;
        let (_termination_sender, mut termination_watcher) = watch::channel(());

        let err = deployment_verify_config(
            &server_verified,
            &prepared_dirs,
            deployment.clone(),
            cas.clone(),
            VerifyParams {
                dir_params: PrepareDirsParams {
                    clean_cache: false,
                    clean_codegen_cache: false,
                },
                runtime_config_availability: RuntimeConfigAvailability::Strict,
                suppress_type_checking_errors: false,
                suppress_linking_errors: false,
                js_runtime: JsRuntimeMode::BoaWasm,
                dev: false,
            },
            &mut termination_watcher,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("not authorized"));
        assert!(err.to_string().contains("exec-stream"));
        // The error must contain a pasteable allowlist block.
        assert!(err.to_string().contains("[allowed_exec_activities]\n"));
        assert!(err.to_string().contains("\"sha256:"));

        deployment.activities_exec[0]
            .env_vars
            .push(EnvVarConfig::Key(
                "OBELISK_TEST_PENDING_PUBLIC_ENV".to_string(),
            ));
        let verified = deployment_verify_config(
            &server_verified,
            &prepared_dirs,
            deployment,
            cas,
            VerifyParams {
                dir_params: PrepareDirsParams {
                    clean_cache: false,
                    clean_codegen_cache: false,
                },
                runtime_config_availability: RuntimeConfigAvailability::AllowUnavailable,
                suppress_type_checking_errors: false,
                suppress_linking_errors: false,
                js_runtime: JsRuntimeMode::BoaWasm,
                dev: false,
            },
            &mut termination_watcher,
        )
        .await?;
        assert_eq!(
            verified.runtime_config_availability,
            RuntimeConfigAvailability::AllowUnavailable
        );
        Ok(())
    }

    #[tokio::test]
    async fn fix_app_digest_permissions_preserve_authorizations() -> Result<(), anyhow::Error> {
        let dir = tempfile::tempdir()?;
        let server_config_path = dir.path().join("server.toml");
        let old = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
        let new: concepts::component_id::SecretExposureDigest =
            "sha256:1111111111111111111111111111111111111111111111111111111111111111".parse()?;
        let server_toml = format!(
            "app_name = 'test-app'\n[allowed_exec_activities]\nworker = \"{old}\"\n[secrets]\nTOKEN = {{ exposed_to = {{ worker = \"{old}\" }} }}\n"
        );
        tokio::fs::write(&server_config_path, server_toml).await?;
        fix_app_digest_permissions(
            &server_config_path,
            &[SecretConfigDigestOutput {
                component_name: "worker".to_owned(),
                component_kind: "activity_exec",
                secret_exposure_digest: new.clone(),
                exposed_secrets: vec!["TOKEN".to_owned()],
            }],
            true,
            true,
        )
        .await?;
        let fixed = tokio::fs::read_to_string(&server_config_path).await?;
        let config = toml::from_str::<crate::config::app::AppConfigToml>(&fixed)?;
        assert_eq!(config.allowed_exec_activities["worker"].iter().count(), 2);
        assert!(config.allowed_exec_activities["worker"].contains(&new));
        assert!(config.secrets["TOKEN"].exposed_to()["worker"].contains(&new));
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn new_cron_tracker_waits_for_first_occurrence(
        #[values(db_tests::Database::Sqlite, db_tests::Database::Postgres)]
        database: db_tests::Database,
    ) {
        use concepts::storage::{DbPoolCloseable as _, PendingState, PendingStatePendingAt};
        use wasm_workers::cron::cron_worker::{CronOrOnce, CronOverlap};
        let (_guard, db_pool, close) = database.set_up().await;
        let cron_config = super::ScheduleWorkerConfig {
            component_id: ComponentId::new(
                ComponentType::Cron,
                StrVariant::Static("yearly"),
                ComponentDigest(Digest([1; 32])),
            )
            .unwrap(),
            target_ffqn: FunctionFqn::new_static("test:pkg/ifc", "do-work"),
            target_component_id: ComponentId::dummy_activity(),
            params: concepts::Params::empty(),
            cron_schedule: CronOrOnce::Cron(Box::new("@yearly".parse().unwrap())),
            overlap: CronOverlap::default(),
        };
        let before = jiff::Timestamp::now();
        super::register_crons(
            &db_pool,
            DeploymentId::generate(),
            u64::MAX,
            std::iter::once(&cron_config),
        )
        .await
        .unwrap();
        let conn = db_pool.connection().await.unwrap();
        let record = conn
            .get_cron(&cron_config.component_id.component_digest)
            .await
            .unwrap();
        let tracker = conn
            .get_pending_state(&record.tracking_execution_id.unwrap())
            .await
            .unwrap();
        let expected = cron_config
            .cron_schedule
            .next_occurrence(before)
            .unwrap()
            .unwrap();
        assert!(
            matches!(tracker.pending_state, PendingState::PendingAt(PendingStatePendingAt { scheduled_at, .. }) if scheduled_at == expected),
            "{:?}",
            tracker.pending_state
        );
        drop(conn);
        close.close().await;
    }

    #[tokio::test]
    async fn deployment_verify_exec_allowlist_should_check_content_digests()
    -> Result<(), anyhow::Error> {
        test_utils::set_up();

        let workspace = get_workspace_dir();
        let config_holder = ConfigHolder::new(
            crate::project_dirs(),
            BaseDirs::new(),
            Some(workspace.join("server-testing-exec.toml")),
        )?
        .with_app_source(Some(workspace.join("app-testing-exec.toml")))?;
        let mut config = config_holder.load_config()?;
        let app = config_holder.load_app_config()?;
        config.public_env = app.public_env;
        config.allowed_exec_activities = app.allowed_exec_activities;
        config.public_http_servers = app.public_http_servers;
        let (deployment, cas) =
            resolve_deployment_offline(&workspace.join("deployment-testing-exec.toml")).await?;
        let digests = deployment
            .activities_exec
            .iter()
            .map(|activity| match &activity.location {
                ScriptLocationResolved::Content { content, .. } => {
                    crate::config::deployment::exec_secret_exposure_digest(
                        &compute_content_digest(content.as_bytes()),
                        &crate::config::deployment::secret_names(&activity.exposed_secrets),
                    )
                    .unwrap()
                }
                ScriptLocationResolved::Oci { .. } => {
                    unreachable!("fixture uses only inline/local scripts")
                }
                ScriptLocationResolved::Graph { .. } => {
                    unreachable!("exec scripts cannot be module graphs")
                }
            })
            .collect::<Vec<_>>();
        let prepared_dirs = prepare_dirs(
            &config,
            &PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            &config_holder.path_prefixes,
            &SecretRegistry::empty(),
        )
        .await?;
        let engines = create_engines(&config, &prepared_dirs)?;
        let (_termination_sender, mut termination_watcher) = watch::channel(());
        let verify_params = VerifyParams {
            dir_params: PrepareDirsParams {
                clean_cache: false,
                clean_codegen_cache: false,
            },
            runtime_config_availability: RuntimeConfigAvailability::Strict,
            suppress_type_checking_errors: false,
            suppress_linking_errors: false,
            js_runtime: JsRuntimeMode::BoaWasm,
            dev: false,
        };

        // An allowlist missing the first digest must reject the deployment,
        // printing the missing digest so it can be copy-pasted after review.
        config.allowed_exec_activities = deployment
            .activities_exec
            .iter()
            .skip(1)
            .zip(digests.iter().skip(1))
            .map(|(activity, digest)| {
                (
                    activity.name.to_string(),
                    crate::config::secret_registry::SecretExposureDigests::new(vec![
                        digest.clone(),
                    ]),
                )
            })
            .collect();
        let server_verified = Box::pin(ServerVerified::new(
            engines.clone(),
            config.clone(),
            test_secret_registry(),
            JsRuntimeMode::BoaWasm,
        ))
        .await?;
        let err = deployment_verify_config(
            &server_verified,
            &prepared_dirs,
            deployment.clone(),
            cas.clone(),
            verify_params.clone(),
            &mut termination_watcher,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("allowed_exec_activities"));
        assert!(err.to_string().contains(&digests[0].to_string()));
        assert!(
            err.to_string()
                .contains(deployment.activities_exec[0].name.as_str())
        );

        // The full allowlist must pass strict verification.
        config.allowed_exec_activities = deployment
            .activities_exec
            .iter()
            .zip(&digests)
            .map(|(activity, digest)| {
                (
                    activity.name.to_string(),
                    crate::config::secret_registry::SecretExposureDigests::new(vec![
                        digest.clone(),
                    ]),
                )
            })
            .collect();
        let grants = deployment
            .activities_exec
            .iter()
            .zip(&digests)
            .map(|(activity, digest)| (activity.name.to_string(), digest.clone()))
            .collect::<Vec<_>>();
        let mut stale_config = config.clone();
        stale_config.allowed_exec_activities.insert(
            deployment.activities_exec[0].name.to_string(),
            crate::config::secret_registry::SecretExposureDigests::new(vec![digests[1].clone()]),
        );
        let generated = Box::pin(super::generate_secret_config_digests_with_server_config(
            &workspace.join("deployment-testing-exec.toml"),
            None,
            test_secret_registry(),
            &config_holder,
            stale_config,
            JsRuntimeMode::BoaWasm,
        ))
        .await?;
        assert_eq!(generated[0].secret_exposure_digest, digests[0]);
        let server_verified = Box::pin(ServerVerified::new(
            engines,
            config,
            test_secret_registry_with_grants(grants),
            JsRuntimeMode::BoaWasm,
        ))
        .await?;
        deployment_verify_config(
            &server_verified,
            &prepared_dirs,
            deployment.clone(),
            cas.clone(),
            verify_params.clone(),
            &mut termination_watcher,
        )
        .await?;
        let mut changed_deployment = deployment;
        let changed_activity = &mut changed_deployment.activities_exec[0];
        let ScriptLocationResolved::Content { content, .. } = &mut changed_activity.location else {
            unreachable!("fixture uses an inline script")
        };
        content.push_str("\necho changed >&2\n");
        let content_digest = compute_content_digest(content.as_bytes());
        let changed_digest = crate::config::deployment::exec_secret_exposure_digest(
            &content_digest,
            &crate::config::deployment::secret_names(&changed_activity.exposed_secrets),
        )?;
        changed_activity.content_digest = Some(content_digest);
        for availability in [
            RuntimeConfigAvailability::Strict,
            RuntimeConfigAvailability::AllowMissingValues,
        ] {
            let err = deployment_verify_config(
                &server_verified,
                &prepared_dirs,
                changed_deployment.clone(),
                cas.clone(),
                VerifyParams {
                    runtime_config_availability: availability,
                    ..verify_params.clone()
                },
                &mut termination_watcher,
            )
            .await
            .expect_err("a changed script must not retain its old exec approval");
            let message = err.to_string();
            assert!(message.contains("allowed_exec_activities"), "{message}");
            assert!(message.contains(&changed_digest.to_string()), "{message}");
        }
        Ok(())
    }

    mod submit_package {
        use crate::command::server::{
            SuppliedFile, compute_content_digest, validate_submit_package,
        };
        use crate::config::deployment::{DeploymentFileRef, ManifestFieldRef};
        use crate::config::server::MAX_DEPLOYMENT_FILE_BYTES;
        use concepts::ContentDigest;
        use hashbrown::HashSet;

        fn file_ref(path: &str, content: &[u8]) -> (DeploymentFileRef, ContentDigest) {
            let digest = compute_content_digest(content);
            (
                DeploymentFileRef {
                    path: path.to_string(),
                    digest: digest.clone(),
                    field: ManifestFieldRef {
                        section: "activity_wasm".to_string(),
                        component_name: Some("c".to_string()),
                        field_path: "activity_wasm[name=c].location".to_string(),
                    },
                },
                digest,
            )
        }

        #[test]
        fn attached_blob_is_scheduled_for_write() {
            let (expected, _digest) = file_ref("a.wasm", b"\0asm-bytes");
            let supplied = vec![SuppliedFile {
                path: "a.wasm".to_string(),
                supplied_digest: None,
                content: b"\0asm-bytes".to_vec(),
            }];
            let to_write = validate_submit_package(
                &[expected],
                supplied,
                &HashSet::new(),
                MAX_DEPLOYMENT_FILE_BYTES,
            )
            .expect("complete package");
            assert_eq!(to_write.len(), 1);
            assert_eq!(to_write[0].path, "a.wasm");
        }

        #[test]
        fn cas_hit_needs_no_attached_blob_and_no_write() {
            let (expected, digest) = file_ref("a.wasm", b"\0asm-bytes");
            let cas_present = HashSet::from_iter([digest]);
            let to_write = validate_submit_package(
                &[expected],
                Vec::new(),
                &cas_present,
                MAX_DEPLOYMENT_FILE_BYTES,
            )
            .expect("CAS hit is complete");
            assert!(to_write.is_empty());
        }

        #[test]
        fn missing_blob_reports_field_context() {
            let (expected, digest) = file_ref("a.wasm", b"\0asm-bytes");
            let err = validate_submit_package(
                &[expected],
                Vec::new(),
                &HashSet::new(),
                MAX_DEPLOYMENT_FILE_BYTES,
            )
            .expect_err("missing blob");
            assert_eq!(err.missing_files.len(), 1);
            assert_eq!(err.missing_files[0].section, "activity_wasm");
            assert_eq!(
                err.missing_files[0].digest.as_deref(),
                Some(digest.to_string().as_str())
            );
        }

        #[test]
        fn unexpected_blob_is_rejected() {
            let (expected, _digest) = file_ref("a.wasm", b"\0asm-bytes");
            let supplied = vec![SuppliedFile {
                path: "stray.wasm".to_string(),
                supplied_digest: None,
                content: b"unexpected".to_vec(),
            }];
            // The expected file is missing too, but the unexpected blob is still reported.
            let err = validate_submit_package(
                &[expected],
                supplied,
                &HashSet::new(),
                MAX_DEPLOYMENT_FILE_BYTES,
            )
            .expect_err("unexpected blob");
            assert_eq!(err.unexpected_files.len(), 1);
            assert_eq!(err.unexpected_files[0].path.as_deref(), Some("stray.wasm"));
        }

        #[test]
        fn digest_mismatch_is_rejected() {
            let (expected, _digest) = file_ref("a.wasm", b"\0asm-bytes");
            let supplied = vec![SuppliedFile {
                path: "a.wasm".to_string(),
                supplied_digest: Some(
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                        .to_string(),
                ),
                content: b"\0asm-bytes".to_vec(),
            }];
            let err = validate_submit_package(
                &[expected],
                supplied,
                &HashSet::new(),
                MAX_DEPLOYMENT_FILE_BYTES,
            )
            .expect_err("digest mismatch");
            assert_eq!(err.digest_mismatches.len(), 1);
            assert_eq!(
                err.digest_mismatches[0].actual_digest,
                compute_content_digest(b"\0asm-bytes").to_string()
            );
        }

        #[test]
        fn oversized_blob_is_rejected() {
            let (expected, _digest) = file_ref("a.wasm", b"\0asm-bytes");
            let supplied = vec![SuppliedFile {
                path: "a.wasm".to_string(),
                supplied_digest: None,
                content: b"\0asm-bytes".to_vec(),
            }];
            let err = validate_submit_package(&[expected], supplied, &HashSet::new(), 1)
                .expect_err("oversized blob");
            assert_eq!(err.oversized_files.len(), 1);
        }
    }

    #[tokio::test]
    async fn missing_runtime_values_are_recorded_as_structured_startup_failure() {
        use crate::config::secret_registry::MissingRuntimeValues;
        use concepts::storage::{DbPool as _, SystemEventFilter};
        use db_sqlite::sqlite_dao::{SqliteConfig, SqlitePool};

        let dir = tempfile::tempdir().unwrap();
        let db_pool = SqlitePool::new(dir.path().join("obelisk.sqlite"), SqliteConfig::default())
            .await
            .unwrap();
        let missing = MissingRuntimeValues {
            secrets: ["API_KEY".to_string()].into(),
            public_env: ["REGION".to_string()].into(),
        };
        let result: anyhow::Result<()> = Err(missing.into());
        super::record_startup_failed(&db_pool, "runtime_values", None, result)
            .await
            .unwrap_err();
        let events = db_pool
            .admin_conn()
            .await
            .unwrap()
            .list_system_events(SystemEventFilter {
                code: Some("server.startup.failed".to_string()),
                limit: 10,
                ..SystemEventFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        let details = &events[0].details;
        assert_eq!(details["stage"], "runtime_values");
        assert_eq!(details["missing_secrets"], serde_json::json!(["API_KEY"]));
        assert_eq!(details["missing_env"], serde_json::json!(["REGION"]));
        concepts::storage::DbPoolCloseable::close(&db_pool).await;
    }
}

use crate::{polling, postgres_dao::ddl::ADMIN_DB_NAME};
use async_trait::async_trait;
use concepts::{
    ComponentId, ComponentRetryConfig, ComponentType, ContentDigest, ExecutionFailureKind,
    ExecutionId, FunctionFqn, JoinSetId, StrVariant, SupportedFunctionReturnValue,
    cas::{Cas, CasError},
    component_id::{ComponentDigest, Digest},
    prefixed_ulid::{
        DelayId, DeploymentId, ExecutionIdDerived, ExecutionIdTopLevel, ExecutorId, NodeRunId,
        RunId,
    },
    storage::{
        AppendBatchResponse, AppendDelayResponseOutcome, AppendEventsToExecution, AppendRequest,
        AppendResponse, AppendResponseToExecution, BacktraceFilter, BacktraceInfo,
        CAS_GC_BATCH_SIZE_BYTES, CancelOutcome, CasGc, CasGcResult, CleanupResult,
        ComponentFileRole, ComponentMetadataRecord, ComponentUpgradeOutcome,
        ComponentUpgradeReason, CreateRequest, Created, CronAdvanceRequest, CronRecord,
        DUMMY_CREATED, DUMMY_HISTORY_EVENT, DbAdmin, DbConnection, DbErrorGeneric, DbErrorRead,
        DbErrorReadWithTimeout, DbErrorStubResponse, DbErrorWrite, DbErrorWriteNonRetriable,
        DbExecutor, DbExternalApi, DbPool, DbPoolCloseable, DeleteDeploymentResult,
        DeleteExecutionTreeResult, DeploymentComponentDetail, DeploymentComponentFileDetail,
        DeploymentComponentFileRecord, DeploymentComponentRecord, DeploymentExecutionCounts,
        DeploymentFileRecord, DeploymentRecord, DeploymentRetentionCursor, DeploymentState,
        DeploymentStatus, EnqueueOutcome, ExecutionEvent, ExecutionGcResult,
        ExecutionListCreatedAtCursor, ExecutionListPagination, ExecutionRequest,
        ExecutionRetentionCursor, ExecutionWithState, ExecutionWithStateRequestsResponses,
        ExpiredDelay, ExpiredLock, ExpiredTimer, HISTORY_EVENT_TYPE_JOIN_NEXT, HistoryEvent,
        JoinSetRequest, JoinSetResponse, JoinSetResponseEvent, JoinSetResponseEventOuter,
        LIFECYCLE_ACTIVE, LIFECYCLE_CANCELLING, LIFECYCLE_PAUSED, Lifecycle,
        ListExecutionEventsResponse, ListExecutionsFilter, ListLogsResponse, ListResponsesResponse,
        LockPendingResponse, Locked, LockedBy, LockedExecution, LogCursor, LogEntry, LogEntryRow,
        LogFilter, LogInfoAppendRow, LogLevel, LogStreamType, Pagination, PendingState,
        PendingStateBlockedByJoinSet, PendingStateFinishedError, PendingStateFinishedResultKind,
        PendingStateMerged, RESULT_KIND_JSON_ERROR, RESULT_KIND_JSON_OK, ResponseCursor,
        ResponseSubscriptionEnd, ResponseWithCursor, RetentionPolicy, STATE_BLOCKED_BY_JOIN_SET,
        STATE_FINISHED, STATE_LOCKED, STATE_PENDING_AT, SourceMapping, StorageStatus,
        SubscribeToResponsesError, SystemEvent, SystemEventFilter, SystemEventLevel,
        SystemEventRetentionResult, TimeoutOutcome, Unlocked, Version, VersionType, WasmBacktrace,
        deployment_cursor_fallback_updated_at,
    },
};
use db_common::{
    AppendNotifier, CombinedState, CombinedStateDTO, NotifierExecutionFinished, NotifierPendingAt,
    PendingFfqnSubscribersHolder, state_filter_to_sql, state_filters_now,
};
use deadpool_postgres::{Client, ManagerConfig, Pool, RecyclingMethod};
use hashbrown::{HashMap, HashSet};
use jiff::Timestamp;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, pem::PemObject as _};
use rustls_platform_verifier::BuilderVerifierExt as _;
use secrecy::{ExposeSecret as _, SecretString};
use sha2::{Digest as _, Sha256};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    pin::Pin,
    str::FromStr as _,
    sync::Arc,
    time::Duration,
};
use std::{fmt::Write as _, panic::Location};
use strum::IntoEnumIterator as _;
use tokio::sync::{mpsc, oneshot};
use tokio_postgres::{
    NoTls, Row, Transaction,
    row::RowIndex,
    types::{FromSql, Json, ToSql},
};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::{Level, debug, error, info, instrument, trace, warn};
use tracing_error::SpanTrace;

#[track_caller]
fn get<'a, T: FromSql<'a>, I: RowIndex + std::fmt::Display + Copy>(
    row: &'a Row,
    name: I,
) -> Result<T, DbErrorGeneric> {
    match row.try_get(name) {
        Ok(ok) => Ok(ok),
        Err(err) => {
            // no map_err, cannot attach `track_caller`
            Err(consistency_db_err(format!(
                "Failed to retrieve column '{name}': {err:?}"
            )))
        }
    }
}

mod ddl {
    pub const ADMIN_DB_NAME: &str = "postgres";
}

mod embedded {
    refinery::embed_migrations!("migrations");
}

const JOIN_SET_RESPONSE_LOCK_NAMESPACE: i32 = 0x4f42_4c52; // "OBLR"

/// Matches `t_state` rows of the active cron tracker; retention and deletion must keep them.
// backcompat: the `NOT EXISTS` branch keeps unadopted 0.42 and older trackers, the only cron history until `register_cron` adopts them.
const CRON_TRACKER_PREDICATE: &str = "t_state.component_type = 'cron' AND (EXISTS (SELECT 1 FROM t_cron c WHERE c.tracking_execution_id = t_state.execution_id) OR NOT EXISTS (SELECT 1 FROM t_cron c WHERE c.cron_digest = t_state.component_id_input_digest))";

/// Excludes `t_state` rows of current cron trackers. A current tracker belongs to its cron, not to the deployment
/// that created or last locked it: deleting the last deployment containing the cron deletes the tracker together
/// with the `t_cron` row, see `delete_deployment_tx`.
const NOT_CURRENT_CRON_TRACKER: &str = "NOT (t_state.component_type = 'cron' AND EXISTS (SELECT 1 FROM t_cron c WHERE c.tracking_execution_id = t_state.execution_id))";

/// How an execution tree is being deleted, see `cron_tracker_blocks_deletion_tx`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeletionForm {
    /// `DbConnection::delete_execution_tree` of a single execution.
    Explicit,
    /// Execution retention, deployment deletion and deployment retention.
    Bulk,
}

#[derive(Debug, Clone, Copy)]
enum CancellationFfqnCheck {
    Required,
    Skipped,
}

#[derive(Debug, Clone)]
pub struct PostgresConfig {
    pub host: String,
    pub user: String,
    pub password: SecretString,
    pub db_name: String,
    pub tls: PostgresTls,
}

#[derive(Clone, Debug, Default)]
pub enum PostgresTls {
    #[default]
    Disable,
    /// Encrypts and verifies the certificate chain and host name. Without a CA file, the system's certificates are trusted.
    VerifyFull { ca_file: Option<PathBuf> },
}

impl PostgresTls {
    fn create_pool(&self, cfg: &deadpool_postgres::Config) -> Result<Pool, InitializationError> {
        let pool = match self {
            PostgresTls::Disable => cfg.create_pool(None, NoTls),
            PostgresTls::VerifyFull { ca_file } => {
                let client_config = tls_client_config(ca_file.as_deref()).map_err(|err| {
                    error!("Cannot configure Postgres TLS - {err:?}");
                    InitializationError
                })?;
                cfg.create_pool(None, MakeRustlsConnect::new(client_config))
            }
        };
        pool.map_err(|err| {
            error!("Cannot create the database pool - {err:?}");
            InitializationError
        })
    }
}

fn tls_client_config(ca_file: Option<&Path>) -> Result<rustls::ClientConfig, anyhow::Error> {
    let provider = CryptoProvider::get_default()
        .expect("default tls provider must be installed")
        .clone();
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?;
    let Some(ca_file) = ca_file else {
        return Ok(builder.with_platform_verifier()?.with_no_client_auth());
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca_file)? {
        roots.add(cert?)?;
    }
    anyhow::ensure!(!roots.is_empty(), "no certificates in {ca_file:?}");
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

#[derive(Debug, thiserror::Error)]
#[error("initialization error")]
pub struct InitializationError;

async fn create_database(
    config: &PostgresConfig,
    provision_policy: ProvisionPolicy,
) -> Result<DbInitialzationOutcome, InitializationError> {
    let mut admin_cfg = deadpool_postgres::Config::new();
    admin_cfg.host = Some(config.host.clone());
    admin_cfg.user = Some(config.user.clone());
    admin_cfg.password = Some(config.password.expose_secret().to_string());
    admin_cfg.dbname = Some(ADMIN_DB_NAME.into());
    admin_cfg.manager = Some(ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    });

    let admin_pool = config.tls.create_pool(&admin_cfg)?;

    let client = admin_pool.get().await.map_err(|err| {
        error!("Cannot get a connection from the default pool - {err:?}");
        InitializationError
    })?;

    let row = client
        .query_opt(
            &format!(
                "SELECT 1 FROM pg_database WHERE datname = '{}'",
                config.db_name
            ),
            &[],
        )
        .await
        .map_err(|err| {
            error!("Cannot select from the default database - {err:?}");
            InitializationError
        })?;

    match (row, provision_policy) {
        (None, ProvisionPolicy::MustCreate | ProvisionPolicy::Auto) => {
            client
                .execute(&format!("CREATE DATABASE {}", config.db_name), &[])
                .await
                .map_err(|err| {
                    error!("Cannot create the database - {err:?}");
                    InitializationError
                })?;
            info!("Database '{}' created.", config.db_name);
            Ok(DbInitialzationOutcome::Created)
        }
        (Some(_), ProvisionPolicy::Auto) => {
            info!("Database '{}' exists.", config.db_name);
            Ok(DbInitialzationOutcome::Existing)
        }
        (Some(_), ProvisionPolicy::MustCreate) => {
            warn!("Database '{}' already exists.", config.db_name);
            Err(InitializationError)
        }
        (_, ProvisionPolicy::NeverCreate) => unreachable!("checked by the caller"),
    }
}

// All mutexes here have a very short critical section completely controlled by this module, thus using std mutex.
/// Notification channel where subscriber blocks waiting for a response. Senders
/// notify after commit, making ordering not guaranteed. Subscriber must
/// therefore refetch from its own watermark.
type ResponseSubscribers =
    Arc<std::sync::Mutex<HashMap<ExecutionId, (oneshot::Sender<()>, u64 /* unique_tag */)>>>;
type PendingSubscribers = Arc<std::sync::Mutex<PendingFfqnSubscribersHolder>>;
type ExecutionFinishedSubscribers = std::sync::Mutex<
    HashMap<ExecutionId, HashMap<u64, oneshot::Sender<SupportedFunctionReturnValue>>>,
>;

pub struct PostgresPool {
    pool: Pool,
    response_subscribers: ResponseSubscribers,
    pending_subscribers: PendingSubscribers,
    execution_finished_subscribers: Arc<ExecutionFinishedSubscribers>,
    // only for tests.
    pub config: PostgresConfig,
}

#[async_trait]
impl DbPool for PostgresPool {
    async fn db_exec_conn(&self) -> Result<Box<dyn DbExecutor>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    async fn connection(&self) -> Result<Box<dyn DbConnection>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    async fn external_api_conn(&self) -> Result<Box<dyn DbExternalApi>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    async fn admin_conn(&self) -> Result<Box<dyn DbAdmin>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    async fn cas_conn(&self) -> Result<Box<dyn Cas>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    async fn cas_gc_conn(&self) -> Result<Box<dyn CasGc>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }

    #[cfg(feature = "test")]
    async fn connection_test(
        &self,
    ) -> Result<Box<dyn concepts::storage::DbConnectionTest>, DbErrorGeneric> {
        Ok(Box::new(PostgresConnection {
            pool: self.pool.clone(),
            response_subscribers: self.response_subscribers.clone(),
            pending_subscribers: self.pending_subscribers.clone(),
            execution_finished_subscribers: self.execution_finished_subscribers.clone(),
        }))
    }
}

pub struct PostgresConnection {
    pool: Pool, // Callers can hold this for long, e.g. while waiting, so a client is only checked out per operation.
    response_subscribers: ResponseSubscribers,
    pending_subscribers: PendingSubscribers,
    execution_finished_subscribers: Arc<ExecutionFinishedSubscribers>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionPolicy {
    NeverCreate,
    /// Create database if it does not exist.
    Auto,
    /// Only for tests: Fail if database already exists.
    MustCreate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbInitialzationOutcome {
    Created,
    Existing,
}

impl PostgresPool {
    #[instrument(skip_all, name = "postgres_new")]
    pub async fn new(
        config: PostgresConfig,
        provision_policy: ProvisionPolicy,
    ) -> Result<PostgresPool, InitializationError> {
        Self::new_with_outcome(config, provision_policy)
            .await
            .map(|(db, _)| db)
    }

    pub async fn new_with_outcome(
        config: PostgresConfig,
        provision_policy: ProvisionPolicy,
    ) -> Result<(PostgresPool, DbInitialzationOutcome), InitializationError> {
        let outcome = if matches!(
            provision_policy,
            ProvisionPolicy::Auto | ProvisionPolicy::MustCreate
        ) {
            create_database(&config, provision_policy).await?
        } else {
            DbInitialzationOutcome::Existing
        };
        let mut cfg = deadpool_postgres::Config::new();
        cfg.host = Some(config.host.clone());
        cfg.user = Some(config.user.clone());
        cfg.password = Some(config.password.expose_secret().to_string());
        cfg.dbname = Some(config.db_name.clone());
        cfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });

        let pool = config.tls.create_pool(&cfg)?;
        let mut client = pool.get().await.map_err(|err| {
            error!("Cannot get a connection from the database pool - {err:?}");
            InitializationError
        })?;

        embedded::migrations::runner()
            .run_async(&mut **client)
            .await
            .map_err(|err| {
                error!("Cannot run migrations - {err:?}");
                InitializationError
            })?;

        debug!("Database schema initialized.");

        Ok((
            PostgresPool {
                pool,
                execution_finished_subscribers: Arc::default(),
                pending_subscribers: Arc::default(),
                response_subscribers: Arc::default(),
                config,
            },
            outcome,
        ))
    }
}

fn deployment_digest_from_pg_row(row: &Row) -> Result<ContentDigest, DbErrorRead> {
    Ok(get(row, "digest")?)
}

fn deployment_record_from_pg_row(row: &Row) -> Result<DeploymentRecord, DbErrorRead> {
    let deployment_id_str: String = get(row, "deployment_id")?;
    let deployment_id = deployment_id_str.parse::<DeploymentId>().map_err(|e| {
        DbErrorRead::Generic(consistency_db_err(format!("invalid deployment_id: {e}")))
    })?;
    let status_str: String = get(row, "status")?;
    let status = status_str
        .parse::<DeploymentStatus>()
        .map_err(|e| DbErrorRead::Generic(consistency_db_err(format!("invalid status: {e}"))))?;
    Ok(DeploymentRecord {
        deployment_id,
        description: get(row, "description")?,
        digest: get(row, "digest")?,
        created_at: get(row, "created_at")?,
        updated_at: get(row, "updated_at")?,
        last_active_at: get(row, "last_active_at")?,
        last_active_app_config_digest: get(row, "last_active_app_config_digest")?,
        status,
        deployment_toml: get(row, "deployment_toml")?,
        obelisk_version: get(row, "obelisk_version")?,
        created_by: get(row, "created_by")?,
        files: Vec::new(),
    })
}

fn deployment_file_record_from_pg_row(row: &Row) -> Result<DeploymentFileRecord, DbErrorRead> {
    let path: String = get(row, "path")?;
    let digest: ContentDigest = get(row, "digest")?;
    let size = if let Some(size) = get::<Option<i64>, _>(row, "size")? {
        // size is stored as content.len(); a negative value means DB corruption.
        u64::try_from(size).map_err(|_| {
            DbErrorRead::Generic(consistency_db_err(format!(
                "negative deployment file size {size}"
            )))
        })?
    } else {
        warn!(%path, %digest, "deployment file metadata missing from t_file, reporting size 0");
        0
    };
    Ok(DeploymentFileRecord { path, digest, size })
}

fn compute_file_digest(content: &[u8]) -> ContentDigest {
    let hash: [u8; 32] = Sha256::digest(content).into();
    ContentDigest(Digest(hash))
}

async fn list_deployment_files_tx(
    tx: &Transaction<'_>,
    deployment_id: DeploymentId,
) -> Result<Vec<DeploymentFileRecord>, DbErrorRead> {
    let rows = tx
        .query(
            // LEFT JOIN: no FK ties t_deployment_file to t_file, so report every referenced file
            // rather than silently dropping one whose metadata row is (unexpectedly) absent.
            "SELECT df.path, df.digest, f.size FROM t_deployment_file df \
             LEFT JOIN t_file f ON f.digest = df.digest \
             WHERE df.deployment_id = $1 \
             ORDER BY df.path, df.digest",
            &[&deployment_id.to_string()],
        )
        .await?;
    rows.iter()
        .map(deployment_file_record_from_pg_row)
        .collect()
}

async fn insert_deployment_tx(
    tx: &Transaction<'_>,
    record: &DeploymentRecord,
) -> Result<(), DbErrorWrite> {
    assert_eq!(
        record.status,
        DeploymentStatus::Inactive,
        "insert_deployment requires Inactive status"
    );
    assert!(
        record.last_active_at.is_none(),
        "insert_deployment requires last_active_at == None"
    );
    let digest = record.digest.to_string();
    tx.execute(
        "INSERT INTO t_deployment \
         (deployment_id, description, digest, created_at, updated_at, status, deployment_toml, obelisk_version, created_by) \
         VALUES ($1, $2, $3, $4, $9, $5, $6, $7, $8)",
        &[
            &record.deployment_id.to_string(), // $1
            &record.description,               // $2
            &digest,                           // $3
            &record.created_at,                // $4
            &record.status.as_str(),           // $5
            &record.deployment_toml,           // $6
            &record.obelisk_version,           // $7
            &record.created_by,                // $8
            &record.updated_at,                // $9
        ],
    )
    .await?;
    for file in &record.files {
        tx.execute(
            "INSERT INTO t_deployment_file (deployment_id, digest, path) VALUES ($1, $2, $3)",
            &[
                &record.deployment_id.to_string(),
                &file.digest.to_string(),
                &file.path,
            ],
        )
        .await?;
    }
    Ok(())
}

async fn upsert_component_metadata_tx(
    tx: &Transaction<'_>,
    records: &[ComponentMetadataRecord],
) -> Result<(), DbErrorWrite> {
    for record in records {
        tx.execute(
            "INSERT INTO t_component_metadata \
             (component_digest, imports_json, exports_json, wit, wit_origin) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (component_digest) DO UPDATE SET imports_json = EXCLUDED.imports_json",
            &[
                &record.component_digest.as_slice(),
                &Json(&record.imports),
                &Json(&record.exports),
                &record.wit,
                &(record.wit_origin as i16),
            ],
        )
        .await?;
    }
    Ok(())
}

async fn insert_deployment_components_tx(
    tx: &Transaction<'_>,
    deployment_id: DeploymentId,
    records: &[DeploymentComponentRecord],
) -> Result<(), DbErrorWrite> {
    for record in records {
        debug_assert_eq!(record.deployment_id, deployment_id);
        tx.execute(
            "INSERT INTO t_deployment_component \
             (deployment_id, component_name, component_type, component_digest) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (deployment_id, component_name) DO NOTHING",
            &[
                &deployment_id.to_string(),
                &record.component_name.to_string(),
                &record.component_type.to_string(),
                &record.component_digest.as_slice(),
            ],
        )
        .await?;
    }
    Ok(())
}

async fn insert_deployment_component_files_tx(
    tx: &Transaction<'_>,
    deployment_id: DeploymentId,
    records: &[DeploymentComponentFileRecord],
) -> Result<(), DbErrorWrite> {
    for record in records {
        tx.execute(
            "INSERT INTO t_deployment_component_file (deployment_id, component_name, path, role) VALUES ($1, $2, $3, $4)",
            &[&deployment_id.to_string(), &record.component_name.to_string(), &record.path, &record.role.to_string()],
        ).await?;
    }
    Ok(())
}

async fn deployment_record_with_files_tx(
    tx: &Transaction<'_>,
    mut record: DeploymentRecord,
) -> Result<DeploymentRecord, DbErrorRead> {
    record.files = list_deployment_files_tx(tx, record.deployment_id).await?;
    Ok(record)
}

fn deployment_component_detail_from_pg_row(
    row: &Row,
) -> Result<DeploymentComponentDetail, DbErrorRead> {
    let component_name: String = get(row, "component_name")?;
    let component_type: ComponentType = get(row, "component_type")?;
    let component_digest: ComponentDigest = get(row, "component_digest")?;
    let component_id = ComponentId::new(
        component_type,
        StrVariant::from(component_name),
        component_digest,
    )
    .map_err(|err| DbErrorRead::Generic(consistency_db_err(err.to_string())))?;
    let imports =
        get::<Json<Vec<concepts::storage::PersistedFunctionMetadata>>, _>(row, "imports_json")?.0;
    let exports =
        get::<Json<Vec<concepts::storage::PersistedFunctionMetadata>>, _>(row, "exports_json")?.0;
    let wit: String = get(row, "wit")?;
    Ok(DeploymentComponentDetail {
        component_id,
        imports,
        exports,
        wit,
        files: Vec::new(),
    })
}

#[track_caller]
fn consistency_db_err(reason: impl Into<StrVariant>) -> DbErrorGeneric {
    DbErrorGeneric::Uncategorized {
        reason: reason.into(),
        context: SpanTrace::capture(),
        source: None,
        loc: Location::caller(),
    }
}
#[track_caller]
fn consistency_db_err_src(
    reason: impl Into<StrVariant>,
    source: Arc<dyn std::error::Error + Send + Sync>,
) -> DbErrorGeneric {
    DbErrorGeneric::Uncategorized {
        reason: reason.into(),
        context: SpanTrace::capture(),
        source: Some(source),
        loc: Location::caller(),
    }
}

#[derive(Debug, Clone)]
struct DelayReq {
    join_set_id: JoinSetId,
    delay_id: DelayId,
    expires_at: Timestamp,
    paused: bool,
}

async fn fetch_created_event(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<Created, DbErrorRead> {
    let stmt = "SELECT json_value FROM t_execution_log WHERE \
                execution_id = $1 AND version = 0";

    let row = tx.query_one(stmt, &[&execution_id.to_string()]).await?;

    let event: Json<ExecutionRequest> = get(&row, "json_value")?;
    let event = event.0;

    if let ExecutionRequest::Created(created) = event {
        Ok(created)
    } else {
        error!("Row with version=0 must be a `Created` event - {event:?}");
        Err(consistency_db_err("expected `Created` event").into())
    }
}

fn read_error_to_write(error: DbErrorRead) -> DbErrorWrite {
    match error {
        DbErrorRead::NotFound => DbErrorWrite::NotFound,
        DbErrorRead::Generic(error) => DbErrorWrite::Generic(error),
    }
}

async fn persisted_value_limit(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<u64, DbErrorWrite> {
    fetch_created_event(tx, execution_id)
        .await
        .map(|request| request.max_persisted_value_size_bytes)
        .map_err(read_error_to_write)
}

async fn validate_append_requests(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    requests: &mut [AppendRequest],
) -> Result<u64, DbErrorWrite> {
    let limit = persisted_value_limit(tx, execution_id).await?;
    for request in requests {
        if request.event.drop_http_client_traces_to_fit(limit) {
            warn!(
                %execution_id,
                event = request.event.variant(),
                max_persisted_value_size_bytes = limit,
                "Dropping HTTP client traces to fit persisted event envelope"
            );
        }
        if let Err(error) = request.validate_for_persistence(limit) {
            let logical_value_rejected = request.event.validate_persisted_values(limit).is_err();
            if logical_value_rejected {
                if let Some(value_class) = request.event.persisted_value_class() {
                    concepts::persisted_value::report_rejection(
                        Some(execution_id),
                        None,
                        value_class,
                        concepts::persisted_value::PersistedValueOrigin::StorageGuard,
                        concepts::persisted_value::EncodedSizeExceeded {
                            limit,
                            encoded_size_at_least: limit.saturating_add(1),
                        },
                    );
                }
            } else {
                warn!(
                    %execution_id,
                    event = request.event.variant(),
                    origin = "storage_guard",
                    limit,
                    encoded_size_at_least = limit
                        .saturating_add(concepts::persisted_value::PERSISTED_EVENT_OVERHEAD_BYTES)
                        .saturating_add(1),
                    "Rejected oversized persisted event envelope"
                );
            }
            return Err(error.into());
        }
    }
    Ok(limit)
}

fn check_expected_next_and_appending_version(
    expected_version: &Version,
    appending_version: &Version,
) -> Result<(), DbErrorWrite> {
    if *expected_version != *appending_version {
        debug!(
            "Version conflict - expected: {expected_version:?}, appending: {appending_version:?}"
        );
        return Err(DbErrorWrite::NonRetriable(
            DbErrorWriteNonRetriable::VersionConflict {
                expected: expected_version.clone(),
                requested: appending_version.clone(),
            },
        ));
    }
    Ok(())
}

#[instrument(level = Level::DEBUG, skip_all, fields(execution_id = %req.execution_id))]
async fn create_inner(
    tx: &Transaction<'_>,
    req: CreateRequest,
) -> Result<(AppendResponse, AppendNotifier), DbErrorWrite> {
    trace!("create_inner");

    let version = Version::default();
    let execution_id = req.execution_id.clone();
    let execution_id_str = execution_id.to_string();
    let ffqn = req.ffqn.clone();
    let created_at = req.created_at;
    let scheduled_at = req.scheduled_at;
    let component_id = req.component_id.clone();
    let deployment_id = req.deployment_id;
    let paused = req.paused;

    let event = ExecutionRequest::from(req);
    let event = Json(event);

    tx.execute(
        "INSERT INTO t_execution_log (
            execution_id, created_at, version, json_value, variant, join_set_id
        ) VALUES ($1, $2, $3, $4, $5, $6)",
        &[
            &execution_id_str,
            &created_at,
            &i64::from(version.0), // BIGINT
            &event,
            &event.0.variant(),
            &event.0.join_set_id().map(std::string::ToString::to_string),
        ],
    )
    .await?;

    let pending_at = {
        debug!("Creating with `Pending(`{scheduled_at:?}`)");

        tx.execute(
            r"
            INSERT INTO t_state (
                execution_id,
                is_top_level,
                corresponding_version,
                pending_expires_finished,
                ffqn,
                state,
                created_at,
                component_id_input_digest,
                component_type,
                deployment_id,
                first_scheduled_at,
                updated_at,
                intermittent_event_count
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $7, 0
            )", // lifecycle defaults to 'active'
            &[
                &execution_id_str,
                &execution_id.is_top_level(),
                &i64::from(version.0),
                &scheduled_at,
                &ffqn.to_string(),
                &STATE_PENDING_AT,
                &created_at,
                &component_id.component_digest.as_slice(),
                &component_id.component_type.to_string(),
                &deployment_id.to_string(),
                &scheduled_at,
            ],
        )
        .await?;

        AppendNotifier {
            pending_at: if paused {
                None
            } else {
                Some(NotifierPendingAt {
                    scheduled_at,
                    ffqn: ffqn.clone(),
                    component_input_digest: component_id.component_digest,
                })
            },
            execution_finished: None,
            response: None,
        }
    };

    let mut next_version = Version::new(version.0 + 1);
    if paused {
        let (v, _) = append(
            tx,
            &execution_id,
            AppendRequest {
                created_at,
                event: ExecutionRequest::Paused,
            },
            next_version,
        )
        .await?;
        next_version = v;
    }
    Ok((next_version, pending_at))
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %scheduled_at))]
async fn update_state_pending_after_response_appended(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    scheduled_at: Timestamp, // Changing to state PendingAt
    component_input_digest: ComponentDigest,
) -> Result<AppendNotifier, DbErrorWrite> {
    debug!("Setting t_state to Pending(`{scheduled_at:?}`) after response appended");

    // Convert types for Postgres arguments
    let execution_id_str = execution_id.to_string();

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                pending_expires_finished = $1,
                state = $2,
                updated_at = $4,

                max_retries = NULL,
                retry_exp_backoff_millis = NULL,
                last_lock_version = NULL,

                join_set_id = NULL,
                join_set_closing = NULL,

                result_kind = NULL
            WHERE execution_id = $3
            ",
            &[
                &scheduled_at,     // $1
                &STATE_PENDING_AT, // $2
                &execution_id_str, // $3
                &updated_at,       // $4
            ],
        )
        .await?;

    if updated == 0 {
        return Err(DbErrorWrite::NotFound);
    }

    Ok(AppendNotifier {
        pending_at: Some(NotifierPendingAt {
            scheduled_at,
            ffqn: fetch_created_event(tx, execution_id).await?.ffqn,
            component_input_digest,
        }),
        execution_finished: None,
        response: None,
    })
}

struct PendingAfterEventUpdate {
    scheduled_at: Timestamp,
    intermittent_failure: bool,
    component_input_digest: ComponentDigest,
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, scheduled_at = %update.scheduled_at, %appending_version))]
async fn update_state_pending_after_event_appended(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    appending_version: &Version,
    update: PendingAfterEventUpdate,
) -> Result<(AppendResponse, AppendNotifier), DbErrorWrite> {
    let scheduled_at = update.scheduled_at;
    debug!("Setting t_state to Pending(`{scheduled_at:?}`) after event appended");

    let intermittent_delta = i64::from(update.intermittent_failure); // 0 or 1
    let sql = r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                pending_expires_finished = $2,
                state = $3,
                updated_at = $6,
                intermittent_event_count = intermittent_event_count + $4,

                max_retries = NULL,
                retry_exp_backoff_millis = NULL,
                last_lock_version = NULL,

                join_set_id = NULL,
                join_set_closing = NULL,

                result_kind = NULL
            WHERE execution_id = $5;
            ";
    let updated = tx
        .execute(
            sql,
            &[
                &i64::from(appending_version.0),
                &scheduled_at,
                &STATE_PENDING_AT,
                &intermittent_delta,
                &execution_id.to_string(),
                &updated_at,
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }

    Ok((
        appending_version.increment(),
        AppendNotifier {
            pending_at: Some(NotifierPendingAt {
                scheduled_at,
                ffqn: fetch_created_event(tx, execution_id).await?.ffqn,
                component_input_digest: update.component_input_digest,
            }),
            execution_finished: None,
            response: None,
        },
    ))
}

async fn update_state_component_upgrade_finished_success(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    component_digest: &ComponentDigest,
    deployment_id: DeploymentId,
    appending_version: &Version,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!("Updating t_state to component {component_digest}");

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                updated_at = $5,
                component_id_input_digest = $2,
                deployment_id = $3,
                incompatible_digest = NULL
            WHERE execution_id = $4;
            ",
            &[
                &i64::from(appending_version.0),
                &component_digest.as_slice(),
                &deployment_id.to_string(),
                &execution_id.to_string(),
                &updated_at,
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }
    Ok(appending_version.increment())
}

async fn update_state_unlocked_from_locked(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    component_digest: ComponentDigest,
    scheduled_at: Timestamp,
    appending_version: &Version,
) -> Result<(AppendResponse, AppendNotifier), DbErrorWrite> {
    update_state_pending_after_event_appended(
        tx,
        execution_id,
        updated_at,
        appending_version,
        PendingAfterEventUpdate {
            scheduled_at,
            intermittent_failure: false,
            component_input_digest: component_digest,
        },
    )
    .await
}

async fn update_state_component_upgrade_finished_failed(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    target_digest: &ComponentDigest,
    appending_version: &Version,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!("Marking component {target_digest} incompatible after upgrade failure");

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                updated_at = $4,
                incompatible_digest = $2
            WHERE execution_id = $3;
            ",
            &[
                &i64::from(appending_version.0),
                &target_digest.as_slice(),
                &execution_id.to_string(),
                &updated_at,
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }

    Ok(appending_version.increment())
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version))]
#[expect(clippy::too_many_arguments)]
async fn update_state_locked_get_intermittent_event_count(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    deployment_id: Option<DeploymentId>,
    component_digest: Option<&ComponentDigest>,
    executor_id: ExecutorId,
    run_id: RunId,
    lock_expires_at: Timestamp,
    appending_version: &Version,
    retry_config: ComponentRetryConfig,
) -> Result<u32, DbErrorWrite> {
    debug!("Setting t_state to Locked(`{lock_expires_at:?}`)");
    let backoff_millis =
        i64::try_from(retry_config.retry_exp_backoff.as_millis()).map_err(|err| {
            // BIGINT = i64
            DbErrorGeneric::Uncategorized {
                reason: "backoff too big".into(),
                context: SpanTrace::capture(),
                source: Some(Arc::new(err)),
                loc: Location::caller(),
            }
        })?;

    let execution_id_str = execution_id.to_string();

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                pending_expires_finished = $2,
                state = $3,
                updated_at = $11,
                deployment_id = COALESCE($4, deployment_id),
                component_id_input_digest = COALESCE($5, component_id_input_digest),

                max_retries = $6,
                retry_exp_backoff_millis = $7,
                last_lock_version = $1,
                executor_id = $8,
                run_id = $9,

                join_set_id = NULL,
                join_set_closing = NULL,

                result_kind = NULL
            WHERE execution_id = $10
            AND lifecycle = 'active'
            ",
            &[
                &i64::from(appending_version.0),
                &lock_expires_at,
                &STATE_LOCKED,
                &deployment_id.map(|deployment_id| deployment_id.to_string()),
                &component_digest.map(|component_digest| component_digest.as_slice().to_vec()), // no change if `None` due to `coalesce`
                &retry_config.max_retries.map(i64::from),
                &backoff_millis,
                &executor_id.to_string(),
                &run_id.to_string(),
                &execution_id_str,
                &updated_at,
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }

    // fetch intermittent event count
    let row = tx
        .query_one(
            "SELECT intermittent_event_count FROM t_state WHERE execution_id = $1",
            &[&execution_id_str],
        )
        .await
        .map_err(DbErrorGeneric::from)?;

    let count: i64 = get(&row, "intermittent_event_count")?; // Postgres BIGINT
    let count = u32::try_from(count)
        .map_err(|_| consistency_db_err("`intermittent_event_count` must not be negative"))?;
    Ok(count)
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version))]
async fn update_state_blocked(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    appending_version: &Version,
    join_set_id: &JoinSetId,
    lock_expires_at: Timestamp,
    join_set_closing: bool,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!("Setting t_state to BlockedByJoinSet(`{join_set_id}`)");

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                pending_expires_finished = $2,
                state = $3,
                updated_at = $7,

                max_retries = NULL,
                retry_exp_backoff_millis = NULL,
                last_lock_version = NULL,

                join_set_id = $4,
                join_set_closing = $5,

                result_kind = NULL
            WHERE execution_id = $6
            ",
            &[
                &i64::from(appending_version.0), // $1
                &lock_expires_at,                // $2
                &STATE_BLOCKED_BY_JOIN_SET,      // $3
                &join_set_id.to_string(),        // $4
                &join_set_closing,               // $5 (BOOLEAN)
                &execution_id.to_string(),       // $6
                &updated_at,                     // $7
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }
    Ok(appending_version.increment())
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version))]
async fn update_state_finished(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    appending_version: &Version,
    finished_at: Timestamp,
    result_kind: PendingStateFinishedResultKind,
) -> Result<(), DbErrorWrite> {
    debug!("Setting t_state to Finished");

    let result_kind_json = Json(result_kind);

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                pending_expires_finished = $2,
                state = $3,
                updated_at = $2,

                max_retries = NULL,
                retry_exp_backoff_millis = NULL,
                last_lock_version = NULL,
                executor_id = NULL,
                run_id = NULL,

                join_set_id = NULL,
                join_set_closing = NULL,

                lifecycle = 'active',
                result_kind = $4
            WHERE execution_id = $5
            ",
            &[
                &i64::from(appending_version.0), // $1
                &finished_at,                    // $2
                &STATE_FINISHED,                 // $3
                &result_kind_json,               // $4
                &execution_id.to_string(),       // $5
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }
    Ok(())
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version, %is_paused))]
async fn update_state_paused(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    appending_version: &Version,
    is_paused: bool,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!(
        "Setting t_state to {}",
        if is_paused { "paused" } else { "unpaused" }
    );

    let lifecycle = if is_paused {
        LIFECYCLE_PAUSED
    } else {
        LIFECYCLE_ACTIVE
    };
    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                lifecycle = $2,
                updated_at = $4
            WHERE execution_id = $3
            ",
            &[
                &i64::from(appending_version.0), // $1
                &lifecycle,                      // $2
                &execution_id.to_string(),       // $3
                &updated_at,                     // $4
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }
    Ok(appending_version.increment())
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version))]
async fn update_state_cancelling(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    appending_version: &Version,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!("Setting t_state lifecycle to cancelling");
    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                lifecycle = $2,
                updated_at = $4
            WHERE execution_id = $3
            ",
            &[
                &i64::from(appending_version.0), // $1
                &LIFECYCLE_CANCELLING,           // $2
                &execution_id.to_string(),       // $3
                &updated_at,                     // $4
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }
    Ok(appending_version.increment())
}

#[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %appending_version))]
async fn bump_state_next_version(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    updated_at: Timestamp,
    appending_version: &Version,
    delay_req: Option<DelayReq>,
) -> Result<AppendResponse, DbErrorWrite> {
    debug!("update_index_version");
    let execution_id_str = execution_id.to_string();

    let updated = tx
        .execute(
            r"
            UPDATE t_state
            SET
                corresponding_version = $1,
                updated_at = $3
            WHERE execution_id = $2
            ",
            &[
                &i64::from(appending_version.0), // $1
                &execution_id_str,               // $2
                &updated_at,                     // $3
            ],
        )
        .await?;

    if updated != 1 {
        return Err(DbErrorWrite::NotFound);
    }

    if let Some(DelayReq {
        join_set_id,
        delay_id,
        expires_at,
        paused,
    }) = delay_req
    {
        debug!("Inserting delay to `t_delay`");
        tx.execute(
            "INSERT INTO t_delay (execution_id, join_set_id, delay_id, expires_at, is_paused) VALUES ($1, $2, $3, $4, $5)",
            &[
                &execution_id_str,
                &join_set_id.to_string(),
                &delay_id.to_string(),
                &expires_at,
                &paused,
            ],
        )
        .await?;
    }
    Ok(appending_version.increment())
}

async fn get_combined_state(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<CombinedState, DbErrorRead> {
    let row = tx
        .query_one(
            r"
            SELECT
                created_at, first_scheduled_at,
                state, ffqn, component_id_input_digest, component_type, deployment_id, corresponding_version, pending_expires_finished,
                last_lock_version, executor_id, run_id,
                join_set_id, join_set_closing,
                result_kind, lifecycle
            FROM t_state
            WHERE execution_id = $1
            ",
            &[&execution_id.to_string()],
        )
        .await
        .map_err(DbErrorRead::from)?;

    // Parsing columns

    let created_at: Timestamp = get(&row, "created_at")?;
    let first_scheduled_at: Timestamp = get(&row, "first_scheduled_at")?;

    let component_digest: ComponentDigest = get(&row, "component_id_input_digest")?;

    let component_type: ComponentType = get(&row, "component_type")?;

    let deployment_id: String = get(&row, "deployment_id")?;
    let deployment_id = DeploymentId::from_str(&deployment_id).map_err(DbErrorGeneric::from)?;

    let state: String = get(&row, "state")?;
    let ffqn: FunctionFqn = get(&row, "ffqn")?;

    let pending_expires_finished: Timestamp = get(&row, "pending_expires_finished")?;

    let last_lock_version_raw: Option<i64> = get(&row, "last_lock_version")?;
    let last_lock_version = last_lock_version_raw
        .map(Version::try_from)
        .transpose()
        .map_err(|_| consistency_db_err("version must be non-negative"))?;

    let executor_id_raw: Option<String> = get(&row, "executor_id")?;
    let executor_id = executor_id_raw
        .map(|id| ExecutorId::from_str(&id))
        .transpose()
        .map_err(DbErrorGeneric::from)?;

    let run_id_raw: Option<String> = get(&row, "run_id")?;
    let run_id = run_id_raw
        .map(|id| RunId::from_str(&id))
        .transpose()
        .map_err(DbErrorGeneric::from)?;

    let join_set_id_raw: Option<String> = get(&row, "join_set_id")?;
    let join_set_id = join_set_id_raw
        .map(|id| JoinSetId::from_str(&id))
        .transpose()
        .map_err(DbErrorGeneric::from)?;

    let join_set_closing: Option<bool> = get(&row, "join_set_closing")?;

    let result_kind: Option<Json<PendingStateFinishedResultKind>> = get(&row, "result_kind")?;
    let result_kind = result_kind.map(|it| it.0);

    let lifecycle: String = get(&row, "lifecycle")?;
    let lifecycle = Lifecycle::from_column(&lifecycle)
        .ok_or_else(|| consistency_db_err("invalid t_state.lifecycle"))?;

    let corresponding_version: i64 = get(&row, "corresponding_version")?;
    let corresponding_version = Version::new(
        VersionType::try_from(corresponding_version)
            .map_err(|_| consistency_db_err("version must be non-negative"))?,
    );

    let dto = CombinedStateDTO {
        execution_id: execution_id.clone(),
        created_at,
        first_scheduled_at,
        state,
        ffqn,
        component_digest,
        component_type,
        deployment_id,
        pending_expires_finished,
        last_lock_version,
        executor_id,
        run_id,
        join_set_id,
        join_set_closing,
        result_kind,
        lifecycle,
    };
    CombinedState::new(dto, corresponding_version).map_err(DbErrorRead::from)
}

/// Appends `CancellationRequested` and commits.
async fn append_cancellation_requested(
    tx: deadpool_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
    cancelled_at: Timestamp,
    combined_state: &CombinedState,
    ffqn_check: CancellationFfqnCheck,
) -> Result<CancelOutcome, DbErrorWrite> {
    if matches!(ffqn_check, CancellationFfqnCheck::Required) {
        combined_state.assert_cancellable_workflow_ffqn()?;
    }
    append(
        &tx,
        execution_id,
        AppendRequest {
            created_at: cancelled_at,
            event: ExecutionRequest::CancellationRequested,
        },
        combined_state.get_next_version_assert_not_finished(),
    )
    .await?;
    tx.commit().await?;
    Ok(CancelOutcome::CancelRequested)
}

async fn cancel_workflow_tx(
    tx: deadpool_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
    cancelled_at: Timestamp,
) -> Result<CancelOutcome, DbErrorWrite> {
    let combined_state = get_combined_state(&tx, execution_id).await?;
    if let Some(outcome) = combined_state.cancel_short_circuit() {
        return Ok(outcome);
    }
    append_cancellation_requested(
        tx,
        execution_id,
        cancelled_at,
        &combined_state,
        CancellationFfqnCheck::Required,
    )
    .await
}

async fn append_activity_cancellation_requested_tx(
    tx: deadpool_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
    cancelled_at: Timestamp,
    combined_state: &CombinedState,
) -> Result<CancelOutcome, DbErrorWrite> {
    match &combined_state.execution_with_state.pending_state {
        PendingState::Finished(finished) => {
            if finished.result_kind
                == PendingStateFinishedResultKind::Err(PendingStateFinishedError::ExecutionFailure(
                    ExecutionFailureKind::Cancelled,
                ))
            {
                return Ok(CancelOutcome::CancelRequested);
            }
            return Ok(CancelOutcome::AlreadyFinished);
        }
        PendingState::Cancelling(_) => return Ok(CancelOutcome::CancelRequested),
        _ => {}
    }
    append_cancellation_requested(
        tx,
        execution_id,
        cancelled_at,
        combined_state,
        CancellationFfqnCheck::Skipped,
    )
    .await
}

async fn list_executions(
    read_tx: &Transaction<'_>,
    filter: ListExecutionsFilter,
    pagination: &ExecutionListPagination,
) -> Result<Vec<ExecutionWithState>, DbErrorGeneric> {
    // Helper to manage dynamic WHERE clauses and positional parameters ($1, $2...)
    struct QueryBuilder {
        where_clauses: Vec<String>,
        params: Vec<Box<dyn ToSql + Send + Sync>>,
    }

    impl QueryBuilder {
        fn new() -> Self {
            Self {
                where_clauses: Vec::new(),
                params: Vec::new(),
            }
        }

        fn add_param<T>(&mut self, param: T) -> String
        where
            T: ToSql + Sync + Send + 'static,
        {
            self.params.push(Box::new(param));
            format!("${}", self.params.len())
        }

        fn add_where(&mut self, clause: String) {
            self.where_clauses.push(clause);
        }
    }

    let mut qb = QueryBuilder::new();
    qb.add_where(
        "NOT EXISTS (SELECT 1 FROM t_state root WHERE root.is_top_level = TRUE AND root.tombstoned = TRUE AND root.execution_id = split_part(t_state.execution_id, '.', 1))".to_string(),
    );

    let limit = pagination.length();
    let limit_desc = pagination.is_desc();
    let order_columns: &[&str] = match pagination {
        ExecutionListPagination::CreatedBy(p) => {
            match p.cursor() {
                Some(ExecutionListCreatedAtCursor {
                    created_at,
                    execution_id: Some(execution_id),
                }) => {
                    let created_at = qb.add_param(*created_at);
                    let execution_id = qb.add_param(execution_id.to_string());
                    qb.add_where(format!(
                        "(created_at, execution_id) {} ({created_at}, {execution_id})",
                        p.rel()
                    ));
                }
                Some(ExecutionListCreatedAtCursor {
                    created_at,
                    execution_id: None,
                }) => {
                    let placeholder = qb.add_param(*created_at);
                    qb.add_where(format!("created_at {} {placeholder}", p.rel()));
                }
                None => {}
            }
            &["created_at", "execution_id"]
        }
        ExecutionListPagination::ExecutionId(p) => {
            if let Some(cursor) = p.cursor() {
                let placeholder = qb.add_param(cursor.to_string());
                qb.add_where(format!("execution_id {} {placeholder}", p.rel()));
            }
            &["execution_id"]
        }
    };

    if !filter.show_derived {
        qb.add_where("is_top_level = true".to_string());
    }
    if let Some(function_name_filter) = filter.function_name_filter {
        let placeholder = qb.add_param(function_name_filter.like_pattern());
        qb.add_where(format!("ffqn LIKE {placeholder}"));
    }
    if filter.hide_finished {
        qb.add_where(format!("state != '{STATE_FINISHED}'"));
    }
    if let Some(prefix) = filter.execution_id_prefix {
        let upper_bound = db_common::text_prefix_upper_bound(&prefix);
        let placeholder = qb.add_param(prefix);
        qb.add_where(format!("execution_id >= {placeholder}"));
        if let Some(upper_bound) = upper_bound {
            let placeholder = qb.add_param(upper_bound);
            qb.add_where(format!("execution_id < {placeholder}"));
        }
    }
    if let Some(component_digest) = filter.component_digest {
        let placeholder = qb.add_param(component_digest);
        qb.add_where(format!("component_id_input_digest = {placeholder}"));
    }
    if let Some(deployment_id) = filter.deployment_id {
        let placeholder = qb.add_param(deployment_id.to_string());
        qb.add_where(format!("deployment_id = {placeholder}"));
    }
    if let Some(exclude) =
        db_common::exclude_component_types_sql("t_state", &filter.exclude_component_types)
    {
        qb.add_where(exclude);
    }
    if filter.outdated {
        qb.add_where(db_common::outdated_predicate("t_state"));
    }
    if filter.upgrade_failed {
        qb.add_where(db_common::upgrade_failed_predicate("t_state"));
    }
    if !filter.state_filters.is_empty() {
        let now_placeholder = state_filters_now(&filter.state_filters)
            .map(|now| qb.add_param(now))
            .unwrap_or_default();
        let conditions: Vec<String> = filter
            .state_filters
            .iter()
            .map(|state_filter| state_filter_to_sql(state_filter, &now_placeholder, "::jsonb"))
            .collect();
        qb.add_where(format!("({})", conditions.join(" OR ")));
    }

    let where_str = if qb.where_clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", qb.where_clauses.join(" AND "))
    };

    // Inner query: fetch rows with cursor-based ordering
    // Outer query: always return results in descending order
    let (inner_order, outer_order) = if limit_desc {
        ("DESC", None)
    } else {
        ("ASC", Some("DESC"))
    };
    let order_by = |direction: &str| {
        order_columns
            .iter()
            .map(|column| format!("{column} {direction}"))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let inner_sql = format!(
        r"SELECT created_at, first_scheduled_at, component_id_input_digest, component_type, deployment_id,
            state, execution_id, ffqn, corresponding_version, pending_expires_finished,
            last_lock_version, executor_id, run_id,
            join_set_id, join_set_closing,
            result_kind, lifecycle
            FROM t_state {where_str} ORDER BY {inner_order} LIMIT {limit}",
        inner_order = order_by(inner_order),
    );

    let sql = if let Some(outer_order) = outer_order {
        format!(
            "SELECT * FROM ({inner_sql}) AS sub ORDER BY {}",
            order_by(outer_order)
        )
    } else {
        inner_sql
    };

    let params_refs: Vec<&(dyn ToSql + Sync)> = qb
        .params
        .iter()
        .map(|p| p.as_ref() as &(dyn ToSql + Sync))
        .collect();

    let rows = read_tx.query(&sql, &params_refs).await?;

    let mut vec = Vec::with_capacity(rows.len());

    for row in rows {
        // If parsing of the row fails, log and skip it.
        let unpack = || -> Result<ExecutionWithState, DbErrorGeneric> {
            let execution_id_str: String = get(&row, "execution_id")?;
            let execution_id = ExecutionId::from_str(&execution_id_str)
                .map_err(|err| consistency_db_err(err.to_string()))?;

            let component_digest: ComponentDigest = get(&row, "component_id_input_digest")?;

            let component_type: ComponentType = get(&row, "component_type")?;

            let deployment_id: String = get(&row, "deployment_id")?;
            let deployment_id =
                DeploymentId::from_str(&deployment_id).map_err(DbErrorGeneric::from)?;

            let created_at: Timestamp = get(&row, "created_at")?;
            let first_scheduled_at: Timestamp = get(&row, "first_scheduled_at")?;

            let result_kind: Option<Json<PendingStateFinishedResultKind>> =
                get(&row, "result_kind")?;
            let result_kind = result_kind.map(|it| it.0);

            let lifecycle: String = get(&row, "lifecycle")?;
            let lifecycle = Lifecycle::from_column(&lifecycle)
                .ok_or_else(|| consistency_db_err("invalid t_state.lifecycle"))?;

            let corresponding_version: i64 = get(&row, "corresponding_version")?;
            let corresponding_version = Version::try_from(corresponding_version)
                .map_err(|_| consistency_db_err("version must be non-negative"))?;

            let executor_id_str: Option<String> = get(&row, "executor_id")?;
            let executor_id = executor_id_str
                .map(|id| ExecutorId::from_str(&id))
                .transpose()?;

            let last_lock_version_raw: Option<i64> = get(&row, "last_lock_version")?;
            let last_lock_version = last_lock_version_raw
                .map(Version::try_from)
                .transpose()
                .map_err(|_| consistency_db_err("version must be non-negative"))?;

            let run_id_str: Option<String> = get(&row, "run_id")?;
            let run_id = run_id_str.map(|id| RunId::from_str(&id)).transpose()?;

            let join_set_id_str: Option<String> = get(&row, "join_set_id")?;
            let join_set_id = join_set_id_str
                .map(|id| JoinSetId::from_str(&id))
                .transpose()?;

            let ffqn: FunctionFqn = get(&row, "ffqn")?;

            let combined_state_dto = CombinedStateDTO {
                execution_id,
                created_at,
                first_scheduled_at,
                component_digest,
                component_type,
                deployment_id,
                state: get(&row, "state")?,
                ffqn,
                pending_expires_finished: get(&row, "pending_expires_finished")?,
                executor_id,
                last_lock_version,
                run_id,
                join_set_id,
                join_set_closing: get(&row, "join_set_closing")?,
                result_kind,
                lifecycle,
            };

            let combined_state = CombinedState::new(combined_state_dto, corresponding_version)?;

            Ok(combined_state.execution_with_state)
        };

        match unpack() {
            Ok(execution) => vec.push(execution),
            Err(err) => {
                warn!("Skipping corrupted row in t_state: {err:?}");
            }
        }
    }

    Ok(vec)
}

async fn list_responses(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    pagination: Option<Pagination<u32>>,
    join_set: Option<&JoinSetId>,
) -> Result<Vec<ResponseWithCursor>, DbErrorRead> {
    // Helper to manage params dynamically
    let mut params: Vec<Box<dyn ToSql + Send + Sync>> = Vec::new();
    let mut add_param = |p: Box<dyn ToSql + Send + Sync>| {
        params.push(p);
        format!("${}", params.len())
    };

    // 1. Base Query
    let p_execution_id = add_param(Box::new(execution_id.to_string()));

    let mut sql = format!(
        "SELECT \
            r.id, r.seq, r.created_at, r.join_set_id, r.delay_id, r.delay_success, r.child_execution_id, r.finished_version, l.json_value \
            FROM t_join_set_response r LEFT OUTER JOIN t_execution_log l ON r.child_execution_id = l.execution_id \
            WHERE \
            r.execution_id = {p_execution_id} \
            AND ( r.finished_version = l.version OR r.child_execution_id IS NULL )"
    );

    // 2. Pagination Logic
    let limit = match &pagination {
        Some(p @ (Pagination::NewerThan { cursor, .. } | Pagination::OlderThan { cursor, .. })) => {
            // Postgres BIGINT is i64.
            let p_cursor = add_param(Box::new(i64::from(*cursor)));

            // Add WHERE clause for cursor
            write!(sql, " AND r.seq {} {}", p.rel(), p_cursor).unwrap();

            Some(p.length())
        }
        None => None,
    };

    if let Some(join_set) = join_set {
        let p_join_set = add_param(Box::new(join_set.to_string()));
        write!(sql, " AND r.join_set_id = {p_join_set}").unwrap();
    }

    // 3. Ordering
    sql.push_str(" ORDER BY r.seq");
    let is_desc = pagination.as_ref().is_some_and(Pagination::is_desc);
    if is_desc {
        sql.push_str(" DESC");
    }

    // 4. Limit
    if let Some(limit) = limit {
        // Postgres limit expects i64
        let p_limit = add_param(Box::new(i64::from(limit)));
        write!(sql, " LIMIT {p_limit}").unwrap();
    }

    // Re-order to ascending for consistent oldest-to-newest results
    if is_desc {
        sql = format!("SELECT * FROM ({sql}) AS sub ORDER BY seq ASC");
    }

    let params_refs: Vec<&(dyn ToSql + Sync)> = params
        .iter()
        .map(|p| p.as_ref() as &(dyn ToSql + Sync))
        .collect();

    let rows = tx
        .query(&sql, &params_refs)
        .await
        .map_err(DbErrorRead::from)?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(parse_response_with_cursor(&row)?);
    }

    Ok(results)
}

async fn list_logs_tx(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    show_derived: bool,
    filter: &LogFilter,
    pagination: &Pagination<LogCursor>,
) -> Result<ListLogsResponse, DbErrorRead> {
    let mut param_index = 1;
    let exec_id_str = execution_id.to_string();
    let tree_end = db_common::execution_tree_upper_bound(&exec_id_str);
    let exec_id_filter = if show_derived {
        format!(
            "execution_id >= ${param_index} AND execution_id < ${}",
            param_index + 1
        )
    } else {
        format!("execution_id = ${param_index}")
    };
    let mut query = format!(
        "SELECT id, run_id, created_at, level, message, stream_type, payload, execution_id
         FROM t_log
         WHERE {exec_id_filter}"
    );
    let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&exec_id_str];
    param_index += 1;

    if show_derived {
        params.push(&tree_end);
        param_index += 1;
    }

    // Logs and streams filter
    let level_filter = if filter.should_show_logs() {
        let levels_str = if !filter.levels().is_empty() {
            filter
                .levels()
                .iter()
                .map(|lvl| (*lvl as u8).to_string())
                .collect::<Vec<_>>()
                .join(",")
        } else {
            LogLevel::iter()
                .map(|lvl| (lvl as u8).to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        Some(format!(" level IN ({levels_str})"))
    } else {
        None
    };
    let stream_filter = if filter.should_show_streams() {
        let streams_str = if !filter.stream_types().is_empty() {
            filter
                .stream_types()
                .iter()
                .map(|st| (*st as u8).to_string())
                .collect::<Vec<_>>()
                .join(",")
        } else {
            LogStreamType::iter()
                .map(|st| (st as u8).to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        Some(format!(" stream_type IN ({streams_str})"))
    } else {
        None
    };
    match (level_filter, stream_filter) {
        (Some(level_filter), Some(stream_filter)) => {
            write!(&mut query, " AND ({level_filter} OR {stream_filter})")
                .expect("writing to string");
        }
        (Some(level_filter), None) => {
            write!(&mut query, " AND {level_filter}").expect("writing to string");
        }
        (None, Some(stream_filter)) => {
            write!(&mut query, " AND {stream_filter}").expect("writing to string");
        }
        (None, None) => unreachable!("guarded by constructor"),
    }

    let created_after = filter.created_after();
    if let Some(created_after) = &created_after {
        let placeholder = param_index;
        write!(&mut query, " AND created_at > ${placeholder}").expect("writing to string");
        params.push(created_after);
        param_index += 1;
    }
    let created_before = filter.created_before();
    if let Some(created_before) = &created_before {
        let placeholder = param_index;
        write!(&mut query, " AND created_at < ${placeholder}").expect("writing to string");
        params.push(created_before);
        param_index += 1;
    }

    // Pagination
    let cursor = pagination.cursor();
    write!(&mut query, " AND id {} ${param_index}", pagination.rel()).expect("writing to string");
    params.push(&cursor.0);
    param_index += 1;

    // Ordering and limit
    let dir = if pagination.is_desc() { "DESC" } else { "ASC" };
    write!(&mut query, " ORDER BY id {dir} LIMIT ${param_index}").expect("writing to string");
    let length_val: i64 = i64::from(pagination.length());
    params.push(&length_val);

    let rows = tx.query(&query, &params[..]).await?;

    let mut items = Vec::with_capacity(rows.len());

    for row in rows {
        let created_at: jiff::Timestamp = get(&row, "created_at")?;
        let run_id: String = get(&row, "run_id")?;
        let run_id = RunId::from_str(&run_id).map_err(|parse_err| {
            consistency_db_err_src(
                format!("cannot convert RunId {run_id}"),
                Arc::from(parse_err),
            )
        })?;
        let execution_id_str: String = get(&row, "execution_id")?;
        let execution_id = ExecutionId::from_str(&execution_id_str).map_err(|parse_err| {
            consistency_db_err_src(
                format!("cannot convert ExecutionId {execution_id_str}"),
                Arc::from(parse_err),
            )
        })?;

        let level: Option<i32> = get(&row, "level")?;
        let message: Option<String> = get(&row, "message")?;
        let stream_type: Option<i32> = get(&row, "stream_type")?;
        let payload: Option<Vec<u8>> = get(&row, "payload")?;

        let log_entry = match (level, message, stream_type, payload) {
            (Some(lvl), Some(msg), None, None) => {
                let map_err =
                    |err| consistency_db_err_src(format!("cannot convert {lvl} to LogLevel"), err);
                LogEntry::Log {
                    created_at,
                    level: u8::try_from(lvl)
                        .map(|lvl| LogLevel::try_from(lvl).map_err(|err| map_err(Arc::from(err))))
                        .map_err(|err| map_err(Arc::from(err)))??,
                    message: msg,
                }
            }
            (None, None, Some(stype), Some(pl)) => {
                let map_err = |err| {
                    consistency_db_err_src(format!("cannot convert {stype} to LogStreamType"), err)
                };
                LogEntry::Stream {
                    created_at,
                    stream_type: u8::try_from(stype)
                        .map(|stype| {
                            LogStreamType::try_from(stype).map_err(|err| map_err(Arc::from(err)))
                        })
                        .map_err(|err| map_err(Arc::from(err)))??,
                    payload: pl,
                }
            }
            _ => {
                return Err(consistency_db_err("invalid t_log row".to_string()).into());
            }
        };

        items.push(LogEntryRow {
            cursor: LogCursor(get(&row, "id")?),
            run_id,
            log_entry,
            execution_id,
        });
    }

    Ok(ListLogsResponse {
        next_page: items
            .last()
            .map(|item| Pagination::NewerThan {
                length: pagination.length_nonzero(),
                cursor: item.cursor,
                including_cursor: false,
            })
            .unwrap_or(if pagination.is_asc() {
                *pagination // no new results, keep the same cursor
            } else {
                // no prev results, let's start from beginning
                Pagination::NewerThan {
                    length: pagination.length_nonzero(),
                    cursor: LogCursor(i64::MIN),
                    including_cursor: false,
                }
            }),
        prev_page: match items.first() {
            Some(item) => Some(Pagination::OlderThan {
                length: pagination.length_nonzero(),
                cursor: item.cursor,
                including_cursor: false,
            }),
            None if pagination.is_asc() && pagination.cursor() != &LogCursor(i64::MIN) => {
                // asked for a next page that does not exists (yet).
                Some(pagination.invert())
            }
            None => None,
        },
        items,
    })
}

async fn list_deployment_states(
    tx: &Transaction<'_>,
    current_time: Timestamp,
    pagination: Pagination<Option<DeploymentId>>,
    include_deployment_toml: bool,
    execution_counts: DeploymentExecutionCounts,
) -> Result<Vec<DeploymentState>, DbErrorRead> {
    // Helper for numbered params ($1, $2, ...)
    let mut params: Vec<Box<dyn ToSql + Send + Sync>> = Vec::new();
    let mut add_param = |p: Box<dyn ToSql + Send + Sync>| {
        params.push(p);
        format!("${}", params.len())
    };

    let deployment_toml_col = if include_deployment_toml {
        "d.deployment_toml"
    } else {
        "NULL::TEXT AS deployment_toml"
    };

    let include_execution_counts =
        matches!(execution_counts, DeploymentExecutionCounts::Count { .. });
    // Without counts, skip the `COUNT(*) FILTER`s (and the `t_state` join feeding them) and report zeros.
    let (count_cols, count_join) = if let DeploymentExecutionCounts::Count { include_derived } =
        execution_counts
    {
        let p_now = add_param(Box::new(current_time));
        let join_top_level = if include_derived {
            ""
        } else {
            " AND s.is_top_level = true"
        };
        // Outdated executions belong to older deployments, so they are counted outside the join.
        let active_deployment_count = |predicate: &str| {
            let top_level = if include_derived {
                ""
            } else {
                " AND o.is_top_level = true"
            };
            format!(
                "CASE WHEN d.status = 'active' THEN (SELECT COUNT(*) FROM t_state o WHERE {predicate}{top_level}) ELSE 0 END"
            )
        };
        (
            format!(
                "
            COUNT(*) FILTER (WHERE s.state = '{STATE_LOCKED}' AND s.lifecycle = 'active') AS locked,

            COUNT(*) FILTER (
                WHERE s.state = '{STATE_PENDING_AT}'
                  AND s.lifecycle = 'active'
                  AND s.pending_expires_finished <= {p_now}
            ) AS pending,

            COUNT(*) FILTER (
                WHERE s.state = '{STATE_PENDING_AT}'
                  AND s.lifecycle = 'active'
                  AND s.pending_expires_finished > {p_now}
            ) AS scheduled,

            COUNT(*) FILTER (WHERE s.state = '{STATE_BLOCKED_BY_JOIN_SET}' AND s.lifecycle = 'active') AS blocked,

            COUNT(*) FILTER (WHERE s.lifecycle = 'paused') AS paused,

            COUNT(*) FILTER (WHERE s.lifecycle = 'cancelling') AS cancelling,

            COUNT(*) FILTER (
                WHERE s.state = '{STATE_FINISHED}'
                  AND s.result_kind = '{RESULT_KIND_JSON_OK}'::jsonb
            ) AS finished_ok,

            COUNT(*) FILTER (
                WHERE s.state = '{STATE_FINISHED}'
                  AND s.result_kind = '{RESULT_KIND_JSON_ERROR}'::jsonb
            ) AS finished_error,

            COUNT(*) FILTER (
                WHERE s.state = '{STATE_FINISHED}'
                  AND s.result_kind IS NOT NULL
                  AND s.result_kind NOT IN ('{RESULT_KIND_JSON_OK}'::jsonb, '{RESULT_KIND_JSON_ERROR}'::jsonb)
            ) AS finished_execution_failure,

            {outdated} AS outdated,

            {upgrade_failed} AS upgrade_failed,",
                outdated = active_deployment_count(&db_common::outdated_predicate("o")),
                upgrade_failed = active_deployment_count(&db_common::upgrade_failed_predicate("o")),
            ),
            format!(
                "\n        LEFT JOIN t_state s ON s.deployment_id = d.deployment_id{join_top_level}"
            ),
        )
    } else {
        (
            "
            0::BIGINT AS locked,
            0::BIGINT AS pending,
            0::BIGINT AS scheduled,
            0::BIGINT AS blocked,
            0::BIGINT AS paused,
            0::BIGINT AS cancelling,
            0::BIGINT AS finished_ok,
            0::BIGINT AS finished_error,
            0::BIGINT AS finished_execution_failure,
            0::BIGINT AS outdated,
            0::BIGINT AS upgrade_failed,"
                .to_string(),
            String::new(),
        )
    };

    let mut sql = format!(
        "
        SELECT
            d.deployment_id,
            d.description,
            d.digest,
{count_cols}
            {deployment_toml_col},
            d.created_at,
            d.updated_at,
            d.last_active_at,
            d.last_active_app_config_digest,
            d.status
        FROM t_deployment d{count_join}"
    );

    // Pagination
    if let Some(cursor) = pagination.cursor() {
        let p_cursor = add_param(Box::new(cursor.to_string()));
        let p_fallback = add_param(Box::new(deployment_cursor_fallback_updated_at(*cursor)));
        write!(
            sql,
            " WHERE (d.updated_at, d.deployment_id) {rel} (COALESCE((SELECT updated_at FROM t_deployment WHERE deployment_id = {p_cursor}), {p_fallback}), {p_cursor})",
            rel = pagination.rel()
        )
        .expect("writing to string");
    }

    // Grouping + ordering
    // Inner query: fetch rows with cursor-based ordering
    // Outer query: always return results in descending order
    let (inner_order, outer_order) = if pagination.is_desc() {
        ("DESC", "")
    } else {
        ("ASC", "DESC")
    };

    // GROUP BY only needed to collapse the rows multiplied by the `t_state` join.
    if include_execution_counts {
        write!(
            sql,
            " GROUP BY d.deployment_id, d.description, d.digest, d.deployment_toml, d.created_at, d.updated_at, d.last_active_at, d.last_active_app_config_digest, d.status"
        )
        .expect("writing to string");
    }
    write!(
        sql,
        " ORDER BY d.updated_at {inner_order}, d.deployment_id {inner_order} LIMIT {}",
        pagination.length()
    )
    .expect("writing to string");

    let final_sql = if outer_order.is_empty() {
        sql
    } else {
        format!(
            "SELECT * FROM ({sql}) AS sub ORDER BY updated_at {outer_order}, deployment_id {outer_order}"
        )
    };

    let params_refs: Vec<&(dyn ToSql + Sync)> = params
        .iter()
        .map(|p| p.as_ref() as &(dyn ToSql + Sync))
        .collect();

    let rows = tx
        .query(&final_sql, &params_refs)
        .await
        .map_err(DbErrorRead::from)?;

    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let deployment_id: String = get(&row, "deployment_id")?;
        let status_str: String = get::<String, _>(&row, "status")?;
        let status = status_str
            .parse::<DeploymentStatus>()
            .map_err(|e| consistency_db_err(format!("unknown deployment status: {e}")))?;
        result.push(DeploymentState {
            deployment_id: DeploymentId::from_str(&deployment_id).map_err(DbErrorGeneric::from)?,
            description: get::<Option<String>, _>(&row, "description")?,
            digest: deployment_digest_from_pg_row(&row)?,
            locked: u32::try_from(get::<i64, _>(&row, "locked")?).expect("count is never negative"),
            pending: u32::try_from(get::<i64, _>(&row, "pending")?)
                .expect("count is never negative"),
            scheduled: u32::try_from(get::<i64, _>(&row, "scheduled")?)
                .expect("count is never negative"),
            blocked: u32::try_from(get::<i64, _>(&row, "blocked")?)
                .expect("count is never negative"),
            paused: u32::try_from(get::<i64, _>(&row, "paused")?).expect("count is never negative"),
            cancelling: u32::try_from(get::<i64, _>(&row, "cancelling")?)
                .expect("count is never negative"),
            finished_ok: u32::try_from(get::<i64, _>(&row, "finished_ok")?)
                .expect("count is never negative"),
            finished_error: u32::try_from(get::<i64, _>(&row, "finished_error")?)
                .expect("count is never negative"),
            finished_execution_failure: u32::try_from(get::<i64, _>(
                &row,
                "finished_execution_failure",
            )?)
            .expect("count is never negative"),
            outdated: u32::try_from(get::<i64, _>(&row, "outdated")?)
                .expect("count is never negative"),
            upgrade_failed: u32::try_from(get::<i64, _>(&row, "upgrade_failed")?)
                .expect("count is never negative"),
            deployment_toml: get::<Option<String>, _>(&row, "deployment_toml")?,
            created_at: get::<Timestamp, _>(&row, "created_at")?,
            updated_at: get::<Timestamp, _>(&row, "updated_at")?,
            last_active_at: get::<Option<Timestamp>, _>(&row, "last_active_at")?,
            last_active_app_config_digest: get(&row, "last_active_app_config_digest")?,
            status,
        });
    }

    Ok(result)
}

fn parse_response_with_cursor(
    row: &tokio_postgres::Row,
) -> Result<ResponseWithCursor, DbErrorRead> {
    // Postgres BIGINT = i64. `id` is the opaque primary key; `seq` is the public cursor.
    let id = get::<i64, _>(row, "id")?;
    let seq = u32::try_from(get::<i64, _>(row, "seq")?)
        .map_err(|_| consistency_db_err("seq must not be negative"))?;

    let created_at: Timestamp = get(row, "created_at")?;
    let join_set_id_str: String = get(row, "join_set_id")?;
    let join_set_id = JoinSetId::from_str(&join_set_id_str).map_err(DbErrorGeneric::from)?;

    // Extract Optionals
    let delay_id: Option<String> = get(row, "delay_id")?;
    let delay_id = delay_id
        .map(|id| DelayId::from_str(&id))
        .transpose()
        .map_err(DbErrorGeneric::from)?;
    let delay_success: Option<bool> = get(row, "delay_success")?;
    let child_execution_id: Option<String> = get(row, "child_execution_id")?;
    let child_execution_id = child_execution_id
        .map(|id| ExecutionIdDerived::from_str(&id))
        .transpose()
        .map_err(DbErrorGeneric::from)?;
    let finished_version = get::<Option<i64>, _>(row, "finished_version")?
        .map(Version::try_from)
        .transpose()
        .map_err(|_| consistency_db_err("version must be non-negative"))?;
    let json_value: Option<Json<ExecutionRequest>> = get(row, "json_value")?;
    let json_value = json_value.map(|it| it.0);

    let event = match (
        delay_id,
        delay_success,
        child_execution_id,
        finished_version,
        json_value,
    ) {
        (Some(delay_id), Some(delay_success), None, None, None) => JoinSetResponse::DelayFinished {
            delay_id,
            result: delay_success.then_some(()).ok_or(()),
        },
        (None, None, Some(child_execution_id), Some(finished_version), Some(json_val)) => {
            if let ExecutionRequest::Finished { retval: result, .. } = json_val {
                JoinSetResponse::ChildExecutionFinished {
                    child_execution_id,
                    finished_version,
                    result,
                }
            } else {
                error!("Joined log entry must be 'Finished'");
                return Err(consistency_db_err("joined log entry must be 'Finished'").into());
            }
        }
        (delay, delay_success, child, finished, result) => {
            error!(
                "Invalid row in t_join_set_response {id} - {delay:?} {delay_success:?} {child:?} {finished:?} {result:?}",
            );
            return Err(consistency_db_err("invalid row in t_join_set_response").into());
        }
    };

    Ok(ResponseWithCursor {
        cursor: ResponseCursor(seq),
        event: JoinSetResponseEventOuter {
            event: JoinSetResponseEvent { join_set_id, event },
            created_at,
        },
    })
}

/// `component_id` is used to construct the `Locked` event.
/// If `update_component_digest_and_deployment_id` is set, execution state (`t_state`) will be updated to the component's digest and deployment id.
/// This should be true in all cases except for `lock_pending_by_ffqns_auto`, where
/// the digest in `t_state` is only updated after a successful execution upgrade.
#[instrument(level = Level::TRACE, skip_all, fields(%execution_id, %run_id, %executor_id))]
#[expect(clippy::too_many_arguments)]
async fn lock_single_execution(
    tx: &Transaction<'_>,
    created_at: Timestamp,
    component_id: &ComponentId,
    update_component_digest_and_deployment_id: bool,
    deployment_id: DeploymentId,
    execution_id: &ExecutionId,
    run_id: RunId,
    appending_version: &Version,
    executor_id: ExecutorId,
    lock_expires_at: Timestamp,
    retry_config: ComponentRetryConfig,
) -> Result<LockedExecution, DbErrorWrite> {
    trace!("lock_single_execution");

    let tombstoned = tx
        .query_one(
            "SELECT tombstoned FROM t_state WHERE execution_id = $1 FOR UPDATE",
            &[&execution_id.to_string()],
        )
        .await?
        .get::<_, bool>(0);
    if tombstoned {
        return Err(DbErrorWrite::NotFound);
    }

    // Check State
    let combined_state = get_combined_state(tx, execution_id).await?;
    let context_component_digest = if update_component_digest_and_deployment_id {
        component_id.component_digest.clone()
    } else {
        combined_state.execution_with_state.component_digest.clone()
    };
    combined_state
        .execution_with_state
        .pending_state
        .can_append_lock(created_at, executor_id, run_id, lock_expires_at)?;
    let expected_version = combined_state.get_next_version_assert_not_finished();
    check_expected_next_and_appending_version(&expected_version, appending_version)?;

    // Prepare Event
    let locked_event = Locked {
        component_id: component_id.clone(),
        deployment_id,
        executor_id,
        lock_expires_at,
        run_id,
        retry_config,
    };
    let event = ExecutionRequest::Locked(locked_event.clone());

    let event = Json(event);

    // Append to execution_log
    tx.execute(
        "INSERT INTO t_execution_log \
            (execution_id, created_at, json_value, version, variant) \
            VALUES ($1, $2, $3, $4, $5)",
        &[
            &execution_id.to_string(),
            &created_at,
            &event,
            &i64::from(appending_version.0),
            &event.0.variant(),
        ],
    )
    .await
    .map_err(|err| {
        DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::IllegalState {
            reason: "cannot lock".into(),
            context: SpanTrace::capture(),
            source: Some(Arc::new(err)),
            loc: Location::caller(),
        })
    })?;

    let responses = list_responses(tx, execution_id, None, None).await?;
    trace!("Responses: {responses:?}");

    // Update t_state
    let intermittent_event_count = update_state_locked_get_intermittent_event_count(
        tx,
        execution_id,
        created_at,
        update_component_digest_and_deployment_id.then_some(deployment_id),
        update_component_digest_and_deployment_id.then_some(&component_id.component_digest),
        executor_id,
        run_id,
        lock_expires_at,
        appending_version,
        retry_config,
    )
    .await?;

    // Fetch History
    // Fetch event_history and `Created` event.
    let rows = tx
        .query(
            "SELECT json_value, version FROM t_execution_log WHERE \
                execution_id = $1 AND (variant = $2 OR variant = $3) \
                ORDER BY version",
            &[
                &execution_id.to_string(),
                &DUMMY_CREATED.variant(),
                &DUMMY_HISTORY_EVENT.variant(),
            ],
        )
        .await
        .map_err(DbErrorGeneric::from)?;

    let mut events: VecDeque<ExecutionEvent> = VecDeque::new();

    for row in rows {
        let event: Json<ExecutionRequest> = get(&row, "json_value")?;
        let event = event.0;

        let version: i64 = get(&row, "version")?;
        let version = Version::try_from(version)
            .map_err(|_| consistency_db_err("version must be non-negative"))?;

        events.push_back(ExecutionEvent {
            created_at: Timestamp::UNIX_EPOCH, // not used, only the inner event and version
            event,
            backtrace_id: None,
            version,
        });
    }

    // Extract Created Event
    let Some(ExecutionRequest::Created(Created {
        ffqn,
        params,
        parent,
        metadata,
        max_persisted_value_size_bytes,
        ..
    })) = events.pop_front().map(|outer| outer.event)
    else {
        error!("Execution log must contain at least `Created` event");
        return Err(consistency_db_err("execution log must contain `Created` event").into());
    };

    // Extract History Events
    let mut event_history = Vec::new();
    for ExecutionEvent { event, version, .. } in events {
        if let ExecutionRequest::HistoryEvent { event } = event {
            event_history.push((event, version));
        } else {
            error!("Rows can only contain `Created` and `HistoryEvent` event kinds");
            return Err(consistency_db_err(
                "rows can only contain `Created` and `HistoryEvent` event kinds",
            )
            .into());
        }
    }

    Ok(LockedExecution {
        execution_id: execution_id.clone(),
        metadata,
        component_digest: context_component_digest,
        next_version: appending_version.increment(),
        ffqn,
        params,
        event_history,
        responses,
        parent,
        intermittent_event_count,
        locked_event,
        max_persisted_value_size_bytes,
    })
}

async fn count_join_next(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    join_set_id: &JoinSetId,
) -> Result<u32, DbErrorRead> {
    let row = tx
            .query_one(
                "SELECT COUNT(*) as count FROM t_execution_log WHERE execution_id = $1 AND join_set_id = $2 \
                AND history_event_type = $3",
                &[
                    &execution_id.to_string(),
                    &join_set_id.to_string(),
                    &HISTORY_EVENT_TYPE_JOIN_NEXT,
                ],
            )
            .await
            .map_err(DbErrorRead::from)?;

    let count = u32::try_from(get::<i64, _>(&row, "count")?).expect("COUNT cannot be negative");
    Ok(count)
}

async fn nth_response(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    join_set_id: &JoinSetId,
    skip_rows: u32,
) -> Result<Option<ResponseWithCursor>, DbErrorRead> {
    let row = tx
            .query_opt(
                "SELECT r.id, r.seq, r.created_at, r.join_set_id, \
                 r.delay_id, r.delay_success, \
                 r.child_execution_id, r.finished_version, l.json_value \
                 FROM t_join_set_response r LEFT OUTER JOIN t_execution_log l ON r.child_execution_id = l.execution_id \
                 WHERE \
                 r.execution_id = $1 AND r.join_set_id = $2 AND \
                 ( \
                 r.finished_version = l.version \
                 OR \
                 r.child_execution_id IS NULL \
                 ) \
                 ORDER BY seq \
                 LIMIT 1 OFFSET $3",
                 &[
                     &execution_id.to_string(),
                     &join_set_id.to_string(),
                     &i64::from(skip_rows),
                 ]
            )
            .await
            .map_err(DbErrorRead::from)?;

    match row {
        Some(r) => Ok(Some(parse_response_with_cursor(&r)?)),
        None => Ok(None),
    }
}

#[instrument(level = Level::TRACE, skip_all, fields(%execution_id))]
async fn append(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    req: AppendRequest,
    appending_version: Version,
) -> Result<(AppendResponse, AppendNotifier), DbErrorWrite> {
    if matches!(req.event, ExecutionRequest::Created(_)) {
        return Err(DbErrorWrite::NonRetriable(
            DbErrorWriteNonRetriable::ValidationFailed(
                "cannot append `Created` event - use `create` instead".into(),
            ),
        ));
    }

    if let AppendRequest {
        event:
            ExecutionRequest::Locked(Locked {
                component_id,
                deployment_id,
                executor_id,
                run_id,
                lock_expires_at,
                retry_config,
            }),
        created_at,
    } = req
    {
        return lock_single_execution(
            tx,
            created_at,
            &component_id,
            true, // update_component_digest
            deployment_id,
            execution_id,
            run_id,
            &appending_version,
            executor_id,
            lock_expires_at,
            retry_config,
        )
        .await
        .map(|locked_execution| (locked_execution.next_version, AppendNotifier::default()));
    }

    let combined_state = get_combined_state(tx, execution_id).await?;
    // Manual advance is the only path that appends ordinary workflow events while the
    // execution is paused. Recheck its root in every committing transaction so a
    // concurrent admin tombstone stops the next captured write. Already-locked work
    // deliberately remains allowed to finish after its root is tombstoned.
    if matches!(
        combined_state.execution_with_state.pending_state,
        PendingState::Paused(_)
    ) {
        require_live_root(tx, execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
    }
    if combined_state
        .execution_with_state
        .pending_state
        .is_finished()
    {
        debug!("Execution is already finished");
        return Err(DbErrorWrite::NonRetriable(
            DbErrorWriteNonRetriable::AlreadyFinished,
        ));
    }

    check_expected_next_and_appending_version(
        &combined_state.get_next_version_assert_not_finished(),
        &appending_version,
    )?;

    let event = Json(req.event);

    // Insert into t_execution_log
    tx.execute(
            "INSERT INTO t_execution_log (execution_id, created_at, json_value, version, variant, join_set_id) \
             VALUES ($1, $2, $3, $4, $5, $6)",
            &[
                &execution_id.to_string(),
                &req.created_at,
                &event,
                &i64::from(appending_version.0),
                &event.0.variant(),
                &event.0.join_set_id().map(std::string::ToString::to_string),
            ],
        )
        .await?;

    // Calculate current pending state
    match &event.0 {
        ExecutionRequest::Created(_) => {
            unreachable!("handled in the caller")
        }

        ExecutionRequest::Locked { .. } => {
            unreachable!("handled above")
        }

        ExecutionRequest::TemporarilyFailed {
            backoff_expires_at, ..
        }
        | ExecutionRequest::TemporarilyTimedOut {
            backoff_expires_at, ..
        } => {
            let (next_version, notifier) = update_state_pending_after_event_appended(
                tx,
                execution_id,
                req.created_at,
                &appending_version,
                PendingAfterEventUpdate {
                    scheduled_at: *backoff_expires_at,
                    intermittent_failure: true,
                    component_input_digest: combined_state.execution_with_state.component_digest,
                },
            )
            .await?;
            return Ok((next_version, notifier));
        }

        ExecutionRequest::Unlocked(unlocked) => {
            match &combined_state.execution_with_state.pending_state {
                PendingState::PendingAt(pending_at)
                    if unlocked.unlocked_at >= pending_at.scheduled_at =>
                // proposed unlock is equal or later than pending_at, no need to write it.
                {
                    return Err(DbErrorWrite::NonRetriable(
                        DbErrorWriteNonRetriable::UnlockedCannotBeAppended("pending"),
                    ));
                }
                PendingState::Locked(_) | PendingState::PendingAt(_) => {
                    let (next_version, notifier) = update_state_unlocked_from_locked(
                        tx,
                        execution_id,
                        req.created_at,
                        combined_state.execution_with_state.component_digest,
                        unlocked.unlocked_at,
                        &appending_version,
                    )
                    .await?;
                    return Ok((next_version, notifier));
                }
                PendingState::BlockedByJoinSet(blocked) => {
                    debug!(
                        "blocked: {blocked:?}, setting lock_expires_at to {}",
                        unlocked.unlocked_at
                    );
                    return Ok((
                        update_state_blocked(
                            tx,
                            execution_id,
                            req.created_at,
                            &appending_version,
                            &blocked.join_set_id,
                            unlocked.unlocked_at, // Update `lock_expires_at`
                            blocked.closing,
                        )
                        .await?,
                        AppendNotifier::default(),
                    ));
                }
                PendingState::Paused(_) => {
                    return Err(DbErrorWrite::NonRetriable(
                        DbErrorWriteNonRetriable::UnlockedCannotBeAppended("paused"),
                    ));
                }
                PendingState::Cancelling(_) => {
                    return Err(DbErrorWrite::NonRetriable(
                        DbErrorWriteNonRetriable::UnlockedCannotBeAppended("cancelling"),
                    ));
                }
                PendingState::Finished(_) => {
                    unreachable!("handled above");
                }
            }
        }

        ExecutionRequest::ComponentUpgradeFinished {
            component_digest,
            deployment_id,
            outcome,
        } => match outcome {
            ComponentUpgradeOutcome::Success { .. } => {
                let next_version = update_state_component_upgrade_finished_success(
                    tx,
                    execution_id,
                    req.created_at,
                    component_digest,
                    *deployment_id,
                    &appending_version,
                )
                .await?;
                return Ok((next_version, AppendNotifier::default()));
            }
            ComponentUpgradeOutcome::Failed { .. } => {
                let next_version = update_state_component_upgrade_finished_failed(
                    tx,
                    execution_id,
                    req.created_at,
                    component_digest,
                    &appending_version,
                )
                .await?;
                return Ok((next_version, AppendNotifier::default()));
            }
        },

        ExecutionRequest::Paused => {
            match &combined_state.execution_with_state.pending_state {
                PendingState::Finished { .. } => {
                    unreachable!("handled above");
                }
                PendingState::Locked(..) => {
                    return Err(DbErrorWriteNonRetriable::IllegalState {
                        reason:
                            "cannot append Paused event when execution is locked; use pause_execution"
                                .into(),
                        context: SpanTrace::capture(),
                        source: None,
                        loc: Location::caller(),
                    }
                    .into());
                }
                PendingState::Paused(..) => {
                    return Err(DbErrorWriteNonRetriable::IllegalState {
                        reason: "cannot pause, execution is already paused".into(),
                        context: SpanTrace::capture(),
                        source: None,
                        loc: Location::caller(),
                    }
                    .into());
                }
                PendingState::Cancelling(..) => {
                    return Err(DbErrorWriteNonRetriable::IllegalState {
                        reason: "cannot pause, execution is cancelling".into(),
                        context: SpanTrace::capture(),
                        source: None,
                        loc: Location::caller(),
                    }
                    .into());
                }
                _ => {}
            }
            let next_version =
                update_state_paused(tx, execution_id, req.created_at, &appending_version, true)
                    .await?;
            return Ok((next_version, AppendNotifier::default()));
        }

        ExecutionRequest::Unpaused => {
            if !combined_state
                .execution_with_state
                .pending_state
                .is_paused()
            {
                return Err(DbErrorWriteNonRetriable::IllegalState {
                    reason: "cannot unpause, execution is not paused".into(),
                    context: SpanTrace::capture(),
                    source: None,
                    loc: Location::caller(),
                }
                .into());
            }
            let next_version =
                update_state_paused(tx, execution_id, req.created_at, &appending_version, false)
                    .await?;
            return Ok((next_version, AppendNotifier::default()));
        }

        ExecutionRequest::CancellationRequested => {
            match &combined_state.execution_with_state.pending_state {
                PendingState::Finished { .. } => {
                    unreachable!("handled above");
                }
                PendingState::Cancelling(..) => {
                    return Err(DbErrorWriteNonRetriable::IllegalState {
                        reason: "cannot append CancellationRequested event, execution is already cancelling".into(),
                        context: SpanTrace::capture(),
                        source: None,
                        loc: Location::caller(),
                    }
                    .into());
                }
                // Paused executions are never running; a locked activity keeps its lock
                // until teardown or lease expiry; a locked workflow's run is fenced by
                // this event's version bump.
                PendingState::PendingAt(..)
                | PendingState::BlockedByJoinSet(..)
                | PendingState::Paused(..)
                | PendingState::Locked(..) => {}
            }
            let next_version =
                update_state_cancelling(tx, execution_id, req.created_at, &appending_version)
                    .await?;
            return Ok((next_version, AppendNotifier::default()));
        }

        ExecutionRequest::Finished { retval, .. } => {
            update_state_finished(
                tx,
                execution_id,
                &appending_version,
                req.created_at,
                PendingStateFinishedResultKind::from(retval),
            )
            .await?;
            return Ok((
                appending_version,
                AppendNotifier {
                    pending_at: None,
                    execution_finished: Some(NotifierExecutionFinished {
                        execution_id: execution_id.clone(),
                        retval: retval.clone(),
                    }),
                    response: None,
                },
            ));
        }

        ExecutionRequest::HistoryEvent {
            event:
                HistoryEvent::JoinSetCreate { .. }
                | HistoryEvent::JoinSetRequest {
                    request: JoinSetRequest::ChildExecutionRequest { .. },
                    ..
                }
                | HistoryEvent::Persist { .. }
                | HistoryEvent::Schedule { .. }
                | HistoryEvent::Stub { .. }
                | HistoryEvent::JoinNextTooMany { .. }
                | HistoryEvent::JoinNextTry { .. },
        } => {
            return Ok((
                bump_state_next_version(tx, execution_id, req.created_at, &appending_version, None)
                    .await?,
                AppendNotifier::default(),
            ));
        }

        ExecutionRequest::HistoryEvent {
            event:
                HistoryEvent::JoinSetRequest {
                    join_set_id,
                    request:
                        JoinSetRequest::DelayRequest {
                            delay_id,
                            expires_at,
                            paused,
                            ..
                        },
                },
        } => {
            return Ok((
                bump_state_next_version(
                    tx,
                    execution_id,
                    req.created_at,
                    &appending_version,
                    Some(DelayReq {
                        join_set_id: join_set_id.clone(),
                        delay_id: delay_id.clone(),
                        expires_at: *expires_at,
                        paused: *paused,
                    }),
                )
                .await?,
                AppendNotifier::default(),
            ));
        }

        ExecutionRequest::HistoryEvent {
            event:
                HistoryEvent::JoinNext {
                    join_set_id,
                    run_expires_at,
                    closing,
                    requested_ffqn: _,
                },
        } => {
            // Did the response arrive already?
            let join_next_count = count_join_next(tx, execution_id, join_set_id).await?;

            // Fetch the response corresponding to this JoinNext (skip n-1)
            let nth_response =
                nth_response(tx, execution_id, join_set_id, join_next_count - 1).await?;

            trace!("join_next_count: {join_next_count}, nth_response: {nth_response:?}");
            assert!(join_next_count > 0);

            if let Some(ResponseWithCursor {
                event:
                    JoinSetResponseEventOuter {
                        created_at: nth_created_at,
                        ..
                    },
                cursor: _,
            }) = nth_response
            {
                let scheduled_at = std::cmp::max(*run_expires_at, nth_created_at);
                let (next_version, notifier) = update_state_pending_after_event_appended(
                    tx,
                    execution_id,
                    req.created_at,
                    &appending_version,
                    PendingAfterEventUpdate {
                        scheduled_at,
                        intermittent_failure: false,
                        component_input_digest: combined_state
                            .execution_with_state
                            .component_digest,
                    },
                )
                .await?;
                return Ok((next_version, notifier));
            }

            return Ok((
                update_state_blocked(
                    tx,
                    execution_id,
                    req.created_at,
                    &appending_version,
                    join_set_id,
                    *run_expires_at,
                    *closing,
                )
                .await?,
                AppendNotifier::default(),
            ));
        }
    }
}

async fn lock_join_set_response_append_order(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<(), DbErrorWrite> {
    tx.execute(
        "SELECT pg_advisory_xact_lock($1, hashtext($2))",
        &[&JOIN_SET_RESPONSE_LOCK_NAMESPACE, &execution_id.to_string()],
    )
    .await?;
    Ok(())
}

async fn live_ancillary_roots(
    tx: &Transaction<'_>,
    execution_ids: impl Iterator<Item = ExecutionId>,
) -> Result<HashSet<ExecutionId>, DbErrorWrite> {
    let mut roots = execution_ids
        .map(|id| ExecutionId::TopLevel(id.get_top_level()))
        .collect::<Vec<_>>();
    roots.sort();
    roots.dedup();
    let mut live = HashSet::new();
    for root in roots {
        let row = tx
            .query_opt(
                "SELECT tombstoned FROM t_state WHERE execution_id = $1 AND is_top_level = TRUE FOR SHARE",
                &[&root.to_string()],
            )
            .await?;
        if row.is_some_and(|row| !row.get::<_, bool>(0)) {
            live.insert(root);
        }
    }
    Ok(live)
}

async fn require_live_root(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<(), DbErrorRead> {
    let root = ExecutionId::TopLevel(execution_id.get_top_level());
    let live = tx
        .query_opt(
            "SELECT NOT tombstoned FROM t_state WHERE execution_id = $1 AND is_top_level = TRUE",
            &[&root.to_string()],
        )
        .await?
        .is_some_and(|row| row.get::<_, bool>(0));
    if live {
        Ok(())
    } else {
        Err(DbErrorRead::NotFound)
    }
}

async fn reject_tombstoned_root(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<(), DbErrorRead> {
    let root = ExecutionId::TopLevel(execution_id.get_top_level());
    let tombstoned = tx
        .query_opt(
            "SELECT tombstoned FROM t_state WHERE execution_id = $1 AND is_top_level = TRUE",
            &[&root.to_string()],
        )
        .await?
        .is_some_and(|row| row.get::<_, bool>(0));
    if tombstoned {
        Err(DbErrorRead::NotFound)
    } else {
        Ok(())
    }
}

async fn append_response(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    event: JoinSetResponseEventOuter,
) -> Result<AppendNotifier, DbErrorWrite> {
    lock_join_set_response_append_order(tx, execution_id).await?;

    let join_set_id = &event.event.join_set_id;

    let (delay_id, delay_success) = match &event.event.event {
        JoinSetResponse::DelayFinished { delay_id, result } => {
            (Some(delay_id.to_string()), Some(result.is_ok()))
        }
        JoinSetResponse::ChildExecutionFinished { .. } => (None, None),
    };

    let (child_execution_id, finished_version) = match &event.event.event {
        JoinSetResponse::ChildExecutionFinished {
            child_execution_id,
            finished_version,
            result: _,
        } => (
            Some(child_execution_id.to_string()),
            Some(i64::from(finished_version.0)),
        ),
        JoinSetResponse::DelayFinished { .. } => (None, None),
    };

    // The advisory lock above serializes response appends per parent execution, which
    // this insert relies on twice. Uniqueness of `seq` is enforced by the
    // (execution_id, seq) index, but serializing MAX(seq)+1 avoids siblings racing and
    // losing an insert to a unique-violation conflict. More importantly, it forces
    // per-execution appends to commit in `seq` order, so a watermark reader
    // (get_responses_after, seq > cursor) can never see seq=N+1 before seq=N commits and
    // skip a response during replay.
    let row = tx.query_one(
            "INSERT INTO t_join_set_response (execution_id, created_at, join_set_id, delay_id, delay_success, child_execution_id, finished_version, seq) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, \
             (SELECT COALESCE(MAX(seq), 0) + 1 FROM t_join_set_response WHERE execution_id = $1)) RETURNING seq",
             &[
                 &execution_id.to_string(),
                 &event.created_at,
                 &join_set_id.to_string(),
                 &delay_id,
                 &delay_success,
                 &child_execution_id,
                 &finished_version,
             ]
        ).await?;
    let cursor = ResponseCursor(
        u32::try_from(get::<i64, _>(&row, 0)?)
            .map_err(|_| consistency_db_err("t_join_set_response.seq must not be negative"))?,
    );
    // if the execution is going to be unblocked by this response...
    let combined_state = get_combined_state(tx, execution_id).await?;
    debug!("previous_pending_state: {combined_state:?}");

    // A cancelling execution is finished by the cancellation driver; it is never
    // picked up by executors again, so do not unblock or notify it.
    let mut notifier = if let PendingStateMerged::BlockedByJoinSet {
        state:
            PendingStateBlockedByJoinSet {
                join_set_id: found_join_set_id,
                lock_expires_at, // Set to a future time if the worker is keeping the execution warm waiting for the result.
                closing: _,
            },
        lifecycle: Lifecycle::Active | Lifecycle::Paused,
    } =
        PendingStateMerged::from(combined_state.execution_with_state.pending_state)
        && *join_set_id == found_join_set_id
    {
        let scheduled_at = std::cmp::max(lock_expires_at, event.created_at);
        // Unblock the state.
        update_state_pending_after_response_appended(
            tx,
            execution_id,
            event.created_at,
            scheduled_at,
            combined_state.execution_with_state.component_digest,
        )
        .await?
    } else {
        AppendNotifier::default()
    };

    if let JoinSetResponseEvent {
        join_set_id,
        event:
            JoinSetResponse::DelayFinished {
                delay_id,
                result: _,
            },
    } = &event.event
    {
        debug!(%join_set_id, %delay_id, "Deleting from `t_delay`");
        tx.execute(
            "DELETE FROM t_delay WHERE execution_id = $1 AND join_set_id = $2 AND delay_id = $3",
            &[
                &execution_id.to_string(),
                &join_set_id.to_string(),
                &delay_id.to_string(),
            ],
        )
        .await?;
    }

    notifier.response = Some((execution_id.clone(), ResponseWithCursor { cursor, event }));
    Ok(notifier)
}

async fn append_backtrace(
    tx: &Transaction<'_>,
    backtrace_info: &BacktraceInfo,
) -> Result<u64, DbErrorWrite> {
    // Compute hash for deduplication
    let backtrace_hash = backtrace_info.wasm_backtrace.hash();

    // Insert into t_wasm_backtrace if not already present
    tx.execute(
        "INSERT INTO t_wasm_backtrace (backtrace_hash, wasm_backtrace) \
         VALUES ($1, $2) \
         ON CONFLICT (backtrace_hash) DO NOTHING",
        &[
            &backtrace_hash.as_slice(),
            &Json(&backtrace_info.wasm_backtrace),
        ],
    )
    .await?;

    // Insert into t_execution_backtrace referencing the hash
    tx.execute(
        "INSERT INTO t_execution_backtrace \
         (execution_id, component_id, version_min_including, version_max_excluding, backtrace_hash) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (execution_id, version_min_including, version_max_excluding) DO NOTHING",
        &[
            &backtrace_info.execution_id.to_string(),
            &Json(&backtrace_info.component_id),
            &i64::from(backtrace_info.version_min_including.0),
            &i64::from(backtrace_info.version_max_excluding.0),
            &backtrace_hash.as_slice(),
        ],
    )
    .await
    .map_err(DbErrorWrite::from)
}

async fn append_log(tx: &Transaction<'_>, row: &LogInfoAppendRow) -> Result<(), DbErrorWrite> {
    let (level, message, stream_type, payload, created_at) = match &row.log_entry {
        LogEntry::Log {
            created_at,
            level,
            message,
        } => (
            Some(*level as i32),
            Some(message.as_str()),
            None::<i32>,
            None::<&[u8]>,
            created_at,
        ),
        LogEntry::Stream {
            created_at,
            payload,
            stream_type,
        } => (
            None::<i32>,
            None::<&str>,
            Some(*stream_type as i32),
            Some(payload.as_slice()),
            created_at,
        ),
    };

    tx.execute(
        "INSERT INTO t_log (
            execution_id,
            run_id,
            created_at,
            level,
            message,
            stream_type,
            payload
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        &[
            &row.execution_id.to_string(),
            &row.run_id.to_string(),
            &created_at,
            &level,
            &message,
            &stream_type,
            &payload,
        ],
    )
    .await?;

    Ok(())
}

async fn get_execution_log(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<concepts::storage::ExecutionLog, DbErrorRead> {
    let rows = tx
        .query(
            "SELECT created_at, json_value, version FROM t_execution_log WHERE \
                 execution_id = $1 ORDER BY version",
            &[&execution_id.to_string()],
        )
        .await
        .map_err(DbErrorRead::from)?;

    if rows.is_empty() {
        return Err(DbErrorRead::NotFound);
    }

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let created_at: Timestamp = get(&row, "created_at")?;
        let event: Json<ExecutionRequest> = get(&row, "json_value")?;
        let event = event.0;
        let version: i64 = get(&row, "version")?;
        let version = Version::try_from(version)
            .map_err(|_| consistency_db_err("version must be non-negative"))?;

        events.push(ExecutionEvent {
            created_at,
            event,
            backtrace_id: None,
            version,
        });
    }

    let combined_state = get_combined_state(tx, execution_id).await?;
    let responses = list_responses(tx, execution_id, None, None).await?;

    Ok(concepts::storage::ExecutionLog {
        execution_id: execution_id.clone(),
        events,
        responses,
        next_version: combined_state.get_next_version_or_finished(),
        pending_state: combined_state.execution_with_state.pending_state,
        component_digest: combined_state.execution_with_state.component_digest,
        component_type: combined_state.execution_with_state.component_type,
        deployment_id: combined_state.execution_with_state.deployment_id,
    })
}

async fn get_max_version(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<Version, DbErrorRead> {
    let row = tx
        .query_one(
            "SELECT MAX(version) as version FROM t_execution_log WHERE execution_id = $1",
            &[&execution_id.to_string()],
        )
        .await?;
    let max_version: i64 = get(&row, "version")?;
    let max_version = Version::try_from(max_version)
        .map_err(|_| consistency_db_err("version must be non-negative"))?;
    Ok(max_version)
}

async fn get_max_response_cursor(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<ResponseCursor, DbErrorRead> {
    let row = tx
        .query_one(
            "SELECT MAX(seq) as seq FROM t_join_set_response WHERE execution_id = $1",
            &[&execution_id.to_string()],
        )
        .await?;
    // Assume the execution exists and has no responses
    let max_cursor = get::<Option<i64>, _>(&row, "seq")?.unwrap_or_default();
    let max_cursor = ResponseCursor(
        u32::try_from(max_cursor).map_err(|_| consistency_db_err("seq must not be negative"))?,
    );
    Ok(max_cursor)
}

async fn list_execution_events(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    pagination: Pagination<VersionType>,
    include_backtrace_id: bool,
) -> Result<Vec<ExecutionEvent>, DbErrorRead> {
    let mut params: Vec<Box<dyn ToSql + Send + Sync>> = Vec::new();
    let mut add_param = |p: Box<dyn ToSql + Send + Sync>| {
        params.push(p);
        format!("${}", params.len())
    };

    let p_execution_id = add_param(Box::new(execution_id.to_string()));

    let (cursor, length, rel, is_desc) = match &pagination {
        Pagination::NewerThan {
            cursor,
            length,
            including_cursor,
        } => (
            *cursor,
            *length,
            if *including_cursor { ">=" } else { ">" },
            false,
        ),
        Pagination::OlderThan {
            cursor,
            length,
            including_cursor,
        } => (
            *cursor,
            *length,
            if *including_cursor { "<=" } else { "<" },
            true,
        ),
    };
    let p_cursor = add_param(Box::new(i64::from(cursor)));
    let p_limit = add_param(Box::new(i64::from(length.get())));

    let base_select = if include_backtrace_id {
        format!(
            "SELECT
                log.created_at,
                log.json_value,
                log.version,
                bt.version_min_including AS backtrace_id
            FROM
                t_execution_log AS log
            LEFT OUTER JOIN
                t_execution_backtrace AS bt ON log.execution_id = bt.execution_id
                                AND log.version >= bt.version_min_including
                                AND log.version < bt.version_max_excluding
            WHERE
                log.execution_id = {p_execution_id}
                AND log.version {rel} {p_cursor}"
        )
    } else {
        format!(
            "SELECT
                created_at, json_value, NULL::BIGINT as backtrace_id, version
            FROM t_execution_log WHERE
                execution_id = {p_execution_id} AND version {rel} {p_cursor}"
        )
    };

    let order = if is_desc { "DESC" } else { "ASC" };
    let mut sql = format!("{base_select} ORDER BY version {order} LIMIT {p_limit}");

    // Re-order to ascending for consistent oldest-to-newest results
    if is_desc {
        sql = format!("SELECT * FROM ({sql}) AS sub ORDER BY version ASC");
    }

    let params_refs: Vec<&(dyn ToSql + Sync)> = params
        .iter()
        .map(|p| p.as_ref() as &(dyn ToSql + Sync))
        .collect();

    let rows = tx
        .query(&sql, &params_refs)
        .await
        .map_err(DbErrorRead::from)?;

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let created_at: Timestamp = get(&row, "created_at")?;
        let backtrace_id = get::<Option<i64>, _>(&row, "backtrace_id")?
            .map(Version::try_from)
            .transpose()
            .map_err(|_| consistency_db_err("version must be non-negative"))?;

        let version = get::<i64, _>(&row, "version")?;
        let version = Version::new(
            VersionType::try_from(version)
                .map_err(|_| consistency_db_err("version must be non-negative"))?,
        );
        let event_req: Json<ExecutionRequest> = get(&row, "json_value")?;
        let event_req = event_req.0;

        events.push(ExecutionEvent {
            created_at,
            event: event_req,
            backtrace_id,
            version,
        });
    }
    Ok(events)
}

async fn get_execution_event(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    version: VersionType,
) -> Result<ExecutionEvent, DbErrorRead> {
    let row = tx
        .query_one(
            "SELECT created_at, json_value, version FROM t_execution_log WHERE \
                 execution_id = $1 AND version = $2",
            &[&execution_id.to_string(), &i64::from(version)],
        )
        .await?;

    let created_at: Timestamp = get(&row, "created_at")?;
    let json_val: Json<ExecutionRequest> = get(&row, "json_value")?;
    let version = get::<i64, _>(&row, "version")?;
    let version = Version::try_from(version)
        .map_err(|_| consistency_db_err("version must be non-negative"))?;
    let event = json_val.0;

    Ok(ExecutionEvent {
        created_at,
        event,
        backtrace_id: None,
        version,
    })
}

async fn get_last_execution_event(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<ExecutionEvent, DbErrorRead> {
    let row = tx
        .query_one(
            "SELECT created_at, json_value, version FROM t_execution_log WHERE \
                 execution_id = $1 ORDER BY version DESC LIMIT 1",
            &[&execution_id.to_string()],
        )
        .await?;

    let created_at: Timestamp = get(&row, "created_at")?;
    let event: Json<ExecutionRequest> = get(&row, "json_value")?;
    let event = event.0;
    let version: i64 = get(&row, "version")?;
    let version = Version::try_from(version)
        .map_err(|_| consistency_db_err("version must be non-negative"))?;

    Ok(ExecutionEvent {
        created_at,
        event,
        backtrace_id: None,
        version,
    })
}

async fn delay_response(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    delay_id: &DelayId,
) -> Result<Option<bool>, DbErrorRead> {
    let row = tx
        .query_opt(
            "SELECT delay_success \
                 FROM t_join_set_response \
                 WHERE \
                 execution_id = $1 AND delay_id = $2",
            &[&execution_id.to_string(), &delay_id.to_string()],
        )
        .await?;

    match row {
        Some(r) => Ok(Some(get::<bool, _>(&r, "delay_success")?)),
        None => Ok(None),
    }
}

#[instrument(level = Level::TRACE, skip_all)]
async fn get_responses_after(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    last_response: ResponseCursor,
) -> Result<Vec<ResponseWithCursor>, DbErrorRead> {
    let rows = tx
            .query(
                "SELECT r.id, r.seq, r.created_at, r.join_set_id, \
                 r.delay_id, r.delay_success, \
                 r.child_execution_id, r.finished_version, child.json_value \
                 FROM t_join_set_response r LEFT OUTER JOIN t_execution_log child ON r.child_execution_id = child.execution_id \
                 WHERE \
                 r.seq > $1 AND \
                 r.execution_id = $2 AND \
                 ( \
                 r.finished_version = child.version \
                 OR \
                 r.child_execution_id IS NULL \
                 ) \
                 ORDER BY seq \
                 ",
                 &[
                     &i64::from(last_response.0),
                     &execution_id.to_string(),
                 ]
            )
            .await?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let resp = parse_response_with_cursor(&row)?;
        results.push(resp);
    }
    Ok(results)
}

async fn get_pending_of_single_ffqn(
    tx: &Transaction<'_>,
    batch_size: u32,
    pending_at_or_sooner: Timestamp,
    ffqn: &FunctionFqn,
    select_strategy: SelectStrategy,
) -> Result<Vec<(ExecutionId, Version)>, ()> {
    let rows = tx
        .query(
            &format!(
                "{} {} LIMIT $3",
                polling::PENDING_BY_FFQN,
                if select_strategy == SelectStrategy::LockForUpdate {
                    "FOR UPDATE SKIP LOCKED"
                } else {
                    ""
                }
            ),
            &[
                &pending_at_or_sooner,
                &ffqn.to_string(),
                &(i64::from(batch_size)),
            ],
        )
        .await
        .map_err(|err| {
            warn!("Ignoring consistency error {err:?}");
        })?;

    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let unpack = || -> Result<(ExecutionId, Version), DbErrorGeneric> {
            let eid_str: String = get(&row, "execution_id")?;
            let corresponding_version: i64 = get(&row, "corresponding_version")?;
            let corresponding_version = Version::try_from(corresponding_version)
                .map_err(|_| consistency_db_err("version must be non-negative"))?;

            if let Ok(eid) = ExecutionId::from_str(&eid_str) {
                return Ok((eid, corresponding_version.increment()));
            }
            Err(consistency_db_err("invalid execution_id"))
        };

        match unpack() {
            Ok(val) => result.push(val),
            Err(err) => warn!("Ignoring corrupted row in pending check: {err:?}"),
        }
    }
    Ok(result)
}

/// Get executions and their next versions
async fn get_pending_by_ffqns(
    tx: &Transaction<'_>,
    batch_size: u32,
    pending_at_or_sooner: Timestamp,
    ffqns: &[FunctionFqn],
    select_strategy: SelectStrategy,
) -> Result<Vec<(ExecutionId, Version)>, DbErrorGeneric> {
    let batch_size = usize::try_from(batch_size).expect("16 bit systems are unsupported");
    let mut execution_ids_versions = Vec::with_capacity(batch_size);

    for ffqn in ffqns {
        let needed = batch_size - execution_ids_versions.len();
        if needed == 0 {
            break;
        }
        let needed =
            u32::try_from(needed).expect("`batch_size`:u32 - usize cannot overflow an u32");
        if let Ok(execs) =
            get_pending_of_single_ffqn(tx, needed, pending_at_or_sooner, ffqn, select_strategy)
                .await
        {
            execution_ids_versions.extend(execs);
        }
    }

    Ok(execution_ids_versions)
}

async fn get_pending_by_ffqns_auto(
    tx: &Transaction<'_>,
    batch_size: u32,
    pending_at_or_sooner: Timestamp,
    ffqns: &[FunctionFqn],
    current_digest: &ComponentDigest,
    select_strategy: SelectStrategy,
) -> Result<Vec<(ExecutionId, Version)>, DbErrorGeneric> {
    let batch_size = usize::try_from(batch_size).expect("16 bit systems are unsupported");
    let mut execution_ids_versions = Vec::with_capacity(batch_size);

    for ffqn in ffqns {
        let needed = batch_size - execution_ids_versions.len();
        if needed == 0 {
            break;
        }
        let rows = tx
            .query(
                &format!(
                    "{} {} LIMIT $4",
                    polling::PENDING_BY_FFQN_AUTO,
                    if select_strategy == SelectStrategy::LockForUpdate {
                        "FOR UPDATE SKIP LOCKED"
                    } else {
                        ""
                    }
                ),
                &[
                    &pending_at_or_sooner,                                                     // $1
                    &ffqn.to_string(),                                                         // $2
                    &current_digest,                                                           // $3
                    &i64::try_from(needed).expect("`needed` is <= `batch_size` which is u32"), // $4
                ],
            )
            .await
            .map_err(DbErrorGeneric::from)?;

        for row in rows {
            let eid_str: String = get(&row, "execution_id")?;
            let corresponding_version: i64 = get(&row, "corresponding_version")?;
            let corresponding_version = Version::try_from(corresponding_version)
                .map_err(|_| consistency_db_err("version must be non-negative"))?;
            if let Ok(eid) = ExecutionId::from_str(&eid_str) {
                execution_ids_versions.push((eid, corresponding_version.increment()));
            } else {
                warn!("Ignoring corrupted row in pending auto check: invalid execution_id");
            }
        }
    }

    Ok(execution_ids_versions)
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum SelectStrategy {
    Read,
    LockForUpdate,
}

async fn get_pending_by_component_input_digest(
    tx: &Transaction<'_>,
    batch_size: u32,
    pending_at_or_sooner: Timestamp,
    input_digest: &ComponentDigest,
    select_strategy: SelectStrategy,
) -> Result<Vec<(ExecutionId, Version)>, DbErrorGeneric> {
    let rows = tx
        .query(
            &format!(
                "{} {} LIMIT $3",
                polling::PENDING_BY_COMPONENT,
                if select_strategy == SelectStrategy::LockForUpdate {
                    "FOR UPDATE SKIP LOCKED"
                } else {
                    ""
                }
            ),
            &[&pending_at_or_sooner, &input_digest, &i64::from(batch_size)],
        )
        .await?;

    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let unpack = || -> Result<(ExecutionId, Version), DbErrorGeneric> {
            let eid_str: String = get(&row, "execution_id")?;
            let corresponding_version: i64 = get(&row, "corresponding_version")?;
            let corresponding_version = Version::try_from(corresponding_version)
                .map_err(|_| consistency_db_err("version must be non-negative"))?;

            let eid = ExecutionId::from_str(&eid_str)
                .map_err(|err| consistency_db_err(err.to_string()))?;
            Ok((eid, corresponding_version.increment()))
        };

        match unpack() {
            Ok(val) => result.push(val),
            Err(err) => {
                warn!("Skipping corrupted row in get_pending_by_component_input_digest: {err:?}");
            }
        }
    }

    Ok(result)
}

fn notify_pending_locked(
    notifier: &NotifierPendingAt,
    current_time: Timestamp,
    ffqn_to_pending_subscription: &std::sync::MutexGuard<PendingFfqnSubscribersHolder>,
) {
    if notifier.scheduled_at <= current_time {
        ffqn_to_pending_subscription.notify(notifier);
    }
}

async fn upgrade_execution_component(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    old: &ComponentDigest,
    new: &ComponentDigest,
    reason: ComponentUpgradeReason,
    created_at: Timestamp,
) -> Result<(), DbErrorWrite> {
    let combined_state = get_combined_state(tx, execution_id).await?;
    if combined_state.execution_with_state.component_digest != *old {
        return Err(DbErrorWrite::NotFound);
    }
    let appending_version = combined_state.get_next_version_fail_if_finished()?;
    append(
        tx,
        execution_id,
        AppendRequest {
            created_at,
            event: ExecutionRequest::ComponentUpgradeFinished {
                component_digest: new.clone(),
                deployment_id: combined_state.execution_with_state.deployment_id,
                outcome: ComponentUpgradeOutcome::Success { reason },
            },
        },
        appending_version,
    )
    .await?;
    Ok(())
}

impl PostgresConnection {
    async fn client(&self) -> Result<Client, DbErrorGeneric> {
        Ok(self.pool.get().await?)
    }

    // Must be called after write transaction commit for a correct happens-before relationship.
    #[instrument(level = Level::TRACE, skip_all)]
    fn notify_all(&self, notifiers: Vec<AppendNotifier>, current_time: Timestamp) {
        let (pending_ats, finished_execs, responses) = {
            let (mut pending_ats, mut finished_execs, mut responses) =
                (Vec::new(), Vec::new(), Vec::new());
            for notifier in notifiers {
                if let Some(pending_at) = notifier.pending_at {
                    pending_ats.push(pending_at);
                }
                if let Some(finished) = notifier.execution_finished {
                    finished_execs.push(finished);
                }
                if let Some(response) = notifier.response {
                    responses.push(response);
                }
            }
            (pending_ats, finished_execs, responses)
        };

        // Notify pending_at subscribers.
        if !pending_ats.is_empty() {
            let guard = self.pending_subscribers.lock().unwrap();
            for pending_at in pending_ats {
                notify_pending_locked(&pending_at, current_time, &guard);
            }
        }
        // Notify execution finished subscribers.
        if !finished_execs.is_empty() {
            let mut guard = self.execution_finished_subscribers.lock().unwrap();
            for finished in finished_execs {
                if let Some(listeners_of_exe_id) = guard.remove(&finished.execution_id) {
                    for (_tag, sender) in listeners_of_exe_id {
                        let _ = sender.send(finished.retval.clone());
                    }
                }
            }
        }
        // Notify response subscribers.
        if !responses.is_empty() {
            let mut guard = self.response_subscribers.lock().unwrap();
            for (execution_id, _response) in responses {
                if let Some((sender, _)) = guard.remove(&execution_id) {
                    let _ = sender.send(());
                }
            }
        }
    }
}

#[async_trait]
impl DbExecutor for PostgresConnection {
    #[instrument(level = Level::TRACE, skip(self))]
    async fn lock_pending_by_ffqns(
        &self,
        batch_size: u32,
        pending_at_or_sooner: Timestamp,
        ffqns: Arc<[FunctionFqn]>,
        created_at: Timestamp,
        component_id: ComponentId,
        deployment_id: DeploymentId,
        executor_id: ExecutorId,
        lock_expires_at: Timestamp,
        run_id: RunId,
        retry_config: ComponentRetryConfig,
    ) -> Result<LockPendingResponse, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let execution_ids_versions = get_pending_by_ffqns(
            &tx,
            batch_size,
            pending_at_or_sooner,
            &ffqns,
            SelectStrategy::LockForUpdate,
        )
        .await?;

        if execution_ids_versions.is_empty() {
            // Commit is required to release the connection state cleanly,
            // though rollback/drop works too for read-only.
            tx.commit().await?;
            return Ok(vec![]);
        }

        debug!("Locking {execution_ids_versions:?}");

        // Lock using the same transaction
        let mut locked_execs = Vec::with_capacity(execution_ids_versions.len());
        for (execution_id, version) in execution_ids_versions {
            match lock_single_execution(
                &tx,
                created_at,
                &component_id,
                true, // update_component_digest
                deployment_id,
                &execution_id,
                run_id,
                &version,
                executor_id,
                lock_expires_at,
                retry_config,
            )
            .await
            {
                Ok(locked) => locked_execs.push(locked),
                Err(err) => {
                    tx.rollback().await?; // lock_single_execution performs multiple writes
                    debug!("Locking row {execution_id} failed - {err:?}");
                    return Err(err);
                }
            }
        }

        tx.commit().await?;

        Ok(locked_execs)
    }

    #[instrument(level = Level::TRACE, skip(self))]
    async fn lock_pending_by_ffqns_auto(
        &self,
        batch_size: u32,
        pending_at_or_sooner: Timestamp,
        ffqns: Arc<[FunctionFqn]>,
        created_at: Timestamp,
        component_id: ComponentId,
        deployment_id: DeploymentId,
        executor_id: ExecutorId,
        lock_expires_at: Timestamp,
        run_id: RunId,
        retry_config: ComponentRetryConfig,
    ) -> Result<LockPendingResponse, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let current_digest = component_id.component_digest.clone();

        let execution_ids_versions = get_pending_by_ffqns_auto(
            &tx,
            batch_size,
            pending_at_or_sooner,
            &ffqns,
            &current_digest,
            SelectStrategy::LockForUpdate,
        )
        .await?;

        if execution_ids_versions.is_empty() {
            tx.commit().await?;
            return Ok(vec![]);
        }

        debug!("Auto-locking {execution_ids_versions:?}");
        let mut locked_execs = Vec::with_capacity(execution_ids_versions.len());
        for (execution_id, version) in execution_ids_versions {
            match lock_single_execution(
                &tx,
                created_at,
                &component_id,
                false, // update_component_digest
                deployment_id,
                &execution_id,
                run_id,
                &version,
                executor_id,
                lock_expires_at,
                retry_config,
            )
            .await
            {
                Ok(locked) => locked_execs.push(locked),
                Err(err) => {
                    tx.rollback().await?;
                    debug!("Auto-locking row {execution_id} failed - {err:?}");
                    return Err(err);
                }
            }
        }

        tx.commit().await?;

        Ok(locked_execs)
    }

    #[instrument(level = Level::TRACE, skip(self))]
    async fn lock_pending_by_component_digest(
        &self,
        batch_size: u32,
        pending_at_or_sooner: Timestamp,
        component_id: &ComponentId,
        deployment_id: DeploymentId,
        created_at: Timestamp,
        executor_id: ExecutorId,
        lock_expires_at: Timestamp,
        run_id: RunId,
        retry_config: ComponentRetryConfig,
    ) -> Result<LockPendingResponse, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let execution_ids_versions = get_pending_by_component_input_digest(
            &tx,
            batch_size,
            pending_at_or_sooner,
            &component_id.component_digest,
            SelectStrategy::LockForUpdate,
        )
        .await?;

        if execution_ids_versions.is_empty() {
            tx.commit().await?;
            return Ok(vec![]);
        }

        debug!("Locking {execution_ids_versions:?}");

        let mut locked_execs = Vec::with_capacity(execution_ids_versions.len());
        for (execution_id, version) in execution_ids_versions {
            match lock_single_execution(
                &tx,
                created_at,
                component_id,
                true, // update_component_digest
                deployment_id,
                &execution_id,
                run_id,
                &version,
                executor_id,
                lock_expires_at,
                retry_config,
            )
            .await
            {
                Ok(locked) => locked_execs.push(locked),
                Err(err) => {
                    tx.rollback().await?; // lock_single_execution performs multiple writes
                    debug!("Locking row {execution_id} failed - {err:?}");
                    return Err(err);
                }
            }
        }

        tx.commit().await?;
        Ok(locked_execs)
    }

    #[cfg(feature = "test")]
    #[instrument(level = Level::DEBUG, skip(self))]
    async fn lock_one(
        &self,
        created_at: Timestamp,
        component_id: ComponentId,
        deployment_id: DeploymentId,
        execution_id: &ExecutionId,
        run_id: RunId,
        version: Version,
        executor_id: ExecutorId,
        lock_expires_at: Timestamp,
        retry_config: ComponentRetryConfig,
    ) -> Result<LockedExecution, DbErrorWrite> {
        debug!(%execution_id, "lock_one");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let res = lock_single_execution(
            &tx,
            created_at,
            &component_id,
            true, // update_component_digest
            deployment_id,
            execution_id,
            run_id,
            &version,
            executor_id,
            lock_expires_at,
            retry_config,
        )
        .await?;

        tx.commit().await?;
        Ok(res)
    }

    #[instrument(level = Level::DEBUG, skip(self, req))]
    async fn append(
        &self,
        execution_id: ExecutionId,
        version: Version,
        mut req: AppendRequest,
    ) -> Result<AppendResponse, DbErrorWrite> {
        debug!(%req, "append");
        trace!(?req, "append");
        let created_at = req.created_at;

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        validate_append_requests(&tx, &execution_id, std::slice::from_mut(&mut req)).await?;

        let (new_version, notifier) = append(&tx, &execution_id, req, version).await?;

        tx.commit().await?;

        // Explicitly drop guard (optional, happens at end of scope anyway)
        drop(client_guard);

        self.notify_all(vec![notifier], created_at);
        Ok(new_version)
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn append_batch_respond_to_parent(
        &self,
        mut events: AppendEventsToExecution,
        response: AppendResponseToExecution,
        current_time: Timestamp,
    ) -> Result<AppendBatchResponse, DbErrorWrite> {
        debug!("append_batch_respond_to_parent");
        if events.execution_id == response.parent_execution_id {
            return Err(DbErrorWrite::NonRetriable(
                DbErrorWriteNonRetriable::ValidationFailed(
                    "Parameters `execution_id` and `parent_execution_id` cannot be the same".into(),
                ),
            ));
        }
        if events.batch.is_empty() {
            return Err(DbErrorWrite::NonRetriable(
                DbErrorWriteNonRetriable::ValidationFailed("batch cannot be empty".into()),
            ));
        }

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let limit = validate_append_requests(&tx, &events.execution_id, &mut events.batch).await?;
        response.validate_for_persistence(limit)?;

        let mut version = events.version;
        let mut notifiers = Vec::new();

        for append_request in events.batch {
            let (v, n) = append(&tx, &events.execution_id, append_request, version).await?;
            version = v;
            notifiers.push(n);
        }

        let pending_at_parent = append_response(
            &tx,
            &response.parent_execution_id,
            JoinSetResponseEventOuter {
                created_at: response.created_at,
                event: JoinSetResponseEvent {
                    join_set_id: response.join_set_id,
                    event: JoinSetResponse::ChildExecutionFinished {
                        child_execution_id: response.child_execution_id,
                        finished_version: response.finished_version,
                        result: response.result,
                    },
                },
            },
        )
        .await?;
        notifiers.push(pending_at_parent);

        tx.commit().await?;
        drop(client_guard);

        self.notify_all(notifiers, current_time);
        Ok(version)
    }

    #[instrument(level = Level::TRACE, skip(self, timeout_fut))]
    async fn wait_for_pending_by_ffqn(
        &self,
        pending_at_or_sooner: Timestamp,
        ffqns: Arc<[FunctionFqn]>,
        current_digest: Option<ComponentDigest>,
        timeout_fut: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) {
        let unique_tag: u64 = rand::random();
        let (sender, mut receiver) = mpsc::channel(1);
        {
            let mut pending_subscribers = self.pending_subscribers.lock().unwrap();
            for ffqn in ffqns.as_ref() {
                pending_subscribers.insert_ffqn(ffqn.clone(), (sender.clone(), unique_tag));
            }
        }

        async {
            let mut db_has_pending = false;
            {
                // Scope the client so we don't hold it while waiting for timeout
                // Read-only transaction check
                if let Ok(mut client_guard) = self.client().await
                    && let Ok(tx) = client_guard.transaction().await
                {
                    let res = if let Some(current_digest) = current_digest {
                        get_pending_by_ffqns_auto(
                            &tx,
                            1,
                            pending_at_or_sooner,
                            &ffqns,
                            &current_digest,
                            SelectStrategy::Read,
                        )
                        .await
                    } else {
                        get_pending_by_ffqns(
                            &tx,
                            1,
                            pending_at_or_sooner,
                            &ffqns,
                            SelectStrategy::Read,
                        )
                        .await
                    };
                    if let Ok(res) = res
                        && !res.is_empty()
                    {
                        db_has_pending = true;
                    }
                    // Commit/Rollback read transaction
                    let _ = tx.commit().await;
                }
            }

            if db_has_pending {
                trace!("Not waiting, database already contains new pending executions");
                return;
            }

            tokio::select! {
                _ = receiver.recv() => {
                    trace!("Received a notification");
                }
                () = timeout_fut => {
                }
            }
        }
        .await;

        // Cleanup
        {
            let mut pending_subscribers = self.pending_subscribers.lock().unwrap();
            for ffqn in ffqns.as_ref() {
                match pending_subscribers.remove_ffqn(ffqn) {
                    Some((_, tag)) if tag == unique_tag => {}
                    Some(other) => {
                        pending_subscribers.insert_ffqn(ffqn.clone(), other);
                    }
                    None => {}
                }
            }
        }
    }

    #[instrument(level = Level::DEBUG, skip(self, timeout_fut))]
    async fn wait_for_pending_by_component_digest(
        &self,
        pending_at_or_sooner: Timestamp,
        component_digest: &ComponentDigest,
        timeout_fut: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) {
        let unique_tag: u64 = rand::random();
        let (sender, mut receiver) = mpsc::channel(1);
        {
            let mut pending_subscribers = self.pending_subscribers.lock().unwrap();
            pending_subscribers
                .insert_by_component(component_digest.clone(), (sender.clone(), unique_tag));
        }

        async {
            let mut db_has_pending = false;
            {
                if let Ok(mut client_guard) = self.client().await
                    && let Ok(tx) = client_guard.transaction().await
                {
                    if let Ok(res) = get_pending_by_component_input_digest(
                        &tx,
                        1,
                        pending_at_or_sooner,
                        component_digest,
                        SelectStrategy::Read,
                    )
                    .await
                        && !res.is_empty()
                    {
                        db_has_pending = true;
                    }
                    let _ = tx.commit().await;
                }
            }

            if db_has_pending {
                trace!("Not waiting, database already contains new pending executions");
                return;
            }

            tokio::select! {
                _ = receiver.recv() => {
                    trace!("Received a notification");
                }
                () = timeout_fut => {
                }
            }
        }
        .await;

        // Cleanup
        {
            let mut pending_subscribers = self.pending_subscribers.lock().unwrap();
            match pending_subscribers.remove_by_component(component_digest) {
                Some((_, tag)) if tag == unique_tag => {}
                Some(other) => {
                    pending_subscribers.insert_by_component(component_digest.clone(), other);
                }
                None => {}
            }
        }
    }

    async fn get_last_execution_event(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<ExecutionEvent, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let event = get_last_execution_event(&tx, execution_id).await?;

        tx.commit().await?;
        Ok(event)
    }

    #[instrument(skip(self))]
    async fn append_activity_cancellation_requested(
        &self,
        execution_id: &ExecutionId,
        cancelled_at: Timestamp,
    ) -> Result<CancelOutcome, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        require_live_root(&tx, execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        let combined_state = get_combined_state(&tx, execution_id).await?;
        append_activity_cancellation_requested_tx(tx, execution_id, cancelled_at, &combined_state)
            .await
    }

    #[instrument(skip(self))]
    async fn append_cancel_workflow_requested(
        &self,
        execution_id: &ExecutionId,
        cancelled_at: Timestamp,
    ) -> Result<CancelOutcome, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        require_live_root(&tx, execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        cancel_workflow_tx(tx, execution_id, cancelled_at).await
    }
}
#[async_trait]
impl DbConnection for PostgresConnection {
    async fn register_cron(
        &self,
        tracker: CreateRequest,
        once: bool,
    ) -> Result<CronRecord, DbErrorWrite> {
        tracker.validate_for_storage()?;
        let now = tracker.created_at;
        let digest = &tracker.component_id.component_digest;
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let inserted = tx.execute(
            "INSERT INTO t_cron (cron_digest, tracking_execution_id, created_at) VALUES ($1, $2, $3) ON CONFLICT (cron_digest) DO NOTHING",
            &[digest, &tracker.execution_id.to_string(), &now],
        ).await?;
        let mut notifiers = Vec::new();
        if inserted == 1 {
            // backcompat: 0.43.0-rc.11 and earlier use deterministic cron tracker IDs; adopt on every deployment switch.
            let legacy_id = ExecutionId::deterministic_at_unix_epoch(&digest.0.0);
            // A deleted (tombstoned) legacy tracker is treated as absent and replaced by a fresh one.
            let legacy = tx.query_opt(
                "SELECT created_at, state FROM t_state WHERE execution_id = $1 AND tombstoned = FALSE FOR UPDATE",
                &[&legacy_id.to_string()],
            ).await?;
            if let Some(legacy) = legacy {
                let last = tx.query_opt(
                    "SELECT created_at, json_value FROM t_execution_log WHERE execution_id = $1 AND history_event_type = 'schedule' ORDER BY version DESC LIMIT 1",
                    &[&legacy_id.to_string()],
                ).await?;
                let submission = last.and_then(|row| {
                    match row.get::<_, Json<ExecutionRequest>>("json_value").0 {
                        ExecutionRequest::HistoryEvent {
                            event:
                                HistoryEvent::Schedule {
                                    execution_id,
                                    result: Ok(()),
                                    ..
                                },
                        } => Some((
                            execution_id.to_string(),
                            row.get::<_, Timestamp>("created_at"),
                        )),
                        _ => None,
                    }
                });
                let tracking = if once
                    && legacy.get::<_, String>("state") == STATE_FINISHED
                    && submission.is_some()
                {
                    None
                } else {
                    Some(legacy_id.to_string())
                };
                tx.execute(
                    "UPDATE t_cron SET tracking_execution_id = $2, last_target_execution_id = $3, last_submitted_at = $4, created_at = $5 WHERE cron_digest = $1",
                    &[digest, &tracking, &submission.as_ref().map(|s| &s.0), &submission.as_ref().map(|s| s.1), &legacy.get::<_, Timestamp>("created_at")],
                ).await?;
            } else {
                let (_, notifier) = create_inner(&tx, tracker.clone()).await?;
                notifiers.push(notifier);
            }
        }
        let record = get_cron_tx(&tx, digest).await?;
        tx.commit().await?;
        drop(client);
        self.notify_all(notifiers, now);
        Ok(record)
    }

    async fn get_cron(&self, digest: &ComponentDigest) -> Result<CronRecord, DbErrorRead> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let record = get_cron_tx(&tx, digest).await?;
        tx.commit().await?;
        Ok(record)
    }

    async fn advance_cron(&self, mut request: CronAdvanceRequest) -> Result<(), DbErrorWrite> {
        for create in request.target.iter().chain(request.successor.iter()) {
            create.validate_for_storage()?;
        }
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let changed = tx.execute(
            "UPDATE t_cron SET tracking_execution_id = $3, last_target_execution_id = COALESCE($4, last_target_execution_id), last_submitted_at = CASE WHEN $4::text IS NULL THEN last_submitted_at ELSE $5 END WHERE cron_digest = $1 AND tracking_execution_id = $2",
            &[&request.cron_digest, &request.execution_id.to_string(), &request.tracking_execution_id.as_ref().map(ToString::to_string), &request.target.as_ref().map(|r| r.execution_id.to_string()), &request.current_time],
        ).await?;
        if changed != 1 {
            return Err(DbErrorWriteNonRetriable::Conflict.into());
        }
        validate_append_requests(&tx, &request.execution_id, &mut request.batch).await?;
        let mut version = request.version;
        let mut notifiers = Vec::new();
        for event in request.batch {
            let (next, notifier) = append(&tx, &request.execution_id, event, version).await?;
            version = next;
            notifiers.push(notifier);
        }
        for create in request.target.into_iter().chain(request.successor) {
            let (_, notifier) = create_inner(&tx, create).await?;
            notifiers.push(notifier);
        }
        tx.commit().await?;
        drop(client);
        self.notify_all(notifiers, request.current_time);
        Ok(())
    }

    #[instrument(level = Level::DEBUG, skip_all, fields(execution_id = %req.execution_id))]
    async fn create(&self, req: CreateRequest) -> Result<AppendResponse, DbErrorWrite> {
        debug!("create");
        trace!(?req, "create");
        req.validate_for_storage()?;
        let created_at = req.created_at;

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let (version, notifier) = create_inner(&tx, req.clone()).await?;

        tx.commit().await?;
        drop(client_guard); // Release DB lock before notifying

        self.notify_all(vec![notifier], created_at);
        Ok(version)
    }

    #[instrument(level = Level::DEBUG, skip_all, fields(execution_id = %req.execution_id))]
    async fn create_locked(
        &self,
        req: CreateRequest,
        lock: Locked,
    ) -> Result<AppendResponse, DbErrorWrite> {
        debug!("create_locked");
        trace!(?req, ?lock, "create_locked");
        req.validate_for_storage()?;
        let created_at = req.created_at;
        let execution_id = req.execution_id.clone();

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let (version, _pending_notifier) = create_inner(&tx, req).await?;
        let (version, notifier) = append(
            &tx,
            &execution_id,
            AppendRequest {
                created_at,
                event: ExecutionRequest::Locked(lock),
            },
            version,
        )
        .await?;

        tx.commit().await?;
        drop(client_guard); // Release DB lock before notifying

        self.notify_all(vec![notifier], created_at);
        Ok(version)
    }

    #[instrument(level = Level::DEBUG, skip(self))]
    async fn get(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<concepts::storage::ExecutionLog, DbErrorRead> {
        trace!("get");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let res = get_execution_log(&tx, execution_id).await?;

        tx.commit().await?;
        Ok(res)
    }

    #[instrument(level = Level::DEBUG, skip(self))]
    async fn get_cancelling(&self, batch_size: u32) -> Result<Vec<ExecutionId>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(polling::CANCELLING, &[&(i64::from(batch_size))])
            .await?;
        tx.commit().await?;
        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            let eid_str: String = get(&row, "execution_id")?;
            let eid = ExecutionId::from_str(&eid_str)
                .map_err(|_| consistency_db_err("invalid execution_id"))?;
            result.push(eid);
        }
        Ok(result)
    }

    #[instrument(level = Level::DEBUG, skip(self, batch))]
    async fn append_batch(
        &self,
        current_time: Timestamp,
        mut batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        version: Version,
    ) -> Result<AppendBatchResponse, DbErrorWrite> {
        debug!("append_batch");
        trace!(?batch, "append_batch");
        assert!(!batch.is_empty(), "Empty batch request");

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        validate_append_requests(&tx, &execution_id, &mut batch).await?;

        let mut version = version;
        let mut notifier = None;

        for append_request in batch {
            let (v, n) = append(&tx, &execution_id, append_request, version).await?;
            version = v;
            notifier = Some(n);
        }

        tx.commit().await?;
        drop(client_guard);

        self.notify_all(
            vec![notifier.expect("checked that the batch is not empty")],
            current_time,
        );
        Ok(version)
    }

    #[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %version))]
    async fn append_batch_with_delay_response(
        &self,
        current_time: Timestamp,
        mut batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        version: Version,
        join_set_id: JoinSetId,
        delay_id: DelayId,
    ) -> Result<AppendBatchResponse, DbErrorWrite> {
        debug!("append_batch_with_delay_response");
        trace!(?batch, "append_batch_with_delay_response");
        assert!(!batch.is_empty(), "Empty batch request");

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        validate_append_requests(&tx, &execution_id, &mut batch).await?;

        let mut version = version;
        let mut notifiers = Vec::new();

        for append_request in batch {
            let (v, n) = append(&tx, &execution_id, append_request, version).await?;
            version = v;
            notifiers.push(n);
        }

        // Appending the response unblocks the just-written `JoinNext` and deletes
        // the `t_delay` row the `DelayRequest` inserted, all in this transaction.
        let response_notifier = append_response(
            &tx,
            &execution_id,
            JoinSetResponseEventOuter {
                created_at: current_time,
                event: JoinSetResponseEvent {
                    join_set_id,
                    event: JoinSetResponse::DelayFinished {
                        delay_id,
                        result: Ok(()),
                    },
                },
            },
        )
        .await?;
        notifiers.push(response_notifier);

        tx.commit().await?;
        drop(client_guard);

        self.notify_all(notifiers, current_time);
        Ok(version)
    }

    #[instrument(level = Level::DEBUG, skip_all, fields(%execution_id, %version))]
    async fn append_batch_create_new_execution(
        &self,
        current_time: Timestamp,
        mut batch: Vec<AppendRequest>,
        execution_id: ExecutionId,
        version: Version,
        child_req: Vec<CreateRequest>,
        backtraces: Vec<BacktraceInfo>,
    ) -> Result<AppendBatchResponse, DbErrorWrite> {
        debug!("append_batch_create_new_execution");
        trace!(?batch, ?child_req, "append_batch_create_new_execution");
        assert!(!batch.is_empty(), "Empty batch request");

        for request in &child_req {
            request.validate_for_storage()?;
        }

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        validate_append_requests(&tx, &execution_id, &mut batch).await?;

        let mut version = version;
        let mut notifier = None;

        for append_request in batch {
            let (v, n) = append(&tx, &execution_id, append_request, version).await?;
            version = v;
            notifier = Some(n);
        }

        let mut notifiers = Vec::new();
        notifiers.push(notifier.expect("checked that the batch is not empty"));

        for req in child_req {
            let (_, n) = create_inner(&tx, req).await?;
            notifiers.push(n);
        }
        for backtrace in backtraces {
            append_backtrace(&tx, &backtrace).await?;
        }
        tx.commit().await?;
        drop(client_guard);

        self.notify_all(notifiers, current_time);
        Ok(version)
    }

    #[instrument(level = Level::DEBUG, skip(self, subscription_end_fut))]
    async fn subscribe_to_next_responses(
        &self,
        execution_id: &ExecutionId,
        last_response: ResponseCursor,
        subscription_end_fut: Pin<Box<dyn Future<Output = ResponseSubscriptionEnd> + Send>>,
    ) -> Result<Vec<ResponseWithCursor>, SubscribeToResponsesError> {
        debug!("next_responses");
        let unique_tag: u64 = rand::random();
        let execution_id_clone = execution_id.clone();

        let cleanup = || {
            let mut guard = self.response_subscribers.lock().unwrap();
            match guard.remove(&execution_id_clone) {
                Some((_, tag)) if tag == unique_tag => {}
                Some(other) => {
                    guard.insert(execution_id_clone.clone(), other);
                }
                None => {}
            }
        };

        let receiver = {
            let mut client_guard = self.client().await?;
            let tx = client_guard.transaction().await?;

            // Register listener before fetching from database.
            // This is a best-effort mechanism that shortens the polling time, if it
            // does not detect the response it will sleep using `timeout_fut`. Consumers
            // are expected to poll this function in a loop.
            // Currently the notification mechanism only works on a single node deployment.
            let (sender, receiver) = oneshot::channel();
            self.response_subscribers
                .lock()
                .unwrap()
                .insert(execution_id.clone(), (sender, unique_tag));

            let responses = get_responses_after(&tx, execution_id, last_response).await?;

            if responses.is_empty() {
                // Commit read transaction
                tx.commit().await.map_err(|err| {
                    cleanup(); // Remove the just inserted subscriber.
                    DbErrorRead::from(err)
                })?;
                receiver
            } else {
                cleanup(); // Remove the just inserted subscriber as we already have the answer.
                tx.commit().await?;
                return Ok(responses);
            }
        };

        let woken = tokio::select! {
            resp = receiver => match resp {
                Ok(()) => Ok(()),
                Err(_) => Err(SubscribeToResponsesError::from(DbErrorGeneric::Close)),
            },
            reason = subscription_end_fut => Err(SubscribeToResponsesError::SubscriptionEnded(reason)),
        };

        cleanup();
        woken?;

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let responses = get_responses_after(&tx, execution_id, last_response).await?;
        tx.commit().await?;
        Ok(responses)
    }

    #[instrument(level = Level::DEBUG, skip(self, timeout_fut))]
    async fn wait_for_finished_result(
        &self,
        execution_id: &ExecutionId,
        timeout_fut: Option<Pin<Box<dyn Future<Output = TimeoutOutcome> + Send>>>,
    ) -> Result<SupportedFunctionReturnValue, DbErrorReadWithTimeout> {
        let unique_tag: u64 = rand::random();
        let execution_id_clone = execution_id.clone();

        let cleanup = || {
            let mut guard = self.execution_finished_subscribers.lock().unwrap();
            if let Some(subscribers) = guard.get_mut(&execution_id_clone) {
                subscribers.remove(&unique_tag);
            }
        };

        let receiver = {
            let mut client_guard = self.client().await?;
            let tx = client_guard.transaction().await?;

            // Register listener
            let (sender, receiver) = oneshot::channel();
            {
                let mut guard = self.execution_finished_subscribers.lock().unwrap();
                guard
                    .entry(execution_id.clone())
                    .or_default()
                    .insert(unique_tag, sender);
            }

            let pending_state = get_combined_state(&tx, execution_id)
                .await?
                .execution_with_state
                .pending_state;

            if let PendingState::Finished(finished) = pending_state {
                let event = get_execution_event(&tx, execution_id, finished.version).await?;
                tx.commit().await?;
                cleanup();

                if let ExecutionRequest::Finished { retval, .. } = event.event {
                    return Ok(retval);
                }
                error!("Mismatch, expected Finished row: {event:?} based on t_state {finished}");
                return Err(DbErrorReadWithTimeout::from(consistency_db_err(
                    "cannot get finished event based on t_state version",
                )));
            }
            tx.commit().await?;
            receiver
        };

        let timeout_fut = timeout_fut.unwrap_or_else(|| Box::pin(std::future::pending()));
        let res = tokio::select! {
            resp = receiver => {
                match resp {
                    Ok(retval) => Ok(retval),
                    Err(_recv_err) => Err(DbErrorGeneric::Close.into())
                }
            }
            outcome = timeout_fut => Err(DbErrorReadWithTimeout::Timeout(outcome)),
        };

        cleanup();
        res
    }

    #[instrument(level = Level::DEBUG, skip_all, fields(%join_set_id, %execution_id))]
    async fn append_delay_response(
        &self,
        created_at: Timestamp,
        execution_id: ExecutionId,
        join_set_id: JoinSetId,
        delay_id: DelayId,
        result: Result<(), ()>,
    ) -> Result<AppendDelayResponseOutcome, DbErrorWrite> {
        trace!("append_delay_response");
        let event = JoinSetResponseEventOuter {
            created_at,
            event: JoinSetResponseEvent {
                join_set_id,
                event: JoinSetResponse::DelayFinished {
                    delay_id: delay_id.clone(),
                    result,
                },
            },
        };

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let res = append_response(&tx, &execution_id, event).await;

        match res {
            Ok(notifier) => {
                tx.commit().await?;
                drop(client_guard);
                self.notify_all(vec![notifier], created_at);
                Ok(AppendDelayResponseOutcome::Success)
            }
            Err(DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict)) => {
                // Check if already finished
                // Roll back the failed tx, start new read tx.
                tx.rollback().await?;

                // Start new tx for check
                let tx = client_guard.transaction().await?;
                let delay_success = delay_response(&tx, &execution_id, &delay_id).await?;
                tx.commit().await?;

                match delay_success {
                    Some(true) => Ok(AppendDelayResponseOutcome::AlreadyFinished),
                    Some(false) => Ok(AppendDelayResponseOutcome::AlreadyCancelled),
                    None => Err(DbErrorWrite::Generic(consistency_db_err(
                        "insert failed yet select did not find the response",
                    ))),
                }
            }
            Err(err) => {
                let _ = tx.rollback().await; // cleanup
                Err(err)
            }
        }
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn append_backtrace(&self, append: BacktraceInfo) -> Result<(), DbErrorWrite> {
        debug!("append_backtrace");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let live = live_ancillary_roots(&tx, std::iter::once(append.execution_id.clone())).await?;
        if live.contains(&ExecutionId::TopLevel(append.execution_id.get_top_level())) {
            append_backtrace(&tx, &append).await?;
        }

        tx.commit().await?;
        Ok(())
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn append_backtrace_batch(
        &self,
        batch: Vec<BacktraceInfo>,
    ) -> Result<usize, DbErrorWrite> {
        debug!("append_backtrace_batch");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let live =
            live_ancillary_roots(&tx, batch.iter().map(|append| append.execution_id.clone()))
                .await?;
        let mut inserted = 0_u64;
        for append in batch {
            if live.contains(&ExecutionId::TopLevel(append.execution_id.get_top_level())) {
                inserted += append_backtrace(&tx, &append).await?;
            }
        }

        tx.commit().await?;
        usize::try_from(inserted).map_err(|_| {
            DbErrorWrite::Generic(DbErrorGeneric::Uncategorized {
                reason: "inserted backtrace count does not fit usize".into(),
                context: SpanTrace::capture(),
                source: None,
                loc: Location::caller(),
            })
        })
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn append_log(&self, row: LogInfoAppendRow) -> Result<(), DbErrorWrite> {
        trace!("append_log");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let live = live_ancillary_roots(&tx, std::iter::once(row.execution_id.clone())).await?;
        if live.contains(&ExecutionId::TopLevel(row.execution_id.get_top_level())) {
            append_log(&tx, &row).await?;
        }
        tx.commit().await?;

        Ok(())
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn append_log_batch(&self, batch: &[LogInfoAppendRow]) -> Result<(), DbErrorWrite> {
        trace!("append_log_batch");
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let live =
            live_ancillary_roots(&tx, batch.iter().map(|row| row.execution_id.clone())).await?;
        for row in batch {
            if live.contains(&ExecutionId::TopLevel(row.execution_id.get_top_level())) {
                append_log(&tx, row).await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Get currently expired delays and locks.
    #[instrument(level = Level::TRACE, skip(self))]
    async fn get_expired_timers(&self, at: Timestamp) -> Result<Vec<ExpiredTimer>, DbErrorGeneric> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        // Expired Delays
        let rows = tx.query(polling::EXPIRED_DELAYS, &[&at]).await?;

        let mut expired_timers = Vec::with_capacity(rows.len());
        for row in rows {
            let unpack = || -> Result<ExpiredTimer, DbErrorGeneric> {
                let execution_id: String = get(&row, "execution_id")?;
                let execution_id = ExecutionId::from_str(&execution_id)?;
                let join_set_id: String = get(&row, "join_set_id")?;
                let join_set_id = JoinSetId::from_str(&join_set_id)?;
                let delay_id: String = get(&row, "delay_id")?;
                let delay_id = DelayId::from_str(&delay_id)?;

                Ok(ExpiredTimer::Delay(ExpiredDelay {
                    execution_id,
                    join_set_id,
                    delay_id,
                }))
            };

            match unpack() {
                Ok(timer) => expired_timers.push(timer),
                Err(err) => warn!("Skipping corrupted row in get_expired_timers (delays): {err:?}"),
            }
        }

        // Expired Locks
        let rows = tx.query(polling::EXPIRED_LOCKS, &[&at]).await?;

        for row in rows {
            let unpack = || -> Result<Option<ExpiredTimer>, DbErrorGeneric> {
                let execution_id: String = get(&row, "execution_id")?;
                let execution_id = ExecutionId::from_str(&execution_id)?;
                let lifecycle: String = get(&row, "lifecycle")?;
                if lifecycle != LIFECYCLE_ACTIVE {
                    error!(%execution_id, %lifecycle, "encountered invalid non-active locked execution while scanning expired locks");
                    return Ok(None);
                }
                let last_lock_version: i64 = get(&row, "last_lock_version")?;
                let last_lock_version = Version::try_from(last_lock_version)?;

                let corresponding_version: i64 = get(&row, "corresponding_version")?;
                let corresponding_version = Version::try_from(corresponding_version)?;

                let intermittent_event_count =
                    u32::try_from(get::<i64, _>(&row, "intermittent_event_count")?).map_err(
                        |_| consistency_db_err("`intermittent_event_count` must not be negative"),
                    )?;

                let max_retries = get::<Option<i64>, _>(&row, "max_retries")?
                    .map(u32::try_from)
                    .transpose()
                    .map_err(|_| consistency_db_err("`max_retries` must not be negative"))?;
                let retry_exp_backoff_millis =
                    u32::try_from(get::<i64, _>(&row, "retry_exp_backoff_millis")?).map_err(
                        |_| consistency_db_err("`retry_exp_backoff_millis` must not be negative"),
                    )?;
                let executor_id: String = get(&row, "executor_id")?;
                let executor_id = ExecutorId::from_str(&executor_id)?;
                let run_id: String = get(&row, "run_id")?;
                let run_id = RunId::from_str(&run_id)?;

                Ok(Some(ExpiredTimer::Lock(ExpiredLock {
                    execution_id,
                    locked_at_version: last_lock_version,
                    next_version: corresponding_version.increment(),
                    intermittent_event_count,
                    max_retries,
                    retry_exp_backoff: Duration::from_millis(u64::from(retry_exp_backoff_millis)),
                    locked_by: LockedBy {
                        executor_id,
                        run_id,
                    },
                })))
            };

            match unpack() {
                Ok(Some(timer)) => expired_timers.push(timer),
                Ok(None) => {}
                Err(err) => warn!("Skipping corrupted row in get_expired_timers (locks): {err:?}"),
            }
        }

        tx.commit().await?;

        if !expired_timers.is_empty() {
            trace!("get_expired_timers found {expired_timers:?}");
        }
        Ok(expired_timers)
    }

    async fn get_execution_event(
        &self,
        execution_id: &ExecutionId,
        version: &Version,
    ) -> Result<ExecutionEvent, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let event = get_execution_event(&tx, execution_id, version.0).await?;

        tx.commit().await?;
        Ok(event)
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    async fn upsert_stub_response(
        &self,
        execution_id: ExecutionIdDerived,
        version: Version,
        mut req: AppendRequest,
        response: AppendResponseToExecution,
        current_time: Timestamp,
    ) -> Result<(), DbErrorStubResponse> {
        debug!("upsert_stub_response");
        #[cfg(debug_assertions)]
        {
            let (expected_parent, expected_join_set) = execution_id.split_to_parts();
            debug_assert_eq!(expected_parent, response.parent_execution_id);
            debug_assert_eq!(expected_join_set, response.join_set_id);
            debug_assert_eq!(execution_id, response.child_execution_id);
        }
        let execution_id = ExecutionId::Derived(execution_id);
        let expected_retval = response.result.clone();
        let version_for_read = version.0;

        let mut client_guard = self.client().await.map_err(DbErrorWrite::from)?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, &execution_id)
            .await
            .map_err(|err| DbErrorStubResponse::Write(err.into()))?;

        let limit = validate_append_requests(&tx, &execution_id, std::slice::from_mut(&mut req))
            .await
            .map_err(DbErrorStubResponse::Write)?;
        response
            .validate_for_persistence(limit)
            .map_err(|error| DbErrorStubResponse::Write(error.into()))?;

        let notifiers = match append(&tx, &execution_id, req, version).await {
            Ok((_next_version, notifier_of_child)) => {
                let pending_at_parent = append_response(
                    &tx,
                    &response.parent_execution_id,
                    JoinSetResponseEventOuter {
                        created_at: response.created_at,
                        event: JoinSetResponseEvent {
                            join_set_id: response.join_set_id,
                            event: JoinSetResponse::ChildExecutionFinished {
                                child_execution_id: response.child_execution_id,
                                finished_version: response.finished_version,
                                result: response.result,
                            },
                        },
                    },
                )
                .await
                .map_err(DbErrorStubResponse::Write)?;
                Some(vec![notifier_of_child, pending_at_parent])
            }
            Err(DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::AlreadyFinished)) => {
                // Idempotency check: read the existing event and compare retval.
                let found = get_execution_event(&tx, &execution_id, version_for_read)
                    .await
                    .map_err(|_| DbErrorStubResponse::StubConflict)?;
                match found.event {
                    ExecutionRequest::Finished { retval, .. } if retval == expected_retval => None,
                    _ => return Err(DbErrorStubResponse::StubConflict),
                }
            }
            Err(other) => return Err(DbErrorStubResponse::Write(other)),
        };
        tx.commit().await?;
        drop(client_guard);
        if let Some(notifiers) = notifiers {
            self.notify_all(notifiers, current_time);
        }
        Ok(())
    }

    async fn get_pending_state(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<ExecutionWithState, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let combined_state = get_combined_state(&tx, execution_id).await?;

        tx.commit().await?;
        Ok(combined_state.execution_with_state)
    }
}

#[async_trait]
impl DbExternalApi for PostgresConnection {
    #[instrument(skip(self))]
    async fn get_backtrace(
        &self,
        execution_id: &ExecutionId,
        filter: BacktraceFilter,
    ) -> Result<BacktraceInfo, DbErrorRead> {
        debug!("get_backtrace");

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, execution_id).await?;

        let mut params: Vec<Box<dyn tokio_postgres::types::ToSql + Sync + Send>> = Vec::new();

        params.push(Box::new(execution_id.to_string())); // $1
        let p_execution_id_idx = format!("${}", params.len()); // $1

        let mut sql = String::new();
        write!(
            &mut sql,
            "SELECT component_id, version_min_including, version_max_excluding, wasm_backtrace \
            FROM t_execution_backtrace e INNER JOIN t_wasm_backtrace w ON e.backtrace_hash = w.backtrace_hash \
            WHERE execution_id = {p_execution_id_idx}"
        )
        .unwrap();

        match &filter {
            BacktraceFilter::Specific(version) => {
                params.push(Box::new(i64::from(version.0))); // $2
                let p_ver_idx = format!("${}", params.len()); // $2
                write!(
                    &mut sql,
                    " AND version_min_including <= {p_ver_idx} AND version_max_excluding > {p_ver_idx}"
                )
                .unwrap();
            }
            BacktraceFilter::First => {
                sql.push_str(" ORDER BY version_min_including LIMIT 1");
            }
            BacktraceFilter::Last => {
                sql.push_str(" ORDER BY version_min_including DESC LIMIT 1");
            }
        }

        let params_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
            params.iter().map(|p| p.as_ref() as _).collect();

        let row = tx.query_one(&sql, &params_refs).await?;

        let component_id: Json<ComponentId> = get(&row, "component_id")?;
        let component_id = component_id.0;

        let version_min_including =
            Version::try_from(get::<i64, _>(&row, "version_min_including")?)?;

        let version_max_excluding =
            Version::try_from(get::<i64, _>(&row, "version_max_excluding")?)?;

        // wasm_backtrace stored as JSONB
        let wasm_backtrace: Json<WasmBacktrace> = get(&row, "wasm_backtrace")?;
        let wasm_backtrace = wasm_backtrace.0;

        tx.commit().await?;

        Ok(BacktraceInfo {
            execution_id: execution_id.clone(),
            component_id,
            version_min_including,
            version_max_excluding,
            wasm_backtrace,
        })
    }

    #[instrument(skip_all)]
    async fn upsert_source_mappings(&self, mappings: &[SourceMapping]) -> Result<(), DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let stmt = tx
            .prepare(
                "INSERT INTO t_component_source \
                 (component_digest, frame_key, is_suffix, digest) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (component_digest, frame_key, is_suffix) \
                 DO UPDATE SET digest = EXCLUDED.digest",
            )
            .await?;
        for mapping in mappings {
            tx.execute(
                &stmt,
                &[
                    &mapping.component_digest.as_slice(),
                    &mapping.frame_key,
                    &mapping.is_suffix,
                    &mapping.digest.to_string(),
                ],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip_all)]
    async fn list_source_mappings(
        &self,
        component_digest: &ComponentDigest,
    ) -> Result<Vec<SourceMapping>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(
                "SELECT frame_key, is_suffix, digest \
                 FROM t_component_source \
                 WHERE component_digest = $1 \
                 ORDER BY frame_key COLLATE \"C\", is_suffix",
                &[&component_digest.as_slice()],
            )
            .await?;
        tx.commit().await?;
        rows.iter()
            .map(|row| -> Result<_, DbErrorRead> {
                Ok(SourceMapping {
                    component_digest: component_digest.clone(),
                    frame_key: get(row, "frame_key")?,
                    is_suffix: get(row, "is_suffix")?,
                    digest: get::<ContentDigest, _>(row, "digest")?,
                })
            })
            .collect()
    }

    #[instrument(skip_all)]
    async fn resolve_source_digest(
        &self,
        component_digest: &ComponentDigest,
        file: &str,
    ) -> Result<Option<ContentDigest>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(
                "SELECT digest \
                 FROM t_component_source \
                 WHERE component_digest = $1 \
                   AND ( \
                       (NOT is_suffix AND frame_key = $2) \
                    OR (is_suffix AND right($2, length(frame_key)) = frame_key) \
                   )",
                &[&component_digest.as_slice(), &file],
            )
            .await?;
        tx.commit().await?;
        match rows.len() {
            0 => Ok(None),
            1 => Ok(Some(get::<ContentDigest, _>(&rows[0], "digest")?)),
            _ => {
                warn!("Multiple suffix matches for '{file}', returning None");
                Ok(None)
            }
        }
    }

    #[instrument(skip_all)]
    async fn upsert_component_metadata(
        &self,
        records: Vec<ComponentMetadataRecord>,
    ) -> Result<(), DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        upsert_component_metadata_tx(&tx, &records).await?;
        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip_all)]
    async fn insert_deployment_components(
        &self,
        deployment_id: DeploymentId,
        records: Vec<DeploymentComponentRecord>,
    ) -> Result<(), DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        insert_deployment_components_tx(&tx, deployment_id, &records).await?;
        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip_all)]
    async fn list_deployment_components(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<DeploymentComponentDetail>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(
                "SELECT dc.component_name, dc.component_type, dc.component_digest, \
                        cm.imports_json, cm.exports_json, cm.wit \
                 FROM t_deployment_component dc \
                 JOIN t_component_metadata cm ON dc.component_digest = cm.component_digest \
                 WHERE dc.deployment_id = $1 \
                 ORDER BY dc.component_type, dc.component_name",
                &[&deployment_id.to_string()],
            )
            .await?;
        let mut components = rows
            .iter()
            .map(deployment_component_detail_from_pg_row)
            .collect::<Result<Vec<_>, _>>()?;
        for component in &mut components {
            let file_rows = tx
                .query(
                    "SELECT dcf.path, df.digest, f.size, dcf.role FROM t_deployment_component_file dcf \
                     JOIN t_deployment_file df ON df.deployment_id = dcf.deployment_id AND df.path = dcf.path \
                     JOIN t_file f ON f.digest = df.digest \
                     WHERE dcf.deployment_id = $1 AND dcf.component_name = $2 ORDER BY dcf.path",
                    &[&deployment_id.to_string(), &component.component_id.name.to_string()],
                )
                .await?;
            component.files = file_rows
                .iter()
                .map(|row| {
                    let role = get::<String, _>(row, "role")?
                        .parse::<ComponentFileRole>()
                        .map_err(|err| DbErrorRead::Generic(consistency_db_err(err.to_string())))?;
                    Ok(DeploymentComponentFileDetail {
                        file: deployment_file_record_from_pg_row(row)?,
                        role,
                    })
                })
                .collect::<Result<Vec<_>, DbErrorRead>>()?;
        }
        tx.commit().await?;
        Ok(components)
    }

    #[instrument(skip_all)]
    async fn get_deployment_component_wit(
        &self,
        deployment_id: DeploymentId,
        component_digest: &ComponentDigest,
    ) -> Result<Option<String>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let row = tx
            .query_opt(
                "SELECT cm.wit \
                 FROM t_deployment_component dc \
                 JOIN t_component_metadata cm ON dc.component_digest = cm.component_digest \
                 WHERE dc.deployment_id = $1 AND dc.component_digest = $2 \
                 LIMIT 1",
                &[&deployment_id.to_string(), &component_digest.as_slice()],
            )
            .await?;
        tx.commit().await?;
        row.map(|row| get::<String, _>(&row, "wit").map_err(DbErrorRead::Generic))
            .transpose()
    }

    #[instrument(skip(self))]
    async fn list_executions(
        &self,
        filter: ListExecutionsFilter,
        pagination: ExecutionListPagination,
    ) -> Result<Vec<ExecutionWithState>, DbErrorGeneric> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let result = list_executions(&tx, filter, &pagination).await?;

        tx.commit().await?;
        Ok(result)
    }

    #[instrument(skip(self))]
    async fn list_execution_events(
        &self,
        execution_id: &ExecutionId,
        pagination: Pagination<VersionType>,
        include_backtrace_id: bool,
    ) -> Result<ListExecutionEventsResponse, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, execution_id).await?;

        let events =
            list_execution_events(&tx, execution_id, pagination, include_backtrace_id).await?;
        let max_version = get_max_version(&tx, execution_id).await?;

        tx.commit().await?;
        Ok(ListExecutionEventsResponse {
            events,
            max_version,
        })
    }

    #[instrument(skip(self))]
    async fn get_execution_event_bounds_batch(
        &self,
        execution_ids: &[ExecutionId],
    ) -> Result<Vec<concepts::storage::ExecutionEventBounds>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let mut bounds = Vec::with_capacity(execution_ids.len());
        for execution_id in execution_ids {
            require_live_root(&tx, execution_id).await?;
            let length = std::num::NonZeroU16::new(1).expect("one is nonzero");
            let created = list_execution_events(
                &tx,
                execution_id,
                Pagination::NewerThan {
                    length,
                    cursor: 0,
                    including_cursor: true,
                },
                false,
            )
            .await?
            .into_iter()
            .next()
            .ok_or(DbErrorRead::NotFound)?;
            let latest = list_execution_events(
                &tx,
                execution_id,
                Pagination::OlderThan {
                    length,
                    cursor: VersionType::MAX,
                    including_cursor: true,
                },
                false,
            )
            .await?
            .into_iter()
            .next()
            .ok_or(DbErrorRead::NotFound)?;
            let finished =
                matches!(&latest.event, ExecutionRequest::Finished { .. }).then_some(latest);
            bounds.push(concepts::storage::ExecutionEventBounds {
                execution_id: execution_id.clone(),
                created,
                finished,
            });
        }
        tx.commit().await?;
        Ok(bounds)
    }

    #[instrument(skip(self))]
    async fn get_pending_state_batch(
        &self,
        execution_ids: &[ExecutionId],
    ) -> Result<Vec<concepts::storage::ExecutionStateWithVersion>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let mut states = Vec::with_capacity(execution_ids.len());
        for execution_id in execution_ids {
            match get_combined_state(&tx, execution_id).await {
                Ok(combined) => states.push(concepts::storage::ExecutionStateWithVersion {
                    execution_with_state: combined.execution_with_state,
                    max_version: get_max_version(&tx, execution_id).await?,
                }),
                Err(DbErrorRead::NotFound) => {} // skip missing executions
                Err(err) => return Err(err),
            }
        }
        tx.commit().await?;
        Ok(states)
    }

    #[instrument(skip(self))]
    async fn list_responses_filtered(
        &self,
        execution_id: &ExecutionId,
        pagination: Pagination<u32>,
        join_set: Option<&JoinSetId>,
    ) -> Result<ListResponsesResponse, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        reject_tombstoned_root(&tx, execution_id).await?;

        let max_cursor = get_max_response_cursor(&tx, execution_id).await?;
        let responses = list_responses(&tx, execution_id, Some(pagination), join_set).await?;

        tx.commit().await?;
        Ok(ListResponsesResponse::from_page(
            responses, max_cursor, pagination,
        ))
    }

    #[instrument(skip(self))]
    async fn list_execution_events_responses(
        &self,
        execution_id: &ExecutionId,
        req_since: &Version,
        req_max_length: std::num::NonZeroU16,
        req_include_backtrace_id: bool,
        resp_pagination: Pagination<u32>,
    ) -> Result<ExecutionWithStateRequestsResponses, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, execution_id).await?;

        let combined_state = get_combined_state(&tx, execution_id).await?;

        let events = list_execution_events(
            &tx,
            execution_id,
            Pagination::NewerThan {
                length: req_max_length,
                cursor: req_since.0,
                including_cursor: true,
            },
            req_include_backtrace_id,
        )
        .await?;

        let responses = list_responses(&tx, execution_id, Some(resp_pagination), None).await?;
        let max_version = get_max_version(&tx, execution_id).await?;
        let max_cursor = get_max_response_cursor(&tx, execution_id).await?;

        tx.commit().await?;

        Ok(ExecutionWithStateRequestsResponses {
            execution_with_state: combined_state.execution_with_state,
            events,
            responses,
            max_version,
            max_cursor,
        })
    }

    #[instrument(skip(self))]
    async fn upgrade_execution_component(
        &self,
        execution_id: &ExecutionId,
        old: &ComponentDigest,
        new: &ComponentDigest,
        reason: ComponentUpgradeReason,
        created_at: Timestamp,
    ) -> Result<(), DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, execution_id)
            .await
            .map_err(DbErrorWrite::from)?;

        upgrade_execution_component(&tx, execution_id, old, new, reason, created_at).await?;

        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn list_logs(
        &self,
        execution_id: &ExecutionId,
        show_derived: bool,
        filter: LogFilter,
        pagination: Pagination<LogCursor>,
    ) -> Result<ListLogsResponse, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, execution_id).await?;
        let responses = list_logs_tx(&tx, execution_id, show_derived, &filter, &pagination).await?;
        tx.commit().await?;
        Ok(responses)
    }

    #[instrument(skip(self))]
    async fn list_deployment_states(
        &self,
        current_time: Timestamp,
        pagination: Pagination<Option<DeploymentId>>,
        include_deployment_toml: bool,
        execution_counts: DeploymentExecutionCounts,
    ) -> Result<Vec<DeploymentState>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let deployments = list_deployment_states(
            &tx,
            current_time,
            pagination,
            include_deployment_toml,
            execution_counts,
        )
        .await?;
        tx.commit().await?;
        Ok(deployments)
    }

    async fn insert_deployment_with_components(
        &self,
        record: DeploymentRecord,
        component_metadata: Vec<ComponentMetadataRecord>,
        deployment_components: Vec<DeploymentComponentRecord>,
        deployment_component_files: Vec<DeploymentComponentFileRecord>,
    ) -> Result<(), DbErrorWrite> {
        let deployment_id = record.deployment_id;
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        // Parent row first so the t_deployment_component FK is satisfied within the tx.
        insert_deployment_tx(&tx, &record).await?;
        upsert_component_metadata_tx(&tx, &component_metadata).await?;
        insert_deployment_components_tx(&tx, deployment_id, &deployment_components).await?;
        insert_deployment_component_files_tx(&tx, deployment_id, &deployment_component_files)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn missing_digests(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<ContentDigest>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(
                "SELECT df.digest \
                 FROM t_deployment_file df \
                 LEFT JOIN t_file f ON f.digest = df.digest \
                 WHERE df.deployment_id = $1 AND f.digest IS NULL \
                 ORDER BY df.digest",
                &[&deployment_id.to_string()],
            )
            .await?;
        tx.commit().await?;
        rows.iter()
            .map(|row| get(row, "digest").map_err(DbErrorRead::Generic))
            .collect()
    }

    #[instrument(skip(self))]
    async fn list_deployment_files(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<DeploymentFileRecord>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let rows = tx
            .query(
                // LEFT JOIN: no FK ties t_deployment_file to t_file, so report every referenced file
                // rather than silently dropping one whose metadata row is (unexpectedly) absent.
                "SELECT df.path, df.digest, f.size FROM t_deployment_file df \
                 LEFT JOIN t_file f ON f.digest = df.digest \
                 WHERE df.deployment_id = $1 \
                 ORDER BY df.path, df.digest",
                &[&deployment_id.to_string()],
            )
            .await?;
        tx.commit().await?;
        rows.iter()
            .map(deployment_file_record_from_pg_row)
            .collect()
    }

    #[instrument(skip(self))]
    async fn activate_deployment(
        &self,
        deployment_id: DeploymentId,
        now: Timestamp,
        app_config_digest: Option<&str>,
    ) -> Result<(), DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        // Preserve an unrelated enqueued deployment.
        tx.execute(
            "UPDATE t_deployment SET status = 'inactive', updated_at = $1 WHERE status = 'active'",
            &[&now],
        )
        .await?;
        // Set target deployment to active, recording activation time.
        let rows = tx
            .execute(
                "UPDATE t_deployment SET status = 'active', last_active_at = $1, updated_at = $1, last_active_app_config_digest = $3 WHERE deployment_id = $2",
                &[&now, &deployment_id.to_string(), &app_config_digest],
            )
            .await?;
        if rows == 0 {
            return Err(DbErrorWrite::NotFound);
        }
        tx.commit().await?;
        Ok(())
    }

    async fn enqueue_deployment(
        &self,
        deployment_id: DeploymentId,
        now: Timestamp,
    ) -> Result<EnqueueOutcome, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let status_opt = tx
            .query_opt(
                "SELECT status FROM t_deployment WHERE deployment_id = $1",
                &[&deployment_id.to_string()],
            )
            .await?;
        let status = status_opt.as_ref().map(|r| r.get::<_, &str>("status"));
        if status.is_none() {
            return Err(DbErrorWrite::NotFound);
        }
        // Demote any previously enqueued deployment to inactive.
        tx.execute(
            "UPDATE t_deployment SET status = 'inactive', updated_at = $1 WHERE status = 'enqueued'",
            &[&now],
        )
        .await?;
        // The target is already active: it stays active, only the pending one was cleared.
        if status == Some("active") {
            tx.commit().await?;
            return Ok(EnqueueOutcome::AlreadyActive);
        }
        // Set target deployment to enqueued.
        let rows = tx
            .execute(
                "UPDATE t_deployment SET status = 'enqueued', updated_at = $2 WHERE deployment_id = $1",
                &[&deployment_id.to_string(), &now],
            )
            .await?;
        tx.commit().await?;
        if rows == 0 {
            return Err(DbErrorWrite::NotFound);
        }
        Ok(EnqueueOutcome::Enqueued)
    }

    async fn refresh_deployment(
        &self,
        deployment_id: DeploymentId,
        description: Option<String>,
        now: Timestamp,
    ) -> Result<(), DbErrorWrite> {
        let client_guard = self.client().await?;
        let rows = client_guard
            .execute(
                "UPDATE t_deployment SET description = NULLIF(COALESCE($1, description), ''), updated_at = $2 WHERE deployment_id = $3",
                &[&description, &now, &deployment_id.to_string()],
            )
            .await?;
        if rows == 0 {
            return Err(DbErrorWrite::NotFound);
        }
        Ok(())
    }

    #[instrument(skip(self))]
    async fn get_deployment(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Option<DeploymentRecord>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let row = tx
            .query_opt(
                "SELECT deployment_id, description, digest, created_at, updated_at, last_active_at, last_active_app_config_digest, status, deployment_toml, obelisk_version, created_by \
                 FROM t_deployment WHERE deployment_id = $1",
                &[&deployment_id.to_string()],
            )
            .await?;
        let record = match row {
            None => None,
            Some(r) => Some(
                deployment_record_with_files_tx(&tx, deployment_record_from_pg_row(&r)?).await?,
            ),
        };
        tx.commit().await?;
        Ok(record)
    }

    #[instrument(skip(self))]
    async fn get_deployment_id_by_digest(
        &self,
        digest: &ContentDigest,
    ) -> Result<Option<DeploymentId>, DbErrorRead> {
        let client_guard = self.client().await?;
        let row = client_guard
            .query_opt(
                "SELECT deployment_id FROM t_deployment WHERE digest = $1 AND superseded_by IS NULL",
                &[&digest.to_string()],
            )
            .await?;
        row.map(|row| {
            let deployment_id: String = get(&row, "deployment_id")?;
            deployment_id.parse::<DeploymentId>().map_err(|e| {
                DbErrorRead::Generic(consistency_db_err(format!("invalid deployment_id: {e}")))
            })
        })
        .transpose()
    }

    #[instrument(skip(self))]
    async fn get_active_deployment(&self) -> Result<Option<DeploymentRecord>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let row = tx
            .query_opt(
                "SELECT deployment_id, description, digest, created_at, updated_at, last_active_at, last_active_app_config_digest, status, deployment_toml, obelisk_version, created_by \
                 FROM t_deployment WHERE status = 'active' LIMIT 1",
                &[],
            )
            .await?;
        let record = match row {
            None => None,
            Some(r) => Some(
                deployment_record_with_files_tx(&tx, deployment_record_from_pg_row(&r)?).await?,
            ),
        };
        tx.commit().await?;
        Ok(record)
    }

    async fn get_current_deployment(&self) -> Result<Option<DeploymentRecord>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let row = tx
            .query_opt(
                "SELECT deployment_id, description, digest, created_at, updated_at, last_active_at, last_active_app_config_digest, status, deployment_toml, obelisk_version, created_by \
                 FROM t_deployment WHERE status IN ('enqueued', 'active') \
                 ORDER BY CASE status WHEN 'enqueued' THEN 0 ELSE 1 END LIMIT 1",
                &[],
            )
            .await?;
        let record = match row {
            None => None,
            Some(r) => Some(
                deployment_record_with_files_tx(&tx, deployment_record_from_pg_row(&r)?).await?,
            ),
        };
        tx.commit().await?;
        Ok(record)
    }

    #[instrument(skip(self))]
    async fn list_deployments(
        &self,
        pagination: Pagination<Option<DeploymentId>>,
    ) -> Result<Vec<DeploymentRecord>, DbErrorRead> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let mut params: Vec<Box<dyn tokio_postgres::types::ToSql + Sync + Send>> = Vec::new();
        let mut add_param = |p: Box<dyn tokio_postgres::types::ToSql + Sync + Send>| {
            params.push(p);
            format!("${}", params.len())
        };

        let mut sql = String::from(
            "SELECT deployment_id, description, digest, created_at, updated_at, last_active_at, last_active_app_config_digest, status, deployment_toml, obelisk_version, created_by \
             FROM t_deployment",
        );

        if let Some(cursor) = pagination.cursor() {
            let p_cursor = add_param(Box::new(cursor.to_string()));
            let p_fallback = add_param(Box::new(deployment_cursor_fallback_updated_at(*cursor)));
            write!(
                sql,
                " WHERE (updated_at, deployment_id) {rel} (COALESCE((SELECT updated_at FROM t_deployment WHERE deployment_id = {p_cursor}), {p_fallback}), {p_cursor})",
                rel = pagination.rel()
            )
            .expect("writing to string");
        }

        let (inner_order, outer_order) = if pagination.is_desc() {
            ("DESC", "")
        } else {
            ("ASC", "DESC")
        };

        write!(
            sql,
            " ORDER BY updated_at {inner_order}, deployment_id {inner_order} LIMIT {limit}",
            limit = pagination.length()
        )
        .expect("writing to string");

        let final_sql = if outer_order.is_empty() {
            sql
        } else {
            format!(
                "SELECT * FROM ({sql}) AS sub ORDER BY updated_at {outer_order}, deployment_id {outer_order}"
            )
        };

        let params_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
            params.iter().map(|p| p.as_ref() as _).collect();

        let rows = tx.query(&final_sql, &params_refs).await?;
        let mut records = rows
            .iter()
            .map(deployment_record_from_pg_row)
            .collect::<Result<Vec<_>, _>>()?;
        for record in &mut records {
            record.files = list_deployment_files_tx(&tx, record.deployment_id).await?;
        }
        tx.commit().await?;
        Ok(records)
    }

    #[instrument(skip(self))]
    async fn pause_execution(
        &self,
        execution_id: &ExecutionId,
        paused_at: Timestamp,
    ) -> Result<AppendResponse, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        // A `Locked` execution can concurrently append its own event for the same
        // version; retry the read+append on that lost race instead of surfacing it.
        // Bounded so a pathologically fast-appending execution fails loudly rather
        // than hanging the RPC forever.
        const CONFLICT_RETRY_LIMIT: u32 = 10;
        let mut last_conflict = None;
        for _ in 0..CONFLICT_RETRY_LIMIT {
            let tx = client_guard.transaction().await?;

            require_live_root(&tx, execution_id)
                .await
                .map_err(DbErrorWrite::from)?;
            let combined_state = get_combined_state(&tx, execution_id).await?;
            let mut appending_version = combined_state.get_next_version_fail_if_finished()?;
            debug!("Pausing with {appending_version}");
            if combined_state.reject_locked_activities()? {
                match append(
                    &tx,
                    execution_id,
                    AppendRequest {
                        created_at: paused_at,
                        event: ExecutionRequest::Unlocked(Unlocked {
                            unlocked_at: paused_at, // does not matter, about to append `Paused` in same tx.
                            reason: "paused".into(),
                        }),
                    },
                    appending_version,
                )
                .await
                {
                    Ok((version, _)) => appending_version = version,
                    Err(DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict)) => {
                        tx.rollback().await?;
                        last_conflict = Some(DbErrorWriteNonRetriable::Conflict);
                        continue;
                    }
                    Err(err) => {
                        let _ = tx.rollback().await;
                        return Err(err);
                    }
                }
            }
            match append(
                &tx,
                execution_id,
                AppendRequest {
                    created_at: paused_at,
                    event: ExecutionRequest::Paused,
                },
                appending_version,
            )
            .await
            {
                Ok((next_version, _notifier)) => {
                    tx.commit().await?;
                    return Ok(next_version);
                }
                Err(DbErrorWrite::NonRetriable(DbErrorWriteNonRetriable::Conflict)) => {
                    tx.rollback().await?;
                    last_conflict = Some(DbErrorWriteNonRetriable::Conflict);
                }
                Err(err) => {
                    let _ = tx.rollback().await;
                    return Err(err);
                }
            }
        }
        warn!("Exhausted retries pausing execution due to repeated version conflicts");
        Err(DbErrorWrite::NonRetriable(
            last_conflict.expect("loop always sets `last_conflict` before exiting"),
        ))
    }

    #[instrument(skip(self))]
    async fn unpause_execution(
        &self,
        execution_id: &ExecutionId,
        unpaused_at: Timestamp,
    ) -> Result<AppendResponse, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        require_live_root(&tx, execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        let combined_state = get_combined_state(&tx, execution_id).await?;
        let appending_version = combined_state.get_next_version_fail_if_finished()?;
        debug!("Unpausing with {appending_version}");
        let (next_version, _) = append(
            &tx,
            execution_id,
            AppendRequest {
                created_at: unpaused_at,
                event: ExecutionRequest::Unpaused,
            },
            appending_version,
        )
        .await?;

        tx.commit().await?;
        Ok(next_version)
    }

    #[instrument(skip(self))]
    async fn pause_delay(&self, delay_id: &DelayId) -> Result<(), DbErrorWrite> {
        let (execution_id, join_set_id) = delay_id.split_to_parts();
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, &execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        let rows_modified = tx
            .execute(
                "UPDATE t_delay SET is_paused = TRUE \
                 WHERE execution_id = $1 AND join_set_id = $2 AND delay_id = $3",
                &[
                    &execution_id.to_string(),
                    &join_set_id.to_string(),
                    &delay_id.to_string(),
                ],
            )
            .await?;
        if rows_modified == 0 {
            return Err(DbErrorWrite::NotFound);
        }
        tx.commit().await?;
        Ok(())
    }

    #[instrument(skip(self))]
    async fn unpause_delay(&self, delay_id: &DelayId) -> Result<(), DbErrorWrite> {
        let (execution_id, join_set_id) = delay_id.split_to_parts();
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        require_live_root(&tx, &execution_id)
            .await
            .map_err(DbErrorWrite::from)?;
        let rows_modified = tx
            .execute(
                "UPDATE t_delay SET is_paused = FALSE \
                 WHERE execution_id = $1 AND join_set_id = $2 AND delay_id = $3",
                &[
                    &execution_id.to_string(),
                    &join_set_id.to_string(),
                    &delay_id.to_string(),
                ],
            )
            .await?;
        if rows_modified == 0 {
            return Err(DbErrorWrite::NotFound);
        }
        tx.commit().await?;
        Ok(())
    }
}

async fn execution_is_non_terminal_tx(
    tx: &tokio_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<bool, DbErrorWrite> {
    Ok(tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM t_state WHERE execution_id = $1 AND state != 'finished')",
            &[&execution_id.to_string()],
        )
        .await?
        .get(0))
}

async fn execution_tree_references_active_deployment_tx(
    tx: &tokio_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<bool, DbErrorWrite> {
    let root = execution_id.to_string();
    Ok(tx
        .query_opt(
            "SELECT d.status FROM t_state s JOIN t_deployment d ON d.deployment_id = s.deployment_id WHERE s.execution_id = $1 AND s.is_top_level = TRUE FOR SHARE OF d",
            &[&root],
        )
        .await?
        .is_some_and(|row| row.get::<_, &str>(0) == "active"))
}

async fn get_cron_tx(
    tx: &Transaction<'_>,
    digest: &ComponentDigest,
) -> Result<CronRecord, DbErrorRead> {
    let row = tx.query_opt(
        "SELECT tracking_execution_id, last_target_execution_id, last_submitted_at, created_at FROM t_cron WHERE cron_digest = $1",
        &[digest],
    ).await?.ok_or(DbErrorRead::NotFound)?;
    let parse_id = |name| -> Result<Option<ExecutionId>, DbErrorRead> {
        row.get::<_, Option<String>>(name)
            .map(|id| {
                id.parse().map_err(|err| {
                    consistency_db_err(format!("Invalid cron execution ID: {err}")).into()
                })
            })
            .transpose()
    };
    Ok(CronRecord {
        cron_digest: digest.clone(),
        tracking_execution_id: parse_id("tracking_execution_id")?,
        last_target_execution_id: parse_id("last_target_execution_id")?,
        last_submitted_at: row.get("last_submitted_at"),
        created_at: row.get("created_at"),
    })
}

/// Whether the execution is a cron tracker: the current one of its cron, or an unadopted legacy one.
async fn execution_is_cron_tracker_tx(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
) -> Result<bool, DbErrorWrite> {
    let sql = format!(
        "SELECT EXISTS(SELECT 1 FROM t_state WHERE execution_id = $1 AND {CRON_TRACKER_PREDICATE})"
    );
    Ok(tx
        .query_one(&sql, &[&execution_id.to_string()])
        .await?
        .get(0))
}

/// Whether the execution is a cron tracker that the given form of deletion must keep.
/// An explicit delete keeps only the current tracker: unadopted legacy trackers can only be removed
/// this way, as their cron may never be deployed again. Deleting a fired once cron's tracker makes a
/// later deployment of the same cron fire it again.
// backcompat: 0.43.0-rc.11 and earlier trackers. Once unadopted trackers are no longer supported, remove
// `DeletionForm` and this function (callers use `execution_is_cron_tracker_tx`), the unadopted wording of
// `DbConnection::delete_execution_tree`, the `NOT EXISTS` branch of `CRON_TRACKER_PREDICATE`, and the
// `execution_is_cron_tracker_tx` checks of deployment roots, which exclude current trackers.
async fn cron_tracker_blocks_deletion_tx(
    tx: &Transaction<'_>,
    execution_id: &ExecutionId,
    form: DeletionForm,
) -> Result<bool, DbErrorWrite> {
    match form {
        DeletionForm::Bulk => execution_is_cron_tracker_tx(tx, execution_id).await,
        DeletionForm::Explicit => Ok(tx
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM t_state WHERE execution_id = $1 AND t_state.component_type = 'cron' AND EXISTS (SELECT 1 FROM t_cron c WHERE c.tracking_execution_id = t_state.execution_id))",
                &[&execution_id.to_string()],
            )
            .await?
            .get(0)),
    }
}

// backcompat: `form` exists for unadopted cron trackers, see `cron_tracker_blocks_deletion_tx`.
async fn delete_execution_tree_tx(
    tx: &tokio_postgres::Transaction<'_>,
    execution_id: &ExecutionId,
    force_non_terminal: bool,
    form: DeletionForm,
) -> Result<DeleteExecutionTreeResult, DbErrorWrite> {
    let root = execution_id.to_string();
    let state = tx
        .query_opt(
            "SELECT tombstoned FROM t_state WHERE execution_id = $1 AND is_top_level = TRUE FOR UPDATE",
            &[&root],
        )
        .await?;
    let Some(state) = state else {
        return Ok(DeleteExecutionTreeResult::AlreadyDeleted);
    };
    if state.get::<_, bool>(0) {
        return Ok(DeleteExecutionTreeResult::AlreadyDeleted);
    }
    if cron_tracker_blocks_deletion_tx(tx, execution_id, form).await? {
        return Ok(DeleteExecutionTreeResult::CronTracker);
    }
    let non_terminal = execution_is_non_terminal_tx(tx, execution_id).await?;
    if non_terminal {
        if !force_non_terminal {
            return Ok(DeleteExecutionTreeResult::NonTerminal);
        }
        if execution_tree_references_active_deployment_tx(tx, execution_id).await? {
            return Ok(DeleteExecutionTreeResult::ActiveDeployment);
        }
    }
    tx.execute(
        "UPDATE t_state SET tombstoned = TRUE WHERE execution_id = $1 AND is_top_level = TRUE",
        &[&root],
    )
    .await?;
    Ok(DeleteExecutionTreeResult::Deleted)
}

async fn deployment_has_non_terminal_root_tx(
    tx: &tokio_postgres::Transaction<'_>,
    deployment_id: DeploymentId,
) -> Result<bool, DbErrorWrite> {
    Ok(tx
        .query_one(
            &format!("SELECT EXISTS(SELECT 1 FROM t_state WHERE deployment_id = $1 AND is_top_level = TRUE AND tombstoned = FALSE AND state != 'finished' AND {NOT_CURRENT_CRON_TRACKER})"),
            &[&deployment_id.to_string()],
        )
        .await?
        .get(0))
}

async fn deployment_execution_roots_tx(
    tx: &tokio_postgres::Transaction<'_>,
    deployment_id: DeploymentId,
    limit: u32,
) -> Result<Vec<ExecutionId>, DbErrorWrite> {
    Ok(tx
        .query(
            &format!("SELECT execution_id FROM t_state WHERE deployment_id = $1 AND is_top_level = TRUE AND tombstoned = FALSE AND {NOT_CURRENT_CRON_TRACKER} ORDER BY execution_id LIMIT $2"),
            &[&deployment_id.to_string(), &i64::from(limit)],
        )
        .await?
        .into_iter()
        .map(|row| {
            row.get::<_, String>(0)
                .parse::<ExecutionId>()
                .expect("database execution id must be valid")
        })
        .collect())
}

async fn delete_deployment_tx(
    tx: &tokio_postgres::Transaction<'_>,
    deployment_id: DeploymentId,
    delete_executions: bool,
    force_non_terminal: bool,
    root_limit: u32,
) -> Result<DeleteDeploymentResult, DbErrorWrite> {
    let status = tx
        .query_opt(
            "SELECT status FROM t_deployment WHERE deployment_id = $1",
            &[&deployment_id.to_string()],
        )
        .await?
        .map(|row| row.get::<_, String>(0));
    match status.as_deref() {
        None => return Ok(DeleteDeploymentResult::AlreadyDeleted),
        Some("active") => return Ok(DeleteDeploymentResult::Active),
        Some("enqueued") => return Ok(DeleteDeploymentResult::Enqueued),
        Some("inactive") => {}
        Some(_) => {
            return Err(DbErrorWrite::NonRetriable(
                DbErrorWriteNonRetriable::Conflict,
            ));
        }
    }
    let mut roots =
        deployment_execution_roots_tx(tx, deployment_id, root_limit.saturating_add(1)).await?;
    let has_more_roots = roots.len() > root_limit as usize;
    roots.truncate(root_limit as usize);
    if !roots.is_empty() && !delete_executions {
        return Ok(DeleteDeploymentResult::Referenced {
            execution_trees: roots.len() as u64,
        });
    }
    if delete_executions {
        for root in &roots {
            if execution_is_cron_tracker_tx(tx, root).await? {
                return Ok(DeleteDeploymentResult::Referenced {
                    execution_trees: roots.len() as u64,
                });
            }
            if execution_is_non_terminal_tx(tx, root).await? {
                if !force_non_terminal {
                    return Ok(DeleteDeploymentResult::ReferencedByNonTerminal {
                        execution_trees: roots.len() as u64,
                    });
                }
                if execution_tree_references_active_deployment_tx(tx, root).await? {
                    return Ok(DeleteDeploymentResult::ReferencedByActiveDeployment {
                        execution_trees: roots.len() as u64,
                    });
                }
            }
        }
        for root in &roots {
            let outcome =
                delete_execution_tree_tx(tx, root, force_non_terminal, DeletionForm::Bulk).await?;
            debug_assert_eq!(outcome, DeleteExecutionTreeResult::Deleted);
        }
    }
    if has_more_roots {
        return Ok(DeleteDeploymentResult::Deleted {
            deleted_execution_trees: roots.len() as u64,
        });
    }
    let id = deployment_id.to_string();
    // A cron is shared by every deployment containing it. When the last one is deleted, delete the cron's
    // registration and its current tracker (always pending, deleted regardless of `force_non_terminal`).
    // Deploying the same cron again starts from scratch: a once cron fires again.
    let trackers = tx
        .query("DELETE FROM t_cron WHERE cron_digest IN (SELECT component_digest FROM t_deployment_component WHERE deployment_id = $1 AND component_type = 'cron') AND NOT EXISTS (SELECT 1 FROM t_deployment_component dc WHERE dc.component_digest = t_cron.cron_digest AND dc.component_type = 'cron' AND dc.deployment_id != $1) RETURNING tracking_execution_id", &[&id])
        .await?;
    for tracker in trackers {
        if let Some(tracker) = tracker.get::<_, Option<String>>(0) {
            tx.execute(
                "UPDATE t_state SET tombstoned = TRUE WHERE execution_id = $1 AND is_top_level = TRUE",
                &[&tracker],
            )
            .await?;
        }
    }
    tx.execute(
        "DELETE FROM t_deployment_component_file WHERE deployment_id = $1",
        &[&id],
    )
    .await?;
    tx.execute(
        "DELETE FROM t_deployment_file WHERE deployment_id = $1",
        &[&id],
    )
    .await?;
    tx.execute(
        "DELETE FROM t_deployment_component WHERE deployment_id = $1",
        &[&id],
    )
    .await?;
    tx.execute("DELETE FROM t_deployment WHERE deployment_id = $1", &[&id])
        .await?;
    Ok(DeleteDeploymentResult::Deleted {
        deleted_execution_trees: roots.len() as u64,
    })
}

#[async_trait]
impl DbAdmin for PostgresConnection {
    async fn append_system_event(&self, event: SystemEvent) -> Result<(), DbErrorWrite> {
        self.client().await?.execute(
            "INSERT INTO t_system_event (event_id, node_run_id, created_at, level, code, execution_id, deployment_id, details, dedupe_key, cas_digest, app_config_digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT (code, deployment_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
            &[&event.event_id.to_string(), &event.node_run_id.to_string(), &event.created_at, &event.level.as_str(), &event.code,
              &event.execution_id.map(|id| id.to_string()), &event.deployment_id.map(|id| id.to_string()), &Json(event.details), &event.dedupe_key, &event.cas_digest.map(|digest| digest.to_string()), &event.app_config_digest],
        ).await?;
        Ok(())
    }

    async fn append_system_event_with_cas(
        &self,
        event: SystemEvent,
        content: Vec<u8>,
    ) -> Result<(), DbErrorWrite> {
        let digest = event.cas_digest.as_ref().expect("CAS digest must be set");
        let size = i64::try_from(content.len()).map_err(|err| {
            DbErrorWrite::from(DbErrorGeneric::Uncategorized {
                reason: format!("system event CAS detail too large: {err}").into(),
                context: SpanTrace::capture(),
                source: Some(Arc::new(err)),
                loc: Location::caller(),
            })
        })?;
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "INSERT INTO t_file (digest, content, size) VALUES ($1, $2, $3) ON CONFLICT (digest) DO NOTHING",
            &[&digest.to_string(), &content, &size],
        )
        .await?;
        tx.execute(
            "INSERT INTO t_system_event (event_id, node_run_id, created_at, level, code, execution_id, deployment_id, details, dedupe_key, cas_digest, app_config_digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT (code, deployment_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING",
            &[&event.event_id.to_string(), &event.node_run_id.to_string(), &event.created_at, &event.level.as_str(), &event.code,
              &event.execution_id.map(|id| id.to_string()), &event.deployment_id.map(|id| id.to_string()), &Json(event.details), &event.dedupe_key, &digest.to_string(), &event.app_config_digest],
        ).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_system_events(
        &self,
        filter: SystemEventFilter,
    ) -> Result<Vec<SystemEvent>, DbErrorRead> {
        let rows = self
            .client()
            .await?
            .query(
                &db_common::system_event_list_sql(&filter, |i| {
                    format!(
                        "${i}{}",
                        match i {
                            7 => "::bigint",
                            8 | 9 => "::timestamptz",
                            _ => "::text",
                        }
                    )
                }),
                &[
                    &filter.event_id.map(|id| id.to_string()),
                    &filter.node_run_id.map(|id| id.to_string()),
                    &filter.level.map(SystemEventLevel::as_str),
                    &filter.code,
                    &filter.deployment_id.map(|id| id.to_string()),
                    &filter.before_event_id.map(|id| id.to_string()),
                    &i64::from(filter.limit.clamp(1, 1000)),
                    &filter.created_from,
                    &filter.created_to,
                ],
            )
            .await?;
        rows.into_iter()
            .map(|row| {
                let level: String = get(&row, 3)?;
                let execution_id: Option<String> = get(&row, 5)?;
                let deployment_id: Option<String> = get(&row, 6)?;
                Ok(SystemEvent {
                    event_id: get::<String, _>(&row, 0)?.parse().map_err(|err| {
                        consistency_db_err(format!("invalid system event ID: {err}"))
                    })?,
                    node_run_id: get::<String, _>(&row, 1)?
                        .parse()
                        .map_err(|err| consistency_db_err(format!("invalid node run ID: {err}")))?,
                    app_config_digest: get(&row, 9)?,
                    created_at: get(&row, 2)?,
                    level: match level.as_str() {
                        "debug" => SystemEventLevel::Debug,
                        "warning" => SystemEventLevel::Warning,
                        "error" => SystemEventLevel::Error,
                        _ => SystemEventLevel::Info,
                    },
                    code: get(&row, 4)?,
                    dedupe_key: None,
                    cas_digest: get::<Option<String>, _>(&row, 8)?
                        .map(|digest| digest.parse())
                        .transpose()
                        .map_err(|err| {
                            consistency_db_err(format!("invalid system event CAS digest: {err}"))
                        })?,
                    execution_id: execution_id
                        .map(|id| id.parse())
                        .transpose()
                        .map_err(|err| {
                            consistency_db_err(format!("invalid system event execution id: {err}"))
                        })?,
                    deployment_id: deployment_id.map(|id| id.parse()).transpose().map_err(
                        |err| {
                            consistency_db_err(format!("invalid system event deployment id: {err}"))
                        },
                    )?,
                    details: get::<Json<serde_json::Value>, _>(&row, 7)?.0,
                })
            })
            .collect()
    }

    async fn get_storage_status(&self) -> Result<StorageStatus, DbErrorRead> {
        let row = self.client().await?.query_one(
            "SELECT pg_database_size(current_database()), (SELECT COUNT(*) FROM t_state WHERE tombstoned = FALSE), (SELECT COUNT(*) FROM t_deployment), (SELECT COUNT(*) FROM t_system_event)", &[]
        ).await?;
        Ok(StorageStatus {
            database_bytes: u64::try_from(get::<i64, _>(&row, 0)?).ok(),
            execution_count: get::<i64, _>(&row, 1)?.cast_unsigned(),
            deployment_count: get::<i64, _>(&row, 2)?.cast_unsigned(),
            system_event_count: get::<i64, _>(&row, 3)?.cast_unsigned(),
        })
    }

    async fn retain_system_events(
        &self,
        created_before: Timestamp,
        limit: u32,
        keep_node_run_id: NodeRunId,
        dry_run: bool,
    ) -> Result<SystemEventRetentionResult, DbErrorWrite> {
        let limit = limit.clamp(1, 10_000);
        let keep_node_run_id = keep_node_run_id.to_string();
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let rows = tx
            .query(
                "SELECT event_id FROM t_system_event WHERE created_at < $1 AND node_run_id <> $3 ORDER BY created_at, event_id LIMIT $2",
                &[&created_before, &(i64::from(limit) + 1), &keep_node_run_id],
            )
            .await?;
        let has_more = rows.len() > limit as usize;
        let deleted = if dry_run {
            rows.len().min(limit as usize) as u64
        } else {
            tx
            .execute(
                "DELETE FROM t_system_event WHERE event_id IN (SELECT event_id FROM t_system_event WHERE created_at < $1 AND node_run_id <> $3 ORDER BY created_at, event_id LIMIT $2)",
                &[&created_before, &i64::from(limit), &keep_node_run_id],
            )
            .await?
        };
        tx.commit().await?;
        Ok(SystemEventRetentionResult { deleted, has_more })
    }

    async fn delete_execution_tree(
        &self,
        execution_id: &ExecutionId,
        force_non_terminal: bool,
    ) -> Result<DeleteExecutionTreeResult, DbErrorWrite> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let result = delete_execution_tree_tx(
            &tx,
            execution_id,
            force_non_terminal,
            DeletionForm::Explicit,
        )
        .await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn retain_executions(
        &self,
        retention: RetentionPolicy,
        batch_size: u32,
        force_non_terminal: bool,
        dry_run: bool,
        cursor: Option<ExecutionRetentionCursor>,
    ) -> Result<CleanupResult, DbErrorWrite> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let eligible = format!(
            "{} AND NOT ({CRON_TRACKER_PREDICATE})",
            if force_non_terminal {
                "TRUE"
            } else {
                "state = 'finished'"
            }
        );
        let after_created = if cursor.is_some() {
            "(created_at, execution_id) > ($3, $4)"
        } else {
            "$3::timestamptz IS NULL AND $4::text IS NULL"
        };
        let after_updated = if cursor.is_some() {
            "(updated_at, execution_id) > ($3, $4)"
        } else {
            "$3::timestamptz IS NULL AND $4::text IS NULL"
        };
        let rows = match retention {
            RetentionPolicy::Count(count) => {
                let before_retained = if count == 0 {
                    "$2::bigint >= 0".to_owned()
                } else {
                    format!("(created_at, execution_id) < (
                               SELECT created_at, execution_id FROM t_state
                               WHERE is_top_level = TRUE AND tombstoned = FALSE AND {eligible}
                               ORDER BY created_at DESC, execution_id DESC LIMIT 1 OFFSET GREATEST($2::bigint - 1, 0))")
                };
                tx.query(
                &format!("SELECT execution_id, created_at FROM t_state
                         WHERE is_top_level = TRUE AND tombstoned = FALSE AND {eligible}
                           AND ({before_retained})
                           AND ({after_created})
                         ORDER BY created_at, execution_id LIMIT $1"),
                &[&(i64::from(batch_size) + 1), &i64::from(count), &cursor.map(|c| c.timestamp), &cursor.map(|c| c.execution_id.to_string())],
            ).await?
            },
            RetentionPolicy::CreatedAtOrAfter(cutoff) => tx.query(
                &format!("SELECT execution_id, updated_at FROM t_state WHERE is_top_level = TRUE AND {eligible} AND tombstoned = FALSE AND updated_at < $2 AND ({after_updated}) ORDER BY updated_at, execution_id LIMIT $1"),
                &[&(i64::from(batch_size) + 1), &cutoff, &cursor.map(|c| c.timestamp), &cursor.map(|c| c.execution_id.to_string())],
            ).await?,
        };
        let has_more = rows.len() > batch_size as usize;
        let mut result = CleanupResult {
            retained: match retention {
                RetentionPolicy::Count(count) => u64::from(count),
                RetentionPolicy::CreatedAtOrAfter(_) => 0,
            },
            has_more,
            next_execution_cursor: cursor,
            ..Default::default()
        };
        for row in rows.into_iter().take(batch_size as usize) {
            let candidate = ExecutionRetentionCursor {
                execution_id: row
                    .get::<_, String>(0)
                    .parse()
                    .expect("database execution id must be top-level"),
                timestamp: row.get(1),
            };
            let id = ExecutionId::TopLevel(candidate.execution_id);
            if dry_run
                && (execution_is_cron_tracker_tx(&tx, &id).await?
                    || (execution_is_non_terminal_tx(&tx, &id).await?
                        && (!force_non_terminal
                            || execution_tree_references_active_deployment_tx(&tx, &id).await?)))
            {
                result.blocked_non_terminal += 1;
            } else if dry_run {
                result.deleted_execution_trees += 1;
            } else {
                match delete_execution_tree_tx(&tx, &id, force_non_terminal, DeletionForm::Bulk)
                    .await?
                {
                    DeleteExecutionTreeResult::Deleted => result.deleted_execution_trees += 1,
                    DeleteExecutionTreeResult::NonTerminal
                    | DeleteExecutionTreeResult::ActiveDeployment
                    | DeleteExecutionTreeResult::CronTracker => {
                        result.blocked_non_terminal += 1;
                    }
                    DeleteExecutionTreeResult::AlreadyDeleted => {}
                }
            }
            result.next_execution_cursor = Some(candidate);
        }
        tx.commit().await?;
        Ok(result)
    }

    async fn delete_deployment(
        &self,
        deployment_id: DeploymentId,
        delete_executions: bool,
        force_non_terminal: bool,
    ) -> Result<DeleteDeploymentResult, DbErrorWrite> {
        const ROOT_BATCH_SIZE: u32 = 1000;
        let mut client = self.client().await?;
        let mut deleted_execution_trees = 0;
        loop {
            let tx = client.transaction().await?;
            let result = delete_deployment_tx(
                &tx,
                deployment_id,
                delete_executions,
                force_non_terminal,
                ROOT_BATCH_SIZE,
            )
            .await?;
            tx.commit().await?;
            match result {
                DeleteDeploymentResult::Deleted {
                    deleted_execution_trees: deleted,
                } => {
                    deleted_execution_trees += deleted;
                    let exists = client
                        .query_one(
                            "SELECT EXISTS(SELECT 1 FROM t_deployment WHERE deployment_id = $1)",
                            &[&deployment_id.to_string()],
                        )
                        .await?
                        .get::<_, bool>(0);
                    if !exists {
                        return Ok(DeleteDeploymentResult::Deleted {
                            deleted_execution_trees,
                        });
                    }
                }
                other => return Ok(other),
            }
        }
    }

    async fn retain_deployments(
        &self,
        retention: RetentionPolicy,
        batch_size: u32,
        delete_executions: bool,
        force_non_terminal: bool,
        dry_run: bool,
        cursor: Option<DeploymentRetentionCursor>,
    ) -> Result<CleanupResult, DbErrorWrite> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let after = if cursor.is_some() {
            "(updated_at, deployment_id) > ($3, $4)"
        } else {
            "$3::timestamptz IS NULL AND $4::text IS NULL"
        };
        let mut rows = match retention {
            RetentionPolicy::Count(count) => {
                let before_retained = if count == 0 {
                    "$1::bigint >= 0".to_owned()
                } else {
                    "(updated_at, deployment_id) < (
                               SELECT updated_at, deployment_id FROM t_deployment
                               WHERE status = 'inactive' AND deployment_id NOT IN (SELECT deployment_id FROM t_deployment WHERE status = 'inactive' AND last_active_at IS NOT NULL ORDER BY last_active_at DESC LIMIT 1)
                               ORDER BY updated_at DESC, deployment_id DESC LIMIT 1 OFFSET GREATEST($1::bigint - 1, 0))".to_string()
                };
                tx.query(
                &format!("SELECT deployment_id, updated_at FROM t_deployment
                         WHERE status = 'inactive' AND deployment_id NOT IN (SELECT deployment_id FROM t_deployment WHERE status = 'inactive' AND last_active_at IS NOT NULL ORDER BY last_active_at DESC LIMIT 1)
                           AND ({before_retained})
                           AND ({after})
                         ORDER BY updated_at, deployment_id LIMIT $2"),
                &[&i64::from(count), &(i64::from(batch_size) + 1), &cursor.map(|c| c.timestamp), &cursor.map(|c| c.deployment_id.to_string())],
            ).await?
            },
            RetentionPolicy::CreatedAtOrAfter(cutoff) => tx.query(
                &format!("SELECT deployment_id, updated_at FROM t_deployment WHERE status = 'inactive' AND deployment_id NOT IN (SELECT deployment_id FROM t_deployment WHERE status = 'inactive' AND last_active_at IS NOT NULL ORDER BY last_active_at DESC LIMIT 1) AND updated_at < $1 AND ({after}) ORDER BY updated_at ASC, deployment_id ASC LIMIT $2"),
                &[&cutoff, &(i64::from(batch_size) + 1), &cursor.map(|c| c.timestamp), &cursor.map(|c| c.deployment_id.to_string())],
            ).await?,
        };
        let more_deployments = rows.len() > batch_size as usize;
        rows.truncate(batch_size as usize);
        let mut result = CleanupResult {
            retained: match retention {
                RetentionPolicy::Count(count) => u64::from(count),
                RetentionPolicy::CreatedAtOrAfter(_) => 0,
            },
            has_more: more_deployments,
            next_deployment_cursor: cursor,
            ..Default::default()
        };
        for row in rows {
            let root_limit = batch_size
                - u32::try_from(result.deleted_execution_trees)
                    .expect("deleted execution trees are bounded by batch_size");
            if root_limit == 0 {
                result.has_more = true;
                break;
            }
            let id = row
                .get::<_, String>(0)
                .parse::<DeploymentId>()
                .expect("database deployment id must be valid");
            let candidate = DeploymentRetentionCursor {
                deployment_id: id,
                timestamp: row.get(1),
            };
            let mut roots =
                deployment_execution_roots_tx(&tx, id, root_limit.saturating_add(1)).await?;
            let more_roots = roots.len() > root_limit as usize;
            roots.truncate(root_limit as usize);
            if !roots.is_empty() && !delete_executions {
                if deployment_has_non_terminal_root_tx(&tx, id).await? {
                    result.blocked_non_terminal += 1;
                } else {
                    result.blocked_by_execution_reference += 1;
                }
            } else {
                let mut blocked = false;
                if delete_executions {
                    for root in &roots {
                        let non_terminal = execution_is_non_terminal_tx(&tx, root).await?;
                        blocked |= execution_is_cron_tracker_tx(&tx, root).await?
                            || non_terminal
                                && (!force_non_terminal
                                    || execution_tree_references_active_deployment_tx(&tx, root)
                                        .await?);
                    }
                }
                if blocked {
                    result.blocked_non_terminal += 1;
                } else {
                    result.deleted_execution_trees += roots.len() as u64;
                    if more_roots {
                        result.has_more = true;
                    } else {
                        result.deleted_deployments += 1;
                    }
                    if !dry_run {
                        let outcome = delete_deployment_tx(
                            &tx,
                            id,
                            delete_executions,
                            force_non_terminal,
                            root_limit,
                        )
                        .await?;
                        debug_assert!(matches!(outcome, DeleteDeploymentResult::Deleted { .. }));
                    }
                    if more_roots {
                        break;
                    }
                }
            }
            result.next_deployment_cursor = Some(candidate);
        }
        tx.commit().await?;
        Ok(result)
    }

    async fn gc_executions(
        &self,
        batch_size: u32,
        after: Option<ExecutionIdTopLevel>,
    ) -> Result<ExecutionGcResult, DbErrorWrite> {
        let mut client = self.client().await?;
        let tx = client.transaction().await?;
        let row = if let Some(after) = after {
            tx.query_opt(
                "SELECT execution_id FROM t_state WHERE is_top_level = TRUE AND tombstoned = TRUE AND execution_id > $1 ORDER BY execution_id FOR UPDATE SKIP LOCKED LIMIT 1",
                &[&after.to_string()],
            )
            .await?
        } else {
            tx.query_opt(
                "SELECT execution_id FROM t_state WHERE is_top_level = TRUE AND tombstoned = TRUE ORDER BY execution_id FOR UPDATE SKIP LOCKED LIMIT 1",
                &[],
            )
            .await?
        };
        let Some(row) = row else {
            let limit = i64::from(batch_size.max(1));
            for (table, predicate) in [
                (
                    "t_wasm_backtrace",
                    "NOT EXISTS (SELECT 1 FROM t_execution_backtrace e WHERE e.backtrace_hash = t_wasm_backtrace.backtrace_hash)",
                ),
                (
                    "t_component_source",
                    "NOT EXISTS (SELECT 1 FROM t_deployment_component d WHERE d.component_digest = t_component_source.component_digest)",
                ),
                (
                    "t_component_metadata",
                    "NOT EXISTS (SELECT 1 FROM t_deployment_component d WHERE d.component_digest = t_component_metadata.component_digest)",
                ),
            ] {
                let deleted_rows = tx.execute(
                    &format!("DELETE FROM {table} WHERE ctid IN (SELECT ctid FROM {table} WHERE {predicate} LIMIT $1)"),
                    &[&limit],
                ).await?;
                if deleted_rows > 0 {
                    tx.commit().await?;
                    return Ok(ExecutionGcResult {
                        tombstoned_roots: 0,
                        deleted_rows,
                        has_more: true,
                        skipped_locked_root: None,
                    });
                }
            }
            tx.commit().await?;
            return Ok(ExecutionGcResult {
                tombstoned_roots: 0,
                deleted_rows: 0,
                has_more: false,
                skipped_locked_root: None,
            });
        };
        let root = row.get::<_, String>(0);
        let root_id = root
            .parse::<ExecutionId>()
            .expect("database execution id must be valid")
            .get_top_level();
        let descendants_start = format!("{root}.");
        let tree_end = db_common::execution_tree_upper_bound(&root);
        let limit = i64::from(batch_size.max(1));
        let propagated = tx
            .execute(
                "UPDATE t_state SET tombstoned = TRUE WHERE ctid IN (SELECT ctid FROM t_state WHERE execution_id >= $1 AND execution_id < $2 AND tombstoned = FALSE ORDER BY execution_id LIMIT $3)",
                &[&descendants_start, &tree_end, &limit],
            )
            .await?;
        if propagated > 0 {
            tx.commit().await?;
            return Ok(ExecutionGcResult {
                tombstoned_roots: 1,
                deleted_rows: propagated,
                has_more: true,
                skipped_locked_root: None,
            });
        }
        let locked = tx
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM t_state WHERE (execution_id >= $1 AND execution_id < $2) AND state = 'locked')",
                &[&root, &tree_end],
            )
            .await?
            .get::<_, bool>(0);
        if locked {
            tx.commit().await?;
            return Ok(ExecutionGcResult {
                tombstoned_roots: 1,
                deleted_rows: 0,
                has_more: true,
                skipped_locked_root: Some(root_id),
            });
        }

        let deleted_rows = tx
            .execute(
                "DELETE FROM t_state WHERE ctid IN (SELECT ctid FROM t_state WHERE execution_id >= $1 AND execution_id < $2 ORDER BY execution_id LIMIT $3)",
                &[&descendants_start, &tree_end, &limit],
            )
            .await?;
        if deleted_rows > 0 {
            tx.commit().await?;
            return Ok(ExecutionGcResult {
                tombstoned_roots: 1,
                deleted_rows,
                has_more: true,
                skipped_locked_root: None,
            });
        }
        for (table, predicate) in [
            (
                "t_join_set_response",
                "(execution_id >= $1 AND execution_id < $2) OR (child_execution_id >= $1 AND child_execution_id < $2)",
            ),
            ("t_delay", "execution_id >= $1 AND execution_id < $2"),
            (
                "t_execution_backtrace",
                "execution_id >= $1 AND execution_id < $2",
            ),
            ("t_log", "execution_id >= $1 AND execution_id < $2"),
            (
                "t_execution_log",
                "execution_id >= $1 AND execution_id < $2",
            ),
        ] {
            let deleted_rows = tx
                .execute(
                    &format!("DELETE FROM {table} WHERE ctid IN (SELECT ctid FROM {table} WHERE {predicate} LIMIT $3)"),
                    &[&root, &tree_end, &limit],
                )
                .await?;
            if deleted_rows > 0 {
                tx.commit().await?;
                return Ok(ExecutionGcResult {
                    tombstoned_roots: 1,
                    deleted_rows,
                    has_more: true,
                    skipped_locked_root: None,
                });
            }
        }
        lock_join_set_response_append_order(&tx, &ExecutionId::TopLevel(root_id)).await?;
        let remaining = tx
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM t_state WHERE execution_id >= $1 AND execution_id < $3 UNION ALL SELECT 1 FROM t_join_set_response WHERE (execution_id >= $2 AND execution_id < $3) OR (child_execution_id >= $2 AND child_execution_id < $3) UNION ALL SELECT 1 FROM t_delay WHERE execution_id >= $2 AND execution_id < $3 UNION ALL SELECT 1 FROM t_execution_backtrace WHERE execution_id >= $2 AND execution_id < $3 UNION ALL SELECT 1 FROM t_log WHERE execution_id >= $2 AND execution_id < $3 UNION ALL SELECT 1 FROM t_execution_log WHERE execution_id >= $2 AND execution_id < $3)",
                &[&descendants_start, &root, &tree_end],
            )
            .await?
            .get::<_, bool>(0);
        if !remaining {
            let deleted_rows = tx
                .execute(
                    "DELETE FROM t_state WHERE execution_id = $1 AND is_top_level = TRUE AND tombstoned = TRUE",
                    &[&root],
                )
                .await?;
            tx.commit().await?;
            return Ok(ExecutionGcResult {
                tombstoned_roots: 0,
                deleted_rows,
                has_more: true,
                skipped_locked_root: None,
            });
        }
        tx.commit().await?;
        Ok(ExecutionGcResult {
            tombstoned_roots: 0,
            deleted_rows: 0,
            has_more: false,
            skipped_locked_root: None,
        })
    }
}

#[async_trait]
impl CasGc for PostgresConnection {
    #[instrument(skip(self))]
    async fn upload_blob(
        &self,
        content: Vec<u8>,
        uploaded_at: Timestamp,
    ) -> Result<ContentDigest, DbErrorWrite> {
        let digest = compute_file_digest(&content);
        let size = i64::try_from(content.len()).map_err(|err| DbErrorGeneric::Uncategorized {
            reason: format!("deployment file too large: {err}").into(),
            context: SpanTrace::capture(),
            source: Some(Arc::new(err)),
            loc: Location::caller(),
        })?;
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        tx.execute(
            "INSERT INTO t_file (digest, content, size) VALUES ($1, $2, $3) \
             ON CONFLICT (digest) DO NOTHING",
            &[&digest.to_string(), &content, &size],
        )
        .await?;
        tx.execute(
            "INSERT INTO t_file_upload (digest, uploaded_at) VALUES ($1, $2) \
             ON CONFLICT (digest) DO UPDATE SET uploaded_at = excluded.uploaded_at",
            &[&digest.to_string(), &uploaded_at],
        )
        .await?;
        tx.commit().await?;
        Ok(digest)
    }

    async fn gc_cas(
        &self,
        dry_run: bool,
        batch_size: u32,
        uploaded_before: Timestamp,
    ) -> Result<CasGcResult, DbErrorWrite> {
        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;
        let limit = batch_size.clamp(1, 10_000);
        if !dry_run {
            tx.execute(
                "DELETE FROM t_file_upload WHERE uploaded_at < $1",
                &[&uploaded_before],
            )
            .await?;
        }
        let orphans = tx
            .query(
                "WITH candidates AS (\
                     SELECT digest, size FROM t_file WHERE \
                             NOT EXISTS (SELECT 1 FROM t_deployment_file r WHERE r.digest = t_file.digest) \
                             AND NOT EXISTS (SELECT 1 FROM t_component_source r WHERE r.digest = t_file.digest) \
                             AND NOT EXISTS (SELECT 1 FROM t_system_event r WHERE r.cas_digest = t_file.digest) \
                             AND NOT EXISTS (SELECT 1 FROM t_file_upload r WHERE r.digest = t_file.digest AND r.uploaded_at >= $4) \
                             ORDER BY digest LIMIT $1\
                 ), measured AS (\
                     SELECT digest, size, ROW_NUMBER() OVER (ORDER BY digest) AS ordinal, \
                     COUNT(*) OVER () AS candidate_count, \
                     CAST(SUM(size) OVER (ORDER BY digest ROWS UNBOUNDED PRECEDING) AS BIGINT) AS cumulative_size \
                     FROM candidates\
                 ) \
                 SELECT digest, size, candidate_count FROM measured \
                 WHERE ordinal <= $2 AND (cumulative_size <= $3 OR ordinal = 1) ORDER BY digest",
                &[
                    &(i64::from(limit) + 1),
                    &i64::from(limit),
                    &i64::try_from(CAS_GC_BATCH_SIZE_BYTES).unwrap(),
                    &uploaded_before,
                ],
            )
            .await?;
        let candidate_count = orphans.first().map_or(0, |row| row.get::<_, i64>(2));
        let has_more = candidate_count > i64::try_from(orphans.len()).unwrap();
        let orphan_blobs = orphans.len() as u64;
        let deleted_bytes = orphans
            .iter()
            .map(|row| row.get::<_, i64>(1).cast_unsigned())
            .sum();
        let deleted_blobs = if dry_run {
            0
        } else {
            let digests = orphans
                .iter()
                .map(|row| row.get::<_, String>(0))
                .collect::<Vec<_>>();
            tx.execute("DELETE FROM t_file WHERE digest = ANY($1)", &[&digests])
                .await?
        };
        tx.commit().await?;
        Ok(CasGcResult {
            orphan_blobs,
            deleted_blobs,
            deleted_bytes: if dry_run || deleted_blobs > 0 {
                deleted_bytes
            } else {
                0
            },
            has_more,
        })
    }
}

#[async_trait]
impl Cas for PostgresConnection {
    async fn read_blob(&self, digest: &ContentDigest) -> Result<Option<Vec<u8>>, CasError> {
        let mut client_guard = self
            .client()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        let tx = client_guard
            .transaction()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        let row = tx
            .query_opt(
                "SELECT content FROM t_file WHERE digest = $1",
                &[&digest.to_string()],
            )
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        Ok(row.map(|row| row.get("content")))
    }

    async fn write_blob(&self, content: &[u8]) -> Result<ContentDigest, CasError> {
        let digest = compute_file_digest(content);
        let size = i64::try_from(content.len())
            .map_err(|err| CasError::Uncategorized(format!("deployment file too large: {err}")))?;
        let mut client_guard = self
            .client()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        let tx = client_guard
            .transaction()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        tx.execute(
            "INSERT INTO t_file (digest, content, size) VALUES ($1, $2, $3) \
             ON CONFLICT (digest) DO NOTHING",
            &[&digest.to_string(), &content, &size],
        )
        .await
        .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| CasError::Uncategorized(err.to_string()))?;
        Ok(digest)
    }

    async fn contains_blob(&self, digest: &ContentDigest) -> Result<bool, CasError> {
        Ok(self.read_blob(digest).await?.is_some())
    }
}

#[async_trait]
impl DbPoolCloseable for PostgresPool {
    async fn close(&self) {
        self.pool.close();
    }
}

#[cfg(feature = "test")]
#[async_trait]
impl concepts::storage::DbConnectionTest for PostgresConnection {
    #[instrument(level = Level::DEBUG, skip(self, response_event), fields(join_set_id = %response_event.join_set_id))]
    async fn append_response(
        &self,
        created_at: Timestamp,
        execution_id: ExecutionId,
        response_event: JoinSetResponseEvent,
    ) -> Result<(), DbErrorWrite> {
        debug!("append_response");
        let event = JoinSetResponseEventOuter {
            created_at,
            event: response_event,
        };

        let mut client_guard = self.client().await?;
        let tx = client_guard.transaction().await?;

        let notifier = append_response(&tx, &execution_id, event).await?;

        tx.commit().await?;
        drop(client_guard);

        self.notify_all(vec![notifier], created_at);
        Ok(())
    }
}

#[cfg(feature = "test")]
impl PostgresPool {
    pub async fn drop_database(&self) {
        let mut cfg = deadpool_postgres::Config::new();
        cfg.host = Some(self.config.host.clone());
        cfg.user = Some(self.config.user.clone());
        cfg.password = Some(self.config.password.expose_secret().to_string());
        cfg.dbname = Some(ADMIN_DB_NAME.into());
        cfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });

        let pool = cfg
            .create_pool(None, NoTls)
            .map_err(|err| {
                error!("Cannot create the default pool - {err:?}");
                InitializationError
            })
            .unwrap();

        let client = pool
            .get()
            .await
            .map_err(|err| {
                error!("Cannot get a connection from the default pool - {err:?}");
                InitializationError
            })
            .unwrap();
        for _ in 0..3 {
            let res = client
                .execute(&format!("DROP DATABASE {}", self.config.db_name), &[])
                .await; // Waits 1s on error, no need to sleep more.
            if res.is_ok() {
                debug!("Database '{}' dropped.", self.config.db_name);
                return;
            }
            debug!("Dropping db failed - {res:?}",);
        }
        warn!("Did not drop database {}", self.config.db_name);
    }
}

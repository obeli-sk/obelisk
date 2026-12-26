//! Server/runtime configuration (`obelisk.toml`): listeners, database, WASM engine
//! globals, watchers, allocator, and telemetry. Orthogonal to the deployment manifest.

use self::log::{LoggingConfig, LoggingStyle};
use crate::config::config_holder::{CACHE_DIR_PREFIX, PathPrefixes};
use crate::config::deployment::{
    AllowedHostToml, ByteSizeConfig, ConfigName, DurationConfig, DurationConfigOptional,
    InflightSemaphore, ValueOrUnlimited,
};
use crate::config::env_var::{
    StartupEnvVars, interpolate_env_vars_plaintext, interpolate_env_vars_secret,
    interpolate_startup_env_vars,
};
use crate::config::secret_registry::{
    PublicEnvToml, SecretExposureDigests, SecretRegistry, SecretsToml,
};
use anyhow::Context as _;
use concepts::component_id::Digest;
use concepts::persisted_value::DEFAULT_MAX_PERSISTED_VALUE_SIZE_BYTES;
use db_postgres::postgres_dao::{self, PostgresConfig, PostgresTls};
use db_sqlite::sqlite_dao::{LitestreamSync, SqliteConfig, SqliteFsync};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Default, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerConfigToml {
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) dev: bool,
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) startup_deployment_id: Option<concepts::prefixed_ulid::DeploymentId>,
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) app_toml: String,
    /// Prefix for app-owned environment sources; server environment stays unprefixed.
    #[serde(default)]
    pub(crate) app_env_prefix: String,
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) app_name: String,
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) app_policy: crate::config::app::AppPolicyV1,
    /// Path to the server.toml this config was loaded from, if any.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) source_path: Option<PathBuf>,
    /// Path to the app.toml the app policy was loaded from, if any.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) app_source_path: Option<PathBuf>,
    #[cfg(feature = "tokio-console")]
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) tokio_console_enabled: bool,
    #[serde(default, rename = "obelisk-version")]
    pub(crate) obelisk_version: Option<String>,
    /// App-owned secret registry supplied after app.toml is loaded.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) secrets: SecretsToml,
    /// App-owned public environment allowance supplied after app.toml is loaded.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) public_env: PublicEnvToml,
    /// App-reviewed exec components used by the runtime after startup validation.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) allowed_exec_activities: AllowExecActivities,
    /// Platform exec gate: `false` (default), `"*"`, or a reviewed component/digest set.
    #[serde(default, rename = "allowed_exec_activities")]
    pub(crate) platform_exec_activities: PlatformExecActivities,
    /// App-owned outbound HTTP allowance supplied after app.toml is loaded.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) outbound_http: OutboundHttpToml,
    /// App-approved `http_server` names that may serve webhooks without credentials,
    /// supplied after app.toml is loaded.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) public_http_servers: BTreeSet<String>,
    #[serde(default)]
    pub(crate) limits: LimitsToml,
    #[serde(default)]
    pub(crate) api: ApiConfig,
    #[serde(default)]
    pub(crate) webui: WebUIConfig,
    #[serde(default)]
    pub(crate) idle_report: IdleReportConfig,
    #[serde(default)]
    pub(crate) health: HealthConfig,
    #[serde(default)]
    pub(crate) database: DatabaseConfigToml,
    #[serde(default, rename = "wasm")]
    pub(crate) wasm_global_config: WasmGlobalConfigToml,
    #[serde(default)]
    pub(crate) v8: V8ConfigToml,
    #[serde(default)]
    pub(crate) webhooks: WebhooksGlobalConfigToml,
    #[serde(default)]
    pub(crate) outbound_http_pool: OutboundHttpPoolToml,
    #[serde(default)]
    pub(crate) integrations: IntegrationsToml,
    #[serde(default, rename = "workflows")]
    pub(crate) workflows_global_config: WorkflowsGlobalConfigToml,
    #[serde(default)]
    pub(crate) timers_watcher: TimersWatcherTomlConfig,
    #[serde(default)]
    pub(crate) cancel_watcher: CancelWatcherTomlConfig,
    #[serde(default)]
    pub(crate) maintenance: MaintenanceTomlConfig,
    #[cfg(feature = "otlp")]
    #[serde(default)]
    pub(crate) otlp: Option<otlp::OtlpConfig>,
    #[serde(default)]
    pub(crate) log: LoggingConfig,
    /// Webhook listeners by name. `external` and `internal` are built in and enabled by default;
    /// `webui` is reserved for the `[webui]` listener.
    #[serde(default, rename = "http_server")]
    pub(crate) http_servers: BTreeMap<String, HttpServerToml>,
}

/// Unauthenticated health probe listener, not counted as activity by the idle detector.
#[derive(Debug, Deserialize, JsonSchema, Clone, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct HealthConfig {
    /// Address serving `GET /health`; absent disables the listener.
    pub(crate) listening_addr: Option<SocketAddr>,
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct IdleReportConfig {
    /// Receiver of idle reports; absent disables the detector.
    pub(crate) url: Option<String>,
    pub(crate) check_interval: DurationConfig,
    pub(crate) quiet_period: IdleQuietPeriodConfig,
    /// Executions scheduled to run within this window keep the server busy.
    pub(crate) horizon: DurationConfig,
    /// Wall time advancing this much beyond monotonic time between checks is a resume.
    pub(crate) resume_threshold: DurationConfig,
    pub(crate) request_timeout: DurationConfig,
}

/// How long each kind of activity must be absent before the server is idle.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct IdleQuietPeriodConfig {
    /// Since the last HTTP request finished, on any listener.
    pub(crate) http: DurationConfig,
    /// Since the first check that saw no locked, cancelling or soon-due execution.
    pub(crate) executions: DurationConfig,
}

impl Default for IdleQuietPeriodConfig {
    fn default() -> Self {
        Self {
            http: DurationConfig::Seconds(60),
            executions: DurationConfig::Seconds(0),
        }
    }
}

impl Default for IdleReportConfig {
    fn default() -> Self {
        Self {
            url: None,
            check_interval: DurationConfig::Seconds(30),
            quiet_period: IdleQuietPeriodConfig::default(),
            horizon: DurationConfig::Minutes(1),
            resume_threshold: DurationConfig::Seconds(5),
            request_timeout: DurationConfig::Seconds(10),
        }
    }
}

impl IdleReportConfig {
    pub(crate) fn validate(&self, database: &DatabaseConfigToml) -> anyhow::Result<()> {
        if let Some(url) = &self.url {
            anyhow::ensure!(
                matches!(database, DatabaseConfigToml::Sqlite(_)),
                "idle_report requires the SQLite backend"
            );
            let url = reqwest::Url::parse(url).context("invalid idle_report.url")?;
            anyhow::ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "idle_report.url must be an HTTP(S) URL without credentials"
            );
            anyhow::ensure!(
                !Duration::from(self.check_interval).is_zero(),
                "idle_report.check_interval must be greater than zero"
            );
            // Checks run slightly further apart than the interval, so an execution due past a horizon
            // equal to it could run unseen between two checks.
            anyhow::ensure!(
                Duration::from(self.horizon) > Duration::from(self.check_interval),
                "idle_report.horizon must be longer than idle_report.check_interval"
            );
            anyhow::ensure!(
                !Duration::from(self.request_timeout).is_zero(),
                "idle_report.request_timeout must be greater than zero"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct V8ConfigToml {
    /// Stack size for each native V8 isolate thread. How many isolates there may be and how large
    /// one isolate's heap may get are the `v8` cells of `[limits]`.
    #[serde(default = "default_v8_thread_stack_size")]
    pub(crate) thread_stack_size: ByteSizeConfig,
}

impl Default for V8ConfigToml {
    fn default() -> Self {
        Self {
            thread_stack_size: default_v8_thread_stack_size(),
        }
    }
}

const fn default_v8_thread_stack_size() -> ByteSizeConfig {
    ByteSizeConfig::Mib(4)
}
impl ServerConfigToml {
    pub(crate) fn internal_public_env(
        &self,
        source: &crate::config::secret_registry::InternalPublicEnvSource,
    ) -> anyhow::Result<String> {
        use crate::config::secret_registry::InternalPublicEnvSource;
        let (public_url, address) = match source {
            InternalPublicEnvSource::AppName {} => return Ok(self.app_name.clone()),
            InternalPublicEnvSource::ApiUrl {} => {
                anyhow::ensure!(self.api.enabled, "api-url requires an enabled API listener");
                (self.api.public_url.clone(), self.api.listening_addr)
            }
            InternalPublicEnvSource::WebuiUrl {} => {
                anyhow::ensure!(
                    self.webui.enabled,
                    "webui-url requires an enabled Web UI listener"
                );
                (self.webui.public_url.clone(), self.webui.listening_addr)
            }
            InternalPublicEnvSource::HttpServerUrl { http_server } => {
                anyhow::ensure!(
                    http_server != HTTP_SERVER_NAME_WEBUI,
                    "http-server-url cannot name `{HTTP_SERVER_NAME_WEBUI}`, use `source = \"webui-url\"`"
                );
                let server = self
                    .enabled_http_servers()?
                    .into_iter()
                    .find(|server| &**server.name == http_server)
                    .with_context(|| {
                        let built_in = BUILT_IN_HTTP_SERVERS
                            .iter()
                            .any(|(name, _)| name == http_server);
                        // Not configured at all, typically server.toml was not passed.
                        let hint = if built_in || self.http_servers.contains_key(http_server) {
                            String::new()
                        } else {
                            format!(
                                ": add `[http_server.{http_server}]` with a `listening_addr` to server.toml and pass it with `--server-config`"
                            )
                        };
                        format!("http-server-url requires an enabled `{http_server}` http_server{hint}")
                    })?;
                (server.public_url, server.listening_addr)
            }
        };
        if let Some(url) = public_url {
            return Ok(url);
        }
        anyhow::ensure!(
            address.port() != 0,
            "internal URLs require a fixed listener port"
        );
        let ip = match address.ip() {
            std::net::IpAddr::V4(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
            std::net::IpAddr::V6(ip) if ip.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
            ip => ip,
        };
        Ok(format!("http://{}", SocketAddr::new(ip, address.port())))
    }

    pub(crate) fn resolve_env_vars(
        &mut self,
        path_prefixes: &PathPrefixes,
        env_vars: &StartupEnvVars,
    ) -> Result<(), anyhow::Error> {
        #[cfg(feature = "tokio-console")]
        {
            self.tokio_console_enabled = env_vars
                .lookup("TOKIO_CONSOLE")
                .and_then(|value| value.parse::<bool>().ok())
                .unwrap_or_default();
        }
        if let DatabaseConfigToml::Postgres(postgres) = &mut self.database {
            postgres.host = interpolate_startup_env_vars(&postgres.host, env_vars)?;
            postgres.user = interpolate_startup_env_vars(&postgres.user, env_vars)?;
            postgres.password = interpolate_startup_env_vars(&postgres.password, env_vars)?;
            postgres.db_name = interpolate_startup_env_vars(&postgres.db_name, env_vars)?;
        }
        if let DatabaseConfigToml::Sqlite(sqlite) = &mut self.database
            && let Some(directory) = &mut sqlite.directory
        {
            *directory = path_prefixes.resolve_server_path(directory, env_vars)?;
        }
        if let Some(directory) = &mut self.wasm_global_config.cache_directory {
            *directory = path_prefixes.resolve_server_path(directory, env_vars)?;
        }
        if let Some(directory) = &mut self.wasm_global_config.codegen_cache.directory {
            *directory = path_prefixes.resolve_server_path(directory, env_vars)?;
        }
        self.resolve_oidc_env_vars(env_vars)
    }

    pub(crate) fn resolve_oidc_env_vars(
        &mut self,
        env_vars: &StartupEnvVars,
    ) -> Result<(), anyhow::Error> {
        let http_servers = self
            .http_servers
            .iter_mut()
            .map(|(name, server)| (format!("http_server.{name}.oidc"), &mut server.oidc));
        for (key, oidc) in
            std::iter::once(("api.oidc".to_string(), &mut self.api.oidc)).chain(http_servers)
        {
            for entry in oidc.iter_mut() {
                let values = [&mut entry.issuer, &mut entry.audience]
                    .into_iter()
                    .chain(entry.claims.values_mut());
                for value in values {
                    *value = interpolate_startup_env_vars(value, env_vars)
                        .with_context(|| format!("cannot resolve `{key}`"))?;
                }
            }
            validate_oidc_providers(oidc).with_context(|| format!("invalid `{key}`"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Default, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct LimitsToml {
    /// Maximum compact JSON-encoded size of one newly persisted execution
    /// value. Each execution snapshots the effective positive value so config
    /// changes do not alter replay. Historical executions created before this
    /// setting was persisted retain their legacy unlimited contract.
    /// Defaults to 1 MiB.
    #[serde(default)]
    pub(crate) max_persisted_value_size: Option<ByteSizeConfig>,
    /// Per-file size limit for deployment-owned blobs attached to a submit request.
    /// Defaults to 20 MiB.
    #[serde(default)]
    pub(crate) max_deployment_file_size: Option<ByteSizeConfig>,
    /// Maximum size of a single API request body. Must be positive; the
    /// default is 512 MiB. This is a transport bound and is distinct from
    /// `max_persisted_value_size`.
    #[serde(default)]
    pub(crate) max_transport_message_size: Option<ByteSizeConfig>,
    // backcompat: 0.42 byte counts, superseded by the unit-keyed sizes above.
    #[serde(default)]
    #[schemars(skip)]
    max_persisted_value_size_bytes: Option<u64>,
    #[serde(default)]
    #[schemars(skip)]
    max_deployment_file_bytes: Option<u64>,
    #[serde(default)]
    #[schemars(skip)]
    max_transport_message_size_bytes: Option<u64>,
    /// Concurrency and per-slot memory of the activity runtimes.
    #[serde(default)]
    pub(crate) activities: ActivityCellsToml,
    /// Concurrency and per-slot memory of the workflow runtimes.
    #[serde(default)]
    pub(crate) workflows: WorkflowCellsToml,
    /// Concurrency and per-slot memory of the webhook runtimes.
    #[serde(default)]
    pub(crate) webhooks: WebhookCellsToml,
}

/// Byte counts of `[limits]`, after defaults and the 0.42 `*_bytes` keys are applied.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ResolvedSizeLimits {
    pub(crate) persisted_value: u64,
    pub(crate) deployment_file: u32,
    pub(crate) transport_message: u64,
}

/// One `(workload, runtime)` cell: how many execution slots it grants and how large one slot may
/// get. Both keys accept `"unlimited"`; an omitted key takes the cell's default.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct CellToml {
    #[serde(default)]
    pub(crate) count: Option<InflightSemaphore>,
    #[serde(default)]
    pub(crate) memory: Option<ValueOrUnlimited<ByteSizeConfig>>,
}

/// A cell whose slot is an operating system process, so its memory is not wasmtime's business.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProcessCellToml {
    #[serde(default)]
    pub(crate) count: Option<InflightSemaphore>,
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActivityCellsToml {
    /// Activities running as WASM components, including Boa JavaScript activities.
    #[serde(default)]
    pub(crate) wasm: CellToml,
    /// Activities running on native V8.
    #[serde(default)]
    pub(crate) v8: CellToml,
    /// `activity_exec` activities, each slot an operating system process.
    #[serde(default)]
    pub(crate) process: ProcessCellToml,
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowCellsToml {
    /// Workflows running as WASM components, including Boa JavaScript workflows.
    #[serde(default)]
    pub(crate) wasm: CellToml,
    /// Workflows running on native V8.
    #[serde(default)]
    pub(crate) v8: CellToml,
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct WebhookCellsToml {
    /// Webhook endpoints running as WASM components, including Boa JavaScript endpoints.
    #[serde(default)]
    pub(crate) wasm: CellToml,
    /// Webhook endpoints running on native V8.
    #[serde(default)]
    pub(crate) v8: CellToml,
}

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

/// One resolved `(workload, runtime)` cell. Its semaphore is shared by every executor of the cell,
/// and for a native V8 cell it is the one `V8Executor` admits from.
#[derive(Debug, Clone)]
pub(crate) struct ConcurrencyCell {
    semaphore: Arc<tokio::sync::Semaphore>,
    /// `None` when the cell grants unlimited slots.
    count: Option<usize>,
    /// Memory one slot may hold; `None` when unbounded.
    memory: Option<u64>,
}

impl ConcurrencyCell {
    fn new(count: Option<usize>, memory: Option<u64>) -> Self {
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(
                count.unwrap_or(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            count,
            memory,
        }
    }

    /// A cell that bounds nothing, for tests and direct callers.
    #[cfg(test)]
    pub(crate) fn unlimited() -> Self {
        Self::new(None, None)
    }

    /// The executor's `task_limiter_cell`. `None` for an unlimited cell, which skips the
    /// acquisition rather than taking a permit that can never be refused.
    pub(crate) fn task_limiter(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.count.map(|_| self.semaphore.clone())
    }

    pub(crate) fn memory(&self) -> Option<u64> {
        self.memory
    }

    fn v8(&self) -> Result<wasm_workers::v8_executor::V8Cell, anyhow::Error> {
        let max_heap_size = self
            .memory
            .map(|memory| {
                usize::try_from(memory).context("a native V8 cell's `memory` does not fit usize")
            })
            .transpose()?;
        Ok(wasm_workers::v8_executor::V8Cell::new(
            self.semaphore.clone(),
            self.count.unwrap_or(tokio::sync::Semaphore::MAX_PERMITS),
            max_heap_size,
        ))
    }
}

/// Every execution slot in the process is charged to exactly one of these. They are independent
/// reservations with no process-wide total: their sum is the process bound.
#[derive(Debug, Clone)]
pub(crate) struct ConcurrencyCells {
    pub(crate) activities_wasm: ConcurrencyCell,
    pub(crate) activities_v8: ConcurrencyCell,
    pub(crate) activities_process: ConcurrencyCell,
    pub(crate) workflows_wasm: ConcurrencyCell,
    pub(crate) workflows_v8: ConcurrencyCell,
    pub(crate) webhooks_wasm: ConcurrencyCell,
    pub(crate) webhooks_v8: ConcurrencyCell,
}

/// The cell each kind of component charges to, with the JavaScript kinds resolved against the
/// server-wide runtime mode once, so every configuration site just reads its own field.
#[derive(Debug, Clone)]
pub(crate) struct ComponentCells {
    pub(crate) activities_wasm: ConcurrencyCell,
    pub(crate) activities_js: ConcurrencyCell,
    pub(crate) activities_process: ConcurrencyCell,
    pub(crate) workflows_wasm: ConcurrencyCell,
    pub(crate) workflows_js: ConcurrencyCell,
    pub(crate) webhooks_wasm: ConcurrencyCell,
}

impl ConcurrencyCells {
    /// A Boa component is a WASM component, so its JavaScript source is irrelevant to what its
    /// slot costs and it is charged to the wasm cell.
    pub(crate) fn for_js_runtime(&self, native_v8: bool) -> ComponentCells {
        ComponentCells {
            activities_wasm: self.activities_wasm.clone(),
            activities_js: if native_v8 {
                self.activities_v8.clone()
            } else {
                self.activities_wasm.clone()
            },
            activities_process: self.activities_process.clone(),
            workflows_wasm: self.workflows_wasm.clone(),
            workflows_js: if native_v8 {
                self.workflows_v8.clone()
            } else {
                self.workflows_wasm.clone()
            },
            webhooks_wasm: self.webhooks_wasm.clone(),
        }
    }

    pub(crate) fn v8_executor_config(
        &self,
        thread_stack_size: usize,
    ) -> Result<wasm_workers::v8_executor::V8ExecutorConfig, anyhow::Error> {
        Ok(wasm_workers::v8_executor::V8ExecutorConfig {
            workflows: self.workflows_v8.v8()?,
            activities: self.activities_v8.v8()?,
            webhooks: self.webhooks_v8.v8()?,
            thread_stack_size,
        })
    }
}

impl LimitsToml {
    pub(crate) fn resolve_sizes(&self) -> Result<ResolvedSizeLimits, anyhow::Error> {
        let max_persisted_value_size_bytes = resolve_size(
            "max_persisted_value_size",
            self.max_persisted_value_size,
            "max_persisted_value_size_bytes",
            self.max_persisted_value_size_bytes,
            DEFAULT_MAX_PERSISTED_VALUE_SIZE_BYTES,
        )?;
        let max_deployment_file_bytes = resolve_size(
            "max_deployment_file_size",
            self.max_deployment_file_size,
            "max_deployment_file_bytes",
            self.max_deployment_file_bytes,
            u64::from(MAX_DEPLOYMENT_FILE_BYTES),
        )?;
        let max_deployment_file_bytes = u32::try_from(max_deployment_file_bytes).map_err(|_| {
            anyhow::anyhow!("`limits.max_deployment_file_size` must be below 4 GiB")
        })?;
        let max_transport_message_size_bytes = resolve_size(
            "max_transport_message_size",
            self.max_transport_message_size,
            "max_transport_message_size_bytes",
            self.max_transport_message_size_bytes,
            crate::api::DEFAULT_MAX_TRANSPORT_MESSAGE_SIZE_BYTES as u64,
        )?;
        for (key, value) in [
            ("max_persisted_value_size", max_persisted_value_size_bytes),
            (
                "max_transport_message_size",
                max_transport_message_size_bytes,
            ),
        ] {
            anyhow::ensure!(value > 0, "`limits.{key}` must be greater than zero");
        }
        Ok(ResolvedSizeLimits {
            persisted_value: max_persisted_value_size_bytes,
            deployment_file: max_deployment_file_bytes,
            transport_message: max_transport_message_size_bytes,
        })
    }

    pub(crate) fn resolve_cells(&self) -> Result<ConcurrencyCells, anyhow::Error> {
        Ok(ConcurrencyCells {
            activities_wasm: self.activities.wasm.resolve("activities.wasm", 500, GIB)?,
            activities_v8: self.activities.v8.resolve("activities.v8", 16, 256 * MIB)?,
            activities_process: resolve_count(
                "activities.process",
                self.activities.process.count,
                32,
            )
            .map(|count| ConcurrencyCell::new(count, None))?,
            workflows_wasm: self
                .workflows
                .wasm
                .resolve("workflows.wasm", 500, 512 * MIB)?,
            workflows_v8: self.workflows.v8.resolve("workflows.v8", 100, 256 * MIB)?,
            webhooks_wasm: self
                .webhooks
                .wasm
                .resolve("webhooks.wasm", 500, 512 * MIB)?,
            webhooks_v8: self.webhooks.v8.resolve("webhooks.v8", 16, 256 * MIB)?,
        })
    }
}

impl CellToml {
    fn resolve(
        self,
        cell: &str,
        default_count: usize,
        default_memory: u64,
    ) -> Result<ConcurrencyCell, anyhow::Error> {
        let count = resolve_count(cell, self.count, default_count)?;
        let memory = match self.memory {
            None => Some(default_memory),
            Some(memory) => Option::<ByteSizeConfig>::from(memory).map(u64::from),
        };
        anyhow::ensure!(
            memory != Some(0),
            "`limits.{cell}.memory` must be greater than zero"
        );
        Ok(ConcurrencyCell::new(count, memory))
    }
}

/// A cell granting zero slots would leave its workload permanently pending, so it is rejected
/// rather than accepted as a way of switching a runtime off.
fn resolve_count(
    cell: &str,
    count: Option<InflightSemaphore>,
    default_count: usize,
) -> Result<Option<usize>, anyhow::Error> {
    let count = match count {
        None => Some(default_count),
        Some(InflightSemaphore::Unlimited(_)) => None,
        Some(InflightSemaphore::Some(count)) => Some(usize::try_from(count).expect("usize >= u32")),
    };
    anyhow::ensure!(
        count != Some(0),
        "`limits.{cell}.count` must be greater than zero"
    );
    Ok(count)
}

fn resolve_size(
    key: &str,
    size: Option<ByteSizeConfig>,
    legacy_key: &str,
    legacy_bytes: Option<u64>,
    default: u64,
) -> Result<u64, anyhow::Error> {
    match (size, legacy_bytes) {
        (Some(_), Some(_)) => {
            anyhow::bail!(
                "`limits.{key}` and the deprecated `limits.{legacy_key}` are mutually exclusive"
            )
        }
        (Some(size), None) => Ok(u64::from(size)),
        (None, Some(bytes)) => {
            tracing::warn!(
                "`limits.{legacy_key}` is deprecated, replace it with `limits.{key}.bytes = {bytes}`"
            );
            Ok(bytes)
        }
        (None, None) => Ok(default),
    }
}

#[derive(Debug, Default, Deserialize, Serialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutboundHttpToml {
    /// Global outbound HTTP entries use the same grammar as deployment
    /// `allowed_host` entries.
    #[serde(default, rename = "allowed_host")]
    pub(crate) allowed_hosts: Vec<AllowedHostToml>,
}

/// Exec activity policy: component name -> reviewed secret exposure digests.
pub(crate) type AllowExecActivities = BTreeMap<String, SecretExposureDigests>;

#[derive(Debug, Default, Clone)]
pub(crate) enum PlatformExecActivities {
    #[default]
    Disabled,
    All,
    Allowlist(AllowExecActivities),
}

impl<'de> Deserialize<'de> for PlatformExecActivities {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = PlatformExecActivities;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("false, \"*\", or a component/digest allowlist")
            }

            fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
                if value {
                    Err(E::custom("use `\"*\"` to allow all exec activities"))
                } else {
                    Ok(PlatformExecActivities::Disabled)
                }
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == "*" {
                    Ok(PlatformExecActivities::All)
                } else {
                    Err(E::custom(format!(
                        "invalid exec allowance `{value}`; expected `\"*\"`"
                    )))
                }
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut entries = AllowExecActivities::new();
                while let Some((name, digests)) = map.next_entry()? {
                    entries.insert(name, digests);
                }
                Ok(PlatformExecActivities::Allowlist(entries))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

impl JsonSchema for PlatformExecActivities {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PlatformExecActivities".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "oneOf": [
                { "const": false },
                { "const": "*" },
                generator.subschema_for::<AllowExecActivities>()
            ]
        })
    }
}

pub(crate) fn audit_exec_activities(entries: &AllowExecActivities) -> serde_json::Value {
    serde_json::json!({
        "mode": if entries.is_empty() { "deny" } else { "allowlist" },
        "entries": entries.iter().map(|(name, digests)| {
            (name, digests.iter().map(ToString::to_string).collect::<Vec<_>>())
        }).collect::<BTreeMap<_, _>>(),
    })
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct WebhooksGlobalConfigToml {
    /// Wall-clock deadline for a webhook handler to accept the request and return its HTTP
    /// response, regardless of component runtime. Once the response has been returned, this
    /// deadline does not limit the lifetime of a streaming response body.
    #[serde(default = "default_webhook_request_timeout")]
    pub(crate) request_timeout: DurationConfig,
    /// Persist a webhook execution once it sends an outbound HTTP request, keeping its HTTP
    /// client traces. Costs a database write per such request. Executions that schedule or call
    /// other executions, or store logs, are persisted regardless.
    #[serde(default)]
    pub(crate) persist_on_outbound_http: bool,
    /// Maximum wall time of a streaming response, measured from its response headers.
    #[serde(default = "default_max_stream_duration")]
    pub(crate) max_stream_duration: DurationConfig,
}

impl Default for WebhooksGlobalConfigToml {
    fn default() -> Self {
        Self {
            request_timeout: default_webhook_request_timeout(),
            persist_on_outbound_http: false,
            max_stream_duration: default_max_stream_duration(),
        }
    }
}

const fn default_webhook_request_timeout() -> DurationConfig {
    DurationConfig::Seconds(30)
}

const fn default_max_stream_duration() -> DurationConfig {
    DurationConfig::Minutes(10)
}

/// Platform services that activities and webhooks call, such as a hosting platform's integrations.
#[derive(Debug, Default, Deserialize, Serialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct IntegrationsToml {
    /// Origins (`scheme://host[:port]`) whose requests get `Obelisk-Int-*` headers, such as
    /// `Obelisk-Int-Execution-Id`. Matched on scheme, host and port as written in the request URL.
    #[serde(default)]
    pub(crate) origins: Vec<String>,
}

impl IntegrationsToml {
    pub(crate) fn parse_origins(
        &self,
    ) -> Result<
        std::sync::Arc<[wasm_workers::http_request_policy::IntegrationOrigin]>,
        wasm_workers::http_request_policy::IntegrationOriginError,
    > {
        self.origins
            .iter()
            .map(|origin| wasm_workers::http_request_policy::IntegrationOrigin::parse(origin))
            .collect()
    }
}

/// Reuse of idle outbound HTTP/1 connections made by activities and webhooks.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutboundHttpPoolToml {
    /// Idle connections kept per scheme, host and port. `0` opens a new connection per request.
    #[serde(default = "default_outbound_http_pool_max_idle_per_host")]
    pub(crate) max_idle_per_host: usize,
    /// How long an idle connection is kept when the server sends no `Keep-Alive: timeout` hint.
    /// A hint is honored minus one second, up to 10 minutes.
    #[serde(default = "default_outbound_http_pool_idle_timeout")]
    pub(crate) idle_timeout: DurationConfig,
}

impl Default for OutboundHttpPoolToml {
    fn default() -> Self {
        Self {
            max_idle_per_host: default_outbound_http_pool_max_idle_per_host(),
            idle_timeout: default_outbound_http_pool_idle_timeout(),
        }
    }
}

impl From<OutboundHttpPoolToml> for wasm_workers::http_client::HttpPoolConfig {
    fn from(value: OutboundHttpPoolToml) -> Self {
        Self {
            max_idle_per_host: value.max_idle_per_host,
            idle_timeout: value.idle_timeout.into(),
        }
    }
}

fn default_outbound_http_pool_max_idle_per_host() -> usize {
    wasm_workers::http_client::HttpPoolConfig::default().max_idle_per_host
}

const fn default_outbound_http_pool_idle_timeout() -> DurationConfig {
    DurationConfig::Seconds(4)
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApiConfig {
    /// Maximum wall time of an API follow/SSE response, measured from its response headers.
    #[serde(default = "default_max_stream_duration")]
    pub(crate) max_stream_duration: DurationConfig,
    #[serde(default = "default_true")]
    pub(crate) enabled: bool,
    #[serde(default = "default_api_listening_addr")]
    pub(crate) listening_addr: SocketAddr,
    /// Public URL of the API, exposed to apps through the `api-url` `public_env` source.
    #[serde(default, deserialize_with = "deserialize_public_url")]
    pub(crate) public_url: Option<String>,
    /// Accepted API bearer tokens as `sha256:<hex>` digests of the token text.
    /// Only hashes of high-entropy random tokens are safe to commit: SHA-256 is fast and unsalted,
    /// so hashes of passwords or other guessable tokens are vulnerable to offline guessing.
    /// Tokens should contain at least 32 characters. Always generate an entry with
    /// `obelisk generate token`.
    #[serde(default)]
    pub(crate) token_hashes: Vec<Digest>,
    /// Trusted OIDC issuers whose ID tokens are accepted as API bearer tokens.
    #[serde(default)]
    pub(crate) oidc: Vec<OidcProviderConfig>,
}

/// An OIDC issuer whose signed ID tokens (JWTs) must match audience and claim constraints.
/// `issuer`, `audience` and claim values support `${VAR}` and `${VAR:-default}` interpolation.
#[derive(Debug, Deserialize, serde::Serialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub struct OidcProviderConfig {
    /// Exact `iss` value, also the base URL for OIDC discovery. Must be `https://` unless the host is loopback.
    pub(crate) issuer: String,
    /// Required `aud` value, the audience clients request when minting the token.
    pub(crate) audience: String,
    /// Claims that must be present as strings with exactly these values, e.g. `{ app_name = "deployer" }`.
    pub(crate) claims: BTreeMap<String, String>,
}

fn validate_oidc_providers(configs: &[OidcProviderConfig]) -> anyhow::Result<()> {
    for config in configs {
        validate_oidc_url(&config.issuer)
            .with_context(|| format!("invalid OIDC issuer {:?}", config.issuer))?;
        anyhow::ensure!(
            !config.audience.is_empty(),
            "OIDC audience of issuer {:?} must not be empty",
            config.issuer
        );
        anyhow::ensure!(
            !config.claims.is_empty(),
            "OIDC entry of issuer {:?} must constrain at least one claim, otherwise every token of that issuer would be accepted",
            config.issuer
        );
    }
    Ok(())
}

pub(crate) fn validate_oidc_url(url: &str) -> anyhow::Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(url)?;
    let loopback = parsed.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    anyhow::ensure!(
        parsed.scheme() == "https" || (parsed.scheme() == "http" && loopback),
        "must use https unless the host is loopback"
    );
    Ok(parsed)
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            max_stream_duration: default_max_stream_duration(),
            enabled: true,
            listening_addr: default_api_listening_addr(),
            public_url: None,
            token_hashes: Vec::new(),
            oidc: Vec::new(),
        }
    }
}

/// Accepts an HTTP(S) URL without credentials, query or fragment; stores it without a trailing slash.
fn deserialize_public_url<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(url) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };
    let parsed = reqwest::Url::parse(&url).map_err(serde::de::Error::custom)?;
    if !(matches!(parsed.scheme(), "http" | "https")
        && parsed.host_str().is_some()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.query().is_none()
        && parsed.fragment().is_none())
    {
        return Err(serde::de::Error::custom(
            "public_url must be an HTTP(S) URL without credentials, query or fragment",
        ));
    }
    Ok(Some(parsed.as_str().trim_end_matches('/').to_owned()))
}

fn default_api_listening_addr() -> SocketAddr {
    "127.0.0.1:5005".parse().expect("valid default address")
}

/// The Web UI listener. It needs no credentials: every action goes through the API's own
/// authentication.
#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct WebUIConfig {
    #[serde(default = "default_true")]
    pub(crate) enabled: bool,
    #[serde(default = "default_webui_listening_addr")]
    pub(crate) listening_addr: SocketAddr,
    /// Public URL of the Web UI, exposed to apps through the `webui-url` `public_env` source.
    #[serde(default, deserialize_with = "deserialize_public_url")]
    pub(crate) public_url: Option<String>,
    /// Show the buttons that enqueue or apply a deployment. Hiding them does not restrict the API.
    #[serde(default = "default_true")]
    pub(crate) unstable_deployment_switch: bool,
}

impl Default for WebUIConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listening_addr: default_webui_listening_addr(),
            public_url: None,
            unstable_deployment_switch: true,
        }
    }
}

fn default_webui_listening_addr() -> SocketAddr {
    "127.0.0.1:8080".parse().expect("valid default address")
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DatabaseConfigToml {
    Sqlite(SqliteConfigToml),
    Postgres(PostgresConfigToml),
}

impl DatabaseConfigToml {
    pub fn get_subscription_interruption(&self) -> Option<Duration> {
        match self {
            DatabaseConfigToml::Sqlite(_) => None,
            DatabaseConfigToml::Postgres(postgres_config_toml) => {
                postgres_config_toml.subscription_interruption.into()
            }
        }
    }
}

impl Default for DatabaseConfigToml {
    fn default() -> DatabaseConfigToml {
        DatabaseConfigToml::Sqlite(SqliteConfigToml::default())
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct PostgresConfigToml {
    host: String,
    user: String,
    password: String,
    db_name: String,
    /// Interrupts listening for notifications periodically, needed for Postgres with a local-only subscription mechanism.
    #[serde(default = "default_subscription_interruption")]
    pub subscription_interruption: DurationConfigOptional,
    #[serde(default)]
    provision_policy: PostgresProvisionPolicy,
    #[serde(default)]
    ssl_mode: PostgresSslMode,
    /// PEM file with the CA certificates trusted by `ssl_mode = "verify_full"`. The system's certificates are used if not set.
    #[serde(default)]
    ssl_root_cert: Option<String>,
}

impl PostgresConfigToml {
    pub fn as_config(
        &self,
        secret_registry: &SecretRegistry,
    ) -> Result<PostgresConfig, anyhow::Error> {
        let ssl_root_cert = self
            .ssl_root_cert
            .as_deref()
            .map(|path| interpolate_env_vars_plaintext(path, secret_registry))
            .transpose()?
            .map(PathBuf::from);
        let tls = match self.ssl_mode {
            PostgresSslMode::Disable => {
                anyhow::ensure!(
                    ssl_root_cert.is_none(),
                    "`ssl_root_cert` requires `ssl_mode = \"verify_full\"`"
                );
                PostgresTls::Disable
            }
            PostgresSslMode::VerifyFull => PostgresTls::VerifyFull {
                ca_file: ssl_root_cert,
            },
        };
        Ok(PostgresConfig {
            tls,
            host: interpolate_env_vars_plaintext(&self.host, secret_registry)?,
            user: interpolate_env_vars_plaintext(&self.user, secret_registry)?,
            password: interpolate_env_vars_secret(&self.password, secret_registry)?,
            db_name: interpolate_env_vars_plaintext(&self.db_name, secret_registry)?,
        })
    }
    pub fn as_provision_policy(&self) -> postgres_dao::ProvisionPolicy {
        match self.provision_policy {
            PostgresProvisionPolicy::Never => postgres_dao::ProvisionPolicy::NeverCreate,
            PostgresProvisionPolicy::Auto => postgres_dao::ProvisionPolicy::Auto,
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub enum PostgresSslMode {
    /// Credentials and data travel unencrypted.
    #[default]
    Disable,
    /// Encrypt, verify the certificate chain and the host name.
    VerifyFull,
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Default)]
#[serde(rename_all = "snake_case")]
pub enum PostgresProvisionPolicy {
    #[default]
    Never,
    /// Create database if it does not exist.
    Auto,
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct SqliteConfigToml {
    #[serde(default)]
    directory: Option<String>,
    #[serde(default = "default_sqlite_queue_capacity")]
    queue_capacity: usize,
    #[serde(default)]
    pragma: std::collections::HashMap<String, String>, // hashbrown is not supported by schemars
    #[serde(default)]
    metrics_threshold: Option<DurationConfig>,
    #[serde(default)]
    fsync: SqliteFsyncToml,
    #[serde(default)]
    litestream: Option<LitestreamConfigToml>,
}

/// Replicate the database with Litestream synchronously: a commit is revealed outside of the
/// server only after Litestream uploads it, see `sync`. Litestream must be replicating the database file
/// before the server starts; the server waits for it on startup.
///
/// The server does not check that the database is consistent with the replica; the launcher
/// must. Litestream can upload commits whose WAL frames are not on the disk yet, so after a host
/// crash the replica can be ahead of the database, or hold different commits under the same
/// position. Before starting Litestream, the launcher must restore the replica whenever the
/// database is behind it or does not match Litestream's local position.
#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct LitestreamConfigToml {
    /// Path to the Litestream control socket (`socket.path` in the Litestream configuration).
    socket: String,
    #[serde(default)]
    sync: LitestreamSyncToml,
}

/// Which commits wait for Litestream to upload them.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LitestreamSyncToml {
    /// Every commit is revealed only after Litestream uploads it.
    #[default]
    All,
    /// Only deployment inserts wait for the upload, so a restored replica holds every deployment
    /// that was submitted. Other commits reach the replica on Litestream's own schedule.
    Deployments,
}

/// When SQLite commits reach the disk.
#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SqliteFsyncToml {
    /// Every commit fsyncs the WAL (`synchronous = FULL`).
    Commit,
    /// Commits do not fsync (`synchronous = NORMAL`). A single fsync of the WAL covers all commits
    /// made before it; it runs before a commit is revealed outside of the server: before an
    /// activity runs, an API call returns, or a webhook responds. Cannot be combined with
    /// `pragma.synchronous`.
    #[default]
    Group,
}

impl Default for SqliteConfigToml {
    fn default() -> Self {
        Self {
            directory: None,
            queue_capacity: default_sqlite_queue_capacity(),
            pragma: std::collections::HashMap::default(),
            metrics_threshold: Option::default(),
            fsync: SqliteFsyncToml::default(),
            litestream: None,
        }
    }
}

impl SqliteConfigToml {
    pub(crate) async fn get_sqlite_dir(
        &self,
        path_prefixes: &PathPrefixes,
        secret_registry: &SecretRegistry,
    ) -> Result<PathBuf, anyhow::Error> {
        let default_dir = if path_prefixes.project_dirs.is_some() {
            format!("${{DATA_DIR}}/apps/{}/sqlite", path_prefixes.app_name)
        } else {
            format!("apps/{}/sqlite", path_prefixes.app_name)
        };
        let sqlite_file = self.directory.as_deref().unwrap_or(&default_dir);
        path_prefixes
            .server_config_replace_path_prefix_mkdir(sqlite_file, secret_registry)
            .await
    }

    pub(crate) fn get_litestream_socket(
        &self,
        path_prefixes: &PathPrefixes,
        secret_registry: &SecretRegistry,
    ) -> Result<Option<PathBuf>, anyhow::Error> {
        self.litestream
            .as_ref()
            .map(|litestream| {
                path_prefixes.server_config_replace_path_prefix(&litestream.socket, secret_registry)
            })
            .transpose()
    }

    pub(crate) fn get_litestream_sync(&self) -> LitestreamSync {
        match self.litestream.as_ref().map(|litestream| litestream.sync) {
            None | Some(LitestreamSyncToml::All) => LitestreamSync::All,
            Some(LitestreamSyncToml::Deployments) => LitestreamSync::Deployments,
        }
    }

    /// Litestream is not configured, see [`Self::get_litestream_socket`].
    pub(crate) fn as_sqlite_config(&self) -> SqliteConfig {
        SqliteConfig {
            queue_capacity: self.queue_capacity,
            pragma_override: Some(self.pragma.clone().into_iter().collect()),
            metrics_threshold: self.metrics_threshold.map(Duration::from),
            fsync: match self.fsync {
                SqliteFsyncToml::Commit => SqliteFsync::Commit,
                SqliteFsyncToml::Group => SqliteFsync::Group,
            },
            litestream_socket: None,
            litestream_sync: LitestreamSync::default(),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct WasmGlobalConfigToml {
    #[serde(default)]
    pub(crate) codegen_cache: CodegenCache,
    #[serde(default)]
    cache_directory: Option<String>,
    /// Soft artifact cache size limit; files used by the active deployment are never evicted.
    #[serde(default = "default_cache_size")]
    pub(crate) cache_max_size: ByteSizeConfig,
    #[serde(default)]
    pub(crate) allocator_config: WasmtimeAllocatorConfig,
    #[serde(default)]
    pub(crate) fuel: ValueOrUnlimited<u64>,
    #[serde(default)]
    pub(crate) build_semaphore: ValueOrUnlimited<u64>,
    #[serde(default = "default_parallel_compilation")]
    pub(crate) parallel_compilation: bool,
    #[serde(default)]
    pub(crate) wasmtime_pooling_config: WasmtimePoolingAllocatorConfig,
    #[serde(default = "default_debug")]
    pub(crate) debug: bool,
}

impl Default for WasmGlobalConfigToml {
    fn default() -> Self {
        WasmGlobalConfigToml {
            codegen_cache: CodegenCache::default(),
            cache_directory: Option::default(),
            cache_max_size: default_cache_size(),
            allocator_config: WasmtimeAllocatorConfig::default(),
            fuel: ValueOrUnlimited::default(),
            build_semaphore: ValueOrUnlimited::default(),
            parallel_compilation: default_parallel_compilation(),
            wasmtime_pooling_config: WasmtimePoolingAllocatorConfig::default(),
            debug: default_debug(),
        }
    }
}

impl WasmGlobalConfigToml {
    pub(crate) async fn get_wasm_cache_directory(
        &self,
        path_prefixes: &PathPrefixes,
        secret_registry: &SecretRegistry,
    ) -> Result<PathBuf, anyhow::Error> {
        let wasm_directory = self.cache_directory.as_deref().unwrap_or_else(|| {
            if path_prefixes.project_dirs.is_some() {
                DEFAULT_WASM_DIRECTORY_IF_PROJECT_DIRS
            } else {
                DEFAULT_WASM_DIRECTORY
            }
        });
        path_prefixes
            .server_config_replace_path_prefix_mkdir(wasm_directory, secret_registry)
            .await
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowsGlobalConfigToml {
    /// Maximum number of captured writes a single replay pass returns. On reaching it, replay
    /// stops and returns that many writes as an advanceable prefix; advancing them and replaying
    /// again resumes from the persisted tip. Keeps a non-terminating workflow (e.g. an unresolved
    /// `joinNextTry` poll loop, whose replay never blocks) advanceable in bounded batches instead
    /// of collecting captured writes forever.
    #[serde(default = "default_max_replay_captured_writes")]
    pub(crate) max_replay_captured_writes: usize,
    /// Maximum number of history events a real workflow run may write before yielding.
    #[serde(default = "default_max_events_per_run")]
    #[schemars(range(min = 1))]
    pub(crate) max_events_per_run: usize,
    /// Number of newly written non-blocking events between database response refreshes.
    #[serde(default = "default_response_refresh_interval")]
    #[schemars(range(min = 1))]
    pub(crate) response_refresh_interval: usize,
}

impl Default for WorkflowsGlobalConfigToml {
    fn default() -> Self {
        Self {
            max_replay_captured_writes: default_max_replay_captured_writes(),
            max_events_per_run: default_max_events_per_run(),
            response_refresh_interval: default_response_refresh_interval(),
        }
    }
}

const fn default_max_replay_captured_writes() -> usize {
    100
}

const fn default_max_events_per_run() -> usize {
    100
}

const fn default_response_refresh_interval() -> usize {
    32
}

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct CodegenCache {
    #[serde(default = "default_codegen_enabled")]
    enabled: bool,
    #[serde(default)]
    directory: Option<String>,
    /// Soft size limit excluding metadata; Wasmtime evicts LRU entries on cache writes at most hourly.
    #[serde(default = "default_cache_size")]
    pub(crate) max_size: ByteSizeConfig,
}

const fn default_cache_size() -> ByteSizeConfig {
    ByteSizeConfig::Mib(256)
}

impl Default for CodegenCache {
    fn default() -> Self {
        Self {
            enabled: default_codegen_enabled(),
            directory: None,
            max_size: default_cache_size(),
        }
    }
}

impl CodegenCache {
    pub(crate) async fn get_directory(
        &self,
        path_prefixes: &PathPrefixes,
        secret_registry: &SecretRegistry,
    ) -> Result<Option<PathBuf>, anyhow::Error> {
        if self.enabled {
            let directory = self.directory.as_deref().unwrap_or_else(|| {
                if path_prefixes.project_dirs.is_some() {
                    DEFAULT_CODEGEN_CACHE_DIRECTORY_IF_PROJECT_DIRS
                } else {
                    DEFAULT_CODEGEN_CACHE_DIRECTORY
                }
            });
            path_prefixes
                .server_config_replace_path_prefix_mkdir(directory, secret_registry)
                .await
                .map(Some)
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct TimersWatcherTomlConfig {
    #[serde(default = "default_timers_watcher_enabled")]
    pub(crate) enabled: bool,

    #[serde(default = "default_timers_watcher_leeway")]
    // TODO: Add `derivative`,
    // #[derivative(Default(value = "default_timers_watcher_leeway()"))]
    pub(crate) leeway: DurationConfig,
    #[serde(default = "default_timers_watcher_tick_sleep")]
    pub(crate) tick_sleep: DurationConfig,
}

impl Default for TimersWatcherTomlConfig {
    fn default() -> Self {
        Self {
            enabled: default_timers_watcher_enabled(),
            leeway: default_timers_watcher_leeway(),
            tick_sleep: default_timers_watcher_tick_sleep(),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelWatcherTomlConfig {
    #[serde(default = "default_cancel_watcher_tick_sleep")]
    pub(crate) tick_sleep: DurationConfig,
}

#[derive(Debug, Default, Deserialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct MaintenanceTomlConfig {
    #[serde(default)]
    pub(crate) gc: GarbageCollectionTomlConfig,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct GarbageCollectionTomlConfig {
    #[serde(default = "default_gc_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_gc_interval")]
    pub(crate) interval: DurationConfig,
    #[serde(default = "default_gc_batch_size")]
    pub(crate) batch_size: u32,
    #[serde(default = "default_gc_batch_delay")]
    pub(crate) batch_delay: DurationConfig,
    /// How long an uploaded deployment file is kept while no deployment references it yet.
    #[serde(default = "default_gc_upload_grace_period")]
    pub(crate) upload_grace_period: DurationConfig,
    #[serde(default)]
    pub(crate) retention: RetentionTomlConfig,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetentionTomlConfig {
    #[serde(default)]
    pub(crate) executions: ExecutionRetentionTomlConfig,
    #[serde(default)]
    pub(crate) deployments: DeploymentRetentionTomlConfig,
    #[serde(default)]
    pub(crate) system_events: RetentionPolicyTomlConfig,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetentionPolicyTomlConfig {
    #[serde(default = "default_retention_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_retention_max_age")]
    pub(crate) max_age: DurationConfig,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExecutionRetentionTomlConfig {
    #[serde(default = "default_retention_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_retention_max_age")]
    pub(crate) max_age: DurationConfig,
    /// Keep at most this many newest finished top-level executions; 0 disables the limit.
    #[serde(default = "default_execution_retention_max_count")]
    pub(crate) max_count: u32,
}

impl Default for ExecutionRetentionTomlConfig {
    fn default() -> Self {
        Self {
            enabled: default_retention_enabled(),
            max_age: default_retention_max_age(),
            max_count: default_execution_retention_max_count(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeploymentRetentionTomlConfig {
    #[serde(default = "default_retention_enabled")]
    pub(crate) enabled: bool,
    #[serde(default = "default_retention_max_age")]
    pub(crate) max_age: DurationConfig,
    /// Keep at most this many newest inactive deployments; 0 disables the limit.
    #[serde(default = "default_deployment_retention_max_count")]
    pub(crate) max_count: u32,
}

impl Default for DeploymentRetentionTomlConfig {
    fn default() -> Self {
        Self {
            enabled: default_retention_enabled(),
            max_age: default_retention_max_age(),
            max_count: default_deployment_retention_max_count(),
        }
    }
}

impl Default for RetentionPolicyTomlConfig {
    fn default() -> Self {
        Self {
            enabled: default_retention_enabled(),
            max_age: default_retention_max_age(),
        }
    }
}

impl GarbageCollectionTomlConfig {
    pub(crate) fn server_info(&self) -> rest_types::server::ServerInfoGc {
        use rest_types::server::{
            ServerInfoGc, ServerInfoGcCountedRetention, ServerInfoGcRetention,
            ServerInfoGcRetentionPolicy,
        };
        let counted = |enabled, max_age: DurationConfig, max_count| ServerInfoGcCountedRetention {
            enabled,
            max_age_ms: max_age.as_millis_saturating(),
            max_count,
        };
        let retention = &self.retention;
        ServerInfoGc {
            enabled: self.enabled,
            interval_ms: self.interval.as_millis_saturating(),
            batch_size: self.batch_size,
            batch_delay_ms: self.batch_delay.as_millis_saturating(),
            upload_grace_period_ms: self.upload_grace_period.as_millis_saturating(),
            retention: ServerInfoGcRetention {
                executions: counted(
                    retention.executions.enabled,
                    retention.executions.max_age,
                    retention.executions.max_count,
                ),
                deployments: counted(
                    retention.deployments.enabled,
                    retention.deployments.max_age,
                    retention.deployments.max_count,
                ),
                system_events: ServerInfoGcRetentionPolicy {
                    enabled: retention.system_events.enabled,
                    max_age_ms: retention.system_events.max_age.as_millis_saturating(),
                },
            },
        }
    }
}

impl Default for GarbageCollectionTomlConfig {
    fn default() -> Self {
        Self {
            enabled: default_gc_enabled(),
            interval: default_gc_interval(),
            batch_size: default_gc_batch_size(),
            batch_delay: default_gc_batch_delay(),
            upload_grace_period: default_gc_upload_grace_period(),
            retention: RetentionTomlConfig::default(),
        }
    }
}

impl Default for CancelWatcherTomlConfig {
    fn default() -> Self {
        Self {
            tick_sleep: default_cancel_watcher_tick_sleep(),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WasmtimeAllocatorConfig {
    #[default]
    Auto,
    OnDemand,
    Pooling,
}

#[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct WasmtimePoolingAllocatorConfig {
    /// How many bytes to keep resident between instantiations for the
    /// pooling allocator in linear memories.
    #[serde(default)]
    pooling_memory_keep_resident: Option<usize>,

    /// How many bytes to keep resident between instantiations for the
    /// pooling allocator in tables.
    #[serde(default)]
    pooling_table_keep_resident: Option<usize>,

    /// Enable memory protection keys for the pooling allocator; this can
    /// optimize the size of memory slots.
    #[serde(default)]
    memory_protection_keys: Option<bool>,

    /// The maximum number of WebAssembly instances which can be created
    /// with the pooling allocator.
    #[serde(default)]
    pooling_total_core_instances: Option<u32>,

    /// The maximum number of WebAssembly components which can be created
    /// with the pooling allocator.
    #[serde(default)]
    pooling_total_component_instances: Option<u32>,

    /// The maximum number of WebAssembly memories which can be created with
    /// the pooling allocator.
    #[serde(default)]
    pooling_total_memories: Option<u32>,

    /// The maximum number of WebAssembly tables which can be created with
    /// the pooling allocator.
    #[serde(default)]
    pooling_total_tables: Option<u32>,

    /// The maximum number of WebAssembly stacks which can be created with
    /// the pooling allocator.
    #[serde(default)]
    pooling_total_stacks: Option<u32>,

    /// The maximum runtime size of each linear memory in the pooling
    /// allocator, in bytes.
    #[serde(default)]
    pooling_max_memory_size: Option<usize>,
}

impl From<WasmtimePoolingAllocatorConfig> for wasm_workers::engines::PoolingOptions {
    fn from(value: WasmtimePoolingAllocatorConfig) -> wasm_workers::engines::PoolingOptions {
        wasm_workers::engines::PoolingOptions {
            pooling_memory_keep_resident: value.pooling_memory_keep_resident,
            pooling_table_keep_resident: value.pooling_table_keep_resident,
            memory_protection_keys: value.memory_protection_keys,
            pooling_total_core_instances: value.pooling_total_core_instances,
            pooling_total_component_instances: value.pooling_total_component_instances,
            pooling_total_memories: value.pooling_total_memories,
            pooling_total_tables: value.pooling_total_tables,
            pooling_total_stacks: value.pooling_total_stacks,
            pooling_max_memory_size: value.pooling_max_memory_size,
        }
    }
}

#[cfg(feature = "otlp")]
pub(crate) mod otlp {
    use super::{Deserialize, log};
    use log::EnvFilter;
    use schemars::JsonSchema;

    #[derive(Debug, Deserialize, JsonSchema, Clone)]
    #[serde(deny_unknown_fields)]
    pub(crate) struct OtlpConfig {
        pub(crate) enabled: bool,
        #[serde(default)]
        pub(crate) level: EnvFilter,
        #[serde(default = "default_service_name")]
        pub(crate) service_name: String,
        #[serde(default = "default_otlp_endpoint")]
        pub(crate) otlp_endpoint: String,
    }

    fn default_service_name() -> String {
        "obelisk-server".to_string()
    }

    fn default_otlp_endpoint() -> String {
        // Default port as per https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/protocol/exporter.md
        "http://localhost:4317".to_string()
    }
}

pub(crate) mod log {
    use super::{Deserialize, JsonSchema, default_console_enabled, default_console_style};
    use serde_with::serde_as;
    use std::str::FromStr;

    #[derive(Debug, Deserialize, JsonSchema, Default, Clone)]
    #[serde(deny_unknown_fields)]
    pub(crate) struct LoggingConfig {
        #[serde(default)]
        pub(crate) file: Option<AppenderRollingFile>,
        #[serde(default)]
        pub(crate) console: AppenderConsole,
    }

    #[derive(Debug, Deserialize, JsonSchema, Default, Copy, Clone)]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum SpanConfig {
        /// spans are ignored (this is the default)
        #[default]
        None,
        /// one event when span is created
        New,
        /// one event per enter of a span
        Enter,
        /// one event per exit of a span
        Exit,
        /// one event when the span is dropped
        Close,
        /// one event per enter/exit of a span
        Active,
        /// events at all points (new, enter, exit, drop)
        Full,
    }

    impl From<SpanConfig> for tracing_subscriber::fmt::format::FmtSpan {
        fn from(value: SpanConfig) -> Self {
            match value {
                SpanConfig::None => Self::NONE,
                SpanConfig::New => Self::NEW,
                SpanConfig::Enter => Self::ENTER,
                SpanConfig::Exit => Self::EXIT,
                SpanConfig::Close => Self::CLOSE,
                SpanConfig::Active => Self::ACTIVE,
                SpanConfig::Full => Self::FULL,
            }
        }
    }

    #[derive(Debug, Deserialize, JsonSchema, Default, Clone)]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum LoggingStyle {
        #[default]
        Plain,
        PlainCompact,
        Json,
    }

    #[serde_as]
    #[derive(Debug, Deserialize, JsonSchema, Default, Clone)]
    #[serde(deny_unknown_fields)]
    pub(crate) struct AppenderCommon {
        #[serde(default)]
        pub(crate) level: EnvFilter,
        #[serde(default)]
        pub(crate) span: SpanConfig,
        #[serde(default)]
        pub(crate) target: bool,
    }

    #[derive(Debug, serde_with::DeserializeFromStr, JsonSchema, Clone)]
    pub(crate) struct EnvFilter(
        #[schemars(with = "String")] pub(crate) tracing_subscriber::EnvFilter,
    );
    impl FromStr for EnvFilter {
        type Err = tracing_subscriber::filter::ParseError;

        fn from_str(directives: &str) -> Result<Self, Self::Err> {
            tracing_subscriber::EnvFilter::builder()
                .parse(directives)
                .map(Self)
        }
    }
    impl Default for EnvFilter {
        fn default() -> Self {
            Self::from_str("info,app=debug").expect("empty directive must not fail to parse")
        }
    }

    #[derive(Copy, Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Eq)]
    pub(crate) enum AppenderConsoleWriter {
        #[default]
        Stderr,
        Stdout,
    }

    #[derive(Debug, Deserialize, JsonSchema, Clone)]
    #[serde(deny_unknown_fields)]
    pub(crate) struct AppenderConsole {
        #[serde(default = "default_console_enabled")]
        pub(crate) enabled: bool,
        #[serde(flatten, default)]
        pub(crate) common: AppenderCommon,
        #[serde(default = "default_console_style")]
        pub(crate) style: LoggingStyle,
        #[serde(default)]
        pub(crate) writer: AppenderConsoleWriter,
    }
    impl Default for AppenderConsole {
        fn default() -> Self {
            Self {
                enabled: default_console_enabled(),
                common: AppenderCommon::default(),
                style: default_console_style(),
                writer: AppenderConsoleWriter::default(),
            }
        }
    }

    #[derive(Debug, Deserialize, JsonSchema, Clone)]
    #[serde(deny_unknown_fields)]
    pub(crate) struct AppenderRollingFile {
        pub(crate) enabled: bool,
        #[serde(flatten, default)]
        pub(crate) common: AppenderCommon,
        pub(crate) directory: String,
        pub(crate) prefix: String,
        #[serde(default)]
        pub(crate) rotation: Rotation,
        #[serde(default)]
        pub(crate) style: LoggingStyle,
    }

    #[derive(Debug, Deserialize, JsonSchema, Clone, Copy, Default)]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum Rotation {
        Minutely,
        Hourly,
        Daily,
        #[default]
        Never,
    }
    impl From<Rotation> for tracing_appender::rolling::Rotation {
        fn from(value: Rotation) -> Self {
            match value {
                Rotation::Minutely => Self::MINUTELY,
                Rotation::Hourly => Self::HOURLY,
                Rotation::Daily => Self::DAILY,
                Rotation::Never => Self::NEVER,
            }
        }
    }
}

const fn default_true() -> bool {
    true
}

const fn default_parallel_compilation() -> bool {
    true
}

const fn default_debug() -> bool {
    false
}

const fn default_codegen_enabled() -> bool {
    true
}

const fn default_subscription_interruption() -> DurationConfigOptional {
    DurationConfigOptional::Seconds(1)
}

fn default_console_enabled() -> bool {
    true
}

fn default_console_style() -> LoggingStyle {
    LoggingStyle::PlainCompact
}

fn default_sqlite_queue_capacity() -> usize {
    SqliteConfig::default().queue_capacity
}

fn default_timers_watcher_enabled() -> bool {
    true
}

fn default_timers_watcher_leeway() -> DurationConfig {
    DurationConfig::Milliseconds(500)
}

fn default_timers_watcher_tick_sleep() -> DurationConfig {
    DurationConfig::Milliseconds(100)
}

fn default_cancel_watcher_tick_sleep() -> DurationConfig {
    DurationConfig::Seconds(1)
}

const fn default_gc_enabled() -> bool {
    true
}

const fn default_gc_interval() -> DurationConfig {
    DurationConfig::Seconds(30)
}

const fn default_gc_batch_size() -> u32 {
    1000
}

const fn default_gc_batch_delay() -> DurationConfig {
    DurationConfig::Milliseconds(25)
}

const fn default_gc_upload_grace_period() -> DurationConfig {
    DurationConfig::Hours(1)
}

const fn default_retention_enabled() -> bool {
    true
}

const fn default_retention_max_age() -> DurationConfig {
    DurationConfig::Hours(31 * 24)
}

const fn default_execution_retention_max_count() -> u32 {
    0
}

const fn default_deployment_retention_max_count() -> u32 {
    20
}

// HTTP server declarations (referenced by ServerConfigToml)

pub(crate) const HTTP_SERVER_NAME_WEBUI: &str = "webui";
pub(crate) const HTTP_SERVER_NAME_EXTERNAL: &str = "external";
pub(crate) const HTTP_SERVER_NAME_INTERNAL: &str = "internal";

/// Built-in listeners and their default addresses.
const BUILT_IN_HTTP_SERVERS: [(&str, &str); 2] = [
    (HTTP_SERVER_NAME_EXTERNAL, "127.0.0.1:9090"),
    (HTTP_SERVER_NAME_INTERNAL, "127.0.0.1:9091"),
];

#[derive(Debug, Deserialize, JsonSchema, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct HttpServerToml {
    #[serde(default = "default_true")]
    pub(crate) enabled: bool,
    /// Required for user-defined servers; built-in servers have a localhost default.
    #[serde(default)]
    pub(crate) listening_addr: Option<SocketAddr>,
    /// Public URL of this server, exposed to apps through the `http-server-url` `public_env` source.
    /// Webhook requests addressed to its host and port get its scheme in their request URL.
    #[serde(default, deserialize_with = "deserialize_public_url")]
    pub(crate) public_url: Option<String>,
    /// Trusted OIDC issuers whose bearer JWTs this listener accepts.
    #[serde(default)]
    pub(crate) oidc: Vec<OidcProviderConfig>,
    /// Accept every bearer token the API accepts: its `token_hashes`, `oidc`, the startup token
    /// and the `--api-token`. Requires an enabled API.
    #[serde(default)]
    pub(crate) api_auth: bool,
}

/// A listener that starts, with its defaults applied.
#[derive(Debug, Clone)]
pub(crate) struct HttpServer {
    pub(crate) name: ConfigName,
    pub(crate) listening_addr: SocketAddr,
    pub(crate) public_url: Option<String>,
    pub(crate) oidc: Vec<OidcProviderConfig>,
    pub(crate) api_auth: bool,
}

impl HttpServerToml {
    /// Whether every request must present a credential accepted by `oidc` or `api_auth`.
    fn requires_credentials(&self) -> bool {
        self.api_auth || !self.oidc.is_empty()
    }
}

/// Why app.toml `public_http_servers` lists a name that has no effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PublicHttpServerIgnored {
    /// server.toml requires credentials on the server.
    RequiresCredentials,
    /// The server is unknown or disabled in server.toml.
    NotEnabled,
}

impl ServerConfigToml {
    /// Listeners that start: `webui`, then the built-in ones, then user-defined ones.
    ///
    /// Credential-less listeners require app publicity, except `webui` and `internal` with `--dev`.
    pub(crate) fn enabled_http_servers(&self) -> anyhow::Result<Vec<HttpServer>> {
        anyhow::ensure!(
            !self.http_servers.contains_key(HTTP_SERVER_NAME_WEBUI),
            "`http_server.{HTTP_SERVER_NAME_WEBUI}` is reserved, configure the Web UI with `[webui]`"
        );
        let mut servers = Vec::new();
        if self.webui.enabled {
            servers.push(HttpServer {
                name: ConfigName::new(HTTP_SERVER_NAME_WEBUI.into()).expect("valid built-in name"),
                listening_addr: self.webui.listening_addr,
                public_url: self.webui.public_url.clone(),
                oidc: Vec::new(),
                api_auth: false,
            });
        }
        for (name, default_addr) in BUILT_IN_HTTP_SERVERS {
            let toml = self.http_servers.get(name);
            if toml.is_none_or(|toml| toml.enabled) && self.http_server_may_start(name, toml) {
                let toml = toml.cloned();
                servers.push(HttpServer {
                    name: ConfigName::new(name.into()).expect("valid built-in name"),
                    listening_addr: toml
                        .as_ref()
                        .and_then(|toml| toml.listening_addr)
                        .unwrap_or_else(|| default_addr.parse().expect("valid default address")),
                    public_url: toml.as_ref().and_then(|toml| toml.public_url.clone()),
                    api_auth: toml.as_ref().is_some_and(|toml| toml.api_auth),
                    oidc: toml.map(|toml| toml.oidc).unwrap_or_default(),
                });
            }
        }
        for (name, toml) in &self.http_servers {
            let built_in = BUILT_IN_HTTP_SERVERS
                .iter()
                .any(|(built_in, _)| built_in == name);
            if !built_in && toml.enabled && self.http_server_may_start(name, Some(toml)) {
                servers.push(HttpServer {
                    name: ConfigName::new(name.clone().into())
                        .with_context(|| format!("invalid `http_server` name {name:?}"))?,
                    listening_addr: toml.listening_addr.with_context(|| {
                        format!("`http_server.{name}.listening_addr` is required")
                    })?,
                    public_url: toml.public_url.clone(),
                    oidc: toml.oidc.clone(),
                    api_auth: toml.api_auth,
                });
            }
        }
        Ok(servers)
    }

    fn http_server_may_start(&self, name: &str, toml: Option<&HttpServerToml>) -> bool {
        toml.is_some_and(HttpServerToml::requires_credentials)
            || (name == "internal" && self.dev)
            || self.public_http_servers.contains(name)
    }

    /// Enabled servers that do not start because they lack both credentials and an app.toml
    /// `public_http_servers` entry.
    pub(crate) fn closed_http_servers(&self) -> Vec<String> {
        BUILT_IN_HTTP_SERVERS
            .iter()
            .map(|(name, _)| (*name, self.http_servers.get(*name)))
            .chain(
                self.http_servers
                    .iter()
                    .filter(|(name, _)| {
                        !BUILT_IN_HTTP_SERVERS
                            .iter()
                            .any(|(built_in, _)| built_in == name)
                    })
                    .map(|(name, toml)| (name.as_str(), Some(toml))),
            )
            .filter(|(name, toml)| {
                toml.is_none_or(|toml| toml.enabled) && !self.http_server_may_start(name, *toml)
            })
            .map(|(name, _)| name.to_string())
            .collect()
    }

    /// app.toml `public_http_servers` entries that server.toml makes ineffective.
    pub(crate) fn ignored_public_http_servers(&self) -> Vec<(String, PublicHttpServerIgnored)> {
        self.public_http_servers
            .iter()
            .filter_map(|name| {
                let built_in = BUILT_IN_HTTP_SERVERS
                    .iter()
                    .any(|(built_in, _)| built_in == name);
                let reason = match self.http_servers.get(name) {
                    Some(toml) if !toml.enabled => PublicHttpServerIgnored::NotEnabled,
                    None if !built_in => PublicHttpServerIgnored::NotEnabled,
                    Some(toml) if toml.requires_credentials() => {
                        PublicHttpServerIgnored::RequiresCredentials
                    }
                    _ => return None,
                };
                Some((name.clone(), reason))
            })
            .collect()
    }

    /// Disables every built-in listener, for commands that only inspect configuration.
    pub(crate) fn disable_built_in_http_servers(&mut self) {
        self.webui.enabled = false;
        for (name, _) in BUILT_IN_HTTP_SERVERS {
            self.http_servers
                .entry(name.to_string())
                .or_insert_with(|| HttpServerToml {
                    enabled: false,
                    listening_addr: None,
                    public_url: None,
                    oidc: Vec::new(),
                    api_auth: false,
                })
                .enabled = false;
        }
    }
}

// Default on-disk locations and size limits for the server's data/cache directories.

pub(crate) const SQLITE_FILE_NAME: &str = "obelisk.sqlite";
const DEFAULT_WASM_DIRECTORY_IF_PROJECT_DIRS: &str =
    const_format::formatcp!("{}wasm", CACHE_DIR_PREFIX);
const DEFAULT_WASM_DIRECTORY: &str = "cache/wasm";
const DEFAULT_CODEGEN_CACHE_DIRECTORY_IF_PROJECT_DIRS: &str =
    const_format::formatcp!("{}codegen", CACHE_DIR_PREFIX);
const DEFAULT_CODEGEN_CACHE_DIRECTORY: &str = "cache/codegen";
pub(crate) const MAX_DEPLOYMENT_FILE_BYTES: u32 = 20 * 1024 * 1024; // 20MiB

#[cfg(test)]
mod tests {
    #[test]
    fn oidc_values_are_interpolated_before_validation() {
        use crate::config::env_var::StartupEnvVars;
        let toml = r#"
            [[api.oidc]]
            issuer = "https://${OIDC_HOST:-oidc.fly.io}/${INSTANCE}"
            audience = "https://${INSTANCE}.example"
            claims = { app_name = "${INSTANCE}-deployer" }
            [[http_server.idle.oidc]]
            issuer = "https://oidc.fly.io/${INSTANCE}"
            audience = "http://${INSTANCE}.flycast:9092"
            claims = { app_name = "${INSTANCE}-proxy" }
        "#;
        let resolve = |values: &[(&str, &str)]| {
            let mut config: super::ServerConfigToml = toml::from_str(toml).unwrap();
            config
                .resolve_oidc_env_vars(&StartupEnvVars::from_test_values(values))
                .map(|()| config)
                .map_err(|err| format!("{err:#}"))
        };
        let config = resolve(&[("INSTANCE", "dev")]).unwrap();
        assert_eq!(config.api.oidc[0].issuer, "https://oidc.fly.io/dev");
        assert_eq!(config.api.oidc[0].claims["app_name"], "dev-deployer");
        let idle = &config.http_servers["idle"].oidc[0];
        assert_eq!(idle.audience, "http://dev.flycast:9092");
        assert_eq!(idle.claims["app_name"], "dev-proxy");

        let missing = resolve(&[]).unwrap_err();
        assert!(
            missing.contains("`api.oidc`") && missing.contains("INSTANCE"),
            "{missing}"
        );
        let invalid = resolve(&[("INSTANCE", "dev"), ("OIDC_HOST", "not a host")]).unwrap_err();
        assert!(invalid.contains("invalid `api.oidc`"), "{invalid}");
    }

    use super::*;
    use crate::config::deployment::{MethodsInput, ReplaceIn};

    #[test]
    fn idle_report_configuration_validation() {
        let postgres: DatabaseConfigToml = toml::from_str(
            "[postgres]\nhost = 'localhost'\nuser = 'postgres'\npassword = ''\ndb_name = 'obelisk'",
        )
        .unwrap();
        let disabled = IdleReportConfig::default();
        assert!(disabled.validate(&postgres).is_ok());
        let enabled = IdleReportConfig {
            url: Some("http://127.0.0.1:9194/v1/idle".into()),
            ..disabled
        };
        assert!(enabled.validate(&DatabaseConfigToml::default()).is_ok());
        assert!(
            enabled
                .validate(&postgres)
                .unwrap_err()
                .to_string()
                .contains("SQLite")
        );
        for settings in [
            "url = 'ftp://localhost/report'",
            "url = 'http://user:password@localhost/report'",
            "url = 'http://localhost/report'\ncheck_interval.seconds = 0",
            "url = 'http://localhost/report'\nrequest_timeout.seconds = 0",
            "url = 'http://localhost/report'\nhorizon.seconds = 30",
        ] {
            let config: IdleReportConfig = toml::from_str(settings).unwrap();
            assert!(
                config.validate(&DatabaseConfigToml::default()).is_err(),
                "{settings}"
            );
        }
    }

    mod limits {
        use super::*;

        fn cells(toml: &str) -> ConcurrencyCells {
            toml::from_str::<ServerConfigToml>(toml)
                .unwrap()
                .limits
                .resolve_cells()
                .unwrap()
        }

        /// Exceeding the wasmtime pooling allocator's per-engine limit arrives as an
        /// instantiation failure, which both workers classify as `FatalError::CannotInstantiate`:
        /// a transient capacity problem would permanently fail an execution instead of leaving it
        /// pending. Every wasm cell's default therefore stays below that limit, so saturation is
        /// answered by backpressure.
        #[test]
        fn wasm_cell_defaults_must_stay_below_the_pooling_allocator_limit() {
            /// wasmtime's `PoolingAllocationConfig` default on a 64-bit host, which obelisk
            /// leaves unset for each of its engines.
            const POOLING_TOTAL_COMPONENT_INSTANCES: usize = 1000;
            let cells = cells("");
            for (name, cell) in [
                ("activities.wasm", &cells.activities_wasm),
                ("workflows.wasm", &cells.workflows_wasm),
                ("webhooks.wasm", &cells.webhooks_wasm),
            ] {
                let count = cell.count.expect("a wasm cell must have a real default");
                assert!(
                    count < POOLING_TOTAL_COMPONENT_INSTANCES,
                    "`{name}` default {count} must leave headroom below the pooling allocator"
                );
            }
        }

        #[test]
        fn omitted_cells_must_take_their_defaults() {
            let cells = cells("");
            assert_eq!(Some(500), cells.activities_wasm.count);
            assert_eq!(Some(GIB), cells.activities_wasm.memory);
            assert_eq!(Some(32), cells.activities_process.count);
            assert_eq!(None, cells.activities_process.memory);
            assert_eq!(Some(100), cells.workflows_v8.count);
            assert_eq!(Some(256 * MIB), cells.workflows_v8.memory);
        }

        #[test]
        fn a_cell_must_accept_unlimited_on_either_key() {
            let cells = cells(
                r#"
                [limits.activities.wasm]
                count = "unlimited"
                memory.mib = 64
                [limits.workflows.wasm]
                memory = "unlimited"
                "#,
            );
            assert_eq!(None, cells.activities_wasm.count);
            assert!(cells.activities_wasm.task_limiter().is_none());
            assert_eq!(Some(64 * MIB), cells.activities_wasm.memory);
            assert_eq!(Some(500), cells.workflows_wasm.count);
            assert_eq!(None, cells.workflows_wasm.memory);
        }

        #[test]
        fn sizes_accept_units_and_legacy_byte_counts() {
            let sizes = |toml: &str| {
                toml::from_str::<ServerConfigToml>(toml)
                    .unwrap()
                    .limits
                    .resolve_sizes()
            };
            let resolved = sizes(
                "[limits]\nmax_persisted_value_size.kib = 2\nmax_deployment_file_bytes = 10\n",
            )
            .unwrap();
            assert_eq!(resolved.persisted_value, 2048);
            assert_eq!(resolved.deployment_file, 10);
            assert_eq!(
                resolved.transport_message,
                crate::api::DEFAULT_MAX_TRANSPORT_MESSAGE_SIZE_BYTES as u64
            );
            for invalid in [
                "[limits]\nmax_persisted_value_size.kib = 2\nmax_persisted_value_size_bytes = 2048\n",
                "[limits]\nmax_transport_message_size.bytes = 0\n",
                "[limits]\nmax_deployment_file_size.gib = 4\n",
            ] {
                assert!(sizes(invalid).is_err(), "{invalid}");
            }
        }

        /// A cell granting zero slots would leave its workload pending forever.
        #[test]
        fn a_zero_cell_must_be_rejected() {
            let err = toml::from_str::<ServerConfigToml>(
                r"
                [limits.activities.wasm]
                count = 0
                ",
            )
            .unwrap()
            .limits
            .resolve_cells()
            .unwrap_err();
            assert!(
                err.to_string().contains("limits.activities.wasm.count"),
                "{err}"
            );
        }

        /// The keys are a breaking rename, and `deny_unknown_fields` is what turns a config still
        /// carrying the old ones into a load failure rather than silently lost limits.
        #[test]
        fn the_replaced_global_limiters_must_be_rejected() {
            for old in [
                "[wasm]\nglobal_executor_instance_limiter = 10",
                "[wasm]\nglobal_webhook_instance_limiter = 10",
                "[v8]\nmax_workflows = 10",
                "[v8]\nmax_heap_size = 1024",
            ] {
                assert!(
                    toml::from_str::<ServerConfigToml>(old).is_err(),
                    "`{old}` must not load silently"
                );
            }
        }

        /// The cells shipped in `server-help.toml` must actually load: that file is what
        /// `obelisk server generate-config` hands the operator, and a stale line in it is
        /// documentation that cannot be caught by the rest of the suite.
        #[test]
        fn the_documented_cells_must_load() {
            let documented = crate::config::config_holder::OBELISK_HELP_SERVER_TOML
                .lines()
                .skip_while(|line| !line.starts_with("# [limits.activities.wasm]"))
                .take_while(|line| line.starts_with('#'))
                .map(|line| line.trim_start_matches("# ").trim_start_matches('#'))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                documented.contains("[limits.webhooks.v8]"),
                "the documented cells must be found: {documented}"
            );
            let cells = cells(&documented);
            assert_eq!(Some(500), cells.activities_wasm.count);
            assert_eq!(Some(GIB), cells.activities_wasm.memory);
            assert_eq!(Some(32), cells.activities_process.count);
            assert_eq!(Some(100), cells.workflows_v8.count);
            assert_eq!(Some(16), cells.webhooks_v8.count);
            assert_eq!(Some(256 * MIB), cells.webhooks_v8.memory);
        }

        #[test]
        fn a_byte_size_must_name_its_unit() {
            assert!(
                toml::from_str::<ServerConfigToml>(
                    r"
                    [limits.activities.wasm]
                    memory = 1048576
                    "
                )
                .is_err(),
                "a bare integer must not be accepted as a byte size"
            );
        }
    }

    mod http_servers {
        use super::*;

        fn config(toml: &str, public: &[&str]) -> anyhow::Result<ServerConfigToml> {
            let mut config = toml::from_str::<ServerConfigToml>(toml)?;
            config.public_http_servers = public.iter().map(ToString::to_string).collect();
            Ok(config)
        }

        fn servers(toml: &str) -> anyhow::Result<Vec<(String, SocketAddr, usize)>> {
            Ok(config(toml, &["external", "custom"])?
                .enabled_http_servers()?
                .into_iter()
                .map(|server| {
                    (
                        server.name.to_string(),
                        server.listening_addr,
                        server.oidc.len(),
                    )
                })
                .collect())
        }

        #[test]
        fn built_ins_merge_with_partial_entries() {
            let servers = servers(
                r#"
                http_server.external.enabled = false
                webui.listening_addr = "0.0.0.0:18080"
                [http_server.custom]
                listening_addr = "127.0.0.1:9000"
                [[http_server.internal.oidc]]
                issuer = "https://oidc.example"
                audience = "internal"
                claims = { app_name = "proxy" }
                "#,
            )
            .unwrap();
            assert_eq!(
                servers,
                [
                    ("webui".to_string(), "0.0.0.0:18080".parse().unwrap(), 0),
                    ("internal".to_string(), "127.0.0.1:9091".parse().unwrap(), 1),
                    ("custom".to_string(), "127.0.0.1:9000".parse().unwrap(), 0),
                ]
            );
        }

        #[test]
        fn servers_without_credentials_start_only_when_public() {
            let toml = r#"
                [http_server.custom]
                listening_addr = "127.0.0.1:9000"
                [http_server.tokens]
                listening_addr = "127.0.0.1:9001"
                api_auth = true
                [[http_server.internal.oidc]]
                issuer = "https://oidc.example"
                audience = "internal"
                claims = { app_name = "proxy" }
                "#;
            let started = |public: &[&str]| {
                config(toml, public)
                    .unwrap()
                    .enabled_http_servers()
                    .unwrap()
                    .into_iter()
                    .map(|server| server.name.to_string())
                    .collect::<Vec<_>>()
            };
            assert_eq!(started(&[]), ["webui", "internal", "tokens"]);
            assert_eq!(
                config(toml, &[]).unwrap().closed_http_servers(),
                ["external", "custom"]
            );
            assert_eq!(
                started(&["external", "custom"]),
                ["webui", "external", "internal", "custom", "tokens"]
            );
        }

        #[test]
        fn dev_opens_only_internal_and_respects_disabled_servers() {
            let mut settings = config("", &[]).unwrap();
            assert_eq!(settings.enabled_http_servers().unwrap().len(), 1);
            settings.dev = true;
            let names = |config: &ServerConfigToml| {
                config
                    .enabled_http_servers()
                    .unwrap()
                    .into_iter()
                    .map(|server| server.name.to_string())
                    .collect::<Vec<_>>()
            };
            assert_eq!(names(&settings), ["webui", "internal"]);
            assert_eq!(settings.closed_http_servers(), ["external"]);
            let mut config = config("http_server.internal.enabled = false", &[]).unwrap();
            config.dev = true;
            assert_eq!(names(&config), ["webui"]);
        }

        #[test]
        fn ineffective_public_entries_are_reported() {
            let config = config(
                r"
                http_server.external.enabled = false
                http_server.internal.api_auth = true
                ",
                &["external", "missing", "custom"],
            )
            .unwrap();
            assert_eq!(
                config.ignored_public_http_servers(),
                [
                    ("custom".to_string(), PublicHttpServerIgnored::NotEnabled),
                    ("external".to_string(), PublicHttpServerIgnored::NotEnabled),
                    ("missing".to_string(), PublicHttpServerIgnored::NotEnabled),
                ]
            );
        }

        #[test]
        fn public_url_resolves_for_any_server_and_api() {
            use crate::config::secret_registry::InternalPublicEnvSource;
            let mut config = config(
                r#"
                api.listening_addr = "[::]:5005"
                api.public_url = "https://api.example.test/"
                http_server.external.public_url = "https://hooks.example.test"
                [http_server.custom]
                listening_addr = "0.0.0.0:9000"
                "#,
                &["external", "custom"],
            )
            .unwrap();
            config.dev = true;
            let url = |http_server: &str| {
                config.internal_public_env(&InternalPublicEnvSource::HttpServerUrl {
                    http_server: http_server.to_string(),
                })
            };
            assert_eq!(
                config
                    .internal_public_env(&InternalPublicEnvSource::ApiUrl {})
                    .unwrap(),
                "https://api.example.test"
            );
            assert_eq!(url("external").unwrap(), "https://hooks.example.test");
            assert_eq!(url("custom").unwrap(), "http://127.0.0.1:9000");
            assert_eq!(url("internal").unwrap(), "http://127.0.0.1:9091");
            assert_eq!(
                config
                    .internal_public_env(&InternalPublicEnvSource::WebuiUrl {})
                    .unwrap(),
                "http://127.0.0.1:8080"
            );
            assert!(
                format!("{:#}", url("webui").unwrap_err()).contains("use `source = \"webui-url\"`")
            );
            assert!(format!("{:#}", url("missing").unwrap_err()).contains(
                "requires an enabled `missing` http_server: add `[http_server.missing]` with a `listening_addr` to server.toml and pass it with `--server-config`"
            ));
        }

        #[test]
        fn invalid_entries_must_be_rejected() {
            for (toml, expected) in [
                (
                    "[http_server.custom]\nenabled = true",
                    "listening_addr` is required",
                ),
                (
                    "http_server.external.public_url = 'https://user@x.test'",
                    "without credentials",
                ),
                ("api.public_url = 'file:///tmp/api'", "HTTP(S) URL"),
                ("http_server.webui.enabled = false", "is reserved"),
                ("webui.public_url = 'file:///tmp/ui'", "HTTP(S) URL"),
                ("external.enabled = false", "unknown field"),
            ] {
                let err = servers(toml).unwrap_err();
                assert!(format!("{err:#}").contains(expected), "{toml}: {err:#}");
            }
        }
    }

    mod webhooks {
        use super::*;

        #[test]
        fn request_timeout_is_runtime_independent() {
            let default_config: ServerConfigToml = toml::from_str("").unwrap();
            assert!(matches!(
                default_config.webhooks.request_timeout,
                DurationConfig::Seconds(30)
            ));

            let config: ServerConfigToml = toml::from_str(
                r"
                [webhooks]
                request_timeout.milliseconds = 250
                max_stream_duration.seconds = 2
                ",
            )
            .unwrap();
            assert!(matches!(
                config.webhooks.request_timeout,
                DurationConfig::Milliseconds(250)
            ));
            assert!(matches!(
                config.webhooks.max_stream_duration,
                DurationConfig::Seconds(2)
            ));
            assert!(matches!(
                default_config.webhooks.max_stream_duration,
                DurationConfig::Minutes(10)
            ));
        }

        #[test]
        fn request_timeout_is_not_a_v8_setting() {
            toml::from_str::<ServerConfigToml>(
                r"
                [v8]
                webhook_request_timeout.seconds = 1
                ",
            )
            .unwrap_err();
        }
    }

    mod outbound_http {
        use super::*;

        #[test]
        fn app_allowlist_uses_deployment_allowed_host_shape() {
            let config: crate::config::app::AppConfigToml = toml::from_str(
                r#"
                app_name = "test-app"
                [secrets]
                API_KEY = {}

                [[outbound_http.allowed_host]]
                pattern = "api.example.com"
                methods = ["POST"]
                request_url_regex = "^POST https://api\\.example\\.com/v1/"
                secrets = ["API_KEY"]
                replace_in = ["headers"]
                "#,
            )
            .unwrap();

            let entry = &config.outbound_http.allowed_hosts[0];
            assert_eq!(entry.pattern.as_deref(), Some("api.example.com"));
            assert_eq!(entry.secrets, ["API_KEY".into()]);
            assert!(matches!(
                entry.methods,
                Some(MethodsInput::List(ref methods)) if methods.as_slice() == ["POST"]
            ));
            assert!(matches!(entry.replace_in.as_slice(), [ReplaceIn::Headers]));
        }

        #[test]
        fn omitted_app_allowlist_is_empty() {
            let config: crate::config::app::AppConfigToml =
                toml::from_str("app_name = 'test-app'").unwrap();
            assert!(config.outbound_http.allowed_hosts.is_empty());
        }
    }

    mod integrations {
        use super::*;

        #[test]
        fn origins_parse_and_reject_paths() {
            let config: ServerConfigToml =
                toml::from_str("[integrations]\norigins = ['http://127.0.0.1:9195']").unwrap();
            let origins = config.integrations.parse_origins().unwrap();
            assert_eq!("http://127.0.0.1:9195", origins[0].to_string());

            let config: ServerConfigToml =
                toml::from_str("[integrations]\norigins = ['http://127.0.0.1:9195/v1']").unwrap();
            assert!(config.integrations.parse_origins().is_err());
        }
    }

    mod allow_exec_activities {
        use super::*;

        #[derive(serde::Deserialize, Debug)]
        struct TestConfig {
            #[serde(default)]
            allow: AllowExecActivities,
        }

        const DIGEST: &str =
            "sha256:abababababababababababababababababababababababababababababababab";

        #[test]
        fn platform_gate_accepts_false_wildcard_or_reviewed_entries() {
            let default: ServerConfigToml = toml::from_str("").unwrap();
            assert!(matches!(
                default.platform_exec_activities,
                PlatformExecActivities::Disabled
            ));
            let disabled: ServerConfigToml =
                toml::from_str("allowed_exec_activities = false").unwrap();
            assert!(matches!(
                disabled.platform_exec_activities,
                PlatformExecActivities::Disabled
            ));
            let all: ServerConfigToml = toml::from_str("allowed_exec_activities = '*' ").unwrap();
            assert!(matches!(
                all.platform_exec_activities,
                PlatformExecActivities::All
            ));
            let reviewed: ServerConfigToml =
                toml::from_str(&format!("[allowed_exec_activities]\nworker = '{DIGEST}'")).unwrap();
            assert!(
                matches!(reviewed.platform_exec_activities, PlatformExecActivities::Allowlist(ref entries) if entries.contains_key("worker"))
            );
            let next_digest = DIGEST.replace("ab", "cd");
            let allowlist_toml =
                format!("[allowed_exec_activities]\nworker = ['{DIGEST}', '{next_digest}']");
            let reviewed: ServerConfigToml = toml::from_str(&allowlist_toml).unwrap();
            assert!(
                matches!(reviewed.platform_exec_activities, PlatformExecActivities::Allowlist(ref entries) if entries["worker"].iter().count() == 2)
            );
            let app_toml = format!(
                "app_name = 'test-app'\n{allowlist_toml}\n[secrets]\nTOKEN = {{ exposed_to = {{ worker = ['{DIGEST}', '{next_digest}'] }} }}"
            );
            let app: crate::config::app::AppConfigToml = toml::from_str(&app_toml).unwrap();
            assert_eq!(app.allowed_exec_activities["worker"].iter().count(), 2);
            assert_eq!(
                app.secrets["TOKEN"].exposed_to()["worker"].iter().count(),
                2
            );
            assert!(toml::from_str::<ServerConfigToml>("allowed_exec_activities = true").is_err());
            assert!(toml::from_str::<ServerConfigToml>("allowed_exec_activities = 'all'").is_err());
        }

        #[test]
        fn deserialize_scalar_or_list_map() {
            toml::from_str::<TestConfig>("allow = true").unwrap_err();
            toml::from_str::<TestConfig>("allow = false").unwrap_err();
            let actual: TestConfig = toml::from_str("").unwrap();
            assert!(actual.allow.is_empty());
            let actual: TestConfig =
                toml::from_str(&format!("[allow]\ngreet = \"{DIGEST}\"")).unwrap();
            let digests = actual.allow.get("greet").unwrap();
            assert_eq!(digests.iter().next().unwrap().to_string(), DIGEST);
            let actual: TestConfig =
                toml::from_str(&format!("[allow]\ngreet = [\"{DIGEST}\"]")).unwrap();
            assert_eq!(actual.allow["greet"].iter().count(), 1);
        }
    }

    mod retention {
        use super::*;

        #[test]
        fn omitted_retention_uses_defaults() {
            let config: ServerConfigToml = toml::from_str("").unwrap();
            let retention = config.maintenance.gc.retention;
            for (enabled, max_age) in [
                (retention.executions.enabled, retention.executions.max_age),
                (retention.deployments.enabled, retention.deployments.max_age),
                (
                    retention.system_events.enabled,
                    retention.system_events.max_age,
                ),
            ] {
                assert!(enabled);
                assert!(matches!(max_age, DurationConfig::Hours(744)));
            }
            assert_eq!(retention.executions.max_count, 0);
            assert_eq!(retention.deployments.max_count, 20);
        }

        #[test]
        fn execution_and_deployment_retention_can_be_configured_independently() {
            let config: ServerConfigToml = toml::from_str(
                r"
                [maintenance.gc.retention.executions]
                enabled = false

                [maintenance.gc.retention.deployments]
                max_age.hours = 48

                [maintenance.gc.retention.system_events]
                max_age.hours = 168
                ",
            )
            .unwrap();
            let retention = config.maintenance.gc.retention;
            assert!(!retention.executions.enabled);
            assert!(matches!(
                retention.executions.max_age,
                DurationConfig::Hours(744)
            ));
            assert!(retention.deployments.enabled);
            assert!(matches!(
                retention.deployments.max_age,
                DurationConfig::Hours(48)
            ));
            assert!(retention.system_events.enabled);
            assert!(matches!(
                retention.system_events.max_age,
                DurationConfig::Hours(168)
            ));
        }
    }
}

use crate::component_logger::{ComponentLogger, LogStrageConfig, log_activities};
use crate::envvar::EnvVar;
use crate::http_hooks::{HttpClientTracesContainer, HttpHooks, SystemEventSink};
use crate::std_output_stream::{LogStream, StdOutput, StdOutputConfig, StdOutputConfigWithSender};
use crate::webhook::native_v8_webhook_runtime::NativeV8Imports;
use crate::webhook::public_origin::{PublicOrigin, absolute_uri};
use crate::webhook::webhook_registry::WebhookStateWatcher;
use crate::webhook::webhook_trigger::types::{
    GetErrorTrappable, GetStatusErrorTrappable, ScheduleJsonErrorTrappable, TryGetErrorTrappable,
};
use crate::workflow::host_exports::{SUFFIX_FN_SCHEDULE, history_event_schedule_at_from_wast_val};
use crate::workflow::workflow_ctx::schedule_request_error_to_wast_val;
use crate::{RunnableComponent, WasmFileError};
use assert_matches::assert_matches;
use concepts::prefixed_ulid::{
    DeploymentId, ExecutionIdDerived, ExecutionIdTopLevel, ExecutorId, JOIN_SET_START_IDX, RunId,
    SystemEventId,
};
use concepts::storage::{
    AppendRequest, BacktraceInfo, CreateRequest, DbConnection, DbErrorGeneric, DbErrorRead,
    DbErrorReadWithTimeout, DbErrorWrite, DbPool, ExecutionRequest, HistoryEvent,
    HistoryEventScheduleAt, JoinSetRequest, Locked, LogInfoAppendRow, LogLevel, LogStreamType,
    PendingState, PendingStateFinishedError, PendingStateFinishedResultKind, TimeoutOutcome,
    Version,
    http_client_trace::{HttpClientTrace, ResponseTrace},
};
use concepts::time::{ClockFn, Sleep};
use concepts::{
    ComponentId, ComponentRetryConfig, ExecutionFailureKind, ExecutionId, ExecutionMetadata,
    FinishedExecutionFailure, FunctionFqn, FunctionMetadata, FunctionRegistry, IfcFqnName,
    JoinSetKind, Params, ReturnType, SUFFIX_PKG_SCHEDULE, SUPPORTED_RETURN_VALUE_OK_EMPTY,
    StrVariant, TrapKind,
};
use concepts::{JoinSetId, SupportedFunctionReturnValue};
use http_body_util::combinators::UnsyncBoxBody;
use hyper::body::Bytes;
use hyper::{Method, StatusCode, Uri};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use log_activities::obelisk::log::log::Host;
use route_recognizer::{Match, Router};
use secrecy::ExposeSecret as _;
use std::future::Future;
use std::ops::Deref;
use std::str::FromStr;
use std::time::Duration;
use std::{fmt::Debug, sync::Arc};
use tokio::net::TcpListener;
use tokio::select;
use tokio::sync::{mpsc, watch};
use tokio_util::task::TaskTracker;
use tracing::{
    Instrument, Span, debug, debug_span, error, info, info_span, instrument, trace, warn,
};
use types::obelisk::types::execution::Host as ExecutionHost;
use types::obelisk::types::function::Host as FunctionHost;
use types::obelisk::types::join_set::HostJoinSet;
use types::obelisk::webhook::webhook_support::Host as WebhookSupportHost;
use val_json::wast_val::WastVal;
use wasmtime::component::ResourceTable;
use wasmtime::component::types::ComponentFunc;
use wasmtime::component::{Linker, Val};
use wasmtime::{Engine, Store};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};
use wasmtime_wasi_http::p2::bindings::ProxyPre as ProxyPreP2;
use wasmtime_wasi_http::p2::bindings::http::types::Scheme;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;
use wasmtime_wasi_http::p3::bindings::ServicePre as ServicePreP3;
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpView};
use wasmtime_wasi_io::IoView;

const HTTP_HANDLER_FFQN: FunctionFqn =
    FunctionFqn::new_static("wasi:http/incoming-handler", "handle");

pub(crate) mod types {
    wasmtime::component::bindgen!({
        path: "host-wit-webhook/",
        inline: "package any:any;
                world bindings {
                    import obelisk:types/time@6.1.0;
                    import obelisk:types/function@6.1.0;
                    import obelisk:types/execution@6.1.0;
                    import obelisk:types/backtrace@6.1.0;
                    import obelisk:types/join-set@6.1.0;
                    import obelisk:webhook/webhook-support@7.1.0;
                    import obelisk:webhook/webhook-dynamic-support@7.1.0;
                    import obelisk:webhook/webhook-dynamic-support-backtrace@7.1.0;
                }",
        world: "any:any/bindings",
        imports: {
            // Make webhook-support functions async and trappable for infrastructure errors
            "obelisk:webhook/webhook-support": async | trappable,
            "obelisk:webhook/webhook-dynamic-support": async | trappable,
            "obelisk:webhook/webhook-dynamic-support-backtrace": async | trappable,
        },
        with: {
            "obelisk:types/join-set.join-set": concepts::JoinSetId,
        },
        trappable_error_type: {
            "obelisk:types/execution.schedule-json-error" => crate::webhook::webhook_trigger::types::ScheduleJsonErrorTrappable,
            "obelisk:webhook/webhook-support.get-error" => crate::webhook::webhook_trigger::types::GetErrorTrappable,
            "obelisk:webhook/webhook-support.get-status-error" => crate::webhook::webhook_trigger::types::GetStatusErrorTrappable,
            "obelisk:webhook/webhook-support.try-get-error" => crate::webhook::webhook_trigger::types::TryGetErrorTrappable,
        },
    });

    /// Trappable wrapper for `ScheduleJsonError` - user errors vs infrastructure failures.
    #[derive(Debug, thiserror::Error)]
    pub enum ScheduleJsonErrorTrappable {
        #[error(transparent)]
        Normal(#[from] obelisk::types::execution::ScheduleJsonError),
        #[error(transparent)]
        Trap(#[from] wasmtime::Error),
    }

    /// Trappable wrapper for `GetError` - user errors vs infrastructure failures.
    #[derive(Debug, thiserror::Error)]
    pub enum GetErrorTrappable {
        #[error(transparent)]
        Normal(#[from] obelisk::webhook::webhook_support::GetError),
        #[error(transparent)]
        Trap(#[from] wasmtime::Error),
    }

    /// Trappable wrapper for `GetStatusError` - user errors vs infrastructure failures.
    #[derive(Debug, thiserror::Error)]
    pub enum GetStatusErrorTrappable {
        #[error(transparent)]
        Normal(#[from] obelisk::webhook::webhook_support::GetStatusError),
        #[error(transparent)]
        Trap(#[from] wasmtime::Error),
    }

    /// Trappable wrapper for `TryGetError` - user errors vs infrastructure failures.
    #[derive(Debug, thiserror::Error)]
    pub enum TryGetErrorTrappable {
        #[error(transparent)]
        Normal(#[from] obelisk::webhook::webhook_support::TryGetError),
        #[error(transparent)]
        Trap(#[from] wasmtime::Error),
    }
}

// Conversions from webhook types to internal types

/// Convert a `PendingAt` scheduled time to the WIT `datetime`.
fn datetime_from_scheduled_at(
    scheduled_at: &jiff::Timestamp,
) -> types::obelisk::types::time::Datetime {
    types::obelisk::types::time::Datetime {
        seconds: u64::try_from(scheduled_at.as_second())
            .expect("pending at before unix epoch is unsupported"),
        nanoseconds: u32::try_from(scheduled_at.subsec_nanosecond())
            .expect("scheduled_at is after epoch"),
    }
}

/// Map a `concepts::ExecutionFailureKind` to the webhook WIT enum.
fn execution_failure_kind_to_wit(
    kind: concepts::ExecutionFailureKind,
) -> types::obelisk::types::execution::ExecutionFailureKind {
    use concepts::ExecutionFailureKind as K;
    use types::obelisk::types::execution::ExecutionFailureKind as Wit;
    match kind {
        K::TimedOut => Wit::TimedOut,
        K::NondeterminismDetected => Wit::NondeterminismDetected,
        K::OutOfFuel => Wit::OutOfFuel,
        K::Cancelled => Wit::Cancelled,
        K::ValueTooLarge => Wit::ValueTooLarge,
        K::Uncategorized => Wit::Uncategorized,
    }
}

/// Map a finished execution's `result_kind` to the WIT `execution-status-finished`.
fn finished_status_to_wit(
    result_kind: &PendingStateFinishedResultKind,
) -> types::obelisk::webhook::webhook_support::ExecutionStatusFinished {
    use types::obelisk::webhook::webhook_support::ExecutionStatusFinished;
    match result_kind {
        PendingStateFinishedResultKind::Ok => ExecutionStatusFinished::Ok,
        PendingStateFinishedResultKind::Err(PendingStateFinishedError::Error) => {
            ExecutionStatusFinished::Err
        }
        PendingStateFinishedResultKind::Err(PendingStateFinishedError::ExecutionFailure(kind)) => {
            ExecutionStatusFinished::ExecutionFailure(execution_failure_kind_to_wit(*kind))
        }
    }
}

/// Convert `SupportedFunctionReturnValue` to the JSON result format expected by webhook-support.
/// Returns Ok(Some(json)) for successful result with value,
/// Ok(None) for successful result with no value,
/// Err(Some(json)) for error result with value,
/// Err(None) for error result with no value.
fn supported_return_value_to_json_result(
    retval: &SupportedFunctionReturnValue,
    ret_type: concepts::TypeWrapperTopLevel,
) -> Result<Option<String>, Option<String>> {
    match retval.clone().into_wast_val_res(|| ret_type) {
        Ok(value) => Ok(value.map(|value| {
            serde_json::to_string(&*value).expect("WastVal must be JSON serializable")
        })),
        Err(value) => Err(value.map(|value| {
            serde_json::to_string(&*value).expect("WastVal must be JSON serializable")
        })),
    }
}

fn schedule_at_from_webhook(
    schedule_at: types::obelisk::webhook::webhook_support::ScheduleAt,
) -> HistoryEventScheduleAt {
    use jiff::Timestamp;
    use std::time::UNIX_EPOCH;
    use types::obelisk::webhook::webhook_support::ScheduleAt;

    match schedule_at {
        ScheduleAt::Now => HistoryEventScheduleAt::Now,
        ScheduleAt::At(datetime) => {
            let duration = Duration::new(datetime.seconds, datetime.nanoseconds);
            let systemtime = UNIX_EPOCH + duration;
            HistoryEventScheduleAt::At(
                Timestamp::try_from(systemtime).expect("WASI datetime is within timestamp range"),
            )
        }
        ScheduleAt::In(duration) => {
            use types::obelisk::types::time::Duration as WitDuration;
            let std_duration = match duration {
                WitDuration::Milliseconds(millis) => Duration::from_millis(millis),
                WitDuration::Seconds(secs) => Duration::from_secs(secs),
                WitDuration::Minutes(mins) => Duration::from_secs(u64::from(mins * 60)),
                WitDuration::Hours(hours) => Duration::from_secs(u64::from(hours * 60 * 60)),
                WitDuration::Days(days) => Duration::from_secs(u64::from(days * 24 * 60 * 60)),
            };
            HistoryEventScheduleAt::In(std_duration)
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct HttpTriggerConfig {
    pub component_id: ComponentId,
}
type StdError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum WebhookServerError {
    #[error("socket error: {0}")]
    SocketError(std::io::Error),
}

pub struct WebhookEndpointCompiled {
    pub config: WebhookEndpointConfig,
    /// `None` for native JS webhooks, which are served by `handle_native_v8_request`.
    runnable_component: Option<RunnableComponent>,
    js_runtime: WebhookJsRuntime,
    v8_executor: crate::v8_executor::V8Executor,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WebhookJsRuntime {
    #[default]
    BoaWasm,
    V8,
}

enum WebhookProxyPre<T: 'static> {
    P2(ProxyPreP2<T>),
    P3(ServicePreP3<T>),
}

impl WebhookEndpointCompiled {
    pub fn new(
        config: WebhookEndpointConfig,
        runnable_component: RunnableComponent,
    ) -> Result<Self, WasmFileError> {
        Ok(Self {
            config,
            runnable_component: Some(runnable_component),
            js_runtime: WebhookJsRuntime::BoaWasm,
            v8_executor: crate::v8_executor::V8Executor::default(),
        })
    }

    /// Webhook host for the V8 JS runtime, which needs no WASM component.
    #[must_use]
    pub fn new_native_js(
        config: WebhookEndpointConfig,
        v8_executor: crate::v8_executor::V8Executor,
    ) -> Self {
        assert!(config.js_config.is_some(), "native webhooks must be JS");
        Self {
            config,
            runnable_component: None,
            js_runtime: WebhookJsRuntime::V8,
            v8_executor,
        }
    }

    #[must_use]
    pub fn with_js_runtime(mut self, js_runtime: WebhookJsRuntime) -> Self {
        self.js_runtime = js_runtime;
        self
    }

    #[must_use]
    pub fn with_v8_executor(mut self, v8_executor: crate::v8_executor::V8Executor) -> Self {
        self.v8_executor = v8_executor;
        self
    }

    /// Imports of a WASM webhook, JS webhooks list the imports of their code instead.
    #[must_use]
    pub fn imports(&self) -> &[FunctionMetadata] {
        match (&self.config.js_config, &self.runnable_component) {
            (None, Some(runnable_component)) => {
                runnable_component.wasm_component.imported_functions()
            }
            _ => &[],
        }
    }

    /// WIT of a WASM webhook, JS webhooks have none of their own.
    #[must_use]
    pub fn wit(&self) -> String {
        match (&self.config.js_config, &self.runnable_component) {
            (None, Some(runnable_component)) => runnable_component.wasm_component.wit(),
            _ => String::new(),
        }
    }

    #[instrument(skip_all, fields(component_id = %self.config.component_id), err)]
    pub fn link(
        self,
        engine: &Engine,
        fn_registry: &dyn FunctionRegistry,
    ) -> Result<WebhookEndpointInstanceLinked, WasmFileError> {
        // Resolve JS imports against the function registry before linking and
        // serialize the result once — the runtime reads it from an env var, so
        // there's no point doing the work per request. The webhook runtime
        // currently consumes pairs as `[js_name, wit_name]` tuples, so we
        // flatten `NamedFnImport` to that shape at the boundary.
        let resolved_imports = if let Some(js_config) = &self.config.js_config {
            crate::js_imports::resolve_js_imports(
                js_config.files.values().map(String::as_str),
                fn_registry,
                crate::js_imports::WEBHOOK_BUILTIN_MODULES,
            )
            .map_err(|e| crate::WasmFileError::linking_error("JS import resolution", e))?
        } else {
            std::collections::HashMap::new()
        };
        let resolved_imports_json = if resolved_imports.is_empty() {
            None
        } else {
            let tupled: std::collections::HashMap<&IfcFqnName, Vec<(&str, &str)>> =
                resolved_imports
                    .iter()
                    .map(|(ifc_fqn, funcs)| {
                        (
                            ifc_fqn,
                            funcs
                                .iter()
                                .map(|f| (f.js_name.as_str(), f.wit_name.as_str()))
                                .collect(),
                        )
                    })
                    .collect();
            let json =
                serde_json::to_string(&tupled).expect("resolved imports must be serializable");
            Some(Arc::from(json))
        };
        let native_v8_imports = match &self.config.js_config {
            Some(js_config) if self.js_runtime == WebhookJsRuntime::V8 => Some(Arc::new(
                NativeV8Imports::new(&js_config.files, resolved_imports)
                    .map_err(|e| crate::WasmFileError::linking_error("JS dispatch policy", e))?,
            )),
            _ => None,
        };

        let Some(runnable_component) = &self.runnable_component else {
            return Ok(WebhookEndpointInstanceLinked {
                config: Arc::new(self.config),
                proxy_pre: None,
                resolved_imports_json,
                native_v8_imports,
                js_runtime: self.js_runtime,
                v8_executor: self.v8_executor,
            });
        };
        let mut linker = Linker::new(engine);
        // Link wasi
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)
            .map_err(|err| WasmFileError::linking_error("cannot link `wasmtime_wasi`", err))?;
        // Link wasi-http
        wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker)
            .map_err(|err| WasmFileError::linking_error("cannot link `wasmtime_wasi_http`", err))?;
        wasmtime_wasi::p3::add_to_linker(&mut linker)
            .map_err(|err| WasmFileError::linking_error("cannot link `wasmtime_wasi` p3", err))?;
        wasmtime_wasi_http::p3::add_to_linker(&mut linker).map_err(|err| {
            WasmFileError::linking_error("cannot link `wasmtime_wasi_http` p3", err)
        })?;
        // Link log and types
        WebhookEndpointCtx::add_to_linker(&mut linker)?;

        // Mock imported functions
        for import in fn_registry
            .all_exports()
            .iter()
            .filter(|import| {
                // Skip already linked functions to avoid unexpected behavior and security issues.
                !import.ifc_fqn.is_namespace_obelisk() && !import.ifc_fqn.is_namespace_wasi()
            })
            .filter(|import| {
                // Keep only no-ext and -schedule interfaces
                !import.ifc_fqn.is_extension()
                    || import
                        .ifc_fqn
                        .package_strip_obelisk_schedule_suffix()
                        .is_some()
            })
        {
            trace!(
                ifc_fqn = %import.ifc_fqn,
                "Adding imported interface to the linker",
            );
            match linker.instance(import.ifc_fqn.deref()) {
                Ok(mut linker_instance) => {
                    for function_name in import.fns.keys() {
                        let ffqn = FunctionFqn {
                            ifc_fqn: import.ifc_fqn.clone(),
                            function_name: function_name.clone(),
                        };
                        trace!("Adding mock for imported function {ffqn} to the linker");
                        let res = linker_instance.func_new_async(function_name.deref(), {
                            let ffqn = ffqn.clone();
                            move |mut store_ctx: wasmtime::StoreContextMut<
                                '_,
                                WebhookEndpointCtx,
                            >,
                                  _component_func: ComponentFunc,
                                  params: &[Val],
                                  results: &mut [Val]| {
                                let ffqn = ffqn.clone();
                                let wasm_backtrace = if self.config.backtrace_persist {
                                    let wasm_backtrace =
                                        wasmtime::WasmBacktrace::capture(&store_ctx);
                                    concepts::storage::WasmBacktrace::maybe_from(&wasm_backtrace)
                                } else {
                                    None
                                };

                                Box::new(async move {
                                    Ok(store_ctx
                                        .data_mut()
                                        .call_imported_fn(ffqn, params, results, wasm_backtrace)
                                        .await?)
                                })
                            }
                        });
                        if let Err(err) = res {
                            return Err(WasmFileError::linking_error(
                                format!("cannot add mock for imported function {ffqn}"),
                                err,
                            ));
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        "Skipping interface {ifc_fqn} - {err:?}",
                        ifc_fqn = import.ifc_fqn
                    );
                }
            }
        }

        // Pre-instantiate to catch missing imports
        let proxy_pre = linker
            .instantiate_pre(&runnable_component.wasmtime_component)
            .map_err(|err: wasmtime::Error| {
                WasmFileError::linking_error("linking error while creating instantiate_pre", err)
            })?;
        let proxy_pre = if let Ok(pre) = ServicePreP3::new(proxy_pre.clone()) {
            WebhookProxyPre::P3(pre)
        } else {
            WebhookProxyPre::P2(ProxyPreP2::new(proxy_pre).map_err(|err: wasmtime::Error| {
                WasmFileError::linking_error(
                    "component does not export a WASIp2 or WASIp3 HTTP handler",
                    err,
                )
            })?)
        };
        let proxy_pre = Some(Arc::new(proxy_pre));

        Ok(WebhookEndpointInstanceLinked {
            config: Arc::new(self.config),
            proxy_pre,
            resolved_imports_json,
            native_v8_imports,
            js_runtime: self.js_runtime,
            v8_executor: self.v8_executor,
        })
    }
}

#[derive(Clone, derive_more::Debug)]
pub struct WebhookEndpointInstanceLinked {
    /// `None` for native JS webhooks.
    #[debug(skip)]
    proxy_pre: Option<Arc<WebhookProxyPre<WebhookEndpointCtx>>>,
    config: Arc<WebhookEndpointConfig>,
    /// Set on JS webhooks; serialized `HashMap<String, Vec<(String, String)>>` passed
    /// to the runtime via the `__OBELISK_RESOLVED_IMPORTS__` env var.
    resolved_imports_json: Option<Arc<str>>,
    /// Set on V8 JS webhooks.
    #[debug(skip)]
    native_v8_imports: Option<Arc<NativeV8Imports>>,
    js_runtime: WebhookJsRuntime,
    #[debug(skip)]
    v8_executor: crate::v8_executor::V8Executor,
}
impl WebhookEndpointInstanceLinked {
    #[must_use]
    pub fn build(
        &self,
        log_forwarder_sender: &mpsc::Sender<LogInfoAppendRow>,
    ) -> WebhookEndpointInstance {
        let stdout = StdOutputConfigWithSender::new(
            self.config.forward_stdout,
            log_forwarder_sender,
            LogStreamType::StdOut,
        );
        let stderr = StdOutputConfigWithSender::new(
            self.config.forward_stderr,
            log_forwarder_sender,
            LogStreamType::StdErr,
        );
        WebhookEndpointInstance {
            proxy_pre: self.proxy_pre.clone(),
            stdout,
            stderr,
            logs_storage_config: self.config.logs_store_min_level.map(|min_level| {
                LogStrageConfig {
                    min_level,
                    log_sender: log_forwarder_sender.clone(),
                }
            }),
            config: self.config.clone(),
            js_runtime: self.js_runtime,
            v8_executor: self.v8_executor.clone(),
        }
    }
}

#[derive(Clone, derive_more::Debug)]
pub struct WebhookEndpointInstance {
    #[debug(skip)]
    proxy_pre: Option<Arc<WebhookProxyPre<WebhookEndpointCtx>>>,
    config: Arc<WebhookEndpointConfig>,
    #[debug(skip)]
    stdout: Option<StdOutputConfigWithSender>,
    #[debug(skip)]
    stderr: Option<StdOutputConfigWithSender>,
    logs_storage_config: Option<LogStrageConfig>,
    js_runtime: WebhookJsRuntime,
    #[debug(skip)]
    v8_executor: crate::v8_executor::V8Executor,
}

pub struct MethodAwareRouter<T> {
    method_map: hashbrown::HashMap<Method, Router<T>>,
    fallback: Router<T>, // Routes that do not specify a method. Will be queried only if no match is found in `method_map`.
}

// Clone only because of potentially registering 2 paths via `route-recognizer`
impl<T: Clone> MethodAwareRouter<T> {
    pub fn add(&mut self, method: Option<Method>, route: &str, dest: T) {
        let route = if route.is_empty() { "/*" } else { route };

        let mut add = |method, route, dest| {
            if let Some(method) = method {
                self.method_map.entry(method).or_default().add(route, dest);
            } else {
                self.fallback.add(route, dest);
            }
        };

        let prefix_with_slash;
        if let Some(prefix) = route.strip_suffix("/*") {
            // Add {prefix}/ because the library would not match it otherwise.
            prefix_with_slash = format!("{prefix}/");
            add(method.clone(), &prefix_with_slash, dest.clone());
        }
        add(method, route, dest);
    }
}

impl<T> MethodAwareRouter<T> {
    fn find(&self, method: &Method, path: &Uri) -> Option<Match<&T>> {
        let path = path.path();
        self.method_map
            .get(method)
            .and_then(|router| router.recognize(path).ok())
            .or_else(|| self.fallback.recognize(path).ok())
    }
}

impl<T> Default for MethodAwareRouter<T> {
    fn default() -> Self {
        Self {
            method_map: hashbrown::HashMap::default(),
            fallback: Router::default(),
        }
    }
}

/// Swappable per-server state for hot-redeploy.
pub struct WebhookServerState {
    pub deployment_id: DeploymentId,
    pub policy_event_id: SystemEventId,
    pub router: Arc<MethodAwareRouter<WebhookEndpointInstanceLinked>>,
    pub fn_registry: Arc<dyn FunctionRegistry>,
    pub max_persisted_value_size_bytes: u64,
    pub request_timeout: Duration,
    pub max_stream_duration: Duration,
    pub persist_on_outbound_http: bool,
}

#[expect(clippy::too_many_arguments)]
pub async fn server(
    http_server: String,
    listener: TcpListener,
    engine: Arc<Engine>,
    wh_server_state_watcher_parent: WebhookStateWatcher,
    log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
    db_pool: Arc<dyn DbPool>,
    clock_fn: Box<dyn ClockFn>,
    sleep: Arc<dyn Sleep>,
    webhooks_wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
    mut server_termination_watcher: watch::Receiver<()>,
    http_activity: utils::http_activity::HttpActivity,
    server_auth: Option<Arc<dyn WebhookRequestAuth>>,
    public_origin: Option<Arc<PublicOrigin>>,
    webhook_tasks: TaskTracker,
) -> Result<(), WebhookServerError> {
    // Owner of the locks of this server's webhook executions.
    let executor_id = ExecutorId::generate();
    loop {
        let (stream, _) = select! {
            biased;
            _ = server_termination_watcher.changed() => return Ok(()),
            accepted = listener.accept() => accepted.map_err(WebhookServerError::SocketError)?,
        };
        let stream_id = format!("{stream:?}");
        let stream = TokioIo::new(stream);

        // Each connection must not affect other connections.
        let mut wh_server_state_watcher = wh_server_state_watcher_parent.clone();
        // Snapshot state before spawning, marking the latest value as seen.
        let state = wh_server_state_watcher.borrow_and_update().clone();
        let deployment_id = state.deployment_id;
        debug!(%deployment_id, %stream_id, "Initializing connection");
        // Spawn a tokio task for each TCP connection.
        utils::spawn::spawn_named(
            &format!("webhook_connection {http_server}"),
            {
                let engine = engine.clone();
                let clock_fn = clock_fn.clone_box();
                let sleep = sleep.clone();
                let db_pool = db_pool.clone();
                let http_server = http_server.clone();
                let connection_span = info_span!("connection", %http_server);
                let webhooks_wasm_cell = webhooks_wasm_cell.clone();
                let server_termination_watcher = server_termination_watcher.clone();
                let mut connection_termination_watcher = server_termination_watcher.clone();
                let log_forwarder_sender = log_forwarder_sender.clone();
                let http_activity = http_activity.clone();
                let server_auth = server_auth.clone();
                let public_origin = public_origin.clone();
                let webhook_tasks = webhook_tasks.clone();
                async move {
                    let (connection_drop_sender, connection_drop_watcher) = watch::channel(());
                    let deployment_id = state.deployment_id;
                    let builder = auto::Builder::new(TokioExecutor::new());
                    let conn = builder
                        .serve_connection(
                            stream,
                            hyper::service::service_fn({
                                move |req| {
                                    let guard = http_activity.begin();
                                    let execution_id = ExecutionId::generate().get_top_level();
                                    trace!(%execution_id, %deployment_id, method = %req.method(), uri = %req.uri(), "Processing request");
                                    let handler = RequestHandler {
                                        deployment_id: state.deployment_id,
                                        policy_event_id: state.policy_event_id,
                                        max_persisted_value_size_bytes: state.max_persisted_value_size_bytes,
                                        engine: engine.clone(),
                                        clock_fn: clock_fn.clone_box(),
                                        sleep: sleep.clone(),
                                        db_pool: db_pool.clone(),
                                        fn_registry: state.fn_registry.clone(),
                                        execution_id,
                                        router: state.router.clone(),
                                        connection_drop_watcher: connection_drop_watcher.clone(),
                                        server_termination_watcher: server_termination_watcher.clone(),
                                        log_forwarder_sender: log_forwarder_sender.clone(),
                                        request_timeout: state.request_timeout,
                                        max_stream_duration: state.max_stream_duration,
                                        persist_on_outbound_http: state.persist_on_outbound_http,
                                        server_auth: server_auth.clone(),
                                        public_origin: public_origin.clone(),
                                        webhook_tasks: webhook_tasks.clone(),
                                        executor_id,
                                    };
                                    let cell = webhooks_wasm_cell.clone();
                                    async move {
                                        handler.handle_request(req, cell).await.map(|response| response.map(|body| {
                                            UnsyncBoxBody::new(utils::http_activity::TrackedBody::new(body, guard))
                                        }))
                                    }
                                }.instrument(info_span!(parent: &connection_span, "request", %deployment_id))
                            })
                        );
                    let mut conn = std::pin::pin!(conn);
                    let res = loop {
                        select! {
                            result = conn.as_mut() => {
                                break result;
                            }
                            changed = wh_server_state_watcher.changed() => {
                                conn.as_mut().graceful_shutdown();
                                if changed.is_ok() {
                                    let new_deployment_id = wh_server_state_watcher.borrow().deployment_id;
                                    debug!(%http_server, "Switching to {new_deployment_id}, gracefully shutting down connection");
                                } else {
                                    debug!(%http_server, "Deployment watcher dropped, gracefully shutting down connection");
                                    break conn.as_mut().await;
                                }
                            }
                            _ = connection_termination_watcher.changed() => {
                                debug!(%http_server, "Server shutdown requested, closing connection");
                                break Ok(());
                            }
                        }
                    };
                    if let Err(err) = res {
                        info!(%http_server, "Error serving connection: {err:?}");
                        drop(connection_drop_sender);
                    }
                }
            }.instrument(debug_span!("tcp stream", %deployment_id, %stream_id))
        );
    }
}

pub const OIDC_CLAIMS_HEADER: &str = "obelisk-oidc-claims";

#[async_trait::async_trait]
pub trait WebhookRequestAuth: Debug + Send + Sync {
    /// Accepts the request, returning the `obelisk-oidc-claims` value when an OIDC token
    /// verified, or rejects it with 401 or 403.
    async fn authenticate(
        &self,
        headers: &hyper::HeaderMap,
    ) -> Result<Option<hyper::header::HeaderValue>, StatusCode>;
}

#[derive(Debug, Clone)]
pub struct WebhookEndpointConfig {
    pub component_id: ComponentId,
    pub forward_stdout: Option<StdOutputConfig>,
    pub forward_stderr: Option<StdOutputConfig>,
    pub env_vars: Arc<[EnvVar]>,
    pub exposed_secrets: Arc<[String]>,
    pub fuel: Option<u64>,
    pub backtrace_persist: bool,
    pub subscription_interruption: Option<Duration>,
    pub logs_store_min_level: Option<LogLevel>,
    pub allowed_hosts: Arc<[crate::http_request_policy::AllowedHostConfig]>,
    pub global_http_config: crate::http_request_policy::GlobalHttpConfig,
    /// Resolves the endpoint's declared secret names to values at request-time
    /// policy-build (scoped `RestrictedSecretRegistry` in production).
    pub secrets: Arc<dyn worker_common::SecretResolver>,
    pub js_config: Option<WebhookEndpointJsConfig>,
    /// The TOML config section type for error messages
    pub config_section_hint: crate::http_hooks::ConfigSectionHint,
    /// Total linear memory one instance may hold, from the cell's `memory`.
    pub memory: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct WebhookEndpointJsConfig {
    pub entry_path: String,
    pub files: std::collections::BTreeMap<String, String>,
}

pub(super) struct WebhookEndpointCtx {
    memory_limiter: crate::store_limits::StoreMemoryLimiter,
    component_id: ComponentId,
    deployment_id: DeploymentId,
    max_persisted_value_size_bytes: u64,
    clock_fn: Box<dyn ClockFn>,
    sleep: Arc<dyn Sleep>,
    db_pool: Arc<dyn DbPool>,
    fn_registry: Arc<dyn FunctionRegistry>,
    table: ResourceTable,
    wasi_ctx: WasiCtx,
    http_ctx: WasiHttpCtx,
    pub(super) execution_id: ExecutionIdTopLevel,
    next_join_set_idx: u64,
    // Latest version after this context's own appends; `None` until it writes.
    version: Option<Version>,
    execution_row: Arc<WebhookExecutionRow>,
    component_logger: ComponentLogger,
    subscription_interruption: Option<Duration>,
    pub(super) connection_drop_watcher: watch::Receiver<()>,
    pub(super) server_termination_watcher: watch::Receiver<()>,
    pub(super) http_hooks: HttpHooks,
    // Execution id of the last `call-json`, for `last-direct-call-id`.
    pub(super) last_direct_call_id: Option<ExecutionIdDerived>,
    pub(super) backtrace_persist: bool,
}

pub(super) struct IncomingRequest {
    received_at: jiff::Timestamp,
    method: String,
    uri: String,
}

/// Absolute URL of an incoming request, falling back to the `Host` header for the authority.
fn absolute_request_url(uri: &Uri, headers: &hyper::HeaderMap) -> String {
    if uri.scheme().is_some() {
        uri.to_string()
    } else if let Some(authority) = uri.authority().map(ToString::to_string).or_else(|| {
        headers
            .get(hyper::header::HOST)?
            .to_str()
            .ok()
            .map(str::to_owned)
    }) {
        format!("http://{authority}{uri}")
    } else {
        uri.to_string()
    }
}

/// Creates the webhook execution row at most once, shared with outbound HTTP hooks.
pub(crate) struct WebhookExecutionRow {
    db_pool: Arc<dyn DbPool>,
    create_request: CreateRequest,
    // The row is created locked until the request's deadline. If the server dies before `close`,
    // the expired timers watcher finishes the execution as timed out.
    lock: Locked,
    created: tokio::sync::OnceCell<Version>,
    // V8 hooks run on a per-isolate runtime that is dropped with the isolate, cancelling the insert.
    runtime: tokio::runtime::Handle,
}

impl WebhookExecutionRow {
    async fn get_or_create(&self) -> Result<Version, DbErrorWrite> {
        self.created
            .get_or_try_init(|| async {
                let conn = self.db_pool.connection().await?;
                conn.create_locked(self.create_request.clone(), self.lock.clone())
                    .await
            })
            .await
            .cloned()
    }

    /// Start a best-effort creation without delaying the outbound request; `close` awaits it.
    pub(crate) fn request_creation(self: Arc<Self>) {
        if !self.created.initialized() {
            self.runtime.clone().spawn(async move {
                if let Err(err) = self.get_or_create().await {
                    debug!(
                        "Cannot persist outbound HTTP traces: failed to create execution row: {err:?}"
                    );
                }
            });
        }
    }

    /// Await the creation started by `request_creation`, retrying it if it failed.
    async fn await_requested_creation(&self) -> Option<Version> {
        self.get_or_create()
            .await
            .inspect_err(|err| {
                debug!(
                    "Cannot persist outbound HTTP traces: failed to create execution row: {err:?}"
                );
            })
            .ok()
    }
}

impl HostJoinSet for WebhookEndpointCtx {
    fn id(&mut self, _resource: wasmtime::component::Resource<JoinSetId>) -> String {
        unreachable!("webhook endpoint instances cannot obtain `join-set-id` resource")
    }

    fn last_id(
        &mut self,
        _self_: wasmtime::component::Resource<JoinSetId>,
    ) -> Option<types::obelisk::types::execution::ResponseId> {
        unreachable!("webhook endpoint instances cannot obtain `join-set-id` resource")
    }

    fn drop(
        &mut self,
        _resource: wasmtime::component::Resource<JoinSetId>,
    ) -> wasmtime::Result<()> {
        unreachable!("webhook endpoint instances cannot obtain `join-set-id` resource")
    }
}

impl ExecutionHost for WebhookEndpointCtx {
    fn convert_schedule_json_error(
        &mut self,
        err: ScheduleJsonErrorTrappable,
    ) -> wasmtime::Result<types::obelisk::types::execution::ScheduleJsonError> {
        match err {
            ScheduleJsonErrorTrappable::Normal(err) => Ok(err),
            ScheduleJsonErrorTrappable::Trap(err) => Err(err),
        }
    }
}

impl FunctionHost for WebhookEndpointCtx {}

fn wit_backtrace_to_storage(
    bt: types::obelisk::types::backtrace::WasmBacktrace,
) -> concepts::storage::WasmBacktrace {
    concepts::storage::WasmBacktrace {
        frames: bt
            .frames
            .into_iter()
            .map(|f| concepts::storage::FrameInfo {
                module: f.module,
                func_name: f.func_name,
                symbols: f
                    .symbols
                    .into_iter()
                    .map(|s| concepts::storage::FrameSymbol {
                        func_name: s.func_name,
                        file: s.file,
                        line: s.line,
                        col: s.col,
                    })
                    .collect(),
            })
            .collect(),
    }
}

impl WebhookSupportHost for WebhookEndpointCtx {
    fn execution_id_generate(
        &mut self,
    ) -> impl Future<Output = wasmtime::Result<types::obelisk::webhook::webhook_support::ExecutionId>>
    {
        let execution_id = ExecutionId::generate();
        std::future::ready(Ok(types::obelisk::webhook::webhook_support::ExecutionId {
            id: execution_id.to_string(),
        }))
    }

    fn execution_id_current(
        &mut self,
    ) -> impl Future<Output = wasmtime::Result<types::obelisk::webhook::webhook_support::ExecutionId>>
    {
        std::future::ready(Ok(types::obelisk::webhook::webhook_support::ExecutionId {
            id: self.execution_id.to_string(),
        }))
    }

    fn convert_get_status_error(
        &mut self,
        err: GetStatusErrorTrappable,
    ) -> wasmtime::Result<types::obelisk::webhook::webhook_support::GetStatusError> {
        match err {
            GetStatusErrorTrappable::Normal(err) => Ok(err),
            GetStatusErrorTrappable::Trap(err) => Err(err),
        }
    }

    fn convert_get_error(
        &mut self,
        err: GetErrorTrappable,
    ) -> wasmtime::Result<types::obelisk::webhook::webhook_support::GetError> {
        match err {
            GetErrorTrappable::Normal(err) => Ok(err),
            GetErrorTrappable::Trap(err) => Err(err),
        }
    }

    fn convert_try_get_error(
        &mut self,
        err: TryGetErrorTrappable,
    ) -> wasmtime::Result<types::obelisk::webhook::webhook_support::TryGetError> {
        match err {
            TryGetErrorTrappable::Normal(err) => Ok(err),
            TryGetErrorTrappable::Trap(err) => Err(err),
        }
    }

    async fn get_status(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<types::obelisk::webhook::webhook_support::ExecutionStatus, GetStatusErrorTrappable>
    {
        use types::obelisk::webhook::webhook_support::ExecutionStatus;

        let pending_state = self.get_status_pending_state(&execution_id).await?;
        let status = match pending_state {
            PendingState::PendingAt(state) => {
                ExecutionStatus::PendingAt(datetime_from_scheduled_at(&state.scheduled_at))
            }
            PendingState::Locked(_) => ExecutionStatus::Locked,
            PendingState::BlockedByJoinSet(_) => ExecutionStatus::BlockedByJoinSet,
            PendingState::Cancelling(_) => ExecutionStatus::Cancelling,
            PendingState::Paused(_) => ExecutionStatus::Paused,
            PendingState::Finished(finished) => {
                ExecutionStatus::Finished(finished_status_to_wit(&finished.result_kind))
            }
        };

        Ok(status)
    }

    /// Failure kind of a finished child execution (additive to the err value).
    /// Blocks until finished, like `get`; errors the same way for unknown ids.
    async fn get_execution_failure_kind(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<Option<types::obelisk::types::execution::ExecutionFailureKind>, GetErrorTrappable>
    {
        use types::obelisk::webhook::webhook_support::GetError;

        let parsed_execution_id: concepts::ExecutionId =
            match concepts::ExecutionId::from_str(&execution_id.id) {
                Ok(id) => id,
                Err(err) => {
                    let msg =
                        format!("get-execution-failure-kind: cannot parse execution ID: {err}");
                    self.error(msg.clone()).await;
                    return Err(GetError::ExecutionIdParsingError(msg).into());
                }
            };

        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };

        let subscription_interruption = self.subscription_interruption;
        let sleep = self.sleep.clone();
        let connection_drop_watcher = self.connection_drop_watcher.clone();
        let server_termination_watcher = self.server_termination_watcher.clone();

        let result = Self::wait_for_finished_result(
            subscription_interruption,
            &sleep,
            db_connection.as_ref(),
            &parsed_execution_id,
            &connection_drop_watcher,
            &server_termination_watcher,
        )
        .await;

        match result {
            Ok(SupportedFunctionReturnValue::ExecutionFailure(failure)) => {
                Ok(Some(execution_failure_kind_to_wit(failure.kind)))
            }
            Ok(_) => Ok(None),
            Err(err) => Err(wasmtime::Error::msg(format!("execution error: {err:?}")).into()),
        }
    }

    /// The execution ID of the last `call-json`, or `none`.
    fn last_direct_call_id(
        &mut self,
    ) -> impl Future<
        Output = wasmtime::Result<Option<types::obelisk::webhook::webhook_support::ExecutionId>>,
    > {
        std::future::ready(Ok(self.last_direct_call_id.as_ref().map(|id| {
            types::obelisk::webhook::webhook_support::ExecutionId { id: id.to_string() }
        })))
    }

    async fn get(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<Result<Option<String>, Option<String>>, GetErrorTrappable> {
        self.get_inner(execution_id).await
    }

    async fn try_get(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<Result<Option<String>, Option<String>>, TryGetErrorTrappable> {
        self.try_get_inner(execution_id).await
    }
}

impl types::obelisk::webhook::webhook_dynamic_support::Host for WebhookEndpointCtx {
    async fn schedule_json(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_dynamic_support::ExecutionId,
        schedule_at: types::obelisk::webhook::webhook_dynamic_support::ScheduleAt,
        function: types::obelisk::webhook::webhook_dynamic_support::Function,
        params: String,
    ) -> Result<(), ScheduleJsonErrorTrappable> {
        self.schedule_json_inner(execution_id, schedule_at, function, params, None)
            .await
    }

    async fn call_json(
        &mut self,
        function: types::obelisk::webhook::webhook_dynamic_support::Function,
        params: String,
    ) -> Result<Result<Option<String>, Option<String>>, ScheduleJsonErrorTrappable> {
        self.call_json_inner(function, params, None).await
    }
}

impl types::obelisk::webhook::webhook_dynamic_support_backtrace::Host for WebhookEndpointCtx {
    async fn schedule_json(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_dynamic_support_backtrace::ExecutionId,
        schedule_at: types::obelisk::webhook::webhook_dynamic_support_backtrace::ScheduleAt,
        function: types::obelisk::webhook::webhook_dynamic_support_backtrace::Function,
        params: String,
        backtrace: Option<types::obelisk::types::backtrace::WasmBacktrace>,
    ) -> Result<(), ScheduleJsonErrorTrappable> {
        let backtrace = if self.backtrace_persist {
            backtrace.map(wit_backtrace_to_storage)
        } else {
            None
        };
        self.schedule_json_inner(execution_id, schedule_at, function, params, backtrace)
            .await
    }

    async fn call_json(
        &mut self,
        function: types::obelisk::webhook::webhook_dynamic_support_backtrace::Function,
        params: String,
        backtrace: Option<types::obelisk::types::backtrace::WasmBacktrace>,
    ) -> Result<Result<Option<String>, Option<String>>, ScheduleJsonErrorTrappable> {
        let backtrace = if self.backtrace_persist {
            backtrace.map(wit_backtrace_to_storage)
        } else {
            None
        };
        self.call_json_inner(function, params, backtrace).await
    }
}

impl WebhookEndpointCtx {
    /// A webhook reveals its writes, e.g. a scheduled child's ID, in a streamed body or an
    /// outgoing request: they must be durable first. Every write records this execution.
    // `&mut`: the context is not `Sync`, so a shared reference would make the future `!Send`.
    async fn wait_writes_durable(&mut self) {
        self.db_pool
            .wait_durable(&[ExecutionId::TopLevel(self.execution_id)])
            .await;
    }

    pub(super) async fn schedule_json_inner(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_dynamic_support::ExecutionId,
        schedule_at: types::obelisk::webhook::webhook_dynamic_support::ScheduleAt,
        function: types::obelisk::webhook::webhook_dynamic_support::Function,
        params: String,
        wasm_backtrace: Option<concepts::storage::WasmBacktrace>,
    ) -> Result<(), ScheduleJsonErrorTrappable> {
        use types::obelisk::types::execution::ScheduleJsonError;

        // Parse the execution ID
        let execution_id = match concepts::ExecutionId::from_str(&execution_id.id) {
            Ok(id) => id,
            Err(err) => {
                let msg = format!("schedule-json: invalid execution ID: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::FfqnParsingError(msg).into());
            }
        };

        // Parse the function FFQN
        let ffqn =
            match FunctionFqn::try_from_tuple(&function.interface_name, &function.function_name) {
                Ok(ffqn) => ffqn,
                Err(err) => {
                    let msg = format!("schedule-json: invalid function name: {err}");
                    self.error(msg.clone()).await;
                    return Err(ScheduleJsonError::FfqnParsingError(msg).into());
                }
            };

        // Look up function in registry
        let Some((fn_metadata, component_id)) = self.fn_registry.get_by_exported_function(&ffqn)
        else {
            self.error("schedule-json: function not found".to_string())
                .await;
            return Err(ScheduleJsonError::FunctionNotFound.into());
        };

        // Parse params JSON array
        let params_json: Vec<serde_json::Value> = match serde_json::from_str(&params) {
            Ok(serde_json::Value::Array(arr)) => arr,
            Ok(_) => {
                let msg = "schedule-json: params must be a JSON array".to_string();
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
            Err(err) => {
                let msg = format!("schedule-json: cannot parse params as JSON: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
        };

        // Type check and convert params
        let params = match Params::from_json_values(
            Arc::from(params_json),
            fn_metadata
                .parameter_types
                .iter()
                .map(|param_type| &param_type.type_wrapper),
        ) {
            Ok(params) => params,
            Err(err) => {
                let msg = format!("schedule-json: params type checking failed: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
        };
        if let Err(exceeded) =
            concepts::persisted_value::EncodedSizeLimit::new(self.max_persisted_value_size_bytes)
                .expect("persisted value limit must be positive")
                .validate(&params)
        {
            concepts::persisted_value::report_rejection(
                Some(&ExecutionId::TopLevel(self.execution_id)),
                Some(&ffqn),
                concepts::persisted_value::PersistedValueClass::Params,
                concepts::persisted_value::PersistedValueOrigin::Webhook,
                exceeded,
            );
            return Err(ScheduleJsonError::ValueTooLarge(exceeded.limit).into());
        }

        // Convert schedule_at
        let history_event_schedule_at = schedule_at_from_webhook(schedule_at);
        let created_at = self.clock_fn.now();
        let schedule_at = match history_event_schedule_at.as_date_time(created_at) {
            Ok(dt) => dt,
            Err(err) => {
                let msg = format!("schedule-json: invalid schedule-at: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
        };

        // Create execution in database
        let version = match self.get_version_or_create().await {
            Ok(v) => v,
            Err(err) => {
                return Err(wasmtime::Error::msg(format!("database error: {err:?}")).into());
            }
        };

        let event = HistoryEvent::Schedule {
            execution_id: execution_id.clone(),
            schedule_at: history_event_schedule_at,
            params_hash: Some(concepts::persisted_value::compact_json_sha256(&params)),
            result: Ok(()),
        };
        let append_req = AppendRequest {
            event: ExecutionRequest::HistoryEvent { event },
            created_at,
        };
        let create_req = CreateRequest {
            created_at,
            execution_id: execution_id.clone(),
            ffqn,
            params,
            parent: None,
            metadata: ExecutionMetadata::from_linked_span(&self.component_logger.span),
            scheduled_at: schedule_at,
            component_id: component_id.clone(),
            deployment_id: self.deployment_id,
            scheduled_by: Some(ExecutionId::TopLevel(self.execution_id)),
            paused: false,
            max_persisted_value_size_bytes: self.max_persisted_value_size_bytes,
        };

        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };

        let backtrace_infos: Vec<BacktraceInfo> = wasm_backtrace
            .map(|wasm_backtrace| BacktraceInfo {
                execution_id: ExecutionId::TopLevel(self.execution_id),
                component_id: self.component_id.clone(),
                version_min_including: version.clone(),
                version_max_excluding: Version(version.0 + 1),
                wasm_backtrace,
            })
            .into_iter()
            .collect();

        match db_connection
            .append_schedule(
                ExecutionId::TopLevel(self.execution_id),
                version.clone(),
                append_req,
                create_req,
                backtrace_infos,
            )
            .await
        {
            Ok((new_version, result)) => {
                self.version = Some(new_version);
                self.wait_writes_durable().await;
                result.map_err(|err| ScheduleJsonError::TypeCheckError(err.to_string()).into())
            }
            Err(err) => Err(wasmtime::Error::msg(format!("database write error: {err:?}")).into()),
        }
    }

    pub(super) async fn call_json_inner(
        &mut self,
        function: types::obelisk::webhook::webhook_dynamic_support::Function,
        params: String,
        wasm_backtrace: Option<concepts::storage::WasmBacktrace>,
    ) -> Result<Result<Option<String>, Option<String>>, ScheduleJsonErrorTrappable> {
        use types::obelisk::types::execution::ScheduleJsonError;

        // Parse the function FFQN
        let ffqn =
            match FunctionFqn::try_from_tuple(&function.interface_name, &function.function_name) {
                Ok(ffqn) => ffqn,
                Err(err) => {
                    let msg = format!("call-json: invalid function name: {err}");
                    self.error(msg.clone()).await;
                    return Err(ScheduleJsonError::FfqnParsingError(msg).into());
                }
            };

        // Look up function in registry
        let Some((fn_metadata, component_id)) = self.fn_registry.get_by_exported_function(&ffqn)
        else {
            self.error("call-json: function not found".to_string())
                .await;
            return Err(ScheduleJsonError::FunctionNotFound.into());
        };
        let ret_type = self
            .fn_registry
            .get_ret_type(&ffqn)
            .expect("exported webhook-call target must have a supported return type");

        // Parse params JSON array
        let params_json: Vec<serde_json::Value> = match serde_json::from_str(&params) {
            Ok(serde_json::Value::Array(arr)) => arr,
            Ok(_) => {
                let msg = "call-json: params must be a JSON array".to_string();
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
            Err(err) => {
                let msg = format!("call-json: cannot parse params as JSON: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
        };

        // Type check and convert params
        let params = match Params::from_json_values(
            Arc::from(params_json),
            fn_metadata
                .parameter_types
                .iter()
                .map(|param_type| &param_type.type_wrapper),
        ) {
            Ok(params) => params,
            Err(err) => {
                let msg = format!("call-json: params type checking failed: {err}");
                self.error(msg.clone()).await;
                return Err(ScheduleJsonError::TypeCheckError(msg).into());
            }
        };

        // Get or create version
        let version = match self.get_version_or_create().await {
            Ok(v) => v,
            Err(err) => {
                return Err(wasmtime::Error::msg(format!("database error: {err:?}")).into());
            }
        };

        // Create a OneOff join set and child execution ID
        let (join_set_id, child_execution_id) = self.create_oneoff_join_set();
        self.last_direct_call_id = Some(child_execution_id.clone());

        let created_at = self.clock_fn.now();

        // 1. Create join set
        let req_join_set_created = AppendRequest {
            created_at,
            event: ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetCreate {
                    join_set_id: join_set_id.clone(),
                },
            },
        };

        // 2. Create child execution request
        let req_child_exec = AppendRequest {
            created_at,
            event: ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetRequest {
                    join_set_id: join_set_id.clone(),
                    request: JoinSetRequest::ChildExecutionRequest {
                        child_execution_id: child_execution_id.clone(),
                        target_ffqn: ffqn.clone(),
                        params: concepts::storage::PersistedParams::Inline(params.clone()),
                        params_hash: Some(concepts::persisted_value::compact_json_sha256(&params)),
                        result: Ok(()),
                    },
                },
            },
        };

        // Create the child execution
        let req_create_child = CreateRequest {
            created_at,
            execution_id: ExecutionId::Derived(child_execution_id.clone()),
            ffqn: ffqn.clone(),
            params,
            parent: Some((
                ExecutionId::TopLevel(self.execution_id),
                join_set_id.clone(),
            )),
            metadata: ExecutionMetadata::from_parent_span(&self.component_logger.span),
            scheduled_at: created_at,
            component_id: component_id.clone(),
            deployment_id: self.deployment_id,
            scheduled_by: None,
            paused: false,
            max_persisted_value_size_bytes: self.max_persisted_value_size_bytes,
        };

        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };

        let appended = vec![req_join_set_created, req_child_exec];

        let backtrace_infos: Vec<BacktraceInfo> = wasm_backtrace
            .clone()
            .map(|wasm_backtrace| BacktraceInfo {
                execution_id: ExecutionId::TopLevel(self.execution_id),
                component_id: self.component_id.clone(),
                version_min_including: version.clone(),
                version_max_excluding: Version(version.0 + 2),
                wasm_backtrace,
            })
            .into_iter()
            .collect();

        match db_connection
            .append_batch_create_new_execution(
                created_at,
                appended,
                ExecutionId::TopLevel(self.execution_id),
                version,
                vec![req_create_child],
                backtrace_infos,
            )
            .await
        {
            Ok(new_version) => {
                self.version = Some(new_version);
                self.wait_writes_durable().await;
            }
            Err(err) => {
                return Err(wasmtime::Error::msg(format!("database write error: {err:?}")).into());
            }
        }

        // Wait for the result
        let result = Self::wait_for_finished_result(
            self.subscription_interruption,
            &self.sleep,
            db_connection.as_ref(),
            &ExecutionId::Derived(child_execution_id),
            &self.connection_drop_watcher,
            &self.server_termination_watcher,
        )
        .await;

        match result {
            Ok(retval) => {
                if let Err(err) = self
                    .append_join_next_and_relock(
                        db_connection.as_ref(),
                        join_set_id,
                        ffqn,
                        wasm_backtrace,
                    )
                    .await
                {
                    return Err(
                        wasmtime::Error::msg(format!("database write error: {err:?}")).into(),
                    );
                }
                Ok(supported_return_value_to_json_result(&retval, ret_type))
            }
            Err(err) => Err(wasmtime::Error::msg(format!("execution error: {err:?}")).into()),
        }
    }

    pub(super) async fn get_inner(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<Result<Option<String>, Option<String>>, GetErrorTrappable> {
        use types::obelisk::webhook::webhook_support::GetError;

        // Parse the execution ID
        let parsed_execution_id: concepts::ExecutionId =
            match concepts::ExecutionId::from_str(&execution_id.id) {
                Ok(id) => id,
                Err(err) => {
                    let msg = format!("get: cannot parse execution ID: {err}");
                    self.error(msg.clone()).await;
                    return Err(GetError::ExecutionIdParsingError(msg).into());
                }
            };

        // Get database connection
        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };
        let execution = match db_connection.get_pending_state(&parsed_execution_id).await {
            Ok(execution) => execution,
            Err(DbErrorRead::NotFound) => return Err(GetError::NotFound.into()),
            Err(err) => {
                return Err(wasmtime::Error::msg(format!("database read error: {err:?}")).into());
            }
        };
        let ret_type = self
            .fn_registry
            .get_ret_type(&execution.ffqn)
            .expect("webhook get target must have a supported return type");

        // Extract needed values before the async call to avoid borrowing issues
        let subscription_interruption = self.subscription_interruption;
        let sleep = self.sleep.clone();
        let connection_drop_watcher = self.connection_drop_watcher.clone();
        let server_termination_watcher = self.server_termination_watcher.clone();

        // Wait for the execution to finish
        let result = Self::wait_for_finished_result(
            subscription_interruption,
            &sleep,
            db_connection.as_ref(),
            &parsed_execution_id,
            &connection_drop_watcher,
            &server_termination_watcher,
        )
        .await;

        match result {
            Ok(retval) => Ok(supported_return_value_to_json_result(&retval, ret_type)),
            Err(err) => Err(wasmtime::Error::msg(format!("execution error: {err:?}")).into()),
        }
    }

    pub(super) async fn try_get_inner(
        &mut self,
        execution_id: types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<Result<Option<String>, Option<String>>, TryGetErrorTrappable> {
        use types::obelisk::webhook::webhook_support::TryGetError;

        // Parse the execution ID
        let parsed_execution_id: concepts::ExecutionId =
            match concepts::ExecutionId::from_str(&execution_id.id) {
                Ok(id) => id,
                Err(err) => {
                    let msg = format!("try-get: cannot parse execution ID: {err}");
                    self.error(msg.clone()).await;
                    return Err(TryGetError::ExecutionIdParsingError(msg).into());
                }
            };

        // Get database connection
        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };

        // Get execution state
        let execution_with_state = match db_connection.get_pending_state(&parsed_execution_id).await
        {
            Ok(state) => state,
            Err(DbErrorRead::NotFound) => {
                self.error(format!("try-get: execution not found: {}", execution_id.id))
                    .await;
                return Err(TryGetError::NotFound.into());
            }
            Err(err) => {
                return Err(wasmtime::Error::msg(format!("database read error: {err:?}")).into());
            }
        };
        let ret_type = self
            .fn_registry
            .get_ret_type(&execution_with_state.ffqn)
            .expect("webhook try-get target must have a supported return type");

        // Check if finished
        match execution_with_state.pending_state {
            PendingState::Finished(_) => {
                // Get the actual result
                match db_connection
                    .wait_for_finished_result(&parsed_execution_id, None)
                    .await
                {
                    Ok(retval) => Ok(supported_return_value_to_json_result(&retval, ret_type)),
                    Err(err) => {
                        Err(wasmtime::Error::msg(format!("database read error: {err:?}")).into())
                    }
                }
            }
            _ => Err(TryGetError::NotFinishedYet.into()),
        }
    }
}

#[derive(thiserror::Error, Debug, Clone)]

enum WebhookEndpointFunctionError {
    #[error(transparent)]
    DbError(#[from] DbErrorWrite),
    #[error(transparent)]
    FinishedExecutionFailure(#[from] FinishedExecutionFailure),
    #[error("uncategorized error: {0}")]
    UncategorizedError(&'static str),
    #[error("child execution parameters exceed the {limit}-byte persisted value limit")]
    ValueTooLarge { limit: u64 },
    #[error("connection closed")]
    ConnectionClosed,
}
impl From<DbErrorGeneric> for WebhookEndpointFunctionError {
    fn from(value: DbErrorGeneric) -> Self {
        WebhookEndpointFunctionError::DbError(DbErrorWrite::Generic(value))
    }
}

impl wasmtime::component::HasData for WebhookEndpointCtx {
    type Data<'a> = &'a mut WebhookEndpointCtx;
}

impl WebhookEndpointCtx {
    /// Parse the execution ID and read its current `PendingState`, shared by
    /// `get_status` and `get_status_v2`.
    async fn get_status_pending_state(
        &mut self,
        execution_id: &types::obelisk::webhook::webhook_support::ExecutionId,
    ) -> Result<PendingState, GetStatusErrorTrappable> {
        use types::obelisk::webhook::webhook_support::GetStatusError;

        let execution_id = match concepts::ExecutionId::from_str(&execution_id.id) {
            Ok(id) => id,
            Err(err) => {
                let msg = format!("get-status: cannot parse execution ID: {err}");
                self.error(msg.clone()).await;
                return Err(GetStatusError::ExecutionIdParsingError(msg).into());
            }
        };
        let db_connection = match self.db_pool.connection().await {
            Ok(conn) => conn,
            Err(err) => {
                return Err(
                    wasmtime::Error::msg(format!("database connection error: {err:?}")).into(),
                );
            }
        };
        match db_connection.get_pending_state(&execution_id).await {
            Ok(state) => Ok(state.pending_state),
            Err(DbErrorRead::NotFound) => Err(GetStatusError::NotFound.into()),
            Err(err) => Err(wasmtime::Error::msg(format!("database read error: {err:?}")).into()),
        }
    }

    /// Appends the direct call's `JoinNext` after its child finished and re-locks the execution
    /// in the same transaction. A `JoinNext` appended before waiting would unlock the execution,
    /// leaving it unfinished forever if the server died while waiting.
    async fn append_join_next_and_relock(
        &mut self,
        db_connection: &dyn DbConnection,
        join_set_id: JoinSetId,
        ffqn: FunctionFqn,
        wasm_backtrace: Option<concepts::storage::WasmBacktrace>,
    ) -> Result<(), DbErrorWrite> {
        let version = self
            .version
            .clone()
            .expect("direct call must have created the execution");
        let created_at = self.clock_fn.now();
        let batch = vec![
            AppendRequest {
                created_at,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinNext {
                        join_set_id,
                        run_expires_at: created_at,
                        closing: false,
                        requested_ffqn: Some(ffqn), // only needed for workflows but added for consistency.
                    },
                },
            },
            AppendRequest {
                created_at,
                event: ExecutionRequest::Locked(self.execution_row.lock.clone()),
            },
        ];
        let backtrace_info = wasm_backtrace.map(|wasm_backtrace| BacktraceInfo {
            execution_id: ExecutionId::TopLevel(self.execution_id),
            component_id: self.component_id.clone(),
            version_min_including: version.clone(),
            version_max_excluding: version.increment(),
            wasm_backtrace,
        });
        let version = db_connection
            .append_batch_create_new_execution(
                created_at,
                batch,
                ExecutionId::TopLevel(self.execution_id),
                version,
                vec![],
                backtrace_info.into_iter().collect(),
            )
            .await?;
        self.version = Some(version);
        Ok(())
    }

    // Create new execution if this is the first write of the request/response cycle
    async fn get_version_or_create(&mut self) -> Result<Version, DbErrorWrite> {
        if let Some(found) = &self.version {
            return Ok(found.clone());
        }
        let version = self.execution_row.get_or_create().await?;
        self.version = Some(version.clone());
        Ok(version)
    }

    // Best-effort: ensure the top-level execution row exists so `t_log` rows aren't orphaned.
    // Failures are tracing-only. Skips the DB roundtrip when the log level is below the
    // configured min_level (no row would be appended anyway).
    async fn ensure_execution_row_for_log(&mut self, level: LogLevel) {
        if self.version.is_none()
            && self.execution_row.created.get().is_none()
            && let Some(config) = &self.component_logger.logs_storage_config
            && (level as u8) >= (config.min_level as u8)
        {
            let res = self.get_version_or_create().await;
            if let Err(err) = res {
                debug!("Cannot persist log: failed to create execution row: {err:?}");
            }
        }
    }

    /// Create a new `OneOff` join set and return its ID along with a child execution ID.
    fn create_oneoff_join_set(&mut self) -> (JoinSetId, ExecutionIdDerived) {
        let join_set_id = JoinSetId::new(
            JoinSetKind::OneOff,
            StrVariant::from(self.next_join_set_idx.to_string()),
        )
        .expect("numeric names must be allowed");
        self.next_join_set_idx += 1;
        let child_execution_id = ExecutionId::TopLevel(self.execution_id).next_level(&join_set_id);
        (join_set_id, child_execution_id)
    }

    #[instrument(skip_all, fields(%ffqn, version, %execution_id = self.execution_id))]
    async fn call_imported_fn(
        &mut self,
        ffqn: FunctionFqn,
        params: &[Val],
        results: &mut [Val],
        wasm_backtrace: Option<concepts::storage::WasmBacktrace>,
    ) -> Result<(), WebhookEndpointFunctionError> {
        trace!(?params, "call_imported_fn start");
        assert_eq!(
            1,
            results.len(),
            "direct call: no-ext export must return `result`, -schedule returns `execuiton-id`"
        );

        if self.connection_drop_watcher.has_changed().is_err()
            || self.server_termination_watcher.has_changed().is_err()
        {
            debug!("Cancellation request detected");
            return Err(WebhookEndpointFunctionError::ConnectionClosed);
        }

        if let Some(package_name) = ffqn.ifc_fqn.package_strip_obelisk_schedule_suffix() {
            // -schedule
            let ifc_fqn = IfcFqnName::from_parts(
                ffqn.ifc_fqn.namespace(),
                package_name,
                ffqn.ifc_fqn.ifc_name(),
                ffqn.ifc_fqn.version(),
            );
            let explicit_id = ffqn
                .function_name
                .ends_with(concepts::SUFFIX_FN_SCHEDULE_WITH_ID);
            if let Some(function_name) = ffqn
                .function_name
                .strip_suffix(concepts::SUFFIX_FN_SCHEDULE_WITH_ID)
                .or_else(|| ffqn.function_name.strip_suffix(SUFFIX_FN_SCHEDULE))
            {
                let ffqn =
                    FunctionFqn::new_arc(Arc::from(ifc_fqn.to_string()), Arc::from(function_name));
                debug!("Got `-schedule` extension for {ffqn}");
                let (new_execution_id, params) = if explicit_id {
                    let (id, params) = params
                        .split_first()
                        .expect("typed schedule-with-id requires an ID");
                    let Val::Record(fields) = id else {
                        unreachable!("execution ID must be a record")
                    };
                    let Val::String(id) = &fields[0].1 else {
                        unreachable!("execution ID must contain a string")
                    };
                    match ExecutionId::from_str(id) {
                        Ok(id) => (id, params),
                        Err(err) => {
                            results[0] = Val::Result(Err(Some(Box::new(crate::workflow::workflow_ctx::schedule_with_id_error_to_wast_val(concepts::storage::ScheduleRequestError::ExecutionIdParsingError(err.to_string())).as_val()))));
                            return Ok(());
                        }
                    }
                } else {
                    (ExecutionId::generate(), params)
                };
                let Some((schedule_at, params)) = params.split_first() else {
                    error!(
                        "Error running `-schedule` extension function: exepcted at least one parameter of type `schedule-at`, got empty parameter list"
                    );
                    return Err(WebhookEndpointFunctionError::UncategorizedError(
                        "error running `-schedule` extension function: exepcted at least one parameter of type `schedule-at`, got empty parameter list",
                    ));
                };
                let schedule_at =
                    WastVal::try_from(schedule_at.clone()).map_err(|err| {
                        error!("Error running `-schedule` extension function: cannot convert to internal representation - {err:?}");
                        WebhookEndpointFunctionError::UncategorizedError(
                            "error running `-schedule` extension function: cannot convert to internal representation",
                        )
                    })?;
                let schedule_at = match history_event_schedule_at_from_wast_val(&schedule_at) {
                    Ok(ok) => ok,
                    Err(err) => {
                        error!(
                            "Wrong type for the first `-schedule` extension function parameter, expected `schedule-at`, got `{schedule_at:?}` - {err:?}"
                        );
                        return Err(WebhookEndpointFunctionError::UncategorizedError(
                            "error running `-schedule` extension function: wrong first parameter type",
                        ));
                    }
                };
                // Write to db
                let version = self.get_version_or_create().await?;
                let span = Span::current();
                span.record("version", tracing::field::display(&version));
                let (_function_metadata, child_component_id) = self
                    .fn_registry
                    .get_by_exported_function(&ffqn)
                    .expect("target function must be found in fn_registry");
                let created_at = self.clock_fn.now();
                let params = Params::from_wasmtime(Arc::from(params));

                let params_hash = concepts::persisted_value::compact_json_sha256(&params);
                let target_time = schedule_at.as_date_time(created_at).map_err(|_err| {
                    WebhookEndpointFunctionError::UncategorizedError("schedule-at conversion error")
                })?;
                let (result, create_child_requests) =
                    match concepts::persisted_value::EncodedSizeLimit::new(
                        self.max_persisted_value_size_bytes,
                    )
                    .expect("persisted value limit must be positive")
                    .validate(&params)
                    {
                        Ok(_) => (
                            Ok(()),
                            vec![CreateRequest {
                                created_at,
                                execution_id: new_execution_id.clone(),
                                ffqn,
                                params,
                                parent: None, // Schedule breaks from the parent-child relationship to avoid a linked list
                                metadata: ExecutionMetadata::from_linked_span(
                                    &self.component_logger.span,
                                ),
                                scheduled_at: target_time,
                                component_id: child_component_id.clone(),
                                deployment_id: self.deployment_id,
                                scheduled_by: Some(ExecutionId::TopLevel(self.execution_id)),
                                paused: false,
                                max_persisted_value_size_bytes: self.max_persisted_value_size_bytes,
                            }],
                        ),
                        Err(exceeded) => {
                            concepts::persisted_value::report_rejection(
                                Some(&ExecutionId::TopLevel(self.execution_id)),
                                Some(&ffqn),
                                concepts::persisted_value::PersistedValueClass::Params,
                                concepts::persisted_value::PersistedValueOrigin::Webhook,
                                exceeded,
                            );
                            (
                                Err(concepts::storage::ScheduleRequestError::ValueTooLarge {
                                    limit: exceeded.limit,
                                }),
                                vec![],
                            )
                        }
                    };
                let event = HistoryEvent::Schedule {
                    execution_id: new_execution_id.clone(),
                    schedule_at,
                    params_hash: Some(params_hash),
                    result: result.clone(),
                };
                let child_exec_req = AppendRequest {
                    event: ExecutionRequest::HistoryEvent { event },
                    created_at,
                };
                let db_connection = self.db_pool.connection().await?;
                let expected_next_version = version.increment();
                let backtrace_info = wasm_backtrace.map(|wasm_backtrace| BacktraceInfo {
                    execution_id: ExecutionId::TopLevel(self.execution_id),
                    component_id: self.component_id.clone(),
                    version_min_including: version.clone(),
                    version_max_excluding: expected_next_version.clone(),
                    wasm_backtrace,
                });
                let (version, result) = if explicit_id && result.is_ok() {
                    db_connection
                        .append_schedule(
                            ExecutionId::TopLevel(self.execution_id),
                            version.clone(),
                            child_exec_req,
                            create_child_requests
                                .into_iter()
                                .next()
                                .expect("successful schedule has a create request"),
                            backtrace_info.into_iter().collect(),
                        )
                        .await?
                } else {
                    let version = db_connection
                        .append_batch_create_new_execution(
                            created_at,
                            vec![child_exec_req],
                            ExecutionId::TopLevel(self.execution_id),
                            version.clone(),
                            create_child_requests,
                            backtrace_info.into_iter().collect(),
                        )
                        .await?;
                    (version, result)
                };
                assert_eq!(version, expected_next_version); // Expected for backtrace's version_max_excluding
                self.version = Some(version.clone());
                self.wait_writes_durable().await;
                results[0] = match result {
                    Ok(()) => {
                        Val::Result(Ok(Some(Box::new(execution_id_into_val(&new_execution_id)))))
                    }
                    Err(err) => Val::Result(Err(Some(Box::new(if explicit_id {
                        crate::workflow::workflow_ctx::schedule_with_id_error_to_wast_val(err)
                            .as_val()
                    } else {
                        schedule_request_error_to_wast_val(err).as_val()
                    })))),
                };
            } else {
                error!("unrecognized `{SUFFIX_PKG_SCHEDULE}` extension function {ffqn}");
                return Err(WebhookEndpointFunctionError::UncategorizedError(
                    "unrecognized extension function",
                ));
            }
        } else {
            // direct call
            let version = self.get_version_or_create().await?;
            let span = Span::current();
            span.record("version", tracing::field::display(&version));
            let (join_set_id_direct, child_execution_id) = self.create_oneoff_join_set();
            let created_at = self.clock_fn.now();
            let (fn_metadata, child_component_id) = self
                .fn_registry
                .get_by_exported_function(&ffqn)
                .expect("import was mocked using fn_registry exports limited to -schedule and no-ext functions");
            assert!(
                fn_metadata.extension.is_none(),
                "direct call: function must be no-ext"
            );
            let return_type_tl = assert_matches!(fn_metadata.return_type, ReturnType::Extendable(compatible) => compatible.type_wrapper_tl);

            let req_join_set_created = AppendRequest {
                created_at,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetCreate {
                        join_set_id: join_set_id_direct.clone(),
                    },
                },
            };
            let params = Params::from_wasmtime(Arc::from(params));
            if let Err(exceeded) = concepts::persisted_value::EncodedSizeLimit::new(
                self.max_persisted_value_size_bytes,
            )
            .expect("persisted value limit must be positive")
            .validate(&params)
            {
                concepts::persisted_value::report_rejection(
                    Some(&ExecutionId::TopLevel(self.execution_id)),
                    Some(&ffqn),
                    concepts::persisted_value::PersistedValueClass::Params,
                    concepts::persisted_value::PersistedValueOrigin::Webhook,
                    exceeded,
                );
                return Err(WebhookEndpointFunctionError::ValueTooLarge {
                    limit: exceeded.limit,
                });
            }
            let req_child_exec = AppendRequest {
                created_at,
                event: ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetRequest {
                        join_set_id: join_set_id_direct.clone(),
                        request: JoinSetRequest::ChildExecutionRequest {
                            child_execution_id: child_execution_id.clone(),
                            target_ffqn: ffqn.clone(),
                            params: concepts::storage::PersistedParams::Inline(params.clone()),
                            params_hash: Some(concepts::persisted_value::compact_json_sha256(
                                &params,
                            )),
                            result: Ok(()),
                        },
                    },
                },
            };
            let req_create_child = CreateRequest {
                created_at,
                execution_id: ExecutionId::Derived(child_execution_id.clone()),
                ffqn: ffqn.clone(),
                params,
                parent: Some((
                    ExecutionId::TopLevel(self.execution_id),
                    join_set_id_direct.clone(),
                )),
                metadata: ExecutionMetadata::from_parent_span(&self.component_logger.span),
                scheduled_at: created_at,
                component_id: child_component_id.clone(),
                deployment_id: self.deployment_id,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: self.max_persisted_value_size_bytes,
            };
            let db_connection = self.db_pool.connection().await?;
            let appended = vec![req_join_set_created, req_child_exec];
            let expected_next_version = Version(version.0 + 2);
            let backtrace_info = wasm_backtrace.clone().map(|wasm_backtrace| BacktraceInfo {
                execution_id: ExecutionId::TopLevel(self.execution_id),
                component_id: self.component_id.clone(),
                version_min_including: version.clone(),
                version_max_excluding: expected_next_version.clone(),
                wasm_backtrace,
            });

            let version = db_connection
                .append_batch_create_new_execution(
                    created_at,
                    appended,
                    ExecutionId::TopLevel(self.execution_id),
                    version,
                    vec![req_create_child],
                    backtrace_info.into_iter().collect(),
                )
                .await?;
            assert_eq!(version, expected_next_version); // Expected for backtrace's version_max_excluding
            self.version = Some(version);
            self.wait_writes_durable().await;

            let res = Self::wait_for_finished_result(
                self.subscription_interruption,
                &self.sleep,
                db_connection.as_ref(),
                &ExecutionId::Derived(child_execution_id),
                &self.connection_drop_watcher,
                &self.server_termination_watcher,
            )
            .await?;
            self.append_join_next_and_relock(
                db_connection.as_ref(),
                join_set_id_direct,
                ffqn,
                wasm_backtrace,
            )
            .await?;
            results[0] = res.into_wast_val(move || return_type_tl).as_val();

            trace!(?results, "call_imported_fn finish");
        }
        Ok(())
    }

    async fn wait_for_finished_result(
        subscription_interruption: Option<Duration>,
        sleep: &Arc<dyn Sleep>,
        db_connection: &dyn DbConnection,
        execution_id: &ExecutionId,
        connection_drop_watcher: &watch::Receiver<()>,
        server_termination_watcher: &watch::Receiver<()>,
    ) -> Result<SupportedFunctionReturnValue, WebhookEndpointFunctionError> {
        let timeout_factory = move || {
            let subscription_interruption = subscription_interruption.unwrap_or(Duration::MAX);
            let sleep = sleep.clone();
            let mut connection_drop_watcher = connection_drop_watcher.clone();
            let mut server_termination_watcher = server_termination_watcher.clone();
            Box::pin(async move {
                select! {
                    () = sleep.sleep(subscription_interruption) => TimeoutOutcome::Timeout,
                    _ = connection_drop_watcher.changed() => TimeoutOutcome::Cancel,
                    _ = server_termination_watcher.changed() => TimeoutOutcome::Cancel,
                }
            })
        };

        loop {
            let timeout = timeout_factory();
            let res = db_connection
                .wait_for_finished_result(execution_id, Some(timeout))
                .await;
            match res {
                Ok(ok) => {
                    trace!("Finished ok");
                    return Ok(ok);
                }
                Err(DbErrorReadWithTimeout::Timeout(TimeoutOutcome::Timeout)) => {
                    trace!("Timeout triggers resubscribing");
                }
                Err(DbErrorReadWithTimeout::Timeout(TimeoutOutcome::Cancel)) => {
                    debug!("Connection closed, not waiting for result");
                    return Err(WebhookEndpointFunctionError::ConnectionClosed);
                }
                Err(DbErrorReadWithTimeout::DbErrorRead(err)) => {
                    warn!("Database error: {err:?}");
                    return Err(WebhookEndpointFunctionError::from(DbErrorWrite::from(err)));
                }
            }
        }
    }

    fn add_to_linker(linker: &mut Linker<WebhookEndpointCtx>) -> Result<(), WasmFileError> {
        // link obelisk:log
        log_activities::obelisk::log::log::add_to_linker::<_, WebhookEndpointCtx>(linker, |x| x)
            .map_err(|err| WasmFileError::linking_error("cannot link log activities", err))?;
        // Link type-only interfaces imported by webhook components.
        types::obelisk::types::execution::add_to_linker::<_, WebhookEndpointCtx>(linker, |x| x)
            .map_err(|err| WasmFileError::linking_error("obelisk:types/execution@6.1.0", err))?;
        types::obelisk::types::function::add_to_linker::<_, WebhookEndpointCtx>(linker, |x| x)
            .map_err(|err| WasmFileError::linking_error("obelisk:types/function@6.1.0", err))?;
        // link obelisk:webhook/webhook-support (native, no backtrace)
        types::obelisk::webhook::webhook_support::add_to_linker::<_, WebhookEndpointCtx>(
            linker,
            |x| x,
        )
        .map_err(|err| WasmFileError::linking_error("cannot link obelisk:webhook", err))?;
        types::obelisk::webhook::webhook_dynamic_support::add_to_linker::<_, WebhookEndpointCtx>(
            linker,
            |x| x,
        )
        .map_err(|err| {
            WasmFileError::linking_error("cannot link obelisk:webhook/webhook-dynamic-support", err)
        })?;
        // link backtraces for interpreted (JS) runtime dynamic dispatch
        types::obelisk::webhook::webhook_dynamic_support_backtrace::add_to_linker::<
            _,
            WebhookEndpointCtx,
        >(linker, |x| x)
        .map_err(|err| {
            WasmFileError::linking_error(
                "cannot link obelisk:webhook/webhook-dynamic-support-backtrace",
                err,
            )
        })?;
        Ok(())
    }

    #[must_use]
    #[expect(clippy::too_many_arguments)]
    fn new<'a>(
        deployment_id: DeploymentId,
        policy_event_id: SystemEventId,
        max_persisted_value_size_bytes: u64,
        config: &Arc<WebhookEndpointConfig>,
        resolved_imports_json: Option<&'a str>,
        engine: &Engine,
        clock_fn: Box<dyn ClockFn>,
        sleep: Arc<dyn Sleep>,
        db_pool: Arc<dyn DbPool>,
        fn_registry: Arc<dyn FunctionRegistry>,
        params: impl Iterator<Item = (&'a str, &'a str)>,
        execution_id: ExecutionIdTopLevel,
        request_span: Span,
        incoming_request: IncomingRequest,
        persist_on_outbound_http: bool,
        connection_drop_watcher: watch::Receiver<()>,
        server_termination_watcher: watch::Receiver<()>,
        stdout: Option<StdOutput>,
        stderr: Option<StdOutput>,
        run_id: RunId,
        executor_id: ExecutorId,
        lock_expires_at: jiff::Timestamp,
        logs_storage_config: Option<LogStrageConfig>,
    ) -> Store<WebhookEndpointCtx> {
        let mut wasi_ctx = WasiCtxBuilder::new();
        if let Some(stdout) = stdout {
            let stdout = LogStream::new(
                format!(
                    "[{component_id} {execution_id} stdout]",
                    component_id = config.component_id
                ),
                stdout,
            );
            wasi_ctx.stdout(stdout);
        }
        if let Some(stderr) = stderr {
            let stderr = LogStream::new(
                format!(
                    "[{component_id} {execution_id} stderr]",
                    component_id = config.component_id
                ),
                stderr,
            );
            wasi_ctx.stderr(stderr);
        }
        for env_var in config.env_vars.as_ref() {
            wasi_ctx.env(&env_var.key, &env_var.val);
        }
        for name in config.exposed_secrets.iter() {
            if let Some(value) = config.secrets.secret_lookup(name) {
                wasi_ctx.env(name, value.expose_secret());
            }
        }
        if let Some(js_config) = &config.js_config {
            wasi_ctx.env("__OBELISK_JS_ENTRY_PATH__", &js_config.entry_path);
            let files = serde_json::to_string(&js_config.files.iter().collect::<Vec<_>>())
                .expect("JS module graph must be serializable");
            wasi_ctx.env("__OBELISK_JS_FILES__", &files);
            if config.backtrace_persist {
                wasi_ctx.env("__OBELISK_BACKTRACE_ENABLED__", "true");
            }
            if let Some(resolved_imports_json) = resolved_imports_json {
                wasi_ctx.env("__OBELISK_RESOLVED_IMPORTS__", resolved_imports_json);
            }
        }

        // Generate fresh placeholders for this execution run
        let http_policy = crate::policy_builder::build_http_policy(
            &config.allowed_hosts,
            &config.global_http_config,
            config.secrets.as_ref(),
            &mut wasi_ctx,
        );

        for (key, val) in params {
            wasi_ctx.env(key, val);
        }
        let wasi_ctx = wasi_ctx.build();
        let component_logger = ComponentLogger {
            span: request_span,
            execution_id: ExecutionId::TopLevel(execution_id),
            run_id,
            logs_storage_config,
        };
        let execution_row = Arc::new(WebhookExecutionRow {
            db_pool: db_pool.clone(),
            create_request: CreateRequest {
                created_at: incoming_request.received_at,
                execution_id: ExecutionId::TopLevel(execution_id),
                ffqn: HTTP_HANDLER_FFQN,
                params: Params::empty(),
                parent: None,
                // Associate the top level execution with the request span. Allows to find the trace by execution id.
                metadata: ExecutionMetadata::from_parent_span(&component_logger.span)
                    .with_http_request(incoming_request.method, incoming_request.uri),
                scheduled_at: incoming_request.received_at,
                component_id: config.component_id.clone(),
                deployment_id,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes,
            },
            lock: Locked {
                component_id: config.component_id.clone(),
                deployment_id,
                executor_id,
                run_id,
                lock_expires_at,
                retry_config: ComponentRetryConfig::ZERO,
            },
            created: tokio::sync::OnceCell::new(),
            runtime: tokio::runtime::Handle::current(),
        });
        // All child executions are part of the same join set.
        let ctx = WebhookEndpointCtx {
            memory_limiter: crate::store_limits::StoreMemoryLimiter::new(config.memory),
            clock_fn: clock_fn.clone_box(),
            sleep,
            db_pool: db_pool.clone(),
            fn_registry,
            table: ResourceTable::new(),
            wasi_ctx,
            http_ctx: WasiHttpCtx::new(),
            version: None,
            execution_row: execution_row.clone(),
            component_id: config.component_id.clone(),
            deployment_id,
            max_persisted_value_size_bytes,
            next_join_set_idx: JOIN_SET_START_IDX,
            execution_id,
            component_logger: component_logger.clone(),
            subscription_interruption: config.subscription_interruption,
            connection_drop_watcher,
            server_termination_watcher,
            http_hooks: HttpHooks {
                clock_fn,
                http_client_traces: HttpClientTracesContainer::default(),
                http_policy,
                http_client: config.global_http_config.client().clone(),
                component_logger,
                config_section_hint: config.config_section_hint,
                component_name: config.component_id.name.to_string(),
                system_events: Some(SystemEventSink {
                    deployment_id,
                    policy_event_id,
                    db_pool,
                }),
                webhook_execution_row: persist_on_outbound_http.then_some(execution_row),
            },
            last_direct_call_id: None,
            backtrace_persist: config.backtrace_persist,
        };
        let mut store = Store::new(engine, ctx);
        store.limiter(|ctx| &mut ctx.memory_limiter);

        // Set fuel.
        if let Some(fuel) = config.fuel {
            store
                .set_fuel(fuel)
                .expect("engine must have `consume_fuel` enabled");
        }

        // Yield to tokio periodically. `tokio::task::yield_now()` cooperates with
        // tokio's task budget (unlike `epoch_deadline_async_yield_and_update`, which
        // yields via wasmtime's runtime-agnostic yield), so the fiber yields fairly
        // to other tokio tasks on the worker.
        store.epoch_deadline_callback(|_store_ctx| {
            Ok(wasmtime::UpdateDeadline::YieldCustom(
                1,
                Box::pin(tokio::task::yield_now()),
            ))
        });
        store
    }

    /// `http_response` is the response head sent to the client, if any.
    async fn close(
        self,
        original_result: wasmtime::Result<()>,
        assigned_fuel: Option<u64>,
        http_response: Option<ResponseTrace>,
    ) -> wasmtime::Result<()> {
        #[derive(Debug, thiserror::Error)]
        #[error("webhook {trap_kind}: {reason}")]
        struct WebhookTrap {
            reason: String,
            trap_kind: TrapKind,
            detail: Option<String>,
        }

        let result = match &original_result {
            Ok(()) => SUPPORTED_RETURN_VALUE_OK_EMPTY,
            Err(err) => {
                let err = if let Some(trap) = err
                    .source()
                    .and_then(|source| source.downcast_ref::<wasmtime::Trap>())
                {
                    if *trap == wasmtime::Trap::OutOfFuel {
                        WebhookTrap {
                            reason: format!(
                                "total fuel consumed: {}",
                                assigned_fuel
                                    .expect("must have been set as it was the reason of trap")
                            ),
                            detail: None,
                            trap_kind: TrapKind::OutOfFuel,
                        }
                    } else {
                        WebhookTrap {
                            reason: trap.to_string(),
                            detail: Some(format!("{err:?}")),
                            trap_kind: TrapKind::Trap,
                        }
                    }
                } else {
                    WebhookTrap {
                        reason: err.to_string(),
                        trap_kind: TrapKind::HostFunctionError,
                        detail: Some(format!("{err:?}")),
                    }
                };

                SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                    reason: Some(err.to_string()),
                    kind: ExecutionFailureKind::Uncategorized,
                    detail: err.detail,
                })
            }
        };
        let http_response = http_response.or_else(|| {
            original_result.as_ref().err().map(|err| ResponseTrace {
                finished_at: self.clock_fn.now(),
                status: Err(err.to_string()),
            })
        });
        let sent_outbound_http = self.http_hooks.webhook_execution_row.is_some()
            && !self.http_hooks.http_client_traces.is_empty();
        let version = match self
            .version
            .or_else(|| self.execution_row.created.get().cloned())
        {
            Some(version) => Some(version),
            None if sent_outbound_http => self.execution_row.await_requested_creation().await,
            None => None,
        };
        if let Some(version) = version {
            let http_client_traces = Some(
                self.http_hooks
                    .http_client_traces
                    .into_iter()
                    .map(|(req, mut resp)| HttpClientTrace {
                        req,
                        resp: resp.try_recv().ok(),
                    })
                    .collect(),
            );
            self.db_pool
                .connection()
                .await?
                .append(
                    ExecutionId::TopLevel(self.execution_id),
                    version,
                    AppendRequest {
                        created_at: self.clock_fn.now(),
                        event: ExecutionRequest::Finished {
                            retval: result,
                            http_client_traces,
                            http_response,
                        },
                    },
                )
                .await?;
        }
        original_result
    }
}

impl log_activities::obelisk::log::log::Host for WebhookEndpointCtx {
    async fn trace(&mut self, message: String) {
        self.ensure_execution_row_for_log(LogLevel::Trace).await;
        self.component_logger.log(LogLevel::Trace, message);
    }

    async fn debug(&mut self, message: String) {
        self.ensure_execution_row_for_log(LogLevel::Debug).await;
        self.component_logger.log(LogLevel::Debug, message);
    }

    async fn info(&mut self, message: String) {
        self.ensure_execution_row_for_log(LogLevel::Info).await;
        self.component_logger.log(LogLevel::Info, message);
    }

    async fn warn(&mut self, message: String) {
        self.ensure_execution_row_for_log(LogLevel::Warn).await;
        self.component_logger.log(LogLevel::Warn, message);
    }

    async fn error(&mut self, message: String) {
        self.ensure_execution_row_for_log(LogLevel::Error).await;
        self.component_logger.log(LogLevel::Error, message);
    }
}

impl WasiView for WebhookEndpointCtx {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi_ctx,
            table: &mut self.table,
        }
    }
}
impl IoView for WebhookEndpointCtx {
    fn table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }
}
impl WasiHttpView for WebhookEndpointCtx {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http_ctx,
            table: &mut self.table,
            hooks: &mut self.http_hooks,
        }
    }
}

struct RequestHandler {
    deployment_id: DeploymentId,
    policy_event_id: SystemEventId,
    max_persisted_value_size_bytes: u64,
    engine: Arc<Engine>,
    clock_fn: Box<dyn ClockFn>,
    sleep: Arc<dyn Sleep>,
    db_pool: Arc<dyn DbPool>,
    fn_registry: Arc<dyn FunctionRegistry>,
    execution_id: ExecutionIdTopLevel,
    router: Arc<MethodAwareRouter<WebhookEndpointInstanceLinked>>,
    connection_drop_watcher: watch::Receiver<()>,
    server_termination_watcher: watch::Receiver<()>,
    log_forwarder_sender: mpsc::Sender<LogInfoAppendRow>,
    request_timeout: Duration,
    max_stream_duration: Duration,
    persist_on_outbound_http: bool,
    server_auth: Option<Arc<dyn WebhookRequestAuth>>,
    public_origin: Option<Arc<PublicOrigin>>,
    webhook_tasks: TaskTracker,
    executor_id: ExecutorId,
}

/// Added to the webhook execution's maximal lifetime to get its lock expiry.
const WEBHOOK_LOCK_SLACK: Duration = Duration::from_secs(60);

/// Response body whose drop (after the last frame or on client disconnect) is
/// observable through the dropped `_done` sender.
struct NotifyOnDropBody {
    body: HyperOutgoingBody,
    _done: tokio::sync::oneshot::Sender<()>,
}

impl hyper::body::Body for NotifyOnDropBody {
    type Data = Bytes;
    type Error = wasmtime_wasi_http::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        std::pin::Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

/// Replaces a verified `Authorization` header with the claims header, or returns the rejection.
async fn authenticate_request(
    auth: &dyn WebhookRequestAuth,
    req: &mut hyper::Request<hyper::body::Incoming>,
) -> Option<hyper::Response<HyperOutgoingBody>> {
    match auth.authenticate(req.headers()).await {
        Ok(claims) => {
            req.headers_mut().remove(hyper::header::AUTHORIZATION);
            if let Some(claims) = claims {
                req.headers_mut().insert(OIDC_CLAIMS_HEADER, claims);
            }
            None
        }
        Err(status) => {
            let mut response = respond("missing, invalid or unauthorized bearer token", status);
            if status == StatusCode::UNAUTHORIZED {
                response.headers_mut().insert(
                    hyper::header::WWW_AUTHENTICATE,
                    hyper::header::HeaderValue::from_static("Bearer"),
                );
            }
            Some(response)
        }
    }
}

fn respond(body: &str, status_code: StatusCode) -> hyper::Response<HyperOutgoingBody> {
    let body = UnsyncBoxBody::new(http_body_util::BodyExt::map_err(
        http_body_util::Full::new(Bytes::copy_from_slice(body.as_bytes())),
        |_| unreachable!(),
    ));
    hyper::Response::builder()
        .status(status_code)
        .body(body)
        .unwrap()
}

impl RequestHandler {
    #[instrument(skip_all, name="incoming webhook request", fields(execution_id = %self.execution_id))]
    async fn handle_request(
        self,
        req: hyper::Request<hyper::body::Incoming>,
        wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
    ) -> Result<hyper::Response<HyperOutgoingBody>, hyper::Error> {
        let max_stream_duration = self.max_stream_duration;
        let (stream_expired_sender, stream_expired) = watch::channel(());
        let deadline = tokio::time::Instant::now() + self.request_timeout;
        let db_pool = self.db_pool.clone();
        let res = tokio::time::timeout_at(
            deadline,
            self.handle_request_inner(req, wasm_cell, Span::current(), deadline, stream_expired),
        )
        .await
        .unwrap_or(Err(HandleRequestError::Timeout));
        // The response may reveal anything committed so far, e.g. results of child executions.
        // A streamed body can still reveal later writes.
        db_pool.durable_barrier().await;
        match res {
            Ok(mut response) => {
                // An unparsable length would be rejected by hyper; drop it and stream chunked.
                let invalid_length = response
                    .headers()
                    .get(hyper::header::CONTENT_LENGTH)
                    .is_some_and(|value| {
                        value
                            .to_str()
                            .ok()
                            .and_then(|value| value.parse::<u64>().ok())
                            .is_none()
                    });
                if invalid_length {
                    response.headers_mut().remove(hyper::header::CONTENT_LENGTH);
                }
                Ok(response.map(|body| {
                    // An expired stream is a truncated response: fail the body so hyper aborts
                    // the connection (HTTP/1.1 without the final chunk, HTTP/2 with a reset)
                    // instead of ending it like a complete one.
                    let body = utils::http_stream::LimitedBody::new(
                        body,
                        max_stream_duration,
                        Box::new(concepts::time::Now),
                        Some(stream_expired_sender),
                    )
                    .aborting(wasmtime_wasi_http::Error::InternalError(Some(
                        "response stream duration limit exceeded".to_string(),
                    )));
                    UnsyncBoxBody::new(body)
                }))
            }
            Err(err) => {
                debug!("{err:?}");
                Ok(match err {
                    HandleRequestError::IncomingRequestError(err) => respond(
                        &format!("Incoming request error: {err}"),
                        StatusCode::BAD_REQUEST,
                    ),
                    HandleRequestError::ResponseCreationError(err) => respond(
                        &format!("Cannot create response: {err}"),
                        StatusCode::INTERNAL_SERVER_ERROR,
                    ),
                    HandleRequestError::InstantiationError(err) => respond(
                        &format!("Cannot instantiate: {err}"),
                        StatusCode::SERVICE_UNAVAILABLE,
                    ),
                    HandleRequestError::ErrorCode(code) => respond(
                        &format!("Error code: {code}"),
                        StatusCode::INTERNAL_SERVER_ERROR,
                    ),
                    HandleRequestError::ExecutionError(_) => {
                        respond("Component Error", StatusCode::INTERNAL_SERVER_ERROR)
                    }
                    HandleRequestError::RouteNotFound => {
                        respond("Route not found", StatusCode::NOT_FOUND)
                    }
                    HandleRequestError::Timeout => respond("Timeout", StatusCode::REQUEST_TIMEOUT),
                    HandleRequestError::InstanceLimitReached => {
                        respond("Instance limit reached", StatusCode::SERVICE_UNAVAILABLE)
                    }
                })
            }
        }
    }

    async fn handle_request_inner(
        self,
        mut req: hyper::Request<hyper::body::Incoming>,
        wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
        request_span: Span,
        request_deadline: tokio::time::Instant,
        mut stream_expired: watch::Receiver<()>,
    ) -> Result<hyper::Response<HyperOutgoingBody>, HandleRequestError> {
        strip_reserved_headers(req.headers_mut());
        let webhook_tasks = self.webhook_tasks.clone();
        // Server-wide authentication runs before routing so unauthenticated callers cannot probe routes.
        if let Some(auth) = &self.server_auth
            && let Some(response) = authenticate_request(auth.as_ref(), &mut req).await
        {
            return Ok(response);
        }
        if let Some(public_origin) = &self.public_origin
            && let Some(uri) = public_origin.absolute_uri(req.uri(), req.headers())
        {
            *req.uri_mut() = uri;
        }
        if let Some(instance_match) = self.router.find(req.method(), req.uri()) {
            let found_instance = instance_match.handler();
            // One permit for the matched endpoint's runtime, before the body is read. An
            // unroutable request takes none, so a flood of 404s cannot shed real traffic.
            let (v8_admission, wasm_guard) = if found_instance.js_runtime == WebhookJsRuntime::V8 {
                let admission = found_instance
                    .v8_executor
                    .try_admit(crate::v8_executor::V8Workload::Webhook)
                    .map_err(|_| HandleRequestError::InstanceLimitReached)?;
                (Some(admission), None)
            } else if let Some(cell) = &wasm_cell {
                let permit = cell
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| HandleRequestError::InstanceLimitReached)?;
                (None, Some(permit))
            } else {
                (None, None)
            };
            let found_instance = found_instance.build(&self.log_forwarder_sender);
            let incoming_request = IncomingRequest {
                received_at: self.clock_fn.now(),
                method: req.method().to_string(),
                uri: absolute_request_url(req.uri(), req.headers()),
            };
            // Nothing appends to the execution after the request timeout and the stream duration.
            let lock_expires_at = incoming_request.received_at
                + self.request_timeout
                + self.max_stream_duration
                + WEBHOOK_LOCK_SLACK;
            let run_id = RunId::generate();
            let stdout = found_instance.stdout.as_ref().map(|stdoutput| {
                stdoutput.build(&ExecutionId::TopLevel(self.execution_id), run_id)
            });
            let stderr = found_instance.stderr.as_ref().map(|stdoutput| {
                stdoutput.build(&ExecutionId::TopLevel(self.execution_id), run_id)
            });
            let mut store = WebhookEndpointCtx::new(
                self.deployment_id,
                self.policy_event_id,
                self.max_persisted_value_size_bytes,
                &found_instance.config,
                instance_match.handler().resolved_imports_json.as_deref(),
                &self.engine,
                self.clock_fn,
                self.sleep,
                self.db_pool,
                self.fn_registry,
                instance_match.params().iter(),
                self.execution_id,
                request_span.clone(),
                incoming_request,
                self.persist_on_outbound_http,
                self.connection_drop_watcher,
                self.server_termination_watcher,
                stdout,
                stderr,
                run_id,
                self.executor_id,
                lock_expires_at,
                found_instance.logs_storage_config.clone(),
            );
            if found_instance.js_runtime == WebhookJsRuntime::V8 {
                let ctx = store.into_data();
                let route_params = instance_match
                    .params()
                    .iter()
                    .map(|(key, val)| (key.to_owned(), val.to_owned()))
                    .collect();
                return handle_native_v8_request(
                    req,
                    ctx,
                    route_params,
                    found_instance.config.clone(),
                    instance_match
                        .handler()
                        .native_v8_imports
                        .clone()
                        .expect("V8 JS webhooks are linked with native imports"),
                    v8_admission.expect("admitted above for a native V8 endpoint"),
                    found_instance.v8_executor.clone(),
                    webhook_tasks,
                    request_deadline,
                    stream_expired,
                )
                .await;
            }
            match found_instance
                .proxy_pre
                .as_deref()
                .expect("WASM webhooks are linked with a proxy")
            {
                WebhookProxyPre::P2(proxy_pre) => {
                    let (guest_sender, guest_receiver) = tokio::sync::oneshot::channel();
                    let (sender, receiver) = tokio::sync::oneshot::channel();
                    let scheme = match req.uri().scheme_str() {
                        None | Some("http") => Scheme::Http,
                        Some("https") => Scheme::Https,
                        Some(other) => Scheme::Other(other.to_owned()),
                    };
                    let req = store
                        .data_mut()
                        .http()
                        .new_incoming_request(scheme, req)
                        .map_err(|err| HandleRequestError::IncomingRequestError(err.into()))?;
                    let out = store
                        .data_mut()
                        .http()
                        .new_response_outparam(guest_sender)
                        .map_err(|err| HandleRequestError::ResponseCreationError(err.into()))?;
                    let proxy = proxy_pre
                        .instantiate_async(&mut store)
                        .await
                        .map_err(|err| HandleRequestError::InstantiationError(err.into()))?;
                    let task = utils::spawn::spawn_named("webhook_request", {
                        let assigned_fuel = found_instance.config.fuel;
                        let mut server_termination =
                            store.data().server_termination_watcher.clone();
                        webhook_tasks.track_future(async move {
                            let _wasm_guard = wasm_guard;
                            let clock_fn = store.data().clock_fn.clone_box();
                            let (reserved_tx, mut reserved_rx) =
                                tokio::sync::oneshot::channel::<String>();
                            let forward = async move {
                                let response = guest_receiver.await.ok()?;
                                if let Ok(response) = &response
                                    && let Some(reason) = reserved_response_header(
                                        response.headers().keys().map(hyper::header::HeaderName::as_str),
                                    )
                                {
                                    // Dropping `sender` fails the request with the execution's error.
                                    let _ = reserved_tx.send(reason.clone());
                                    return Some(ResponseTrace {
                                        finished_at: clock_fn.now(),
                                        status: Err(reason),
                                    });
                                }
                                let status = match &response {
                                    Ok(response) => Ok(response.status().as_u16()),
                                    Err(code) => Err(code.to_string()),
                                };
                                let _ = sender.send(response);
                                Some(ResponseTrace {
                                    finished_at: clock_fn.now(),
                                    status,
                                })
                            };
                            let call = proxy
                                .wasi_http_incoming_handler()
                                .call_handle(&mut store, req, out);
                            let (result, http_response) = run_forwarding_response(
                                async {
                                    tokio::select! {
                                        result = call => result,
                                        Ok(reason) = &mut reserved_rx => Err(wasmtime::format_err!("{reason}")),
                                        Ok(()) = stream_expired.changed() => Ok(()),
                                        _ = server_termination.changed() => Err(wasmtime::format_err!("server shutdown requested")),
                                    }
                                },
                                forward,
                            )
                            .await;
                            // The guest may return before the rejected head is seen in the select.
                            let result = match reserved_rx.try_recv() {
                                Ok(reason) => Err(wasmtime::format_err!("{reason}")),
                                Err(_) => result,
                            };
                            let result = result.inspect_err(|err| {
                                debug!("Webhook instance finished with error: {err:?}");
                            });
                            let ctx = store.into_data();
                            ctx.close(result, assigned_fuel, http_response).await
                        }
                        .instrument(request_span))
                    });
                    match receiver.await {
                        Ok(Ok(resp)) => Ok(resp),
                        Ok(Err(err)) => Err(HandleRequestError::ErrorCode(err)),
                        Err(_) => {
                            let err = match task.await {
                                Ok(result) => result.expect_err(
                                    "if the receiver has an error, the task must have failed",
                                ),
                                Err(err) => err.into(),
                            };
                            info!("Webhook task ended with ExecutionError - {err:?}");
                            Err(HandleRequestError::ExecutionError(err.into()))
                        }
                    }
                }
                WebhookProxyPre::P3(proxy_pre) => {
                    let proxy = proxy_pre
                        .instantiate_async(&mut store)
                        .await
                        .map_err(|err| HandleRequestError::InstantiationError(err.into()))?;
                    // Unlike P2, wasmtime does not fall back to the `Host` header.
                    if let Some(uri) = absolute_uri(req.uri(), req.headers()) {
                        *req.uri_mut() = uri;
                    }
                    let (req, request_io) = wasmtime_wasi_http::p3::Request::from_http(
                        store.data_mut().http().hooks,
                        req,
                    );
                    let (sender, receiver) = tokio::sync::oneshot::channel();
                    // Like P2, the store lives in a task so the guest keeps streaming the
                    // body after the headers are returned.
                    let task = utils::spawn::spawn_named("webhook_request", {
                        let assigned_fuel = found_instance.config.fuel;
                        let mut server_termination =
                            store.data().server_termination_watcher.clone();
                        webhook_tasks.track_future(async move {
                            let _wasm_guard = wasm_guard;
                            let clock_fn = store.data().clock_fn.clone_box();
                            let mut http_response = None;
                            let run = store.run_concurrent(async |accessor| {
                                let response = async {
                                    let response =
                                        proxy.handle(accessor, req).await?.map_err(|err| {
                                            wasmtime::format_err!(
                                                "WASIp3 HTTP handler failed: {err:?}"
                                            )
                                        })?;
                                    let response = accessor.with(|store| {
                                        response.into_http(store, async { Ok(()) })
                                    })?;
                                    if let Some(reason) = reserved_response_header(
                                        response.headers().keys().map(hyper::header::HeaderName::as_str),
                                    ) {
                                        http_response = Some(ResponseTrace {
                                            finished_at: clock_fn.now(),
                                            status: Err(reason.clone()),
                                        });
                                        return Err(wasmtime::format_err!("{reason}"));
                                    }
                                    http_response = Some(ResponseTrace {
                                        finished_at: clock_fn.now(),
                                        status: Ok(response.status().as_u16()),
                                    });
                                    let (body_done_sender, body_done) =
                                        tokio::sync::oneshot::channel::<()>();
                                    let response = response.map(|body| {
                                        UnsyncBoxBody::new(NotifyOnDropBody {
                                            body,
                                            _done: body_done_sender,
                                        })
                                    });
                                    // A dropped receiver drops the body, which ends the wait below.
                                    let _ = sender.send(response);
                                    // Keep the event loop alive until hyper drops the body.
                                    let _ = body_done.await;
                                    wasmtime::Result::Ok(())
                                };
                                let ((), ()) = futures_util::try_join!(response, async {
                                    request_io.await.map_err(wasmtime::Error::from)
                                })?;
                                wasmtime::Result::Ok(())
                            });
                            let result = tokio::select! {
                                result = run => result.flatten(),
                                Ok(()) = stream_expired.changed() => Ok(()),
                                _ = server_termination.changed() => Err(wasmtime::format_err!("server shutdown requested")),
                            }
                            .inspect_err(|err| {
                                debug!("Webhook instance finished with error: {err:?}");
                            });
                            let ctx = store.into_data();
                            ctx.close(result, assigned_fuel, http_response).await
                        }
                        .instrument(request_span))
                    });
                    if let Ok(resp) = receiver.await {
                        return Ok(resp);
                    }
                    let err = match task.await {
                        Ok(result) => result
                            .expect_err("if the receiver has an error, the task must have failed"),
                        Err(err) => err.into(),
                    };
                    info!("Webhook task ended with ExecutionError - {err:?}");
                    Err(HandleRequestError::ExecutionError(err.into()))
                }
            }
        } else {
            Err(HandleRequestError::RouteNotFound)
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn handle_native_v8_request(
    req: hyper::Request<hyper::body::Incoming>,
    mut ctx: WebhookEndpointCtx,
    route_params: Vec<(String, String)>,
    config: Arc<WebhookEndpointConfig>,
    imports: Arc<NativeV8Imports>,
    admission: crate::v8_executor::V8Admission,
    v8_executor: crate::v8_executor::V8Executor,
    webhook_tasks: TaskTracker,
    request_deadline: tokio::time::Instant,
    mut stream_expired: watch::Receiver<()>,
) -> Result<hyper::Response<HyperOutgoingBody>, HandleRequestError> {
    use crate::webhook::native_v8_webhook_runtime::{
        NativeRequest, NativeWebhookFailure, execute, into_hyper_response,
    };
    let js_config = config
        .js_config
        .clone()
        .expect("native V8 is only selected for JavaScript webhooks");
    let (parts, body) = req.into_parts();
    let body = http_body_util::BodyExt::collect(body)
        .await
        .map_err(|err| HandleRequestError::IncomingRequestError(err.into()))?
        .to_bytes();
    let url = absolute_request_url(&parts.uri, &parts.headers);
    let request = NativeRequest {
        method: parts.method.to_string(),
        url,
        // Strip forbidden headers before the guest sees them, mirroring wasmtime's
        // inbound handling so a guest that forwards `request.headers` stays valid.
        headers: parts
            .headers
            .iter()
            .filter(|(name, _)| !crate::http_hooks::is_forbidden_header(name.as_str()))
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.to_string(), value.to_owned()))
            })
            .collect(),
        body: String::from_utf8_lossy(&body).into_owned(),
    };
    let mut env = config
        .env_vars
        .iter()
        .map(|value| (value.key.clone(), value.val.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    for name in config.exposed_secrets.iter() {
        if let Some(value) = config.secrets.secret_lookup(name) {
            env.insert(name.clone(), value.expose_secret().to_owned());
        }
    }
    let (http_policy, placeholders) = crate::policy_builder::build_http_policy_native(
        &config.allowed_hosts,
        &config.global_http_config,
        config.secrets.as_ref(),
    );
    ctx.http_hooks.http_policy = http_policy;
    env.extend(placeholders);
    env.extend(route_params);
    let mut connection_drop_watcher = ctx.connection_drop_watcher.clone();
    let mut server_termination_watcher = ctx.server_termination_watcher.clone();
    let clock_fn = ctx.clock_fn.clone_box();
    let handle = tokio::runtime::Handle::current();
    let max_heap_size = v8_executor.max_heap_size(crate::v8_executor::V8Workload::Webhook);
    let (isolate_tx, isolate_rx) = tokio::sync::oneshot::channel();
    let (stream_tx, mut stream_rx) = tokio::sync::oneshot::channel();
    let execution_stream_expired = stream_expired.clone();
    let mut task = tokio::spawn(async move {
        admission
            .run(move || async move {
                let result = execute(
                    &js_config,
                    &imports,
                    request,
                    env,
                    &mut ctx,
                    handle,
                    isolate_tx,
                    stream_tx,
                    max_heap_size,
                    request_deadline,
                    execution_stream_expired,
                )
                .await;
                (result, ctx)
            })
            .await
    });
    // Outlives a dropped request future (client disconnect, request timeout) to always close the execution.
    let tracker = webhook_tasks.clone();
    let supervisor = async move {
        struct TerminateOnDrop(Option<deno_core::v8::IsolateHandle>);
        impl Drop for TerminateOnDrop {
            fn drop(&mut self) {
                if let Some(isolate) = &self.0 {
                    isolate.terminate_execution();
                }
            }
        }
        let mut termination_guard = TerminateOnDrop(isolate_rx.await.ok());
        enum End<T> {
            Complete(T),
            Streaming(hyper::Response<HyperOutgoingBody>),
            Interrupted,
            Timeout,
        }
        let end = tokio::select! {
            // Before `task`: a short streamed response may finish together with the isolate.
            biased;
            Ok(response) = &mut stream_rx => End::Streaming(response),
            result = &mut task => End::Complete(result),
            _ = connection_drop_watcher.changed() => End::Interrupted,
            _ = server_termination_watcher.changed() => End::Interrupted,
            () = tokio::time::sleep_until(request_deadline) => End::Timeout,
        };
        let (result, ctx) = match end {
            End::Streaming(response) => {
                // The isolate keeps writing the body; finish the execution once it is done.
                let fuel = config.fuel;
                let http_response = ResponseTrace {
                    finished_at: clock_fn.now(),
                    status: Ok(response.status().as_u16()),
                };
                tracker.spawn(
                    async move {
                        enum StreamEnd<T> {
                            Complete(T),
                            ClientGone,
                            Shutdown,
                        }
                        let end = tokio::select! {
                            result = &mut task => StreamEnd::Complete(result),
                            Ok(()) = stream_expired.changed() => StreamEnd::ClientGone,
                            _ = connection_drop_watcher.changed() => StreamEnd::ClientGone,
                            _ = server_termination_watcher.changed() => StreamEnd::Shutdown,
                        };
                        let (result, close_result) = match end {
                            StreamEnd::Complete(result) => {
                                let result =
                                    result.expect("native V8 webhook supervisor task panicked");
                                let close_result = result
                                    .as_ref()
                                    .ok()
                                    .map(|(result, _)| native_close_result(result));
                                (result, close_result)
                            }
                            StreamEnd::ClientGone | StreamEnd::Shutdown => {
                                if let Some(isolate) = &termination_guard.0 {
                                    isolate.terminate_execution();
                                }
                                let close_result = if matches!(end, StreamEnd::Shutdown) {
                                    Err(wasmtime::Error::msg("server shutdown requested"))
                                } else {
                                    Ok(())
                                };
                                let result = task
                                    .await
                                    .expect("native V8 webhook supervisor task panicked");
                                (result, Some(close_result))
                            }
                        };
                        termination_guard.0.take();
                        match result {
                            Ok((_, ctx)) => {
                                let close_result =
                                    close_result.expect("set when the task succeeded");
                                if let Err(err) =
                                    ctx.close(close_result, fuel, Some(http_response)).await
                                {
                                    warn!("Cannot finish the streamed webhook execution: {err:?}");
                                }
                            }
                            Err(err) => warn!("Streamed webhook execution failed: {err:?}"),
                        }
                    }
                    .instrument(Span::current()),
                );
                return Ok(response);
            }
            End::Complete(result) => result
                .expect("native V8 webhook supervisor task panicked")
                .map_err(|err| HandleRequestError::ExecutionError(Box::new(err)))?,
            End::Interrupted => {
                if let Some(isolate) = &termination_guard.0 {
                    isolate.terminate_execution();
                }
                task.await
                    .expect("native V8 webhook supervisor task panicked")
                    .map_err(|err| HandleRequestError::ExecutionError(Box::new(err)))?
            }
            End::Timeout => {
                if let Some(isolate) = &termination_guard.0 {
                    isolate.terminate_execution();
                }
                let (_, ctx) = task
                    .await
                    .expect("native V8 webhook supervisor task panicked")
                    .map_err(|err| HandleRequestError::ExecutionError(Box::new(err)))?;
                ctx.close(
                    Err(wasmtime::Error::msg("webhook request deadline reached")),
                    config.fuel,
                    None,
                )
                .await
                .map_err(|_| HandleRequestError::Timeout)?;
                return Err(HandleRequestError::Timeout);
            }
        };
        termination_guard.0 = None;
        let http_response = match &result {
            Ok(Some(response)) => Some(ResponseTrace {
                finished_at: clock_fn.now(),
                status: Ok(response.status),
            }),
            _ => None,
        };
        ctx.close(native_close_result(&result), config.fuel, http_response)
            .await
            .map_err(|err| match &result {
                Err(NativeWebhookFailure::Timeout) => HandleRequestError::Timeout,
                _ => HandleRequestError::ExecutionError(err.into()),
            })?;
        match result {
            Ok(Some(response)) => into_hyper_response(response)
                .map_err(|err| HandleRequestError::ResponseCreationError(err.into())),
            Ok(None) => Err(HandleRequestError::ResponseCreationError(
                "streamed response was not delivered".into(),
            )),
            Err(NativeWebhookFailure::CannotInstantiate(reason)) => Err(
                HandleRequestError::InstantiationError(std::io::Error::other(reason).into()),
            ),
            Err(NativeWebhookFailure::Execution(reason)) => Err(
                HandleRequestError::ExecutionError(std::io::Error::other(reason).into()),
            ),
            Err(NativeWebhookFailure::Timeout) => Err(HandleRequestError::Timeout),
        }
    };
    utils::spawn::spawn_named(
        "webhook_v8_supervisor",
        webhook_tasks.track_future(supervisor.instrument(Span::current())),
    )
    .await
    .expect("native V8 webhook supervisor panicked")
}
/// Runs a `WASIp2` guest while `forward` relays its response head to the client.
/// The head is set synchronously by the guest, so it is either relayed or missing once the guest returns.
async fn run_forwarding_response<T>(
    call: impl Future<Output = T>,
    forward: impl Future<Output = Option<ResponseTrace>>,
) -> (T, Option<ResponseTrace>) {
    use futures_util::FutureExt as _;
    let mut call = std::pin::pin!(call);
    let mut forward = std::pin::pin!(forward);
    let mut forwarded = None;
    let result = loop {
        select! {
            result = &mut call => break result,
            response = &mut forward, if forwarded.is_none() => forwarded = Some(response),
        }
    };
    let http_response = match forwarded {
        Some(response) => response,
        None => forward.now_or_never().flatten(),
    };
    (result, http_response)
}

fn native_close_result(
    result: &Result<
        Option<crate::webhook::native_v8_webhook_runtime::NativeResponse>,
        crate::webhook::native_v8_webhook_runtime::NativeWebhookFailure,
    >,
) -> Result<(), wasmtime::Error> {
    use crate::webhook::native_v8_webhook_runtime::NativeWebhookFailure;
    match result {
        Ok(_) => Ok(()),
        Err(err) => Err(wasmtime::Error::msg(match err {
            NativeWebhookFailure::CannotInstantiate(reason)
            | NativeWebhookFailure::Execution(reason) => reason.clone(),
            NativeWebhookFailure::Timeout => "webhook request deadline reached".into(),
        })),
    }
}

/// Drops client-sent `Obelisk-*` headers so the component only sees the ones Obelisk adds.
fn strip_reserved_headers(headers: &mut hyper::HeaderMap) {
    let reserved: Vec<_> = headers
        .keys()
        .filter(|name| crate::http_request_policy::is_reserved_header(name.as_str()))
        .cloned()
        .collect();
    for name in reserved {
        headers.remove(name);
    }
}

/// The error recorded when a webhook response sets a header reserved for Obelisk.
pub(super) fn reserved_response_header<'a>(names: impl Iterator<Item = &'a str>) -> Option<String> {
    crate::http_request_policy::find_reserved_header(names).map(|header| {
        format!(
            "webhook response sets header `{header}`; `Obelisk-*` headers are reserved for Obelisk"
        )
    })
}

#[derive(Debug, thiserror::Error)]
pub enum HandleRequestError {
    #[error("incoming request error: {0}")]
    IncomingRequestError(StdError),
    #[error("response creation error: {0}")]
    ResponseCreationError(StdError),
    #[error("instantiation error: {0}")]
    InstantiationError(StdError),
    #[error("error code: {0}")]
    ErrorCode(wasmtime_wasi_http::p2::bindings::http::types::ErrorCode),
    #[error("execution error: {0}")]
    ExecutionError(StdError),
    #[error("route not found")]
    RouteNotFound,
    #[error("instance limit reached")]
    InstanceLimitReached,
    #[error("timeout")]
    Timeout,
}

fn execution_id_into_val(execution_id: &ExecutionId) -> Val {
    Val::Record(vec![(
        "id".to_string(),
        Val::String(execution_id.to_string()),
    )])
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::{
        RunnableComponent,
        engines::{EngineConfig, Engines},
    };

    use super::MethodAwareRouter;
    use assert_matches::assert_matches;
    use concepts::ComponentType;
    use hyper::{Method, Uri};

    pub(crate) fn compile_webhook(wasm_path: &str) -> RunnableComponent {
        let engine = Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
        RunnableComponent::new(wasm_path, &engine, ComponentType::WebhookEndpoint).unwrap()
    }

    async fn assert_wasip3_webhook_links_as_http_service(wasm_file: &str) {
        use crate::http_hooks::ConfigSectionHint;
        use crate::testing_fn_registry::TestingFnRegistry;
        use crate::webhook::webhook_trigger::{
            WebhookEndpointCompiled, WebhookEndpointConfig, WebhookProxyPre,
        };
        use concepts::component_id::ComponentDigest;
        use concepts::{ComponentId, StrVariant};
        use std::sync::Arc;

        let engine = Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
        let runnable_component =
            RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint).unwrap();
        let component_id = ComponentId::new(
            ComponentType::WebhookEndpoint,
            StrVariant::empty(),
            ComponentDigest(
                utils::sha256sum::calculate_sha256_file(wasm_file)
                    .await
                    .unwrap()
                    .0,
            ),
        )
        .unwrap();
        let linked = WebhookEndpointCompiled::new(
            WebhookEndpointConfig {
                memory: None,
                component_id,
                forward_stdout: None,
                forward_stderr: None,
                env_vars: Arc::from([]),
                exposed_secrets: Arc::from([]),
                fuel: None,
                backtrace_persist: false,
                subscription_interruption: None,
                logs_store_min_level: None,
                allowed_hosts: Arc::from([]),
                global_http_config: crate::http_request_policy::GlobalHttpConfig::default(),
                secrets: Arc::new(crate::http_request_policy::NoSecrets),
                js_config: None,
                config_section_hint: ConfigSectionHint::WebhookEndpointWasm,
            },
            runnable_component,
        )
        .unwrap()
        .link(
            &engine,
            TestingFnRegistry::new_from_components(vec![]).as_ref(),
        )
        .unwrap();

        assert!(matches!(
            linked.proxy_pre.as_deref(),
            Some(WebhookProxyPre::P3(_))
        ));
    }

    #[tokio::test]
    async fn wasip3_webhook_links_as_http_service() {
        assert_wasip3_webhook_links_as_http_service(
            test_programs_wasip3_webhook_builder::TEST_PROGRAMS_WASIP3_WEBHOOK,
        )
        .await;
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum WasmStreamEnd {
        Complete,
        Limited,
        /// The response declares a `Content-Length` it never reaches.
        LimitedSized,
    }

    struct WasmWebhookServer {
        server: tokio::task::JoinHandle<Result<(), super::WebhookServerError>>,
        server_addr: std::net::SocketAddr,
        webhook_tasks: tokio_util::task::TaskTracker,
        db_close: db_tests::DbPoolCloseableWrapper,
        _db_guard: db_tests::DbGuard,
        _server_termination_sender: tokio::sync::watch::Sender<()>,
        _state_sender: tokio::sync::watch::Sender<std::sync::Arc<super::WebhookServerState>>,
    }

    async fn start_wasm_webhook_server(
        p3: bool,
        max_stream_duration: std::time::Duration,
        public_url: Option<&str>,
    ) -> WasmWebhookServer {
        use crate::http_hooks::ConfigSectionHint;
        use crate::testing_fn_registry::TestingFnRegistry;
        use crate::webhook::public_origin::PublicOrigin;
        use crate::webhook::webhook_trigger::{
            self, WebhookEndpointCompiled, WebhookEndpointConfig, WebhookServerState,
        };
        use concepts::component_id::ComponentDigest;
        use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;
        use concepts::time::{ClockFn, TokioSleep};
        use concepts::{ComponentId, StrVariant};
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio::sync::{mpsc, watch};

        let wasm_file = if p3 {
            test_programs_wasip3_webhook_builder::TEST_PROGRAMS_WASIP3_WEBHOOK
        } else {
            test_programs_stream_webhook_builder::TEST_PROGRAMS_STREAM_WEBHOOK
        };
        let engine = Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
        let fn_registry = TestingFnRegistry::new_from_components(vec![]);
        let instance = WebhookEndpointCompiled::new(
            WebhookEndpointConfig {
                memory: None,
                component_id: ComponentId::new(
                    ComponentType::WebhookEndpoint,
                    StrVariant::empty(),
                    ComponentDigest(
                        utils::sha256sum::calculate_sha256_file(wasm_file)
                            .await
                            .unwrap()
                            .0,
                    ),
                )
                .unwrap(),
                forward_stdout: None,
                forward_stderr: None,
                env_vars: Arc::from([]),
                exposed_secrets: Arc::from([]),
                fuel: None,
                backtrace_persist: false,
                subscription_interruption: None,
                logs_store_min_level: None,
                allowed_hosts: Arc::from([]),
                global_http_config: crate::http_request_policy::GlobalHttpConfig::default(),
                secrets: Arc::new(crate::http_request_policy::NoSecrets),
                js_config: None,
                config_section_hint: ConfigSectionHint::WebhookEndpointWasm,
            },
            RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint).unwrap(),
        )
        .unwrap()
        .link(&engine, fn_registry.as_ref())
        .unwrap();
        let mut router = MethodAwareRouter::default();
        router.add(Some(Method::POST), "/echo", instance.clone());
        router.add(Some(Method::POST), "/sized-echo", instance.clone());
        router.add(Some(Method::GET), "/url", instance);
        let (db_guard, db_pool, db_close) = db_tests::Database::Sqlite.set_up().await;
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_addr = tcp_listener.local_addr().unwrap();
        let (server_termination_sender, server_termination_watcher) = watch::channel(());
        let (state_sender, state_watcher) = watch::channel(Arc::new(WebhookServerState {
            deployment_id: DEPLOYMENT_ID_DUMMY,
            policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
            router: Arc::new(router),
            fn_registry,
            max_persisted_value_size_bytes: 1024,
            request_timeout: Duration::from_secs(30),
            max_stream_duration,
            persist_on_outbound_http: false,
        }));
        let (log_sender, _log_receiver) = mpsc::channel(1);
        let webhook_tasks = tokio_util::task::TaskTracker::new();
        let server = tokio::spawn(webhook_trigger::server(
            "test".to_string(),
            tcp_listener,
            engine,
            state_watcher,
            log_sender,
            db_pool,
            test_utils::sim_clock::SimClock::default().clone_box(),
            Arc::new(TokioSleep),
            None,
            server_termination_watcher,
            utils::http_activity::HttpActivity::default(),
            None,
            public_url.map(|url| Arc::new(PublicOrigin::parse(url).unwrap())),
            webhook_tasks.clone(),
        ));
        WasmWebhookServer {
            server,
            server_addr,
            webhook_tasks,
            db_close,
            _db_guard: db_guard,
            _server_termination_sender: server_termination_sender,
            _state_sender: state_sender,
        }
    }

    const PUBLIC_URL: &str = "https://app.example";

    /// Sends HTTP/1.1 and HTTP/2 requests to `/url`, answered with the request URL, to a server with [`PUBLIC_URL`].
    async fn assert_request_urls(server_addr: std::net::SocketAddr) {
        use hyper_util::rt::{TokioExecutor, TokioIo};

        for (host, expected) in [
            ("app.example", "https://app.example/url?a=b"),
            ("app.example:9091", "http://app.example:9091/url?a=b"),
        ] {
            let response = reqwest::Client::new()
                .get(format!("http://{server_addr}/url?a=b"))
                .header(hyper::header::HOST, host)
                .send()
                .await
                .unwrap();
            assert_eq!(response.text().await.unwrap(), expected);
        }

        // HTTP/2 carries the URL as `:scheme` and `:authority`.
        let stream = tokio::net::TcpStream::connect(server_addr).await.unwrap();
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        let connection = tokio::spawn(connection);
        for (url, expected) in [
            ("http://app.example/url?a=b", "https://app.example/url?a=b"),
            (
                "http://other.example/url?a=b",
                "http://other.example/url?a=b",
            ),
            (
                "https://other.example/url?a=b",
                "https://other.example/url?a=b",
            ),
        ] {
            let request = hyper::Request::get(url)
                .body(http_body_util::Empty::<hyper::body::Bytes>::new())
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .unwrap()
                .to_bytes();
            assert_eq!(body, expected);
        }
        connection.abort();
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn wasm_webhook_request_url_uses_public_scheme(#[values(false, true)] p3: bool) {
        use concepts::storage::DbPoolCloseable;

        test_utils::set_up();
        let server =
            start_wasm_webhook_server(p3, std::time::Duration::from_secs(600), Some(PUBLIC_URL))
                .await;
        assert_request_urls(server.server_addr).await;
        server.server.abort();
        server.db_close.close().await;
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn wasm_webhook_streams_response_body(
        #[values(
            WasmStreamEnd::Complete,
            WasmStreamEnd::Limited,
            WasmStreamEnd::LimitedSized
        )]
        end: WasmStreamEnd,
        #[values(false, true)] p3: bool,
    ) {
        use concepts::storage::DbPoolCloseable;
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        // Read until `needle` shows up, failing if the server holds the body back.
        async fn read_until(stream: &mut TcpStream, received: &mut Vec<u8>, needle: &str) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !String::from_utf8_lossy(received).contains(needle) {
                    let mut buf = [0; 1024];
                    let n = stream.read(&mut buf).await.unwrap();
                    assert_ne!(0, n, "connection closed before {needle:?}");
                    received.extend_from_slice(&buf[..n]);
                }
            })
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {needle:?}"));
        }

        test_utils::set_up();
        let limited = end != WasmStreamEnd::Complete;
        let max_stream_duration = if limited {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(600)
        };
        // Bound first, so that the fields not listed below live until the end of the test.
        let wasm_server = start_wasm_webhook_server(p3, max_stream_duration, None).await;
        let WasmWebhookServer {
            server,
            server_addr,
            webhook_tasks,
            db_close,
            ..
        } = wasm_server;

        let mut stream = TcpStream::connect(server_addr).await.unwrap();
        let path = if end == WasmStreamEnd::LimitedSized {
            "/sized-echo"
        } else {
            "/echo"
        };
        stream
            .write_all(
                format!(
                    "POST {path} HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n\
                     b\r\nfirst-chunk\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut received = Vec::new();
        // The request body is still open, so a buffering server cannot answer yet.
        read_until(&mut stream, &mut received, "first-chunk").await;
        assert!(String::from_utf8_lossy(&received).starts_with("HTTP/1.1 200"));
        if limited {
            let declares_length = String::from_utf8_lossy(&received)
                .to_lowercase()
                .contains("content-length: 1000\r\n");
            assert_eq!(declares_length, end == WasmStreamEnd::LimitedSized);
            // An expired stream is truncated, so the connection is aborted.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let mut buf = [0; 1024];
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => received.extend_from_slice(&buf[..n]),
                    }
                }
            })
            .await
            .expect("connection must be aborted when the stream limit expires");
            let body_start = received.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            if declares_length {
                assert!(received.len() - body_start < 1000);
            } else {
                assert!(
                    !received.ends_with(b"\r\n0\r\n\r\n"),
                    "a truncated chunked body must not carry the final chunk"
                );
            }
            // The guest stops and its execution closes.
            webhook_tasks.close();
            tokio::time::timeout(Duration::from_secs(10), webhook_tasks.wait())
                .await
                .expect("the webhook task must end when the stream limit expires");
            server.abort();
            db_close.close().await;
            return;
        }
        stream
            .write_all(b"c\r\nsecond-chunk\r\n0\r\n\r\n")
            .await
            .unwrap();
        read_until(&mut stream, &mut received, "second-chunk").await;
        read_until(&mut stream, &mut received, "\r\n0\r\n\r\n").await;

        server.abort();
        db_close.close().await;
    }

    pub(crate) mod fibo {
        use super::*;
        use crate::activity::activity_worker::test::compile_activity;
        use crate::activity::activity_worker::tests::new_activity_fibo;
        use crate::activity::cancel_registry::CancelRegistry;
        use crate::engines::{EngineConfig, Engines};
        use crate::http_hooks::ConfigSectionHint;
        use crate::http_request_policy::{AllowedHostConfig, HostPattern, MethodsPattern};
        use crate::std_output_stream::StdOutputConfig;
        use crate::testing_fn_registry::TestingFnRegistry;
        use crate::webhook::webhook_trigger::{
            self, WebhookEndpointCompiled, WebhookEndpointConfig, WebhookServerError,
            WebhookServerState,
        };
        use crate::workflow::workflow_worker::JoinNextBlockingStrategy;
        use crate::workflow::workflow_worker::test::compile_workflow;
        use crate::workflow::workflow_worker::tests::{FIBOA_WORKFLOW_FFQN, new_workflow_fibo};
        use concepts::component_id::ComponentDigest;
        use concepts::prefixed_ulid::{DEPLOYMENT_ID_DUMMY, RunId};
        use concepts::storage::DbPoolCloseable;
        use concepts::time::ClockFn;
        use concepts::time::TokioSleep;
        use concepts::{ComponentId, ComponentType, Params, StrVariant};
        use concepts::{ExecutionId, storage::DbPool};
        use db_tests::{Database, DbGuard, DbPoolCloseableWrapper};
        use executor::executor::{ExecTask, LockingStrategy};
        use rstest::rstest;
        use serde_json::json;
        use std::net::SocketAddr;
        use std::str::FromStr;
        use std::sync::Arc;
        use std::time::Duration;
        use test_db_macro::expand_enum_database;
        use test_utils::sim_clock::SimClock;
        use tokio::net::TcpListener;
        use tokio::sync::{mpsc, watch};
        use tracing::info;
        use utils::sha256sum::calculate_sha256_file;

        const MAX_PERSISTED_VALUE_SIZE_BYTES: u64 = 23_456;

        struct SetUpFiboWebhook {
            #[expect(dead_code)]
            set: tokio::task::JoinSet<Result<(), WebhookServerError>>,
            #[expect(dead_code)]
            guard: DbGuard,
            db_pool: Arc<dyn DbPool>,
            server_addr: SocketAddr,
            activity_exec: ExecTask,
            #[expect(dead_code)]
            activity_close_tx: tokio::sync::watch::Sender<bool>,
            workflow_exec: ExecTask,
            #[expect(dead_code)]
            workflow_close_tx: tokio::sync::watch::Sender<bool>,
            sim_clock: SimClock,
            db_close: DbPoolCloseableWrapper,
            #[expect(dead_code)]
            server_termination_sender: watch::Sender<()>,
            wh_server_state_sender: watch::Sender<Arc<WebhookServerState>>,
        }

        impl SetUpFiboWebhook {
            async fn new(
                db: db_tests::Database,
                locking_strategy: LockingStrategy,
            ) -> SetUpFiboWebhook {
                Self::new_with_wasm_cell(db, locking_strategy, None).await
            }

            async fn new_with_wasm_cell(
                db: db_tests::Database,
                locking_strategy: LockingStrategy,
                wasm_cell: Option<Arc<tokio::sync::Semaphore>>,
            ) -> SetUpFiboWebhook {
                let addr = SocketAddr::from(([127, 0, 0, 1], 0));
                let sim_clock = SimClock::default();
                let (guard, db_pool, db_close) = db.set_up().await;
                let (activity_exec, activity_close_tx) = new_activity_fibo(
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    TokioSleep,
                    locking_strategy,
                )
                .await;

                let (workflow_runnable, workflow_component_id) = compile_workflow(
                    test_programs_fibo_workflow_builder::TEST_PROGRAMS_FIBO_WORKFLOW,
                )
                .await;

                let fn_registry = TestingFnRegistry::new_from_components(vec![
                    compile_activity(
                        test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY,
                    )
                    .await,
                    (workflow_runnable, workflow_component_id),
                ]);
                let cancel_registry = CancelRegistry::new();
                let engine =
                    Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
                let (workflow_exec, workflow_close_tx) = new_workflow_fibo(
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    JoinNextBlockingStrategy::Interrupt,
                    &fn_registry,
                    cancel_registry,
                    locking_strategy,
                )
                .await;
                let (db_forwarder_sender, _) = mpsc::channel(1);
                let wasm_file = test_programs_fibo_webhook_builder::TEST_PROGRAMS_FIBO_WEBHOOK;
                let router = {
                    let runnable_component =
                        RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                            .unwrap();
                    let instance = WebhookEndpointCompiled::new(
                        WebhookEndpointConfig {
                            memory: None,
                            component_id: ComponentId::new(
                                ComponentType::WebhookEndpoint,
                                StrVariant::empty(),
                                ComponentDigest(calculate_sha256_file(wasm_file).await.unwrap().0),
                            )
                            .unwrap(),
                            forward_stdout: Some(StdOutputConfig::Stdout),
                            forward_stderr: Some(StdOutputConfig::Stdout),
                            env_vars: Arc::from([]),
                            exposed_secrets: Arc::from([]),
                            fuel: None,
                            backtrace_persist: false,
                            subscription_interruption: None,
                            logs_store_min_level: None,
                            allowed_hosts: Arc::from([]),
                            global_http_config:
                                crate::http_request_policy::GlobalHttpConfig::default(),
                            secrets: Arc::new(crate::http_request_policy::NoSecrets),
                            js_config: None,
                            config_section_hint: ConfigSectionHint::WebhookEndpointWasm,
                        },
                        runnable_component,
                    )
                    .unwrap()
                    .link(&engine, fn_registry.as_ref())
                    .unwrap();
                    let mut router = MethodAwareRouter::default();
                    router.add(Some(Method::GET), "/fibo/:N/:ITERATIONS", instance);
                    router
                };
                let tcp_listener = TcpListener::bind(addr).await.unwrap();
                let server_addr = tcp_listener.local_addr().unwrap();
                info!("Listening on port {}", server_addr.port());
                let (server_termination_sender, server_termination_watcher) = watch::channel(());
                let initial_state = Arc::new(webhook_trigger::WebhookServerState {
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(router),
                    fn_registry,
                    max_persisted_value_size_bytes: MAX_PERSISTED_VALUE_SIZE_BYTES,
                    request_timeout: std::time::Duration::from_secs(30),
                    max_stream_duration: std::time::Duration::from_secs(600),
                    persist_on_outbound_http: false,
                });
                let (wh_server_state_sender, wh_server_state_watcher) =
                    watch::channel(initial_state);
                let mut set = tokio::task::JoinSet::new();
                set.spawn(webhook_trigger::server(
                    "test".to_string(),
                    tcp_listener,
                    engine,
                    wh_server_state_watcher,
                    db_forwarder_sender,
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    Arc::new(TokioSleep),
                    wasm_cell,
                    server_termination_watcher,
                    utils::http_activity::HttpActivity::default(),
                    None,
                    None,
                    tokio_util::task::TaskTracker::new(),
                ));
                SetUpFiboWebhook {
                    set,
                    guard,
                    db_pool,
                    server_addr,
                    activity_exec,
                    activity_close_tx,
                    workflow_exec,
                    workflow_close_tx,
                    sim_clock,
                    db_close,
                    server_termination_sender,
                    wh_server_state_sender,
                }
            }

            async fn fibo_fetch(
                server_addr: &str,
                n: u8,
                iterations: u32,
                expected_status_code: u16,
            ) -> String {
                let resp = reqwest::get(format!("http://{server_addr}/fibo/{n}/{iterations}"))
                    .await
                    .unwrap();
                assert_eq!(resp.status().as_u16(), expected_status_code);
                resp.text().await.unwrap()
            }

            async fn close(self) {
                self.db_close.close().await;
            }
        }

        #[rstest]
        #[tokio::test]
        async fn hardcoded_result_should_work(
            #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
            locking_strategy: LockingStrategy,
        ) {
            test_utils::set_up();
            let fibo_webhook_harness =
                SetUpFiboWebhook::new(Database::Sqlite, locking_strategy).await;
            let server_addr = fibo_webhook_harness.server_addr.to_string();
            assert_eq!(
                "fiboa(1, 0) = hardcoded: 1",
                SetUpFiboWebhook::fibo_fetch(&server_addr, 1, 0, 200).await
            );
        }

        #[tokio::test]
        async fn webhook_http2_requests_and_deployment_switch() {
            use http_body_util::{BodyExt as _, Full};
            use hyper::{Request, StatusCode, Version, body::Bytes};
            use hyper_util::rt::{TokioExecutor, TokioIo};

            test_utils::set_up();
            let harness = SetUpFiboWebhook::new(Database::Sqlite, LockingStrategy::ByFfqns).await;
            let request = || {
                Request::get(format!("http://{}/fibo/1/0", harness.server_addr))
                    .version(Version::HTTP_2)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            };
            let stream = tokio::net::TcpStream::connect(harness.server_addr)
                .await
                .unwrap();
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .unwrap();
            let connection_task = tokio::spawn(connection);
            let mut second_sender = sender.clone();
            let (first, second) = tokio::join!(
                sender.send_request(request()),
                second_sender.send_request(request()),
            );
            for response in [first, second] {
                let response = response.unwrap();
                assert_eq!(response.version(), Version::HTTP_2);
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.into_body().collect().await.unwrap().to_bytes(),
                    "fiboa(1, 0) = hardcoded: 1"
                );
            }

            let pending = sender.send_request(
                Request::get(format!("http://{}/fibo/2/1", harness.server_addr))
                    .version(Version::HTTP_2)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            );
            let now = harness.sim_clock.now();
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if !harness
                        .workflow_exec
                        .tick_test_await(now, RunId::generate())
                        .await
                        .is_empty()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let previous = harness.wh_server_state_sender.borrow().clone();
            harness
                .wh_server_state_sender
                .send_replace(Arc::new(WebhookServerState {
                    deployment_id: concepts::prefixed_ulid::DeploymentId::generate(),
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(MethodAwareRouter::default()),
                    fn_registry: previous.fn_registry.clone(),
                    max_persisted_value_size_bytes: previous.max_persisted_value_size_bytes,
                    request_timeout: previous.request_timeout,
                    max_stream_duration: previous.max_stream_duration,
                    persist_on_outbound_http: previous.persist_on_outbound_http,
                }));
            assert_eq!(
                harness
                    .activity_exec
                    .tick_test_await(now, RunId::generate())
                    .await
                    .len(),
                1
            );
            assert_eq!(
                harness
                    .workflow_exec
                    .tick_test_await(now, RunId::generate())
                    .await
                    .len(),
                1
            );
            let response = pending.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "fiboa(2, 1) = direct call: 1"
            );
            tokio::time::timeout(Duration::from_secs(10), connection_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(sender.ready().await.is_err());

            let stream = tokio::net::TcpStream::connect(harness.server_addr)
                .await
                .unwrap();
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .unwrap();
            let connection_task = tokio::spawn(connection);
            let response = sender.send_request(request()).await.unwrap();
            assert_eq!(response.version(), Version::HTTP_2);
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "Route not found"
            );
            assert_eq!(
                SetUpFiboWebhook::fibo_fetch(&harness.server_addr.to_string(), 1, 0, 404).await,
                "Route not found"
            );
            connection_task.abort();
            harness.close().await;
        }

        #[expand_enum_database]
        #[rstest]
        #[tokio::test]
        async fn direct_call_should_work(
            db: Database,
            #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
            locking_strategy: LockingStrategy,
        ) {
            test_utils::set_up();
            let fibo_webhook_harness = SetUpFiboWebhook::new(db, locking_strategy).await;
            let server_addr = fibo_webhook_harness.server_addr.to_string();
            let fetch_task =
                tokio::spawn(
                    async move { SetUpFiboWebhook::fibo_fetch(&server_addr, 2, 1, 200).await },
                );

            let now = fibo_webhook_harness.sim_clock.now();
            while fibo_webhook_harness
                .workflow_exec
                .tick_test_await(now, RunId::generate())
                .await
                .is_empty()
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // At this point the workflow was started successfuly.
            assert_eq!(
                1,
                fibo_webhook_harness
                    .activity_exec
                    .tick_test_await(now, RunId::generate())
                    .await
                    .len()
            );
            // finish workflow
            assert_eq!(
                1,
                fibo_webhook_harness
                    .workflow_exec
                    .tick_test_await(now, RunId::generate())
                    .await
                    .len()
            );
            let res = fetch_task.await.unwrap();
            assert_eq!("fiboa(2, 1) = direct call: 1", res);
        }

        #[tokio::test]
        async fn webhook_wasm_schedule_with_id() {
            test_utils::set_up();
            let harness =
                SetUpFiboWebhook::new(Database::Sqlite, LockingStrategy::ByComponentDigest).await;
            let id = ExecutionId::generate();
            let url = format!("http://{}/fibo/10/1?id={id}", harness.server_addr);
            let response = reqwest::get(&url).await.unwrap();
            assert_eq!(
                response.status().as_u16(),
                200,
                "{}",
                response.text().await.unwrap()
            );
            let conn = harness.db_pool.connection().await.unwrap();
            let original = conn
                .get_execution_event(&id, &concepts::storage::Version::new(0))
                .await
                .unwrap();
            harness
                .sim_clock
                .move_time_forward(Duration::from_secs(120));
            assert_eq!(reqwest::get(&url).await.unwrap().status().as_u16(), 200);
            let response =
                reqwest::get(format!("http://{}/fibo/11/1?id={id}", harness.server_addr))
                    .await
                    .unwrap();
            assert_eq!(response.status().as_u16(), 409);
            assert!(response.text().await.unwrap().contains("Conflict"));
            let response = reqwest::get(format!(
                "http://{}/fibo/10/1?id=invalid",
                harness.server_addr
            ))
            .await
            .unwrap();
            assert_eq!(response.status().as_u16(), 409);
            assert!(
                response
                    .text()
                    .await
                    .unwrap()
                    .contains("ExecutionIdParsingError")
            );
            assert_eq!(
                original,
                conn.get_execution_event(&id, &concepts::storage::Version::new(0))
                    .await
                    .unwrap()
            );
        }

        #[expand_enum_database]
        #[rstest]
        #[tokio::test]
        async fn scheduling_inherits_persisted_value_limit(
            db: db_tests::Database,
            #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
            locking_strategy: LockingStrategy,
        ) {
            test_utils::set_up();
            let fibo_webhook_harness = SetUpFiboWebhook::new(db, locking_strategy).await;
            let server_addr = fibo_webhook_harness.server_addr.to_string();
            let n = 10;
            let iterations = 1;
            let resp = SetUpFiboWebhook::fibo_fetch(&server_addr, n, iterations, 200).await;

            let execution_id = resp
                .strip_prefix(&format!("fiboa({n}, {iterations}) = scheduled: "))
                .unwrap();
            let execution_id = ExecutionId::from_str(execution_id).unwrap();
            let conn = fibo_webhook_harness.db_pool.connection().await.unwrap();
            let create_req = conn.get_create_request(&execution_id).await.unwrap();
            assert_eq!(FIBOA_WORKFLOW_FFQN, create_req.ffqn);
            assert_eq!(
                MAX_PERSISTED_VALUE_SIZE_BYTES,
                create_req.max_persisted_value_size_bytes
            );
            let scheduled_by = create_req.scheduled_by.unwrap();
            let webhook_create_req = conn.get_create_request(&scheduled_by).await.unwrap();
            assert_eq!(
                MAX_PERSISTED_VALUE_SIZE_BYTES,
                webhook_create_req.max_persisted_value_size_bytes
            );
            let expected_params = Params::from_json_values_test(vec![json!(10), json!(1)]);
            assert_eq!(
                serde_json::to_string(&expected_params).unwrap(),
                serde_json::to_string(&create_req.params).unwrap()
            );
        }

        /// The permit is taken after the route match, so a flood of unroutable requests cannot
        /// shed legitimate traffic, and a request that does match is answered by its own
        /// runtime's cell: `503`, not the pre-routing `429` of the old global limiter.
        #[tokio::test]
        async fn an_unroutable_request_must_not_consume_a_permit() {
            test_utils::set_up();
            let cell = Arc::new(tokio::sync::Semaphore::new(1));
            let occupied = cell.clone().try_acquire_owned().unwrap();
            let harness = SetUpFiboWebhook::new_with_wasm_cell(
                Database::Sqlite,
                LockingStrategy::ByFfqns,
                Some(cell),
            )
            .await;

            let unroutable = reqwest::get(format!("http://{}/unknown", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(404, unroutable.status().as_u16());
            assert_eq!("Route not found", unroutable.text().await.unwrap());

            let routed = reqwest::get(format!("http://{}/fibo/1/1", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(503, routed.status().as_u16());

            drop(occupied);
            harness.close().await;
        }

        #[rstest]
        #[tokio::test]
        async fn test_routing_error_handling(
            #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
            locking_strategy: LockingStrategy,
        ) {
            test_utils::set_up();
            let fibo_webhook_harness =
                SetUpFiboWebhook::new(Database::Sqlite, locking_strategy).await;
            // Check wrong URL
            let resp = reqwest::get(format!(
                "http://{}/unknown",
                fibo_webhook_harness.server_addr
            ))
            .await
            .unwrap();
            assert_eq!(resp.status().as_u16(), 404);
            assert_eq!("Route not found", resp.text().await.unwrap());
            // Check panicking inside WASM before response is streamed
            let resp = reqwest::get(format!(
                "http://{}/fibo/0/1",
                fibo_webhook_harness.server_addr
            ))
            .await
            .unwrap();
            assert_eq!(resp.status().as_u16(), 500);
            assert_eq!("Component Error", resp.text().await.unwrap());
            fibo_webhook_harness.close().await;
        }

        #[expand_enum_database]
        #[rstest]
        #[tokio::test]
        async fn http_client_traces_should_be_captured(
            db: db_tests::Database,
            #[values(LockingStrategy::ByFfqns, LockingStrategy::ByComponentDigest)]
            locking_strategy: LockingStrategy,
        ) {
            use concepts::storage::ExecutionRequest;
            use concepts::storage::http_client_trace::{
                HttpClientTrace, RequestTrace, ResponseTrace,
            };
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{method, path},
            };
            const BODY: &str = "webhook-http-trace-test-body";
            test_utils::set_up();
            let sim_clock = SimClock::default();
            let (db_guard, db_pool, db_close) = db.set_up().await;

            // Set up mock HTTP server
            let mock_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mock_address = mock_listener.local_addr().unwrap();
            let mock_allowed_host = format!("http://127.0.0.1:{port}", port = mock_address.port());
            let mock_uri = format!("{mock_allowed_host}/");
            let mock_server = MockServer::builder().listener(mock_listener).start().await;
            Mock::given(method("GET"))
                .and(path("/"))
                .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
                .expect(1)
                .mount(&mock_server)
                .await;

            // Set up fibo workflow/activity workers (needed for schedule call)
            let (activity_exec, _activity_close_tx) =
                crate::activity::activity_worker::tests::new_activity_fibo(
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    TokioSleep,
                    locking_strategy,
                )
                .await;

            let (workflow_runnable, workflow_component_id) =
                compile_workflow(test_programs_fibo_workflow_builder::TEST_PROGRAMS_FIBO_WORKFLOW)
                    .await;

            let fn_registry =
                crate::testing_fn_registry::TestingFnRegistry::new_from_components(vec![
                    crate::activity::activity_worker::test::compile_activity(
                        test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY,
                    )
                    .await,
                    (workflow_runnable, workflow_component_id),
                ]);

            let engine = crate::engines::Engines::get_webhook_engine(
                crate::engines::EngineConfig::on_demand_testing(),
            )
            .unwrap();

            // Build the HTTP GET webhook
            let (db_forwarder_sender, _) = mpsc::channel(1);
            let wasm_file = test_programs_http_get_webhook_builder::TEST_PROGRAMS_HTTP_GET_WEBHOOK;
            let router = {
                let runnable_component =
                    RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                        .unwrap();
                let instance = WebhookEndpointCompiled::new(
                    WebhookEndpointConfig {
                        memory: None,
                        component_id: ComponentId::new(
                            ComponentType::WebhookEndpoint,
                            StrVariant::empty(),
                            concepts::component_id::ComponentDigest(
                                utils::sha256sum::calculate_sha256_file(wasm_file)
                                    .await
                                    .unwrap()
                                    .0,
                            ),
                        )
                        .unwrap(),
                        forward_stdout: Some(StdOutputConfig::Stdout),
                        forward_stderr: Some(StdOutputConfig::Stdout),
                        env_vars: Arc::from([]),
                        exposed_secrets: Arc::from([]),
                        fuel: None,
                        backtrace_persist: false,
                        subscription_interruption: None,
                        logs_store_min_level: None,
                        allowed_hosts: Arc::from(vec![AllowedHostConfig {
                            pattern: HostPattern::parse_with_methods(
                                &mock_allowed_host,
                                MethodsPattern::AllMethods,
                            )
                            .unwrap(),
                            request_url_regex: None,
                            secret_names: Vec::new(),
                            replace_in: hashbrown::HashSet::new(),
                        }]),
                        global_http_config: vec![AllowedHostConfig {
                            pattern: HostPattern::parse_with_methods(
                                &mock_allowed_host,
                                MethodsPattern::AllMethods,
                            )
                            .unwrap(),
                            request_url_regex: None,
                            secret_names: Vec::new(),
                            replace_in: hashbrown::HashSet::new(),
                        }]
                        .into(),
                        secrets: Arc::new(crate::http_request_policy::NoSecrets),
                        js_config: None,
                        config_section_hint: ConfigSectionHint::WebhookEndpointWasm,
                    },
                    runnable_component,
                )
                .unwrap()
                .link(&engine, fn_registry.as_ref())
                .unwrap();
                let mut router = MethodAwareRouter::default();
                router.add(Some(Method::GET), "/http-get/:PORT", instance);
                router
            };

            let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server_addr = tcp_listener.local_addr().unwrap();
            info!("Listening on port {}", server_addr.port());
            let (_server_termination_sender, server_termination_watcher) = watch::channel(());
            let (_wh_server_state_sender, wh_server_state_watcher) =
                watch::channel(Arc::new(WebhookServerState {
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(router),
                    fn_registry,
                    max_persisted_value_size_bytes: u64::MAX,
                    request_timeout: std::time::Duration::from_secs(30),
                    max_stream_duration: std::time::Duration::from_secs(600),
                    persist_on_outbound_http: false,
                }));
            let mut set = tokio::task::JoinSet::new();
            set.spawn(webhook_trigger::server(
                "test".to_string(),
                tcp_listener,
                engine,
                wh_server_state_watcher,
                db_forwarder_sender,
                db_pool.clone(),
                sim_clock.clone_box(),
                Arc::new(TokioSleep),
                None,
                server_termination_watcher,
                utils::http_activity::HttpActivity::default(),
                None,
                None,
                tokio_util::task::TaskTracker::new(),
            ));

            // Send request to webhook with mock server port as route param
            let mock_port = mock_address.port();
            let resp = reqwest::get(format!("http://{server_addr}/http-get/{mock_port}"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let resp_body = resp.text().await.unwrap();
            let mut lines = resp_body.lines();
            assert_eq!(Some(BODY), lines.next());
            let child_execution_id_str = lines.next().expect("response must contain execution id");
            let child_execution_id = ExecutionId::from_str(child_execution_id_str).unwrap();

            // Find the webhook execution via the child's scheduled_by
            let conn = db_pool.connection().await.unwrap();
            let create_req = conn.get_create_request(&child_execution_id).await.unwrap();
            let webhook_exec_id = create_req
                .scheduled_by
                .expect("child must have scheduled_by set");

            // Poll until the Finished event is persisted
            let (finished_event, http_response) = loop {
                let exec_log = conn.get(&webhook_exec_id).await.unwrap();
                if let ExecutionRequest::Finished {
                    http_client_traces,
                    http_response,
                    ..
                } = &exec_log.last_event().event
                {
                    break (http_client_traces.clone(), http_response.clone());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            assert_matches!(
                http_response,
                Some(ResponseTrace {
                    status: Ok(200),
                    ..
                })
            );

            let http_client_traces = finished_event
                .as_ref()
                .expect("http_client_traces must be Some");
            assert_eq!(1, http_client_traces.len());
            let trace = &http_client_traces[0];
            assert_matches!(
                trace,
                HttpClientTrace {
                    req: RequestTrace {
                        method,
                        uri,
                        sent_at: _,
                    },
                    resp: Some(ResponseTrace {
                        status: Ok(200),
                        finished_at: _,
                    }),
                } => {
                    assert_eq!("GET", method);
                    assert_eq!(&mock_uri, uri);
                }
            );

            drop(conn);
            drop(activity_exec);
            drop(set);
            drop(db_guard);
            db_close.close().await;
        }

        #[tokio::test]
        async fn http_get_denied_host() {
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{method, path},
            };
            test_utils::set_up();
            let sim_clock = SimClock::default();
            let (db_guard, db_pool, db_close) = Database::Sqlite.set_up().await;

            // Set up mock HTTP server that the webhook will try to call
            let mock_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mock_address = mock_listener.local_addr().unwrap();
            let mock_server = MockServer::builder().listener(mock_listener).start().await;
            Mock::given(method("GET"))
                .and(path("/"))
                .respond_with(ResponseTemplate::new(200).set_body_string("should-not-reach"))
                .expect(0) // Should NOT be called since host is not allowed
                .mount(&mock_server)
                .await;

            // Set up activity/workflow workers
            let (activity_exec, _activity_close_tx) =
                crate::activity::activity_worker::tests::new_activity_fibo(
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    TokioSleep,
                    LockingStrategy::ByComponentDigest,
                )
                .await;

            let (workflow_runnable, workflow_component_id) =
                compile_workflow(test_programs_fibo_workflow_builder::TEST_PROGRAMS_FIBO_WORKFLOW)
                    .await;

            let fn_registry =
                crate::testing_fn_registry::TestingFnRegistry::new_from_components(vec![
                    crate::activity::activity_worker::test::compile_activity(
                        test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY,
                    )
                    .await,
                    (workflow_runnable, workflow_component_id),
                ]);

            let engine = crate::engines::Engines::get_webhook_engine(
                crate::engines::EngineConfig::on_demand_testing(),
            )
            .unwrap();

            // Build the HTTP GET webhook with NO allowed hosts
            let (db_forwarder_sender, _) = mpsc::channel(1);
            let wasm_file = test_programs_http_get_webhook_builder::TEST_PROGRAMS_HTTP_GET_WEBHOOK;
            let router = {
                let runnable_component =
                    RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                        .unwrap();
                let instance = WebhookEndpointCompiled::new(
                    WebhookEndpointConfig {
                        memory: None,
                        component_id: ComponentId::new(
                            ComponentType::WebhookEndpoint,
                            StrVariant::empty(),
                            concepts::component_id::ComponentDigest(
                                utils::sha256sum::calculate_sha256_file(wasm_file)
                                    .await
                                    .unwrap()
                                    .0,
                            ),
                        )
                        .unwrap(),
                        forward_stdout: Some(StdOutputConfig::Stdout),
                        forward_stderr: Some(StdOutputConfig::Stdout),
                        env_vars: Arc::from([]),
                        exposed_secrets: Arc::from([]),
                        fuel: None,
                        backtrace_persist: false,
                        subscription_interruption: None,
                        logs_store_min_level: None,
                        allowed_hosts: Arc::from([]), // NO allowed hosts - request should be denied
                        global_http_config: crate::http_request_policy::GlobalHttpConfig::default(),
                        secrets: Arc::new(crate::http_request_policy::NoSecrets),
                        js_config: None,
                        config_section_hint: ConfigSectionHint::WebhookEndpointWasm,
                    },
                    runnable_component,
                )
                .unwrap()
                .link(&engine, fn_registry.as_ref())
                .unwrap();
                let mut router = MethodAwareRouter::default();
                router.add(Some(Method::GET), "/http-get/:PORT", instance);
                router
            };

            let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server_addr = tcp_listener.local_addr().unwrap();
            info!("Listening on port {}", server_addr.port());
            let (_server_termination_sender, server_termination_watcher) = watch::channel(());
            let (_wh_server_state_sender, wh_server_state_watcher) =
                watch::channel(Arc::new(WebhookServerState {
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(router),
                    fn_registry,
                    max_persisted_value_size_bytes: u64::MAX,
                    request_timeout: std::time::Duration::from_secs(30),
                    max_stream_duration: std::time::Duration::from_secs(600),
                    persist_on_outbound_http: false,
                }));
            let mut set = tokio::task::JoinSet::new();
            set.spawn(webhook_trigger::server(
                "test".to_string(),
                tcp_listener,
                engine,
                wh_server_state_watcher,
                db_forwarder_sender,
                db_pool.clone(),
                sim_clock.clone_box(),
                Arc::new(TokioSleep),
                None,
                server_termination_watcher,
                utils::http_activity::HttpActivity::default(),
                None,
                None,
                tokio_util::task::TaskTracker::new(),
            ));

            // Send request to webhook
            let mock_port = mock_address.port();
            let resp = reqwest::get(format!("http://{server_addr}/http-get/{mock_port}"))
                .await
                .unwrap();
            // The webhook should return 500 because the HTTP request was denied
            assert_eq!(resp.status().as_u16(), 500);
            let body = resp.text().await.unwrap();
            assert_eq!("Component Error", body);

            // Verify mock was not called
            mock_server.verify().await;

            drop(activity_exec);
            drop(set);
            drop(db_guard);
            db_close.close().await;
        }
    }

    pub(crate) mod js_runtime {
        use crate::RunnableComponent;
        use crate::engines::{EngineConfig, Engines};
        use crate::std_output_stream::StdOutputConfig;
        use crate::testing_fn_registry::TestingFnRegistry;
        use crate::webhook::public_origin::PublicOrigin;
        use crate::webhook::webhook_trigger::tests::{PUBLIC_URL, assert_request_urls};
        use crate::webhook::webhook_trigger::{
            self, MethodAwareRouter, WebhookEndpointCompiled, WebhookEndpointConfig,
            WebhookEndpointJsConfig, WebhookJsRuntime, WebhookServerError, WebhookServerState,
        };
        use concepts::component_id::ComponentDigest;
        use concepts::prefixed_ulid::DEPLOYMENT_ID_DUMMY;
        use concepts::time::{ClockFn, TokioSleep};
        use concepts::{ComponentId, ComponentType, StrVariant};
        use std::net::SocketAddr;
        use std::sync::Arc;
        use test_utils::sim_clock::SimClock;
        use tokio::net::TcpListener;
        use tokio::sync::{mpsc, watch};
        use tracing::info;
        use utils::sha256sum::calculate_sha256_file;

        struct WatchGuard {
            server_termination_sender: watch::Sender<()>,
            wh_server_state_sender: watch::Sender<Arc<WebhookServerState>>,
        }

        impl WatchGuard {
            fn set_stream_limit(&self, max_stream_duration: std::time::Duration) {
                let previous = self.wh_server_state_sender.borrow().clone();
                self.wh_server_state_sender
                    .send_replace(Arc::new(WebhookServerState {
                        deployment_id: previous.deployment_id,
                        policy_event_id: previous.policy_event_id,
                        router: previous.router.clone(),
                        fn_registry: previous.fn_registry.clone(),
                        max_persisted_value_size_bytes: previous.max_persisted_value_size_bytes,
                        request_timeout: previous.request_timeout,
                        max_stream_duration,
                        persist_on_outbound_http: previous.persist_on_outbound_http,
                    }));
            }
        }

        fn version_obelisk_test_imports(source: &str) -> String {
            let source = source
                .replace("obelisk.call", "dynamic.call")
                .replace("obelisk.schedule", "dynamic.schedule");
            let mut imports = String::new();
            if source.contains("obelisk.") && !source.contains("obelisk:webhook@") {
                imports.push_str("import * as obelisk from 'obelisk:webhook@1.0.0';\n");
            }
            if source.contains("dynamic.") && !source.contains("obelisk:webhook-dynamic@") {
                imports.push_str("import * as dynamic from 'obelisk:webhook-dynamic@1.0.0';\n");
            }
            format!("{imports}{source}")
        }

        async fn start_js_webhook_server(
            source: &str,
        ) -> (
            tokio::task::JoinSet<Result<(), WebhookServerError>>,
            SocketAddr,
            WatchGuard,
        ) {
            start_js_webhook_server_with_runtime(source, WebhookJsRuntime::BoaWasm).await
        }

        async fn start_js_webhook_server_with_runtime(
            source: &str,
            runtime: WebhookJsRuntime,
        ) -> (
            tokio::task::JoinSet<Result<(), WebhookServerError>>,
            SocketAddr,
            WatchGuard,
        ) {
            start_js_webhook_server_with_runtime_and_env(source, runtime, Arc::from([]), "", None)
                .await
        }

        async fn start_js_webhook_server_with_runtime_and_env(
            source: &str,
            runtime: WebhookJsRuntime,
            env_vars: Arc<[crate::envvar::EnvVar]>,
            route: &str,
            public_url: Option<&str>,
        ) -> (
            tokio::task::JoinSet<Result<(), WebhookServerError>>,
            SocketAddr,
            WatchGuard,
        ) {
            let sim_clock = SimClock::default();
            let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
            let fn_registry = TestingFnRegistry::new_from_components(vec![]);
            let engine = Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
            let (db_forwarder_sender, _) = mpsc::channel(1);
            let wasm_file = webhook_js_runtime_builder::WEBHOOK_JS_RUNTIME;
            let router = {
                let runnable_component =
                    RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                        .unwrap();
                let instance = WebhookEndpointCompiled::new(
                    WebhookEndpointConfig {
                        memory: None,
                        component_id: ComponentId::new(
                            ComponentType::WebhookEndpoint,
                            StrVariant::empty(),
                            ComponentDigest(calculate_sha256_file(wasm_file).await.unwrap().0),
                        )
                        .unwrap(),
                        forward_stdout: Some(StdOutputConfig::Stdout),
                        forward_stderr: Some(StdOutputConfig::Stdout),
                        env_vars,
                        exposed_secrets: Arc::from([]),
                        fuel: None,
                        backtrace_persist: false,
                        subscription_interruption: None,
                        logs_store_min_level: None,
                        allowed_hosts: Arc::from([]),
                        global_http_config: crate::http_request_policy::GlobalHttpConfig::default(),
                        secrets: Arc::new(crate::http_request_policy::NoSecrets),
                        js_config: Some(WebhookEndpointJsConfig {
                            entry_path: "index.js".to_string(),
                            files: std::collections::BTreeMap::from([(
                                "index.js".to_string(),
                                version_obelisk_test_imports(source),
                            )]),
                        }),
                        config_section_hint:
                            crate::http_hooks::ConfigSectionHint::WebhookEndpointJs,
                    },
                    runnable_component,
                )
                .unwrap()
                .with_js_runtime(runtime)
                .link(&engine, fn_registry.as_ref())
                .unwrap();
                let mut router = MethodAwareRouter::default();
                router.add(None, route, instance);
                router
            };
            let tcp_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let server_addr = tcp_listener.local_addr().unwrap();
            info!("JS webhook listening on port {}", server_addr.port());
            let (server_termination_sender, server_termination_watcher) = watch::channel(());
            let (wh_server_state_sender, wh_server_state_watcher) =
                watch::channel(Arc::new(WebhookServerState {
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(router),
                    fn_registry,
                    max_persisted_value_size_bytes: u64::MAX,
                    request_timeout: std::time::Duration::from_secs(30),
                    max_stream_duration: std::time::Duration::from_secs(600),
                    persist_on_outbound_http: false,
                }));
            let mut set = tokio::task::JoinSet::new();
            set.spawn(webhook_trigger::server(
                "test-js".to_string(),
                tcp_listener,
                engine,
                wh_server_state_watcher,
                db_forwarder_sender,
                db_pool,
                sim_clock.clone_box(),
                Arc::new(TokioSleep),
                None,
                server_termination_watcher,
                utils::http_activity::HttpActivity::default(),
                None,
                public_url.map(|url| Arc::new(PublicOrigin::parse(url).unwrap())),
                tokio_util::task::TaskTracker::new(),
            ));
            (
                set,
                server_addr,
                WatchGuard {
                    server_termination_sender,
                    wh_server_state_sender,
                },
            )
        }

        #[tokio::test]
        async fn webhook_js_hello_world() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    return new Response("Hello from JS!", {
                        status: 200,
                        headers: { "content-type": "text/plain" },
                    });
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!("Hello from JS!", resp.text().await.unwrap());
        }

        /// V8 writes a custom `statusText` as the HTTP/1 reason phrase and rejects one
        /// that would break the status line.
        #[rstest::rstest]
        #[case::custom(
            r#"{ status: 404, statusText: "Gone Fishing" }"#,
            "HTTP/1.1 404 Gone Fishing"
        )]
        #[case::default(r"{ status: 404 }", "HTTP/1.1 404 Not Found")]
        #[case::invalid(
            r#"{ status: 404, statusText: "a\r\nx-injected: 1" }"#,
            "HTTP/1.1 500 "
        )]
        #[tokio::test]
        async fn webhook_js_v8_status_text(#[case] init: &str, #[case] expected_status_line: &str) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            test_utils::set_up();
            let js_source =
                format!("export default function handle() {{ return new Response('', {init}); }}");
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(&js_source, WebhookJsRuntime::V8).await;
            let mut stream = tokio::net::TcpStream::connect(server_addr).await.unwrap();
            stream
                .write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            let status_line = response.lines().next().unwrap();
            assert!(
                status_line.starts_with(expected_status_line),
                "status line: {status_line:?}"
            );
            assert!(!response.contains("x-injected"), "response: {response:?}");
        }

        #[tokio::test]
        async fn webhook_js_url_and_search_params() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle() {
                    const url = new URL("https://example.com/p?foo=bar&foo=baz");
                    url.searchParams.set("foo", "updated");
                    url.searchParams.append("extra", "hello world");
                    const login = new URL("https://example.com/authorize");
                    login.search = new URLSearchParams({ redirect_uri: "https://a.example/cb", scope: "x y" }).toString();
                    login.hash = "frag ment";
                    const pairs = new URLSearchParams([["a", "1"], ["a", 2]]);
                    return new Response([
                        url.href,
                        url.searchParams.getAll("foo").join(","),
                        login.href,
                        login.searchParams.get("redirect_uri"),
                        pairs.toString(),
                        JSON.stringify(Object.fromEntries(new URLSearchParams(pairs))),
                        ...["c/d?q=1", "../x", "./", "/abs/./y", "//other.example/z", "?only", '#h', ""]
                            .map(reference => new URL(reference, "https://example.com/a/b?s=1#f").href),
                        new URL("../up", new URL("https://example.com/a/b/c")).href,
                        new URL("https://absolute.example/p", "https://ignored.example/").href,
                    ].join("|"));
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, WebhookJsRuntime::V8).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(
                "https://example.com/p?foo=updated&extra=hello+world|updated|https://example.com/authorize?redirect_uri=https%3A%2F%2Fa.example%2Fcb&scope=x+y#frag%20ment|https://a.example/cb|a=1&a=2|{\"a\":\"2\"}\
                |https://example.com/a/c/d?q=1|https://example.com/x|https://example.com/a/\
                |https://example.com/abs/y|https://other.example/z|https://example.com/a/b?only\
                |https://example.com/a/b?s=1#h|https://example.com/a/b?s=1\
                |https://example.com/a/up|https://absolute.example/p",
                resp.text().await.unwrap()
            );
        }

        #[tokio::test]
        async fn webhook_js_hmac_sign_and_verify() {
            test_utils::set_up();
            let js_source = r#"
                export default async function handle() {
                    const encoder = new TextEncoder();
                    const lengths = [];
                    for (const hash of ["SHA-256", "SHA-384", "SHA-512"]) {
                        const key = await crypto.subtle.importKey("raw", encoder.encode("secret"), { name: "HMAC", hash }, false, ["sign", "verify"]);
                        const data = encoder.encode("message");
                        const signature = await crypto.subtle.sign("HMAC", key, data);
                        if (!await crypto.subtle.verify("HMAC", key, signature, data)) throw new Error(`verification failed for ${hash}`);
                        lengths.push(signature.byteLength);
                    }
                    return Response.json(lengths);
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, WebhookJsRuntime::V8).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!("[32,48,64]", resp.text().await.unwrap());
        }

        #[tokio::test]
        async fn webhook_js_reads_request_method_and_url() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    return new Response(request.method + " " + request.url);
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let resp = reqwest::get(format!("http://{server_addr}/some/path"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body = resp.text().await.unwrap();
            assert!(
                body.contains("GET") && body.contains("/some/path"),
                "Expected method and path in response, got: {body}"
            );
        }

        #[tokio::test]
        async fn webhook_js_v8_request_url_is_absolute() {
            test_utils::set_up();
            let js_source = r"
                export default function handle(request) {
                    return new Response(new URL(request.url).pathname);
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, WebhookJsRuntime::V8).await;
            let resp = reqwest::get(format!("http://{server_addr}/some/path"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!("/some/path", resp.text().await.unwrap());
        }

        #[tokio::test]
        async fn webhook_js_custom_status_code() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    return new Response("created", { status: 201 });
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 201);
            assert_eq!("created", resp.text().await.unwrap());
        }

        async fn start_js_webhook_server_with_http(
            source: &str,
            allowed_host: &str,
            secret: Option<(&str, &str)>,
            runtime: WebhookJsRuntime,
        ) -> (
            tokio::task::JoinSet<Result<(), WebhookServerError>>,
            SocketAddr,
            WatchGuard,
        ) {
            let (set, server_addr, guard, ..) = start_js_webhook_server_with_http_and_db(
                source,
                allowed_host,
                secret,
                runtime,
                None,
                None,
                false,
            )
            .await;
            (set, server_addr, guard)
        }

        async fn start_js_webhook_server_with_http_and_db(
            source: &str,
            allowed_host: &str,
            secret: Option<(&str, &str)>,
            runtime: WebhookJsRuntime,
            logs_store_min_level: Option<concepts::storage::LogLevel>,
            v8_executor: Option<crate::v8_executor::V8Executor>,
            persist_on_outbound_http: bool,
        ) -> (
            tokio::task::JoinSet<Result<(), WebhookServerError>>,
            SocketAddr,
            WatchGuard,
            Arc<dyn concepts::storage::DbPool>,
            db_tests::DbGuard,
            db_tests::DbPoolCloseableWrapper,
        ) {
            use crate::http_request_policy::{AllowedHostConfig, HostPattern, MethodsPattern};
            use crate::http_request_policy::{ReplacementLocation, TestSecretResolver};
            use secrecy::SecretString;
            let host_pattern =
                HostPattern::parse_with_methods(allowed_host, MethodsPattern::AllMethods).unwrap();
            let secret_names = secret
                .map(|(name, _)| vec![name.to_owned()])
                .unwrap_or_default();
            let replace_in = secret
                .map(|_| hashbrown::HashSet::from([ReplacementLocation::Headers]))
                .unwrap_or_default();
            let secrets = TestSecretResolver(
                secret
                    .map(|(name, value)| {
                        hashbrown::HashMap::from([(
                            name.to_owned(),
                            SecretString::from(value.to_owned()),
                        )])
                    })
                    .unwrap_or_default(),
            );
            let sim_clock = SimClock::default();
            let (db_guard, db_pool, db_close) = db_tests::Database::Sqlite.set_up().await;
            let fn_registry = TestingFnRegistry::new_from_components(vec![]);
            let engine = Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
            let (db_forwarder_sender, _) = mpsc::channel(1);
            let wasm_file = webhook_js_runtime_builder::WEBHOOK_JS_RUNTIME;
            let router = {
                let runnable_component =
                    RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                        .unwrap();
                let mut compiled = WebhookEndpointCompiled::new(
                    WebhookEndpointConfig {
                        memory: None,
                        component_id: ComponentId::new(
                            ComponentType::WebhookEndpoint,
                            StrVariant::empty(),
                            ComponentDigest(calculate_sha256_file(wasm_file).await.unwrap().0),
                        )
                        .unwrap(),
                        forward_stdout: Some(StdOutputConfig::Stdout),
                        forward_stderr: Some(StdOutputConfig::Stdout),
                        env_vars: Arc::from([]),
                        exposed_secrets: Arc::from([]),
                        fuel: None,
                        backtrace_persist: false,
                        subscription_interruption: None,
                        logs_store_min_level,
                        allowed_hosts: Arc::from(vec![AllowedHostConfig {
                            pattern: host_pattern.clone(),
                            request_url_regex: None,
                            secret_names: secret_names.clone(),
                            replace_in: replace_in.clone(),
                        }]),
                        global_http_config: vec![AllowedHostConfig {
                            pattern: host_pattern,
                            request_url_regex: None,
                            secret_names,
                            replace_in,
                        }]
                        .into(),
                        secrets: Arc::new(secrets),
                        js_config: Some(WebhookEndpointJsConfig {
                            entry_path: "index.js".to_string(),
                            files: std::collections::BTreeMap::from([(
                                "index.js".to_string(),
                                version_obelisk_test_imports(source),
                            )]),
                        }),
                        config_section_hint:
                            crate::http_hooks::ConfigSectionHint::WebhookEndpointJs,
                    },
                    runnable_component,
                )
                .unwrap()
                .with_js_runtime(runtime);
                if let Some(v8_executor) = v8_executor {
                    compiled = compiled.with_v8_executor(v8_executor);
                }
                let instance = compiled.link(&engine, fn_registry.as_ref()).unwrap();
                let mut router = MethodAwareRouter::default();
                router.add(None, "", instance);
                router
            };
            let tcp_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let server_addr = tcp_listener.local_addr().unwrap();
            info!(
                "JS webhook with HTTP listening on port {}",
                server_addr.port()
            );
            let (server_termination_sender, server_termination_watcher) = watch::channel(());
            let (wh_server_state_sender, wh_server_state_watcher) =
                watch::channel(Arc::new(WebhookServerState {
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                    router: Arc::new(router),
                    fn_registry,
                    max_persisted_value_size_bytes: u64::MAX,
                    request_timeout: std::time::Duration::from_secs(30),
                    max_stream_duration: std::time::Duration::from_secs(600),
                    persist_on_outbound_http,
                }));
            let mut set = tokio::task::JoinSet::new();
            set.spawn(webhook_trigger::server(
                "test-js-http".to_string(),
                tcp_listener,
                engine,
                wh_server_state_watcher,
                db_forwarder_sender,
                db_pool.clone(),
                sim_clock.clone_box(),
                Arc::new(TokioSleep),
                None,
                server_termination_watcher,
                utils::http_activity::HttpActivity::default(),
                None,
                None,
                tokio_util::task::TaskTracker::new(),
            ));
            (
                set,
                server_addr,
                WatchGuard {
                    server_termination_sender,
                    wh_server_state_sender,
                },
                db_pool,
                db_guard,
                db_close,
            )
        }

        #[tokio::test]
        async fn webhook_js_fetch_get() {
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{method, path},
            };
            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/hello"))
                .respond_with(ResponseTemplate::new(200).set_body_string("fetch works"))
                .expect(1)
                .mount(&mock_server)
                .await;

            let url = mock_server.uri();
            let js_source = format!(
                r#"
                export default async function handle(request) {{
                    const resp = await fetch("{url}/hello");
                    const text = await resp.text();
                    return new Response(text);
                }}
                "#
            );

            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender) = start_js_webhook_server_with_http(
                &js_source,
                &allowed,
                None,
                WebhookJsRuntime::BoaWasm,
            )
            .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap();
            assert_eq!((status, body.as_str()), (200, "fetch works"));
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_fetch_reuses_pooled_connection(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            use std::sync::atomic::Ordering;
            test_utils::set_up();
            let (addr, accepted) = crate::http_client::tests::server().await;
            let js_source = format!(
                r#"
                export default async function handle(request) {{
                    let text = "";
                    for (let i = 0; i < 3; i++) {{
                        const resp = await fetch("http://{addr}/");
                        text += await resp.text();
                    }}
                    return new Response(text);
                }}
                "#
            );
            let (_server, server_addr, _termination_sender) = start_js_webhook_server_with_http(
                &js_source,
                &format!("http://{addr}"),
                None,
                runtime,
            )
            .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(200, resp.status().as_u16());
            assert_eq!("okokok", resp.text().await.unwrap());
            assert_eq!(1, accepted.load(Ordering::SeqCst));
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_persists_http_client_traces(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
            #[values(false, true)] persist_on_outbound_http: bool,
        ) {
            use concepts::storage::{
                ExecutionListPagination, ExecutionRequest, ListExecutionsFilter,
                http_client_trace::ResponseTrace,
            };
            use concepts::{ExecutionId, ExecutionMetadata};
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{method, path},
            };
            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/hello"))
                .respond_with(ResponseTemplate::new(200).set_body_string("fetch works"))
                .expect(1)
                .mount(&mock_server)
                .await;
            let url = mock_server.uri();
            // No logs and no child executions: only the opt-in outbound request persistence applies.
            let js_source = format!(
                r#"
                export default async function handle(request) {{
                    const resp = await fetch("{url}/hello");
                    const text = await resp.text();
                    return new Response(text, {{ status: 201 }});
                }}
                "#
            );
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender, db_pool, _db_guard, _db_close) =
                start_js_webhook_server_with_http_and_db(
                    &js_source,
                    &allowed,
                    None,
                    runtime,
                    None,
                    None,
                    persist_on_outbound_http,
                )
                .await;
            let resp = reqwest::get(format!("http://{server_addr}/?q=1"))
                .await
                .unwrap();
            assert_eq!(201, resp.status().as_u16());

            let conn = db_pool.external_api_conn().await.unwrap();
            let executions = conn
                .list_executions(
                    ListExecutionsFilter::default(),
                    ExecutionListPagination::default(),
                )
                .await
                .unwrap();
            if !persist_on_outbound_http {
                assert!(executions.is_empty(), "{executions:?}");
                return;
            }
            let [execution] = executions.as_slice() else {
                panic!("expected one webhook execution, got {executions:?}");
            };
            let ExecutionId::TopLevel(_) = execution.execution_id else {
                panic!("webhook execution must be top-level");
            };
            let conn = db_pool.connection().await.unwrap();
            let metadata = conn
                .get_create_request(&execution.execution_id)
                .await
                .unwrap()
                .metadata;
            assert_eq!(
                Some("GET"),
                metadata.get(ExecutionMetadata::HTTP_METHOD_KEY)
            );
            assert_eq!(
                Some(format!("http://{server_addr}/?q=1").as_str()),
                metadata.get(ExecutionMetadata::HTTP_URI_KEY)
            );
            let (http_client_traces, http_response) = loop {
                let exec_log = conn.get(&execution.execution_id).await.unwrap();
                if let ExecutionRequest::Finished {
                    http_client_traces,
                    http_response,
                    ..
                } = &exec_log.last_event().event
                {
                    break (http_client_traces.clone(), http_response.clone());
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            };
            assert_matches::assert_matches!(
                http_response,
                Some(ResponseTrace {
                    status: Ok(201),
                    ..
                })
            );
            let http_client_traces = http_client_traces.expect("http_client_traces must be Some");
            let [trace] = http_client_traces.as_slice() else {
                panic!("expected one trace, got {http_client_traces:?}");
            };
            assert_eq!("GET", trace.req.method);
            assert_eq!(format!("{url}/hello"), trace.req.uri);
            assert_matches::assert_matches!(
                trace.resp,
                Some(ResponseTrace {
                    status: Ok(200),
                    ..
                })
            );
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_rejects_reserved_response_header(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
            #[values(false, true)] streamed: bool,
        ) {
            use concepts::storage::{
                ExecutionListPagination, ExecutionRequest, ListExecutionsFilter,
                http_client_trace::ResponseTrace,
            };
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{method, path},
            };
            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/hello"))
                .respond_with(ResponseTemplate::new(200).set_body_string("ok"))
                .mount(&mock_server)
                .await;
            let url = mock_server.uri();
            let body = if streamed {
                r#"new ReadableStream({ start(controller) { controller.enqueue(new TextEncoder().encode("x")); controller.close(); } })"#
            } else {
                r#""x""#
            };
            // The fetch makes the execution persistent, so its failure can be read back.
            let js_source = format!(
                r#"
                export default async function handle(request) {{
                    await (await fetch("{url}/hello")).text();
                    return new Response({body}, {{ headers: {{ "Obelisk-Execution-Id": "E_forged" }} }});
                }}
                "#
            );
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender, db_pool, _db_guard, _db_close) =
                start_js_webhook_server_with_http_and_db(
                    &js_source, &allowed, None, runtime, None, None, true,
                )
                .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(500, resp.status().as_u16());
            assert!(resp.headers().get("obelisk-execution-id").is_none());

            let conn = db_pool.external_api_conn().await.unwrap();
            let executions = conn
                .list_executions(
                    ListExecutionsFilter::default(),
                    ExecutionListPagination::default(),
                )
                .await
                .unwrap();
            let [execution] = executions.as_slice() else {
                panic!("expected one webhook execution, got {executions:?}");
            };
            let conn = db_pool.connection().await.unwrap();
            let retval = loop {
                let exec_log = conn.get(&execution.execution_id).await.unwrap();
                if let ExecutionRequest::Finished {
                    retval,
                    http_response,
                    ..
                } = &exec_log.last_event().event
                {
                    if runtime == WebhookJsRuntime::BoaWasm {
                        assert_matches::assert_matches!(
                            http_response,
                            Some(ResponseTrace { status: Err(reason), .. })
                                if reason.contains("obelisk-execution-id")
                        );
                    }
                    break retval.clone();
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            };
            let concepts::SupportedFunctionReturnValue::ExecutionFailure(failure) = retval else {
                panic!("expected an execution failure, got {retval:?}");
            };
            let reason = failure.reason.unwrap_or_default();
            assert!(
                reason.contains("`Obelisk-*` headers are reserved for Obelisk")
                    && reason.to_lowercase().contains("obelisk-execution-id"),
                "{reason}"
            );
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_does_not_see_client_sent_reserved_headers(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    const names = [];
                    request.headers.forEach((_, name) => names.push(name.toLowerCase()));
                    return new Response(names.sort().join(","));
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, runtime).await;
            let resp = reqwest::Client::new()
                .get(format!("http://{server_addr}/"))
                .header("Obelisk-Oidc-Claims", r#"{"sub":"forged"}"#)
                .header("OBELISK-Int-Execution-Id", "E_forged")
                .header("Obelisknet-Actor", "kept")
                .send()
                .await
                .unwrap();
            assert_eq!(200, resp.status().as_u16());
            let names = resp.text().await.unwrap();
            assert!(!names.contains("obelisk-"), "{names}");
            assert!(
                names.split(',').any(|name| name == "obelisknet-actor"),
                "{names}"
            );
        }

        #[tokio::test]
        async fn webhook_js_v8_exposes_http_secret_placeholder() {
            use wiremock::MockServer;

            test_utils::set_up();
            let mock_server = MockServer::start().await;
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let js_source = r#"
                export default function handle() {
                    const token = process.env["API_TOKEN"];
                    return Response.json({ present: Boolean(token), secretLeaked: token === "real-secret" });
                }
            "#;
            let (_server, server_addr, _termination_sender) = start_js_webhook_server_with_http(
                js_source,
                &allowed,
                Some(("API_TOKEN", "real-secret")),
                WebhookJsRuntime::V8,
            )
            .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(
                resp.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({ "present": true, "secretLeaked": false })
            );
        }

        #[derive(Clone, Copy, Debug)]
        enum PendingFetchEnd {
            Complete,
            Timeout,
            Termination,
        }

        #[rstest::rstest]
        #[case::complete(PendingFetchEnd::Complete)]
        #[case::timeout(PendingFetchEnd::Timeout)]
        #[case::termination(PendingFetchEnd::Termination)]
        #[tokio::test]
        async fn webhook_js_v8_parallel_fetch_host_access(#[case] end: PendingFetchEnd) {
            use crate::v8_executor::{V8Cell, V8Executor, V8ExecutorConfig, V8Workload};
            use concepts::storage::DbPoolCloseable as _;
            use std::collections::BTreeMap;
            use tokio::sync::oneshot;

            test_utils::set_up();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream_addr = listener.local_addr().unwrap();
            let (arrived_tx, mut arrived_rx) = mpsc::channel(4);
            let mut upstream = tokio::task::JoinSet::new();
            upstream.spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let arrived_tx = arrived_tx.clone();
                    connections.spawn(async move {
                        let service = hyper::service::service_fn(
                            move |request: hyper::Request<hyper::body::Incoming>| {
                                let arrived_tx = arrived_tx.clone();
                                async move {
                                    let path = request.uri().path().to_owned();
                                    let (release_tx, release_rx) = oneshot::channel();
                                    arrived_tx.send((path.clone(), release_tx)).await.unwrap();
                                    let _ = release_rx.await;
                                    Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                        http_body_util::Full::new(hyper::body::Bytes::from(path)),
                                    ))
                                }
                            },
                        );
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                            .await;
                    });
                }
            });
            let source = format!(
                r"
                    import * as obelisk from 'obelisk:webhook@1.0.0';
                    export default async function handle(request) {{
                        if (request.url.endsWith('/recovery')) return new Response('ok');
                        const first = fetch('http://{upstream_addr}/first');
                        const second = fetch('http://{upstream_addr}/second');
                        await fetch('http://{upstream_addr}/barrier');
                        console.log('logging with two pending fetches');
                        const id = obelisk.executionIdCurrent();
                        const status = obelisk.getStatus(id);
                        const generated = obelisk.executionIdGenerate();
                        await fetch('http://{upstream_addr}/ready');
                        const responses = await Promise.all([first, second]);
                        return Response.json({{
                            id, status, generated,
                            bodies: await Promise.all(responses.map(response => response.text())),
                        }});
                    }}
                "
            );
            let executor = V8Executor::new(V8ExecutorConfig {
                webhooks: V8Cell::standalone(1, 32 * 1024 * 1024),
                ..V8ExecutorConfig::default()
            });
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    &source,
                    &format!("http://{upstream_addr}"),
                    None,
                    WebhookJsRuntime::V8,
                    Some(concepts::storage::LogLevel::Info),
                    Some(executor.clone()),
                    false,
                )
                .await;
            let mut request = tokio::task::JoinSet::new();
            request.spawn(reqwest::get(format!("http://{addr}/")));
            let mut pending = BTreeMap::new();
            for _ in 0..3 {
                let (path, release) = arrived_rx.recv().await.unwrap();
                assert!(pending.insert(path, release).is_none());
            }
            assert!(pending.contains_key("/first"));
            assert!(pending.contains_key("/second"));
            pending.remove("/barrier").unwrap().send(()).unwrap();
            let (path, release) = arrived_rx.recv().await.unwrap();
            assert_eq!(path, "/ready");
            match end {
                PendingFetchEnd::Complete => {
                    release.send(()).unwrap();
                    for (_, release) in pending {
                        release.send(()).unwrap();
                    }
                }
                PendingFetchEnd::Timeout => {}
                PendingFetchEnd::Termination => {
                    guard.server_termination_sender.send(()).unwrap();
                }
            }
            let response = request.join_next().await.unwrap().unwrap();
            match end {
                PendingFetchEnd::Complete => {
                    let response = response.unwrap();
                    assert_eq!(response.status().as_u16(), 200);
                    let result: serde_json::Value = response.json().await.unwrap();
                    assert_eq!(result["bodies"], serde_json::json!(["/first", "/second"]));
                    assert_eq!(result["status"]["status"], "locked");
                    assert_ne!(result["id"], result["generated"]);
                    let conn = db_pool.connection().await.unwrap();
                    let execution_id = result["id"].as_str().unwrap().parse().unwrap();
                    let log = conn.get(&execution_id).await.unwrap();
                    let concepts::storage::ExecutionRequest::Finished {
                        http_client_traces: Some(traces),
                        ..
                    } = &log.last_event().event
                    else {
                        panic!("webhook must persist its HTTP traces on completion");
                    };
                    assert_eq!(traces.len(), 4);
                    assert!(traces.iter().all(|trace| {
                        trace
                            .resp
                            .as_ref()
                            .is_some_and(|response| response.status == Ok(200))
                    }));
                }
                PendingFetchEnd::Timeout => {
                    let response = response.unwrap();
                    assert_eq!(response.status().as_u16(), 408);
                    assert_eq!(response.text().await.unwrap(), "Timeout");
                }
                PendingFetchEnd::Termination => {
                    assert!(
                        response.is_err(),
                        "server termination must close the connection"
                    );
                }
            }
            drop(executor.admit(V8Workload::Webhook).await.unwrap());
            if !matches!(end, PendingFetchEnd::Termination) {
                let recovery = reqwest::get(format!("http://{addr}/recovery"))
                    .await
                    .unwrap();
                assert_eq!(recovery.status().as_u16(), 200);
                assert_eq!(recovery.text().await.unwrap(), "ok");
                guard.server_termination_sender.send(()).unwrap();
            }
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(upstream);
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        #[tokio::test]
        async fn webhook_js_v8_fetch_response_ok() {
            use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&mock_server)
                .await;
            let url = mock_server.uri();
            let js_source = format!(
                r#"
                export default async function handle() {{
                    const response = await fetch("{url}/");
                    return Response.json({{ ok: response.ok }});
                }}
                "#
            );
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, WebhookJsRuntime::V8)
                    .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(
                resp.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({ "ok": true })
            );
        }

        #[tokio::test]
        async fn webhook_js_v8_fetch_streamed_body() {
            use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

            test_utils::set_up();
            let mock_server = MockServer::start().await;
            let body = "x".repeat(256 * 1024);
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body.clone()))
                .expect(1)
                .mount(&mock_server)
                .await;
            let url = mock_server.uri();
            let js_source = format!(
                r#"
                export default async function handle() {{
                    const response = await fetch("{url}/");
                    return new Response(String((await response.text()).length));
                }}
                "#
            );
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, WebhookJsRuntime::V8)
                    .await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(resp.text().await.unwrap(), body.len().to_string());
        }

        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_streams_response_body(#[case] runtime: WebhookJsRuntime) {
            test_utils::set_up();
            // The second event comes long after the first, so the first one must be flushed early.
            let js_source = r"
                export default function handle() {
                    const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
                    const stream = new ReadableStream({
                        async start(controller) {
                            controller.enqueue('data: first\n\n');
                            await sleep(60000);
                            controller.enqueue('data: second\n\n');
                            controller.close();
                        },
                    });
                    return new Response(stream, { headers: { 'content-type': 'text/event-stream' } });
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, runtime).await;
            let mut resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(
                resp.headers().get("content-type").unwrap(),
                "text/event-stream"
            );
            let chunk = tokio::time::timeout(std::time::Duration::from_secs(10), resp.chunk())
                .await
                .expect("first event must arrive before the stream ends")
                .unwrap()
                .unwrap();
            assert_eq!(&chunk[..], b"data: first\n\n");
        }

        #[rstest::rstest]
        #[case::boa_silent(WebhookJsRuntime::BoaWasm, false)]
        #[case::boa_active(WebhookJsRuntime::BoaWasm, true)]
        #[case::v8_silent(WebhookJsRuntime::V8, false)]
        #[case::v8_active(WebhookJsRuntime::V8, true)]
        #[tokio::test]
        async fn webhook_stream_limit_aborts_and_finishes_execution(
            #[case] runtime: WebhookJsRuntime,
            #[case] active: bool,
            #[values(false, true)] declared_length: bool,
        ) {
            use crate::v8_executor::{V8Cell, V8Executor, V8ExecutorConfig, V8Workload};
            use concepts::storage::DbPoolCloseable as _;
            use std::time::Duration;

            test_utils::set_up();
            let source = format!(
                r"
                import {{ executionIdCurrent }} from 'obelisk:webhook@1.0.0';
                export default function handle(request) {{
                    if (request.url.endsWith('/finite')) return new Response('buffered', {{ headers: {{ 'content-length': '8' }} }});
                    console.info('streaming');
                    const stream = new ReadableStream({{
                        async start(controller) {{
                            controller.enqueue('first\n');
                            while (true) {{
                                await new Promise(resolve => setTimeout(resolve, {}));
                                controller.enqueue('ping\n');
                            }}
                        }},
                    }});
                    const headers = {{ 'x-execution-id': executionIdCurrent() }};
                    if ({declared_length}) headers['content-length'] = '9999999';
                    return new Response(stream, {{ headers }});
                }}
            ",
                if active { 20 } else { 60000 }
            );
            let executor = V8Executor::new(V8ExecutorConfig {
                webhooks: V8Cell::standalone(1, 32 * 1024 * 1024),
                ..V8ExecutorConfig::default()
            });
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    &source,
                    "http://127.0.0.1:1",
                    None,
                    runtime,
                    Some(concepts::storage::LogLevel::Info),
                    Some(executor.clone()),
                    false,
                )
                .await;
            guard.set_stream_limit(Duration::from_millis(500));
            let client = reqwest::Client::new();
            let mut response = client.get(format!("http://{addr}/")).send().await.unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::OK);
            assert_eq!(
                response.headers().get("content-length").is_some(),
                declared_length
            );
            let execution_id: concepts::ExecutionId = response.headers()["x-execution-id"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(response.chunk().await.unwrap().unwrap(), "first\n");
            tokio::time::timeout(Duration::from_secs(5), response.bytes())
                .await
                .unwrap()
                .expect_err("an expired stream must not look complete");
            if runtime == WebhookJsRuntime::V8 {
                drop(
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        executor.admit(V8Workload::Webhook),
                    )
                    .await
                    .unwrap()
                    .unwrap(),
                );
            }
            let conn = db_pool.connection().await.unwrap();
            let finished = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(result) = conn
                        .get(&execution_id)
                        .await
                        .ok()
                        .and_then(|log| log.as_finished_result())
                    {
                        break result;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("expired handler must finish even when it was silent");
            assert_matches::assert_matches!(
                finished,
                concepts::SupportedFunctionReturnValue::Ok(_)
            );
            let finite = client
                .get(format!("http://{addr}/finite"))
                .send()
                .await
                .unwrap();
            assert_eq!(finite.headers()["content-length"], "8");
            assert_eq!(finite.text().await.unwrap(), "buffered");
            drop(conn);
            guard.server_termination_sender.send(()).unwrap();
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        /// Boa notices the client leaving on its next write, so the stream keeps writing.
        #[tokio::test]
        async fn webhook_js_boa_stream_client_disconnect_finishes_execution() {
            use concepts::storage::DbPoolCloseable as _;

            test_utils::set_up();
            let source = r"
                import { executionIdCurrent } from 'obelisk:webhook@1.0.0';
                export default function handle() {
                    console.info('streaming');
                    const stream = new ReadableStream({
                        async pull(controller) {
                            await new Promise(resolve => setTimeout(resolve, 20));
                            controller.enqueue(': ping\n\n');
                        },
                    });
                    return new Response(stream, { headers: { 'x-execution-id': executionIdCurrent() } });
                }
            ";
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    source,
                    "http://127.0.0.1:1",
                    None,
                    WebhookJsRuntime::BoaWasm,
                    Some(concepts::storage::LogLevel::Info),
                    None,
                    false,
                )
                .await;
            let mut resp = reqwest::get(format!("http://{addr}/")).await.unwrap();
            let execution_id: concepts::ExecutionId = resp.headers()["x-execution-id"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            assert!(resp.chunk().await.unwrap().unwrap().starts_with(b": ping"));
            drop(resp);
            let conn = db_pool.connection().await.unwrap();
            let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if let Some(result) = conn
                        .get(&execution_id)
                        .await
                        .ok()
                        .and_then(|log| log.as_finished_result())
                    {
                        return result;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("execution must finish after the client disconnects");
            assert_matches::assert_matches!(
                finished,
                concepts::SupportedFunctionReturnValue::Ok(_)
            );
            drop(conn);
            guard.server_termination_sender.send(()).unwrap();
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        /// hyper drops the request future when the client leaves before the response head.
        #[tokio::test]
        async fn webhook_js_v8_client_disconnect_before_response_finishes_execution() {
            use concepts::storage::DbPoolCloseable as _;
            use tokio::io::AsyncReadExt as _;

            test_utils::set_up();
            let upstream = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let upstream_addr = upstream.local_addr().unwrap();
            let source = format!(
                r"
                import {{ executionIdCurrent }} from 'obelisk:webhook@1.0.0';
                export default async function handle() {{
                    console.info('waiting');
                    await fetch('http://{upstream_addr}/' + executionIdCurrent());
                    return new Response('unreachable');
                }}
            "
            );
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    &source,
                    &format!("http://{upstream_addr}"),
                    None,
                    WebhookJsRuntime::V8,
                    Some(concepts::storage::LogLevel::Info),
                    None,
                    false,
                )
                .await;
            let request = tokio::spawn(reqwest::get(format!("http://{addr}/")));
            // The handler is now blocked on the upstream, which never responds.
            let (mut upstream_conn, _) = upstream.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut buf = [0; 1024];
                let n = upstream_conn.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                head.extend_from_slice(&buf[..n]);
            }
            let head = String::from_utf8(head).unwrap();
            let execution_id: concepts::ExecutionId = head
                .strip_prefix("GET /")
                .and_then(|rest| rest.split_once(' '))
                .map(|(id, _)| id)
                .unwrap()
                .parse()
                .unwrap();
            request.abort();
            let conn = db_pool.connection().await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if conn
                        .get(&execution_id)
                        .await
                        .ok()
                        .and_then(|log| log.as_finished_result())
                        .is_some()
                    {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("execution must finish after the client disconnects");
            drop(conn);
            drop(upstream_conn);
            guard.server_termination_sender.send(()).unwrap();
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        /// A server that dies mid-request never closes the execution; its lock expires instead.
        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_execution_is_locked_and_times_out_when_orphaned(
            #[case] runtime: WebhookJsRuntime,
        ) {
            use concepts::storage::{DbPoolCloseable as _, PendingState, PendingStateLocked};
            use concepts::{
                ExecutionFailureKind, FinishedExecutionFailure, SupportedFunctionReturnValue,
            };
            use tokio::io::AsyncReadExt as _;

            test_utils::set_up();
            let upstream = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let upstream_addr = upstream.local_addr().unwrap();
            let source = format!(
                r"
                import {{ executionIdCurrent }} from 'obelisk:webhook@1.0.0';
                export default async function handle() {{
                    console.info('waiting');
                    await fetch('http://{upstream_addr}/' + executionIdCurrent());
                    return new Response('unreachable');
                }}
            "
            );
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    &source,
                    &format!("http://{upstream_addr}"),
                    None,
                    runtime,
                    Some(concepts::storage::LogLevel::Info),
                    None,
                    false,
                )
                .await;
            let request = tokio::spawn(reqwest::get(format!("http://{addr}/")));
            let (mut upstream_conn, _) = upstream.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut buf = [0; 1024];
                let n = upstream_conn.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                head.extend_from_slice(&buf[..n]);
            }
            let head = String::from_utf8(head).unwrap();
            let execution_id: concepts::ExecutionId = head
                .strip_prefix("GET /")
                .and_then(|rest| rest.split_once(' '))
                .map(|(id, _)| id)
                .unwrap()
                .parse()
                .unwrap();
            let conn = db_pool.connection().await.unwrap();

            // The row was created by the log, locked until the request timeout (30s)
            // plus the maximal stream duration (600s) plus slack.
            let log = conn.get(&execution_id).await.unwrap();
            let created_at = log.events[0].created_at;
            let lock_expires_at = assert_matches::assert_matches!(
                conn.get_pending_state(&execution_id).await.unwrap().pending_state,
                PendingState::Locked(PendingStateLocked { lock_expires_at, .. }) => lock_expires_at
            );
            assert_eq!(
                created_at
                    + std::time::Duration::from_secs(30)
                    + std::time::Duration::from_secs(600)
                    + super::super::WEBHOOK_LOCK_SLACK,
                lock_expires_at
            );

            // Simulate a dead server: the expired timers watcher finishes the execution.
            executor::expired_timers_watcher::tick_test(conn.as_ref(), lock_expires_at)
                .await
                .unwrap();
            let retval = conn
                .get(&execution_id)
                .await
                .unwrap()
                .as_finished_result()
                .expect("expired lock must finish the execution");
            assert_matches::assert_matches!(
                retval,
                SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                    kind: ExecutionFailureKind::TimedOut,
                    ..
                })
            );

            request.abort();
            drop(conn);
            drop(upstream_conn);
            guard.server_termination_sender.send(()).unwrap();
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_stream_pull_and_close(#[case] runtime: WebhookJsRuntime) {
            test_utils::set_up();
            let js_source = r"
                export default function handle() {
                    let count = 0;
                    const encoder = new TextEncoder();
                    const stream = new ReadableStream({
                        async pull(controller) {
                            await new Promise(resolve => setTimeout(resolve, 5));
                            count += 1;
                            if (count > 3) controller.close();
                            else controller.enqueue(count % 2 ? `chunk${count};` : encoder.encode(`chunk${count};`));
                        },
                    });
                    return new Response(stream);
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, runtime).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(resp.text().await.unwrap(), "chunk1;chunk2;chunk3;");
        }

        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_stream_error_aborts_body(#[case] runtime: WebhookJsRuntime) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            test_utils::set_up();
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream_addr = upstream.local_addr().unwrap();
            let (release_error, error_released) = tokio::sync::oneshot::channel();
            let mut upstream_task = tokio::task::JoinSet::new();
            upstream_task.spawn(async move {
                let (mut socket, _) = upstream.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0; 1];
                    socket.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                }
                error_released.await.unwrap();
                socket
                    .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                    .await
                    .unwrap();
            });
            let js_source = format!(
                r"
                export default function handle() {{
                    const stream = new ReadableStream({{
                        async start(controller) {{
                            controller.enqueue('partial');
                            await fetch('http://{upstream_addr}/');
                            controller.error(new Error('boom'));
                        }},
                    }});
                    return new Response(stream);
                }}
            "
            );
            let (_server, server_addr, _termination_sender) = start_js_webhook_server_with_http(
                &js_source,
                &format!("http://{upstream_addr}"),
                None,
                runtime,
            )
            .await;
            let mut resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(resp.chunk().await.unwrap().unwrap(), "partial");
            // Hyper must flush the response before the producer errors the body.
            release_error.send(()).unwrap();
            resp.text()
                .await
                .expect_err("an errored stream must not end the body cleanly");
            upstream_task.join_next().await.unwrap().unwrap();
        }

        /// Reading bodies through the stream API, for buffered, streamed and fetched responses.
        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_stream_body_readers(#[case] runtime: WebhookJsRuntime) {
            use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"a":1}"#))
                .mount(&mock_server)
                .await;
            let url = mock_server.uri();
            let js_source = format!(
                r"
                const read = async stream => {{
                    const decoder = new TextDecoder();
                    let text = '';
                    for await (const chunk of stream) text += typeof chunk === 'string' ? chunk : decoder.decode(chunk, {{ stream: true }});
                    return text;
                }};
                export default async function handle() {{
                    const streamed = () => new Response(new ReadableStream({{ start(c) {{ c.enqueue('x'); c.enqueue(new TextEncoder().encode('y')); c.close(); }} }}));
                    return Response.json({{
                        bufferedBody: await read(new Response('abc').body),
                        bufferedText: await new Response('abc').text(),
                        streamedText: await streamed().text(),
                        streamedBytes: (await streamed().bytes()).length,
                        fetchedJson: await (await fetch('{url}/')).json(),
                        fetchedBody: await read((await fetch('{url}/')).body),
                        fetchedStatus: (await fetch('{url}/')).status,
                        isResponse: streamed() instanceof Response,
                    }});
                }}
                "
            );
            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, runtime).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(
                resp.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({
                    "bufferedBody": "abc",
                    "bufferedText": "abc",
                    "streamedText": "xy",
                    "streamedBytes": 2,
                    "fetchedJson": { "a": 1 },
                    "fetchedBody": r#"{"a":1}"#,
                    "fetchedStatus": 200,
                    "isResponse": true,
                })
            );
        }

        /// Returning a fetch response forwards its body as it arrives.
        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_fetch_proxies_streamed_body(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
            #[values(true, false)] wrapped: bool,
        ) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            test_utils::set_up();
            // Upstream sends one event and then keeps the response open.
            let upstream = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let upstream_port = upstream.local_addr().unwrap().port();
            let (upstream_done, upstream_done_rx) = tokio::sync::oneshot::channel::<()>();
            tokio::spawn(async move {
                let (mut socket, _) = upstream.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0; 1];
                    socket.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                }
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\nd\r\ndata: hello\n\n\r\n")
                    .await
                    .unwrap();
                let _ = upstream_done_rx.await;
            });
            let response = if wrapped {
                "new Response(upstream.body, { headers: { 'content-type': upstream.headers.get('content-type') } })"
            } else {
                "upstream"
            };
            let js_source = format!(
                r"
                export default async function handle() {{
                    const upstream = await fetch('http://127.0.0.1:{upstream_port}/events');
                    return {response};
                }}
                "
            );
            let allowed = format!("http://127.0.0.1:{upstream_port}");
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, runtime).await;
            let mut resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(
                resp.headers().get("content-type").unwrap(),
                "text/event-stream"
            );
            let chunk = tokio::time::timeout(std::time::Duration::from_secs(10), resp.chunk())
                .await
                .expect("upstream event must be forwarded before the upstream ends")
                .unwrap()
                .unwrap();
            assert_eq!(&chunk[..], b"data: hello\n\n");
            drop(upstream_done);
        }

        /// Timers fire while a fetch body read is still pending.
        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_timer_fires_during_pending_fetch_read(
            #[case] runtime: WebhookJsRuntime,
        ) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            test_utils::set_up();
            // Upstream sends headers and then keeps the body open without data.
            let upstream = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let upstream_port = upstream.local_addr().unwrap().port();
            let (upstream_done, upstream_done_rx) = tokio::sync::oneshot::channel::<()>();
            tokio::spawn(async move {
                let (mut socket, _) = upstream.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0; 1];
                    socket.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                }
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")
                    .await
                    .unwrap();
                let _ = upstream_done_rx.await;
            });
            let js_source = format!(
                r"
                export default async function handle() {{
                    const upstream = await fetch('http://127.0.0.1:{upstream_port}/events');
                    const read = upstream.body.getReader().read().then(() => 'read');
                    // Let the read start before the timer is set.
                    await new Promise(resolve => setTimeout(resolve, 0));
                    const timer = new Promise(resolve => setTimeout(() => resolve('timer'), 50));
                    return new Response(await Promise.race([read, timer]));
                }}
                "
            );
            let allowed = format!("http://127.0.0.1:{upstream_port}");
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, runtime).await;
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reqwest::get(format!("http://{server_addr}/"))
                    .await
                    .unwrap()
                    .text(),
            )
            .await
            .expect("timer must fire while the read is pending")
            .unwrap();
            assert_eq!(body, "timer");
            drop(upstream_done);
        }

        #[tokio::test]
        async fn webhook_js_v8_stream_client_disconnect_finishes_execution() {
            use crate::v8_executor::{V8Cell, V8Executor, V8ExecutorConfig, V8Workload};
            use concepts::storage::DbPoolCloseable as _;

            test_utils::set_up();
            let source = r"
                import { executionIdCurrent } from 'obelisk:webhook@1.0.0';
                export default function handle() {
                    console.info('streaming');
                    const stream = new ReadableStream({
                        start(controller) { controller.enqueue('data: first\n\n'); setTimeout(() => controller.close(), 60000); },
                    });
                    return new Response(stream, { headers: { 'x-execution-id': executionIdCurrent() } });
                }
            ";
            let executor = V8Executor::new(V8ExecutorConfig {
                webhooks: V8Cell::standalone(1, 32 * 1024 * 1024),
                ..V8ExecutorConfig::default()
            });
            let (mut server, addr, guard, db_pool, db_guard, db_close) =
                start_js_webhook_server_with_http_and_db(
                    source,
                    "http://127.0.0.1:1",
                    None,
                    WebhookJsRuntime::V8,
                    Some(concepts::storage::LogLevel::Info),
                    Some(executor.clone()),
                    false,
                )
                .await;
            let mut resp = reqwest::get(format!("http://{addr}/")).await.unwrap();
            let execution_id: concepts::ExecutionId = resp.headers()["x-execution-id"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(
                &resp.chunk().await.unwrap().unwrap()[..],
                b"data: first\n\n"
            );
            drop(resp);
            // The isolate slot is released once the stream supervisor sees the client leave.
            drop(
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    executor.admit(V8Workload::Webhook),
                )
                .await
                .expect("isolate must be released after the client disconnects")
                .unwrap(),
            );
            let conn = db_pool.connection().await.unwrap();
            let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if let Some(result) = conn
                        .get(&execution_id)
                        .await
                        .ok()
                        .and_then(|log| log.as_finished_result())
                    {
                        return result;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_matches::assert_matches!(
                finished,
                concepts::SupportedFunctionReturnValue::Ok(_)
            );
            drop(conn);
            guard.server_termination_sender.send(()).unwrap();
            server.join_next().await.unwrap().unwrap().unwrap();
            drop(db_pool);
            drop(db_guard);
            db_close.close().await;
        }

        #[rstest::rstest]
        #[case::boa(WebhookJsRuntime::BoaWasm)]
        #[case::v8(WebhookJsRuntime::V8)]
        #[tokio::test]
        async fn webhook_js_text_decoder_stream(#[case] runtime: WebhookJsRuntime) {
            test_utils::set_up();
            let js_source = r"
                export default function handle() {
                    const text = 'až€\u{1F600}b';
                    const bytes = new TextEncoder().encode(text);
                    const results = [];
                    for (let split = 0; split <= bytes.length; split++) {
                        const decoder = new TextDecoder();
                        results.push(decoder.decode(bytes.subarray(0, split), { stream: true }) + decoder.decode(bytes.subarray(split)) === text);
                    }
                    return Response.json({ length: bytes.length, ok: results.every(Boolean), lossy: new TextDecoder().decode(new Uint8Array([0x61, 0xff])) });
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime(js_source, runtime).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(
                resp.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({ "length": 11, "ok": true, "lossy": "a\u{FFFD}" })
            );
        }

        #[tokio::test]
        async fn webhook_js_request_headers() {
            test_utils::set_up();
            // JS handler that returns the x-custom header values as a JSON array.
            // request.headers is a proper Headers object; multiple values for the
            // same header name are combined with a comma by Headers.get().
            let js_source = r#"
                export default function handle(request) {
                    const value = request.headers.get("x-custom");
                    console.log("header value:`" +value + "`");
                    return Response.json(value !== null ? value.split(", ") : []);
                }
                "#;

            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;

            // Send request with multiple values for the same header
            let client = reqwest::Client::new();
            let resp = client
                .get(format!("http://{server_addr}/"))
                .header("x-custom", "value1")
                .header("x-custom", "value2")
                .send()
                .await
                .unwrap();

            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap();
            assert_eq!(status, 200);
            let headers: Vec<String> = serde_json::from_str(&body).unwrap();
            assert_eq!(headers, vec!["value1", "value2"]);
        }

        // Forwarding the incoming `request.headers` (which include the forbidden `host`)
        // to an outbound fetch must succeed on both runtimes: inbound forbidden headers
        // are stripped before the guest sees them, matching wasmtime.
        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_fetch_proxy_headers(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            use wiremock::{
                Mock, MockServer, ResponseTemplate,
                matchers::{header, method},
            };
            test_utils::set_up();
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(header("x-forwarded", "proxy-value"))
                .respond_with(ResponseTemplate::new(200).set_body_string("proxied"))
                .expect(1)
                .mount(&mock_server)
                .await;

            let url = mock_server.uri();
            let js_source = format!(
                r#"
                export default async function handle(request) {{
                    console.log("Got headers", [...request.headers]);
                    return fetch("{url}/", {{ headers: request.headers }});
                }}
                "#
            );

            let allowed = format!("http://127.0.0.1:{}", mock_server.address().port());
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_http(&js_source, &allowed, None, runtime).await;

            let client = reqwest::Client::new();
            let resp = client
                .get(format!("http://{server_addr}/"))
                .header("x-forwarded", "proxy-value")
                .send()
                .await
                .unwrap();

            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap();
            assert_eq!((status, body.as_str()), (200, "proxied"));
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_request_url_uses_public_scheme(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            test_utils::set_up();
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server_with_runtime_and_env(
                    "export default (request) => new Response(request.url);",
                    runtime,
                    Arc::from([]),
                    "",
                    Some(PUBLIC_URL),
                )
                .await;
            assert_request_urls(server_addr).await;
        }

        #[tokio::test]
        async fn webhook_js_env_var() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    return Response.json({
                        configured: process.env["WEBHOOK_TEST_ENV"],
                        routeParam: process.env["item-id"],
                        missingIsUndefined: process.env["MISSING_VAR"] === undefined,
                        legacySourceIsUndefined: process.env["__OBELISK_JS_SOURCE__"] === undefined,
                        legacyFileNameIsUndefined: process.env["__OBELISK_JS_FILE_NAME__"] === undefined,
                    });
                }
            "#;
            for runtime in [WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8] {
                let env_vars = Arc::from([crate::envvar::EnvVar {
                    key: "WEBHOOK_TEST_ENV".to_string(),
                    val: "configured-value".to_string(),
                }]);
                let (_server, server_addr, _termination_sender) =
                    start_js_webhook_server_with_runtime_and_env(
                        js_source,
                        runtime,
                        env_vars,
                        "/items/:item-id",
                        None,
                    )
                    .await;
                let resp = reqwest::get(format!("http://{server_addr}/items/42"))
                    .await
                    .unwrap();
                assert_eq!(resp.status().as_u16(), 200);
                let body: serde_json::Value = resp.json().await.unwrap();
                assert_eq!(
                    body,
                    serde_json::json!({
                        "configured": "configured-value",
                        "routeParam": "42",
                        "missingIsUndefined": true,
                        "legacySourceIsUndefined": true,
                        "legacyFileNameIsUndefined": true,
                    })
                );
            }
        }

        #[tokio::test]
        async fn webhook_js_request_body_text() {
            test_utils::set_up();
            let js_source = r#"
                export default async function handle(request) {
                    const text = await request.text();
                    return new Response(text, { headers: { "content-type": "text/plain" } });
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let client = reqwest::Client::new();
            let resp = client
                .post(format!("http://{server_addr}/"))
                .body("hello from body")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(resp.text().await.unwrap(), "hello from body");
        }

        #[tokio::test]
        async fn webhook_js_request_body_json() {
            test_utils::set_up();
            let js_source = r"
                export default async function handle(request) {
                    const data = await request.json();
                    return Response.json({ received: data });
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let client = reqwest::Client::new();
            let resp = client
                .post(format!("http://{server_addr}/"))
                .header("content-type", "application/json")
                .body(r#"{"name":"world","value":42}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["received"]["name"], "world");
            assert_eq!(body["received"]["value"], 42);
        }

        #[tokio::test]
        async fn webhook_js_request_body_form_data() {
            test_utils::set_up();
            let js_source = r"
                export default async function handle(request) {
                    const form = await request.formData();
                    return Response.json(form);
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let client = reqwest::Client::new();
            let resp = client
                .post(format!("http://{server_addr}/"))
                .header("content-type", "application/x-www-form-urlencoded")
                .body("name=Alice&city=Wonderland")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["name"], "Alice");
            assert_eq!(body["city"], "Wonderland");
        }

        #[tokio::test]
        async fn webhook_js_request_body_empty() {
            test_utils::set_up();
            // GET request with no body — text() should return an empty string.
            let js_source = r"
                export default async function handle(request) {
                    const text = await request.text();
                    return new Response(JSON.stringify({ len: text.length }));
                }
            ";
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["len"], 0);
        }

        #[tokio::test]
        async fn webhook_js_generate_execution_id() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    const id1 = obelisk.executionIdGenerate();
                    const id2 = obelisk.executionIdGenerate();
                    return Response.json({
                        id1,
                        id2,
                        different: id1 !== id2,
                        hasPrefix: id1.startsWith("E_"),
                    });
                }
            "#;
            let (_server, server_addr, _termination_sender) =
                start_js_webhook_server(js_source).await;
            let resp = reqwest::get(format!("http://{server_addr}/"))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["different"], serde_json::json!(true));
            assert_eq!(body["hasPrefix"], serde_json::json!(true));
        }

        /// Test harness for JS webhook tests that need to call activities/workflows.
        struct JsWebhookWithActivitiesHarness {
            #[expect(dead_code)]
            server_set: tokio::task::JoinSet<Result<(), WebhookServerError>>,
            server_addr: SocketAddr,
            activity_exec: executor::executor::ExecTask,
            #[expect(dead_code)]
            activity_close_tx: tokio::sync::watch::Sender<bool>,
            sim_clock: SimClock,
            db_pool: Arc<dyn concepts::storage::DbPool>,
            #[expect(dead_code)]
            db_close: db_tests::DbPoolCloseableWrapper,
            #[expect(dead_code)]
            guard: WatchGuard,
        }

        impl JsWebhookWithActivitiesHarness {
            async fn new(js_source: &str) -> Self {
                Self::new_with_backtrace(js_source, false).await
            }

            async fn new_with_backtrace(js_source: &str, backtrace_persist: bool) -> Self {
                Self::new_with_runtime(js_source, backtrace_persist, WebhookJsRuntime::BoaWasm)
                    .await
            }

            async fn new_with_runtime(
                js_source: &str,
                backtrace_persist: bool,
                runtime: WebhookJsRuntime,
            ) -> Self {
                use crate::activity::activity_worker::test::compile_activity;
                use crate::activity::activity_worker::tests::new_activity_fibo;
                use concepts::time::TokioSleep;
                use executor::executor::LockingStrategy;

                let sim_clock = SimClock::default();
                let (_guard, db_pool, db_close) = db_tests::Database::Sqlite.set_up().await;

                // Set up fibo activity worker
                let (activity_exec, activity_close_tx) = new_activity_fibo(
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    TokioSleep,
                    LockingStrategy::ByComponentDigest,
                )
                .await;

                // Create fn_registry with fibo activity
                let fn_registry = TestingFnRegistry::new_from_components(vec![
                    compile_activity(
                        test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY,
                    )
                    .await,
                    compile_activity(
                        test_programs_http_get_activity_builder::TEST_PROGRAMS_HTTP_GET_ACTIVITY,
                    )
                    .await,
                    compile_activity(
                        test_programs_serde_activity_builder::TEST_PROGRAMS_SERDE_ACTIVITY,
                    )
                    .await,
                ]);

                let engine =
                    Engines::get_webhook_engine(EngineConfig::on_demand_testing()).unwrap();
                let (db_forwarder_sender, _) = mpsc::channel(1);
                let wasm_file = webhook_js_runtime_builder::WEBHOOK_JS_RUNTIME;

                let router = {
                    let runnable_component =
                        RunnableComponent::new(wasm_file, &engine, ComponentType::WebhookEndpoint)
                            .unwrap();
                    let instance = WebhookEndpointCompiled::new(
                        WebhookEndpointConfig {
                            memory: None,
                            component_id: ComponentId::new(
                                ComponentType::WebhookEndpoint,
                                StrVariant::empty(),
                                ComponentDigest(calculate_sha256_file(wasm_file).await.unwrap().0),
                            )
                            .unwrap(),
                            forward_stdout: Some(StdOutputConfig::Stdout),
                            forward_stderr: Some(StdOutputConfig::Stdout),
                            env_vars: Arc::from([]),
                            exposed_secrets: Arc::from([]),
                            fuel: None,
                            backtrace_persist,
                            subscription_interruption: None,
                            logs_store_min_level: None,
                            allowed_hosts: Arc::from([]),
                            global_http_config:
                                crate::http_request_policy::GlobalHttpConfig::default(),
                            secrets: Arc::new(crate::http_request_policy::NoSecrets),
                            js_config: Some(WebhookEndpointJsConfig {
                                entry_path: "index.js".to_string(),
                                files: std::collections::BTreeMap::from([(
                                    "index.js".to_string(),
                                    version_obelisk_test_imports(js_source),
                                )]),
                            }),
                            config_section_hint:
                                crate::http_hooks::ConfigSectionHint::WebhookEndpointJs,
                        },
                        runnable_component,
                    )
                    .unwrap()
                    .with_js_runtime(runtime)
                    .link(&engine, fn_registry.as_ref())
                    .unwrap();
                    let mut router = MethodAwareRouter::default();
                    router.add(None, "", instance);
                    router
                };

                let tcp_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                    .await
                    .unwrap();
                let server_addr = tcp_listener.local_addr().unwrap();
                info!(
                    "JS webhook with activities listening on port {}",
                    server_addr.port()
                );
                let (server_termination_sender, server_termination_watcher) = watch::channel(());
                let (wh_server_state_sender, wh_server_state_watcher) =
                    watch::channel(Arc::new(WebhookServerState {
                        deployment_id: DEPLOYMENT_ID_DUMMY,
                        policy_event_id: concepts::prefixed_ulid::SystemEventId::generate(),
                        router: Arc::new(router),
                        fn_registry,
                        max_persisted_value_size_bytes: u64::MAX,
                        request_timeout: std::time::Duration::from_secs(30),
                        max_stream_duration: std::time::Duration::from_secs(600),
                        persist_on_outbound_http: false,
                    }));
                let mut server_set = tokio::task::JoinSet::new();
                server_set.spawn(webhook_trigger::server(
                    "test-js-activities".to_string(),
                    tcp_listener,
                    engine,
                    wh_server_state_watcher,
                    db_forwarder_sender,
                    db_pool.clone(),
                    sim_clock.clone_box(),
                    Arc::new(TokioSleep),
                    None,
                    server_termination_watcher,
                    utils::http_activity::HttpActivity::default(),
                    None,
                    None,
                    tokio_util::task::TaskTracker::new(),
                ));

                Self {
                    server_set,
                    server_addr,
                    activity_exec,
                    activity_close_tx,
                    sim_clock,
                    db_pool,
                    db_close,
                    guard: WatchGuard {
                        server_termination_sender,
                        wh_server_state_sender,
                    },
                }
            }

            async fn tick_activity(&self) -> usize {
                use concepts::prefixed_ulid::RunId;
                self.activity_exec
                    .tick_test_await(self.sim_clock.now(), RunId::generate())
                    .await
                    .len()
            }
        }

        #[tokio::test]
        async fn webhook_js_call_activity() {
            test_utils::set_up();
            let js_source = r#"
                import * as dynamic from "obelisk:webhook-dynamic@1.0.0";
                export default function handle(request) {
                    // Call fibo(10) directly
                    const result = dynamic.call("testing:fibo/fibo.fibo", [10]);
                    return Response.json({ result });
                }
            "#;

            let harness = JsWebhookWithActivitiesHarness::new(js_source).await;

            // Start the webhook request in background
            let server_addr = harness.server_addr;
            let fetch_task = tokio::spawn(async move {
                reqwest::get(format!("http://{server_addr}/"))
                    .await
                    .unwrap()
            });

            // Poll until the activity is pending and execute it
            while harness.tick_activity().await == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            // Get the response
            let resp = fetch_task.await.unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["result"], serde_json::json!(55)); // fibo(10) = 55
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_date_scheduling(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            use std::str::FromStr as _;

            test_utils::set_up();
            let js_source = r#"
                import { fiboSchedule } from "testing:fibo-obelisk-schedule/fibo";
                import * as obelisk from "obelisk:webhook@1.0.0";
                import * as dynamic from "obelisk:webhook-dynamic@1.0.0";
                export default function handle(request) {
                    const typed = fiboSchedule(new Date(2000000000123), 10);
                    const dynamicId = obelisk.executionIdGenerate();
                    dynamic.schedule(dynamicId, "testing:fibo/fibo.fibo", [10], new Date(2000000000456));
                    let invalidRejected = false;
                    try { fiboSchedule(new Date(NaN), 10); }
                    catch (e) { invalidRejected = e instanceof TypeError; }
                    return Response.json({ typed, dynamicId, invalidRejected });
                }
            "#;
            let harness =
                JsWebhookWithActivitiesHarness::new_with_runtime(js_source, false, runtime).await;
            let resp = reqwest::get(format!("http://{}/", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["invalidRejected"], true);
            let conn = harness.db_pool.connection().await.unwrap();
            for (key, millis) in [
                ("typed", 2_000_000_000_123_i64),
                ("dynamicId", 2_000_000_000_456),
            ] {
                let execution_id =
                    concepts::ExecutionId::from_str(body[key].as_str().unwrap()).unwrap();
                let request = conn.get_create_request(&execution_id).await.unwrap();
                assert_eq!(request.scheduled_at.as_millisecond(), millis);
            }
        }

        #[rstest::rstest]
        #[case::typed(false)]
        #[case::dynamic(true)]
        #[tokio::test]
        async fn webhook_js_import_policy(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
            #[case] dynamic_enabled: bool,
        ) {
            test_utils::set_up();
            let declaration = if dynamic_enabled {
                "export { call as declaredCall } from 'obelisk:webhook-dynamic@1.0.0';"
            } else {
                "import { fibo } from 'testing:fibo/fibo'; import { fiboSchedule } from 'testing:fibo-obelisk-schedule/fibo';"
            };
            let dispatch = if dynamic_enabled {
                "const module = await import('obelisk:webhook-dynamic@1.0.0'); module.schedule(base.executionIdGenerate(), 'testing:fibo/fibo.fibo', [1], {seconds: 60}); const result = module.call('testing:fibo/fibo.fibo', [10]);"
            } else {
                "fiboSchedule({seconds: 60}, 1); const result = fibo(10);"
            };
            let source = format!(
                r"
                import * as base from 'obelisk:webhook@1.0.0';
                {declaration}
                export default async function handle() {{
                    if (base.call !== undefined || base.schedule !== undefined || globalThis.__obeliskHost !== undefined ||
                        globalThis.__obeliskUnwrap !== undefined) throw 'leaked dynamic API';
                    for (const specifier of ['obelisk-internal:webhook', 'OBELISK-INTERNAL:webhook']) {{
                        let internalRejected = false;
                        try {{ await import(specifier); }} catch (_) {{ internalRejected = true; }}
                        if (!internalRejected) throw 'internal module accessible';
                    }}
                    if (!{dynamic_enabled}) {{
                        let rejected = false;
                        try {{ await import('obelisk:webhook-dynamic@1.0.0'); }} catch (_) {{ rejected = true; }}
                        if (!rejected) throw 'undeclared dynamic module accessible';
                        if (typeof Deno !== 'undefined') {{
                            for (const op of ['call', 'schedule']) {{
                                rejected = false;
                                try {{ Deno.core.ops.op_webhook_host({{op, args: {{target: 'testing:http/http-get.get', params: ['http://unused']}}}}); }}
                                catch (e) {{ rejected = String(e).includes('undeclared target'); }}
                                if (!rejected) throw 'raw op escaped import scope: ' + op;
                            }}
                        }}
                    }}
                    {dispatch}
                    return Response.json({{result}});
                }}
            "
            );
            let harness =
                JsWebhookWithActivitiesHarness::new_with_runtime(&source, false, runtime).await;
            let server_addr = harness.server_addr;
            let fetch = tokio::spawn(async move {
                reqwest::get(format!("http://{server_addr}/"))
                    .await
                    .unwrap()
            });
            while harness.tick_activity().await == 0 {
                assert!(
                    !fetch.is_finished(),
                    "webhook failed before calling the activity"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let response = fetch.await.unwrap();
            assert_eq!(response.status().as_u16(), 200);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({"result": 55})
            );
            let executions = harness
                .db_pool
                .external_api_conn()
                .await
                .unwrap()
                .list_executions(
                    concepts::storage::ListExecutionsFilter {
                        show_derived: true,
                        ..Default::default()
                    },
                    concepts::storage::ExecutionListPagination::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                executions.len(),
                3,
                "only the webhook, declared direct call, and scheduled execution may exist"
            );
            assert_eq!(
                executions
                    .iter()
                    .filter(|execution| execution.ffqn.to_string() == "testing:fibo/fibo.fibo")
                    .count(),
                2
            );
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn webhook_js_schedule_with_id(
            #[values(WebhookJsRuntime::BoaWasm, WebhookJsRuntime::V8)] runtime: WebhookJsRuntime,
        ) {
            use concepts::{ExecutionId, JoinSetId, JoinSetKind, storage::Version};
            use std::time::Duration;
            test_utils::set_up();
            let js_source = r#"
                import { fiboSchedule, fiboScheduleWithId } from "testing:fibo-obelisk-schedule/fibo";
                import * as dynamic from "obelisk:webhook-dynamic@1.0.0";
                export default function handle(request) {
                    const query = new URL(request.url).searchParams;
                    const executionId = query.get('id');
                    const n = Number(query.get('n') ?? 10);
                    const schedule = query.has('immediate') ? { executionId } : { executionId, seconds: Number(query.get('seconds') ?? 60) };
                    try {
                        if (query.has('with-id')) return Response.json(fiboScheduleWithId(executionId, schedule, n));
                        if (query.has('dynamic')) { dynamic.schedule(executionId, 'testing:fibo/fibo.fibo', [n], schedule); return Response.json(executionId); }
                        return Response.json(fiboSchedule(schedule, n));
                    } catch (e) { return new Response(String(e), { status: 409 }); }
                }
            "#;
            let harness =
                JsWebhookWithActivitiesHarness::new_with_runtime(js_source, false, runtime).await;
            let id = ExecutionId::generate();
            let url = format!("http://{}/?id={id}", harness.server_addr);
            let mut requests = tokio::task::JoinSet::new();
            for suffix in ["", "&with-id", "&dynamic", "", "&with-id", "&dynamic"] {
                let url = format!("{url}{suffix}");
                requests.spawn(async move {
                    let response = reqwest::get(url).await.unwrap();
                    assert_eq!(
                        response.status().as_u16(),
                        200,
                        "{}",
                        response.text().await.unwrap()
                    );
                });
            }
            while let Some(result) = requests.join_next().await {
                result.unwrap();
            }
            let conn = harness.db_pool.connection().await.unwrap();
            let original = conn
                .get_execution_event(&id, &Version::new(0))
                .await
                .unwrap();
            harness
                .sim_clock
                .move_time_forward(Duration::from_secs(120));
            for suffix in ["", "&with-id", "&dynamic"] {
                assert_eq!(
                    reqwest::get(format!("{url}{suffix}"))
                        .await
                        .unwrap()
                        .status()
                        .as_u16(),
                    200
                );
            }
            for suffix in [
                "&seconds=61",
                "&n=11",
                "&immediate",
                "&with-id&seconds=61",
                "&dynamic&n=11",
            ] {
                assert_eq!(
                    reqwest::get(format!("{url}{suffix}"))
                        .await
                        .unwrap()
                        .status()
                        .as_u16(),
                    409
                );
            }
            let join_set = JoinSetId::new(JoinSetKind::Named, "derived".into()).unwrap();
            let derived = id.next_level(&join_set);
            for invalid_id in ["invalid".to_string(), derived.to_string()] {
                for suffix in ["", "&with-id", "&dynamic"] {
                    assert_eq!(
                        reqwest::get(format!(
                            "http://{}/?id={invalid_id}{suffix}",
                            harness.server_addr
                        ))
                        .await
                        .unwrap()
                        .status()
                        .as_u16(),
                        409
                    );
                }
            }
            let immediate_id = ExecutionId::generate();
            let immediate_url = format!(
                "http://{}/?id={immediate_id}&immediate",
                harness.server_addr
            );
            assert_eq!(
                reqwest::get(&immediate_url)
                    .await
                    .unwrap()
                    .status()
                    .as_u16(),
                200
            );
            harness.sim_clock.move_time_forward(Duration::from_secs(1));
            assert_eq!(
                reqwest::get(&immediate_url)
                    .await
                    .unwrap()
                    .status()
                    .as_u16(),
                200
            );
            assert_eq!(
                original,
                conn.get_execution_event(&id, &Version::new(0))
                    .await
                    .unwrap()
            );
        }

        #[tokio::test]
        async fn webhook_js_schedule_activity() {
            use std::str::FromStr as _;

            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    // Schedule fibo(10) for later execution
                    const execId = obelisk.executionIdGenerate();
                    obelisk.schedule(execId, "testing:fibo/fibo.fibo", [10], { seconds: 60 });
                    return Response.json({ execId });
                }
            "#;

            let harness = JsWebhookWithActivitiesHarness::new(js_source).await;
            let resp = reqwest::get(format!("http://{}/", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();

            // Verify an execution ID was returned
            let exec_id_str = body["execId"].as_str().unwrap();
            assert!(
                exec_id_str.starts_with("E_"),
                "Expected execution ID prefix"
            );

            // Verify the execution was created in the database
            let exec_id = concepts::ExecutionId::from_str(exec_id_str).unwrap();
            let conn = harness.db_pool.connection().await.unwrap();
            let create_req = conn.get_create_request(&exec_id).await.unwrap();
            assert_eq!(
                "testing:fibo/fibo.fibo",
                create_req.ffqn.to_string().as_str()
            );
        }

        #[tokio::test]
        async fn webhook_js_backtrace_persistence_is_opt_in() {
            use concepts::storage::BacktraceFilter;
            use std::str::FromStr as _;

            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    const execId = obelisk.executionIdGenerate();
                    obelisk.schedule(execId, "testing:fibo/fibo.fibo", [10]);
                    return Response.json({ execId });
                }
            "#;

            for backtrace_persist in [false, true] {
                let harness = JsWebhookWithActivitiesHarness::new_with_backtrace(
                    js_source,
                    backtrace_persist,
                )
                .await;
                let resp = reqwest::get(format!("http://{}/", harness.server_addr))
                    .await
                    .unwrap();
                assert_eq!(resp.status().as_u16(), 200);
                let body: serde_json::Value = resp.json().await.unwrap();
                let exec_id =
                    concepts::ExecutionId::from_str(body["execId"].as_str().unwrap()).unwrap();

                let conn = harness.db_pool.connection().await.unwrap();
                let create_req = conn.get_create_request(&exec_id).await.unwrap();
                let webhook_execution_id = create_req.scheduled_by.unwrap();
                let conn = harness.db_pool.external_api_conn().await.unwrap();
                let backtrace = conn
                    .get_backtrace(&webhook_execution_id, BacktraceFilter::Last)
                    .await;

                if backtrace_persist {
                    assert!(
                        !backtrace.unwrap().wasm_backtrace.frames.is_empty(),
                        "enabled webhook must persist a captured backtrace"
                    );
                } else {
                    assert!(
                        backtrace.is_err(),
                        "webhook must not persist a backtrace by default"
                    );
                }
            }
        }

        #[tokio::test]
        async fn webhook_js_get_status() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    // Schedule for later, then check status
                    const execId = obelisk.executionIdGenerate();
                    obelisk.schedule(execId, "testing:fibo/fibo.fibo", [10], { seconds: 60 });
                    const status = obelisk.getStatus(execId);
                    return Response.json({ execId, executionStatus: status });
                }
            "#;

            let harness = JsWebhookWithActivitiesHarness::new(js_source).await;
            let resp = reqwest::get(format!("http://{}/", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();

            // Verify status is "pendingAt" (scheduled for later)
            assert_eq!(
                body["executionStatus"]["status"],
                serde_json::json!("pendingAt")
            );
        }

        #[tokio::test]
        async fn webhook_js_try_get_pending() {
            test_utils::set_up();
            let js_source = r#"
                export default function handle(request) {
                    // Schedule now but don't wait for completion
                    const execId = obelisk.executionIdGenerate();
                    obelisk.schedule(execId, "testing:fibo/fibo.fibo", [10]);
                    const result = obelisk.tryGet(execId);
                    return Response.json({ pending: result === undefined });
                }
            "#;

            let harness = JsWebhookWithActivitiesHarness::new(js_source).await;
            let resp = reqwest::get(format!("http://{}/", harness.server_addr))
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();

            // Should return undefined since activity hasn't run yet
            assert_eq!(body["pending"], serde_json::json!(true));
        }

        #[tokio::test]
        async fn webhook_js_call_with_error() {
            test_utils::set_up();
            // fibo(50) returns err in the test activity (n > 40 returns error).
            // fibo returns result<u64> (no err type), so the child fails with a unit
            // err: a ChildError whose `.value` is undefined.
            let js_source = r#"
                import * as obelisk from "obelisk:webhook@1.0.0";
                import * as dynamic from "obelisk:webhook-dynamic@1.0.0";
                export default function handle(request) {
                    try {
                        dynamic.call("testing:fibo/fibo.fibo", [50]);
                        return Response.json({ threw: false });
                    } catch (e) {
                        return Response.json({
                            threw: true,
                            isChildErr: e instanceof obelisk.ChildError,
                            isError: e instanceof Error,
                            valueIsUndefined: e.value === undefined,
                            cancelled: e.cancelled,
                            hasChildId: typeof e.childId === "string",
                        });
                    }
                }
            "#;

            let harness = JsWebhookWithActivitiesHarness::new(js_source).await;

            let server_addr = harness.server_addr;
            let fetch_task = tokio::spawn(async move {
                reqwest::get(format!("http://{server_addr}/"))
                    .await
                    .unwrap()
            });

            // Poll until the activity is pending and execute it
            while harness.tick_activity().await == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            let resp = fetch_task.await.unwrap();
            assert_eq!(resp.status().as_u16(), 200);
            let body: serde_json::Value = resp.json().await.unwrap();
            // Should have caught a ChildError with an undefined value
            // (unit err), which is a business err (not cancelled), and a child id.
            assert_eq!(body["threw"], serde_json::json!(true));
            assert_eq!(body["isChildErr"], serde_json::json!(true));
            assert_eq!(body["isError"], serde_json::json!(true));
            assert_eq!(body["valueIsUndefined"], serde_json::json!(true));
            assert_eq!(body["cancelled"], serde_json::json!(false));
            assert_eq!(body["hasChildId"], serde_json::json!(true));
        }

        #[tokio::test]
        async fn webhook_js_child_platform_failure_keeps_projected_value() {
            use crate::workflow::workflow_worker::tests::write_stub_response;
            use concepts::storage::{
                ExecutionListPagination, FunctionNameFilter, ListExecutionsFilter,
            };
            use concepts::{
                ExecutionFailureKind, ExecutionId, FinishedExecutionFailure,
                SupportedFunctionReturnValue,
            };

            test_utils::set_up();
            let cases = [
                (
                    "import { fibo } from 'testing:fibo/fibo';",
                    "fibo(1);",
                    "testing:fibo/fibo.fibo",
                    true,
                    serde_json::Value::Null,
                ),
                (
                    "import { get } from 'testing:http/http-get';",
                    "get('http://unused');",
                    "testing:http/http-get.get",
                    false,
                    serde_json::json!("execution_failed"),
                ),
                (
                    "import { trap } from 'testing:serde/serde';",
                    "trap();",
                    "testing:serde/serde.trap",
                    false,
                    serde_json::json!("execution_failed"),
                ),
            ];

            for (import, call, target_ffqn, value_is_undefined, expected_value) in cases {
                let js_source = format!(
                    r"
                    {import}
                    export default function handle(_request) {{
                        try {{
                            {call}
                            return Response.json({{ threw: false }});
                        }} catch (e) {{
                            return Response.json({{
                                threw: true,
                                isChildError: e instanceof obelisk.ChildError,
                                valueIsUndefined: e.value === undefined,
                                value: e.value ?? null,
                                failureKind: e.failureKind,
                                cancelled: e.cancelled,
                                hasChildId: typeof e.childId === 'string',
                            }});
                        }}
                    }}
                    "
                );
                let harness = JsWebhookWithActivitiesHarness::new(&js_source).await;
                let server_addr = harness.server_addr;
                let fetch_task = tokio::spawn(async move {
                    reqwest::get(format!("http://{server_addr}/"))
                        .await
                        .unwrap()
                });

                let child_execution_id = loop {
                    let conn = harness.db_pool.external_api_conn().await.unwrap();
                    let executions = conn
                        .list_executions(
                            ListExecutionsFilter {
                                function_name_filter: Some(FunctionNameFilter::FunctionName(
                                    target_ffqn.to_string(),
                                )),
                                show_derived: true,
                                ..Default::default()
                            },
                            ExecutionListPagination::default(),
                        )
                        .await
                        .unwrap();
                    if let Some(execution) = executions
                        .into_iter()
                        .find(|execution| execution.ffqn.to_string() == target_ffqn)
                    {
                        break match execution.execution_id {
                            ExecutionId::Derived(id) => id,
                            ExecutionId::TopLevel(_) => {
                                panic!("activity execution must be derived")
                            }
                        };
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                };
                let conn = harness.db_pool.connection_test().await.unwrap();
                write_stub_response(
                    conn.as_ref(),
                    harness.sim_clock.now(),
                    child_execution_id,
                    SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                        kind: ExecutionFailureKind::Uncategorized,
                        reason: Some("injected platform failure".to_string()),
                        detail: None,
                    }),
                )
                .await;

                let resp = fetch_task.await.unwrap();
                assert_eq!(resp.status().as_u16(), 200);
                let body: serde_json::Value = resp.json().await.unwrap();
                assert_eq!(body["threw"], serde_json::json!(true));
                assert_eq!(
                    body["isChildError"],
                    serde_json::json!(true),
                    "unexpected webhook response: {body}"
                );
                assert_eq!(
                    body["valueIsUndefined"],
                    serde_json::json!(value_is_undefined)
                );
                assert_eq!(body["value"], expected_value);
                assert_eq!(body["failureKind"], serde_json::json!("uncategorized"));
                assert_eq!(body["cancelled"], serde_json::json!(false));
                assert_eq!(body["hasChildId"], serde_json::json!(true));
            }
        }
    }

    #[test]
    fn routes() {
        let mut router = MethodAwareRouter::default();
        router.add(Some(Method::GET), "/foo", 1);
        router.add(Some(Method::GET), "/foo/*", 2);
        router.add(None, "/foo", 3);
        router.add(None, "/*", 4);
        router.add(None, "/", 5);
        router.add(Some(Method::GET), "/path/:param1/:param2", 6);

        assert_eq!(
            1,
            **router
                .find(&Method::GET, &Uri::from_static("/foo"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            2,
            **router
                .find(&Method::GET, &Uri::from_static("/foo/"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            2,
            **router
                .find(&Method::GET, &Uri::from_static("/foo/foo/"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            2,
            **router
                .find(&Method::GET, &Uri::from_static("/foo/foo/bar"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            3,
            **router
                .find(&Method::POST, &Uri::from_static("/foo"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            5,
            **router
                .find(&Method::GET, &Uri::from_static("/"))
                .unwrap()
                .handler()
        );

        let found = router
            .find(&Method::GET, &Uri::from_static("/path/p1/p2"))
            .unwrap();
        assert_eq!(6, **found.handler());
        assert_eq!(
            hashbrown::HashMap::from([("param1", "p1"), ("param2", "p2")]),
            found
                .params()
                .into_iter()
                .collect::<hashbrown::HashMap<_, _>>()
        );
        let found = router
            .find(&Method::GET, &Uri::from_static("/path/p1/p2/p3"))
            .unwrap();
        assert_eq!(4, **found.handler());
    }

    #[test]
    fn routes_empty_fallback() {
        let mut router = MethodAwareRouter::default();
        router.add(Some(Method::GET), "/foo", 1);
        router.add(None, "", 9);

        assert_eq!(
            1,
            **router
                .find(&Method::GET, &Uri::from_static("/foo"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            9,
            **router
                .find(&Method::GET, &Uri::from_static("/"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            9,
            **router
                .find(&Method::GET, &Uri::from_static("/x"))
                .unwrap()
                .handler()
        );
        assert_eq!(
            9,
            **router
                .find(&Method::GET, &Uri::from_static("/x/"))
                .unwrap()
                .handler()
        );
    }
}

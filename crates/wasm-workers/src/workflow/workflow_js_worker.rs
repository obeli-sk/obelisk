//! JS workflow worker that wraps a `WorkflowWorker` running the Boa WASM component.
//!
//! The Boa component exports `obelisk-workflow:workflow-js-runtime/execute.run(fn-name, js-code, params-json) -> result<result<string, string>, js-runtime-error>`.
//! This wrapper translates the user's typed interface `func(params) -> result<T, E>`
//! into calls to the Boa component, deserializing the JSON-encoded ok string as the configured type.

use super::workflow_runtime::{RuntimePrepareError, WorkflowInvocation, WorkflowRuntime};
use super::workflow_worker::{
    BacktraceCapture, RepairError, WorkflowWorker, WorkflowWorkerCompiled,
};
use super::workflow_worker::{CallFuncResult, RunError};
use crate::activity::cancel_registry::CancelRegistry;
use crate::component_logger::LogStrageConfig;
use crate::js_imports::NamedFnImport;
use crate::workflow::deadline_tracker::DeadlineTrackerFactory;
use crate::workflow::native_v8_workflow_runtime::NativeV8WorkflowRuntime;
#[cfg(test)]
use crate::workflow::replay_advance::ReplayResponse;
use crate::workflow::replay_advance::{AdvanceError, MeasuredReplayResponse, ReplayAdvanceable};
use crate::workflow::replay_advance::{AdvanceResponse, ReplayError};
use async_trait::async_trait;
use concepts::prefixed_ulid::DeploymentId;
use concepts::storage::{BacktraceInfo, DbPool};
use concepts::{
    ComponentType, ExecutionId, FunctionFqn, FunctionMetadata, FunctionRegistry, IfcFqnName,
    PackageIfcFns, ParameterType, Params, ResultParsingError, ResultParsingErrorFromVal,
    ReturnTypeExtendable, SupportedFunctionReturnValue,
};
use executor::worker::{Worker, WorkerContext, WorkerResult, WorkerResultOk};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tracing::{debug, info};
use utils::wasm_tools::WasmComponent;
use val_json::type_wrapper::{TypeKey, TypeWrapper, indexmap::IndexMap};
use val_json::wast_val::{WastVal, WastValWithType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowJsRuntime {
    BoaWasm,
    V8,
}

struct BoaWasmRuntime {
    inner: Arc<dyn WorkflowRuntime>,
    entry_path: String,
    files: BTreeMap<String, String>,
    return_type: ReturnTypeExtendable,
    resolved_imports: HashMap<IfcFqnName, Vec<NamedFnImport>>,
}

struct BoaWasmInvocation {
    inner: Box<dyn WorkflowInvocation>,
    return_type: ReturnTypeExtendable,
}

#[async_trait]
impl WorkflowRuntime for BoaWasmRuntime {
    async fn prepare(
        &self,
        workflow_ctx: super::workflow_ctx::WorkflowCtx,
        component_id: &concepts::ComponentId,
        _ffqn: &FunctionFqn,
        params: &Params,
        fuel: Option<u64>,
        instance_permit: Option<std::sync::Arc<tokio::sync::OwnedSemaphorePermit>>,
    ) -> Result<Box<dyn WorkflowInvocation>, RuntimePrepareError> {
        let (ffqn, params) = boa_invocation(
            params,
            self.entry_path.clone(),
            &self.files,
            &self.resolved_imports,
            workflow_ctx.native_backtrace_enabled(),
        );
        let inner = self
            .inner
            .prepare(
                workflow_ctx,
                component_id,
                &ffqn,
                &params,
                fuel,
                instance_permit,
            )
            .await?;
        Ok(Box::new(BoaWasmInvocation {
            inner,
            return_type: self.return_type.clone(),
        }))
    }
}

#[async_trait]
impl WorkflowInvocation for BoaWasmInvocation {
    async fn invoke(self: Box<Self>, assigned_fuel: Option<u64>) -> CallFuncResult {
        let (retval, workflow_ctx) = self.inner.invoke(assigned_fuel).await?;
        let version = workflow_ctx.version().clone();
        match map_boa_result(retval, &self.return_type, version) {
            Ok(retval) => Ok((retval, workflow_ctx)),
            Err(BoaResultError::Parsing(err)) => {
                Err(RunError::ResultParsingError(err, Box::new(workflow_ctx)))
            }
            Err(BoaResultError::CannotInstantiate(reason)) => {
                Err(RunError::CannotInstantiate(reason, Box::new(workflow_ctx)))
            }
        }
    }
}

enum BoaResultError {
    Parsing(ResultParsingError),
    CannotInstantiate(String),
}

fn boa_invocation(
    params: &Params,
    entry_path: String,
    files: &BTreeMap<String, String>,
    resolved_imports: &HashMap<IfcFqnName, Vec<NamedFnImport>>,
    backtrace_enabled: bool,
) -> (FunctionFqn, Params) {
    let params_json = params.as_json_values().expect("stored params are JSON");
    let params_json = params_json
        .iter()
        .map(|value| Value::String(serde_json::to_string(value).unwrap()))
        .collect();
    let imports_json = resolved_imports
        .iter()
        .map(|(ifc_fqn, functions)| {
            serde_json::json!({
                "ifc_fqn": ifc_fqn.to_string(),
                "functions": functions.iter().map(|function| serde_json::json!({
                    "js_name": function.js_name,
                    "wit_name": function.wit_name,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let files_json = files
        .iter()
        .map(|(path, source)| serde_json::json!([path, source]))
        .collect();
    let values: Arc<[Value]> = Arc::from([
        Value::String(entry_path),
        Value::Array(files_json),
        Value::Array(params_json),
        Value::Bool(backtrace_enabled),
        Value::Array(imports_json),
    ]);
    let named_import = TypeWrapper::Record(IndexMap::from([
        (TypeKey::new_kebab("js-name"), TypeWrapper::String),
        (TypeKey::new_kebab("wit-name"), TypeWrapper::String),
    ]));
    let resolved_import = TypeWrapper::Record(IndexMap::from([
        (TypeKey::new_kebab("ifc-fqn"), TypeWrapper::String),
        (
            TypeKey::new_kebab("functions"),
            TypeWrapper::List(Box::new(named_import)),
        ),
    ]));
    let params = Params::from_json_values(
        values,
        [
            &TypeWrapper::String,
            &TypeWrapper::List(Box::new(TypeWrapper::Tuple(Box::new([
                TypeWrapper::String,
                TypeWrapper::String,
            ])))),
            &TypeWrapper::List(Box::new(TypeWrapper::String)),
            &TypeWrapper::Bool,
            &TypeWrapper::List(Box::new(resolved_import)),
        ]
        .into_iter(),
    )
    .expect("Boa invocation types are static");
    (
        FunctionFqn::new_static_tuple(("obelisk-workflow:workflow-js-runtime/execute", "run")),
        params,
    )
}

fn map_boa_result(
    retval: SupportedFunctionReturnValue,
    return_type: &ReturnTypeExtendable,
    version: concepts::storage::Version,
) -> Result<SupportedFunctionReturnValue, BoaResultError> {
    match retval {
        SupportedFunctionReturnValue::Ok(Some(WastValWithType {
            value: WastVal::Result(result),
            ..
        })) => {
            let (value, is_ok) = match result {
                Ok(value) => (value, true),
                Err(value) => (value, false),
            };
            let value = value.map(|value| match *value {
                WastVal::String(json) => serde_json::from_str(&json).unwrap(),
                _ => unreachable!("Boa returns JSON strings"),
            });
            let mapped = if is_ok {
                crate::js_worker_utils::map_ok_variant_fatal(value, return_type, version)
            } else {
                crate::js_worker_utils::map_err_variant_fatal(value, return_type, version)
            };
            mapped.map_err(|(err, _)| match err {
                executor::worker::FatalError::ResultParsingError(err) => {
                    BoaResultError::Parsing(err)
                }
                executor::worker::FatalError::CannotInstantiate { reason, .. } => {
                    BoaResultError::CannotInstantiate(reason)
                }
                err => unreachable!("unexpected JavaScript result mapping error: {err:?}"),
            })
        }
        SupportedFunctionReturnValue::Err(Some(error)) => {
            let WastVal::Variant(name, payload) = error.value else {
                unreachable!("Boa runtime errors are variants")
            };
            let reason = payload.and_then(|payload| match *payload {
                WastVal::String(reason) => Some(reason),
                _ => None,
            });
            match name.as_snake_str() {
                "wrong_return_type" | "wrong_thrown_type" => Err(BoaResultError::Parsing(
                    ResultParsingError::ResultParsingErrorFromVal(
                        ResultParsingErrorFromVal::TypeCheckError(reason.unwrap()),
                    ),
                )),
                "cannot_instantiate" | "unresolved_import" => {
                    Err(BoaResultError::CannotInstantiate(reason.unwrap()))
                }
                "entry_not_found" => Err(BoaResultError::CannotInstantiate(
                    "JavaScript entry module was not found".into(),
                )),
                "execution_failed" => Ok(SupportedFunctionReturnValue::ExecutionFailure(
                    concepts::FinishedExecutionFailure {
                        kind: concepts::ExecutionFailureKind::Uncategorized,
                        reason: Some("js-runtime execution-failed".into()),
                        detail: None,
                    },
                )),
                name => unreachable!("unexpected Boa runtime error: {name}"),
            }
        }
        retval @ SupportedFunctionReturnValue::ExecutionFailure(_) => Ok(retval),
        retval => unreachable!("unexpected Boa result: {retval:?}"),
    }
}

/// Compiled JS workflow. Holds the compiled Boa WASM component + JS source + user FFQN.
pub struct WorkflowJsWorkerCompiled {
    inner: WorkflowWorkerCompiled,
    js_entry_path: String,
    js_files: BTreeMap<String, String>,
    user_return_type: ReturnTypeExtendable,
    /// User interface parsed from synthesized WIT — provides exports, extensions, and WIT text.
    user_wasm_component: WasmComponent,
}

#[derive(Clone)]
pub enum WorkflowJsRuntimeExt {
    BoaWasm,
    V8(crate::v8_executor::V8Executor),
}

impl WorkflowJsWorkerCompiled {
    pub fn new(
        inner: WorkflowWorkerCompiled,
        js_source: String,
        js_file_name: String,
        user_ffqn: &FunctionFqn,
        user_params: &[ParameterType],
        user_return_type: ReturnTypeExtendable,
    ) -> Result<Self, utils::wasm_tools::DecodeError> {
        Self::new_graph(
            inner,
            js_file_name.clone(),
            BTreeMap::from([(js_file_name, js_source)]),
            user_ffqn,
            user_params,
            user_return_type,
        )
    }

    pub fn new_graph(
        inner: WorkflowWorkerCompiled,
        js_entry_path: String,
        js_files: BTreeMap<String, String>,
        user_ffqn: &FunctionFqn,
        user_params: &[ParameterType],
        user_return_type: ReturnTypeExtendable,
    ) -> Result<Self, utils::wasm_tools::DecodeError> {
        let user_wasm_component = WasmComponent::new_from_fn_signature(
            user_ffqn,
            user_params,
            &user_return_type,
            ComponentType::Workflow,
            "js-workflow",
        )?;
        Ok(Self::new_graph_with_wasm_component(
            inner,
            js_entry_path,
            js_files,
            user_return_type,
            user_wasm_component,
        ))
    }

    #[must_use]
    pub fn new_graph_with_wasm_component(
        inner: WorkflowWorkerCompiled,
        js_entry_path: String,
        js_files: BTreeMap<String, String>,
        user_return_type: ReturnTypeExtendable,
        user_wasm_component: WasmComponent,
    ) -> Self {
        Self {
            inner,
            js_entry_path,
            js_files,
            user_return_type,
            user_wasm_component,
        }
    }

    #[must_use]
    pub fn exported_functions_ext(&self) -> &[FunctionMetadata] {
        self.user_wasm_component.exported_functions(true)
    }

    #[must_use]
    pub fn exports_hierarchy_ext(&self) -> &[PackageIfcFns] {
        self.user_wasm_component.exports_hierarchy_ext()
    }

    #[must_use]
    pub fn js_files(&self) -> &BTreeMap<String, String> {
        &self.js_files
    }

    /// Return WIT text describing the user interface including extension packages.
    /// Returns `None` if WIT generation fails (should not happen for valid configs).
    #[must_use]
    pub fn wit(&self) -> String {
        self.user_wasm_component.wit()
    }

    pub fn link_with_runtime_and_pool(
        self,
        fn_registry: Arc<dyn FunctionRegistry>,
        runtime: WorkflowJsRuntimeExt,
    ) -> Result<WorkflowJsWorkerLinked, crate::WasmFileError> {
        // Resolve JS imports against the function registry before linking.
        // This validates named imports and resolves namespace imports (`import *`).
        // Parse errors in JS source are caught here early rather than at runtime.
        let resolved_imports = resolve_js_imports(
            self.js_files.values().map(String::as_str),
            fn_registry.as_ref(),
            WORKFLOW_BUILTIN_MODULES,
        )
        .map_err(|e| crate::WasmFileError::linking_error("JS import resolution", e))?;

        let linked = match runtime {
            WorkflowJsRuntimeExt::BoaWasm => self.inner.link(fn_registry)?.map_runtime(|inner| {
                Arc::new(BoaWasmRuntime {
                    inner,
                    entry_path: self.js_entry_path.clone(),
                    files: self.js_files.clone(),
                    return_type: self.user_return_type.clone(),
                    resolved_imports,
                })
            }),
            WorkflowJsRuntimeExt::V8(v8_executor) => self.inner.link_native(
                fn_registry,
                Arc::new(
                    NativeV8WorkflowRuntime::new(
                        self.js_entry_path.clone(),
                        self.js_files.clone(),
                        self.user_return_type.clone(),
                        resolved_imports,
                        v8_executor,
                    )
                    .map_err(|e| crate::WasmFileError::linking_error("JS dispatch policy", e))?,
                ),
            ),
        };
        Ok(WorkflowJsWorkerLinked {
            inner: linked,
            user_exports_noext: self.user_wasm_component.exported_functions(false).to_vec(),
        })
    }
}

pub struct WorkflowJsWorkerLinked {
    inner: super::workflow_worker::WorkflowWorkerLinked,
    user_exports_noext: Vec<FunctionMetadata>,
}

impl WorkflowJsWorkerLinked {
    pub fn into_worker(
        self,
        deployment_id: DeploymentId,
        db_pool: Arc<dyn DbPool>,
        deadline_factory: Arc<DeadlineTrackerFactory>,
        cancel_registry: CancelRegistry,
        logs_storage_config: Option<LogStrageConfig>,
    ) -> WorkflowJsWorker {
        let inner = self.inner.into_worker(
            deployment_id,
            db_pool,
            deadline_factory,
            cancel_registry,
            logs_storage_config,
        );
        WorkflowJsWorker {
            inner,
            user_exports_noext: self.user_exports_noext,
        }
    }
}

pub struct WorkflowJsWorker {
    inner: WorkflowWorker,
    user_exports_noext: Vec<FunctionMetadata>,
}

use crate::js_imports::{WORKFLOW_BUILTIN_MODULES, resolve_js_imports};

impl WorkflowJsWorker {
    pub async fn capture_backtraces(
        &self,
        execution_id: ExecutionId,
    ) -> Result<Vec<BacktraceInfo>, ReplayError> {
        assert!(
            self.inner.deadline_factory.is_for_replay(),
            "capture_backtraces() requires DeadlineTrackerFactory::Replay"
        );
        let db_conn = self
            .inner
            .db_pool
            .connection()
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let log = db_conn
            .get(&execution_id)
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let ffqn = log.ffqn().clone();
        let params = log.params().clone();
        let (writes, backtraces, _fatal_error, _db_conn, _measurements) = self
            .inner
            .capture_replay_writes_from_log(
                execution_id,
                log,
                ffqn,
                params,
                db_conn,
                BacktraceCapture::Full,
            )
            .await?;
        Ok(WorkflowWorker::collect_write_backtraces(writes, backtraces))
    }

    /// See [`WorkflowWorker::persist_backtraces`].
    pub async fn persist_backtraces(
        &self,
        execution_id: ExecutionId,
    ) -> Result<usize, ReplayError> {
        let captured = self.capture_backtraces(execution_id.clone()).await?;
        let db_conn = self
            .inner
            .db_pool
            .connection()
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let next_version = db_conn
            .get(&execution_id)
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?
            .next_version;
        Ok(WorkflowWorker::trim_and_persist_backtraces(
            db_conn.as_ref(),
            &execution_id,
            &next_version,
            captured,
        )
        .await?)
    }
}

#[async_trait]
impl Worker for WorkflowJsWorker {
    fn exported_functions_noext(&self) -> &[FunctionMetadata] {
        &self.user_exports_noext
    }

    async fn run(&self, ctx: WorkerContext) -> WorkerResult {
        let inner_worker_ok = self.inner.run(ctx).await?;
        debug!("Workflow worker returned {inner_worker_ok:?}");

        match inner_worker_ok {
            WorkerResultOk::DbUpdatedByWorkerOrWatcher => {
                Ok(WorkerResultOk::DbUpdatedByWorkerOrWatcher)
            }
            finished @ WorkerResultOk::RunFinished(_) => Ok(finished),
        }
    }
}

impl WorkflowJsWorker {
    /// Replay a JS workflow execution for debugging/verification.
    ///
    /// This function recreates the workflow execution from the database log,
    /// transforming the context to call the workflow-js-runtime just like the
    /// regular `run` method does.
    pub async fn replay(
        &self,
        execution_id: ExecutionId,
        backtrace_capture: BacktraceCapture,
    ) -> Result<MeasuredReplayResponse, ReplayError> {
        assert!(
            self.inner.deadline_factory.is_for_replay(),
            "replay() requires DeadlineTrackerFactory::Replay"
        );
        let db_conn = self
            .inner
            .db_pool
            .connection()
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let log = db_conn
            .get(&execution_id)
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let already_finished_result = log.as_finished_result();
        let ffqn = log.ffqn().clone();
        let params = log.params().clone();

        let (captured_writes, _backtraces, fatal_error, _db_conn, measurements) = self
            .inner
            .capture_replay_writes_from_log(
                execution_id,
                log,
                ffqn,
                params,
                db_conn,
                backtrace_capture,
            )
            .await?;
        // Drop replay-only metadata.
        let captured_writes: Vec<_> = captured_writes
            .into_iter()
            .map(|internal_write| internal_write.write)
            .collect();

        WorkflowWorker::transform_replay_to_response(
            captured_writes,
            fatal_error,
            already_finished_result,
            measurements,
        )
    }

    pub async fn repair(
        &self,
        execution_id: ExecutionId,
        writes: Vec<concepts::storage::CapturedDbWrite>,
    ) -> Result<(), RepairError> {
        self.inner
            .repair_with_exports(&self.user_exports_noext, execution_id, writes)
            .await
    }

    /// Advance a paused JS workflow by one interrupt boundary.
    pub async fn advance(
        &self,
        execution_id: ExecutionId,
        requested: ReplayAdvanceable,
        backtrace_capture: BacktraceCapture,
    ) -> Result<AdvanceResponse, AdvanceError> {
        assert!(
            self.inner.deadline_factory.is_for_replay(),
            "advance() requires DeadlineTrackerFactory::Replay"
        );
        info!("Advance to requested {requested:?}");
        let db_conn = self
            .inner
            .db_pool
            .connection()
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        let log = db_conn
            .get(&execution_id)
            .await
            .map_err(concepts::storage::DbErrorWrite::from)?;
        if requested.captured_writes.is_empty() {
            return Err(AdvanceError::NoWrites);
        }
        if let Some(expected_version) = requested.starting_version()
            && log.next_version != *expected_version
        {
            return Err(AdvanceError::VersionMismatch {
                expected: log.next_version,
            });
        }

        let old_version = log.next_version.clone();
        let ffqn = log.ffqn().clone();
        let params = log.params().clone();
        let log_forwarder_sender = self
            .inner
            .logs_storage_config
            .as_ref()
            .map(|config| &config.log_sender);
        let (fresh_replay, _backtraces, _fatal_error, db_conn, _measurements) = self
            .inner
            .capture_replay_writes_from_log(
                execution_id,
                log,
                ffqn,
                params,
                db_conn,
                backtrace_capture,
            )
            .await
            .map_err(AdvanceError::from)?;
        Ok(WorkflowWorker::advance_from_log(
            db_conn.as_ref(),
            &self.inner.cancel_registry,
            log_forwarder_sender,
            requested,
            fresh_replay,
            old_version,
        )
        .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RunnableComponent;
    use crate::activity::activity_worker::test::compile_activity;
    use crate::activity::activity_worker::tests::new_activity_fibo;
    use crate::cancellation_driver;
    use crate::engines::{EngineConfig, Engines};
    use crate::testing_fn_registry::TestingFnRegistry;
    use crate::v8_executor::V8Executor;
    use crate::workflow::deadline_tracker::{
        DeadlineTrackerFactory, deadline_tracker_factory_test,
    };
    use crate::workflow::workflow_worker::tests::{
        build_workflow_replay_worker_from_worker, compile_workflow_worker_runnable,
        write_stub_response,
    };
    use crate::workflow::workflow_worker::{
        JoinNextBlockingStrategy, WorkflowConfig, WorkflowConfigMode,
    };
    use assert_matches::assert_matches;
    use concepts::component_id::{COMPONENT_DIGEST_DUMMY, ComponentDigest, Digest};
    use concepts::prefixed_ulid::{DEPLOYMENT_ID_DUMMY, DelayId, DeploymentId, ExecutorId, RunId};
    use concepts::storage::{
        CapturedDbWrite, ComponentUpgradeOutcome, ComponentUpgradeReason, CreateRequest, Created,
        DbConnectionTest, DbPool, DbPoolCloseable, ExecutionRequest, HistoryEvent, JoinSetRequest,
        JoinSetResponse, Locked, LogEntry, LogInfoAppendRow, LogLevel, PendingState,
        PendingStateFinished, PendingStateFinishedError, PendingStateFinishedResultKind,
        PendingStatePendingAt, Version, wait_for_pending_state_fn,
    };
    use concepts::time::{ClockFn, TokioSleep};
    use concepts::{
        ComponentRetryConfig, ComponentType, ExecutionId, ExecutionMetadata, StrVariant,
        TypeWrapperTopLevel,
    };
    use concepts::{
        ExecutionFailureKind, FinishedExecutionFailure, Params, SupportedFunctionReturnValue,
    };
    use db_tests::Database;
    use executor::executor::{ExecConfig, ExecTask, LockingStrategy};
    use executor::worker::RunFinished;
    use executor::worker::{FatalError, WorkerContext, WorkerError, WorkerResultOk};
    use executor::{expired_timers_watcher, worker::Worker};
    use insta::assert_json_snapshot;
    use jiff::Timestamp;
    use rstest::rstest;
    use serde_json::json;
    use sha2::{Digest as ShaDigest, Sha256};
    use std::str::FromStr as _;
    use std::time::Duration;
    use test_db_macro::expand_enum_database;
    use test_utils::sim_clock::SimClock;
    use test_utils::{ExecutionLogSanitized, redact_component_digest};
    use tokio::sync::mpsc;
    use tracing::{info, info_span};
    use val_json::type_wrapper::{TypeKey, TypeWrapper, indexmap::IndexMap};
    use val_json::wast_val::ValKey;
    use val_json::wast_val::{WastVal, WastValWithType};
    use wasmtime::Engine;

    type ExecTaskAndClose = (ExecTask, tokio::sync::watch::Sender<bool>);

    const FIBO_10_OUTPUT: u64 = 55;

    fn drain_forwarded_log_messages(
        receiver: &mut mpsc::Receiver<LogInfoAppendRow>,
    ) -> Vec<String> {
        let mut messages = Vec::new();
        loop {
            match receiver.try_recv() {
                Ok(LogInfoAppendRow {
                    log_entry: LogEntry::Log { message, .. },
                    ..
                }) => messages.push(message),
                Ok(_) => {}
                Err(
                    tokio::sync::mpsc::error::TryRecvError::Empty
                    | tokio::sync::mpsc::error::TryRecvError::Disconnected,
                ) => break,
            }
        }
        messages
    }

    fn default_return_type() -> ReturnTypeExtendable {
        ReturnTypeExtendable {
            type_wrapper_tl: TypeWrapperTopLevel {
                ok: Some(Box::new(TypeWrapper::String)),
                err: Some(Box::new(TypeWrapper::String)),
            },
            wit_type: StrVariant::Static("result<string, string>"),
        }
    }

    fn single_list_of_strings_params() -> Vec<ParameterType> {
        vec![ParameterType {
            type_wrapper: TypeWrapper::List(Box::new(TypeWrapper::String)),
            name: StrVariant::Static("params"),
            wit_type: StrVariant::Static("list<string>"),
        }]
    }

    fn workflow_js_component_digest(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        params: &[ParameterType],
        return_type: &ReturnTypeExtendable,
    ) -> ComponentDigest {
        let mut hasher = Sha256::new();
        hasher.update(b"workflow_js:");
        hasher.update(js_source.as_bytes());
        hasher.update(user_ffqn.to_string().as_bytes());
        for param in params {
            hasher.update(param.wit_type.as_ref().as_bytes());
        }
        hasher.update(return_type.wit_type.as_bytes());
        ComponentDigest(Digest(hasher.finalize().into()))
    }

    /// Build a [`WorkflowJsWorker`] configured for replay/advance.
    #[allow(clippy::too_many_arguments)]
    fn build_js_replay_worker(
        deployment_id: concepts::prefixed_ulid::DeploymentId,
        component_id: concepts::ComponentId,
        runnable_component: &RunnableComponent,
        workflow_engine: Arc<wasmtime::Engine>,
        fn_registry: Arc<dyn FunctionRegistry>,
        db_pool: Arc<dyn DbPool>,
        logs_storage_config: Option<LogStrageConfig>,
        clock_fn: Box<dyn concepts::time::ClockFn>,
        js_source: String,
        user_return_type: ReturnTypeExtendable,
        max_replay_captured_writes: Option<usize>,
    ) -> WorkflowJsWorker {
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-fn");
        build_js_replay_worker_with_signature(
            deployment_id,
            component_id,
            runnable_component,
            workflow_engine,
            fn_registry,
            db_pool,
            logs_storage_config,
            clock_fn,
            js_source,
            &user_ffqn,
            &single_list_of_strings_params(),
            user_return_type,
            max_replay_captured_writes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_js_replay_worker_with_signature(
        deployment_id: concepts::prefixed_ulid::DeploymentId,
        component_id: concepts::ComponentId,
        runnable_component: &RunnableComponent,
        workflow_engine: Arc<wasmtime::Engine>,
        fn_registry: Arc<dyn FunctionRegistry>,
        db_pool: Arc<dyn DbPool>,
        logs_storage_config: Option<LogStrageConfig>,
        clock_fn: Box<dyn concepts::time::ClockFn>,
        js_source: String,
        user_ffqn: &FunctionFqn,
        params: &[ParameterType],
        user_return_type: ReturnTypeExtendable,
        max_replay_captured_writes: Option<usize>,
    ) -> WorkflowJsWorker {
        let config = WorkflowConfig {
            memory: None,
            component_id,
            stub_wasi: true,
            fuel: None,
            mode: WorkflowConfigMode::Replay {
                // `None` in tests means effectively unbounded.
                max_replay_captured_writes: max_replay_captured_writes.unwrap_or(usize::MAX),
            },
        };
        let compiled = WorkflowWorkerCompiled::new_with_config(
            runnable_component.clone(),
            config,
            workflow_engine,
            clock_fn,
        )
        .unwrap();
        let js_compiled = WorkflowJsWorkerCompiled::new(
            compiled,
            js_source,
            "index.js".to_string(),
            user_ffqn,
            params,
            user_return_type,
        )
        .unwrap();
        let linked = js_compiled
            .link_with_runtime_and_pool(
                fn_registry,
                WorkflowJsRuntimeExt::V8(V8Executor::default()),
            )
            .unwrap();
        linked.into_worker(
            deployment_id,
            db_pool,
            Arc::new(DeadlineTrackerFactory::for_replay()),
            CancelRegistry::new(),
            logs_storage_config,
        )
    }

    async fn new_js_workflow_worker_with_return_type(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        return_type: ReturnTypeExtendable,
    ) -> (
        Arc<dyn Worker>,
        db_tests::DbGuard,
        db_tests::DbPoolCloseableWrapper,
    ) {
        new_js_workflow_worker_with_signature(
            js_source,
            user_ffqn,
            &single_list_of_strings_params(),
            return_type,
            WorkflowJsRuntimeExt::V8(V8Executor::default()),
        )
        .await
    }

    async fn new_js_workflow_worker_with_signature(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        params: &[ParameterType],
        return_type: ReturnTypeExtendable,
        runtime: WorkflowJsRuntimeExt,
    ) -> (
        Arc<dyn Worker>,
        db_tests::DbGuard,
        db_tests::DbPoolCloseableWrapper,
    ) {
        let engine = Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let cancel_registry = CancelRegistry::new();
        let clock_fn: Box<dyn ClockFn> = SimClock::epoch().clone_box();

        let component_id = concepts::ComponentId::new(
            ComponentType::Workflow,
            StrVariant::Static("test_js_workflow"),
            COMPONENT_DIGEST_DUMMY,
        )
        .unwrap();

        // Compile the Boa WASM component
        let wasm_path = workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME;
        let runnable_component =
            RunnableComponent::new(wasm_path, &engine, component_id.component_type).unwrap();

        let config = WorkflowConfig {
            memory: None,
            component_id: component_id.clone(),
            stub_wasi: false,
            fuel: None,
            mode: WorkflowConfigMode::Real {
                join_next_blocking_strategy: JoinNextBlockingStrategy::Interrupt,
                lock_extension: Some(Duration::from_secs(1)),
                max_events_per_run: usize::MAX,
                response_refresh_interval: usize::MAX,
            },
        };

        let compiled = WorkflowWorkerCompiled::new_with_config(
            runnable_component.clone(),
            config,
            engine,
            clock_fn.clone_box(),
        )
        .unwrap();

        let js_compiled = WorkflowJsWorkerCompiled::new(
            compiled,
            version_obelisk_test_imports(js_source),
            "index.js".to_string(),
            user_ffqn,
            params,
            return_type,
        )
        .unwrap();

        let fn_registry: Arc<dyn FunctionRegistry> =
            TestingFnRegistry::new_from_components(Vec::new());
        let linked = js_compiled
            .link_with_runtime_and_pool(fn_registry, runtime)
            .unwrap();

        let (guard, db_pool, db_close) = db_tests::Database::Sqlite.set_up().await;
        let deadline_factory = Arc::new(DeadlineTrackerFactory::new(clock_fn));

        (
            Arc::new(linked.into_worker(
                DEPLOYMENT_ID_DUMMY,
                db_pool,
                deadline_factory,
                cancel_registry,
                None,
            )),
            guard,
            db_close,
        )
    }

    async fn new_js_workflow_worker(
        js_source: &str,
        user_ffqn: &FunctionFqn,
    ) -> (
        Arc<dyn Worker>,
        db_tests::DbGuard,
        db_tests::DbPoolCloseableWrapper,
    ) {
        new_js_workflow_worker_with_return_type(js_source, user_ffqn, default_return_type()).await
    }

    /// Like `new_js_workflow_worker` but returns the Result from `link()` for testing error cases.
    fn try_link_js_workflow_worker(
        js_source: &str,
        user_ffqn: &FunctionFqn,
    ) -> Result<WorkflowJsWorkerLinked, crate::WasmFileError> {
        let engine = Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let clock_fn: Box<dyn ClockFn> = SimClock::epoch().clone_box();

        let component_id = concepts::ComponentId::new(
            ComponentType::Workflow,
            StrVariant::Static("test_js_workflow"),
            COMPONENT_DIGEST_DUMMY,
        )
        .unwrap();

        let wasm_path = workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME;
        let runnable_component =
            RunnableComponent::new(wasm_path, &engine, component_id.component_type).unwrap();

        let config = WorkflowConfig {
            memory: None,
            component_id,
            stub_wasi: false,
            fuel: None,
            mode: WorkflowConfigMode::Real {
                join_next_blocking_strategy: JoinNextBlockingStrategy::Interrupt,
                lock_extension: None,
                max_events_per_run: usize::MAX,
                response_refresh_interval: usize::MAX,
            },
        };

        let compiled =
            WorkflowWorkerCompiled::new_with_config(runnable_component, config, engine, clock_fn)
                .unwrap();

        let js_compiled = WorkflowJsWorkerCompiled::new(
            compiled,
            version_obelisk_test_imports(js_source),
            "index.js".to_string(),
            user_ffqn,
            &single_list_of_strings_params(),
            default_return_type(),
        )
        .unwrap();

        let fn_registry: Arc<dyn FunctionRegistry> =
            TestingFnRegistry::new_from_components(Vec::new());
        js_compiled.link_with_runtime_and_pool(
            fn_registry,
            WorkflowJsRuntimeExt::V8(V8Executor::default()),
        )
    }

    fn make_worker_context(ffqn: FunctionFqn, params: &[String]) -> WorkerContext {
        // The user function signature is: func(params: list<string>) -> result<string, string>
        // So we wrap the params in a list
        let params_json: Vec<serde_json::Value> = vec![json!(params)];
        let component_id = concepts::ComponentId::new(
            ComponentType::Workflow,
            StrVariant::Static("test_js_workflow"),
            COMPONENT_DIGEST_DUMMY,
        )
        .unwrap();
        WorkerContext {
            execution_id: ExecutionId::generate(),
            metadata: ExecutionMetadata::empty(),
            component_digest: component_id.component_digest.clone(),
            ffqn,
            params: Params::from_json_values_test(params_json),
            event_history: Vec::new(),
            responses: Vec::new(),
            parent: None,
            version: Version::new(0),
            can_be_retried: true,
            worker_span: info_span!("js_workflow_test"),
            locked_event: Locked {
                component_id,
                executor_id: ExecutorId::generate(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                run_id: RunId::generate(),
                lock_expires_at: jiff::Timestamp::UNIX_EPOCH + jiff::SignedDuration::from_secs(60),
                retry_config: ComponentRetryConfig::WORKFLOW,
            },
            execution_interrupt_watcher: tokio::sync::watch::channel(false).1,
            instance_permit: None,
        }
    }

    fn extract_string(val: &WastVal) -> String {
        match val {
            WastVal::String(s) => s.clone(),
            other => panic!("expected string, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn workflow_js_simple_return() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "hello");
        let js_source = r#"
            export default function hello() {
                return "hello world";
            }
        "#;

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let ok_val = output.expect("should have ok value");
        assert_eq!(extract_string(&ok_val.value), "hello world");
    }

    #[tokio::test]
    async fn workflow_js_async_fn() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "hello");
        let js_source = r#"
            export default async function hello() {
                return "hello world";
            }
        "#;

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let ok_val = output.expect("should have ok value");
        assert_eq!(extract_string(&ok_val.value), "hello world");
    }

    #[tokio::test]
    async fn workflow_js_async_fn_drains_nested_awaits() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "hello");
        let js_source = r"
            async function increment(value) {
                return await Promise.resolve(value + 1);
            }

            export default async function hello() {
                let value = 0;
                for (let i = 0; i < 128; i += 1) {
                    value = await increment(value);
                }
                return String(value);
            }
        ";

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let ok_val = output.expect("should have ok value");
        assert_eq!(extract_string(&ok_val.value), "128");
    }

    #[tokio::test]
    async fn workflow_js_with_params() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "greet");
        let js_source = r#"
            export default function greet(params) {
                let name = params[0];
                let greeting = params[1];
                return greeting + ", " + name + "!";
            }
        "#;

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &["World".to_string(), "Hello".to_string()]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let ok_val = output.expect("should have ok value");
        assert_eq!(extract_string(&ok_val.value), "Hello, World!");
    }

    #[rstest]
    #[tokio::test]
    async fn workflow_js_with_record_param(
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
    ) {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "greet-record");
        let js_source = r#"
            export default function greet_record(person) {
                return Array(person.count).fill("Hello, " + person.display_name + "!").join(" ");
            }
        "#;
        let params = vec![ParameterType {
            type_wrapper: TypeWrapper::Record(IndexMap::from([
                (TypeKey::new_kebab("display-name"), TypeWrapper::String),
                (TypeKey::new_kebab("count"), TypeWrapper::U32),
            ])),
            name: StrVariant::Static("person"),
            wit_type: StrVariant::Static("person"),
        }];
        let runtime = match runtime {
            WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
            WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
        };
        let (worker, _guard, _db_close) = new_js_workflow_worker_with_signature(
            js_source,
            &ffqn,
            &params,
            default_return_type(),
            runtime,
        )
        .await;
        let ctx = WorkerContext {
            params: Params::from_json_values_test(vec![
                json!({"display_name": "World", "count": 2}),
            ]),
            ..make_worker_context(ffqn, &[])
        };

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let ok_val = output.expect("should have ok value");
        assert_eq!(extract_string(&ok_val.value), "Hello, World! Hello, World!");
    }

    #[tokio::test]
    async fn workflow_js_with_throw_string() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "fail");
        let js_source = r#"
            export default function fail() {
                throw "something went wrong";
            }
        "#;

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        // For result<string, string>, a throw becomes Err
        let err_val = assert_matches!(retval, SupportedFunctionReturnValue::Err(err) => err);
        let err_val = err_val.expect("should have err value");
        assert_eq!(extract_string(&err_val.value), "something went wrong");
    }

    /// A schedule object with more than one of the mutually-exclusive keys is
    /// rejected (rather than silently picking one). The JS catches the thrown
    /// `TypeError` and returns its message so we can assert on it.
    #[tokio::test]
    async fn workflow_js_schedule_rejects_multiple_keys() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "fail");
        let js_source = r"
            export default function fail() {
                try {
                    obelisk.sleep({ seconds: 5, minutes: 3 });
                    return 'no-throw';
                } catch (e) {
                    return String(e.message ?? e);
                }
            }
        ";

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        let output = assert_matches!(retval, SupportedFunctionReturnValue::Ok(ok) => ok);
        let msg = extract_string(&output.expect("should have ok value").value);
        assert!(
            msg.contains("multiple keys") && msg.contains("seconds") && msg.contains("minutes"),
            "expected a multiple-keys rejection naming the conflicting keys, got: {msg}"
        );
    }

    #[tokio::test]
    async fn workflow_js_syntax_error_should_fail_to_link() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "broken");
        let js_source = r"
            export default function broken( {
                return 'this has a syntax error';
            }
        ";

        match try_link_js_workflow_worker(js_source, &ffqn) {
            Err(e) => {
                let msg = e.to_string();
                assert!(msg.contains("parse error"), "error: {msg}");
            }
            Ok(_) => panic!("linking should fail for JS with syntax errors"),
        }
    }

    #[tokio::test]
    async fn workflow_js_no_default_export() {
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "missing");
        let js_source = r"
            export function some_other_function() {
                return 'hello';
            }
        ";

        let (worker, _guard, _db_close) = new_js_workflow_worker(js_source, &ffqn).await;
        let ctx = make_worker_context(ffqn, &[]);

        let err = worker.run(ctx).await.unwrap_err();
        assert_matches!(
            err,
            WorkerError::FatalError(
                FatalError::CannotInstantiate { reason, detail: _ },
                _version,
            ) => {
                assert!(reason.contains("no default export"), "reason: {reason}");
            }
        );
    }

    // ==================== Workflow function tests ====================

    const TICK_SLEEP: Duration = Duration::from_millis(1);
    const LOCK_EXPIRY: Duration = Duration::from_secs(3);

    fn version_obelisk_test_imports(source: &str) -> String {
        let source = source
            .replace("obelisk.call", "dynamic.call")
            .replace("obelisk.schedule", "dynamic.schedule");
        let mut imports = String::new();
        if source.contains("obelisk.") && !source.contains("obelisk:workflow@") {
            imports.push_str("import * as obelisk from 'obelisk:workflow@1.0.0';\n");
        }
        if source.contains("dynamic.") && !source.contains("obelisk:workflow-dynamic@") {
            imports.push_str("import * as dynamic from 'obelisk:workflow-dynamic@1.0.0';\n");
        }
        format!("{imports}{source}")
    }

    fn compile_js_workflow_worker(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        db_pool: Arc<dyn DbPool>,
        clock_fn: Box<dyn ClockFn>,
        fn_registry: Arc<dyn FunctionRegistry>,
        workflow_engine: Arc<Engine>,
    ) -> (WorkflowJsWorker, concepts::ComponentId, RunnableComponent) {
        compile_js_workflow_worker_with_deployment_id(
            js_source,
            user_ffqn,
            db_pool,
            clock_fn.clone_box().as_ref(),
            fn_registry,
            workflow_engine,
            DEPLOYMENT_ID_DUMMY,
            JoinNextBlockingStrategy::Interrupt,
            Arc::new(DeadlineTrackerFactory::new(clock_fn)),
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn compile_js_workflow_worker_with_deployment_id(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        db_pool: Arc<dyn DbPool>,
        clock_fn: &dyn ClockFn,
        fn_registry: Arc<dyn FunctionRegistry>,
        workflow_engine: Arc<Engine>,
        deployment_id: DeploymentId,
        join_next_blocking_strategy: JoinNextBlockingStrategy,
        deadline_factory: Arc<DeadlineTrackerFactory>,
    ) -> (WorkflowJsWorker, concepts::ComponentId, RunnableComponent) {
        compile_js_workflow_worker_with_deployment_id_and_return_type(
            js_source,
            user_ffqn,
            db_pool,
            clock_fn,
            fn_registry,
            workflow_engine,
            deployment_id,
            join_next_blocking_strategy,
            deadline_factory,
            default_return_type(),
            usize::MAX,
            usize::MAX,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn compile_js_workflow_worker_with_deployment_id_and_return_type(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        db_pool: Arc<dyn DbPool>,
        clock_fn: &dyn ClockFn,
        fn_registry: Arc<dyn FunctionRegistry>,
        workflow_engine: Arc<Engine>,
        deployment_id: DeploymentId,
        join_next_blocking_strategy: JoinNextBlockingStrategy,
        deadline_factory: Arc<DeadlineTrackerFactory>,
        return_type: ReturnTypeExtendable,
        max_events_per_run: usize,
        response_refresh_interval: usize,
    ) -> (WorkflowJsWorker, concepts::ComponentId, RunnableComponent) {
        compile_js_workflow_worker_with_deployment_id_and_signature(
            js_source,
            user_ffqn,
            db_pool,
            clock_fn,
            fn_registry,
            WorkflowJsRuntimeExt::V8(V8Executor::default()),
            workflow_engine,
            deployment_id,
            join_next_blocking_strategy,
            deadline_factory,
            &single_list_of_strings_params(),
            return_type,
            max_events_per_run,
            response_refresh_interval,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn compile_js_workflow_worker_with_deployment_id_and_signature(
        js_source: &str,
        user_ffqn: &FunctionFqn,
        db_pool: Arc<dyn DbPool>,
        clock_fn: &dyn ClockFn,
        fn_registry: Arc<dyn FunctionRegistry>,
        runtime: WorkflowJsRuntimeExt,
        workflow_engine: Arc<Engine>,
        deployment_id: DeploymentId,
        join_next_blocking_strategy: JoinNextBlockingStrategy,
        deadline_factory: Arc<DeadlineTrackerFactory>,
        params: &[ParameterType],
        return_type: ReturnTypeExtendable,
        max_events_per_run: usize,
        response_refresh_interval: usize,
        logs_storage_config: Option<LogStrageConfig>,
    ) -> (WorkflowJsWorker, concepts::ComponentId, RunnableComponent) {
        let js_source = version_obelisk_test_imports(js_source);
        let wasm_path = workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME;
        let component_id = concepts::ComponentId::new(
            ComponentType::Workflow,
            StrVariant::Static("test_js_workflow"),
            workflow_js_component_digest(&js_source, user_ffqn, params, &return_type),
        )
        .unwrap();

        let runnable_component =
            RunnableComponent::new(wasm_path, &workflow_engine, component_id.component_type)
                .unwrap();

        let config = WorkflowConfig {
            memory: None,
            component_id: component_id.clone(),
            stub_wasi: false,
            fuel: None,
            mode: WorkflowConfigMode::Real {
                join_next_blocking_strategy,
                lock_extension: Some(LOCK_EXPIRY),
                max_events_per_run,
                response_refresh_interval,
            },
        };

        let compiled = WorkflowWorkerCompiled::new_with_config(
            runnable_component.clone(),
            config,
            workflow_engine,
            clock_fn.clone_box(),
        )
        .unwrap();

        let js_compiled = WorkflowJsWorkerCompiled::new(
            compiled,
            js_source,
            "index.js".to_string(),
            user_ffqn,
            params,
            return_type,
        )
        .unwrap();

        let linked = js_compiled
            .link_with_runtime_and_pool(fn_registry, runtime)
            .unwrap();

        (
            linked.into_worker(
                deployment_id,
                db_pool,
                deadline_factory,
                CancelRegistry::new(),
                logs_storage_config,
            ),
            component_id,
            runnable_component,
        )
    }

    fn new_js_workflow_exec_task(
        worker: WorkflowJsWorker,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
    ) -> ExecTaskAndClose {
        new_js_workflow_exec_task_with_locking_strategy(
            worker,
            clock_fn,
            db_pool,
            LockingStrategy::ByComponentDigest,
        )
    }

    fn new_js_workflow_exec_task_with_locking_strategy(
        worker: WorkflowJsWorker,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        locking_strategy: LockingStrategy,
    ) -> ExecTaskAndClose {
        new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
            worker,
            clock_fn,
            db_pool,
            locking_strategy,
            ExecutorId::generate(),
        )
    }

    fn new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
        worker: WorkflowJsWorker,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        locking_strategy: LockingStrategy,
        executor_id: ExecutorId,
    ) -> ExecTaskAndClose {
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: LOCK_EXPIRY,
            tick_sleep: TICK_SLEEP,
            component_id: worker.inner.config.component_id.clone(),
            task_limiter_cell: None,
            executor_id,
            retry_config: ComponentRetryConfig::WORKFLOW,
            locking_strategy,
        };
        ExecTask::new_all_ffqns_test(Arc::new(worker), exec_config, clock_fn, db_pool)
    }

    fn new_js_workflow_exec_task_with_interrupt_watcher(
        worker: WorkflowJsWorker,
        clock_fn: Box<dyn ClockFn>,
        db_pool: Arc<dyn DbPool>,
        close_watcher: tokio::sync::watch::Receiver<bool>,
    ) -> ExecTask {
        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: LOCK_EXPIRY,
            tick_sleep: TICK_SLEEP,
            component_id: worker.inner.config.component_id.clone(),
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::WORKFLOW,
            locking_strategy: LockingStrategy::ByComponentDigest,
        };
        ExecTask::new_all_ffqns_test_with_interrupt_watcher(
            Arc::new(worker),
            exec_config,
            clock_fn,
            db_pool,
            close_watcher,
        )
    }

    /// Test: joinNextTry successfully finds a delay response after it expires
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_join_next_try_found(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_delay(params) {
            const js = obelisk.createJoinSet();
            const delayId = js.submitDelay({ milliseconds: 10 });
            obelisk.sleep({ milliseconds: 20 });
            const response = js.joinNextTry(); // First joinNextTry must succeed
            let afterErrorCode = null;
            try {
                js.joinNextTry(); // Second joinNextTry must fail
                throw 'unreachable';
            } catch (e) {
                afterErrorCode = e.code ?? null;
            }
            return JSON.stringify({
                responseIsNull: response === null,
                afterErrorCode
            });
        }";

        let harness =
            JsWorkflowTestHarness::with_no_activities(db_pool, js_source, "test-delay").await;
        harness.tick().await; // blocks on sleep
        harness.advance_time(Duration::from_millis(30)).await;
        harness.tick().await; // completes

        let result = harness.get_result_json().await;
        assert_eq!(json!(true), result["responseIsNull"]);
        assert_eq!(
            json!("OBELISK_JOIN_SET_EXHAUSTED"),
            result["afterErrorCode"]
        );
        drop(harness);
        db_close.close().await;
    }

    /// Test: JS workflow exercises all workflow-support APIs
    /// - createJoinSet (with and without name)
    /// - joinSet.submit (calls fibo activity)
    /// - joinSet.joinNext
    /// - joinSet.joinNextTry
    /// - obelisk.getResult
    /// - obelisk.randomU64, randomU64Inclusive, randomString
    /// - joinSet.submitDelay
    /// - joinSet.close
    /// - console logging
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_all_apis(
        database: Database,
        #[values(false, true)] activity_should_win: bool,
        #[values(false, true)] explicit_close: bool,
    ) {
        let (_guard, db_pool, db_close) = database.set_up().await;
        Box::pin(workflow_js_all_apis_inner(
            db_pool.clone(),
            activity_should_win,
            explicit_close,
        ))
        .await;
        db_close.close().await;
    }

    async fn workflow_js_all_apis_inner(
        db_pool: Arc<dyn DbPool>,
        activity_should_win: bool,
        explicit_close: bool,
    ) {
        test_utils::set_up();
        let sim_clock = SimClock::epoch();

        // JS code that exercises all workflow-support APIs
        let js_source = r"
        export default function test_all_apis(params) {
            console.log('Starting comprehensive API test');
            const explicit_close = params[0] === 'true';

            /* Test random functions */
            const rand1 = obelisk.randomU64(0, 10);
            const rand2 = obelisk.randomU64Inclusive(1, 10);
            const randStr = obelisk.randomString(5, 10);
            console.debug('Random values:', Number(rand1), Number(rand2), randStr);

            /* Test createJoinSet (unnamed) */
            const js1 = obelisk.createJoinSet();
            console.log('Created unnamed join set:', js1.id());

            /* Test createJoinSet (named) */
            const js2 = obelisk.createJoinSet({ name: 'my-named-set' });
            console.log('Created named join set:', js2.id());

            /* Test joinNextTry on empty join set - should throw JoinSetExhaustedError */
            let tryEmptyErrorCode = null;
            try {
                js2.joinNextTry();
                throw 'unreachable';
            } catch (e) {
                tryEmptyErrorCode = e.code ?? null;
            }
            console.log('joinNextTry on empty error code:', tryEmptyErrorCode);

            /* Submit fibo(10) activity call */
            const fiboFfqn = 'testing:fibo/fibo.fibo';
            const execId = dynamic.submit(js1, fiboFfqn, [10]);
            console.log('Submitted fibo(10), execId:', execId);

            /* Submit a delay */
            const delayId = js1.submitDelay({ milliseconds: 100 });
            console.log('Submitted delay, delayId:', delayId);

            /* Test joinNextTry before any response is ready - should return undefined */
            const tryPending = js1.joinNextTry();
            console.log('joinNextTry pending:', JSON.stringify(tryPending));

            /* Join next - should get fibo result first if the activity wins */
            const response1 = js1.joinNext();
            console.log('joinNext response 1:', JSON.stringify(response1), 'lastId:', js1.lastId);

            let fiboResult = response1;
            const response1WasExecution = js1.lastId === execId;
            const loser = response1WasExecution ? delayId : execId;
            if (explicit_close) {
                js1.close();
                js2.close();
            }
            console.log('all done');
            return JSON.stringify({
                rand1InRange: rand1 >= 0n && rand1 < 10n,
                rand2InRange: rand2 >= 1n && rand2 <= 10n,
                randStrLenOk: randStr.length >= 5 && randStr.length < 10,
                fiboResult: fiboResult,
                response1WasExecution,
                loser,
                joinNextTryEmptyErrorCode: tryEmptyErrorCode,
                joinNextTryPendingIsUndefined: tryPending === undefined
            });
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-all-apis");

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity(test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY)
                .await,
        ]);

        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let (workflow_exec, _workflow_close_tx) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());
        let cancel_registry = CancelRegistry::new();

        let execution_id = ExecutionId::generate();
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();

        let params = Params::from_json_values_test(vec![json!(vec![if explicit_close {
            "true"
        } else {
            "false"
        }])]);
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params,
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        info!("Step 1: Run workflow until blocked by join set (waiting for activity)");
        assert_eq!(
            1,
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await
                .len()
        );

        assert_matches!(
            db_connection
                .get_pending_state(&execution_id)
                .await
                .unwrap()
                .pending_state,
            PendingState::BlockedByJoinSet(..)
        );

        if activity_should_win {
            info!("Step 2: Run activity to complete the fibo(10) child execution");
            let (activity_exec, _activity_close_tx) = new_activity_fibo(
                db_pool.clone(),
                sim_clock.clone_box(),
                TokioSleep,
                LockingStrategy::ByComponentDigest,
            )
            .await;
            let executed_activities = activity_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await;
            assert_eq!(1, executed_activities.len());
        } else {
            info!("Step 2: Move time forward to complete the delay");
            sim_clock.move_time_forward(Duration::from_millis(200));
            {
                let timer =
                    expired_timers_watcher::tick_test(db_connection.as_ref(), sim_clock.now())
                        .await
                        .unwrap();
                assert_eq!(1, timer.expired_async_timers);
            }
        }

        info!("Step 3: Resume workflow - should process the winner");
        assert_eq!(
            1,
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await
                .len()
        );

        info!("Step 4: Finish cancelled loser and resume workflow if still pending");
        cancellation_driver::tick_test(db_connection.as_ref(), &cancel_registry, sim_clock.now())
            .await;
        assert!(
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await
                .len()
                <= 1
        );

        let res = db_connection
            .get_finished_result(&execution_id)
            .await
            .unwrap();
        info!("Got result: {res:?}");

        // Verify results
        let ok_val = assert_matches!(res, SupportedFunctionReturnValue::Ok(Some(val)) => val);
        let json_str = assert_matches!(&ok_val.value, WastVal::String(s) => s);
        let result: serde_json::Value = serde_json::from_str(json_str).unwrap();

        assert_eq!(
            json!(true),
            result["rand1InRange"],
            "rand1 should be in range [0, 100)"
        );
        assert_eq!(
            json!(true),
            result["rand2InRange"],
            "rand2 should be in range [1, 10]"
        );
        assert_eq!(
            json!(true),
            result["randStrLenOk"],
            "random string length should be in range [5, 10)"
        );
        assert_eq!(
            json!("OBELISK_JOIN_SET_EXHAUSTED"),
            result["joinNextTryEmptyErrorCode"],
            "joinNextTry on empty join set should throw JoinSetExhaustedError"
        );
        assert_eq!(
            json!(true),
            result["joinNextTryPendingIsUndefined"],
            "joinNextTry before response ready should return undefined"
        );
        if activity_should_win {
            assert_eq!(
                json!(true),
                result["response1WasExecution"],
                "first response should be execution"
            );
            assert_eq!(
                json!(FIBO_10_OUTPUT),
                result["fiboResult"],
                "fibo(10) should be 55"
            );
        } else {
            assert_eq!(
                json!(false),
                result["response1WasExecution"],
                "first response should be delay"
            );
        }
        // check that the loser is cancelled.
        if activity_should_win {
            let delay_id = DelayId::from_str(result["loser"].as_str().unwrap()).unwrap();
            let responses = db_connection.get(&execution_id).await.unwrap().responses;
            let resp = responses
                .iter()
                .find_map(|resp| {
                    if let JoinSetResponse::DelayFinished {
                        delay_id: found,
                        result,
                    } = &resp.event.event.event
                        && *found == delay_id
                    {
                        Some(result)
                    } else {
                        None
                    }
                })
                .unwrap();
            assert!(resp.is_err());
        } else {
            let child_id = ExecutionId::from_str(result["loser"].as_str().unwrap()).unwrap();
            let state = db_connection
                .get_pending_state(&child_id)
                .await
                .unwrap()
                .pending_state;
            assert_matches!(
                state,
                PendingState::Finished(PendingStateFinished {
                    result_kind: PendingStateFinishedResultKind::Err(
                        PendingStateFinishedError::ExecutionFailure(
                            ExecutionFailureKind::Cancelled
                        )
                    ),
                    ..
                })
            );
        }

        let (log_sender, mut log_storage_recv) = mpsc::channel(100);
        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            workflow_exec.config.component_id.clone(),
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            Some(LogStrageConfig {
                min_level: concepts::storage::LogLevel::Debug,
                log_sender,
            }),
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        replay_worker
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
            .unwrap();
        // Drop the worker so the log_sender is closed; otherwise `recv_many` blocks indefinitely.
        drop(replay_worker);
        let mut buffer = Vec::new();
        let received = log_storage_recv.recv_many(&mut buffer, 100).await;
        assert_eq!(0, received, "expected no new messages, got {buffer:?}");
    }

    // ==================== JS Workflow test harness ====================

    /// What activities to register for the test.
    enum TestActivities {
        None,
        Stub,
        StubAndFibo,
        ChildErrorProjections,
    }

    /// Helper for running JS workflow tests with reduced boilerplate.
    struct JsWorkflowTestHarness {
        workflow_exec: ExecTask,
        #[expect(dead_code)]
        workflow_close_tx: tokio::sync::watch::Sender<bool>,
        execution_id: ExecutionId,
        db_connection: Box<dyn DbConnectionTest>,
        sim_clock: SimClock,
        cancel_registry: CancelRegistry,
    }

    impl JsWorkflowTestHarness {
        /// Create harness with stub activity registered, interrupt blocking strategy.
        async fn with_stub_activity(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
        ) -> Self {
            Self::new(
                db_pool,
                js_source,
                fn_name,
                TestActivities::Stub,
                JoinNextBlockingStrategy::Interrupt,
            )
            .await
        }

        async fn with_stub_activity_and_limit(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
            max_persisted_value_size_bytes: u64,
        ) -> Self {
            Self::new_with_return_type(
                db_pool,
                js_source,
                fn_name,
                TestActivities::Stub,
                JoinNextBlockingStrategy::Interrupt,
                default_return_type(),
                max_persisted_value_size_bytes,
            )
            .await
        }

        /// Create harness with stub activity registered and a given blocking strategy.
        async fn with_stub_activity_strategy(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
            join_next_blocking_strategy: JoinNextBlockingStrategy,
        ) -> Self {
            Self::new(
                db_pool,
                js_source,
                fn_name,
                TestActivities::Stub,
                join_next_blocking_strategy,
            )
            .await
        }

        /// Create harness with no activities registered, interrupt blocking strategy.
        async fn with_no_activities(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
        ) -> Self {
            Self::new(
                db_pool,
                js_source,
                fn_name,
                TestActivities::None,
                JoinNextBlockingStrategy::Interrupt,
            )
            .await
        }

        async fn new(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
            activities: TestActivities,
            join_next_blocking_strategy: JoinNextBlockingStrategy,
        ) -> Self {
            Self::new_with_return_type(
                db_pool,
                js_source,
                fn_name,
                activities,
                join_next_blocking_strategy,
                default_return_type(),
                u64::MAX,
            )
            .await
        }

        async fn new_with_return_type(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
            activities: TestActivities,
            join_next_blocking_strategy: JoinNextBlockingStrategy,
            return_type: ReturnTypeExtendable,
            max_persisted_value_size_bytes: u64,
        ) -> Self {
            Self::new_with_runtime(
                db_pool,
                js_source,
                fn_name,
                activities,
                join_next_blocking_strategy,
                return_type,
                max_persisted_value_size_bytes,
                WorkflowJsRuntimeExt::V8(V8Executor::default()),
            )
            .await
        }

        #[expect(clippy::too_many_arguments)]
        async fn new_with_runtime(
            db_pool: Arc<dyn DbPool>,
            js_source: &str,
            fn_name: &'static str,
            activities: TestActivities,
            join_next_blocking_strategy: JoinNextBlockingStrategy,
            return_type: ReturnTypeExtendable,
            max_persisted_value_size_bytes: u64,
            runtime: WorkflowJsRuntimeExt,
        ) -> Self {
            use crate::activity::activity_worker::test::compile_activity_stub;

            let sim_clock = SimClock::epoch();
            let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", fn_name);

            let components = match activities {
                TestActivities::None => vec![],
                TestActivities::Stub => vec![
                    compile_activity_stub(
                        test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY,
                    )
                    .await,
                ],
                TestActivities::StubAndFibo => vec![
                    compile_activity_stub(
                        test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY,
                    )
                    .await,
                    compile_activity(
                        test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY,
                    )
                    .await,
                ],
                TestActivities::ChildErrorProjections => vec![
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
                ],
            };
            let fn_registry: Arc<dyn FunctionRegistry> =
                TestingFnRegistry::new_from_components(components);

            // `Await` needs the SimClock deadline tracker for determinism; `Interrupt` never calls `track`.
            let deadline_factory: Arc<DeadlineTrackerFactory> = match join_next_blocking_strategy {
                JoinNextBlockingStrategy::Await { .. } => deadline_tracker_factory_test(&sim_clock),
                JoinNextBlockingStrategy::Interrupt => {
                    Arc::new(DeadlineTrackerFactory::new(sim_clock.clone_box()))
                }
            };

            let workflow_engine =
                Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
            let (worker, component_id, _runnable_component) =
                compile_js_workflow_worker_with_deployment_id_and_signature(
                    js_source,
                    &user_ffqn,
                    db_pool.clone(),
                    sim_clock.clone_box().as_ref(),
                    fn_registry,
                    runtime,
                    workflow_engine,
                    DEPLOYMENT_ID_DUMMY,
                    join_next_blocking_strategy,
                    deadline_factory,
                    &single_list_of_strings_params(),
                    return_type,
                    usize::MAX,
                    usize::MAX,
                    None,
                );

            let (workflow_exec, workflow_close_tx) =
                new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());

            let execution_id = ExecutionId::generate();
            let created_at = sim_clock.now();
            let db_connection = db_pool.connection_test().await.unwrap();

            let params = Params::from_json_values_test(vec![json!(Vec::<String>::new())]);
            db_connection
                .create(CreateRequest {
                    created_at,
                    execution_id: execution_id.clone(),
                    ffqn: user_ffqn,
                    params,
                    parent: None,
                    metadata: ExecutionMetadata::empty(),
                    scheduled_at: created_at,
                    component_id,
                    deployment_id: DEPLOYMENT_ID_DUMMY,
                    scheduled_by: None,
                    paused: false,
                    max_persisted_value_size_bytes,
                })
                .await
                .unwrap();

            Self {
                workflow_exec,
                workflow_close_tx,
                execution_id,
                db_connection,
                sim_clock,
                cancel_registry: CancelRegistry::new(),
            }
        }

        async fn tick(&self) {
            self.workflow_exec
                .tick_test_await(self.sim_clock.now(), RunId::generate())
                .await;
            cancellation_driver::tick_test(
                self.db_connection.as_ref(),
                &self.cancel_registry,
                self.sim_clock.now(),
            )
            .await;
        }

        /// Move time forward and process expired timers.
        async fn advance_time(&self, duration: Duration) {
            self.sim_clock.move_time_forward(duration);
            expired_timers_watcher::tick_test(self.db_connection.as_ref(), self.sim_clock.now())
                .await
                .unwrap();
        }

        async fn get_result_json(&self) -> serde_json::Value {
            let res = self
                .db_connection
                .get_finished_result(&self.execution_id)
                .await
                .unwrap();
            let ok_val = assert_matches!(res, SupportedFunctionReturnValue::Ok(Some(val)) => val);
            let json_str = assert_matches!(&ok_val.value, WastVal::String(s) => s);
            serde_json::from_str(json_str).unwrap()
        }
    }

    // ==================== Workflow tests ====================

    #[rstest]
    #[case::typed(false)]
    #[case::dynamic(true)]
    #[tokio::test]
    async fn workflow_js_import_policy(
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
        #[case] dynamic_enabled: bool,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let declaration = if dynamic_enabled {
            "import 'obelisk:workflow-dynamic@1.0.0';"
        } else {
            "import { fooSubmit } from 'testing:stub-activity-obelisk-ext/activity';"
        };
        let submission = if dynamic_enabled {
            "const module = await import('obelisk:workflow-dynamic@1.0.0'); const id = module.submit(js, 'testing:stub-activity/activity.foo', ['value']);"
        } else {
            "const id = fooSubmit(js, 'value');"
        };
        let source = format!(
            r"
            import * as base from 'obelisk:workflow@1.0.0';
            {declaration}
            export default async function run() {{
                const js = base.createJoinSet();
                if (base.call !== undefined || base.schedule !== undefined || base.unwrapHost !== undefined ||
                    js.submit !== undefined || js.__submitTarget !== undefined || js.__joinNextFor !== undefined ||
                    globalThis.host !== undefined || globalThis.unwrapHost !== undefined || globalThis.scheduleTarget !== undefined)
                    throw 'leaked dynamic API';
                for (const specifier of ['obelisk-internal:workflow', 'OBELISK-INTERNAL:workflow']) {{
                    let internalRejected = false;
                    try {{ await import(specifier); }} catch (_) {{ internalRejected = true; }}
                    if (!internalRejected) throw 'internal module accessible';
                }}
                if (!{dynamic_enabled}) {{
                    let rejected = false;
                    try {{ await import('obelisk:workflow-dynamic@1.0.0'); }} catch (_) {{ rejected = true; }}
                    if (!rejected) throw 'undeclared dynamic module accessible';
                    if (typeof Deno !== 'undefined') {{
                        for (const op of ['call', 'submit', 'schedule']) {{
                            rejected = false;
                            try {{ Deno.core.ops.op_obelisk_host({{op, args: {{target: 'testing:fibo/fibo.fibo', params: [10], index: 0}}}}); }}
                            catch (e) {{ rejected = String(e).includes('undeclared target'); }}
                            if (!rejected) throw 'raw op escaped import scope: ' + op;
                        }}
                    }}
                }}
                {submission}
                base.stub(id, {{ok: 'import-policy-ok'}});
                const result = js.joinNext();
                js.close();
                return JSON.stringify({{result}});
            }}
        "
        );
        let harness = JsWorkflowTestHarness::new_with_runtime(
            db_pool,
            &source,
            "import-policy",
            TestActivities::StubAndFibo,
            JoinNextBlockingStrategy::Interrupt,
            default_return_type(),
            u64::MAX,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .await;
        harness.tick().await;
        harness.tick().await;
        assert_eq!(
            harness.get_result_json().await,
            json!({"result": "import-policy-ok"})
        );
        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        let submits = log
            .events
            .iter()
            .filter(|event| {
                matches!(
                    event.event,
                    ExecutionRequest::HistoryEvent {
                        event: HistoryEvent::JoinSetRequest { .. },
                        ..
                    }
                )
            })
            .count();
        assert_eq!(submits, 1, "rejected raw calls must not submit children");
        drop(harness);
        db_close.close().await;
    }

    #[derive(Clone, Copy, Debug)]
    enum ThrownErrorResult {
        Message(&'static str),
        Null,
        Unit,
    }

    #[expand_enum_database]
    #[rstest]
    #[case::ordinary_error(
        "throw new Error('expected-error');",
        ThrownErrorResult::Message("expected-error")
    )]
    #[case::error_with_value(
        "const e = new Error('expected-error'); e.value = 'wrong'; throw e;",
        ThrownErrorResult::Message("expected-error")
    )]
    #[case::error_named_child(
        "const e = new Error('expected-error'); e.name = 'ChildError'; e.value = 'wrong'; throw e;",
        ThrownErrorResult::Message("expected-error")
    )]
    #[case::native_error(
        "throw new TypeError('expected-error');",
        ThrownErrorResult::Message("expected-error")
    )]
    #[case::string(
        "throw 'expected-error';",
        ThrownErrorResult::Message("expected-error")
    )]
    #[case::null("throw null;", ThrownErrorResult::Null)]
    #[case::undefined("throw undefined;", ThrownErrorResult::Unit)]
    #[tokio::test]
    async fn workflow_js_thrown_error_contract(
        database: Database,
        #[values(WorkflowJsRuntime::V8, WorkflowJsRuntime::BoaWasm)] runtime: WorkflowJsRuntime,
        #[case] body: &str,
        #[case] expected: ThrownErrorResult,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let return_type = match expected {
            ThrownErrorResult::Message(_) => ChildErrProjection::String.parent_return_type(),
            ThrownErrorResult::Unit => ChildErrProjection::Unit.parent_return_type(),
            ThrownErrorResult::Null => ReturnTypeExtendable {
                type_wrapper_tl: TypeWrapperTopLevel {
                    ok: Some(Box::new(TypeWrapper::String)),
                    err: Some(Box::new(TypeWrapper::Option(Box::new(TypeWrapper::String)))),
                },
                wit_type: StrVariant::Static("result<string, option<string>>"),
            },
        };
        let harness = JsWorkflowTestHarness::new_with_runtime(
            db_pool,
            &format!("export default function run() {{ {body} }}"),
            "test-thrown-error",
            TestActivities::None,
            JoinNextBlockingStrategy::Interrupt,
            return_type,
            u64::MAX,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .await;
        harness.tick().await;
        let result = harness
            .db_connection
            .get_finished_result(&harness.execution_id)
            .await
            .unwrap();
        match expected {
            ThrownErrorResult::Message(message) => {
                let err =
                    assert_matches!(result, SupportedFunctionReturnValue::Err(Some(err)) => err);
                assert_eq!(WastVal::String(message.into()), err.value);
            }
            ThrownErrorResult::Null => {
                let err =
                    assert_matches!(result, SupportedFunctionReturnValue::Err(Some(err)) => err);
                assert_eq!(WastVal::Option(None), err.value);
            }
            ThrownErrorResult::Unit => {
                assert_matches!(result, SupportedFunctionReturnValue::Err(None));
            }
        }
        drop(harness);
        db_close.close().await;
    }

    #[derive(Clone, Copy, Debug)]
    enum ChildErrorAwaitStyle {
        DirectImport,
        JoinNext,
        JoinNextTry,
        GetResult,
    }

    impl ChildErrorAwaitStyle {
        fn js_source(self, projection: ChildErrProjection) -> String {
            let (direct_import, direct_call) = projection.direct_import();
            let (import, setup, await_child) = match self {
                Self::DirectImport => (direct_import, String::new(), direct_call.to_string()),
                Self::JoinNext => (
                    "",
                    format!(
                        "const js = obelisk.createJoinSet();\ndynamic.submit(js, '{}', {});",
                        projection.target_ffqn(),
                        projection.params_json()
                    ),
                    "js.joinNext();".to_string(),
                ),
                Self::JoinNextTry => (
                    "",
                    format!(
                        "const js = obelisk.createJoinSet();\ndynamic.submit(js, '{}', {});\nobelisk.sleep({{ milliseconds: 1 }});",
                        projection.target_ffqn(),
                        projection.params_json()
                    ),
                    "js.joinNextTry();\nthrow 'expected ChildError';".to_string(),
                ),
                Self::GetResult => (
                    "",
                    format!(
                        "const js = obelisk.createJoinSet();\nconst id = dynamic.submit(js, '{}', {});\ntry {{ js.joinNext(); }} catch (e) {{ if (!(e instanceof obelisk.ChildError)) throw e; }}",
                        projection.target_ffqn(),
                        projection.params_json()
                    ),
                    "obelisk.getResult(id);".to_string(),
                ),
            };
            let value_assertion = projection.value_assertion();
            format!(
                r"
                {import}
                export default function test_child_error(_params) {{
                    {setup}
                    try {{
                        {await_child}
                    }} catch (e) {{
                        if (!(e instanceof obelisk.ChildError)) {{
                            throw `expected ChildError, got: ${{e}}`;
                        }}
                        {value_assertion}
                        if (e.failureKind !== 'uncategorized') {{
                            throw `unexpected failure kind: ${{e.failureKind}}`;
                        }}
                        throw e;
                    }}
                }}
                "
            )
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum ChildErrProjection {
        Unit,
        String,
        ExecutionFailedVariant,
    }

    impl ChildErrProjection {
        fn direct_import(self) -> (&'static str, &'static str) {
            match self {
                Self::Unit => ("import { fibo } from 'testing:fibo/fibo';", "fibo(1);"),
                Self::String => (
                    "import { get } from 'testing:http/http-get';",
                    "get('http://unused');",
                ),
                Self::ExecutionFailedVariant => {
                    ("import { trap } from 'testing:serde/serde';", "trap();")
                }
            }
        }

        fn target_ffqn(self) -> &'static str {
            match self {
                Self::Unit => "testing:fibo/fibo.fibo",
                Self::String => "testing:http/http-get.get",
                Self::ExecutionFailedVariant => "testing:serde/serde.trap",
            }
        }

        fn params_json(self) -> &'static str {
            match self {
                Self::Unit => "[1]",
                Self::String => "['http://unused']",
                Self::ExecutionFailedVariant => "[]",
            }
        }

        fn value_assertion(self) -> &'static str {
            match self {
                Self::Unit => {
                    "if (e.value !== undefined) { throw `unexpected child err value: ${e.value}`; }"
                }
                Self::String | Self::ExecutionFailedVariant => {
                    "if (e.value !== 'execution_failed') { throw `unexpected child err value: ${e.value}`; }"
                }
            }
        }

        fn parent_return_type(self) -> ReturnTypeExtendable {
            let err = match self {
                Self::Unit => None,
                Self::String => Some(Box::new(TypeWrapper::String)),
                Self::ExecutionFailedVariant => {
                    Some(Box::new(TypeWrapper::Variant(IndexMap::from([
                        (TypeKey::new_kebab("foo"), None),
                        (TypeKey::new_kebab("execution-failed"), None),
                    ]))))
                }
            };
            let wit_type = match self {
                Self::Unit => StrVariant::Static("result<string>"),
                Self::String => StrVariant::Static("result<string, string>"),
                Self::ExecutionFailedVariant => {
                    StrVariant::Static("result<string, variant { foo, execution-failed }>")
                }
            };
            ReturnTypeExtendable {
                type_wrapper_tl: TypeWrapperTopLevel {
                    ok: Some(Box::new(TypeWrapper::String)),
                    err,
                },
                wit_type,
            }
        }
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_rethrows_child_platform_failure(
        database: Database,
        #[values(
            ChildErrorAwaitStyle::DirectImport,
            ChildErrorAwaitStyle::JoinNext,
            ChildErrorAwaitStyle::JoinNextTry,
            ChildErrorAwaitStyle::GetResult
        )]
        await_style: ChildErrorAwaitStyle,
        #[values(
            ChildErrProjection::Unit,
            ChildErrProjection::String,
            ChildErrProjection::ExecutionFailedVariant
        )]
        projection: ChildErrProjection,
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = await_style.js_source(projection);
        let harness = JsWorkflowTestHarness::new_with_runtime(
            db_pool,
            &js_source,
            "test-child-error",
            TestActivities::ChildErrorProjections,
            JoinNextBlockingStrategy::Interrupt,
            projection.parent_return_type(),
            u64::MAX,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .await;

        harness.tick().await;
        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        let child_ffqn = projection.target_ffqn().parse::<FunctionFqn>().unwrap();
        let child_execution_id = log
            .events
            .iter()
            .find_map(|event| match &event.event {
                ExecutionRequest::HistoryEvent {
                    event:
                        HistoryEvent::JoinSetRequest {
                            request:
                                JoinSetRequest::ChildExecutionRequest {
                                    child_execution_id,
                                    target_ffqn,
                                    ..
                                },
                            ..
                        },
                } if target_ffqn == &child_ffqn => Some(child_execution_id.clone()),
                _ => None,
            })
            .expect("workflow should submit the child activity");
        write_stub_response(
            harness.db_connection.as_ref(),
            harness.sim_clock.now(),
            child_execution_id,
            SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                kind: ExecutionFailureKind::Uncategorized,
                reason: Some("injected platform failure".to_string()),
                detail: None,
            }),
        )
        .await;

        if matches!(await_style, ChildErrorAwaitStyle::JoinNextTry) {
            harness.advance_time(Duration::from_millis(1)).await;
        }
        harness.tick().await;

        let result = harness
            .db_connection
            .get_finished_result(&harness.execution_id)
            .await
            .unwrap();
        match projection {
            ChildErrProjection::Unit => {
                assert_matches!(result, SupportedFunctionReturnValue::Err(None));
            }
            ChildErrProjection::String => {
                let err =
                    assert_matches!(result, SupportedFunctionReturnValue::Err(Some(err)) => err);
                assert_eq!(WastVal::String("execution_failed".into()), err.value);
            }
            ChildErrProjection::ExecutionFailedVariant => {
                let err =
                    assert_matches!(result, SupportedFunctionReturnValue::Err(Some(err)) => err);
                assert_eq!(
                    WastVal::Variant(ValKey::from_kebab("execution-failed"), None),
                    err.value
                );
            }
        }

        drop(harness);
        db_close.close().await;
    }

    /// Test: JS workflow uses `obelisk.stub()` to stub an `activity_stub` execution.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-param']);
            obelisk.stub(execId, {'ok': 'stubbed-result-42'});
            const result = js.joinNext();
            return JSON.stringify({
                lastId: js.lastId,
                result: result
            });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub").await;
        harness.tick().await; // submit, stub, block on joinNext
        harness.tick().await; // resume, complete

        let result = harness.get_result_json().await;
        assert!(
            result["lastId"].as_str().unwrap().starts_with("E_"),
            "lastId should be a child execution id, got {result}"
        );
        assert_eq!(json!("stubbed-result-42"), result["result"]);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_rejects_oversized_stub_without_persisting_value(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_limit(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-param']);
            try {
                obelisk.stub(execId, {'ok': 'sensitive-' + 'x'.repeat(2048)});
                return JSON.stringify({ rejected: false });
            } catch (e) {
                return JSON.stringify({ rejected: true, message: e.message });
            }
        }";

        let harness = JsWorkflowTestHarness::with_stub_activity_and_limit(
            db_pool,
            js_source,
            "test-stub-limit",
            512,
        )
        .await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(json!(true), result["rejected"]);
        assert!(result["message"].as_str().unwrap().contains("512"));

        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        assert!(log.events.iter().any(|event| matches!(
            &event.event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::Stub {
                    result: Err(concepts::storage::StubError::ValueTooLarge { limit: 512 }),
                    ..
                }
            }
        )));
        assert!(
            !serde_json::to_string(&log.events)
                .unwrap()
                .contains("sensitive-")
        );

        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_typed_await_records_requested_ffqn(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        import { fooAwaitNext } from 'testing:stub-activity-obelisk-ext/activity';

        export default function typed_await(_params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['value']);
            obelisk.stub(execId, { ok: 'done' });
            return fooAwaitNext(js);
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "typed-await").await;
        harness.tick().await;
        harness.tick().await;

        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        let requested_ffqn = log.events.iter().find_map(|event| match &event.event {
            ExecutionRequest::HistoryEvent {
                event:
                    HistoryEvent::JoinNext {
                        requested_ffqn,
                        closing: false,
                        ..
                    },
            } => Some(requested_ffqn.clone()),
            _ => None,
        });
        assert_eq!(
            Some(Some(FunctionFqn::new_static(
                "testing:stub-activity/activity",
                "foo"
            ))),
            requested_ffqn
        );
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_generic_join_next_records_no_requested_ffqn(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        export default function generic_await(_params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['value']);
            obelisk.stub(execId, { ok: 'done' });
            return js.joinNext();
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "generic-await").await;
        harness.tick().await;
        harness.tick().await;

        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        let requested_ffqn = log.events.iter().find_map(|event| match &event.event {
            ExecutionRequest::HistoryEvent {
                event:
                    HistoryEvent::JoinNext {
                        requested_ffqn,
                        closing: false,
                        ..
                    },
            } => Some(requested_ffqn.clone()),
            _ => None,
        });
        assert_eq!(Some(None), requested_ffqn);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_typed_await_mismatch_consumes_response(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        import { fooAwaitNext } from 'testing:stub-activity-obelisk-ext/activity';

        export default function typed_mismatch(_params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.noret', []);
            obelisk.stub(execId, { ok: null });
            let mismatch;
            try {
                fooAwaitNext(js);
                throw 'unreachable';
            } catch (e) {
                mismatch = String(e);
            }
            let exhausted = false;
            try {
                js.joinNext();
                throw 'unreachable';
            } catch (e) {
                exhausted = e instanceof obelisk.JoinSetExhaustedError;
            }
            const expectedMismatch = 'Error: fooAwaitNext failed on ' + js.id()
                + ': expected a response from testing:stub-activity/activity.foo, but the next '
                + 'response ' + execId + ' came from testing:stub-activity/activity.noret';
            return JSON.stringify({ mismatch, expectedMismatch, exhausted });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "typed-mismatch").await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(result["expectedMismatch"], result["mismatch"]);
        assert_eq!(json!(true), result["exhausted"]);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_typed_await_exhausted_throws_join_set_exhausted(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        import { fooAwaitNext } from 'testing:stub-activity-obelisk-ext/activity';

        export default function typed_exhausted(_params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['value']);
            obelisk.stub(execId, { ok: 'done' });
            fooAwaitNext(js);
            let exhausted = false;
            try {
                fooAwaitNext(js);
            } catch (e) {
                exhausted = e instanceof obelisk.JoinSetExhaustedError;
            }
            return JSON.stringify({ exhausted });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "typed-exhausted").await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(json!(true), result["exhausted"]);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn typed_await_history_replays_between_rust_and_js(
        database: Database,
        #[values(false, true)] producer_is_js: bool,
    ) {
        use crate::activity::activity_worker::test::compile_activity_stub;
        use crate::workflow::workflow_worker::BacktraceCapture;
        use crate::workflow::workflow_worker::test::compile_workflow;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let sim_clock = SimClock::epoch();
        let user_ffqn =
            FunctionFqn::new_static("testing:stub-workflow/workflow", "submit-await-next");
        let js_source = r"
        import { fooSubmit, fooAwaitNext } from 'testing:stub-activity-obelisk-ext/activity';

        export default function submit_await_next(arg) {
            const js = obelisk.createJoinSet();
            fooSubmit(js, arg);
            return fooAwaitNext(js);
        }";
        let params = vec![ParameterType {
            type_wrapper: TypeWrapper::String,
            name: StrVariant::Static("arg"),
            wit_type: StrVariant::Static("string"),
        }];
        let return_type = ReturnTypeExtendable {
            type_wrapper_tl: TypeWrapperTopLevel {
                ok: Some(Box::new(TypeWrapper::String)),
                err: None,
            },
            wit_type: StrVariant::Static("result<string>"),
        };
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
            compile_workflow(test_programs_stub_workflow_builder::TEST_PROGRAMS_STUB_WORKFLOW)
                .await,
        ]);

        let (native_worker, native_runnable) = compile_workflow_worker_runnable(
            test_programs_stub_workflow_builder::TEST_PROGRAMS_STUB_WORKFLOW,
            db_pool.clone(),
            sim_clock.clone_box(),
            JoinNextBlockingStrategy::Interrupt,
            &fn_registry,
            CancelRegistry::new(),
        )
        .await;
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (js_worker, js_component_id, js_runnable) =
            compile_js_workflow_worker_with_deployment_id_and_signature(
                js_source,
                &user_ffqn,
                db_pool.clone(),
                &sim_clock,
                fn_registry.clone(),
                WorkflowJsRuntimeExt::V8(V8Executor::default()),
                workflow_engine.clone(),
                DEPLOYMENT_ID_DUMMY,
                JoinNextBlockingStrategy::Interrupt,
                Arc::new(DeadlineTrackerFactory::new(sim_clock.clone_box())),
                &params,
                return_type.clone(),
                usize::MAX,
                usize::MAX,
                None,
            );

        let producer_component_id = if producer_is_js {
            js_component_id.clone()
        } else {
            native_worker.config.component_id.clone()
        };
        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!("bar")]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: producer_component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: LOCK_EXPIRY,
            tick_sleep: TICK_SLEEP,
            component_id: producer_component_id,
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::WORKFLOW,
            locking_strategy: LockingStrategy::ByComponentDigest,
        };
        let (producer, _close) = if producer_is_js {
            ExecTask::new_all_ffqns_test(
                Arc::new(js_worker),
                exec_config,
                sim_clock.clone_box(),
                db_pool.clone(),
            )
        } else {
            ExecTask::new_all_ffqns_test(
                native_worker.clone(),
                exec_config,
                sim_clock.clone_box(),
                db_pool.clone(),
            )
        };
        producer
            .tick_test_await(sim_clock.now(), RunId::generate())
            .await;
        let log = db_connection.get(&execution_id).await.unwrap();
        let child_execution_id = log.events.iter().find_map(|event| match &event.event {
            ExecutionRequest::HistoryEvent {
                event:
                    HistoryEvent::JoinSetRequest {
                        request:
                            JoinSetRequest::ChildExecutionRequest {
                                child_execution_id, ..
                            },
                        ..
                    },
            } => Some(child_execution_id.clone()),
            _ => None,
        });
        write_stub_response(
            db_connection.as_ref(),
            sim_clock.now(),
            child_execution_id.expect("producer must submit a child"),
            SupportedFunctionReturnValue::Ok(Some(WastValWithType {
                value: WastVal::String("stubbing bar".to_string()),
                r#type: TypeWrapper::String,
            })),
        )
        .await;
        producer
            .tick_test_await(sim_clock.now(), RunId::generate())
            .await;

        let replay = if producer_is_js {
            build_workflow_replay_worker_from_worker(
                &native_worker,
                &native_runnable,
                db_pool.clone(),
                sim_clock.clone_box(),
            )
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
        } else {
            build_js_replay_worker_with_signature(
                DEPLOYMENT_ID_DUMMY,
                js_component_id,
                &js_runnable,
                workflow_engine,
                fn_registry,
                db_pool.clone(),
                None,
                sim_clock.clone_box(),
                version_obelisk_test_imports(js_source),
                &user_ffqn,
                &params,
                return_type,
                None,
            )
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
        }
        .unwrap();
        assert_matches!(replay.response, ReplayResponse::Finished { .. });
        drop(db_connection);
        db_close.close().await;
    }

    /// A self-fulfilled stub must preserve its event history across a JS/Rust backend switch.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn self_fulfilled_stub_replays_between_rust_and_js(
        database: Database,
        #[values(false, true)] producer_is_js: bool,
    ) {
        use crate::activity::activity_worker::test::compile_activity_stub;
        use crate::workflow::workflow_worker::BacktraceCapture;
        use crate::workflow::workflow_worker::test::compile_workflow;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let sim_clock = SimClock::epoch();
        let user_ffqn =
            FunctionFqn::new_static("testing:stub-workflow/workflow", "submit-stub-await");
        let js_source = r"
        import { fooSubmit, fooAwaitNext } from 'testing:stub-activity-obelisk-ext/activity';
        import { fooStub } from 'testing:stub-activity-obelisk-stub/activity';

        export default function submit_stub_await(arg) {
            const js = obelisk.createJoinSet();
            const execId = fooSubmit(js, arg);
            fooStub(execId, { ok: 'stubbing ' + arg });
            return fooAwaitNext(js);
        }";
        let params = vec![ParameterType {
            type_wrapper: TypeWrapper::String,
            name: StrVariant::Static("arg"),
            wit_type: StrVariant::Static("string"),
        }];
        let return_type = ReturnTypeExtendable {
            type_wrapper_tl: TypeWrapperTopLevel {
                ok: Some(Box::new(TypeWrapper::String)),
                err: None,
            },
            wit_type: StrVariant::Static("result<string>"),
        };
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
            compile_workflow(test_programs_stub_workflow_builder::TEST_PROGRAMS_STUB_WORKFLOW)
                .await,
        ]);

        let (native_worker, native_runnable) = compile_workflow_worker_runnable(
            test_programs_stub_workflow_builder::TEST_PROGRAMS_STUB_WORKFLOW,
            db_pool.clone(),
            sim_clock.clone_box(),
            JoinNextBlockingStrategy::Interrupt,
            &fn_registry,
            CancelRegistry::new(),
        )
        .await;
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (js_worker, js_component_id, js_runnable) =
            compile_js_workflow_worker_with_deployment_id_and_signature(
                js_source,
                &user_ffqn,
                db_pool.clone(),
                &sim_clock,
                fn_registry.clone(),
                WorkflowJsRuntimeExt::V8(V8Executor::default()),
                workflow_engine.clone(),
                DEPLOYMENT_ID_DUMMY,
                JoinNextBlockingStrategy::Interrupt,
                Arc::new(DeadlineTrackerFactory::new(sim_clock.clone_box())),
                &params,
                return_type.clone(),
                usize::MAX,
                usize::MAX,
                None,
            );

        let producer_component_id = if producer_is_js {
            js_component_id.clone()
        } else {
            native_worker.config.component_id.clone()
        };
        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!("bar")]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: producer_component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let exec_config = ExecConfig {
            batch_size: 1,
            lock_expiry: LOCK_EXPIRY,
            tick_sleep: TICK_SLEEP,
            component_id: producer_component_id,
            task_limiter_cell: None,
            executor_id: ExecutorId::generate(),
            retry_config: ComponentRetryConfig::WORKFLOW,
            locking_strategy: LockingStrategy::ByComponentDigest,
        };
        let (producer, _close) = if producer_is_js {
            ExecTask::new_all_ffqns_test(
                Arc::new(js_worker),
                exec_config,
                sim_clock.clone_box(),
                db_pool.clone(),
            )
        } else {
            ExecTask::new_all_ffqns_test(
                native_worker.clone(),
                exec_config,
                sim_clock.clone_box(),
                db_pool.clone(),
            )
        };
        // The workflow fulfills its own stub, so no external response is needed.
        let mut producer_finished = false;
        for _ in 0..8 {
            producer
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await;
            if db_connection
                .get(&execution_id)
                .await
                .unwrap()
                .pending_state
                .is_finished()
            {
                producer_finished = true;
                break;
            }
        }
        assert!(
            producer_finished,
            "producer must self-fulfill the stub and finish",
        );
        assert_eq!(
            SupportedFunctionReturnValue::Ok(Some(WastValWithType {
                value: WastVal::String("stubbing bar".to_string()),
                r#type: TypeWrapper::String,
            })),
            db_connection
                .get_finished_result(&execution_id)
                .await
                .unwrap(),
        );

        let replay = if producer_is_js {
            build_workflow_replay_worker_from_worker(
                &native_worker,
                &native_runnable,
                db_pool.clone(),
                sim_clock.clone_box(),
            )
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
        } else {
            build_js_replay_worker_with_signature(
                DEPLOYMENT_ID_DUMMY,
                js_component_id,
                &js_runnable,
                workflow_engine,
                fn_registry,
                db_pool.clone(),
                None,
                sim_clock.clone_box(),
                version_obelisk_test_imports(js_source),
                &user_ffqn,
                &params,
                return_type,
                None,
            )
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
        }
        .unwrap();
        assert_matches!(replay.response, ReplayResponse::Finished { .. });
        drop(db_connection);
        db_close.close().await;
    }

    /// The public docs' "self-fulfilled stub events" pattern under `Await`: submit
    /// a stub child, fulfil it via `obelisk.stub`, then consume it either by an
    /// explicit `joinNext` or by draining it through `joinSet.close()`. The response
    /// is durable before the consume, so one tick with no sim-time advance must
    /// reach `Finished` rather than fall back to lock-expiry recovery.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_self_fulfilled_stub_await_is_fast(
        database: Database,
        #[values(0, 10)] non_blocking_event_batching: u32,
        #[values(false, true)] drain_via_close: bool,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        // The consumers differ only in how the fulfilled stub is drained; the JS
        // validates the joinNext response inline, so `Finished(Ok)` covers both.
        let consume = if drain_via_close {
            "events.close();"
        } else {
            "const published = events.joinNext();
             if (events.lastId !== executionId || published !== valueJson) {
                 throw new Error('unexpected event response: ' + events.lastId);
             }
             events.close();"
        };
        let js_source = format!(
            r"
        export default function session(params) {{
            const events = obelisk.createJoinSet({{ name: 'events' }});
            const valueJson = JSON.stringify({{ stdout: 'hello\n', exit_code: 0 }});
            const executionId = dynamic.submit(events, 'testing:stub-activity/activity.foo', ['command-1']);
            obelisk.stub(executionId, {{ ok: valueJson }});
            {consume}
            return JSON.stringify({{ done: true }});
        }}"
        );

        let harness = JsWorkflowTestHarness::with_stub_activity_strategy(
            db_pool,
            &js_source,
            "session",
            JoinNextBlockingStrategy::Await {
                non_blocking_event_batching,
                subscription_interruption: None,
            },
        )
        .await;

        harness.tick().await;

        let pending_state = harness
            .db_connection
            .get_pending_state(&harness.execution_id)
            .await
            .unwrap()
            .pending_state;
        assert_matches!(
            pending_state,
            PendingState::Finished(PendingStateFinished {
                result_kind: PendingStateFinishedResultKind::Ok,
                ..
            }),
            "one Await tick must finish the workflow, got {pending_state:?}"
        );

        let result = harness.get_result_json().await;
        assert_eq!(json!(true), result["done"]);
        drop(harness);
        db_close.close().await;
    }

    #[rstest]
    #[tokio::test]
    async fn workflow_js_get_result(
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
        #[values(false, true)] child_fails: bool,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let js_source = format!(
            r"
        import {{ createJoinSet, getResult, stub, executionIdCurrent, ChildError }} from 'obelisk:workflow@1.0.0';
        export default function get_result(_params) {{
            function retrievalError(id) {{
                try {{ getResult(id); return null; }}
                catch (e) {{ return {{ childError: e instanceof ChildError, message: e.message }}; }}
            }}
            const invalid = retrievalError('invalid');
            const topLevel = retrievalError(executionIdCurrent());
            const js = createJoinSet();
            const id = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test']);
            const unprocessed = retrievalError(id);
            stub(id, {stub_result});
            const completedUnprocessed = retrievalError(id);
            try {{ js.joinNext(); }} catch (e) {{ if (!(e instanceof ChildError)) throw e; }}
            function retrieve() {{
                try {{ return {{ ok: getResult(id) }}; }}
                catch (e) {{ return {{
                    childError: e instanceof ChildError,
                    undefinedValue: e.value === undefined,
                    childIdMatches: e.childId === id,
                    cancelled: e.cancelled,
                    failureKind: e.failureKind ?? null
                }}; }}
            }}
            const first = retrieve();
            js.close();
            return JSON.stringify({{ invalid, topLevel, unprocessed, completedUnprocessed, first, afterClose: retrieve() }});
        }}",
            stub_result = if child_fails {
                "{ err: null }"
            } else {
                "{ ok: 'retrieved' }"
            },
        );
        let harness = JsWorkflowTestHarness::new_with_runtime(
            db_pool,
            &js_source,
            "get-result",
            TestActivities::Stub,
            JoinNextBlockingStrategy::Interrupt,
            default_return_type(),
            u64::MAX,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .await;
        harness.tick().await;
        harness.tick().await;
        let result = harness.get_result_json().await;
        for key in ["invalid", "topLevel", "unprocessed", "completedUnprocessed"] {
            assert_eq!(result[key]["childError"], json!(false), "{result}");
            let message = result[key]["message"].as_str().unwrap();
            assert!(message.contains("Failed to get result:"), "{message}");
            let expected = if key == "invalid" || key == "topLevel" {
                "ExecutionIdParsingError"
            } else {
                "NotFoundInProcessedResponses"
            };
            assert!(message.contains(expected), "{message}");
        }
        let expected = if child_fails {
            json!({ "childError": true, "undefinedValue": true, "childIdMatches": true,
                "cancelled": false, "failureKind": null })
        } else {
            json!({ "ok": "retrieved" })
        };
        assert_eq!(result["first"], expected);
        assert_eq!(result["afterClose"], expected);
        drop(harness);
        db_close.close().await;
    }

    /// Test: Stub with error response (`result<string>` has no error type, so err is null).
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub_with_error(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_err(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-param']);
            obelisk.stub(execId, {'err': null}); // result<string> has no error type
            let threw = false;
            let isChildErr = false;
            let isError = false;
            let valueIsUndefined = null;
            let cancelled = null;
            let failureKind = 'unset';
            let childId = null;
            try {
                js.joinNext();
            } catch (e) {
                threw = true;
                isChildErr = e instanceof obelisk.ChildError;
                isError = e instanceof Error;
                valueIsUndefined = e.value === undefined;
                cancelled = e.cancelled;
                failureKind = e.failureKind ?? null;
                childId = e.childId;
            }
            return JSON.stringify({
                lastId: js.lastId,
                threw,
                isChildErr,
                isError,
                valueIsUndefined,
                cancelled,
                failureKind,
                childId,
            });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub-err").await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert!(
            result["lastId"].as_str().unwrap().starts_with("E_"),
            "lastId should be set before throwing child err, got {result}"
        );
        assert_eq!(json!(true), result["threw"]);
        // A unit err (result<string> has no err type) throws a ChildError
        // (also an Error) whose `.value` is undefined; it is a business err, not a
        // platform failure, so `.cancelled` is false and `.failureKind` is absent.
        assert_eq!(json!(true), result["isChildErr"]);
        assert_eq!(json!(true), result["isError"]);
        assert_eq!(json!(true), result["valueIsUndefined"]);
        assert_eq!(json!(false), result["cancelled"]);
        assert_eq!(json!(null), result["failureKind"]);
        assert_eq!(result["lastId"], result["childId"]);
        drop(harness);
        db_close.close().await;
    }

    /// Test: Stub non-existent execution returns error.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub_execution_not_found(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_not_found(params) {
            try {
                obelisk.stub('E_00000000000000000000000000.n:fake_1', {'ok': 'x'});
                return JSON.stringify({ error: 'expected-error-but-got-none' });
            } catch (e) {
                return JSON.stringify({ errorType: 'stub-error', errorMessage: e.message });
            }
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub-not-found")
                .await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(json!("stub-error"), result["errorType"]);
        let error_msg = result["errorMessage"].as_str().unwrap();
        assert!(
            error_msg.contains("NotFound") || error_msg.contains("ExecutionNotFound"),
            "Expected 'NotFound' in error message, got: {error_msg}"
        );
        drop(harness);
        db_close.close().await;
    }

    /// Test: Stubbing the same value twice succeeds (idempotent).
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub_same_value_twice(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_twice(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-param']);
            obelisk.stub(execId, {'ok': 'same-value'});
            obelisk.stub(execId, {'ok': 'same-value'}); // same value - should succeed
            const result = js.joinNext();
            return JSON.stringify({ lastId: js.lastId, result: result });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub-twice").await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert!(
            result["lastId"].as_str().unwrap().starts_with("E_"),
            "lastId should be a child execution id, got {result}"
        );
        assert_eq!(json!("same-value"), result["result"]);
        drop(harness);
        db_close.close().await;
    }

    /// Test: Stub `noret` function (returns `result` with no ok/err payloads).
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub_noret(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_noret(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.noret', []);
            obelisk.stub(execId, {'ok': null}); // result has no payload
            const result = js.joinNext();
            return JSON.stringify({ lastId: js.lastId, result: result });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub-noret").await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert!(
            result["lastId"].as_str().unwrap().starts_with("E_"),
            "lastId should be a child execution id, got {result}"
        );
        assert_eq!(json!(null), result["result"]);
        drop(harness);
        db_close.close().await;
    }

    /// Test: Stub conflict - second stub with different value must fail.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_stub_conflict(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_stub_conflict(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-param']);
            obelisk.stub(execId, {'ok': 'first-value'});
            try {
                obelisk.stub(execId, {'ok': 'different-value'}); // must fail
                return JSON.stringify({ error: 'expected-conflict-but-stub-succeeded' });
            } catch (e) {
                const result = js.joinNext();
                return JSON.stringify({
                    conflictDetected: true,
                    errorMessage: e.message,
                    lastId: js.lastId,
                    result: result
                });
            }
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool, js_source, "test-stub-conflict")
                .await;
        harness.tick().await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(true),
            result["conflictDetected"],
            "Expected conflict, got: {result}"
        );
        let error_msg = result["errorMessage"].as_str().unwrap();
        assert!(
            error_msg.contains("Conflict"),
            "Expected 'Conflict' in error, got: {error_msg}"
        );
        assert!(
            result["lastId"].as_str().unwrap().starts_with("E_"),
            "lastId should be a child execution id, got {result}"
        );
        assert_eq!(json!("first-value"), result["result"]);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_schedule_with_id(
        database: Database,
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
    ) {
        use concepts::{JoinSetId, JoinSetKind};
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let join_set = JoinSetId::new(JoinSetKind::Named, "derived".into()).unwrap();
        let derived = ExecutionId::generate().next_level(&join_set);
        let js_source = r"
            import { fiboSchedule, fiboScheduleWithId } from 'testing:fibo-obelisk-schedule/fibo';
            import * as dynamic from 'obelisk:workflow-dynamic@1.0.0';
            export default function run() {
                const id = obelisk.executionIdGenerate();
                fiboSchedule({ executionId: id, seconds: 60 }, 10);
                obelisk.sleep({ milliseconds: 1 });
                fiboScheduleWithId(id, { minutes: 1 }, 10);
                dynamic.schedule(id, 'testing:fibo/fibo.fibo', [10], { seconds: 60 });
                let conflicts = 0;
                for (const attempt of [
                    () => fiboSchedule({ executionId: id, seconds: 61 }, 10),
                    () => fiboScheduleWithId(id, { seconds: 60 }, 11),
                    () => fiboSchedule({ executionId: id }, 10),
                    () => dynamic.schedule(id, 'testing:fibo/fibo.fibo', [11], { seconds: 60 }),
                ]) {
                    try { attempt(); } catch (e) { if (!String(e).toLowerCase().includes('conflict')) throw e; conflicts++; }
                }
                let invalid = 0;
                for (const bad of ['invalid', '$DERIVED', null, 42]) {
                    try { fiboScheduleWithId(bad, null, 10); } catch (e) { invalid++; }
                }
                const immediate = obelisk.executionIdGenerate();
                fiboSchedule({ executionId: immediate }, 10);
                fiboSchedule({ executionId: immediate }, 10);
                return JSON.stringify({ id, immediate, conflicts, invalid });
            }
        ".replace("$DERIVED", &derived.to_string());
        let harness = JsWorkflowTestHarness::new_with_runtime(
            db_pool.clone(),
            &js_source,
            "schedule-with-id",
            TestActivities::ChildErrorProjections,
            JoinNextBlockingStrategy::Interrupt,
            default_return_type(),
            u64::MAX,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .await;
        harness.tick().await;
        harness.advance_time(Duration::from_millis(1)).await;
        harness.tick().await;
        let result = harness.get_result_json().await;
        assert_eq!(result["conflicts"], 4);
        assert_eq!(result["invalid"], 4);
        let id = ExecutionId::from_str(result["id"].as_str().unwrap()).unwrap();
        let event = harness
            .db_connection
            .get_execution_event(&id, &Version::new(0))
            .await
            .unwrap();
        let ExecutionRequest::Created(created) = event.event else {
            panic!("expected Created")
        };
        assert_eq!(
            Duration::try_from(created.scheduled_at.duration_since(event.created_at)).unwrap(),
            Duration::from_secs(60)
        );
        assert!(
            harness
                .db_connection
                .get(&ExecutionId::Derived(derived))
                .await
                .is_err()
        );
        drop(harness);
        db_close.close().await;
    }

    /// Test: `obelisk.executionIdGenerate()` and `obelisk.schedule()` to schedule a top-level execution.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_schedule(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        // scheduleAt is optional - omitting it defaults to 'now'
        let js_source = r"
        export default function test_schedule(params) {
            const execId = obelisk.executionIdGenerate();
            obelisk.schedule(execId, 'testing:stub-activity/activity.foo', ['scheduled-param']);
            return JSON.stringify({ scheduledExecutionId: execId });
        }";

        let harness =
            JsWorkflowTestHarness::with_stub_activity(db_pool.clone(), js_source, "test-schedule")
                .await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        let scheduled_exec_id_str = result["scheduledExecutionId"]
            .as_str()
            .expect("scheduledExecutionId should be a string");

        // Verify the scheduled execution was created in the database
        let scheduled_exec_id =
            ExecutionId::from_str(scheduled_exec_id_str).expect("should parse execution ID");
        let db_connection = db_pool.connection_test().await.unwrap();
        let create_request = db_connection
            .get_create_request(&scheduled_exec_id)
            .await
            .expect("scheduled execution should exist");

        assert_eq!(
            create_request.ffqn,
            FunctionFqn::new_static("testing:stub-activity/activity", "foo")
        );
        drop(harness);
        drop(db_connection);
        db_close.close().await;
    }

    #[tokio::test]
    async fn void_result_return_null() {
        // `result` (no ok, no err): `return null` → Ok(None)
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "do-work");
        let js_source = r"
            export default function do_work() {
                return null;
            }
        ";

        let return_type = ReturnTypeExtendable {
            type_wrapper_tl: TypeWrapperTopLevel {
                ok: None,
                err: None,
            },
            wit_type: StrVariant::Static("result"),
        };

        let (worker, _guard, _db_close) =
            new_js_workflow_worker_with_return_type(js_source, &ffqn, return_type).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        assert_matches!(retval, SupportedFunctionReturnValue::Ok(None));
    }

    #[tokio::test]
    async fn void_result_throw_null() {
        // `result` (no ok, no err): `throw null` → Err(None)
        test_utils::set_up();
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "do-work");
        let js_source = r"
            export default function do_work() {
                throw null;
            }
        ";

        let return_type = ReturnTypeExtendable {
            type_wrapper_tl: TypeWrapperTopLevel {
                ok: None,
                err: None,
            },
            wit_type: StrVariant::Static("result"),
        };

        let (worker, _guard, _db_close) =
            new_js_workflow_worker_with_return_type(js_source, &ffqn, return_type).await;
        let ctx = make_worker_context(ffqn, &[]);

        let result = worker.run(ctx).await.expect("worker should succeed");
        let retval = assert_matches!(result, WorkerResultOk::RunFinished(RunFinished { retval, .. }) => retval);
        assert_matches!(retval, SupportedFunctionReturnValue::Err(None));
    }

    /// When the executor signals close while a JS workflow worker is running,
    /// the worker must write an `Unlocked` event and exit.
    ///
    /// Test steps:
    /// 1. Spawn the busy workflow worker task via `tick_test` (returns immediately
    ///    with a handle to the in-progress worker task).
    /// 2. Send the executor-close signal.
    /// 3. Join the worker task.
    /// 4. Assert the execution log contains an `Unlocked` event.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn execution_interrupt_writes_unlocked_event(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
            export default function busy(params) {
                for (let i = 0; i < 30; i++) {
                    obelisk.sleep({ milliseconds: 300 });
                }
                return 'done';
            }
        ";
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "busy");

        let (close_sender, close_receiver) = tokio::sync::watch::channel(false);

        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (worker, component_id, _) = compile_js_workflow_worker(
            js_source,
            &ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry,
            workflow_engine,
        );

        let exec_task = new_js_workflow_exec_task_with_interrupt_watcher(
            worker,
            sim_clock.clone_box(),
            db_pool.clone(),
            close_receiver,
        );

        // Register the execution so the DB is ready for the Unlocked append.
        let execution_id = ExecutionId::generate();
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        // Spawn the busy worker task. tick_test returns as soon as the task is
        // spawned — the worker itself runs concurrently.
        let progress = exec_task
            .tick_test(sim_clock.now(), RunId::generate())
            .await;

        // Signal the executor to close. The worker bails on the next apply()
        // call (i.e. at the very first obelisk.sleep) and writes Unlocked.
        close_sender.send(true).unwrap();

        // Join the worker task.
        progress.wait_for_tasks().await;

        // Verify the Unlocked event is present in the execution log.
        let log = db_connection.get(&execution_id).await.unwrap();
        let has_unlocked = log
            .events
            .iter()
            .any(|e| matches!(e.event, ExecutionRequest::Unlocked(_)));
        assert!(
            has_unlocked,
            "expected Unlocked event in execution log, got: {:?}",
            log.events
        );
        drop(db_connection);
        db_close.close().await;
    }

    /// A local pause/cancel signal interrupts CPU-bound JavaScript at the next engine epoch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn workflow_js_local_signal_interrupts_cpu_bound_workflow() {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;

        let js_source = r"
            export default function busy(params) {
                console.log('started');
                for (;;) {}
            }
        ";
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "busy");

        // The V8 runtime delivers the interrupt only while a ticker is running, see `server.rs`.
        let _v8_interrupt_ticker =
            crate::v8_interrupt_ticker::V8InterruptTicker::spawn_new(Duration::from_millis(10));
        // Never-set close watcher: the interrupt can only come from `signal_workflow_interrupt`.
        let (_close_sender, close_receiver) = tokio::sync::watch::channel(false);

        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (log_sender, mut log_receiver) = mpsc::channel(1);

        let (worker, component_id, _) = compile_js_workflow_worker_with_deployment_id_and_signature(
            js_source,
            &ffqn,
            db_pool.clone(),
            &sim_clock,
            fn_registry,
            WorkflowJsRuntimeExt::V8(V8Executor::default()),
            workflow_engine.clone(),
            DEPLOYMENT_ID_DUMMY,
            JoinNextBlockingStrategy::Interrupt,
            deadline_tracker_factory_test(&sim_clock),
            &single_list_of_strings_params(),
            default_return_type(),
            usize::MAX,
            usize::MAX,
            Some(LogStrageConfig {
                min_level: LogLevel::Debug,
                log_sender,
            }),
        );
        // Share the worker's registry so the test can drive `signal_workflow_interrupt`.
        let cancel_registry = worker.inner.cancel_registry.clone();

        let exec_task = new_js_workflow_exec_task_with_interrupt_watcher(
            worker,
            sim_clock.clone_box(),
            db_pool.clone(),
            close_receiver,
        );

        let execution_id = ExecutionId::generate();
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let progress = exec_task
            .tick_test(sim_clock.now(), RunId::generate())
            .await;

        let started = log_receiver.recv().await.unwrap();
        assert_matches!(
            started.log_entry,
            LogEntry::Log { message, .. } if message == "started"
        );

        cancel_registry.signal_workflow_interrupt(&execution_id);
        workflow_engine.increment_epoch();
        progress.wait_for_tasks().await;

        let log = db_connection.get(&execution_id).await.unwrap();
        let unlocked_count = log
            .events
            .iter()
            .filter(|e| matches!(e.event, ExecutionRequest::Unlocked(_)))
            .count();
        assert_eq!(unlocked_count, 0, "unexpected events: {:?}", log.events);
        assert!(
            matches!(log.pending_state, PendingState::Locked(_)),
            "local interrupt must not update the database, got: {:?}",
            log.pending_state
        );
        drop(db_connection);
        db_close.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn workflow_js_v8_result_getter_interruption() {
        const CHILD_MODE: &str = "OBELISK_TEST_RESULT_GETTER_INTERRUPT";
        let Ok(mode) = std::env::var(CHILD_MODE) else {
            for mode in ["pause", "expiry", "shutdown"] {
                let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "workflow::workflow_js_worker::tests::workflow_js_v8_result_getter_interruption",
                        "--nocapture",
                    ])
                    .env(CHILD_MODE, mode)
                    .kill_on_drop(true)
                    .spawn()
                    .unwrap();
                assert!(
                    child.wait().await.unwrap().success(),
                    "{mode} subprocess failed"
                );
            }
            return;
        };
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;

        let js_source = r"
            export default function busy(params) {
                if (params[0] === 'normal') return 'normal';
                return { get value() { console.log('started'); for (;;) {} } };
            }
        ";
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "busy");

        let _v8_interrupt_ticker =
            crate::v8_interrupt_ticker::V8InterruptTicker::spawn_new(Duration::from_millis(10));
        let (close_sender, close_receiver) = tokio::sync::watch::channel(false);

        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (log_sender, mut log_receiver) = mpsc::channel(1);

        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let v8_executor = V8Executor::new(crate::v8_executor::V8ExecutorConfig {
            workflows: crate::v8_executor::V8Cell::new(slots.clone(), 1, None),
            ..Default::default()
        });
        let (worker, component_id, _) = compile_js_workflow_worker_with_deployment_id_and_signature(
            js_source,
            &ffqn,
            db_pool.clone(),
            &sim_clock,
            fn_registry,
            WorkflowJsRuntimeExt::V8(v8_executor.clone()),
            workflow_engine.clone(),
            DEPLOYMENT_ID_DUMMY,
            JoinNextBlockingStrategy::Interrupt,
            deadline_tracker_factory_test(&sim_clock),
            &single_list_of_strings_params(),
            default_return_type(),
            usize::MAX,
            usize::MAX,
            Some(LogStrageConfig {
                min_level: LogLevel::Debug,
                log_sender,
            }),
        );
        let cancel_registry = worker.inner.cancel_registry.clone();

        let exec_task = new_js_workflow_exec_task_with_interrupt_watcher(
            worker,
            sim_clock.clone_box(),
            db_pool.clone(),
            close_receiver,
        );

        let db_connection = db_pool.connection_test().await.unwrap();
        let retry_id = ExecutionId::generate();
        for attempt in 0..4 {
            let normal = attempt == 3;
            let execution_id = if mode == "expiry" && !normal {
                retry_id.clone()
            } else {
                ExecutionId::generate()
            };
            let created_at = sim_clock.now();
            if mode != "expiry" || attempt == 0 || normal {
                db_connection
                    .create(CreateRequest {
                        created_at,
                        execution_id: execution_id.clone(),
                        ffqn: ffqn.clone(),
                        params: Params::from_json_values_test(vec![json!(if normal {
                            vec!["normal"]
                        } else {
                            Vec::<&str>::new()
                        })]),
                        parent: None,
                        metadata: ExecutionMetadata::empty(),
                        scheduled_at: created_at,
                        component_id: component_id.clone(),
                        deployment_id: DEPLOYMENT_ID_DUMMY,
                        scheduled_by: None,
                        paused: false,
                        max_persisted_value_size_bytes: u64::MAX,
                    })
                    .await
                    .unwrap();
            }

            let progress = exec_task
                .tick_test(sim_clock.now(), RunId::generate())
                .await;
            if !normal {
                let started = log_receiver.recv().await.unwrap();
                assert_matches!(
                    started.log_entry,
                    LogEntry::Log { message, .. } if message == "started"
                );
                match mode.as_str() {
                    "pause" => cancel_registry.signal_workflow_interrupt(&execution_id),
                    "expiry" => sim_clock.move_time_forward(Duration::from_secs(4)),
                    "shutdown" => close_sender.send(true).unwrap(),
                    _ => unreachable!(),
                }
            }
            progress.wait_for_tasks().await;
            // The isolate drops its permit before handing back the result.
            assert_eq!(slots.available_permits(), 1, "isolate slot leaked");

            let log = db_connection.get(&execution_id).await.unwrap();
            if normal {
                assert_matches!(log.pending_state, PendingState::Finished(finished)
                    if finished.result_kind == PendingStateFinishedResultKind::Ok);
            } else {
                match mode.as_str() {
                    "expiry" => {
                        assert_matches!(log.pending_state, PendingState::PendingAt(_));
                        assert_eq!(
                            log.events
                                .iter()
                                .filter(|event| matches!(
                                    event.event,
                                    ExecutionRequest::TemporarilyTimedOut { .. }
                                ))
                                .count(),
                            attempt + 1
                        );
                    }
                    "pause" => {
                        assert_matches!(log.pending_state, PendingState::Locked(_));
                        assert!(
                            !log.events
                                .iter()
                                .any(|event| matches!(event.event, ExecutionRequest::Unlocked(_)))
                        );
                    }
                    "shutdown" => {
                        assert!(
                            log.events
                                .iter()
                                .any(|event| matches!(event.event, ExecutionRequest::Unlocked(_)))
                        );
                        close_sender.send(false).unwrap();
                    }
                    _ => unreachable!(),
                }
                if mode != "expiry" || attempt == 2 {
                    db_pool
                        .external_api_conn()
                        .await
                        .unwrap()
                        .pause_execution(&execution_id, sim_clock.now())
                        .await
                        .unwrap();
                }
            }
        }
        v8_executor.close();
        v8_executor.drain(Duration::from_secs(1)).await;
        drop(db_connection);
        db_close.close().await;
    }

    #[tokio::test]
    async fn workflow_js_local_signal_interrupts_blocked_await() {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let js_source = r"
            export default function wait_forever(params) {
                const js = obelisk.createJoinSet();
                dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
                js.joinNext();
            }
        ";
        let ffqn = FunctionFqn::new_static("test:pkg/ifc", "wait-forever");
        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (worker, component_id, _) = compile_js_workflow_worker_with_deployment_id(
            js_source,
            &ffqn,
            db_pool.clone(),
            &sim_clock,
            fn_registry,
            workflow_engine,
            DEPLOYMENT_ID_DUMMY,
            JoinNextBlockingStrategy::Await {
                non_blocking_event_batching: 0,
                subscription_interruption: None,
            },
            deadline_tracker_factory_test(&sim_clock),
        );
        let cancel_registry = worker.inner.cancel_registry.clone();
        let (exec_task, _close_sender) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());
        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let progress = exec_task
            .tick_test(sim_clock.now(), RunId::generate())
            .await;
        wait_for_pending_state_fn(
            db_connection.as_ref(),
            &execution_id,
            |log| matches!(log.pending_state, PendingState::BlockedByJoinSet(_)).then_some(()),
            None,
        )
        .await
        .unwrap();

        cancel_registry.signal_workflow_interrupt(&execution_id);
        progress.wait_for_tasks().await;

        let log = db_connection.get(&execution_id).await.unwrap();
        assert!(
            matches!(log.pending_state, PendingState::BlockedByJoinSet(_)),
            "local interrupt must not update the database, got: {:?}",
            log.pending_state
        );
        assert!(
            !log.events
                .iter()
                .any(|e| matches!(e.event, ExecutionRequest::Unlocked(_))),
            "unexpected events: {:?}",
            log.events
        );
        drop(db_connection);
        db_close.close().await;
    }

    /// Test: `Math.random()` returns a value in [0, 1) and is deterministic (replay
    /// produces identical output because random values are replayed from the event log).
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_math_random(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_math_random(params) {
            const r1 = Math.random();
            const r2 = Math.random();
            const r3 = Math.random();
            return JSON.stringify({
                r1, r2, r3,
                allInRange: r1 >= 0 && r1 < 1 && r2 >= 0 && r2 < 1 && r3 >= 0 && r3 < 1,
                notAllZero: r1 !== 0 || r2 !== 0 || r3 !== 0
            });
        }";

        let harness = JsWorkflowTestHarness::with_no_activities(
            db_pool.clone(),
            js_source,
            "test-math-random",
        )
        .await;
        harness.tick().await;

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(true),
            result["allInRange"],
            "all values must be in [0, 1): {result}"
        );
        assert_eq!(
            json!(true),
            result["notAllZero"],
            "values should not all be zero: {result}"
        );

        // Execution log must contain Persist events — one per Math.random() call
        let log = db_pool
            .connection_test()
            .await
            .unwrap()
            .get(&harness.execution_id)
            .await
            .unwrap();
        assert!(
            log.events.iter().any(|e| matches!(
                e.event,
                ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::Persist { .. }
                }
            )),
            "expected at least one Persist event for Math.random()"
        );
        drop(harness);
        db_close.close().await;
    }

    /// Test: `Date.now()` returns the current simulated clock time.
    /// - `advance_time(42ms)` → clock=42ms (no timers yet)
    /// - `tick()` → workflow creates `sleep_bt(Now)` with `expires_at=42ms`, yields
    /// - `advance_time(ZERO)` → fires the timer (42ms ≤ 42ms)
    /// - `tick()` → workflow resumes, `sleep_bt` returns 42ms, `Date.now()` = 42ms
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_date_now(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_date_now(params) {
            const now = Date.now();
            return JSON.stringify({ now });
        }";

        let harness =
            JsWorkflowTestHarness::with_no_activities(db_pool.clone(), js_source, "test-date-now")
                .await;
        // Put the clock at 42 ms before the workflow first runs so that the
        // sleep_bt(Now) call schedules its wakeup at t=42 ms.
        harness.advance_time(Duration::from_millis(42)).await;
        harness.tick().await; // workflow yields at sleep_bt(Now), expires_at=42ms
        harness.advance_time(Duration::ZERO).await; // fire the timer (42ms ≤ 42ms)
        harness.tick().await; // workflow resumes, sleep returns 42ms

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(42),
            result["now"],
            "Date.now() should return the simulated clock time (42ms): {result}"
        );

        // Execution log must contain a DelayRequest event — Date.now() uses
        // the internal sleep_bt(Now) which creates a JoinSetRequest::DelayRequest
        let db_conn = db_pool.connection_test().await.unwrap();
        let log = db_conn.get(&harness.execution_id).await.unwrap();
        assert!(
            log.events.iter().any(|e| matches!(
                e.event,
                ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetRequest {
                        request: JoinSetRequest::DelayRequest { .. },
                        ..
                    }
                }
            )),
            "expected a JoinSetRequest::DelayRequest event for Date.now()"
        );
        drop(harness);
        drop(db_conn);
        db_close.close().await;
    }

    /// Test: `new Date()` resolves to the same deterministic Obelisk clock as
    /// `Date.now()` (both go through `ObeliskClock::system_time_millis`). In 0.40.0
    /// the workflow runtime wired a `FixedClock(0)`, so `new Date()` returned epoch 0
    /// while `Date.now()` returned the real clock; this asserts they now agree.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_new_date(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_new_date(params) {
            const now = new Date().getTime();
            return JSON.stringify({ now });
        }";

        let harness =
            JsWorkflowTestHarness::with_no_activities(db_pool.clone(), js_source, "test-new-date")
                .await;
        harness.advance_time(Duration::from_millis(42)).await;
        harness.tick().await; // workflow yields at sleep_bt(Now), expires_at=42ms
        harness.advance_time(Duration::ZERO).await; // fire the timer (42ms ≤ 42ms)
        harness.tick().await; // workflow resumes, clock read returns 42ms

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(42),
            result["now"],
            "new Date() should return the simulated clock time (42ms): {result}"
        );

        // Same as Date.now(): the clock read goes through sleep_bt(Now), which
        // creates a JoinSetRequest::DelayRequest event.
        let db_conn = db_pool.connection_test().await.unwrap();
        let log = db_conn.get(&harness.execution_id).await.unwrap();
        assert!(
            log.events.iter().any(|e| matches!(
                e.event,
                ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetRequest {
                        request: JoinSetRequest::DelayRequest { .. },
                        ..
                    }
                }
            )),
            "expected a JoinSetRequest::DelayRequest event for new Date()"
        );
        drop(harness);
        drop(db_conn);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_date_contract_replays(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        export default function run() {
            const called = Date(999);
            const constructed = new Date();
            const now = Date.now();
            class DerivedDate extends Date {}
            const derived = new DerivedDate();
            obelisk.sleep(new Date(1042));
            return JSON.stringify({
                calledMatches: called === new Date(42).toString(),
                constructed: constructed.getTime(), now,
                derived: derived.getTime(),
                instances: derived instanceof DerivedDate && derived instanceof Date && constructed instanceof Date,
                constructor: constructed.constructor === Date,
                explicit: new Date(123).getTime(),
                utc: Date.UTC(1970, 0, 1),
                parsed: Date.parse('1970-01-01T00:00:00.123Z'),
                invalid: Number.isNaN(new Date(undefined).getTime()),
            });
        }";
        let harness = JsWorkflowTestHarness::with_no_activities(
            db_pool.clone(),
            js_source,
            "date-contract-replays",
        )
        .await;
        harness.advance_time(Duration::from_millis(42)).await;
        for _ in 0..6 {
            harness.tick().await;
            harness.advance_time(Duration::ZERO).await;
        }
        harness.advance_time(Duration::from_millis(1000)).await;
        harness.tick().await;
        assert_eq!(
            harness.get_result_json().await,
            json!({
                "calledMatches": true, "constructed": 42, "now": 42, "derived": 42,
                "instances": true, "constructor": true, "explicit": 123, "utc": 0, "parsed": 123, "invalid": true,
            })
        );
        harness.advance_time(Duration::from_hours(24)).await;
        let engine = Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let runnable = RunnableComponent::new(
            workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME,
            &engine,
            ComponentType::Workflow,
        )
        .unwrap();
        let replay_worker = build_js_replay_worker_with_signature(
            DEPLOYMENT_ID_DUMMY,
            harness.workflow_exec.config.component_id.clone(),
            &runnable,
            engine,
            TestingFnRegistry::new_from_components(Vec::new()),
            db_pool.clone(),
            None,
            harness.sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            &FunctionFqn::new_static("test:pkg/ifc", "date-contract-replays"),
            &single_list_of_strings_params(),
            default_return_type(),
            None,
        );
        let replay = replay_worker
            .replay(harness.execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();
        let replayed =
            assert_matches!(replay.response, ReplayResponse::Finished { result } => result);
        assert_eq!(
            replayed,
            harness
                .db_connection
                .get_finished_result(&harness.execution_id)
                .await
                .unwrap()
        );
        drop(replay_worker);
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_date_scheduling(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        import { fiboSchedule } from 'testing:fibo-obelisk-schedule/fibo';
        import * as dynamic from 'obelisk:workflow-dynamic@1.0.0';
        export default function run() {
            const typed = fiboSchedule(new Date(2000000000123), 10);
            const dynamicId = obelisk.executionIdGenerate();
            dynamic.schedule(dynamicId, 'testing:fibo/fibo.fibo', [10], new Date(2000000000456));
            const js = obelisk.createJoinSet('date-delay');
            js.submitDelay(new Date(142));
            js.joinNext();
            js.close();
            return JSON.stringify({ typed, dynamicId });
        }";
        let harness = JsWorkflowTestHarness::new(
            db_pool.clone(),
            js_source,
            "date-scheduling",
            TestActivities::ChildErrorProjections,
            JoinNextBlockingStrategy::Interrupt,
        )
        .await;
        harness.advance_time(Duration::from_millis(42)).await;
        harness.tick().await;
        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        assert!(
            log.events.iter().any(|event| matches!(&event.event,
                ExecutionRequest::HistoryEvent { event: HistoryEvent::JoinSetRequest {
                    request: JoinSetRequest::DelayRequest { expires_at, .. }, ..
                }} if expires_at.as_millisecond() == 142
            )),
            "{log:?}"
        );
        harness.advance_time(Duration::from_millis(100)).await;
        harness.tick().await;
        let result = harness.get_result_json().await;
        for (key, millis) in [
            ("typed", 2_000_000_000_123_i64),
            ("dynamicId", 2_000_000_000_456),
        ] {
            let execution_id = ExecutionId::from_str(result[key].as_str().unwrap()).unwrap();
            let request = harness
                .db_connection
                .get_create_request(&execution_id)
                .await
                .unwrap();
            assert_eq!(request.scheduled_at.as_millisecond(), millis);
        }
        drop(harness);
        db_close.close().await;
    }

    /// Test: `obelisk.sleep()` returns a `Date` object representing the wake-up time.
    /// - `advance_time(42ms)` → clock=42ms
    /// - `tick()` → workflow calls `sleep({ milliseconds: 100 })`, yields at `expires_at=142ms`
    /// - `advance_time(100ms)` → fires the timer (142ms ≤ 142ms)
    /// - `tick()` → workflow resumes; sleep returns a Date whose `.getTime()` == 142
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_sleep_returns_date(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_sleep_date(params) {
            const wakeUp = obelisk.sleep({ milliseconds: 100 });
            return JSON.stringify({ ms: wakeUp.getTime() });
        }";

        let harness = JsWorkflowTestHarness::with_no_activities(
            db_pool.clone(),
            js_source,
            "test-sleep-date",
        )
        .await;
        harness.advance_time(Duration::from_millis(42)).await;
        harness.tick().await; // workflow yields at sleep, expires_at=142ms
        harness.advance_time(Duration::from_millis(100)).await; // fire the timer
        harness.tick().await; // workflow resumes, sleep returns Date(142ms)

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(142),
            result["ms"],
            "sleep() should return a Date whose getTime() equals the wake-up ms: {result}"
        );
        drop(harness);
        db_close.close().await;
    }

    /// Rapid calls and a replayed blocking call must not extend a lock that is still more than half valid.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_lock_extension_not_repeated(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_lock_extension(params) {
            for (let i = 0; i < 20; i++) { obelisk.createJoinSet(); }
            obelisk.sleep({ milliseconds: 100 });
            for (let i = 0; i < 20; i++) { obelisk.createJoinSet(); }
            return '{}';
        }";

        let harness = JsWorkflowTestHarness::with_no_activities(
            db_pool.clone(),
            js_source,
            "test-lock-extension",
        )
        .await;
        harness.tick().await; // yields at sleep
        harness.advance_time(Duration::from_millis(100)).await;
        harness.tick().await; // replays the first run including the blocking sleep, then finishes
        assert_eq!(json!({}), harness.get_result_json().await);

        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        let locked_count = log
            .events
            .iter()
            .filter(|event| matches!(event.event, ExecutionRequest::Locked(_)))
            .count();
        assert_eq!(
            2, locked_count,
            "only the executor should lock, once per run"
        );
        drop(harness);
        db_close.close().await;
    }

    /// Test: `obelisk.sleep` accepts a JS `Date` as an absolute wake-up time
    /// (symmetric with the `Date` it returns). `new Date(142)` is 142ms since epoch,
    /// so with the clock at 42ms the sleep must resolve at the absolute 142ms.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_sleep_accepts_date(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function test_sleep_date_arg(params) {
            const wakeUp = obelisk.sleep(new Date(142));
            return JSON.stringify({ ms: wakeUp.getTime() });
        }";

        let harness = JsWorkflowTestHarness::with_no_activities(
            db_pool.clone(),
            js_source,
            "test-sleep-date-arg",
        )
        .await;
        harness.advance_time(Duration::from_millis(42)).await;
        harness.tick().await; // workflow yields at sleep, expires_at=142ms absolute
        harness.advance_time(Duration::from_millis(100)).await; // clock=142ms, fire the timer
        harness.tick().await; // workflow resumes

        let result = harness.get_result_json().await;
        assert_eq!(
            json!(142),
            result["ms"],
            "sleep(new Date(142)) should wake at the absolute 142ms: {result}"
        );
        drop(harness);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_auto_locking_upgrades_modified_sleeping_workflow(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let sim_clock = SimClock::epoch();
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-auto-locking");
        let original_js_source = r"
        export default function test_auto_locking(params) {
            obelisk.sleep({ milliseconds: 10 });
            obelisk.sleep({ milliseconds: 10 });
            return 'ok';
        }";
        let first_upgrade_js_source = r"
        export default function test_auto_locking(params) {
            obelisk.sleep({ milliseconds: 10 });
            obelisk.sleep({ milliseconds: 10 });
            return 'first-upgrade';
        }";
        let second_upgrade_js_source = r"
        export default function test_auto_locking(params) {
            obelisk.sleep({ milliseconds: 10 });
            obelisk.sleep({ milliseconds: 10 });
            return 'second-upgrade';
        }";

        let fn_registry: Arc<dyn FunctionRegistry> =
            TestingFnRegistry::new_from_components(Vec::new());
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (original_worker, original_component_id, _original_runnable) =
            compile_js_workflow_worker(
                original_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box(),
                fn_registry.clone(),
                workflow_engine.clone(),
            );
        let (first_upgrade_worker, first_upgrade_component_id, _first_upgrade_runnable) =
            compile_js_workflow_worker(
                first_upgrade_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box(),
                fn_registry.clone(),
                workflow_engine.clone(),
            );
        let (second_upgrade_worker, second_upgrade_component_id, _second_upgrade_runnable) =
            compile_js_workflow_worker(
                second_upgrade_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box(),
                fn_registry,
                workflow_engine,
            );
        assert_ne!(
            original_component_id.component_digest,
            first_upgrade_component_id.component_digest
        );
        assert_ne!(
            first_upgrade_component_id.component_digest,
            second_upgrade_component_id.component_digest
        );

        let (original_exec, _original_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                original_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9004),
            );
        let (first_upgrade_exec, _first_upgrade_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                first_upgrade_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9005),
            );
        let (second_upgrade_exec, _second_upgrade_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                second_upgrade_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9006),
            );

        let execution_id = ExecutionId::from_parts(0, 9004);
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: original_component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        assert_eq!(
            1,
            original_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9004))
                .await
                .len()
        );
        let first_pending_state = db_connection
            .get_pending_state(&execution_id)
            .await
            .unwrap();
        assert_eq!(
            original_component_id.component_digest,
            first_pending_state.component_digest
        );
        assert_matches!(
            first_pending_state.pending_state,
            PendingState::BlockedByJoinSet(..)
        );
        let original_log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(5, original_log.events.len());
        assert_matches!(&original_log.events[0].event, ExecutionRequest::Created(_));
        assert_matches!(&original_log.events[1].event, ExecutionRequest::Locked(_));
        assert_matches!(
            &original_log.events[2].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetCreate { .. }
            }
        );
        assert_matches!(
            &original_log.events[3].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetRequest {
                    request: JoinSetRequest::DelayRequest { .. },
                    ..
                }
            }
        );
        assert_matches!(
            &original_log.events[4].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinNext { .. }
            }
        );

        sim_clock.move_time_forward(Duration::from_millis(10));
        assert_eq!(
            1,
            expired_timers_watcher::tick_test(db_connection.as_ref(), sim_clock.now())
                .await
                .unwrap()
                .expired_async_timers
        );

        assert_eq!(
            1,
            first_upgrade_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9005))
                .await
                .len()
        );
        let upgraded_pending_state = db_connection
            .get_pending_state(&execution_id)
            .await
            .unwrap();
        assert_eq!(
            first_upgrade_component_id.component_digest,
            upgraded_pending_state.component_digest
        );
        assert_matches!(
            upgraded_pending_state.pending_state,
            PendingState::BlockedByJoinSet(..)
        );
        let first_upgrade_log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(10, first_upgrade_log.events.len());
        assert!(
            first_upgrade_log
                .events
                .iter()
                .all(|event| !matches!(event.event, ExecutionRequest::Unlocked(_))),
            "blocked auto-upgrade must not append Unlocked: {:?}",
            first_upgrade_log.events
        );
        assert_matches!(
            &first_upgrade_log.events[5].event,
            ExecutionRequest::Locked(_)
        );
        assert_matches!(
            &first_upgrade_log.events[6].event,
            ExecutionRequest::ComponentUpgradeFinished {
                component_digest,
                outcome: ComponentUpgradeOutcome::Success {
                    reason: ComponentUpgradeReason::Auto,
                },
                ..
            } => {
                assert_eq!(&first_upgrade_component_id.component_digest, component_digest);
            }
        );
        assert_matches!(
            &first_upgrade_log.events[7].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetCreate { .. }
            }
        );
        assert_matches!(
            &first_upgrade_log.events[8].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetRequest {
                    request: JoinSetRequest::DelayRequest { .. },
                    ..
                }
            }
        );
        assert_matches!(
            &first_upgrade_log.events[9].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinNext { .. }
            }
        );
        sim_clock.move_time_forward(Duration::from_millis(10));
        assert_eq!(
            1,
            expired_timers_watcher::tick_test(db_connection.as_ref(), sim_clock.now())
                .await
                .unwrap()
                .expired_async_timers
        );
        assert_eq!(
            1,
            second_upgrade_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9006))
                .await
                .len()
        );
        let second_upgrade_log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(13, second_upgrade_log.events.len());
        assert!(
            second_upgrade_log
                .events
                .iter()
                .all(|event| !matches!(event.event, ExecutionRequest::Unlocked(_))),
            "finished auto-upgrade must not append Unlocked: {:?}",
            second_upgrade_log.events
        );
        assert_matches!(
            &second_upgrade_log.events[10].event,
            ExecutionRequest::Locked(_)
        );
        assert_matches!(
            &second_upgrade_log.events[11].event,
            ExecutionRequest::ComponentUpgradeFinished {
                component_digest,
                outcome: ComponentUpgradeOutcome::Success {
                    reason: ComponentUpgradeReason::Auto,
                },
                ..
            } => {
                assert_eq!(&second_upgrade_component_id.component_digest, component_digest);
            }
        );
        assert_matches!(
            &second_upgrade_log.events[12].event,
            ExecutionRequest::Finished { .. }
        );

        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_auto_locking_changed_signature_upgrade_failure_records_failed_outcome(
        database: Database,
    ) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let sim_clock = SimClock::epoch();
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-auto-locking-failure");
        let original_deployment_id = DeploymentId::from_parts(0, 9009);
        let upgrade_deployment_id = DeploymentId::from_parts(0, 9010);
        let original_js_source = r"
        export default function test_auto_locking_failure(params) {
            obelisk.sleep({ milliseconds: 10 });
            return 'old';
        }";
        let failing_upgrade_js_source = r"
        export default function test_auto_locking_failure(params, mode) {
            const js = obelisk.createJoinSet();
            dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            return 'new';
        }";

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (original_worker, original_component_id, _original_runnable) =
            compile_js_workflow_worker_with_deployment_id(
                original_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box().as_ref(),
                fn_registry.clone(),
                workflow_engine.clone(),
                original_deployment_id,
                JoinNextBlockingStrategy::Interrupt,
                Arc::new(DeadlineTrackerFactory::new(sim_clock.clone_box())),
            );
        let (upgrade_worker, upgrade_component_id, _upgrade_runnable) =
            compile_js_workflow_worker_with_deployment_id_and_signature(
                failing_upgrade_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box().as_ref(),
                fn_registry,
                WorkflowJsRuntimeExt::V8(V8Executor::default()),
                workflow_engine,
                upgrade_deployment_id,
                JoinNextBlockingStrategy::Interrupt,
                Arc::new(DeadlineTrackerFactory::new(sim_clock.clone_box())),
                &[
                    single_list_of_strings_params().into_iter().next().unwrap(),
                    ParameterType {
                        type_wrapper: TypeWrapper::String,
                        name: StrVariant::Static("mode"),
                        wit_type: StrVariant::Static("string"),
                    },
                ],
                default_return_type(),
                usize::MAX,
                usize::MAX,
                None,
            );
        assert_ne!(
            original_component_id.component_digest,
            upgrade_component_id.component_digest
        );

        let (original_exec, _original_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                original_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9009),
            );
        let (upgrade_exec, _upgrade_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                upgrade_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9010),
            );

        let execution_id = ExecutionId::from_parts(0, 9010);
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: original_component_id.clone(),
                deployment_id: original_deployment_id,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        assert_eq!(
            1,
            original_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9009))
                .await
                .len()
        );
        sim_clock.move_time_forward(Duration::from_millis(10));
        assert_eq!(
            1,
            expired_timers_watcher::tick_test(db_connection.as_ref(), sim_clock.now())
                .await
                .unwrap()
                .expired_async_timers
        );

        assert_eq!(
            1,
            upgrade_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9010))
                .await
                .len()
        );

        let log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(original_deployment_id, log.deployment_id);
        assert_eq!(original_component_id.component_digest, log.component_digest);
        assert_eq!(8, log.events.len());
        assert_matches!(&log.events[0].event, ExecutionRequest::Created(_));
        assert_matches!(&log.events[1].event, ExecutionRequest::Locked(_));
        assert_matches!(&log.events[5].event, ExecutionRequest::Locked(_));
        assert_matches!(
            &log.events[6].event,
            ExecutionRequest::ComponentUpgradeFinished {
                component_digest,
                outcome: ComponentUpgradeOutcome::Failed { reason },
                ..
            } => {
                assert_eq!(&upgrade_component_id.component_digest, component_digest);
                assert!(
                    !reason.as_ref().is_empty(),
                    "unexpected failure reason: {reason}"
                );
            }
        );
        assert_matches!(
            &log.events[7].event,
            ExecutionRequest::Unlocked(unlocked) => {
                assert_eq!("auto-upgrade failed", unlocked.reason.as_ref());
            }
        );
        assert_matches!(log.pending_state, PendingState::PendingAt(..));

        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_auto_locking_upgrade_through_stub_write_appends_unlocked(
        database: Database,
    ) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let sim_clock = SimClock::epoch();
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-auto-locking-stub");
        let original_js_source = r"
        export default function test_auto_locking_stub(params) {
            return 'old';
        }";
        let stub_upgrade_js_source = r"
        export default function test_auto_locking_stub(params) {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            obelisk.stub(execId, { 'ok': 'stubbed-by-upgrade' });
            return js.joinNext();
        }";

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (_original_worker, original_component_id, _original_runnable) =
            compile_js_workflow_worker(
                original_js_source,
                &user_ffqn,
                db_pool.clone(),
                sim_clock.clone_box(),
                fn_registry.clone(),
                workflow_engine.clone(),
            );
        let (upgrade_worker, upgrade_component_id, _upgrade_runnable) = compile_js_workflow_worker(
            stub_upgrade_js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry,
            workflow_engine,
        );
        assert_ne!(
            original_component_id.component_digest,
            upgrade_component_id.component_digest
        );

        let (upgrade_exec, _upgrade_close_tx) =
            new_js_workflow_exec_task_with_locking_strategy_and_executor_id(
                upgrade_worker,
                sim_clock.clone_box(),
                db_pool.clone(),
                LockingStrategy::Auto,
                ExecutorId::from_parts(0, 9011),
            );

        let execution_id = ExecutionId::from_parts(0, 9011);
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: original_component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        assert_eq!(
            1,
            upgrade_exec
                .tick_test_await(sim_clock.now(), RunId::from_parts(0, 9011))
                .await
                .len()
        );

        let pending_state = db_connection
            .get_pending_state(&execution_id)
            .await
            .unwrap();
        assert_eq!(
            upgrade_component_id.component_digest,
            pending_state.component_digest
        );
        assert_matches!(pending_state.pending_state, PendingState::PendingAt(..));

        let log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(6, log.events.len());
        assert_eq!(
            1,
            log.responses.len(),
            "stub write should append a response"
        );
        assert_matches!(&log.events[0].event, ExecutionRequest::Created(_));
        assert_matches!(&log.events[1].event, ExecutionRequest::Locked(_));
        assert_matches!(
            &log.events[2].event,
            ExecutionRequest::ComponentUpgradeFinished {
                component_digest,
                outcome: ComponentUpgradeOutcome::Success {
                    reason: ComponentUpgradeReason::Auto,
                },
                ..
            } => {
                assert_eq!(&upgrade_component_id.component_digest, component_digest);
            }
        );
        assert_matches!(
            &log.events[3].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetCreate { .. }
            }
        );
        assert_matches!(
            &log.events[4].event,
            ExecutionRequest::HistoryEvent {
                event: HistoryEvent::JoinSetRequest {
                    request: JoinSetRequest::ChildExecutionRequest { .. },
                    ..
                }
            }
        );
        assert_matches!(
            &log.events[5].event,
            ExecutionRequest::Unlocked(unlocked) => {
                assert_eq!("auto-upgrade succeeded", unlocked.reason.as_ref());
            }
        );
        assert_matches!(
            &log.responses[0].event.event.event,
            JoinSetResponse::ChildExecutionFinished { result, .. } => {
                let ok = assert_matches!(result, SupportedFunctionReturnValue::Ok(Some(ok)) => ok);
                assert_eq!(WastVal::String("stubbed-by-upgrade".into()), ok.value);
            }
        );

        drop(db_connection);
        db_close.close().await;
    }

    /// Test: replay of a JS workflow that creates a join set and returns.
    /// Replays at three stages:
    /// 1. Just after creation (no events in DB) — preview returns `JoinSetCreate` + finished result.
    /// 2. After `JoinSetCreate` event is manually inserted but execution is not finished — preview returns finished result.
    /// 3. After the execution is fully done — replay returns finished result, no `next_events`.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_replay_create_join_set(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r#"
        export default function test_replay(params) {
            const js = obelisk.createJoinSet();
            return "done-" + js.id();
        }"#;

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "test-replay");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> =
            TestingFnRegistry::new_from_components(Vec::new());
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let (workflow_exec, _workflow_close_tx) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());

        let execution_id = ExecutionId::generate();
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();

        let params = Params::from_json_values_test(vec![json!(Vec::<String>::new())]);
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params,
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        // --- Stage 1: Replay on just-created execution (no events in DB) ---
        let (log_sender, _log_recv) = mpsc::channel(100);
        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            component_id.clone(),
            &runnable_component,
            workflow_engine.clone(),
            fn_registry.clone(),
            db_pool.clone(),
            Some(LogStrageConfig {
                min_level: concepts::storage::LogLevel::Debug,
                log_sender: log_sender.clone(),
            }),
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        info!("Stage 1 replay: {replay:?}");
        assert!(
            replay.get_return_value().is_some(),
            "workflow should complete during preview (non-blocking events only)"
        );
        let next_events = replay.history_events();
        assert!(
            !next_events.is_empty(),
            "preview should contain at least the JoinSetCreate event"
        );
        assert_matches!(&next_events[0], HistoryEvent::JoinSetCreate { .. });

        // --- Stage 2: Manually insert JoinSetCreate event, execution not finished ---
        // Extract the JoinSetCreate event from the replay preview and insert it.
        use concepts::storage::AppendRequest;
        let join_set_create_event = next_events[0].clone();
        db_connection
            .append_batch(
                sim_clock.now(),
                vec![AppendRequest {
                    created_at: sim_clock.now(),
                    event: ExecutionRequest::HistoryEvent {
                        event: join_set_create_event.clone(),
                    },
                }],
                execution_id.clone(),
                Version::new(1),
            )
            .await
            .unwrap();

        let replay2 = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay2 =
            assert_matches!(replay2.response, ReplayResponse::Advanceable(replay2) => replay2);
        info!("Stage 2 replay: {replay2:?}");
        assert!(
            replay2.get_return_value().is_some(),
            "workflow should complete even with partial event log (JoinSetCreate already present)"
        );
        // The JoinSetCreate is already in the log, so it should not appear as a next_event.
        assert!(
            !replay2
                .history_events()
                .iter()
                .any(|e| matches!(e, HistoryEvent::JoinSetCreate { .. })),
            "JoinSetCreate should not appear in next_events since it's already in the log"
        );

        // --- Stage 3: Execute the workflow fully, then replay ---
        // Tick the execution (which already has JoinSetCreate in the log) to completion.
        assert_eq!(
            1,
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await
                .len()
        );

        let res = db_connection
            .get_finished_result(&execution_id)
            .await
            .unwrap();
        let ok_val = assert_matches!(&res, SupportedFunctionReturnValue::Ok(Some(val)) => val);
        let result_str = assert_matches!(&ok_val.value, WastVal::String(s) => s);
        assert!(
            result_str.starts_with("done-"),
            "unexpected result: {result_str}"
        );

        let replay3 = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let result =
            assert_matches!(replay3.response, ReplayResponse::Finished { result } => result);
        info!("Stage 3 replay result: {result:?}");
        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_replay_call_stub(database: Database) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function call_stub() {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            obelisk.stub(execId, { 'ok': 'hello' });
            return js.joinNext();
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "call-stub");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let (workflow_exec, _workflow_close_tx) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());

        let execution_id = ExecutionId::from_parts(0, 0);
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();

        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        // replay on just-created execution
        let (log_sender, _log_recv) = mpsc::channel(100);
        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            component_id.clone(),
            &runnable_component,
            workflow_engine.clone(),
            fn_registry.clone(),
            db_pool.clone(),
            Some(LogStrageConfig {
                min_level: concepts::storage::LogLevel::Debug,
                log_sender: log_sender.clone(),
            }),
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        // With FlushedCache interruption, replay stops after the first cache flush.
        // The first flush covers JoinSetCreate and child execution submit.
        assert_eq!(2, replay.history_events().len());
        insta::with_settings!({
            prepend_module_to_snapshot => false},
            {
                assert_json_snapshot!(replay.history_events());
            }
        );

        // Tick - should end with JoinNext
        // Tick the execution (which already has JoinSetCreate in the log) to completion.
        assert_eq!(
            1,
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await
                .len()
        );
        // Replay should return the return value
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        let retval = replay
            .get_return_value()
            .expect("retval should be computed");
        let retval = assert_matches!(retval, SupportedFunctionReturnValue::Ok(Some(WastValWithType{ r#type: _, value })) => value);
        assert_eq!(WastVal::String("hello".into()), *retval);
        drop(db_connection);
        db_close.close().await;
    }

    /// A workflow that submits a stub whose response is never injected, then polls it forever with
    /// `joinNextTry()`. During replay the poll never blocks, so replay would collect captured writes
    /// indefinitely. `max_replay_captured_writes` bounds a single pass: replay returns the first N
    /// writes as an advanceable prefix (instead of looping forever or erroring), and advancing them
    /// then replaying again resumes from the persisted tip, stepping the workflow forward N at a time.
    #[tokio::test]
    async fn workflow_js_replay_join_next_try_loop_bounds_captured_writes() {
        use crate::activity::activity_worker::test::compile_activity_stub;

        const MAX: usize = 5;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;

        let js_source = r"
        export default function loop_forever() {
            const js = obelisk.createJoinSet();
            dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            for (;;) {
                const result = js.joinNextTry();
                if (result !== undefined) {
                    throw 'stub result was injected unexpectedly';
                }
            }
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "loop-forever");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let execution_id = ExecutionId::from_parts(0, 0);
        let created_at = sim_clock.now();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool,
            None,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            Some(MAX),
        );

        // Replay bounds the pass to MAX captured writes and returns them as an advanceable prefix
        // rather than looping forever.
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();
        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        assert_eq!(replay.captured_writes.len(), MAX);

        // Advancing the prefix persists it; a fresh replay resumes past the tip and yields the next
        // bounded batch, so the never-terminating workflow keeps making progress without erroring.
        replay_worker
            .advance(execution_id.clone(), replay, BacktraceCapture::Disabled)
            .await
            .unwrap();
        let replay2 = replay_worker
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
            .unwrap();
        let replay2 =
            assert_matches!(replay2.response, ReplayResponse::Advanceable(replay2) => replay2);
        assert_eq!(replay2.captured_writes.len(), MAX);

        drop(db_connection);
        db_close.close().await;
    }

    #[tokio::test]
    async fn workflow_js_real_run_event_limit_yields_and_unlocks() {
        use crate::activity::activity_worker::test::compile_activity_stub;

        const MAX: usize = 5;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let js_source = r"
        export default function loop_forever() {
            const js = obelisk.createJoinSet();
            dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            for (;;) {
                js.joinNextTry();
            }
        }";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "loop-forever");
        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (worker, component_id, _) =
            compile_js_workflow_worker_with_deployment_id_and_return_type(
                js_source,
                &user_ffqn,
                db_pool.clone(),
                &sim_clock,
                fn_registry,
                workflow_engine,
                DEPLOYMENT_ID_DUMMY,
                JoinNextBlockingStrategy::Await {
                    non_blocking_event_batching: 10,
                    subscription_interruption: None,
                },
                deadline_tracker_factory_test(&sim_clock),
                default_return_type(),
                MAX,
                usize::MAX,
            );
        let (workflow_exec, _close_tx) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());
        let execution_id = ExecutionId::from_parts(0, 42);
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        for expected_history_events in [MAX, MAX * 2] {
            assert_eq!(
                1,
                workflow_exec
                    .tick_test_await(sim_clock.now(), RunId::generate())
                    .await
                    .len()
            );
            let log = db_connection.get(&execution_id).await.unwrap();
            assert_eq!(expected_history_events, log.event_history().count());
            assert_matches!(
                &log.events.last().unwrap().event,
                ExecutionRequest::Unlocked(unlocked)
                    if unlocked.reason.as_ref() == "workflow event limit reached"
            );
            assert_matches!(log.pending_state, PendingState::PendingAt(..));
        }

        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn workflow_js_hot_run_refreshes_responses(database: Database) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        const RESPONSE_REFRESH_INTERVAL: usize = 4;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;
        let js_source = r"
        export default function poll_until_ready() {
            const js = obelisk.createJoinSet();
            dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            for (;;) {
                if (js.joinNextTry() !== undefined) {
                    return 'refreshed';
                }
            }
        }";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "poll-until-ready");
        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (worker, component_id, _) =
            compile_js_workflow_worker_with_deployment_id_and_return_type(
                js_source,
                &user_ffqn,
                db_pool.clone(),
                &sim_clock,
                fn_registry,
                workflow_engine,
                DEPLOYMENT_ID_DUMMY,
                JoinNextBlockingStrategy::Await {
                    non_blocking_event_batching: 100,
                    subscription_interruption: None,
                },
                deadline_tracker_factory_test(&sim_clock),
                default_return_type(),
                usize::MAX, // max_events_per_run
                RESPONSE_REFRESH_INTERVAL,
            );
        let (workflow_exec, _close_tx) =
            new_js_workflow_exec_task(worker, sim_clock.clone_box(), db_pool.clone());
        let execution_id = ExecutionId::from_parts(0, 43);
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let progress = workflow_exec
            .tick_test(sim_clock.now(), RunId::generate())
            .await;
        let stub_execution_id = loop {
            let log = db_connection.get(&execution_id).await.unwrap();
            if let Some(child_execution_id) = log.events.iter().find_map(|event| {
                if let ExecutionRequest::HistoryEvent {
                    event:
                        HistoryEvent::JoinSetRequest {
                            request:
                                JoinSetRequest::ChildExecutionRequest {
                                    child_execution_id, ..
                                },
                            ..
                        },
                } = &event.event
                {
                    Some(child_execution_id.clone())
                } else {
                    None
                }
            }) {
                break child_execution_id;
            }
            tokio::task::yield_now().await;
        };
        write_stub_response(
            db_connection.as_ref(),
            sim_clock.now(),
            stub_execution_id,
            SupportedFunctionReturnValue::Ok(None),
        )
        .await;

        progress.wait_for_tasks().await;
        let log = db_connection.get(&execution_id).await.unwrap();
        assert!(
            log.pending_state.is_finished(),
            "state: {:?}",
            log.pending_state
        );
        assert!(
            log.events
                .iter()
                .all(|event| !matches!(event.event, ExecutionRequest::Unlocked(_))),
            "the workflow should finish within one run: {:?}",
            log.events
        );

        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[case::full(None, "full", 0)]
    #[case::trimmed_to_1(Some(1), "trimmed_to_1", 1)]
    #[tokio::test]
    async fn workflow_js_advance_call_stub(
        database: Database,
        #[case] trim_to: Option<usize>,
        #[case] snapshot_suffix: &str,
        #[case] execution_idx: u16,
    ) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function call_stub() {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            obelisk.stub(execId, { 'ok': 'hello' });
            return js.joinNext();
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "call-stub");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let db_connection = db_pool.connection_test().await.unwrap();

        let (log_sender, _log_recv) = mpsc::channel(100);
        let logs_storage_config = Some(LogStrageConfig {
            min_level: concepts::storage::LogLevel::Debug,
            log_sender: log_sender.clone(),
        });

        let deployment_id = DeploymentId::from_parts(0, 0);
        let create_paused_execution = |execution_id: ExecutionId| CreateRequest {
            created_at: sim_clock.now(),
            execution_id,
            ffqn: user_ffqn.clone(),
            params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
            parent: None,
            metadata: ExecutionMetadata::empty(),
            scheduled_at: sim_clock.now(),
            component_id: component_id.clone(),
            deployment_id: DEPLOYMENT_ID_DUMMY,
            scheduled_by: None,
            paused: true,
            max_persisted_value_size_bytes: u64::MAX,
        };

        let execution_id = ExecutionId::from_parts(0, execution_idx.into());
        db_connection
            .create(create_paused_execution(execution_id.clone()))
            .await
            .unwrap();
        let replay_worker = Arc::new(build_js_replay_worker(
            deployment_id,
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            logs_storage_config,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        ));
        let result = workflow_js_step_execution_until_finished(
            &*db_connection,
            WorkflowJsAdvanceHarness {
                db_pool,
                execution_id,
                sim_clock,
                idle_action: None,
                replay_worker,
            },
            snapshot_suffix,
            16,
            trim_to,
        )
        .await;

        assert_matches!(
            result,
            SupportedFunctionReturnValue::Ok(Some(WastValWithType { value: WastVal::String(s), .. }))
                if s == "hello"
        );

        drop(db_connection);
        db_close.close().await;
    }

    /// The stub call site backtrace must be keyed to the parent's future `HistoryEvent::Stub`
    /// version, not the stub child's `1..2` domain, so `persist_execution_backtraces` skips it while
    /// the event is unpersisted instead of storing it against the parent.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn capture_backtraces_keys_stub_to_future_history_event(database: Database) {
        use crate::activity::activity_worker::test::compile_activity_stub;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function call_stub() {
            const js = obelisk.createJoinSet();
            const execId = dynamic.submit(js, 'testing:stub-activity/activity.foo', ['test-input']);
            obelisk.stub(execId, { 'ok': 'hello' });
            return js.joinNext();
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "call-stub");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::from_parts(0, 0);
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let (log_sender, _log_recv) = mpsc::channel(100);
        let replay_worker = build_js_replay_worker(
            DeploymentId::from_parts(0, 0),
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            Some(LogStrageConfig {
                min_level: concepts::storage::LogLevel::Debug,
                log_sender,
            }),
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );

        // The paused workflow has not executed, so every backtrace the replay captures belongs to a
        // future log entry (at or after `next_version`), including the stub's display backtrace.
        let next_version = db_connection.get(&execution_id).await.unwrap().next_version;
        let captured = replay_worker
            .capture_backtraces(execution_id.clone())
            .await
            .unwrap();
        assert!(!captured.is_empty(), "replay must capture backtraces");
        assert!(
            captured
                .iter()
                .all(|bt| bt.version_min_including >= next_version),
            "paused workflow: every captured backtrace targets a future log entry",
        );

        // Persisting must trim those future backtraces. The stub used to key its backtrace to the
        // child's `1..2` range, which persist would treat as already-written and store against the
        // parent; the fix keys it to the future `HistoryEvent::Stub`, so nothing is persisted here.
        let persisted = replay_worker
            .persist_backtraces(execution_id.clone())
            .await
            .unwrap();
        assert_eq!(
            persisted, 0,
            "future backtraces must be trimmed, not persisted"
        );

        drop(db_connection);
        db_close.close().await;
    }

    /// A captured frame must name the JS file, function and line of the call site: the debugger
    /// resolves the source by the frame's `file` and highlights its `line`.
    #[expand_enum_database]
    #[rstest]
    #[tokio::test]
    async fn capture_backtraces_reports_js_call_site(database: Database) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = "
export default function outer() {
    return inner();
}
function inner() {
    obelisk.createJoinSet();
    return 'done';
}";
        // `version_obelisk_test_imports` prepends the import line, so derive the expected
        // line numbers from the source the runtime actually sees.
        let versioned_source = version_obelisk_test_imports(js_source);
        let line_of = |needle: &str| {
            u32::try_from(
                versioned_source
                    .lines()
                    .position(|line| line.contains(needle))
                    .expect("marker must be present")
                    + 1,
            )
            .unwrap()
        };
        let expected_inner_line = line_of("obelisk.createJoinSet()");
        let expected_outer_line = line_of("return inner()");

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "outer");
        let sim_clock = SimClock::epoch();
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::from_parts(0, 0);
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let replay_worker = build_js_replay_worker_with_signature(
            DeploymentId::from_parts(0, 0),
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            None, // logs_storage_config
            sim_clock.clone_box(),
            versioned_source.clone(),
            &user_ffqn,
            &single_list_of_strings_params(),
            default_return_type(),
            None, // max_replay_captured_writes
        );

        let captured = replay_worker
            .capture_backtraces(execution_id)
            .await
            .unwrap();
        let frames = &captured
            .first()
            .expect("the join set creation must be captured")
            .wasm_backtrace
            .frames;
        let located: Vec<_> = frames
            .iter()
            .map(|frame| {
                let symbol = frame.symbols.first().expect("frame must carry a symbol");
                (
                    frame.func_name.as_str(),
                    symbol.file.as_deref(),
                    symbol.line,
                )
            })
            .collect();
        assert_eq!(
            located,
            vec![
                ("inner", Some("index.js"), Some(expected_inner_line)),
                ("outer", Some("index.js"), Some(expected_outer_line)),
            ],
        );

        drop(db_connection);
        db_close.close().await;
    }

    #[expand_enum_database]
    #[rstest]
    #[case::full(None, "submit_cancel_full", 10)]
    #[case::trimmed_to_1(Some(1), "submit_cancel_trimmed_to_1", 11)]
    #[tokio::test]
    async fn workflow_js_advance_submit_without_await_cancels_child_activity(
        database: Database,
        #[case] trim_to: Option<usize>,
        #[case] test_name: &str,
        #[case] execution_idx: u16,
    ) {
        use concepts::ExecutionFailureKind;

        test_utils::set_up();
        let (_guard, db_pool, db_close) = database.set_up().await;

        let js_source = r"
        export default function submit_and_return() {
            const js = obelisk.createJoinSet();
            dynamic.submit(js, 'testing:fibo/fibo.fibo', [10]);
            return 'done';
        }";

        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "submit-and-return");
        let sim_clock = SimClock::epoch();

        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity(test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();

        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let db_connection = db_pool.connection_test().await.unwrap();

        let deployment_id = DeploymentId::from_parts(0, 0);
        let execution_id = ExecutionId::from_parts(0, execution_idx.into());
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let replay_worker = Arc::new(build_js_replay_worker(
            deployment_id,
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            None,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        ));
        let result = workflow_js_step_execution_until_finished(
            &*db_connection,
            WorkflowJsAdvanceHarness {
                db_pool: db_pool.clone(),
                execution_id: execution_id.clone(),
                sim_clock,
                idle_action: None,
                replay_worker,
            },
            test_name,
            16,
            trim_to,
        )
        .await;

        assert_matches!(
            result,
            SupportedFunctionReturnValue::Ok(Some(WastValWithType { value: WastVal::String(s), .. }))
                if s == "done"
        );

        let log = db_connection.get(&execution_id).await.unwrap();
        assert_eq!(1, log.responses.len(), "join set should be auto-closed");
        let result = assert_matches!(
            &log.responses[0].event.event.event,
            JoinSetResponse::ChildExecutionFinished { result, .. } => result
        );
        let err =
            assert_matches!(result, SupportedFunctionReturnValue::ExecutionFailure(err) => err);
        assert_matches!(err.kind, ExecutionFailureKind::Cancelled);

        drop(db_connection);
        db_close.close().await;
    }

    #[tokio::test]
    async fn advance_forwards_captured_application_logs() {
        test_utils::set_up();

        let js_source = r"
        export default function () {
            console.info('before sleep');
            obelisk.sleep({ milliseconds: 10 });
            return 'done';
        }";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "log-then-sleep");
        let sim_clock = SimClock::epoch();
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let (log_sender, mut log_recv) = mpsc::channel(16);
        let logs_storage_config = Some(LogStrageConfig {
            min_level: LogLevel::Debug,
            log_sender,
        });

        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool,
            logs_storage_config,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();
        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        assert_matches!(
            log_recv.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        );

        replay_worker
            .advance(execution_id, replay, BacktraceCapture::Disabled)
            .await
            .unwrap();

        assert_matches!(
            log_recv.try_recv(),
            Ok(LogInfoAppendRow {
                log_entry: LogEntry::Log {
                    level: LogLevel::Info,
                    message,
                    ..
                },
                ..
            }) if message == "before sleep"
        );
        assert_matches!(
            log_recv.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty
                | tokio::sync::mpsc::error::TryRecvError::Disconnected)
        );
    }

    #[tokio::test]
    async fn advance_trimmed_writes_forward_only_prefix_logs() {
        test_utils::set_up();

        let js_source = r"
        export default function () {
            console.info('before create');
            const js = obelisk.createJoinSet();
            console.info('before delay');
            js.submitDelay({ milliseconds: 10 });
            console.info('before join');
            js.joinNext();
            return 'done';
        }";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "trimmed-log-prefix");
        let sim_clock = SimClock::epoch();
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );

        let execution_id = ExecutionId::generate();
        let db_connection = db_pool.connection_test().await.unwrap();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let (log_sender, mut log_recv) = mpsc::channel(16);
        let logs_storage_config = Some(LogStrageConfig {
            min_level: LogLevel::Debug,
            log_sender,
        });

        let replay_worker = build_js_replay_worker(
            DeploymentId::generate(),
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool,
            logs_storage_config,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let mut forwarded = Vec::new();
        for expected_len in [3_usize, 2, 1] {
            let replay = replay_worker
                .replay(execution_id.clone(), BacktraceCapture::Disabled)
                .await
                .unwrap();
            let replay =
                assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
            assert_eq!(replay.captured_writes.len(), expected_len);

            replay_worker
                .advance(
                    execution_id.clone(),
                    replay.truncate_to(1),
                    BacktraceCapture::Disabled,
                )
                .await
                .unwrap();

            forwarded.extend(drain_forwarded_log_messages(&mut log_recv));
        }

        assert_eq!(
            forwarded,
            vec!["before create", "before delay", "before join"]
        );
        let replay = replay_worker
            .replay(execution_id, BacktraceCapture::Disabled)
            .await
            .unwrap();
        assert_matches!(replay.response, ReplayResponse::Blocked);
    }

    struct WorkflowJsAdvanceHarness {
        db_pool: Arc<dyn DbPool>,
        execution_id: ExecutionId,
        sim_clock: SimClock,
        idle_action: Option<WorkflowJsAdvanceIdleAction>,
        replay_worker: Arc<WorkflowJsWorker>,
    }

    #[allow(dead_code)]
    #[derive(Clone, Copy)]
    enum WorkflowJsAdvanceIdleAction {
        TickFiboActivity,
    }

    async fn workflow_js_step_execution_until_finished(
        db_connection: &dyn DbConnectionTest,
        harness: WorkflowJsAdvanceHarness,
        test_name: &str,
        max_steps: usize,
        trim_to: Option<usize>,
    ) -> SupportedFunctionReturnValue {
        let mut steps = 0;
        let mut saw_trimmed_preview = false;
        let cancel_registry = CancelRegistry::new();
        loop {
            harness
                .sim_clock
                .move_time_forward(Duration::from_millis(100));
            cancellation_driver::tick_test(
                db_connection,
                &cancel_registry,
                harness.sim_clock.now(),
            )
            .await;
            let replay = harness
                .replay_worker
                .replay(harness.execution_id.clone(), BacktraceCapture::Disabled)
                .await
                .unwrap();
            let replay = match replay.response {
                ReplayResponse::Advanceable(replay) => replay,
                ReplayResponse::Finished {
                    result: finished_result,
                } => {
                    assert!(
                        steps > 0,
                        "step-through harness must execute at least one replay+advance round",
                    );
                    if trim_to.is_some() {
                        assert!(
                            saw_trimmed_preview,
                            "test must exercise trimmed replay writes"
                        );
                    }
                    return finished_result;
                }
                ReplayResponse::Blocked => match harness.idle_action {
                    Some(WorkflowJsAdvanceIdleAction::TickFiboActivity) => {
                        let (activity_exec, _activity_close_tx) = new_activity_fibo(
                            harness.db_pool.clone(),
                            harness.sim_clock.clone_box(),
                            TokioSleep,
                            LockingStrategy::ByComponentDigest,
                        )
                        .await;
                        activity_exec
                            .tick_test_await(harness.sim_clock.now(), RunId::generate())
                            .await;
                        continue;
                    }
                    None => panic!(
                        "replay must be advanceable or finished while stepping paused JS workflow"
                    ),
                },
            };

            steps += 1;
            insta::with_settings!({
                snapshot_suffix => format!("{test_name}_replay_{steps}"),
                prepend_module_to_snapshot => false},
                {
                    assert_json_snapshot!(
                        redact_component_digest(serde_json::to_value(&replay).unwrap())
                    );
                }
            );

            let requested = match trim_to {
                Some(trim_to) => replay.truncate_to(trim_to),
                None => replay.clone(),
            };
            saw_trimmed_preview |= requested.captured_writes.len() < replay.captured_writes.len();
            harness
                .sim_clock
                .move_time_forward(Duration::from_millis(100));

            let advance = harness
                .replay_worker
                .advance(
                    harness.execution_id.clone(),
                    requested.clone(),
                    BacktraceCapture::Disabled,
                )
                .await
                .unwrap();
            assert_eq!(advance.finished, requested.get_return_value().cloned());

            insta::with_settings!({
                snapshot_suffix => format!("{test_name}_advance_{steps}"),
                prepend_module_to_snapshot => false},
                {
                    assert_json_snapshot!(
                        json!({
                            "finished": advance.finished.is_some(),
                            "requested_captured_writes_len": requested.captured_writes.len(),
                            "replayed_captured_writes_len": replay.captured_writes.len(),
                        })
                    );
                }
            );

            let log = db_connection.get(&harness.execution_id).await.unwrap();
            insta::with_settings!({
                snapshot_suffix => format!("{test_name}_log_{steps}"),
                prepend_module_to_snapshot => false},
                {
                    assert_json_snapshot!(ExecutionLogSanitized::from(log));
                }
            );

            if let Ok(finished_result) = db_connection
                .get_finished_result(&harness.execution_id)
                .await
            {
                assert!(
                    steps > 0,
                    "step-through harness must execute at least one replay+advance round",
                );
                if trim_to.is_some() {
                    assert!(
                        saw_trimmed_preview,
                        "test must exercise trimmed replay writes",
                    );
                }
                return finished_result;
            }

            assert!(
                steps < max_steps,
                "execution did not finish after {steps} replay+advance steps",
            );
        }
    }

    #[tokio::test]
    async fn advance_paused_js_workflow_can_pause_new_child_execution() {
        test_utils::set_up();

        let js_source = "
            export default function (_params) {
                const js = obelisk.createJoinSet();
                dynamic.submit(js, 'testing:fibo/fibo.fibo', [10]);
                js.joinNext();
                return 'done';
            }
        ";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "pause-child");
        let sim_clock = SimClock::epoch();
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity(test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY)
                .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );
        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::from_parts(0, 9002);
        let created_at = sim_clock.now();

        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let deployment_id = DeploymentId::from_parts(0, 0);
        sim_clock.move_time_forward(Duration::from_millis(100));
        let replay_worker = build_js_replay_worker(
            deployment_id,
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            None,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        let mut requested = replay.clone();
        let replayed_child_created_at = requested
            .captured_writes
            .iter()
            .find_map(|write| match write {
                CapturedDbWrite::AppendBatchCreateNewExecution { child_req, .. } => {
                    child_req.first().map(|child| child.created_at)
                }
                _ => None,
            })
            .expect("replay should create a child execution");
        assert_eq!(replayed_child_created_at, sim_clock.now());
        let child_execution_id = requested
            .captured_writes
            .iter_mut()
            .find_map(|write| match write {
                CapturedDbWrite::AppendBatchCreateNewExecution {
                    current_time,
                    batch,
                    child_req,
                    ..
                } => {
                    *current_time = Timestamp::UNIX_EPOCH; // modifying time in the advance request should have no effect.
                    for req in batch.iter_mut() {
                        req.created_at = Timestamp::UNIX_EPOCH;
                    }
                    for child in child_req.iter_mut() {
                        child.paused = true;
                        child.created_at = Timestamp::UNIX_EPOCH;
                        child.scheduled_at = Timestamp::UNIX_EPOCH;
                    }
                    child_req.first().map(|child| child.execution_id.clone())
                }
                _ => None,
            })
            .expect("replay should create a child execution");
        sim_clock.move_time_forward(Duration::from_millis(100));

        let advance = replay_worker
            .advance(execution_id, requested, BacktraceCapture::Disabled)
            .await
            .unwrap();

        assert_eq!(advance.finished, None);
        assert_matches!(
            db_connection
                .get_pending_state(&child_execution_id)
                .await
                .unwrap()
                .pending_state,
            PendingState::Paused(_)
        );
        let create_event = db_connection
            .get_execution_event(&child_execution_id, &Version::new(0))
            .await
            .unwrap();
        // Check that the current system time is used.
        assert_eq!(create_event.created_at, sim_clock.now());
        let ExecutionRequest::Created(Created { scheduled_at, .. }) = create_event.event else {
            panic!("child execution log must start with Created");
        };
        assert_eq!(scheduled_at, sim_clock.now());
    }

    #[tokio::test]
    async fn advance_paused_js_workflow_uses_server_time_for_relative_schedule() {
        test_utils::set_up();

        let js_source = r"
            export default function (_params) {
                const execId = obelisk.executionIdGenerate();
                obelisk.schedule(
                    execId,
                    'testing:stub-activity/activity.foo',
                    ['scheduled-param'],
                    { minutes: 5 },
                );
                return execId;
            }
        ";
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "schedule-relative");
        let sim_clock = SimClock::epoch();
        let (_guard, db_pool, _db_close) = db_tests::Database::Sqlite.set_up().await;
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            crate::activity::activity_worker::test::compile_activity_stub(
                test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY,
            )
            .await,
        ]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (_worker, component_id, runnable_component) = compile_js_workflow_worker(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            sim_clock.clone_box(),
            fn_registry.clone(),
            workflow_engine.clone(),
        );
        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::from_parts(0, 9003);
        let created_at = sim_clock.now();

        db_connection
            .create(CreateRequest {
                created_at,
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: created_at,
                component_id: component_id.clone(),
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: true,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let deployment_id = DeploymentId::from_parts(0, 0);
        sim_clock.move_time_forward(Duration::from_millis(100));
        let replay_worker = build_js_replay_worker(
            deployment_id,
            component_id,
            &runnable_component,
            workflow_engine,
            fn_registry,
            db_pool.clone(),
            None,
            sim_clock.clone_box(),
            version_obelisk_test_imports(js_source),
            default_return_type(),
            None, // max_replay_captured_writes
        );
        let replay = replay_worker
            .replay(execution_id.clone(), BacktraceCapture::Disabled)
            .await
            .unwrap();

        let replay =
            assert_matches!(replay.response, ReplayResponse::Advanceable(replay) => replay);
        let mut requested = replay.clone();
        let replayed_child_scheduled_at = requested
            .captured_writes
            .iter()
            .find_map(|write| match write {
                CapturedDbWrite::AppendBatchCreateNewExecution { child_req, .. } => {
                    child_req.first().map(|child| child.scheduled_at)
                }
                _ => None,
            })
            .expect("replay should create a scheduled execution");
        assert_eq!(
            replayed_child_scheduled_at,
            sim_clock.now() + jiff::SignedDuration::from_mins(5)
        );
        let scheduled_execution_id = requested
            .captured_writes
            .iter_mut()
            .find_map(|write| match write {
                CapturedDbWrite::AppendBatchCreateNewExecution {
                    current_time,
                    batch,
                    child_req,
                    ..
                } => {
                    *current_time = Timestamp::UNIX_EPOCH; // modifying time in the advance request should have no effect.
                    for req in batch.iter_mut() {
                        req.created_at = Timestamp::UNIX_EPOCH;
                    }
                    for child in child_req.iter_mut() {
                        child.created_at = Timestamp::UNIX_EPOCH;
                        child.scheduled_at = Timestamp::UNIX_EPOCH;
                    }
                    child_req.first().map(|child| child.execution_id.clone())
                }
                _ => None,
            })
            .expect("replay should create a scheduled execution");
        sim_clock.move_time_forward(Duration::from_millis(100));

        let advance = replay_worker
            .advance(execution_id, requested, BacktraceCapture::Disabled)
            .await
            .unwrap();

        advance
            .finished
            .expect("main execution should have finished");
        let expected_scheduled_at = sim_clock.now() + jiff::SignedDuration::from_mins(5);
        assert_matches!(
            db_connection
                .get_pending_state(&scheduled_execution_id)
                .await
                .unwrap()
                .pending_state,
            PendingState::PendingAt(PendingStatePendingAt { scheduled_at, .. }) if scheduled_at == expected_scheduled_at
        );
        let create_event = db_connection
            .get_execution_event(&scheduled_execution_id, &Version::new(0))
            .await
            .unwrap();
        assert_eq!(create_event.created_at, sim_clock.now());
        let ExecutionRequest::Created(Created { scheduled_at, .. }) = create_event.event else {
            panic!("scheduled execution log must start with Created");
        };
        assert_eq!(scheduled_at, expected_scheduled_at);
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn workflow_js_agent_loop_direct_call_hang(
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
    ) {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let sim_clock = SimClock::epoch();

        let clock_fn: Box<dyn ClockFn> = sim_clock.clone_box();
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "session");

        // Minimal skeleton of the agent-template hang, fully self-driving: the per-turn user
        // prompt offer is fulfilled by the workflow itself (`obelisk.stub` before
        // `users.joinNext()`), so no driver has to inject stub responses. Each `Date.now()` is
        // a `host('now')` = already-due `sleep_named(Now)` cached under `Await`. The direct
        // `fibo(1)` then persists the child: it first flushes the cached `Date.now()` delay
        // responses, then creates the child - the point where the V8 host-op `block_on` misses
        // the sqlite-writer wakeup and hangs.
        let js_source = r"
        import { fibo } from 'testing:fibo/fibo';
        export default function session(_params) {
            const events = obelisk.createJoinSet({ name: 'session-events' });
            let turn = 0;
            let users = obelisk.createJoinSet({ name: 'user-' + turn });
            let offer = dynamic.submit(users, 'testing:stub-activity/activity.foo', ['offer']);
            while (turn < 4) {
                obelisk.stub(offer, { ok: 'prompt ' + turn }); // self-fulfilled user prompt
                users.joinNext();
                const ev = dynamic.submit(events, 'testing:stub-activity/activity.foo', ['evt']);
                obelisk.stub(ev, { ok: 'evt' }); // self-fulfilled: flushes the cache
                events.joinNext();
                Date.now();       // one already-due cached sleep (the minimum that hangs)
                fibo(1);          // direct tool call: flush the cached sleep + create child
                users.close();
                turn += 1;
                users = obelisk.createJoinSet({ name: 'user-' + turn });
                offer = dynamic.submit(users, 'testing:stub-activity/activity.foo', ['offer']);
            }
            return 'done';
        }";

        use crate::activity::activity_worker::test::compile_activity_stub;
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![
            compile_activity_stub(test_programs_stub_activity_builder::TEST_PROGRAMS_STUB_ACTIVITY)
                .await,
            compile_activity(test_programs_fibo_activity_builder::TEST_PROGRAMS_FIBO_ACTIVITY)
                .await,
        ]);

        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let (worker, component_id, _) = compile_js_workflow_worker_with_deployment_id_and_signature(
            js_source,
            &user_ffqn,
            db_pool.clone(),
            clock_fn.as_ref(),
            fn_registry,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
            workflow_engine,
            DEPLOYMENT_ID_DUMMY,
            // Idle waits persist and resume between turns, matching the app (a fresh run
            // replays, then makes the direct call).
            JoinNextBlockingStrategy::Await {
                non_blocking_event_batching: 0,
                subscription_interruption: None,
            },
            Arc::new(DeadlineTrackerFactory::new(clock_fn.clone_box())),
            &single_list_of_strings_params(),
            default_return_type(),
            usize::MAX, // max_events_per_run
            usize::MAX, // response_refresh_interval
            None,
        );

        let (workflow_exec, _wf_close) = ExecTask::new_all_ffqns_test(
            Arc::new(worker),
            ExecConfig {
                batch_size: 1,
                lock_expiry: Duration::from_secs(10),
                tick_sleep: Duration::from_millis(1),
                component_id: component_id.clone(),
                task_limiter_cell: None,
                executor_id: ExecutorId::from_parts(0, 0),
                retry_config: ComponentRetryConfig::WORKFLOW,
                locking_strategy: LockingStrategy::ByComponentDigest,
            },
            clock_fn.clone_box(),
            db_pool.clone(),
        );
        let (activity_exec, _act_close) = new_activity_fibo(
            db_pool.clone(),
            clock_fn.clone_box(),
            TokioSleep,
            LockingStrategy::ByComponentDigest,
        )
        .await;

        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::from_parts(0, 0);
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn.clone(),
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        // The workflow drives itself; the two executors only have to keep ticking (mirroring
        // the running server) until it finishes.
        let now = sim_clock.now();
        let drive_workflow = async {
            loop {
                workflow_exec
                    .tick_test_await(now, RunId::from_parts(0, 0))
                    .await;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let drive_activity = async {
            loop {
                activity_exec
                    .tick_test_await(now, RunId::from_parts(0, 0))
                    .await;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let wait_finished = async {
            loop {
                let state = db_connection
                    .get_pending_state(&execution_id)
                    .await
                    .unwrap()
                    .pending_state;
                if let PendingState::Finished(finished) = state {
                    break finished;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let finished = tokio::select! {
            finished = wait_finished => finished,
            () = drive_workflow => unreachable!("executor loops never return"),
            () = drive_activity => unreachable!("executor loops never return"),
        };
        assert_matches!(
            finished.result_kind,
            PendingStateFinishedResultKind::Ok,
            "workflow must finish ok"
        );
        db_close.close().await;
    }

    /// `WorkflowEventLimitReached` must not be catchable by the guest.
    #[rstest]
    #[tokio::test]
    async fn workflow_js_event_limit_interrupt_must_not_be_catchable(
        #[values(WorkflowJsRuntime::BoaWasm, WorkflowJsRuntime::V8)] runtime: WorkflowJsRuntime,
    ) {
        test_utils::set_up();
        let js_source = r"
        export default function session(_params) {
            let caught = false;
            try {
                obelisk.createJoinSet({ name: 'first' }); // the 1-event limit is hit here
            } catch (e) {
                caught = true;
            }
            if (caught) {
                obelisk.createJoinSet({ name: 'caught' }); // persisted only when the interrupt was swallowed
            }
            obelisk.createJoinSet({ name: 'second' });
            return 'done';
        }";
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let sim_clock = SimClock::epoch();
        let clock_fn: Box<dyn ClockFn> = sim_clock.clone_box();
        let user_ffqn = FunctionFqn::new_static("test:pkg/ifc", "session");
        let fn_registry: Arc<dyn FunctionRegistry> = TestingFnRegistry::new_from_components(vec![]);
        let workflow_engine =
            Engines::get_workflow_engine_test(EngineConfig::on_demand_testing()).unwrap();
        let js_source_versioned = version_obelisk_test_imports(js_source);
        let params = single_list_of_strings_params();
        let return_type = default_return_type();
        let component_id = concepts::ComponentId::new(
            ComponentType::Workflow,
            StrVariant::Static("test_js_workflow"),
            workflow_js_component_digest(&js_source_versioned, &user_ffqn, &params, &return_type),
        )
        .unwrap();
        let runnable_component = RunnableComponent::new(
            workflow_js_runtime_builder::WORKFLOW_JS_RUNTIME,
            &workflow_engine,
            component_id.component_type,
        )
        .unwrap();
        let config = WorkflowConfig {
            memory: None,
            component_id: component_id.clone(),
            stub_wasi: false,
            fuel: None,
            mode: WorkflowConfigMode::Real {
                join_next_blocking_strategy: JoinNextBlockingStrategy::Interrupt,
                lock_extension: None,
                max_events_per_run: 1,
                response_refresh_interval: usize::MAX,
            },
        };
        let compiled = WorkflowWorkerCompiled::new_with_config(
            runnable_component,
            config,
            workflow_engine,
            clock_fn.clone_box(),
        )
        .unwrap();
        let worker = WorkflowJsWorkerCompiled::new(
            compiled,
            js_source_versioned,
            "index.js".to_string(),
            &user_ffqn,
            &params,
            return_type,
        )
        .unwrap()
        .link_with_runtime_and_pool(
            fn_registry,
            match runtime {
                WorkflowJsRuntime::BoaWasm => WorkflowJsRuntimeExt::BoaWasm,
                WorkflowJsRuntime::V8 => WorkflowJsRuntimeExt::V8(V8Executor::default()),
            },
        )
        .unwrap()
        .into_worker(
            DEPLOYMENT_ID_DUMMY,
            db_pool.clone(),
            Arc::new(DeadlineTrackerFactory::new(clock_fn.clone_box())),
            CancelRegistry::new(),
            None,
        );
        let (workflow_exec, _wf_close) =
            new_js_workflow_exec_task(worker, clock_fn.clone_box(), db_pool.clone());

        let db_connection = db_pool.connection_test().await.unwrap();
        let execution_id = ExecutionId::generate();
        db_connection
            .create(CreateRequest {
                created_at: sim_clock.now(),
                execution_id: execution_id.clone(),
                ffqn: user_ffqn,
                params: Params::from_json_values_test(vec![json!(Vec::<String>::new())]),
                parent: None,
                metadata: ExecutionMetadata::empty(),
                scheduled_at: sim_clock.now(),
                component_id,
                deployment_id: DEPLOYMENT_ID_DUMMY,
                scheduled_by: None,
                paused: false,
                max_persisted_value_size_bytes: u64::MAX,
            })
            .await
            .unwrap();

        let finished = loop {
            workflow_exec
                .tick_test_await(sim_clock.now(), RunId::generate())
                .await;
            if let PendingState::Finished(finished) = db_connection
                .get_pending_state(&execution_id)
                .await
                .unwrap()
                .pending_state
            {
                break finished;
            }
        };
        assert_matches!(
            finished.result_kind,
            PendingStateFinishedResultKind::Ok,
            "workflow must finish ok"
        );
        db_close.close().await;
    }

    /// A host op panic must trap the guest like a wasmtime trap: the guest must not be able
    /// to catch it and issue further host calls that get persisted.
    #[tokio::test]
    async fn workflow_js_v8_host_op_panic_must_not_be_catchable() {
        test_utils::set_up();
        let (_guard, db_pool, db_close) = Database::Sqlite.set_up().await;
        let js_source = r"
        export default function session(_params) {
            try {
                Deno.core.ops.op_obelisk_host({ op: 'testPanic' });
            } catch (e) {
                obelisk.createJoinSet({ name: 'caught' }); // must never be persisted
            }
            return 'done';
        }";
        let harness =
            JsWorkflowTestHarness::with_no_activities(db_pool, js_source, "session").await;
        harness.tick().await;

        let log = harness
            .db_connection
            .get(&harness.execution_id)
            .await
            .unwrap();
        assert!(
            !log.events.iter().any(|event| matches!(
                &event.event,
                ExecutionRequest::HistoryEvent {
                    event: HistoryEvent::JoinSetCreate { .. }
                }
            )),
            "the guest caught the host panic and persisted an event"
        );
        assert_matches!(
            log.pending_state,
            PendingState::Finished(PendingStateFinished {
                result_kind: PendingStateFinishedResultKind::Err(_),
                ..
            })
        );
        drop(harness);
        db_close.close().await;
    }
}

use super::output::{print_json, print_ndjson};
use crate::args;
use crate::args::CancelCommand;
use crate::args::FunctionFqnOrShort;
use crate::args::params::parse_params;
use crate::client::{ClientStartup, send_empty, send_json};
use crate::server::web_api_server::format_execution_status_text;
use anyhow::Context as _;
use anyhow::bail;
use base64::Engine as _;
use concepts::ComponentType;
use concepts::ExecutionId;
use concepts::prefixed_ulid::ExecutionIdDerived;
use http::header::ACCEPT;
use rest_types::backtrace::BacktraceInfoSer;
use rest_types::components::ComponentConfig;
use rest_types::executions::{
    ExecutionEventsResponse, ExecutionResponsesResponse, ExecutionSubmitPayload,
    ExecutionUpgradePayload, ExecutionWithStateSer,
};
use rest_types::logs::{LogEntryRowSer, LogEntrySer};
use rest_types::replay::{
    AdvanceRequestSer, CapturedWriteSer, PersistBacktracesResponseSer, ReplayOutcomeSer,
    ReplayResponseSer,
};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::time::Duration;
use tracing::instrument;

impl args::Execution {
    pub(crate) async fn run(self, client_startup: ClientStartup) -> Result<(), anyhow::Error> {
        let api_url = client_startup.api_url();
        match self {
            args::Execution::List {
                ffqn_prefix: ffqn,
                execution_id_prefix,
                show_derived,
                hide_finished,
                exclude_component_type,
                outdated,
                upgrade_failed,
                limit,
                json,
            } => {
                execution_list(
                    &client_startup,
                    api_url,
                    ExecutionListQuery {
                        ffqn,
                        execution_id_prefix,
                        show_derived,
                        hide_finished,
                        exclude_component_type,
                        outdated,
                        upgrade_failed,
                        limit,
                    },
                    json,
                )
                .await
            }
            args::Execution::Logs {
                execution_id,
                show_derived,
                level,
                stream_type,
                show_run_id,
                after,
                follow,
                limit,
                json,
            } => {
                let opts =
                    LogsOpts::from_args(level, stream_type, show_derived, show_run_id, limit)?;
                if follow {
                    let output = if json {
                        LogOutput::Json
                    } else {
                        LogOutput::Stdout
                    };
                    follow_logs(
                        &client_startup,
                        api_url,
                        &execution_id,
                        &opts,
                        after,
                        output,
                    )
                    .await
                } else {
                    execution_logs_cmd(&client_startup, api_url, execution_id, &opts, after, json)
                        .await
                }
            }
            args::Execution::Events {
                execution_id,
                from,
                limit,
                backtraces,
                json,
            } => {
                execution_events_cmd(
                    &client_startup,
                    api_url,
                    execution_id,
                    from,
                    limit,
                    backtraces,
                    json,
                )
                .await
            }
            args::Execution::Responses {
                execution_id,
                from,
                limit,
                json,
            } => {
                execution_responses_cmd(&client_startup, api_url, execution_id, from, limit, json)
                    .await
            }
            args::Execution::Submit {
                execution_id,
                ffqn,
                params,
                follow,
                follow_logs,
                show_derived,
                no_reconnect,
                paused,
                json,
            } => {
                let follow = follow || follow_logs;
                let opts = if json {
                    SubmitOutputOpts::Json {
                        follow,
                        follow_logs,
                        show_derived,
                        no_reconnect,
                    }
                } else {
                    SubmitOutputOpts::Plain {
                        follow,
                        follow_logs,
                        show_derived,
                        no_reconnect,
                    }
                };
                submit(
                    &client_startup,
                    api_url,
                    execution_id,
                    ffqn,
                    parse_params(params)?,
                    paused,
                    opts,
                )
                .await
            }
            args::Execution::Stub(args::Stub {
                execution_id,
                return_value,
            }) => stub(&client_startup, api_url, execution_id, return_value).await,
            args::Execution::Status {
                execution_id,
                follow,
                no_reconnect,
                json,
            } => {
                get_execution_status_rest(
                    &client_startup,
                    api_url,
                    execution_id,
                    follow,
                    no_reconnect,
                    json,
                    true,
                )
                .await
            }
            args::Execution::Result {
                execution_id,
                follow,
                no_reconnect,
                json,
            } => {
                get_execution_result_rest(
                    &client_startup,
                    api_url,
                    execution_id,
                    follow,
                    no_reconnect,
                    json,
                )
                .await
            }
            args::Execution::Cancel(cancel_request) => {
                cancel_request.execute(&client_startup).await
            }
            args::Execution::Pause { id, json } => {
                execution_pause_change(&client_startup, api_url, id, "pause").await?;
                print_outcome(json, "paused", "Paused")
            }
            args::Execution::Unpause { id, json } => {
                execution_pause_change(&client_startup, api_url, id, "unpause").await?;
                print_outcome(json, "unpaused", "Unpaused")
            }
            args::Execution::Replay { execution_id, json } => {
                replay(&client_startup, api_url, execution_id, json).await
            }
            args::Execution::PersistBacktraces { execution_id } => {
                persist_backtraces(&client_startup, api_url, execution_id).await
            }
            args::Execution::Advance {
                execution_id,
                json,
                trim,
                pause_all,
                pause_submitted_executions,
                pause_delays,
                force,
            } => {
                let pause_submitted_executions = pause_all || pause_submitted_executions;
                let pause_delays = pause_all || pause_delays;
                advance(
                    &client_startup,
                    api_url,
                    execution_id,
                    AdvanceOpts {
                        json,
                        trim,
                        pause_submitted_executions,
                        pause_delays,
                        force,
                    },
                )
                .await
            }
            args::Execution::Upgrade {
                execution_id,
                skip_determinism_check,
                json,
            } => {
                upgrade(
                    &client_startup,
                    api_url,
                    execution_id,
                    skip_determinism_check,
                    json,
                )
                .await
            }
        }
    }
}

#[derive(PartialEq)]
pub(crate) enum SubmitOutputOpts {
    Plain {
        follow: bool,
        follow_logs: bool,
        show_derived: bool,
        no_reconnect: bool,
    },
    Json {
        follow: bool,
        follow_logs: bool,
        show_derived: bool,
        no_reconnect: bool,
    },
}

#[instrument(skip_all)]
pub(crate) async fn submit(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: Option<ExecutionId>,
    ffqn: FunctionFqnOrShort,
    params: Vec<serde_json::Value>,
    paused: bool,
    opts: SubmitOutputOpts,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let ffqn = match ffqn {
        FunctionFqnOrShort::Short {
            ifc_name,
            function_name,
        } => {
            // Guess function
            let components: Vec<ComponentConfig> = send_json(
                client
                    .get(format!("{api_url}/v1/components"))
                    .header(ACCEPT, "application/json")
                    .query(&[("exports", "true"), ("extensions", "false")]),
            )
            .await?;
            let mut matched = Vec::new();
            for export in components
                .into_iter()
                .flat_map(|component| component.exports.unwrap_or_default())
            {
                if export.ffqn.function_name.as_ref() == function_name
                    && export.ffqn.ifc_fqn.ifc_name() == ifc_name
                {
                    matched.push(export.ffqn);
                }
            }
            let ffqn = match matched.as_slice() {
                [] => bail!("no matching function found"),
                [_] => matched.remove(0),
                _ => bail!("more than one matching function found: {matched:?}"),
            };
            if matches!(opts, SubmitOutputOpts::Plain { .. }) {
                eprintln!("Matched {ffqn}");
            }
            ffqn
        }
        FunctionFqnOrShort::Ffqn(ffqn) => ffqn,
    };
    let execution_id = execution_id.unwrap_or_else(ExecutionId::generate);
    let (follow, follow_logs_enabled, show_derived, no_reconnect, json) = match opts {
        SubmitOutputOpts::Plain {
            follow,
            follow_logs,
            show_derived,
            no_reconnect,
        } => (follow, follow_logs, show_derived, no_reconnect, false),
        SubmitOutputOpts::Json {
            follow,
            follow_logs,
            show_derived,
            no_reconnect,
        } => (follow, follow_logs, show_derived, no_reconnect, true),
    };
    crate::client::trace(format_args!("Submitting execution ID: {execution_id}"));
    let url = format!("{api_url}/v1/executions/{execution_id}");
    loop {
        let response = client
            .put(&url)
            .header(ACCEPT, "application/json")
            .json(&ExecutionSubmitPayload {
                ffqn: ffqn.clone(),
                params: params.clone(),
                paused,
            })
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => {
                let response: ApiOk = response.json().await?;
                if json {
                    if follow {
                        print_ndjson(&response)?;
                    } else {
                        print_json(&response)?;
                    }
                } else {
                    println!("{}", response.ok);
                }
                return if follow_logs_enabled {
                    let logs_opts = LogsOpts::from_args(
                        args::LogLevelArg::Debug,
                        None,
                        show_derived,
                        false,
                        20,
                    )?;
                    follow_logs(
                        client_startup,
                        api_url,
                        &execution_id,
                        &logs_opts,
                        None,
                        if json {
                            LogOutput::Json
                        } else {
                            LogOutput::Stderr
                        },
                    )
                    .await?;
                    let result =
                        fetch_execution_result_json(&client, api_url, &execution_id, false).await?;
                    print_retval(&result, json, true)
                } else if follow {
                    get_execution_result_rest(
                        client_startup,
                        api_url,
                        execution_id,
                        true,
                        no_reconnect,
                        json,
                    )
                    .await
                } else {
                    Ok(())
                };
            }
            Ok(response) => {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                bail!("server returned {status}: {body}");
            }
            Err(err) if !no_reconnect => {
                eprintln!("connection failed: {err:#}. retrying...");
            }
            Err(err) => return Err(err).context("failed to send execution request"),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[derive(Debug, serde::Serialize, Deserialize)]
struct ApiOk {
    ok: String,
}

#[derive(Deserialize)]
struct ApiError {
    err: String,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RetValWire {
    Ok(Option<serde_json::Value>),
    Err(Option<serde_json::Value>),
    ExecutionFailed(concepts::FinishedExecutionFailure),
}

pub(crate) async fn stub(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionIdDerived,
    return_value: String,
) -> anyhow::Result<()> {
    let return_value: serde_json::Value =
        serde_json::from_str(&return_value).context("return value must be valid JSON")?;
    let client = client_startup.web_api_client()?;
    send_empty(
        client
            .put(format!("{api_url}/v1/executions/{execution_id}/stub"))
            .header(ACCEPT, "application/json")
            .json(&return_value),
    )
    .await
}

#[derive(Debug, thiserror::Error)]
#[error("")]
struct AlreadyPrintedError;

async fn fetch_execution_status_json(
    client: &crate::client::HttpClient,
    api_url: &str,
    execution_id: &ExecutionId,
) -> anyhow::Result<ExecutionWithStateSer> {
    send_json(
        client
            .get(format!("{api_url}/v1/executions/{execution_id}/status"))
            .header(ACCEPT, "application/json"),
    )
    .await
}

fn execution_status_is_finished(status: &ExecutionWithStateSer) -> bool {
    matches!(
        status.pending_state,
        concepts::storage::PendingState::Finished(_)
    )
}

async fn fetch_execution_result_json(
    client: &crate::client::HttpClient,
    api_url: &str,
    execution_id: &ExecutionId,
    follow: bool,
) -> anyhow::Result<RetValWire> {
    send_json(
        client
            .get(format!("{api_url}/v1/executions/{execution_id}"))
            .query(&[("follow", follow.to_string())])
            .header(ACCEPT, "application/json"),
    )
    .await
}

#[expect(clippy::fn_params_excessive_bools)]
async fn get_execution_status_rest(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    follow: bool,
    no_reconnect: bool,
    json: bool,
    emit: bool,
) -> anyhow::Result<()> {
    if follow {
        let mut last_event_id: Option<String> = None;
        loop {
            // A fresh connection can wake a server suspended after the preceding stream ended.
            let client = client_startup.web_api_client()?;
            let mut request = client
                .get(format!("{api_url}/v1/executions/{execution_id}/status"))
                .query(&[("follow", "true")])
                .header(ACCEPT, "text/event-stream");
            if let Some(id) = &last_event_id {
                request = request.header("last-event-id", id);
            }
            let stream = request.send().await;
            match stream {
                Ok(mut response) if response.status().is_success() => {
                    let mut buffer = Vec::new();
                    loop {
                        let chunk = match response.chunk().await {
                            Ok(Some(chunk)) => chunk,
                            Ok(None) => break,
                            Err(err) if no_reconnect => return Err(err.into()),
                            Err(err) => {
                                eprintln!("status stream disconnected: {err}");
                                break;
                            }
                        };
                        buffer.extend_from_slice(&chunk);
                        while let Some(end) = buffer.windows(2).position(|pair| pair == b"\n\n") {
                            let frame = std::str::from_utf8(&buffer[..end])?.to_string();
                            buffer.drain(..end + 2);
                            let mut data = None;
                            for line in frame.lines() {
                                if let Some(id) = line.strip_prefix("id: ") {
                                    last_event_id = Some(id.to_string());
                                } else if let Some(value) = line.strip_prefix("data: ") {
                                    data = Some(value);
                                }
                            }
                            if let Some(data) = data {
                                let status: ExecutionWithStateSer = serde_json::from_str(data)?;
                                if emit {
                                    if json {
                                        print_ndjson(&status)?;
                                    } else {
                                        eprintln!(
                                            "{}",
                                            format_execution_status_text(&status.pending_state)
                                        );
                                    }
                                }
                                if execution_status_is_finished(&status) {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                Ok(response) => anyhow::bail!("status stream failed: {}", response.status()),
                Err(err) if no_reconnect => return Err(err.into()),
                Err(err) => eprintln!("status stream disconnected: {err}"),
            }
            if no_reconnect {
                anyhow::bail!("status stream ended before execution finished");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    let client = client_startup.web_api_client()?;
    let reconnect = !no_reconnect;
    let mut last_status = None;

    loop {
        let status = match fetch_execution_status_json(&client, api_url, &execution_id).await {
            Ok(status) => status,
            Err(err) => {
                if reconnect {
                    eprintln!("Got error while polling the status, reconnecting - {err}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                return Err(err);
            }
        };
        let rendered = serde_json::to_string(&status)?;
        if last_status.as_ref() != Some(&rendered) {
            if json {
                print_json(&status)?;
            } else {
                eprintln!("{}", format_execution_status_text(&status.pending_state));
            }
        }

        if execution_status_is_finished(&status) {
            return Ok(());
        }

        if !follow {
            return Ok(());
        }

        last_status = Some(rendered);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn get_execution_result_rest(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    follow: bool,
    no_reconnect: bool,
    json: bool,
) -> anyhow::Result<()> {
    if follow {
        get_execution_status_rest(
            client_startup,
            api_url,
            execution_id.clone(),
            true,
            no_reconnect,
            false,
            !json,
        )
        .await?;
    }
    let client = client_startup.web_api_client()?;
    let reconnect = follow && !no_reconnect;
    loop {
        match fetch_execution_result_json(&client, api_url, &execution_id, false).await {
            Ok(result) => {
                return print_retval(&result, json, follow);
            }
            Err(err) => {
                if reconnect {
                    eprintln!("Got error while polling the result, reconnecting - {err}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                } else {
                    return Err(err);
                }
            }
        }
    }
}

fn print_retval(result: &RetValWire, json: bool, streaming: bool) -> anyhow::Result<()> {
    if json {
        if streaming {
            print_ndjson(result)?;
        } else {
            print_json(result)?;
        }
    } else {
        print_json(result)?;
        match result {
            RetValWire::Ok(_) => {
                eprintln!("Execution finished: OK");
            }
            RetValWire::Err(_) => {
                eprintln!("Execution finished: Error");
                return Err(AlreadyPrintedError.into());
            }
            RetValWire::ExecutionFailed(failure) => {
                let message = format_execution_failure(failure);
                eprintln!("Execution finished: {message}");
                return Err(AlreadyPrintedError.into());
            }
        }
    }
    Ok(())
}

fn format_execution_failure(failure: &concepts::FinishedExecutionFailure) -> String {
    let mut message = format!("Execution failure ({})", failure.kind);
    if let Some(reason) = &failure.reason {
        write!(&mut message, ": `{reason}`").expect("writing to string");
    }
    if let Some(detail) = &failure.detail {
        write!(&mut message, "\n{detail}").expect("writing to string");
    }
    message
}

async fn replay(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    json: bool,
) -> anyhow::Result<()> {
    let response = replay_json(client_startup, api_url, &execution_id).await?;
    if json {
        return print_json(&response);
    }
    eprintln!(
        "replayed_event_count: {}\nreplay_duration_ms: {}\nreplay_version: {}",
        response.replayed_event_count, response.replay_duration_ms, response.replay_version
    );
    match response.outcome {
        ReplayOutcomeSer::Advanceable { captured_writes } => {
            eprintln!("outcome: advanceable, {} writes", captured_writes.len());
        }
        ReplayOutcomeSer::Finished { retval } => {
            eprintln!("outcome: finished\nresult: {retval}");
        }
        ReplayOutcomeSer::Blocked => eprintln!("outcome: blocked"),
        ReplayOutcomeSer::ReplayFailed {
            error,
            failure,
            captured_writes,
        } => {
            eprintln!(
                "outcome: replay_failed, error: {error}, {} writes",
                captured_writes.len()
            );
            if let Some(failure) = failure {
                eprintln!("{}", format_execution_failure(&failure));
            }
        }
    }
    Ok(())
}

async fn persist_backtraces(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let response: PersistBacktracesResponseSer = send_json(
        client
            .put(format!(
                "{api_url}/v1/executions/{execution_id}/backtrace/persist"
            ))
            .header(ACCEPT, "application/json"),
    )
    .await?;
    eprintln!(
        "Persisted {} backtraces",
        response.persisted_backtrace_count
    );
    Ok(())
}

/// Fetch replay response as JSON. Accepts both 200 (success) and 422 (replay failed with body).
async fn replay_json(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: &ExecutionId,
) -> anyhow::Result<ReplayResponseSer> {
    let client = client_startup.web_api_client()?;
    let resp = client
        .put(format!("{api_url}/v1/executions/{execution_id}/replay"))
        .header(ACCEPT, "application/json")
        .send()
        .await
        .context("failed to send replay request")?;
    let status = resp.status();
    if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
        let body = resp.text().await.unwrap_or_default();
        bail!("server returned {status}: {body}");
    }
    resp.json()
        .await
        .context("failed to decode replay response as JSON")
}

fn pause_submitted_in_replay(advance_request: &mut AdvanceRequestSer) {
    for captured_write in &mut advance_request.captured_writes {
        if let CapturedWriteSer::AppendBatchCreateNewExecution { child_requests, .. } =
            captured_write
        {
            for child_request in child_requests {
                child_request.paused = true;
            }
        }
    }
}

fn pause_delays_in_replay(advance_request: &mut AdvanceRequestSer) {
    fn pause_delays_in_events(events: &mut [concepts::storage::AppendRequest]) {
        for append in events {
            if let concepts::storage::ExecutionRequest::HistoryEvent {
                event:
                    concepts::storage::HistoryEvent::JoinSetRequest {
                        request: concepts::storage::JoinSetRequest::DelayRequest { paused, .. },
                        ..
                    },
            } = &mut append.event
            {
                *paused = true;
            }
        }
    }
    for captured_write in &mut advance_request.captured_writes {
        match captured_write {
            CapturedWriteSer::Append { event, .. } => {
                pause_delays_in_events(std::slice::from_mut(event));
            }
            CapturedWriteSer::AppendBatch { events, .. }
            | CapturedWriteSer::AppendBatchCreateNewExecution { events, .. }
            | CapturedWriteSer::AppendStubResponse { events, .. } => {
                pause_delays_in_events(events);
            }
            // An already-due `sleep(now)` is resolved in the same transaction; there is
            // no pending delay to pause.
            CapturedWriteSer::AppendBatchWithDelayResponse { .. }
            | CapturedWriteSer::AppendFinished { .. } => {}
        }
    }
}

fn trim_replay(advance_request: &mut AdvanceRequestSer, trim: usize) {
    advance_request.captured_writes.truncate(trim);
}

fn replay_to_advanceable_request(
    replay: ReplayResponseSer,
    force: bool,
) -> anyhow::Result<AdvanceRequestSer> {
    match replay.outcome {
        ReplayOutcomeSer::Advanceable { captured_writes } => Ok(AdvanceRequestSer {
            captured_writes,
            persist_backtrace: true,
        }),
        ReplayOutcomeSer::Finished { .. } => {
            bail!("execution is already finished")
        }
        ReplayOutcomeSer::Blocked => {
            bail!("execution is blocked")
        }
        ReplayOutcomeSer::ReplayFailed {
            error,
            failure,
            captured_writes,
        } => {
            let diagnostic = failure
                .as_ref()
                .map(format_execution_failure)
                .unwrap_or(error);
            if force {
                eprintln!(
                    "Replay failed: {diagnostic}. Advancing with --force to persist execution failure."
                );
                Ok(AdvanceRequestSer {
                    captured_writes,
                    persist_backtrace: true,
                })
            } else {
                bail!(
                    "replay failed: {diagnostic}, {} captured writes available (use --force to advance with execution failure)",
                    captured_writes.len()
                )
            }
        }
    }
}

#[expect(clippy::struct_excessive_bools)]
struct AdvanceOpts {
    json: bool,
    trim: Option<usize>,
    pause_submitted_executions: bool,
    pause_delays: bool,
    /// Advance to an execution failure
    force: bool,
}

async fn advance(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    opts: AdvanceOpts,
) -> anyhow::Result<()> {
    let replay = replay_json(client_startup, api_url, &execution_id).await?;
    let mut advance_request = replay_to_advanceable_request(replay, opts.force)?;
    if let Some(trim) = opts.trim {
        trim_replay(&mut advance_request, trim);
    }
    if opts.pause_submitted_executions {
        pause_submitted_in_replay(&mut advance_request);
    }
    if opts.pause_delays {
        pause_delays_in_replay(&mut advance_request);
    }
    let client = client_startup.web_api_client()?;
    #[derive(Debug, serde::Serialize, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum AdvanceResponseWire {
        Finished {
            value: RetValWire,
        },
        InProgress {
            pending_state: concepts::storage::PendingState,
        },
    }
    let response: AdvanceResponseWire = send_json(
        client
            .put(format!("{api_url}/v1/executions/{execution_id}/advance"))
            .header(ACCEPT, "application/json")
            .json(&advance_request),
    )
    .await?;
    if opts.json {
        print_json(&response)
    } else {
        match response {
            AdvanceResponseWire::Finished { value } => {
                eprintln!("success:\n{}", serde_json::to_string_pretty(&value)?);
                Ok(())
            }
            AdvanceResponseWire::InProgress { pending_state } => {
                eprintln!("success, current state: {pending_state}");
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{format_execution_failure, pause_delays_in_replay, pause_submitted_in_replay};
    use jiff::Timestamp;
    use rest_types::replay::{AdvanceRequestSer, CapturedWriteSer};
    use serde_json::json;

    #[test]
    fn value_too_large_failure_names_kind_and_limit() {
        let failure = concepts::FinishedExecutionFailure {
            kind: concepts::ExecutionFailureKind::ValueTooLarge,
            reason: Some("workflow result exceeds the 1048576-byte persisted value limit".into()),
            detail: None,
        };

        assert_eq!(
            format_execution_failure(&failure),
            "Execution failure (ValueTooLarge): `workflow result exceeds the 1048576-byte persisted value limit`"
        );
    }

    #[test]
    fn pause_submitted_marks_only_new_child_requests_as_paused() {
        let current_time: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
        let mut advance_request = serde_json::from_value::<AdvanceRequestSer>(json!({
            "captured_writes": [
                {
                    "type": "append_batch",
                    "execution_id": "Exec_01",
                    "version": 1,
                    "events": []
                },
                {
                    "type": "append_batch_create_new_execution",
                    "events": [],
                    "execution_id": "Exec_01",
                    "version": 2,
                    "child_requests": [
                        {
                            "execution_id": "Exec_02",
                            "ffqn": "pkg:ifc/fn",
                            "params": [],
                            "parent_execution_id": null,
                            "parent_join_set_id": null,
                            "scheduled_at": current_time,
                            "component_id": {
                                "component_type": "workflow",
                                "name": "wf",
                                "component_digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                            },
                            "deployment_id": "Dep_01",
                            "created_at": current_time,
                            "metadata": {},
                            "scheduled_by": null,
                            "paused": false
                        }
                    ],
                    "backtraces": []
                }
            ]
        }))
        .unwrap();
        pause_submitted_in_replay(&mut advance_request);

        match &advance_request.captured_writes[0] {
            CapturedWriteSer::AppendBatch { .. } => {}
            other => panic!("expected first write to remain append_batch, got {other:?}"),
        }

        match &advance_request.captured_writes[1] {
            CapturedWriteSer::AppendBatchCreateNewExecution { child_requests, .. } => {
                assert_eq!(child_requests.len(), 1);
                assert!(child_requests[0].paused);
            }
            other => panic!(
                "expected second write to remain append_batch_create_new_execution, got {other:?}"
            ),
        }
    }

    #[test]
    fn pause_delays_marks_only_delay_requests_as_paused() {
        let current_time: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
        let execution_id = concepts::ExecutionId::generate();
        let delay_join_set_id = concepts::JoinSetId::new(
            concepts::JoinSetKind::Generated,
            concepts::StrVariant::Static("delay"),
        )
        .unwrap();
        let child_join_set_id = concepts::JoinSetId::new(
            concepts::JoinSetKind::Generated,
            concepts::StrVariant::Static("child"),
        )
        .unwrap();
        let delay_id = concepts::prefixed_ulid::DelayId::new(&execution_id, &delay_join_set_id);
        let child_execution_id = execution_id.next_level(&child_join_set_id);
        let mut advance_request = AdvanceRequestSer {
            persist_backtrace: true,
            captured_writes: vec![
                CapturedWriteSer::Append {
                    execution_id: execution_id.to_string(),
                    version: 1,
                    event: concepts::storage::AppendRequest {
                        created_at: current_time,
                        event: concepts::storage::ExecutionRequest::HistoryEvent {
                            event: concepts::storage::HistoryEvent::JoinSetRequest {
                                join_set_id: delay_join_set_id,
                                request: concepts::storage::JoinSetRequest::DelayRequest {
                                    delay_id,
                                    expires_at: current_time,
                                    schedule_at: concepts::storage::HistoryEventScheduleAt::Now,
                                    paused: false,
                                },
                            },
                        },
                    },
                    backtraces: vec![],
                },
                CapturedWriteSer::AppendBatch {
                    execution_id: execution_id.to_string(),
                    version: 2,
                    events: vec![concepts::storage::AppendRequest {
                        created_at: current_time,
                        event: concepts::storage::ExecutionRequest::HistoryEvent {
                            event: concepts::storage::HistoryEvent::JoinSetRequest {
                                join_set_id: child_join_set_id,
                                request: concepts::storage::JoinSetRequest::ChildExecutionRequest {
                                    child_execution_id,
                                    target_ffqn: "testing:fibo/fibo.fibo".parse().unwrap(),
                                    params: concepts::storage::PersistedParams::Inline(
                                        concepts::Params::empty(),
                                    ),
                                    params_hash: None,
                                    result: Ok(()),
                                },
                            },
                        },
                    }],
                    backtraces: vec![],
                },
            ],
        };

        pause_delays_in_replay(&mut advance_request);

        match &advance_request.captured_writes[0] {
            CapturedWriteSer::Append { event, .. } => {
                let concepts::storage::ExecutionRequest::HistoryEvent {
                    event:
                        concepts::storage::HistoryEvent::JoinSetRequest {
                            request: concepts::storage::JoinSetRequest::DelayRequest { paused, .. },
                            ..
                        },
                } = &event.event
                else {
                    panic!("expected append history event with delay request");
                };
                assert!(*paused);
            }
            other => panic!("expected first write to remain append, got {other:?}"),
        }

        match &advance_request.captured_writes[1] {
            CapturedWriteSer::AppendBatch { events, .. } => {
                let concepts::storage::ExecutionRequest::HistoryEvent {
                    event:
                        concepts::storage::HistoryEvent::JoinSetRequest {
                            request: concepts::storage::JoinSetRequest::ChildExecutionRequest { .. },
                            ..
                        },
                } = &events[0].event
                else {
                    panic!("expected batch history event with child request");
                };
            }
            other => panic!("expected second write to remain append_batch, got {other:?}"),
        }
    }
}

#[expect(clippy::struct_excessive_bools)]
struct ExecutionListQuery {
    ffqn: Option<String>,
    execution_id_prefix: Option<String>,
    show_derived: bool,
    hide_finished: bool,
    exclude_component_type: Vec<ComponentType>,
    outdated: bool,
    upgrade_failed: bool,
    limit: u16,
}

async fn execution_list(
    client_startup: &ClientStartup,
    api_url: &str,
    query: ExecutionListQuery,
    json: bool,
) -> anyhow::Result<()> {
    let ExecutionListQuery {
        ffqn,
        execution_id_prefix,
        show_derived,
        hide_finished,
        exclude_component_type,
        outdated,
        upgrade_failed,
        limit,
    } = query;
    let client = client_startup.web_api_client()?;
    let mut req = client
        .get(format!("{api_url}/v1/executions"))
        .header(ACCEPT, "application/json")
        .query(&[("length", limit.to_string())]);
    if let Some(ffqn) = ffqn {
        req = req.query(&[("ffqn_prefix", ffqn)]);
    }
    if let Some(execution_id_prefix) = execution_id_prefix {
        req = req.query(&[("execution_id_prefix", execution_id_prefix)]);
    }
    if show_derived {
        req = req.query(&[("show_derived", "true")]);
    }
    if hide_finished {
        req = req.query(&[("hide_finished", "true")]);
    }
    for component_type in exclude_component_type {
        req = req.query(&[("exclude_component_type", component_type.to_string())]);
    }
    if outdated {
        req = req.query(&[("outdated", "true")]);
    }
    if upgrade_failed {
        req = req.query(&[("upgrade_failed", "true")]);
    }
    let executions: Vec<ExecutionWithStateSer> = send_json(req).await?;
    if json {
        print_json(&executions)
    } else {
        for execution in executions {
            if client_startup.detailed_output() {
                eprintln!(
                    "{} `{}` {} `{}`",
                    execution.execution_id,
                    execution.pending_state,
                    execution.ffqn,
                    execution.first_scheduled_at,
                );
            } else {
                let status = match &execution.pending_state {
                    concepts::storage::PendingState::Locked(_) => "Running".to_owned(),
                    concepts::storage::PendingState::BlockedByJoinSet(_) => "Waiting".to_owned(),
                    state => format_execution_status_text(state),
                };
                eprintln!("{} `{}` {}", execution.execution_id, status, execution.ffqn);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum StreamType {
    Stdout,
    Stderr,
}

impl StreamType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// Resolved log filter parameters shared between the one-shot and follow paths.
/// `json` is intentionally excluded — it controls output format, not the query filter.
struct LogsOpts {
    /// Empty slice means `show_logs=false` (level was `off`).
    levels: &'static [&'static str],
    /// Empty means `show_streams=false` (`--stream-type none`).
    /// Defaults to `[Stdout, Stderr]` when no `--stream-type` is given.
    stream_types: Vec<StreamType>,
    show_derived: bool,
    show_run_id: bool,
    limit: u16,
}

impl LogsOpts {
    fn from_args(
        level: args::LogLevelArg,
        stream_type_arg: Option<args::LogStreamTypeArg>,
        show_derived: bool,
        show_run_id: bool,
        limit: u16,
    ) -> anyhow::Result<Self> {
        use args::LogLevelArg;
        let levels: &'static [&'static str] = match level {
            LogLevelArg::Off => &[],
            LogLevelArg::Trace => &["trace", "debug", "info", "warn", "error"],
            LogLevelArg::Debug => &["debug", "info", "warn", "error"],
            LogLevelArg::Info => &["info", "warn", "error"],
            LogLevelArg::Warn => &["warn", "error"],
            LogLevelArg::Error => &["error"],
        };
        let stream_types = match stream_type_arg {
            None => vec![StreamType::Stdout, StreamType::Stderr],
            Some(args::LogStreamTypeArg::Stdout) => vec![StreamType::Stdout],
            Some(args::LogStreamTypeArg::Stderr) => vec![StreamType::Stderr],
            Some(args::LogStreamTypeArg::None) => vec![],
        };
        if levels.is_empty() && stream_types.is_empty() {
            anyhow::bail!(
                "either `--level` must not be `off`, or `--stream-type` must not be `none`"
            );
        }
        Ok(Self {
            levels,
            stream_types,
            show_derived,
            show_run_id,
            limit,
        })
    }

    fn apply_to_request(
        &self,
        mut req: crate::client::RequestBuilder,
    ) -> crate::client::RequestBuilder {
        let show_logs = !self.levels.is_empty();
        req = req.query(&[("show_logs", if show_logs { "true" } else { "false" })]);
        if show_logs {
            for level_str in self.levels {
                req = req.query(&[("level", *level_str)]);
            }
        }
        let show_streams = !self.stream_types.is_empty();
        req = req.query(&[("show_streams", if show_streams { "true" } else { "false" })]);
        for st in &self.stream_types {
            req = req.query(&[("stream_type", st.as_str())]);
        }
        if self.show_derived {
            req = req.query(&[("show_derived", "true")]);
        }
        req
    }
}

#[derive(Clone, Copy)]
enum LogOutput {
    Stdout,
    Stderr,
    Json,
}

/// Print logs and return the cursor of the last item.
fn print_log_items(
    items: &[LogEntryRowSer],
    output_destination: LogOutput,
    show_run_id: bool,
    show_derived: bool,
) -> anyhow::Result<Option<String>> {
    if items.is_empty() {
        return Ok(None);
    }
    if matches!(output_destination, LogOutput::Json) {
        for item in items {
            print_ndjson(item)?;
        }
    } else {
        let mut output = String::new();
        for item in items {
            let mut prefix = String::new();
            if show_run_id {
                write!(&mut prefix, "{} ", item.run_id).expect("writing to string");
            }
            if show_derived {
                write!(&mut prefix, "{} ", item.execution_id).expect("writing to string");
            }
            match &item.info {
                LogEntrySer::Log {
                    created_at,
                    level,
                    message,
                } => {
                    writeln!(&mut output, "{created_at} [{level:<6}] {prefix}{message}")
                        .expect("writing to string");
                }
                LogEntrySer::Stream {
                    created_at,
                    payload,
                    stream_type,
                } => {
                    let payload_bytes = base64::engine::general_purpose::STANDARD
                        .decode(payload)
                        .unwrap_or_default();
                    let payload_utf8 = String::from_utf8_lossy(&payload_bytes);
                    writeln!(
                        &mut output,
                        "{created_at} [{stream_type:<6}] {prefix}{payload_utf8}",
                    )
                    .expect("writing to string");
                }
            }
        }
        match output_destination {
            LogOutput::Stdout => print!("{output}"),
            LogOutput::Stderr => eprint!("{output}"),
            LogOutput::Json => unreachable!(),
        }
    }
    let cursor = items.last().map(|item| item.cursor.clone());
    Ok(cursor)
}

async fn fetch_logs(
    client: &crate::client::HttpClient,
    logs_url: &str,
    opts: &LogsOpts,
    cursor: Option<&str>,
    after: Option<&str>,
    direction: &str,
) -> anyhow::Result<Vec<LogEntryRowSer>> {
    let mut req = client
        .get(logs_url)
        .header(ACCEPT, "application/json")
        .query(&[
            ("length", opts.limit.to_string()),
            ("direction", direction.into()),
        ]);
    req = opts.apply_to_request(req);
    if let Some(c) = cursor {
        req = req
            .query(&[("cursor", c)])
            .query(&[("including_cursor", "false")]);
    }
    if let Some(after) = after {
        req = req.query(&[("after", after)]);
    }
    send_json(req).await
}

async fn execution_logs_cmd(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    opts: &LogsOpts,
    after: Option<String>,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let logs_url = format!("{api_url}/v1/executions/{execution_id}/logs");
    let items = fetch_logs(&client, &logs_url, opts, None, after.as_deref(), "newer").await?;
    let output = if json {
        LogOutput::Json
    } else {
        LogOutput::Stdout
    };
    print_log_items(&items, output, opts.show_run_id, opts.show_derived)?;
    Ok(())
}

async fn follow_logs(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: &ExecutionId,
    opts: &LogsOpts,
    initial_after: Option<String>,
    output: LogOutput,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let logs_url = format!("{api_url}/v1/executions/{execution_id}/logs");
    let status_url = format!("{api_url}/v1/executions/{execution_id}/status");
    let mut cursor: Option<String> = None;

    loop {
        let items = fetch_logs(
            &client,
            &logs_url,
            opts,
            cursor.as_deref(),
            initial_after.as_deref(),
            "newer",
        )
        .await?;
        let new_cursor = print_log_items(&items, output, opts.show_run_id, opts.show_derived)?;
        let has_items = new_cursor.is_some();
        if let Some(c) = new_cursor {
            cursor = Some(c);
        }

        // Check if the execution has finished.
        let finished = {
            let status: ExecutionWithStateSer =
                send_json(client.get(&status_url).header(ACCEPT, "application/json")).await?;
            execution_status_is_finished(&status)
        };

        if finished && !has_items {
            break;
        }

        if !has_items {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    Ok(())
}

async fn execution_events_cmd(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    from: Option<u32>,
    limit: u16,
    backtraces: Option<args::BacktracesArg>,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let mut req = client
        .get(format!("{api_url}/v1/executions/{execution_id}/events"))
        .header(ACCEPT, "application/json")
        .query(&[("length", limit.to_string())])
        .query(&[("include_backtrace_id", backtraces.is_some())]);
    if let Some(from) = from {
        req = req
            .query(&[("version", from.to_string())])
            .query(&[("including_cursor", "true")]);
    } else {
        // Without an explicit cursor, fetch the newest events from the latest version.
        req = req.query(&[("direction", "older")]);
    }
    let response: ExecutionEventsResponse = send_json(req).await?;
    let Some(detail) = backtraces else {
        if json {
            return print_json(&response);
        }
        for event in response.events {
            eprintln!("{} `{}` {}", event.version, event.created_at, event.event);
        }
        return Ok(());
    };
    // A backtrace spans a version range; show it once, at the first listed event of its range.
    let mut shown = HashSet::new();
    let mut sources = SourceCache::default();
    let mut events = Vec::with_capacity(response.events.len());
    for event in response.events {
        let backtrace = match event.backtrace_id.as_ref().map(|id| id.0) {
            Some(id) if shown.insert(id) => {
                let backtrace: BacktraceInfoSer = send_json(
                    client
                        .get(format!("{api_url}/v1/executions/{execution_id}/backtrace"))
                        .header(ACCEPT, "application/json")
                        .query(&[("version", id)]),
                )
                .await?;
                let snippets = if detail == args::BacktracesArg::Source {
                    sources.snippets(&client, api_url, &backtrace).await?
                } else {
                    Vec::new()
                };
                Some((backtrace, snippets))
            }
            _ => None,
        };
        events.push((event, backtrace));
    }
    if json {
        let events =
            events
                .into_iter()
                .map(|(event, backtrace)| {
                    let mut value = serde_json::to_value(event)?;
                    if let Some((backtrace, snippets)) = backtrace {
                        let mut backtrace = serde_json::to_value(backtrace)?;
                        for (frame_idx, symbol_idx, snippet) in snippets {
                            backtrace["wasm_backtrace"]["frames"][frame_idx]["symbols"]
                                [symbol_idx]["source"] = serde_json::to_value(snippet)?;
                        }
                        value["backtrace"] = backtrace;
                    }
                    Ok(value)
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
        return print_json(&serde_json::json!({
            "events": events,
            "max_version": response.max_version,
        }));
    }
    let mut any_backtrace = false;
    for (event, backtrace) in events {
        eprintln!("{} `{}` {}", event.version, event.created_at, event.event);
        if let Some((backtrace, snippets)) = backtrace {
            any_backtrace = true;
            print_backtrace(&backtrace, &snippets);
        }
    }
    if !any_backtrace {
        eprintln!(
            "No persisted backtraces for these events, see `obelisk execution persist-backtraces {execution_id}`"
        );
    }
    Ok(())
}

const SOURCE_CONTEXT_LINES: usize = 2;

#[derive(Debug, serde::Serialize)]
struct SourceSnippet {
    start_line: usize,
    lines: Vec<String>,
}

/// Source file lines by component digest and file; `None` when the server has no such source.
#[derive(Default)]
struct SourceCache(HashMap<(String, String), Option<Vec<String>>>);

impl SourceCache {
    /// Snippets keyed by frame and symbol index, for symbols whose source is registered.
    async fn snippets(
        &mut self,
        client: &crate::client::HttpClient,
        api_url: &str,
        backtrace: &BacktraceInfoSer,
    ) -> anyhow::Result<Vec<(usize, usize, SourceSnippet)>> {
        let digest = backtrace.component_id.component_digest.to_string();
        let mut snippets = Vec::new();
        for (frame_idx, frame) in backtrace.wasm_backtrace.frames.iter().enumerate() {
            for (symbol_idx, symbol) in frame.symbols.iter().enumerate() {
                if let (Some(file), Some(line)) = (&symbol.file, symbol.line)
                    && let Some(lines) = self.get(client, api_url, &digest, file).await?
                    && let Some(snippet) = snippet(lines, line as usize)
                {
                    snippets.push((frame_idx, symbol_idx, snippet));
                }
            }
        }
        Ok(snippets)
    }

    async fn get(
        &mut self,
        client: &crate::client::HttpClient,
        api_url: &str,
        digest: &str,
        file: &str,
    ) -> anyhow::Result<Option<&Vec<String>>> {
        let key = (digest.to_string(), file.to_string());
        if !self.0.contains_key(&key) {
            let response = client
                .get(format!("{api_url}/v1/components/{digest}/source"))
                .header(ACCEPT, "text/plain")
                .query(&[("file", file)])
                .send()
                .await?;
            let lines = if response.status() == reqwest::StatusCode::NOT_FOUND {
                None
            } else {
                let response = response
                    .error_for_status()
                    .with_context(|| format!("cannot fetch source `{file}`"))?;
                Some(response.text().await?.lines().map(str::to_owned).collect())
            };
            self.0.insert(key.clone(), lines);
        }
        Ok(self.0[&key].as_ref())
    }
}

fn snippet(lines: &[String], line: usize) -> Option<SourceSnippet> {
    let idx = line.checked_sub(1).filter(|idx| *idx < lines.len())?;
    let start = idx.saturating_sub(SOURCE_CONTEXT_LINES);
    let end = (idx + SOURCE_CONTEXT_LINES + 1).min(lines.len());
    Some(SourceSnippet {
        start_line: start + 1,
        lines: lines[start..end].to_vec(),
    })
}

fn print_backtrace(backtrace: &BacktraceInfoSer, snippets: &[(usize, usize, SourceSnippet)]) {
    for (frame_idx, frame) in backtrace.wasm_backtrace.frames.iter().enumerate() {
        if frame.symbols.is_empty() {
            eprintln!("    at {} ({})", frame.func_name, frame.module);
        }
        for (symbol_idx, symbol) in frame.symbols.iter().enumerate() {
            let func_name = symbol.func_name.as_deref().unwrap_or(&frame.func_name);
            let location = match (&symbol.file, symbol.line, symbol.col) {
                (Some(file), Some(line), Some(col)) => format!("{file}:{line}:{col}"),
                (Some(file), Some(line), None) => format!("{file}:{line}"),
                (Some(file), None, _) => file.clone(),
                (None, _, _) => frame.module.clone(),
            };
            eprintln!("    at {func_name} ({location})");
            let snippet = snippets
                .iter()
                .find(|(f, s, _)| *f == frame_idx && *s == symbol_idx)
                .map(|(_, _, snippet)| snippet);
            if let (Some(snippet), Some(line)) = (snippet, symbol.line) {
                let width = (snippet.start_line + snippet.lines.len()).to_string().len();
                for (offset, text) in snippet.lines.iter().enumerate() {
                    let number = snippet.start_line + offset;
                    let marker = if number == line as usize { '>' } else { ' ' };
                    eprintln!("      {marker} {number:>width$} | {text}");
                }
            }
        }
    }
}

async fn execution_responses_cmd(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    from: Option<u32>,
    limit: u16,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let mut req = client
        .get(format!("{api_url}/v1/executions/{execution_id}/responses"))
        .header(ACCEPT, "application/json")
        .query(&[("length", limit.to_string())]);
    if let Some(from) = from {
        req = req
            .query(&[("cursor", from.to_string())])
            .query(&[("including_cursor", "true")]);
    } else {
        // Without an explicit cursor, fetch the newest responses from the latest cursor.
        req = req.query(&[("direction", "older")]);
    }
    let response: ExecutionResponsesResponse = send_json(req).await?;
    if json {
        print_json(&response)
    } else {
        for response in response.responses {
            eprintln!(
                "{} `{}` {} {}",
                response.cursor,
                response.event.created_at,
                response.event.event.join_set_id,
                response.event.event.event,
            );
        }
        Ok(())
    }
}

impl CancelCommand {
    #[instrument(skip_all)]
    pub(crate) async fn execute(self, client_startup: &ClientStartup) -> anyhow::Result<()> {
        let client = client_startup.web_api_client()?;
        let url = match self.id {
            args::ExecutionIdOrDelayId::Execution(id) => {
                format!("{}/v1/executions/{id}/cancel", client_startup.api_url())
            }
            args::ExecutionIdOrDelayId::Delay(id) => {
                format!("{}/v1/delays/{id}/cancel", client_startup.api_url())
            }
        };
        let response = client
            .put(url)
            .header(ACCEPT, "application/json")
            .send()
            .await?;
        let status = response.status();
        if status.is_success() {
            let body: ApiOk = response.json().await?;
            return print_outcome(self.json, &body.ok, &capitalize(&body.ok));
        }
        let body: ApiError = response.json().await?;
        if status == reqwest::StatusCode::CONFLICT {
            return print_outcome(self.json, &body.err, &capitalize(&body.err));
        }
        bail!("server returned {status}: {}", body.err)
    }
}

async fn execution_pause_change(
    client_startup: &ClientStartup,
    api_url: &str,
    id: args::ExecutionIdOrDelayId,
    action: &str,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let url = match id {
        args::ExecutionIdOrDelayId::Execution(id) => {
            format!("{api_url}/v1/executions/{id}/{action}")
        }
        args::ExecutionIdOrDelayId::Delay(id) => {
            format!("{api_url}/v1/delays/{id}/{action}")
        }
    };
    send_empty(client.put(url).header(ACCEPT, "application/json")).await
}

fn print_outcome(json: bool, outcome: &str, message: &str) -> anyhow::Result<()> {
    if json {
        print_json(&serde_json::json!({ "ok": outcome }))
    } else {
        eprintln!("{message}");
        Ok(())
    }
}

fn capitalize(value: &str) -> String {
    let mut chars = value.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().collect::<String>() + chars.as_str()
    })
}

async fn upgrade(
    client_startup: &ClientStartup,
    api_url: &str,
    execution_id: ExecutionId,
    skip_determinism_check: bool,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let summary = fetch_execution_status_json(&client, api_url, &execution_id).await?;
    let ffqn = summary.ffqn;
    let old_digest = summary.component_digest;

    // Step 2: find the component that currently exports this ffqn.
    let components: Vec<ComponentConfig> = send_json(
        client
            .get(format!("{api_url}/v1/components"))
            .header(ACCEPT, "application/json")
            .query(&[("ffqn", ffqn.to_string())]),
    )
    .await
    .context("failed to list components")?;

    let new_digest = match components.as_slice() {
        [] => bail!("no component in the active deployment exports `{ffqn}`"),
        [component] => component.component_id.component_digest.clone(),
        _ => bail!(
            "multiple components export `{ffqn}`: {:?}",
            components
                .iter()
                .map(|c| &c.component_id.name)
                .collect::<Vec<_>>()
        ),
    };

    if old_digest == new_digest {
        return print_outcome(
            json,
            "already_up_to_date",
            &format!("Already up to date ({old_digest})"),
        );
    }

    eprintln!("Upgrading from {old_digest} to {new_digest}");

    send_empty(
        client
            .put(format!("{api_url}/v1/executions/{execution_id}/upgrade"))
            .header(ACCEPT, "application/json")
            .json(&ExecutionUpgradePayload {
                old: old_digest,
                new: new_digest,
                skip_determinism_check,
            }),
    )
    .await
    .context("upgrade failed")?;

    print_outcome(json, "upgraded", "Upgraded")
}

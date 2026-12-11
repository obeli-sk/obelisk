use super::output::{print_json, print_value};
use crate::args::{self, DeploymentSource};
use crate::client::{ClientStartup, send_bytes, send_json};
use crate::config::deployment::sanitize_deployment_relative_path;
use crate::config::deployment::{
    DeploymentManifestFile, PreparedDeploymentManifest, prepare_deployment_manifest_from_disk,
};
use anyhow::{Context as _, bail};
use concepts::prefixed_ulid::DeploymentId;
use http::header::{ACCEPT, CONTENT_TYPE, IF_MATCH};
use rest_types::deployment::{
    DeploymentByDigestResponse, DeploymentRecordSer, DeploymentStateSer, DeploymentStatusSer,
    DeploymentSubmitPayload, DeploymentSwitchPayload, MissingRuntimeConfigErrorBody,
    SubmitPackageErrorBody,
};
use rest_types::server::ServerInfoResponse;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Output of `deployment prepare`.
#[derive(Serialize)]
struct PreparedDeploymentJson {
    digest: String,
    deployment_toml: String,
    files: Vec<PreparedDeploymentFileJson>,
}

#[derive(Serialize)]
struct PreparedDeploymentFileJson {
    path: String,
    digest: String,
}

impl args::Deployment {
    pub(crate) async fn run(self, client_startup: ClientStartup) -> Result<(), anyhow::Error> {
        let api_url = client_startup.api_url();
        match self {
            args::Deployment::Submit(args::DeploymentSubmit {
                file,
                empty,
                allow_unavailable_runtime_config,
                description,
                deployment_id,
                json,
            }) => {
                let id = submit_deployment(
                    &client_startup,
                    api_url,
                    file.map(DeploymentSource::File),
                    empty,
                    allow_unavailable_runtime_config,
                    description,
                    deployment_id,
                )
                .await?;
                print_value(&id, json)
            }

            args::Deployment::Enqueue {
                source,
                empty,
                allow_unavailable_runtime_config,
                description,
                deployment_id,
                json,
            } => {
                let id = submit_deployment(
                    &client_startup,
                    api_url,
                    source,
                    empty,
                    true,
                    description,
                    deployment_id,
                )
                .await?;
                switch_deployment(
                    &client_startup,
                    api_url,
                    id,
                    allow_unavailable_runtime_config,
                    SwitchCommand::Enqueue,
                )
                .await?;
                print_value(&id, json)
            }

            args::Deployment::Apply {
                source,
                empty,
                description,
                deployment_id,
                json,
            } => {
                let id = submit_deployment(
                    &client_startup,
                    api_url,
                    source,
                    empty,
                    false,
                    description,
                    deployment_id,
                )
                .await?;
                switch_deployment(&client_startup, api_url, id, false, SwitchCommand::Apply)
                    .await?;
                print_value(&id, json)
            }

            args::Deployment::List(args::DeploymentList { json }) => {
                let client = client_startup.web_api_client()?;
                let deployments: Vec<DeploymentStateSer> = send_json(
                    client
                        .get(format!("{api_url}/v1/deployments"))
                        .header(ACCEPT, "application/json"),
                )
                .await?;

                if json {
                    return print_json(&deployments);
                }
                if deployments.is_empty() {
                    eprintln!("No deployments found.");
                    return Ok(());
                }

                if client_startup.detailed_output() {
                    eprintln!(
                        "{:<32}  {:<12}  {:<19}  {:<19}  DESCRIPTION",
                        "ID", "STATUS", "CREATED_AT", "LAST_ACTIVE_AT"
                    );
                } else {
                    eprintln!("{:<32}  {:<12}  DESCRIPTION", "ID", "STATUS");
                }
                for dep in deployments {
                    let id = dep.deployment_id;
                    let status = format_status(&dep.status);
                    let created = dep.created_at.strftime("%Y-%m-%d %H:%M:%S");
                    let last_active = dep
                        .last_active_at
                        .map(|t| t.strftime("%Y-%m-%d %H:%M:%S").to_string())
                        .unwrap_or_default();
                    if client_startup.detailed_output() {
                        eprintln!(
                            "{id:<32}  {status:<12}  {created:<19}  {last_active:<19}  {}",
                            dep.description.unwrap_or_default()
                        );
                    } else {
                        eprintln!(
                            "{id:<32}  {status:<12}  {}",
                            dep.description.unwrap_or_default()
                        );
                    }
                }
                Ok(())
            }

            args::Deployment::Active(args::DeploymentActive { json }) => {
                let client = client_startup.web_api_client()?;
                let info: ServerInfoResponse = send_json(
                    client
                        .get(format!("{api_url}/v1/info"))
                        .header(ACCEPT, "application/json"),
                )
                .await?;
                print_value(&info.deployment_id, json)
            }

            args::Deployment::Show(args::DeploymentShow { id, file, json }) => {
                let client = client_startup.web_api_client()?;
                let dep: DeploymentRecordSer = send_json(
                    client
                        .get(format!("{api_url}/v1/deployments/{id}"))
                        .header(ACCEPT, "application/json")
                        .query(&[("include_generated_metadata", "true")]),
                )
                .await?;
                let deployment_toml = dep.deployment_toml;

                if let Some(file) = file {
                    // Normalize the requested path the same way `pull` writes it, so a
                    // `./scripts/x` or `scripts//x` still matches the stored ref path.
                    let rel = sanitize_deployment_relative_path(&file)
                        .with_context(|| format!("invalid source path `{file}`"))?;
                    let file_ref = dep.files.iter().find(|f| f.path == rel).with_context(|| {
                        format!("deployment {id} has no deployment-owned source file `{rel}`")
                    })?;
                    let bytes = fetch_file(&client, api_url, &file_ref.digest).await?;
                    print!("{}", String::from_utf8_lossy(&bytes));
                    return Ok(());
                }

                if json {
                    // The manifest is the source of truth; render it as JSON for tooling.
                    let value: toml::Value = toml::from_str(&deployment_toml)
                        .context("cannot parse stored deployment manifest")?;
                    println!("{}", serde_json::to_string_pretty(&value)?);
                    return Ok(());
                }

                print!("{deployment_toml}");
                Ok(())
            }

            args::Deployment::Pull(args::DeploymentPull {
                id,
                output,
                force,
                include_generated_metadata,
            }) => {
                let id = if let Some(id) = id {
                    id
                } else {
                    let client = client_startup.web_api_client()?;
                    let info: ServerInfoResponse = send_json(
                        client
                            .get(format!("{api_url}/v1/info"))
                            .header(ACCEPT, "application/json"),
                    )
                    .await?;
                    let id: DeploymentId = info.deployment_id.parse().with_context(|| {
                        format!("invalid deployment ID `{}`", info.deployment_id)
                    })?;
                    eprintln!("Pulling active deployment {id}");
                    id
                };
                let output_dir = output.unwrap_or_else(|| PathBuf::from("."));
                pull_deployment(
                    &client_startup,
                    id,
                    &output_dir,
                    force,
                    include_generated_metadata,
                )
                .await
            }

            args::Deployment::Digest(args::DeploymentDigest { source, json }) => {
                let digest = match source {
                    DeploymentSource::File(path) => prepare_deployment_manifest_from_disk(&path)
                        .await?
                        .digest
                        .to_string(),
                    DeploymentSource::Id(id) => {
                        let client = client_startup.web_api_client()?;
                        let dep: DeploymentRecordSer = send_json(
                            client
                                .get(format!("{api_url}/v1/deployments/{id}"))
                                .header(ACCEPT, "application/json"),
                        )
                        .await?;
                        dep.digest
                    }
                };
                print_value(&digest, json)
            }
            args::Deployment::Prepare(args::DeploymentPrepare { file }) => {
                let PreparedDeploymentManifest {
                    deployment_toml,
                    digest,
                    files,
                } = prepare_deployment_manifest_from_disk(&file).await?;
                print_json(&PreparedDeploymentJson {
                    digest: digest.to_string(),
                    deployment_toml,
                    files: files
                        .into_iter()
                        .map(|file| PreparedDeploymentFileJson {
                            path: file.path,
                            digest: file.digest.to_string(),
                        })
                        .collect(),
                })
            }

            // `deployment verify` is dispatched through the local verification path in `main`.
            args::Deployment::Verify(_) => unreachable!("handled in main before ClientStartup"),
        }
    }
}

/// Write the deployment manifest and its source files into `output_dir`.
pub(crate) async fn pull_deployment(
    client_startup: &ClientStartup,
    id: DeploymentId,
    output_dir: &Path,
    force: bool,
    include_generated_metadata: bool,
) -> anyhow::Result<()> {
    let api_url = client_startup.api_url();
    let client = client_startup.web_api_client()?;
    let dep: DeploymentRecordSer = send_json(
        client
            .get(format!("{api_url}/v1/deployments/{id}"))
            .header(ACCEPT, "application/json")
            .query(&[(
                "include_generated_metadata",
                include_generated_metadata.to_string(),
            )]),
    )
    .await?;
    let deployment_toml = dep.deployment_toml;

    tokio::fs::create_dir_all(output_dir)
        .await
        .with_context(|| format!("cannot create output directory {output_dir:?}"))?;

    let toml_path = output_dir.join("deployment.toml");
    write_new_file(&toml_path, deployment_toml.as_bytes(), force).await?;
    let file_count = dep.files.len();
    for file_ref in &dep.files {
        // Defensively re-validate the relative path so a malformed stored
        // manifest can never write outside the output directory.
        let rel = sanitize_deployment_relative_path(&file_ref.path)
            .with_context(|| format!("refusing to write unsafe source path `{}`", file_ref.path))?;
        let path = output_dir.join(&rel);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("cannot create source directory {parent:?}"))?;
        }
        let bytes = fetch_file(&client, api_url, &file_ref.digest).await?;
        write_new_file(&path, &bytes, force).await?;
    }
    eprintln!(
        "Wrote {} ({file_count} source file{}) for deployment {id}",
        toml_path.display(),
        if file_count == 1 { "" } else { "s" }
    );
    Ok(())
}

/// Write `contents` to `path`. Refuses to overwrite an existing file unless `force`.
pub(crate) async fn write_new_file(
    path: &std::path::Path,
    contents: &[u8],
    force: bool,
) -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt as _;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create(true) // allow creating new files
        .truncate(true) // truncate when overwriting is permitted
        .create_new(!force) // when set, only new-file creation is allowed (no overwrite)
        .open(path)
        .await
        .with_context(|| {
            format!(
                "cannot open {path:?} for writing{}",
                if force { "" } else { ", try using `--force`" }
            )
        })?;
    file.write_all(contents)
        .await
        .with_context(|| format!("cannot write {path:?}"))?;
    // tokio finishes writes on a blocking thread; without this, a reader can still see the file
    // empty after this function returns.
    file.flush()
        .await
        .with_context(|| format!("cannot write {path:?}"))?;
    Ok(())
}

/// Return an existing source ID, reuse matching active content, or submit a new deployment.
async fn submit_deployment(
    client_startup: &ClientStartup,
    api_url: &str,
    source: Option<DeploymentSource>,
    empty: bool,
    allow_unavailable_runtime_config: bool,
    description: Option<String>,
    deployment_id: Option<DeploymentId>,
) -> anyhow::Result<DeploymentId> {
    assert_ne!(source.is_some(), empty);
    let prepared = match source {
        Some(DeploymentSource::Id(id)) => {
            if description.is_some() {
                bail!("--description cannot be used with an existing deployment ID");
            }
            if deployment_id.is_some() {
                bail!("--deployment-id cannot be used with an existing deployment ID source");
            }
            return Ok(id);
        }
        Some(DeploymentSource::File(path)) => prepare_deployment_manifest_from_disk(&path).await?,
        None => prepare_manifest_from_file_or_empty(None, empty).await?,
    };
    submit_prepared(
        client_startup,
        api_url,
        prepared,
        allow_unavailable_runtime_config,
        description,
        deployment_id,
    )
    .await
}

pub(super) async fn submit_prepared(
    client_startup: &ClientStartup,
    api_url: &str,
    prepared: PreparedDeploymentManifest,
    allow_unavailable_runtime_config: bool,
    description: Option<String>,
    deployment_id: Option<DeploymentId>,
) -> anyhow::Result<DeploymentId> {
    let deployment_id = match deployment_id {
        Some(id) => Some(id),
        None => find_deployment_by_digest(client_startup, api_url, &prepared).await?,
    };
    let id = upload_and_submit_manifest(
        client_startup,
        api_url,
        prepared,
        allow_unavailable_runtime_config,
        description,
        deployment_id,
    )
    .await?;
    eprintln!("Submitted as {id}");
    Ok(id)
}

/// Find the deployment storing the prepared content, so that resubmitting it refreshes that
/// deployment instead of conflicting on the unique digest.
async fn find_deployment_by_digest(
    client_startup: &ClientStartup,
    api_url: &str,
    prepared: &PreparedDeploymentManifest,
) -> anyhow::Result<Option<DeploymentId>> {
    // backcompat: 0.43.0-rc.15 servers lack this endpoint and answer 404 too.
    let response = client_startup
        .web_api_client()?
        .get(format!(
            "{api_url}/v1/deployment-digests/{}",
            prepared.digest
        ))
        .header(ACCEPT, "application/json")
        .send()
        .await?;
    if response.status() == http::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let found: DeploymentByDigestResponse = response.error_for_status()?.json().await?;
    eprintln!("Deployment content matches {}", found.deployment_id);
    Ok(Some(found.deployment_id))
}

/// Submit the enriched manifest without file blobs, upload each file the server reports
/// missing via `PUT /v1/files/{digest}`, then submit again. The requested TOML is identical on
/// every attempt. A file the GC reclaimed between upload and submit is reported missing again.
pub(super) async fn upload_and_submit_manifest(
    client_startup: &ClientStartup,
    api_url: &str,
    prepared: PreparedDeploymentManifest,
    allow_unavailable_runtime_config: bool,
    description: Option<String>,
    deployment_id: Option<DeploymentId>,
) -> anyhow::Result<DeploymentId> {
    const MAX_UPLOAD_ROUNDS: usize = 3;
    let client = client_startup.web_api_client()?;
    let deployment_id = deployment_id.unwrap_or_else(DeploymentId::generate);
    let mut attached = Vec::new();
    let mut rounds = 0;
    loop {
        let missing = match submit_attempt(
            &client,
            api_url,
            &prepared,
            allow_unavailable_runtime_config,
            description.as_deref(),
            deployment_id,
            &attached,
        )
        .await?
        {
            SubmitAttempt::Stored(id) => return Ok(id),
            SubmitAttempt::Missing(digests) => digests,
        };
        if !attached.is_empty() || rounds == MAX_UPLOAD_ROUNDS {
            bail!(
                "server is still missing {} file blob(s) after upload: {}",
                missing.len(),
                missing.join(", ")
            );
        }
        rounds += 1;
        let files: Vec<_> = prepared
            .files
            .iter()
            .filter(|file| missing.contains(&file.digest.to_string()))
            .collect();
        crate::client::trace(format_args!(
            "Server is missing {} of {} file(s), {} bytes total",
            files.len(),
            prepared.files.len(),
            files.iter().map(|file| file.bytes.len()).sum::<usize>()
        ));
        if !upload_files(&client, api_url, &files).await? {
            // backcompat: 0.43.0-rc.10 servers lack `PUT /v1/files/{digest}`; attach blobs to the submit.
            crate::client::trace(
                "Server does not accept file uploads, attaching files to the submit",
            );
            attached = files;
        }
    }
}

/// Upload each file separately. Returns `false` if the server has no upload endpoint.
async fn upload_files(
    client: &crate::client::HttpClient,
    api_url: &str,
    files: &[&DeploymentManifestFile],
) -> anyhow::Result<bool> {
    for file in files {
        crate::client::trace(format_args!(
            "Uploading {} ({} bytes, {})",
            file.path,
            file.bytes.len(),
            file.digest
        ));
        let response = client
            .put(format!("{api_url}/v1/files/{}", file.digest))
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(file.bytes.clone())
            .send()
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::METHOD_NOT_ALLOWED {
            return Ok(false);
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            bail!(
                "cannot upload {}: server returned {status}: {body}",
                file.path
            );
        }
    }
    Ok(true)
}

enum SubmitAttempt {
    Stored(DeploymentId),
    /// Digests the server is missing; the deployment was not stored.
    Missing(Vec<String>),
}

/// One submit request. A conflict carrying only `missing_files` becomes `Missing`.
async fn submit_attempt(
    client: &crate::client::HttpClient,
    api_url: &str,
    prepared: &PreparedDeploymentManifest,
    allow_unavailable_runtime_config: bool,
    description: Option<&str>,
    deployment_id: DeploymentId,
    files: &[&DeploymentManifestFile],
) -> anyhow::Result<SubmitAttempt> {
    let url = format!("{api_url}/v1/deployments/{deployment_id}");
    let request = if files.is_empty() {
        client
            .put(url)
            .header(ACCEPT, "application/json")
            .json(&DeploymentSubmitPayload {
                deployment_toml: prepared.deployment_toml.clone(),
                description: description.map(str::to_string),
                allow_unavailable_runtime_config,
            })
    } else {
        let mut form = reqwest::multipart::Form::new()
            .text("deployment_toml", prepared.deployment_toml.clone())
            .text(
                "allow_unavailable_runtime_config",
                allow_unavailable_runtime_config.to_string(),
            );
        if let Some(description) = description {
            form = form.text("description", description.to_string());
        }
        for file in files {
            form = form.part(
                file.digest.to_string(),
                reqwest::multipart::Part::bytes(file.bytes.clone()).file_name(file.path.clone()),
            );
        }
        client
            .put(url)
            .header(ACCEPT, "application/json")
            .multipart(form)
    };
    let response = request.send().await?;
    let status = response.status();
    if status.is_success() {
        return Ok(SubmitAttempt::Stored(deployment_id));
    }
    let body = response.bytes().await.unwrap_or_default();
    // An ID or content conflict is a `409` with generic error JSON, reported below.
    if status == reqwest::StatusCode::CONFLICT
        && let Ok(detail) = serde_json::from_slice::<SubmitPackageErrorBody>(&body)
    {
        let only_missing = detail.unexpected_files.is_empty()
            && detail.digest_mismatches.is_empty()
            && detail.oversized_files.is_empty()
            && detail.missing_digest_fields.is_empty()
            && !detail.missing_files.is_empty();
        if only_missing {
            return Ok(SubmitAttempt::Missing(
                detail
                    .missing_files
                    .iter()
                    .filter_map(|issue| issue.digest.clone())
                    .collect(),
            ));
        }
        bail!(
            "deployment submit rejected: {}",
            format_submit_detail(&detail)
        );
    }
    // backcompat: 0.41 servers return generic error JSON, which falls through unchanged below.
    if let Ok(detail) = serde_json::from_slice::<MissingRuntimeConfigErrorBody>(&body)
        && matches!(
            detail.error.as_str(),
            "missing_runtime_config" | "unregistered_secrets"
        )
    {
        let missing = crate::command::server::MissingRuntimeConfigError {
            public_env: detail.public_env.into_iter().collect(),
            optional_public_env: detail.optional_public_env.into_iter().collect(),
            required_public_env: detail.required_public_env.into_iter().collect(),
            secrets: detail.secrets.into_iter().collect(),
            optional_secrets: detail.optional_secrets.into_iter().collect(),
            unset_secrets: detail.unset_secrets.into_iter().collect(),
        };
        bail!("deployment rejected by the server: {missing}");
    }
    bail!(
        "server returned {status}: {}",
        String::from_utf8_lossy(&body)
    )
}

fn format_submit_detail(detail: &SubmitPackageErrorBody) -> String {
    let mut lines = Vec::new();
    for issue in &detail.missing_digest_fields {
        lines.push(format!("missing content_digest at {}", issue.field_path));
    }
    for issue in &detail.missing_files {
        lines.push(format!(
            "missing file at {} ({})",
            issue.field_path, issue.message
        ));
    }
    for issue in &detail.unexpected_files {
        lines.push(format!("unexpected file {}", issue.field_path));
    }
    for mismatch in &detail.digest_mismatches {
        lines.push(format!(
            "digest mismatch for {}: supplied {}, actual {}",
            mismatch.file.field_path, mismatch.supplied_digest, mismatch.actual_digest
        ));
    }
    for issue in &detail.oversized_files {
        lines.push(format!("oversized file {}", issue.field_path));
    }
    lines.join("; ")
}

/// Fetch a deployment file blob from the server's content-addressed store.
async fn fetch_file(
    client: &crate::client::HttpClient,
    api_url: &str,
    digest: &str,
) -> anyhow::Result<bytes::Bytes> {
    send_bytes(client.get(format!("{api_url}/v1/files/{digest}")))
        .await
        .with_context(|| format!("cannot fetch deployment file `{digest}`"))
}

async fn switch_deployment(
    client_startup: &ClientStartup,
    api_url: &str,
    id: DeploymentId,
    allow_unavailable_runtime_config: bool,
    command: SwitchCommand,
) -> anyhow::Result<()> {
    #[derive(Deserialize)]
    struct SwitchResponse {
        ok: String,
    }
    let client = client_startup.web_api_client()?;
    // Pin the switch to the state observed now so that a repeated request cannot override a
    // switch made in the meantime.
    let info: ServerInfoResponse = send_json(
        client
            .get(format!("{api_url}/v1/info"))
            .header(ACCEPT, "application/json"),
    )
    .await?;
    let response: SwitchResponse = send_json(
        client
            .put(format!("{api_url}/v1/deployments/{id}/switch"))
            .header(ACCEPT, "application/json")
            .header(
                IF_MATCH,
                format!("\"{}:{}\"", info.node_run_id, info.switch_count),
            )
            .json(&DeploymentSwitchPayload {
                allow_unavailable_runtime_config,
                apply: command == SwitchCommand::Apply,
            }),
    )
    .await?;

    match (command, response.ok.as_str()) {
        (SwitchCommand::Apply, "switched") => {
            eprintln!("Applied successfully.");
        }
        (SwitchCommand::Apply, "restart_required") => {
            bail!("Could not apply immediately; deployment enqueued. Restart the server to apply.");
        }
        (SwitchCommand::Enqueue, "switched") => {
            eprintln!("Deployment already active; it will remain active after restart.");
        }
        (SwitchCommand::Enqueue, "restart_required") => {
            eprintln!("Deployment enqueued. Restart the server to apply.");
        }
        (_, outcome) => bail!("unexpected outcome from server: {outcome}"),
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwitchCommand {
    Apply,
    Enqueue,
}

async fn prepare_manifest_from_file_or_empty(
    file: Option<std::path::PathBuf>,
    empty: bool,
) -> anyhow::Result<PreparedDeploymentManifest> {
    assert_ne!(file.is_some(), empty);
    if let Some(path) = file {
        prepare_deployment_manifest_from_disk(&path).await
    } else {
        Ok(PreparedDeploymentManifest::empty())
    }
}

fn format_status(status: &DeploymentStatusSer) -> &'static str {
    match status {
        DeploymentStatusSer::Inactive => "Inactive",
        DeploymentStatusSer::Enqueued => "Enqueued",
        DeploymentStatusSer::Active => "Active",
    }
}

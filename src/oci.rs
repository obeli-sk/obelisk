use crate::args::TomlComponentType;
use crate::config::deployment::{AllowedHostToml, DurationConfig, JsParamToml, OCI_SCHEMA_PREFIX};
use crate::config::{
    content_digest_to_js_file, content_digest_to_js_graph_file, content_digest_to_wasm_file,
};
use crate::javascript::graph::JsGraph;
use anyhow::{Context, bail, ensure};
use concepts::{ContentDigest, FunctionFqn, component_id::Digest};
use http::HeaderValue;
use oci_client::{
    Reference,
    client::ImageLayer,
    errors::{OciDistributionError, OciErrorCode},
    manifest::{OciDescriptor, OciImageManifest, OciManifest},
};
use oci_wasm::{ToConfig, WASM_MANIFEST_MEDIA_TYPE, WasmClient, WasmConfig};
use olpc_cjson::CanonicalFormatter;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    future::Future,
    io::ErrorKind,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};
use tokio::io::AsyncWriteExt;
use tracing::{debug, info, instrument, warn};
use utils::{sha256sum::calculate_sha256_file, wasm_tools::WasmComponent};

pub const METADATA_ANNOTATION_KEY: &str = "obelisk.component_metadata:0.2.0";
/// OCI manifest annotation carrying a WASM component's backtrace sources as JSON
/// `{"files": {frame_key: source}}`, keyed like the deployment's `backtrace.sources`.
pub const BACKTRACE_SOURCES_ANNOTATION_KEY: &str = "obelisk.backtrace_sources:0";
/// Media type for the single OCI layer of a JS component image.
/// The layer contains the UTF-8 JavaScript source code (the `.js` file content).
pub const JS_LAYER_MEDIA_TYPE: &str = "application/vnd.obelisk.js.v0+javascript";
/// Media type for the single OCI layer of a multi-file JS component image.
/// The layer is the canonical JSON `{"entry": ..., "files": {path: source}}` of the module graph.
pub const JS_GRAPH_LAYER_MEDIA_TYPE: &str = "application/vnd.obelisk.js-graph.v0+json";
/// Media type for the single OCI layer of an exec activity image.
/// The layer contains the UTF-8 script source (the `inline` content, including the shebang line).
pub const EXEC_LAYER_MEDIA_TYPE: &str = "application/vnd.obelisk.exec.v0";
struct LayerWithAnnotations {
    layer_content_digest: ContentDigest,
    layer: OciDescriptor,
    metadata_digest: String,
    manifest_annotations: Option<BTreeMap<String, String>>,
}

/// OCI manifest annotation carrying all component metadata.
/// Each variant carries exactly the fields that apply to that component type.
#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
#[serde(tag = "component_type")]
pub enum ComponentMetadataAnnotation {
    #[serde(rename = "activity_wasm")]
    ActivityWasm {
        env_vars: Vec<String>,
        allowed_hosts: Vec<AllowedHostToml>,
        lock_duration: Option<DurationConfig>,
    },
    #[serde(rename = "activity_js")]
    ActivityJs {
        env_vars: Vec<String>,
        allowed_hosts: Vec<AllowedHostToml>,
        lock_duration: Option<DurationConfig>,
        ffqn: FunctionFqn,
        #[serde(default)]
        params: Vec<JsParamToml>,
        return_type: Option<String>,
    },
    #[serde(rename = "workflow_wasm")]
    WorkflowWasm {},
    #[serde(rename = "workflow_js")]
    WorkflowJs {
        lock_duration: Option<DurationConfig>,
        ffqn: FunctionFqn,
        #[serde(default)]
        params: Vec<JsParamToml>,
        return_type: Option<String>,
    },
    #[serde(rename = "activity_exec")]
    ActivityExec {
        env_vars: Vec<String>,
        lock_duration: Option<DurationConfig>,
        ffqn: FunctionFqn,
        #[serde(default)]
        params: Vec<JsParamToml>,
        return_type: Option<String>,
        max_output_bytes: u64,
        #[serde(default)]
        exposed_secrets: Vec<crate::config::deployment::SecretRef>,
        #[serde(default)]
        params_via_stdin: bool,
    },
    #[serde(rename = "webhook_endpoint_wasm")]
    WebhookEndpointWasm {
        env_vars: Vec<String>,
        allowed_hosts: Vec<AllowedHostToml>,
    },
    #[serde(rename = "webhook_endpoint_js")]
    WebhookEndpointJs {
        env_vars: Vec<String>,
        allowed_hosts: Vec<AllowedHostToml>,
    },
}

impl ComponentMetadataAnnotation {
    pub fn component_type(&self) -> TomlComponentType {
        match self {
            Self::ActivityWasm { .. } => TomlComponentType::ActivityWasm,
            Self::ActivityJs { .. } => TomlComponentType::ActivityJs,
            Self::ActivityExec { .. } => TomlComponentType::ActivityExec,
            Self::WorkflowWasm { .. } => TomlComponentType::WorkflowWasm,
            Self::WorkflowJs { .. } => TomlComponentType::WorkflowJs,
            Self::WebhookEndpointWasm { .. } => TomlComponentType::WebhookEndpointWasm,
            Self::WebhookEndpointJs { .. } => TomlComponentType::WebhookEndpointJs,
        }
    }
}

/// Backtrace sources of a WASM component image, see [`BACKTRACE_SOURCES_ANNOTATION_KEY`].
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct BacktraceSources {
    pub(crate) files: BTreeMap<String, String>,
}

pub(crate) struct WasmCacheResult {
    pub(crate) content_digest: ContentDigest,
    pub(crate) wasm_path: PathBuf,
    pub(crate) manifest_digest: String,
    pub(crate) backtrace_sources: BacktraceSources,
}

pub(crate) struct JsCacheResult {
    pub(crate) js_path: PathBuf,
    pub(crate) manifest_digest: String,
    /// The cached file is an encoded [`JsGraph`] rather than a single source.
    pub(crate) graph: bool,
}

/// What `push_js` uploads: a single source keeps the original layer so older servers can pull it.
pub(crate) enum JsPushSource {
    Single(String),
    Graph(JsGraph),
}

pub(crate) struct ExecCacheResult {
    pub(crate) content_digest: ContentDigest,
    pub(crate) exec_path: PathBuf,
    pub(crate) manifest_digest: String,
}

const OCI_CLIENT_RETRIES: u64 = 10;

// Content of this file is a sha sum of the downloaded WASM file.
fn digest_to_metadata_file(metadata_dir: &Path, metadata_file: &Digest) -> PathBuf {
    metadata_dir.join(format!("{}.txt", metadata_file.with_infix("_")))
}

/// Suffix of the backtrace sources file, a sibling of the manifest's `.txt` metadata file.
pub(crate) const BACKTRACE_SOURCES_FILE_SUFFIX: &str = ".backtrace.json";

// Backtrace sources annotation of the manifest, written for every pulled WASM image.
fn digest_to_backtrace_sources_file(metadata_dir: &Path, manifest_digest: &Digest) -> PathBuf {
    metadata_dir.join(format!(
        "{}{BACKTRACE_SOURCES_FILE_SUFFIX}",
        manifest_digest.with_infix("_")
    ))
}

pub(crate) async fn verify_cached_file(
    path: &Path,
    content_digest: &ContentDigest,
) -> Result<(), ()> {
    match calculate_sha256_file(&path).await {
        Ok(actual_digest) if actual_digest == *content_digest => Ok(()),
        Ok(wrong_digest) => {
            warn!(
                "Wrong digest for {path:?}, deleting the file. Expected: {content_digest}, actual: {wrong_digest}"
            );
            let _ = tokio::fs::remove_file(path).await;
            Err(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Err(()),
        Err(err) => {
            warn!("Cannot calculate digest for {path:?}, deleting the file - {err:?}");
            let _ = tokio::fs::remove_file(path).await;
            Err(())
        }
    }
}

#[instrument(skip_all, fields(image = image.to_string()) err)]
pub(crate) async fn pull_to_cache_dir(
    image: &Reference,
    wasm_cache_dir: &Path,
    metadata_dir: &Path,
) -> Result<WasmCacheResult, anyhow::Error> {
    let client = WasmClientWithRetry::new(OCI_CLIENT_RETRIES);
    let auth = get_oci_auth(image)?;
    // Happy path: image's metadata digest mapping.txt -> content digest -> file -> verify hash
    // Recoverable errors, like reading inconsistent data, will be ignored. Image will be downloaded again.
    if let Some(manifest_digest) = image.digest()
        && let Ok(metadata_digest) = Digest::from_str(manifest_digest)
        && let metadata_file = digest_to_metadata_file(metadata_dir, &metadata_digest)
        && let Ok(content) = tokio::fs::read_to_string(&metadata_file).await
        && let Ok(content_digest) = ContentDigest::from_str(&content)
        && let wasm_path = content_digest_to_wasm_file(wasm_cache_dir, &content_digest)
        && let Ok(sources) = tokio::fs::read_to_string(digest_to_backtrace_sources_file(
            metadata_dir,
            &metadata_digest,
        ))
        .await
        && let Ok(backtrace_sources) = serde_json::from_str(&sources)
        && let Ok(()) = verify_cached_file(&wasm_path, &content_digest).await
    {
        return Ok(WasmCacheResult {
            content_digest,
            wasm_path,
            manifest_digest: manifest_digest.to_string(),
            backtrace_sources,
        });
    }
    // The mapping file will be recreated. We need to fetch metadata anyway for `layer`
    // and use that as the source of truth.

    info!("Fetching metadata");
    let (layer, content_digest, manifest_digest, backtrace_sources) = {
        let LayerWithAnnotations {
            layer_content_digest,
            layer,
            metadata_digest,
            manifest_annotations,
        } = client
            .pull_manifest_and_config_with_retry(image, &auth)
            .await?;
        debug!("Fetched manifest digest {metadata_digest}");
        if let Some(specified) = image.digest() {
            ensure!(
                specified == metadata_digest,
                "manifest digest specified in {image} must be respected by the oci client, got {metadata_digest}"
            );
        }
        let backtrace_sources = extract_backtrace_sources(manifest_annotations.as_ref())?;
        // Create new files in the metadata directory.
        let parsed_digest = Digest::from_str(&metadata_digest)?;
        tokio::fs::write(
            digest_to_backtrace_sources_file(metadata_dir, &parsed_digest),
            serde_json::to_string(&backtrace_sources)?,
        )
        .await?;
        let metadata_file = digest_to_metadata_file(metadata_dir, &parsed_digest);
        debug!("Writing WASM digest {layer_content_digest} to metadata file {metadata_file:?}");
        tokio::fs::write(&metadata_file, layer_content_digest.to_string()).await?;
        (
            layer,
            layer_content_digest,
            metadata_digest,
            backtrace_sources,
        )
    };
    let result = |wasm_path| WasmCacheResult {
        content_digest: content_digest.clone(),
        wasm_path,
        manifest_digest: manifest_digest.clone(),
        backtrace_sources: backtrace_sources.clone(),
    };
    let wasm_path = content_digest_to_wasm_file(wasm_cache_dir, &content_digest);
    if let Ok(()) = verify_cached_file(&wasm_path, &content_digest).await {
        return Ok(result(wasm_path));
    }
    pull_blob_to_file(
        client.client.as_ref(),
        image,
        &wasm_path,
        &layer,
        &content_digest,
        "image",
    )
    .await
    .with_context(|| format!("Unable to pull image {image}"))?;

    Ok(result(wasm_path))
}

/// Pull a JS image from OCI to the local JS cache directory.
#[instrument(skip_all, fields(image = image.to_string()) err)]
pub(crate) async fn pull_js_to_cache(
    image: &Reference,
    js_cache_dir: &Path,
    metadata_dir: &Path,
) -> Result<JsCacheResult, anyhow::Error> {
    let auth = get_oci_auth(image)?;
    let raw_client = oci_client::Client::default();

    // Happy path: manifest digest → content digest → cached file
    if let Some(manifest_digest) = image.digest()
        && let Ok(meta_digest) = Digest::from_str(manifest_digest)
        && let metadata_file = digest_to_metadata_file(metadata_dir, &meta_digest)
        && let Ok(content) = tokio::fs::read_to_string(&metadata_file).await
        && let Ok(content_digest) = ContentDigest::from_str(&content)
    {
        for (js_path, graph) in [
            (
                content_digest_to_js_file(js_cache_dir, &content_digest),
                false,
            ),
            (
                content_digest_to_js_graph_file(js_cache_dir, &content_digest),
                true,
            ),
        ] {
            if let Ok(()) = verify_cached_file(&js_path, &content_digest).await {
                return Ok(JsCacheResult {
                    js_path,
                    manifest_digest: manifest_digest.to_string(),
                    graph,
                });
            }
        }
    }

    info!("Fetching JS metadata");
    let (manifest, manifest_digest, _config_str) = retry(
        || raw_client.pull_manifest_and_config(image, &auth),
        OCI_CLIENT_RETRIES,
        "calling pull_manifest_and_config for JS",
    )
    .await?;

    if let Some(specified) = image.digest() {
        ensure!(
            specified == manifest_digest,
            "manifest digest specified in {image} must be respected by the oci client, got {manifest_digest}"
        );
    }

    let layer = manifest
        .layers
        .into_iter()
        .next()
        .context("JS OCI image must have exactly one layer")?;
    let graph = match layer.media_type.as_str() {
        JS_LAYER_MEDIA_TYPE => false,
        JS_GRAPH_LAYER_MEDIA_TYPE => true,
        other => bail!(
            "expected JS layer media type {JS_LAYER_MEDIA_TYPE} or {JS_GRAPH_LAYER_MEDIA_TYPE}, got {other}"
        ),
    };
    let content_digest =
        ContentDigest::from_str(&layer.digest).context("JS layer digest must be well-formed")?;

    let metadata_file = digest_to_metadata_file(metadata_dir, &Digest::from_str(&manifest_digest)?);
    debug!("Writing JS digest {content_digest} to metadata file {metadata_file:?}");
    tokio::fs::write(&metadata_file, content_digest.to_string()).await?;

    let js_path = if graph {
        content_digest_to_js_graph_file(js_cache_dir, &content_digest)
    } else {
        content_digest_to_js_file(js_cache_dir, &content_digest)
    };
    if let Ok(()) = verify_cached_file(&js_path, &content_digest).await {
        return Ok(JsCacheResult {
            js_path,
            manifest_digest,
            graph,
        });
    }

    let layer_desc = OciDescriptor {
        digest: layer.digest,
        size: layer.size,
        media_type: layer.media_type,
        ..Default::default()
    };
    pull_blob_to_file(
        &raw_client,
        image,
        &js_path,
        &layer_desc,
        &content_digest,
        "JS source",
    )
    .await
    .with_context(|| format!("Unable to pull JS image {image}"))?;

    Ok(JsCacheResult {
        js_path,
        manifest_digest,
        graph,
    })
}

/// Pull an exec script image from OCI to the local exec cache directory.
/// Sets executable permissions on the cached file.
#[instrument(skip_all, fields(image = image.to_string()) err)]
pub(crate) async fn pull_exec_to_cache(
    image: &Reference,
    exec_cache_dir: &Path,
    metadata_dir: &Path,
) -> Result<ExecCacheResult, anyhow::Error> {
    use crate::config::content_digest_to_exec_file;

    let auth = get_oci_auth(image)?;
    let raw_client = oci_client::Client::default();

    // Happy path: manifest digest → content digest → cached file
    if let Some(manifest_digest) = image.digest()
        && let Ok(meta_digest) = Digest::from_str(manifest_digest)
        && let metadata_file = digest_to_metadata_file(metadata_dir, &meta_digest)
        && let Ok(content) = tokio::fs::read_to_string(&metadata_file).await
        && let Ok(content_digest) = ContentDigest::from_str(&content)
        && let exec_path = content_digest_to_exec_file(exec_cache_dir, &content_digest)
        && let Ok(()) = verify_cached_file(&exec_path, &content_digest).await
    {
        return Ok(ExecCacheResult {
            content_digest,
            exec_path,
            manifest_digest: manifest_digest.to_string(),
        });
    }

    info!("Fetching exec metadata");
    let (manifest, manifest_digest, _config_str) = retry(
        || raw_client.pull_manifest_and_config(image, &auth),
        OCI_CLIENT_RETRIES,
        "calling pull_manifest_and_config for exec",
    )
    .await?;

    if let Some(specified) = image.digest() {
        ensure!(
            specified == manifest_digest,
            "manifest digest specified in {image} must be respected by the oci client, got {manifest_digest}"
        );
    }

    let layer = manifest
        .layers
        .into_iter()
        .next()
        .context("exec OCI image must have exactly one layer")?;
    ensure!(
        layer.media_type == EXEC_LAYER_MEDIA_TYPE,
        "expected exec layer media type {EXEC_LAYER_MEDIA_TYPE}, got {}",
        layer.media_type
    );
    let content_digest =
        ContentDigest::from_str(&layer.digest).context("exec layer digest must be well-formed")?;

    let metadata_file = digest_to_metadata_file(metadata_dir, &Digest::from_str(&manifest_digest)?);
    debug!("Writing exec digest {content_digest} to metadata file {metadata_file:?}");
    tokio::fs::write(&metadata_file, content_digest.to_string()).await?;

    let exec_path = content_digest_to_exec_file(exec_cache_dir, &content_digest);
    if let Ok(()) = verify_cached_file(&exec_path, &content_digest).await {
        return Ok(ExecCacheResult {
            content_digest,
            exec_path,
            manifest_digest,
        });
    }

    let layer_desc = OciDescriptor {
        digest: layer.digest,
        size: layer.size,
        media_type: layer.media_type,
        ..Default::default()
    };
    pull_blob_to_file(
        &raw_client,
        image,
        &exec_path,
        &layer_desc,
        &content_digest,
        "exec script",
    )
    .await
    .with_context(|| format!("Unable to pull exec image {image}"))?;

    // Set executable permissions on the cached file.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&exec_path, std::fs::Permissions::from_mode(0o755)).await?;
    }

    Ok(ExecCacheResult {
        content_digest,
        exec_path,
        manifest_digest,
    })
}

/// Pull only the manifest/config to extract metadata, without downloading the blob.
/// Works for both WASM and JS OCI images.
pub(crate) async fn pull_metadata(
    image: &Reference,
) -> Result<Option<ComponentMetadataAnnotation>, anyhow::Error> {
    let auth = get_oci_auth(image)?;
    let raw_client = oci_client::Client::default();
    info!("Fetching metadata");
    let (manifest, _manifest_digest, _config_str) = retry(
        || raw_client.pull_manifest_and_config(image, &auth),
        OCI_CLIENT_RETRIES,
        "calling pull_manifest_and_config",
    )
    .await?;
    Ok(extract_component_metadata(manifest.annotations.as_ref()))
}

fn extract_component_metadata(
    annotations: Option<&BTreeMap<String, String>>,
) -> Option<ComponentMetadataAnnotation> {
    annotations
        .and_then(|m| m.get(METADATA_ANNOTATION_KEY))
        .and_then(|json| serde_json::from_str(json).ok())
}

/// A malformed annotation fails the pull: the sources would otherwise be silently missing.
fn extract_backtrace_sources(
    annotations: Option<&BTreeMap<String, String>>,
) -> anyhow::Result<BacktraceSources> {
    match annotations.and_then(|m| m.get(BACKTRACE_SOURCES_ANNOTATION_KEY)) {
        Some(json) => serde_json::from_str(json)
            .with_context(|| format!("invalid `{BACKTRACE_SOURCES_ANNOTATION_KEY}` annotation")),
        None => Ok(BacktraceSources::default()),
    }
}

fn get_oci_auth(reference: &Reference) -> Result<oci_client::secrets::RegistryAuth, anyhow::Error> {
    /// Translate the registry into a key for the auth lookup.
    fn get_docker_config_auth_key(reference: &Reference) -> &str {
        match reference.resolve_registry() {
            "index.docker.io" => "https://index.docker.io/v1/", // Default registry uses this key.
            other => other, // All other registries are keyed by their domain name without the `https://` prefix or any path suffix.
        }
    }
    let server_url = get_docker_config_auth_key(reference);
    match docker_credential::get_credential(server_url) {
        Ok(docker_credential::DockerCredential::UsernamePassword(username, password)) => {
            return Ok(oci_client::secrets::RegistryAuth::Basic(username, password));
        }
        Ok(docker_credential::DockerCredential::IdentityToken(_)) => {
            bail!("identity tokens not supported")
        }
        Err(err) => {
            debug!("Failed to look up OCI credentials with key `{server_url}`: {err}");
        }
    }
    Ok(oci_client::secrets::RegistryAuth::Anonymous)
}

/// Placeholder for the config's `created` field: the WASM OCI artifact spec requires it, but a
/// timestamp would give every push of the same component a different manifest digest.
const WASM_CONFIG_CREATED: &str = "1970-01-01T00:00:00Z";

/// A component image built locally: the blobs and the exact manifest bytes that get pushed.
/// The manifest digest is known before any network access and cannot differ from the pushed one.
pub(crate) struct PreparedImage {
    layers: Vec<ImageLayer>,
    config: oci_client::client::Config,
    manifest: Vec<u8>,
    manifest_content_type: String,
    manifest_digest: Digest,
}

impl PreparedImage {
    fn new(
        layers: Vec<ImageLayer>,
        config: oci_client::client::Config,
        annotations: BTreeMap<String, String>,
        manifest_media_type: &str,
    ) -> anyhow::Result<Self> {
        let mut manifest = OciImageManifest::build(&layers, &config, Some(annotations));
        manifest.media_type = Some(manifest_media_type.to_string());
        let manifest = OciManifest::Image(manifest);
        let manifest_content_type = manifest.content_type().to_string();
        // Canonical JSON, as `oci_client::Client::push_manifest` serializes it, see
        // https://github.com/opencontainers/image-spec/blob/main/considerations.md#json
        let mut body = Vec::new();
        manifest
            .serialize(&mut serde_json::Serializer::with_formatter(
                &mut body,
                CanonicalFormatter::new(),
            ))
            .context("cannot serialize the manifest")?;
        let manifest_digest = Digest(Sha256::digest(&body).into());
        Ok(Self {
            layers,
            config,
            manifest: body,
            manifest_content_type,
            manifest_digest,
        })
    }
}

/// Build the image of a WASM component.
pub(crate) async fn prepare_wasm(
    wasm_path: &Path,
    metadata: &ComponentMetadataAnnotation,
    backtrace_sources: &BacktraceSources,
    componentize: bool,
) -> anyhow::Result<PreparedImage> {
    let mut raw = tokio::fs::read(wasm_path)
        .await
        .with_context(|| format!("cannot read {wasm_path:?}"))?;
    if wasmparser::Parser::is_core_wasm(&raw) {
        let converted = wit_component::ComponentEncoder::default()
            .validate(true)
            .module(&raw)
            .and_then(wit_component::ComponentEncoder::encode)
            .with_context(|| format!("cannot componentize {wasm_path:?}"))?;
        // Without --componentize, conversion only validates server-side compatibility.
        if componentize {
            raw = converted;
        }
    } else {
        WasmComponent::verify_wasm(wasm_path)?;
    }
    prepare_wasm_raw(raw, metadata, backtrace_sources)
}

fn prepare_wasm_raw(
    raw: Vec<u8>,
    metadata: &ComponentMetadataAnnotation,
    backtrace_sources: &BacktraceSources,
) -> anyhow::Result<PreparedImage> {
    let (mut config, layer) =
        WasmConfig::from_raw_component(raw, None).context("Unable to parse component")?;
    config.created =
        serde_json::from_value(serde_json::Value::from(WASM_CONFIG_CREATED)).expect("valid date");
    let mut annotations = BTreeMap::from([(
        METADATA_ANNOTATION_KEY.to_string(),
        serde_json::to_string(metadata)?,
    )]);
    if !backtrace_sources.files.is_empty() {
        annotations.insert(
            BACKTRACE_SOURCES_ANNOTATION_KEY.to_string(),
            serde_json::to_string(backtrace_sources)?,
        );
    }
    PreparedImage::new(
        vec![layer],
        config.to_config()?,
        annotations,
        WASM_MANIFEST_MEDIA_TYPE,
    )
}

/// Build the image of a JS source or module graph.
pub(crate) fn prepare_js(
    js_source: JsPushSource,
    metadata: &ComponentMetadataAnnotation,
) -> anyhow::Result<PreparedImage> {
    let (data, media_type) = match js_source {
        JsPushSource::Single(source) => (source.into_bytes(), JS_LAYER_MEDIA_TYPE),
        JsPushSource::Graph(graph) => (
            JsGraph::encode(&graph.entry_path, &graph.files),
            JS_GRAPH_LAYER_MEDIA_TYPE,
        ),
    };
    prepare_script(
        ImageLayer::new(data, media_type.to_string(), None),
        "application/vnd.obelisk.js.config.v0+json",
        metadata,
    )
}

/// Build the image of an exec activity script.
pub(crate) fn prepare_exec(
    script: String,
    metadata: &ComponentMetadataAnnotation,
) -> anyhow::Result<PreparedImage> {
    prepare_script(
        ImageLayer::new(script.into_bytes(), EXEC_LAYER_MEDIA_TYPE.to_string(), None),
        "application/vnd.obelisk.exec.config.v0+json",
        metadata,
    )
}

fn prepare_script(
    layer: ImageLayer,
    config_media_type: &str,
    metadata: &ComponentMetadataAnnotation,
) -> anyhow::Result<PreparedImage> {
    // Minimal empty config blob
    let config = oci_client::client::Config {
        data: b"{}".as_slice().into(),
        media_type: config_media_type.to_string(),
        annotations: None,
    };
    let annotations = BTreeMap::from([(
        METADATA_ANNOTATION_KEY.to_string(),
        serde_json::to_string(metadata)?,
    )]);
    // Standard OCI manifest media type (not WASM-specific)
    PreparedImage::new(
        vec![layer],
        config,
        annotations,
        oci_client::manifest::OCI_IMAGE_MEDIA_TYPE,
    )
}

/// A previously pushed image passed to `--unless-same`: `oci://` reference with a digest.
#[derive(Debug, Clone)]
pub(crate) struct UnlessSame {
    /// As given on the command line, without the `oci://` prefix; printed back when reused.
    original: String,
    reference: Reference,
    digest: Digest,
}

impl FromStr for UnlessSame {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let original = s.strip_prefix(OCI_SCHEMA_PREFIX).ok_or_else(|| {
            format!("OCI reference must start with `{OCI_SCHEMA_PREFIX}`, got: {s}")
        })?;
        let reference = Reference::from_str(original).map_err(|e| e.to_string())?;
        let digest = reference
            .digest()
            .ok_or_else(|| format!("OCI reference must contain a `@sha256:` digest, got: {s}"))?;
        let digest = Digest::from_str(digest).map_err(|e| format!("invalid digest in {s}: {e}"))?;
        Ok(Self {
            original: original.to_string(),
            reference,
            digest,
        })
    }
}

/// The digest reference to probe when `unless_same` names the image about to be pushed to the
/// same repository, `None` when the image must be pushed.
fn unless_same_probe(
    manifest_digest: &Digest,
    target: &Reference,
    unless_same: &UnlessSame,
) -> Option<Reference> {
    let existing = &unless_same.reference;
    if unless_same.digest != *manifest_digest {
        info!("Manifest digest {manifest_digest} differs from {existing}, pushing");
        return None;
    }
    if existing.resolve_registry() != target.resolve_registry()
        || existing.repository() != target.repository()
    {
        info!("{existing} is in a different repository than {target}, pushing");
        return None;
    }
    Some(Reference::with_digest(
        existing.registry().to_string(),
        existing.repository().to_string(),
        manifest_digest.to_string(),
    ))
}

/// Whether the registry still has the manifest of a digest reference. Not-found answers are
/// final, other errors are retried and then returned.
async fn manifest_exists(
    client: &oci_client::Client,
    reference: &Reference,
    auth: &oci_client::secrets::RegistryAuth,
    retries: u64,
) -> anyhow::Result<bool> {
    fn is_not_found(err: &OciDistributionError) -> bool {
        match err {
            OciDistributionError::ImageManifestNotFoundError(_) => true,
            OciDistributionError::ServerError { code, .. } => *code == 404,
            OciDistributionError::RegistryError { envelope, .. } => {
                envelope.errors.iter().any(|err| {
                    matches!(
                        err.code,
                        OciErrorCode::ManifestUnknown
                            | OciErrorCode::NotFound
                            | OciErrorCode::NameUnknown
                    )
                })
            }
            _ => false,
        }
    }
    retry(
        || async {
            match client.fetch_manifest_digest(reference, auth).await {
                Ok(_) => Ok(true),
                Err(err) if is_not_found(&err) => Ok(false),
                Err(err) => Err(err),
            }
        },
        retries,
        "checking the manifest",
    )
    .await
    .with_context(|| format!("cannot check whether {reference} exists"))
}

/// Push the image under `reference`, unless `unless_same` names an image with the same manifest
/// digest in the same repository that the registry still has. Prints the pushed or reused
/// reference with the `oci://` prefix as the last stdout line.
pub(crate) async fn push(
    image: PreparedImage,
    reference: &Reference,
    unless_same: Option<&UnlessSame>,
) -> anyhow::Result<()> {
    let auth = get_oci_auth(reference)?;
    let pushed = push_with_client(
        &oci_client::Client::default(),
        &auth,
        image,
        reference,
        unless_same,
        OCI_CLIENT_RETRIES,
    )
    .await?;
    println!("{OCI_SCHEMA_PREFIX}{pushed}");
    Ok(())
}

/// Returns the reference to print, without the `oci://` prefix.
async fn push_with_client(
    client: &oci_client::Client,
    auth: &oci_client::secrets::RegistryAuth,
    image: PreparedImage,
    reference: &Reference,
    unless_same: Option<&UnlessSame>,
    retries: u64,
) -> anyhow::Result<String> {
    if reference.digest().is_some() {
        bail!("cannot push a digest reference");
    }
    let digest = &image.manifest_digest;
    if let Some(unless_same) = unless_same
        && let Some(probe) = unless_same_probe(digest, reference, unless_same)
    {
        if manifest_exists(client, &probe, auth, retries).await? {
            info!("Image {} is unchanged, not pushed", unless_same.original);
            return Ok(unless_same.original.clone());
        }
        info!("{probe} is no longer in the registry, pushing");
    }
    debug!("Pushing {reference}@{digest}");
    client
        .store_auth_if_needed(reference.resolve_registry(), auth)
        .await;
    let manifest_content_type = HeaderValue::from_str(&image.manifest_content_type)
        .context("invalid manifest media type")?;
    retry(
        || async {
            for layer in &image.layers {
                client
                    .push_blob(reference, layer.data.clone(), &layer.sha256_digest())
                    .await?;
            }
            client
                .push_blob(
                    reference,
                    image.config.data.clone(),
                    &image.config.sha256_digest(),
                )
                .await?;
            client
                .push_manifest_raw(
                    reference,
                    image.manifest.clone(),
                    manifest_content_type.clone(),
                )
                .await
        },
        retries,
        "pushing the image",
    )
    .await
    .context("Unable to push image")?;
    Ok(format!("{reference}@{digest}"))
}

/// Pull a single blob layer to a local file, verifying the sha256 digest.
/// Writes atomically via a temp file to avoid partial reads.
#[instrument(skip_all, fields(%image))]
async fn pull_blob_to_file(
    client: &oci_client::Client,
    image: &Reference,
    dest_path: &Path,
    layer: &OciDescriptor,
    requested_content_digest: &ContentDigest,
    what: &'static str,
) -> anyhow::Result<()> {
    let dest_dir = dest_path
        .parent()
        .context("dest_path must have a parent directory")?;
    info!("Pulling {what} to {dest_path:?}");
    let temp_file = tempfile::NamedTempFile::new_in(dest_dir)?;
    let temp_path = temp_file.path().to_path_buf();
    temp_file.keep()?;
    {
        let file = tokio::fs::File::create(&temp_path).await?;
        let mut buffer = tokio::io::BufWriter::new(file);
        client.pull_blob(image, layer, &mut buffer).await?;
        buffer.flush().await?;
    }
    debug!("Calculating sha256 digest");
    let actual_content_digest = calculate_sha256_file(&temp_path).await?;
    if *requested_content_digest != actual_content_digest {
        let _ = tokio::fs::remove_file(&temp_path).await;
        bail!(
            "sha256 digest mismatch for {image}, file {temp_path:?}. Expected {requested_content_digest}, got {actual_content_digest}"
        );
    }
    tokio::fs::rename(&temp_path, dest_path)
        .await
        .with_context(|| format!("cannot rename {temp_path:?} to {dest_path:?}"))?;
    debug!("Pulling blob done");
    Ok(())
}

/// Simple retry helper for async operations.
async fn retry<O, E: std::fmt::Debug, F: Future<Output = Result<O, E>>>(
    what: impl Fn() -> F,
    retries: u64,
    reason: &'static str,
) -> Result<O, E> {
    let mut tries = 0;
    loop {
        match what().await {
            Ok(ok) => return Ok(ok),
            Err(err) if tries == retries => return Err(err),
            Err(err) => {
                tries += 1;
                let duration = Duration::from_secs(tries);
                debug!("Error {reason} {err:?}");
                warn!("Retrying after {duration:?}");
                tokio::time::sleep(duration).await;
            }
        }
    }
}

struct WasmClientWithRetry {
    client: WasmClient,
    retries: u64,
}

impl WasmClientWithRetry {
    fn new(retries: u64) -> Self {
        Self {
            client: WasmClient::new(oci_client::Client::default()),
            retries,
        }
    }

    async fn retry<O, E: std::fmt::Debug, F: Future<Output = Result<O, E>>>(
        &self,
        what: impl Fn() -> F,
        reason: &'static str,
    ) -> Result<O, E> {
        retry(what, self.retries, reason).await
    }

    #[instrument(skip_all)]
    async fn pull_manifest_and_config_with_retry(
        &self,
        image: &Reference,
        auth: &oci_client::secrets::RegistryAuth,
    ) -> anyhow::Result<LayerWithAnnotations> {
        self.retry(
            || async {
                let (mut manifest, wasm_config, metadata_digest) =
                    self.client.pull_manifest_and_config(image, auth).await?;

                let layer = manifest
                    .layers
                    .pop()
                    .expect("oci-wasm checks that Wasm components must have exactly one layer");
                if layer.media_type != oci_wasm::WASM_LAYER_MEDIA_TYPE {
                    return Err(OciDistributionError::IncompatibleLayerMediaTypeError(
                        layer.media_type.clone(),
                    )
                    .into());
                }
                let layer_content_digest = ContentDigest::from_str(&layer.digest)
                    .context("layer content digest must be well-formed")?;

                // Verify WASM Component
                wasm_config
                    .component
                    .context("image must contain a wasi component")?;
                Ok(LayerWithAnnotations {
                    layer_content_digest,
                    layer,
                    metadata_digest,
                    manifest_annotations: manifest.annotations,
                })
            },
            "calling pull_manifest_and_config",
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// The smallest WASM component, optionally with a custom section to vary the bytes.
    fn component(custom: &[u8]) -> Vec<u8> {
        let mut raw = b"\0asm\x0d\x00\x01\x00".to_vec();
        if !custom.is_empty() {
            let name = b"x";
            raw.push(0); // custom section
            raw.push(u8::try_from(1 + name.len() + custom.len()).unwrap());
            raw.push(u8::try_from(name.len()).unwrap());
            raw.extend_from_slice(name);
            raw.extend_from_slice(custom);
        }
        raw
    }

    fn metadata(env_var: &str) -> ComponentMetadataAnnotation {
        ComponentMetadataAnnotation::ActivityWasm {
            env_vars: vec![env_var.to_string()],
            allowed_hosts: Vec::new(),
            lock_duration: None,
        }
    }

    fn sources(source: &str) -> BacktraceSources {
        BacktraceSources {
            files: BTreeMap::from([("src/lib.rs".to_string(), source.to_string())]),
        }
    }

    fn wasm_digest(custom: &[u8], env_var: &str, source: &str) -> Digest {
        prepare_wasm_raw(component(custom), &metadata(env_var), &sources(source))
            .unwrap()
            .manifest_digest
    }

    #[tokio::test]
    async fn wasm_push_only_uploads_converted_bytes_with_opt_in() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path();
        let metadata = metadata("A");
        let sources = sources("fn a");
        let module = b"\0asm\x01\0\0\0";
        std::fs::write(path, module).unwrap();
        let image = prepare_wasm(path, &metadata, &sources, false)
            .await
            .unwrap();
        assert_eq!(image.layers[0].data.as_ref(), module);
        let image = prepare_wasm(path, &metadata, &sources, true).await.unwrap();
        assert!(wasmparser::Parser::is_component(&image.layers[0].data));

        let bytes = component(b"custom");
        std::fs::write(path, &bytes).unwrap();
        for componentize in [false, true] {
            let image = prepare_wasm(path, &metadata, &sources, componentize)
                .await
                .unwrap();
            assert_eq!(image.layers[0].data.as_ref(), bytes.as_slice());
        }
    }

    #[tokio::test]
    async fn wasm_push_rejects_non_componentizable_modules_in_both_modes() {
        // (module (import "x" "f" (func))) has no matching WIT import.
        let module = b"\0asm\x01\0\0\0\x01\x04\x01\x60\0\0\x02\x07\x01\x01x\x01f\0\0";
        wasmparser::Validator::new().validate_all(module).unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), module).unwrap();
        for componentize in [false, true] {
            let error = prepare_wasm(file.path(), &metadata("A"), &sources("fn a"), componentize)
                .await
                .err()
                .expect("conversion must fail before push");
            assert!(error.to_string().contains("cannot componentize"));
        }
    }

    #[test]
    fn wasm_manifest_digest_is_deterministic() {
        let image = prepare_wasm_raw(component(b"a"), &metadata("A"), &sources("fn a")).unwrap();
        assert_eq!(
            image.manifest_digest,
            wasm_digest(b"a", "A", "fn a"),
            "same inputs give the same digest"
        );
        assert_eq!(
            Digest(Sha256::digest(&image.manifest).into()),
            image.manifest_digest
        );
        let config: serde_json::Value = serde_json::from_slice(&image.config.data).unwrap();
        assert_eq!(config["created"], WASM_CONFIG_CREATED);

        let base = &image.manifest_digest;
        assert_ne!(*base, wasm_digest(b"b", "A", "fn a"), "WASM bytes");
        assert_ne!(*base, wasm_digest(b"a", "B", "fn a"), "metadata");
        assert_ne!(*base, wasm_digest(b"a", "A", "fn b"), "backtrace sources");
        let without_sources = prepare_wasm_raw(
            component(b"a"),
            &metadata("A"),
            &BacktraceSources::default(),
        )
        .unwrap()
        .manifest_digest;
        assert_ne!(*base, without_sources, "no backtrace sources");
    }

    #[test]
    fn js_and_exec_manifest_digests_are_deterministic() {
        let js = |source: &str, env: &str| {
            prepare_js(JsPushSource::Single(source.to_string()), &metadata(env))
                .unwrap()
                .manifest_digest
        };
        assert_eq!(js("a", "A"), js("a", "A"));
        assert_ne!(js("a", "A"), js("b", "A"));
        assert_ne!(js("a", "A"), js("a", "B"));
        let exec = |script: &str| {
            prepare_exec(script.to_string(), &metadata("A"))
                .unwrap()
                .manifest_digest
        };
        assert_eq!(exec("#!/bin/sh"), exec("#!/bin/sh"));
        assert_ne!(exec("#!/bin/sh"), exec("#!/bin/bash"));
        assert_ne!(exec("a"), js("a", "A"), "media types differ");
    }

    #[test]
    fn unless_same_requires_prefix_and_digest() {
        let digest = Digest([1; 32]);
        assert!(UnlessSame::from_str("registry.example/repo:tag").is_err());
        assert!(UnlessSame::from_str("oci://registry.example/repo:tag").is_err());
        let parsed =
            UnlessSame::from_str(&format!("oci://registry.example/repo:tag@{digest}")).unwrap();
        assert_eq!(parsed.digest, digest);
        assert_eq!(
            parsed.original,
            format!("registry.example/repo:tag@{digest}")
        );
    }

    #[test]
    fn unless_same_probe_requires_same_digest_and_repository() {
        let digest = Digest([1; 32]);
        let target = Reference::from_str("registry.example/repo:new").unwrap();
        let same =
            UnlessSame::from_str(&format!("oci://registry.example/repo:old@{digest}")).unwrap();
        let probe = unless_same_probe(&digest, &target, &same).unwrap();
        assert_eq!(probe.to_string(), format!("registry.example/repo@{digest}"));
        assert!(unless_same_probe(&Digest([2; 32]), &target, &same).is_none());
        let other_repo =
            UnlessSame::from_str(&format!("oci://registry.example/other:old@{digest}")).unwrap();
        assert!(unless_same_probe(&digest, &target, &other_repo).is_none());
        let other_registry =
            UnlessSame::from_str(&format!("oci://other.example/repo:old@{digest}")).unwrap();
        assert!(unless_same_probe(&digest, &target, &other_registry).is_none());
    }

    struct Registry {
        server: MockServer,
        client: oci_client::Client,
    }

    impl Registry {
        async fn start() -> Self {
            // `main` installs it in the binary; parallel tests may race to install it.
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let server = MockServer::start().await;
            let client = oci_client::Client::new(oci_client::client::ClientConfig {
                protocol: oci_client::client::ClientProtocol::Http,
                use_monolithic_push: true,
                ..Default::default()
            });
            Self { server, client }
        }

        fn host(&self) -> String {
            self.server.address().to_string()
        }

        /// Accepts blob uploads and manifest pushes.
        async fn accept_pushes(&self) {
            Mock::given(method("POST"))
                .and(path("/v2/repo/blobs/uploads/"))
                .respond_with(ResponseTemplate::new(202).insert_header("Location", "/upload/1"))
                .mount(&self.server)
                .await;
            Mock::given(method("PUT"))
                .and(path("/upload/1"))
                .respond_with(ResponseTemplate::new(201).insert_header("Location", "/blob"))
                .mount(&self.server)
                .await;
            Mock::given(method("PUT"))
                .and(path_regex("^/v2/repo/manifests/"))
                .respond_with(ResponseTemplate::new(201).insert_header("Location", "/manifest"))
                .mount(&self.server)
                .await;
        }

        async fn manifest_puts(&self) -> Vec<Vec<u8>> {
            self.server
                .received_requests()
                .await
                .unwrap()
                .into_iter()
                .filter(|req| {
                    req.method == wiremock::http::Method::PUT
                        && req.url.path().starts_with("/v2/repo/manifests/")
                })
                .map(|req| req.body)
                .collect()
        }

        async fn push(
            &self,
            image: PreparedImage,
            unless_same: Option<&UnlessSame>,
        ) -> anyhow::Result<String> {
            let target = Reference::from_str(&format!("{}/repo:new", self.host())).unwrap();
            push_with_client(
                &self.client,
                &oci_client::secrets::RegistryAuth::Anonymous,
                image,
                &target,
                unless_same,
                0,
            )
            .await
        }
    }

    fn image() -> PreparedImage {
        prepare_wasm_raw(component(b"a"), &metadata("A"), &sources("fn a")).unwrap()
    }

    #[tokio::test]
    async fn push_sends_the_computed_manifest() {
        let registry = Registry::start().await;
        registry.accept_pushes().await;
        let image = image();
        let digest = image.manifest_digest.clone();
        let pushed = registry.push(image, None).await.unwrap();
        assert_eq!(pushed, format!("{}/repo:new@{digest}", registry.host()));
        let puts = registry.manifest_puts().await;
        assert_eq!(puts.len(), 1);
        assert_eq!(Digest(Sha256::digest(&puts[0]).into()), digest);
    }

    #[tokio::test]
    async fn unless_same_skips_push_when_manifest_exists() {
        let registry = Registry::start().await;
        registry.accept_pushes().await;
        let digest = image().manifest_digest;
        Mock::given(method("HEAD"))
            .and(path(format!("/v2/repo/manifests/{digest}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("Docker-Content-Digest", digest.to_string()),
            )
            .mount(&registry.server)
            .await;
        let original = format!("{}/repo:old@{digest}", registry.host());
        let unless_same = UnlessSame::from_str(&format!("oci://{original}")).unwrap();
        let pushed = registry.push(image(), Some(&unless_same)).await.unwrap();
        assert_eq!(pushed, original);
        assert!(registry.manifest_puts().await.is_empty());
    }

    #[tokio::test]
    async fn unless_same_pushes_when_manifest_is_gone() {
        let registry = Registry::start().await;
        registry.accept_pushes().await;
        let digest = image().manifest_digest;
        Mock::given(path(format!("/v2/repo/manifests/{digest}")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "errors": [{"code": "MANIFEST_UNKNOWN", "message": "manifest unknown"}]
            })))
            .mount(&registry.server)
            .await;
        let unless_same =
            UnlessSame::from_str(&format!("oci://{}/repo:old@{digest}", registry.host())).unwrap();
        let pushed = registry.push(image(), Some(&unless_same)).await.unwrap();
        assert_eq!(pushed, format!("{}/repo:new@{digest}", registry.host()));
        assert_eq!(registry.manifest_puts().await.len(), 1);
    }

    #[tokio::test]
    async fn unless_same_pushes_when_digest_differs() {
        let registry = Registry::start().await;
        registry.accept_pushes().await;
        let unless_same = UnlessSame::from_str(&format!(
            "oci://{}/repo:old@{}",
            registry.host(),
            Digest([1; 32])
        ))
        .unwrap();
        registry.push(image(), Some(&unless_same)).await.unwrap();
        assert_eq!(registry.manifest_puts().await.len(), 1);
        let heads = registry
            .server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|req| req.method == wiremock::http::Method::HEAD)
            .count();
        assert_eq!(heads, 0, "no registry check without a digest match");
    }

    #[tokio::test]
    async fn unless_same_fails_on_registry_error() {
        let registry = Registry::start().await;
        registry.accept_pushes().await;
        let digest = image().manifest_digest;
        Mock::given(path(format!("/v2/repo/manifests/{digest}")))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .mount(&registry.server)
            .await;
        let unless_same =
            UnlessSame::from_str(&format!("oci://{}/repo:old@{digest}", registry.host())).unwrap();
        let err = registry
            .push(image(), Some(&unless_same))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("cannot check whether"),
            "{err:#}"
        );
        assert!(registry.manifest_puts().await.is_empty());
    }
}

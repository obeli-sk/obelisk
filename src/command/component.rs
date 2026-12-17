use super::output::print_json;
use crate::FunctionMetadataVerbosity;
use crate::args;
use crate::args::TomlComponentType;
use crate::client::{ClientStartup, send_bytes, send_json};
use crate::config::config_holder::{ConfigHolder, OBELISK_HELP_DEPLOYMENT_TOML};
use crate::config::deployment::ComponentLocationToml;
use crate::config::deployment::ConfigName;
use crate::config::deployment::DeploymentTomlValidated;
use crate::config::deployment::DurationConfig;
use crate::config::deployment::FunctionInterfaceToml;
use crate::config::deployment::OCI_SCHEMA_PREFIX;
use crate::config::deployment::ScriptLocationPathOrOci;
use crate::config::env_var::EnvVarConfig;
use crate::config::secret_registry::SecretRegistry;
use crate::config::wasm_cache_metadata_dir;
use crate::oci;
use crate::oci::ComponentMetadataAnnotation;
use crate::project_dirs;
use anyhow::Context;
use anyhow::bail;
use directories::BaseDirs;
use http::header::ACCEPT;
use rest_types::backtrace::ComponentSourceSer;
use rest_types::components::{ComponentConfig, FunctionMetadataLite};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt as _;
use tracing::info;

impl args::Component {
    pub(crate) async fn run(
        self,
        client_startup: ClientStartup,
        secret_registry: Arc<SecretRegistry>,
    ) -> Result<(), anyhow::Error> {
        let api_url = client_startup.api_url();
        match self {
            args::Component::List {
                imports,
                extensions,
                json,
            } => {
                list_components(
                    &client_startup,
                    api_url,
                    if imports {
                        FunctionMetadataVerbosity::ExportsAndImports
                    } else {
                        FunctionMetadataVerbosity::ExportsOnly
                    },
                    extensions,
                    json,
                )
                .await
            }
            args::Component::Source { digest, file, json } => {
                component_source(&client_startup, api_url, &digest, file, json).await
            }
            args::Component::Push {
                component_name,
                deployment,
                location,
                backtrace_sources,
                componentize,
                unless_same,
            } => {
                push_component(
                    &component_name,
                    &deployment,
                    &location,
                    backtrace_sources,
                    componentize,
                    unless_same.as_deref(),
                )
                .await
            }
            args::Component::Add {
                location,
                component_name,
                deployment,
                locked,
            } => {
                add_component_from_oci(
                    location,
                    component_name,
                    deployment,
                    locked,
                    &secret_registry,
                )
                .await
            }
        }
    }
}

#[derive(Debug)]
enum ComponentPushData {
    Wasm {
        path: PathBuf,
        metadata: ComponentMetadataAnnotation,
        /// Frame key to deployment-relative source path, from `backtrace.sources`.
        backtrace_sources: hashbrown::HashMap<String, String>,
    },
    Js {
        source: JsSource,
        metadata: ComponentMetadataAnnotation,
    },
    Exec {
        script: String,
        metadata: ComponentMetadataAnnotation,
    },
}

#[derive(Debug)]
enum JsSource {
    Inline(String),
    /// Deployment-relative entry of a module graph.
    Path(String),
}

fn js_source(
    name: &str,
    location: Option<&ScriptLocationPathOrOci>,
    content: Option<&String>,
) -> anyhow::Result<JsSource> {
    match (location, content) {
        (None, Some(content)) => Ok(JsSource::Inline(content.clone())),
        (Some(ScriptLocationPathOrOci::Path(path)), None) => Ok(JsSource::Path(path.clone())),
        (Some(ScriptLocationPathOrOci::Oci(_)), None) => {
            bail!("component '{name}' uses OCI source, only local sources are supported for push")
        }
        (None, None) | (Some(_), Some(_)) => {
            bail!("component '{name}' must set exactly one of `location` or `content`")
        }
    }
}

/// Find a component by name in the deployment TOML and build metadata for push.
fn find_component_for_push(
    deployment: &DeploymentTomlValidated,
    name: &str,
) -> anyhow::Result<ComponentPushData> {
    let component_type = deployment
        .component_names_to_types
        .get(name)
        .copied()
        .with_context(|| format!("component '{name}' not found in deployment TOML"))?;

    match component_type {
        TomlComponentType::ActivityWasm => {
            let cfg = deployment
                .activities_wasm
                .iter()
                .find(|c| c.common.name.to_string() == name)
                .expect("name is in map so it must be in the list");
            let ComponentLocationToml::Path(ref path) = cfg.common.location else {
                bail!("component '{name}' uses OCI, only local paths are supported for push");
            };
            Ok(ComponentPushData::Wasm {
                path: PathBuf::from(path),
                backtrace_sources: cfg.backtrace.frame_files_to_sources.clone(),
                metadata: ComponentMetadataAnnotation::ActivityWasm {
                    env_vars: cfg.env_vars.iter().map(env_var_key).collect(),
                    allowed_hosts: cfg.allowed_hosts.clone(),
                    lock_duration: Some(cfg.exec.lock_expiry),
                },
            })
        }
        TomlComponentType::WebhookEndpointWasm => {
            let cfg = deployment
                .webhooks_wasm
                .iter()
                .find(|c| c.common.name.to_string() == name)
                .expect("name is in map so it must be in the list");
            let ComponentLocationToml::Path(ref path) = cfg.common.location else {
                bail!("component '{name}' uses OCI, only local paths are supported for push");
            };
            Ok(ComponentPushData::Wasm {
                path: PathBuf::from(path),
                backtrace_sources: cfg.backtrace.frame_files_to_sources.clone(),
                metadata: ComponentMetadataAnnotation::WebhookEndpointWasm {
                    env_vars: cfg.env_vars.iter().map(env_var_key).collect(),
                    allowed_hosts: cfg.allowed_hosts.clone(),
                },
            })
        }
        TomlComponentType::WorkflowWasm => {
            let cfg = deployment
                .workflows_wasm
                .iter()
                .find(|c| c.common.name.to_string() == name)
                .expect("name is in map so it must be in the list");
            let ComponentLocationToml::Path(ref path) = cfg.common.location else {
                bail!("component '{name}' uses OCI, only local paths are supported for push");
            };
            Ok(ComponentPushData::Wasm {
                path: PathBuf::from(path),
                backtrace_sources: cfg.backtrace.frame_files_to_sources.clone(),
                metadata: ComponentMetadataAnnotation::WorkflowWasm {},
            })
        }
        TomlComponentType::ActivityJs => {
            let (cfg, _) = deployment
                .activities_js
                .iter()
                .find(|(_, n)| n.to_string() == name)
                .expect("name is in map so it must be in the list");
            let source = js_source(name, cfg.location.as_ref(), cfg.content.as_ref())?;
            let (params, return_type) = synthesized_interface(&cfg.interface)?;
            Ok(ComponentPushData::Js {
                source,
                metadata: ComponentMetadataAnnotation::ActivityJs {
                    env_vars: cfg.env_vars.iter().map(env_var_key).collect(),
                    allowed_hosts: cfg.allowed_hosts.clone(),
                    lock_duration: Some(cfg.exec.lock_expiry),
                    ffqn: cfg.ffqn.clone(),
                    params,
                    return_type,
                },
            })
        }
        TomlComponentType::WorkflowJs => {
            let (cfg, _) = deployment
                .workflows_js
                .iter()
                .find(|(_, n)| n.to_string() == name)
                .expect("name is in map so it must be in the list");
            let source = js_source(name, cfg.location.as_ref(), cfg.content.as_ref())?;
            let (params, return_type) = synthesized_interface(&cfg.interface)?;
            Ok(ComponentPushData::Js {
                source,
                metadata: ComponentMetadataAnnotation::WorkflowJs {
                    lock_duration: Some(cfg.exec.lock_expiry),
                    ffqn: cfg.ffqn.clone(),
                    params,
                    return_type,
                },
            })
        }
        TomlComponentType::WebhookEndpointJs => {
            let cfg = deployment
                .webhooks_js
                .iter()
                .find(|c| c.name.to_string() == name)
                .expect("name is in map so it must be in the list");
            let source = js_source(name, cfg.location.as_ref(), cfg.content.as_ref())?;
            Ok(ComponentPushData::Js {
                source,
                metadata: ComponentMetadataAnnotation::WebhookEndpointJs {
                    env_vars: cfg.env_vars.iter().map(env_var_key).collect(),
                    allowed_hosts: cfg.allowed_hosts.clone(),
                },
            })
        }
        TomlComponentType::ActivityExec => {
            let (cfg, n) = deployment
                .activities_exec
                .iter()
                .find(|(_, n)| n.to_string() == name)
                .expect("name is in map so it must be in the list");
            let script = match (&cfg.location, &cfg.content) {
                (None, Some(content)) => content.clone(),
                (Some(ScriptLocationPathOrOci::Path(path)), None) => std::fs::read_to_string(path)
                    .with_context(|| format!("cannot read exec file {path:?}"))?,
                (Some(ScriptLocationPathOrOci::Oci(_)), None) => {
                    bail!(
                        "component '{name}' uses OCI source, only local sources are supported for push"
                    );
                }
                (None, None) | (Some(_), Some(_)) => {
                    bail!("component '{name}' must set exactly one of `location` or `content`");
                }
            };
            let (params, return_type) = synthesized_interface(&cfg.interface)?;
            Ok(ComponentPushData::Exec {
                script,
                metadata: ComponentMetadataAnnotation::ActivityExec {
                    env_vars: cfg.env_vars.iter().map(env_var_key).collect(),
                    lock_duration: Some(cfg.exec.lock_expiry),
                    ffqn: cfg.ffqn.clone(),
                    params,
                    return_type,
                    max_output_bytes: cfg.resolve_max_output_bytes(n)?,
                    exposed_secrets: cfg.exposed_secrets.clone(),
                    params_via_stdin: cfg.params_via_stdin,
                },
            })
        }
        other @ (TomlComponentType::ActivityExternal
        | TomlComponentType::ActivityStub
        | TomlComponentType::Cron) => {
            bail!("component type `{other}` does not support push")
        }
    }
}

fn synthesized_interface(
    interface: &FunctionInterfaceToml,
) -> anyhow::Result<(Vec<crate::config::deployment::JsParamToml>, Option<String>)> {
    match interface {
        FunctionInterfaceToml::Inline(inline) => Ok((
            inline.params.clone().unwrap_or_default(),
            inline.return_type.clone(),
        )),
        FunctionInterfaceToml::Authored(_) => {
            bail!("`component push` does not support deployment-authored WIT directories")
        }
    }
}

fn env_var_key(ev: &EnvVarConfig) -> String {
    match ev {
        EnvVarConfig::Key(k) => k.clone(),
        EnvVarConfig::OptionalKey { key, .. } | EnvVarConfig::KeyValue { key, .. } => key.clone(),
    }
}

async fn push_component(
    component_name: &str,
    deployment_path: &std::path::Path,
    reference: &oci_client::Reference,
    include_backtrace_sources: bool,
    componentize: bool,
    unless_same: Option<&oci::UnlessSame>,
) -> anyhow::Result<()> {
    if reference.digest().is_some() {
        bail!("cannot push a digest reference");
    }
    let validated = crate::config::deployment::load_deployment_validated(deployment_path).await?;
    let deployment_dir = deployment_path
        .canonicalize()
        .with_context(|| format!("cannot canonicalize {deployment_path:?}"))?
        .parent()
        .context("deployment file must have a parent directory")?
        .to_path_buf();
    let image = match find_component_for_push(&validated, component_name)? {
        ComponentPushData::Wasm {
            path,
            metadata,
            backtrace_sources,
        } => {
            // Sources travel in the image, so a server pulling it needs no local files.
            let mut files = std::collections::BTreeMap::new();
            if !include_backtrace_sources && !backtrace_sources.is_empty() {
                info!("Not storing backtrace sources, pass `--backtrace-sources` to include them");
            }
            for (key, path) in backtrace_sources
                .into_iter()
                .filter(|_| include_backtrace_sources)
            {
                let source_path = deployment_dir.join(&path);
                let source = tokio::fs::read_to_string(&source_path)
                    .await
                    .with_context(|| format!("cannot read backtrace source {source_path:?}"))?;
                files.insert(key, source);
            }
            oci::prepare_wasm(
                &path,
                &metadata,
                &oci::BacktraceSources { files },
                componentize,
            )
            .await?
        }
        ComponentPushData::Js { source, metadata } => {
            let source = match source {
                JsSource::Inline(content) => oci::JsPushSource::Single(content),
                JsSource::Path(entry) => {
                    let mut graph =
                        crate::javascript::graph::collect_graph(&deployment_dir, &entry)
                            .await
                            .with_context(|| {
                                format!("cannot collect JS module graph from `{entry}`")
                            })?;
                    if graph.files.len() == 1 {
                        let (_, source) = graph.files.pop_first().expect("checked length");
                        oci::JsPushSource::Single(source)
                    } else {
                        oci::JsPushSource::Graph(graph)
                    }
                }
            };
            oci::prepare_js(source, &metadata)?
        }
        ComponentPushData::Exec { script, metadata } => oci::prepare_exec(script, &metadata)?,
    };
    oci::push(image, reference, unless_same).await
}

async fn add_component_from_oci(
    oci_ref: oci_client::Reference,
    name: String,
    deployment_path: PathBuf,
    locked: bool,
    secret_registry: &SecretRegistry,
) -> anyhow::Result<()> {
    // Validate name
    ConfigName::new(name.clone().into()).context("name is invalid")?;

    // Open/create deployment TOML
    let (mut file, contents, prefix) = if deployment_path.try_exists().unwrap_or_default() {
        let contents = tokio::fs::read_to_string(&deployment_path)
            .await
            .with_context(|| format!("cannot read {deployment_path:?}"))?;
        let file = OpenOptions::new()
            .create(false)
            .truncate(true)
            .write(true)
            .open(&deployment_path)
            .await
            .with_context(|| format!("cannot open {deployment_path:?}"))?;
        (file, contents, "")
    } else {
        (
            OpenOptions::new()
                .create_new(true)
                .write(true)
                .append(false)
                .open(&deployment_path)
                .await
                .with_context(|| format!("cannot create {deployment_path:?}"))?,
            String::new(),
            OBELISK_HELP_DEPLOYMENT_TOML,
        )
    };

    // Fetch metadata to determine component type (always needed).
    let component_metadata_annotation: ComponentMetadataAnnotation = oci::pull_metadata(&oci_ref)
        .await
        .context("failed to fetch OCI image metadata")?
        .context(
            "cannot determine component type: OCI image was pushed without metadata (use a newer `obelisk component push`)",
        )?;
    let toml_component_type = component_metadata_annotation.component_type();

    // For locked images, also pull the blob and record the pinned manifest digest.
    let oci_manifest_digest_if_locked = if locked {
        let project_dirs = project_dirs();
        let base_dirs = BaseDirs::new();
        let config_holder = ConfigHolder::new(project_dirs, base_dirs, None)?;
        let config = config_holder.load_config()?;
        let wasm_cache_dir = config
            .wasm_global_config
            .get_wasm_cache_directory(&config_holder.path_prefixes, secret_registry)
            .await?;
        let metadata_dir = wasm_cache_metadata_dir(&wasm_cache_dir);
        let _cache_lock = super::server::cache_gc::lock_for_use(wasm_cache_dir.clone()).await?;
        tokio::fs::create_dir_all(&metadata_dir)
            .await
            .with_context(|| format!("cannot create metadata directory {metadata_dir:?}"))?;

        match toml_component_type {
            TomlComponentType::ActivityJs
            | TomlComponentType::WorkflowJs
            | TomlComponentType::WebhookEndpointJs => {
                let js_cache_dir = wasm_cache_dir.join("js");
                tokio::fs::create_dir_all(&js_cache_dir)
                    .await
                    .with_context(|| {
                        format!("cannot create JS cache directory {js_cache_dir:?}")
                    })?;
                let oci::JsCacheResult {
                    manifest_digest, ..
                } = oci::pull_js_to_cache(&oci_ref, &js_cache_dir, &metadata_dir)
                    .await
                    .context("failed to pull JS OCI image")?;
                info!("Fetched JS OCI image, manifest_digest: {manifest_digest}");
                Some(manifest_digest)
            }
            TomlComponentType::ActivityWasm
            | TomlComponentType::WorkflowWasm
            | TomlComponentType::WebhookEndpointWasm => {
                let oci::WasmCacheResult {
                    manifest_digest, ..
                } = oci::pull_to_cache_dir(&oci_ref, &wasm_cache_dir, &metadata_dir)
                    .await
                    .context("failed to pull OCI image")?;
                info!("Fetched OCI image, manifest_digest: {manifest_digest}");
                Some(manifest_digest)
            }
            TomlComponentType::ActivityExec => {
                let exec_cache_dir = wasm_cache_dir.join("exec");
                tokio::fs::create_dir_all(&exec_cache_dir)
                    .await
                    .with_context(|| {
                        format!("cannot create exec cache directory {exec_cache_dir:?}")
                    })?;
                let oci::ExecCacheResult {
                    manifest_digest, ..
                } = oci::pull_exec_to_cache(&oci_ref, &exec_cache_dir, &metadata_dir)
                    .await
                    .context("failed to pull exec OCI image")?;
                info!("Fetched exec OCI image, manifest_digest: {manifest_digest}");
                Some(manifest_digest)
            }
            TomlComponentType::ActivityExternal | TomlComponentType::ActivityStub => {
                bail!("External and stub activity types cannot be pushed to an oci registry")
            }
            TomlComponentType::Cron => {
                bail!("cron type cannot be pushed to an oci registry")
            }
        }
    } else {
        None
    };

    let location_raw = if let Some(actual_digest) = oci_manifest_digest_if_locked {
        if let Some(requested_digest) = oci_ref.digest() {
            // Requested `oci_ref` is already pinned
            assert_eq!(requested_digest, actual_digest); // Registry must return the requested image based on the digest, disregarding tag.
            format!("{OCI_SCHEMA_PREFIX}{oci_ref}")
        } else {
            // Set digest from OCI image metadata.
            let oci_ref = oci_ref.clone_with_digest(actual_digest);
            format!("{OCI_SCHEMA_PREFIX}{oci_ref}")
        }
    } else {
        // Just output the requested reference.
        format!("{OCI_SCHEMA_PREFIX}{oci_ref}")
    };

    let contents = {
        use toml_edit::{ArrayOfTables, DocumentMut, Item, value};

        let mut doc = contents.parse::<DocumentMut>()?;
        let key = toml_component_type.to_string();

        // Ensure the entry exists
        if !doc.contains_key(&key) {
            doc.insert(&key, Item::ArrayOfTables(ArrayOfTables::new()));
        }

        let components = doc[&key]
            .as_array_of_tables_mut()
            .with_context(|| format!("expected {toml_component_type} to be an array of tables"))?;

        // Find existing table by name
        if let Some(table) = components.iter_mut().find(|t: &&mut toml_edit::Table| {
            t.get("name")
                .and_then(|item| item.as_str())
                .is_some_and(|s| s == name)
        }) {
            // Update existing
            table["location"] = value(location_raw);
            table.remove("content_digest");
            table.remove("content");
        } else {
            components.push(build_component_table(
                &name,
                &location_raw,
                &component_metadata_annotation,
            ));
        }
        format!("{prefix}{doc}")
    };
    file.write_all(contents.as_bytes()).await?;
    file.flush().await?;
    Ok(())
}

fn build_component_table(
    name: &str,
    location_raw: &str,
    metadata: &ComponentMetadataAnnotation,
) -> toml_edit::Table {
    use toml_edit::{Item, Table, value};

    let mut t = Table::new();
    t["name"] = value(name);

    if let ComponentMetadataAnnotation::ActivityExec {
        env_vars,
        lock_duration,
        ffqn,
        params,
        return_type,
        max_output_bytes,
        exposed_secrets,
        params_via_stdin,
    } = metadata
    {
        t["location"] = value(location_raw);
        t["ffqn"] = value(ffqn.to_string());
        write_params(&mut t, params);
        if let Some(rt) = return_type {
            t["return_type"] = value(rt.clone());
        }
        if !env_vars.is_empty() {
            let mut arr = toml_edit::Array::new();
            for v in env_vars {
                arr.push(v.clone());
            }
            t["env_vars"] = Item::Value(toml_edit::Value::Array(arr));
        }
        let mut max_output_size = toml_edit::InlineTable::new();
        max_output_size.insert(
            "bytes",
            i64::try_from(*max_output_bytes).unwrap_or(i64::MAX).into(),
        );
        t["max_output_size"] = value(max_output_size);
        if *params_via_stdin {
            t["params_via_stdin"] = value(true);
        }
        if !exposed_secrets.is_empty() {
            let mut arr = toml_edit::Array::new();
            for s in exposed_secrets {
                arr.push(secret_ref_value(s));
            }
            t["exposed_secrets"] = Item::Value(toml_edit::Value::Array(arr));
        }
        if let Some(duration) = lock_duration {
            write_lock_expiry(&mut t, *duration);
        }
        return t;
    }

    t["location"] = value(location_raw);

    // Extract fields from the enum variant.
    let (env_vars, allowed_hosts, lock_duration, ffqn_params_rt, is_webhook) = match metadata {
        ComponentMetadataAnnotation::ActivityWasm {
            env_vars,
            allowed_hosts,
            lock_duration,
        } => (
            Some(env_vars),
            Some(allowed_hosts),
            *lock_duration,
            None,
            false,
        ),
        ComponentMetadataAnnotation::ActivityJs {
            env_vars,
            allowed_hosts,
            lock_duration,
            ffqn,
            params,
            return_type,
        } => (
            Some(env_vars),
            Some(allowed_hosts),
            *lock_duration,
            Some((ffqn, params, return_type)),
            false,
        ),
        ComponentMetadataAnnotation::WorkflowWasm {} => (None, None, None, None, false),
        ComponentMetadataAnnotation::WorkflowJs {
            lock_duration,
            ffqn,
            params,
            return_type,
        } => (
            None,
            None,
            *lock_duration,
            Some((ffqn, params, return_type)),
            false,
        ),
        ComponentMetadataAnnotation::WebhookEndpointWasm {
            env_vars,
            allowed_hosts,
        }
        | ComponentMetadataAnnotation::WebhookEndpointJs {
            env_vars,
            allowed_hosts,
        } => (Some(env_vars), Some(allowed_hosts), None, None, true),
        ComponentMetadataAnnotation::ActivityExec { .. } => {
            unreachable!("handled by early return above")
        }
    };

    // ffqn/params/return_type (JS activities and workflows)
    if let Some((ffqn, params, return_type)) = ffqn_params_rt {
        t["ffqn"] = value(ffqn.to_string());
        write_params(&mut t, params);
        if let Some(rt) = return_type {
            t["return_type"] = value(rt.clone());
        }
    }

    if let Some(env_vars) = env_vars
        && !env_vars.is_empty()
    {
        let mut arr = toml_edit::Array::new();
        for v in env_vars {
            arr.push(v.clone());
        }
        t["env_vars"] = Item::Value(toml_edit::Value::Array(arr));
    }

    if let Some(allowed_hosts) = allowed_hosts
        && !allowed_hosts.is_empty()
    {
        let mut host_array = toml_edit::ArrayOfTables::new();
        for host in allowed_hosts {
            let mut host_table = Table::new();
            for (key, field) in [
                ("pattern", &host.pattern),
                ("url_prefix", &host.url_prefix),
                ("url_regex_suffix", &host.url_regex_suffix),
            ] {
                if let Some(field) = field {
                    host_table[key] = value(field);
                }
            }
            if let Some(ref methods) = host.methods {
                host_table["methods"] = serialize_methods_input(methods);
            }
            if let Some(ref request_url_regex) = host.request_url_regex {
                host_table["request_url_regex"] = value(request_url_regex);
            }
            if !host.secrets.is_empty() {
                let mut secret_array = toml_edit::Array::new();
                for s in &host.secrets {
                    secret_array.push(secret_ref_value(s));
                }
                host_table["secrets"] = Item::Value(toml_edit::Value::Array(secret_array));
            }
            if !host.replace_in.is_empty() {
                let mut replace_array = toml_edit::Array::new();
                for r in &host.replace_in {
                    let name = match r {
                        crate::config::deployment::ReplaceIn::Headers => "headers",
                        crate::config::deployment::ReplaceIn::Body => "body",
                        crate::config::deployment::ReplaceIn::Params => "params",
                    };
                    replace_array.push(name);
                }
                host_table["replace_in"] = Item::Value(toml_edit::Value::Array(replace_array));
            }
            host_array.push(host_table);
        }
        t.insert("allowed_host", Item::ArrayOfTables(host_array));
    }

    // Webhook requires `http_server` and `routes`; write placeholders to be edited.
    if is_webhook {
        t["http_server"] = value("external");
        t["routes"] = Item::Value(toml_edit::Value::Array(toml_edit::Array::new()));
    }

    // Write as a dotted key: exec.lock_expiry.<unit> = N
    if let Some(duration) = lock_duration {
        write_lock_expiry(&mut t, duration);
    }

    t
}

fn write_params(t: &mut toml_edit::Table, params: &[crate::config::deployment::JsParamToml]) {
    use toml_edit::Item;
    if !params.is_empty() {
        let mut arr = toml_edit::Array::new();
        for p in params {
            let mut inline = toml_edit::InlineTable::new();
            inline.insert("name", p.name.clone().into());
            inline.insert("type", p.wit_type.clone().into());
            let mut v = toml_edit::Value::InlineTable(inline);
            v.decor_mut().set_prefix("\n  ");
            arr.push_formatted(v);
        }
        arr.set_trailing("\n");
        arr.set_trailing_comma(true);
        t["params"] = Item::Value(toml_edit::Value::Array(arr));
    }
}

fn write_lock_expiry(t: &mut toml_edit::Table, duration: DurationConfig) {
    use toml_edit::{Item, Table, value};
    let (unit, n) = match duration {
        DurationConfig::Milliseconds(n) => ("milliseconds", n),
        DurationConfig::Seconds(n) => ("seconds", n),
        DurationConfig::Minutes(n) => ("minutes", n),
        DurationConfig::Hours(n) => ("hours", n),
    };
    let mut lock_expiry_tbl = Table::new();
    lock_expiry_tbl.set_dotted(true);
    lock_expiry_tbl.insert(unit, value(i64::try_from(n).unwrap_or(i64::MAX)));
    let mut exec_tbl = Table::new();
    exec_tbl.set_dotted(true);
    exec_tbl.insert("lock_expiry", Item::Table(lock_expiry_tbl));
    t.insert("exec", Item::Table(exec_tbl));
}

fn secret_ref_value(secret: &crate::config::deployment::SecretRef) -> toml_edit::Value {
    if secret.optional {
        let mut table = toml_edit::InlineTable::new();
        table.insert("name", secret.name.as_str().into());
        table.insert("optional", true.into());
        toml_edit::Value::InlineTable(table)
    } else {
        secret.name.as_str().into()
    }
}

fn serialize_methods_input(methods: &crate::config::deployment::MethodsInput) -> toml_edit::Item {
    use crate::config::deployment::MethodsInput;
    match methods {
        MethodsInput::Star(_) => toml_edit::Item::Value("*".into()),
        MethodsInput::List(list) => {
            let mut arr = toml_edit::Array::new();
            for m in list {
                arr.push(m);
            }
            toml_edit::Item::Value(toml_edit::Value::Array(arr))
        }
    }
}

pub(crate) async fn list_components(
    client_startup: &ClientStartup,
    api_url: &str,
    verbosity: FunctionMetadataVerbosity,
    extensions: bool,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    let components: Vec<ComponentConfig> = send_json(
        client
            .get(format!("{api_url}/v1/components"))
            .header(ACCEPT, "application/json")
            .query(&[
                ("exports", "true"),
                (
                    "imports",
                    if verbosity > FunctionMetadataVerbosity::ExportsOnly {
                        "true"
                    } else {
                        "false"
                    },
                ),
                ("extensions", if extensions { "true" } else { "false" }),
            ]),
    )
    .await?;
    if json {
        return print_json(&components);
    }
    for component in components {
        let component_id = component.component_id;
        if client_startup.detailed_output() {
            eprintln!(
                "{name}\t{ty}\t{sha}",
                name = component_id.name,
                ty = component_id.component_type,
                sha = component_id.component_digest,
            );
        } else {
            eprintln!("{}\t{}", component_id.name, component_id.component_type);
        }
        eprintln!("Exports:");
        print_fn_details(component.exports.unwrap_or_default());
        if verbosity > FunctionMetadataVerbosity::ExportsOnly {
            eprintln!("Imports:");
            print_fn_details(component.imports.unwrap_or_default());
        }
        eprintln!();
    }
    Ok(())
}

async fn component_source(
    client_startup: &ClientStartup,
    api_url: &str,
    digest: &str,
    file: Option<String>,
    json: bool,
) -> anyhow::Result<()> {
    let client = client_startup.web_api_client()?;
    if let Some(file) = file {
        let accept = if json {
            "application/json"
        } else {
            "text/plain"
        };
        let bytes = send_bytes(
            client
                .get(format!("{api_url}/v1/components/{digest}/source"))
                .header(ACCEPT, accept)
                .query(&[("file", &file)]),
        )
        .await
        .with_context(|| format!("cannot fetch source `{file}` of component {digest}"))?;
        print!("{}", String::from_utf8_lossy(&bytes));
        return Ok(());
    }
    let sources: Vec<ComponentSourceSer> = send_json(
        client
            .get(format!("{api_url}/v1/components/{digest}/sources"))
            .header(ACCEPT, "application/json"),
    )
    .await?;
    if json {
        return print_json(&sources);
    }
    if sources.is_empty() {
        eprintln!("No sources registered for component {digest}");
    }
    for source in sources {
        println!("{}", source.file);
    }
    Ok(())
}

fn print_fn_details(functions: Vec<FunctionMetadataLite>) {
    for function in functions {
        eprintln!("\t{function}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::deployment::{AllowedHostToml, MethodsInput, ReplaceIn};
    use crate::oci::ComponentMetadataAnnotation;

    fn make_metadata_activity() -> ComponentMetadataAnnotation {
        ComponentMetadataAnnotation::ActivityWasm {
            env_vars: vec!["API_KEY".to_string(), "BASE_URL".to_string()],
            allowed_hosts: vec![AllowedHostToml {
                pattern: Some("api.example.com".to_string()),
                url_prefix: None,
                url_regex_suffix: None,
                methods: Some(MethodsInput::List(vec![
                    "GET".to_string(),
                    "POST".to_string(),
                ])),
                request_url_regex: Some("^GET https://api\\.example\\.com/v1".to_string()),
                secrets: vec!["API_KEY".into()],
                replace_in: vec![ReplaceIn::Headers],
            }],
            lock_duration: Some(DurationConfig::Seconds(5)),
        }
    }

    #[test]
    fn build_and_parse_activity_wasm_toml() {
        let metadata = make_metadata_activity();
        let table = build_component_table(
            "my_activity",
            "oci://registry.example.com/repo/my-activity:latest",
            &metadata,
        );

        // Wrap in an [[activity_wasm]] array-of-tables document and parse
        let mut doc = toml_edit::DocumentMut::new();
        let mut aot = toml_edit::ArrayOfTables::new();
        aot.push(table);
        doc.insert("activity_wasm", toml_edit::Item::ArrayOfTables(aot));

        let toml_str = doc.to_string();
        assert!(
            toml_str.contains("exec.lock_expiry.seconds = 5"),
            "unexpected exec format:\n{toml_str}"
        );
        let parsed: crate::config::deployment::DeploymentToml =
            toml::from_str(&toml_str).expect("generated TOML must parse");

        assert_eq!(parsed.activities_wasm.len(), 1);
        let act = &parsed.activities_wasm[0];
        assert_eq!(act.common.name.to_string(), "my_activity");
        assert_eq!(act.env_vars.len(), 2);
        assert_eq!(act.allowed_hosts.len(), 1);
        assert_eq!(
            act.allowed_hosts[0].pattern.as_deref(),
            Some("api.example.com")
        );
        assert_eq!(act.allowed_hosts[0].secrets, vec!["API_KEY".into()]);
        // exec.lock_expiry.seconds = 5
        assert!(matches!(act.exec.lock_expiry, DurationConfig::Seconds(5)));
    }

    #[test]
    fn build_and_parse_webhook_toml() {
        let metadata = ComponentMetadataAnnotation::WebhookEndpointWasm {
            env_vars: vec!["TOKEN".to_string()],
            allowed_hosts: vec![],
        };
        let table = build_component_table(
            "my_webhook",
            "oci://registry.example.com/repo/webhook:v1",
            &metadata,
        );

        let mut doc = toml_edit::DocumentMut::new();
        let mut aot = toml_edit::ArrayOfTables::new();
        aot.push(table);
        doc.insert("webhook_endpoint_wasm", toml_edit::Item::ArrayOfTables(aot));

        let toml_str = doc.to_string();
        let parsed: crate::config::deployment::DeploymentToml =
            toml::from_str(&toml_str).expect("generated TOML must parse");

        assert_eq!(parsed.webhooks_wasm.len(), 1);
        let wh = &parsed.webhooks_wasm[0];
        assert_eq!(wh.common.name.to_string(), "my_webhook");
        assert_eq!(wh.http_server.to_string(), "external");
        assert_eq!(wh.env_vars.len(), 1);
        assert_eq!(wh.allowed_hosts.len(), 0);
    }

    #[test]
    fn build_and_parse_activity_js_toml() {
        use crate::config::deployment::JsParamToml;
        use concepts::FunctionFqn;

        let metadata = ComponentMetadataAnnotation::ActivityJs {
            env_vars: vec!["API_KEY".to_string()],
            allowed_hosts: vec![],
            lock_duration: Some(DurationConfig::Seconds(10)),
            ffqn: FunctionFqn::new_arc("my-pkg:my-iface/my-ifc".into(), "my-fn".into()),
            params: vec![JsParamToml {
                name: "input".to_string(),
                wit_type: "string".to_string(),
            }],
            return_type: Some("result<string>".to_string()),
        };
        let table = build_component_table(
            "my_js_activity",
            "oci://registry.example.com/repo/js-activity:v1",
            &metadata,
        );

        let mut doc = toml_edit::DocumentMut::new();
        let mut aot = toml_edit::ArrayOfTables::new();
        aot.push(table);
        doc.insert("activity_js", toml_edit::Item::ArrayOfTables(aot));

        let toml_str = doc.to_string();
        // Format assertions: params rendered as a multi-line array of inline
        // tables, and exec.lock_expiry as a dotted key.
        assert!(
            toml_str.contains("params = [\n  { name = \"input\", type = \"string\" },\n]"),
            "unexpected params format:\n{toml_str}"
        );
        assert!(
            toml_str.contains("exec.lock_expiry.seconds = 10"),
            "unexpected exec format:\n{toml_str}"
        );
        let parsed: crate::config::deployment::DeploymentToml =
            toml::from_str(&toml_str).expect("generated TOML must parse");

        assert_eq!(parsed.activities_js.len(), 1);
        let act = &parsed.activities_js[0];
        assert_eq!(
            act.name.as_ref().expect("name set").to_string(),
            "my_js_activity"
        );
        assert_eq!(act.ffqn.to_string(), "my-pkg:my-iface/my-ifc.my-fn");
        let FunctionInterfaceToml::Inline(interface) = &act.interface else {
            panic!("expected synthesized interface")
        };
        assert_eq!(interface.return_type.as_deref(), Some("result<string>"));
        let params = interface.params.as_ref().expect("params set");
        assert_eq!(params.len(), 1);
        assert_eq!(params[0].name, "input");
        assert_eq!(params[0].wit_type, "string");
        assert_eq!(act.env_vars.len(), 1);
        assert!(matches!(act.exec.lock_expiry, DurationConfig::Seconds(10)));
    }

    #[test]
    fn build_and_parse_activity_exec_toml() {
        use crate::config::deployment::JsParamToml;
        use concepts::FunctionFqn;

        let metadata = ComponentMetadataAnnotation::ActivityExec {
            env_vars: vec!["PATH".to_string()],
            lock_duration: Some(DurationConfig::Seconds(3)),
            ffqn: FunctionFqn::new_arc("my-pkg:my-iface/my-ifc".into(), "my-fn".into()),
            params: vec![JsParamToml {
                name: "input".to_string(),
                wit_type: "string".to_string(),
            }],
            return_type: Some("result<string>".to_string()),
            max_output_bytes: 1024,
            exposed_secrets: Vec::new(),
            params_via_stdin: false,
        };
        let table = build_component_table(
            "my_exec_activity",
            "oci://registry.example.com/repo/exec-activity:v1",
            &metadata,
        );

        let mut doc = toml_edit::DocumentMut::new();
        let mut aot = toml_edit::ArrayOfTables::new();
        aot.push(table);
        doc.insert("activity_exec", toml_edit::Item::ArrayOfTables(aot));

        let toml_str = doc.to_string();
        assert!(!toml_str.contains("content_digest"));
        let parsed: crate::config::deployment::DeploymentToml =
            toml::from_str(&toml_str).expect("generated TOML must parse");

        assert_eq!(parsed.activities_exec.len(), 1);
        let act = &parsed.activities_exec[0];
        assert_eq!(
            act.name.as_ref().expect("name set").to_string(),
            "my_exec_activity"
        );
        assert!(matches!(
            act.location,
            Some(ScriptLocationPathOrOci::Oci(_))
        ));
        assert!(act.content.is_none());
        assert_eq!(act.ffqn.to_string(), "my-pkg:my-iface/my-ifc.my-fn");
        let FunctionInterfaceToml::Inline(interface) = &act.interface else {
            panic!("expected synthesized interface")
        };
        assert_eq!(interface.params.as_ref().expect("params set").len(), 1);
        assert_eq!(
            act.resolve_max_output_bytes(act.name.as_ref().unwrap())
                .unwrap(),
            1024
        );
        assert!(matches!(act.exec.lock_expiry, DurationConfig::Seconds(3)));
    }
}

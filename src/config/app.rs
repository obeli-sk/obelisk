use crate::config::env_var::{
    EnvVarError, StartupEnvVars, collect_env_var_references, interpolate_startup_env_vars,
};
use crate::config::secret_registry::{
    PublicEnvConfigToml, PublicEnvRef, PublicEnvToml, SecretsToml,
};
use crate::config::server::{AllowExecActivities, OutboundHttpToml};
use anyhow::{Context as _, ensure};
use concepts::component_id::{ContentDigest, Digest};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

pub(crate) fn resolve_app_config(
    explicit: Option<std::path::PathBuf>,
) -> anyhow::Result<Option<std::path::PathBuf>> {
    if explicit.is_some() {
        return Ok(explicit);
    }
    let path = std::path::PathBuf::from("app.toml");
    match std::fs::symlink_metadata(&path) {
        Ok(_) => Ok(Some(path)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).context("cannot inspect ./app.toml"),
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AppConfigToml {
    #[schemars(
        length(min = 4, max = 25),
        regex(pattern = "^[a-z0-9][a-z0-9_-]{2,23}[a-z0-9]$")
    )]
    pub(crate) app_name: String,
    #[serde(default)]
    pub(crate) cloud: CloudConfigToml,
    #[serde(default)]
    pub(crate) secrets: SecretsToml,
    #[serde(default)]
    pub(crate) public_env: PublicEnvToml,
    #[serde(default)]
    pub(crate) allowed_exec_activities: AllowExecActivities,
    #[serde(default)]
    pub(crate) outbound_http: OutboundHttpToml,
    /// HTTP servers allowed without credentials; `internal` and `webui` are reserved and cannot be listed.
    #[serde(
        default,
        skip_serializing_if = "std::collections::BTreeSet::is_empty",
        deserialize_with = "deserialize_public_http_servers"
    )]
    pub(crate) public_http_servers: std::collections::BTreeSet<String>,
}

fn validate_public_http_servers(names: &std::collections::BTreeSet<String>) -> anyhow::Result<()> {
    for name in ["internal", "webui"] {
        ensure!(
            !names.contains(name),
            "`{name}` is reserved and cannot be listed in app.toml `public_http_servers`"
        );
    }
    Ok(())
}

/// Total size of the files integration settings reference, staged in the cloud with app.toml.
pub(crate) const MAX_INTEGRATION_FILES_BYTES: u64 = 1 << 20;

/// `a/./b/` as `a/b`; `None` for absolute paths, `..` and empty paths.
pub(crate) fn normalize_relative_path(path: &str) -> Option<String> {
    if path.starts_with('/') || path.contains('\\') {
        return None;
    }
    let segments: Vec<_> = path
        .split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
        .collect();
    (!segments.is_empty() && !segments.contains(&"..")).then(|| segments.join("/"))
}

/// Reads the files that integration settings reference, keyed by their path relative to `base`,
/// the directory of app.toml. A directory contributes the regular files directly in it.
pub(crate) async fn read_integration_files(
    config: &AppConfigToml,
    base: &std::path::Path,
) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
    let mut paths = Vec::new();
    for (path, dir) in config.integration_file_refs()? {
        if dir {
            let mut entries = tokio::fs::read_dir(base.join(&path))
                .await
                .with_context(|| format!("Cannot read directory `{path}`"))?;
            while let Some(entry) = entries.next_entry().await? {
                if entry.file_type().await?.is_file() {
                    let name = entry.file_name();
                    let name = name
                        .to_str()
                        .with_context(|| format!("File name in `{path}` is not UTF-8"))?;
                    paths.push(format!("{path}/{name}"));
                }
            }
        } else {
            let metadata = tokio::fs::symlink_metadata(base.join(&path))
                .await
                .with_context(|| format!("Cannot read `{path}`"))?;
            ensure!(metadata.is_file(), "`{path}` is not a regular file");
            paths.push(path);
        }
    }
    let mut files = std::collections::BTreeMap::new();
    let mut total = 0;
    for path in paths {
        let content = tokio::fs::read(base.join(&path))
            .await
            .with_context(|| format!("Cannot read `{path}`"))?;
        total += content.len() as u64;
        ensure!(
            total <= MAX_INTEGRATION_FILES_BYTES,
            "Files referenced by cloud integrations exceed {MAX_INTEGRATION_FILES_BYTES} bytes"
        );
        let content =
            String::from_utf8(content).with_context(|| format!("`{path}` is not UTF-8 text"))?;
        files.insert(path, content);
    }
    Ok(files)
}

fn deserialize_public_http_servers<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<std::collections::BTreeSet<String>, D::Error> {
    let names = std::collections::BTreeSet::<String>::deserialize(deserializer)?;
    validate_public_http_servers(&names).map_err(serde::de::Error::custom)?;
    Ok(names)
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CloudConfigToml {
    /// VM memory; omission uses the cloud default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) memory: Option<MemorySizeConfig>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub(crate) integrations: std::collections::BTreeMap<String, CloudIntegrationToml>,
}

/// A whole number of MiB or GiB, the granularity cloud VMs are sized in.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MemorySizeConfig {
    Mib(std::num::NonZeroU32),
    Gib(std::num::NonZeroU32),
}

/// Obelisk reads only `env`; the other keys (`type` and its settings) belong to the cloud.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
pub(crate) struct CloudIntegrationToml {
    pub(crate) env: String,
    #[serde(flatten)]
    pub(crate) settings: std::collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Default, Clone, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AppPolicyV1 {
    format: AppPolicyFormatV1,
    secrets: std::collections::BTreeMap<String, AppPolicySecretV1>,
    public_env: Vec<PublicEnvRef>,
    allowed_exec_activities: std::collections::BTreeMap<String, Vec<String>>,
    outbound_http: Vec<crate::config::deployment::AllowedHostToml>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    public_http_servers: std::collections::BTreeSet<String>,
}

#[derive(Debug, Default, Clone, JsonSchema, Serialize)]
enum AppPolicyFormatV1 {
    #[default]
    #[serde(rename = "obelisk-app-config-v1")]
    V1,
}

fn is_app_name(name: &str, interior: impl Fn(u8) -> bool) -> bool {
    let edge = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (4..=25).contains(&name.len())
        && name.bytes().next().is_some_and(edge)
        && name.bytes().last().is_some_and(edge)
        && name.bytes().all(|b| edge(b) || interior(b))
}

/// Cloud app names and generated names: a DNS label.
pub(crate) fn validate_app_name(name: &str) -> anyhow::Result<()> {
    ensure!(
        is_app_name(name, |b| b == b'-'),
        "invalid app name `{name}`: expected a DNS label (4-25 lowercase ASCII letters, digits, or interior hyphens)"
    );
    Ok(())
}

/// Local servers also accept interior underscores, which templates use to force a rename before a cloud push.
pub(crate) fn validate_local_app_name(name: &str) -> anyhow::Result<()> {
    ensure!(
        is_app_name(name, |b| b == b'-' || b == b'_'),
        "invalid app name `{name}`: expected 4-25 lowercase ASCII letters, digits, or interior hyphens or underscores"
    );
    Ok(())
}

/// Error context for an invalid `app_name` read from `path`.
pub(crate) fn generate_app_name_hint(path: &std::path::Path) -> String {
    let command = if path == std::path::Path::new("app.toml") {
        "obelisk generate app-name --update-app-config".to_owned()
    } else {
        format!(
            "obelisk generate app-name --update-app-config {}",
            path.display()
        )
    };
    format!(
        "invalid `app_name` in {}; set a random one with `{command}`",
        path.display()
    )
}

/// Returns `app_toml` with `app_name` set to `name`, keeping the rest of the document.
pub(crate) fn with_app_name(app_toml: &str, name: &str) -> anyhow::Result<String> {
    let mut document = app_toml.parse::<toml_edit::DocumentMut>()?;
    if document.get("app_name").and_then(|item| item.as_str()) == Some(name) {
        return Ok(app_toml.to_owned());
    }
    document["app_name"] = toml_edit::value(name);
    Ok(document.to_string())
}

/// Digest of an app.toml without its `app_name`, and of the `files` its integrations reference.
///
/// Other tools compute the same digest, so keep it stable. It is the SHA-256 of the compact JSON
/// `{"app_toml":TEXT,"files":{PATH:CONTENT}}` with sorted paths, where TEXT is app.toml after
/// `toml_edit` removed the `app_name` key, along with the comments directly attached to it.
pub(crate) fn app_config_digest(
    app_toml: &str,
    files: &std::collections::BTreeMap<String, String>,
) -> anyhow::Result<ContentDigest> {
    #[derive(Serialize)]
    struct Content<'a> {
        app_toml: &'a str,
        files: &'a std::collections::BTreeMap<String, String>,
    }
    let mut document = app_toml.parse::<toml_edit::DocumentMut>()?;
    document.remove("app_name");
    let content = serde_json::to_vec(&Content {
        app_toml: &document.to_string(),
        files,
    })?;
    Ok(ContentDigest(Digest(Sha256::digest(content).into())))
}

#[derive(Debug, Clone, JsonSchema, Serialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum AppPolicySecretV1 {
    Internal {
        exposed_to: std::collections::BTreeMap<String, Vec<String>>,
    },
    #[serde(untagged)]
    Env {
        optional: bool,
        exposed_to: std::collections::BTreeMap<String, Vec<String>>,
    },
}

impl AppConfigToml {
    /// App config of a server started without app.toml: only `app_name`, from `OBELISK_APP_NAME`.
    pub(crate) fn from_env_app_name() -> anyhow::Result<Self> {
        let name = std::env::var("OBELISK_APP_NAME").context(
            "app name is required: pass --app-config, create ./app.toml or set `OBELISK_APP_NAME`",
        )?;
        validate_local_app_name(&name)?;
        Ok(Self::with_name(name))
    }

    pub(crate) fn with_name(name: String) -> Self {
        Self {
            app_name: name,
            cloud: CloudConfigToml::default(),
            secrets: SecretsToml::default(),
            public_env: PublicEnvToml::default(),
            allowed_exec_activities: AllowExecActivities::default(),
            outbound_http: OutboundHttpToml::default(),
            public_http_servers: std::collections::BTreeSet::new(),
        }
    }

    pub(crate) fn validate_cloud_integrations(&self) -> anyhow::Result<()> {
        let mut supplied = std::collections::BTreeSet::new();
        for (name, integration) in &self.cloud.integrations {
            ensure!(!name.is_empty(), "Cloud integration name must not be empty");
            ensure!(
                matches!(
                    self.public_env.get(&integration.env),
                    Some(PublicEnvConfigToml::Env(_))
                ),
                "Cloud integration `{name}` env `{}` must reference an environment-backed [public_env] declaration",
                integration.env
            );
            ensure!(
                !self.secrets.contains_key(&integration.env),
                "Cloud integration `{name}` env must not reference a secret"
            );
            ensure!(
                supplied.insert(&integration.env),
                "Multiple cloud integrations supply `{}`",
                integration.env
            );
        }
        Ok(())
    }

    /// Paths that `{ dir = "..." }` and `{ file = "..." }` integration settings reference,
    /// normalized relative to app.toml, with `true` for a directory.
    pub(crate) fn integration_file_refs(&self) -> anyhow::Result<Vec<(String, bool)>> {
        let mut refs = Vec::new();
        for (name, integration) in &self.cloud.integrations {
            for (key, value) in &integration.settings {
                let reference = value
                    .as_object()
                    .filter(|object| object.len() == 1)
                    .and_then(|object| {
                        let (kind, path) = object.iter().next()?;
                        Some((kind.as_str(), path))
                    });
                if let Some((kind @ ("dir" | "file"), path)) = reference {
                    let path = path
                        .as_str()
                        .and_then(normalize_relative_path)
                        .with_context(|| {
                            format!("Cloud integration `{name}` `{key}.{kind}` must be a relative path without `..`")
                        })?;
                    refs.push((path, kind == "dir"));
                }
            }
        }
        Ok(refs)
    }

    pub(crate) fn validate_local_integrations(
        &self,
        env_vars: &StartupEnvVars,
    ) -> anyhow::Result<()> {
        for (name, integration) in &self.cloud.integrations {
            if matches!(self.public_env.get(&integration.env), Some(PublicEnvConfigToml::Env(config)) if !config.optional)
            {
                ensure!(
                    env_vars.lookup(&integration.env).is_some(),
                    "{} is required. Cloud integration `{name}` supplies it during cloud deployment; for local execution, set {} explicitly",
                    integration.env,
                    integration.env
                );
            }
        }
        Ok(())
    }

    pub(crate) fn resolve_env_vars(&mut self, env_vars: &StartupEnvVars) -> anyhow::Result<()> {
        self.validate_cloud_integrations()?;
        for allowed_host in &mut self.outbound_http.allowed_hosts {
            let mut references = std::collections::BTreeSet::new();
            for field in allowed_host.interpolated_fields() {
                collect_env_var_references(field, &mut references);
            }
            for name in references {
                ensure!(
                    !self.secrets.contains_key(&name),
                    "app.toml outbound HTTP policy cannot interpolate registered secret `{name}`"
                );
            }
            let destination = allowed_host.destination().to_string();
            for field in allowed_host.interpolated_fields_mut() {
                *field = interpolate_startup_env_vars(field, env_vars).map_err(|err| {
                    allowed_host_env_error(&err, &destination, &self.cloud.integrations)
                })?;
            }
        }
        Ok(())
    }
    /// A non-empty `OBELISK_APP_NAME` overrides `app_name`; the file is not modified.
    pub(crate) fn override_app_name_from_env(&mut self) -> anyhow::Result<bool> {
        let Some(name) = std::env::var("OBELISK_APP_NAME")
            .ok()
            .filter(|name| !name.is_empty())
        else {
            return Ok(false);
        };
        validate_local_app_name(&name).context("invalid `OBELISK_APP_NAME`")?;
        self.app_name = name;
        Ok(true)
    }

    pub(crate) fn policy(&self) -> AppPolicyV1 {
        AppPolicyV1 {
            format: AppPolicyFormatV1::V1,
            secrets: self
                .secrets
                .iter()
                .map(|(name, secret)| {
                    let exposed_to = secret
                        .exposed_to()
                        .iter()
                        .map(|(component, digests)| {
                            let mut values =
                                digests.iter().map(ToString::to_string).collect::<Vec<_>>();
                            values.sort();
                            (component.clone(), values)
                        })
                        .collect();
                    let secret = match secret {
                        crate::config::secret_registry::SecretConfigToml::Env(config) => {
                            AppPolicySecretV1::Env {
                                optional: config.optional,
                                exposed_to,
                            }
                        }
                        crate::config::secret_registry::SecretConfigToml::Internal(_) => {
                            AppPolicySecretV1::Internal { exposed_to }
                        }
                    };
                    (name.clone(), secret)
                })
                .collect(),
            public_env: {
                let mut allowed: Vec<_> = self
                    .public_env
                    .iter()
                    .map(|(name, config)| match config {
                        PublicEnvConfigToml::Internal(config) => PublicEnvRef::Internal {
                            name: name.to_owned(),
                            kind: config.kind,
                            source: config.source.clone(),
                        },
                        PublicEnvConfigToml::Env(config) if config.optional => {
                            PublicEnvRef::Config {
                                name: name.to_owned(),
                                optional: true,
                            }
                        }
                        PublicEnvConfigToml::Env(_) => PublicEnvRef::Required(name.to_owned()),
                    })
                    .collect();
                allowed.sort_by(|a, b| a.name().cmp(b.name()));
                allowed
            },
            allowed_exec_activities: self
                .allowed_exec_activities
                .iter()
                .map(|(name, digests)| {
                    let mut digests = digests.iter().map(ToString::to_string).collect::<Vec<_>>();
                    digests.sort();
                    (name.clone(), digests)
                })
                .collect(),
            outbound_http: self.outbound_http.allowed_hosts.clone(),
            public_http_servers: self.public_http_servers.clone(),
        }
    }
}

impl From<&AppPolicyV1> for rest_types::lifecycle::AppPolicyV1 {
    fn from(policy: &AppPolicyV1) -> Self {
        serde_json::from_value(serde_json::to_value(policy).expect("serialize app policy"))
            .expect("internal app policy must satisfy the OpenAPI contract")
    }
}

impl AppPolicyV1 {
    pub(crate) fn digest(&self) -> AppConfigDigest {
        let bytes = serde_json::to_vec(self).expect("app policy must serialize");
        AppConfigDigest(Digest(Sha256::digest(bytes).into()))
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, derive_more::Display, serde_with::SerializeDisplay, JsonSchema,
)]
#[display("app-config:v1:{_0}")]
#[schemars(with = "String")]
pub(crate) struct AppConfigDigest(Digest);

/// The outbound HTTP policy is built at startup, so its variables need values even when
/// unavailable runtime config is allowed.
fn allowed_host_env_error(
    err: &EnvVarError,
    destination: &str,
    integrations: &std::collections::BTreeMap<String, CloudIntegrationToml>,
) -> anyhow::Error {
    use std::fmt::Write as _;
    let mut message = format!("app.toml `[[outbound_http.allowed_host]]` `{destination}`: {err}");
    if let EnvVarError::Missing(var) = err {
        if let Some((name, _)) = integrations.iter().find(|(_, i)| &i.env == var) {
            let _ = write!(
                message,
                "; cloud integration `{name}` supplies it during cloud deployment, set it explicitly for local runs"
            );
        }
        message.push_str(
            "; outbound HTTP rules need values even with `--allow-unavailable-runtime-config`",
        );
    }
    anyhow::anyhow!(message)
}

#[cfg(test)]
mod tests {
    use super::AppConfigToml;

    #[test]
    fn cloud_integrations_are_open_typed_bindings_with_local_required_values() {
        let app: AppConfigToml = toml::from_str("app_name='test-app'\n[cloud.integrations]\nlimited={type='future-llm',env='OBELISK_TEST_INTEGRATION_URL_UNSET',max_sessions=1,allowed_hosts=['https://example.com']}\n[public_env]\nOBELISK_TEST_INTEGRATION_URL_UNSET={}\n").unwrap();
        app.validate_cloud_integrations().unwrap();
        assert_eq!(
            serde_json::to_value(&app.cloud.integrations["limited"].settings).unwrap(),
            serde_json::json!({"type": "future-llm", "max_sessions": 1, "allowed_hosts": ["https://example.com"]})
        );
        let error = app
            .validate_local_integrations(&super::StartupEnvVars::capture())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("limited")
                && error.contains("set OBELISK_TEST_INTEGRATION_URL_UNSET explicitly"),
            "{error}"
        );
        for text in [
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='MISSING'}",
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='URL'}\n[public_env]\nURL={type='internal',source='api-url'}",
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='URL'}\nother={type='llm',env='URL'}\n[public_env]\nURL={}",
        ] {
            let app: AppConfigToml = toml::from_str(text).unwrap();
            assert!(app.validate_cloud_integrations().is_err(), "{text}");
        }
    }

    #[test]
    fn secret_types_default_to_env_and_internal_rejects_optional() {
        let config: AppConfigToml = toml::from_str(
            "app_name = 'test-app'\n[secrets]\nDEFAULT = {}\nEXPLICIT = { type = 'env', optional = true }\nINTERNAL = { type = 'internal' }",
        ).unwrap();
        let policy = serde_json::to_value(config.policy()).unwrap();
        assert_eq!(
            policy["secrets"]["DEFAULT"],
            serde_json::json!({"optional": false, "exposed_to": {}})
        );
        assert_eq!(
            policy["secrets"]["EXPLICIT"],
            serde_json::json!({"optional": true, "exposed_to": {}})
        );
        assert_eq!(
            policy["secrets"]["INTERNAL"],
            serde_json::json!({"type": "internal", "exposed_to": {}})
        );
        for optional in [false, true] {
            let config = format!(
                "app_name = 'test-app'\n[secrets]\nTOKEN = {{ type = 'internal', optional = {optional} }}"
            );
            assert!(toml::from_str::<AppConfigToml>(&config).is_err());
        }
    }

    #[test]
    fn digest_is_stable_for_name_order_and_comments() {
        let first: AppConfigToml = toml::from_str(
            r#"
            app_name = "first"
            [cloud]
            memory.mib = 512
            [public_env]
            B = {}
            A = {}
            TRACE_ID = { optional = true }
            [secrets]
            TOKEN = {}
        "#,
        )
        .unwrap();
        let second: AppConfigToml = toml::from_str(
            r#"
            # Same policy for another app.
            app_name = "second"
            [cloud]
            memory.mib = 1024
            [secrets]
            TOKEN = {}
            [public_env]
            TRACE_ID = { optional = true }
            A = {}
            B = {}
        "#,
        )
        .unwrap();
        assert_eq!(first.policy().digest(), second.policy().digest());
        assert!(
            first
                .policy()
                .digest()
                .to_string()
                .starts_with("app-config:v1:sha256:")
        );
        let policy = serde_json::to_value(first.policy()).unwrap();
        assert_eq!(
            policy["public_env"],
            serde_json::json!(["A", "B", { "name": "TRACE_ID", "optional": true }])
        );
    }

    #[test]
    fn generated_policy_preserves_wire_shape() {
        let app: AppConfigToml = toml::from_str(
            r#"
            app_name = "test-app"
            [public_env]
            REGION = {}
            TRACE_ID = { optional = true }
            API_URL = { type = "internal", source = "api-url" }
            [secrets]
            TOKEN = {}
            OPTIONAL_TOKEN = { optional = true }
            KEY = { type = "internal" }
            [[outbound_http.allowed_host]]
            pattern = "api.example.com"
            methods = "*"
            [[outbound_http.allowed_host]]
            url_prefix = "https://example.com/api/"
            methods = ["GET"]
            secrets = ["TOKEN", { name = "OPTIONAL_TOKEN", optional = true }]
            replace_in = ["headers", "body"]
            [[outbound_http.allowed_host]]
            pattern = "unused.example.com"
        "#,
        )
        .unwrap();
        let policy = app.policy();
        let wire = rest_types::lifecycle::AppPolicyV1::from(&policy);
        assert_eq!(
            serde_json::to_value(wire).unwrap(),
            serde_json::to_value(policy).unwrap()
        );
    }

    /// The provisioner derives the policy with `obelisk-api-types`; it must match Obelisk's.
    #[test]
    fn api_types_policy_matches() {
        let upper = format!("sha256:{}", "AB".repeat(32));
        let lower = format!("sha256:{}", "01".repeat(32));
        for text in [
            r#"app_name = "test-app""#.to_owned(),
            format!(
                r#"
                app_name = "a-1b"
                [allowed_exec_activities]
                single = "{upper}"
                many = ["{upper}", "{lower}"]
                [public_env]
                REGION = {{}}
                TRACE_ID = {{ optional = true }}
                TYPED = {{ type = "env", optional = false }}
                API_URL = {{ type = "internal", source = "api-url" }}
                APP_NAME = {{ type = "internal", source = "app-name" }}
                WEBUI_URL = {{ type = "internal", source = "webui-url" }}
                LLM_URL = {{}}
                [secrets]
                TOKEN = {{ exposed_to = {{ worker = ["{upper}", "{lower}"] }} }}
                OPTIONAL_TOKEN = {{ optional = true }}
                REQUIRED_TOKEN = {{ optional = false, type = "env" }}
                KEY = {{ type = "internal", exposed_to = {{ worker = "{lower}" }} }}
                [cloud]
                memory.mib = 512
                integrations.llm = {{ type = "llm", env = "LLM_URL" }}
                [[outbound_http.allowed_host]]
                pattern = "api.example.com"
                methods = "*"
                request_url_regex = "^/v1/"
                [[outbound_http.allowed_host]]
                url_prefix = "https://example.com/api/"
                url_regex_suffix = "[a-z]+"
                methods = ["GET"]
                secrets = ["TOKEN", {{ name = "OPTIONAL_TOKEN", optional = true }}, {{ name = "REQUIRED_TOKEN" }}]
                replace_in = ["headers", "body", "params"]
                [[outbound_http.allowed_host]]
                pattern = "unused.example.com"
            "#
            ),
        ] {
            let expected = toml::from_str::<AppConfigToml>(&text).unwrap().policy();
            let actual = toml::from_str::<obelisk_api_types::AppConfigToml>(&text)
                .unwrap()
                .policy()
                .unwrap();
            assert_eq!(
                serde_json::to_value(actual).unwrap(),
                serde_json::to_value(expected).unwrap(),
                "{text}"
            );
        }
        for text in [
            "app_name='-bad'",
            "app_name='Bad-app'",
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='MISSING'}",
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='URL'}\n[public_env]\nURL={type='internal',source='api-url'}",
            "app_name='test-app'\n[cloud.integrations]\nllm={type='llm',env='URL'}\nother={type='llm',env='URL'}\n[public_env]\nURL={}",
            &format!(
                "app_name='test-app'\n[allowed_exec_activities]\nw=['{upper}','{}']",
                upper.to_lowercase()
            ),
            "app_name='test-app'\n[allowed_exec_activities]\nw='sha256:abc'",
        ] {
            assert!(
                toml::from_str::<obelisk_api_types::AppConfigToml>(text)
                    .map_err(|err| err.to_string())
                    .and_then(|app| app.policy().map_err(|err| err.to_string()))
                    .is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn public_env_requires_named_entries() {
        let err = toml::from_str::<AppConfigToml>(
            "app_name = 'test-app'\n[public_env]\nallowed = ['REGION']",
        )
        .unwrap_err();
        assert!(err.to_string().contains("allowed"));
    }

    #[test]
    fn rejects_secret_source_alias() {
        assert!(
            toml::from_str::<AppConfigToml>(
                "app_name = 'test-app'\n[secrets]\nTOKEN = { env = 'OTHER' }"
            )
            .is_err()
        );
    }

    #[test]
    fn outbound_policy_cannot_interpolate_a_registered_secret() {
        let mut app: AppConfigToml = toml::from_str(
            r#"
            app_name = "test-app"
            [secrets]
            TOKEN = {}
            [[outbound_http.allowed_host]]
            pattern = "${TOKEN}"
        "#,
        )
        .unwrap();
        let err = app
            .resolve_env_vars(&crate::config::env_var::StartupEnvVars::capture())
            .unwrap_err()
            .to_string();
        assert!(err.contains("registered secret `TOKEN`"));
    }

    #[test]
    fn missing_allowed_host_env_var_names_rule_and_integration() {
        let mut app: AppConfigToml = toml::from_str(
            r#"
            app_name = "test-app"
            [cloud.integrations]
            llm = { type = "llm", env = "LLM_BASE_URL" }
            [public_env]
            LLM_BASE_URL = {}
            [[outbound_http.allowed_host]]
            url_prefix = "${LLM_BASE_URL}"
            methods = ["GET"]
        "#,
        )
        .unwrap();
        let err = app
            .resolve_env_vars(&crate::config::env_var::StartupEnvVars::from_test_values(
                &[],
            ))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("app.toml `[[outbound_http.allowed_host]]` `${LLM_BASE_URL}`")
                && err.contains("environment variable not set: `LLM_BASE_URL`")
                && err.contains("cloud integration `llm` supplies it")
                && err.contains("--allow-unavailable-runtime-config"),
            "{err}"
        );
    }
}

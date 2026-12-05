//! Generate byte constants for Obelisk's four pinned OCI WASM assets.
//!
//! With `embed-webui` / `embed-js-runtimes`, each selected asset comes from `OBELISK_EMBED_ASSETS_DIR`
//! for offline Nix builds or is pulled and digest-verified from its packaged `*version*.txt` OCI
//! reference. Without the features, `src/lib.rs` exposes only the references and this script only
//! validates them.

use anyhow::{Context, bail};
use oci_client::secrets::RegistryAuth;
use oci_wasm::WasmClient;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

const FEATURE_WEBUI: &str = "CARGO_FEATURE_EMBED_WEBUI";
const FEATURE_JS_RUNTIMES: &str = "CARGO_FEATURE_EMBED_JS_RUNTIMES";

/// (generated const name, `<name>.wasm` file stem, `<version file>`, enabling feature env var).
const ASSETS: &[(&str, &str, &str, &str)] = &[
    (
        "ACTIVITY_JS_RUNTIME_WASM",
        "activity",
        "activity-js-runtime-version.txt",
        FEATURE_JS_RUNTIMES,
    ),
    (
        "WORKFLOW_JS_RUNTIME_WASM",
        "workflow",
        "workflow-js-runtime-version.txt",
        FEATURE_JS_RUNTIMES,
    ),
    (
        "WEBHOOK_JS_RUNTIME_WASM",
        "webhook",
        "webhook-js-runtime-version.txt",
        FEATURE_JS_RUNTIMES,
    ),
    ("WEBUI_WASM", "webui", "webui-version.txt", FEATURE_WEBUI),
];

const OCI_SCHEMA_PREFIX: &str = "oci://";

fn main() -> anyhow::Result<()> {
    let assets_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut references = Vec::with_capacity(ASSETS.len());
    for (_, _, version_file, _) in ASSETS {
        let version_path = assets_dir.join(version_file);
        println!("cargo:rerun-if-changed={}", version_path.display());
        references.push(read_reference(&version_path)?);
    }

    if std::env::var_os(FEATURE_WEBUI).is_none() && std::env::var_os(FEATURE_JS_RUNTIMES).is_none()
    {
        return Ok(());
    }

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").context("OUT_DIR must be set")?);
    println!("cargo:rerun-if-env-changed=OBELISK_EMBED_ASSETS_DIR");
    let prefetched = std::env::var_os("OBELISK_EMBED_ASSETS_DIR").map(PathBuf::from);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    let mut generated = String::new();
    let selected = ASSETS
        .iter()
        .zip(&references)
        .filter(|((_, _, _, feature), _)| std::env::var_os(feature).is_some());
    for ((const_name, stem, _, _), reference) in selected {
        let dst = out_dir.join(format!("{stem}.wasm"));
        let bytes = if let Some(prefetched) = &prefetched {
            let src = prefetched.join(format!("{stem}.wasm"));
            std::fs::read(&src)
                .with_context(|| format!("cannot read pre-fetched asset {}", src.display()))?
        } else {
            runtime
                .block_on(pull_wasm_layer(reference))
                .with_context(|| format!("cannot pull {reference}"))?
        };
        std::fs::write(&dst, &bytes).with_context(|| format!("cannot write {}", dst.display()))?;

        writeln!(
            generated,
            "pub const {const_name}: &[u8] = include_bytes!(r\"{}\");",
            dst.display()
        )?;
    }
    std::fs::write(out_dir.join("gen.rs"), generated)?;
    Ok(())
}

/// Read `<name>-version.txt`, strip the `oci://` scheme, parse the OCI reference.
fn read_reference(version_path: &Path) -> anyhow::Result<oci_client::Reference> {
    let content = std::fs::read_to_string(version_path)
        .with_context(|| format!("cannot read {}", version_path.display()))?;
    if content.trim() != content {
        bail!(
            "{} must not contain surrounding whitespace",
            version_path.display()
        );
    }
    let reference = content.strip_prefix(OCI_SCHEMA_PREFIX).with_context(|| {
        format!(
            "{} must start with `{OCI_SCHEMA_PREFIX}`",
            version_path.display()
        )
    })?;
    reference
        .parse()
        .with_context(|| format!("invalid OCI reference `{reference}`"))
}

/// Pull the single WASM layer of a pinned image and verify it against the layer digest.
async fn pull_wasm_layer(reference: &oci_client::Reference) -> anyhow::Result<Vec<u8>> {
    // Match Obelisk's reqwest setup, ignoring the error if another dependency installed a provider.
    // rustls 0.23.48 deprecated the ring provider (no post-quantum kx); we keep ring deliberately.
    #[expect(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = WasmClient::new(oci_client::Client::default());
    let (mut manifest, _config, _digest) = client
        .pull_manifest_and_config(reference, &RegistryAuth::Anonymous)
        .await
        .context("pulling manifest and config")?;
    let layer = manifest
        .layers
        .pop()
        .context("wasm image must have exactly one layer")?;

    let mut buf = Vec::new();
    client
        .as_ref()
        .pull_blob(reference, &layer, &mut buf)
        .await
        .context("pulling layer blob")?;

    let actual = sha256_hex(&buf);
    let expected = layer
        .digest
        .strip_prefix("sha256:")
        .unwrap_or(&layer.digest);
    if actual != expected {
        bail!("digest mismatch for {reference}: expected {expected}, got {actual}");
    }
    Ok(buf)
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        write!(out, "{b:02x}").expect("writing to a String is infallible");
    }
    out
}

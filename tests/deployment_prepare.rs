use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::path::Path;
use std::process::Command;

fn deployment(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_obelisk"))
        .arg("deployment")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

fn sha256(content: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut digest = "sha256:".to_owned();
    for byte in Sha256::digest(content) {
        write!(digest, "{byte:02x}").unwrap();
    }
    digest
}

#[test]
fn prepare_prints_the_manifest_and_files_a_submit_would_send() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let main = "import { greet } from './lib.js';\nexport default () => greet();\n";
    let lib = "export const greet = () => 'hello';\n";
    let manifest = r#"# Kept comment
[[activity_js]]
name = "greet"
location = "js/main.js"
ffqn = "demo:greet/api.run"
params = []
"#;
    std::fs::create_dir(dir.join("js")).unwrap();
    std::fs::write(dir.join("js/main.js"), main).unwrap();
    std::fs::write(dir.join("js/lib.js"), lib).unwrap();
    std::fs::write(dir.join("deployment.toml"), manifest).unwrap();

    let output = deployment(dir, &["prepare"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let prepared: Value = serde_json::from_slice(&output.stdout).unwrap();

    let toml = prepared["deployment_toml"].as_str().unwrap();
    assert!(toml.starts_with("# Kept comment\n"), "{toml}");
    assert_eq!(prepared["digest"], sha256(toml.as_bytes()));
    let mut files = prepared["files"].as_array().unwrap().clone();
    files.sort_by_key(|file| file["path"].as_str().unwrap().to_owned());
    assert_eq!(
        files,
        [
            json!({"path": "js/lib.js", "digest": sha256(lib.as_bytes())}),
            json!({"path": "js/main.js", "digest": sha256(main.as_bytes())}),
        ]
    );
    for file in &files {
        assert!(toml.contains(file["digest"].as_str().unwrap()), "{toml}");
    }

    let digest = deployment(dir, &["digest", "--json"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&digest.stdout).unwrap(),
        prepared["digest"]
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("deployment.toml")).unwrap(),
        manifest
    );

    std::fs::remove_file(dir.join("js/lib.js")).unwrap();
    let output = deployment(dir, &["prepare", "deployment.toml"]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("lib.js"));
}

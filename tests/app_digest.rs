use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::path::Path;
use std::process::Command;

const APP: &str = r#"# The local name; attached to `app_name`
app_name = "demo_agent"

# Kept comment
[cloud.integrations]
db = { type = "sql", env = "DB_URL", migrations = { dir = "migrations" } }
[public_env]
DB_URL = {}
"#;

/// Other tools compute this digest too: a change here breaks them.
const APP_DIGEST: &str = "sha256:bf1b60b0deacc8d84f80f95af218206ccef409a4c1e1a64cb27b78149af133e3";

fn digest(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_obelisk"))
        .args(["app", "digest"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

fn digest_of(dir: &Path, app_toml: &str) -> String {
    std::fs::write(dir.join("app.toml"), app_toml).unwrap();
    let output = digest(dir, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[test]
fn digest_covers_config_and_files_but_not_the_app_name() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let migrations = dir.join("migrations");
    std::fs::create_dir(&migrations).unwrap();
    std::fs::write(migrations.join("V2__b.sql"), "SELECT 'é';\n").unwrap();
    std::fs::write(migrations.join("V1__a.sql"), "CREATE TABLE a(id);\n").unwrap();

    let digest_of_app = digest_of(dir, APP);
    assert_eq!(digest_of_app, APP_DIGEST);
    let hashed = concat!(
        r##"{"app_toml":"\n# Kept comment\n[cloud.integrations]\n"##,
        r#"db = { type = \"sql\", env = \"DB_URL\", migrations = { dir = \"migrations\" } }\n"#,
        r#"[public_env]\nDB_URL = {}\n","files":{"#,
        r#""migrations/V1__a.sql":"CREATE TABLE a(id);\n","#,
        r#""migrations/V2__b.sql":"SELECT 'é';\n"}}"#,
    );
    let expected = Sha256::digest(hashed)
        .iter()
        .fold("sha256:".to_owned(), |hex, byte| format!("{hex}{byte:02x}"));
    assert_eq!(digest_of_app, expected);

    let renamed = APP.replace("demo_agent", "my-agent");
    assert_eq!(digest_of(dir, &renamed), digest_of_app);
    let json = digest(dir, &["app.toml", "--json"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&json.stdout).unwrap(),
        digest_of_app.as_str()
    );

    let edited = APP.replace("Kept", "Edited");
    assert_ne!(digest_of(dir, &edited), digest_of_app);
    std::fs::write(migrations.join("V2__b.sql"), "SELECT 2;\n").unwrap();
    assert_ne!(digest_of(dir, APP), digest_of_app);

    std::fs::remove_dir_all(&migrations).unwrap();
    let output = digest(dir, &[]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("migrations"));
}

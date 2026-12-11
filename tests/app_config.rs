use std::process::{Command, Output};

fn cli(dir: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_obelisk"))
        .args(args)
        .current_dir(dir)
        .env_remove("OBELISK_APP_NAME")
        .env("OBELISK_JS_RUNTIME", "v8")
        .output()
        .unwrap()
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn reserved_servers_cannot_be_made_public() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("deployment.toml"), "").unwrap();
    for name in ["internal", "webui"] {
        std::fs::write(
            dir.path().join("app.toml"),
            format!("app_name = 'reserved-test'\npublic_http_servers = ['{name}']\n"),
        )
        .unwrap();
        let output = cli(
            dir.path(),
            &["server", "verify", "--skip-db", "-d", "deployment.toml"],
        );
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("is reserved and cannot be listed"),
            "{stderr}"
        );
    }
}

#[test]
fn server_app_discovery_preserves_explicit_paths_and_rejects_invalid_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("deployment.toml"), "").unwrap();
    std::fs::write(dir.path().join("app.toml"), "app_name='discovered'\n").unwrap();
    let args = ["server", "verify", "--skip-db", "-d", "deployment.toml"];
    assert_success(&cli(dir.path(), &args));

    std::fs::write(dir.path().join("app.toml"), "invalid TOML [").unwrap();
    for command in ["run", "verify"] {
        let output = cli(dir.path(), &["server", command]);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("cannot parse app config"));
    }
    std::fs::write(dir.path().join("explicit.toml"), "app_name='explicit'\n").unwrap();
    let mut explicit = args.to_vec();
    explicit.extend(["-a", "explicit.toml"]);
    assert_success(&cli(dir.path(), &explicit));

    std::fs::remove_file(dir.path().join("app.toml")).unwrap();
    let output = cli(dir.path(), &args);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("app name is required"));
    let output = Command::new(env!("CARGO_BIN_EXE_obelisk"))
        .args(args)
        .current_dir(dir.path())
        .env("OBELISK_APP_NAME", "from-env")
        .env("OBELISK_JS_RUNTIME", "v8")
        .output()
        .unwrap();
    assert_success(&output);

    let mut repairs = args.to_vec();
    repairs.push("--fix");
    let output = cli(dir.path(), &repairs);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("app repairs require"));
    assert!(!dir.path().join("app.toml").exists());
}

#[test]
fn server_app_name_env_overrides_app_toml() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("deployment.toml"), "").unwrap();
    std::fs::write(dir.path().join("app.toml"), "app_name='from_file'\n").unwrap();
    let verify = |name: &str| {
        Command::new(env!("CARGO_BIN_EXE_obelisk"))
            .args(["server", "verify", "--skip-db", "-d", "deployment.toml"])
            .current_dir(dir.path())
            .env("OBELISK_APP_NAME", name)
            .env("OBELISK_JS_RUNTIME", "v8")
            .output()
            .unwrap()
    };
    // A mismatch used to fail; an invalid value shows the env var is what gets used.
    assert_success(&verify("from-env"));
    let output = verify("Bad");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid `OBELISK_APP_NAME`"));
}

#[test]
fn server_and_cloud_enforce_app_names() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("deployment.toml"), "").unwrap();
    for name in [
        "abc",
        "abcdefghijklmnopqrstuvwxyz-abcdefghijklmn",
        "-demo",
        "demo-",
        "Demo",
        "a.b",
        "café",
        "_demo",
        "demo_",
    ] {
        std::fs::write(dir.path().join("app.toml"), format!("app_name='{name}'\n")).unwrap();
        for args in [
            vec!["server", "verify", "--skip-db", "-d", "deployment.toml"],
            vec!["cloud", "app", "status", "--api-token", "test"],
        ] {
            let output = cli(dir.path(), &args);
            assert!(!output.status.success(), "{name}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("invalid app name"),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    for name in [
        "demo",
        "1234",
        "app--name",
        "abcdefghijklmnopqrstuvwxyz-abcdefghijklm",
        "system-provisioner",
        "default",
        "demo_agent",
    ] {
        std::fs::write(dir.path().join("app.toml"), format!("app_name='{name}'\n")).unwrap();
        assert_success(&cli(
            dir.path(),
            &["server", "verify", "--skip-db", "-d", "deployment.toml"],
        ));
    }
    // Templates use an underscore to force a rename before pushing.
    std::fs::write(dir.path().join("app.toml"), "app_name='demo_agent'\n").unwrap();
    let output = cli(
        dir.path(),
        &["cloud", "app", "status", "--api-token", "test"],
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("expected a DNS label"));
}

#[tokio::test]
async fn cloud_new_creates_bare_app_and_stage_loads_local_policy() {
    use axum::{Json, body::Bytes, routing::any};
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex};

    let requests = Arc::new(Mutex::new(Vec::new()));
    let received = requests.clone();
    let router = axum::Router::new().fallback(any(
        move |method: axum::http::Method,
              headers: axum::http::HeaderMap,
              uri: axum::http::Uri,
              body: Bytes| {
            let received = received.clone();
            async move {
                let body = if headers
                    .get("content-type")
                    .is_some_and(|value| value == "application/toml")
                {
                    Value::String(String::from_utf8(body.to_vec()).unwrap())
                } else if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice::<Value>(&body).unwrap()
                };
                let if_match = headers
                    .get("if-match")
                    .map(|value| value.to_str().unwrap().to_owned());
                received.lock().unwrap().push((
                    method.to_string(),
                    uri.to_string(),
                    body,
                    if_match,
                ));
                Json(json!({"ok":true,"draft_id":7}))
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let app_toml = "app_name='local-app'\n[cloud]\nmemory.mib=512\n[public_env]\nREGION={}\n";
    std::fs::write(dir.path().join("app.toml"), app_toml).unwrap();
    tokio::task::spawn_blocking(move || {
        let run = |args: &[&str], region: Option<&str>| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_obelisk"));
            command
                .arg("cloud")
                .args(args)
                .current_dir(dir.path())
                .env("OBELISK_CLOUD_API_TOKEN", "test-token")
                .env("OBELISK_CLOUD_API_URL", &origin)
                .env("OBELISK_CLOUD_APPS_DOMAIN", "example.test")
                .env_remove("OBELISK_APP_NAME")
                .env_remove("REGION");
            if let Some(region) = region {
                command.env("REGION", region);
            }
            command.output().unwrap()
        };
        // Required values do not block creating a bare app.
        assert_success(&run(&["app", "new"], None));
        let output = run(&["app", "new", "--fill"], None);
        assert!(!output.status.success());
        assert_success(&run(&["app", "stage"], None));
    })
    .await
    .unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].0, "POST");
    assert_eq!(requests[0].1, "/v1/apps");
    // Only the name is taken from ./app.toml.
    assert_eq!(
        requests[0].2,
        json!({"app_toml":"app_name = \"local-app\"\n"})
    );
    // Stage looks the app up first; the mock answers, so it is not created again.
    assert_eq!(requests[1].0, "GET");
    assert_eq!(requests[1].1, "/v1/apps/local-app");
    // The mock answers the draft lookup, so stage edits that draft without opening one.
    assert_eq!(requests[2].0, "GET");
    assert_eq!(requests[2].1, "/v1/apps/local-app/drafts/default");
    assert_eq!(requests[3].0, "PUT");
    assert_eq!(requests[3].1, "/v1/apps/local-app/drafts/default/config");
    assert_eq!(requests[3].2, app_toml);
    assert_eq!(requests[3].3.as_deref(), Some("\"draft-7\""));
    task.abort();
}

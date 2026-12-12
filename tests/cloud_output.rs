use axum::{Json, Router, extract::Query, routing::get};
use serde_json::{Value, json};

#[tokio::test]
async fn cloud_output() {
    const PARENT_EXPIRY: &str = "2050-01-01T00:00:00.000Z";
    const PARENT_EXPIRY_TEXT: &str = "2050-01-01T00:00:00Z";
    const PARENT_GROUP: &str = "1234567890abcdef";
    let app = json!({
        "app_name":"demo", "status":"running", "hostname":"demo.example.com"
    });
    let parent = json!({
        "token_id":"parent", "token_group":PARENT_GROUP, "name":"parent-token",
        "creation":{"global":true}, "revoked":false, "expires_at":PARENT_EXPIRY
    });
    let revoked = json!({
        "token_id":"revoked", "name":"old-revoked-token",
        "creation":{"global":true}, "revoked":true, "expires_at":null
    });
    let router = Router::new()
        .route(
            "/v1/apps",
            get({
                let app = app.clone();
                move || {
                    let app = app.clone();
                    async move { Json(json!({"apps":[app]})) }
                }
            }),
        )
        .route(
            "/v1/apps/demo/status",
            get(|| async {
                Json(json!({
                    "app":{"app_name":"demo", "status":"stopped", "desired_state":"running", "endpoints":{
                        "api":"https://api--demo.example.com", "webui":"https://webui--demo.example.com",
                        "internal":"https://internal--demo.example.com"}},
                    "machine_state":"started", "api_ready":false
                }))
            }),
        )
        .route(
            "/v1/apps/demo/drafts",
            get(|| async { Json(json!({"drafts":[], "applied_revision":null})) }),
        )
        .route(
            "/v1/apps/demo/events",
            get(|Query(query): Query<std::collections::HashMap<String, String>>| async move {
                Json(json!({"events":[{
                    "event_id":1, "created_at":"1970-01-01T00:00:00.000Z", "level":"warn", "code":"machine.health.critical",
                    "message":format!("limit {}", query["limit"]), "details":null
                }]}))
            }),
        )
        .route(
            "/v1/apps/demo/logs",
            get(|Query(query): Query<std::collections::HashMap<String, String>>| async move {
                Json(json!({"logs":[{
                    "timestamp":"2026-11-22T15:28:01.548908094Z", "level":"info", "machine_id":"m1",
                    "region":"ams", "source":"app",
                    "message":format!("limit {} after {}", query["limit"], query.get("after").map_or("-", String::as_str))
                }], "next":"1795361281548908094"}))
            }),
        )
        .route("/v1/tokens", get({
            let tokens = json!({"tokens":[revoked, parent]});
            move || {
                let tokens = tokens.clone();
                async move { Json(tokens) }
            }
        }).post(|Json(body): Json<Value>| async move {
            assert!(body.get("hash").is_none());
            assert!(body["global"] == true || !body["apps"].as_array().unwrap().is_empty());
            let expiry: jiff::Timestamp = body["expires_at"].as_str().unwrap().parse().unwrap();
            assert!(expiry <= PARENT_EXPIRY.parse().unwrap());
            // Omitted grants take the server's defaults.
            let access = body.get("access").cloned().unwrap_or(json!("full"));
            let permissions = body.get("permissions").cloned().unwrap_or_else(|| {
                if body["global"] == true { json!(["create_apps", "manage_tokens"]) } else { json!([]) }
            });
            Json(json!({"token_id":"T_ID", "token":"obk_secret", "name":body["name"], "creation":body, "access":access, "permissions":permissions, "revoked":false, "expires_at":format!("{expiry:.3}")}))
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("app.toml"), "invalid TOML [").unwrap();
    let invoke = async |args: &[&str]| {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_obelisk"))
            .arg("cloud")
            .args(args)
            .current_dir(directory.path())
            .env(
                "OBELISK_CLOUD_API_TOKEN",
                format!("obk_{PARENT_GROUP}_{}", "a".repeat(64)),
            )
            .env("OBELISK_CLOUD_API_URL", &origin)
            .env("OBELISK_CLOUD_APPS_DOMAIN", "example.com")
            .env(
                "OBELISK_APP_NAME",
                if args[0] == "token" {
                    "invalid/name"
                } else {
                    "demo"
                },
            )
            .env("OBELISK_APP_API_URL", "https://ignored.example.com")
            .output()
            .await
            .unwrap()
    };
    let run = async |args: &[&str]| {
        let output = invoke(args).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        (
            String::from_utf8(output.stdout).unwrap(),
            String::from_utf8(output.stderr).unwrap(),
        )
    };
    let status = run(&["app", "status"]).await.1;
    for line in [
        "API: https://api--demo.example.com (unavailable)",
        "Web UI: https://webui--demo.example.com",
        "Internal server: https://internal--demo.example.com",
    ] {
        assert!(status.contains(line), "{status}");
    }
    assert!(!status.contains("External server"), "{status}");
    assert!(status.contains("Intended state: running"), "{status}");
    assert!(
        status.contains("VM is started although the app is stopped."),
        "{status}"
    );
    let events = run(&["app", "events", "-n", "7"]).await.1;
    assert_eq!(
        events,
        "1970-01-01 00:00:00 UTC  warn   limit 7  (machine.health.critical)\n"
    );
    assert!(run(&["app", "events"]).await.1.contains("limit 5"));
    assert_eq!(
        run(&["app", "logs"]).await.1,
        "2026-11-22T15:28:01.548908094Z  info   m1  app     limit 100 after -\n"
    );
    assert_eq!(
        run(&["app", "logs", "-n", "1", "--since", "2026-11-22T15:28:00Z"])
            .await
            .1,
        "2026-11-22T15:28:01.548908094Z  info   m1  app     limit 1 after 1795361280000000000\n\
         More lines may follow; continue with `--since 2026-11-22T15:28:01.548908094Z`.\n"
    );
    for command in [vec!["app", "list"], vec!["token", "list"]] {
        let (stdout, text) = run(&command).await;
        assert!(stdout.is_empty() && !text.is_empty(), "{stdout}");
        let mut json_command = command.clone();
        json_command.push("--json");
        let parsed: Value = serde_json::from_str(&run(&json_command).await.0).unwrap();
        assert_eq!(
            parsed,
            match command[..] {
                ["app", "list"] => json!({"apps":[app]}),
                _ => json!({"tokens":[parent]}),
            }
        );
    }
    let list = run(&["token", "list"]).await.1;
    assert!(
        list.contains("parent-token") && !list.contains("old-revoked-token"),
        "{list}"
    );
    let list = run(&["token", "list", "--show-revoked"]).await.1;
    assert!(list.contains("old-revoked-token"), "{list}");
    let (json, _) = run(&["token", "list", "--show-revoked", "--json"]).await;
    assert_eq!(
        serde_json::from_str::<Value>(&json).unwrap(),
        json!({"tokens":[revoked, parent]})
    );
    let account = run(&["token", "new", "--name", "laptop", "-o", "account.token"])
        .await
        .1;
    assert!(account.contains("scope: account-wide"), "{account}");
    assert!(
        account.contains("Access: full  permissions: create_apps, manage_tokens"),
        "{account}"
    );
    assert!(
        account.contains(&format!(
            "Inherited the parent token's expiry of {PARENT_EXPIRY_TEXT}"
        )),
        "{account}"
    );
    let (stdout, stderr) = run(&[
        "token",
        "new",
        "--name",
        "json",
        "--output",
        "json.token",
        "--json",
    ])
    .await;
    let token: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(token["expires_at"], PARENT_EXPIRY);
    assert_eq!(token["token_file"], "json.token");
    assert!(token.get("token").is_none());
    assert!(stderr.contains(PARENT_EXPIRY_TEXT), "{stderr}");
    let scoped = run(&[
        "token",
        "new",
        "--name",
        "ci",
        "--output",
        "ci.token",
        "--scope",
        "demo",
        "--scope",
        "worker",
        "--expires-at",
        "2049-12-31T00:00:00Z",
    ])
    .await
    .1;
    assert!(scoped.contains("scope: demo, worker"), "{scoped}");
    assert!(
        scoped.contains("Access: full  permissions: none"),
        "{scoped}"
    );
    let agent = run(&[
        "token",
        "new",
        "--name",
        "agent",
        "--output",
        "agent.token",
        "--scope",
        "demo",
        "--access",
        "write",
        "--allow",
        "create-apps,delete-apps",
    ])
    .await
    .1;
    assert!(
        agent.contains("Access: write  permissions: create_apps, delete_apps"),
        "{agent}"
    );
    assert!(scoped.contains("2049-12-31T00:00:00Z"), "{scoped}");
    assert!(!scoped.contains("Inherited"), "{scoped}");
    assert_eq!(
        std::fs::read_to_string(directory.path().join("ci.token")).unwrap(),
        "obk_secret"
    );
    let rejected = invoke(&[
        "token",
        "new",
        "--name",
        "too-long",
        "--output",
        "too-long.token",
        "--expires-at",
        "2050-01-02T00:00:00Z",
    ])
    .await;
    assert!(!rejected.status.success());
    let error = String::from_utf8(rejected.stderr).unwrap();
    assert!(
        error.contains(&format!(
            "Requested expiry exceeds the parent token's expiry of {PARENT_EXPIRY_TEXT}"
        )),
        "{error}"
    );
    assert!(!directory.path().join("too-long.token").exists());
    server.abort();
}

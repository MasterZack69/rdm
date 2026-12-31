use axum::{Router, response::Html, routing::get};
use std::path::Path;
use tokio::process::Command;

const INDEX: &str = r#"<!DOCTYPE HTML>
<html lang="en"><head><meta charset="utf-8">
<style type="text/css">:root { color-scheme: light dark; }</style>
<title>Directory listing for /files/Patch.v1.02/</title></head>
<body><h1>Directory listing for /files/Patch.v1.02/</h1><hr><ul>
<li><a href="Patch.v1.02.pkg">Patch.v1.02.pkg</a></li>
<li><a href="patch.nfo">patch.nfo</a></li>
<li><a href="patch.sfv">patch.sfv</a></li>
</ul><hr></body></html>"#;

async fn listing() -> String {
    let router = Router::new()
        .route("/files/Patch.v1.02/", get(|| async { Html(INDEX) }))
        .route(
            "/files/Patch.v1.02/Patch.v1.02.pkg",
            get(|| async { "data" }),
        )
        .route("/files/Patch.v1.02/patch.nfo", get(|| async { "info" }))
        .route("/files/Patch.v1.02/patch.sfv", get(|| async { "checksum" }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/files/Patch.v1.02/",
        listener.local_addr().unwrap()
    );
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

async fn rdm(home: &Path, args: &[&str]) {
    let result = Command::new(env!("CARGO_BIN_EXE_rdm"))
        .current_dir(home)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env_remove("RDM_ALLOW_PROXY")
        .env_remove("RDM_ALLOW_PRIVATE")
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

fn check_listing(root: &Path) {
    assert!(!root.join("download.bin").exists());
    let dir = root.join("Patch.v1.02");
    for (name, bytes) in [
        ("Patch.v1.02.pkg", "data"),
        ("patch.nfo", "info"),
        ("patch.sfv", "checksum"),
    ] {
        assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), bytes);
    }
}

#[tokio::test]
async fn directory_output_scrapes_a_python_http_listing() {
    let home = tempfile::tempdir().unwrap();
    let url = listing().await;
    let root = home.path().join("Games");
    std::fs::create_dir(&root).unwrap();
    rdm(home.path(), &[&url, "--ap", "-o", root.to_str().unwrap()]).await;
    check_listing(&root);
    assert!(!home.path().join("Downloads/Patch.v1.02").exists());
}

#[tokio::test]
async fn download_distinguishes_a_new_directory_from_an_explicit_filename() {
    let home = tempfile::tempdir().unwrap();
    let url = listing().await;
    rdm(home.path(), &["download", &url, "--ap", "-o", "new/"]).await;
    check_listing(&home.path().join("new"));
    let page = home.path().join("index.html");
    rdm(home.path(), &[&url, "--ap", "-o", page.to_str().unwrap()]).await;
    assert_eq!(std::fs::read_to_string(page).unwrap(), INDEX);
}

#[tokio::test]
async fn queued_listing_keeps_its_directory_across_invocations() {
    let home = tempfile::tempdir().unwrap();
    let url = listing().await;
    let single = format!("{url}patch.nfo");
    rdm(home.path(), &["queue", "add", &single, "--ap"]).await;
    rdm(
        home.path(),
        &["queue", "add", &url, "--ap", "-o", "custom/"],
    )
    .await;
    assert!(!home.path().join("custom").exists());
    rdm(home.path(), &["queue", "start"]).await;
    check_listing(&home.path().join("custom"));
    assert_eq!(
        std::fs::read(home.path().join("Downloads/patch.nfo")).unwrap(),
        b"info"
    );
    assert!(!home.path().join("Downloads/Patch.v1.02").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn listing_cannot_write_through_a_symlink_under_the_output_directory() {
    let home = tempfile::tempdir().unwrap();
    let url = listing().await;
    let root = home.path().join("custom");
    let outside = tempfile::tempdir().unwrap();
    std::fs::create_dir(&root).unwrap();
    std::os::unix::fs::symlink(outside.path(), root.join("Patch.v1.02")).unwrap();
    rdm(home.path(), &[&url, "--ap", "-o", "custom"]).await;
    assert!(outside.path().read_dir().unwrap().next().is_none());
    assert!(!root.join("download.bin").exists());
}

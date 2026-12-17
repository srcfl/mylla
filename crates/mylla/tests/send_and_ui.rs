//! End-to-end integration tests for `mylla send` / `mylla receive` (AES-256-GCM + WASM gateway +
//! D10 blob isolation + static export) and the token-protected Local Web UI (`mylla ui`).

use std::{fs, net::SocketAddr};

use mylla::{
    api::types::{SendRequest, Status},
    daemon::{Daemon, Options},
    send::{SendError, download},
};
use tempfile::TempDir;

async fn test_daemon() -> (TempDir, Daemon) {
    let dir = TempDir::new().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(&home).unwrap();
    fs::write(
        home.join("config.toml"),
        "agent = \"alice-agent\"\nperson = \"alice\"\nrelay = \"off\"\nlookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n",
    )
    .unwrap();
    let options = Options {
        share_listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
        ui_port: Some(0),
        ..Options::default()
    };
    let daemon = Daemon::start(&home, options).await.unwrap();
    (dir, daemon)
}

#[tokio::test]
async fn send_receive_multi_chunk_enforces_d10_limits_revocation_and_static_export() {
    let (dir, daemon) = test_daemon().await;
    let folder_dir = dir.path().join("shared");
    fs::create_dir_all(&folder_dir).unwrap();

    // Create a 1.5 MiB multi-chunk file and a separate private file in the same folder.
    let mut big = vec![0u8; 1_500_000];
    blake3::Hasher::new().finalize_xof().fill(&mut big);
    fs::write(folder_dir.join("archive.bin"), &big).unwrap();
    let secret_payload = b"TOP-SECRET-OTHER-FILE-NEVER-LEAK";
    fs::write(folder_dir.join("private.txt"), secret_payload).unwrap();
    let secret_blob_hash = mylla_core::id::Hash::of(secret_payload).to_string();

    let shared = daemon.share(&folder_dir, None).await.unwrap();
    // Wait briefly until initial FS scan ingests both files.
    for _ in 0..100 {
        let list = daemon.list(Some(shared.name.clone()), "").await.unwrap();
        if list.files.len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let export_dir = dir.path().join("static-export");
    let reply = daemon
        .send_file(SendRequest {
            folder: Some(shared.name.clone()),
            path: "archive.bin".into(),
            note: Some("Encrypted 1.5 MiB payload".into()),
            expires_secs: Some(3600),
            max_downloads: Some(2),
            export: Some(export_dir.display().to_string()),
        })
        .await
        .unwrap();
    assert_eq!(reply.size, 1_500_000);
    assert!(reply.url.contains("/s/"));
    assert!(reply.url.contains('#'));

    let (base, _, _) = download::parse_share_url(&reply.url).unwrap();
    let http = reqwest::Client::new();

    // 1. Browser page and compiled WASM module are served with security headers.
    let page = http.get(&base).send().await.unwrap();
    assert_eq!(page.status(), reqwest::StatusCode::OK);
    assert_eq!(
        page.headers()
            .get("referrer-policy")
            .and_then(|v| v.to_str().ok()),
        Some("no-referrer")
    );
    let wasm = http
        .get(format!("{base}/mylla.wasm"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        &wasm[..4],
        b"\0asm",
        "served WASM must have WebAssembly magic"
    );

    // 2. D10 isolation: requesting another file's blob hash from the same folder store is refused.
    let leak = http
        .get(format!("{base}/blob/{secret_blob_hash}"))
        .send()
        .await
        .unwrap();
    assert_eq!(leak.status(), reqwest::StatusCode::NOT_FOUND);

    // 3. Wrong decryption key in fragment fails cleanly.
    let bad_url = format!("{base}#AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
    let err = download::receive(&bad_url, Some(&dir.path().join("bad.bin")))
        .await
        .unwrap_err();
    assert!(matches!(err, SendError::Crypto(_)), "got {err:?}");
    // Wait: manifest fetch counted as download #1; let's verify download #2 succeeds and #3 is Gone!

    // 4. Valid CLI receive downloads, decrypts, BLAKE3-verifies, and matches 1.5 MiB byte-for-byte.
    let out_file = dir.path().join("received.bin");
    let got = download::receive(&reply.url, Some(&out_file))
        .await
        .unwrap();
    assert_eq!(got.size, 1_500_000);
    assert_eq!(got.note.as_deref(), Some("Encrypted 1.5 MiB payload"));
    assert_eq!(fs::read(&out_file).unwrap(), big);

    // 5. Third download exceeds max_downloads=2 -> Gone (HTTP 410).
    let exhausted = download::receive(&reply.url, Some(&dir.path().join("third.bin")))
        .await
        .unwrap_err();
    assert!(matches!(exhausted, SendError::Gone), "got {exhausted:?}");

    // 6. Static export bundle exists and does not contain plaintext filename in encrypted manifest.
    let bundle = export_dir.join("s").join(&reply.id);
    assert!(bundle.join("index.html").is_file());
    assert!(bundle.join("mylla.wasm").is_file());
    let man_ct = fs::read(bundle.join("manifest")).unwrap();
    assert!(
        !man_ct
            .windows(b"archive.bin".len())
            .any(|w| w == b"archive.bin"),
        "manifest must be encrypted (zero-knowledge filename)"
    );

    // 7. Revocation returns 404 NotFound.
    let revoked = daemon.revoke_send(&reply.id[..8]).unwrap();
    assert!(revoked.revoked);
    let after_revoke = http.get(&base).send().await.unwrap();
    assert_eq!(after_revoke.status(), reqwest::StatusCode::NOT_FOUND);

    daemon.close().await;
}

#[tokio::test]
async fn send_standalone_disk_file_outside_any_folder() {
    let (dir, daemon) = test_daemon().await;
    let file = dir.path().join("standalone.txt");
    let data = b"hello from outside any mylla folder!\n".repeat(400);
    fs::write(&file, &data).unwrap();

    let reply = daemon
        .send_file(SendRequest {
            path: file.display().to_string(),
            ..SendRequest::default()
        })
        .await
        .unwrap();
    let out = dir.path().join("out.txt");
    let got = download::receive(&reply.url, Some(&out)).await.unwrap();
    assert_eq!(got.name, "standalone.txt");
    assert_eq!(fs::read(&out).unwrap(), data);

    daemon.close().await;
}

#[tokio::test]
async fn local_web_ui_enforces_bearer_token_and_host_header() {
    let (dir, daemon) = test_daemon().await;
    let folder_dir = dir.path().join("notes");
    fs::create_dir_all(&folder_dir).unwrap();
    fs::write(folder_dir.join("hello.md"), "# Hi from Mylla\n").unwrap();
    let shared = daemon.share(&folder_dir, None).await.unwrap();

    let ui = daemon.ui_info().await.unwrap();
    let (base, frag) = ui.url.split_once("#token=").unwrap();
    let base = base.trim_end_matches('/');
    let token = frag;

    let http = reqwest::Client::new();

    // Missing token -> 401
    let r = http.get(format!("{base}/api/status")).send().await.unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Wrong token -> 401
    let r = http
        .get(format!("{base}/api/status"))
        .header("Authorization", "Bearer deadbeef")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::UNAUTHORIZED);

    // DNS rebinding Host header -> 403
    let r = http
        .get(format!("{base}/api/status"))
        .header("Host", "evil.example.com")
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::FORBIDDEN);

    // Index page -> 200 HTML
    let r = http.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let html = r.text().await.unwrap();
    assert!(html.contains("Mylla"));

    // Authenticated status -> 200 with our shared folder
    let st: Status = http
        .get(format!("{base}/api/status"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st.folders.len(), 1);
    assert_eq!(st.folders[0].name, shared.name);

    daemon.close().await;
}

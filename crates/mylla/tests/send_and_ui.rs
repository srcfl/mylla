//! End-to-end integration tests for `mylla send` / `mylla receive` (AES-256-GCM + WASM gateway +
//! D10 blob isolation + static export) and the token-protected Local Web UI (`mylla ui`).

use std::{fs, net::SocketAddr, path::Path, time::Duration};

use mylla::{
    api::types::{LogEntry, SendRequest, SendsReply, Status},
    daemon::{Daemon, Options},
    send::{SendError, download},
};
use reqwest::StatusCode;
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
    // It got no further than the manifest, so it does not count as a download.

    // 4. Valid CLI receive downloads, decrypts, BLAKE3-verifies, and matches 1.5 MiB byte-for-byte.
    let out_file = dir.path().join("received.bin");
    let got = download::receive(&reply.url, Some(&out_file))
        .await
        .unwrap();
    assert_eq!(got.size, 1_500_000);
    assert_eq!(got.note.as_deref(), Some("Encrypted 1.5 MiB payload"));
    assert_eq!(fs::read(&out_file).unwrap(), big);

    // 5. Third download exceeds max_downloads=2 -> Gone (HTTP 410).
    let second = dir.path().join("second.bin");
    download::receive(&reply.url, Some(&second)).await.unwrap();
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
    let revoked = daemon.revoke_send(&reply.id[..8]).await.unwrap();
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

#[tokio::test]
async fn laptop_uploads_ciphertext_to_vps_relay_and_recipient_downloads_while_laptop_is_offline() {
    let dir = TempDir::new().unwrap();
    let vps_home = dir.path().join("vps");
    let laptop_home = dir.path().join("laptop");
    fs::create_dir_all(&vps_home).unwrap();
    fs::create_dir_all(&laptop_home).unwrap();
    for home in [&vps_home, &laptop_home] {
        fs::write(
            home.join("config.toml"),
            "agent = \"tester\"\nperson = \"fredrik\"\nrelay = \"off\"\nlookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n",
        )
        .unwrap();
    }

    let upload_token = "super-secret-vps-token-123";
    let vps = Daemon::start(
        &vps_home,
        Options {
            seed: true,
            share_listen: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
            share_upload_token: Some(upload_token.into()),
            ..Options::default()
        },
    )
    .await
    .unwrap();
    let vps_addr = vps.share_server_addr().await.expect("VPS share server up");
    let vps_url = format!("http://127.0.0.1:{}", vps_addr.port());

    let http = reqwest::Client::new();
    // Landing page & healthz work.
    assert_eq!(
        http.get(format!("{vps_url}/healthz"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "ok"
    );
    assert!(
        http.get(&vps_url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .contains("Mylla")
    );

    // Unauthenticated upload to VPS is rejected with 401.
    let unauth = http
        .put(format!(
            "{vps_url}/v1/upload/00000000000000000000000000000001/manifest"
        ))
        .body(vec![1, 2, 3])
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Laptop daemon configured with share_relay -> VPS.
    let laptop = Daemon::start(
        &laptop_home,
        Options {
            share_relay: Some(vps_url.clone()),
            share_upload_token: Some(upload_token.into()),
            ..Options::default()
        },
    )
    .await
    .unwrap();

    // Create a 1.2 MiB multi-chunk file with recognizable filename and marker bytes.
    let src_file = dir.path().join("confidential-budget-2026.bin");
    let mut payload = vec![0u8; 1_200_000];
    blake3::Hasher::new().finalize_xof().fill(&mut payload);
    let marker = b"SUPER-SECRET-PLAINTEXT-MARKER-9999";
    payload[500..500 + marker.len()].copy_from_slice(marker);
    fs::write(&src_file, &payload).unwrap();

    let sent = laptop
        .send_file(SendRequest {
            path: src_file.display().to_string(),
            note: Some("Offline relay test".into()),
            expires_secs: Some(3600),
            max_downloads: Some(2),
            ..SendRequest::default()
        })
        .await
        .unwrap();
    assert!(sent.url.starts_with(&vps_url), "got {}", sent.url);

    // Verify ZERO-KNOWLEDGE on VPS disk: neither filename nor plaintext marker appears anywhere.
    let relay_dir = vps_home.join("relay").join(&sent.id);
    assert!(relay_dir.join("manifest").is_file());
    let man_disk = fs::read(relay_dir.join("manifest")).unwrap();
    assert!(
        !man_disk
            .windows(b"confidential-budget-2026.bin".len())
            .any(|w| w == b"confidential-budget-2026.bin"),
        "VPS must never see plaintext filename"
    );
    for entry in fs::read_dir(relay_dir.join("blob")).unwrap() {
        let blob_bytes = fs::read(entry.unwrap().path()).unwrap();
        assert!(
            !blob_bytes.windows(marker.len()).any(|w| w == marker),
            "VPS must never see plaintext file bytes"
        );
    }

    // CLOSE THE LAPTOP COMPLETELY! The link must still work from the VPS alone.
    laptop.close().await;
    drop(laptop);

    let out_file = dir.path().join("downloaded-while-laptop-offline.bin");
    let got = download::receive(&sent.url, Some(&out_file)).await.unwrap();
    assert_eq!(got.name, "confidential-budget-2026.bin");
    assert_eq!(got.note.as_deref(), Some("Offline relay test"));
    assert_eq!(fs::read(&out_file).unwrap(), payload);

    // Restart laptop and revoke the share -> must wipe ciphertext off the VPS too!
    let laptop2 = Daemon::start(
        &laptop_home,
        Options {
            share_relay: Some(vps_url.clone()),
            share_upload_token: Some(upload_token.into()),
            ..Options::default()
        },
    )
    .await
    .unwrap();
    laptop2.revoke_send(&sent.id).await.unwrap();
    assert!(
        !relay_dir.exists(),
        "VPS relay directory must be deleted on revoke"
    );
    let after = download::receive(&sent.url, Some(&dir.path().join("gone.bin")))
        .await
        .unwrap_err();
    assert!(matches!(after, SendError::NotFound), "got {after:?}");

    laptop2.close().await;
    vps.close().await;
}

const TOKEN: &str = "a-token-for-tests";

fn new_home(dir: &TempDir, name: &str) -> std::path::PathBuf {
    let home = dir.path().join(name);
    fs::create_dir_all(&home).unwrap();
    fs::write(
        home.join("config.toml"),
        "agent = \"tester\"\nperson = \"alice\"\nrelay = \"off\"\nlookup = \"off\"\nlisten = \"127.0.0.1:0\"\nmyllra = \"off\"\n",
    )
    .unwrap();
    home
}

/// A seed that takes shares for others, at this port.
async fn start_relay(home: &Path, port: u16) -> Daemon {
    let options = Options {
        seed: true,
        share_listen: Some(SocketAddr::from(([127, 0, 0, 1], port))),
        share_upload_token: Some(TOKEN.into()),
        ..Options::default()
    };
    Daemon::start(home, options).await.unwrap()
}

async fn start_sender(home: &Path, relay: &str) -> Daemon {
    let options = Options {
        share_relay: Some(relay.into()),
        share_upload_token: Some(TOKEN.into()),
        ..Options::default()
    };
    Daemon::start(home, options).await.unwrap()
}

async fn address(relay: &Daemon) -> (u16, String) {
    let port = relay.share_server_addr().await.unwrap().port();
    (port, format!("http://127.0.0.1:{port}"))
}

fn a_file(dir: &TempDir) -> String {
    let file = dir.path().join("report.txt");
    fs::write(&file, b"a line of a report\n".repeat(9000)).unwrap();
    file.display().to_string()
}

/// Whoever opens the page to look has not downloaded anything. One who started may finish, also on
/// a share that reached its limit, and nobody else may.
#[tokio::test]
async fn only_a_download_that_starts_counts_toward_the_limit() {
    let dir = TempDir::new().unwrap();
    let relay = start_relay(&new_home(&dir, "relay"), 0).await;
    let (_, relay_url) = address(&relay).await;
    let over_relay = start_sender(&new_home(&dir, "sender"), &relay_url).await;
    let (_local_dir, local) = test_daemon().await;
    let http = reqwest::Client::new();

    for sender in [&over_relay, &local] {
        let request = SendRequest {
            path: a_file(&dir),
            max_downloads: Some(1),
            export: Some(dir.path().join("export").display().to_string()),
            ..SendRequest::default()
        };
        let sent = sender.send_file(request).await.unwrap();
        let (base, _, _) = download::parse_share_url(&sent.url).unwrap();
        for _ in 0..3 {
            let page = http.get(&base).send().await.unwrap();
            assert_eq!(page.status(), StatusCode::OK);
            let manifest = http.get(format!("{base}/manifest")).send().await.unwrap();
            assert_eq!(manifest.status(), StatusCode::OK);
        }

        // One of two that start at once gets in.
        let start = || http.post(format!("{base}/download")).send();
        let (a, b) = tokio::join!(start(), start());
        let (a, b) = (a.unwrap(), b.unwrap());
        let (first, second) = match a.status() {
            StatusCode::OK => (a, b),
            _ => (b, a),
        };
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(second.status(), StatusCode::GONE);
        let ticket = first.text().await.unwrap();
        assert!(!ticket.is_empty());

        // The export names the blobs of the share.
        let blobs = dir.path().join("export/s").join(&sent.id).join("blob");
        let blob = fs::read_dir(blobs).unwrap().next().unwrap().unwrap();
        let blob = format!("{base}/blob/{}", blob.file_name().display());
        let status = async |ticket: Option<&str>| {
            let request = http.get(&blob);
            let request = match ticket {
                Some(ticket) => request.header("x-mylla-ticket", ticket),
                None => request,
            };
            request.send().await.unwrap().status()
        };
        assert_eq!(status(Some(&ticket)).await, StatusCode::OK);
        assert_eq!(status(None).await, StatusCode::GONE);
        assert_eq!(status(Some("another")).await, StatusCode::GONE);
        let end = http.delete(format!("{base}/download"));
        let end = end.header("x-mylla-ticket", &ticket).send().await.unwrap();
        assert!(end.status().is_success());
        assert_eq!(status(Some(&ticket)).await, StatusCode::GONE);

        let late = download::receive(&sent.url, Some(&dir.path().join("late.txt"))).await;
        assert!(matches!(late, Err(SendError::Gone)), "got {late:?}");
        let SendsReply { shares, .. } = sender.refresh_sends().await;
        assert_eq!((shares[0].downloads, shares[0].expired), (1, true));
    }
    over_relay.close().await;
    local.close().await;
    relay.close().await;
}

/// The relay deletes a share when it says so, or it says no: a link never ends at another time than
/// the sender was told.
#[tokio::test]
async fn a_relay_refuses_a_lifetime_that_it_would_not_keep() {
    let dir = TempDir::new().unwrap();
    let relay_home = new_home(&dir, "relay");
    let relay = start_relay(&relay_home, 0).await;
    let (_, relay_url) = address(&relay).await;
    let sender = start_sender(&new_home(&dir, "sender"), &relay_url).await;
    let day = 24 * 3600;
    let send = |expires_secs| {
        sender.send_file(SendRequest {
            path: a_file(&dir),
            expires_secs: Some(expires_secs),
            ..SendRequest::default()
        })
    };
    for refused in [0, 90 * day] {
        let error = send(refused).await.unwrap_err();
        assert!(error.to_string().contains("30 days"), "{error}");
    }
    assert!(sender.list_sends().shares.is_empty());

    let sent = send(30 * day).await.unwrap();
    let meta = fs::read_to_string(relay_home.join("relay").join(&sent.id).join("meta.json"));
    let meta: serde_json::Value = serde_json::from_str(&meta.unwrap()).unwrap();
    let on_relay = meta["expires_ms"].as_i64().unwrap();
    let told = sent.expires_ms.unwrap();
    assert!((on_relay - told).abs() < 60_000, "{on_relay} {told}");

    // A share that the relay does not have for a while is not given up.
    let on_relay = relay_home.join("relay").join(&sent.id);
    let away = dir.path().join("away");
    for (from, to, expired) in [(&on_relay, &away, true), (&away, &on_relay, false)] {
        fs::rename(from, to).unwrap();
        assert_eq!(sender.refresh_sends().await.shares[0].expired, expired);
    }

    // A sender of another version hears it from the relay.
    let id = "0123456789abcdef0123456789abcdef";
    for refused in [0, 90 * day] {
        let url = format!("{relay_url}/v1/upload/{id}/manifest?expires_secs={refused}");
        let put = reqwest::Client::new().put(url).bearer_auth(TOKEN);
        let status = put.body(vec![1, 2, 3]).send().await.unwrap().status();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!relay_home.join("relay").join(id).join("manifest").exists());
    }
    sender.close().await;
    relay.close().await;
}

/// A link that the relay still answers is not called revoked, and the daemon has the relay delete it
/// once it can.
#[tokio::test]
async fn a_share_that_is_revoked_while_the_relay_is_down_goes_once_it_is_up() {
    let dir = TempDir::new().unwrap();
    let (relay_home, home) = (new_home(&dir, "relay"), new_home(&dir, "sender"));
    let relay = start_relay(&relay_home, 0).await;
    let (port, relay_url) = address(&relay).await;
    let sender = start_sender(&home, &relay_url).await;
    let request = SendRequest {
        path: a_file(&dir),
        ..SendRequest::default()
    };
    let sent = sender.send_file(request).await.unwrap();

    relay.close().await;
    drop(relay);
    let reply = sender.revoke_send(&sent.id).await.unwrap();
    assert!(!reply.revoked && reply.pending.is_some(), "{reply:?}");
    let share = &sender.list_sends().shares[0];
    assert!(share.revoke_pending);

    let relay = start_relay(&relay_home, port).await;
    let on_relay = relay_home.join("relay").join(&sent.id);
    assert!(on_relay.exists());
    // It tries every 30 s, and when it starts.
    sender.close().await;
    drop(sender);
    let sender = start_sender(&home, &relay_url).await;
    for _ in 0..100 {
        if !sender.list_sends().shares[0].revoke_pending {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let share = &sender.list_sends().shares[0];
    assert!(share.revoked && !share.revoke_pending);
    assert!(!on_relay.exists());
    let late = download::receive(&sent.url, Some(&dir.path().join("late.txt"))).await;
    assert!(matches!(late, Err(SendError::NotFound)), "got {late:?}");
    sender.close().await;
    relay.close().await;
}

/// A link to this computer says so, and works again after the daemon starts again.
#[tokio::test]
async fn a_local_link_outlives_a_restart_of_the_daemon() {
    let dir = TempDir::new().unwrap();
    let home = new_home(&dir, "home");
    let daemon = Daemon::start(&home, Options::default()).await.unwrap();
    let request = SendRequest {
        path: a_file(&dir),
        ..SendRequest::default()
    };
    let sent = daemon.send_file(request).await.unwrap();
    assert!(sent.local_only);
    daemon.close().await;
    drop(daemon);

    let daemon = Daemon::start(&home, Options::default()).await.unwrap();
    let url = daemon.list_sends().shares[0].url.clone();
    assert!(url.starts_with("http://127.0.0.1:"), "{url}");
    let out = dir.path().join("out.txt");
    download::receive(&url, Some(&out)).await.unwrap();
    assert_eq!(fs::read(&out).unwrap(), fs::read(a_file(&dir)).unwrap());
    daemon.close().await;
}

/// The page says that a link no longer works, rather than the server in bare text.
#[tokio::test]
async fn a_missing_share_still_gets_the_page() {
    let (_dir, daemon) = test_daemon().await;
    let port = daemon.share_server_addr().await.unwrap().port();
    let url = format!("http://127.0.0.1:{port}/s/0123456789abcdef0123456789abcdef");
    let page = reqwest::get(&url).await.unwrap();
    assert_eq!(page.status(), StatusCode::NOT_FOUND);
    assert!(page.text().await.unwrap().contains("<title>Mylla"));
    let wasm = reqwest::get(format!("{url}/mylla.wasm")).await.unwrap();
    assert_eq!(wasm.status(), StatusCode::OK);
    daemon.close().await;
}

/// The UI watches all folders at once, also when there is more than one.
#[tokio::test]
async fn the_ui_hears_of_changes_in_every_folder() {
    let (dir, daemon) = test_daemon().await;
    let ui = daemon.ui_info().await.unwrap();
    let (base, token) = ui.url.split_once("/#token=").unwrap();
    for name in ["one", "two"] {
        fs::create_dir_all(dir.path().join(name)).unwrap();
        daemon.share(&dir.path().join(name), None).await.unwrap();
    }
    let watch = format!("{base}/api/watch?token={token}");
    let mut stream = reqwest::get(&watch).await.unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    for name in ["two", "one"] {
        let file = dir.path().join(name).join("a.md");
        fs::write(file, format!("in {name}\n")).unwrap();
        let mut got = String::new();
        while !got.ends_with("\n\n") || !got.contains("data:") {
            let chunk = tokio::time::timeout(Duration::from_secs(20), stream.chunk());
            let chunk = chunk.await.expect("an event in time").unwrap().unwrap();
            got.push_str(&String::from_utf8_lossy(&chunk));
        }
        let data = got.lines().find_map(|line| line.strip_prefix("data:"));
        let entry: LogEntry = serde_json::from_str(data.unwrap()).unwrap();
        assert_eq!(entry.folder.as_deref(), Some(name));
        assert_eq!(entry.path, "a.md");
        assert!(entry.wall_ms > 0);
    }
    daemon.close().await;
}

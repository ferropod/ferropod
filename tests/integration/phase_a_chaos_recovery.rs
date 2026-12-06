//! Phase A Crash-Recovery & Chaos Integration Tests.
//!
//! Spawns the real `ferropod` binary, drives concurrent DB (MVCC & WAL), KV, Queue,
//! Blob, and Search workloads, injects `SIGKILL`, restarts against the same `data_dir`,
//! and asserts:
//! - Zero data corruption (`PRAGMA integrity_check` + exact payload/checksum verification)
//! - Automatic Turso WAL/MVCC recovery of all acknowledged writes
//! - Queue lease reclamation (`reap_expired`) and redelivery of crashed in-flight jobs
//! - Zero orphaned temporary files in `data_dir`

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

static CHAOS_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn chaos_worker_wasm_bytes() -> Vec<u8> {
    CHAOS_WORKER_WASM
        .get_or_init(|| {
            let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            let worker_manifest = manifest_dir.join("tests/fixtures/chaos_worker/Cargo.toml");
            let target_dir = manifest_dir.join("target/chaos-worker");
            let wasm_path = target_dir.join("wasm32-wasip2/release/chaos_worker.wasm");
            if !wasm_path.exists() {
                let status = Command::new("cargo")
                    .args([
                        "build",
                        "--offline",
                        "--manifest-path",
                        worker_manifest.to_str().unwrap(),
                        "--target",
                        "wasm32-wasip2",
                        "--release",
                        "--target-dir",
                        target_dir.to_str().unwrap(),
                    ])
                    .status()
                    .expect("failed to invoke cargo build for chaos_worker");
                assert!(status.success(), "building chaos_worker failed");
            }
            std::fs::read(&wasm_path).expect("failed to read compiled chaos_worker.wasm")
        })
        .clone()
}

static CHAOS_BIN_COPY: OnceLock<(tempfile::TempDir, PathBuf)> = OnceLock::new();

fn ferropod_bin() -> PathBuf {
    let (_dir, path) = CHAOS_BIN_COPY.get_or_init(|| {
        let src = PathBuf::from(env!("CARGO_BIN_EXE_ferropod"));
        let dir = tempfile::tempdir().expect("create temp dir for ferropod binary copy");
        let dst = dir.path().join("ferropod");
        std::fs::copy(&src, &dst).expect("copy CARGO_BIN_EXE_ferropod");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&dst).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&dst, perms).unwrap();
        }
        (dir, dst)
    });
    path.clone()
}

fn pick_free_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

struct ChildGuard {
    child: Option<Child>,
    log_path: PathBuf,
}

impl ChildGuard {
    fn spawn_serve(
        data_dir: &Path,
        log_dir: &Path,
        master_key: &str,
        port: u16,
        label: &str,
    ) -> Self {
        let log_path = log_dir.join(format!("ferropod_{label}.log"));
        let stdout_file: File = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)
            .expect("open child log file");
        let stderr_file = stdout_file.try_clone().expect("clone log handle");

        let child = Command::new(ferropod_bin())
            .args([
                "serve",
                "--profile",
                "low-mem",
                "--bind",
                &format!("127.0.0.1:{port}"),
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--master-key",
                master_key,
            ])
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .expect("failed to spawn ferropod serve");

        Self {
            child: Some(child),
            log_path,
        }
    }

    fn kill_sigkill(&mut self) -> ExitStatus {
        let mut child = self.child.take().expect("child already reaped");
        // std::process::Child::kill sends SIGKILL on Unix.
        child.kill().expect("failed to send SIGKILL to ferropod");
        child.wait().expect("failed to wait on killed ferropod")
    }

    fn shutdown_sigterm(&mut self) -> ExitStatus {
        let mut child = self.child.take().expect("child already reaped");
        let pid = child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        child.wait().expect("failed to wait on stopped ferropod")
    }

    fn read_logs(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn bootstrap_admin_token(data_dir: &Path, master_key: &str) -> String {
    let output = Command::new(ferropod_bin())
        .args([
            "token",
            "create",
            "--name",
            "chaos-admin",
            "--scope",
            "admin",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--master-key",
            master_key,
        ])
        .output()
        .expect("failed to run ferropod token create");
    assert!(
        output.status.success(),
        "token create failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .expect("expected token line on stdout")
        .trim()
        .to_string()
}

async fn wait_for_healthz(client: &Client, base_url: &str, guard: &ChildGuard) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(resp) = client.get(format!("{base_url}/_healthz")).send().await {
            if resp.status() == StatusCode::OK {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "ferropod failed to become healthy in time; logs:\n{}",
            guard.read_logs()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn api_json(
    client: &Client,
    method: reqwest::Method,
    url: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = client.request(method, url).bearer_auth(token);
    if let Some(val) = body {
        req = req.json(&val);
    }
    let resp = req.send().await.expect("HTTP request failed");
    let status = resp.status();
    let bytes = resp.bytes().await.unwrap_or_default();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, parsed)
}

fn find_orphaned_temp_files(data_dir: &Path) -> Vec<PathBuf> {
    let mut orphans = Vec::new();
    let mut stack = vec![data_dir.to_path_buf()];
    let blobs_tmp_dir = data_dir.join("blobs").join("_tmp");

    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            let fname = entry.file_name();
            let fname_s = fname.to_string_lossy();

            if meta.is_dir() {
                if fname_s == ".tmp" || fname_s == ".pending_restore" {
                    orphans.push(path);
                } else {
                    stack.push(path);
                }
                continue;
            }

            if path.starts_with(&blobs_tmp_dir) {
                orphans.push(path);
                continue;
            }

            if fname_s.ends_with(".tmp")
                || fname_s.contains(".tmp.")
                || fname_s.starts_with(".ferropod-update-")
                || fname_s == ".pending_restore"
            {
                orphans.push(path);
            }
        }
    }
    orphans
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

async fn verify_all_turso_dbs_integrity(data_dir: &Path) {
    let mut db_paths = vec![
        data_dir.join("core.db"),
        data_dir.join("kv.db"),
        data_dir.join("queue.db"),
        data_dir.join("search.db"),
    ];
    let user_dbs_dir = data_dir.join("dbs");
    if let Ok(entries) = std::fs::read_dir(&user_dbs_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().is_some_and(|e| e == "db") {
                db_paths.push(p);
            }
        }
    }

    for path in db_paths {
        assert!(path.exists(), "expected database file {}", path.display());
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap_or_else(|e| panic!("open {} for integrity_check: {e}", path.display()));
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("PRAGMA integrity_check", ())
            .await
            .unwrap_or_else(|e| panic!("PRAGMA integrity_check on {}: {e}", path.display()));
        let row =
            rows.next().await.unwrap().unwrap_or_else(|| {
                panic!("no integrity_check row returned for {}", path.display())
            });
        let status: String = row.get(0).unwrap();
        assert_eq!(
            status,
            "ok",
            "database {} failed PRAGMA integrity_check: {status}",
            path.display()
        );
    }
}

#[tokio::test]
async fn chaos_sigkill_concurrent_writes_wal_recovery_lease_reclamation_and_clean_temp() {
    let data_dir = tempfile::tempdir().unwrap();
    let log_dir = tempfile::tempdir().unwrap();
    let master_key = "chaos-recovery-master-key-32bytes!";
    let admin_token = bootstrap_admin_token(data_dir.path(), master_key);
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let port1 = pick_free_port();
    let base1 = format!("http://127.0.0.1:{port1}");
    let mut guard1 =
        ChildGuard::spawn_serve(data_dir.path(), log_dir.path(), master_key, port1, "run1");
    wait_for_healthz(&client, &base1, &guard1).await;

    // 1. Provision project, chaos_worker, DBs (mvcc + wal), KV, Queues, Bucket, Search
    let (st, proj) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/projects"),
        &admin_token,
        Some(json!({ "name": "chaos-app" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create project: {proj}");
    let proj_id = proj["id"].as_str().unwrap().to_string();

    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/kv"),
        &admin_token,
        Some(json!({ "name": "chaos-kv", "project_id": proj_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, mvcc_db) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/dbs"),
        &admin_token,
        Some(json!({ "name": "chaos_mvcc", "project_id": proj_id, "journal_mode": "mvcc" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create mvcc db: {mvcc_db}");
    let mvcc_db_id = mvcc_db["id"].as_str().unwrap().to_string();

    let (st, wal_db) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/dbs"),
        &admin_token,
        Some(json!({ "name": "chaos_wal", "project_id": proj_id, "journal_mode": "wal" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create wal db: {wal_db}");
    let wal_db_id = wal_db["id"].as_str().unwrap().to_string();

    for db_id in [&mvcc_db_id, &wal_db_id] {
        let (st, res) = api_json(
            &client,
            reqwest::Method::POST,
            &format!("{base1}/_api/v1/dbs/{db_id}/execute"),
            &admin_token,
            Some(json!({
                "statements": [{
                    "sql": "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, writer INTEGER NOT NULL, seq INTEGER NOT NULL, checksum TEXT NOT NULL)"
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "create events table: {res}");
    }

    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/buckets"),
        &admin_token,
        Some(json!({ "name": "chaos-bucket", "project_id": proj_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, search_idx) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/search"),
        &admin_token,
        Some(json!({
            "name": "chaos-search",
            "project_id": proj_id,
            "engine": "tantivy",
            "tokenizer": "multilingual",
            "writer_budget_mb": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create search index: {search_idx}");
    let search_id = search_idx["id"].as_str().unwrap().to_string();

    // Upload chaos_worker.wasm and deploy
    let wasm_bytes = chaos_worker_wasm_bytes();
    let up_resp = client
        .put(format!(
            "{base1}/_api/v1/projects/{proj_id}/artifacts/worker.wasm"
        ))
        .bearer_auth(&admin_token)
        .body(wasm_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(up_resp.status(), StatusCode::CREATED);
    let up_json: Value = up_resp.json().await.unwrap();
    let artifact_path = up_json["artifact_path"].as_str().unwrap().to_string();

    let (st, dep) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/projects/{proj_id}/deployments"),
        &admin_token,
        Some(json!({
            "artifact_path": artifact_path,
            "target_env": "prod",
            "bindings": {
                "kv": { "KV": "chaos-kv" },
                "db": { "DB": mvcc_db_id },
                "bucket": { "BUCKET": "chaos-bucket" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create deployment: {dep}");

    // Queue 1: consumer-backed queue with 5s lease for crash lease reclamation
    let (st, q_lease) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/queues"),
        &admin_token,
        Some(json!({
            "name": "chaos-lease-q",
            "project_id": proj_id,
            "consumer_project_id": proj_id,
            "max_concurrency": 2,
            "batch_size": 1,
            "lease_secs": 5,
            "max_attempts": 5,
            "retry_backoff_secs": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create lease queue: {q_lease}");

    // Queue 2: durable queue without consumer so pending jobs survive SIGKILL
    let (st, q_dur) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/queues"),
        &admin_token,
        Some(json!({
            "name": "chaos-durable-q",
            "project_id": proj_id,
            "lease_secs": 30,
            "max_attempts": 3
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create durable queue: {q_dur}");

    // 2. Concurrent Blob uploads (verified byte-for-byte after SIGKILL & restart)
    let mut expected_blobs: HashMap<String, (Vec<u8>, String)> = HashMap::new();
    let mut blob_handles = Vec::new();
    for i in 0..12usize {
        let key = format!("dir/blob_{i:02}.bin");
        let payload: Vec<u8> = (0..(24 * 1024))
            .map(|b| ((b + i * 31) % 251) as u8)
            .collect();
        let digest = sha256_hex(&payload);
        expected_blobs.insert(key.clone(), (payload.clone(), digest));

        let c = client.clone();
        let url = format!("{base1}/_blob/chaos-bucket/{key}");
        let tok = admin_token.clone();
        blob_handles.push(tokio::spawn(async move {
            let resp = c
                .put(url)
                .bearer_auth(tok)
                .header("content-type", "application/octet-stream")
                .body(payload)
                .send()
                .await
                .unwrap();
            assert!(
                resp.status().is_success(),
                "blob upload failed with status {}",
                resp.status()
            );
        }));
    }
    for h in blob_handles {
        h.await.unwrap();
    }

    // 3. Enqueue lease-reclamation job and wait until chaos_worker claims it
    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base1}/_api/v1/queues/chaos-lease-q/enqueue"),
        &admin_token,
        Some(json!({ "payload": "hold-until-kill:lease-1" })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);

    let claim_deadline = Instant::now() + Duration::from_secs(10);
    let claimed_at = loop {
        let (st, _) = api_json(
            &client,
            reqwest::Method::GET,
            &format!("{base1}/_api/v1/kv/chaos-kv/claimed:lease-1"),
            &admin_token,
            None,
        )
        .await;
        if st == StatusCode::OK {
            break Instant::now();
        }
        assert!(
            Instant::now() < claim_deadline,
            "worker never claimed lease-1 before deadline; logs:\n{}",
            guard1.read_logs()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    // 4. Drive active concurrent DB (MVCC & WAL), KV, Queue, and Search writes while injecting SIGKILL
    let stop_writers = Arc::new(AtomicBool::new(false));
    let committed_mvcc = Arc::new(Mutex::new(Vec::<(i64, i64, String)>::new()));
    let committed_wal = Arc::new(Mutex::new(Vec::<(i64, i64, String)>::new()));
    let committed_kv = Arc::new(Mutex::new(HashMap::<String, String>::new()));
    let committed_queue_ids = Arc::new(Mutex::new(HashSet::<i64>::new()));
    let committed_search_ids = Arc::new(Mutex::new(HashSet::<String>::new()));

    let mut writers = Vec::new();

    // MVCC + WAL DB writers (2 each)
    for (db_id, store_vec, prefix) in [
        (mvcc_db_id.clone(), committed_mvcc.clone(), "mvcc"),
        (wal_db_id.clone(), committed_wal.clone(), "wal"),
    ] {
        for w in 0..2i64 {
            let c = client.clone();
            let b = base1.clone();
            let tok = admin_token.clone();
            let id = db_id.clone();
            let stop = stop_writers.clone();
            let rec = store_vec.clone();
            writers.push(tokio::spawn(async move {
                let mut seq = 1i64;
                while !stop.load(Ordering::Relaxed) {
                    let checksum = format!("{prefix}-w{w}-s{seq}");
                    let res = c
                        .post(format!("{b}/_api/v1/dbs/{id}/execute"))
                        .bearer_auth(&tok)
                        .json(&json!({
                            "statements": [{
                                "sql": "INSERT INTO events (writer, seq, checksum) VALUES (?1, ?2, ?3)",
                                "params": [w, seq, checksum]
                            }]
                        }))
                        .send()
                        .await;
                    if let Ok(r) = res {
                        if r.status() == StatusCode::OK {
                            rec.lock().unwrap().push((w, seq, checksum));
                            seq += 1;
                        }
                    }
                }
            }));
        }
    }

    // KV writers (3 concurrent tasks)
    for w in 0..3usize {
        let c = client.clone();
        let b = base1.clone();
        let tok = admin_token.clone();
        let stop = stop_writers.clone();
        let rec = committed_kv.clone();
        writers.push(tokio::spawn(async move {
            let mut seq = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("chaos_k_{w}_{seq}");
                let val = format!("val_{w}_{seq}");
                let res = c
                    .put(format!("{b}/_api/v1/kv/chaos-kv/{key}"))
                    .bearer_auth(&tok)
                    .json(&json!({ "value": val }))
                    .send()
                    .await;
                if let Ok(r) = res {
                    if r.status().is_success() {
                        rec.lock().unwrap().insert(key, val);
                        seq += 1;
                    }
                }
            }
        }));
    }

    // Durable queue producers (2 concurrent tasks)
    for w in 0..2usize {
        let c = client.clone();
        let b = base1.clone();
        let tok = admin_token.clone();
        let stop = stop_writers.clone();
        let rec = committed_queue_ids.clone();
        writers.push(tokio::spawn(async move {
            let mut seq = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let res = c
                    .post(format!("{b}/_api/v1/queues/chaos-durable-q/enqueue"))
                    .bearer_auth(&tok)
                    .json(&json!({ "payload": format!("durable-{w}-{seq}") }))
                    .send()
                    .await;
                if let Ok(r) = res {
                    if r.status() == StatusCode::ACCEPTED {
                        if let Ok(v) = r.json::<Value>().await {
                            if let Some(id) = v["job_id"].as_i64() {
                                rec.lock().unwrap().insert(id);
                            }
                        }
                        seq += 1;
                    }
                }
            }
        }));
    }

    // Tantivy Search batch writers (2 concurrent tasks)
    for w in 0..2usize {
        let c = client.clone();
        let b = base1.clone();
        let tok = admin_token.clone();
        let sid = search_id.clone();
        let stop = stop_writers.clone();
        let rec = committed_search_ids.clone();
        writers.push(tokio::spawn(async move {
            let mut batch_idx = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let mut docs = Vec::with_capacity(5);
                let mut ids = Vec::with_capacity(5);
                for j in 0..5 {
                    let doc_id = format!("sdoc_{w}_{batch_idx}_{j}");
                    ids.push(doc_id.clone());
                    docs.push(json!({
                        "id": doc_id,
                        "title": format!("Chaos search item {w} {batch_idx}"),
                        "body": "ferropod crash recovery marker",
                        "category": "chaos"
                    }));
                }
                let res = c
                    .post(format!("{b}/_api/v1/search/{sid}/docs/batch"))
                    .bearer_auth(&tok)
                    .json(&json!({ "docs": docs }))
                    .send()
                    .await;
                if let Ok(r) = res {
                    if r.status() == StatusCode::CREATED {
                        let mut g = rec.lock().unwrap();
                        for id in ids {
                            g.insert(id);
                        }
                        batch_idx += 1;
                    }
                }
            }
        }));
    }

    // Let concurrent writers generate real load across all stores, then SIGKILL mid-flight.
    let load_deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let ready = !committed_mvcc.lock().unwrap().is_empty()
            && !committed_wal.lock().unwrap().is_empty()
            && !committed_kv.lock().unwrap().is_empty()
            && !committed_queue_ids.lock().unwrap().is_empty()
            && !committed_search_ids.lock().unwrap().is_empty();
        if ready && Instant::now() >= claimed_at + Duration::from_millis(600) {
            break;
        }
        assert!(Instant::now() < load_deadline, "writers stalled");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Inject SIGKILL while writers are actively hammering ferropod!
    let kill_status = guard1.kill_sigkill();
    stop_writers.store(true, Ordering::SeqCst);
    for w in writers {
        let _ = w.await;
    }
    assert!(
        !kill_status.success(),
        "expected SIGKILL termination status, got {kill_status}"
    );

    let mvcc_expected = committed_mvcc.lock().unwrap().clone();
    let wal_expected = committed_wal.lock().unwrap().clone();
    let kv_expected = committed_kv.lock().unwrap().clone();
    let q_expected = committed_queue_ids.lock().unwrap().clone();
    let search_expected = committed_search_ids.lock().unwrap().clone();
    assert!(!mvcc_expected.is_empty());
    assert!(!wal_expected.is_empty());
    assert!(!kv_expected.is_empty());
    assert!(!q_expected.is_empty());
    assert!(!search_expected.is_empty());

    // Wait until the 5s lease expires before starting ferropod #2 so its startup
    // `run_maintenance_once()` tick immediately reaps the crashed `running` job.
    let remaining_lease = Duration::from_millis(5_800).saturating_sub(claimed_at.elapsed());
    if !remaining_lease.is_zero() {
        tokio::time::sleep(remaining_lease).await;
    }

    // 5. Restart ferropod against the SAME data_dir
    let port2 = pick_free_port();
    let base2 = format!("http://127.0.0.1:{port2}");
    let mut guard2 =
        ChildGuard::spawn_serve(data_dir.path(), log_dir.path(), master_key, port2, "run2");
    wait_for_healthz(&client, &base2, &guard2).await;

    // 6. Verify DB durability across all acknowledged writes
    for (db_id, expected_rows, label) in [
        (&mvcc_db_id, &mvcc_expected, "mvcc"),
        (&wal_db_id, &wal_expected, "wal"),
    ] {
        let (st, rows_res) = api_json(
            &client,
            reqwest::Method::POST,
            &format!("{base2}/_api/v1/dbs/{db_id}/query"),
            &admin_token,
            Some(json!({ "sql": "SELECT writer, seq, checksum FROM events" })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let recovered: HashSet<(i64, i64, String)> = rows_res["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r[0].as_i64().unwrap(),
                    r[1].as_i64().unwrap(),
                    r[2].as_str().unwrap().to_string(),
                )
            })
            .collect();
        for exp in expected_rows {
            assert!(
                recovered.contains(exp),
                "{label} DB lost committed row {exp:?} after SIGKILL"
            );
        }
    }

    // 7. Verify KV durability
    for (k, expected_val) in &kv_expected {
        let (st, body) = api_json(
            &client,
            reqwest::Method::GET,
            &format!("{base2}/_api/v1/kv/chaos-kv/{k}"),
            &admin_token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "KV key {k} missing after SIGKILL");
        assert_eq!(body["value"].as_str(), Some(expected_val.as_str()));
    }

    // 8. Verify Blob byte-for-byte durability
    for (key, (expected_bytes, expected_sha)) in &expected_blobs {
        let resp = client
            .get(format!("{base2}/_blob/chaos-bucket/{key}"))
            .bearer_auth(&admin_token)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "blob {key} missing");
        let got = resp.bytes().await.unwrap();
        assert_eq!(got.len(), expected_bytes.len());
        assert_eq!(sha256_hex(&got), *expected_sha, "blob {key} corrupted");
    }

    // 9. Verify Search durability
    let (st, sres) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base2}/_api/v1/search/{search_id}/query"),
        &admin_token,
        Some(json!({ "query": "crash recovery marker", "limit": 200 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "search query after restart: {sres}");
    let total_hits = sres["total"].as_u64().unwrap() as usize;
    assert!(
        total_hits >= search_expected.len(),
        "expected >= {} search docs after restart, got {}",
        search_expected.len(),
        total_hits
    );

    // 10. Verify durable queue pending jobs survived SIGKILL
    let (st, q_insp) = api_json(
        &client,
        reqwest::Method::GET,
        &format!("{base2}/_api/v1/queues/chaos-durable-q/inspect?status=pending&limit=500"),
        &admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "inspect durable queue: {q_insp}");
    let persisted_ids: HashSet<i64> = q_insp
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|j| j["id"].as_i64())
        .collect();
    for jid in &q_expected {
        assert!(
            persisted_ids.contains(jid),
            "durable queue lost committed job id {jid}"
        );
    }

    // 11. Verify crashed running job lease was reclaimed and ACKed on attempt >= 2
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (st, val) = api_json(
            &client,
            reqwest::Method::GET,
            &format!("{base2}/_api/v1/kv/chaos-kv/reclaimed:lease-1"),
            &admin_token,
            None,
        )
        .await;
        if st == StatusCode::OK {
            let txt = val["value"].as_str().unwrap_or("");
            assert!(
                txt.starts_with("attempts=") && txt != "attempts=1",
                "expected attempt >= 2 after lease reclamation, got {txt}"
            );
            break;
        }
        assert!(
            Instant::now() < reclaim_deadline,
            "lease-1 was not reclaimed and completed in time; run2 logs:\n{}",
            guard2.read_logs()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let (st, lease_stats) = api_json(
        &client,
        reqwest::Method::GET,
        &format!("{base2}/_api/v1/queues/chaos-lease-q/stats"),
        &admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(lease_stats["pending"], 0);
    assert_eq!(lease_stats["running"], 0);
    assert_eq!(lease_stats["dead"], 0);

    // 12. Verify zero orphaned temp files in data_dir
    let orphans = find_orphaned_temp_files(data_dir.path());
    assert!(
        orphans.is_empty(),
        "found orphaned temp files after restart: {orphans:?}"
    );

    // 13. Verify post-restart writes work cleanly across all subsystems
    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base2}/_api/v1/dbs/{wal_db_id}/execute"),
        &admin_token,
        Some(json!({
            "statements": [{
                "sql": "INSERT INTO events (writer, seq, checksum) VALUES (99, 1, 'post-restart')"
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = api_json(
        &client,
        reqwest::Method::PUT,
        &format!("{base2}/_api/v1/kv/chaos-kv/post_restart"),
        &admin_token,
        Some(json!({ "value": "ok" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // 14. Cleanly stop ferropod #2 and run PRAGMA integrity_check on every Turso DB
    let stop_status = guard2.shutdown_sigterm();
    assert!(
        stop_status.success(),
        "ferropod #2 clean shutdown failed: {stop_status}"
    );
    verify_all_turso_dbs_integrity(data_dir.path()).await;
}

#[tokio::test]
async fn chaos_repeated_sigkill_cycles_preserve_monotonic_state() {
    let data_dir = tempfile::tempdir().unwrap();
    let log_dir = tempfile::tempdir().unwrap();
    let master_key = "chaos-repeated-master-key-32bytes";
    let admin_token = bootstrap_admin_token(data_dir.path(), master_key);
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // Initial boot to provision DB, KV, Search
    let port0 = pick_free_port();
    let base0 = format!("http://127.0.0.1:{port0}");
    let mut guard0 =
        ChildGuard::spawn_serve(data_dir.path(), log_dir.path(), master_key, port0, "c0");
    wait_for_healthz(&client, &base0, &guard0).await;

    let (st, db) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base0}/_api/v1/dbs"),
        &admin_token,
        Some(json!({ "name": "mono_wal", "journal_mode": "wal" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let db_id = db["id"].as_str().unwrap().to_string();

    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base0}/_api/v1/dbs/{db_id}/execute"),
        &admin_token,
        Some(json!({
            "statements": [{ "sql": "CREATE TABLE gen_log (gen INTEGER PRIMARY KEY, marker TEXT NOT NULL)" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base0}/_api/v1/kv"),
        &admin_token,
        Some(json!({ "name": "mono-kv" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, sidx) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base0}/_api/v1/search"),
        &admin_token,
        Some(json!({ "name": "mono-search", "engine": "tantivy" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let search_id = sidx["id"].as_str().unwrap().to_string();

    let _ = guard0.kill_sigkill();

    for gen in 1..=3i64 {
        let port = pick_free_port();
        let base = format!("http://127.0.0.1:{port}");
        let mut guard = ChildGuard::spawn_serve(
            data_dir.path(),
            log_dir.path(),
            master_key,
            port,
            &format!("c{gen}"),
        );
        wait_for_healthz(&client, &base, &guard).await;

        // Verify all previous generations survived
        let (st, q) = api_json(
            &client,
            reqwest::Method::POST,
            &format!("{base}/_api/v1/dbs/{db_id}/query"),
            &admin_token,
            Some(json!({ "sql": "SELECT COUNT(*) FROM gen_log" })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(q["rows"][0][0], gen - 1);

        // Write current generation across DB, KV, and Search, then SIGKILL immediately
        let (st, _) = api_json(
            &client,
            reqwest::Method::POST,
            &format!("{base}/_api/v1/dbs/{db_id}/execute"),
            &admin_token,
            Some(json!({
                "statements": [{
                    "sql": "INSERT INTO gen_log (gen, marker) VALUES (?1, ?2)",
                    "params": [gen, format!("gen-{gen}")]
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, _) = api_json(
            &client,
            reqwest::Method::PUT,
            &format!("{base}/_api/v1/kv/mono-kv/gen_{gen}"),
            &admin_token,
            Some(json!({ "value": format!("v{gen}") })),
        )
        .await;
        assert_eq!(st, StatusCode::NO_CONTENT);

        let (st, _) = api_json(
            &client,
            reqwest::Method::POST,
            &format!("{base}/_api/v1/search/{search_id}/docs"),
            &admin_token,
            Some(json!({
                "id": format!("doc_{gen}"),
                "title": format!("Generation {gen}"),
                "body": "repeated sigkill durability"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        let _ = guard.kill_sigkill();
    }

    // Final verification boot
    let port_final = pick_free_port();
    let base_final = format!("http://127.0.0.1:{port_final}");
    let mut guard_final = ChildGuard::spawn_serve(
        data_dir.path(),
        log_dir.path(),
        master_key,
        port_final,
        "final",
    );
    wait_for_healthz(&client, &base_final, &guard_final).await;

    let (st, cnt) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base_final}/_api/v1/dbs/{db_id}/query"),
        &admin_token,
        Some(json!({ "sql": "SELECT COUNT(*) FROM gen_log" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt["rows"][0][0], 3);

    for gen in 1..=3 {
        let (st, kv_val) = api_json(
            &client,
            reqwest::Method::GET,
            &format!("{base_final}/_api/v1/kv/mono-kv/gen_{gen}"),
            &admin_token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(kv_val["value"].as_str(), Some(format!("v{gen}").as_str()));
    }

    let (st, sq) = api_json(
        &client,
        reqwest::Method::POST,
        &format!("{base_final}/_api/v1/search/{search_id}/query"),
        &admin_token,
        Some(json!({ "query": "repeated sigkill durability", "limit": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sq["total"], 3);

    let orphans = find_orphaned_temp_files(data_dir.path());
    assert!(orphans.is_empty(), "orphaned temp files: {orphans:?}");

    let stop_status = guard_final.shutdown_sigterm();
    assert!(
        stop_status.success(),
        "final clean shutdown failed: {stop_status}"
    );
    verify_all_turso_dbs_integrity(data_dir.path()).await;
}

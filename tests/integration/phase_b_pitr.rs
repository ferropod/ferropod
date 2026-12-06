use std::fs::{File, OpenOptions};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;
use turso::Builder;

use ferropod::config::{Config, PitrConfig, Profile};
use ferropod::core::model::TokenScope;
use ferropod::core::traits::DbManager;
use ferropod::gateway::router::build_router;
use ferropod::storage::pitr::{PitrIndexEntry, PitrManager};
use ferropod::storage::tx::{checkpoint_db, connect_db, open_turso_db, open_turso_db_with_opts};

use crate::common::{setup_harness, setup_harness_with};

static PITR_BIN_COPY: OnceLock<(tempfile::TempDir, PathBuf)> = OnceLock::new();

fn ferropod_bin() -> PathBuf {
    let (_dir, path) = PITR_BIN_COPY.get_or_init(|| {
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
        extra_args: &[&str],
    ) -> Self {
        let log_path = log_dir.join(format!("ferropod_{label}.log"));
        let stdout_file: File = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)
            .expect("open child log file");
        let stderr_file = stdout_file.try_clone().expect("clone log handle");

        let mut cmd = Command::new(ferropod_bin());
        cmd.args([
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
        .args(extra_args)
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));

        let child = cmd.spawn().expect("failed to spawn ferropod serve");
        Self {
            child: Some(child),
            log_path,
        }
    }

    fn shutdown_sigterm(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pid = child.id().to_string();
            let _ = Command::new("kill").args(["-TERM", &pid]).status();
            let _ = child.wait();
        }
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

async fn api_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let body = match body {
        Some(v) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn query_integrity_check(db_path: &Path) -> String {
    let db = Builder::new_local(db_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn.query("PRAGMA integrity_check", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get::<String>(0).unwrap()
}

async fn query_all_rows_text(db_path: &Path, sql: &str) -> Vec<(i64, String)> {
    let db = Builder::new_local(db_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn.query(sql, ()).await.unwrap();
    let mut out = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        out.push((r.get::<i64>(0).unwrap(), r.get::<String>(1).unwrap()));
    }
    out
}

#[tokio::test]
async fn pitr_disabled_default_has_zero_idle_overhead() {
    let cfg = Config::for_profile(
        Profile::LowMem,
        "127.0.0.1:0".parse().unwrap(),
        PathBuf::from("./data"),
        "test-master-key-32bytes-00000000".to_string(),
    );
    assert!(!cfg.pitr.enabled);

    let h = setup_harness().await;
    assert!(!h.svc.config().pitr.enabled);

    // Run maintenance and PITR tick while disabled: must be a complete no-op.
    h.svc.run_maintenance_once().await;
    h.svc.run_pitr_tick().await;
    assert!(
        !h._tmp.path().join("pitr").exists(),
        "pitr directory must not be created when PITR is disabled"
    );

    let app = build_router(h.svc.clone());
    let (st, status_json) = api_json(
        &app,
        Method::GET,
        "/_api/v1/backups/pitr/status",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status_json["enabled"], false);
    assert_eq!(status_json["tracked_dbs"], 0);

    let (st, points_json) = api_json(
        &app,
        Method::GET,
        "/_api/v1/backups/pitr/points",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(points_json.as_array().unwrap().len(), 0);

    // Archiving via API must fail closed when PITR is disabled.
    let (st, _) = api_json(
        &app,
        Method::POST,
        "/_api/v1/backups/pitr/archive",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(!h._tmp.path().join("pitr").exists());

    // Readonly token must be forbidden on PITR endpoints.
    let (_, ro_token) = h
        .svc
        .create_token(&h.admin, "ro", TokenScope::Readonly, None)
        .await
        .unwrap();
    let (st, _) = api_json(
        &app,
        Method::GET,
        "/_api/v1/backups/pitr/status",
        &ro_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn pitr_wal_frame_archiving_and_recovery_before_drop_table() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let db_path = data_dir.join("dbs/orders.db");

    // Open user DB explicitly in SQLite WAL mode.
    let db = open_turso_db_with_opts(&db_path, "wal", None)
        .await
        .unwrap();
    let conn = connect_db(&db).unwrap();
    conn.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL)",
        (),
    )
    .await
    .unwrap();
    conn.execute("INSERT INTO orders (id, item) VALUES (1, 'alpha')", ())
        .await
        .unwrap();
    drop(conn);

    let pitr = PitrManager::from_data_dir(
        &data_dir,
        PitrConfig {
            enabled: true,
            dir: None,
            interval_secs: 1,
            retention_hours: 24,
        },
    );

    // T0: initial base snapshot
    let sum0 = pitr.archive_once().await.unwrap();
    assert_eq!(sum0.bases_captured, 1);
    let ts_t0 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // T1: commit new WAL frames (without checkpointing!)
    let conn = connect_db(&db).unwrap();
    conn.execute("INSERT INTO orders (id, item) VALUES (2, 'beta')", ())
        .await
        .unwrap();
    conn.execute("INSERT INTO orders (id, item) VALUES (3, 'gamma')", ())
        .await
        .unwrap();
    drop(conn);

    let sum1 = pitr.archive_once().await.unwrap();
    assert_eq!(
        sum1.bases_captured, 0,
        "should archive WAL delta, not new base"
    );
    assert_eq!(sum1.wal_segments_archived, 1);
    assert!(sum1.frames_archived > 0);
    let ts_t1 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // T2: accidental DROP TABLE
    let conn = connect_db(&db).unwrap();
    conn.execute("DROP TABLE orders", ()).await.unwrap();
    let mut chk = conn
        .query(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='orders'",
            (),
        )
        .await
        .unwrap();
    assert!(
        chk.next().await.unwrap().is_none(),
        "table must be dropped in live db"
    );
    drop(chk);
    drop(conn);

    let sum2 = pitr.archive_once().await.unwrap();
    assert_eq!(sum2.wal_segments_archived, 1);
    let ts_t2 = Utc::now().timestamp_millis();

    // Restore to T1 (prior to DROP TABLE at T2).
    let restored_t1 = tmp.path().join("restored_t1.db");
    let out1 = pitr
        .restore_db_to_timestamp("dbs/orders.db", ts_t1, &restored_t1)
        .await
        .unwrap();
    assert_eq!(out1.integrity_check, "ok");
    assert_eq!(out1.applied_wal_segments, 1);
    assert_eq!(query_integrity_check(&restored_t1).await, "ok");
    assert_eq!(
        query_all_rows_text(&restored_t1, "SELECT id, item FROM orders ORDER BY id").await,
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );

    // Restore to T0 (base snapshot only).
    let restored_t0 = tmp.path().join("restored_t0.db");
    let out0 = pitr
        .restore_db_to_timestamp("dbs/orders.db", ts_t0, &restored_t0)
        .await
        .unwrap();
    assert_eq!(out0.applied_wal_segments, 0);
    assert_eq!(
        query_all_rows_text(&restored_t0, "SELECT id, item FROM orders ORDER BY id").await,
        vec![(1, "alpha".to_string())]
    );

    // Restore to T2 reflects DROP TABLE.
    let restored_t2 = tmp.path().join("restored_t2.db");
    let out2 = pitr
        .restore_db_to_timestamp("dbs/orders.db", ts_t2, &restored_t2)
        .await
        .unwrap();
    assert_eq!(out2.applied_wal_segments, 2);
    assert_eq!(query_integrity_check(&restored_t2).await, "ok");
    {
        let rdb = Builder::new_local(restored_t2.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let rconn = rdb.connect().unwrap();
        let mut r = rconn
            .query(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='orders'",
                (),
            )
            .await
            .unwrap();
        assert!(r.next().await.unwrap().is_none());
    }

    // Timestamp earlier than earliest base fails cleanly.
    assert!(pitr
        .restore_db_to_timestamp(
            "dbs/orders.db",
            ts_t0 - 10_000,
            &tmp.path().join("too_old.db")
        )
        .await
        .is_err());

    // Tampered WAL segment fails SHA-256 verification fail-closed.
    let mut seg_files: Vec<PathBuf> = std::fs::read_dir(data_dir.join("pitr/dbs/orders.db"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "seg"))
        .collect();
    seg_files.sort();
    let seg_file = seg_files.first().expect("at least one .seg file");
    let mut seg_bytes = std::fs::read(seg_file).unwrap();
    seg_bytes[0] ^= 0xff;
    std::fs::write(seg_file, &seg_bytes).unwrap();
    assert!(
        pitr.restore_db_to_timestamp("dbs/orders.db", ts_t1, &tmp.path().join("tampered.db"))
            .await
            .is_err(),
        "tampered WAL segment must fail SHA-256 check"
    );
}

#[tokio::test]
async fn pitr_wal_checkpoint_generation_rollover_and_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let db_path = data_dir.join("dbs/ledger.db");

    let db = open_turso_db_with_opts(&db_path, "wal", None)
        .await
        .unwrap();
    {
        let conn = connect_db(&db).unwrap();
        conn.execute(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute("INSERT INTO ledger (id, note) VALUES (1, 'gen1-a')", ())
            .await
            .unwrap();
    }

    let pitr = PitrManager::from_data_dir(
        &data_dir,
        PitrConfig {
            enabled: true,
            dir: None,
            interval_secs: 1,
            retention_hours: 24,
        },
    );
    pitr.archive_once().await.unwrap();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // Commit gen1 WAL frames, then archive.
    {
        let conn = connect_db(&db).unwrap();
        conn.execute("INSERT INTO ledger (id, note) VALUES (2, 'gen1-b')", ())
            .await
            .unwrap();
    }
    pitr.archive_once().await.unwrap();
    let ts_gen1 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // Force WAL checkpoint + truncation and write in generation 2.
    checkpoint_db(&db).await;
    {
        let conn = connect_db(&db).unwrap();
        conn.execute("INSERT INTO ledger (id, note) VALUES (3, 'gen2-a')", ())
            .await
            .unwrap();
    }
    let roll_sum = pitr.archive_once().await.unwrap();
    assert_eq!(roll_sum.rollovers_recorded, 1);
    assert_eq!(roll_sum.bases_captured, 1);
    let ts_gen2 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // Delete all rows in generation 2.
    {
        let conn = connect_db(&db).unwrap();
        conn.execute("DELETE FROM ledger", ()).await.unwrap();
    }
    pitr.archive_once().await.unwrap();

    // Verify Rollover entry is recorded in index.jsonl.
    let index_raw =
        std::fs::read_to_string(data_dir.join("pitr/dbs/ledger.db/index.jsonl")).unwrap();
    let has_rollover = index_raw
        .lines()
        .filter_map(|l| serde_json::from_str::<PitrIndexEntry>(l).ok())
        .any(|e| {
            matches!(
                e,
                PitrIndexEntry::Rollover {
                    from_generation: 1,
                    to_generation: 2,
                    ..
                }
            )
        });
    assert!(
        has_rollover,
        "index.jsonl must record WAL generation rollover"
    );

    // Restore to gen1 timestamp -> rows 1 & 2.
    let out_gen1 = tmp.path().join("ledger_gen1.db");
    pitr.restore_db_to_timestamp("dbs/ledger.db", ts_gen1, &out_gen1)
        .await
        .unwrap();
    assert_eq!(query_integrity_check(&out_gen1).await, "ok");
    assert_eq!(
        query_all_rows_text(&out_gen1, "SELECT id, note FROM ledger ORDER BY id").await,
        vec![(1, "gen1-a".to_string()), (2, "gen1-b".to_string())]
    );

    // Restore to gen2 timestamp (prior to DELETE) -> rows 1, 2 & 3.
    let out_gen2 = tmp.path().join("ledger_gen2.db");
    pitr.restore_db_to_timestamp("dbs/ledger.db", ts_gen2, &out_gen2)
        .await
        .unwrap();
    assert_eq!(query_integrity_check(&out_gen2).await, "ok");
    assert_eq!(
        query_all_rows_text(&out_gen2, "SELECT id, note FROM ledger ORDER BY id").await,
        vec![
            (1, "gen1-a".to_string()),
            (2, "gen1-b".to_string()),
            (3, "gen2-a".to_string()),
        ]
    );
}

#[tokio::test]
async fn pitr_mvcc_user_db_and_system_dbs_recovery() {
    let h = setup_harness_with(|cfg| {
        cfg.pitr = PitrConfig {
            enabled: true,
            dir: None,
            interval_secs: 60,
            retention_hours: 24,
        };
    })
    .await;

    let app = build_router(h.svc.clone());

    // Create a user DB (defaults to MVCC mode) and KV namespace.
    let (st, db_meta) = api_json(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        &h.admin_token,
        Some(json!({ "name": "mvcc_app" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let db_id = db_meta["id"].as_str().unwrap().to_string();
    let db_key = format!("dbs/{db_id}.db");

    let (st, _) = api_json(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        &h.admin_token,
        Some(json!({
            "statements": [
                { "sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)" },
                { "sql": "INSERT INTO notes (id, body) VALUES (1, 'v1')" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // T0: archive base snapshots across core.db, kv.db, queue.db, search.db, and user DB.
    let (st, sum0) = api_json(
        &app,
        Method::POST,
        "/_api/v1/backups/pitr/archive",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(sum0["bases_captured"].as_u64().unwrap() >= 5);
    tokio::time::sleep(Duration::from_millis(35)).await;

    // T1: write MVCC transactions to user DB & KV store.
    let (st, _) = api_json(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        &h.admin_token,
        Some(json!({
            "statements": [
                { "sql": "INSERT INTO notes (id, body) VALUES (2, 'v2'), (3, 'v3')" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = api_json(
        &app,
        Method::POST,
        "/_api/v1/kv",
        &h.admin_token,
        Some(json!({ "name": "app_kv" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, _) = api_json(
        &app,
        Method::PUT,
        "/_api/v1/kv/app_kv/important",
        &h.admin_token,
        Some(json!({ "value": "keep-me" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, sum1) = api_json(
        &app,
        Method::POST,
        "/_api/v1/backups/pitr/archive",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        sum1["mvcc_segments_archived"].as_u64().unwrap() >= 1,
        "expected MVCC segments archived: {sum1}"
    );
    let ts_t1 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // T2: accidental DROP TABLE on user DB and DELETE on KV.
    let (st, _) = api_json(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        &h.admin_token,
        Some(json!({ "statements": [{ "sql": "DROP TABLE notes" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = api_json(
        &app,
        Method::DELETE,
        "/_api/v1/kv/app_kv/important",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _) = api_json(
        &app,
        Method::POST,
        "/_api/v1/backups/pitr/archive",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Inspect status and points via REST API.
    let (st, status) = api_json(
        &app,
        Method::GET,
        "/_api/v1/backups/pitr/status",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status["enabled"], true);
    assert!(status["tracked_dbs"].as_u64().unwrap() >= 5);

    let (st, points) = api_json(
        &app,
        Method::GET,
        &format!("/_api/v1/backups/pitr/points?db_key={db_key}"),
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(points.as_array().unwrap().len() >= 3);

    // Restore MVCC user DB and KV DB to T1.
    let mgr = PitrManager::from_data_dir(h._tmp.path(), h.svc.config().pitr.clone());
    let out_user = h._tmp.path().join("restored_mvcc_user.db");
    let res_user = mgr
        .restore_db_to_timestamp(&db_key, ts_t1, &out_user)
        .await
        .unwrap();
    assert_eq!(res_user.integrity_check, "ok");
    assert_eq!(
        query_all_rows_text(&out_user, "SELECT id, body FROM notes ORDER BY id").await,
        vec![
            (1, "v1".to_string()),
            (2, "v2".to_string()),
            (3, "v3".to_string()),
        ]
    );

    let out_kv = h._tmp.path().join("restored_kv.db");
    let res_kv = mgr
        .restore_db_to_timestamp("kv.db", ts_t1, &out_kv)
        .await
        .unwrap();
    assert_eq!(res_kv.integrity_check, "ok");
    {
        let kv_db = open_turso_db(&out_kv).await.unwrap();
        let conn = connect_db(&kv_db).unwrap();
        let mut rows = conn
            .query(
                "SELECT CAST(value AS TEXT) FROM kv_entries WHERE namespace = 'app_kv' AND key = 'important'",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().expect("kv key must be restored");
        assert_eq!(row.get::<String>(0).unwrap(), "keep-me");
    }

    // Also test MVCC checkpoint rollover.
    h.user_dbs.checkpoint_all().await.unwrap();
    let (st, _) = api_json(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        &h.admin_token,
        Some(json!({ "statements": [{ "sql": "CREATE TABLE after_ckpt (id INTEGER PRIMARY KEY)" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, roll_sum) = api_json(
        &app,
        Method::POST,
        "/_api/v1/backups/pitr/archive",
        &h.admin_token,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(roll_sum["rollovers_recorded"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn pitr_retention_pruning_retains_needed_bases() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let db_path = data_dir.join("dbs/retention.db");

    let db = open_turso_db_with_opts(&db_path, "wal", None)
        .await
        .unwrap();
    {
        let conn = connect_db(&db).unwrap();
        conn.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute("INSERT INTO items (id, val) VALUES (1, 'one')", ())
            .await
            .unwrap();
    }

    let pitr = PitrManager::from_data_dir(
        &data_dir,
        PitrConfig {
            enabled: true,
            dir: None,
            interval_secs: 1,
            retention_hours: 1,
        },
    );

    // Base B0 at T0
    pitr.archive_once().await.unwrap();
    let ts_t0 = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;

    // Segment S1 at T1
    {
        let conn = connect_db(&db).unwrap();
        conn.execute("INSERT INTO items (id, val) VALUES (2, 'two')", ())
            .await
            .unwrap();
    }
    pitr.archive_once().await.unwrap();
    tokio::time::sleep(Duration::from_millis(45)).await;

    // Segment S2 at T2 (after cutoff)
    let cutoff_ms = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(35)).await;
    {
        let conn = connect_db(&db).unwrap();
        conn.execute("INSERT INTO items (id, val) VALUES (3, 'three')", ())
            .await
            .unwrap();
    }
    pitr.archive_once().await.unwrap();
    let ts_t2 = Utc::now().timestamp_millis();

    // Prune segments older than cutoff_ms: S1 and B0 are compacted into a retained base for S2.
    let prune = pitr.prune_before(cutoff_ms).await.unwrap();
    assert_eq!(prune.pruned_segments, 1);
    assert_eq!(prune.pruned_bases, 1);
    assert_eq!(prune.retained_bases, 1);
    assert_eq!(prune.retained_segments, 1);

    // Old base B0 at T0 was pruned and cannot be restored anymore.
    assert!(pitr
        .restore_db_to_timestamp("dbs/retention.db", ts_t0, &tmp.path().join("expired.db"))
        .await
        .is_err());

    // Surviving point at T2 still restores cleanly with all 3 rows!
    let out_t2 = tmp.path().join("survived_t2.db");
    let res = pitr
        .restore_db_to_timestamp("dbs/retention.db", ts_t2, &out_t2)
        .await
        .unwrap();
    assert_eq!(res.integrity_check, "ok");
    assert_eq!(
        query_all_rows_text(&out_t2, "SELECT id, val FROM items ORDER BY id").await,
        vec![
            (1, "one".to_string()),
            (2, "two".to_string()),
            (3, "three".to_string()),
        ]
    );
}

#[tokio::test]
async fn pitr_rest_pending_restore_and_cli_subcommand() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let log_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&log_dir).unwrap();

    let master_key = "pitr-e2e-master-key-32bytes-0000";
    let port = pick_free_port();

    // Create admin token via CLI before starting server.
    let token_out = Command::new(ferropod_bin())
        .args([
            "token",
            "create",
            "--name",
            "pitr-admin",
            "--scope",
            "admin",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--master-key",
            master_key,
        ])
        .output()
        .expect("run token create");
    assert!(
        token_out.status.success(),
        "token create failed: {}",
        String::from_utf8_lossy(&token_out.stderr)
    );
    let admin_token = String::from_utf8_lossy(&token_out.stdout)
        .lines()
        .last()
        .unwrap()
        .trim()
        .to_string();

    let mut child = ChildGuard::spawn_serve(
        &data_dir,
        &log_dir,
        master_key,
        port,
        "pitr1",
        &["--pitr-enabled", "--pitr-interval-secs", "1"],
    );

    let client = reqwest::Client::new();
    let base_url = format!("http://127.0.0.1:{port}");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(resp) = client.get(format!("{base_url}/_healthz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "server did not become healthy:\n{}",
            child.read_logs()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Create user DB and initial table.
    let db_resp: Value = client
        .post(format!("{base_url}/_api/v1/dbs"))
        .bearer_auth(&admin_token)
        .json(&json!({ "name": "live_pitr" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let db_id = db_resp["id"].as_str().unwrap().to_string();
    let db_key = format!("dbs/{db_id}.db");

    client
        .post(format!("{base_url}/_api/v1/dbs/{db_id}/execute"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "statements": [
                { "sql": "CREATE TABLE events (id INTEGER PRIMARY KEY, msg TEXT NOT NULL)" },
                { "sql": "INSERT INTO events (id, msg) VALUES (1, 'before-drop')" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Archive via REST API (and wait slightly for distinct timestamp).
    client
        .post(format!("{base_url}/_api/v1/backups/pitr/archive"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;

    client
        .post(format!("{base_url}/_api/v1/dbs/{db_id}/execute"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "statements": [{ "sql": "INSERT INTO events (id, msg) VALUES (2, 'still-good')" }]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!("{base_url}/_api/v1/backups/pitr/archive"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let ts_good = Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Accidental DROP TABLE
    client
        .post(format!("{base_url}/_api/v1/dbs/{db_id}/execute"))
        .bearer_auth(&admin_token)
        .json(&json!({ "statements": [{ "sql": "DROP TABLE events" }] }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!("{base_url}/_api/v1/backups/pitr/archive"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // Stage restore into .pending_restore via REST API.
    let restore_resp: Value = client
        .post(format!("{base_url}/_api/v1/backups/pitr/restore"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "db_key": db_key,
            "target_ts_ms": ts_good,
            "stage_pending": true,
            "restart": false
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restore_resp["stage_pending"], true);
    assert!(data_dir
        .join(".pending_restore/dbs")
        .join(format!("{db_id}.db"))
        .exists());

    // Stop server so CLI inspection & restart apply_pending_restore can run cleanly.
    child.shutdown_sigterm();

    // Verify `ferropod pitr status` and `ferropod pitr restore --out` CLI commands.
    let cli_status = Command::new(ferropod_bin())
        .args(["pitr", "status", "--data-dir", data_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(cli_status.status.success());
    let cli_status_json: Value = serde_json::from_slice(&cli_status.stdout).unwrap();
    assert!(cli_status_json["tracked_dbs"].as_u64().unwrap() >= 5);

    let cli_out_db = tmp.path().join("cli_restored.db");
    let cli_restore = Command::new(ferropod_bin())
        .args([
            "pitr",
            "restore",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--db",
            &db_key,
            "--target-ts-ms",
            &ts_good.to_string(),
            "--out",
            cli_out_db.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        cli_restore.status.success(),
        "cli restore failed: {}",
        String::from_utf8_lossy(&cli_restore.stderr)
    );
    assert_eq!(
        query_all_rows_text(&cli_out_db, "SELECT id, msg FROM events ORDER BY id").await,
        vec![
            (1, "before-drop".to_string()),
            (2, "still-good".to_string()),
        ]
    );

    // Restart server and verify .pending_restore was applied automatically.
    let port2 = pick_free_port();
    let child2 = ChildGuard::spawn_serve(
        &data_dir,
        &log_dir,
        master_key,
        port2,
        "pitr2",
        &["--pitr-enabled", "--pitr-interval-secs", "10"],
    );
    let base_url2 = format!("http://127.0.0.1:{port2}");
    let deadline2 = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(resp) = client.get(format!("{base_url2}/_healthz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(
            Instant::now() < deadline2,
            "restarted server did not become healthy:\n{}",
            child2.read_logs()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(!data_dir.join(".pending_restore").exists());
    let query_resp: Value = client
        .post(format!("{base_url2}/_api/v1/dbs/{db_id}/query"))
        .bearer_auth(&admin_token)
        .json(&json!({ "sql": "SELECT id, msg FROM events ORDER BY id" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        query_resp["rows"],
        json!([[1, "before-drop"], [2, "still-good"]])
    );
}

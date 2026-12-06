use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

use axum::http::{Method, StatusCode};
use bytes::Bytes;
use chrono::Utc;

use ferropod::core::model::{
    Bindings, EnqueueOpts, JobStatus, OutboxEventInput, OutboxExecuteResult, OutboxRecord,
    OutboxRelayResult, QueueConfig, QueueConsumerGroup, SqlValue, TargetEnv,
};
use ferropod::core::service::CreateDeploymentInput;
use ferropod::core::traits::QueueStore;
use ferropod::gateway::router::build_router;
use ferropod::storage::queue_store::TursoQueueStore;
use ferropod::storage::tx::open_turso_db;

use crate::common::{json_req, setup_harness};

static TEST_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn test_worker_wasm_bytes() -> Bytes {
    let bytes = TEST_WORKER_WASM.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let worker_manifest = manifest_dir.join("tests/fixtures/test_worker/Cargo.toml");
        let target_dir = manifest_dir.join("target/test-worker");
        let status = Command::new("cargo")
            .args([
                "build",
                "--manifest-path",
                worker_manifest.to_str().unwrap(),
                "--target",
                "wasm32-wasip2",
                "--release",
                "--target-dir",
                target_dir.to_str().unwrap(),
            ])
            .status()
            .expect("failed to invoke cargo build for test_worker");
        assert!(status.success(), "building test_worker failed");
        let wasm_path = target_dir.join("wasm32-wasip2/release/test_worker.wasm");
        std::fs::read(&wasm_path).expect("failed to read compiled test_worker.wasm")
    });
    Bytes::from(bytes.clone())
}

fn queue_cfg(name: &str, ephemeral: bool) -> QueueConfig {
    QueueConfig {
        group: None,
        name: name.to_string(),
        project_id: None,
        consumer_project_id: None,
        description: None,
        max_concurrency: 4,
        rate_limit_per_sec: None,
        batch_size: 20,
        lease_secs: 60,
        max_attempts: 3,
        retry_backoff_secs: 5,
        dlq_retention_secs: None,
        ephemeral,
        max_pending_jobs: None,
        created_at: Utc::now().timestamp(),
    }
}

async fn verify_ordering_key_semantics(q: &dyn QueueStore, queue_name: &str) {
    // Enqueue 3 jobs for key "acct-1" (with higher priority on later jobs to confirm strict FIFO),
    // 2 jobs for key "acct-2", and 2 unkeyed (None) jobs.
    let a1 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"acct1-1"),
            EnqueueOpts {
                ordering_key: Some("acct-1".into()),
                priority: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let a2 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"acct1-2"),
            EnqueueOpts {
                ordering_key: Some("acct-1".into()),
                priority: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let a3 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"acct1-3"),
            EnqueueOpts {
                ordering_key: Some("acct-1".into()),
                priority: Some(50),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b1 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"acct2-1"),
            EnqueueOpts {
                ordering_key: Some("acct-2".into()),
                priority: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b2 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"acct2-2"),
            EnqueueOpts {
                ordering_key: Some("acct-2".into()),
                priority: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let u1 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"unkeyed-1"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
    let u2 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"unkeyed-2"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();

    // First claim_batch(10): must claim at most ONE per non-null ordering_key (earliest pending first!)
    // plus BOTH unkeyed (None) jobs concurrently.
    let batch1 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    let claimed_ids1: Vec<i64> = batch1.iter().map(|j| j.id).collect();
    assert_eq!(
        batch1.len(),
        4,
        "expected 4 concurrent jobs, got {claimed_ids1:?}"
    );
    assert!(
        claimed_ids1.contains(&a1),
        "earliest acct-1 job must be claimed first"
    );
    assert!(
        !claimed_ids1.contains(&a2),
        "second acct-1 job must wait while first runs"
    );
    assert!(!claimed_ids1.contains(&a3));
    assert!(
        claimed_ids1.contains(&b1),
        "earliest acct-2 job must be claimed first"
    );
    assert!(
        !claimed_ids1.contains(&b2),
        "second acct-2 job must wait while first runs"
    );
    assert!(claimed_ids1.contains(&u1));
    assert!(claimed_ids1.contains(&u2));

    // While a1 and b1 are still running, a second claim_batch MUST return nothing.
    let batch_empty = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert!(
        batch_empty.is_empty(),
        "no jobs should be claimable while both keys are running"
    );

    // ACK unkeyed jobs and b1 -> b2 becomes immediately claimable while acct-1 remains blocked by a1.
    q.ack_batch(&[u1, u2, b1]).await.unwrap();
    let batch2 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert_eq!(batch2.len(), 1);
    assert_eq!(batch2[0].id, b2);
    assert_eq!(batch2[0].ordering_key.as_deref(), Some("acct-2"));

    // NACK a1 with 0s retry delay -> a1 is re-claimed (NOT a2).
    let st = q.nack(a1, 0, "transient").await.unwrap().unwrap();
    assert_eq!(st, JobStatus::Pending);
    let batch3 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert_eq!(batch3.len(), 1);
    assert_eq!(batch3[0].id, a1);

    // NACK a1 with future retry delay (5s) -> a2 MUST NOT jump ahead of retrying a1!
    let st = q.nack(a1, 5, "backoff").await.unwrap().unwrap();
    assert_eq!(st, JobStatus::Pending);
    let batch4 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert!(
        batch4.is_empty(),
        "a2 must stay blocked while head-of-line a1 is pending retry"
    );

    // Exhaust a1 to DLQ (mark_dead) -> now a2 becomes eligible, and a3 stays blocked until a2 ACKs!
    // First clear b2.
    q.ack_batch(&[b2]).await.unwrap();
    // Claim or mark_dead isn't valid on pending, so verify after re-enabling or just use fresh key "acct-3" for dead-unblocks test.
    let c1 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"c1"),
            EnqueueOpts {
                ordering_key: Some("acct-3".into()),
                max_attempts: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let c2 = q
        .enqueue(
            queue_name,
            Bytes::from_static(b"c2"),
            EnqueueOpts {
                ordering_key: Some("acct-3".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batch5 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert_eq!(batch5.len(), 1);
    assert_eq!(batch5[0].id, c1);
    // Moving c1 to Dead (max_attempts = 1) unblocks c2!
    let dead_st = q.nack(c1, 0, "fatal").await.unwrap().unwrap();
    assert_eq!(dead_st, JobStatus::Dead);
    let batch6 = q.claim_batch(queue_name, 10, 60).await.unwrap();
    assert_eq!(batch6.len(), 1);
    assert_eq!(batch6[0].id, c2);
    q.ack_batch(&[c2]).await.unwrap();
}

#[tokio::test]
async fn ordering_key_strict_fifo_and_concurrency_persistent_and_ephemeral() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    h.svc
        .queue_create(&h.admin, queue_cfg("ord-persist", false))
        .await
        .unwrap();
    h.svc
        .queue_create(&h.admin, queue_cfg("ord-eph", true))
        .await
        .unwrap();

    verify_ordering_key_semantics(h.queue.as_ref(), "ord-persist").await;
    verify_ordering_key_semantics(h.queue.as_ref(), "ord-eph").await;

    // Also verify REST API POST /_api/v1/queues/{name}/enqueue exposes ordering_key
    let (status, body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/ord-persist/enqueue",
        Some(&h.admin_token),
        Some(serde_json::json!({
            "payload": { "step": 1 },
            "ordering_key": "rest-part-1"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let resp: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let rest_id_1 = resp["job_id"].as_i64().unwrap();

    let (status2, body2) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/ord-persist/enqueue",
        Some(&h.admin_token),
        Some(serde_json::json!({
            "payload": { "step": 2 },
            "ordering_key": "rest-part-1"
        })),
    )
    .await;
    assert_eq!(status2, StatusCode::ACCEPTED);
    let resp2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
    let rest_id_2 = resp2["job_id"].as_i64().unwrap();

    let claimed = h.queue.claim_batch("ord-persist", 10, 60).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, rest_id_1);
    assert_eq!(claimed[0].ordering_key.as_deref(), Some("rest-part-1"));

    h.queue.ack_batch(&[rest_id_1]).await.unwrap();
    let claimed2 = h.queue.claim_batch("ord-persist", 10, 60).await.unwrap();
    assert_eq!(claimed2.len(), 1);
    assert_eq!(claimed2[0].id, rest_id_2);
}

#[tokio::test]
async fn consumer_groups_fanout_independent_consumption_and_per_group_dedup() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    // 1. Backward compatibility when no groups are registered: consumer_group == ""
    h.svc
        .queue_create(&h.admin, queue_cfg("legacy-q", false))
        .await
        .unwrap();
    let legacy_id = h
        .svc
        .queue_enqueue(
            &h.admin,
            "legacy-q",
            Bytes::from_static(b"plain"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
    let legacy_claimed = h.queue.claim_batch("legacy-q", 10, 60).await.unwrap();
    assert_eq!(legacy_claimed.len(), 1);
    assert_eq!(legacy_claimed[0].id, legacy_id);
    assert_eq!(legacy_claimed[0].consumer_group, "");

    // 2. Register consumer groups via REST API for both persistent and ephemeral queues
    for q_name in ["orders-persist", "orders-eph"] {
        let eph = q_name == "orders-eph";
        h.svc
            .queue_create(&h.admin, queue_cfg(q_name, eph))
            .await
            .unwrap();

        for grp in ["billing", "analytics"] {
            let (st, _) = json_req(
                &app,
                Method::POST,
                &format!("/_api/v1/queues/{q_name}/groups"),
                Some(&h.admin_token),
                Some(serde_json::json!({ "name": grp })),
            )
            .await;
            assert_eq!(st, StatusCode::CREATED);
        }

        let (st, list_body) = json_req(
            &app,
            Method::GET,
            &format!("/_api/v1/queues/{q_name}/groups"),
            Some(&h.admin_token),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let groups: Vec<QueueConsumerGroup> = serde_json::from_slice(&list_body).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].name, "analytics");
        assert_eq!(groups[1].name, "billing");

        // Enqueue 2 ordered events with same ordering_key="user-9", first with dedup_key="evt-1"
        h.queue
            .enqueue(
                q_name,
                Bytes::from_static(b"evt-1"),
                EnqueueOpts {
                    dedup_key: Some("evt-1".into()),
                    ordering_key: Some("user-9".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        h.queue
            .enqueue(
                q_name,
                Bytes::from_static(b"evt-2"),
                EnqueueOpts {
                    ordering_key: Some("user-9".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Default ungrouped claim_batch sees nothing because jobs fanned out to groups
        assert!(h
            .queue
            .claim_batch(q_name, 10, 60)
            .await
            .unwrap()
            .is_empty());

        // Billing claims evt-1; evt-2 in billing stays blocked by ordering_key="user-9"
        let b_batch1 = h
            .queue
            .claim_batch_for_group(q_name, "billing", 10, 60)
            .await
            .unwrap();
        assert_eq!(b_batch1.len(), 1);
        assert_eq!(b_batch1[0].payload, b"evt-1");
        assert_eq!(b_batch1[0].consumer_group, "billing");

        // Analytics independently claims evt-1 AND ACKs it AND claims evt-2 while billing still holds evt-1!
        let a_batch1 = h
            .queue
            .claim_batch_for_group(q_name, "analytics", 10, 60)
            .await
            .unwrap();
        assert_eq!(a_batch1.len(), 1);
        assert_eq!(a_batch1[0].payload, b"evt-1");
        assert_eq!(a_batch1[0].consumer_group, "analytics");
        h.queue.ack_batch(&[a_batch1[0].id]).await.unwrap();

        let a_batch2 = h
            .queue
            .claim_batch_for_group(q_name, "analytics", 10, 60)
            .await
            .unwrap();
        assert_eq!(a_batch2.len(), 1);
        assert_eq!(a_batch2[0].payload, b"evt-2");
        h.queue.ack_batch(&[a_batch2[0].id]).await.unwrap();

        // Per-group dedup check: re-enqueuing dedup_key="evt-1" now:
        // - analytics already ACKed its evt-1 -> receives a NEW evt-1 job!
        // - billing still has evt-1 running -> deduplicates (does NOT insert a duplicate evt-1 in billing)!
        h.queue
            .enqueue(
                q_name,
                Bytes::from_static(b"evt-1-again"),
                EnqueueOpts {
                    dedup_key: Some("evt-1".into()),
                    ordering_key: Some("user-9".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let a_batch3 = h
            .queue
            .claim_batch_for_group(q_name, "analytics", 10, 60)
            .await
            .unwrap();
        assert_eq!(a_batch3.len(), 1);
        assert_eq!(a_batch3[0].payload, b"evt-1-again");
        h.queue.ack_batch(&[a_batch3[0].id]).await.unwrap();

        // Billing ACKs evt-1 -> only evt-2 should follow (no duplicate evt-1-again!)
        h.queue.ack_batch(&[b_batch1[0].id]).await.unwrap();
        let b_batch2 = h
            .queue
            .claim_batch_for_group(q_name, "billing", 10, 60)
            .await
            .unwrap();
        assert_eq!(b_batch2.len(), 1);
        assert_eq!(b_batch2[0].payload, b"evt-2");
        h.queue.ack_batch(&[b_batch2[0].id]).await.unwrap();
        assert!(h
            .queue
            .claim_batch_for_group(q_name, "billing", 10, 60)
            .await
            .unwrap()
            .is_empty());

        // Delete one group via REST DELETE /_api/v1/queues/{name}/groups/{group}
        let (del_st, _) = json_req(
            &app,
            Method::DELETE,
            &format!("/_api/v1/queues/{q_name}/groups/analytics"),
            Some(&h.admin_token),
            None,
        )
        .await;
        assert_eq!(del_st, StatusCode::NO_CONTENT);

        let (_, list_after) = json_req(
            &app,
            Method::GET,
            &format!("/_api/v1/queues/{q_name}/groups"),
            Some(&h.admin_token),
            None,
        )
        .await;
        let rem_groups: Vec<QueueConsumerGroup> = serde_json::from_slice(&list_after).unwrap();
        assert_eq!(rem_groups.len(), 1);
        assert_eq!(rem_groups[0].name, "billing");

        // Also test DELETE /_api/v1/queues/{name}/groups?name=billing
        let (del_st2, _) = json_req(
            &app,
            Method::DELETE,
            &format!("/_api/v1/queues/{q_name}/groups?name=billing"),
            Some(&h.admin_token),
            None,
        )
        .await;
        assert_eq!(del_st2, StatusCode::NO_CONTENT);
    }
}

#[tokio::test]
async fn transactional_outbox_atomic_commit_rollback_and_idempotent_relay() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    let db_id = h
        .svc
        .create_user_db(&h.admin, "orders_db", None)
        .await
        .unwrap();
    h.svc
        .queue_create(&h.admin, queue_cfg("order-events", false))
        .await
        .unwrap();

    // Create orders table
    h.svc
        .execute_user_db_batch(
            &h.admin,
            &db_id,
            vec![(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL, qty INTEGER NOT NULL CHECK (qty > 0))".into(),
                vec![],
            )],
        )
        .await
        .unwrap();

    // 1. Atomic rollback on SQL error: statement #1 inserts an order, statement #2 violates CHECK (qty > 0).
    // Both the order insert AND the outbox event must roll back completely.
    let err_res = h
        .svc
        .execute_user_db_with_outbox(
            &h.admin,
            &db_id,
            vec![
                (
                    "INSERT INTO orders (id, item, qty) VALUES (1, 'widget', 2)".into(),
                    vec![],
                ),
                (
                    "INSERT INTO orders (id, item, qty) VALUES (2, 'broken', -5)".into(),
                    vec![],
                ),
            ],
            vec![OutboxEventInput {
                queue: "order-events".into(),
                payload: serde_json::json!({ "order_id": 1 }),
                dedup_key: None,
                ordering_key: Some("order-1".into()),
                priority: Some(5),
                delay_secs: None,
                max_attempts: None,
            }],
        )
        .await;
    assert!(
        err_res.is_err(),
        "failing SQL must fail execute_with_outbox"
    );

    let qr = h
        .svc
        .query_user_db(&h.admin, &db_id, "SELECT COUNT(*) FROM orders", vec![])
        .await
        .unwrap();
    assert_eq!(
        qr.rows[0][0],
        serde_json::json!(0),
        "SQL insert must roll back"
    );

    let outbox_after_err = h
        .svc
        .list_user_db_outbox(&h.admin, &db_id, None, 50)
        .await
        .unwrap();
    assert!(
        outbox_after_err.is_empty(),
        "outbox events must roll back with failed SQL transaction"
    );

    // 2. Atomic commit via REST API POST /_api/v1/dbs/{id}/outbox/execute
    let (exec_st, exec_body) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/outbox/execute"),
        Some(&h.admin_token),
        Some(serde_json::json!({
            "statements": [
                { "sql": "INSERT INTO orders (id, item, qty) VALUES (?1, ?2, ?3)", "params": [10, "laptop", 1] }
            ],
            "events": [
                {
                    "queue": "order-events",
                    "payload": { "order_id": 10, "event": "created" },
                    "ordering_key": "cust-10",
                    "priority": 7
                },
                {
                    "queue": "order-events",
                    "payload": { "order_id": 10, "event": "receipt" },
                    "dedup_key": "custom-receipt-10"
                }
            ]
        })),
    )
    .await;
    assert_eq!(exec_st, StatusCode::OK);
    let exec_res: OutboxExecuteResult = serde_json::from_slice(&exec_body).unwrap();
    assert_eq!(exec_res.rows_affected, 1);
    assert_eq!(exec_res.event_ids.len(), 2);

    // Verify GET /_api/v1/dbs/{id}/outbox shows 2 pending records
    let (list_st, list_body) = json_req(
        &app,
        Method::GET,
        &format!("/_api/v1/dbs/{db_id}/outbox?status=pending"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(list_st, StatusCode::OK);
    let pending_recs: Vec<OutboxRecord> = serde_json::from_slice(&list_body).unwrap();
    assert_eq!(pending_recs.len(), 2);

    // 3. Relay via REST API POST /_api/v1/dbs/{id}/outbox/relay
    let (relay_st, relay_body) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/outbox/relay"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(relay_st, StatusCode::OK);
    let relay_res: OutboxRelayResult = serde_json::from_slice(&relay_body).unwrap();
    assert_eq!(relay_res.relayed, 2);
    assert_eq!(relay_res.failed, 0);

    // Verify outbox rows are now published
    let pub_recs = h
        .svc
        .list_user_db_outbox(&h.admin, &db_id, Some("published"), 50)
        .await
        .unwrap();
    assert_eq!(pub_recs.len(), 2);
    assert!(pub_recs.iter().all(|r| r.published_at.is_some()));

    // Verify QueueStore received both jobs with deterministic dedup_key and ordering_key
    let queued = h
        .queue
        .inspect("order-events", JobStatus::Pending, 10)
        .await
        .unwrap();
    assert_eq!(queued.len(), 2);
    let expected_auto_dedup = format!("outbox:{db_id}:{}", exec_res.event_ids[0]);
    assert_eq!(
        queued[0].dedup_key.as_deref(),
        Some(expected_auto_dedup.as_str())
    );
    assert_eq!(queued[0].ordering_key.as_deref(), Some("cust-10"));
    assert_eq!(queued[0].priority, 7);
    assert_eq!(queued[1].dedup_key.as_deref(), Some("custom-receipt-10"));

    // 4. Simulate crash between enqueue and marking published: reset outbox row back to 'pending'
    // and run relay_outbox_once (via maintenance loop!) again. QueueStore must STILL have only 2 jobs!
    h.svc
        .execute_user_db_batch(
            &h.admin,
            &db_id,
            vec![(
                "UPDATE _ferropod_outbox SET status = 'pending', published_at = NULL WHERE id = ?1"
                    .into(),
                vec![SqlValue::Integer(exec_res.event_ids[0])],
            )],
        )
        .await
        .unwrap();

    h.svc.run_maintenance_once().await;

    let stats_after = h.queue.stats("order-events").await.unwrap();
    assert_eq!(
        stats_after.pending, 2,
        "idempotent relay must deduplicate via outbox:<db_id>:<id>"
    );
    let pub_recs_after = h
        .svc
        .list_user_db_outbox(&h.admin, &db_id, Some("published"), 50)
        .await
        .unwrap();
    assert_eq!(pub_recs_after.len(), 2);
}

#[tokio::test]
async fn consumer_groups_dispatcher_and_legacy_schema_migration() {
    // Verify legacy queue.db without consumer_group / ordering_key migrates cleanly on open
    let tmp = tempfile::tempdir().unwrap();
    let legacy_db_path = tmp.path().join("legacy_queue.db");
    {
        let db = open_turso_db(&legacy_db_path).await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE queues (
                name TEXT PRIMARY KEY,
                project_id TEXT,
                consumer_project_id TEXT,
                max_concurrency INTEGER NOT NULL DEFAULT 4,
                rate_limit_per_sec INTEGER,
                batch_size INTEGER NOT NULL DEFAULT 20,
                lease_secs INTEGER NOT NULL DEFAULT 60,
                max_attempts INTEGER NOT NULL DEFAULT 5,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                queue TEXT NOT NULL,
                payload BLOB NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                priority INTEGER NOT NULL DEFAULT 0,
                run_at INTEGER NOT NULL,
                lease_until INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 5,
                dedup_key TEXT,
                last_error TEXT,
                created_at INTEGER NOT NULL
            );
            CREATE UNIQUE INDEX idx_jobs_dedup
                ON jobs (queue, dedup_key) WHERE dedup_key IS NOT NULL AND status != 'dead';
            INSERT INTO queues (name, created_at) VALUES ('q1', 1);
            INSERT INTO jobs (queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, created_at)
                VALUES ('q1', X'61', 'pending', 0, 0, 0, 0, 3, 'dk-legacy', 1);
            "#,
        )
        .await
        .unwrap();
    }

    let migrated = TursoQueueStore::open(&legacy_db_path).await.unwrap();
    migrated
        .create_consumer_group(QueueConsumerGroup {
            queue: "q1".into(),
            name: "g1".into(),
            consumer_project_id: None,
            max_concurrency: None,
            batch_size: None,
            lease_secs: None,
            max_attempts: None,
            created_at: Utc::now().timestamp(),
        })
        .await
        .unwrap();
    // Same dedup_key in group "g1" must succeed because idx_jobs_dedup was rebuilt with consumer_group!
    migrated
        .enqueue(
            "q1",
            Bytes::from_static(b"b"),
            EnqueueOpts {
                dedup_key: Some("dk-legacy".into()),
                ordering_key: Some("part-a".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let legacy_claimed = migrated.claim_batch("q1", 10, 60).await.unwrap();
    assert_eq!(legacy_claimed.len(), 1);
    assert_eq!(legacy_claimed[0].consumer_group, "");
    let g1_claimed = migrated
        .claim_batch_for_group("q1", "g1", 10, 60)
        .await
        .unwrap();
    assert_eq!(g1_claimed.len(), 1);
    assert_eq!(g1_claimed[0].consumer_group, "g1");
    assert_eq!(g1_claimed[0].ordering_key.as_deref(), Some("part-a"));

    // End-to-end dispatcher test: two consumer groups independently invoking Wasm queue consumer
    let h = setup_harness().await;
    let proj = h
        .svc
        .create_project(&h.admin, "grp-worker", None)
        .await
        .unwrap();
    h.svc
        .create_kv_namespace(&h.admin, "q-kv", Some(&proj.id))
        .await
        .unwrap();
    let mut kv_map = HashMap::new();
    kv_map.insert("KV".into(), "q-kv".into());
    h.svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some("q.wasm".into()),
                artifact_bytes: Some(test_worker_wasm_bytes()),
                bindings: Bindings {
                    kv: kv_map,
                    ..Default::default()
                },
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    h.svc
        .queue_create(&h.admin, queue_cfg("fanout-q", false))
        .await
        .unwrap();
    for g in ["g-alpha", "g-beta"] {
        h.svc
            .queue_create_consumer_group(
                &h.admin,
                "fanout-q",
                QueueConsumerGroup {
                    queue: "fanout-q".into(),
                    name: g.into(),
                    consumer_project_id: Some(proj.id.clone()),
                    max_concurrency: Some(2),
                    batch_size: Some(10),
                    lease_secs: Some(30),
                    max_attempts: Some(3),
                    created_at: 0,
                },
            )
            .await
            .unwrap();
    }

    h.svc
        .queue_enqueue(
            &h.admin,
            "fanout-q",
            Bytes::from_static(b"ack"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();

    let dispatched = h.svc.run_queue_dispatch_once().await.unwrap();
    assert_eq!(
        dispatched, 2,
        "dispatcher must deliver one job to each of the 2 consumer groups"
    );
    let stats = h.svc.queue_stats(&h.admin, "fanout-q").await.unwrap();
    assert_eq!(stats.pending + stats.running + stats.dead, 0);
}

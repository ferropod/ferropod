use axum::http::{Method, StatusCode};
use serde_json::{json, Value};

use ferropod::config::{Config, Profile};
use ferropod::core::model::SearchQueryResult;
use ferropod::gateway::router::build_router;

use crate::common::{json_req, setup_harness, setup_harness_with};

#[tokio::test]
async fn tantivy_search_end_to_end_multilingual_range_sort_batch_and_vector() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({
            "name": "torrents-tantivy",
            "engine": "tantivy",
            "tokenizer": "multilingual",
            "writer_budget_mb": 16,
            "exclude_from_snapshot": true,
            "facet_fields": ["category"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create tantivy index: {raw:?}");
    let idx: Value = serde_json::from_slice(&raw).unwrap();
    let idx_id = idx["id"].as_str().unwrap().to_string();
    assert_eq!(idx["engine"], "tantivy");
    assert_eq!(idx["exclude_from_snapshot"], true);
    assert!(h.svc.config().search_indexes_dir().join(&idx_id).exists());

    // Single upsert
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/docs"),
        Some(&h.admin_token),
        Some(json!({
            "id": "doc-1",
            "title": "Ubuntu 24.04 LTS Server ISO",
            "body": "Official Linux distribution image",
            "category": "linux",
            "size": 2500,
            "heat": 90,
            "embedding": [1.0, 0.0, 0.0]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "single upsert: {raw:?}");

    // Batch upsert + upsert deduplication on doc-1
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/docs/batch"),
        Some(&h.admin_token),
        Some(json!({
            "docs": [
                {
                    "id": "doc-1",
                    "title": "Ubuntu 24.04 LTS Server ISO",
                    "body": "Official Linux distribution image updated",
                    "category": "linux",
                    "size": 2600,
                    "heat": 95,
                    "embedding": [1.0, 0.0, 0.0]
                },
                {
                    "id": "doc-2",
                    "title": "中文磁力资源分享合集",
                    "body": "高清开源纪录片合集",
                    "category": "video",
                    "size": 5200,
                    "heat": 150,
                    "embedding": [0.0, 1.0, 0.0]
                },
                {
                    "id": "doc-3",
                    "title": "Debian 13 Trixie Netinst",
                    "body": "Lightweight Linux installer",
                    "category": "linux",
                    "size": 700,
                    "heat": 40,
                    "embedding": [0.9, 0.1, 0.0]
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "batch upsert: {raw:?}");
    let batch_res: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(batch_res["count"], 3);

    // Commit and verify real stats (dedup keeps doc_count == 3)
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/commit"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "commit tantivy: {raw:?}");
    let committed: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(committed["doc_count"], 3);
    assert!(committed["segments"].as_u64().unwrap() >= 1);
    assert!(committed["disk_bytes"].as_u64().unwrap() > 0);

    // Chinese query
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/query"),
        Some(&h.admin_token),
        Some(json!({ "query": "磁力", "limit": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let q_zh: SearchQueryResult = serde_json::from_slice(&raw).unwrap();
    assert_eq!(q_zh.total, 1);
    assert_eq!(q_zh.hits[0].doc["id"], "doc-2");

    // Fuzzy English query ("ubntu" -> Ubuntu)
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/query"),
        Some(&h.admin_token),
        Some(json!({ "query": "ubntu", "fuzzy": true, "limit": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let q_fuzzy: SearchQueryResult = serde_json::from_slice(&raw).unwrap();
    assert_eq!(q_fuzzy.total, 1);
    assert_eq!(q_fuzzy.hits[0].doc["id"], "doc-1");

    // Range filter + facet filter + numeric sort + pagination
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/query"),
        Some(&h.admin_token),
        Some(json!({
            "query": "",
            "facets": { "category": "linux" },
            "range_filters": { "size": { "gte": 600.0, "lte": 3000.0 } },
            "sort": "heat:desc",
            "limit": 1,
            "offset": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "range+sort query: {raw:?}");
    let q_paged: SearchQueryResult = serde_json::from_slice(&raw).unwrap();
    assert_eq!(q_paged.total, 2);
    assert_eq!(q_paged.hits.len(), 1);
    assert_eq!(q_paged.hits[0].doc["id"], "doc-3");

    // Hybrid vector query
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{idx_id}/query"),
        Some(&h.admin_token),
        Some(json!({
            "query": "",
            "vector": [0.0, 1.0, 0.0],
            "alpha": 1.0,
            "limit": 2
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let q_vec: SearchQueryResult = serde_json::from_slice(&raw).unwrap();
    assert_eq!(q_vec.hits[0].doc["id"], "doc-2");

    // Paginated docs listing + delete doc
    let (st, raw) = json_req(
        &app,
        Method::GET,
        &format!("/_api/v1/search/{idx_id}/docs?limit=2&offset=0"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let docs_page: Vec<Value> = serde_json::from_slice(&raw).unwrap();
    assert_eq!(docs_page.len(), 2);

    let (st, raw) = json_req(
        &app,
        Method::DELETE,
        &format!("/_api/v1/search/{idx_id}/docs/doc-3"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let del_res: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(del_res["deleted"], true);

    // Delete index removes disk directory
    let (st, _) = json_req(
        &app,
        Method::DELETE,
        &format!("/_api/v1/search/{idx_id}"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert!(!h.svc.config().search_indexes_dir().join(&idx_id).exists());
}

#[tokio::test]
async fn turso_large_db_options_wal_cache_and_snapshot_exclusion() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        Some(&h.admin_token),
        Some(json!({ "name": "normal_db" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create normal_db: {raw:?}");
    let normal_db: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(normal_db["journal_mode"], "mvcc");
    assert_eq!(normal_db["exclude_from_snapshot"], false);

    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        Some(&h.admin_token),
        Some(json!({
            "name": "big_wal_db",
            "journal_mode": "wal",
            "cache_size_kb": 16384,
            "exclude_from_snapshot": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create big_wal_db: {raw:?}");
    let wal_db: Value = serde_json::from_slice(&raw).unwrap();
    let wal_id = wal_db["id"].as_str().unwrap().to_string();
    assert_eq!(wal_db["journal_mode"], "wal");
    assert_eq!(wal_db["cache_size_kb"], 16384);
    assert_eq!(wal_db["exclude_from_snapshot"], true);

    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{wal_id}/execute"),
        Some(&h.admin_token),
        Some(json!({
            "statements": [
                { "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)" },
                { "sql": "INSERT INTO items (id, name) VALUES (?1, ?2)", "params": [1, "alpha"] },
                { "sql": "INSERT INTO items (id, name) VALUES (?1, ?2)", "params": [2, "beta"] }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "execute on wal db: {raw:?}");

    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{wal_id}/query"),
        Some(&h.admin_token),
        Some(json!({ "sql": "SELECT COUNT(*) AS cnt FROM items" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let q_res: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(q_res["rows"][0][0], 2);

    // Snapshot skips excluded DB
    let snap_dir = h._tmp.path().join("db_snaps_1");
    let count = h.svc.snapshot_user_dbs(&h.admin, &snap_dir).await.unwrap();
    assert_eq!(count, 1);

    // Update DB to include in snapshot & adjust cache size
    let (st, raw) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/dbs/{wal_id}"),
        Some(&h.admin_token),
        Some(json!({
            "cache_size_kb": 8192,
            "exclude_from_snapshot": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "patch wal db: {raw:?}");
    let updated: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(updated["cache_size_kb"], 8192);
    assert_eq!(updated["exclude_from_snapshot"], false);

    let snap_dir2 = h._tmp.path().join("db_snaps_2");
    let count2 = h.svc.snapshot_user_dbs(&h.admin, &snap_dir2).await.unwrap();
    assert_eq!(count2, 2);
}

#[tokio::test]
async fn high_perf_profile_enables_large_batches_and_unlimited_default_db_size() {
    let h = setup_harness_with(|cfg| {
        let mut hp = Config::for_profile_with_resources(
            Profile::Auto,
            16 * 1024 * 1024 * 1024,
            16,
            cfg.bind_addr,
            cfg.data_dir.clone(),
            cfg.master_key.clone(),
        );
        hp.blob_gc_grace_secs = 0;
        *cfg = hp;
    })
    .await;
    assert_eq!(h.svc.config().profile, Profile::HighPerf);
    assert_eq!(h.svc.config().db_max_batch_statements, 2_000);
    assert_eq!(h.svc.config().db_default_max_size_mb, 0);

    let app = build_router(h.svc.clone());
    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        Some(&h.admin_token),
        Some(json!({ "name": "hp_batch_db" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let db_meta: Value = serde_json::from_slice(&raw).unwrap();
    let db_id = db_meta["id"].as_str().unwrap();

    let mut stmts = vec![json!({ "sql": "CREATE TABLE t (id INTEGER PRIMARY KEY)" })];
    for i in 1..=250 {
        stmts.push(json!({ "sql": "INSERT INTO t (id) VALUES (?1)", "params": [i] }));
    }
    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        Some(&h.admin_token),
        Some(json!({ "statements": stmts })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "250-stmt batch on HighPerf: {raw:?}");
}

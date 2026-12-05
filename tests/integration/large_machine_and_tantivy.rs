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
async fn search_index_defaults_to_tantivy_and_rejects_turso_engine() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    // Omitting `engine` defaults to "tantivy"
    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "default-engine-idx" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "default engine create: {raw:?}");
    let idx: Value = serde_json::from_slice(&raw).unwrap();
    let idx_id = idx["id"].as_str().unwrap();
    assert_eq!(idx["engine"], "tantivy");
    assert!(h.svc.config().search_indexes_dir().join(idx_id).exists());

    // Empty string `engine` also normalizes to "tantivy"
    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "empty-engine-idx", "engine": "" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "empty engine create: {raw:?}");
    let empty_idx: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(empty_idx["engine"], "tantivy");

    // Explicitly passing `engine: "turso"` returns 400 Bad Request
    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "legacy-turso-idx", "engine": "turso" })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "turso engine should fail: {raw:?}"
    );
    let body = String::from_utf8_lossy(&raw);
    assert!(
        body.contains("only 'tantivy' is supported"),
        "unexpected error body: {body}"
    );

    // Passing any unknown engine also returns 400 Bad Request
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "unknown-engine-idx", "engine": "meilisearch" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn legacy_turso_search_db_migrates_cleanly_to_tantivy_on_startup() {
    use ferropod::core::model::SearchQueryInput;
    use ferropod::core::traits::SearchStore;
    use ferropod::storage::search_store::TursoSearchStore;

    let tmp = tempfile::tempdir().unwrap();
    let search_db_path = tmp.path().join("search.db");
    let indexes_dir = tmp.path().join("search");

    // Seed a legacy pre-refactor search.db with engine='turso' and search_docs rows
    {
        let db = turso::Builder::new_local(search_db_path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE search_indexes (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                project_id TEXT,
                tokenizer TEXT NOT NULL DEFAULT 'jieba+ngram',
                segments INTEGER NOT NULL DEFAULT 1,
                disk_bytes INTEGER NOT NULL DEFAULT 16384,
                writer_budget_mb INTEGER NOT NULL DEFAULT 15,
                schema_json TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                resource_group TEXT,
                description TEXT,
                max_docs INTEGER,
                rate_limit_rpm INTEGER,
                engine TEXT NOT NULL DEFAULT 'turso',
                exclude_from_snapshot INTEGER NOT NULL DEFAULT 0,
                doc_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE search_docs (
                index_id TEXT NOT NULL,
                doc_id TEXT NOT NULL,
                doc_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL,
                embedding BLOB,
                embedding_dim INTEGER,
                PRIMARY KEY (index_id, doc_id)
            );
            "#,
        )
        .await
        .unwrap();
        let schema_json = serde_json::to_string(&TursoSearchStore::build_schema_with_facets(
            "jieba+ngram",
            None,
        ))
        .unwrap();
        conn.execute(
            "INSERT INTO search_indexes (id, name, tokenizer, schema_json, created_at, updated_at, engine, doc_count)
             VALUES (?1, ?2, ?3, ?4, 1000, 1000, 'turso', 0)",
            ("idx_legacy_001", "legacy-docs", "jieba+ngram", schema_json),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO search_docs (index_id, doc_id, doc_json, updated_at)
             VALUES (?1, ?2, ?3, 1001)",
            (
                "idx_legacy_001",
                "d1",
                r#"{"id":"d1","title":"Rust PaaS Guide","body":"Self-hosted single binary","category":"guide","updated_at":1001,"embedding":[1.0,0.0]}"#,
            ),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO search_docs (index_id, doc_id, doc_json, updated_at)
             VALUES (?1, ?2, ?3, 1002)",
            (
                "idx_legacy_001",
                "d2",
                r#"{"id":"d2","title":"中文全文检索迁移","body":"零数据丢失升级到 Tantivy","category":"zh","updated_at":1002,"embedding":[0.0,1.0]}"#,
            ),
        )
        .await
        .unwrap();
    }

    // Opening TursoSearchStore migrates legacy docs into Tantivy and drops search_docs
    let store = TursoSearchStore::open_with_config(&search_db_path, indexes_dir.clone(), 4, 15, 1)
        .await
        .unwrap();
    let meta = store.get_index("idx_legacy_001").await.unwrap().unwrap();
    assert_eq!(meta.engine, "tantivy");
    assert_eq!(meta.doc_count, 2);
    assert!(indexes_dir.join("idx_legacy_001").exists());

    // English & CJK queries both hit migrated docs
    let en_res = store
        .search(
            "idx_legacy_001",
            SearchQueryInput {
                query: "single binary".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(en_res.total, 1);
    assert_eq!(en_res.hits[0].doc["id"], "d1");

    let zh_res = store
        .search(
            "idx_legacy_001",
            SearchQueryInput {
                query: "全文检索".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(zh_res.total, 1);
    assert_eq!(zh_res.hits[0].doc["id"], "d2");

    // Verify legacy search_docs table was dropped
    let db = turso::Builder::new_local(search_db_path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'search_docs'",
            (),
        )
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn tantivy_search_snapshot_and_restore_honors_exclude_from_snapshot() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "snap-included", "exclude_from_snapshot": false })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let inc_id = serde_json::from_slice::<Value>(&raw).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        Some(&h.admin_token),
        Some(json!({ "name": "snap-excluded", "exclude_from_snapshot": true })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let exc_id = serde_json::from_slice::<Value>(&raw).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    for (id, title) in [
        (&inc_id, "included document alpha"),
        (&exc_id, "excluded document beta"),
    ] {
        let (st, _) = json_req(
            &app,
            Method::POST,
            &format!("/_api/v1/search/{id}/docs"),
            Some(&h.admin_token),
            Some(json!({ "id": "doc-1", "title": title })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
    }

    let snap_dir = h._tmp.path().join("full_snap");
    h.svc.create_snapshot(&h.admin, &snap_dir).await.unwrap();
    assert!(snap_dir.join("search").join(&inc_id).exists());
    assert!(!snap_dir.join("search").join(&exc_id).exists());

    // Delete doc-1 from included index, confirm empty, then restore snapshot
    let (st, _) = json_req(
        &app,
        Method::DELETE,
        &format!("/_api/v1/search/{inc_id}/docs/doc-1"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{inc_id}/query"),
        Some(&h.admin_token),
        Some(json!({ "query": "alpha" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<SearchQueryResult>(&raw)
            .unwrap()
            .total,
        0
    );

    let restored = h.svc.restore_snapshot(&h.admin, &snap_dir).await.unwrap();
    assert!(restored.iter().any(|p| p == &format!("search/{inc_id}")));

    let (st, raw) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{inc_id}/query"),
        Some(&h.admin_token),
        Some(json!({ "query": "alpha" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let after = serde_json::from_slice::<SearchQueryResult>(&raw).unwrap();
    assert_eq!(after.total, 1);
    assert_eq!(after.hits[0].doc["id"], "doc-1");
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

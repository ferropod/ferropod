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
async fn tantivy_ann_retrieves_vectors_outside_bm25_and_refreshes_after_writes() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());
    let token = Some(h.admin_token.as_str());
    let (status, raw) = json_req(
        &app,
        Method::POST,
        "/_api/v1/search",
        token,
        Some(json!({ "name": "ann", "facet_fields": ["team"] })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{raw:?}");
    let index: Value = serde_json::from_slice(&raw).unwrap();
    let index_id = index["id"].as_str().unwrap();
    let docs_path = format!("/_api/v1/search/{index_id}/docs");
    let query_path = format!("/_api/v1/search/{index_id}/query");

    let mut docs = (0..640)
        .map(|n| {
            let angle = f64::from(n) * 0.013;
            json!({
                "id": format!("decoy-{n}"),
                "body": "needle needle needle",
                "team": "public",
                "embedding": [0.35, angle.cos(), angle.sin()],
            })
        })
        .collect::<Vec<_>>();
    docs.extend([
        json!({
            "id": "hybrid-best",
            "body": "needle plus lots of other words to lower the term score",
            "team": "private",
            "embedding": [0.99, 0.1, 0.0],
        }),
        json!({
            "id": "vector-best",
            "body": "semantic only",
            "team": "private",
            "embedding": [1.0, 0.0, 0.0],
        }),
        json!({
            "id": "other-dimensions",
            "body": "needle",
            "team": "private",
            "embedding": [1.0, 0.0],
        }),
    ]);
    let (status, raw) = json_req(
        &app,
        Method::POST,
        &format!("{docs_path}/batch"),
        token,
        Some(json!({ "docs": docs })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{raw:?}");

    let query = async |input| {
        let (status, raw) = json_req(&app, Method::POST, &query_path, token, Some(input)).await;
        assert_eq!(status, StatusCode::OK, "{raw:?}");
        serde_json::from_slice::<SearchQueryResult>(&raw).unwrap()
    };
    let lexical = query(json!({ "query": "needle", "limit": 200 })).await;
    assert_eq!(lexical.total, 642);
    assert!(lexical
        .hits
        .iter()
        .all(|hit| hit.doc["id"] != "hybrid-best"));

    let vector = json!([1.0, 0.0, 0.0]);
    let pure = query(json!({ "vector": vector, "limit": 2 })).await;
    assert_eq!(pure.total, 643);
    assert_eq!(pure.hits[0].doc["id"], "vector-best");
    assert_eq!(pure.hits[1].doc["id"], "hybrid-best");
    let hybrid = query(json!({
        "query": "needle", "vector": vector, "alpha": 0.9, "limit": 1,
    }))
    .await;
    assert_eq!(hybrid.total, 642);
    assert_eq!(hybrid.hits[0].doc["id"], "hybrid-best");

    let filtered = query(json!({
        "facets": { "team": "private" }, "vector": vector, "offset": 1, "limit": 2,
    }))
    .await;
    assert_eq!(filtered.total, 3);
    assert_eq!(filtered.hits[0].doc["id"], "hybrid-best");
    assert_eq!(filtered.hits[1].score, 0.0);
    let deep = query(json!({ "vector": vector, "offset": 630, "limit": 2 })).await;
    assert_eq!(deep.hits.len(), 2);

    let (status, raw) = json_req(
        &app,
        Method::POST,
        &docs_path,
        token,
        Some(json!({ "id": "vector-best", "embedding": [0.0, 1.0, 0.0] })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{raw:?}");
    let updated = query(json!({ "vector": vector, "limit": 1 })).await;
    assert_eq!(updated.hits[0].doc["id"], "hybrid-best");

    let (status, raw) = json_req(
        &app,
        Method::DELETE,
        &format!("{docs_path}/hybrid-best"),
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{raw:?}");
    let after_delete = query(json!({ "vector": vector, "limit": 2 })).await;
    assert_eq!(after_delete.total, 642);
    assert!(after_delete
        .hits
        .iter()
        .all(|hit| { !matches!(hit.doc["id"].as_str(), Some("hybrid-best" | "vector-best")) }));
}

#[tokio::test]
async fn tantivy_quantized_mmap_reopens_rebuilds_and_stays_out_of_snapshots() {
    use std::fs::{File, FileTimes};
    use std::io::Write;
    use std::time::{Duration, UNIX_EPOCH};

    use ferropod::config::SearchVectorQuantization;
    use ferropod::core::model::{SearchIndexOpts, SearchQueryInput};
    use ferropod::core::traits::SearchStore;
    use ferropod::storage::search_store::TursoSearchStore;

    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("search.db");
    let indexes = temp.path().join("search");
    let open = async |encoding| {
        TursoSearchStore::open_with_vector_quantization(&db, indexes.clone(), 4, 15, 1, encoding)
            .await
            .unwrap()
    };
    let store = open(SearchVectorQuantization::Int8).await;
    let index = store
        .create_index_with_opts("mapped", SearchIndexOpts::default())
        .await
        .unwrap();
    let embedding: Vec<f32> = (0..65)
        .map(|component| if component % 2 == 0 { 0.75 } else { -1.0 })
        .collect();
    let opposite: Vec<f32> = embedding.iter().map(|value| -value).collect();
    let mut docs: Vec<_> = (0..300)
        .map(|id| json!({ "id": format!("opposite-{id}"), "embedding": opposite }))
        .collect();
    docs.push(json!({ "id": "match", "embedding": embedding }));
    store.upsert_docs_batch(&index.id, docs).await.unwrap();
    let query = SearchQueryInput {
        vector: Some(embedding),
        limit: Some(1),
        ..Default::default()
    };
    let assert_match = async |store: &TursoSearchStore| {
        let response = store.search(&index.id, query.clone()).await.unwrap();
        assert_eq!(response.total, 301);
        assert_eq!(response.hits[0].doc["id"], "match");
        assert_eq!(response.hits[0].score, 1.0);
    };

    let cache_dir = indexes.join(&index.id).join(".vectors");
    assert!(!cache_dir.exists());
    assert_match(&store).await;
    let file = std::fs::read_dir(&cache_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let int8_size = std::fs::metadata(&file).unwrap().len();
    drop(store);

    let fixed_mtime = UNIX_EPOCH + Duration::from_secs(86_400);
    File::open(&file)
        .unwrap()
        .set_times(FileTimes::new().set_modified(fixed_mtime))
        .unwrap();
    let abandoned = cache_dir.join("vector-crashed-build.part");
    File::create(&abandoned).unwrap();
    let store = open(SearchVectorQuantization::Int8).await;
    assert_match(&store).await;
    assert!(!abandoned.exists());
    assert_eq!(
        std::fs::metadata(&file).unwrap().modified().unwrap(),
        fixed_mtime
    );
    drop(store);

    let store = open(SearchVectorQuantization::Binary).await;
    assert_match(&store).await;
    let binary_size = std::fs::metadata(&file).unwrap().len();
    assert!(binary_size * 2 < int8_size);
    let snapshots = temp.path().join("snapshot");
    assert_eq!(store.snapshot_indexes_to(&snapshots).await.unwrap(), 1);
    assert!(!snapshots.join(&index.id).join(".vectors").exists());
    drop(store);

    // Publish a malformed cache file without modifying an inode that may be mapped.
    let valid_bytes = std::fs::read(&file).unwrap();
    let mut broken = tempfile::NamedTempFile::new_in(&cache_dir).unwrap();
    let mut corrupted = valid_bytes.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    broken.write_all(&corrupted).unwrap();
    broken.persist(&file).unwrap();
    let store = open(SearchVectorQuantization::Binary).await;
    assert_match(&store).await;
    assert_eq!(std::fs::read(&file).unwrap(), valid_bytes);
    drop(store);

    let store = open(SearchVectorQuantization::Float32).await;
    assert_match(&store).await;
    assert!(std::fs::metadata(&file).unwrap().len() > 3 * int8_size);
}

#[tokio::test]
async fn tantivy_ann_prefilters_tenant_text_and_numeric_range_before_reranking() {
    use ferropod::config::SearchVectorQuantization;
    use ferropod::core::model::{SearchIndexOpts, SearchQueryInput};
    use ferropod::core::traits::SearchStore;
    use ferropod::storage::search_store::TursoSearchStore;

    let temp = tempfile::tempdir().unwrap();
    let indexes = temp.path().join("search");
    let store = TursoSearchStore::open_with_vector_quantization(
        &temp.path().join("search.db"),
        indexes.clone(),
        4,
        15,
        1,
        SearchVectorQuantization::Binary,
    )
    .await
    .unwrap();
    let index = store
        .create_index_with_opts(
            "filtered",
            SearchIndexOpts {
                facet_fields: Some(vec!["tenant".into()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let mut query_vector = vec![0.001f32; 16];
    query_vector[0] = 1.0;
    let mut close_signs = vec![1.0; 16];
    close_signs[0] = 0.01;
    let mut outside_signs = close_signs.clone();
    outside_signs[3] = -1.0;
    let mut far_signs = close_signs.clone();
    far_signs[1..6].fill(-1.0);
    let mut best = query_vector.clone();
    best[1..3].fill(-0.001);
    let mut second = best.clone();
    second[1..3].fill(-0.1);

    // In the binary metric, 320 eligible and 550 ineligible documents are closer than
    // either target. Both targets have better exact cosine scores than the eligible decoys.
    let mut docs: Vec<_> = (0..320)
        .map(|n| {
            json!({
                "id": format!("eligible-near-{n}"), "tenant": "a", "price": 20,
                "body": "catalog catalog catalog", "embedding": close_signs,
            })
        })
        .collect();
    docs.extend((0..550).map(|n| {
        let (tenant, price, body) = match n % 3 {
            0 => ("b", 20, "catalog catalog catalog"),
            1 => ("a", 70, "catalog catalog catalog"),
            _ => ("a", 20, "unrelated"),
        };
        json!({
            "id": format!("ineligible-{n}"), "tenant": tenant, "price": price,
            "body": body, "embedding": outside_signs,
        })
    }));
    docs.extend((0..409).map(|n| {
        json!({
            "id": format!("eligible-far-{n}"), "tenant": "a", "price": 20,
            "body": "catalog catalog catalog", "embedding": far_signs,
        })
    }));
    docs.extend([
        json!({
            "id": "best", "tenant": "a", "price": 41,
            "body": "catalog of contemporary collections and archival material", "embedding": best,
        }),
        json!({
            "id": "second", "tenant": "a", "price": 42,
            "body": "catalog of contemporary collections and archival material", "embedding": second,
        }),
    ]);
    store.upsert_docs_batch(&index.id, docs).await.unwrap();

    let mut query: SearchQueryInput = serde_json::from_value(json!({
        "query": "catalog",
        "facets": { "tenant": "a" },
        "range_filters": { "price": { "gte": 10, "lte": 50 } },
        "vector": query_vector,
        "alpha": 1.0,
        "limit": 1,
    }))
    .unwrap();
    let first = store.search(&index.id, query.clone()).await.unwrap();
    assert_eq!(first.total, 731);
    assert_eq!(first.hits[0].doc["id"], "best");
    assert_eq!(first.hits[0].score, 1.0);
    assert!(indexes.join(&index.id).join(".vectors").exists());

    query.offset = Some(1);
    let page = store.search(&index.id, query.clone()).await.unwrap();
    assert_eq!(page.hits[0].doc["id"], "second");

    query.offset = None;
    query.range_filters.get_mut("price").unwrap().gte = Some(40.0);
    let narrow = store.search(&index.id, query.clone()).await.unwrap();
    assert_eq!(narrow.total, 2);
    assert_eq!(narrow.hits[0].doc["id"], "best");

    assert!(store.delete_doc(&index.id, "best").await.unwrap());
    query.range_filters.get_mut("price").unwrap().gte = Some(10.0);
    let after_delete = store.search(&index.id, query).await.unwrap();
    assert_eq!(after_delete.total, 730);
    assert_eq!(after_delete.hits[0].doc["id"], "second");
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

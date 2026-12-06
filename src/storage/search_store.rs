use std::path::{Path, PathBuf};

use async_trait::async_trait;
use chrono::Utc;
use tracing::{info, warn};
use turso::{Database, Value as TursoValue};
use uuid::Uuid;

use crate::config::SearchVectorQuantization;
use crate::core::model::{
    FerroError, Result, SearchFieldSchema, SearchIndexMeta, SearchIndexOpts, SearchQueryInput,
    SearchQueryResult,
};
use crate::core::traits::SearchStore;
use crate::storage::core_store::{opt_i64, opt_text, opt_text_param};
use crate::storage::tantivy_search::TantivyEngine;
use crate::storage::tx::{
    checkpoint_db, connect_db, copy_db_with_sidecars, ensure_column, map_turso_err, open_turso_db,
    with_retry,
};

const SEARCH_BASE_DISK_BYTES: i64 = 16_384;
const MAX_SEARCH_DOC_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_EMBEDDING_DIMENSIONS: usize = 4096;
const MIGRATION_BATCH_SIZE: usize = 1_000;

const SEARCH_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS search_indexes (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    project_id TEXT,
    tokenizer TEXT NOT NULL DEFAULT 'multilingual',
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
    engine TEXT NOT NULL DEFAULT 'tantivy',
    exclude_from_snapshot INTEGER NOT NULL DEFAULT 0,
    doc_count INTEGER NOT NULL DEFAULT 0,
    retrieval_json TEXT NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_search_name_proj
    ON search_indexes (name, COALESCE(project_id, ''));
"#;

/// Persistent search index metadata store (`search.db`) backed exclusively by Tantivy (`TantivyEngine`).
#[derive(Clone)]
pub struct TursoSearchStore {
    db: Database,
    db_path: PathBuf,
    tantivy: TantivyEngine,
}

impl TursoSearchStore {
    pub async fn open(path: &Path) -> Result<Self> {
        let indexes_dir = path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("search");
        Self::open_with_config(path, indexes_dir, 4, 15, 1).await
    }

    pub async fn open_with_config(
        path: &Path,
        indexes_dir: PathBuf,
        max_open_readers: usize,
        default_writer_budget_mb: usize,
        writer_threads: usize,
    ) -> Result<Self> {
        Self::open_with_vector_quantization(
            path,
            indexes_dir,
            max_open_readers,
            default_writer_budget_mb,
            writer_threads,
            SearchVectorQuantization::default(),
        )
        .await
    }

    pub async fn open_with_vector_quantization(
        path: &Path,
        indexes_dir: PathBuf,
        max_open_readers: usize,
        default_writer_budget_mb: usize,
        writer_threads: usize,
        encoding: SearchVectorQuantization,
    ) -> Result<Self> {
        let db = open_turso_db(path).await?;
        let conn = connect_db(&db)?;
        conn.execute_batch(SEARCH_SCHEMA)
            .await
            .map_err(map_turso_err)?;
        ensure_column(&conn, "search_indexes", "resource_group", "TEXT").await?;
        ensure_column(&conn, "search_indexes", "description", "TEXT").await?;
        ensure_column(&conn, "search_indexes", "max_docs", "INTEGER").await?;
        ensure_column(&conn, "search_indexes", "rate_limit_rpm", "INTEGER").await?;
        ensure_column(
            &conn,
            "search_indexes",
            "engine",
            "TEXT NOT NULL DEFAULT 'tantivy'",
        )
        .await?;
        ensure_column(
            &conn,
            "search_indexes",
            "exclude_from_snapshot",
            "INTEGER NOT NULL DEFAULT 0",
        )
        .await?;
        ensure_column(
            &conn,
            "search_indexes",
            "doc_count",
            "INTEGER NOT NULL DEFAULT 0",
        )
        .await?;
        ensure_column(
            &conn,
            "search_indexes",
            "retrieval_json",
            "TEXT NOT NULL DEFAULT '{}'",
        )
        .await?;
        drop(conn);

        let tantivy = TantivyEngine::new(
            indexes_dir,
            max_open_readers,
            default_writer_budget_mb,
            writer_threads,
        )?
        .with_vector_quantization(encoding);
        let store = Self {
            db,
            db_path: path.to_path_buf(),
            tantivy,
        };
        store.migrate_legacy_turso_indexes().await?;
        Ok(store)
    }

    async fn migrate_legacy_turso_indexes(&self) -> Result<()> {
        let conn = connect_db(&self.db)?;
        let has_search_docs = {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'search_docs' LIMIT 1",
                    (),
                )
                .await
                .map_err(map_turso_err)?;
            rows.next().await.map_err(map_turso_err)?.is_some()
        };

        let mut legacy_indexes = Vec::new();
        {
            let mut rows = conn
                .query(
                    "SELECT id, name, project_id, tokenizer, segments, disk_bytes, writer_budget_mb,
                            schema_json, created_at, updated_at, doc_count,
                            resource_group, description, max_docs, rate_limit_rpm, engine, exclude_from_snapshot, retrieval_json
                     FROM search_indexes
                     WHERE COALESCE(LOWER(engine), '') != 'tantivy'",
                    (),
                )
                .await
                .map_err(map_turso_err)?;
            while let Some(row) = rows.next().await.map_err(map_turso_err)? {
                legacy_indexes.push(Self::row_to_index_meta(&row)?);
            }
        }
        drop(conn);

        if legacy_indexes.is_empty() && !has_search_docs {
            return Ok(());
        }

        let mut migrated_indexes = 0usize;
        let mut migrated_docs = 0usize;

        for meta in legacy_indexes {
            let mut migration_meta = meta.clone();
            migration_meta.engine = "tantivy".to_string();
            migration_meta.max_docs = None;

            let mut stats = self.tantivy.ensure_index(&migration_meta).await?;

            if has_search_docs {
                let conn = connect_db(&self.db)?;
                let mut rows = conn
                    .query(
                        "SELECT doc_id, doc_json, updated_at
                         FROM search_docs
                         WHERE index_id = ?1
                         ORDER BY updated_at ASC, doc_id ASC",
                        [meta.id.as_str()],
                    )
                    .await
                    .map_err(map_turso_err)?;
                let mut batch: Vec<(String, serde_json::Value, String, i64)> =
                    Vec::with_capacity(MIGRATION_BATCH_SIZE);
                while let Some(row) = rows.next().await.map_err(map_turso_err)? {
                    let doc_id: String = row.get(0).map_err(map_turso_err)?;
                    let doc_json: String = row.get(1).map_err(map_turso_err)?;
                    let updated_at: i64 = row.get(2).map_err(map_turso_err)?;
                    match serde_json::from_str::<serde_json::Value>(&doc_json) {
                        Ok(doc_val) => {
                            batch.push((doc_id, doc_val, doc_json, updated_at));
                            if batch.len() >= MIGRATION_BATCH_SIZE {
                                let count = batch.len();
                                stats = self
                                    .tantivy
                                    .upsert_docs_batch(&migration_meta, std::mem::take(&mut batch))
                                    .await?;
                                migrated_docs += count;
                            }
                        }
                        Err(e) => {
                            warn!(
                                index_id = %meta.id,
                                doc_id = %doc_id,
                                error = %e,
                                "skipping malformed legacy search_docs entry during Tantivy migration"
                            );
                        }
                    }
                }
                drop(rows);
                drop(conn);
                if !batch.is_empty() {
                    let count = batch.len();
                    stats = self
                        .tantivy
                        .upsert_docs_batch(&migration_meta, batch)
                        .await?;
                    migrated_docs += count;
                }
            }

            let idx_id = meta.id.clone();
            let doc_count = stats.doc_count as i64;
            let segments = stats.segments.max(1) as i64;
            let disk_bytes = stats.disk_bytes.max(SEARCH_BASE_DISK_BYTES as u64) as i64;
            with_retry(|| {
                let db = self.db.clone();
                let idx_id = idx_id.clone();
                async move {
                    let conn = db.connect()?;
                    conn.execute(
                        "UPDATE search_indexes
                         SET engine = 'tantivy', doc_count = ?1, segments = ?2, disk_bytes = ?3
                         WHERE id = ?4",
                        (doc_count, segments, disk_bytes, idx_id),
                    )
                    .await
                }
            })
            .await?;
            migrated_indexes += 1;
        }

        with_retry(|| {
            let db = self.db.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE search_indexes SET engine = 'tantivy' WHERE COALESCE(LOWER(engine), '') != 'tantivy'",
                    (),
                )
                .await
            }
        })
        .await?;

        if has_search_docs {
            with_retry(|| {
                let db = self.db.clone();
                async move {
                    let conn = db.connect()?;
                    conn.execute("DROP TABLE IF EXISTS search_docs", ()).await
                }
            })
            .await?;
        }

        info!(
            migrated_indexes,
            migrated_docs,
            dropped_legacy_table = has_search_docs,
            "migrated legacy search indexes to Tantivy"
        );
        Ok(())
    }

    pub fn build_schema_with_facets(
        tokenizer: &str,
        facet_fields: Option<&[String]>,
    ) -> Vec<SearchFieldSchema> {
        let mut fields = vec![
            SearchFieldSchema {
                name: "id".into(),
                field_type: "keyword".into(),
                tokenizer: "raw".into(),
                stored: true,
                indexed: true,
                fast: true,
            },
            SearchFieldSchema {
                name: "title".into(),
                field_type: "text".into(),
                tokenizer: tokenizer.into(),
                stored: true,
                indexed: true,
                fast: false,
            },
            SearchFieldSchema {
                name: "body".into(),
                field_type: "text".into(),
                tokenizer: tokenizer.into(),
                stored: true,
                indexed: true,
                fast: false,
            },
        ];
        let facets: Vec<String> = match facet_fields {
            Some(list) if !list.is_empty() => list
                .iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty() && !matches!(s.as_str(), "id" | "title" | "body"))
                .collect(),
            _ => vec!["category".into()],
        };
        for f in facets {
            if !fields.iter().any(|existing| existing.name == f) {
                fields.push(SearchFieldSchema {
                    name: f,
                    field_type: "facet".into(),
                    tokenizer: "raw".into(),
                    stored: true,
                    indexed: true,
                    fast: true,
                });
            }
        }
        fields
    }

    fn row_to_index_meta(row: &turso::Row) -> Result<SearchIndexMeta> {
        let schema_raw: String = row.get(7).map_err(map_turso_err)?;
        let schema: Vec<SearchFieldSchema> = serde_json::from_str(&schema_raw)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode search schema_json: {e}")))?;
        let _ = opt_text(row, 15)?;
        Ok(SearchIndexMeta {
            id: row.get(0).map_err(map_turso_err)?,
            name: row.get(1).map_err(map_turso_err)?,
            project_id: opt_text(row, 2)?,
            tokenizer: row.get(3).map_err(map_turso_err)?,
            segments: row.get::<i64>(4).map_err(map_turso_err)?.max(1) as usize,
            disk_bytes: row.get::<i64>(5).map_err(map_turso_err)?.max(0) as u64,
            writer_budget_mb: row.get::<i64>(6).map_err(map_turso_err)?.max(1) as usize,
            schema,
            created_at: row.get(8).map_err(map_turso_err)?,
            updated_at: row.get(9).map_err(map_turso_err)?,
            doc_count: row.get::<i64>(10).map_err(map_turso_err)?.max(0) as usize,
            group: opt_text(row, 11)?,
            description: opt_text(row, 12)?,
            max_docs: opt_i64(row, 13)?
                .and_then(|v| usize::try_from(v).ok())
                .filter(|v| *v > 0),
            rate_limit_rpm: opt_i64(row, 14)?
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0),
            engine: "tantivy".to_string(),
            exclude_from_snapshot: opt_i64(row, 16)?.unwrap_or(0) != 0,
            retrieval: serde_json::from_str(&row.get::<String>(17).map_err(map_turso_err)?)
                .map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("decode search retrieval config: {e}"))
                })?,
        })
    }

    async fn update_tantivy_index_stats(
        &self,
        index_id: &str,
        doc_count: usize,
        segments: usize,
        disk_bytes: u64,
        updated_at: i64,
    ) -> Result<()> {
        let idx_s = index_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let idx_s = idx_s.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE search_indexes
                     SET doc_count = ?1, segments = ?2, disk_bytes = ?3, updated_at = ?4
                     WHERE id = ?5",
                    (
                        doc_count as i64,
                        segments.max(1) as i64,
                        disk_bytes.max(SEARCH_BASE_DISK_BYTES as u64) as i64,
                        updated_at,
                        idx_s,
                    ),
                )
                .await
            }
        })
        .await?;
        Ok(())
    }
}

pub(crate) fn extract_doc_embedding(doc: &serde_json::Value) -> Result<Option<(Vec<u8>, usize)>> {
    let Some(val) = doc.get("embedding") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let arr = val.as_array().ok_or_else(|| {
        FerroError::InvalidArgument("'embedding' must be an array of floats".into())
    })?;
    if arr.is_empty() || arr.len() > MAX_EMBEDDING_DIMENSIONS {
        return Err(FerroError::InvalidArgument(
            "embedding length must be between 1 and 4096".into(),
        ));
    }
    let mut encoded = Vec::with_capacity(arr.len() * 4);
    for (idx, item) in arr.iter().enumerate() {
        let f = item.as_f64().ok_or_else(|| {
            FerroError::InvalidArgument(format!("embedding[{idx}] must be a number"))
        })?;
        let f = f as f32;
        if !f.is_finite() {
            return Err(FerroError::InvalidArgument(format!(
                "embedding[{idx}] must be finite"
            )));
        }
        encoded.extend_from_slice(&f.to_le_bytes());
    }
    Ok(Some((encoded, arr.len())))
}

pub(crate) fn cosine_similarity_bytes(query_vec: &[f32], stored_le: &[u8]) -> f64 {
    if query_vec.is_empty() || stored_le.len() != query_vec.len() * 4 {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut q_norm = 0.0f64;
    let mut d_norm = 0.0f64;
    let (chunks, _) = stored_le.as_chunks::<4>();
    for (q, &chunk) in query_vec.iter().zip(chunks) {
        let qf = *q as f64;
        let df = f32::from_le_bytes(chunk) as f64;
        if !qf.is_finite() || !df.is_finite() {
            return 0.0;
        }
        dot += qf * df;
        q_norm += qf * qf;
        d_norm += df * df;
    }
    if q_norm <= 0.0 || d_norm <= 0.0 {
        return 0.0;
    }
    (dot / (q_norm.sqrt() * d_norm.sqrt())).clamp(-1.0, 1.0)
}

pub(crate) fn normalize_search_engine(raw: Option<&str>) -> Result<String> {
    let trimmed = raw.unwrap_or("tantivy").trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "" | "tantivy" => Ok("tantivy".to_string()),
        other => Err(FerroError::InvalidArgument(format!(
            "unsupported search engine '{other}'; only 'tantivy' is supported"
        ))),
    }
}

#[derive(Clone)]
struct PreparedSearchDoc {
    doc_id: String,
    doc: serde_json::Value,
    doc_json: String,
}

fn prepare_search_doc(mut doc: serde_json::Value, now: i64) -> Result<PreparedSearchDoc> {
    let Some(obj) = doc.as_object_mut() else {
        return Err(FerroError::InvalidArgument(
            "document must be a JSON object".into(),
        ));
    };
    let doc_id = match obj.get("id") {
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        Some(v) if !v.is_null() => v.to_string(),
        _ => {
            let generated = format!("doc-{}", &Uuid::new_v4().simple().to_string()[..8]);
            obj.insert("id".into(), serde_json::Value::String(generated.clone()));
            generated
        }
    };
    obj.insert("updated_at".into(), serde_json::json!(now));
    let _ = extract_doc_embedding(&doc)?;
    let doc_json = serde_json::to_string(&doc)
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("encode search doc: {e}")))?;
    if doc_json.len() > MAX_SEARCH_DOC_BYTES {
        return Err(FerroError::InvalidArgument(format!(
            "search document size ({} bytes) exceeds 4 MiB limit",
            doc_json.len()
        )));
    }
    Ok(PreparedSearchDoc {
        doc_id,
        doc,
        doc_json,
    })
}

#[async_trait]
impl SearchStore for TursoSearchStore {
    async fn create_index_with_opts(
        &self,
        name: &str,
        opts: SearchIndexOpts,
    ) -> Result<SearchIndexMeta> {
        let now = Utc::now().timestamp_millis();
        let clean_slug: String = name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let id = format!(
            "idx_{}_{}",
            clean_slug,
            &Uuid::new_v4().simple().to_string()[..6]
        );
        let engine = normalize_search_engine(opts.engine.as_deref())?;
        let tokenizer = opts
            .tokenizer
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("multilingual")
            .to_string();
        let writer_budget_mb = opts.writer_budget_mb.unwrap_or(15).clamp(1, 512);
        let max_docs = opts.max_docs.filter(|v| *v > 0);
        let rate_limit_rpm = opts.rate_limit_rpm.filter(|v| *v > 0);
        let exclude_from_snapshot = opts.exclude_from_snapshot.unwrap_or(false);
        let description = opts
            .description
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let schema_vec = match opts.schema {
            Some(s) if !s.is_empty() => s,
            _ => Self::build_schema_with_facets(&tokenizer, opts.facet_fields.as_deref()),
        };
        let schema_json = serde_json::to_string(&schema_vec)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("encode search schema: {e}")))?;

        let mut meta = SearchIndexMeta {
            group: opts.group,
            id: id.clone(),
            name: name.to_string(),
            project_id: opts.project_id,
            description,
            engine,
            tokenizer,
            doc_count: 0,
            segments: 1,
            disk_bytes: SEARCH_BASE_DISK_BYTES as u64,
            writer_budget_mb,
            max_docs,
            rate_limit_rpm,
            exclude_from_snapshot,
            created_at: now,
            updated_at: now,
            schema: schema_vec,
            retrieval: opts.retrieval.unwrap_or_default(),
        };

        let retrieval_json = serde_json::to_string(&meta.retrieval).map_err(|e| {
            FerroError::Internal(anyhow::anyhow!("encode search retrieval config: {e}"))
        })?;
        let m = meta.clone();
        with_retry(|| {
            let db = self.db.clone();
            let m = m.clone();
            let schema_json = schema_json.clone();
            let retrieval_json = retrieval_json.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "INSERT INTO search_indexes (id, name, project_id, tokenizer, segments, disk_bytes, writer_budget_mb, schema_json, created_at, updated_at, resource_group, description, max_docs, rate_limit_rpm, engine, exclude_from_snapshot, doc_count, retrieval_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, 0, ?17)",
                    vec![
                        TursoValue::Text(m.id),
                        TursoValue::Text(m.name),
                        opt_text_param(m.project_id),
                        TursoValue::Text(m.tokenizer),
                        TursoValue::Integer(m.segments as i64),
                        TursoValue::Integer(m.disk_bytes as i64),
                        TursoValue::Integer(m.writer_budget_mb as i64),
                        TursoValue::Text(schema_json),
                        TursoValue::Integer(m.created_at),
                        TursoValue::Integer(m.updated_at),
                        opt_text_param(m.group),
                        opt_text_param(m.description),
                        m.max_docs
                            .map(|v| TursoValue::Integer(v as i64))
                            .unwrap_or(TursoValue::Null),
                        m.rate_limit_rpm
                            .map(|v| TursoValue::Integer(v as i64))
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Text(m.engine),
                        TursoValue::Integer(if m.exclude_from_snapshot { 1 } else { 0 }),
                        TursoValue::Text(retrieval_json),
                    ],
                )
                .await
            }
        })
        .await?;

        let stats = self.tantivy.ensure_index(&meta).await?;
        meta.doc_count = stats.doc_count;
        meta.segments = stats.segments;
        meta.disk_bytes = stats.disk_bytes.max(SEARCH_BASE_DISK_BYTES as u64);
        self.update_tantivy_index_stats(
            &meta.id,
            stats.doc_count,
            stats.segments,
            meta.disk_bytes,
            now,
        )
        .await?;
        Ok(meta)
    }

    async fn update_index(&self, meta: &SearchIndexMeta) -> Result<()> {
        let schema_json = serde_json::to_string(&meta.schema)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("encode search schema: {e}")))?;
        let retrieval_json = serde_json::to_string(&meta.retrieval).map_err(|e| {
            FerroError::Internal(anyhow::anyhow!("encode search retrieval config: {e}"))
        })?;
        let m = meta.clone();
        let affected = with_retry(|| {
            let db = self.db.clone();
            let m = m.clone();
            let schema_json = schema_json.clone();
            let retrieval_json = retrieval_json.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE search_indexes SET resource_group = ?1, description = ?2, tokenizer = ?3,
                     writer_budget_mb = ?4, schema_json = ?5, updated_at = ?6, max_docs = ?7, rate_limit_rpm = ?8, exclude_from_snapshot = ?9, retrieval_json = ?10
                     WHERE id = ?11",
                    vec![
                        opt_text_param(m.group),
                        opt_text_param(m.description),
                        TursoValue::Text(m.tokenizer),
                        TursoValue::Integer(m.writer_budget_mb.max(1) as i64),
                        TursoValue::Text(schema_json),
                        TursoValue::Integer(m.updated_at),
                        m.max_docs
                            .filter(|v| *v > 0)
                            .map(|v| TursoValue::Integer(v as i64))
                            .unwrap_or(TursoValue::Null),
                        m.rate_limit_rpm
                            .filter(|v| *v > 0)
                            .map(|v| TursoValue::Integer(v as i64))
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Integer(if m.exclude_from_snapshot { 1 } else { 0 }),
                        TursoValue::Text(retrieval_json),
                        TursoValue::Text(m.id),
                    ],
                )
                .await
            }
        })
        .await?;
        if affected == 0 {
            return Err(FerroError::NotFound(format!("search index '{}'", meta.id)));
        }
        Ok(())
    }

    async fn get_index(&self, id_or_name: &str) -> Result<Option<SearchIndexMeta>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT s.id, s.name, s.project_id, s.tokenizer, s.segments, s.disk_bytes, s.writer_budget_mb,
                        s.schema_json, s.created_at, s.updated_at, s.doc_count,
                        s.resource_group, s.description, s.max_docs, s.rate_limit_rpm, s.engine, s.exclude_from_snapshot, s.retrieval_json
                 FROM search_indexes s
                 WHERE s.id = ?1 OR s.name = ?1
                 ORDER BY CASE WHEN s.id = ?1 THEN 0 ELSE 1 END
                 LIMIT 1",
                [id_or_name],
            )
            .await
            .map_err(map_turso_err)?;
        if let Some(row) = rows.next().await.map_err(map_turso_err)? {
            Ok(Some(Self::row_to_index_meta(&row)?))
        } else {
            Ok(None)
        }
    }

    async fn list_indexes(&self) -> Result<Vec<SearchIndexMeta>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT s.id, s.name, s.project_id, s.tokenizer, s.segments, s.disk_bytes, s.writer_budget_mb,
                        s.schema_json, s.created_at, s.updated_at, s.doc_count,
                        s.resource_group, s.description, s.max_docs, s.rate_limit_rpm, s.engine, s.exclude_from_snapshot, s.retrieval_json
                 FROM search_indexes s
                 ORDER BY s.updated_at DESC",
                (),
            )
            .await
            .map_err(map_turso_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            out.push(Self::row_to_index_meta(&row)?);
        }
        Ok(out)
    }

    async fn delete_index(&self, id: &str) -> Result<()> {
        let id_s = id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let id_s = id_s.clone();
            async move {
                let conn = db.connect()?;
                conn.execute("DELETE FROM search_indexes WHERE id = ?1", [id_s.as_str()])
                    .await
            }
        })
        .await?;
        self.tantivy.delete_index(id).await?;
        Ok(())
    }

    async fn commit_index(&self, id: &str) -> Result<SearchIndexMeta> {
        let meta = self
            .get_index(id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{id}'")))?;
        let now = Utc::now().timestamp_millis();
        let stats = self.tantivy.commit_index(&meta).await?;
        self.update_tantivy_index_stats(
            &meta.id,
            stats.doc_count,
            stats.segments,
            stats.disk_bytes,
            now,
        )
        .await?;
        self.get_index(&meta.id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{id}'")))
    }

    async fn list_docs(&self, index_id: &str) -> Result<Vec<serde_json::Value>> {
        let Some(meta) = self.get_index(index_id).await? else {
            return Ok(Vec::new());
        };
        self.tantivy.list_docs_page(&meta, 100, 0).await
    }

    async fn list_docs_page(
        &self,
        index_id: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>> {
        let Some(meta) = self.get_index(index_id).await? else {
            return Ok(Vec::new());
        };
        self.tantivy.list_docs_page(&meta, limit, offset).await
    }

    async fn upsert_doc(
        &self,
        index_id: &str,
        doc: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let mut saved = self.upsert_docs_batch(index_id, vec![doc]).await?;
        Ok(saved.pop().unwrap_or(serde_json::Value::Null))
    }

    async fn upsert_docs_batch(
        &self,
        index_id: &str,
        docs: Vec<serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let meta = self
            .get_index(index_id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{index_id}'")))?;
        let now = Utc::now().timestamp_millis();
        let mut prepared = Vec::with_capacity(docs.len());
        let mut saved_docs = Vec::with_capacity(docs.len());
        for d in docs {
            let item = prepare_search_doc(d, now)?;
            saved_docs.push(item.doc.clone());
            prepared.push(item);
        }

        let batch: Vec<(String, serde_json::Value, String, i64)> = prepared
            .into_iter()
            .map(|p| (p.doc_id, p.doc, p.doc_json, now))
            .collect();
        let stats = self.tantivy.upsert_docs_batch(&meta, batch).await?;
        self.update_tantivy_index_stats(
            &meta.id,
            stats.doc_count,
            stats.segments,
            stats.disk_bytes,
            now,
        )
        .await?;
        Ok(saved_docs)
    }

    async fn delete_doc(&self, index_id: &str, doc_id: &str) -> Result<bool> {
        let now = Utc::now().timestamp_millis();
        let Some(meta) = self.get_index(index_id).await? else {
            return Ok(false);
        };
        let (deleted, stats) = self.tantivy.delete_doc(&meta, doc_id).await?;
        if deleted {
            self.update_tantivy_index_stats(
                &meta.id,
                stats.doc_count,
                stats.segments,
                stats.disk_bytes,
                now,
            )
            .await?;
        }
        Ok(deleted)
    }

    async fn search(&self, index_id: &str, input: SearchQueryInput) -> Result<SearchQueryResult> {
        let meta = self
            .get_index(index_id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{index_id}'")))?;
        self.tantivy.search(&meta, input).await
    }

    async fn checkpoint(&self) -> Result<()> {
        checkpoint_db(&self.db).await;
        Ok(())
    }

    async fn snapshot_to(&self, dest_path: &Path) -> Result<()> {
        checkpoint_db(&self.db).await;
        copy_db_with_sidecars(&self.db_path, dest_path).await
    }

    async fn snapshot_indexes_to(&self, dest_dir: &Path) -> Result<usize> {
        let indexes = self.list_indexes().await?;
        let mut count = 0usize;
        for idx in indexes {
            if idx.exclude_from_snapshot {
                continue;
            }
            self.tantivy
                .snapshot_index_to(&idx, &dest_dir.join(&idx.id))
                .await?;
            count += 1;
        }
        Ok(count)
    }

    async fn invalidate_cached_indexes(&self) -> Result<()> {
        self.tantivy.clear_cache();
        Ok(())
    }
}

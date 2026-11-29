use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use async_trait::async_trait;
use chrono::Utc;
use turso::{transaction::TransactionBehavior, Database, Value as TursoValue};
use uuid::Uuid;

use crate::core::model::{
    FerroError, Result, SearchFieldSchema, SearchHit, SearchIndexMeta, SearchIndexOpts,
    SearchQueryInput, SearchQueryResult,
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
const MAX_LIST_DOCS_SCAN: i64 = 10_000;
const MAX_LIST_DOCS_BYTES: usize = 32 * 1024 * 1024;
const MAX_SEARCH_SCAN_DOCS: i64 = 25_000;
const MAX_SEARCH_SCAN_BYTES: usize = 64 * 1024 * 1024;
const MAX_FACET_DISTINCT_VALUES: usize = 256;

fn estimate_doc_disk_bytes(doc_json_len: usize, embedding_bytes_len: usize) -> i64 {
    let raw = doc_json_len
        .saturating_mul(4)
        .saturating_add(embedding_bytes_len)
        .max(512);
    i64::try_from(raw).unwrap_or(i64::MAX / 2)
}

const SEARCH_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS search_indexes (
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
CREATE UNIQUE INDEX IF NOT EXISTS idx_search_name_proj
    ON search_indexes (name, COALESCE(project_id, ''));

CREATE TABLE IF NOT EXISTS search_docs (
    index_id TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    doc_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    embedding BLOB,
    embedding_dim INTEGER,
    PRIMARY KEY (index_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_search_docs_updated
    ON search_docs (index_id, updated_at DESC);
"#;

/// Turso-backed persistent search index and document store (`search.db`) with optional
/// Tantivy inverted-index backend (`engine = 'tantivy'`).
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
            "TEXT NOT NULL DEFAULT 'turso'",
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
        ensure_column(&conn, "search_docs", "embedding", "BLOB").await?;
        ensure_column(&conn, "search_docs", "embedding_dim", "INTEGER").await?;
        let tantivy = TantivyEngine::new(
            indexes_dir,
            max_open_readers,
            default_writer_budget_mb,
            writer_threads,
        )?;
        Ok(Self {
            db,
            db_path: path.to_path_buf(),
            tantivy,
        })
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
        let engine = opt_text(row, 15)?
            .filter(|e| e.eq_ignore_ascii_case("tantivy"))
            .map(|_| "tantivy".to_string())
            .unwrap_or_else(|| "turso".to_string());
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
            engine,
            exclude_from_snapshot: opt_i64(row, 16)?.unwrap_or(0) != 0,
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

fn is_cjk(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c)
}

fn extract_cjk_bigrams(term: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut run: Vec<char> = Vec::new();
    for ch in term.chars() {
        if is_cjk(ch) {
            run.push(ch);
        } else {
            if run.len() >= 2 {
                for w in run.windows(2) {
                    out.push(w.iter().collect());
                }
            }
            run.clear();
        }
    }
    if run.len() >= 2 {
        for w in run.windows(2) {
            out.push(w.iter().collect());
        }
    }
    out
}

fn edit_distance_one(a: &str, b: &str) -> bool {
    let ab: Vec<char> = a.chars().collect();
    let bb: Vec<char> = b.chars().collect();
    if ab.len().abs_diff(bb.len()) > 1 {
        return false;
    }
    if ab == bb {
        return true;
    }
    let (mut i, mut j, mut diffs) = (0usize, 0usize, 0usize);
    while i < ab.len() && j < bb.len() {
        if ab[i] == bb[j] {
            i += 1;
            j += 1;
        } else {
            diffs += 1;
            if diffs > 1 {
                return false;
            }
            if ab.len() > bb.len() {
                i += 1;
            } else if bb.len() > ab.len() {
                j += 1;
            } else {
                i += 1;
                j += 1;
            }
        }
    }
    if i < ab.len() || j < bb.len() {
        diffs += 1;
    }
    diffs <= 1
}

fn extract_ascii_words(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            cur.push(ch);
        } else {
            if cur.len() >= 3 {
                out.push(std::mem::take(&mut cur));
            } else {
                cur.clear();
            }
        }
    }
    if cur.len() >= 3 {
        out.push(cur);
    }
    out
}

fn flatten_json_text(val: &serde_json::Value, out: &mut String) {
    match val {
        serde_json::Value::String(s) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(s);
        }
        serde_json::Value::Array(arr) => {
            for v in arr {
                flatten_json_text(v, out);
            }
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if k == "updated_at" || k == "created_at" {
                    continue;
                }
                flatten_json_text(v, out);
            }
        }
        serde_json::Value::Number(n) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(&n.to_string());
        }
        serde_json::Value::Bool(b) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(if *b { "true" } else { "false" });
        }
        serde_json::Value::Null => {}
    }
}

/// Compute BM25-like + CJK bigram + optional Levenshtein-1 score for a JSON document or row.
pub fn score_json_document(doc: &serde_json::Value, query: &str, fuzzy: bool) -> f64 {
    let raw = query.trim();
    if raw.is_empty() {
        return 1.0;
    }
    let primary_terms: Vec<String> = raw
        .split_whitespace()
        .map(|s| s.to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if primary_terms.is_empty() {
        return 1.0;
    }

    let title = doc
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_lowercase();
    let tags = match doc.get("tags") {
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase(),
        Some(serde_json::Value::String(s)) => s.to_lowercase(),
        _ => String::new(),
    };
    let mut body = doc
        .get("body")
        .or_else(|| doc.get("description"))
        .or_else(|| doc.get("content"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_lowercase();

    let mut fallback = String::new();
    flatten_json_text(doc, &mut fallback);
    let fallback_lower = fallback.to_lowercase();
    if body.is_empty() {
        body = fallback_lower.clone();
    }

    let ascii_words = extract_ascii_words(&fallback_lower);
    let mut score = 0.0f64;
    let mut matched_primary = 0usize;

    for term in &primary_terms {
        let mut hit = false;
        if title.contains(term.as_str()) {
            score += 4.2;
            hit = true;
        }
        if !tags.is_empty() && tags.contains(term.as_str()) {
            score += 2.6;
            hit = true;
        }
        if body.contains(term.as_str()) {
            let count = body.matches(term.as_str()).take(4).count();
            score += 1.4 + (1.0 + count as f64).ln() * 1.1;
            hit = true;
        } else if fallback_lower.contains(term.as_str()) {
            score += 1.2;
            hit = true;
        }
        if !hit
            && fuzzy
            && term.len() >= 3
            && term
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            && ascii_words.iter().any(|w| edit_distance_one(term, w))
        {
            score += 1.25;
            hit = true;
        }
        if hit {
            matched_primary += 1;
        }
    }

    if matched_primary == 0 {
        let mut bigrams = Vec::new();
        for term in &primary_terms {
            for bi in extract_cjk_bigrams(term) {
                if !bigrams.contains(&bi) && !primary_terms.contains(&bi) {
                    bigrams.push(bi);
                }
            }
        }
        let mut bi_hits = 0usize;
        for bi in &bigrams {
            if title.contains(bi.as_str()) {
                score += 1.6;
                bi_hits += 1;
            } else if body.contains(bi.as_str()) || fallback_lower.contains(bi.as_str()) {
                score += 0.8;
                bi_hits += 1;
            }
        }
        if bi_hits == 0 {
            return 0.0;
        }
    }

    let norm = 1.0 / (1.0 + (1.0 + (body.len().max(40) as f64) / 120.0).log10());
    ((score * norm) * 100.0).round() / 100.0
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
    if arr.is_empty() || arr.len() > 4096 {
        return Err(FerroError::InvalidArgument(
            "embedding length must be between 1 and 4096".into(),
        ));
    }
    let mut encoded = Vec::with_capacity(arr.len() * 4);
    for (idx, item) in arr.iter().enumerate() {
        let f = item.as_f64().ok_or_else(|| {
            FerroError::InvalidArgument(format!("embedding[{idx}] must be a number"))
        })?;
        if !f.is_finite() {
            return Err(FerroError::InvalidArgument(format!(
                "embedding[{idx}] must be finite"
            )));
        }
        encoded.extend_from_slice(&(f as f32).to_le_bytes());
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

fn normalize_search_engine(raw: Option<&str>) -> Result<String> {
    let trimmed = raw.unwrap_or("turso").trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "" | "turso" => Ok("turso".to_string()),
        "tantivy" => Ok("tantivy".to_string()),
        other => Err(FerroError::InvalidArgument(format!(
            "unsupported search engine '{other}'; expected 'turso' or 'tantivy'"
        ))),
    }
}

#[derive(Clone)]
struct PreparedSearchDoc {
    doc_id: String,
    doc: serde_json::Value,
    doc_json: String,
    embedding: Option<(Vec<u8>, usize)>,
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
    let embedding = extract_doc_embedding(&doc)?;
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
        embedding,
    })
}

fn doc_matches_range_filters(
    doc: &serde_json::Value,
    filters: &HashMap<String, crate::core::model::SearchRangeFilter>,
) -> bool {
    for (field, rf) in filters {
        if rf.gte.is_none() && rf.lte.is_none() {
            continue;
        }
        let Some(val) = doc.get(field).and_then(|v| v.as_f64()) else {
            return false;
        };
        if !val.is_finite() {
            return false;
        }
        if let Some(gte) = rf.gte {
            if val < gte {
                return false;
            }
        }
        if let Some(lte) = rf.lte {
            if val > lte {
                return false;
            }
        }
    }
    true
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
            .unwrap_or("jieba+ngram")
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
            engine: engine.clone(),
            tokenizer,
            doc_count: 0,
            segments: 1,
            disk_bytes: 16384,
            writer_budget_mb,
            max_docs,
            rate_limit_rpm,
            exclude_from_snapshot,
            created_at: now,
            updated_at: now,
            schema: schema_vec,
        };

        let m = meta.clone();
        with_retry(|| {
            let db = self.db.clone();
            let m = m.clone();
            let schema_json = schema_json.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "INSERT INTO search_indexes (id, name, project_id, tokenizer, segments, disk_bytes, writer_budget_mb, schema_json, created_at, updated_at, resource_group, description, max_docs, rate_limit_rpm, engine, exclude_from_snapshot, doc_count)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, 0)",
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
                    ],
                )
                .await
            }
        })
        .await?;
        if engine == "tantivy" {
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
        }
        Ok(meta)
    }

    async fn update_index(&self, meta: &SearchIndexMeta) -> Result<()> {
        let schema_json = serde_json::to_string(&meta.schema)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("encode search schema: {e}")))?;
        let m = meta.clone();
        let affected = with_retry(|| {
            let db = self.db.clone();
            let m = m.clone();
            let schema_json = schema_json.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE search_indexes SET resource_group = ?1, description = ?2, tokenizer = ?3,
                     writer_budget_mb = ?4, schema_json = ?5, updated_at = ?6, max_docs = ?7, rate_limit_rpm = ?8, exclude_from_snapshot = ?9
                     WHERE id = ?10",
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
                        s.schema_json, s.created_at, s.updated_at,
                        CASE WHEN s.engine = 'tantivy' THEN s.doc_count ELSE (SELECT COUNT(*) FROM search_docs d WHERE d.index_id = s.id) END,
                        s.resource_group, s.description, s.max_docs, s.rate_limit_rpm, s.engine, s.exclude_from_snapshot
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
                        s.schema_json, s.created_at, s.updated_at,
                        CASE WHEN s.engine = 'tantivy' THEN s.doc_count ELSE (SELECT COUNT(*) FROM search_docs d WHERE d.index_id = s.id) END,
                        s.resource_group, s.description, s.max_docs, s.rate_limit_rpm, s.engine, s.exclude_from_snapshot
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
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                tx.execute(
                    "DELETE FROM search_docs WHERE index_id = ?1",
                    [id_s.as_str()],
                )
                .await?;
                tx.execute("DELETE FROM search_indexes WHERE id = ?1", [id_s.as_str()])
                    .await?;
                tx.commit().await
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
        if meta.engine == "tantivy" {
            let stats = self.tantivy.commit_index(&meta).await?;
            self.update_tantivy_index_stats(
                &meta.id,
                stats.doc_count,
                stats.segments,
                stats.disk_bytes,
                now,
            )
            .await?;
        } else {
            let id_s = meta.id.clone();
            with_retry(|| {
                let db = self.db.clone();
                let id_s = id_s.clone();
                async move {
                    let conn = db.connect()?;
                    conn.execute(
                        "UPDATE search_indexes
                         SET segments = CASE WHEN segments > 2 THEN 2 ELSE 1 END, updated_at = ?1
                         WHERE id = ?2",
                        (now, id_s),
                    )
                    .await
                }
            })
            .await?;
        }
        self.get_index(&meta.id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{id}'")))
    }

    async fn list_docs(&self, index_id: &str) -> Result<Vec<serde_json::Value>> {
        if let Some(meta) = self.get_index(index_id).await? {
            if meta.engine == "tantivy" {
                return self.tantivy.list_docs_page(&meta, 100, 0).await;
            }
        }
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT doc_json FROM search_docs WHERE index_id = ?1 ORDER BY updated_at DESC LIMIT ?2",
                (index_id, MAX_LIST_DOCS_SCAN),
            )
            .await
            .map_err(map_turso_err)?;
        let mut out = Vec::new();
        let mut total_bytes = 0usize;
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let raw: String = row.get(0).map_err(map_turso_err)?;
            total_bytes = total_bytes.saturating_add(raw.len());
            if total_bytes > MAX_LIST_DOCS_BYTES {
                break;
            }
            let doc: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode search doc: {e}")))?;
            out.push(doc);
        }
        Ok(out)
    }

    async fn list_docs_page(
        &self,
        index_id: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>> {
        if let Some(meta) = self.get_index(index_id).await? {
            if meta.engine == "tantivy" {
                return self.tantivy.list_docs_page(&meta, limit, offset).await;
            }
        }
        let limit = limit.clamp(1, 200) as i64;
        let offset = i64::try_from(offset)
            .map_err(|_| FerroError::InvalidArgument("offset is too large".into()))?;
        let conn = connect_db(&self.db)?;
        let mut rows = conn.query(
            "SELECT doc_json FROM search_docs WHERE index_id = ?1 ORDER BY updated_at DESC, doc_id ASC LIMIT ?2 OFFSET ?3",
            (index_id, limit, offset),
        ).await.map_err(map_turso_err)?;
        let mut docs = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let raw: String = row.get(0).map_err(map_turso_err)?;
            docs.push(
                serde_json::from_str(&raw)
                    .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode search doc: {e}")))?,
            );
        }
        Ok(docs)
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

        if meta.engine == "tantivy" {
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
            return Ok(saved_docs);
        }

        let idx_s = meta.id.clone();
        with_retry(|| {
            let db = self.db.clone();
            let idx_s = idx_s.clone();
            let prepared = prepared.clone();
            async move {
                let mut conn = db.connect()?;
                let _ = conn.busy_timeout(std::time::Duration::from_millis(5_000));
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;

                let max_docs = {
                    let mut idx_rows = tx
                        .query(
                            "SELECT max_docs FROM search_indexes WHERE id = ?1 LIMIT 1",
                            [idx_s.as_str()],
                        )
                        .await?;
                    match idx_rows.next().await? {
                        Some(r) => match r.get_value(0)? {
                            TursoValue::Integer(v) if v > 0 => usize::try_from(v).ok(),
                            _ => None,
                        },
                        None => None,
                    }
                };

                let mut total_delta_bytes = 0i64;
                let mut new_doc_count = 0usize;
                for item in &prepared {
                    let doc_id_s = &item.doc_id;
                    let json_s = &item.doc_json;
                    let embedding_pair = &item.embedding;
                    let existing_sizes = {
                        let mut doc_rows = tx
                            .query(
                                "SELECT LENGTH(doc_json), COALESCE(LENGTH(embedding), 0)
                                 FROM search_docs WHERE index_id = ?1 AND doc_id = ?2 LIMIT 1",
                                (idx_s.as_str(), doc_id_s.as_str()),
                            )
                            .await?;
                        match doc_rows.next().await? {
                            Some(r) => {
                                let dlen = r.get::<i64>(0)?.max(0) as usize;
                                let elen = r.get::<i64>(1)?.max(0) as usize;
                                Some((dlen, elen))
                            }
                            None => None,
                        }
                    };
                    if existing_sizes.is_none() {
                        new_doc_count += 1;
                    }
                    let old_estimated = existing_sizes
                        .map(|(dlen, elen)| estimate_doc_disk_bytes(dlen, elen))
                        .unwrap_or(0);
                    let effective_emb_len = embedding_pair
                        .as_ref()
                        .map(|(b, _)| b.len())
                        .or_else(|| existing_sizes.map(|(_, elen)| elen))
                        .unwrap_or(0);
                    let new_estimated = estimate_doc_disk_bytes(json_s.len(), effective_emb_len);
                    total_delta_bytes =
                        total_delta_bytes.saturating_add(new_estimated.saturating_sub(old_estimated));
                }

                if new_doc_count > 0 {
                    if let Some(cap) = max_docs {
                        let mut cnt_rows = tx
                            .query(
                                "SELECT COUNT(*) FROM search_docs WHERE index_id = ?1",
                                [idx_s.as_str()],
                            )
                            .await?;
                        let cur_count = match cnt_rows.next().await? {
                            Some(r) => r.get::<i64>(0)?.max(0) as usize,
                            None => 0,
                        };
                        drop(cnt_rows);
                        if cur_count.saturating_add(new_doc_count) > cap {
                            let _ = tx.rollback().await;
                            return Ok(Err(FerroError::InvalidArgument(format!(
                                "search index '{idx_s}' reached max_docs quota ({cap})"
                            ))));
                        }
                    }
                }

                for item in &prepared {
                    let doc_id_s = &item.doc_id;
                    let json_s = &item.doc_json;
                    let embedding_pair = &item.embedding;
                    let emb_blob = embedding_pair
                        .as_ref()
                        .map(|(b, _)| TursoValue::Blob(b.clone()))
                        .unwrap_or(TursoValue::Null);
                    let emb_dim = embedding_pair
                        .as_ref()
                        .map(|(_, d)| TursoValue::Integer(*d as i64))
                        .unwrap_or(TursoValue::Null);
                    tx.execute(
                        "INSERT INTO search_docs (index_id, doc_id, doc_json, updated_at, embedding, embedding_dim)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                         ON CONFLICT(index_id, doc_id) DO UPDATE SET
                            doc_json = excluded.doc_json,
                            updated_at = excluded.updated_at,
                            embedding = COALESCE(excluded.embedding, search_docs.embedding),
                            embedding_dim = COALESCE(excluded.embedding_dim, search_docs.embedding_dim)",
                        vec![
                            TursoValue::Text(idx_s.clone()),
                            TursoValue::Text(doc_id_s.clone()),
                            TursoValue::Text(json_s.clone()),
                            TursoValue::Integer(now),
                            emb_blob,
                            emb_dim,
                        ],
                    )
                    .await?;
                }
                tx.execute(
                    "UPDATE search_indexes
                     SET segments = MIN(segments + 1, 12),
                         disk_bytes = MAX(disk_bytes + ?1, ?2),
                         updated_at = ?3
                     WHERE id = ?4",
                    (total_delta_bytes, SEARCH_BASE_DISK_BYTES, now, idx_s.as_str()),
                )
                .await?;
                tx.commit().await?;
                Ok(Ok(()))
            }
        })
        .await??;
        Ok(saved_docs)
    }

    async fn delete_doc(&self, index_id: &str, doc_id: &str) -> Result<bool> {
        let now = Utc::now().timestamp_millis();
        if let Some(meta) = self.get_index(index_id).await? {
            if meta.engine == "tantivy" {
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
                return Ok(deleted);
            }
        }
        let idx_s = index_id.to_string();
        let doc_s = doc_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let idx_s = idx_s.clone();
            let doc_s = doc_s.clone();
            async move {
                let mut conn = db.connect()?;
                let _ = conn.busy_timeout(std::time::Duration::from_millis(5_000));
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let removed_bytes = {
                    let mut rows = tx
                        .query(
                            "SELECT LENGTH(doc_json), COALESCE(LENGTH(embedding), 0)
                             FROM search_docs WHERE index_id = ?1 AND doc_id = ?2 LIMIT 1",
                            (idx_s.as_str(), doc_s.as_str()),
                        )
                        .await?;
                    match rows.next().await? {
                        Some(r) => {
                            let dlen = r.get::<i64>(0)?.max(0) as usize;
                            let elen = r.get::<i64>(1)?.max(0) as usize;
                            estimate_doc_disk_bytes(dlen, elen)
                        }
                        None => 0,
                    }
                };
                let affected = tx
                    .execute(
                        "DELETE FROM search_docs WHERE index_id = ?1 AND doc_id = ?2",
                        (idx_s.as_str(), doc_s.as_str()),
                    )
                    .await?;
                if affected > 0 {
                    tx.execute(
                        "UPDATE search_indexes
                         SET disk_bytes = MAX(disk_bytes - ?1, ?2),
                             updated_at = ?3
                         WHERE id = ?4",
                        (removed_bytes, SEARCH_BASE_DISK_BYTES, now, idx_s.as_str()),
                    )
                    .await?;
                }
                tx.commit().await?;
                Ok(affected > 0)
            }
        })
        .await
    }

    async fn search(&self, index_id: &str, input: SearchQueryInput) -> Result<SearchQueryResult> {
        let started = Instant::now();
        let meta = self
            .get_index(index_id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("search index '{index_id}'")))?;
        if meta.engine == "tantivy" {
            return self.tantivy.search(&meta, input).await;
        }
        let limit = input.limit.unwrap_or(20).clamp(1, 200);
        let offset = input.offset.unwrap_or(0);
        let target_cap = offset.saturating_add(limit);
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT doc_json, embedding FROM search_docs
                 WHERE index_id = ?1 ORDER BY updated_at DESC, doc_id ASC LIMIT ?2",
                (meta.id.as_str(), MAX_SEARCH_SCAN_DOCS),
            )
            .await
            .map_err(map_turso_err)?;
        let sort_updated_desc = input.sort.as_deref() == Some("updated_desc");
        let sort_field_spec = input.sort.as_deref().and_then(|s| {
            let s = s.trim();
            if let Some(f) = s.strip_suffix(":desc") {
                Some((f.trim().to_string(), true))
            } else {
                s.strip_suffix(":asc")
                    .map(|f| (f.trim().to_string(), false))
            }
        });
        let query_vec = input.vector.as_deref().filter(|v| !v.is_empty());
        let alpha = input.alpha.unwrap_or(0.5).clamp(0.0, 1.0);
        let has_text_query = !input.query.trim().is_empty();
        let mut facets: HashMap<String, HashMap<String, usize>> = HashMap::new();
        let mut hits: Vec<SearchHit> = Vec::with_capacity(limit);
        let mut total = 0usize;
        let mut scanned_bytes = 0usize;

        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let raw: String = row.get(0).map_err(map_turso_err)?;
            scanned_bytes = scanned_bytes.saturating_add(raw.len());
            if scanned_bytes > MAX_SEARCH_SCAN_BYTES {
                break;
            }
            let doc: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode search doc: {e}")))?;
            if !input.range_filters.is_empty()
                && !doc_matches_range_filters(&doc, &input.range_filters)
            {
                continue;
            }
            let score = match query_vec {
                Some(qv) => {
                    let emb_opt = match row.get_value(1).map_err(map_turso_err)? {
                        TursoValue::Blob(b) => {
                            scanned_bytes = scanned_bytes.saturating_add(b.len());
                            Some(b)
                        }
                        _ => None,
                    };
                    let vec_score = emb_opt
                        .as_deref()
                        .map(|b| cosine_similarity_bytes(qv, b).max(0.0))
                        .unwrap_or(0.0);
                    if !has_text_query {
                        (vec_score * 1000.0).round() / 1000.0
                    } else {
                        let bm25_raw = score_json_document(&doc, &input.query, input.fuzzy);
                        if bm25_raw <= 0.0 && vec_score <= 0.0 {
                            0.0
                        } else {
                            let bm25_norm = bm25_raw / (bm25_raw + 3.0);
                            let blended = (1.0 - alpha) * bm25_norm + alpha * vec_score;
                            (blended * 1000.0).round() / 1000.0
                        }
                    }
                }
                None => score_json_document(&doc, &input.query, input.fuzzy),
            };
            if score <= 0.0 {
                continue;
            }
            for field in meta
                .schema
                .iter()
                .filter(|field| field.field_type == "facet")
            {
                let key = match doc.get(&field.name) {
                    Some(serde_json::Value::String(value)) if !value.is_empty() => {
                        Some(value.clone())
                    }
                    Some(serde_json::Value::Number(value)) => Some(value.to_string()),
                    Some(serde_json::Value::Bool(value)) => Some(value.to_string()),
                    _ => None,
                };
                if let Some(key) = key {
                    let bucket = facets.entry(field.name.clone()).or_default();
                    if let Some(cnt) = bucket.get_mut(&key) {
                        *cnt += 1;
                    } else if bucket.len() < MAX_FACET_DISTINCT_VALUES {
                        bucket.insert(key, 1);
                    }
                }
            }
            let matches = input.facets.iter().all(|(key, expected)| {
                if expected.is_empty() {
                    return true;
                }
                match doc.get(key) {
                    Some(serde_json::Value::String(value)) => value == expected,
                    Some(serde_json::Value::Number(value)) => value.to_string() == *expected,
                    Some(serde_json::Value::Bool(value)) => value.to_string() == *expected,
                    _ => false,
                }
            });
            if !matches {
                continue;
            }
            total += 1;
            if let Some((ref f_name, desc)) = sort_field_spec {
                let val = doc.get(f_name).and_then(|v| v.as_f64()).unwrap_or(0.0);
                let sort_score = if desc { val } else { -val };
                let should_insert = hits.len() < target_cap
                    || hits.last().is_some_and(|last| sort_score > last.score);
                if should_insert {
                    let pos = hits.partition_point(|h| h.score >= sort_score);
                    hits.insert(
                        pos,
                        SearchHit {
                            doc,
                            score: sort_score,
                        },
                    );
                    hits.truncate(target_cap);
                }
            } else if sort_updated_desc {
                if hits.len() < target_cap {
                    hits.push(SearchHit { doc, score });
                }
            } else {
                let should_insert =
                    hits.len() < target_cap || hits.last().is_some_and(|last| score > last.score);
                if should_insert {
                    let pos = hits.partition_point(|h| h.score >= score);
                    hits.insert(pos, SearchHit { doc, score });
                    hits.truncate(target_cap);
                }
            }
        }
        if sort_field_spec.as_ref().is_some_and(|(_, desc)| !desc) {
            for h in &mut hits {
                h.score = -h.score;
            }
        }
        let paged_hits: Vec<SearchHit> = hits.into_iter().skip(offset).take(limit).collect();

        Ok(SearchQueryResult {
            hits: paged_hits,
            total,
            took_ms: ((started.elapsed().as_secs_f64() * 1000.0) * 10.0).round() / 10.0,
            facets,
            tokenizer: meta.tokenizer,
        })
    }

    async fn checkpoint(&self) -> Result<()> {
        checkpoint_db(&self.db).await;
        Ok(())
    }

    async fn snapshot_to(&self, dest_path: &Path) -> Result<()> {
        checkpoint_db(&self.db).await;
        copy_db_with_sidecars(&self.db_path, dest_path).await
    }
}

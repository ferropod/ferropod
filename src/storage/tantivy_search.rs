use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::anyhow;
use tantivy::collector::sort_key::{NaturalComparator, SegmentSortKeyComputer, SortKeyComputer};
use tantivy::collector::{Count, TopDocs};
use tantivy::columnar::Column;
use tantivy::directory::MmapDirectory;
use tantivy::query::{AllQuery, BooleanQuery, FuzzyTermQuery, Occur, Query, RangeQuery, TermQuery};
use tantivy::schema::{
    Field, IndexRecordOption, JsonObjectOptions, OwnedValue, Schema, TextFieldIndexing,
    TextOptions, Value, FAST, INDEXED, STORED, STRING,
};
use tantivy::tokenizer::{
    Language, LowerCaser, RemoveLongFilter, Stemmer, TextAnalyzer, Token, TokenStream, Tokenizer,
};
use tantivy::{
    DocAddress, Index, IndexReader, IndexWriter, Order, ReloadPolicy, Score, SegmentReader,
    TantivyDocument, Term,
};

use crate::config::SearchVectorQuantization;
use crate::core::model::{
    search_hit_facets, FerroError, Result, SearchHit, SearchIndexMeta, SearchQueryInput,
    SearchQueryResult, SearchRanking,
};
use crate::storage::search_store::extract_doc_embedding;
use crate::storage::vector_search::{VectorBudget, VectorCache, VectorQuery};

const TOKENIZER_MULTILINGUAL: &str = "ferropod_multilingual";
const TOKENIZER_MULTILINGUAL_STEM: &str = "ferropod_multilingual_stem";
const RRF_LANE_LIMIT: usize = 200;
const RRF_RANK_CONSTANT: f64 = 60.0;

fn reciprocal_rank_fusion(
    lexical: Vec<(Score, DocAddress)>,
    semantic: Vec<(f64, DocAddress)>,
    limit: usize,
    offset: usize,
) -> (Vec<(f64, DocAddress)>, usize) {
    let mut scores = BTreeMap::<DocAddress, f64>::new();
    for (rank, address) in lexical.into_iter().map(|(_, address)| address).enumerate() {
        *scores.entry(address).or_default() += 1.0 / (RRF_RANK_CONSTANT + rank as f64 + 1.0);
    }
    for (rank, address) in semantic
        .into_iter()
        .filter(|(score, _)| *score > 0.0)
        .map(|(_, address)| address)
        .enumerate()
    {
        *scores.entry(address).or_default() += 1.0 / (RRF_RANK_CONSTANT + rank as f64 + 1.0);
    }
    let mut ranked: Vec<_> = scores
        .into_iter()
        .map(|(address, score)| (score, address))
        .collect();
    ranked.sort_unstable_by(|(left, addr_l), (right, addr_r)| {
        right.total_cmp(left).then_with(|| addr_l.cmp(addr_r))
    });
    let total = ranked.len();
    (ranked.into_iter().skip(offset).take(limit).collect(), total)
}

fn is_cjk_like(c: char) -> bool {
    matches!(
        c,
        '\u{3400}'..='\u{4dbf}'
            | '\u{4e00}'..='\u{9fff}'
            | '\u{f900}'..='\u{faff}'
            | '\u{3040}'..='\u{30ff}'
            | '\u{ac00}'..='\u{d7af}'
    )
}

#[derive(Clone)]
struct MultilingualTokenizer {
    emit_unigrams_in_runs: bool,
    token: Token,
}

impl Default for MultilingualTokenizer {
    fn default() -> Self {
        Self {
            emit_unigrams_in_runs: true,
            token: Token::default(),
        }
    }
}

struct MultilingualTokenStream<'a> {
    tokens: Vec<(usize, usize, String)>,
    idx: usize,
    token: &'a mut Token,
}

impl MultilingualTokenizer {
    fn collect_tokens(&self, text: &str) -> Vec<(usize, usize, String)> {
        let mut out = Vec::new();
        let mut iter = text.char_indices().peekable();
        while let Some(&(start, ch)) = iter.peek() {
            if is_cjk_like(ch) {
                let mut run: Vec<(usize, usize, char)> = Vec::new();
                while let Some(&(pos, c)) = iter.peek() {
                    if is_cjk_like(c) {
                        iter.next();
                        run.push((pos, pos + c.len_utf8(), c));
                    } else {
                        break;
                    }
                }
                if run.len() == 1 || self.emit_unigrams_in_runs {
                    for &(from, to, c) in &run {
                        let mut s = String::with_capacity(c.len_utf8());
                        s.push(c);
                        out.push((from, to, s));
                    }
                }
                if run.len() >= 2 {
                    for pair in run.windows(2) {
                        let from = pair[0].0;
                        let to = pair[1].1;
                        let mut s = String::with_capacity(6);
                        s.push(pair[0].2);
                        s.push(pair[1].2);
                        out.push((from, to, s));
                    }
                }
            } else if ch.is_alphanumeric() {
                let mut end = start;
                while let Some(&(pos, c)) = iter.peek() {
                    if c.is_alphanumeric() && !is_cjk_like(c) {
                        iter.next();
                        end = pos + c.len_utf8();
                    } else {
                        break;
                    }
                }
                out.push((start, end, text[start..end].to_string()));
            } else {
                iter.next();
            }
        }
        out
    }
}

impl Tokenizer for MultilingualTokenizer {
    type TokenStream<'a> = MultilingualTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.token.reset();
        let tokens = self.collect_tokens(text);
        MultilingualTokenStream {
            tokens,
            idx: 0,
            token: &mut self.token,
        }
    }
}

impl TokenStream for MultilingualTokenStream<'_> {
    fn advance(&mut self) -> bool {
        if self.idx >= self.tokens.len() {
            return false;
        }
        let (from, to, ref txt) = self.tokens[self.idx];
        self.idx += 1;
        self.token.offset_from = from;
        self.token.offset_to = to;
        self.token.position = self.token.position.wrapping_add(1);
        self.token.text.clear();
        self.token.text.push_str(txt);
        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

fn build_analyzer(with_stemmer: bool, emit_unigrams_in_runs: bool) -> TextAnalyzer {
    let base = MultilingualTokenizer {
        emit_unigrams_in_runs,
        ..Default::default()
    };
    if with_stemmer {
        TextAnalyzer::builder(base)
            .filter(RemoveLongFilter::limit(100))
            .filter(LowerCaser)
            .filter(Stemmer::new(Language::English))
            .build()
    } else {
        TextAnalyzer::builder(base)
            .filter(RemoveLongFilter::limit(100))
            .filter(LowerCaser)
            .build()
    }
}

#[derive(Clone, Copy)]
struct TantivyFields {
    doc_id: Field,
    raw_json: Field,
    text: Field,
    updated_at: Field,
    facet: Field,
    nums: Field,
}

fn build_tantivy_schema(tokenizer_name: &str) -> (Schema, TantivyFields) {
    let mut builder = Schema::builder();
    let doc_id = builder.add_text_field("_doc_id", STRING | STORED);
    let raw_json = builder.add_text_field("_raw_json", STORED);
    let text = builder.add_text_field(
        "_text",
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(tokenizer_name)
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        ),
    );
    let updated_at = builder.add_i64_field("_updated_at", INDEXED | FAST);
    let facet = builder.add_text_field("_facet", STRING | FAST);
    let nums = builder.add_json_field(
        "_nums",
        JsonObjectOptions::default()
            .set_fast(None)
            .set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer("raw")
                    .set_index_option(IndexRecordOption::Basic),
            ),
    );
    let schema = builder.build();
    (
        schema,
        TantivyFields {
            doc_id,
            raw_json,
            text,
            updated_at,
            facet,
            nums,
        },
    )
}

fn fields_from_schema(schema: &Schema) -> Result<TantivyFields> {
    let get = |name: &str| {
        schema
            .get_field(name)
            .map_err(|e| FerroError::Internal(anyhow!("missing tantivy field '{name}': {e}")))
    };
    Ok(TantivyFields {
        doc_id: get("_doc_id")?,
        raw_json: get("_raw_json")?,
        text: get("_text")?,
        updated_at: get("_updated_at")?,
        facet: get("_facet")?,
        nums: get("_nums")?,
    })
}

struct CachedTantivyHandle {
    index: Index,
    reader: IndexReader,
    fields: TantivyFields,
    use_stemmer: bool,
    vectors: Mutex<VectorCache>,
}

struct CacheEntry {
    handle: Arc<CachedTantivyHandle>,
    last_used: u64,
}

/// Manages per-index on-disk Tantivy inverted indexes under `<indexes_dir>/<index_id>/`.
#[derive(Clone)]
pub struct TantivyEngine {
    indexes_dir: PathBuf,
    max_open_readers: usize,
    default_writer_budget_mb: usize,
    writer_threads: usize,
    cache: Arc<Mutex<HashMap<String, CacheEntry>>>,
    seq: Arc<AtomicU64>,
    vector_budget: Arc<VectorBudget>,
    vector_quantization: SearchVectorQuantization,
}

#[derive(Debug, Clone, Copy)]
pub struct TantivyStats {
    pub doc_count: usize,
    pub segments: usize,
    pub disk_bytes: u64,
}

struct SortByJsonF64 {
    column_name: String,
}

struct SortByJsonF64Segment {
    col: Option<Column<f64>>,
}

impl SortKeyComputer for SortByJsonF64 {
    type SortKey = Option<f64>;
    type Child = SortByJsonF64Segment;
    type Comparator = NaturalComparator;

    fn segment_sort_key_computer(
        &self,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let col = segment_reader.fast_fields().f64(&self.column_name).ok();
        Ok(SortByJsonF64Segment { col })
    }
}

impl SegmentSortKeyComputer for SortByJsonF64Segment {
    type SortKey = Option<f64>;
    type SegmentSortKey = Option<f64>;
    type SegmentComparator = NaturalComparator;

    #[inline(always)]
    fn segment_sort_key(&mut self, doc: tantivy::DocId, _score: Score) -> Self::SegmentSortKey {
        self.col.as_ref().and_then(|c| c.first(doc))
    }

    fn convert_segment_sort_key(&self, sort_key: Self::SegmentSortKey) -> Self::SortKey {
        sort_key
    }
}

fn dir_disk_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                total = total.saturating_add(dir_disk_bytes(&p));
            }
        }
    }
    total
}

fn flatten_text_into(val: &serde_json::Value, out: &mut String) {
    match val {
        serde_json::Value::String(s) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(s);
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                flatten_text_into(item, out);
            }
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if matches!(k.as_str(), "id" | "updated_at" | "created_at" | "embedding") {
                    continue;
                }
                flatten_text_into(v, out);
            }
        }
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) | serde_json::Value::Null => {}
    }
}

fn build_tantivy_doc(
    fields: TantivyFields,
    schema_meta: &[crate::core::model::SearchFieldSchema],
    doc_id: &str,
    doc: &serde_json::Value,
    raw_json: &str,
    updated_at: i64,
) -> TantivyDocument {
    let mut tdoc = TantivyDocument::new();
    tdoc.add_text(fields.doc_id, doc_id);
    tdoc.add_text(fields.raw_json, raw_json);
    tdoc.add_i64(fields.updated_at, updated_at);

    let mut text_buf = String::new();
    flatten_text_into(doc, &mut text_buf);
    if !text_buf.is_empty() {
        tdoc.add_text(fields.text, &text_buf);
    }

    if let Some(obj) = doc.as_object() {
        for sf in schema_meta.iter().filter(|f| f.field_type == "facet") {
            match obj.get(&sf.name) {
                Some(serde_json::Value::String(v)) if !v.is_empty() => {
                    tdoc.add_text(fields.facet, format!("{}={v}", sf.name));
                }
                Some(serde_json::Value::Number(n)) => {
                    tdoc.add_text(fields.facet, format!("{}={n}", sf.name));
                }
                Some(serde_json::Value::Bool(b)) => {
                    tdoc.add_text(fields.facet, format!("{}={b}", sf.name));
                }
                _ => {}
            }
        }
        let mut nums = BTreeMap::new();
        for (k, v) in obj {
            if let Some(f) = v.as_f64() {
                if f.is_finite() {
                    nums.insert(k.clone(), OwnedValue::F64(f));
                }
            }
        }
        if !nums.is_empty() {
            tdoc.add_object(fields.nums, nums);
        }
    }
    tdoc
}

fn validate_index_id(index_id: &str) -> Result<()> {
    if index_id.is_empty()
        || !index_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid search index id '{index_id}'"
        )));
    }
    Ok(())
}

impl TantivyEngine {
    pub fn new(
        indexes_dir: PathBuf,
        max_open_readers: usize,
        default_writer_budget_mb: usize,
        writer_threads: usize,
    ) -> Result<Self> {
        std::fs::create_dir_all(&indexes_dir).map_err(|e| {
            FerroError::Internal(anyhow!("failed to create tantivy search dir: {e}"))
        })?;
        Ok(Self {
            indexes_dir,
            max_open_readers: max_open_readers.max(2),
            default_writer_budget_mb: default_writer_budget_mb.clamp(15, 512),
            writer_threads: writer_threads.clamp(1, 8),
            cache: Arc::new(Mutex::new(HashMap::new())),
            seq: Arc::new(AtomicU64::new(1)),
            vector_quantization: SearchVectorQuantization::default(),
            vector_budget: Arc::new(VectorBudget::new(
                default_writer_budget_mb.clamp(15, 128) * 2 * 1024 * 1024,
                writer_threads.clamp(1, 4),
            )),
        })
    }

    pub(super) fn with_vector_quantization(mut self, encoding: SearchVectorQuantization) -> Self {
        self.vector_quantization = encoding;
        self
    }

    fn index_dir(&self, index_id: &str) -> Result<PathBuf> {
        validate_index_id(index_id)?;
        Ok(self.indexes_dir.join(index_id))
    }

    fn open_or_get_handle(
        &self,
        index_id: &str,
        tokenizer_hint: &str,
    ) -> Result<Arc<CachedTantivyHandle>> {
        let tick = self.seq.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = guard.get_mut(index_id) {
                existing.last_used = tick;
                return Ok(existing.handle.clone());
            }
        }

        let dir_path = self.index_dir(index_id)?;
        std::fs::create_dir_all(&dir_path).map_err(|e| {
            FerroError::Internal(anyhow!(
                "create tantivy index dir '{}': {e}",
                dir_path.display()
            ))
        })?;
        let directory = MmapDirectory::open(&dir_path)
            .map_err(|e| FerroError::Internal(anyhow!("open tantivy mmap dir: {e}")))?;

        let use_stemmer = tokenizer_hint.to_ascii_lowercase().contains("stem");
        let tok_name = if use_stemmer {
            TOKENIZER_MULTILINGUAL_STEM
        } else {
            TOKENIZER_MULTILINGUAL
        };
        let (schema, _) = build_tantivy_schema(tok_name);
        let index = Index::open_or_create(directory, schema)
            .map_err(|e| FerroError::Internal(anyhow!("open_or_create tantivy index: {e}")))?;
        index
            .tokenizers()
            .register(TOKENIZER_MULTILINGUAL, build_analyzer(false, true));
        index
            .tokenizers()
            .register(TOKENIZER_MULTILINGUAL_STEM, build_analyzer(true, true));
        let fields = fields_from_schema(&index.schema())?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| FerroError::Internal(anyhow!("create tantivy reader: {e}")))?;

        let handle = Arc::new(CachedTantivyHandle {
            index,
            reader,
            fields,
            use_stemmer,
            vectors: Mutex::new(VectorCache::new(
                dir_path.join(".vectors"),
                self.vector_quantization,
            )),
        });

        let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get_mut(index_id) {
            existing.last_used = tick;
            return Ok(existing.handle.clone());
        }
        if guard.len() >= self.max_open_readers {
            if let Some(lru_id) = guard
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&lru_id);
            }
        }
        guard.insert(
            index_id.to_string(),
            CacheEntry {
                handle: handle.clone(),
                last_used: tick,
            },
        );
        Ok(handle)
    }

    fn compute_stats(&self, index_id: &str, handle: &CachedTantivyHandle) -> Result<TantivyStats> {
        let searcher = handle.reader.searcher();
        let doc_count = usize::try_from(searcher.num_docs()).unwrap_or(usize::MAX);
        let segments = searcher.segment_readers().len().max(1);
        let dir_path = self.index_dir(index_id)?;
        let disk_bytes = dir_disk_bytes(&dir_path);
        Ok(TantivyStats {
            doc_count,
            segments,
            disk_bytes,
        })
    }

    fn writer_for(
        &self,
        handle: &CachedTantivyHandle,
        writer_budget_mb: usize,
        batch_len: usize,
    ) -> Result<IndexWriter> {
        let effective_mb = if batch_len <= 16 {
            15
        } else {
            writer_budget_mb
                .max(self.default_writer_budget_mb)
                .clamp(15, 512)
        };
        let max_threads_for_budget = (effective_mb / 15).max(1);
        let threads = if batch_len <= 16 {
            1
        } else {
            self.writer_threads.min(max_threads_for_budget).max(1)
        };
        let heap_bytes = effective_mb * 1024 * 1024;
        handle
            .index
            .writer_with_num_threads(threads, heap_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("create tantivy writer: {e}")))
    }

    pub fn clear_cache(&self) {
        let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        guard.clear();
    }

    pub async fn snapshot_index_to(
        &self,
        meta: &SearchIndexMeta,
        dest_index_dir: &Path,
    ) -> Result<()> {
        let this = self.clone();
        let meta = meta.clone();
        let dest = dest_index_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let _handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let src_dir = this.index_dir(&meta.id)?;
            std::fs::create_dir_all(&dest).map_err(|e| {
                FerroError::Internal(anyhow!(
                    "create tantivy snapshot dir '{}': {e}",
                    dest.display()
                ))
            })?;
            let entries = std::fs::read_dir(&src_dir).map_err(|e| {
                FerroError::Internal(anyhow!(
                    "read tantivy index dir '{}': {e}",
                    src_dir.display()
                ))
            })?;
            for entry in entries {
                let entry = entry
                    .map_err(|e| FerroError::Internal(anyhow!("iter tantivy index dir: {e}")))?;
                let fname = entry.file_name();
                let fname_str = fname.to_string_lossy();
                if fname_str.ends_with(".lock") || fname_str.ends_with(".tmp") {
                    continue;
                }
                let src_path = entry.path();
                let ft = entry.file_type().map_err(|e| {
                    FerroError::Internal(anyhow!("stat tantivy file '{}': {e}", src_path.display()))
                })?;
                if ft.is_file() {
                    std::fs::copy(&src_path, dest.join(&fname)).map_err(|e| {
                        FerroError::Internal(anyhow!(
                            "copy tantivy file '{}': {e}",
                            src_path.display()
                        ))
                    })?;
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn ensure_index(&self, meta: &SearchIndexMeta) -> Result<TantivyStats> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            this.compute_stats(&meta.id, &handle)
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn delete_index(&self, index_id: &str) -> Result<()> {
        let this = self.clone();
        let index_id = index_id.to_string();
        tokio::task::spawn_blocking(move || {
            {
                let mut guard = this.cache.lock().unwrap_or_else(|e| e.into_inner());
                guard.remove(&index_id);
            }
            let dir_path = this.index_dir(&index_id)?;
            match std::fs::remove_dir_all(&dir_path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(FerroError::Internal(anyhow!(
                    "remove tantivy dir '{}': {e}",
                    dir_path.display()
                ))),
            }
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn upsert_docs_batch(
        &self,
        meta: &SearchIndexMeta,
        docs: Vec<(String, serde_json::Value, String, i64)>,
    ) -> Result<TantivyStats> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let searcher = handle.reader.searcher();
            let current_docs = usize::try_from(searcher.num_docs()).unwrap_or(0);

            if let Some(cap) = meta.max_docs {
                let mut checked: HashSet<&str> = HashSet::new();
                let mut new_docs = 0usize;
                for (doc_id, _, _, _) in &docs {
                    if !checked.insert(doc_id.as_str()) {
                        continue;
                    }
                    let term = Term::from_field_text(handle.fields.doc_id, doc_id);
                    let q = TermQuery::new(term, IndexRecordOption::Basic);
                    let cnt = searcher
                        .search(&q, &Count)
                        .map_err(|e| FerroError::Internal(anyhow!("tantivy count error: {e}")))?;
                    if cnt == 0 {
                        new_docs += 1;
                    }
                }
                if current_docs.saturating_add(new_docs) > cap {
                    return Err(FerroError::InvalidArgument(format!(
                        "search index '{}' reached max_docs quota ({cap})",
                        meta.id
                    )));
                }
            }

            let mut writer = this.writer_for(&handle, meta.writer_budget_mb, docs.len())?;
            for (doc_id, doc, raw_json, updated_at) in docs {
                let _ = extract_doc_embedding(&doc)?;
                let term = Term::from_field_text(handle.fields.doc_id, &doc_id);
                writer.delete_term(term);
                let tdoc = build_tantivy_doc(
                    handle.fields,
                    &meta.schema,
                    &doc_id,
                    &doc,
                    &raw_json,
                    updated_at,
                );
                writer
                    .add_document(tdoc)
                    .map_err(|e| FerroError::Internal(anyhow!("tantivy add_document: {e}")))?;
            }
            writer
                .commit()
                .map_err(|e| FerroError::Internal(anyhow!("tantivy commit: {e}")))?;
            drop(writer);
            handle
                .reader
                .reload()
                .map_err(|e| FerroError::Internal(anyhow!("tantivy reload: {e}")))?;
            this.compute_stats(&meta.id, &handle)
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn delete_doc(
        &self,
        meta: &SearchIndexMeta,
        doc_id: &str,
    ) -> Result<(bool, TantivyStats)> {
        let this = self.clone();
        let meta = meta.clone();
        let doc_id = doc_id.to_string();
        tokio::task::spawn_blocking(move || {
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let searcher = handle.reader.searcher();
            let term = Term::from_field_text(handle.fields.doc_id, &doc_id);
            let q = TermQuery::new(term.clone(), IndexRecordOption::Basic);
            let exists = searcher
                .search(&q, &Count)
                .map_err(|e| FerroError::Internal(anyhow!("tantivy count error: {e}")))?
                > 0;
            if exists {
                let mut writer = this.writer_for(&handle, meta.writer_budget_mb, 1)?;
                writer.delete_term(term);
                writer
                    .commit()
                    .map_err(|e| FerroError::Internal(anyhow!("tantivy commit: {e}")))?;
                drop(writer);
                handle
                    .reader
                    .reload()
                    .map_err(|e| FerroError::Internal(anyhow!("tantivy reload: {e}")))?;
            }
            let stats = this.compute_stats(&meta.id, &handle)?;
            Ok((exists, stats))
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn commit_index(&self, meta: &SearchIndexMeta) -> Result<TantivyStats> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let mut writer = this.writer_for(&handle, meta.writer_budget_mb, 1)?;
            writer
                .commit()
                .map_err(|e| FerroError::Internal(anyhow!("tantivy commit: {e}")))?;
            drop(writer);
            handle
                .reader
                .reload()
                .map_err(|e| FerroError::Internal(anyhow!("tantivy reload: {e}")))?;
            this.compute_stats(&meta.id, &handle)
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn list_docs_page(
        &self,
        meta: &SearchIndexMeta,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let searcher = handle.reader.searcher();
            let collector = TopDocs::with_limit(limit.clamp(1, 200))
                .and_offset(offset)
                .order_by_fast_field::<i64>("_updated_at", Order::Desc);
            let hits: Vec<(Option<i64>, DocAddress)> = searcher
                .search(&AllQuery, &collector)
                .map_err(|e| FerroError::Internal(anyhow!("tantivy list_docs: {e}")))?;
            let mut out = Vec::with_capacity(hits.len());
            for (_, addr) in hits {
                let doc: TantivyDocument = searcher
                    .doc(addr)
                    .map_err(|e| FerroError::Internal(anyhow!("tantivy fetch doc: {e}")))?;
                if let Some(raw) = doc
                    .get_first(handle.fields.raw_json)
                    .and_then(|v| v.as_str())
                {
                    let parsed: serde_json::Value = serde_json::from_str(raw).map_err(|e| {
                        FerroError::Internal(anyhow!("decode tantivy doc json: {e}"))
                    })?;
                    out.push(parsed);
                }
            }
            Ok(out)
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }

    pub async fn search(
        &self,
        meta: &SearchIndexMeta,
        input: SearchQueryInput,
    ) -> Result<SearchQueryResult> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let handle = this.open_or_get_handle(&meta.id, &meta.tokenizer)?;
            let searcher = handle.reader.searcher();

            let limit = input.limit.unwrap_or(20).clamp(1, 200);
            let offset = input.offset.unwrap_or(0);
            let query_vec = input.vector.as_deref().filter(|v| !v.is_empty());
            if let Some(vec) = query_vec {
                if vec.iter().any(|x| !x.is_finite()) {
                    return Err(FerroError::InvalidArgument(
                        "query vector contains non-finite values".into(),
                    ));
                }
            }
            if let Some(a) = input.alpha {
                if !a.is_finite() {
                    return Err(FerroError::InvalidArgument("alpha must be finite".into()));
                }
            }
            let alpha = input.alpha.unwrap_or(0.5).clamp(0.0, 1.0);

            let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
            let trimmed_q = input.query.trim();
            let mut text_query: Option<Box<dyn Query>> = None;

            if !trimmed_q.is_empty() {
                let mut analyzer = build_analyzer(handle.use_stemmer, false);
                let mut stream = analyzer.token_stream(trimmed_q);
                let mut term_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
                while stream.advance() {
                    let tok = stream.token().text.clone();
                    if tok.is_empty() {
                        continue;
                    }
                    let term = Term::from_field_text(handle.fields.text, &tok);
                    let q: Box<dyn Query> = if input.fuzzy && tok.len() >= 3 && tok.is_ascii() {
                        Box::new(FuzzyTermQuery::new(term, 1, true))
                    } else {
                        Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs))
                    };
                    term_clauses.push((Occur::Must, q));
                }
                if !term_clauses.is_empty() {
                    text_query = Some(Box::new(BooleanQuery::new(term_clauses)));
                }
            }

            for (key, expected) in &input.facets {
                if expected.is_empty() {
                    continue;
                }
                let term = Term::from_field_text(handle.fields.facet, &format!("{key}={expected}"));
                clauses.push((
                    Occur::Must,
                    Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
                ));
            }

            for (field, rf) in &input.range_filters {
                if rf.gte.is_none() && rf.lte.is_none() {
                    continue;
                }
                let lower = match rf.gte {
                    Some(v) if v.is_finite() => {
                        let mut t = Term::from_field_json_path(handle.fields.nums, field, false);
                        t.append_type_and_fast_value(v);
                        Bound::Included(t)
                    }
                    _ => Bound::Unbounded,
                };
                let upper = match rf.lte {
                    Some(v) if v.is_finite() => {
                        let mut t = Term::from_field_json_path(handle.fields.nums, field, false);
                        t.append_type_and_fast_value(v);
                        Bound::Included(t)
                    }
                    _ => Bound::Unbounded,
                };
                clauses.push((Occur::Must, Box::new(RangeQuery::new(lower, upper))));
            }

            let fuse = input.ranking == Some(SearchRanking::Rrf)
                && query_vec.is_some()
                && text_query.is_some();
            let semantic_constrained = !clauses.is_empty();
            let semantic_query: Option<Box<dyn Query>> = fuse.then(|| {
                if semantic_constrained {
                    Box::new(BooleanQuery::new(
                        clauses
                            .iter()
                            .map(|(occur, query)| (*occur, query.box_clone()))
                            .collect(),
                    )) as Box<dyn Query>
                } else {
                    Box::new(AllQuery)
                }
            });
            let has_text_query = text_query.is_some();
            if let Some(query) = text_query {
                clauses.push((Occur::Must, query));
            }
            let constrained = !clauses.is_empty();
            let root_query: Box<dyn Query> = if !constrained {
                Box::new(AllQuery)
            } else {
                Box::new(BooleanQuery::new(clauses))
            };

            let (scored_addrs, total) = if let (Some(qv), Some(semantic_query)) =
                (query_vec, semantic_query)
            {
                let lexical = searcher
                    .search(
                        root_query.as_ref(),
                        &TopDocs::with_limit(RRF_LANE_LIMIT).order_by_score(),
                    )
                    .map_err(|error| {
                        FerroError::Internal(anyhow!("tantivy RRF text search: {error}"))
                    })?;
                let (semantic, _) = VectorQuery {
                    vector: qv,
                    root: semantic_query.as_ref(),
                    constrained: semantic_constrained,
                    has_text: false,
                    alpha: 1.0,
                    limit: RRF_LANE_LIMIT,
                    offset: 0,
                    raw_json: handle.fields.raw_json,
                    encoding: this.vector_quantization,
                }
                .run(&searcher, &handle.vectors, &this.vector_budget)?;
                reciprocal_rank_fusion(lexical, semantic, limit, offset)
            } else if let Some(qv) = query_vec {
                VectorQuery {
                    vector: qv,
                    root: root_query.as_ref(),
                    constrained,
                    has_text: has_text_query,
                    alpha,
                    limit,
                    offset,
                    raw_json: handle.fields.raw_json,
                    encoding: this.vector_quantization,
                }
                .run(&searcher, &handle.vectors, &this.vector_budget)?
            } else {
                match input.sort.as_deref().map(str::trim) {
                    Some("updated_desc") => {
                        let collector = TopDocs::with_limit(limit)
                            .and_offset(offset)
                            .order_by_fast_field::<i64>("_updated_at", Order::Desc);
                        let (rows, total) = searcher
                            .search(&root_query, &(collector, Count))
                            .map_err(|e| {
                                FerroError::Internal(anyhow!("tantivy sort search: {e}"))
                            })?;
                        (
                            rows.into_iter()
                                .map(|(ts, addr)| (ts.unwrap_or(0) as f64, addr))
                                .collect(),
                            total,
                        )
                    }
                    Some(spec) if spec.ends_with(":desc") || spec.ends_with(":asc") => {
                        let (field_name, order) = if let Some(f) = spec.strip_suffix(":desc") {
                            (f.trim(), Order::Desc)
                        } else {
                            (spec.strip_suffix(":asc").unwrap_or("").trim(), Order::Asc)
                        };
                        if field_name.is_empty() {
                            return Err(FerroError::InvalidArgument(format!(
                                "invalid sort specification '{spec}'"
                            )));
                        }
                        let collector = TopDocs::with_limit(limit).and_offset(offset).order_by((
                            SortByJsonF64 {
                                column_name: format!("_nums.{field_name}"),
                            },
                            order,
                        ));
                        let (rows, total) = searcher
                            .search(&root_query, &(collector, Count))
                            .map_err(|e| {
                                FerroError::Internal(anyhow!("tantivy field sort: {e}"))
                            })?;
                        (
                            rows.into_iter()
                                .map(|(val, addr)| (val.unwrap_or(0.0), addr))
                                .collect(),
                            total,
                        )
                    }
                    _ => {
                        let collector = TopDocs::with_limit(limit)
                            .and_offset(offset)
                            .order_by_score();
                        let (rows, total) = searcher
                            .search(&root_query, &(collector, Count))
                            .map_err(|e| {
                                FerroError::Internal(anyhow!("tantivy bm25 search: {e}"))
                            })?;
                        (
                            rows.into_iter()
                                .map(|(sc, addr)| (((f64::from(sc)) * 100.0).round() / 100.0, addr))
                                .collect(),
                            total,
                        )
                    }
                }
            };

            let mut hits = Vec::with_capacity(scored_addrs.len());
            for (score, addr) in scored_addrs {
                let tdoc: TantivyDocument = searcher
                    .doc(addr)
                    .map_err(|e| FerroError::Internal(anyhow!("tantivy fetch doc: {e}")))?;
                let Some(raw) = tdoc
                    .get_first(handle.fields.raw_json)
                    .and_then(|v| v.as_str())
                else {
                    continue;
                };
                let doc: serde_json::Value = serde_json::from_str(raw)
                    .map_err(|e| FerroError::Internal(anyhow!("decode tantivy doc json: {e}")))?;
                hits.push(SearchHit { doc, score });
            }

            let facets = search_hit_facets(&hits, &meta.schema);
            Ok(SearchQueryResult {
                hits,
                total,
                took_ms: ((started.elapsed().as_secs_f64() * 1000.0) * 10.0).round() / 10.0,
                facets,
                tokenizer: meta.tokenizer,
            })
        })
        .await
        .map_err(|e| FerroError::Internal(anyhow!("tantivy task join error: {e}")))?
    }
}

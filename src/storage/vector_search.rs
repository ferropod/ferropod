use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::anyhow;
use hnsw_rs::prelude::{Distance, FilterT, Hnsw};
use tantivy::collector::{Count, TopDocs};
use tantivy::index::SegmentId;
use tantivy::query::{EnableScoring, Query, Scorer, Weight};
use tantivy::schema::{Field, Value};
use tantivy::{DocAddress, DocId, Score, Searcher, SegmentReader, TantivyDocument, TERMINATED};

use crate::config::SearchVectorQuantization as Encoding;
use crate::core::model::{FerroError, Result};
use crate::storage::search_store::{
    cosine_similarity_bytes, extract_doc_embedding, MAX_EMBEDDING_DIMENSIONS,
};
use crate::storage::vector_file::{abandoned_temporary_file, VectorFile, VectorPoint};

const CANDIDATES: usize = 256;
const GRAPH_SEARCH_WIDTH: usize = 2 * CANDIDATES;
// Building and traversing a graph adds little value when the segment is close to the beam size.
const MIN_GRAPH_POINTS: usize = 2 * GRAPH_SEARCH_WIDTH;
const MAX_VECTOR_RESULT_WINDOW: usize = 2_000;
const MIN_FILTER_DENSITY_DIVISOR: usize = 32;

// Reserve space for both the graph and its construction workspace. Embeddings are mapped.
const GRAPH_BYTES_PER_POINT: usize = 2_048;
const GRAPH_CONNECTIONS: usize = 16;
const GRAPH_MAX_LAYERS: usize = 16;

struct VectorDistance;

impl Distance<VectorPoint> for VectorDistance {
    fn eval(&self, left: &[VectorPoint], right: &[VectorPoint]) -> f32 {
        // Each HNSW point holds one handle to its immutable mapped vector.
        left[0].distance(&right[0])
    }
}

/// Eligibility in the same segment-local ID space as the graph and mapped vectors.
struct SegmentFilter<'a> {
    segment: &'a SegmentReader,
    bits: Option<Vec<u64>>,
    count: usize,
}

impl<'a> SegmentFilter<'a> {
    fn new(segment: &'a SegmentReader, predicate: Option<&dyn Weight>) -> tantivy::Result<Self> {
        let Some(predicate) = predicate else {
            return Ok(Self {
                segment,
                bits: None,
                count: segment.num_docs() as usize,
            });
        };
        let mut bits = vec![0u64; (segment.max_doc() as usize).div_ceil(64)];
        let mut count = 0;
        predicate.for_each_no_score(segment, &mut |docs| {
            for &doc in docs {
                if !segment.is_deleted(doc) {
                    bits[doc as usize / 64] |= 1 << (doc % 64);
                    count += 1;
                }
            }
        })?;
        let bits = (count < segment.num_docs() as usize).then_some(bits);
        Ok(Self {
            segment,
            bits,
            count,
        })
    }

    fn accepts(&self, doc: DocId) -> bool {
        match &self.bits {
            Some(bits) => bits[doc as usize / 64] & (1 << (doc % 64)) != 0,
            None => !self.segment.is_deleted(doc),
        }
    }

    fn is_restricted(&self) -> bool {
        self.bits.is_some() || self.segment.has_deletes()
    }

    fn prefer_exact(&self) -> bool {
        self.is_restricted()
            && (self.count <= GRAPH_SEARCH_WIDTH
                || self.count <= self.segment.max_doc() as usize / MIN_FILTER_DENSITY_DIVISOR)
    }
}

impl FilterT for SegmentFilter<'_> {
    fn hnsw_filter(&self, id: &usize) -> bool {
        self.accepts(*id as DocId)
    }
}

type VectorGraph = Hnsw<'static, VectorPoint, VectorDistance>;

pub(super) struct VectorBudget {
    available: AtomicUsize,
    build_threads: usize,
    pool: OnceLock<std::result::Result<rayon::ThreadPool, rayon::ThreadPoolBuildError>>,
}

impl VectorBudget {
    pub(super) fn new(bytes: usize, build_threads: usize) -> Self {
        Self {
            available: AtomicUsize::new(bytes),
            build_threads,
            pool: OnceLock::new(),
        }
    }

    fn pool(&self) -> Result<&rayon::ThreadPool> {
        self.pool
            .get_or_init(|| {
                rayon::ThreadPoolBuilder::new()
                    .num_threads(self.build_threads)
                    .thread_name(|index| format!("ferropod-hnsw-{index}"))
                    .build()
            })
            .as_ref()
            .map_err(|error| FerroError::Internal(anyhow!("start HNSW build pool: {error}")))
    }
}

struct Reservation {
    budget: Arc<VectorBudget>,
    bytes: usize,
}

impl Reservation {
    fn reserve(&mut self, bytes: usize) -> bool {
        if self
            .budget
            .available
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |available| {
                available.checked_sub(bytes)
            })
            .is_err()
        {
            return false;
        }
        self.bytes += bytes;
        true
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget
            .available
            .fetch_add(self.bytes, Ordering::Relaxed);
    }
}

struct SegmentVectors {
    file: VectorFile,
    graphs: BTreeMap<usize, VectorGraph>,
    _reservation: Reservation,
}

impl SegmentVectors {
    fn new(file: VectorFile, budget: &Arc<VectorBudget>) -> Self {
        let mut counts = BTreeMap::<usize, usize>::new();
        for record in file.records() {
            *counts.entry(record.dimensions).or_default() += 1;
        }
        let mut reservation = Reservation {
            budget: budget.clone(),
            bytes: 0,
        };
        let mut groups = BTreeMap::new();
        if counts.values().any(|&count| count >= MIN_GRAPH_POINTS) {
            if let Ok(pool) = budget.pool() {
                for (dimensions, count) in counts {
                    if count >= MIN_GRAPH_POINTS
                        && reservation.reserve(count.saturating_mul(GRAPH_BYTES_PER_POINT))
                    {
                        groups.insert(
                            dimensions,
                            (Vec::with_capacity(count), Vec::with_capacity(count)),
                        );
                    }
                }
                if !groups.is_empty() {
                    for record in file.records() {
                        if let Some((points, docs)) = groups.get_mut(&record.dimensions) {
                            docs.push(record.doc_id);
                            points.push(file.point(record));
                        }
                    }
                    let graphs = groups
                        .into_iter()
                        .map(|(dimensions, (points, docs))| {
                            let mut graph = Hnsw::new(
                                GRAPH_CONNECTIONS,
                                points.len(),
                                GRAPH_MAX_LAYERS,
                                CANDIDATES,
                                VectorDistance,
                            );
                            graph.set_keeping_pruned(true);
                            let mut entries = points
                                .iter()
                                .zip(docs)
                                .map(|(point, doc)| (std::slice::from_ref(point), doc as usize));
                            if let Some(first) = entries.next() {
                                graph.insert(first);
                            }
                            let entries = entries.collect();
                            pool.install(|| graph.parallel_insert_slice(&entries));
                            graph.set_searching_mode(true);
                            (dimensions, graph)
                        })
                        .collect();
                    return Self {
                        file,
                        graphs,
                        _reservation: reservation,
                    };
                }
            }
        }
        Self {
            file,
            graphs: BTreeMap::new(),
            _reservation: reservation,
        }
    }

    fn candidates(&self, query: &VectorPoint, allowed: &SegmentFilter<'_>) -> Vec<(DocId, f32)> {
        if let Some(graph) = self.graphs.get(&query.dimensions) {
            let filter = allowed.is_restricted().then_some(allowed as &dyn FilterT);
            let hits = graph.search_filter(
                std::slice::from_ref(query),
                GRAPH_SEARCH_WIDTH,
                GRAPH_SEARCH_WIDTH,
                filter,
            );
            if hits.len() >= GRAPH_SEARCH_WIDTH.min(allowed.count) {
                return hits
                    .into_iter()
                    .map(|item| (item.d_id as DocId, 1.0 - item.distance))
                    .collect();
            }
            // Quantized ties and disconnected neighborhoods can underfill the graph.
            // Recompute the candidate heap across the eligible mapped vectors.
        }
        // Streaming over the mapping bounds heap use even when a graph cannot fit the budget.
        // Shift cosine to the positive range so f32 bit ordering is numeric.
        let mut best = BinaryHeap::new();
        for record in self.file.records().filter(|record| {
            record.dimensions == query.dimensions && allowed.accepts(record.doc_id)
        }) {
            let score = self.file.similarity(query, &record) + 1.0;
            let candidate = (score.to_bits(), Reverse(record.doc_id));
            if best.len() < GRAPH_SEARCH_WIDTH {
                best.push(Reverse(candidate));
            } else if let Some(mut worst) = best.peek_mut() {
                if candidate > worst.0 {
                    *worst = Reverse(candidate);
                }
            }
        }
        best.into_iter()
            .map(|Reverse((score, Reverse(doc_id)))| (doc_id, f32::from_bits(score) - 1.0))
            .collect()
    }
}

pub(super) struct VectorCache {
    directory: PathBuf,
    encoding: Encoding,
    generation: Option<u64>,
    segments: HashMap<SegmentId, Option<Arc<SegmentVectors>>>,
}

impl VectorCache {
    pub(super) fn new(directory: PathBuf, encoding: Encoding) -> Self {
        Self {
            directory,
            encoding,
            generation: None,
            segments: HashMap::new(),
        }
    }

    fn get_segment(
        &mut self,
        budget: &Arc<VectorBudget>,
        searcher: &Searcher,
        segment_ord: u32,
        raw_json: Field,
    ) -> Option<Arc<SegmentVectors>> {
        let generation = searcher.generation().generation_id();
        if self.generation.is_some_and(|current| generation < current) {
            // An in-flight query can still read its own Tantivy snapshot.
            return None;
        }
        if self.generation != Some(generation) {
            self.prune(searcher);
            self.generation = Some(generation);
        }
        let segment = searcher.segment_reader(segment_ord);
        let id = segment.segment_id();
        if let Some(vectors) = self.segments.get(&id) {
            return vectors.clone();
        }
        let uuid = id.uuid_string();
        let path = self.directory.join(format!("{uuid}.fv"));
        let vectors = match VectorFile::open_or_build(
            &path,
            self.encoding,
            &uuid,
            segment.max_doc(),
            |writer| {
                let store = segment.get_store_reader(1)?;
                // Deleted nodes remain traversal links until the original segment is merged.
                for (doc_id, doc) in (0..segment.max_doc()).zip(store.iter::<TantivyDocument>(None))
                {
                    if let Some(embedding) = stored_embedding(&doc?, raw_json)? {
                        writer.push(doc_id, &embedding)?;
                    }
                }
                Ok(())
            },
        ) {
            Ok(file) => Some(Arc::new(SegmentVectors::new(file, budget))),
            Err(error) => {
                tracing::warn!(%error, segment = %id, "unable to cache mapped vectors; scoring from Tantivy");
                None
            }
        };
        self.segments.insert(id, vectors.clone());
        vectors
    }

    fn prune(&mut self, searcher: &Searcher) {
        let live: HashSet<_> = searcher
            .segment_readers()
            .iter()
            .map(SegmentReader::segment_id)
            .collect();
        self.segments
            .retain(|id, vectors| live.contains(id) && vectors.is_some());
        if let Ok(entries) = std::fs::read_dir(&self.directory) {
            let live_files: HashSet<_> = live
                .iter()
                .map(|id| format!("{}.fv", id.uuid_string()))
                .collect();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if (name.ends_with(".fv") && !live_files.contains(name))
                    || abandoned_temporary_file(name)
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
}

fn read_embedding(
    searcher: &Searcher,
    raw_json: Field,
    address: DocAddress,
) -> Result<Option<Vec<u8>>> {
    let doc: TantivyDocument = searcher
        .doc(address)
        .map_err(|error| FerroError::Internal(anyhow!("read vector document: {error}")))?;
    stored_embedding(&doc, raw_json)
}

fn stored_embedding(doc: &TantivyDocument, raw_json: Field) -> Result<Option<Vec<u8>>> {
    let Some(raw) = doc.get_first(raw_json).and_then(|value| value.as_str()) else {
        return Ok(None);
    };
    let doc = serde_json::from_str(raw)
        .map_err(|error| FerroError::Internal(anyhow!("decode vector document: {error}")))?;
    // Older indexes may contain missing or unusable embeddings.
    Ok(extract_doc_embedding(&doc)
        .ok()
        .flatten()
        .map(|(bytes, _)| bytes))
}

type Ranked = (u16, Reverse<DocAddress>);
type VectorHits = (Vec<(f64, DocAddress)>, usize);
type SegmentCandidate = (DocId, Score, f64);

struct VectorRanking {
    top: BinaryHeap<Reverse<Ranked>>,
    wanted: usize,
    text_weight: f64,
    vector_weight: f64,
}

impl VectorRanking {
    fn score(&self, bm25: Score, similarity: f64) -> f64 {
        let bm25 = f64::from(bm25);
        self.text_weight * (bm25 / (bm25 + 3.0)) + self.vector_weight * similarity.max(0.0)
    }

    fn push(&mut self, address: DocAddress, bm25: Score, similarity: f64) {
        let score = self.score(bm25, similarity);
        let rank = ((score * 1000.0).round() as u16, Reverse(address));
        if self.top.len() < self.wanted {
            self.top.push(Reverse(rank));
        } else if let Some(mut worst) = self.top.peek_mut() {
            if rank > worst.0 {
                *worst = Reverse(rank);
            }
        }
    }

    fn finish(self, offset: usize) -> Vec<(f64, DocAddress)> {
        self.top
            .into_sorted_vec()
            .into_iter()
            .skip(offset)
            .map(|Reverse((score, Reverse(address)))| (f64::from(score) / 1000.0, address))
            .collect()
    }
}

pub(super) struct VectorQuery<'a> {
    pub(super) vector: &'a [f32],
    pub(super) root: &'a dyn Query,
    pub(super) constrained: bool,
    pub(super) has_text: bool,
    pub(super) alpha: f64,
    pub(super) offset: usize,
    pub(super) limit: usize,
    pub(super) raw_json: Field,
    pub(super) encoding: Encoding,
}

impl VectorQuery<'_> {
    pub(super) fn run(
        &self,
        searcher: &Searcher,
        cache: &Mutex<VectorCache>,
        budget: &Arc<VectorBudget>,
    ) -> Result<VectorHits> {
        let tantivy_error = |error| FerroError::Internal(anyhow!("tantivy vector search: {error}"));
        let total = if self.constrained {
            searcher.search(self.root, &Count).map_err(tantivy_error)?
        } else {
            searcher.num_docs() as usize
        };
        let result_window = total.min(MAX_VECTOR_RESULT_WINDOW);
        if self.offset >= result_window {
            return Ok((Vec::new(), total));
        }

        // Keep the existing vector pagination window and bound the heap even for large indexes.
        let wanted = (self.offset + self.limit).min(result_window);
        let mut ranking = VectorRanking {
            top: BinaryHeap::new(),
            wanted,
            text_weight: if self.has_text { 1.0 - self.alpha } else { 0.0 },
            vector_weight: if self.has_text { self.alpha } else { 1.0 },
        };
        let query = (ranking.vector_weight > 0.0 && self.vector.len() <= MAX_EMBEDDING_DIMENSIONS)
            .then(|| VectorPoint::query(self.vector, self.encoding))
            .flatten();
        let Some(query) = query else {
            if self.constrained {
                let collector = TopDocs::with_limit(wanted).order_by_score();
                for (bm25, address) in searcher
                    .search(self.root, &collector)
                    .map_err(tantivy_error)?
                {
                    ranking.push(address, bm25, 0.0);
                }
            } else {
                fill_zero_scores(searcher, &mut ranking);
            }
            return Ok((ranking.finish(self.offset), total));
        };

        // A constant candidate width keeps ordinary pages on the same approximate ranking.
        // Deep pages and small result sets can use all of the matching Tantivy documents.
        let approximate = total > CANDIDATES && wanted <= CANDIDATES;
        let lexical = if approximate && self.constrained {
            let collector = TopDocs::with_limit(CANDIDATES).order_by_score();
            searcher
                .search(self.root, &collector)
                .map_err(tantivy_error)?
        } else {
            Vec::new()
        };
        let mut coarse = BinaryHeap::new();
        let mut exact_segments = HashSet::new();
        let scoring = if self.has_text {
            EnableScoring::enabled_from_searcher(searcher)
        } else {
            EnableScoring::disabled_from_searcher(searcher)
        };
        let weight = self.root.weight(scoring).map_err(tantivy_error)?;
        let filter_weight = if approximate && self.constrained {
            Some(
                self.root
                    .weight(EnableScoring::disabled_from_searcher(searcher))
                    .map_err(tantivy_error)?,
            )
        } else {
            None
        };
        for (ord, segment) in searcher.segment_readers().iter().enumerate() {
            let ord = ord as u32;
            let mut scorer = weight.scorer(segment, 1.0).map_err(tantivy_error)?;
            if scorer.doc() == TERMINATED {
                continue;
            }
            if approximate {
                let allowed =
                    SegmentFilter::new(segment, filter_weight.as_deref()).map_err(tantivy_error)?;
                if allowed.count == 0 {
                    continue;
                }
                if !allowed.prefer_exact() {
                    let vectors = cache
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .get_segment(budget, searcher, ord, self.raw_json);
                    if let Some(vectors) = vectors {
                        for (doc_id, bm25, similarity) in
                            self.rank_candidates(&vectors, &query, &allowed, &mut *scorer)
                        {
                            let score = ranking.score(bm25, similarity) as f32;
                            let candidate = (
                                score.to_bits(),
                                Reverse(DocAddress::new(ord, doc_id)),
                                bm25.to_bits(),
                            );
                            if coarse.len() < GRAPH_SEARCH_WIDTH {
                                coarse.push(Reverse(candidate));
                            } else if let Some(mut worst) = coarse.peek_mut() {
                                if candidate > worst.0 {
                                    *worst = Reverse(candidate);
                                }
                            }
                        }
                        continue;
                    }
                }
                exact_segments.insert(ord);
            }

            while scorer.doc() != TERMINATED {
                let doc_id = scorer.doc();
                if !segment.is_deleted(doc_id) {
                    let address = DocAddress::new(ord, doc_id);
                    let similarity = read_embedding(searcher, self.raw_json, address)?
                        .map_or(0.0, |bytes| cosine_similarity_bytes(self.vector, &bytes));
                    let bm25 = if self.has_text { scorer.score() } else { 0.0 };
                    ranking.push(address, bm25, similarity);
                }
                scorer.advance();
            }
        }

        let mut rerank = BTreeMap::new();
        for Reverse((_, Reverse(address), bm25)) in coarse {
            rerank.insert(address, f32::from_bits(bm25));
        }
        for (bm25, address) in lexical {
            if !exact_segments.contains(&address.segment_ord) {
                rerank.insert(address, bm25);
            }
        }
        for (address, bm25) in rerank {
            let similarity = read_embedding(searcher, self.raw_json, address)?
                .map_or(0.0, |bytes| cosine_similarity_bytes(self.vector, &bytes));
            ranking.push(address, bm25, similarity);
        }

        if approximate && !self.constrained {
            fill_zero_scores(searcher, &mut ranking);
        }
        Ok((ranking.finish(self.offset), total))
    }

    fn rank_candidates(
        &self,
        vectors: &SegmentVectors,
        query: &VectorPoint,
        allowed: &SegmentFilter<'_>,
        scorer: &mut dyn Scorer,
    ) -> Vec<SegmentCandidate> {
        let mut candidates = vectors.candidates(query, allowed);
        candidates.sort_unstable_by_key(|&(doc_id, _)| doc_id);
        let mut matched = Vec::with_capacity(candidates.len());
        for (doc_id, similarity) in candidates {
            if allowed.accepts(doc_id)
                && (!self.has_text || (scorer.doc() <= doc_id && scorer.seek(doc_id) == doc_id))
            {
                let bm25 = if self.has_text { scorer.score() } else { 0.0 };
                matched.push((doc_id, bm25, f64::from(similarity)));
            }
        }
        matched
    }
}

fn fill_zero_scores(searcher: &Searcher, ranking: &mut VectorRanking) {
    if ranking.top.len() == ranking.wanted && ranking.top.peek().is_some_and(|rank| rank.0 .0 > 0) {
        return;
    }
    let existing: HashSet<_> = ranking
        .top
        .iter()
        .map(|&Reverse((_, Reverse(address)))| address)
        .collect();
    let addresses = searcher
        .segment_readers()
        .iter()
        .enumerate()
        .flat_map(|(ord, segment)| {
            segment
                .doc_ids_alive()
                .map(move |doc_id| DocAddress::new(ord as u32, doc_id))
        });
    for address in addresses.take(ranking.wanted) {
        if !existing.contains(&address) {
            ranking.push(address, 0.0, 0.0);
        }
    }
}

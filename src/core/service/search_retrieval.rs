use std::collections::HashSet;
use std::time::Instant;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::core::model::{
    search_hit_facets, Caller, FerroError, Result, SearchIndexMeta, SearchModelBinding,
    SearchQueryInput, SearchQueryResult, SearchRanking, SearchRetrievalConfig,
};
use crate::storage::search_store::{extract_doc_embedding, MAX_EMBEDDING_DIMENSIONS};

use super::PlatformService;

const MAX_SOURCE_BYTES: usize = 8 * 1024;
const EMBEDDING_BATCH_SIZE: usize = 16;

fn source_text(doc: &Value, fields: &[String]) -> String {
    let mut text = String::new();
    for field in fields {
        let Some(value) = doc.get(field) else {
            continue;
        };
        let values = value
            .as_array()
            .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
        for value in values
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !text.is_empty() && text.len() < MAX_SOURCE_BYTES {
                text.push('\n');
            }
            let remaining = MAX_SOURCE_BYTES - text.len();
            text.push_str(&value[..value.floor_char_boundary(remaining.min(value.len()))]);
            if value.len() >= remaining {
                return text.trim_end().to_owned();
            }
        }
    }
    text
}

fn ordered_gateway_results<T>(
    results: impl IntoIterator<Item = (usize, T)>,
    count: usize,
    operation: &str,
) -> Result<Vec<T>> {
    let invalid = || {
        FerroError::Internal(anyhow::anyhow!(
            "AI Gateway returned invalid {operation} indexes"
        ))
    };
    let mut ordered: Vec<Option<T>> = std::iter::repeat_with(|| None).take(count).collect();
    for (index, value) in results {
        let slot = ordered.get_mut(index).ok_or_else(&invalid)?;
        if slot.replace(value).is_some() {
            return Err(invalid());
        }
    }
    ordered
        .into_iter()
        .collect::<Option<Vec<T>>>()
        .ok_or_else(invalid)
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingItem>,
}

#[derive(Deserialize)]
struct EmbeddingItem {
    index: usize,
    embedding: Vec<f32>,
}

#[derive(Deserialize)]
struct RerankResponse {
    results: Vec<RerankItem>,
}

#[derive(Deserialize)]
struct RerankItem {
    index: usize,
    relevance_score: f64,
}

impl PlatformService {
    pub(super) async fn validate_search_retrieval(
        &self,
        caller: &Caller,
        config: &mut SearchRetrievalConfig,
    ) -> Result<()> {
        if !config.is_empty() && !caller.scope.allows_ai_invoke() {
            return Err(FerroError::Forbidden(
                "AI invoke scope required to configure search retrieval".into(),
            ));
        }
        let reranker = config.reranker.as_mut();
        if reranker
            .as_ref()
            .is_some_and(|reranker| !(1..=200).contains(&reranker.top_n))
        {
            return Err(FerroError::InvalidArgument(
                "retrieval.reranker.top_n must be between 1 and 200".into(),
            ));
        }
        for binding in config
            .embedding
            .iter_mut()
            .chain(reranker.map(|reranker| &mut reranker.binding))
        {
            binding.provider = binding.provider.trim().to_owned();
            binding.model = binding.model.trim().to_owned();
            if binding.provider.is_empty()
                || binding.model.is_empty()
                || binding.provider.len() > 256
                || binding.model.len() > 256
                || !(1..=32).contains(&binding.fields.len())
            {
                return Err(FerroError::InvalidArgument(
                    "search retrieval requires a provider, model, and 1–32 source fields".into(),
                ));
            }
            let mut fields = HashSet::new();
            for field in &mut binding.fields {
                *field = field.trim().to_owned();
                if field.is_empty() || field.len() > 256 || !fields.insert(field.as_str()) {
                    return Err(FerroError::InvalidArgument(
                        "search retrieval source fields must be nonempty and unique".into(),
                    ));
                }
            }
            self.resolve_provider_record(Some(&binding.provider))
                .await?;
        }
        Ok(())
    }

    async fn search_gateway_request(
        &self,
        caller: &Caller,
        binding: &SearchModelBinding,
        endpoint: &str,
        body: Value,
    ) -> Result<Value> {
        let response = self
            .ai_proxy(caller, Some(&binding.provider), endpoint, body)
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(FerroError::Internal(anyhow::anyhow!(
                "AI Gateway {endpoint} request returned HTTP {}",
                response.status
            )));
        }
        Ok(response.body)
    }

    async fn search_embeddings(
        &self,
        caller: &Caller,
        binding: &SearchModelBinding,
        input: &[String],
    ) -> Result<Vec<Vec<f32>>> {
        let body = self
            .search_gateway_request(
                caller,
                binding,
                "embeddings",
                json!({
                    "model": binding.model, "input": input
                }),
            )
            .await?;
        let parsed: EmbeddingResponse = serde_json::from_value(body).map_err(|_| {
            FerroError::Internal(anyhow::anyhow!(
                "AI Gateway returned an invalid embeddings response"
            ))
        })?;
        let ordered = ordered_gateway_results(
            parsed
                .data
                .into_iter()
                .map(|item| (item.index, item.embedding)),
            input.len(),
            "embedding",
        )?;
        let dimensions = ordered.first().map_or(0, Vec::len);
        if !(1..=MAX_EMBEDDING_DIMENSIONS).contains(&dimensions)
            || ordered.iter().any(|vector| {
                vector.len() != dimensions
                    || vector.iter().any(|value| !value.is_finite())
                    || vector.iter().all(|value| *value == 0.0)
            })
        {
            return Err(FerroError::Internal(anyhow::anyhow!(
                "AI Gateway returned invalid embedding vectors"
            )));
        }
        Ok(ordered)
    }

    pub(super) async fn populate_search_embeddings(
        &self,
        caller: &Caller,
        meta: &SearchIndexMeta,
        docs: &mut [Value],
    ) -> Result<()> {
        let Some(binding) = &meta.retrieval.embedding else {
            return Ok(());
        };
        // Validate the batch before spending provider calls. Writes happen after every batch succeeds.
        for doc in docs.iter() {
            if !doc.is_object() {
                return Err(FerroError::InvalidArgument(
                    "document must be a JSON object".into(),
                ));
            }
            let _ = extract_doc_embedding(doc)?;
        }
        let mut dimensions = None;
        for chunk in docs.chunks_mut(EMBEDDING_BATCH_SIZE) {
            let (positions, texts): (Vec<_>, Vec<_>) = chunk
                .iter()
                .enumerate()
                .filter(|(_, doc)| doc.get("embedding").is_none_or(Value::is_null))
                .filter_map(|(index, doc)| {
                    let text = source_text(doc, &binding.fields);
                    (!text.is_empty()).then_some((index, text))
                })
                .unzip();
            if texts.is_empty() {
                continue;
            }
            let vectors = self.search_embeddings(caller, binding, &texts).await?;
            for (position, vector) in positions.into_iter().zip(vectors) {
                if *dimensions.get_or_insert(vector.len()) != vector.len() {
                    return Err(FerroError::Internal(anyhow::anyhow!(
                        "embedding dimension changed within the search batch"
                    )));
                }
                chunk[position]["embedding"] = json!(vector);
            }
        }
        Ok(())
    }

    pub(super) async fn run_search_retrieval(
        &self,
        caller: &Caller,
        meta: &SearchIndexMeta,
        mut input: SearchQueryInput,
    ) -> Result<SearchQueryResult> {
        let started = Instant::now();
        if input.alpha.is_some_and(|alpha| !alpha.is_finite()) {
            return Err(FerroError::InvalidArgument("alpha must be finite".into()));
        }
        let has_text = !input.query.trim().is_empty();
        let allows_implicit_retrieval =
            has_text && input.sort.is_none() && input.alpha != Some(0.0);
        let rerank = input.ranking == Some(SearchRanking::Rerank)
            || (input.ranking.is_none()
                && allows_implicit_retrieval
                && meta.retrieval.reranker.is_some());
        if rerank && (!has_text || input.sort.is_some() || meta.retrieval.reranker.is_none()) {
            return Err(FerroError::InvalidArgument(
                "reranking requires a configured reranker, a text query, and no explicit sort"
                    .into(),
            ));
        }
        let mut auto_embedded = false;
        if let Some(binding) = &meta.retrieval.embedding {
            if allows_implicit_retrieval
                && input.auto_embed.unwrap_or(true)
                && input.vector.is_none()
            {
                let query = input.query.trim();
                let text = query[..query.floor_char_boundary(query.len().min(MAX_SOURCE_BYTES))]
                    .to_owned();
                let mut vectors = self.search_embeddings(caller, binding, &[text]).await?;
                input.vector = vectors.pop();
                auto_embedded = true;
            }
        }
        if !rerank {
            if auto_embedded && input.ranking.is_none() && input.alpha.is_none() {
                input.ranking = Some(SearchRanking::Rrf);
            }
            let mut result = self.search.search(&meta.id, input).await?;
            if auto_embedded {
                result.took_ms = started.elapsed().as_secs_f64() * 1000.0;
            }
            return Ok(result);
        }

        let reranker = meta
            .retrieval
            .reranker
            .as_ref()
            .expect("reranker checked above");
        let offset = input.offset.unwrap_or(0);
        let limit = input.limit.unwrap_or(20).clamp(1, 200);
        let query = input.query.trim().to_owned();
        input.offset = None;
        input.limit = Some(reranker.top_n);
        input.ranking = Some(SearchRanking::Rrf);
        let mut result = self.search.search(&meta.id, input).await?;
        let count = result.hits.len();
        if offset < count {
            let (positions, documents): (Vec<_>, Vec<_>) = result
                .hits
                .iter()
                .enumerate()
                .filter_map(|(index, hit)| {
                    let text = source_text(&hit.doc, &reranker.binding.fields);
                    (!text.is_empty()).then_some((index, text))
                })
                .unzip();
            for hit in &mut result.hits {
                hit.score = 0.0;
            }
            if !documents.is_empty() {
                let query = &query[..query.floor_char_boundary(query.len().min(MAX_SOURCE_BYTES))];
                let body = self.search_gateway_request(caller, &reranker.binding, "rerank", json!({
                    "model": reranker.binding.model, "query": query, "documents": documents, "top_n": documents.len()
                })).await?;
                let parsed: RerankResponse = serde_json::from_value(body).map_err(|_| {
                    FerroError::Internal(anyhow::anyhow!(
                        "AI Gateway returned an invalid rerank response"
                    ))
                })?;
                let scores = ordered_gateway_results(
                    parsed
                        .results
                        .into_iter()
                        .map(|item| (item.index, item.relevance_score)),
                    positions.len(),
                    "rerank",
                )?;
                for (position, score) in positions.into_iter().zip(scores) {
                    if !(0.0..=1.0).contains(&score) {
                        return Err(FerroError::Internal(anyhow::anyhow!(
                            "AI Gateway returned an invalid rerank score"
                        )));
                    }
                    result.hits[position].score = score;
                }
                result
                    .hits
                    .sort_by(|left, right| right.score.total_cmp(&left.score));
            }
        }
        result.hits = result.hits.into_iter().skip(offset).take(limit).collect();
        result.total = count;
        result.facets = search_hit_facets(&result.hits, &meta.schema);
        result.took_ms = started.elapsed().as_secs_f64() * 1000.0;
        Ok(result)
    }
}

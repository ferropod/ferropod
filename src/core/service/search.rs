use chrono::Utc;

use crate::core::model::{
    Caller, FerroError, ResourceKind, Result, ScopeAction, SearchFieldSchema, SearchIndexMeta,
    SearchIndexOpts, SearchQueryInput, SearchQueryResult,
};
use crate::storage::search_store::{normalize_search_engine, TursoSearchStore};

use super::PlatformService;

impl PlatformService {
    pub(super) async fn resolve_search_index_for_caller(
        &self,
        caller: &Caller,
        id_or_name: &str,
    ) -> Result<SearchIndexMeta> {
        if let Some(exact) = self.search.get_index(id_or_name).await? {
            if exact.id == id_or_name {
                return Ok(exact);
            }
        }
        let matches: Vec<SearchIndexMeta> = self
            .search
            .list_indexes()
            .await?
            .into_iter()
            .filter(|idx| idx.name == id_or_name)
            .collect();
        if matches.is_empty() {
            return Err(FerroError::NotFound(format!("search index '{id_or_name}'")));
        }
        if matches.len() == 1 {
            return Ok(matches.into_iter().next().unwrap());
        }
        if let Some(pid) = caller.project_id() {
            if let Some(owned) = matches
                .iter()
                .find(|idx| idx.project_id.as_deref() == Some(pid))
            {
                return Ok(owned.clone());
            }
            return Ok(matches.into_iter().next().unwrap());
        }
        let accessible: Vec<SearchIndexMeta> = matches
            .iter()
            .filter(|idx| {
                caller.scope.allows_resource_list(
                    ResourceKind::Search,
                    idx.project_id.as_deref(),
                    Some(&idx.id),
                    Some(&idx.name),
                )
            })
            .cloned()
            .collect();
        if accessible.len() == 1 {
            return Ok(accessible.into_iter().next().unwrap());
        }
        if caller.is_admin() || caller.scope.allows_host_read() || accessible.len() > 1 {
            Err(FerroError::Conflict(format!(
                "ambiguous search index name '{id_or_name}' across multiple apps; specify index ID"
            )))
        } else {
            Ok(matches.into_iter().next().unwrap())
        }
    }

    fn enforce_search_rate_limit(&self, meta: &SearchIndexMeta, actor: &str) -> Result<()> {
        self.enforce_service_rate_limit(
            &format!("search:{}:{}", meta.id, actor),
            meta.rate_limit_rpm,
            super::DEFAULT_SERVICE_RATE_LIMIT_RPM,
            &format!("search index '{}'", meta.name),
        )
    }

    pub async fn list_search_indexes(&self, caller: &Caller) -> Result<Vec<SearchIndexMeta>> {
        let all = self.search.list_indexes().await?;
        Ok(all
            .into_iter()
            .filter(|idx| {
                caller.scope.allows_resource_list(
                    ResourceKind::Search,
                    idx.project_id.as_deref(),
                    Some(&idx.id),
                    Some(&idx.name),
                )
            })
            .collect())
    }

    pub async fn create_search_index(
        &self,
        caller: &Caller,
        name: &str,
        project_id: Option<&str>,
        tokenizer: Option<&str>,
        schema: Option<Vec<SearchFieldSchema>>,
    ) -> Result<SearchIndexMeta> {
        self.create_search_index_with_opts(
            caller,
            name,
            SearchIndexOpts {
                project_id: project_id.map(str::to_owned),
                tokenizer: tokenizer.map(str::to_owned),
                schema,
                ..Default::default()
            },
        )
        .await
    }

    pub async fn create_search_index_with_opts(
        &self,
        caller: &Caller,
        name: &str,
        mut opts: SearchIndexOpts,
    ) -> Result<SearchIndexMeta> {
        opts.group = super::normalize_resource_group(opts.group.as_deref())?.map(str::to_owned);
        let name = name.trim();
        if name.is_empty() {
            return Err(FerroError::InvalidArgument(
                "search index name cannot be empty".into(),
            ));
        }
        let resolved_pid = self
            .resolve_resource_owner_for(
                caller,
                opts.project_id.as_deref(),
                ResourceKind::Search,
                "search indexes",
            )
            .await?;
        opts.project_id = resolved_pid.clone();
        match opts.writer_budget_mb {
            Some(wb) if wb > 0 => {
                let clamped = wb.clamp(1, 512);
                if !caller.is_admin() && clamped > self.config.search_default_writer_budget_mb {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise writer_budget_mb above platform limit"
                            .into(),
                    ));
                }
                opts.writer_budget_mb = Some(clamped);
            }
            _ => {
                opts.writer_budget_mb = Some(self.config.search_default_writer_budget_mb);
            }
        }
        if let Some(rpm) = opts.rate_limit_rpm {
            if !caller.is_admin()
                && (rpm == 0 || rpm > super::DEFAULT_SERVICE_RATE_LIMIT_RPM)
                && super::DEFAULT_SERVICE_RATE_LIMIT_RPM > 0
            {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise or disable search rate_limit_rpm".into(),
                ));
            }
        }

        if let Some(retrieval) = &mut opts.retrieval {
            self.validate_search_retrieval(caller, retrieval).await?;
        }
        let meta = self.search.create_index_with_opts(name, opts).await?;
        self.audit(
            resolved_pid.as_deref(),
            &caller.actor,
            "search.index.create",
            serde_json::json!({ "id": meta.id, "name": meta.name, "tokenizer": meta.tokenizer }),
        );
        Ok(meta)
    }

    pub async fn update_search_index(
        &self,
        caller: &Caller,
        id_or_name: &str,
        mut opts: SearchIndexOpts,
    ) -> Result<SearchIndexMeta> {
        let mut meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        if let Some(ref eng) = opts.engine {
            meta.engine = normalize_search_engine(Some(eng.as_str()))?;
        }
        if let Some(g) = opts.group {
            meta.group = super::normalize_resource_group(Some(&g))?.map(str::to_owned);
        }
        if let Some(desc) = opts.description {
            let trimmed = desc.trim();
            meta.description = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(tok) = opts.tokenizer {
            let trimmed = tok.trim();
            if !trimmed.is_empty() {
                meta.tokenizer = trimmed.to_string();
            }
        }
        if let Some(wb) = opts.writer_budget_mb {
            if wb > 0 {
                let clamped = wb.clamp(1, 512);
                if !caller.is_admin()
                    && clamped > self.config.search_default_writer_budget_mb
                    && meta.writer_budget_mb != clamped
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise writer_budget_mb above platform limit"
                            .into(),
                    ));
                }
                meta.writer_budget_mb = clamped;
            }
        }
        if let Some(excl) = opts.exclude_from_snapshot {
            meta.exclude_from_snapshot = excl;
        }
        if let Some(md) = opts.max_docs {
            meta.max_docs = if md == 0 { None } else { Some(md) };
        }
        if let Some(rpm) = opts.rate_limit_rpm {
            if !caller.is_admin()
                && (rpm == 0 || rpm > super::DEFAULT_SERVICE_RATE_LIMIT_RPM)
                && super::DEFAULT_SERVICE_RATE_LIMIT_RPM > 0
                && meta.rate_limit_rpm != Some(rpm)
            {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise or disable search rate_limit_rpm".into(),
                ));
            }
            meta.rate_limit_rpm = if rpm == 0 { None } else { Some(rpm) };
        }
        if let Some(schema) = opts.schema {
            if !schema.is_empty() {
                meta.schema = schema;
            }
        } else if let Some(facets) = opts.facet_fields {
            meta.schema =
                TursoSearchStore::build_schema_with_facets(&meta.tokenizer, Some(&facets));
        }
        if let Some(mut retrieval) = opts.retrieval.take() {
            if retrieval != meta.retrieval {
                self.validate_search_retrieval(caller, &mut retrieval)
                    .await?;
                meta.retrieval = retrieval;
            }
        }
        meta.updated_at = Utc::now().timestamp_millis();
        self.search.update_index(&meta).await?;
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "search.index.update",
            serde_json::json!({ "id": meta.id, "name": meta.name, "tokenizer": meta.tokenizer }),
        );
        Ok(meta)
    }

    pub async fn delete_search_index(&self, caller: &Caller, id_or_name: &str) -> Result<()> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.search.delete_index(&meta.id).await?;
        self.remove_search_concurrency(&meta.id);
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "search.index.delete",
            serde_json::json!({ "id": meta.id, "name": meta.name }),
        );
        Ok(())
    }

    pub async fn commit_search_index(
        &self,
        caller: &Caller,
        id_or_name: &str,
    ) -> Result<SearchIndexMeta> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        let updated = self.search.commit_index(&meta.id).await?;
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "search.index.commit",
            serde_json::json!({ "id": updated.id }),
        );
        Ok(updated)
    }

    pub async fn list_search_docs(
        &self,
        caller: &Caller,
        id_or_name: &str,
    ) -> Result<Vec<serde_json::Value>> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.search.list_docs(&meta.id).await
    }

    pub async fn list_search_docs_page(
        &self,
        caller: &Caller,
        id_or_name: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<serde_json::Value>> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.search
            .list_docs_page(&meta.id, limit.clamp(1, 200), offset)
            .await
    }

    pub async fn upsert_search_doc(
        &self,
        caller: &Caller,
        id_or_name: &str,
        mut doc: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.populate_search_embeddings(caller, &meta, std::slice::from_mut(&mut doc))
            .await?;
        self.search.upsert_doc(&meta.id, doc).await
    }

    pub async fn upsert_search_docs_batch(
        &self,
        caller: &Caller,
        id_or_name: &str,
        mut docs: Vec<serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>> {
        if docs.len() > 1_000 {
            return Err(FerroError::InvalidArgument(format!(
                "search batch has {} docs (max 1000)",
                docs.len()
            )));
        }
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.populate_search_embeddings(caller, &meta, &mut docs)
            .await?;
        self.search.upsert_docs_batch(&meta.id, docs).await
    }

    pub async fn delete_search_doc(
        &self,
        caller: &Caller,
        id_or_name: &str,
        doc_id: &str,
    ) -> Result<bool> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.search.delete_doc(&meta.id, doc_id).await
    }

    pub async fn query_search_index(
        &self,
        caller: &Caller,
        id_or_name: &str,
        input: SearchQueryInput,
    ) -> Result<SearchQueryResult> {
        let meta = self
            .resolve_search_index_for_caller(caller, id_or_name)
            .await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Search,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("search index '{}'", meta.name),
        )?;
        self.enforce_search_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_search_permit(&meta.id, &meta.name).await?;
        self.run_search_retrieval(caller, &meta, input).await
    }
}

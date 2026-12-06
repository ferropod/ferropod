use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{Datelike, TimeZone, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, OwnedSemaphorePermit};
use uuid::Uuid;

use crate::core::model::{
    default_ai_timeout_secs, AiProvider, AiProviderOpts, AiProviderRecord, AiUsageRecord,
    AiUsageSummary, ByteStream, Caller, FerroError, Result,
};

use super::PlatformService;

fn month_start_ms() -> i64 {
    let now = Utc::now();
    Utc.with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
        .single()
        .map(|dt| dt.timestamp_millis())
        .unwrap_or(0)
}

fn validate_base_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
        return Err(FerroError::InvalidArgument(
            "AI provider base_url must start with http:// or https://".into(),
        ));
    }
    let _: reqwest::Url = trimmed
        .parse()
        .map_err(|e| FerroError::InvalidArgument(format!("invalid base_url: {e}")))?;
    Ok(trimmed.to_string())
}

const MAX_AI_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_SSE_LINE_BYTES: usize = 64 * 1024;

fn cache_key_for(project_scope: &str, provider: &str, subpath: &str, body: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update(project_scope.as_bytes());
    hasher.update(b":");
    hasher.update(provider.as_bytes());
    hasher.update(b":");
    hasher.update(subpath.as_bytes());
    hasher.update(b":");
    hasher.update(body.to_string().as_bytes());
    hex::encode(hasher.finalize())
}

struct AiTokenReservation {
    svc: PlatformService,
    provider_name: String,
    reserved: u64,
}

impl Drop for AiTokenReservation {
    fn drop(&mut self) {
        if self.reserved > 0 {
            let mut map = self
                .svc
                .limits
                .ai_inflight_tokens
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(val) = map.get_mut(&self.provider_name) {
                *val = val.saturating_sub(self.reserved);
                if *val == 0 {
                    map.remove(&self.provider_name);
                }
            }
        }
    }
}

pub struct AiProxyResponse {
    pub status: u16,
    pub body: Value,
    pub provider_name: String,
    pub cached: bool,
}

pub struct AiProxyStreamResponse {
    pub status: u16,
    pub content_type: String,
    pub provider_name: String,
    pub body: ByteStream,
}

pub enum AiProxyResult {
    Json(AiProxyResponse),
    Stream(AiProxyStreamResponse),
}

fn extract_sse_usage(
    line: &str,
    prompt_tokens: &mut u64,
    completion_tokens: &mut u64,
    total_tokens: &mut u64,
    model_seen: &mut Option<String>,
) {
    let trimmed = line.trim();
    let Some(data) = trimmed.strip_prefix("data:") else {
        return;
    };
    let payload = data.trim();
    if payload.is_empty() || payload == "[DONE]" {
        return;
    }
    if let Ok(val) = serde_json::from_str::<Value>(payload) {
        if model_seen.is_none() {
            if let Some(m) = val.get("model").and_then(|v| v.as_str()) {
                if !m.trim().is_empty() {
                    *model_seen = Some(m.to_string());
                }
            }
        }
        if let Some(usage) = val.get("usage").filter(|u| u.is_object()) {
            let p = usage
                .get("prompt_tokens")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let c = usage
                .get("completion_tokens")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let t = usage
                .get("total_tokens")
                .and_then(|v| v.as_u64())
                .unwrap_or(p + c);
            if t > 0 || p > 0 || c > 0 {
                *prompt_tokens = p;
                *completion_tokens = c;
                *total_tokens = t;
            }
        }
    }
}

impl PlatformService {
    pub async fn create_ai_provider(
        &self,
        caller: &Caller,
        name: &str,
        opts: AiProviderOpts,
    ) -> Result<AiProvider> {
        Self::require_admin(caller)?;
        let clean_name = name.trim().to_string();
        if clean_name.is_empty() {
            return Err(FerroError::InvalidArgument(
                "AI provider name cannot be empty".into(),
            ));
        }
        let base_url = validate_base_url(
            opts.base_url
                .as_deref()
                .ok_or_else(|| FerroError::InvalidArgument("base_url is required".into()))?,
        )?;

        let (nonce, ct) = match opts
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(key) => {
                let (n, c) = self.crypto.encrypt_secret(key.as_bytes())?;
                (Some(n), Some(c))
            }
            None => (None, None),
        };
        let now = Utc::now().timestamp_millis();
        let rec = AiProviderRecord {
            provider: AiProvider {
                id: format!("aip_{}", &Uuid::new_v4().simple().to_string()[..12]),
                name: clean_name.clone(),
                base_url,
                has_api_key: ct.is_some(),
                default_model: opts
                    .default_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                fallback_provider: opts
                    .fallback_provider
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != clean_name)
                    .map(str::to_owned),
                rate_limit_rpm: opts.rate_limit_rpm.filter(|v| *v > 0),
                cache_ttl_secs: opts.cache_ttl_secs.unwrap_or(0),
                monthly_token_budget: opts.monthly_token_budget.filter(|v| *v > 0),
                timeout_secs: opts
                    .timeout_secs
                    .unwrap_or_else(default_ai_timeout_secs)
                    .clamp(5, 600),
                enabled: opts.enabled.unwrap_or(true),
                created_at: now,
                updated_at: now,
            },
            api_key_nonce: nonce,
            api_key_ciphertext: ct,
        };
        let saved = self.registry.upsert_ai_provider(rec).await?;
        self.audit(
            None,
            &caller.actor,
            "ai.provider.upsert",
            serde_json::json!({ "name": saved.provider.name }),
        );
        Ok(saved.provider)
    }

    pub async fn update_ai_provider(
        &self,
        caller: &Caller,
        name: &str,
        opts: AiProviderOpts,
    ) -> Result<AiProvider> {
        Self::require_admin(caller)?;
        let mut rec = self
            .registry
            .get_ai_provider(name)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("ai provider '{name}'")))?;

        if let Some(url) = opts.base_url.as_deref() {
            rec.provider.base_url = validate_base_url(url)?;
        }
        if let Some(key) = opts
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let (n, c) = self.crypto.encrypt_secret(key.as_bytes())?;
            rec.api_key_nonce = Some(n);
            rec.api_key_ciphertext = Some(c);
            rec.provider.has_api_key = true;
        }
        if let Some(model) = opts.default_model {
            let m = model.trim().to_string();
            rec.provider.default_model = if m.is_empty() { None } else { Some(m) };
        }
        if let Some(fb) = opts.fallback_provider {
            let f = fb.trim().to_string();
            rec.provider.fallback_provider = if f.is_empty() || f == rec.provider.name {
                None
            } else {
                Some(f)
            };
        }
        if let Some(rpm) = opts.rate_limit_rpm {
            rec.provider.rate_limit_rpm = if rpm == 0 { None } else { Some(rpm) };
        }
        if let Some(ttl) = opts.cache_ttl_secs {
            rec.provider.cache_ttl_secs = ttl;
        }
        if let Some(budget) = opts.monthly_token_budget {
            rec.provider.monthly_token_budget = if budget == 0 { None } else { Some(budget) };
        }
        if let Some(ts) = opts.timeout_secs {
            rec.provider.timeout_secs = ts.clamp(5, 600);
        }
        if let Some(en) = opts.enabled {
            rec.provider.enabled = en;
        }
        rec.provider.updated_at = Utc::now().timestamp_millis();

        let saved = self.registry.upsert_ai_provider(rec).await?;
        self.caches.ai_cache.write().await.clear();
        self.audit(
            None,
            &caller.actor,
            "ai.provider.update",
            serde_json::json!({ "name": saved.provider.name }),
        );
        Ok(saved.provider)
    }

    pub async fn list_ai_providers(&self, caller: &Caller) -> Result<Vec<AiProvider>> {
        if !caller.scope.allows_ai_read() {
            return Err(FerroError::Forbidden("insufficient scope".into()));
        }
        let is_admin = caller.is_admin();
        Ok(self
            .registry
            .list_ai_providers()
            .await?
            .into_iter()
            .map(|mut r| {
                if !is_admin {
                    r.provider.base_url.clear();
                }
                r.provider
            })
            .collect())
    }

    pub async fn delete_ai_provider(&self, caller: &Caller, name: &str) -> Result<()> {
        Self::require_admin(caller)?;
        let deleted = self.registry.delete_ai_provider(name).await?;
        if !deleted {
            return Err(FerroError::NotFound(format!("ai provider '{name}'")));
        }
        self.caches.ai_cache.write().await.clear();
        self.audit(
            None,
            &caller.actor,
            "ai.provider.delete",
            serde_json::json!({ "name": name }),
        );
        Ok(())
    }

    pub async fn list_ai_usage(
        &self,
        caller: &Caller,
        provider_name: Option<&str>,
        limit: usize,
    ) -> Result<AiUsageSummary> {
        if !caller.scope.allows_ai_read() {
            return Err(FerroError::Forbidden("insufficient scope".into()));
        }
        let project_filter = caller.project_id();
        if project_filter.is_none() && !caller.scope.allows_host_read() {
            return Err(FerroError::Forbidden(
                "AI usage across multiple projects requires single-project or host-read scope"
                    .into(),
            ));
        }
        let clean_provider = provider_name.map(str::trim).filter(|s| !s.is_empty());
        let recent = self
            .registry
            .list_ai_usage(clean_provider, project_filter, limit)
            .await?;
        let (
            total_requests,
            cached_requests,
            total_prompt_tokens,
            total_completion_tokens,
            total_tokens,
            month_tokens,
        ) = self
            .registry
            .aggregate_ai_usage(clean_provider, project_filter, month_start_ms())
            .await?;

        Ok(AiUsageSummary {
            total_requests,
            cached_requests,
            total_prompt_tokens,
            total_completion_tokens,
            total_tokens,
            month_tokens,
            recent,
        })
    }

    pub async fn list_ai_models(&self, caller: &Caller) -> Result<Value> {
        if !caller.scope.allows_ai_invoke() {
            return Err(FerroError::Forbidden(
                "insufficient scope to query AI Gateway models".into(),
            ));
        }
        let providers = self.registry.list_ai_providers().await?;
        let mut data = Vec::new();
        for rec in providers {
            if !rec.provider.enabled {
                continue;
            }
            let model_id = rec
                .provider
                .default_model
                .clone()
                .unwrap_or_else(|| format!("{}/default", rec.provider.name));
            data.push(serde_json::json!({
                "id": model_id,
                "object": "model",
                "created": rec.provider.created_at / 1000,
                "owned_by": rec.provider.name,
                "ferropod_provider": rec.provider.name,
            }));
        }
        Ok(serde_json::json!({
            "object": "list",
            "data": data,
        }))
    }

    pub async fn clear_ai_cache(&self, caller: &Caller) -> Result<usize> {
        Self::require_admin(caller)?;
        let mut guard = self.caches.ai_cache.write().await;
        let count = guard.len();
        guard.clear();
        drop(guard);
        self.audit(
            None,
            &caller.actor,
            "ai.cache.clear",
            serde_json::json!({ "evicted": count }),
        );
        Ok(count)
    }

    pub(super) async fn resolve_provider_record(
        &self,
        requested: Option<&str>,
    ) -> Result<AiProviderRecord> {
        if let Some(name) = requested.map(str::trim).filter(|s| !s.is_empty()) {
            let rec = self
                .registry
                .get_ai_provider(name)
                .await?
                .ok_or_else(|| FerroError::NotFound(format!("ai provider '{name}'")))?;
            if !rec.provider.enabled {
                return Err(FerroError::InvalidArgument(format!(
                    "ai provider '{name}' is disabled"
                )));
            }
            return Ok(rec);
        }
        self.registry
            .list_ai_providers()
            .await?
            .into_iter()
            .find(|r| r.provider.enabled)
            .ok_or_else(|| FerroError::NotFound("no enabled AI provider configured".into()))
    }

    async fn build_provider_request(
        &self,
        caller: &Caller,
        rec: &AiProviderRecord,
        subpath: &str,
        body: &Value,
    ) -> Result<reqwest::RequestBuilder> {
        let mut payload = body.clone();
        if let Some(obj) = payload.as_object_mut() {
            if !obj.contains_key("model") {
                if let Some(ref m) = rec.provider.default_model {
                    obj.insert("model".into(), Value::String(m.clone()));
                }
            }
            if obj.get("stream").and_then(|v| v.as_bool()) == Some(true)
                && !obj.contains_key("stream_options")
            {
                obj.insert(
                    "stream_options".into(),
                    serde_json::json!({ "include_usage": true }),
                );
            }
        }
        let clean_subpath = subpath.trim_start_matches('/');
        if clean_subpath.contains('?')
            || clean_subpath.contains('#')
            || clean_subpath.split('/').any(|s| s == ".." || s == ".")
        {
            return Err(FerroError::InvalidArgument(
                "invalid AI provider subpath".into(),
            ));
        }
        let target_url = format!(
            "{}/{}",
            rec.provider.base_url.trim_end_matches('/'),
            clean_subpath
        );
        let (validated_url, _pinned_dns) = self
            .validate_outbound_request_url(&target_url)
            .await
            .map_err(|e| Self::sanitize_ai_upstream_err(caller, e))?;
        let timeout_secs = rec.provider.timeout_secs.clamp(5, 600);
        let client = self
            .ai_http_client(self.effective_wasm_allow_private_outbound())
            .clone();
        let mut req = client
            .post(validated_url)
            .timeout(Duration::from_secs(timeout_secs))
            .json(&payload);
        if let (Some(nonce), Some(ct)) = (&rec.api_key_nonce, &rec.api_key_ciphertext) {
            if let Ok(key_bytes) = self.crypto.decrypt_secret(nonce, ct) {
                if let Ok(key_str) = String::from_utf8(key_bytes) {
                    req = req.bearer_auth(key_str);
                }
            }
        }
        Ok(req)
    }

    fn sanitize_ai_upstream_err(caller: &Caller, err: FerroError) -> FerroError {
        if caller.is_admin() {
            return err;
        }
        match err {
            FerroError::Forbidden(_) => {
                FerroError::Forbidden("AI provider upstream destination prohibited".into())
            }
            FerroError::Internal(_) => {
                FerroError::Internal(anyhow::anyhow!("AI provider upstream request failed"))
            }
            other => other,
        }
    }

    async fn invoke_single_ai_provider(
        &self,
        caller: &Caller,
        rec: &AiProviderRecord,
        subpath: &str,
        body: &Value,
    ) -> Result<(u16, Value)> {
        let mut resp = self
            .build_provider_request(caller, rec, subpath, body)
            .await?
            .send()
            .await
            .map_err(|e| {
                Self::sanitize_ai_upstream_err(
                    caller,
                    FerroError::Internal(anyhow::anyhow!("upstream connect failed: {e}")),
                )
            })?;
        if let Some(cl) = resp.content_length() {
            if cl > MAX_AI_RESPONSE_BYTES as u64 {
                return Err(FerroError::Internal(anyhow::anyhow!(
                    "upstream AI response Content-Length ({cl} bytes) exceeds 16 MiB limit"
                )));
            }
        }
        let status = resp.status().as_u16();
        let mut raw_body = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| {
            Self::sanitize_ai_upstream_err(
                caller,
                FerroError::Internal(anyhow::anyhow!("read upstream body failed: {e}")),
            )
        })? {
            if raw_body.len().saturating_add(chunk.len()) > MAX_AI_RESPONSE_BYTES {
                return Err(FerroError::Internal(anyhow::anyhow!(
                    "upstream AI response exceeded 16 MiB limit"
                )));
            }
            raw_body.extend_from_slice(&chunk);
        }
        let val: Value = serde_json::from_slice(&raw_body).unwrap_or_else(
            |e| serde_json::json!({ "error": format!("invalid upstream json: {e}") }),
        );
        Ok((status, val))
    }

    async fn send_streaming_ai_provider(
        &self,
        caller: &Caller,
        rec: &AiProviderRecord,
        subpath: &str,
        body: &Value,
    ) -> Result<reqwest::Response> {
        self.build_provider_request(caller, rec, subpath, body)
            .await?
            .send()
            .await
            .map_err(|e| {
                Self::sanitize_ai_upstream_err(
                    caller,
                    FerroError::Internal(anyhow::anyhow!("upstream connect failed: {e}")),
                )
            })
    }

    async fn enforce_ai_limits(
        &self,
        primary: &AiProviderRecord,
        body: &Value,
    ) -> Result<AiTokenReservation> {
        self.enforce_service_rate_limit(
            &format!("ai:{}", primary.provider.name),
            primary.provider.rate_limit_rpm,
            super::DEFAULT_AI_RATE_LIMIT_RPM,
            &format!("AI provider '{}'", primary.provider.name),
        )?;

        if let Some(budget) = primary.provider.monthly_token_budget {
            let used = self
                .registry
                .sum_ai_tokens_since(&primary.provider.name, month_start_ms())
                .await?;
            let est = body
                .get("max_tokens")
                .or_else(|| body.get("max_completion_tokens"))
                .and_then(|v| v.as_u64())
                .filter(|&v| v > 0)
                .unwrap_or(1024)
                .min(128_000);
            let mut map = self
                .limits
                .ai_inflight_tokens
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let inflight = map.get(&primary.provider.name).copied().unwrap_or(0);
            let committed = used.saturating_add(inflight);
            if committed >= budget {
                drop(map);
                self.fire_alert(
                    "ai_budget_exceeded",
                    format!(
                        "AI provider '{}' monthly token budget exhausted",
                        primary.provider.name
                    ),
                    serde_json::json!({
                        "provider": primary.provider.name,
                        "used_tokens": used,
                        "inflight_tokens": inflight,
                        "monthly_token_budget": budget,
                    }),
                );
                return Err(FerroError::RateLimited(format!(
                    "AI provider '{}' monthly token budget ({budget}) exhausted",
                    primary.provider.name
                )));
            }
            let reserve = est.min(budget.saturating_sub(committed)).max(1);
            *map.entry(primary.provider.name.clone()).or_insert(0) += reserve;
            return Ok(AiTokenReservation {
                svc: self.clone(),
                provider_name: primary.provider.name.clone(),
                reserved: reserve,
            });
        }
        Ok(AiTokenReservation {
            svc: self.clone(),
            provider_name: primary.provider.name.clone(),
            reserved: 0,
        })
    }

    pub async fn ai_proxy(
        &self,
        caller: &Caller,
        requested_provider: Option<&str>,
        subpath: &str,
        mut body: Value,
    ) -> Result<AiProxyResponse> {
        if let Some(obj) = body.as_object_mut() {
            obj.remove("stream");
        }
        match self
            .ai_proxy_or_stream(caller, requested_provider, subpath, body)
            .await?
        {
            AiProxyResult::Json(resp) => Ok(resp),
            AiProxyResult::Stream(_) => Err(FerroError::InvalidArgument(
                "streaming not supported by this caller".into(),
            )),
        }
    }

    pub async fn ai_proxy_or_stream(
        &self,
        caller: &Caller,
        requested_provider: Option<&str>,
        subpath: &str,
        body: Value,
    ) -> Result<AiProxyResult> {
        if !caller.scope.allows_ai_invoke() {
            return Err(FerroError::Forbidden(
                "insufficient scope to invoke AI Gateway".into(),
            ));
        }
        if subpath == "rerank" && body.get("stream").and_then(Value::as_bool) == Some(true) {
            return Err(FerroError::InvalidArgument(
                "rerank does not support streaming".into(),
            ));
        }
        let primary = self.resolve_provider_record(requested_provider).await?;
        let _ai_permit = self
            .acquire_timed_permit(
                self.limits.ai_concurrency.clone(),
                format!(
                    "AI gateway is busy (max concurrency {} reached)",
                    super::DEFAULT_AI_MAX_CONCURRENCY
                ),
            )
            .await?;
        let _budget_guard = self.enforce_ai_limits(&primary, &body).await?;

        let is_stream = body
            .get("stream")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if is_stream {
            return self
                .ai_proxy_stream(caller, primary, subpath, body, _ai_permit, _budget_guard)
                .await
                .map(AiProxyResult::Stream);
        }

        let cache_enabled = primary.provider.cache_ttl_secs > 0;
        let project_scope = match caller.project_id() {
            Some(pid) => format!("proj:{pid}"),
            None => "admin:global".to_string(),
        };
        let ckey = cache_key_for(&project_scope, &primary.provider.name, subpath, &body);
        let now_ms = Utc::now().timestamp_millis();

        if cache_enabled {
            let cached_hit = {
                let cache = self.caches.ai_cache.read().await;
                cache
                    .get(&ckey)
                    .and_then(|(exp_ms, cached_prov, cached_val)| {
                        if now_ms < *exp_ms {
                            Some((cached_prov.clone(), cached_val.clone()))
                        } else {
                            None
                        }
                    })
            };
            if let Some((cached_prov, cached_val)) = cached_hit {
                let model = cached_val
                    .get("model")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
                    .or_else(|| primary.provider.default_model.clone());
                let _ = self
                    .registry
                    .record_ai_usage(&AiUsageRecord {
                        id: 0,
                        provider_name: cached_prov.clone(),
                        project_id: caller.project_id().map(str::to_string),
                        model,
                        prompt_tokens: 0,
                        completion_tokens: 0,
                        total_tokens: 0,
                        cached: true,
                        status: 200,
                        latency_ms: 0,
                        created_at: now_ms,
                    })
                    .await;
                return Ok(AiProxyResult::Json(AiProxyResponse {
                    status: 200,
                    body: cached_val,
                    provider_name: cached_prov,
                    cached: true,
                }));
            }
        }

        let started = Instant::now();
        let mut active = primary.clone();
        let mut _fb_budget_guard: Option<AiTokenReservation> = None;
        let (status, resp_val) = match self
            .invoke_single_ai_provider(caller, &primary, subpath, &body)
            .await
        {
            Ok((st, val)) if st < 500 => (st, val),
            primary_fail => {
                if let Some(ref fb_name) = primary.provider.fallback_provider {
                    if let Ok(Some(fb_rec)) = self.registry.get_ai_provider(fb_name).await {
                        if fb_rec.provider.enabled {
                            _fb_budget_guard = Some(self.enforce_ai_limits(&fb_rec, &body).await?);
                            match self
                                .invoke_single_ai_provider(caller, &fb_rec, subpath, &body)
                                .await
                            {
                                Ok((st2, val2)) => {
                                    active = fb_rec;
                                    (st2, val2)
                                }
                                Err(FerroError::Forbidden(msg)) => {
                                    return Err(FerroError::Forbidden(msg));
                                }
                                Err(FerroError::InvalidArgument(msg)) => {
                                    return Err(FerroError::InvalidArgument(msg));
                                }
                                Err(e2) => {
                                    return Err(Self::sanitize_ai_upstream_err(
                                        caller,
                                        FerroError::Internal(anyhow::anyhow!(
                                            "primary and fallback AI providers failed: {e2}"
                                        )),
                                    ));
                                }
                            }
                        } else {
                            primary_fail?
                        }
                    } else {
                        primary_fail?
                    }
                } else {
                    primary_fail?
                }
            }
        };

        let latency_ms = started.elapsed().as_millis() as u64;
        let usage = resp_val.get("usage");
        let cohere_tokens = (subpath == "rerank")
            .then(|| {
                resp_val
                    .pointer("/meta/tokens")
                    .or_else(|| resp_val.pointer("/meta/billed_units"))
            })
            .flatten();
        let prompt_tokens = usage
            .and_then(|u| u.get("prompt_tokens"))
            .and_then(Value::as_u64)
            .or_else(|| {
                cohere_tokens
                    .and_then(|tokens| tokens.get("input_tokens"))
                    .and_then(Value::as_u64)
            })
            .unwrap_or(0);
        let completion_tokens = usage
            .and_then(|u| u.get("completion_tokens"))
            .and_then(Value::as_u64)
            .or_else(|| {
                cohere_tokens
                    .and_then(|tokens| tokens.get("output_tokens"))
                    .and_then(Value::as_u64)
            })
            .unwrap_or(0);
        let total_tokens = usage
            .and_then(|u| u.get("total_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(prompt_tokens.saturating_add(completion_tokens));
        let model = resp_val
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| {
                body.get("model")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            })
            .or_else(|| active.provider.default_model.clone());

        let _ = self
            .registry
            .record_ai_usage(&AiUsageRecord {
                id: 0,
                provider_name: active.provider.name.clone(),
                project_id: caller.project_id().map(str::to_string),
                model,
                prompt_tokens,
                completion_tokens,
                total_tokens,
                cached: false,
                status,
                latency_ms,
                created_at: Utc::now().timestamp_millis(),
            })
            .await;

        if cache_enabled && status == 200 {
            let mut cache = self.caches.ai_cache.write().await;
            if cache.len() >= 512 {
                let cutoff = Utc::now().timestamp_millis();
                cache.retain(|_, (exp, _, _)| *exp > cutoff);
                if cache.len() >= 512 {
                    if let Some(first_k) = cache.keys().next().cloned() {
                        cache.remove(&first_k);
                    }
                }
            }
            let exp =
                Utc::now().timestamp_millis() + (primary.provider.cache_ttl_secs as i64 * 1000);
            cache.insert(ckey, (exp, active.provider.name.clone(), resp_val.clone()));
        }

        Ok(AiProxyResult::Json(AiProxyResponse {
            status,
            body: resp_val,
            provider_name: active.provider.name,
            cached: false,
        }))
    }

    async fn ai_proxy_stream(
        &self,
        caller: &Caller,
        primary: AiProviderRecord,
        subpath: &str,
        body: Value,
        _ai_permit: OwnedSemaphorePermit,
        budget_guard: AiTokenReservation,
    ) -> Result<AiProxyStreamResponse> {
        let started = Instant::now();
        let mut active = primary.clone();
        let mut fb_budget_guard: Option<AiTokenReservation> = None;

        let upstream = match self
            .send_streaming_ai_provider(caller, &primary, subpath, &body)
            .await
        {
            Ok(resp) if resp.status().as_u16() < 500 => resp,
            primary_fail => {
                if let Some(ref fb_name) = primary.provider.fallback_provider {
                    if let Ok(Some(fb_rec)) = self.registry.get_ai_provider(fb_name).await {
                        if fb_rec.provider.enabled {
                            fb_budget_guard = Some(self.enforce_ai_limits(&fb_rec, &body).await?);
                            match self
                                .send_streaming_ai_provider(caller, &fb_rec, subpath, &body)
                                .await
                            {
                                Ok(resp2) => {
                                    active = fb_rec;
                                    resp2
                                }
                                Err(FerroError::Forbidden(msg)) => {
                                    return Err(FerroError::Forbidden(msg));
                                }
                                Err(FerroError::InvalidArgument(msg)) => {
                                    return Err(FerroError::InvalidArgument(msg));
                                }
                                Err(e2) => {
                                    return Err(Self::sanitize_ai_upstream_err(
                                        caller,
                                        FerroError::Internal(anyhow::anyhow!(
                                            "primary and fallback AI providers failed: {e2}"
                                        )),
                                    ));
                                }
                            }
                        } else {
                            primary_fail?
                        }
                    } else {
                        primary_fail?
                    }
                } else {
                    primary_fail?
                }
            }
        };

        let status = upstream.status().as_u16();
        let content_type = upstream
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("text/event-stream; charset=utf-8")
            .to_string();

        let provider_name = active.provider.name.clone();
        let fallback_model = body
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| active.provider.default_model.clone());
        let project_id = caller.project_id().map(str::to_string);
        let prompt_chars = body.to_string().len() as u64;
        let svc = self.clone();

        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(32);
        let mut resp = upstream;
        let provider_for_task = provider_name.clone();
        tokio::spawn(async move {
            let _permit = _ai_permit;
            let _budget_guard = budget_guard;
            let _fb_budget_guard = fb_budget_guard;
            let mut sse_buf = String::new();
            let mut discard_until_newline = false;
            let mut prompt_tokens = 0u64;
            let mut completion_tokens = 0u64;
            let mut total_tokens = 0u64;
            let mut completion_bytes = 0u64;
            let mut model_seen: Option<String> = None;
            let mut client_disconnected = false;
            let mut drain_deadline: Option<tokio::time::Instant> = None;

            loop {
                let next_chunk = if let Some(deadline) = drain_deadline {
                    match tokio::time::timeout_at(deadline, resp.chunk()).await {
                        Ok(res) => res,
                        Err(_) => break,
                    }
                } else {
                    resp.chunk().await
                };

                match next_chunk {
                    Ok(Some(chunk)) => {
                        completion_bytes = completion_bytes.saturating_add(chunk.len() as u64);
                        if completion_bytes > MAX_AI_RESPONSE_BYTES as u64 {
                            break;
                        }
                        if let Ok(mut text) = std::str::from_utf8(&chunk) {
                            if discard_until_newline {
                                match text.find('\n') {
                                    Some(pos) => {
                                        discard_until_newline = false;
                                        text = &text[pos + 1..];
                                    }
                                    None => {
                                        text = "";
                                    }
                                }
                            }
                            while !text.is_empty() {
                                match text.find('\n') {
                                    Some(pos) => {
                                        let seg = &text[..=pos];
                                        if sse_buf.len().saturating_add(seg.len())
                                            <= MAX_SSE_LINE_BYTES
                                        {
                                            sse_buf.push_str(seg);
                                            extract_sse_usage(
                                                &sse_buf,
                                                &mut prompt_tokens,
                                                &mut completion_tokens,
                                                &mut total_tokens,
                                                &mut model_seen,
                                            );
                                        }
                                        sse_buf.clear();
                                        text = &text[pos + 1..];
                                    }
                                    None => {
                                        if sse_buf.len().saturating_add(text.len())
                                            <= MAX_SSE_LINE_BYTES
                                        {
                                            sse_buf.push_str(text);
                                        } else {
                                            sse_buf.clear();
                                            discard_until_newline = true;
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                        if !client_disconnected && tx.send(Ok(chunk)).await.is_err() {
                            client_disconnected = true;
                            drain_deadline =
                                Some(tokio::time::Instant::now() + Duration::from_secs(5));
                        }
                        if client_disconnected && total_tokens > 0 {
                            break;
                        }
                    }
                    Ok(None) => {
                        if !discard_until_newline
                            && !sse_buf.is_empty()
                            && sse_buf.len() <= MAX_SSE_LINE_BYTES
                        {
                            extract_sse_usage(
                                &sse_buf,
                                &mut prompt_tokens,
                                &mut completion_tokens,
                                &mut total_tokens,
                                &mut model_seen,
                            );
                        }
                        break;
                    }
                    Err(err) => {
                        if !client_disconnected {
                            let _ = tx.send(Err(std::io::Error::other(err.to_string()))).await;
                        }
                        break;
                    }
                }
            }

            if (200..300).contains(&status) && total_tokens == 0 {
                let est_prompt = (prompt_chars / 4).max(1);
                let est_completion = (completion_bytes / 4).max(1);
                prompt_tokens = est_prompt;
                completion_tokens = est_completion;
                total_tokens = est_prompt.saturating_add(est_completion);
            }

            let latency_ms = started.elapsed().as_millis() as u64;
            let _ = svc
                .registry
                .record_ai_usage(&AiUsageRecord {
                    id: 0,
                    provider_name: provider_for_task,
                    project_id,
                    model: model_seen.or(fallback_model),
                    prompt_tokens,
                    completion_tokens,
                    total_tokens,
                    cached: false,
                    status,
                    latency_ms,
                    created_at: Utc::now().timestamp_millis(),
                })
                .await;
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        Ok(AiProxyStreamResponse {
            status,
            content_type,
            provider_name,
            body: Box::pin(stream),
        })
    }
}

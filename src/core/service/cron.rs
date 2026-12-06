use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Datelike, FixedOffset, Timelike, Utc};
use futures_util::stream::{self, StreamExt};
use uuid::Uuid;

struct CronInFlightGuard {
    set: Arc<std::sync::Mutex<HashSet<String>>>,
    job_id: String,
}

impl Drop for CronInFlightGuard {
    fn drop(&mut self) {
        let mut guard = self.set.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.job_id);
    }
}

use crate::core::model::{
    Caller, CronJob, CronJobOpts, FerroError, LogEntry, RequestCtx, ResourceKind, Result,
    ScopeAction,
};

use super::PlatformService;

fn parse_every_secs(schedule: &str) -> Option<i64> {
    let rest = schedule.trim().strip_prefix("@every")?.trim();
    if let Some(num) = rest.strip_suffix('s') {
        num.trim().parse::<i64>().ok().filter(|n| *n > 0)
    } else if let Some(num) = rest.strip_suffix('m') {
        num.trim()
            .parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| n.checked_mul(60))
    } else if let Some(num) = rest.strip_suffix('h') {
        num.trim()
            .parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| n.checked_mul(3600))
    } else {
        None
    }
}

fn parse_cron_part(
    part: &str,
    min: u32,
    max: u32,
    allow_seven_as_zero: bool,
) -> Option<(u32, u32, u32)> {
    let part = part.trim();
    if part.is_empty() {
        return None;
    }
    let (range_str, step) = match part.split_once('/') {
        Some((r, s)) => {
            let step_val = s.trim().parse::<u32>().ok().filter(|v| *v > 0)?;
            (r.trim(), step_val)
        }
        None => (part, 1),
    };

    if range_str == "*" {
        return Some((min, max, step));
    }
    if let Some((a, b)) = range_str.split_once('-') {
        let mut s = a.trim().parse::<u32>().ok()?;
        let e = b.trim().parse::<u32>().ok()?;
        let eff_max = if allow_seven_as_zero { max.max(7) } else { max };
        if allow_seven_as_zero && s == 7 && e < 7 {
            s = 0;
        }
        if s > e || s < min || e > eff_max {
            return None;
        }
        return Some((s, e, step));
    }
    let mut exact = range_str.parse::<u32>().ok()?;
    if allow_seven_as_zero && exact == 7 {
        exact = 0;
    }
    if exact < min || exact > max {
        return None;
    }
    let end = if step == 1 { exact } else { max };
    Some((exact, end, step))
}

fn validate_cron_field(field: &str, min: u32, max: u32, allow_seven_as_zero: bool) -> bool {
    let mut any = false;
    for part in field.split(',') {
        any = true;
        if parse_cron_part(part, min, max, allow_seven_as_zero).is_none() {
            return false;
        }
    }
    any
}

/// Validate a cron schedule string before persisting it.
pub fn validate_cron_schedule(schedule: &str) -> Result<()> {
    let trimmed = schedule.trim();
    if trimmed.is_empty() {
        return Err(FerroError::InvalidArgument(
            "cron schedule cannot be empty".into(),
        ));
    }
    if parse_every_secs(trimmed).is_some()
        || matches!(
            trimmed,
            "@hourly" | "@daily" | "@midnight" | "@weekly" | "@monthly"
        )
    {
        return Ok(());
    }
    let fields: Vec<&str> = trimmed.split_whitespace().collect();
    if fields.len() == 5
        && validate_cron_field(fields[0], 0, 59, false)
        && validate_cron_field(fields[1], 0, 23, false)
        && validate_cron_field(fields[2], 1, 31, false)
        && validate_cron_field(fields[3], 1, 12, false)
        && validate_cron_field(fields[4], 0, 6, true)
    {
        return Ok(());
    }
    Err(FerroError::InvalidArgument(format!(
        "invalid cron schedule '{trimmed}': expected 5 fields, @hourly/@daily/@weekly/@monthly, or @every <N>(s|m|h)"
    )))
}

fn match_cron_field(
    field: &str,
    value: u32,
    min: u32,
    max: u32,
    allow_seven_as_zero: bool,
) -> bool {
    let norm_val = if allow_seven_as_zero && value == 7 {
        0
    } else {
        value
    };
    for part in field.split(',') {
        let Some((start, end, step)) = parse_cron_part(part, min, max, allow_seven_as_zero) else {
            return false;
        };
        let matches_norm = norm_val >= start && norm_val <= end && (norm_val - start) % step == 0;
        let matches_sun_seven = allow_seven_as_zero
            && norm_val == 0
            && end >= 7
            && 7 >= start
            && (7 - start) % step == 0;
        if matches_norm || matches_sun_seven {
            return true;
        }
    }
    false
}

pub fn parse_cron_timezone(raw: &str) -> Result<FixedOffset> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(FerroError::InvalidArgument(
            "cron timezone cannot be empty".into(),
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    let alias_secs: Option<i32> = match lower.as_str() {
        "utc" | "z" | "gmt" | "etc/utc" | "etc/gmt" | "utc+0" | "utc-0" | "europe/london"
        | "europe/dublin" | "europe/lisbon" => Some(0),
        "europe/berlin" | "europe/paris" | "europe/madrid" | "europe/rome" | "europe/amsterdam"
        | "europe/zurich" | "europe/warsaw" | "europe/stockholm" | "africa/lagos" => Some(3600),
        "europe/athens"
        | "europe/helsinki"
        | "europe/kyiv"
        | "europe/bucharest"
        | "africa/cairo"
        | "africa/johannesburg"
        | "asia/jerusalem" => Some(2 * 3600),
        "europe/moscow" | "europe/istanbul" | "asia/riyadh" | "africa/nairobi" => Some(3 * 3600),
        "asia/tehran" => Some(3 * 3600 + 1800),
        "asia/dubai" => Some(4 * 3600),
        "asia/karachi" | "asia/tashkent" => Some(5 * 3600),
        "asia/kolkata" | "asia/calcutta" | "asia/colombo" => Some(5 * 3600 + 1800),
        "asia/kathmandu" => Some(5 * 3600 + 2700),
        "asia/dhaka" | "asia/almaty" => Some(6 * 3600),
        "asia/bangkok" | "asia/jakarta" | "asia/ho_chi_minh" => Some(7 * 3600),
        "asia/shanghai" | "asia/chongqing" | "asia/hong_kong" | "asia/taipei"
        | "asia/singapore" | "asia/kuala_lumpur" | "asia/manila" | "australia/perth" | "prc" => {
            Some(8 * 3600)
        }
        "asia/tokyo" | "asia/seoul" | "rok" | "japan" => Some(9 * 3600),
        "australia/adelaide" | "australia/darwin" => Some(9 * 3600 + 1800),
        "australia/sydney" | "australia/melbourne" | "australia/brisbane" | "pacific/guam" => {
            Some(10 * 3600)
        }
        "pacific/auckland" => Some(12 * 3600),
        "america/st_johns" => Some(-(3 * 3600 + 1800)),
        "america/sao_paulo" | "america/argentina/buenos_aires" => Some(-3 * 3600),
        "america/halifax" | "america/santiago" => Some(-4 * 3600),
        "america/new_york" | "america/toronto" | "america/bogota" | "america/lima"
        | "us/eastern" | "est" => Some(-5 * 3600),
        "america/chicago" | "america/mexico_city" | "us/central" | "cst" => Some(-6 * 3600),
        "america/denver" | "america/phoenix" | "us/mountain" | "mst" => Some(-7 * 3600),
        "america/los_angeles" | "america/vancouver" | "us/pacific" | "pst" => Some(-8 * 3600),
        "america/anchorage" | "us/alaska" => Some(-9 * 3600),
        "pacific/honolulu" | "us/hawaii" | "hst" => Some(-10 * 3600),
        _ => None,
    };
    if let Some(secs) = alias_secs {
        return FixedOffset::east_opt(secs).ok_or_else(|| {
            FerroError::InvalidArgument(format!("invalid timezone offset for '{raw}'"))
        });
    }

    let offset_part = lower
        .strip_prefix("utc")
        .or_else(|| lower.strip_prefix("gmt"))
        .unwrap_or(lower.as_str());
    if let Some(sign) = offset_part
        .bytes()
        .next()
        .filter(|b| matches!(*b, b'+' | b'-'))
    {
        let rest = &offset_part[1..];
        let parsed_hm: Option<(i32, i32)> = if let Some((h, m)) = rest.split_once(':') {
            h.parse::<i32>()
                .ok()
                .zip(m.parse::<i32>().ok())
                .filter(|(_, m)| (0..60).contains(m))
        } else if rest.len() == 4 && rest.bytes().all(|b| b.is_ascii_digit()) {
            rest[..2]
                .parse::<i32>()
                .ok()
                .zip(rest[2..].parse::<i32>().ok())
                .filter(|(_, m)| (0..60).contains(m))
        } else if (1..=2).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_digit()) {
            rest.parse::<i32>().ok().map(|h| (h, 0))
        } else {
            None
        };
        if let Some((h, m)) = parsed_hm {
            let abs_secs = h * 3600 + m * 60;
            let signed_secs = if sign == b'-' { -abs_secs } else { abs_secs };
            if (-14 * 3600..=14 * 3600).contains(&signed_secs) {
                if let Some(off) = FixedOffset::east_opt(signed_secs) {
                    return Ok(off);
                }
            }
        }
    }

    Err(FerroError::InvalidArgument(format!(
        "invalid cron timezone '{trimmed}': expected 'UTC', 'Z', fixed offset like '+08:00'/'-05:00', or a supported IANA alias"
    )))
}

fn cron_matches_timestamp_in_offset(schedule: &str, ts_secs: i64, offset: FixedOffset) -> bool {
    let trimmed = schedule.trim();
    if let Some(secs) = parse_every_secs(trimmed) {
        return ts_secs.rem_euclid(secs) == 0;
    }
    let Some(utc_dt) = DateTime::from_timestamp(ts_secs, 0) else {
        return false;
    };
    let dt = utc_dt.with_timezone(&offset);
    match trimmed {
        "@hourly" => dt.minute() == 0,
        "@daily" | "@midnight" => dt.minute() == 0 && dt.hour() == 0,
        "@weekly" => dt.minute() == 0 && dt.hour() == 0 && dt.weekday().num_days_from_sunday() == 0,
        "@monthly" => dt.minute() == 0 && dt.hour() == 0 && dt.day() == 1,
        other => {
            let fields: Vec<&str> = other.split_whitespace().collect();
            if fields.len() != 5 {
                return false;
            }
            match_cron_field(fields[0], dt.minute(), 0, 59, false)
                && match_cron_field(fields[1], dt.hour(), 0, 23, false)
                && match_cron_field(fields[2], dt.day(), 1, 31, false)
                && match_cron_field(fields[3], dt.month(), 1, 12, false)
                && match_cron_field(fields[4], dt.weekday().num_days_from_sunday(), 0, 6, true)
        }
    }
}

/// Evaluate whether a cron expression matches the given Unix timestamp in the specified timezone.
pub fn cron_matches_timestamp_tz(schedule: &str, ts_secs: i64, timezone: &str) -> Result<bool> {
    let offset = parse_cron_timezone(timezone)?;
    Ok(cron_matches_timestamp_in_offset(schedule, ts_secs, offset))
}

/// Evaluate whether a cron expression matches the given UTC Unix timestamp (in seconds).
/// Supports standard 5-field expressions (`*`, `*/n`, `a-b`, `a,b`) plus `@hourly`, `@daily`,
/// `@midnight`, `@weekly`, `@monthly`, and `@every <N>(s|m|h)`.
pub fn cron_matches_timestamp(schedule: &str, ts_secs: i64) -> bool {
    cron_matches_timestamp_in_offset(schedule, ts_secs, FixedOffset::east_opt(0).unwrap())
}

impl PlatformService {
    pub async fn list_cron_jobs(&self, caller: &Caller) -> Result<Vec<CronJob>> {
        let all = self.registry.list_cron_jobs().await?;
        Ok(all
            .into_iter()
            .filter(|j| {
                caller.scope.allows_resource_list(
                    ResourceKind::Cron,
                    j.project_id.as_deref(),
                    Some(&j.id),
                    Some(&j.name),
                )
            })
            .collect())
    }

    pub async fn create_cron_job(
        &self,
        caller: &Caller,
        name: &str,
        project_id: Option<&str>,
        schedule: &str,
        target: &str,
    ) -> Result<CronJob> {
        self.create_cron_job_with_opts(
            caller,
            name,
            CronJobOpts {
                project_id: project_id.map(str::to_owned),
                schedule: Some(schedule.to_owned()),
                target: Some(target.to_owned()),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn create_cron_job_with_opts(
        &self,
        caller: &Caller,
        name: &str,
        opts: CronJobOpts,
    ) -> Result<CronJob> {
        let name = name.trim();
        let schedule = opts.schedule.as_deref().unwrap_or("").trim();
        let target = opts.target.as_deref().unwrap_or("").trim();
        if name.is_empty() || schedule.is_empty() || target.is_empty() {
            return Err(FerroError::InvalidArgument(
                "cron name, schedule, and target are required".into(),
            ));
        }
        validate_cron_schedule(schedule)?;
        let resolved_pid = self
            .resolve_resource_owner_for(
                caller,
                opts.project_id.as_deref(),
                ResourceKind::Cron,
                "cron jobs",
            )
            .await?;

        let now = Utc::now().timestamp_millis();
        let description = opts
            .description
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let timezone = opts
            .timezone
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("UTC")
            .to_string();
        parse_cron_timezone(&timezone)?;
        let eff = self.effective_settings();
        let timeout_ms = match opts.timeout_ms.filter(|t| *t >= 50) {
            Some(t) => {
                let clamped = t.clamp(50, 300_000);
                if !caller.is_admin() && clamped > eff.wasm_epoch_timeout_ms {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise cron timeout_ms above platform limit".into(),
                    ));
                }
                Some(clamped)
            }
            None => None,
        };
        let job = CronJob {
            id: format!("cron_{}", &Uuid::new_v4().simple().to_string()[..12]),
            name: name.to_string(),
            project_id: resolved_pid.clone(),
            description,
            schedule: schedule.to_string(),
            target: target.to_string(),
            enabled: opts.enabled.unwrap_or(true),
            timezone,
            timeout_ms,
            max_retries: opts.max_retries.unwrap_or(0).min(5),
            last_run_at: None,
            last_status: None,
            created_at: now,
            updated_at: now,
        };
        let saved = self.registry.create_cron_job(job).await?;
        self.audit(
            resolved_pid.as_deref(),
            &caller.actor,
            "cron.create",
            serde_json::json!({ "id": saved.id, "name": saved.name, "schedule": saved.schedule }),
        );
        Ok(saved)
    }

    pub async fn update_cron_job(
        &self,
        caller: &Caller,
        id: &str,
        enabled: Option<bool>,
        schedule: Option<&str>,
        target: Option<&str>,
    ) -> Result<CronJob> {
        self.update_cron_job_with_opts(
            caller,
            id,
            CronJobOpts {
                enabled,
                schedule: schedule.map(str::to_owned),
                target: target.map(str::to_owned),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn update_cron_job_with_opts(
        &self,
        caller: &Caller,
        id: &str,
        opts: CronJobOpts,
    ) -> Result<CronJob> {
        let mut job = self
            .registry
            .get_cron_job(id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("cron job '{id}'")))?;
        Self::require_resource_action(
            caller,
            ResourceKind::Cron,
            ScopeAction::Write,
            job.project_id.as_deref(),
            Some(&job.id),
            Some(&job.name),
            &format!("cron job '{}'", job.name),
        )?;
        if let Some(en) = opts.enabled {
            job.enabled = en;
        }
        if let Some(sc) = opts.schedule.as_deref() {
            let sc = sc.trim();
            validate_cron_schedule(sc)?;
            job.schedule = sc.to_string();
        }
        if let Some(tg) = opts.target.as_deref() {
            let tg = tg.trim();
            if tg.is_empty() {
                return Err(FerroError::InvalidArgument("target cannot be empty".into()));
            }
            job.target = tg.to_string();
        }
        if let Some(desc) = opts.description {
            let trimmed = desc.trim();
            job.description = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(tz) = opts.timezone {
            let trimmed = tz.trim();
            if !trimmed.is_empty() {
                parse_cron_timezone(trimmed)?;
                job.timezone = trimmed.to_string();
            }
        }
        if let Some(t) = opts.timeout_ms {
            if t == 0 {
                job.timeout_ms = None;
            } else {
                let clamped = t.clamp(50, 300_000);
                let eff = self.effective_settings();
                if !caller.is_admin()
                    && clamped > eff.wasm_epoch_timeout_ms
                    && job.timeout_ms != Some(clamped)
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise cron timeout_ms above platform limit".into(),
                    ));
                }
                job.timeout_ms = Some(clamped);
            }
        }
        if let Some(r) = opts.max_retries {
            job.max_retries = r.min(5);
        }
        job.updated_at = Utc::now().timestamp_millis();
        self.registry.update_cron_job(&job).await?;
        self.audit(
            job.project_id.as_deref(),
            &caller.actor,
            "cron.update",
            serde_json::json!({ "id": job.id, "enabled": job.enabled }),
        );
        Ok(job)
    }

    pub async fn delete_cron_job(&self, caller: &Caller, id: &str) -> Result<()> {
        let job = self
            .registry
            .get_cron_job(id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("cron job '{id}'")))?;
        Self::require_resource_action(
            caller,
            ResourceKind::Cron,
            ScopeAction::Write,
            job.project_id.as_deref(),
            Some(&job.id),
            Some(&job.name),
            &format!("cron job '{}'", job.name),
        )?;
        self.registry.delete_cron_job(&job.id).await?;
        self.audit(
            job.project_id.as_deref(),
            &caller.actor,
            "cron.delete",
            serde_json::json!({ "id": job.id, "name": job.name }),
        );
        Ok(())
    }

    async fn execute_cron_job_internal(
        &self,
        mut job: CronJob,
        actor: &str,
        manual: bool,
    ) -> Result<CronJob> {
        let now = Utc::now().timestamp_millis();
        let request_id = format!("cron_{}", Uuid::new_v4().simple());
        let mut status = "ok".to_string();
        let mut level = "info";
        let mut err_msg: Option<String> = None;

        if let Some(pid) = job.project_id.as_deref() {
            if let Some(proj) = self.projects.get_project(pid).await? {
                if let Some(dep_id) = proj.active_deployment_id.as_deref() {
                    if let Some(dep) = self.projects.get_deployment(dep_id).await? {
                        if dep.artifact_path.is_some() {
                            let max_tries = 1 + job.max_retries.min(5);
                            for attempt in 0..max_tries {
                                let ctx = RequestCtx::new(
                                    proj.id.clone(),
                                    request_id.clone(),
                                    dep.clone(),
                                )
                                .with_project_limits(&proj)
                                .with_cron_job(job.clone());
                                match self.runtime.handle_cron(ctx, &job.schedule).await {
                                    Ok(()) => {
                                        err_msg = None;
                                        break;
                                    }
                                    Err(e) => {
                                        err_msg = Some(e.to_string());
                                        if attempt + 1 < max_tries {
                                            tokio::time::sleep(std::time::Duration::from_millis(
                                                150,
                                            ))
                                            .await;
                                        }
                                    }
                                }
                            }
                        } else {
                            err_msg = Some("active deployment has no worker artifact".into());
                        }
                    } else {
                        err_msg = Some("active deployment was not found".into());
                    }
                } else {
                    err_msg = Some("app has no active deployment".into());
                }
            } else {
                err_msg = Some("app was not found".into());
            }
        } else {
            err_msg = Some("cron job has no app".into());
        }
        if let Some(msg) = &err_msg {
            status = format!("error: {msg}");
            level = "error";
            self.fire_alert(
                "cron_failure",
                format!("Cron job '{}' failed", job.name),
                serde_json::json!({
                    "cron_id": job.id,
                    "name": job.name,
                    "project_id": job.project_id,
                    "schedule": job.schedule,
                    "error": msg,
                }),
            );
        }

        if !manual {
            job.last_run_at = Some(now);
        }
        job.last_status = Some(status.clone());
        job.updated_at = now;
        self.registry
            .update_cron_run_status(&job.id, if manual { None } else { Some(now) }, &status, now)
            .await?;

        self.logs.emit(LogEntry {
            id: None,
            ts: now,
            project_id: job.project_id.clone(),
            request_id: Some(request_id),
            source: "cron".into(),
            level: level.into(),
            message: match &err_msg {
                Some(e) => format!("Cron job '{}' failed: {e}", job.name),
                None => format!(
                    "Cron job '{}' {} -> {}",
                    job.name,
                    if manual {
                        "triggered manually"
                    } else {
                        "executed"
                    },
                    job.target
                ),
            },
            meta_json: Some(
                serde_json::json!({
                    "cron_id": job.id,
                    "schedule": job.schedule,
                    "target": job.target,
                    "status": status,
                    "actor": actor,
                })
                .to_string(),
            ),
        });
        Ok(job)
    }

    pub async fn trigger_cron_job(&self, caller: &Caller, id: &str) -> Result<CronJob> {
        let job = self
            .registry
            .get_cron_job(id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("cron job '{id}'")))?;
        Self::require_resource_action(
            caller,
            ResourceKind::Cron,
            ScopeAction::Write,
            job.project_id.as_deref(),
            Some(&job.id),
            Some(&job.name),
            &format!("cron job '{}'", job.name),
        )?;
        self.enforce_service_rate_limit(
            &format!("cron-trig:{id}:{}", caller.actor),
            None,
            30,
            &format!("cron job '{}'", job.name),
        )?;
        {
            let mut guard = self
                .limits
                .in_flight_crons
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !guard.insert(job.id.clone()) {
                return Err(FerroError::Conflict(format!(
                    "cron job '{}' is already running",
                    job.name
                )));
            }
        }
        let _guard = CronInFlightGuard {
            set: self.limits.in_flight_crons.clone(),
            job_id: job.id.clone(),
        };
        self.execute_cron_job_internal(job, &caller.actor, true)
            .await
    }

    async fn claim_due_cron_jobs(&self) -> Result<Vec<(CronJob, CronInFlightGuard)>> {
        let jobs = self.registry.list_cron_jobs().await?;
        let now_ms = Utc::now().timestamp_millis();
        let now_secs = now_ms / 1000;
        let current_min = now_secs / 60;
        let mut due_jobs = Vec::new();

        for mut job in jobs {
            if !job.enabled {
                continue;
            }
            let due = if let Some(interval_secs) = parse_every_secs(&job.schedule) {
                job.last_run_at
                    .map(|last| (now_ms - last) >= interval_secs * 1000)
                    .unwrap_or(true)
            } else {
                let offset = parse_cron_timezone(&job.timezone)
                    .unwrap_or_else(|_| FixedOffset::east_opt(0).unwrap());
                cron_matches_timestamp_in_offset(&job.schedule, now_secs, offset)
                    && job
                        .last_run_at
                        .map(|last| (last / 1000).div_euclid(60) < current_min)
                        .unwrap_or(true)
            };
            if due {
                let inserted = {
                    let mut guard = self
                        .limits
                        .in_flight_crons
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    guard.insert(job.id.clone())
                };
                if inserted {
                    let guard = CronInFlightGuard {
                        set: self.limits.in_flight_crons.clone(),
                        job_id: job.id.clone(),
                    };
                    if self
                        .registry
                        .claim_cron_job(&job.id, job.last_run_at, now_ms)
                        .await?
                    {
                        job.last_run_at = Some(now_ms);
                        due_jobs.push((job, guard));
                    }
                }
            }
        }
        Ok(due_jobs)
    }

    /// Evaluate all enabled cron jobs and execute any job that is due in the current schedule window.
    pub async fn run_due_cron_jobs_once(&self) -> Result<usize> {
        let due_jobs = self.claim_due_cron_jobs().await?;

        let executed = AtomicUsize::new(0);
        let first_err: std::sync::Mutex<Option<FerroError>> = std::sync::Mutex::new(None);
        stream::iter(due_jobs)
            .for_each_concurrent(8, |(job, guard)| {
                let svc = self.clone();
                let executed = &executed;
                let first_err = &first_err;
                async move {
                    let _guard = guard;
                    match svc.execute_cron_job_internal(job, "scheduler", false).await {
                        Ok(_) => {
                            executed.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            let mut err_slot = first_err.lock().unwrap_or_else(|x| x.into_inner());
                            if err_slot.is_none() {
                                *err_slot = Some(e);
                            }
                        }
                    }
                }
            })
            .await;

        if let Some(err) = first_err.into_inner().unwrap_or_else(|x| x.into_inner()) {
            return Err(err);
        }
        Ok(executed.load(Ordering::Relaxed))
    }

    /// Non-blocking cron tick for background scheduler loops: claims due jobs and spawns each
    /// execution onto Tokio so slow targets never stall the maintenance/scheduler loop.
    pub async fn spawn_due_cron_jobs_tick(&self) -> Result<usize> {
        let due_jobs = self.claim_due_cron_jobs().await?;
        let count = due_jobs.len();
        for (job, guard) in due_jobs {
            let svc = self.clone();
            let cron_name = job.name.clone();
            tokio::spawn(async move {
                let _guard = guard;
                if let Err(e) = svc.execute_cron_job_internal(job, "scheduler", false).await {
                    tracing::warn!(cron = %cron_name, error = %e, "background cron execution error");
                }
            });
        }
        Ok(count)
    }
}

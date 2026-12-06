use futures_util::stream::Stream;
use tokio::sync::{broadcast, OwnedSemaphorePermit};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

use crate::core::model::{Caller, FerroError, LogEntry, LogQuery, Result, TokenScope};

use super::PlatformService;

/// Scoped live log subscription backed by `LogStore::subscribe()`.
pub struct LogSubscription {
    rx: broadcast::Receiver<LogEntry>,
    scope: TokenScope,
    permit: Option<OwnedSemaphorePermit>,
}

impl LogSubscription {
    fn matches(entry: &LogEntry, scope: &TokenScope) -> bool {
        scope.allows_logs_read(entry.project_id.as_deref())
    }

    /// Receive the next matching log entry, skipping lagged messages and entries outside scope.
    pub async fn recv(&mut self) -> Option<LogEntry> {
        loop {
            match self.rx.recv().await {
                Ok(entry) => {
                    if Self::matches(&entry, &self.scope) {
                        return Some(entry);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    /// Convert into an async stream for SSE live tailing.
    pub fn into_stream(self) -> impl Stream<Item = LogEntry> {
        let scope = self.scope;
        let permit = self.permit;
        BroadcastStream::new(self.rx).filter_map(move |item| {
            let _keep_permit = &permit;
            match item {
                Ok(entry) if Self::matches(&entry, &scope) => Some(entry),
                _ => None,
            }
        })
    }
}

impl PlatformService {
    pub async fn query_logs(&self, caller: &Caller, mut q: LogQuery) -> Result<Vec<LogEntry>> {
        if !caller.scope.allows_any_logs_read() {
            return Err(FerroError::Forbidden("log read access denied".into()));
        }
        if !caller.scope.allows_host_read() {
            if let Some(req_pid) = q.project_id.as_deref() {
                if !caller.scope.allows_logs_read(Some(req_pid)) {
                    return Err(FerroError::Forbidden(format!(
                        "log access denied for project '{req_pid}'"
                    )));
                }
            } else if let Some(pid) = caller.project_id() {
                q.project_id = Some(pid.to_string());
            } else {
                let entries = self.logs.query(q).await?;
                return Ok(entries
                    .into_iter()
                    .filter(|e| caller.scope.allows_logs_read(e.project_id.as_deref()))
                    .collect());
            }
        }
        self.logs.query(q).await
    }

    pub fn subscribe_logs(&self, caller: &Caller) -> LogSubscription {
        LogSubscription {
            rx: self.logs.subscribe(),
            scope: caller.scope.clone(),
            permit: None,
        }
    }

    pub fn try_subscribe_logs(&self, caller: &Caller) -> Result<LogSubscription> {
        if !caller.scope.allows_any_logs_read() {
            return Err(FerroError::Forbidden("log read access denied".into()));
        }
        let permit = self
            .limits
            .log_sse_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| FerroError::RateLimited("live log SSE connection limit reached".into()))?;
        Ok(LogSubscription {
            rx: self.logs.subscribe(),
            scope: caller.scope.clone(),
            permit: Some(permit),
        })
    }
}

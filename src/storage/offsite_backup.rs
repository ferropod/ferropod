use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use anyhow::anyhow;
use bytes::Bytes;
use chrono::Utc;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::S3StorageConfig;
use crate::core::crypto::Crypto;
use crate::core::model::{FerroError, Result};
use crate::storage::s3_client::S3Client;

const ENC_MAGIC: &[u8; 6] = b"FPBK01";
const NONCE_LEN: usize = 12;
const GCM_TAG_LEN: usize = 16;

/// Single file entry recorded inside a remote `manifest.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OffsiteManifestEntry {
    pub rel_path: String,
    pub sha256: String,
    pub size: u64,
    pub encrypted_size: u64,
    pub object_key: String,
}

/// Content-addressed incremental backup manifest persisted remotely as `manifest.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsiteBackupManifest {
    pub version: u32,
    pub backup_id: String,
    pub created_at_ms: i64,
    pub parent_backup_id: Option<String>,
    pub file_count: usize,
    pub total_bytes: u64,
    pub uploaded_files: usize,
    pub skipped_files: usize,
    pub files: Vec<OffsiteManifestEntry>,
}

/// Summary entry returned when listing remote offsite backups.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsiteBackupSummary {
    pub backup_id: String,
    pub created_at_ms: i64,
    pub parent_backup_id: Option<String>,
    pub file_count: usize,
    pub total_bytes: u64,
    pub uploaded_files: usize,
    pub skipped_files: usize,
    pub manifest_key: String,
}

/// Result returned by [`OffsiteBackupManager::sync_snapshot`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsiteBackupReport {
    pub backup_id: String,
    pub created_at_ms: i64,
    pub parent_backup_id: Option<String>,
    pub file_count: usize,
    pub total_bytes: u64,
    pub uploaded_files: usize,
    pub skipped_files: usize,
    pub uploaded_bytes: u64,
    pub manifest_key: String,
}

/// Result returned by [`OffsiteBackupManager::restore_from_offsite`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsiteRestoreReport {
    pub backup_id: String,
    pub restored_files: Vec<String>,
    pub staged_dir: String,
}

/// Encrypted incremental offsite backup manager backed by S3-compatible object storage.
///
/// Files are encrypted client-side using a domain-separated AES-256-GCM subkey
/// (`ferropod:offsite-backup:v1:`) and uploaded content-addressed by plaintext SHA-256,
/// skipping files already present in the latest remote `manifest.json`.
#[derive(Clone)]
pub struct OffsiteBackupManager {
    client: S3Client,
    prefix: String,
    encryption_key: [u8; 32],
}

impl std::fmt::Debug for OffsiteBackupManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OffsiteBackupManager")
            .field("client", &self.client)
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl OffsiteBackupManager {
    /// Construct a new [`OffsiteBackupManager`] from an [`S3Client`], key prefix, and master key material.
    pub fn new(client: S3Client, prefix: impl Into<String>, master_key: &str) -> Result<Self> {
        let prefix = normalize_prefix(&prefix.into())?;
        let encryption_key = Crypto::derive_offsite_backup_key(master_key);
        Ok(Self {
            client,
            prefix,
            encryption_key,
        })
    }

    /// Construct from [`S3StorageConfig`] and master key material.
    pub fn from_config(cfg: &S3StorageConfig, master_key: &str) -> Result<Self> {
        let client = S3Client::from_storage_config(cfg, "offsite-backup")?;
        Self::new(client, cfg.prefix.clone(), master_key)
    }

    pub fn endpoint(&self) -> String {
        self.client.endpoint()
    }

    pub fn bucket(&self) -> &str {
        self.client.bucket()
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn prefixed(&self, rel: &str) -> String {
        if self.prefix.is_empty() {
            rel.to_string()
        } else {
            format!("{}/{rel}", self.prefix)
        }
    }

    fn manifests_prefix(&self) -> String {
        self.prefixed("manifests/")
    }

    fn manifest_key(&self, backup_id: &str) -> String {
        self.prefixed(&format!("manifests/{backup_id}/manifest.json"))
    }

    fn object_key_for_sha(&self, sha256: &str) -> String {
        self.prefixed(&format!(
            "objects/{}/{}/{}.enc",
            &sha256[0..2],
            &sha256[2..4],
            sha256
        ))
    }

    /// Encrypt and incrementally sync a local snapshot directory to remote S3 storage.
    pub async fn sync_snapshot(
        &self,
        snapshot_dir: &Path,
        label: Option<&str>,
    ) -> Result<OffsiteBackupReport> {
        let local_files = collect_snapshot_files(snapshot_dir).await?;
        if !local_files.iter().any(|(rel, _)| rel == "core.db") {
            return Err(FerroError::InvalidArgument(
                "snapshot directory does not contain core.db".into(),
            ));
        }

        // Load the latest remote manifest (if any) to deduplicate unchanged files.
        let latest_manifest = self.fetch_latest_manifest().await?;
        let parent_backup_id = latest_manifest.as_ref().map(|m| m.backup_id.clone());
        let mut known_objects: HashMap<String, (u64, u64, String)> = HashMap::new();
        if let Some(ref prev) = latest_manifest {
            for entry in &prev.files {
                known_objects.insert(
                    entry.sha256.clone(),
                    (entry.size, entry.encrypted_size, entry.object_key.clone()),
                );
            }
        }

        let now = Utc::now();
        let now_ms = now.timestamp_millis();
        let short_id = &Uuid::new_v4().simple().to_string()[..6];
        let backup_id = match label.and_then(sanitize_label) {
            Some(lbl) => format!("{}_{short_id}_{lbl}", now.format("%Y%m%d_%H%M%S_%3f")),
            None => format!("{}_{short_id}", now.format("%Y%m%d_%H%M%S_%3f")),
        };

        let mut manifest_entries = Vec::with_capacity(local_files.len());
        let mut uploaded_files = 0usize;
        let mut skipped_files = 0usize;
        let mut uploaded_bytes = 0u64;
        let mut total_bytes = 0u64;

        for (rel_path, abs_path) in local_files {
            let plaintext = tokio::fs::read(&abs_path).await.map_err(|e| {
                FerroError::Internal(anyhow!("read snapshot file '{rel_path}': {e}"))
            })?;
            let size = plaintext.len() as u64;
            let sha256 = hex::encode(Sha256::digest(&plaintext));
            total_bytes = total_bytes.saturating_add(size);

            if let Some(&(known_size, enc_size, ref existing_key)) = known_objects.get(&sha256) {
                if known_size == size {
                    skipped_files += 1;
                    manifest_entries.push(OffsiteManifestEntry {
                        rel_path,
                        sha256,
                        size,
                        encrypted_size: enc_size,
                        object_key: existing_key.clone(),
                    });
                    continue;
                }
            }

            let object_key = self.object_key_for_sha(&sha256);
            let encrypted_blob =
                encrypt_offsite_payload(&self.encryption_key, &plaintext, &sha256)?;
            let encrypted_size = encrypted_blob.len() as u64;
            self.client
                .put_object(
                    &object_key,
                    Bytes::from(encrypted_blob),
                    "application/octet-stream",
                )
                .await?;

            uploaded_files += 1;
            uploaded_bytes = uploaded_bytes.saturating_add(encrypted_size);
            known_objects.insert(sha256.clone(), (size, encrypted_size, object_key.clone()));
            manifest_entries.push(OffsiteManifestEntry {
                rel_path,
                sha256,
                size,
                encrypted_size,
                object_key,
            });
        }

        let manifest = OffsiteBackupManifest {
            version: 1,
            backup_id: backup_id.clone(),
            created_at_ms: now_ms,
            parent_backup_id: parent_backup_id.clone(),
            file_count: manifest_entries.len(),
            total_bytes,
            uploaded_files,
            skipped_files,
            files: manifest_entries,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|e| FerroError::Internal(anyhow!("serialize offsite manifest: {e}")))?;
        let manifest_key = self.manifest_key(&backup_id);
        self.client
            .put_object(
                &manifest_key,
                Bytes::from(manifest_bytes),
                "application/json",
            )
            .await?;

        Ok(OffsiteBackupReport {
            backup_id,
            created_at_ms: now_ms,
            parent_backup_id,
            file_count: manifest.file_count,
            total_bytes,
            uploaded_files,
            skipped_files,
            uploaded_bytes,
            manifest_key,
        })
    }

    /// List remote offsite backups sorted newest first.
    pub async fn list_backups(&self) -> Result<Vec<OffsiteBackupSummary>> {
        let prefix = self.manifests_prefix();
        let entries = self.client.list_all_objects(Some(&prefix)).await?;
        let mut summaries = Vec::new();
        for obj in entries {
            if !obj.key.ends_with("/manifest.json") {
                continue;
            }
            let Some(raw) = self.client.get_object_bytes(&obj.key).await? else {
                continue;
            };
            let manifest: OffsiteBackupManifest = serde_json::from_slice(&raw).map_err(|e| {
                FerroError::Internal(anyhow!("parse offsite manifest '{}': {e}", obj.key))
            })?;
            summaries.push(OffsiteBackupSummary {
                backup_id: manifest.backup_id,
                created_at_ms: manifest.created_at_ms,
                parent_backup_id: manifest.parent_backup_id,
                file_count: manifest.file_count,
                total_bytes: manifest.total_bytes,
                uploaded_files: manifest.uploaded_files,
                skipped_files: manifest.skipped_files,
                manifest_key: obj.key,
            });
        }
        summaries.sort_by(|a, b| {
            b.created_at_ms
                .cmp(&a.created_at_ms)
                .then_with(|| b.backup_id.cmp(&a.backup_id))
        });
        Ok(summaries)
    }

    /// Fetch and parse a remote manifest by `backup_id`.
    pub async fn get_manifest(&self, backup_id: &str) -> Result<Option<OffsiteBackupManifest>> {
        validate_backup_id(backup_id)?;
        let key = self.manifest_key(backup_id);
        let Some(raw) = self.client.get_object_bytes(&key).await? else {
            return Ok(None);
        };
        let manifest: OffsiteBackupManifest = serde_json::from_slice(&raw)
            .map_err(|e| FerroError::Internal(anyhow!("parse offsite manifest '{key}': {e}")))?;
        Ok(Some(manifest))
    }

    async fn fetch_latest_manifest(&self) -> Result<Option<OffsiteBackupManifest>> {
        let prefix = self.manifests_prefix();
        let entries = self.client.list_all_objects(Some(&prefix)).await?;
        let mut manifest_keys: Vec<String> = entries
            .into_iter()
            .filter(|e| e.key.ends_with("/manifest.json"))
            .map(|e| e.key)
            .collect();
        if manifest_keys.is_empty() {
            return Ok(None);
        }
        manifest_keys.sort();
        let latest_key = manifest_keys.pop().expect("non-empty checked above");
        let Some(raw) = self.client.get_object_bytes(&latest_key).await? else {
            return Ok(None);
        };
        let manifest: OffsiteBackupManifest = serde_json::from_slice(&raw).map_err(|e| {
            FerroError::Internal(anyhow!("parse latest offsite manifest '{latest_key}': {e}"))
        })?;
        Ok(Some(manifest))
    }

    /// Download, decrypt, verify SHA-256 fail-closed, and stage a remote backup into `<data_dir>/.pending_restore`.
    ///
    /// If `backup_id` is `None` or `"latest"`, restores the most recent remote backup.
    pub async fn restore_from_offsite(
        &self,
        backup_id: Option<&str>,
        data_dir: &Path,
    ) -> Result<OffsiteRestoreReport> {
        let manifest = match backup_id
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "latest")
        {
            Some(id) => self
                .get_manifest(id)
                .await?
                .ok_or_else(|| FerroError::NotFound(format!("offsite backup '{id}' not found")))?,
            None => self
                .fetch_latest_manifest()
                .await?
                .ok_or_else(|| FerroError::NotFound("no offsite backups found".into()))?,
        };

        validate_manifest_for_restore(&manifest)?;

        let tmp_root = data_dir.join(".tmp");
        tokio::fs::create_dir_all(&tmp_root)
            .await
            .map_err(|e| FerroError::Internal(anyhow!("create offsite tmp dir: {e}")))?;
        let tmp_stage = tmp_root.join(format!("offsite_restore_{}", Uuid::new_v4().simple()));
        tokio::fs::create_dir_all(&tmp_stage)
            .await
            .map_err(|e| FerroError::Internal(anyhow!("create offsite stage dir: {e}")))?;

        let stage_res: Result<Vec<String>> = async {
            let mut restored_files = Vec::with_capacity(manifest.files.len());
            for entry in &manifest.files {
                let ciphertext = self
                    .client
                    .get_object_bytes(&entry.object_key)
                    .await?
                    .ok_or_else(|| {
                        FerroError::NotFound(format!(
                            "offsite backup object '{}' missing for '{}'",
                            entry.object_key, entry.rel_path
                        ))
                    })?;

                let plaintext =
                    decrypt_offsite_payload(&self.encryption_key, &ciphertext, &entry.sha256)?;

                if plaintext.len() as u64 != entry.size {
                    return Err(FerroError::InvalidArgument(format!(
                        "offsite backup size mismatch for '{}' (expected {}, got {})",
                        entry.rel_path,
                        entry.size,
                        plaintext.len()
                    )));
                }
                let actual_sha = hex::encode(Sha256::digest(&plaintext));
                if actual_sha != entry.sha256 {
                    return Err(FerroError::InvalidArgument(format!(
                        "offsite backup sha256 mismatch for '{}' (expected {}, got {actual_sha})",
                        entry.rel_path, entry.sha256
                    )));
                }

                let dest_path = tmp_stage.join(&entry.rel_path);
                if let Some(parent) = dest_path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(|e| {
                        FerroError::Internal(anyhow!("create stage parent dir: {e}"))
                    })?;
                }
                tokio::fs::write(&dest_path, &plaintext)
                    .await
                    .map_err(|e| {
                        FerroError::Internal(anyhow!(
                            "write staged restore file '{}': {e}",
                            entry.rel_path
                        ))
                    })?;
                restored_files.push(entry.rel_path.clone());
            }
            Ok(restored_files)
        }
        .await;

        let restored_files = match stage_res {
            Ok(files) => files,
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&tmp_stage).await;
                return Err(e);
            }
        };

        let pending_dir = data_dir.join(".pending_restore");
        match tokio::fs::symlink_metadata(&pending_dir).await {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    let _ = tokio::fs::remove_dir_all(&tmp_stage).await;
                    return Err(FerroError::InvalidArgument(
                        "refusing to replace symlinked .pending_restore".into(),
                    ));
                }
                if meta.is_dir() {
                    tokio::fs::remove_dir_all(&pending_dir).await.map_err(|e| {
                        FerroError::Internal(anyhow!("clear existing .pending_restore dir: {e}"))
                    })?;
                } else {
                    tokio::fs::remove_file(&pending_dir).await.map_err(|e| {
                        FerroError::Internal(anyhow!("clear existing .pending_restore file: {e}"))
                    })?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&tmp_stage).await;
                return Err(FerroError::Internal(anyhow!(
                    "inspect .pending_restore: {e}"
                )));
            }
        }

        if let Err(e) = tokio::fs::rename(&tmp_stage, &pending_dir).await {
            let _ = tokio::fs::remove_dir_all(&tmp_stage).await;
            return Err(FerroError::Internal(anyhow!(
                "promote staged restore to .pending_restore: {e}"
            )));
        }

        Ok(OffsiteRestoreReport {
            backup_id: manifest.backup_id,
            restored_files,
            staged_dir: pending_dir.to_string_lossy().to_string(),
        })
    }
}

fn encrypt_offsite_payload(key: &[u8; 32], plaintext: &[u8], sha256_aad: &str) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new_from_slice(key)
        .map_err(|e| FerroError::Internal(anyhow!("offsite aes key init failed: {e}")))?;
    let mut nonce_bytes = [0u8; NONCE_LEN];
    rand::thread_rng().fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);
    let ciphertext = cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad: sha256_aad.as_bytes(),
            },
        )
        .map_err(|e| FerroError::Internal(anyhow!("offsite encrypt failed: {e}")))?;

    let mut out = Vec::with_capacity(ENC_MAGIC.len() + NONCE_LEN + ciphertext.len());
    out.extend_from_slice(ENC_MAGIC);
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

fn decrypt_offsite_payload(key: &[u8; 32], blob: &[u8], sha256_aad: &str) -> Result<Vec<u8>> {
    if blob.len() < ENC_MAGIC.len() + NONCE_LEN + GCM_TAG_LEN {
        return Err(FerroError::InvalidArgument(
            "offsite backup ciphertext truncated".into(),
        ));
    }
    if &blob[..ENC_MAGIC.len()] != ENC_MAGIC {
        return Err(FerroError::InvalidArgument(
            "invalid offsite backup ciphertext magic header".into(),
        ));
    }
    let nonce = Nonce::from_slice(&blob[ENC_MAGIC.len()..ENC_MAGIC.len() + NONCE_LEN]);
    let ciphertext = &blob[ENC_MAGIC.len() + NONCE_LEN..];
    let cipher = Aes256Gcm::new_from_slice(key)
        .map_err(|e| FerroError::Internal(anyhow!("offsite aes key init failed: {e}")))?;
    cipher
        .decrypt(
            nonce,
            Payload {
                msg: ciphertext,
                aad: sha256_aad.as_bytes(),
            },
        )
        .map_err(|_| {
            FerroError::InvalidArgument(
                "offsite backup decryption failed: authentication tag mismatch".into(),
            )
        })
}

fn normalize_prefix(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.contains('\0')
        || trimmed.contains('\\')
        || trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid offsite backup prefix '{raw}'"
        )));
    }
    Ok(trimmed.to_string())
}

fn sanitize_label(raw: &str) -> Option<String> {
    let clean: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(32)
        .collect();
    if clean.is_empty() {
        None
    } else {
        Some(clean)
    }
}

fn validate_backup_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id == "."
        || id == ".."
        || id.contains('/')
        || id.contains('\\')
        || id.contains("..")
        || id.contains('\0')
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid offsite backup id '{id}'"
        )));
    }
    Ok(())
}

fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_allowed_db_filename(file: &str, expected_base: &str) -> bool {
    file == expected_base
        || file == format!("{expected_base}-wal")
        || file == format!("{expected_base}-log")
        || file == format!("{expected_base}-shm")
}

fn validate_restore_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel.contains('\0')
        || rel
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid offsite manifest path '{rel}'"
        )));
    }
    let parts: Vec<&str> = rel.split('/').collect();
    let valid = match parts.as_slice() {
        [file] => {
            is_allowed_db_filename(file, "core.db")
                || is_allowed_db_filename(file, "kv.db")
                || is_allowed_db_filename(file, "queue.db")
                || is_allowed_db_filename(file, "search.db")
                || is_allowed_db_filename(file, "actors.db")
        }
        ["dbs", file] => {
            let db_name = file
                .strip_suffix("-wal")
                .or_else(|| file.strip_suffix("-log"))
                .or_else(|| file.strip_suffix("-shm"))
                .unwrap_or(file);
            let stem = db_name.strip_suffix(".db").unwrap_or("");
            !stem.is_empty()
                && stem
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        }
        ["search", idx_id, file] => {
            !idx_id.is_empty()
                && idx_id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                && !file.is_empty()
                && !file.ends_with(".lock")
                && !file.ends_with(".tmp")
        }
        _ => false,
    };
    if !valid {
        return Err(FerroError::InvalidArgument(format!(
            "disallowed offsite manifest restore path '{rel}'"
        )));
    }
    Ok(())
}

fn validate_manifest_for_restore(manifest: &OffsiteBackupManifest) -> Result<()> {
    if manifest.version != 1 {
        return Err(FerroError::InvalidArgument(format!(
            "unsupported offsite manifest version {}",
            manifest.version
        )));
    }
    validate_backup_id(&manifest.backup_id)?;
    let mut seen_paths = HashSet::with_capacity(manifest.files.len());
    let mut has_core = false;
    for entry in &manifest.files {
        validate_restore_rel_path(&entry.rel_path)?;
        if !seen_paths.insert(entry.rel_path.as_str()) {
            return Err(FerroError::InvalidArgument(format!(
                "duplicate path '{}' in offsite manifest",
                entry.rel_path
            )));
        }
        if !is_valid_sha256_hex(&entry.sha256) {
            return Err(FerroError::InvalidArgument(format!(
                "invalid sha256 digest in offsite manifest for '{}'",
                entry.rel_path
            )));
        }
        if entry.object_key.is_empty()
            || entry.object_key.contains("..")
            || entry.object_key.contains('\0')
        {
            return Err(FerroError::InvalidArgument(format!(
                "invalid object key in offsite manifest for '{}'",
                entry.rel_path
            )));
        }
        if entry.rel_path == "core.db" {
            has_core = true;
        }
    }
    if !has_core {
        return Err(FerroError::InvalidArgument(
            "offsite manifest does not contain core.db".into(),
        ));
    }
    Ok(())
}

async fn collect_snapshot_files(snapshot_dir: &Path) -> Result<Vec<(String, PathBuf)>> {
    let root_meta = tokio::fs::symlink_metadata(snapshot_dir)
        .await
        .map_err(|_| FerroError::InvalidArgument("snapshot directory does not exist".into()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(FerroError::InvalidArgument(
            "snapshot path must be a regular directory (symlinks prohibited)".into(),
        ));
    }

    let mut out = Vec::new();
    let mut stack = vec![(snapshot_dir.to_path_buf(), String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        let mut rd = tokio::fs::read_dir(&dir)
            .await
            .map_err(|e| FerroError::Internal(anyhow!("read snapshot dir: {e}")))?;
        while let Some(entry) = rd
            .next_entry()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("iter snapshot dir: {e}")))?
        {
            let path = entry.path();
            let meta = tokio::fs::symlink_metadata(&path)
                .await
                .map_err(|e| FerroError::Internal(anyhow!("stat snapshot entry: {e}")))?;
            if meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(format!(
                    "snapshot directory contains prohibited symlink '{}'",
                    entry.file_name().to_string_lossy()
                )));
            }
            let fname = entry.file_name().to_string_lossy().to_string();
            let rel = if prefix.is_empty() {
                fname.clone()
            } else {
                format!("{prefix}/{fname}")
            };
            if meta.is_dir() {
                stack.push((path, rel));
            } else if meta.is_file() {
                if fname.ends_with(".lock") || fname.ends_with(".tmp") {
                    continue;
                }
                validate_restore_rel_path(&rel)?;
                out.push((rel, path));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

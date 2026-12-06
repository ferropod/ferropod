use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use chrono::Utc;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio_util::io::ReaderStream;
use tracing::warn;
use uuid::Uuid;

use crate::config::S3StorageConfig;
use crate::core::model::{
    BucketMeta, BucketOpts, ByteRange, ByteStream, FerroError, ObjectMeta, Result,
};
use crate::core::traits::{BlobMetaStore, ObjectStore};
use crate::storage::blob_fs::FsBlobStore;
use crate::storage::s3_client::S3Client;

const CHUNK_SIZE: usize = 64 * 1024;
const BLOB_LOCK_SHARDS: usize = 64;

/// Opt-in external S3 / R2 / MinIO `ObjectStore` adapter backed by `BlobMetaStore` metadata
/// and content-addressed objects stored at `<prefix>/blobs/<h0>/<h1>/<sha256>`.
#[derive(Clone)]
pub struct S3BlobStore {
    client: S3Client,
    prefix: String,
    tmp_dir: PathBuf,
    meta: Arc<dyn BlobMetaStore>,
    gc_grace_secs: i64,
    path_locks: Arc<[Mutex<()>; BLOB_LOCK_SHARDS]>,
}

impl S3BlobStore {
    /// Construct an [`S3BlobStore`] from an initialized [`S3Client`], key prefix, temp spool dir, and [`BlobMetaStore`].
    pub fn new(
        client: S3Client,
        prefix: impl Into<String>,
        tmp_dir: PathBuf,
        meta: Arc<dyn BlobMetaStore>,
        gc_grace_secs: i64,
    ) -> Result<Self> {
        let prefix = normalize_prefix(&prefix.into())?;
        std::fs::create_dir_all(&tmp_dir)
            .map_err(|e| FerroError::Internal(anyhow!("failed to create s3 blob tmp dir: {e}")))?;
        let path_locks = Arc::new(std::array::from_fn(|_| Mutex::new(())));
        Ok(Self {
            client,
            prefix,
            tmp_dir,
            meta,
            gc_grace_secs,
            path_locks,
        })
    }

    /// Construct an [`S3BlobStore`] from [`S3StorageConfig`].
    pub fn from_config(
        cfg: &S3StorageConfig,
        tmp_dir: PathBuf,
        meta: Arc<dyn BlobMetaStore>,
        gc_grace_secs: i64,
    ) -> Result<Self> {
        let client = S3Client::from_storage_config(cfg, "s3-backend")?;
        Self::new(client, cfg.prefix.clone(), tmp_dir, meta, gc_grace_secs)
    }

    /// Return the S3 object key for a content-addressed `rel_path` (`<h0>/<h1>/<sha256>`).
    pub fn s3_key(&self, rel_path: &str) -> String {
        if self.prefix.is_empty() {
            format!("blobs/{rel_path}")
        } else {
            format!("{}/blobs/{rel_path}", self.prefix)
        }
    }

    fn path_lock(&self, rel_path: &str) -> &Mutex<()> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        rel_path.hash(&mut hasher);
        let idx = (hasher.finish() as usize) % BLOB_LOCK_SHARDS;
        &self.path_locks[idx]
    }

    fn validate_bucket_name(name: &str) -> Result<()> {
        if name.is_empty()
            || name.len() > 128
            || name == "."
            || name == ".."
            || name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        {
            return Err(FerroError::InvalidArgument(format!(
                "invalid bucket name '{name}'"
            )));
        }
        Ok(())
    }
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
            "invalid S3 prefix '{raw}'"
        )));
    }
    Ok(trimmed.to_string())
}

#[async_trait]
impl ObjectStore for S3BlobStore {
    async fn create_bucket_with_opts(&self, name: &str, opts: BucketOpts) -> Result<BucketMeta> {
        Self::validate_bucket_name(name)?;
        self.meta.create_bucket_with_opts(name, opts).await
    }

    async fn update_bucket(&self, meta: &BucketMeta) -> Result<()> {
        Self::validate_bucket_name(&meta.name)?;
        self.meta.update_bucket(meta).await
    }

    async fn get_bucket(&self, name: &str) -> Result<Option<BucketMeta>> {
        self.meta.get_bucket(name).await
    }

    async fn list_buckets(&self) -> Result<Vec<BucketMeta>> {
        self.meta.list_buckets().await
    }

    async fn set_bucket_public(&self, name: &str, public_read: bool) -> Result<()> {
        self.meta.set_bucket_public(name, public_read).await
    }

    async fn delete_bucket(&self, name: &str) -> Result<()> {
        if self.meta.get_bucket(name).await?.is_none() {
            return Err(FerroError::NotFound(format!("bucket '{name}'")));
        }
        loop {
            let batch = self.meta.list_objects_meta(name, None, 200).await?;
            if batch.is_empty() {
                break;
            }
            for obj in batch {
                self.meta
                    .delete_object_meta(name, &obj.key, self.gc_grace_secs)
                    .await?;
            }
        }
        self.meta.delete_bucket(name).await
    }

    async fn total_bucket_bytes(&self, bucket: &str) -> Result<u64> {
        self.meta.total_bucket_bytes(bucket).await
    }

    async fn put_stream(
        &self,
        bucket: &str,
        key: &str,
        mut stream: ByteStream,
        content_type: &str,
        custom_meta: Option<String>,
    ) -> Result<ObjectMeta> {
        Self::validate_bucket_name(bucket)?;
        let key_norm = FsBlobStore::validate_object_key(key)?;
        if self.meta.get_bucket(bucket).await?.is_none() {
            return Err(FerroError::NotFound(format!("bucket '{bucket}'")));
        }

        let tmp_path = self
            .tmp_dir
            .join(format!("s3_upload_{}", Uuid::new_v4().simple()));
        let mut tmp_file = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| FerroError::Internal(anyhow!("create s3 temp blob: {e}")))?;

        let mut hasher = Sha256::new();
        let mut total_size = 0u64;

        let spool_res: std::result::Result<(), FerroError> = async {
            while let Some(chunk) = stream.next().await {
                let data =
                    chunk.map_err(|e| FerroError::Internal(anyhow!("read body stream: {e}")))?;
                total_size += data.len() as u64;
                hasher.update(&data);
                tmp_file
                    .write_all(&data)
                    .await
                    .map_err(|e| FerroError::Internal(anyhow!("write s3 temp blob: {e}")))?;
            }
            tmp_file
                .flush()
                .await
                .map_err(|e| FerroError::Internal(anyhow!("flush s3 temp blob: {e}")))?;
            tmp_file
                .sync_data()
                .await
                .map_err(|e| FerroError::Internal(anyhow!("sync s3 temp blob: {e}")))?;
            Ok(())
        }
        .await;

        if let Err(e) = spool_res {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(e);
        }
        drop(tmp_file);

        let sha_hex = hex::encode(hasher.finalize());
        let rel_path = format!("{}/{}/{}", &sha_hex[0..2], &sha_hex[2..4], sha_hex);
        let s3_key = self.s3_key(&rel_path);

        let upload_res: Result<()> = {
            let _path_guard = self.path_lock(&rel_path).lock().await;
            let already_present = match self.client.head_object(&s3_key).await? {
                Some(head) => head.content_length == Some(total_size),
                None => false,
            };
            if !already_present {
                let file = tokio::fs::File::open(&tmp_path)
                    .await
                    .map_err(|e| FerroError::Internal(anyhow!("reopen s3 temp blob: {e}")))?;
                let body_stream: ByteStream =
                    Box::pin(ReaderStream::with_capacity(file, CHUNK_SIZE));
                self.client
                    .put_object_stream(&s3_key, body_stream, total_size, &sha_hex, content_type)
                    .await?;
            }
            Ok(())
        };

        let _ = tokio::fs::remove_file(&tmp_path).await;
        upload_res?;

        let meta = ObjectMeta {
            bucket: bucket.to_string(),
            key: key_norm,
            sha256: sha_hex,
            blob_path: rel_path.clone(),
            size: total_size,
            content_type: content_type.to_string(),
            custom_meta,
            updated_at: Utc::now().timestamp(),
        };

        if let Err(e) = self
            .meta
            .upsert_object_meta(meta.clone(), self.gc_grace_secs)
            .await
        {
            let _ = self
                .meta
                .schedule_orphan_gc(&rel_path, self.gc_grace_secs)
                .await;
            return Err(e);
        }
        Ok(meta)
    }

    async fn head(&self, bucket: &str, key: &str) -> Result<Option<ObjectMeta>> {
        let key_norm = FsBlobStore::validate_object_key(key)?;
        self.meta.get_object_meta(bucket, &key_norm).await
    }

    async fn open_stream_for_meta(
        &self,
        meta: ObjectMeta,
        range: Option<ByteRange>,
    ) -> Result<(ObjectMeta, ByteStream, u64, Option<(u64, u64)>)> {
        let (effective_range, expected_len, range_tuple) = if let Some(r) = range {
            if meta.size == 0 || r.start >= meta.size {
                return Err(FerroError::InvalidArgument(
                    "requested range not satisfiable".into(),
                ));
            }
            let end = r.end.unwrap_or(meta.size - 1).min(meta.size - 1);
            if end < r.start {
                return Err(FerroError::InvalidArgument(
                    "requested range end precedes start".into(),
                ));
            }
            let len = end - r.start + 1;
            (
                Some(ByteRange {
                    start: r.start,
                    end: Some(end),
                }),
                len,
                Some((r.start, end)),
            )
        } else {
            (None, meta.size, None)
        };

        let s3_key = self.s3_key(&meta.blob_path);
        let Some(resp) = self.client.get_object(&s3_key, effective_range).await? else {
            return Err(FerroError::Internal(anyhow!(
                "s3 blob '{}' missing for {}/{}",
                meta.blob_path,
                meta.bucket,
                meta.key
            )));
        };

        Ok((meta, resp.stream, expected_len, range_tuple))
    }

    async fn get_stream(
        &self,
        bucket: &str,
        key: &str,
        range: Option<ByteRange>,
    ) -> Result<Option<(ObjectMeta, ByteStream, u64, Option<(u64, u64)>)>> {
        let key_norm = FsBlobStore::validate_object_key(key)?;
        let Some(meta) = self.meta.get_object_meta(bucket, &key_norm).await? else {
            return Ok(None);
        };
        Ok(Some(self.open_stream_for_meta(meta, range).await?))
    }

    async fn delete(&self, bucket: &str, key: &str) -> Result<bool> {
        let key_norm = FsBlobStore::validate_object_key(key)?;
        self.meta
            .delete_object_meta(bucket, &key_norm, self.gc_grace_secs)
            .await
    }

    async fn list(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ObjectMeta>> {
        self.meta.list_objects_meta(bucket, prefix, limit).await
    }

    async fn list_page(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectMeta>, Option<String>)> {
        self.meta
            .list_objects_meta_page(bucket, prefix, cursor, limit)
            .await
    }

    async fn run_gc_batch(&self, limit: usize) -> Result<u64> {
        let now = Utc::now().timestamp();
        let due = self.meta.list_due_blob_gc(now, limit).await?;
        let mut removed = 0u64;
        for rel_path in due {
            let _path_guard = self.path_lock(&rel_path).lock().await;
            if self.meta.claim_blob_gc_delete(&rel_path).await? {
                let s3_key = self.s3_key(&rel_path);
                match self.client.delete_object(&s3_key).await {
                    Ok(_) => {
                        removed += 1;
                    }
                    Err(e) => {
                        warn!(s3_key = %s3_key, error = %e, "S3 GC delete failed; rescheduling");
                        let _ = self
                            .meta
                            .schedule_orphan_gc(&rel_path, self.gc_grace_secs)
                            .await;
                    }
                }
            }
        }
        Ok(removed)
    }
}

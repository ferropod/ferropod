use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::anyhow;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tracing::{debug, warn};
use turso::Builder;
use uuid::Uuid;

use crate::config::PitrConfig;
use crate::core::model::{FerroError, Result};

const WAL_HEADER_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;
const WAL_MAGIC_LE: u32 = 0x377f_0682;
const WAL_MAGIC_BE: u32 = 0x377f_0683;
const WAL_FILE_FORMAT: u32 = 3_007_000;

const MVCC_LOG_MAGIC: u32 = 0x4C4D_4C32; // "LML2" in LE
const MVCC_LOG_VERSION_V2: u8 = 2;
const MVCC_LOG_VERSION_V3: u8 = 3;
const MVCC_LOG_HDR_SIZE: usize = 56;
const MVCC_FRAME_MAGIC: u32 = 0x5854_564D; // "MVTX" in LE
const MVCC_EXT_FRAME_MAGIC: u32 = 0x5845_564D; // "MVEX" in LE
const MVCC_END_MAGIC: u32 = 0x4554_564D; // "MVTE" in LE
const MVCC_TX_HDR_SIZE: usize = 24;
const MVCC_TX_EXT_HDR_SIZE: usize = 40;
const MVCC_TX_TRAILER_SIZE: usize = 8;

const SYSTEM_DBS: &[&str] = &["core.db", "kv.db", "queue.db", "search.db", "actors.db"];

/// Castagnoli CRC32C lookup table (reflected polynomial `0x82F63B78`).
const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Compute chained Castagnoli CRC32C matching Turso MVCC logical log checksums.
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    let mut c = !crc;
    for &b in data {
        c = CRC32C_TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// Journal flavor observed for a tracked Turso database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DbJournalKind {
    Wal,
    Mvcc,
    None,
}

/// Entry persisted in `<pitr_dir>/<db_key>/index.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PitrIndexEntry {
    Base {
        id: String,
        ts_ms: i64,
        file: String,
        sha256: String,
        size_bytes: u64,
        generation_id: u64,
        mode: DbJournalKind,
        #[serde(default)]
        wal_salt1: Option<u32>,
        #[serde(default)]
        wal_salt2: Option<u32>,
        #[serde(default)]
        wal_checkpoint_seq: Option<u32>,
        #[serde(default)]
        wal_page_size: Option<u32>,
        #[serde(default)]
        wal_magic: Option<u32>,
        #[serde(default)]
        wal_frame_watermark: u64,
        #[serde(default)]
        mvcc_salt: Option<u64>,
        #[serde(default)]
        mvcc_offset_watermark: u64,
    },
    WalSegment {
        id: String,
        base_id: String,
        generation_id: u64,
        ts_ms: i64,
        file: String,
        sha256: String,
        size_bytes: u64,
        page_size: u32,
        wal_magic: u32,
        salt1: u32,
        salt2: u32,
        checkpoint_seq: u32,
        start_frame: u64,
        end_frame: u64,
        frame_count: u64,
        commit_count: u64,
        header_hex: String,
    },
    MvccSegment {
        id: String,
        base_id: String,
        generation_id: u64,
        ts_ms: i64,
        file: String,
        sha256: String,
        size_bytes: u64,
        log_salt: u64,
        start_offset: u64,
        end_offset: u64,
        tx_count: u64,
        min_commit_ts: u64,
        max_commit_ts: u64,
        header_hex: String,
    },
    Rollover {
        ts_ms: i64,
        from_generation: u64,
        to_generation: u64,
        reason: String,
    },
}

/// Summary of a single tracked database's PITR archive state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PitrDbStatus {
    pub db_key: String,
    pub base_count: usize,
    pub wal_segment_count: usize,
    pub mvcc_segment_count: usize,
    pub rollover_count: usize,
    pub earliest_ts_ms: Option<i64>,
    pub latest_ts_ms: Option<i64>,
    pub total_bytes: u64,
    pub current_generation: Option<u64>,
}

/// Overall PITR status returned by REST API and CLI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PitrStatus {
    pub enabled: bool,
    pub pitr_dir: String,
    pub interval_secs: u64,
    pub retention_hours: u64,
    pub tracked_dbs: usize,
    pub databases: Vec<PitrDbStatus>,
}

/// A single recoverable point-in-time entry (base snapshot or archived segment).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PitrRecoveryPoint {
    pub db_key: String,
    pub kind: String,
    pub id: String,
    pub ts_ms: i64,
    pub generation_id: u64,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frame_range: Option<(u64, u64)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_count: Option<u64>,
}

/// Summary returned after an archive pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PitrArchiveSummary {
    pub scanned_dbs: usize,
    pub bases_captured: usize,
    pub wal_segments_archived: usize,
    pub mvcc_segments_archived: usize,
    pub rollovers_recorded: usize,
    pub frames_archived: u64,
    pub mvcc_txs_archived: u64,
    pub bytes_archived: u64,
    pub ts_ms: i64,
}

/// Summary returned after a retention pruning pass.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PitrPruneSummary {
    pub scanned_dbs: usize,
    pub pruned_bases: usize,
    pub pruned_segments: usize,
    pub compacted_bases: usize,
    pub retained_bases: usize,
    pub retained_segments: usize,
    pub bytes_freed: u64,
}

/// Result of restoring a database to a historical timestamp.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PitrRestoreOutcome {
    pub db_key: String,
    pub target_ts_ms: i64,
    pub base_id: String,
    pub base_ts_ms: i64,
    pub applied_wal_segments: usize,
    pub applied_mvcc_segments: usize,
    pub effective_ts_ms: i64,
    pub out_path: String,
    pub integrity_check: String,
}

#[derive(Debug, Clone)]
pub struct WalHeaderInfo {
    pub magic: u32,
    pub file_format: u32,
    pub page_size: u32,
    pub checkpoint_seq: u32,
    pub salt_1: u32,
    pub salt_2: u32,
    pub checksum_1: u32,
    pub checksum_2: u32,
    pub raw: [u8; WAL_HEADER_SIZE],
}

#[derive(Debug, Clone)]
pub struct ParsedWalScan {
    pub header: WalHeaderInfo,
    pub committed_frames: u64,
    pub commit_frame_indices: Vec<u64>,
}

#[derive(Debug, Clone)]
pub struct MvccLogHeaderInfo {
    pub version: u8,
    pub salt: u64,
    pub raw: [u8; MVCC_LOG_HDR_SIZE],
}

#[derive(Debug, Clone)]
pub struct ParsedMvccFrame {
    pub start_offset: u64,
    pub end_offset: u64,
    pub commit_ts: u64,
}

#[derive(Debug, Clone)]
pub struct ParsedMvccScan {
    pub header: MvccLogHeaderInfo,
    pub valid_end: u64,
    pub frames: Vec<ParsedMvccFrame>,
}

/// Validate and normalize a database key (`core.db`, `kv.db`, `queue.db`, `search.db`, `actors.db`, or `dbs/<id>.db`).
pub fn normalize_db_key(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    match trimmed {
        "core" | "core.db" => Ok("core.db".to_string()),
        "kv" | "kv.db" => Ok("kv.db".to_string()),
        "queue" | "queue.db" => Ok("queue.db".to_string()),
        "search" | "search.db" => Ok("search.db".to_string()),
        "actors" | "actors.db" => Ok("actors.db".to_string()),
        _ => {
            let rest = trimmed.strip_prefix("dbs/").ok_or_else(|| {
                FerroError::InvalidArgument(format!("invalid PITR db_key '{raw}'"))
            })?;
            let id = rest.strip_suffix(".db").unwrap_or(rest);
            if !is_valid_user_db_id(id) {
                return Err(FerroError::InvalidArgument(format!(
                    "invalid user database id in db_key '{raw}'"
                )));
            }
            Ok(format!("dbs/{id}.db"))
        }
    }
}

fn is_valid_user_db_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn validate_archive_filename(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
        || name.contains("..")
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid PITR archive filename '{name}'"
        )));
    }
    Ok(())
}

fn ensure_not_symlink(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(FerroError::InvalidArgument(format!(
            "refusing to follow symlink at {}",
            path.display()
        ))),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(FerroError::Internal(anyhow!(
            "stat {}: {e}",
            path.display()
        ))),
    }
}

fn ensure_regular_file_not_symlink(path: &Path) -> Result<()> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            FerroError::NotFound(format!("file not found: {}", path.display()))
        }
        _ => FerroError::Internal(anyhow!("stat {}: {e}", path.display())),
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(FerroError::InvalidArgument(format!(
            "expected regular non-symlink file at {}",
            path.display()
        )));
    }
    Ok(())
}

fn sha256_bytes(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn sha256_file(path: &Path) -> Result<(String, u64)> {
    use std::io::Read;
    ensure_regular_file_not_symlink(path)?;
    let mut f = std::fs::File::open(path)
        .map_err(|e| FerroError::Internal(anyhow!("open {}: {e}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| FerroError::Internal(anyhow!("read {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), total))
}

/// SQLite WAL rolling checksum over an 8-byte-aligned slice.
pub fn checksum_wal(buf: &[u8], input: (u32, u32), big_endian_words: bool) -> (u32, u32) {
    let mut s0 = input.0;
    let mut s1 = input.1;
    for chunk in buf.as_chunks::<8>().0 {
        let (v0, v1) = if big_endian_words {
            (
                u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]),
                u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]),
            )
        } else {
            (
                u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]),
                u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]),
            )
        };
        s0 = s0.wrapping_add(v0.wrapping_add(s1));
        s1 = s1.wrapping_add(v1.wrapping_add(s0));
    }
    (s0, s1)
}

/// Parse and checksum-validate a 32-byte SQLite WAL header.
pub fn parse_wal_header(bytes: &[u8]) -> Result<Option<WalHeaderInfo>> {
    if bytes.len() < WAL_HEADER_SIZE {
        return Ok(None);
    }
    let raw: [u8; WAL_HEADER_SIZE] = bytes[..WAL_HEADER_SIZE].try_into().expect("32 bytes");
    if raw.iter().all(|b| *b == 0) {
        return Ok(None);
    }
    let magic = u32::from_be_bytes(raw[0..4].try_into().unwrap());
    if magic != WAL_MAGIC_LE && magic != WAL_MAGIC_BE {
        return Ok(None);
    }
    let file_format = u32::from_be_bytes(raw[4..8].try_into().unwrap());
    if file_format != WAL_FILE_FORMAT {
        return Ok(None);
    }
    let page_size = u32::from_be_bytes(raw[8..12].try_into().unwrap());
    if !page_size.is_power_of_two() || !(512..=65_536).contains(&page_size) {
        return Ok(None);
    }
    let checkpoint_seq = u32::from_be_bytes(raw[12..16].try_into().unwrap());
    let salt_1 = u32::from_be_bytes(raw[16..20].try_into().unwrap());
    let salt_2 = u32::from_be_bytes(raw[20..24].try_into().unwrap());
    let checksum_1 = u32::from_be_bytes(raw[24..28].try_into().unwrap());
    let checksum_2 = u32::from_be_bytes(raw[28..32].try_into().unwrap());

    let big_endian_words = (magic & 1) != 0;
    let calc = checksum_wal(&raw[0..24], (0, 0), big_endian_words);
    if calc != (checksum_1, checksum_2) {
        return Ok(None);
    }
    Ok(Some(WalHeaderInfo {
        magic,
        file_format,
        page_size,
        checkpoint_seq,
        salt_1,
        salt_2,
        checksum_1,
        checksum_2,
        raw,
    }))
}

/// Scan a SQLite `-wal` byte buffer, verifying header, salts, cumulative frame checksums,
/// and tracking only committed transactions (`db_size > 0`).
pub fn scan_wal_committed_frames(wal_bytes: &[u8]) -> Result<Option<ParsedWalScan>> {
    let Some(header) = parse_wal_header(wal_bytes)? else {
        return Ok(None);
    };
    let frame_len = WAL_FRAME_HEADER_SIZE + header.page_size as usize;
    let big_endian_words = (header.magic & 1) != 0;
    let mut running_checksum = (header.checksum_1, header.checksum_2);

    let mut offset = WAL_HEADER_SIZE;
    let mut valid_frames = 0u64;
    let mut committed_frames = 0u64;
    let mut commit_frame_indices = Vec::new();

    while offset + frame_len <= wal_bytes.len() {
        let frame = &wal_bytes[offset..offset + frame_len];
        let page_number = u32::from_be_bytes(frame[0..4].try_into().unwrap());
        let db_size = u32::from_be_bytes(frame[4..8].try_into().unwrap());
        let salt_1 = u32::from_be_bytes(frame[8..12].try_into().unwrap());
        let salt_2 = u32::from_be_bytes(frame[12..16].try_into().unwrap());
        let c1 = u32::from_be_bytes(frame[16..20].try_into().unwrap());
        let c2 = u32::from_be_bytes(frame[20..24].try_into().unwrap());

        if page_number == 0 || salt_1 != header.salt_1 || salt_2 != header.salt_2 {
            break;
        }
        let c = checksum_wal(&frame[0..8], running_checksum, big_endian_words);
        let c = checksum_wal(&frame[WAL_FRAME_HEADER_SIZE..], c, big_endian_words);
        if c != (c1, c2) {
            break;
        }
        running_checksum = c;
        if db_size > 0 {
            committed_frames = valid_frames + 1;
            commit_frame_indices.push(valid_frames);
        }
        valid_frames += 1;
        offset += frame_len;
    }

    Ok(Some(ParsedWalScan {
        header,
        committed_frames,
        commit_frame_indices,
    }))
}

/// Reconstruct a standalone valid `-wal` file from a generation header and ordered WAL segment payloads,
/// recomputing the cumulative checksum chain starting from the header checksum.
pub fn build_reconstructed_wal(
    header_raw: &[u8; WAL_HEADER_SIZE],
    chunks: &[&[u8]],
) -> Result<Vec<u8>> {
    let hdr = parse_wal_header(header_raw)?
        .ok_or_else(|| FerroError::InvalidArgument("invalid stored WAL header".into()))?;
    let frame_len = WAL_FRAME_HEADER_SIZE + hdr.page_size as usize;
    let big_endian_words = (hdr.magic & 1) != 0;

    let total_frame_bytes: usize = chunks.iter().map(|c| c.len()).sum();
    if !total_frame_bytes.is_multiple_of(frame_len) {
        return Err(FerroError::Internal(anyhow!(
            "WAL segment byte size {total_frame_bytes} is not aligned to frame size {frame_len}"
        )));
    }

    let mut out = Vec::with_capacity(WAL_HEADER_SIZE + total_frame_bytes);
    out.extend_from_slice(header_raw);
    let mut running = (hdr.checksum_1, hdr.checksum_2);

    for chunk in chunks {
        for frame in chunk.chunks_exact(frame_len) {
            let mut copy = frame.to_vec();
            copy[8..12].copy_from_slice(&hdr.salt_1.to_be_bytes());
            copy[12..16].copy_from_slice(&hdr.salt_2.to_be_bytes());
            let c = checksum_wal(&copy[0..8], running, big_endian_words);
            let c = checksum_wal(&copy[WAL_FRAME_HEADER_SIZE..], c, big_endian_words);
            copy[16..20].copy_from_slice(&c.0.to_be_bytes());
            copy[20..24].copy_from_slice(&c.1.to_be_bytes());
            running = c;
            out.extend_from_slice(&copy);
        }
    }
    Ok(out)
}

/// Parse and CRC32C-validate a 56-byte Turso MVCC `-log` header.
pub fn parse_mvcc_header(bytes: &[u8]) -> Result<Option<MvccLogHeaderInfo>> {
    if bytes.len() < MVCC_LOG_HDR_SIZE {
        return Ok(None);
    }
    let raw: [u8; MVCC_LOG_HDR_SIZE] = bytes[..MVCC_LOG_HDR_SIZE].try_into().expect("56 bytes");
    if raw.iter().all(|b| *b == 0) {
        return Ok(None);
    }
    let magic = u32::from_le_bytes(raw[0..4].try_into().unwrap());
    if magic != MVCC_LOG_MAGIC {
        return Ok(None);
    }
    let version = raw[4];
    if version != MVCC_LOG_VERSION_V2 && version != MVCC_LOG_VERSION_V3 {
        return Ok(None);
    }
    let flags = raw[5];
    if flags & 0b1111_1110 != 0 {
        return Ok(None);
    }
    let hdr_len = u16::from_le_bytes(raw[6..8].try_into().unwrap()) as usize;
    if hdr_len != MVCC_LOG_HDR_SIZE {
        return Ok(None);
    }
    if raw[16..52].iter().any(|b| *b != 0) {
        return Ok(None);
    }
    let stored_crc = u32::from_le_bytes(raw[52..56].try_into().unwrap());
    let mut zeroed = raw;
    zeroed[52..56].fill(0);
    if crc32c_append(0, &zeroed) != stored_crc {
        return Ok(None);
    }
    let salt = u64::from_le_bytes(raw[8..16].try_into().unwrap());
    Ok(Some(MvccLogHeaderInfo { version, salt, raw }))
}

/// Scan a Turso MVCC `-log` file, verifying header and chained CRC32C transaction frames.
pub fn scan_mvcc_frames(log_bytes: &[u8]) -> Result<Option<ParsedMvccScan>> {
    let Some(header) = parse_mvcc_header(log_bytes)? else {
        return Ok(None);
    };
    let mut pos = MVCC_LOG_HDR_SIZE;
    let mut running_crc = crc32c_append(0, &header.salt.to_le_bytes());
    let mut frames = Vec::new();

    while pos + MVCC_TX_HDR_SIZE + MVCC_TX_TRAILER_SIZE <= log_bytes.len() {
        let frame_magic = u32::from_le_bytes(log_bytes[pos..pos + 4].try_into().unwrap());
        let (tx_hdr_len, ext_size) = if frame_magic == MVCC_FRAME_MAGIC {
            (MVCC_TX_HDR_SIZE, 0usize)
        } else if frame_magic == MVCC_EXT_FRAME_MAGIC {
            if pos + MVCC_TX_EXT_HDR_SIZE + MVCC_TX_TRAILER_SIZE > log_bytes.len() {
                break;
            }
            let ext = u64::from_le_bytes(log_bytes[pos + 24..pos + 32].try_into().unwrap());
            let Ok(ext_usize) = usize::try_from(ext) else {
                break;
            };
            (MVCC_TX_EXT_HDR_SIZE, ext_usize)
        } else {
            break;
        };

        let payload_size = u64::from_le_bytes(log_bytes[pos + 4..pos + 12].try_into().unwrap());
        let Ok(payload_usize) = usize::try_from(payload_size) else {
            break;
        };
        let commit_ts = u64::from_le_bytes(log_bytes[pos + 16..pos + 24].try_into().unwrap());

        let Some(body_end) = pos
            .checked_add(tx_hdr_len)
            .and_then(|v| v.checked_add(payload_usize))
            .and_then(|v| v.checked_add(ext_size))
        else {
            break;
        };
        let Some(frame_end) = body_end.checked_add(MVCC_TX_TRAILER_SIZE) else {
            break;
        };
        if frame_end > log_bytes.len() {
            break;
        }
        let end_magic = u32::from_le_bytes(log_bytes[body_end + 4..frame_end].try_into().unwrap());
        if end_magic != MVCC_END_MAGIC {
            break;
        }
        let frame_crc = u32::from_le_bytes(log_bytes[body_end..body_end + 4].try_into().unwrap());
        let expected_crc = crc32c_append(running_crc, &log_bytes[pos..body_end]);
        if frame_crc != expected_crc {
            break;
        }

        running_crc = expected_crc;
        frames.push(ParsedMvccFrame {
            start_offset: pos as u64,
            end_offset: frame_end as u64,
            commit_ts,
        });
        pos = frame_end;
    }

    Ok(Some(ParsedMvccScan {
        header,
        valid_end: pos as u64,
        frames,
    }))
}

/// Reconstruct a standalone valid Turso MVCC `-log` file from a header and ordered delta TX chunks,
/// re-chaining the CRC32C trailers starting from `crc32c(salt.to_le_bytes())`.
pub fn build_reconstructed_mvcc_log(
    header_raw: &[u8; MVCC_LOG_HDR_SIZE],
    chunks: &[&[u8]],
) -> Result<Vec<u8>> {
    let hdr = parse_mvcc_header(header_raw)?
        .ok_or_else(|| FerroError::InvalidArgument("invalid stored MVCC log header".into()))?;
    let total_len: usize = chunks.iter().map(|c| c.len()).sum();
    let mut out = Vec::with_capacity(MVCC_LOG_HDR_SIZE + total_len);
    out.extend_from_slice(header_raw);
    let mut running_crc = crc32c_append(0, &hdr.salt.to_le_bytes());

    for chunk in chunks {
        let mut pos = 0usize;
        while pos < chunk.len() {
            if pos + MVCC_TX_HDR_SIZE + MVCC_TX_TRAILER_SIZE > chunk.len() {
                return Err(FerroError::Internal(anyhow!(
                    "truncated MVCC TX frame in archived segment"
                )));
            }
            let frame_magic = u32::from_le_bytes(chunk[pos..pos + 4].try_into().unwrap());
            let (tx_hdr_len, ext_size) = if frame_magic == MVCC_FRAME_MAGIC {
                (MVCC_TX_HDR_SIZE, 0usize)
            } else if frame_magic == MVCC_EXT_FRAME_MAGIC {
                if pos + MVCC_TX_EXT_HDR_SIZE + MVCC_TX_TRAILER_SIZE > chunk.len() {
                    return Err(FerroError::Internal(anyhow!(
                        "truncated MVCC EXT TX frame in archived segment"
                    )));
                }
                let ext = u64::from_le_bytes(chunk[pos + 24..pos + 32].try_into().unwrap());
                let ext_usize = usize::try_from(ext)
                    .map_err(|_| FerroError::Internal(anyhow!("MVCC extension size overflow")))?;
                (MVCC_TX_EXT_HDR_SIZE, ext_usize)
            } else {
                return Err(FerroError::Internal(anyhow!(
                    "invalid MVCC frame magic 0x{frame_magic:08x} in archived segment"
                )));
            };

            let payload_size = u64::from_le_bytes(chunk[pos + 4..pos + 12].try_into().unwrap());
            let payload_usize = usize::try_from(payload_size)
                .map_err(|_| FerroError::Internal(anyhow!("MVCC payload size overflow")))?;
            let body_end = pos
                .checked_add(tx_hdr_len)
                .and_then(|v| v.checked_add(payload_usize))
                .and_then(|v| v.checked_add(ext_size))
                .ok_or_else(|| FerroError::Internal(anyhow!("MVCC frame offset overflow")))?;
            let frame_end = body_end
                .checked_add(MVCC_TX_TRAILER_SIZE)
                .ok_or_else(|| FerroError::Internal(anyhow!("MVCC frame end overflow")))?;
            if frame_end > chunk.len() {
                return Err(FerroError::Internal(anyhow!(
                    "MVCC TX frame exceeds archived segment length"
                )));
            }
            let end_magic = u32::from_le_bytes(chunk[body_end + 4..frame_end].try_into().unwrap());
            if end_magic != MVCC_END_MAGIC {
                return Err(FerroError::Internal(anyhow!(
                    "MVCC TX end magic mismatch in archived segment"
                )));
            }

            let next_crc = crc32c_append(running_crc, &chunk[pos..body_end]);
            out.extend_from_slice(&chunk[pos..body_end]);
            out.extend_from_slice(&next_crc.to_le_bytes());
            out.extend_from_slice(&MVCC_END_MAGIC.to_le_bytes());
            running_crc = next_crc;
            pos = frame_end;
        }
    }

    Ok(out)
}

/// Manages continuous PITR WAL/MVCC archiving, retention pruning, and timestamped recovery.
#[derive(Clone)]
pub struct PitrManager {
    data_dir: PathBuf,
    pitr_dir: PathBuf,
    config: PitrConfig,
    lock: Arc<Mutex<()>>,
    seq: Arc<AtomicU64>,
}

impl PitrManager {
    pub fn new(data_dir: PathBuf, pitr_dir: PathBuf, config: PitrConfig) -> Self {
        Self {
            data_dir,
            pitr_dir,
            config,
            lock: Arc::new(Mutex::new(())),
            seq: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn from_data_dir(data_dir: &Path, config: PitrConfig) -> Self {
        let pitr_dir = config.dir.clone().unwrap_or_else(|| data_dir.join("pitr"));
        Self::new(data_dir.to_path_buf(), pitr_dir, config)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn pitr_dir(&self) -> &Path {
        &self.pitr_dir
    }

    pub fn config(&self) -> &PitrConfig {
        &self.config
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    fn db_source_path(&self, db_key: &str) -> Result<PathBuf> {
        let norm = normalize_db_key(db_key)?;
        if let Some(id) = norm.strip_prefix("dbs/") {
            Ok(self.data_dir.join("dbs").join(id))
        } else {
            Ok(self.data_dir.join(&norm))
        }
    }

    fn db_archive_dir(&self, db_key: &str) -> Result<PathBuf> {
        let norm = normalize_db_key(db_key)?;
        if let Some(id) = norm.strip_prefix("dbs/") {
            Ok(self.pitr_dir.join("dbs").join(id))
        } else {
            Ok(self.pitr_dir.join(&norm))
        }
    }

    /// Discover all existing tracked databases (`core.db`, `kv.db`, `queue.db`, `search.db`, `actors.db`, `dbs/<id>.db`).
    pub fn discover_source_dbs(&self) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        for name in SYSTEM_DBS {
            let p = self.data_dir.join(name);
            if let Ok(meta) = std::fs::symlink_metadata(&p) {
                if !meta.file_type().is_symlink() && meta.is_file() {
                    keys.push((*name).to_string());
                }
            }
        }
        let dbs_dir = self.data_dir.join("dbs");
        if let Ok(meta) = std::fs::symlink_metadata(&dbs_dir) {
            if !meta.file_type().is_symlink() && meta.is_dir() {
                if let Ok(rd) = std::fs::read_dir(&dbs_dir) {
                    let mut user_keys = Vec::new();
                    for entry in rd.flatten() {
                        let Ok(ft) = entry.file_type() else {
                            continue;
                        };
                        if ft.is_symlink() || !ft.is_file() {
                            continue;
                        }
                        let fname = entry.file_name().to_string_lossy().to_string();
                        if let Some(stem) = fname.strip_suffix(".db") {
                            if is_valid_user_db_id(stem) {
                                user_keys.push(format!("dbs/{fname}"));
                            }
                        }
                    }
                    user_keys.sort();
                    keys.extend(user_keys);
                }
            }
        }
        Ok(keys)
    }

    /// Discover all database keys that already have PITR archives under `pitr_dir`.
    pub fn discover_archived_dbs(&self) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        if !self.pitr_dir.exists() {
            return Ok(keys);
        }
        ensure_not_symlink(&self.pitr_dir)?;
        for name in SYSTEM_DBS {
            let idx = self.pitr_dir.join(name).join("index.jsonl");
            if std::fs::symlink_metadata(&idx)
                .is_ok_and(|m| !m.file_type().is_symlink() && m.is_file())
            {
                keys.push((*name).to_string());
            }
        }
        let dbs_archive = self.pitr_dir.join("dbs");
        if let Ok(meta) = std::fs::symlink_metadata(&dbs_archive) {
            if !meta.file_type().is_symlink() && meta.is_dir() {
                if let Ok(rd) = std::fs::read_dir(&dbs_archive) {
                    let mut user_keys = Vec::new();
                    for entry in rd.flatten() {
                        let Ok(ft) = entry.file_type() else {
                            continue;
                        };
                        if ft.is_symlink() || !ft.is_dir() {
                            continue;
                        }
                        let fname = entry.file_name().to_string_lossy().to_string();
                        if let Some(stem) = fname.strip_suffix(".db") {
                            if is_valid_user_db_id(stem) {
                                let idx = entry.path().join("index.jsonl");
                                if std::fs::symlink_metadata(&idx)
                                    .is_ok_and(|m| !m.file_type().is_symlink() && m.is_file())
                                {
                                    user_keys.push(format!("dbs/{fname}"));
                                }
                            }
                        }
                    }
                    user_keys.sort();
                    keys.extend(user_keys);
                }
            }
        }
        Ok(keys)
    }

    fn load_index(&self, db_key: &str) -> Result<Vec<PitrIndexEntry>> {
        let archive_dir = self.db_archive_dir(db_key)?;
        ensure_not_symlink(&self.pitr_dir)?;
        ensure_not_symlink(&archive_dir)?;
        let idx_path = archive_dir.join("index.jsonl");
        match std::fs::symlink_metadata(&idx_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(FerroError::InvalidArgument(format!(
                        "invalid PITR index at {}",
                        idx_path.display()
                    )));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                return Err(FerroError::Internal(anyhow!(
                    "stat PITR index {}: {e}",
                    idx_path.display()
                )))
            }
        }
        let raw = std::fs::read_to_string(&idx_path)
            .map_err(|e| FerroError::Internal(anyhow!("read {}: {e}", idx_path.display())))?;
        let mut entries = Vec::new();
        for (line_no, line) in raw.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let entry: PitrIndexEntry = serde_json::from_str(trimmed).map_err(|e| {
                FerroError::Internal(anyhow!(
                    "corrupt PITR index {} line {}: {e}",
                    idx_path.display(),
                    line_no + 1
                ))
            })?;
            entries.push(entry);
        }
        Ok(entries)
    }

    fn append_index_entry(&self, db_key: &str, entry: &PitrIndexEntry) -> Result<()> {
        use std::io::Write;
        let archive_dir = self.db_archive_dir(db_key)?;
        std::fs::create_dir_all(&archive_dir).map_err(|e| {
            FerroError::Internal(anyhow!("create PITR dir {}: {e}", archive_dir.display()))
        })?;
        let idx_path = archive_dir.join("index.jsonl");
        ensure_not_symlink(&idx_path)?;
        let line = serde_json::to_string(entry)
            .map_err(|e| FerroError::Internal(anyhow!("serialize PITR index entry: {e}")))?;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&idx_path)
            .map_err(|e| FerroError::Internal(anyhow!("open {}: {e}", idx_path.display())))?;
        f.write_all(line.as_bytes())
            .and_then(|_| f.write_all(b"\n"))
            .and_then(|_| f.sync_all())
            .map_err(|e| FerroError::Internal(anyhow!("append {}: {e}", idx_path.display())))?;
        Ok(())
    }

    fn rewrite_index(&self, db_key: &str, entries: &[PitrIndexEntry]) -> Result<()> {
        let archive_dir = self.db_archive_dir(db_key)?;
        std::fs::create_dir_all(&archive_dir).map_err(|e| {
            FerroError::Internal(anyhow!("create PITR dir {}: {e}", archive_dir.display()))
        })?;
        let idx_path = archive_dir.join("index.jsonl");
        let mut buf = String::new();
        for entry in entries {
            let line = serde_json::to_string(entry)
                .map_err(|e| FerroError::Internal(anyhow!("serialize PITR index entry: {e}")))?;
            buf.push_str(&line);
            buf.push('\n');
        }
        write_atomic_bytes(&idx_path, buf.as_bytes())
    }

    /// Return current PITR status (safe read-only inspection even when disabled).
    pub fn status(&self) -> Result<PitrStatus> {
        let archived = self.discover_archived_dbs()?;
        let mut databases = Vec::with_capacity(archived.len());
        for db_key in archived {
            databases.push(self.db_status(&db_key)?);
        }
        Ok(PitrStatus {
            enabled: self.config.enabled,
            pitr_dir: self.pitr_dir.to_string_lossy().to_string(),
            interval_secs: self.config.interval_secs,
            retention_hours: self.config.retention_hours,
            tracked_dbs: databases.len(),
            databases,
        })
    }

    fn db_status(&self, db_key: &str) -> Result<PitrDbStatus> {
        let entries = self.load_index(db_key)?;
        let mut base_count = 0usize;
        let mut wal_segment_count = 0usize;
        let mut mvcc_segment_count = 0usize;
        let mut rollover_count = 0usize;
        let mut earliest_ts_ms: Option<i64> = None;
        let mut latest_ts_ms: Option<i64> = None;
        let mut total_bytes = 0u64;
        let mut current_generation = None;

        for e in &entries {
            match e {
                PitrIndexEntry::Base {
                    ts_ms,
                    size_bytes,
                    generation_id,
                    ..
                } => {
                    base_count += 1;
                    total_bytes = total_bytes.saturating_add(*size_bytes);
                    current_generation = Some(*generation_id);
                    earliest_ts_ms = Some(earliest_ts_ms.map_or(*ts_ms, |m| m.min(*ts_ms)));
                    latest_ts_ms = Some(latest_ts_ms.map_or(*ts_ms, |m| m.max(*ts_ms)));
                }
                PitrIndexEntry::WalSegment {
                    ts_ms,
                    size_bytes,
                    generation_id,
                    ..
                } => {
                    wal_segment_count += 1;
                    total_bytes = total_bytes.saturating_add(*size_bytes);
                    current_generation = Some(*generation_id);
                    earliest_ts_ms = Some(earliest_ts_ms.map_or(*ts_ms, |m| m.min(*ts_ms)));
                    latest_ts_ms = Some(latest_ts_ms.map_or(*ts_ms, |m| m.max(*ts_ms)));
                }
                PitrIndexEntry::MvccSegment {
                    ts_ms,
                    size_bytes,
                    generation_id,
                    ..
                } => {
                    mvcc_segment_count += 1;
                    total_bytes = total_bytes.saturating_add(*size_bytes);
                    current_generation = Some(*generation_id);
                    earliest_ts_ms = Some(earliest_ts_ms.map_or(*ts_ms, |m| m.min(*ts_ms)));
                    latest_ts_ms = Some(latest_ts_ms.map_or(*ts_ms, |m| m.max(*ts_ms)));
                }
                PitrIndexEntry::Rollover { to_generation, .. } => {
                    rollover_count += 1;
                    current_generation = Some(*to_generation);
                }
            }
        }

        Ok(PitrDbStatus {
            db_key: db_key.to_string(),
            base_count,
            wal_segment_count,
            mvcc_segment_count,
            rollover_count,
            earliest_ts_ms,
            latest_ts_ms,
            total_bytes,
            current_generation,
        })
    }

    /// List all recoverable points across all archived databases or for a specific `db_key`.
    pub fn list_points(&self, db_filter: Option<&str>) -> Result<Vec<PitrRecoveryPoint>> {
        let keys = match db_filter {
            Some(k) => vec![normalize_db_key(k)?],
            None => self.discover_archived_dbs()?,
        };
        let mut points = Vec::new();
        for db_key in keys {
            let entries = self.load_index(&db_key)?;
            for e in entries {
                match e {
                    PitrIndexEntry::Base {
                        id,
                        ts_ms,
                        sha256,
                        size_bytes,
                        generation_id,
                        ..
                    } => points.push(PitrRecoveryPoint {
                        db_key: db_key.clone(),
                        kind: "base".to_string(),
                        id,
                        ts_ms,
                        generation_id,
                        size_bytes,
                        sha256,
                        base_id: None,
                        frame_range: None,
                        tx_count: None,
                    }),
                    PitrIndexEntry::WalSegment {
                        id,
                        base_id,
                        generation_id,
                        ts_ms,
                        sha256,
                        size_bytes,
                        start_frame,
                        end_frame,
                        ..
                    } => points.push(PitrRecoveryPoint {
                        db_key: db_key.clone(),
                        kind: "wal_segment".to_string(),
                        id,
                        ts_ms,
                        generation_id,
                        size_bytes,
                        sha256,
                        base_id: Some(base_id),
                        frame_range: Some((start_frame, end_frame)),
                        tx_count: None,
                    }),
                    PitrIndexEntry::MvccSegment {
                        id,
                        base_id,
                        generation_id,
                        ts_ms,
                        sha256,
                        size_bytes,
                        tx_count,
                        ..
                    } => points.push(PitrRecoveryPoint {
                        db_key: db_key.clone(),
                        kind: "mvcc_segment".to_string(),
                        id,
                        ts_ms,
                        generation_id,
                        size_bytes,
                        sha256,
                        base_id: Some(base_id),
                        frame_range: None,
                        tx_count: Some(tx_count),
                    }),
                    PitrIndexEntry::Rollover { .. } => {}
                }
            }
        }
        points.sort_by_key(|p| (p.ts_ms, p.db_key.clone()));
        Ok(points)
    }

    /// Run one incremental PITR archive cycle across all tracked databases.
    pub async fn archive_once(&self) -> Result<PitrArchiveSummary> {
        let _guard = self.lock.lock().await;
        let keys = self.discover_source_dbs()?;
        let mut summary = PitrArchiveSummary {
            scanned_dbs: keys.len(),
            ts_ms: Utc::now().timestamp_millis(),
            ..Default::default()
        };
        for db_key in keys {
            self.archive_single_db(&db_key, &mut summary).await?;
        }
        Ok(summary)
    }

    async fn archive_single_db(
        &self,
        db_key: &str,
        summary: &mut PitrArchiveSummary,
    ) -> Result<()> {
        let src_path = self.db_source_path(db_key)?;
        ensure_regular_file_not_symlink(&src_path)?;

        let entries = self.load_index(db_key)?;
        let active_base = entries.iter().rev().find_map(|e| match e {
            PitrIndexEntry::Base { .. } => Some(e.clone()),
            _ => None,
        });

        let Some(PitrIndexEntry::Base {
            id: base_id,
            generation_id,
            wal_salt1: base_wal_s1,
            wal_salt2: base_wal_s2,
            wal_checkpoint_seq: base_wal_ckpt,
            wal_frame_watermark: base_wal_wm,
            mvcc_salt: base_mvcc_salt,
            mvcc_offset_watermark: base_mvcc_wm,
            ..
        }) = active_base
        else {
            if let Some(base_entry) = self.capture_base_snapshot(db_key, 1).await? {
                self.append_index_entry(db_key, &base_entry)?;
                summary.bases_captured += 1;
                if let PitrIndexEntry::Base { size_bytes, .. } = base_entry {
                    summary.bytes_archived = summary.bytes_archived.saturating_add(size_bytes);
                }
            }
            return Ok(());
        };

        // Determine current watermarks for active base_id.
        let mut cur_wal_wm = base_wal_wm;
        let mut cur_wal_salts = base_wal_s1.zip(base_wal_s2);
        let mut cur_wal_ckpt = base_wal_ckpt;
        let mut cur_mvcc_wm = base_mvcc_wm;
        let mut cur_mvcc_salt = base_mvcc_salt;

        for e in &entries {
            match e {
                PitrIndexEntry::WalSegment {
                    base_id: seg_base,
                    salt1,
                    salt2,
                    checkpoint_seq,
                    end_frame,
                    ..
                } if seg_base == &base_id => {
                    if *end_frame > cur_wal_wm {
                        cur_wal_wm = *end_frame;
                    }
                    cur_wal_salts = Some((*salt1, *salt2));
                    cur_wal_ckpt = Some(*checkpoint_seq);
                }
                PitrIndexEntry::MvccSegment {
                    base_id: seg_base,
                    log_salt,
                    end_offset,
                    ..
                } if seg_base == &base_id => {
                    if *end_offset > cur_mvcc_wm {
                        cur_mvcc_wm = *end_offset;
                    }
                    cur_mvcc_salt = Some(*log_salt);
                }
                _ => {}
            }
        }

        // Read live -wal and -log if present.
        let wal_path = sidecar_path(&src_path, "-wal");
        let log_path = sidecar_path(&src_path, "-log");

        let wal_bytes = read_optional_regular_file(&wal_path)?;
        let log_bytes = read_optional_regular_file(&log_path)?;

        let wal_scan = match wal_bytes.as_deref() {
            Some(b) => scan_wal_committed_frames(b)?,
            None => None,
        };
        let mvcc_scan = match log_bytes.as_deref() {
            Some(b) => scan_mvcc_frames(b)?,
            None => None,
        };

        // Detect generation rollovers (checkpoint / truncation / salt rotation).
        let mut rollover_reason: Option<String> = None;
        if let Some((prev_s1, prev_s2)) = cur_wal_salts {
            match &wal_scan {
                None => {
                    if cur_wal_wm > 0 {
                        rollover_reason = Some("wal_truncated".to_string());
                    }
                }
                Some(scan) => {
                    if (scan.header.salt_1, scan.header.salt_2) != (prev_s1, prev_s2) {
                        rollover_reason = Some("wal_salt_changed".to_string());
                    } else if cur_wal_ckpt.is_some_and(|c| c != scan.header.checkpoint_seq) {
                        rollover_reason = Some("wal_checkpoint_seq_changed".to_string());
                    } else if scan.committed_frames < cur_wal_wm {
                        rollover_reason = Some("wal_rewound".to_string());
                    }
                }
            }
        }
        if rollover_reason.is_none() {
            if let Some(prev_ms) = cur_mvcc_salt {
                match &mvcc_scan {
                    None => {
                        if cur_mvcc_wm > MVCC_LOG_HDR_SIZE as u64 {
                            rollover_reason = Some("mvcc_log_truncated".to_string());
                        }
                    }
                    Some(scan) => {
                        if scan.header.salt != prev_ms {
                            rollover_reason = Some("mvcc_salt_changed".to_string());
                        } else if scan.valid_end < cur_mvcc_wm {
                            rollover_reason = Some("mvcc_log_reset".to_string());
                        }
                    }
                }
            }
        }

        if let Some(reason) = rollover_reason {
            let next_gen = generation_id + 1;
            let ts_ms = Utc::now().timestamp_millis();
            self.append_index_entry(
                db_key,
                &PitrIndexEntry::Rollover {
                    ts_ms,
                    from_generation: generation_id,
                    to_generation: next_gen,
                    reason,
                },
            )?;
            summary.rollovers_recorded += 1;
            if let Some(new_base) = self.capture_base_snapshot(db_key, next_gen).await? {
                self.append_index_entry(db_key, &new_base)?;
                summary.bases_captured += 1;
                if let PitrIndexEntry::Base { size_bytes, .. } = new_base {
                    summary.bytes_archived = summary.bytes_archived.saturating_add(size_bytes);
                }
            }
            return Ok(());
        }

        // Archive new committed WAL frames.
        if let (Some(bytes), Some(scan)) = (wal_bytes.as_deref(), wal_scan.as_ref()) {
            if scan.committed_frames > cur_wal_wm {
                let frame_len = WAL_FRAME_HEADER_SIZE + scan.header.page_size as usize;
                let start_off = WAL_HEADER_SIZE + (cur_wal_wm as usize) * frame_len;
                let end_off = WAL_HEADER_SIZE + (scan.committed_frames as usize) * frame_len;
                let slice = &bytes[start_off..end_off];
                let commit_count = scan
                    .commit_frame_indices
                    .iter()
                    .filter(|&&idx| idx >= cur_wal_wm && idx < scan.committed_frames)
                    .count() as u64;
                let ts_ms = Utc::now().timestamp_millis();
                let seq = self.next_seq();
                let seg_id = format!("wal_{ts_ms}_{seq}");
                let fname = format!("{seg_id}.seg");
                let archive_dir = self.db_archive_dir(db_key)?;
                std::fs::create_dir_all(&archive_dir).map_err(|e| {
                    FerroError::Internal(anyhow!("create PITR dir {}: {e}", archive_dir.display()))
                })?;
                write_atomic_bytes(&archive_dir.join(&fname), slice)?;
                let sha256 = sha256_bytes(slice);
                let frame_count = scan.committed_frames - cur_wal_wm;
                let entry = PitrIndexEntry::WalSegment {
                    id: seg_id,
                    base_id: base_id.clone(),
                    generation_id,
                    ts_ms,
                    file: fname,
                    sha256,
                    size_bytes: slice.len() as u64,
                    page_size: scan.header.page_size,
                    wal_magic: scan.header.magic,
                    salt1: scan.header.salt_1,
                    salt2: scan.header.salt_2,
                    checkpoint_seq: scan.header.checkpoint_seq,
                    start_frame: cur_wal_wm,
                    end_frame: scan.committed_frames,
                    frame_count,
                    commit_count,
                    header_hex: hex::encode(scan.header.raw),
                };
                self.append_index_entry(db_key, &entry)?;
                summary.wal_segments_archived += 1;
                summary.frames_archived += frame_count;
                summary.bytes_archived = summary.bytes_archived.saturating_add(slice.len() as u64);
            }
        }

        // Archive new committed MVCC logical-log TX frames.
        if let (Some(bytes), Some(scan)) = (log_bytes.as_deref(), mvcc_scan.as_ref()) {
            let start_off = cur_mvcc_wm.max(MVCC_LOG_HDR_SIZE as u64);
            if scan.valid_end > start_off {
                let slice = &bytes[start_off as usize..scan.valid_end as usize];
                let new_frames: Vec<&ParsedMvccFrame> = scan
                    .frames
                    .iter()
                    .filter(|f| f.start_offset >= start_off && f.end_offset <= scan.valid_end)
                    .collect();
                if !new_frames.is_empty() {
                    let min_commit_ts = new_frames.iter().map(|f| f.commit_ts).min().unwrap_or(0);
                    let max_commit_ts = new_frames.iter().map(|f| f.commit_ts).max().unwrap_or(0);
                    let tx_count = new_frames.len() as u64;
                    let ts_ms = Utc::now().timestamp_millis();
                    let seq = self.next_seq();
                    let seg_id = format!("mvcc_{ts_ms}_{seq}");
                    let fname = format!("{seg_id}.mlog");
                    let archive_dir = self.db_archive_dir(db_key)?;
                    std::fs::create_dir_all(&archive_dir).map_err(|e| {
                        FerroError::Internal(anyhow!(
                            "create PITR dir {}: {e}",
                            archive_dir.display()
                        ))
                    })?;
                    write_atomic_bytes(&archive_dir.join(&fname), slice)?;
                    let sha256 = sha256_bytes(slice);
                    let entry = PitrIndexEntry::MvccSegment {
                        id: seg_id,
                        base_id,
                        generation_id,
                        ts_ms,
                        file: fname,
                        sha256,
                        size_bytes: slice.len() as u64,
                        log_salt: scan.header.salt,
                        start_offset: start_off,
                        end_offset: scan.valid_end,
                        tx_count,
                        min_commit_ts,
                        max_commit_ts,
                        header_hex: hex::encode(scan.header.raw),
                    };
                    self.append_index_entry(db_key, &entry)?;
                    summary.mvcc_segments_archived += 1;
                    summary.mvcc_txs_archived += tx_count;
                    summary.bytes_archived =
                        summary.bytes_archived.saturating_add(slice.len() as u64);
                }
            }
        }

        Ok(())
    }

    /// Capture a consistent standalone base snapshot (`base_<ts_ms>.db` + SHA-256) by staging a
    /// copy of `.db` + sidecars, folding sidecars via `PRAGMA wal_checkpoint(TRUNCATE)`, and
    /// verifying `PRAGMA integrity_check == "ok"`.
    async fn capture_base_snapshot(
        &self,
        db_key: &str,
        generation_id: u64,
    ) -> Result<Option<PitrIndexEntry>> {
        let src_path = self.db_source_path(db_key)?;
        ensure_regular_file_not_symlink(&src_path)?;

        let archive_dir = self.db_archive_dir(db_key)?;
        std::fs::create_dir_all(&archive_dir).map_err(|e| {
            FerroError::Internal(anyhow!("create PITR dir {}: {e}", archive_dir.display()))
        })?;

        let tmp_dir = archive_dir.join(format!(".tmp_base_{}", Uuid::new_v4().simple()));
        struct TempDirGuard(PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = TempDirGuard(tmp_dir.clone());

        let mut captured_watermarks = None;
        for attempt in 0..3 {
            if tmp_dir.exists() {
                let _ = std::fs::remove_dir_all(&tmp_dir);
            }
            std::fs::create_dir_all(&tmp_dir).map_err(|e| {
                FerroError::Internal(anyhow!("create tmp base dir {}: {e}", tmp_dir.display()))
            })?;

            let wal_src = sidecar_path(&src_path, "-wal");
            let log_src = sidecar_path(&src_path, "-log");

            let pre_wal = read_optional_regular_file(&wal_src)?
                .as_deref()
                .map(scan_wal_committed_frames)
                .transpose()?
                .flatten();
            let pre_mvcc = read_optional_regular_file(&log_src)?
                .as_deref()
                .map(scan_mvcc_frames)
                .transpose()?
                .flatten();

            let src_len = std::fs::metadata(&src_path)
                .map_err(|e| FerroError::Internal(anyhow!("stat {}: {e}", src_path.display())))?
                .len();
            if src_len == 0 && pre_wal.is_none() && pre_mvcc.is_none() {
                return Ok(None);
            }

            let staged_db = tmp_dir.join("base.db");
            std::fs::copy(&src_path, &staged_db)
                .map_err(|e| FerroError::Internal(anyhow!("copy base db: {e}")))?;
            for suffix in ["-wal", "-log", "-shm"] {
                let sc_src = sidecar_path(&src_path, suffix);
                if let Some(meta) = stat_optional_regular_file(&sc_src)? {
                    if meta.len() > 0 {
                        std::fs::copy(&sc_src, sidecar_path(&staged_db, suffix)).map_err(|e| {
                            FerroError::Internal(anyhow!("copy sidecar {suffix}: {e}"))
                        })?;
                    }
                }
            }

            let post_wal = read_optional_regular_file(&wal_src)?
                .as_deref()
                .map(scan_wal_committed_frames)
                .transpose()?
                .flatten();
            let post_mvcc = read_optional_regular_file(&log_src)?
                .as_deref()
                .map(scan_mvcc_frames)
                .transpose()?
                .flatten();

            let wal_changed = pre_wal.as_ref().map(|s| (s.header.salt_1, s.header.salt_2))
                != post_wal
                    .as_ref()
                    .map(|s| (s.header.salt_1, s.header.salt_2));
            let mvcc_changed = pre_mvcc.as_ref().map(|s| s.header.salt)
                != post_mvcc.as_ref().map(|s| s.header.salt);
            if (wal_changed || mvcc_changed) && attempt < 2 {
                debug!(
                    db_key,
                    attempt, "sidecar salt rotated during base snapshot copy, retrying"
                );
                continue;
            }

            // Fold staged sidecars into staged_db and validate integrity.
            let integrity = checkpoint_and_verify_db(&staged_db).await?;
            if integrity != "ok" {
                return Err(FerroError::Internal(anyhow!(
                    "captured base snapshot for {db_key} failed integrity_check: {integrity}"
                )));
            }
            for suffix in ["-wal", "-log", "-shm", "-tshm"] {
                let _ = std::fs::remove_file(sidecar_path(&staged_db, suffix));
            }

            captured_watermarks = Some((pre_wal, pre_mvcc, staged_db));
            break;
        }

        let Some((wal_scan, mvcc_scan, staged_db)) = captured_watermarks else {
            return Err(FerroError::Internal(anyhow!(
                "failed to capture consistent base snapshot for {db_key} after retries"
            )));
        };

        let ts_ms = Utc::now().timestamp_millis();
        let default_fname = format!("base_{ts_ms}.db");
        let fname = if archive_dir.join(&default_fname).exists() {
            format!("base_{ts_ms}_{}.db", self.next_seq())
        } else {
            default_fname
        };
        let dest_path = archive_dir.join(&fname);
        let (sha256, size_bytes) = sha256_file(&staged_db)?;
        std::fs::rename(&staged_db, &dest_path).map_err(|e| {
            FerroError::Internal(anyhow!(
                "persist base snapshot {}: {e}",
                dest_path.display()
            ))
        })?;

        let mode = if mvcc_scan.is_some() {
            DbJournalKind::Mvcc
        } else if wal_scan.is_some() {
            DbJournalKind::Wal
        } else {
            detect_db_journal_kind(&dest_path)
        };

        let (
            wal_salt1,
            wal_salt2,
            wal_checkpoint_seq,
            wal_page_size,
            wal_magic,
            wal_frame_watermark,
        ) = match wal_scan.filter(|s| s.committed_frames > 0) {
            Some(s) => (
                Some(s.header.salt_1),
                Some(s.header.salt_2),
                Some(s.header.checkpoint_seq),
                Some(s.header.page_size),
                Some(s.header.magic),
                s.committed_frames,
            ),
            None => (None, None, None, None, None, 0),
        };

        let (mvcc_salt, mvcc_offset_watermark) = match mvcc_scan.filter(|s| !s.frames.is_empty()) {
            Some(s) => (Some(s.header.salt), s.valid_end),
            None => (None, 0),
        };

        let id = fname.strip_suffix(".db").unwrap_or(&fname).to_string();
        Ok(Some(PitrIndexEntry::Base {
            id,
            ts_ms,
            file: fname,
            sha256,
            size_bytes,
            generation_id,
            mode,
            wal_salt1,
            wal_salt2,
            wal_checkpoint_seq,
            wal_page_size,
            wal_magic,
            wal_frame_watermark,
            mvcc_salt,
            mvcc_offset_watermark,
        }))
    }

    /// Restore `db_key` to its state at or immediately before `target_ts_ms`, writing a standalone
    /// database file to `out_path` that passes `PRAGMA integrity_check == "ok"`.
    pub async fn restore_db_to_timestamp(
        &self,
        db_key: &str,
        target_ts_ms: i64,
        out_path: &Path,
    ) -> Result<PitrRestoreOutcome> {
        let norm_key = normalize_db_key(db_key)?;
        ensure_not_symlink(out_path)?;
        let archive_dir = self.db_archive_dir(&norm_key)?;
        let entries = self.load_index(&norm_key)?;

        // Pick the latest base snapshot with ts_ms <= target_ts_ms.
        let base_entry = entries
            .iter()
            .rev()
            .find_map(|e| match e {
                PitrIndexEntry::Base { ts_ms, .. } if *ts_ms <= target_ts_ms => Some(e.clone()),
                _ => None,
            })
            .ok_or_else(|| {
                let earliest = entries.iter().filter_map(|e| match e {
                    PitrIndexEntry::Base { ts_ms, .. } => Some(*ts_ms),
                    _ => None,
                }).min();
                match earliest {
                    Some(e_ts) => FerroError::NotFound(format!(
                        "no PITR recovery point for '{norm_key}' at or before {target_ts_ms}ms (earliest is {e_ts}ms)"
                    )),
                    None => FerroError::NotFound(format!(
                        "no PITR archives found for '{norm_key}'"
                    )),
                }
            })?;

        let PitrIndexEntry::Base {
            id: base_id,
            ts_ms: base_ts_ms,
            file: base_file,
            sha256: base_sha256,
            ..
        } = base_entry
        else {
            unreachable!();
        };
        validate_archive_filename(&base_file)?;
        let base_path = archive_dir.join(&base_file);
        let (actual_base_sha, _) = sha256_file(&base_path)?;
        if actual_base_sha != base_sha256 {
            return Err(FerroError::Internal(anyhow!(
                "PITR base snapshot integrity mismatch for {base_file}: expected {base_sha256}, got {actual_base_sha}"
            )));
        }

        // Collect all segments tied to this base with ts_ms <= target_ts_ms.
        let mut wal_segments = Vec::new();
        let mut mvcc_segments = Vec::new();
        let mut effective_ts_ms = base_ts_ms;
        for e in &entries {
            match e {
                PitrIndexEntry::WalSegment {
                    base_id: b, ts_ms, ..
                } if b == &base_id && *ts_ms <= target_ts_ms => {
                    effective_ts_ms = effective_ts_ms.max(*ts_ms);
                    wal_segments.push(e.clone());
                }
                PitrIndexEntry::MvccSegment {
                    base_id: b, ts_ms, ..
                } if b == &base_id && *ts_ms <= target_ts_ms => {
                    effective_ts_ms = effective_ts_ms.max(*ts_ms);
                    mvcc_segments.push(e.clone());
                }
                _ => {}
            }
        }

        let work_dir = archive_dir.join(format!(".tmp_restore_{}", Uuid::new_v4().simple()));
        struct RestoreGuard(PathBuf);
        impl Drop for RestoreGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = RestoreGuard(work_dir.clone());
        std::fs::create_dir_all(&work_dir)
            .map_err(|e| FerroError::Internal(anyhow!("create restore work dir: {e}")))?;

        let work_db = work_dir.join("restored.db");
        std::fs::copy(&base_path, &work_db)
            .map_err(|e| FerroError::Internal(anyhow!("copy base to work dir: {e}")))?;

        let applied_wal_segments = wal_segments.len();
        let applied_mvcc_segments = mvcc_segments.len();

        if !wal_segments.is_empty() {
            let mut raw_chunks: Vec<Vec<u8>> = Vec::with_capacity(wal_segments.len());
            let mut first_hdr: Option<[u8; WAL_HEADER_SIZE]> = None;
            for seg in &wal_segments {
                let PitrIndexEntry::WalSegment {
                    file,
                    sha256,
                    header_hex,
                    ..
                } = seg
                else {
                    continue;
                };
                validate_archive_filename(file)?;
                let seg_path = archive_dir.join(file);
                ensure_regular_file_not_symlink(&seg_path)?;
                let bytes = std::fs::read(&seg_path)
                    .map_err(|e| FerroError::Internal(anyhow!("read WAL segment {file}: {e}")))?;
                let actual = sha256_bytes(&bytes);
                if &actual != sha256 {
                    return Err(FerroError::Internal(anyhow!(
                        "PITR WAL segment checksum mismatch for {file}: expected {sha256}, got {actual}"
                    )));
                }
                if first_hdr.is_none() {
                    let hdr_vec = hex::decode(header_hex).map_err(|e| {
                        FerroError::Internal(anyhow!("decode WAL header hex in {file}: {e}"))
                    })?;
                    let hdr_arr: [u8; WAL_HEADER_SIZE] = hdr_vec.try_into().map_err(|_| {
                        FerroError::Internal(anyhow!("invalid WAL header length in {file}"))
                    })?;
                    first_hdr = Some(hdr_arr);
                }
                raw_chunks.push(bytes);
            }
            let chunk_refs: Vec<&[u8]> = raw_chunks.iter().map(Vec::as_slice).collect();
            let wal_bytes = build_reconstructed_wal(
                first_hdr.as_ref().expect("non-empty wal_segments"),
                &chunk_refs,
            )?;
            std::fs::write(sidecar_path(&work_db, "-wal"), &wal_bytes)
                .map_err(|e| FerroError::Internal(anyhow!("write reconstructed -wal: {e}")))?;
        }

        if !mvcc_segments.is_empty() {
            let mut raw_chunks: Vec<Vec<u8>> = Vec::with_capacity(mvcc_segments.len());
            let mut first_hdr: Option<[u8; MVCC_LOG_HDR_SIZE]> = None;
            for seg in &mvcc_segments {
                let PitrIndexEntry::MvccSegment {
                    file,
                    sha256,
                    header_hex,
                    ..
                } = seg
                else {
                    continue;
                };
                validate_archive_filename(file)?;
                let seg_path = archive_dir.join(file);
                ensure_regular_file_not_symlink(&seg_path)?;
                let bytes = std::fs::read(&seg_path)
                    .map_err(|e| FerroError::Internal(anyhow!("read MVCC segment {file}: {e}")))?;
                let actual = sha256_bytes(&bytes);
                if &actual != sha256 {
                    return Err(FerroError::Internal(anyhow!(
                        "PITR MVCC segment checksum mismatch for {file}: expected {sha256}, got {actual}"
                    )));
                }
                if first_hdr.is_none() {
                    let hdr_vec = hex::decode(header_hex).map_err(|e| {
                        FerroError::Internal(anyhow!("decode MVCC header hex in {file}: {e}"))
                    })?;
                    let hdr_arr: [u8; MVCC_LOG_HDR_SIZE] = hdr_vec.try_into().map_err(|_| {
                        FerroError::Internal(anyhow!("invalid MVCC header length in {file}"))
                    })?;
                    first_hdr = Some(hdr_arr);
                }
                raw_chunks.push(bytes);
            }
            let chunk_refs: Vec<&[u8]> = raw_chunks.iter().map(Vec::as_slice).collect();
            let log_bytes = build_reconstructed_mvcc_log(
                first_hdr.as_ref().expect("non-empty mvcc_segments"),
                &chunk_refs,
            )?;
            std::fs::write(sidecar_path(&work_db, "-log"), &log_bytes)
                .map_err(|e| FerroError::Internal(anyhow!("write reconstructed -log: {e}")))?;
        }

        let integrity_check = checkpoint_and_verify_db(&work_db).await?;
        if integrity_check != "ok" {
            return Err(FerroError::Internal(anyhow!(
                "restored database for '{norm_key}' failed PRAGMA integrity_check: {integrity_check}"
            )));
        }
        for suffix in ["-wal", "-log", "-shm", "-tshm"] {
            let _ = std::fs::remove_file(sidecar_path(&work_db, suffix));
        }

        // Write final standalone database atomically to out_path (clearing any stale sidecars).
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    FerroError::Internal(anyhow!("create out parent {}: {e}", parent.display()))
                })?;
            }
        }
        for suffix in ["-wal", "-log", "-shm", "-tshm"] {
            let stale = sidecar_path(out_path, suffix);
            if std::fs::symlink_metadata(&stale).is_ok() {
                let _ = std::fs::remove_file(&stale);
            }
        }
        copy_file_atomic(&work_db, out_path)?;

        Ok(PitrRestoreOutcome {
            db_key: norm_key,
            target_ts_ms,
            base_id,
            base_ts_ms,
            applied_wal_segments,
            applied_mvcc_segments,
            effective_ts_ms,
            out_path: out_path.to_string_lossy().to_string(),
            integrity_check,
        })
    }

    /// Stage a timestamped restore of `db_key` safely into `<data_dir>/.pending_restore/<db_key>`
    /// so the next server start applies it via `apply_pending_restore`.
    pub async fn stage_restore_to_pending(
        &self,
        db_key: &str,
        target_ts_ms: i64,
    ) -> Result<PitrRestoreOutcome> {
        let norm_key = normalize_db_key(db_key)?;
        let pending_root = self.data_dir.join(".pending_restore");
        ensure_not_symlink(&pending_root)?;
        let dest = if let Some(id) = norm_key.strip_prefix("dbs/") {
            let dbs_dir = pending_root.join("dbs");
            ensure_not_symlink(&dbs_dir)?;
            dbs_dir.join(id)
        } else {
            pending_root.join(&norm_key)
        };
        ensure_not_symlink(&dest)?;
        self.restore_db_to_timestamp(&norm_key, target_ts_ms, &dest)
            .await
    }

    /// Prune expired segments according to `config.retention_hours`, retaining all bases needed
    /// by surviving segments (and compacting expired prefix segments on the latest base).
    pub async fn prune_expired(&self) -> Result<PitrPruneSummary> {
        let retention_ms = i64::try_from(self.config.retention_hours)
            .unwrap_or(i64::MAX / 3_600_000)
            .saturating_mul(3_600_000);
        let cutoff_ms = Utc::now().timestamp_millis().saturating_sub(retention_ms);
        self.prune_before(cutoff_ms).await
    }

    /// Prune segments older than `cutoff_ms` while preserving recovery integrity for all newer points.
    pub async fn prune_before(&self, cutoff_ms: i64) -> Result<PitrPruneSummary> {
        let _guard = self.lock.lock().await;
        let keys = self.discover_archived_dbs()?;
        let mut summary = PitrPruneSummary {
            scanned_dbs: keys.len(),
            ..Default::default()
        };

        for db_key in keys {
            self.prune_single_db(&db_key, cutoff_ms, &mut summary)
                .await?;
        }
        Ok(summary)
    }

    async fn prune_single_db(
        &self,
        db_key: &str,
        cutoff_ms: i64,
        summary: &mut PitrPruneSummary,
    ) -> Result<()> {
        let archive_dir = self.db_archive_dir(db_key)?;
        let entries = self.load_index(db_key)?;
        if entries.is_empty() {
            return Ok(());
        }

        // Group bases and their associated segments in chronological order.
        struct BaseGroup {
            base: PitrIndexEntry,
            segments: Vec<PitrIndexEntry>,
        }
        let mut groups: Vec<BaseGroup> = Vec::new();
        let mut rollovers: Vec<PitrIndexEntry> = Vec::new();
        let mut idx_by_base: BTreeMap<String, usize> = BTreeMap::new();

        for e in entries {
            match &e {
                PitrIndexEntry::Base { id, .. } => {
                    let pos = groups.len();
                    idx_by_base.insert(id.clone(), pos);
                    groups.push(BaseGroup {
                        base: e,
                        segments: Vec::new(),
                    });
                }
                PitrIndexEntry::WalSegment { base_id, .. }
                | PitrIndexEntry::MvccSegment { base_id, .. } => {
                    if let Some(&pos) = idx_by_base.get(base_id) {
                        groups[pos].segments.push(e);
                    }
                }
                PitrIndexEntry::Rollover { .. } => {
                    rollovers.push(e);
                }
            }
        }

        if groups.is_empty() {
            return Ok(());
        }

        let mut files_to_delete: HashSet<String> = HashSet::new();
        let mut surviving_groups: Vec<BaseGroup> = Vec::with_capacity(groups.len());
        let last_group_idx = groups.len() - 1;

        for (i, group) in groups.into_iter().enumerate() {
            let is_latest_base = i == last_group_idx;
            let PitrIndexEntry::Base {
                id: base_id,
                ts_ms: base_ts_ms,
                file: base_file,
                size_bytes: base_size,
                generation_id,
                mode,
                ..
            } = &group.base
            else {
                unreachable!();
            };

            if !is_latest_base {
                let all_expired = *base_ts_ms < cutoff_ms
                    && group.segments.iter().all(|s| entry_ts_ms(s) < cutoff_ms);
                if all_expired {
                    files_to_delete.insert(base_file.clone());
                    summary.pruned_bases += 1;
                    summary.bytes_freed = summary.bytes_freed.saturating_add(*base_size);
                    for seg in &group.segments {
                        if let Some((f, sz)) = entry_file_and_size(seg) {
                            files_to_delete.insert(f.to_string());
                            summary.pruned_segments += 1;
                            summary.bytes_freed = summary.bytes_freed.saturating_add(sz);
                        }
                    }
                    continue;
                }
                surviving_groups.push(group);
                continue;
            }

            // Latest base: check if there is an expired prefix of segments we can compact into a new base
            // so expired segments are actually pruned while retaining a valid base for remaining segments.
            let expired_prefix_len = group
                .segments
                .iter()
                .take_while(|s| entry_ts_ms(s) < cutoff_ms)
                .count();

            if expired_prefix_len == 0 {
                surviving_groups.push(group);
                continue;
            }

            let expired_slice = &group.segments[..expired_prefix_len];
            let last_expired = &expired_slice[expired_prefix_len - 1];
            let compact_ts_ms = entry_ts_ms(last_expired);

            // Materialize base + expired_slice into a new standalone base snapshot.
            let compacted_fname = format!("base_{compact_ts_ms}_{}.db", self.next_seq());
            let compacted_path = archive_dir.join(&compacted_fname);
            self.restore_db_to_timestamp(db_key, compact_ts_ms, &compacted_path)
                .await?;
            let (new_sha256, new_size) = sha256_file(&compacted_path)?;
            let new_base_id = compacted_fname
                .strip_suffix(".db")
                .unwrap_or(&compacted_fname)
                .to_string();

            let (
                wal_salt1,
                wal_salt2,
                wal_checkpoint_seq,
                wal_page_size,
                wal_magic,
                wal_frame_watermark,
                mvcc_salt,
                mvcc_offset_watermark,
            ) = match last_expired {
                PitrIndexEntry::WalSegment {
                    salt1,
                    salt2,
                    checkpoint_seq,
                    page_size,
                    wal_magic,
                    end_frame,
                    ..
                } => (
                    Some(*salt1),
                    Some(*salt2),
                    Some(*checkpoint_seq),
                    Some(*page_size),
                    Some(*wal_magic),
                    *end_frame,
                    None,
                    0,
                ),
                PitrIndexEntry::MvccSegment {
                    log_salt,
                    end_offset,
                    ..
                } => (
                    None,
                    None,
                    None,
                    None,
                    None,
                    0,
                    Some(*log_salt),
                    *end_offset,
                ),
                _ => (None, None, None, None, None, 0, None, 0),
            };

            let new_base = PitrIndexEntry::Base {
                id: new_base_id.clone(),
                ts_ms: compact_ts_ms,
                file: compacted_fname,
                sha256: new_sha256,
                size_bytes: new_size,
                generation_id: *generation_id,
                mode: *mode,
                wal_salt1,
                wal_salt2,
                wal_checkpoint_seq,
                wal_page_size,
                wal_magic,
                wal_frame_watermark,
                mvcc_salt,
                mvcc_offset_watermark,
            };

            // Reparent remaining non-expired segments onto new_base_id and mark expired ones for deletion.
            if base_id != &new_base_id {
                files_to_delete.insert(base_file.clone());
                summary.pruned_bases += 1;
                summary.bytes_freed = summary.bytes_freed.saturating_add(*base_size);
            }
            for seg in expired_slice {
                if let Some((f, sz)) = entry_file_and_size(seg) {
                    files_to_delete.insert(f.to_string());
                    summary.pruned_segments += 1;
                    summary.bytes_freed = summary.bytes_freed.saturating_add(sz);
                }
            }
            let remaining_segments: Vec<PitrIndexEntry> = group
                .segments
                .into_iter()
                .skip(expired_prefix_len)
                .map(|seg| reparent_segment(seg, &new_base_id))
                .collect();
            summary.compacted_bases += 1;
            surviving_groups.push(BaseGroup {
                base: new_base,
                segments: remaining_segments,
            });
        }

        let min_surviving_gen = surviving_groups
            .iter()
            .filter_map(|g| match &g.base {
                PitrIndexEntry::Base { generation_id, .. } => Some(*generation_id),
                _ => None,
            })
            .min()
            .unwrap_or(0);

        let mut new_entries = Vec::new();
        let mut rollover_iter = rollovers
            .into_iter()
            .filter(|r| match r {
                PitrIndexEntry::Rollover { to_generation, .. } => {
                    *to_generation > min_surviving_gen
                }
                _ => false,
            })
            .peekable();

        for g in surviving_groups {
            let gen_id = match &g.base {
                PitrIndexEntry::Base { generation_id, .. } => *generation_id,
                _ => 0,
            };
            while let Some(PitrIndexEntry::Rollover { to_generation, .. }) = rollover_iter.peek() {
                if *to_generation <= gen_id {
                    new_entries.push(rollover_iter.next().unwrap());
                } else {
                    break;
                }
            }
            summary.retained_bases += 1;
            summary.retained_segments += g.segments.len();
            new_entries.push(g.base);
            new_entries.extend(g.segments);
        }
        new_entries.extend(rollover_iter);

        self.rewrite_index(db_key, &new_entries)?;
        for fname in files_to_delete {
            if validate_archive_filename(&fname).is_ok() {
                let p = archive_dir.join(&fname);
                if let Err(e) = std::fs::remove_file(&p) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        warn!(path = %p.display(), error = %e, "failed to remove pruned PITR file");
                    }
                }
            }
        }
        Ok(())
    }
}

fn entry_ts_ms(entry: &PitrIndexEntry) -> i64 {
    match entry {
        PitrIndexEntry::Base { ts_ms, .. }
        | PitrIndexEntry::WalSegment { ts_ms, .. }
        | PitrIndexEntry::MvccSegment { ts_ms, .. }
        | PitrIndexEntry::Rollover { ts_ms, .. } => *ts_ms,
    }
}

fn entry_file_and_size(entry: &PitrIndexEntry) -> Option<(&str, u64)> {
    match entry {
        PitrIndexEntry::Base {
            file, size_bytes, ..
        }
        | PitrIndexEntry::WalSegment {
            file, size_bytes, ..
        }
        | PitrIndexEntry::MvccSegment {
            file, size_bytes, ..
        } => Some((file.as_str(), *size_bytes)),
        PitrIndexEntry::Rollover { .. } => None,
    }
}

fn reparent_segment(entry: PitrIndexEntry, new_base_id: &str) -> PitrIndexEntry {
    match entry {
        PitrIndexEntry::WalSegment {
            id,
            generation_id,
            ts_ms,
            file,
            sha256,
            size_bytes,
            page_size,
            wal_magic,
            salt1,
            salt2,
            checkpoint_seq,
            start_frame,
            end_frame,
            frame_count,
            commit_count,
            header_hex,
            ..
        } => PitrIndexEntry::WalSegment {
            id,
            base_id: new_base_id.to_string(),
            generation_id,
            ts_ms,
            file,
            sha256,
            size_bytes,
            page_size,
            wal_magic,
            salt1,
            salt2,
            checkpoint_seq,
            start_frame,
            end_frame,
            frame_count,
            commit_count,
            header_hex,
        },
        PitrIndexEntry::MvccSegment {
            id,
            generation_id,
            ts_ms,
            file,
            sha256,
            size_bytes,
            log_salt,
            start_offset,
            end_offset,
            tx_count,
            min_commit_ts,
            max_commit_ts,
            header_hex,
            ..
        } => PitrIndexEntry::MvccSegment {
            id,
            base_id: new_base_id.to_string(),
            generation_id,
            ts_ms,
            file,
            sha256,
            size_bytes,
            log_salt,
            start_offset,
            end_offset,
            tx_count,
            min_commit_ts,
            max_commit_ts,
            header_hex,
        },
        other => other,
    }
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{}", db_path.display(), suffix))
}

fn stat_optional_regular_file(path: &Path) -> Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(format!(
                    "refusing to read symlinked file {}",
                    path.display()
                )));
            }
            if meta.is_file() {
                Ok(Some(meta))
            } else {
                Ok(None)
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(FerroError::Internal(anyhow!(
            "stat {}: {e}",
            path.display()
        ))),
    }
}

fn read_optional_regular_file(path: &Path) -> Result<Option<Vec<u8>>> {
    let Some(meta) = stat_optional_regular_file(path)? else {
        return Ok(None);
    };
    if meta.len() == 0 {
        return Ok(None);
    }
    let bytes = std::fs::read(path)
        .map_err(|e| FerroError::Internal(anyhow!("read {}: {e}", path.display())))?;
    Ok(Some(bytes))
}

fn write_atomic_bytes(dest: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let parent = dest
        .parent()
        .ok_or_else(|| FerroError::Internal(anyhow!("path has no parent: {}", dest.display())))?;
    std::fs::create_dir_all(parent)
        .map_err(|e| FerroError::Internal(anyhow!("create dir {}: {e}", parent.display())))?;
    let tmp = parent.join(format!(".tmp_{}", Uuid::new_v4().simple()));
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|e| FerroError::Internal(anyhow!("create temp {}: {e}", tmp.display())))?;
    if let Err(e) = f.write_all(bytes).and_then(|_| f.sync_all()) {
        drop(f);
        let _ = std::fs::remove_file(&tmp);
        return Err(FerroError::Internal(anyhow!(
            "write temp {}: {e}",
            tmp.display()
        )));
    }
    drop(f);
    if let Err(e) = std::fs::rename(&tmp, dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(FerroError::Internal(anyhow!(
            "rename {} -> {}: {e}",
            tmp.display(),
            dest.display()
        )));
    }
    Ok(())
}

fn copy_file_atomic(src: &Path, dest: &Path) -> Result<()> {
    use std::io::{Read, Write};
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| FerroError::Internal(anyhow!("create dir {}: {e}", parent.display())))?;
    let tmp = parent.join(format!(".tmp_{}", Uuid::new_v4().simple()));
    let mut in_f = std::fs::File::open(src)
        .map_err(|e| FerroError::Internal(anyhow!("open {}: {e}", src.display())))?;
    let mut out_f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|e| FerroError::Internal(anyhow!("create {}: {e}", tmp.display())))?;
    let mut buf = [0u8; 64 * 1024];
    let res = (|| -> std::io::Result<()> {
        loop {
            let n = in_f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            out_f.write_all(&buf[..n])?;
        }
        out_f.sync_all()
    })();
    drop(out_f);
    if let Err(e) = res {
        let _ = std::fs::remove_file(&tmp);
        return Err(FerroError::Internal(anyhow!(
            "copy {} -> {}: {e}",
            src.display(),
            dest.display()
        )));
    }
    if let Err(e) = std::fs::rename(&tmp, dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(FerroError::Internal(anyhow!(
            "rename {} -> {}: {e}",
            tmp.display(),
            dest.display()
        )));
    }
    Ok(())
}

fn detect_db_journal_kind(db_path: &Path) -> DbJournalKind {
    use std::io::Read;
    let Ok(mut f) = std::fs::File::open(db_path) else {
        return DbJournalKind::None;
    };
    let mut hdr = [0u8; 20];
    if f.read_exact(&mut hdr).is_err() {
        return DbJournalKind::None;
    }
    match (hdr[18], hdr[19]) {
        (2, 2) => DbJournalKind::Wal,
        (4, 4) => DbJournalKind::Mvcc,
        _ => DbJournalKind::None,
    }
}

async fn checkpoint_and_verify_db(db_path: &Path) -> Result<String> {
    let path_str = db_path
        .to_str()
        .ok_or_else(|| FerroError::InvalidArgument("non-utf8 db path".into()))?;
    let db = Builder::new_local(path_str)
        .build()
        .await
        .map_err(|e| FerroError::Internal(anyhow!("open staged db {path_str}: {e}")))?;
    let conn = db
        .connect()
        .map_err(|e| FerroError::Internal(anyhow!("connect staged db {path_str}: {e}")))?;
    let _ = conn.pragma_update("wal_checkpoint", "TRUNCATE").await;
    let _ = conn.cacheflush();
    let mut rows = conn
        .query("PRAGMA integrity_check", ())
        .await
        .map_err(|e| FerroError::Internal(anyhow!("integrity_check failed: {e}")))?;
    let mut verdict = String::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|e| FerroError::Internal(anyhow!("integrity_check row error: {e}")))?
    {
        let val: String = row
            .get(0)
            .map_err(|e| FerroError::Internal(anyhow!("integrity_check col error: {e}")))?;
        if !verdict.is_empty() {
            verdict.push_str("; ");
        }
        verdict.push_str(&val);
    }
    drop(rows);
    drop(conn);
    drop(db);
    if verdict.is_empty() {
        verdict = "empty".to_string();
    }
    Ok(verdict)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_standard_vector() {
        assert_eq!(crc32c_append(0, b"123456789"), 0xe306_9283);
    }

    #[test]
    fn db_key_normalization_and_traversal_rejection() {
        assert_eq!(normalize_db_key("core").unwrap(), "core.db");
        assert_eq!(normalize_db_key("core.db").unwrap(), "core.db");
        assert_eq!(normalize_db_key("kv.db").unwrap(), "kv.db");
        assert_eq!(normalize_db_key("queue.db").unwrap(), "queue.db");
        assert_eq!(normalize_db_key("search.db").unwrap(), "search.db");
        assert_eq!(normalize_db_key("actors").unwrap(), "actors.db");
        assert_eq!(normalize_db_key("actors.db").unwrap(), "actors.db");
        assert_eq!(normalize_db_key("dbs/app_1").unwrap(), "dbs/app_1.db");
        assert_eq!(normalize_db_key("dbs/app-2.db").unwrap(), "dbs/app-2.db");

        for bad in [
            "",
            "../core.db",
            "dbs/../core.db",
            "dbs/sub/a.db",
            "/etc/passwd",
            "dbs/.db",
            "unknown.db",
        ] {
            assert!(normalize_db_key(bad).is_err(), "expected error for {bad}");
        }
    }

    fn make_test_wal_header(
        magic: u32,
        page_size: u32,
        ckpt_seq: u32,
        salt1: u32,
        salt2: u32,
    ) -> [u8; WAL_HEADER_SIZE] {
        let mut hdr = [0u8; WAL_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&magic.to_be_bytes());
        hdr[4..8].copy_from_slice(&WAL_FILE_FORMAT.to_be_bytes());
        hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
        hdr[12..16].copy_from_slice(&ckpt_seq.to_be_bytes());
        hdr[16..20].copy_from_slice(&salt1.to_be_bytes());
        hdr[20..24].copy_from_slice(&salt2.to_be_bytes());
        let (c1, c2) = checksum_wal(&hdr[0..24], (0, 0), (magic & 1) != 0);
        hdr[24..28].copy_from_slice(&c1.to_be_bytes());
        hdr[28..32].copy_from_slice(&c2.to_be_bytes());
        hdr
    }

    fn append_test_wal_frame(
        buf: &mut Vec<u8>,
        hdr: &WalHeaderInfo,
        prev_c: &mut (u32, u32),
        page_no: u32,
        db_size: u32,
        salts: (u32, u32),
        fill_byte: u8,
    ) {
        let mut frame = vec![fill_byte; WAL_FRAME_HEADER_SIZE + hdr.page_size as usize];
        frame[0..4].copy_from_slice(&page_no.to_be_bytes());
        frame[4..8].copy_from_slice(&db_size.to_be_bytes());
        frame[8..12].copy_from_slice(&salts.0.to_be_bytes());
        frame[12..16].copy_from_slice(&salts.1.to_be_bytes());
        let big = (hdr.magic & 1) != 0;
        let c = checksum_wal(&frame[0..8], *prev_c, big);
        let c = checksum_wal(&frame[WAL_FRAME_HEADER_SIZE..], c, big);
        frame[16..20].copy_from_slice(&c.0.to_be_bytes());
        frame[20..24].copy_from_slice(&c.1.to_be_bytes());
        *prev_c = c;
        buf.extend_from_slice(&frame);
    }

    #[test]
    fn wal_parser_filters_uncommitted_and_salt_mismatch_frames() {
        let raw_hdr = make_test_wal_header(WAL_MAGIC_LE, 512, 1, 0x1122_3344, 0x5566_7788);
        let hdr = parse_wal_header(&raw_hdr).unwrap().unwrap();
        let mut wal = raw_hdr.to_vec();
        let mut prev_c = (hdr.checksum_1, hdr.checksum_2);

        // Tx 1: 2 frames, committed on frame 2
        append_test_wal_frame(
            &mut wal,
            &hdr,
            &mut prev_c,
            1,
            0,
            (hdr.salt_1, hdr.salt_2),
            0xaa,
        );
        append_test_wal_frame(
            &mut wal,
            &hdr,
            &mut prev_c,
            2,
            2,
            (hdr.salt_1, hdr.salt_2),
            0xbb,
        );
        // Tx 2: uncommitted frame (db_size == 0)
        append_test_wal_frame(
            &mut wal,
            &hdr,
            &mut prev_c,
            3,
            0,
            (hdr.salt_1, hdr.salt_2),
            0xcc,
        );
        // Trailing frame with mismatched salt (recycled tail)
        append_test_wal_frame(
            &mut wal,
            &hdr,
            &mut prev_c,
            4,
            4,
            (0xdead_beef, hdr.salt_2),
            0xdd,
        );

        let scan = scan_wal_committed_frames(&wal).unwrap().unwrap();
        assert_eq!(scan.committed_frames, 2);
        assert_eq!(scan.commit_frame_indices, vec![1]);
    }
}

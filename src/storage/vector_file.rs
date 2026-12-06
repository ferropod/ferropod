use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use anyhow::{ensure, Context, Result};
use memmap2::Mmap;
use sha2::{Digest, Sha256};
use tantivy::DocId;

use crate::config::SearchVectorQuantization as Encoding;
use crate::storage::search_store::MAX_EMBEDDING_DIMENSIONS;

const MAGIC: &[u8; 8] = b"FPVEC001";
const RECORD_HEADER_BYTES: usize = 10;
const CHECKSUM_BYTES: usize = 32;

fn temporary_prefix() -> &'static str {
    static PREFIX: OnceLock<String> = OnceLock::new();
    PREFIX.get_or_init(|| format!("vector-{}-", uuid::Uuid::new_v4()))
}

pub(super) fn abandoned_temporary_file(name: &str) -> bool {
    name.starts_with("vector-") && name.ends_with(".part") && !name.starts_with(temporary_prefix())
}

fn encoding_id(encoding: Encoding) -> u8 {
    match encoding {
        Encoding::Float32 => 0,
        Encoding::Int8 => 1,
        Encoding::Binary => 2,
    }
}

fn payload_bytes(encoding: Encoding, dimensions: usize) -> usize {
    match encoding {
        Encoding::Float32 => 4 * dimensions,
        Encoding::Int8 => dimensions,
        Encoding::Binary => dimensions.div_ceil(8),
    }
}

fn encode(vector: impl Iterator<Item = f32> + Clone, encoding: Encoding) -> Option<(Vec<u8>, f32)> {
    let peak = vector.clone().try_fold(0.0f32, |peak, component| {
        component.is_finite().then(|| peak.max(component.abs()))
    })?;
    if peak == 0.0 {
        return None;
    }
    let encoded = match encoding {
        Encoding::Float32 => {
            let norm = vector
                .clone()
                .map(|component| f64::from(component).powi(2))
                .sum::<f64>()
                .sqrt();
            let bytes = vector
                .flat_map(|component| ((f64::from(component) / norm) as f32).to_le_bytes())
                .collect();
            (bytes, 1.0)
        }
        Encoding::Int8 => {
            let mut norm_squared = 0u32;
            let bytes = vector
                .map(|component| {
                    let quantized = ((component / peak) * 127.0).round() as i8;
                    norm_squared += i32::from(quantized).pow(2) as u32;
                    quantized as u8
                })
                .collect();
            (bytes, (norm_squared as f32).sqrt().recip())
        }
        Encoding::Binary => {
            let mut bytes = Vec::new();
            for (dimension, component) in vector.enumerate() {
                if dimension.is_multiple_of(8) {
                    bytes.push(0u8);
                }
                if component >= 0.0 {
                    bytes[dimension / 8] |= 1 << (dimension % 8);
                }
            }
            (bytes, 1.0)
        }
    };
    Some(encoded)
}

#[derive(Clone)]
enum VectorBytes {
    Query(Arc<[u8]>),
    Disk { map: Arc<Mmap>, range: Range<usize> },
}

#[derive(Clone)]
pub(super) struct VectorPoint {
    payload: VectorBytes,
    inverse_norm: f32,
    pub(super) dimensions: usize,
    encoding: Encoding,
}

impl VectorPoint {
    pub(super) fn query(vector: &[f32], encoding: Encoding) -> Option<Self> {
        let (payload, inverse_norm) = encode(vector.iter().copied(), encoding)?;
        Some(Self {
            payload: VectorBytes::Query(payload.into()),
            inverse_norm,
            dimensions: vector.len(),
            encoding,
        })
    }

    fn bytes(&self) -> &[u8] {
        match &self.payload {
            VectorBytes::Query(bytes) => bytes,
            VectorBytes::Disk { map, range } => &map[range.clone()],
        }
    }

    fn similarity(&self, bytes: &[u8], inverse_norm: f32) -> f32 {
        debug_assert_eq!(self.bytes().len(), bytes.len());
        match self.encoding {
            Encoding::Float32 => {
                let (left, _) = self.bytes().as_chunks::<4>();
                let (right, _) = bytes.as_chunks::<4>();
                left.iter()
                    .zip(right)
                    .map(|(&left, &right)| f32::from_le_bytes(left) * f32::from_le_bytes(right))
                    .sum::<f32>()
                    .clamp(-1.0, 1.0)
            }
            Encoding::Int8 => {
                let dot = self
                    .bytes()
                    .iter()
                    .zip(bytes)
                    .map(|(&left, &right)| i32::from(left as i8) * i32::from(right as i8))
                    .sum::<i32>();
                (dot as f32 * self.inverse_norm * inverse_norm).clamp(-1.0, 1.0)
            }
            Encoding::Binary => {
                let differing = self
                    .bytes()
                    .iter()
                    .zip(bytes)
                    .map(|(&left, &right)| (left ^ right).count_ones())
                    .sum::<u32>();
                1.0 - 2.0 * differing as f32 / self.dimensions as f32
            }
        }
    }
}

impl VectorPoint {
    pub(super) fn distance(&self, other: &Self) -> f32 {
        debug_assert_eq!(self.dimensions, other.dimensions);
        debug_assert_eq!(self.encoding, other.encoding);
        1.0 - self.similarity(other.bytes(), other.inverse_norm)
    }
}

pub(super) struct VectorRecord {
    pub(super) doc_id: DocId,
    pub(super) dimensions: usize,
    inverse_norm: f32,
    range: Range<usize>,
}

pub(super) struct VectorFile {
    map: Arc<Mmap>,
    encoding: Encoding,
    body: Range<usize>,
}

impl VectorFile {
    pub(super) fn open_or_build(
        path: &Path,
        encoding: Encoding,
        segment_id: &str,
        max_doc: DocId,
        populate: impl FnOnce(&mut VectorFileWriter<'_>) -> Result<()>,
    ) -> Result<Self> {
        let mut header = Vec::from(MAGIC.as_slice());
        header.push(encoding_id(encoding));
        header.extend(max_doc.to_le_bytes());
        header.extend(segment_id.as_bytes());
        if let Ok(file) = Self::open(path, encoding, &header, max_doc) {
            return Ok(file);
        }

        let dir = path
            .parent()
            .context("vector file has no parent directory")?;
        fs::create_dir_all(dir)?;
        let mut temp = tempfile::Builder::new()
            .prefix(temporary_prefix())
            .suffix(".part")
            .tempfile_in(dir)?;
        {
            let mut writer = VectorFileWriter {
                output: BufWriter::new(temp.as_file_mut()),
                checksum: Sha256::new(),
                encoding,
            };
            writer.write(&header)?;
            populate(&mut writer)?;
            let checksum = writer.checksum.finalize();
            writer.output.write_all(&checksum)?;
            writer.output.flush()?;
        }
        // Open and validate our private inode before publishing it. Existing mappings remain
        // valid when an older file is replaced because its inode is never mutated.
        let mapped = Self::open(temp.path(), encoding, &header, max_doc)?;
        temp.persist(path)?;
        Ok(mapped)
    }

    fn open(path: &Path, encoding: Encoding, header: &[u8], max_doc: DocId) -> Result<Self> {
        let file = File::open(path)?;
        // SAFETY: All writers publish an immutable file by renaming a new inode. Cleanup only
        // unlinks cache files. The cache directory is private platform data.
        let map = Arc::new(unsafe { Mmap::map(&file)? });
        ensure!(
            map.len() >= header.len() + CHECKSUM_BYTES,
            "truncated vector file"
        );
        ensure!(map.starts_with(header), "unexpected vector file header");
        let body = header.len()..map.len() - CHECKSUM_BYTES;
        let checksum = Sha256::digest(&map[..body.end]);
        ensure!(
            checksum[..] == map[body.end..],
            "invalid vector file checksum"
        );
        let vectors = Self {
            map,
            encoding,
            body,
        };
        let mut cursor = vectors.body.start;
        let mut next_doc_id = 0;
        while cursor < vectors.body.end {
            let record = vectors
                .read_record(&mut cursor)
                .context("invalid vector record")?;
            ensure!(
                record.doc_id >= next_doc_id && record.doc_id < max_doc,
                "invalid document order in vector file"
            );
            next_doc_id = record.doc_id + 1;
        }
        Ok(vectors)
    }

    fn read_record(&self, cursor: &mut usize) -> Option<VectorRecord> {
        let start = *cursor + RECORD_HEADER_BYTES;
        let header = self.map.get(*cursor..start)?;
        let doc_id = u32::from_le_bytes(header[..4].try_into().ok()?);
        let dimensions = u16::from_le_bytes(header[4..6].try_into().ok()?) as usize;
        let inverse_norm = f32::from_le_bytes(header[6..10].try_into().ok()?);
        if dimensions == 0
            || dimensions > MAX_EMBEDDING_DIMENSIONS
            || !inverse_norm.is_finite()
            || inverse_norm <= 0.0
        {
            return None;
        }
        let end = start + payload_bytes(self.encoding, dimensions);
        if end > self.body.end {
            return None;
        }
        *cursor = end;
        Some(VectorRecord {
            doc_id,
            dimensions,
            inverse_norm,
            range: start..end,
        })
    }

    pub(super) fn records(&self) -> impl Iterator<Item = VectorRecord> + '_ {
        let mut cursor = self.body.start;
        std::iter::from_fn(move || {
            (cursor < self.body.end)
                .then(|| self.read_record(&mut cursor))
                .flatten()
        })
    }

    pub(super) fn point(&self, record: VectorRecord) -> VectorPoint {
        VectorPoint {
            payload: VectorBytes::Disk {
                map: self.map.clone(),
                range: record.range,
            },
            inverse_norm: record.inverse_norm,
            dimensions: record.dimensions,
            encoding: self.encoding,
        }
    }

    pub(super) fn similarity(&self, query: &VectorPoint, record: &VectorRecord) -> f32 {
        query.similarity(&self.map[record.range.clone()], record.inverse_norm)
    }
}

pub(super) struct VectorFileWriter<'a> {
    output: BufWriter<&'a mut File>,
    checksum: Sha256,
    encoding: Encoding,
}

impl VectorFileWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.output.write_all(bytes)?;
        self.checksum.update(bytes);
        Ok(())
    }

    pub(super) fn push(&mut self, doc_id: DocId, embedding: &[u8]) -> Result<()> {
        let (floats, _) = embedding.as_chunks::<4>();
        let Some((payload, inverse_norm)) = encode(
            floats.iter().copied().map(f32::from_le_bytes),
            self.encoding,
        ) else {
            return Ok(());
        };
        let mut header = [0; RECORD_HEADER_BYTES];
        header[..4].copy_from_slice(&doc_id.to_le_bytes());
        header[4..6].copy_from_slice(&(floats.len() as u16).to_le_bytes());
        header[6..10].copy_from_slice(&inverse_norm.to_le_bytes());
        self.write(&header)?;
        self.write(&payload)
    }
}

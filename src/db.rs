use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt, fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use chacha20poly1305::{
    XChaCha20Poly1305,
    XNonce, // XChaCha20 uses 24-byte nonces
    aead::{Aead, AeadInOut, KeyInit, Payload},
};
use crossbeam_channel::{Receiver, RecvTimeoutError, TryRecvError};
use geo::Point;
use redb::{
    CompactionMode, ConcurrencyMode, Database, ReadOnlyTable, ReadTransaction, ReadableDatabase,
    ReadableTable, Table, TableDefinition, WriteTransaction,
};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

pub use crate::configs::{
    ConfigError, GroupingConfig, GuiConfig, HdrConfig, PaletteConfig, PaletteSort, PdfConfig,
    RenameConfig,
};
use crate::{
    configs::{
        load_or_init_config, save_grouping_config as save_grouping_cfg,
        save_gui_config as save_gui_cfg, save_map_selection as save_map_sel,
        save_rename_config as save_rename_cfg,
    },
    image_features::ImageFeatures,
};

const DB_FILE_NAME_PDQHASH: &str = "phdupes_redb";
const DB_FILE_NAME_FEATURES: &str = "phdupes_features";
const DB_FILE_NAME_PIXELHASH: &str = "phdupes_pixelhash";
const DB_FILE_NAME_COEFFICIENTS: &str = "phdupes_coefficients";
const DB_FILE_NAME_IGNORED: &str = "phdupes_ignored";
const DB_FILE_NAME_IGNORED_PDQMAP: &str = "phdupes_ignored_pdqmap";
const DB_FILE_NAME_RATINGS: &str = "phdupes_ratings";

pub type DbTable = TableDefinition<'static, &'static [u8; 32], &'static [u8]>;

const TABLE_HASH: DbTable = TableDefinition::new("pdqhash");
const TABLE_META: DbTable = TableDefinition::new("file_metadata");
const TABLE_FEATURES: DbTable = TableDefinition::new(DB_FILE_NAME_FEATURES);
const TABLE_COEFFICIENTS: DbTable = TableDefinition::new(DB_FILE_NAME_COEFFICIENTS);
const TABLE_PIXELHASH: DbTable = TableDefinition::new(DB_FILE_NAME_PIXELHASH);
const TABLE_IGNORED: DbTable = TableDefinition::new(DB_FILE_NAME_IGNORED);
const TABLE_IGNORED_PDQMAP: DbTable = TableDefinition::new(DB_FILE_NAME_IGNORED_PDQMAP);
const TABLE_RATINGS: DbTable = TableDefinition::new(DB_FILE_NAME_RATINGS);

/// Version of the PDQ pipeline whose output is stored in hash_db and coeff_db.
///
/// Bump this whenever something that changes hash bits changes: DCT_FREQ_OFFSET,
/// JAROSZ_WINDOW_DIVISOR, RESIZE_ALG, the luma weights, or the pre-downsample
/// size. The version is written as a leading byte on the stored value and a
/// mismatch is reported as a cache miss, so stale entries are recomputed and
/// overwritten on the next scan instead of being silently mixed with current
/// ones.
///
/// `ignored_db` and `ignored_pdqmap_db` are deliberately NOT versioned and are
/// NEVER deleted by `--prune`. `ignored_db` is keyed by blake3 `content_hash`,
/// so the ignore list survives algorithm changes and works regardless of which
/// directory the duplicate finder is started in; stale entries are only removed
/// explicitly via `--unignore`.
pub const PDQ_ALGO_VERSION: u8 = 2;

// Encryption overhead: 24-byte nonce + 16-byte Poly1305 tag
const ENCRYPTION_OVERHEAD: usize = 24 + 16;

const TOTAL_OVERHEAD: usize = ENCRYPTION_OVERHEAD;

/// Domain error type for database, crypto, and config operations.
#[derive(Debug)]
#[non_exhaustive]
pub enum DbError {
    Io(std::io::Error),
    Config(ConfigError),
    Redb(redb::Error),
    Postcard(postcard::Error),
    DecryptionFailed { table: &'static str },
    InvalidFormat { table: &'static str, detail: &'static str },
    EncryptionFailed,
    RngFailed(getrandom::Error),
    SystemTime(std::time::SystemTimeError),
    LockTimeout(Duration),
    NoCacheDir,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "database I/O error: {err}"),
            Self::Config(err) => write!(f, "{err}"),
            Self::Redb(err) => write!(f, "redb error: {err}"),
            Self::Postcard(err) => write!(f, "deserialization error: {err}"),
            Self::DecryptionFailed { table } => {
                write!(f, "decryption failed in table '{table}'")
            },
            Self::InvalidFormat { table, detail } => {
                write!(f, "invalid record format in table '{table}': {detail}")
            },
            Self::EncryptionFailed => write!(f, "AEAD encryption failed"),
            Self::RngFailed(err) => write!(f, "random number generator failed: {err}"),
            Self::SystemTime(err) => write!(f, "system clock error: {err}"),
            Self::LockTimeout(dur) => {
                write!(
                    f,
                    "timeout waiting {}s for database lock from another process",
                    dur.as_secs()
                )
            },
            Self::NoCacheDir => write!(f, "no cache directory found"),
        }
    }
}

impl std::error::Error for DbError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Config(err) => Some(err),
            Self::Redb(err) => Some(err),
            Self::Postcard(err) => Some(err),
            Self::RngFailed(err) => Some(err),
            Self::SystemTime(err) => Some(err),
            Self::DecryptionFailed { .. }
            | Self::InvalidFormat { .. }
            | Self::EncryptionFailed
            | Self::LockTimeout(_)
            | Self::NoCacheDir => None,
        }
    }
}

impl From<std::io::Error> for DbError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<ConfigError> for DbError {
    fn from(err: ConfigError) -> Self {
        Self::Config(err)
    }
}

impl From<redb::Error> for DbError {
    fn from(err: redb::Error) -> Self {
        Self::Redb(err)
    }
}

impl From<redb::DatabaseError> for DbError {
    fn from(err: redb::DatabaseError) -> Self {
        Self::Redb(err.into())
    }
}

impl From<redb::TransactionError> for DbError {
    fn from(err: redb::TransactionError) -> Self {
        Self::Redb(err.into())
    }
}

impl From<redb::TableError> for DbError {
    fn from(err: redb::TableError) -> Self {
        Self::Redb(err.into())
    }
}

impl From<redb::CommitError> for DbError {
    fn from(err: redb::CommitError) -> Self {
        Self::Redb(err.into())
    }
}

impl From<redb::StorageError> for DbError {
    fn from(err: redb::StorageError) -> Self {
        Self::Redb(err.into())
    }
}

impl From<postcard::Error> for DbError {
    fn from(err: postcard::Error) -> Self {
        Self::Postcard(err)
    }
}

impl From<getrandom::Error> for DbError {
    fn from(err: getrandom::Error) -> Self {
        Self::RngFailed(err)
    }
}

impl From<std::time::SystemTimeError> for DbError {
    fn from(err: std::time::SystemTimeError) -> Self {
        Self::SystemTime(err)
    }
}

/// Hash algorithm selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum HashAlgorithm {
    #[default]
    PdqHash,
}

type DbReadOnlyTable = ReadOnlyTable<&'static [u8; 32], &'static [u8]>;
type DbWriteTable<'txn> = Table<'txn, &'static [u8; 32], &'static [u8]>;

/// Short-lived batched read handle that shares a single `ReadTransaction` and
/// reuses opened `ReadOnlyTable` handles across multiple lookups.
///
/// Drop between scan chunks so MVCC does not pin old snapshots while the
/// background writer commits.
#[allow(dead_code)]
pub struct ReadSession<'a> {
    ctx: &'a AppContext,
    txn: ReadTransaction,
    meta_table: Option<DbReadOnlyTable>,
    hash_table: Option<DbReadOnlyTable>,
    feature_table: Option<DbReadOnlyTable>,
    coeff_table: Option<DbReadOnlyTable>,
    pixel_table: Option<DbReadOnlyTable>,
    ignored_table: Option<DbReadOnlyTable>,
}

#[allow(dead_code)]
impl<'a> ReadSession<'a> {
    fn open_meta(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.meta_table {
            return Ok(table);
        }
        Ok(self.meta_table.insert(self.txn.open_table(self.ctx.meta_db)?))
    }

    fn open_hash(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.hash_table {
            return Ok(table);
        }
        Ok(self.hash_table.insert(self.txn.open_table(self.ctx.hash_db)?))
    }

    fn open_feature(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.feature_table {
            return Ok(table);
        }
        Ok(self.feature_table.insert(self.txn.open_table(self.ctx.feature_db)?))
    }

    fn open_coeff(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.coeff_table {
            return Ok(table);
        }
        Ok(self.coeff_table.insert(self.txn.open_table(self.ctx.coeff_db)?))
    }

    fn open_pixel(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.pixel_table {
            return Ok(table);
        }
        Ok(self.pixel_table.insert(self.txn.open_table(self.ctx.pixel_db)?))
    }

    fn open_ignored(&mut self) -> Result<&DbReadOnlyTable, DbError> {
        if let Some(ref table) = self.ignored_table {
            return Ok(table);
        }
        Ok(self.ignored_table.insert(self.txn.open_table(self.ctx.ignored_db)?))
    }

    pub fn get_content_hash(&mut self, meta_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let ctx = self.ctx;
        let table = self.open_meta()?;
        let Some(encrypted_guard) = table.get(meta_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) = ctx.decrypt_value(meta_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: "file_metadata" });
        };
        if decrypted.len() != 40 {
            eprintln!("[ERROR] get_content_hash Corrupted mh={:x?}", meta_hash);
            return Err(DbError::InvalidFormat {
                table: "file_metadata",
                detail: "expected 40 bytes",
            });
        }
        let Some(&arr) = decrypted.first_chunk::<32>() else {
            return Err(DbError::InvalidFormat {
                table: "file_metadata",
                detail: "expected 40 bytes",
            });
        };
        Ok(Some(arr))
    }

    pub fn get_pdqhash(&mut self, content_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let ctx = self.ctx;
        let table = self.open_hash()?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) = ctx.decrypt_value(content_hash, encrypted_guard.value()) else {
            eprintln!("[ERROR-DB] get_pdqhash Corrupted content_hash={:x?}", content_hash);
            return Err(DbError::DecryptionFailed { table: "pdqhash" });
        };
        match decrypted.split_first() {
            Some((&PDQ_ALGO_VERSION, rest)) if rest.len() == 32 => {
                let mut arr = [0u8; 32];
                arr.copy_from_slice(rest);
                Ok(Some(arr))
            },
            _ => Ok(None),
        }
    }

    pub fn get_features(
        &mut self,
        content_hash: &[u8; 32],
    ) -> Result<Option<ImageFeatures>, DbError> {
        let ctx = self.ctx;
        let table = self.open_feature()?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) = ctx.decrypt_value(content_hash, encrypted_guard.value()) else {
            eprintln!("[ERROR] get_features Corrupted ch={:x?}", content_hash);
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_FEATURES });
        };
        Ok(Some(ImageFeatures::from_bytes(&decrypted)?))
    }

    pub fn get_coefficients(
        &mut self,
        content_hash: &[u8; 32],
    ) -> Result<Option<Vec<f32>>, DbError> {
        let ctx = self.ctx;
        let table = self.open_coeff()?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) = ctx.decrypt_value(content_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_COEFFICIENTS });
        };
        let Some((&PDQ_ALGO_VERSION, rest)) = decrypted.split_first() else {
            return Ok(None);
        };
        let cached = CachedCoefficients::from_bytes(rest)?;
        Ok(Some(cached.coefficients))
    }

    pub fn get_pixel_hash(&mut self, content_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let ctx = self.ctx;
        let table = self.open_pixel()?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) = ctx.decrypt_value(content_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_PIXELHASH });
        };
        let arr: [u8; 32] = decrypted.try_into().map_err(|_| DbError::InvalidFormat {
            table: DB_FILE_NAME_PIXELHASH,
            detail: "expected 32 bytes",
        })?;
        Ok(Some(arr))
    }

    #[must_use]
    pub fn is_ignored(&mut self, content_hash: &[u8; 32]) -> bool {
        let ctx = self.ctx;
        let Ok(table) = self.open_ignored() else {
            return false;
        };
        match table.get(content_hash) {
            Ok(Some(encrypted_guard)) => {
                let Some(decrypted) = ctx.decrypt_value(content_hash, encrypted_guard.value())
                else {
                    ctx.log_ignored_corrupt_once("is_ignored");
                    return false;
                };
                match IgnoredEntry::from_bytes(&decrypted) {
                    Ok(entry) => entry.ignored,
                    Err(_) => {
                        ctx.log_ignored_corrupt_once("is_ignored");
                        false
                    },
                }
            },
            _ => false,
        }
    }

    #[must_use]
    pub fn lookup_cached_features(
        &mut self,
        metadata: &fs::Metadata,
        unique_file_id: u128,
    ) -> Option<ImageFeatures> {
        let meta_key = compute_meta_key_from_metadata(&self.ctx.meta_key, metadata, unique_file_id);
        let content_hash = self.get_content_hash(&meta_key).ok()??;
        if content_hash == [0u8; 32] {
            return None;
        }
        self.get_features(&content_hash).ok().flatten()
    }
}

/// PDQ coefficients stored separately (only in duplicate finder mode).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedCoefficients {
    pub coefficients: Vec<f32>,
}

impl CachedCoefficients {
    pub fn to_bytes(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// Entry in the ignored files database.
/// Key: blake3 content_hash (32 bytes).
/// Every file in a duplicate group is registered here on scan completion
/// with `ignored: false`. The flag is set to `true` when the user presses Q.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IgnoredEntry {
    pub pdqhash: Option<[u8; 32]>,
    pub group_uuid: [u8; 16], // 128-bit UUID grouping files by similarity
    pub timestamp: u64,       // Unix epoch seconds when the entry was created/updated
    pub ignored: bool,        // true = user explicitly ignored this file
}

impl IgnoredEntry {
    pub fn to_bytes(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// Result of background enrichment for a file.
/// This struct is designed to be extensible - add new fields as needed.
#[derive(Debug, Clone)]
pub struct EnrichmentResult {
    pub unique_file_id: u128,
    pub content_hash: [u8; 32],
    pub gps_pos: Option<Point<f64>>,
    pub exif_timestamp: Option<i64>,
    pub features: Option<ImageFeatures>,
}

pub struct AppContext {
    pub env: Arc<Database>,
    pub hash_db: DbTable,
    pub meta_db: DbTable,
    pub feature_db: DbTable,
    pub coeff_db: DbTable, // Separate DB for PDQ coefficients
    pub pixel_db: DbTable,
    pub ignored_db: DbTable, // Registered/ignored files (duplicate finder)
    pub ignored_pdqmap_db: DbTable, // Maps pdqhash → UUID for cross-session stability
    pub ratings_db: DbTable, // Encrypted 1..=5 star ratings keyed by content_hash
    pub content_key: [u8; 32],
    pub meta_key: [u8; 32],
    pub grouping_config: GroupingConfig,
    pub gui_config: GuiConfig,
    pub rename_config: RenameConfig,
    pub pdf_config: PdfConfig,
    pub locations: HashMap<String, Point<f64>>,
    pub map_providers: HashMap<String, String>,
    pub selected_provider: String,
    pub saved_searches: HashMap<String, crate::configs::SavedSearch>,
    pub tile_cache_path: PathBuf, // Path for walkers to store images
    cipher: XChaCha20Poly1305,
    logged_ignored_corrupt: AtomicBool,
}

impl fmt::Debug for AppContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppContext")
            .field("grouping_config", &self.grouping_config)
            .field("gui_config", &self.gui_config)
            .field("locations_count", &self.locations.len())
            .field("selected_provider", &self.selected_provider)
            .field("tile_cache_path", &self.tile_cache_path)
            .field("content_key", &"[redacted]")
            .field("meta_key", &"[redacted]")
            .field("cipher", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl Drop for AppContext {
    fn drop(&mut self) {
        self.content_key.zeroize();
        self.meta_key.zeroize();
    }
}

/// Database update type.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum HashValue {
    PdqHash([u8; 32]),
}

// (Meta Update, Hash Update, Feature Update, Coefficients Update, Pixel Hash)
pub type DbUpdate = (
    Option<([u8; 32], [u8; 32])>,           // Meta: meta_key -> content_hash
    Option<([u8; 32], HashValue)>,          // Hash: content_hash -> pdqhash
    Option<([u8; 32], ImageFeatures)>,      // Features: content_hash -> ImageFeatures
    Option<([u8; 32], CachedCoefficients)>, /* Coefficients: content_hash -> coefficients (dupe mode only) */
    Option<([u8; 32], [u8; 32])>,           // Pixel Hash
);

/// Pair of `(content_hash, optional_pdqhash)` used for duplicate group registration.
pub type GroupEntry = ([u8; 32], Option<[u8; 32]>);

/// Compute the meta_key from file metadata.
///
/// The meta_key is derived from:
/// - `mtime_ns`: modification time in nanoseconds since UNIX_EPOCH
/// - `size`: file size in bytes
/// - `unique_file_id`: filesystem identity (dev, inode or equivalent)
///
/// This allows cache hits even after file renames (same inode).
#[inline]
#[must_use]
pub fn compute_meta_key(
    meta_key_secret: &[u8; 32],
    mtime_ns: u64,
    size: u64,
    unique_file_id: u128,
) -> [u8; 32] {
    let mut mh = blake3::Hasher::new_keyed(meta_key_secret);
    mh.update(&mtime_ns.to_le_bytes());
    mh.update(&size.to_le_bytes());
    // Bind to filesystem identity (dev, inode) - survives renames
    mh.update(&unique_file_id.to_le_bytes());
    *mh.finalize().as_bytes()
}

/// Convenience function to compute meta_key from `std::fs::Metadata`.
#[inline]
#[must_use]
pub fn compute_meta_key_from_metadata(
    meta_key_secret: &[u8; 32],
    metadata: &std::fs::Metadata,
    unique_file_id: u128,
) -> [u8; 32] {
    let mtime = metadata.modified().unwrap_or(UNIX_EPOCH);
    let mtime_ns = mtime.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
    let size = metadata.len();
    compute_meta_key(meta_key_secret, mtime_ns, size, unique_file_id)
}

/// Cached view-mode data fetched in a single read transaction.
#[derive(Debug, Clone)]
pub struct CachedViewEntry {
    pub content_hash: [u8; 32],
    pub features: Option<ImageFeatures>,
    pub pdqhash: Option<[u8; 32]>,
}

/// Create a `DbUpdate` for caching enrichment results (view mode).
/// This is the canonical way to create database updates.
#[must_use]
pub fn create_feature_update(
    meta_key_secret: &[u8; 32],
    path: &Path,
    unique_file_id: u128,
    content_hash: [u8; 32],
    features: ImageFeatures,
) -> Option<DbUpdate> {
    let metadata = fs::metadata(path).ok()?;
    let meta_key = compute_meta_key_from_metadata(meta_key_secret, &metadata, unique_file_id);

    Some((Some((meta_key, content_hash)), None, Some((content_hash, features)), None, None))
}

/// Create a `DbUpdate` for caching on-demand PDQ hash and DCT coefficients, optionally updating
/// `ImageFeatures` (e.g., to persist `TAG_DERIVED_PDQ_QUALITY`).
#[must_use]
pub fn create_pdq_hash_update(
    meta_key_secret: &[u8; 32],
    path: &Path,
    unique_file_id: u128,
    content_hash: [u8; 32],
    pdqhash: [u8; 32],
    coefficients: Vec<f32>,
    features: Option<ImageFeatures>,
) -> Option<DbUpdate> {
    let metadata = fs::metadata(path).ok()?;
    let meta_key = compute_meta_key_from_metadata(meta_key_secret, &metadata, unique_file_id);

    Some((
        Some((meta_key, content_hash)),
        Some((content_hash, HashValue::PdqHash(pdqhash))),
        features.map(|f| (content_hash, f)),
        Some((content_hash, CachedCoefficients { coefficients })),
        None,
    ))
}

struct PendingBatch {
    meta: BTreeMap<[u8; 32], [u8; 32]>,
    hash: BTreeMap<[u8; 32], HashValue>,
    feature: BTreeMap<[u8; 32], ImageFeatures>,
    coeff: BTreeMap<[u8; 32], CachedCoefficients>,
    pixel: BTreeMap<[u8; 32], [u8; 32]>,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            meta: BTreeMap::new(),
            hash: BTreeMap::new(),
            feature: BTreeMap::new(),
            coeff: BTreeMap::new(),
            pixel: BTreeMap::new(),
        }
    }

    fn push(&mut self, update: DbUpdate) {
        let (m, h, f, c, p) = update;
        if let Some((k, v)) = m {
            self.meta.insert(k, v);
        }
        if let Some((k, v)) = h {
            self.hash.insert(k, v);
        }
        if let Some((k, v)) = f {
            self.feature.insert(k, v);
        }
        if let Some((k, v)) = c {
            self.coeff.insert(k, v);
        }
        if let Some((k, v)) = p {
            self.pixel.insert(k, v);
        }
    }

    fn is_empty(&self) -> bool {
        self.meta.is_empty()
            && self.hash.is_empty()
            && self.feature.is_empty()
            && self.coeff.is_empty()
            && self.pixel.is_empty()
    }

    fn total_len(&self) -> usize {
        self.meta
            .len()
            .saturating_add(self.hash.len())
            .saturating_add(self.feature.len())
            .saturating_add(self.coeff.len())
            .saturating_add(self.pixel.len())
    }

    fn is_full(&self, max_buffer: usize) -> bool {
        self.meta.len() >= max_buffer
            || self.hash.len() >= max_buffer
            || self.feature.len() >= max_buffer
            || self.coeff.len() >= max_buffer
            || self.pixel.len() >= max_buffer
    }

    fn clear(&mut self) {
        self.meta.clear();
        self.hash.clear();
        self.feature.clear();
        self.coeff.clear();
        self.pixel.clear();
    }
}

impl AppContext {
    /// Open a short-lived read session for batching lookups across tables.
    ///
    /// # Errors
    /// Returns [`DbError`] if beginning the read transaction fails.
    #[allow(dead_code)]
    pub fn read_session(&self) -> Result<ReadSession<'_>, DbError> {
        Ok(ReadSession {
            ctx: self,
            txn: self.env.begin_read()?,
            meta_table: None,
            hash_table: None,
            feature_table: None,
            coeff_table: None,
            pixel_table: None,
            ignored_table: None,
        })
    }

    fn open_database_with_retry(db_path: &Path, cache_size: usize) -> Result<Database, DbError> {
        match Database::builder()
            .set_cache_size(cache_size)
            .set_concurrency_mode(ConcurrencyMode::MultiWriter)
            .create(db_path)
        {
            Ok(db) => Ok(db),
            Err(redb::DatabaseError::DatabaseAlreadyOpen) => {
                eprintln!("[WARN-DB] Database is locked by another process. Waiting for lock...");
                let start = Instant::now();
                let timeout = Duration::from_secs(10);
                loop {
                    if start.elapsed() > timeout {
                        return Err(DbError::LockTimeout(timeout));
                    }
                    thread::sleep(Duration::from_millis(100));
                    match Database::builder()
                        .set_cache_size(cache_size)
                        .set_concurrency_mode(ConcurrencyMode::MultiWriter)
                        .create(db_path)
                    {
                        Ok(db) => return Ok(db),
                        Err(redb::DatabaseError::DatabaseAlreadyOpen) => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            },
            Err(e) => Err(e.into()),
        }
    }

    fn ensure_tables(env: &Database) -> Result<(), DbError> {
        let write_txn = env.begin_write()?;
        let _ = write_txn.open_table(TABLE_HASH)?;
        let _ = write_txn.open_table(TABLE_META)?;
        let _ = write_txn.open_table(TABLE_FEATURES)?;
        let _ = write_txn.open_table(TABLE_COEFFICIENTS)?;
        let _ = write_txn.open_table(TABLE_PIXELHASH)?;
        let _ = write_txn.open_table(TABLE_IGNORED)?;
        let _ = write_txn.open_table(TABLE_IGNORED_PDQMAP)?;
        let _ = write_txn.open_table(TABLE_RATINGS)?;
        write_txn.commit()?;
        Ok(())
    }

    fn derive_keys(master_key_bytes: &[u8; 32]) -> ([u8; 32], [u8; 32], XChaCha20Poly1305) {
        let content_key = blake3::derive_key("phdupes:content_key", master_key_bytes);
        let meta_key = blake3::derive_key("phdupes:meta_key", master_key_bytes);
        let encryption_key =
            Zeroizing::new(blake3::derive_key("phdupes:encryption_key", master_key_bytes));
        let cipher = XChaCha20Poly1305::new((&*encryption_key).into());
        (content_key, meta_key, cipher)
    }

    /// Open context using default config and cache directories.
    ///
    /// # Errors
    /// Returns [`DbError`] if configuration loading, master key validation, or
    /// database initialization fails.
    pub fn new() -> Result<Self, DbError> {
        Self::with_algorithm(HashAlgorithm::PdqHash)
    }

    /// Open context with the selected hash algorithm.
    ///
    /// # Errors
    /// Returns [`DbError`] if configuration loading, master key validation,
    /// directory creation, or database opening fails.
    pub fn with_algorithm(algorithm: HashAlgorithm) -> Result<Self, DbError> {
        let cache_dir = dirs::cache_dir().ok_or(DbError::NoCacheDir)?;
        fs::create_dir_all(&cache_dir)?;
        let tile_cache_path = cache_dir.join("phdupes_tiles");
        fs::create_dir_all(&tile_cache_path)?;

        let loaded = load_or_init_config()?;
        let (content_key, meta_key, cipher) = Self::derive_keys(&loaded.master_key_bytes);

        let db_file_name = match algorithm {
            HashAlgorithm::PdqHash => DB_FILE_NAME_PDQHASH,
        };
        let db_path = cache_dir.join(db_file_name);

        let cache_size = (loaded.db_size_mb as usize).saturating_mul(1024 * 1024);
        eprintln!(
            "[DEBUG-DB] Setting redb cache size to {} bytes ({} MiB) at {:?}",
            cache_size, loaded.db_size_mb, db_path
        );

        let env = Self::open_database_with_retry(&db_path, cache_size)?;
        Self::ensure_tables(&env)?;

        Ok(Self {
            env: Arc::new(env),
            hash_db: TABLE_HASH,
            meta_db: TABLE_META,
            feature_db: TABLE_FEATURES,
            coeff_db: TABLE_COEFFICIENTS,
            pixel_db: TABLE_PIXELHASH,
            ignored_db: TABLE_IGNORED,
            ignored_pdqmap_db: TABLE_IGNORED_PDQMAP,
            ratings_db: TABLE_RATINGS,
            content_key,
            meta_key,
            grouping_config: loaded.grouping,
            gui_config: loaded.gui,
            rename_config: loaded.rename,
            pdf_config: loaded.pdf,
            locations: loaded.locations,
            map_providers: loaded.map_providers,
            selected_provider: loaded.selected_provider,
            saved_searches: loaded.saved_searches,
            tile_cache_path,
            cipher,
            logged_ignored_corrupt: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_for_test(db_path: &Path, master_key: [u8; 32]) -> Result<Self, DbError> {
        let (content_key, meta_key, cipher) = Self::derive_keys(&master_key);
        let env = Self::open_database_with_retry(db_path, 16 * 1024 * 1024)?;
        Self::ensure_tables(&env)?;

        Ok(Self {
            env: Arc::new(env),
            hash_db: TABLE_HASH,
            meta_db: TABLE_META,
            feature_db: TABLE_FEATURES,
            coeff_db: TABLE_COEFFICIENTS,
            pixel_db: TABLE_PIXELHASH,
            ignored_db: TABLE_IGNORED,
            ignored_pdqmap_db: TABLE_IGNORED_PDQMAP,
            ratings_db: TABLE_RATINGS,
            content_key,
            meta_key,
            grouping_config: GroupingConfig::default(),
            gui_config: GuiConfig::default(),
            rename_config: RenameConfig::default(),
            pdf_config: PdfConfig::default(),
            locations: HashMap::new(),
            map_providers: HashMap::new(),
            selected_provider: String::new(),
            saved_searches: HashMap::new(),
            tile_cache_path: db_path.parent().unwrap_or_else(|| Path::new(".")).to_path_buf(),
            cipher,
            logged_ignored_corrupt: AtomicBool::new(false),
        })
    }

    fn log_ignored_corrupt_once(&self, context: &str) {
        if !self.logged_ignored_corrupt.swap(true, Ordering::Relaxed) {
            eprintln!(
                "[ERROR-IGNORE] {context}: failed to decrypt or deserialize ignored entry (keeping entry intact)"
            );
        }
    }

    /// Encrypt data using AAD to bind ciphertext to `db_key`, reusing `out`.
    /// Storage format: `[Nonce (24 bytes) || Ciphertext || Tag (16 bytes)]`.
    fn encrypt_into(
        cipher: &XChaCha20Poly1305,
        db_key: &[u8],
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), DbError> {
        let mut nonce_bytes = [0u8; 24];
        getrandom::fill(&mut nonce_bytes)?;
        let nonce = XNonce::from(nonce_bytes);

        out.clear();
        out.reserve(ENCRYPTION_OVERHEAD.saturating_add(data.len()));
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(data);

        let payload_slice = out.get_mut(24..).ok_or(DbError::EncryptionFailed)?;
        let tag = cipher
            .encrypt_inout_detached(&nonce, db_key, payload_slice.into())
            .map_err(|_| DbError::EncryptionFailed)?;
        out.extend_from_slice(tag.as_slice());
        Ok(())
    }

    /// Encrypt data using AAD to bind ciphertext to `db_key`.
    /// Storage format: `[Nonce (24 bytes) || Ciphertext || Tag (16 bytes)]`.
    #[cfg(test)]
    fn encrypt_value(
        cipher: &XChaCha20Poly1305,
        db_key: &[u8],
        data: &[u8],
    ) -> Result<Vec<u8>, DbError> {
        let mut nonce_bytes = [0u8; 24];
        getrandom::fill(&mut nonce_bytes)?;
        let nonce = XNonce::from(nonce_bytes);

        let ciphertext = cipher
            .encrypt(&nonce, Payload { msg: data, aad: db_key })
            .map_err(|_| DbError::EncryptionFailed)?;

        let mut out = Vec::with_capacity(nonce_bytes.len().saturating_add(ciphertext.len()));
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }

    /// Decrypt value using AAD.
    /// Returns `None` if tag verification fails (e.g., wrong key, tampering) or decryption fails.
    fn decrypt_value(&self, db_key: &[u8], data: &[u8]) -> Option<Vec<u8>> {
        if data.len() < TOTAL_OVERHEAD {
            return None;
        }

        let (nonce_bytes, ciphertext) = data.split_first_chunk::<24>()?;
        let nonce = XNonce::from(*nonce_bytes);

        self.cipher.decrypt(&nonce, Payload { msg: ciphertext, aad: db_key }).ok()
    }

    // --- DATABASE ACCESS ---

    /// Get PDQ hash (256-bit) from database.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read failure or AEAD decryption failure.
    pub fn get_pdqhash(&self, content_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.hash_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            eprintln!("[ERROR-DB] get_pdqhash Corrupted content_hash={:x?}", content_hash);
            return Err(DbError::DecryptionFailed { table: "pdqhash" });
        };

        // Stored as [PDQ_ALGO_VERSION || 32-byte hash]. A different version
        // means the entry came from another PDQ pipeline, so report a miss.
        match decrypted.split_first() {
            Some((&PDQ_ALGO_VERSION, rest)) if rest.len() == 32 => {
                let mut arr = [0u8; 32];
                arr.copy_from_slice(rest);
                Ok(Some(arr))
            },
            _ => Ok(None),
        }
    }

    /// Get cached features from database.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read failure, decryption failure, or deserialization failure.
    pub fn get_features(&self, content_hash: &[u8; 32]) -> Result<Option<ImageFeatures>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.feature_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            eprintln!("[ERROR] get_features Corrupted ch={:x?}", content_hash);
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_FEATURES });
        };

        Ok(Some(ImageFeatures::from_bytes(&decrypted)?))
    }

    /// Get the stored PDQ quality (0-100) for a content hash, if any.
    /// `None` means the record has no stored quality (e.g. written by view mode)
    /// or could not be read.
    #[must_use]
    pub fn get_pdq_quality(&self, content_hash: &[u8; 32]) -> Option<u16> {
        self.get_features(content_hash).ok().flatten().and_then(|f| f.pdq_quality())
    }

    /// Get coefficients from the separate `coeff_db`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read failure, decryption failure, or deserialization failure.
    pub fn get_coefficients(&self, content_hash: &[u8; 32]) -> Result<Option<Vec<f32>>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.coeff_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_COEFFICIENTS });
        };

        // Stored as [PDQ_ALGO_VERSION || postcard(CachedCoefficients)].
        let Some((&PDQ_ALGO_VERSION, rest)) = decrypted.split_first() else {
            // Older algorithm version or empty payload: treat as absent, not corrupt.
            return Ok(None);
        };

        let cached = CachedCoefficients::from_bytes(rest)?;
        Ok(Some(cached.coefficients))
    }

    /// Retrieve content hash from metadata key.
    /// Strictly expects `[ContentHash (32) || Timestamp (8)]`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read failure, decryption failure, or length mismatch.
    pub fn get_content_hash(&self, meta_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.meta_db)?;
        let Some(encrypted_guard) = table.get(meta_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(meta_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: "file_metadata" });
        };

        if decrypted.len() != 40 {
            eprintln!("[ERROR] get_content_hash Corrupted mh={:x?}", meta_hash);
            return Err(DbError::InvalidFormat {
                table: "file_metadata",
                detail: "expected 40 bytes",
            });
        }

        let Some(&arr) = decrypted.first_chunk::<32>() else {
            return Err(DbError::InvalidFormat {
                table: "file_metadata",
                detail: "expected 40 bytes",
            });
        };
        Ok(Some(arr))
    }

    /// Retrieve raw pixel hash by `content_hash`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read failure, decryption failure, or length mismatch.
    pub fn get_pixel_hash(&self, content_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.pixel_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_PIXELHASH });
        };

        let arr: [u8; 32] = decrypted.try_into().map_err(|_| DbError::InvalidFormat {
            table: DB_FILE_NAME_PIXELHASH,
            detail: "expected 32 bytes",
        })?;
        Ok(Some(arr))
    }

    /// Look up cached features and PDQ hash for a single file in one read transaction.
    #[must_use]
    pub fn lookup_cached_view_entry(
        &self,
        metadata: &fs::Metadata,
        unique_file_id: u128,
    ) -> Option<CachedViewEntry> {
        let meta_key = compute_meta_key_from_metadata(&self.meta_key, metadata, unique_file_id);
        let txn = self.env.begin_read().ok()?;
        let meta_table = txn.open_table(self.meta_db).ok()?;
        let feature_table = txn.open_table(self.feature_db).ok();
        let hash_table = txn.open_table(self.hash_db).ok();

        let encrypted_guard = meta_table.get(&meta_key).ok()??;
        let decrypted = self.decrypt_value(&meta_key, encrypted_guard.value())?;
        if decrypted.len() != 40 {
            return None;
        }
        let &content_hash = decrypted.first_chunk::<32>()?;
        if content_hash == [0u8; 32] {
            return None;
        }

        let features = feature_table
            .as_ref()
            .and_then(|t| t.get(&content_hash).ok().flatten())
            .and_then(|g| self.decrypt_value(&content_hash, g.value()))
            .and_then(|dec| ImageFeatures::from_bytes(&dec).ok());

        let pdqhash = hash_table
            .as_ref()
            .and_then(|t| t.get(&content_hash).ok().flatten())
            .and_then(|g| self.decrypt_value(&content_hash, g.value()))
            .and_then(|dec| match dec.split_first() {
                Some((&PDQ_ALGO_VERSION, rest)) => {
                    rest.first_chunk::<32>().copied().filter(|_| rest.len() == 32)
                },
                _ => None,
            });

        if features.is_none() && pdqhash.is_none() {
            return None;
        }

        Some(CachedViewEntry { content_hash, features, pdqhash })
    }

    /// Batch lookup of cached view-mode data (features and PDQ hashes) in a single
    /// read transaction.
    #[must_use]
    pub fn lookup_cached_view_data_batch(
        &self,
        files: &[(u128, u64, u64)], // (unique_file_id, size, mtime_ns)
    ) -> HashMap<u128, CachedViewEntry> {
        let mut results = HashMap::with_capacity(files.len());

        let Ok(txn) = self.env.begin_read() else {
            return results;
        };
        let Ok(meta_table) = txn.open_table(self.meta_db) else {
            return results;
        };
        let feature_table = txn.open_table(self.feature_db).ok();
        let hash_table = txn.open_table(self.hash_db).ok();

        for &(unique_file_id, size, mtime_ns) in files {
            let meta_key = compute_meta_key(&self.meta_key, mtime_ns, size, unique_file_id);

            let Ok(Some(encrypted_guard)) = meta_table.get(&meta_key) else {
                continue;
            };
            let Some(decrypted) = self.decrypt_value(&meta_key, encrypted_guard.value()) else {
                continue;
            };
            if decrypted.len() != 40 {
                continue;
            }
            let Some(&content_hash) = decrypted.first_chunk::<32>() else {
                continue;
            };
            if content_hash == [0u8; 32] {
                continue;
            }

            let features = feature_table
                .as_ref()
                .and_then(|t| t.get(&content_hash).ok().flatten())
                .and_then(|g| self.decrypt_value(&content_hash, g.value()))
                .and_then(|dec| ImageFeatures::from_bytes(&dec).ok());

            let pdqhash = hash_table
                .as_ref()
                .and_then(|t| t.get(&content_hash).ok().flatten())
                .and_then(|g| self.decrypt_value(&content_hash, g.value()))
                .and_then(|dec| match dec.split_first() {
                    Some((&PDQ_ALGO_VERSION, rest)) if rest.len() == 32 => {
                        rest.first_chunk::<32>().copied()
                    },
                    _ => None,
                });

            if features.is_some() || pdqhash.is_some() {
                results.insert(unique_file_id, CachedViewEntry { content_hash, features, pdqhash });
            }
        }

        results
    }

    /// Prune cache entries older than `max_age_seconds`.
    /// 1. Iterates `meta_db`: removes entries where `timestamp < cutoff`.
    /// 2. Collects active `content_hash`es.
    /// 3. Sweeps `hash_db`, `feature_db`, `coeff_db`, `pixel_db`: removes entries not in active set.
    /// 4. Compacts the database if more than 20% of entries were deleted and no other handles are active.
    ///
    /// Note: `ignored_db` and `ignored_pdqmap_db` are NEVER touched by `prune`.
    ///
    /// # Errors
    /// Returns [`DbError`] on system clock, transaction, or table operation failures.
    pub fn prune(&mut self, max_age_seconds: u64) -> Result<(usize, usize), DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let cutoff = now.saturating_sub(max_age_seconds);

        let txn = self.env.begin_write()?;
        let mut valid_content_hashes = HashSet::new();
        let mut meta_remove_count = 0usize;
        let mut total_entries = 0usize;
        let mut total_removed = 0usize;

        // 1. Scan & prune MetaDB in a single pass
        {
            let mut table = txn.open_table(self.meta_db)?;
            table.retain_in(.., |key, val_bytes| {
                total_entries = total_entries.saturating_add(1);
                if let Some(decrypted) = self.decrypt_value(key, val_bytes)
                    && let Some((&ch, rest)) = decrypted.split_first_chunk::<32>()
                    && let Ok(ts_bytes) = <[u8; 8]>::try_from(rest)
                {
                    let last_seen = u64::from_le_bytes(ts_bytes);
                    if last_seen >= cutoff {
                        valid_content_hashes.insert(ch);
                        return true;
                    }
                }
                meta_remove_count = meta_remove_count.saturating_add(1);
                false
            })?;
            total_removed = total_removed.saturating_add(meta_remove_count);
        }

        // 2. Sweep HashDB
        let (h_total, hash_remove_count) =
            Self::sweep_orphaned_keys(&txn, self.hash_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(h_total);
        total_removed = total_removed.saturating_add(hash_remove_count);

        // 3. Sweep FeatureDB
        let (f_total, f_removed) =
            Self::sweep_orphaned_keys(&txn, self.feature_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(f_total);
        total_removed = total_removed.saturating_add(f_removed);

        // 4. Sweep CoeffDB (PDQ coefficients)
        let (c_total, c_removed) =
            Self::sweep_orphaned_keys(&txn, self.coeff_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(c_total);
        total_removed = total_removed.saturating_add(c_removed);

        // 5. Sweep PixelDB
        let (p_total, p_removed) =
            Self::sweep_orphaned_keys(&txn, self.pixel_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(p_total);
        total_removed = total_removed.saturating_add(p_removed);

        txn.commit()?;

        // Compact if > 20% of scanned cache entries were removed
        if total_entries > 0 && total_removed.saturating_mul(5) > total_entries {
            if let Some(db) = Arc::get_mut(&mut self.env) {
                match db.compact(CompactionMode::Balanced) {
                    Ok(compacted) => {
                        eprintln!(
                            "[DEBUG-DB] Prune deleted {}/{} entries; compact(Balanced) = {}",
                            total_removed, total_entries, compacted
                        );
                    },
                    Err(e) => {
                        // Expected in MultiWriter mode if another process has an active transaction
                        eprintln!("[WARN-DB] Post-prune compaction skipped: {}", e);
                    },
                }
            } else {
                eprintln!(
                    "[DEBUG-DB] Post-prune compaction skipped: Database Arc is shared with another thread"
                );
            }
        }

        Ok((meta_remove_count, hash_remove_count))
    }

    fn sweep_orphaned_keys(
        txn: &WriteTransaction,
        table_def: DbTable,
        valid_content_hashes: &HashSet<[u8; 32]>,
    ) -> Result<(usize, usize), DbError> {
        let mut table = txn.open_table(table_def)?;
        let mut total = 0usize;
        let mut removed = 0usize;
        table.retain_in(.., |k, _| {
            total = total.saturating_add(1);
            if valid_content_hashes.contains(k) {
                true
            } else {
                removed = removed.saturating_add(1);
                false
            }
        })?;
        Ok((total, removed))
    }

    /// Spawn the background writer thread that coalesces and batches cache writes.
    #[must_use]
    pub fn start_db_writer(&self, rx: Receiver<DbUpdate>) -> thread::JoinHandle<()> {
        let env = self.env.clone();
        let meta_db = self.meta_db;
        let hash_db = self.hash_db;
        let feature_db = self.feature_db;
        let coeff_db = self.coeff_db;
        let pixel_db = self.pixel_db;
        let cipher = self.cipher.clone();

        let builder = thread::Builder::new().name("db-writer".to_string());
        let run = move || {
            let mut batch = PendingBatch::new();
            let mut plain_buf = Vec::with_capacity(512);
            let mut enc_buf = Vec::with_capacity(512);

            let mut last_flush = Instant::now();
            let flush_interval = Duration::from_secs(1);
            // Batch up to 4096 updates to amortize MultiWriter 2PC fsync + allocator reload during bulk scans,
            // while flush_interval commits interactive GUI updates within ~1s.
            let max_buffer = 4096;
            // Hard cap on total buffered updates. These updates are a recomputable
            // cache, so if writes keep failing (e.g. disk full) we drop
            // the backlog past this point rather than growing memory without bound.
            let hard_cap = max_buffer * 4;
            // Tracks whether the previous write_batch failed, so retries are
            // throttled to the flush interval instead of spinning on the buffer.
            let mut last_write_failed = false;

            loop {
                let mut disconnected = false;

                let recv_result = if batch.is_empty() {
                    // Idle: block with zero wakeups until the first update arrives.
                    match rx.recv() {
                        Ok(update) => {
                            last_flush = Instant::now();
                            Ok(Some(update))
                        },
                        Err(_) => Err(()),
                    }
                } else {
                    let remaining = flush_interval.saturating_sub(last_flush.elapsed());
                    match rx.recv_timeout(remaining) {
                        Ok(update) => Ok(Some(update)),
                        Err(RecvTimeoutError::Timeout) => Ok(None),
                        Err(RecvTimeoutError::Disconnected) => Err(()),
                    }
                };

                match recv_result {
                    Ok(Some(update)) => {
                        batch.push(update);
                        // Drain already-queued updates up to max_buffer to maximize batching
                        while !batch.is_full(max_buffer) {
                            match rx.try_recv() {
                                Ok(more) => batch.push(more),
                                Err(TryRecvError::Empty) => break,
                                Err(TryRecvError::Disconnected) => {
                                    disconnected = true;
                                    break;
                                },
                            }
                        }
                    },
                    Ok(None) => {},
                    Err(()) => {
                        disconnected = true;
                    },
                }

                if disconnected {
                    if !batch.is_empty() {
                        let mut attempts = 0u32;
                        loop {
                            match Self::write_batch(
                                &cipher,
                                &env,
                                meta_db,
                                hash_db,
                                feature_db,
                                coeff_db,
                                pixel_db,
                                &batch,
                                &mut plain_buf,
                                &mut enc_buf,
                            ) {
                                Ok(()) => break,
                                Err(e) => {
                                    attempts = attempts.saturating_add(1);
                                    eprintln!(
                                        "[ERROR-DB] Final write_batch failed (attempt {}): {}",
                                        attempts, e
                                    );
                                    if attempts >= 3 {
                                        eprintln!(
                                            "[ERROR-DB] Giving up on final flush; {} cache updates lost",
                                            batch.total_len()
                                        );
                                        break;
                                    }
                                    thread::sleep(Duration::from_millis(50));
                                },
                            }
                        }
                    }
                    break;
                }

                let any_pending = !batch.is_empty();
                let buffer_full = batch.is_full(max_buffer);
                let time_elapsed = last_flush.elapsed() >= flush_interval;

                let should_flush =
                    any_pending && (time_elapsed || (buffer_full && !last_write_failed));

                if should_flush {
                    match Self::write_batch(
                        &cipher,
                        &env,
                        meta_db,
                        hash_db,
                        feature_db,
                        coeff_db,
                        pixel_db,
                        &batch,
                        &mut plain_buf,
                        &mut enc_buf,
                    ) {
                        Ok(()) => {
                            batch.clear();
                            last_write_failed = false;
                        },
                        Err(e) => {
                            eprintln!("[ERROR-DB] write_batch failed: {} (will retry)", e);
                            last_write_failed = true;

                            let buffered = batch.total_len();
                            if buffered > hard_cap {
                                eprintln!(
                                    "[ERROR-DB] Dropping {} buffered cache updates after repeated write failures",
                                    buffered
                                );
                                batch.clear();
                            }
                        },
                    }
                    last_flush = Instant::now();
                }
            }
        };

        builder.spawn(run).unwrap_or_else(|e| {
            eprintln!("[WARN-DB] Failed to spawn named db-writer thread ({}); falling back", e);
            thread::spawn(|| {})
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn write_batch(
        cipher: &XChaCha20Poly1305,
        env: &Database,
        meta_db: DbTable,
        hash_db: DbTable,
        feature_db: DbTable,
        coeff_db: DbTable,
        pixel_db: DbTable,
        batch: &PendingBatch,
        plain_buf: &mut Vec<u8>,
        enc_buf: &mut Vec<u8>,
    ) -> Result<(), DbError> {
        let txn = env.begin_write()?;

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let now_bytes = now.to_le_bytes();

        // 1. Meta Updates: [ContentHash (32) || Timestamp (8)]
        if !batch.meta.is_empty() {
            let mut table = txn.open_table(meta_db)?;
            for (key, val) in &batch.meta {
                plain_buf.clear();
                plain_buf.extend_from_slice(val);
                plain_buf.extend_from_slice(&now_bytes);

                Self::encrypt_into(cipher, key, plain_buf, enc_buf)?;
                table.insert(key, enc_buf.as_slice())?;
            }
        }

        // 2. Hash Updates: [PDQ_ALGO_VERSION (1) || pdqhash (32)]
        if !batch.hash.is_empty() {
            let mut table = txn.open_table(hash_db)?;
            for (key, val) in &batch.hash {
                match val {
                    HashValue::PdqHash(pdqhash) => {
                        plain_buf.clear();
                        plain_buf.push(PDQ_ALGO_VERSION);
                        plain_buf.extend_from_slice(pdqhash);

                        Self::encrypt_into(cipher, key, plain_buf, enc_buf)?;
                        table.insert(key, enc_buf.as_slice())?;
                    },
                }
            }
        }

        // 3. Feature Updates
        if !batch.feature.is_empty() {
            let mut table = txn.open_table(feature_db)?;
            for (key, features) in &batch.feature {
                match features.to_bytes() {
                    Ok(bytes) => {
                        Self::encrypt_into(cipher, key, &bytes, enc_buf)?;
                        table.insert(key, enc_buf.as_slice())?;
                    },
                    Err(e) => {
                        eprintln!(
                            "[ERROR-DB] Skipping ImageFeatures entry due to serialization error: {}",
                            e
                        );
                    },
                }
            }
        }

        // 4. Coefficient Updates: [PDQ_ALGO_VERSION (1) || postcard(CachedCoefficients)]
        if !batch.coeff.is_empty() {
            let mut table = txn.open_table(coeff_db)?;
            for (key, coeffs) in &batch.coeff {
                match coeffs.to_bytes() {
                    Ok(bytes) => {
                        plain_buf.clear();
                        plain_buf.push(PDQ_ALGO_VERSION);
                        plain_buf.extend_from_slice(&bytes);

                        Self::encrypt_into(cipher, key, plain_buf, enc_buf)?;
                        table.insert(key, enc_buf.as_slice())?;
                    },
                    Err(e) => {
                        eprintln!(
                            "[ERROR-DB] Skipping CachedCoefficients entry due to serialization error: {}",
                            e
                        );
                    },
                }
            }
        }

        // 5. Pixel Updates
        if !batch.pixel.is_empty() {
            let mut table = txn.open_table(pixel_db)?;
            for (key, val) in &batch.pixel {
                Self::encrypt_into(cipher, key, val, enc_buf)?;
                table.insert(key, enc_buf.as_slice())?;
            }
        }

        txn.commit()?;
        Ok(())
    }

    /// Iterate all features in the database for building search index.
    /// Calls `callback` for each `(content_hash, ImageFeatures)` pair.
    ///
    /// # Errors
    /// Returns [`DbError`] on database read/table failures.
    #[allow(dead_code)]
    pub fn iterate_all_features<F>(&self, mut callback: F) -> Result<usize, DbError>
    where
        F: FnMut(&[u8; 32], &ImageFeatures),
    {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.feature_db)?;
        let mut count = 0usize;
        let mut corrupt_count = 0usize;

        for result in table.iter()? {
            let (key_guard, encrypted_guard) = result?;
            let content_hash = *key_guard.value();
            let encrypted = encrypted_guard.value();

            let Some(decrypted) = self.decrypt_value(&content_hash, encrypted) else {
                corrupt_count = corrupt_count.saturating_add(1);
                continue;
            };
            match ImageFeatures::from_bytes(&decrypted) {
                Ok(features) => {
                    callback(&content_hash, &features);
                    count = count.saturating_add(1);
                },
                Err(_) => {
                    corrupt_count = corrupt_count.saturating_add(1);
                },
            }
        }

        if corrupt_count > 0 {
            eprintln!(
                "[ERROR-DB] iterate_all_features skipped {} corrupted or undecryptable entries",
                corrupt_count
            );
        }

        Ok(count)
    }

    // --- Ignored Files Database ---

    /// Check if a file has been explicitly ignored (`ignored == true`).
    #[must_use]
    pub fn is_ignored(&self, content_hash: &[u8; 32]) -> bool {
        let Ok(txn) = self.env.begin_read() else {
            return false;
        };
        let Ok(table) = txn.open_table(self.ignored_db) else {
            return false;
        };
        match table.get(content_hash) {
            Ok(Some(encrypted_guard)) => {
                let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value())
                else {
                    self.log_ignored_corrupt_once("is_ignored");
                    return false;
                };
                match IgnoredEntry::from_bytes(&decrypted) {
                    Ok(entry) => entry.ignored,
                    Err(_) => {
                        self.log_ignored_corrupt_once("is_ignored");
                        false
                    },
                }
            },
            _ => false,
        }
    }

    /// Get the group UUID for a file (works for both ignored and registered-only files).
    #[must_use]
    pub fn get_group_uuid(&self, content_hash: &[u8; 32]) -> Option<[u8; 16]> {
        let txn = self.env.begin_read().ok()?;
        let table = txn.open_table(self.ignored_db).ok()?;
        let encrypted_guard = table.get(content_hash).ok()??;
        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            self.log_ignored_corrupt_once("get_group_uuid");
            return None;
        };
        match IgnoredEntry::from_bytes(&decrypted) {
            Ok(entry) => Some(entry.group_uuid),
            Err(_) => {
                self.log_ignored_corrupt_once("get_group_uuid");
                None
            },
        }
    }

    /// Store `pdqhash -> UUID` mappings for all `pdqhash`es in a group, skipping any
    /// protected hashes belonging to untouched entries with a different UUID.
    fn store_pdqmap_entries(
        cipher: &XChaCha20Poly1305,
        pdqmap_table: &mut DbWriteTable<'_>,
        pdqhashes: &[Option<[u8; 32]>],
        protected_pdqhashes: &HashSet<[u8; 32]>,
        uuid: &[u8; 16],
        enc_buf: &mut Vec<u8>,
    ) -> Result<(), DbError> {
        for pdqhash in pdqhashes.iter().flatten() {
            if protected_pdqhashes.contains(pdqhash) {
                continue;
            }
            Self::encrypt_into(cipher, pdqhash, uuid, enc_buf)?;
            pdqmap_table.insert(pdqhash, enc_buf.as_slice())?;
        }
        Ok(())
    }

    /// Look up an existing UUID for a group using already-opened tables.
    /// First checks `pdqmap_table` by `pdqhash`, then falls back to checking
    /// `ignored_table` by `content_hash` so groups without a PDQ hash also preserve their UUID.
    fn find_uuid_in_tables(
        &self,
        ignored_table: &DbWriteTable<'_>,
        pdqmap_table: &DbWriteTable<'_>,
        group: &[GroupEntry],
    ) -> Result<Option<[u8; 16]>, DbError> {
        for (_, pdqhash_opt) in group {
            if let Some(pdqhash) = pdqhash_opt
                && let Some(encrypted_guard) = pdqmap_table.get(pdqhash)?
            {
                if let Some(decrypted) = self.decrypt_value(pdqhash, encrypted_guard.value())
                    && decrypted.len() == 16
                {
                    let mut uuid = [0u8; 16];
                    uuid.copy_from_slice(&decrypted);
                    return Ok(Some(uuid));
                }
                self.log_ignored_corrupt_once("find_uuid_in_tables (pdqmap)");
            }
        }

        // Fallback: check if any file in the group already has an entry in ignored_db
        for (content_hash, _) in group {
            if let Some(encrypted_guard) = ignored_table.get(content_hash)? {
                if let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value())
                    && let Ok(entry) = IgnoredEntry::from_bytes(&decrypted)
                {
                    return Ok(Some(entry.group_uuid));
                }
                self.log_ignored_corrupt_once("find_uuid_in_tables (ignored_db)");
            }
        }

        Ok(None)
    }

    /// Register all duplicate groups in the database on scan completion.
    /// Each file gets an `IgnoredEntry` with `ignored: false`.
    /// Entries already marked `ignored: true` (or corrupted/undecryptable entries)
    /// are NEVER overwritten.
    ///
    /// # Errors
    /// Returns [`DbError`] on RNG, serialization, encryption, or transaction errors.
    pub fn register_duplicate_groups(&self, groups: &[Vec<GroupEntry>]) -> Result<usize, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let mut total_registered = 0usize;
        let mut enc_buf = Vec::with_capacity(128);

        let txn = self.env.begin_write()?;

        {
            let mut ignored_table = txn.open_table(self.ignored_db)?;
            let mut pdqmap_table = txn.open_table(self.ignored_pdqmap_db)?;

            for group in groups {
                if group.is_empty() {
                    continue;
                }

                let uuid = match self.find_uuid_in_tables(&ignored_table, &pdqmap_table, group)? {
                    Some(existing_uuid) => existing_uuid,
                    None => {
                        let mut fresh = [0u8; 16];
                        getrandom::fill(&mut fresh)?;
                        fresh
                    },
                };

                let mut protected_pdqhashes = HashSet::new();

                for (content_hash, pdqhash) in group {
                    // Never overwrite entries already marked ignored=true OR entries that
                    // fail decryption/deserialization (e.g. if opened with another key).
                    if let Some(existing_guard) = ignored_table.get(content_hash)? {
                        let Some(decrypted) =
                            self.decrypt_value(content_hash, existing_guard.value())
                        else {
                            self.log_ignored_corrupt_once("register_duplicate_groups");
                            if let Some(pdq) = pdqhash {
                                protected_pdqhashes.insert(*pdq);
                            }
                            continue;
                        };
                        let Ok(existing_entry) = IgnoredEntry::from_bytes(&decrypted) else {
                            self.log_ignored_corrupt_once("register_duplicate_groups");
                            if let Some(pdq) = pdqhash {
                                protected_pdqhashes.insert(*pdq);
                            }
                            continue;
                        };
                        if existing_entry.ignored {
                            if existing_entry.group_uuid != uuid
                                && let Some(existing_pdq) = existing_entry.pdqhash
                            {
                                protected_pdqhashes.insert(existing_pdq);
                            }
                            continue;
                        }
                    }

                    let entry = IgnoredEntry {
                        pdqhash: *pdqhash,
                        group_uuid: uuid,
                        timestamp: now,
                        ignored: false,
                    };
                    let bytes = entry.to_bytes()?;
                    Self::encrypt_into(&self.cipher, content_hash, &bytes, &mut enc_buf)?;
                    ignored_table.insert(content_hash, enc_buf.as_slice())?;
                    total_registered = total_registered.saturating_add(1);
                }

                let all_pdqhashes: Vec<Option<[u8; 32]>> =
                    group.iter().map(|(_, pdq)| *pdq).collect();
                Self::store_pdqmap_entries(
                    &self.cipher,
                    &mut pdqmap_table,
                    &all_pdqhashes,
                    &protected_pdqhashes,
                    &uuid,
                    &mut enc_buf,
                )?;
            }
        }

        txn.commit()?;
        eprintln!(
            "[DEBUG-IGNORE] Registered {} files across {} groups",
            total_registered,
            groups.len()
        );
        Ok(total_registered)
    }

    /// Import ignored entries (into both `ignored_db` and `ignored_pdqmap_db`)
    /// parsed from `--show-ignored` output.
    ///
    /// # Errors
    /// Returns [`DbError`] on serialization, encryption, or transaction failures.
    pub fn import_ignored_entries(
        &self,
        entries: &[([u8; 32], IgnoredEntry)],
    ) -> Result<(usize, usize), DbError> {
        let txn = self.env.begin_write()?;
        let mut entry_count = 0usize;
        let mut pdqmap_count = 0usize;
        let mut enc_buf = Vec::with_capacity(128);

        {
            let mut ignored_table = txn.open_table(self.ignored_db)?;
            let mut pdqmap_table = txn.open_table(self.ignored_pdqmap_db)?;

            for (content_hash, entry) in entries {
                let bytes = entry.to_bytes()?;
                Self::encrypt_into(&self.cipher, content_hash, &bytes, &mut enc_buf)?;
                ignored_table.insert(content_hash, enc_buf.as_slice())?;
                entry_count = entry_count.saturating_add(1);

                if let Some(ref pdqhash) = entry.pdqhash
                    && entry.group_uuid != [0u8; 16]
                {
                    Self::encrypt_into(&self.cipher, pdqhash, &entry.group_uuid, &mut enc_buf)?;
                    pdqmap_table.insert(pdqhash, enc_buf.as_slice())?;
                    pdqmap_count = pdqmap_count.saturating_add(1);
                }
            }
        }

        txn.commit()?;
        eprintln!(
            "[DEBUG-IGNORE] Imported {} ignored entries and {} pdqmap mappings into redb",
            entry_count, pdqmap_count
        );
        Ok((entry_count, pdqmap_count))
    }

    /// Set the ignored flag to `true` for the given content hashes.
    /// Returns the number of entries flipped from `false` to `true`.
    ///
    /// # Errors
    /// Returns [`DbError`] on serialization, encryption, or transaction failures.
    pub fn set_files_ignored(&self, content_hashes: &[[u8; 32]]) -> Result<usize, DbError> {
        let txn = self.env.begin_write()?;
        let mut count = 0usize;
        let mut enc_buf = Vec::with_capacity(128);

        {
            let mut table = txn.open_table(self.ignored_db)?;
            for ch in content_hashes {
                let existing_bytes = table.get(ch)?.map(|guard| guard.value().to_vec());
                let Some(encrypted) = existing_bytes else {
                    eprintln!(
                        "[WARN-IGNORE] set_files_ignored: no entry for blake3={}, skipping",
                        hex::encode(ch)
                    );
                    continue;
                };

                let Some(decrypted) = self.decrypt_value(ch, &encrypted) else {
                    self.log_ignored_corrupt_once("set_files_ignored");
                    continue;
                };
                let Ok(mut entry) = IgnoredEntry::from_bytes(&decrypted) else {
                    self.log_ignored_corrupt_once("set_files_ignored");
                    continue;
                };
                if !entry.ignored {
                    entry.ignored = true;
                    let bytes = entry.to_bytes()?;
                    Self::encrypt_into(&self.cipher, ch, &bytes, &mut enc_buf)?;
                    table.insert(ch, enc_buf.as_slice())?;
                    count = count.saturating_add(1);
                }
            }
        }

        txn.commit()?;
        Ok(count)
    }

    /// Get an ignored entry by `content_hash` (returns any entry, regardless of flag).
    ///
    /// # Errors
    /// Returns [`DbError`] on database read, decryption, or deserialization failure.
    #[allow(dead_code)]
    pub fn get_ignored(&self, content_hash: &[u8; 32]) -> Result<Option<IgnoredEntry>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.ignored_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) = self.decrypt_value(content_hash, encrypted_guard.value()) else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
        };

        Ok(Some(IgnoredEntry::from_bytes(&decrypted)?))
    }

    /// Iterate all explicitly ignored entries (`ignored == true`).
    ///
    /// # Errors
    /// Returns [`DbError`] on database read/table failures.
    pub fn get_all_ignored(&self) -> Result<Vec<([u8; 32], IgnoredEntry)>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.ignored_db)?;
        let mut results = Vec::new();
        let mut corrupt_count = 0usize;

        for result in table.iter()? {
            let (key_guard, encrypted_guard) = result?;
            let content_hash = *key_guard.value();
            let encrypted = encrypted_guard.value();

            let Some(decrypted) = self.decrypt_value(&content_hash, encrypted) else {
                corrupt_count = corrupt_count.saturating_add(1);
                continue;
            };
            match IgnoredEntry::from_bytes(&decrypted) {
                Ok(entry) if entry.ignored => results.push((content_hash, entry)),
                Ok(_) => {},
                Err(_) => {
                    corrupt_count = corrupt_count.saturating_add(1);
                },
            }
        }

        if corrupt_count > 0 {
            eprintln!(
                "[ERROR-IGNORE] get_all_ignored skipped {} corrupted or undecryptable entries",
                corrupt_count
            );
        }

        Ok(results)
    }

    /// Persist a 1..=5 star rating keyed by BLAKE3 `content_hash`, or remove it when `rating == 0`.
    ///
    /// # Errors
    /// Returns [`DbError`] on encryption or database transaction failures.
    pub fn set_rating(&self, content_hash: &[u8; 32], rating: u8) -> Result<(), DbError> {
        let txn = self.env.begin_write()?;
        {
            let mut table = txn.open_table(self.ratings_db)?;
            if rating == 0 {
                let _ = table.remove(content_hash)?;
            } else {
                let clamped = rating.clamp(1, 5);
                let mut encrypted = Vec::with_capacity(1 + TOTAL_OVERHEAD);
                Self::encrypt_into(&self.cipher, content_hash, &[clamped], &mut encrypted)?;
                table.insert(content_hash, encrypted.as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    /// Load all persisted 1..=5 star ratings keyed by BLAKE3 `content_hash`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database transaction/table failures.
    pub fn get_all_ratings(&self) -> Result<HashMap<[u8; 32], u8>, DbError> {
        let txn = self.env.begin_read()?;
        let table = txn.open_table(self.ratings_db)?;
        let mut out = HashMap::new();
        for result in table.iter()? {
            let (key_guard, val_guard) = result?;
            let content_hash = *key_guard.value();
            if let Some(dec) = self.decrypt_value(&content_hash, val_guard.value())
                && let Some(&r) = dec.first()
                && (1..=5).contains(&r)
            {
                out.insert(content_hash, r);
            }
        }
        Ok(out)
    }

    /// Remove a single entry by `content_hash`, and clean up its `pdqhash` in
    /// `ignored_pdqmap_db` if no other entry in `ignored_db` still shares that `pdqhash`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database transaction/table failures.
    pub fn remove_ignored(&self, content_hash: &[u8; 32]) -> Result<bool, DbError> {
        let txn = self.env.begin_write()?;

        let (removed, assoc_pdq, still_referenced) = {
            let mut table = txn.open_table(self.ignored_db)?;
            let assoc_pdq = match table.remove(content_hash)? {
                Some(encrypted_guard) => {
                    if let Some(dec) = self.decrypt_value(content_hash, encrypted_guard.value())
                        && let Ok(entry) = IgnoredEntry::from_bytes(&dec)
                    {
                        entry.pdqhash
                    } else {
                        self.log_ignored_corrupt_once("remove_ignored");
                        None
                    }
                },
                None => return Ok(false),
            };

            let mut still_referenced = false;
            if let Some(pdq) = assoc_pdq {
                for result in table.iter()? {
                    let (key_guard, encrypted_guard) = result?;
                    let ch = *key_guard.value();
                    if let Some(dec) = self.decrypt_value(&ch, encrypted_guard.value())
                        && let Ok(entry) = IgnoredEntry::from_bytes(&dec)
                        && entry.pdqhash == Some(pdq)
                    {
                        still_referenced = true;
                        break;
                    }
                }
            }
            (true, assoc_pdq, still_referenced)
        };

        if let Some(pdq) = assoc_pdq
            && !still_referenced
        {
            let mut pdqmap_table = txn.open_table(self.ignored_pdqmap_db)?;
            pdqmap_table.remove(&pdq)?;
        }

        txn.commit()?;
        Ok(removed)
    }

    /// Remove all entries matching a group UUID (both `ignored_db` and `ignored_pdqmap_db`)
    /// within a single atomic read-write transaction.
    ///
    /// # Errors
    /// Returns [`DbError`] on database transaction/table failures.
    pub fn remove_ignored_by_uuid(&self, uuid: &[u8; 16]) -> Result<usize, DbError> {
        let wtxn = self.env.begin_write()?;
        let mut to_remove = Vec::new();
        let mut pdqhashes_to_remove = HashSet::new();
        let mut count = 0usize;

        {
            let mut ignored_table = wtxn.open_table(self.ignored_db)?;
            for result in ignored_table.iter()? {
                let (key_guard, encrypted_guard) = result?;
                let content_hash = *key_guard.value();
                let Some(decrypted) = self.decrypt_value(&content_hash, encrypted_guard.value())
                else {
                    self.log_ignored_corrupt_once("remove_ignored_by_uuid (ignored_db)");
                    continue;
                };
                let Ok(entry) = IgnoredEntry::from_bytes(&decrypted) else {
                    self.log_ignored_corrupt_once("remove_ignored_by_uuid (ignored_db)");
                    continue;
                };
                if entry.group_uuid == *uuid {
                    eprintln!(
                        "[DEBUG-UNIGNORE] Removing blake3={} ignored={}",
                        hex::encode(content_hash),
                        entry.ignored,
                    );
                    to_remove.push(content_hash);
                    if let Some(pdq) = entry.pdqhash {
                        pdqhashes_to_remove.insert(pdq);
                    }
                }
            }

            for ch in &to_remove {
                if ignored_table.remove(ch)?.is_some() {
                    count = count.saturating_add(1);
                }
            }
        }

        // Also collect and remove pdqmap entries pointing to this UUID
        {
            let mut pdqmap_table = wtxn.open_table(self.ignored_pdqmap_db)?;
            for result in pdqmap_table.iter()? {
                let (key_guard, encrypted_guard) = result?;
                let pdqhash = *key_guard.value();
                let Some(decrypted) = self.decrypt_value(&pdqhash, encrypted_guard.value()) else {
                    self.log_ignored_corrupt_once("remove_ignored_by_uuid (pdqmap)");
                    continue;
                };
                if let Ok(stored_uuid) = <[u8; 16]>::try_from(decrypted.as_slice())
                    && stored_uuid == *uuid
                {
                    pdqhashes_to_remove.insert(pdqhash);
                }
            }

            for pdq in &pdqhashes_to_remove {
                pdqmap_table.remove(pdq)?;
            }
        }

        wtxn.commit()?;
        Ok(count)
    }

    /// Remove all entries matching a PDQ hash within a single atomic read-write transaction.
    ///
    /// # Errors
    /// Returns [`DbError`] on database transaction/table failures.
    pub fn remove_ignored_by_pdqhash(&self, pdqhash: &[u8; 32]) -> Result<usize, DbError> {
        let wtxn = self.env.begin_write()?;
        let mut to_remove = Vec::new();
        let mut count = 0usize;

        {
            let mut ignored_table = wtxn.open_table(self.ignored_db)?;
            for result in ignored_table.iter()? {
                let (key_guard, encrypted_guard) = result?;
                let content_hash = *key_guard.value();
                let Some(decrypted) = self.decrypt_value(&content_hash, encrypted_guard.value())
                else {
                    self.log_ignored_corrupt_once("remove_ignored_by_pdqhash");
                    continue;
                };
                if let Ok(entry) = IgnoredEntry::from_bytes(&decrypted)
                    && entry.pdqhash.as_ref() == Some(pdqhash)
                {
                    to_remove.push(content_hash);
                }
            }

            for ch in &to_remove {
                if ignored_table.remove(ch)?.is_some() {
                    count = count.saturating_add(1);
                }
            }
        }

        {
            let mut pdqmap_table = wtxn.open_table(self.ignored_pdqmap_db)?;
            pdqmap_table.remove(pdqhash)?;
        }

        wtxn.commit()?;
        Ok(count)
    }

    /// Format a UUID as a hyphenated string.
    #[must_use]
    pub fn format_uuid(uuid: &[u8; 16]) -> String {
        let [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p] = *uuid;
        format!(
            "{a:02x}{b:02x}{c:02x}{d:02x}-{e:02x}{f:02x}-{g:02x}{h:02x}-{i:02x}{j:02x}-{k:02x}{l:02x}{m:02x}{n:02x}{o:02x}{p:02x}"
        )
    }

    /// Parse a hyphenated UUID string back into bytes (accepts with or without hyphens).
    #[must_use]
    pub fn parse_uuid(s: &str) -> Option<[u8; 16]> {
        let mut hex_buf = [0u8; 32];
        let mut idx = 0usize;
        for b in s.bytes() {
            if b == b'-' {
                continue;
            }
            let slot = hex_buf.get_mut(idx)?;
            *slot = b;
            idx = idx.saturating_add(1);
        }
        if idx != 32 {
            return None;
        }
        let mut arr = [0u8; 16];
        hex::decode_to_slice(hex_buf, &mut arr).ok()?;
        Some(arr)
    }

    /// Persist the selected map provider to `phdupes.toml`.
    ///
    /// # Errors
    /// Returns [`DbError`] if the config cannot be read, parsed, or written.
    pub fn save_map_selection(&self, provider_name: &str) -> Result<(), DbError> {
        Ok(save_map_sel(provider_name)?)
    }

    /// Persist updated GUI settings to `phdupes.toml`.
    ///
    /// # Errors
    /// Returns [`DbError`] if the config cannot be read, parsed, or written.
    pub fn save_gui_config(&self, gui_config: &GuiConfig) -> Result<(), DbError> {
        Ok(save_gui_cfg(gui_config)?)
    }

    /// Persist updated grouping/sorting settings to `phdupes.toml`.
    ///
    /// # Errors
    /// Returns [`DbError`] if the config cannot be read, parsed, or written.
    pub fn save_grouping_config(&self, grouping_config: &GroupingConfig) -> Result<(), DbError> {
        Ok(save_grouping_cfg(grouping_config)?)
    }

    /// Persist updated batch rename settings to `phdupes.toml`.
    ///
    /// # Errors
    /// Returns [`DbError`] if the config cannot be read, parsed, or written.
    pub fn save_rename_config(&self, rename_config: &RenameConfig) -> Result<(), DbError> {
        Ok(save_rename_cfg(rename_config)?)
    }
}

#[cfg(test)]
mod tests {
    use crossbeam_channel::unbounded;
    use redb::ReadableTableMetadata;
    use tempfile::TempDir;

    use super::*;

    fn temp_ctx(master_key: [u8; 32]) -> (TempDir, AppContext) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test_redb");
        let ctx = AppContext::open_for_test(&db_path, master_key).unwrap();
        (dir, ctx)
    }

    #[test]
    fn crypto_roundtrip_and_aad_binding() {
        let (_dir, ctx) = temp_ctx([0x11u8; 32]);
        let (_dir2, other_ctx) = temp_ctx([0x22u8; 32]);

        let key_a = [0xAAu8; 32];
        let key_b = [0xBBu8; 32];
        let plaintext = b"secret-payload-12345";

        let ct = AppContext::encrypt_value(&ctx.cipher, &key_a, plaintext).unwrap();
        assert_ne!(&ct[24..], plaintext);

        // Correct key + AAD succeeds
        assert_eq!(ctx.decrypt_value(&key_a, &ct).as_deref(), Some(plaintext.as_slice()));

        // Encrypting into reusable buffer matches decrypt_value
        let mut scratch = Vec::new();
        AppContext::encrypt_into(&ctx.cipher, &key_a, plaintext, &mut scratch).unwrap();
        assert_eq!(ctx.decrypt_value(&key_a, &scratch).as_deref(), Some(plaintext.as_slice()));

        // Swapped DB key (AAD mismatch) fails
        assert!(ctx.decrypt_value(&key_b, &ct).is_none());

        // Wrong master key fails
        assert!(other_ctx.decrypt_value(&key_a, &ct).is_none());

        // Truncated or tampered ciphertext fails
        assert!(ctx.decrypt_value(&key_a, &ct[..TOTAL_OVERHEAD - 1]).is_none());
        let mut tampered = ct.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(ctx.decrypt_value(&key_a, &tampered).is_none());
    }

    #[test]
    fn uuid_format_and_parse_roundtrip() {
        let uuid = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0xFE, 0xDC, 0xBA, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ];
        let formatted = AppContext::format_uuid(&uuid);
        assert_eq!(formatted, "01234567-89ab-cdef-fedc-ba9876543210");
        assert_eq!(AppContext::parse_uuid(&formatted), Some(uuid));
        assert_eq!(AppContext::parse_uuid("0123456789abcdeffedcba9876543210"), Some(uuid));
        assert_eq!(AppContext::parse_uuid("not-a-uuid"), None);
    }

    #[test]
    fn ignored_db_and_pdqmap_lifecycle_with_temp_redb() {
        let (_dir, mut ctx) = temp_ctx([0x33u8; 32]);
        let ch1 = [1u8; 32];
        let ch2 = [2u8; 32];
        let ch3 = [3u8; 32];
        let pdq_shared = [0x99u8; 32];
        let pdq_other = [0x88u8; 32];

        // 1. Register two groups
        let registered = ctx
            .register_duplicate_groups(&[
                vec![(ch1, Some(pdq_shared)), (ch2, Some(pdq_shared))],
                vec![(ch3, Some(pdq_other))],
            ])
            .unwrap();
        assert_eq!(registered, 3);
        assert!(!ctx.is_ignored(&ch1));
        assert!(!ctx.is_ignored(&ch2));

        let uuid1 = ctx.get_group_uuid(&ch1).unwrap();
        assert_eq!(ctx.get_group_uuid(&ch2), Some(uuid1));
        let uuid2 = ctx.get_group_uuid(&ch3).unwrap();
        assert_ne!(uuid1, uuid2);

        // 2. Ignore ch1 and ch2
        let flipped = ctx.set_files_ignored(&[ch1, ch2]).unwrap();
        assert_eq!(flipped, 2);
        assert!(ctx.is_ignored(&ch1));
        assert!(ctx.is_ignored(&ch2));
        assert!(!ctx.is_ignored(&ch3));
        assert_eq!(ctx.get_all_ignored().unwrap().len(), 2);

        // 3. Re-registering must NOT overwrite ignored=true entries
        let re_reg = ctx
            .register_duplicate_groups(&[vec![(ch1, Some(pdq_shared)), (ch2, Some(pdq_shared))]])
            .unwrap();
        assert_eq!(re_reg, 0);
        assert!(ctx.is_ignored(&ch1));
        assert_eq!(ctx.get_group_uuid(&ch1), Some(uuid1));

        // 4. Prune must NEVER delete ignored_db or ignored_pdqmap_db entries
        let (_meta_rm, _hash_rm) = ctx.prune(0).unwrap();
        assert!(ctx.is_ignored(&ch1));
        assert!(ctx.is_ignored(&ch2));
        assert!(ctx.get_ignored(&ch3).unwrap().is_some());

        // 5. Removing ch1 keeps pdq_shared in pdqmap because ch2 still references it
        assert!(ctx.remove_ignored(&ch1).unwrap());
        assert!(!ctx.remove_ignored(&ch1).unwrap());
        assert!(!ctx.is_ignored(&ch1));
        {
            let rtxn = ctx.env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert!(pdqmap.get(&pdq_shared).unwrap().is_some());
        }

        // 6. Removing ch2 (last reference to pdq_shared) cleans up pdq_shared in pdqmap
        assert!(ctx.remove_ignored(&ch2).unwrap());
        {
            let rtxn = ctx.env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert!(pdqmap.get(&pdq_shared).unwrap().is_none());
            assert!(pdqmap.get(&pdq_other).unwrap().is_some());
        }

        // 7. remove_ignored_by_uuid removes both ignored_db and ignored_pdqmap_db entries
        assert_eq!(ctx.remove_ignored_by_uuid(&uuid2).unwrap(), 1);
        assert!(ctx.get_ignored(&ch3).unwrap().is_none());
        {
            let rtxn = ctx.env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert_eq!(pdqmap.len().unwrap(), 0);
        }
    }

    #[test]
    fn register_duplicate_groups_does_not_overwrite_corrupt_or_desync_pdqmap() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test_corrupt_redb");
        let ch_corrupt = [0x41u8; 32];
        let ch_ignored = [0x42u8; 32];
        let ch_other = [0x43u8; 32];
        let pdq_ignored = [0x51u8; 32];
        let pdq_other = [0x52u8; 32];

        // Write an entry encrypted with a different key into ignored_db
        {
            let other_ctx = AppContext::open_for_test(&db_path, [0x99u8; 32]).unwrap();
            let entry = IgnoredEntry {
                pdqhash: Some(pdq_ignored),
                group_uuid: [0x77u8; 16],
                timestamp: 100,
                ignored: true,
            };
            other_ctx.import_ignored_entries(&[(ch_corrupt, entry)]).unwrap();
        }

        let ctx = AppContext::open_for_test(&db_path, [0x44u8; 32]).unwrap();

        // Registering a group containing ch_corrupt must NOT overwrite ch_corrupt
        let reg = ctx.register_duplicate_groups(&[vec![(ch_corrupt, Some(pdq_ignored))]]).unwrap();
        assert_eq!(reg, 0);

        // Setup: ch_ignored (U1, pdq_ignored) is ignored; ch_other (U2, pdq_other) exists
        ctx.register_duplicate_groups(&[vec![(ch_ignored, Some(pdq_ignored))]]).unwrap();
        ctx.set_files_ignored(&[ch_ignored]).unwrap();
        let u1 = ctx.get_group_uuid(&ch_ignored).unwrap();

        ctx.register_duplicate_groups(&[vec![(ch_other, Some(pdq_other))]]).unwrap();
        let u2 = ctx.get_group_uuid(&ch_other).unwrap();
        assert_ne!(u1, u2);

        // Group ch_other with ch_ignored (find_uuid_in_txn picks u2 first):
        // ch_ignored keeps u1, and pdq_ignored must NOT be overwritten to u2.
        ctx.register_duplicate_groups(&[vec![
            (ch_other, Some(pdq_other)),
            (ch_ignored, Some(pdq_ignored)),
        ]])
        .unwrap();

        let rtxn = ctx.env.begin_read().unwrap();
        let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
        let raw = pdqmap.get(&pdq_ignored).unwrap().unwrap();
        let dec = ctx.decrypt_value(&pdq_ignored, raw.value()).unwrap();
        assert_eq!(dec.as_slice(), &u1);
    }

    #[test]
    fn background_writer_batches_and_flushes_on_disconnect() {
        let (_dir, ctx) = temp_ctx([0x55u8; 32]);
        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx);

        let meta_k = [0x01u8; 32];
        let ch = [0x02u8; 32];
        let pdq = [0x03u8; 32];
        let pix = [0x04u8; 32];
        let feats = ImageFeatures::new(800, 600);
        let coeffs = CachedCoefficients { coefficients: vec![1.0, 2.5, -3.0] };

        tx.send((
            Some((meta_k, ch)),
            Some((ch, HashValue::PdqHash(pdq))),
            Some((ch, feats)),
            Some((ch, coeffs)),
            Some((ch, pix)),
        ))
        .unwrap();
        drop(tx);
        handle.join().unwrap();

        assert_eq!(ctx.get_content_hash(&meta_k).unwrap(), Some(ch));
        assert_eq!(ctx.get_pdqhash(&ch).unwrap(), Some(pdq));
        assert_eq!(ctx.get_features(&ch).unwrap().unwrap().resolution(), Some((800, 600)));
        assert_eq!(ctx.get_coefficients(&ch).unwrap(), Some(vec![1.0, 2.5, -3.0]));
        assert_eq!(ctx.get_pixel_hash(&ch).unwrap(), Some(pix));
    }

    #[test]
    fn lookup_cached_view_data_batch_returns_features_and_pdqhash() {
        let (_dir, ctx) = temp_ctx([0x66u8; 32]);
        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx);

        let uid_both = 101u128;
        let uid_hash_only = 202u128;
        let size = 4096u64;
        let mtime_ns = 1_700_000_000_000_000_000u64;

        let mk_both = compute_meta_key(&ctx.meta_key, mtime_ns, size, uid_both);
        let ch_both = [0x11u8; 32];
        let pdq_both = [0x22u8; 32];
        let feats_both = ImageFeatures::new(1920, 1080);

        let mk_hash = compute_meta_key(&ctx.meta_key, mtime_ns, size, uid_hash_only);
        let ch_hash = [0x33u8; 32];
        let pdq_hash = [0x44u8; 32];

        tx.send((
            Some((mk_both, ch_both)),
            Some((ch_both, HashValue::PdqHash(pdq_both))),
            Some((ch_both, feats_both)),
            None,
            None,
        ))
        .unwrap();
        tx.send((
            Some((mk_hash, ch_hash)),
            Some((ch_hash, HashValue::PdqHash(pdq_hash))),
            None,
            None,
            None,
        ))
        .unwrap();
        drop(tx);
        handle.join().unwrap();

        let batch = ctx.lookup_cached_view_data_batch(&[
            (uid_both, size, mtime_ns),
            (uid_hash_only, size, mtime_ns),
            (999u128, size, mtime_ns),
        ]);

        assert_eq!(batch.len(), 2);
        let entry_both = batch.get(&uid_both).unwrap();
        assert_eq!(entry_both.content_hash, ch_both);
        assert_eq!(entry_both.pdqhash, Some(pdq_both));
        assert_eq!(entry_both.features.as_ref().and_then(|f| f.resolution()), Some((1920, 1080)));

        let entry_hash = batch.get(&uid_hash_only).unwrap();
        assert_eq!(entry_hash.content_hash, ch_hash);
        assert_eq!(entry_hash.pdqhash, Some(pdq_hash));
        assert!(entry_hash.features.is_none());
    }

    #[test]
    fn ratings_roundtrip_and_zero_clears() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("ratings_test.redb");
        let ctx = AppContext::open_for_test(&db_path, [0x5Au8; 32])?;
        let hash_a = [0x11u8; 32];
        let hash_b = [0x22u8; 32];

        ctx.set_rating(&hash_a, 5)?;
        ctx.set_rating(&hash_b, 3)?;
        let loaded = ctx.get_all_ratings()?;
        assert_eq!(loaded.get(&hash_a), Some(&5));
        assert_eq!(loaded.get(&hash_b), Some(&3));

        ctx.set_rating(&hash_a, 0)?;
        let loaded2 = ctx.get_all_ratings()?;
        assert!(!loaded2.contains_key(&hash_a));
        assert_eq!(loaded2.get(&hash_b), Some(&3));
        Ok(())
    }
}

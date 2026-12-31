use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt, fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    CompactionMode, ConcurrencyMode, Database, ReadOnlyDatabase, ReadOnlyTable, ReadTransaction,
    ReadableDatabase, ReadableTable, Table, TableDefinition, WriteTransaction,
};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

pub use crate::configs::{
    ConfigError, GroupingConfig, GuiConfig, HdrConfig, PaletteConfig, PaletteSort, PdfConfig,
    RenameConfig, SvgConfig,
};
use crate::{
    configs::{
        load_or_init_config, save_grouping_config as save_grouping_cfg,
        save_gui_config as save_gui_cfg, save_map_selection as save_map_sel,
        save_rename_config as save_rename_cfg,
    },
    image_features::ImageFeatures,
};

const DB_FILE_NAME_PDQHASH_V1: &str = "phdupes_redb";
const DB_FILE_NAME_PDQHASH: &str = "phdupes_redb_v2";
const DB_FILE_NAME_USER_STATE: &str = "phdupes_state.redb";
const USER_STATE_DB_MAX_CACHE_MB: usize = 64;
const DB_FILE_NAME_FEATURES: &str = "phdupes_features";
const DB_FILE_NAME_PIXELHASH: &str = "phdupes_pixelhash";
const DB_FILE_NAME_COEFFICIENTS: &str = "phdupes_coefficients";
const DB_FILE_NAME_IGNORED: &str = "phdupes_ignored";
const DB_FILE_NAME_IGNORED_PDQMAP: &str = "phdupes_ignored_pdqmap";
const DB_FILE_NAME_RATINGS: &str = "phdupes_ratings";
const DB_TABLE_NAME_META: &str = "file_metadata";
const DB_TABLE_NAME_HASH: &str = "pdqhash";
const DB_TABLE_NAME_DB_META: &str = "db_meta";

/// On-disk schema version stored in `db_meta`.
pub const DB_SCHEMA_VERSION: u32 = 2;
const META_KEY_SCHEMA_VERSION: &str = "schema_version";
const META_KEY_KEY_CHECK: &str = "key_check";
const KEY_CHECK_PLAINTEXT: &[u8] = b"phdupes:redb:v2:key_check";

pub type DbTable = TableDefinition<'static, &'static [u8; 32], &'static [u8]>;
type DbMetaTable = TableDefinition<'static, &'static str, &'static [u8]>;

const TABLE_DB_META: DbMetaTable = TableDefinition::new(DB_TABLE_NAME_DB_META);
const TABLE_HASH: DbTable = TableDefinition::new(DB_TABLE_NAME_HASH);
const TABLE_META: DbTable = TableDefinition::new(DB_TABLE_NAME_META);
const TABLE_FEATURES: DbTable = TableDefinition::new(DB_FILE_NAME_FEATURES);
const TABLE_COEFFICIENTS: DbTable = TableDefinition::new(DB_FILE_NAME_COEFFICIENTS);
const TABLE_PIXELHASH: DbTable = TableDefinition::new(DB_FILE_NAME_PIXELHASH);
const TABLE_IGNORED: DbTable = TableDefinition::new(DB_FILE_NAME_IGNORED);
const TABLE_IGNORED_PDQMAP: DbTable = TableDefinition::new(DB_FILE_NAME_IGNORED_PDQMAP);
const TABLE_RATINGS: DbTable = TableDefinition::new(DB_FILE_NAME_RATINGS);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableKind {
    Meta,
    Hash,
    Features,
    Coefficients,
    PixelHash,
    Ignored,
    IgnoredPdqMap,
    Ratings,
    DbMeta,
}

impl TableKind {
    const fn name(self) -> &'static str {
        match self {
            Self::Meta => DB_TABLE_NAME_META,
            Self::Hash => DB_TABLE_NAME_HASH,
            Self::Features => DB_FILE_NAME_FEATURES,
            Self::Coefficients => DB_FILE_NAME_COEFFICIENTS,
            Self::PixelHash => DB_FILE_NAME_PIXELHASH,
            Self::Ignored => DB_FILE_NAME_IGNORED,
            Self::IgnoredPdqMap => DB_FILE_NAME_IGNORED_PDQMAP,
            Self::Ratings => DB_FILE_NAME_RATINGS,
            Self::DbMeta => DB_TABLE_NAME_DB_META,
        }
    }
}

/// Per-table AEAD ciphers derived independently from `master_key` via BLAKE3 KDF.
/// Isolates ciphertext authenticity across tables even when tables share keys.
#[derive(Clone)]
struct TableCiphers {
    meta: XChaCha20Poly1305,
    hash: XChaCha20Poly1305,
    features: XChaCha20Poly1305,
    coeff: XChaCha20Poly1305,
    pixel: XChaCha20Poly1305,
    ignored: XChaCha20Poly1305,
    ignored_pdqmap: XChaCha20Poly1305,
    ratings: XChaCha20Poly1305,
    db_meta: XChaCha20Poly1305,
}

impl TableCiphers {
    fn derive(master_key_bytes: &[u8; 32]) -> Self {
        let derive_one = |ctx: &str| {
            let key = Zeroizing::new(blake3::derive_key(ctx, master_key_bytes));
            XChaCha20Poly1305::new((&*key).into())
        };
        Self {
            meta: derive_one("phdupes:table:file_metadata"),
            hash: derive_one("phdupes:table:pdqhash"),
            features: derive_one("phdupes:table:phdupes_features"),
            coeff: derive_one("phdupes:table:phdupes_coefficients"),
            pixel: derive_one("phdupes:table:phdupes_pixelhash"),
            ignored: derive_one("phdupes:table:phdupes_ignored"),
            ignored_pdqmap: derive_one("phdupes:table:phdupes_ignored_pdqmap"),
            ratings: derive_one("phdupes:table:phdupes_ratings"),
            db_meta: derive_one("phdupes:table:db_meta"),
        }
    }

    const fn for_table(&self, table: TableKind) -> &XChaCha20Poly1305 {
        match table {
            TableKind::Meta => &self.meta,
            TableKind::Hash => &self.hash,
            TableKind::Features => &self.features,
            TableKind::Coefficients => &self.coeff,
            TableKind::PixelHash => &self.pixel,
            TableKind::Ignored => &self.ignored,
            TableKind::IgnoredPdqMap => &self.ignored_pdqmap,
            TableKind::Ratings => &self.ratings,
            TableKind::DbMeta => &self.db_meta,
        }
    }
}

/// Stack-allocated structured AAD buffer `[u16_le(table_name.len()) || table_name || db_key]`.
struct AadBuf {
    buf: [u8; 64],
    len: usize,
}

impl AadBuf {
    fn build(table: TableKind, db_key: &[u8]) -> Option<Self> {
        let name = table.name().as_bytes();
        let name_len = u16::try_from(name.len()).ok()?;
        let total = 2usize.checked_add(name.len())?.checked_add(db_key.len())?;
        let mut buf = [0u8; 64];
        if total > buf.len() {
            return None;
        }
        buf.get_mut(..2)?.copy_from_slice(&name_len.to_le_bytes());
        buf.get_mut(2..2 + name.len())?.copy_from_slice(name);
        buf.get_mut(2 + name.len()..total)?.copy_from_slice(db_key);
        Some(Self { buf, len: total })
    }

    fn as_slice(&self) -> &[u8] {
        self.buf.get(..self.len).unwrap_or(&[])
    }
}

/// Derive the on-disk `ignored_pdqmap_db` key from a perceptual PDQ hash using
/// keyed BLAKE3 so raw perceptual hashes are never persisted in plaintext.
#[inline]
fn key_pdqhash(pdq_key: &[u8; 32], pdqhash: &[u8; 32]) -> [u8; 32] {
    *blake3::keyed_hash(pdq_key, pdqhash).as_bytes()
}

/// Per-table removal counts returned by [`AppContext::prune`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneStats {
    pub meta_removed: usize,
    pub hash_removed: usize,
    pub feature_removed: usize,
    pub coeff_removed: usize,
    pub pixel_removed: usize,
}

impl PruneStats {
    /// Total entries removed across all pruned cache tables.
    #[must_use]
    pub const fn total_removed(self) -> usize {
        self.meta_removed
            .saturating_add(self.hash_removed)
            .saturating_add(self.feature_removed)
            .saturating_add(self.coeff_removed)
            .saturating_add(self.pixel_removed)
    }
}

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
    InvalidMasterKey,
    UnsupportedSchemaVersion { found: u32, expected: u32 },
    EncryptionFailed,
    RngFailed(getrandom::Error),
    SystemTime(std::time::SystemTimeError),
    LockTimeout(Duration),
    NoCacheDir,
    NoConfigDir,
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
            Self::InvalidMasterKey => {
                write!(
                    f,
                    "invalid master_key for database (decryption key check failed; check phdupes.toml)"
                )
            },
            Self::UnsupportedSchemaVersion { found, expected } => {
                write!(f, "unsupported database schema version {found} (expected {expected})")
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
            Self::NoConfigDir => write!(f, "no config directory found"),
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
            | Self::InvalidMasterKey
            | Self::UnsupportedSchemaVersion { .. }
            | Self::EncryptionFailed
            | Self::LockTimeout(_)
            | Self::NoCacheDir
            | Self::NoConfigDir => None,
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
    state_txn: Option<ReadTransaction>,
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
        let state_txn = match self.state_txn {
            Some(ref txn) => txn,
            None => self.state_txn.insert(self.ctx.state_env.begin_read()?),
        };
        Ok(self.ignored_table.insert(state_txn.open_table(self.ctx.ignored_db)?))
    }

    pub fn get_content_hash(&mut self, meta_hash: &[u8; 32]) -> Result<Option<[u8; 32]>, DbError> {
        let ctx = self.ctx;
        let table = self.open_meta()?;
        let Some(encrypted_guard) = table.get(meta_hash)? else {
            return Ok(None);
        };
        let Some(decrypted) =
            ctx.decrypt_value(TableKind::Meta, meta_hash, encrypted_guard.value())
        else {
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
        let Some(decrypted) =
            ctx.decrypt_value(TableKind::Hash, content_hash, encrypted_guard.value())
        else {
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
        let Some(decrypted) =
            ctx.decrypt_value(TableKind::Features, content_hash, encrypted_guard.value())
        else {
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
        let Some(decrypted) =
            ctx.decrypt_value(TableKind::Coefficients, content_hash, encrypted_guard.value())
        else {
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
        let Some(decrypted) =
            ctx.decrypt_value(TableKind::PixelHash, content_hash, encrypted_guard.value())
        else {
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
                let Some(decrypted) =
                    ctx.decrypt_value(TableKind::Ignored, content_hash, encrypted_guard.value())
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
    /// Recomputable cache database (`<cache_dir>/phdupes_redb_v2`).
    pub env: Arc<Database>,
    /// Persistent user-state database (`<config_dir>/phdupes_state.redb`):
    /// holds `ignored_db`, `ignored_pdqmap_db`, and `ratings_db`.
    pub state_env: Arc<Database>,
    pub hash_db: DbTable,
    pub meta_db: DbTable,
    pub feature_db: DbTable,
    pub coeff_db: DbTable, // Separate DB for PDQ coefficients
    pub pixel_db: DbTable,
    pub ignored_db: DbTable, // Registered/ignored files (duplicate finder)
    pub ignored_pdqmap_db: DbTable, /* Maps keyed-BLAKE3(pdqhash) -> UUID for cross-session stability */
    pub ratings_db: DbTable,        // Encrypted 1..=5 star ratings keyed by content_hash
    pub content_key: [u8; 32],
    pub meta_key: [u8; 32],
    pdq_key: [u8; 32],
    pub grouping_config: GroupingConfig,
    pub gui_config: GuiConfig,
    pub rename_config: RenameConfig,
    pub pdf_config: PdfConfig,
    pub svg_config: SvgConfig,
    pub locations: HashMap<String, Point<f64>>,
    pub map_providers: HashMap<String, String>,
    pub selected_provider: String,
    pub saved_searches: HashMap<String, crate::configs::SavedSearch>,
    pub tile_cache_path: PathBuf, // Path for walkers to store images
    ciphers: TableCiphers,
    logged_ignored_corrupt: AtomicBool,
    dropped_db_writes: Arc<AtomicUsize>,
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
            .field("pdq_key", &"[redacted]")
            .field("ciphers", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl Drop for AppContext {
    fn drop(&mut self) {
        self.content_key.zeroize();
        self.meta_key.zeroize();
        self.pdq_key.zeroize();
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
            self.feature.entry(k).and_modify(|existing| existing.merge(&v)).or_insert(v);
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
            state_txn: None,
            meta_table: None,
            hash_table: None,
            feature_table: None,
            coeff_table: None,
            pixel_table: None,
            ignored_table: None,
        })
    }

    /// Return total background cache writes dropped due to repeated write failures.
    #[must_use]
    pub fn dropped_db_writes(&self) -> usize {
        self.dropped_db_writes.load(Ordering::Relaxed)
    }

    #[cfg(unix)]
    fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;

        fs::create_dir_all(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
    }

    #[cfg(not(unix))]
    fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
        fs::create_dir_all(path)
    }

    #[cfg(unix)]
    fn ensure_private_file(path: &Path) -> std::io::Result<()> {
        use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

        match fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path) {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            },
            Err(e) => Err(e),
        }
    }

    #[cfg(not(unix))]
    fn ensure_private_file(_path: &Path) -> std::io::Result<()> {
        Ok(())
    }

    fn open_database_with_retry(db_path: &Path, cache_size: usize) -> Result<Database, DbError> {
        Self::ensure_private_file(db_path)?;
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

    fn init_or_verify_db_meta(
        write_txn: &WriteTransaction,
        ciphers: &TableCiphers,
    ) -> Result<bool, DbError> {
        let mut meta_table = write_txn.open_table(TABLE_DB_META)?;
        let existing_version = meta_table.get(META_KEY_SCHEMA_VERSION)?.map(|g| g.value().to_vec());
        let existing_check = meta_table.get(META_KEY_KEY_CHECK)?.map(|g| g.value().to_vec());

        let is_fresh = match (existing_version, existing_check) {
            (None, None) => {
                let mut enc_buf = Vec::with_capacity(KEY_CHECK_PLAINTEXT.len() + TOTAL_OVERHEAD);
                Self::encrypt_into(
                    ciphers.for_table(TableKind::DbMeta),
                    TableKind::DbMeta,
                    META_KEY_KEY_CHECK.as_bytes(),
                    KEY_CHECK_PLAINTEXT,
                    &mut enc_buf,
                )?;
                meta_table.insert(META_KEY_SCHEMA_VERSION, &DB_SCHEMA_VERSION.to_le_bytes()[..])?;
                meta_table.insert(META_KEY_KEY_CHECK, enc_buf.as_slice())?;
                true
            },
            (Some(ver_bytes), Some(check_bytes)) => {
                let ver_arr = <[u8; 4]>::try_from(ver_bytes.as_slice()).map_err(|_| {
                    DbError::InvalidFormat {
                        table: DB_TABLE_NAME_DB_META,
                        detail: "expected 4-byte schema_version",
                    }
                })?;
                let found = u32::from_le_bytes(ver_arr);
                if found != DB_SCHEMA_VERSION {
                    return Err(DbError::UnsupportedSchemaVersion {
                        found,
                        expected: DB_SCHEMA_VERSION,
                    });
                }
                let decrypted = Self::decrypt_with_ciphers(
                    ciphers,
                    TableKind::DbMeta,
                    META_KEY_KEY_CHECK.as_bytes(),
                    &check_bytes,
                );
                if decrypted.as_deref() != Some(KEY_CHECK_PLAINTEXT) {
                    return Err(DbError::InvalidMasterKey);
                }
                false
            },
            _ => {
                return Err(DbError::InvalidFormat {
                    table: DB_TABLE_NAME_DB_META,
                    detail: "incomplete schema_version / key_check metadata",
                });
            },
        };

        Ok(is_fresh)
    }

    fn init_or_verify_cache_db(env: &Database, ciphers: &TableCiphers) -> Result<bool, DbError> {
        let write_txn = env.begin_write()?;
        let _ = write_txn.open_table(TABLE_HASH)?;
        let _ = write_txn.open_table(TABLE_META)?;
        let _ = write_txn.open_table(TABLE_FEATURES)?;
        let _ = write_txn.open_table(TABLE_COEFFICIENTS)?;
        let _ = write_txn.open_table(TABLE_PIXELHASH)?;
        let is_fresh = Self::init_or_verify_db_meta(&write_txn, ciphers)?;
        write_txn.commit()?;
        Ok(is_fresh)
    }

    fn init_or_verify_state_db(
        state_env: &Database,
        ciphers: &TableCiphers,
    ) -> Result<bool, DbError> {
        let write_txn = state_env.begin_write()?;
        let _ = write_txn.open_table(TABLE_IGNORED)?;
        let _ = write_txn.open_table(TABLE_IGNORED_PDQMAP)?;
        let _ = write_txn.open_table(TABLE_RATINGS)?;
        let is_fresh = Self::init_or_verify_db_meta(&write_txn, ciphers)?;
        write_txn.commit()?;
        Ok(is_fresh)
    }

    /// Read-only one-time migration of non-recomputable user state (`ignored_db`,
    /// `ignored_pdqmap_db`, and `ratings_db`) from a v1 database into a freshly
    /// created v2 database. The v1 file is never modified and stays on disk for
    /// the user to delete once satisfied.
    fn migrate_user_state_from_v1(
        legacy_path: &Path,
        v2_env: &Database,
        v2_ciphers: &TableCiphers,
        pdq_key: &[u8; 32],
        master_key_bytes: &[u8; 32],
    ) {
        let legacy_db = match ReadOnlyDatabase::open(legacy_path) {
            Ok(db) => db,
            Err(e) => {
                eprintln!(
                    "[WARN-DB] Could not open legacy v1 database {:?} for read-only migration: {e}",
                    legacy_path
                );
                return;
            },
        };
        let Ok(rtxn) = legacy_db.begin_read() else {
            eprintln!("[WARN-DB] Could not begin read transaction on legacy v1 database");
            return;
        };

        let legacy_key =
            Zeroizing::new(blake3::derive_key("phdupes:encryption_key", master_key_bytes));
        let legacy_cipher = XChaCha20Poly1305::new((&*legacy_key).into());
        let decrypt_v1 = |db_key: &[u8], data: &[u8]| -> Option<Vec<u8>> {
            if data.len() < TOTAL_OVERHEAD {
                return None;
            }
            let (nonce_bytes, ct) = data.split_first_chunk::<24>()?;
            legacy_cipher
                .decrypt(&XNonce::from(*nonce_bytes), Payload { msg: ct, aad: db_key })
                .ok()
        };

        let Ok(wtxn) = v2_env.begin_write() else {
            eprintln!(
                "[WARN-DB] Could not begin write transaction on v2 database during migration"
            );
            return;
        };

        let mut enc_buf = Vec::with_capacity(128);
        let mut ignored_migrated = 0usize;
        let mut pdqmap_migrated = 0usize;
        let mut ratings_migrated = 0usize;
        let mut skipped = 0usize;

        // 1. Migrate ignored_db
        if let Ok(src_table) = rtxn.open_table(TABLE_IGNORED)
            && let Ok(mut dst_table) = wtxn.open_table(TABLE_IGNORED)
            && let Ok(iter) = src_table.iter()
        {
            for item in iter {
                let Ok((k_guard, v_guard)) = item else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let ch = *k_guard.value();
                if let Some(dec) = decrypt_v1(&ch, v_guard.value())
                    && IgnoredEntry::from_bytes(&dec).is_ok()
                    && Self::encrypt_into(
                        v2_ciphers.for_table(TableKind::Ignored),
                        TableKind::Ignored,
                        &ch,
                        &dec,
                        &mut enc_buf,
                    )
                    .is_ok()
                    && dst_table.insert(&ch, enc_buf.as_slice()).is_ok()
                {
                    ignored_migrated = ignored_migrated.saturating_add(1);
                } else {
                    skipped = skipped.saturating_add(1);
                }
            }
        }

        // 2. Migrate ignored_pdqmap_db (re-keying raw pdqhash -> keyed BLAKE3)
        if let Ok(src_table) = rtxn.open_table(TABLE_IGNORED_PDQMAP)
            && let Ok(mut dst_table) = wtxn.open_table(TABLE_IGNORED_PDQMAP)
            && let Ok(iter) = src_table.iter()
        {
            for item in iter {
                let Ok((k_guard, v_guard)) = item else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let raw_pdq = *k_guard.value();
                if let Some(dec) = decrypt_v1(&raw_pdq, v_guard.value())
                    && dec.len() == 16
                {
                    let keyed_pdq = key_pdqhash(pdq_key, &raw_pdq);
                    if Self::encrypt_into(
                        v2_ciphers.for_table(TableKind::IgnoredPdqMap),
                        TableKind::IgnoredPdqMap,
                        &keyed_pdq,
                        &dec,
                        &mut enc_buf,
                    )
                    .is_ok()
                        && dst_table.insert(&keyed_pdq, enc_buf.as_slice()).is_ok()
                    {
                        pdqmap_migrated = pdqmap_migrated.saturating_add(1);
                    } else {
                        skipped = skipped.saturating_add(1);
                    }
                } else {
                    skipped = skipped.saturating_add(1);
                }
            }
        }

        // 3. Migrate ratings_db (strict 1-byte rating in 1..=5)
        if let Ok(src_table) = rtxn.open_table(TABLE_RATINGS)
            && let Ok(mut dst_table) = wtxn.open_table(TABLE_RATINGS)
            && let Ok(iter) = src_table.iter()
        {
            for item in iter {
                let Ok((k_guard, v_guard)) = item else {
                    skipped = skipped.saturating_add(1);
                    continue;
                };
                let ch = *k_guard.value();
                if let Some(dec) = decrypt_v1(&ch, v_guard.value())
                    && dec.len() == 1
                    && dec.first().is_some_and(|r| (1..=5).contains(r))
                    && Self::encrypt_into(
                        v2_ciphers.for_table(TableKind::Ratings),
                        TableKind::Ratings,
                        &ch,
                        &dec,
                        &mut enc_buf,
                    )
                    .is_ok()
                    && dst_table.insert(&ch, enc_buf.as_slice()).is_ok()
                {
                    ratings_migrated = ratings_migrated.saturating_add(1);
                } else {
                    skipped = skipped.saturating_add(1);
                }
            }
        }

        if let Err(e) = wtxn.commit() {
            eprintln!("[WARN-DB] Failed to commit migrated v1 user state into v2 database: {e}");
            return;
        }

        eprintln!(
            "[INFO-DB] Migrated user state from legacy v1 database ({ignored_migrated} ignored, \
             {pdqmap_migrated} pdqmap, {ratings_migrated} ratings; {skipped} skipped). \
             Legacy database at {:?} was left untouched and can be safely deleted.",
            legacy_path
        );
    }

    fn derive_keys(master_key_bytes: &[u8; 32]) -> ([u8; 32], [u8; 32], [u8; 32], TableCiphers) {
        let content_key = blake3::derive_key("phdupes:content_key", master_key_bytes);
        let meta_key = blake3::derive_key("phdupes:meta_key", master_key_bytes);
        let pdq_key = blake3::derive_key("phdupes:pdq_key", master_key_bytes);
        let ciphers = TableCiphers::derive(master_key_bytes);
        (content_key, meta_key, pdq_key, ciphers)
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
    /// Opens two schema-v2 databases, validating `master_key` against each database's
    /// `db_meta` key-check sentinel:
    /// - `<cache_dir>/phdupes_redb_v2`: recomputable hash/feature/metadata cache.
    /// - `<config_dir>/phdupes_state.redb`: permanent user state (`ignored_db`,
    ///   keyed `ignored_pdqmap_db`, and `ratings_db`), stored alongside `phdupes.toml`
    ///   so user backups include it.
    ///
    /// When creating a fresh `phdupes_state.redb` alongside a v1 `<cache_dir>/phdupes_redb`,
    /// migrates user-curated state (`ignored_db`, `ignored_pdqmap_db`, `ratings_db`)
    /// read-only and leaves the v1 file on disk for the user to delete.
    ///
    /// # Errors
    /// Returns [`DbError`] if configuration loading, master key verification,
    /// directory creation, or database opening fails.
    pub fn with_algorithm(algorithm: HashAlgorithm) -> Result<Self, DbError> {
        let cache_dir = dirs::cache_dir().ok_or(DbError::NoCacheDir)?;
        fs::create_dir_all(&cache_dir)?;
        let tile_cache_path = cache_dir.join("phdupes_tiles");
        Self::create_private_dir_all(&tile_cache_path)?;

        let config_dir = dirs::config_dir().ok_or(DbError::NoConfigDir)?;
        fs::create_dir_all(&config_dir)?;

        let loaded = load_or_init_config()?;
        let (content_key, meta_key, pdq_key, ciphers) = Self::derive_keys(&loaded.master_key_bytes);

        let (db_file_name, legacy_file_name) = match algorithm {
            HashAlgorithm::PdqHash => (DB_FILE_NAME_PDQHASH, DB_FILE_NAME_PDQHASH_V1),
        };
        let db_path = cache_dir.join(db_file_name);
        let legacy_path = cache_dir.join(legacy_file_name);
        let state_db_path = config_dir.join(DB_FILE_NAME_USER_STATE);

        let cache_size = (loaded.db_size_mb as usize).saturating_mul(1024 * 1024);
        let state_cache_mb = (loaded.db_size_mb as usize).min(USER_STATE_DB_MAX_CACHE_MB);
        let state_cache_size = state_cache_mb.saturating_mul(1024 * 1024);
        eprintln!(
            "[DEBUG-DB] Setting redb cache size to {} bytes ({} MiB) at {:?}; state DB ({} MiB) at {:?}",
            cache_size, loaded.db_size_mb, db_path, state_cache_mb, state_db_path
        );

        let env = Self::open_database_with_retry(&db_path, cache_size)?;
        let _cache_is_fresh = Self::init_or_verify_cache_db(&env, &ciphers)?;

        let state_env = Self::open_database_with_retry(&state_db_path, state_cache_size)?;
        let state_is_fresh = Self::init_or_verify_state_db(&state_env, &ciphers)?;
        if state_is_fresh && legacy_path.exists() {
            Self::migrate_user_state_from_v1(
                &legacy_path,
                &state_env,
                &ciphers,
                &pdq_key,
                &loaded.master_key_bytes,
            );
        }

        Ok(Self {
            env: Arc::new(env),
            state_env: Arc::new(state_env),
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
            pdq_key,
            grouping_config: loaded.grouping,
            gui_config: loaded.gui,
            rename_config: loaded.rename,
            pdf_config: loaded.pdf,
            svg_config: loaded.svg,
            locations: loaded.locations,
            map_providers: loaded.map_providers,
            selected_provider: loaded.selected_provider,
            saved_searches: loaded.saved_searches,
            tile_cache_path,
            ciphers,
            logged_ignored_corrupt: AtomicBool::new(false),
            dropped_db_writes: Arc::new(AtomicUsize::new(0)),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_for_test(db_path: &Path, master_key: [u8; 32]) -> Result<Self, DbError> {
        let state_path = db_path.with_extension("state.redb");
        Self::open_for_test_with_paths(db_path, &state_path, None, master_key)
    }

    #[cfg(test)]
    pub(crate) fn open_for_test_with_paths(
        cache_path: &Path,
        state_path: &Path,
        legacy_path: Option<&Path>,
        master_key: [u8; 32],
    ) -> Result<Self, DbError> {
        let (content_key, meta_key, pdq_key, ciphers) = Self::derive_keys(&master_key);
        let env = Self::open_database_with_retry(cache_path, 16 * 1024 * 1024)?;
        let _cache_is_fresh = Self::init_or_verify_cache_db(&env, &ciphers)?;
        let state_env = Self::open_database_with_retry(state_path, 8 * 1024 * 1024)?;
        let state_is_fresh = Self::init_or_verify_state_db(&state_env, &ciphers)?;
        if state_is_fresh
            && let Some(lp) = legacy_path
            && lp.exists()
        {
            Self::migrate_user_state_from_v1(lp, &state_env, &ciphers, &pdq_key, &master_key);
        }

        Ok(Self {
            env: Arc::new(env),
            state_env: Arc::new(state_env),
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
            pdq_key,
            grouping_config: GroupingConfig::default(),
            gui_config: GuiConfig::default(),
            rename_config: RenameConfig::default(),
            pdf_config: PdfConfig::default(),
            svg_config: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: HashMap::new(),
            selected_provider: String::new(),
            saved_searches: HashMap::new(),
            tile_cache_path: cache_path.parent().unwrap_or_else(|| Path::new(".")).to_path_buf(),
            ciphers,
            logged_ignored_corrupt: AtomicBool::new(false),
            dropped_db_writes: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn log_ignored_corrupt_once(&self, context: &str) {
        if !self.logged_ignored_corrupt.swap(true, Ordering::Relaxed) {
            eprintln!(
                "[ERROR-IGNORE] {context}: failed to decrypt or deserialize ignored entry (keeping entry intact)"
            );
        }
    }

    /// Encrypt data using table-scoped subkey and structured AAD `[len || table_name || db_key]`,
    /// reusing `out`. Storage format: `[Nonce (24 bytes) || Ciphertext || Tag (16 bytes)]`.
    fn encrypt_into(
        cipher: &XChaCha20Poly1305,
        table: TableKind,
        db_key: &[u8],
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), DbError> {
        let aad = AadBuf::build(table, db_key).ok_or(DbError::EncryptionFailed)?;
        let mut nonce_bytes = [0u8; 24];
        getrandom::fill(&mut nonce_bytes)?;
        let nonce = XNonce::from(nonce_bytes);

        out.clear();
        out.reserve(ENCRYPTION_OVERHEAD.saturating_add(data.len()));
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(data);

        let payload_slice = out.get_mut(24..).ok_or(DbError::EncryptionFailed)?;
        let tag = cipher
            .encrypt_inout_detached(&nonce, aad.as_slice(), payload_slice.into())
            .map_err(|_| DbError::EncryptionFailed)?;
        out.extend_from_slice(tag.as_slice());
        Ok(())
    }

    /// Encrypt data using table-scoped subkey and structured AAD.
    /// Storage format: `[Nonce (24 bytes) || Ciphertext || Tag (16 bytes)]`.
    #[cfg(test)]
    fn encrypt_value(
        cipher: &XChaCha20Poly1305,
        table: TableKind,
        db_key: &[u8],
        data: &[u8],
    ) -> Result<Vec<u8>, DbError> {
        let aad = AadBuf::build(table, db_key).ok_or(DbError::EncryptionFailed)?;
        let mut nonce_bytes = [0u8; 24];
        getrandom::fill(&mut nonce_bytes)?;
        let nonce = XNonce::from(nonce_bytes);

        let ciphertext = cipher
            .encrypt(&nonce, Payload { msg: data, aad: aad.as_slice() })
            .map_err(|_| DbError::EncryptionFailed)?;

        let mut out = Vec::with_capacity(nonce_bytes.len().saturating_add(ciphertext.len()));
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }

    /// Decrypt value using table-scoped subkey and structured AAD.
    /// Returns `None` if tag verification fails (e.g., wrong key, cross-table transplant, tampering).
    fn decrypt_with_ciphers(
        ciphers: &TableCiphers,
        table: TableKind,
        db_key: &[u8],
        data: &[u8],
    ) -> Option<Vec<u8>> {
        if data.len() < TOTAL_OVERHEAD {
            return None;
        }
        let aad = AadBuf::build(table, db_key)?;
        let (nonce_bytes, ciphertext) = data.split_first_chunk::<24>()?;
        let nonce = XNonce::from(*nonce_bytes);

        ciphers
            .for_table(table)
            .decrypt(&nonce, Payload { msg: ciphertext, aad: aad.as_slice() })
            .ok()
    }

    fn decrypt_value(&self, table: TableKind, db_key: &[u8], data: &[u8]) -> Option<Vec<u8>> {
        Self::decrypt_with_ciphers(&self.ciphers, table, db_key, data)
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

        let Some(decrypted) =
            self.decrypt_value(TableKind::Hash, content_hash, encrypted_guard.value())
        else {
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

        let Some(decrypted) =
            self.decrypt_value(TableKind::Features, content_hash, encrypted_guard.value())
        else {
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

        let Some(decrypted) =
            self.decrypt_value(TableKind::Coefficients, content_hash, encrypted_guard.value())
        else {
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

        let Some(decrypted) =
            self.decrypt_value(TableKind::Meta, meta_hash, encrypted_guard.value())
        else {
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

        let Some(decrypted) =
            self.decrypt_value(TableKind::PixelHash, content_hash, encrypted_guard.value())
        else {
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
        let decrypted = self.decrypt_value(TableKind::Meta, &meta_key, encrypted_guard.value())?;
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
            .and_then(|g| self.decrypt_value(TableKind::Features, &content_hash, g.value()))
            .and_then(|dec| ImageFeatures::from_bytes(&dec).ok());

        let pdqhash = hash_table
            .as_ref()
            .and_then(|t| t.get(&content_hash).ok().flatten())
            .and_then(|g| self.decrypt_value(TableKind::Hash, &content_hash, g.value()))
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
            let Some(decrypted) =
                self.decrypt_value(TableKind::Meta, &meta_key, encrypted_guard.value())
            else {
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
                .and_then(|g| self.decrypt_value(TableKind::Features, &content_hash, g.value()))
                .and_then(|dec| ImageFeatures::from_bytes(&dec).ok());

            let pdqhash = hash_table
                .as_ref()
                .and_then(|t| t.get(&content_hash).ok().flatten())
                .and_then(|g| self.decrypt_value(TableKind::Hash, &content_hash, g.value()))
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

    /// Prune expired cache entries older than `max_age_seconds`.
    /// 1. Validates and scans `meta_db`: aborts without deleting anything if any entry
    ///    fails decryption or 40-byte parsing; otherwise marks entries where `timestamp < cutoff`.
    /// 2. Collects active `content_hash`es from retained `meta_db` entries.
    /// 3. Sweeps `hash_db`, `feature_db`, `coeff_db`, and `pixel_db`:
    ///    removes entries not in the active set.
    /// 4. Compacts the cache database if more than 20% of entries were deleted and no other handles are active.
    ///
    /// Note: Permanent user state in `phdupes_state.redb` (`ignored_db`, `ignored_pdqmap_db`,
    /// `ratings_db`) and `db_meta` are NEVER touched by `prune`.
    ///
    /// # Errors
    /// Returns [`DbError::DecryptionFailed`] or [`DbError::InvalidFormat`] (aborting with zero
    /// deletions) if any `meta_db` entry is undecryptable or malformed, or [`DbError`] on system
    /// clock, transaction, or table operation failures.
    pub fn prune(&mut self, max_age_seconds: u64) -> Result<PruneStats, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let cutoff = now.saturating_sub(max_age_seconds);

        let txn = self.env.begin_write()?;
        let mut valid_content_hashes = HashSet::new();
        let mut expired_meta_keys: Vec<[u8; 32]> = Vec::new();
        let mut total_entries = 0usize;

        // 1. Validate and classify MetaDB before deleting anything.
        {
            let mut table = txn.open_table(self.meta_db)?;
            for item in table.iter()? {
                let (key_guard, val_guard) = item?;
                total_entries = total_entries.saturating_add(1);
                let key = *key_guard.value();
                let Some(decrypted) = self.decrypt_value(TableKind::Meta, &key, val_guard.value())
                else {
                    return Err(DbError::DecryptionFailed { table: DB_TABLE_NAME_META });
                };
                let Some((&ch, rest)) = decrypted.split_first_chunk::<32>() else {
                    return Err(DbError::InvalidFormat {
                        table: DB_TABLE_NAME_META,
                        detail: "expected 40 bytes",
                    });
                };
                let Ok(ts_bytes) = <[u8; 8]>::try_from(rest) else {
                    return Err(DbError::InvalidFormat {
                        table: DB_TABLE_NAME_META,
                        detail: "expected 40 bytes",
                    });
                };
                let last_seen = u64::from_le_bytes(ts_bytes);
                if last_seen >= cutoff {
                    valid_content_hashes.insert(ch);
                } else {
                    expired_meta_keys.push(key);
                }
            }

            for key in &expired_meta_keys {
                let _ = table.remove(key)?;
            }
        }
        let meta_removed = expired_meta_keys.len();

        // 2. Sweep HashDB
        let (h_total, hash_removed) =
            Self::sweep_orphaned_keys(&txn, self.hash_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(h_total);

        // 3. Sweep FeatureDB
        let (f_total, feature_removed) =
            Self::sweep_orphaned_keys(&txn, self.feature_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(f_total);

        // 4. Sweep CoeffDB (PDQ coefficients)
        let (c_total, coeff_removed) =
            Self::sweep_orphaned_keys(&txn, self.coeff_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(c_total);

        // 5. Sweep PixelDB
        let (p_total, pixel_removed) =
            Self::sweep_orphaned_keys(&txn, self.pixel_db, &valid_content_hashes)?;
        total_entries = total_entries.saturating_add(p_total);

        txn.commit()?;

        let stats = PruneStats {
            meta_removed,
            hash_removed,
            feature_removed,
            coeff_removed,
            pixel_removed,
        };
        let total_removed = stats.total_removed();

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

        Ok(stats)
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
    ///
    /// Callers must retain the returned [`thread::JoinHandle`] and join it after
    /// dropping the channel sender so pending updates flush cleanly on shutdown.
    ///
    /// # Errors
    /// Returns [`DbError::Io`] if the OS refuses to spawn the writer thread.
    pub fn start_db_writer(
        &self,
        rx: Receiver<DbUpdate>,
    ) -> Result<thread::JoinHandle<()>, DbError> {
        let env = self.env.clone();
        let meta_db = self.meta_db;
        let hash_db = self.hash_db;
        let feature_db = self.feature_db;
        let coeff_db = self.coeff_db;
        let pixel_db = self.pixel_db;
        let ciphers = self.ciphers.clone();
        let dropped_counter = self.dropped_db_writes.clone();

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
                        // Exponential backoff totaling ~2 seconds on shutdown flush.
                        let backoffs_ms: [u64; 6] = [50, 100, 200, 400, 500, 750];
                        let mut flushed = false;
                        for (idx, &delay_ms) in backoffs_ms.iter().enumerate() {
                            match Self::write_batch(
                                &ciphers,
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
                                    flushed = true;
                                    break;
                                },
                                Err(e) => {
                                    let attempt = idx.saturating_add(1);
                                    eprintln!(
                                        "[ERROR-DB] Final write_batch failed (attempt {}): {}",
                                        attempt, e
                                    );
                                    thread::sleep(Duration::from_millis(delay_ms));
                                },
                            }
                        }
                        if !flushed {
                            match Self::write_batch(
                                &ciphers,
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
                                Ok(()) => {},
                                Err(e) => {
                                    let lost = batch.total_len();
                                    dropped_counter.fetch_add(lost, Ordering::Relaxed);
                                    eprintln!(
                                        "[ERROR-DB] Giving up on final flush ({}); {} cache updates lost",
                                        e, lost
                                    );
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
                        &ciphers,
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
                                dropped_counter.fetch_add(buffered, Ordering::Relaxed);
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

        builder.spawn(run).map_err(DbError::Io)
    }

    #[allow(clippy::too_many_arguments)]
    fn write_batch(
        ciphers: &TableCiphers,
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
            let meta_cipher = ciphers.for_table(TableKind::Meta);
            for (key, val) in &batch.meta {
                plain_buf.clear();
                plain_buf.extend_from_slice(val);
                plain_buf.extend_from_slice(&now_bytes);

                Self::encrypt_into(meta_cipher, TableKind::Meta, key, plain_buf, enc_buf)?;
                table.insert(key, enc_buf.as_slice())?;
            }
        }

        // 2. Hash Updates: [PDQ_ALGO_VERSION (1) || pdqhash (32)]
        if !batch.hash.is_empty() {
            let mut table = txn.open_table(hash_db)?;
            let hash_cipher = ciphers.for_table(TableKind::Hash);
            for (key, val) in &batch.hash {
                match val {
                    HashValue::PdqHash(pdqhash) => {
                        plain_buf.clear();
                        plain_buf.push(PDQ_ALGO_VERSION);
                        plain_buf.extend_from_slice(pdqhash);

                        Self::encrypt_into(hash_cipher, TableKind::Hash, key, plain_buf, enc_buf)?;
                        table.insert(key, enc_buf.as_slice())?;
                    },
                }
            }
        }

        // 3. Feature Updates: merge incoming tags with any existing persisted record
        // so partial writes (e.g. persisting PdqQuality or re-enriching) never erase
        // existing EXIF/RAW/derived tags.
        if !batch.feature.is_empty() {
            let mut table = txn.open_table(feature_db)?;
            let feat_cipher = ciphers.for_table(TableKind::Features);
            for (key, features) in &batch.feature {
                let merged_opt = match table.get(key)? {
                    Some(existing_guard) => {
                        if let Some(dec) = Self::decrypt_with_ciphers(
                            ciphers,
                            TableKind::Features,
                            key,
                            existing_guard.value(),
                        ) && let Ok(mut existing) = ImageFeatures::from_bytes(&dec)
                        {
                            existing.merge(features);
                            Some(existing)
                        } else {
                            None
                        }
                    },
                    None => None,
                };
                let to_store = merged_opt.as_ref().unwrap_or(features);
                match to_store.to_bytes() {
                    Ok(bytes) => {
                        Self::encrypt_into(feat_cipher, TableKind::Features, key, &bytes, enc_buf)?;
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
            let coeff_cipher = ciphers.for_table(TableKind::Coefficients);
            for (key, coeffs) in &batch.coeff {
                match coeffs.to_bytes() {
                    Ok(bytes) => {
                        plain_buf.clear();
                        plain_buf.push(PDQ_ALGO_VERSION);
                        plain_buf.extend_from_slice(&bytes);

                        Self::encrypt_into(
                            coeff_cipher,
                            TableKind::Coefficients,
                            key,
                            plain_buf,
                            enc_buf,
                        )?;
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
            let pixel_cipher = ciphers.for_table(TableKind::PixelHash);
            for (key, val) in &batch.pixel {
                Self::encrypt_into(pixel_cipher, TableKind::PixelHash, key, val, enc_buf)?;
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

            let Some(decrypted) = self.decrypt_value(TableKind::Features, &content_hash, encrypted)
            else {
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
        let Ok(txn) = self.state_env.begin_read() else {
            return false;
        };
        let Ok(table) = txn.open_table(self.ignored_db) else {
            return false;
        };
        match table.get(content_hash) {
            Ok(Some(encrypted_guard)) => {
                let Some(decrypted) =
                    self.decrypt_value(TableKind::Ignored, content_hash, encrypted_guard.value())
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
        let txn = self.state_env.begin_read().ok()?;
        let table = txn.open_table(self.ignored_db).ok()?;
        let encrypted_guard = table.get(content_hash).ok()??;
        let Some(decrypted) =
            self.decrypt_value(TableKind::Ignored, content_hash, encrypted_guard.value())
        else {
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

    /// Store `keyed_blake3(pdqhash) -> UUID` mappings for all `pdqhash`es in a group,
    /// skipping any protected hashes belonging to untouched entries with a different UUID.
    fn store_pdqmap_entries(
        &self,
        pdqmap_table: &mut DbWriteTable<'_>,
        pdqhashes: &[Option<[u8; 32]>],
        protected_pdqhashes: &HashSet<[u8; 32]>,
        uuid: &[u8; 16],
        enc_buf: &mut Vec<u8>,
    ) -> Result<(), DbError> {
        let pdqmap_cipher = self.ciphers.for_table(TableKind::IgnoredPdqMap);
        for pdqhash in pdqhashes.iter().flatten() {
            if protected_pdqhashes.contains(pdqhash) {
                continue;
            }
            let keyed = key_pdqhash(&self.pdq_key, pdqhash);
            Self::encrypt_into(pdqmap_cipher, TableKind::IgnoredPdqMap, &keyed, uuid, enc_buf)?;
            pdqmap_table.insert(&keyed, enc_buf.as_slice())?;
        }
        Ok(())
    }

    /// Look up an existing UUID for a group using already-opened tables.
    /// First checks `pdqmap_table` by keyed `pdqhash`, then falls back to checking
    /// `ignored_table` by `content_hash` so groups without a PDQ hash also preserve their UUID.
    fn find_uuid_in_tables(
        &self,
        ignored_table: &DbWriteTable<'_>,
        pdqmap_table: &DbWriteTable<'_>,
        group: &[GroupEntry],
    ) -> Result<Option<[u8; 16]>, DbError> {
        for (_, pdqhash_opt) in group {
            if let Some(pdqhash) = pdqhash_opt {
                let keyed = key_pdqhash(&self.pdq_key, pdqhash);
                if let Some(encrypted_guard) = pdqmap_table.get(&keyed)? {
                    if let Some(decrypted) = self.decrypt_value(
                        TableKind::IgnoredPdqMap,
                        &keyed,
                        encrypted_guard.value(),
                    ) && decrypted.len() == 16
                    {
                        let mut uuid = [0u8; 16];
                        uuid.copy_from_slice(&decrypted);
                        return Ok(Some(uuid));
                    }
                    self.log_ignored_corrupt_once("find_uuid_in_tables (pdqmap)");
                }
            }
        }

        // Fallback: check if any file in the group already has an entry in ignored_db
        for (content_hash, _) in group {
            if let Some(encrypted_guard) = ignored_table.get(content_hash)? {
                if let Some(decrypted) =
                    self.decrypt_value(TableKind::Ignored, content_hash, encrypted_guard.value())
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
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);

        let txn = self.state_env.begin_write()?;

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
                    // fail decryption/deserialization.
                    if let Some(existing_guard) = ignored_table.get(content_hash)? {
                        let Some(decrypted) = self.decrypt_value(
                            TableKind::Ignored,
                            content_hash,
                            existing_guard.value(),
                        ) else {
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
                    Self::encrypt_into(
                        ignored_cipher,
                        TableKind::Ignored,
                        content_hash,
                        &bytes,
                        &mut enc_buf,
                    )?;
                    ignored_table.insert(content_hash, enc_buf.as_slice())?;
                    total_registered = total_registered.saturating_add(1);
                }

                let all_pdqhashes: Vec<Option<[u8; 32]>> =
                    group.iter().map(|(_, pdq)| *pdq).collect();
                self.store_pdqmap_entries(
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

    /// Import ignored entries (into both `ignored_db` and keyed `ignored_pdqmap_db`)
    /// parsed from `--show-ignored` output.
    ///
    /// Existing entries already marked `ignored: true` and undecryptable/corrupt
    /// entries are never overwritten; their associated `pdqhash` mappings in
    /// `ignored_pdqmap_db` are likewise protected. Entries with `group_uuid == [0u8; 16]`
    /// are imported into `ignored_db` without adding a group mapping in `ignored_pdqmap_db`.
    /// Returns `(unique_ignored_written, unique_pdqmap_written)`.
    ///
    /// # Errors
    /// Returns [`DbError`] on serialization, encryption, or transaction failures.
    pub fn import_ignored_entries(
        &self,
        entries: &[([u8; 32], IgnoredEntry)],
    ) -> Result<(usize, usize), DbError> {
        let txn = self.state_env.begin_write()?;
        let mut written_entries: HashSet<[u8; 32]> = HashSet::new();
        let mut written_pdqmap: HashSet<[u8; 32]> = HashSet::new();
        let mut protected_pdqhashes: HashSet<[u8; 32]> = HashSet::new();
        let mut enc_buf = Vec::with_capacity(128);
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);
        let pdqmap_cipher = self.ciphers.for_table(TableKind::IgnoredPdqMap);

        {
            let mut ignored_table = txn.open_table(self.ignored_db)?;
            let mut pdqmap_table = txn.open_table(self.ignored_pdqmap_db)?;

            for (content_hash, entry) in entries {
                if let Some(existing_guard) = ignored_table.get(content_hash)? {
                    let Some(decrypted) = self.decrypt_value(
                        TableKind::Ignored,
                        content_hash,
                        existing_guard.value(),
                    ) else {
                        self.log_ignored_corrupt_once("import_ignored_entries");
                        if let Some(pdq) = entry.pdqhash {
                            protected_pdqhashes.insert(pdq);
                        }
                        continue;
                    };
                    let Ok(existing_entry) = IgnoredEntry::from_bytes(&decrypted) else {
                        self.log_ignored_corrupt_once("import_ignored_entries");
                        if let Some(pdq) = entry.pdqhash {
                            protected_pdqhashes.insert(pdq);
                        }
                        continue;
                    };
                    if existing_entry.ignored {
                        if existing_entry.group_uuid != entry.group_uuid
                            && let Some(existing_pdq) = existing_entry.pdqhash
                        {
                            protected_pdqhashes.insert(existing_pdq);
                        }
                        continue;
                    }
                }

                let bytes = entry.to_bytes()?;
                Self::encrypt_into(
                    ignored_cipher,
                    TableKind::Ignored,
                    content_hash,
                    &bytes,
                    &mut enc_buf,
                )?;
                ignored_table.insert(content_hash, enc_buf.as_slice())?;
                written_entries.insert(*content_hash);

                if let Some(ref pdqhash) = entry.pdqhash
                    && entry.group_uuid != [0u8; 16]
                    && !protected_pdqhashes.contains(pdqhash)
                {
                    let keyed = key_pdqhash(&self.pdq_key, pdqhash);
                    let existing_pdq_corrupt = pdqmap_table.get(&keyed)?.is_some_and(|g| {
                        self.decrypt_value(TableKind::IgnoredPdqMap, &keyed, g.value()).is_none()
                    });
                    if existing_pdq_corrupt {
                        self.log_ignored_corrupt_once("import_ignored_entries (pdqmap)");
                        continue;
                    }
                    Self::encrypt_into(
                        pdqmap_cipher,
                        TableKind::IgnoredPdqMap,
                        &keyed,
                        &entry.group_uuid,
                        &mut enc_buf,
                    )?;
                    pdqmap_table.insert(&keyed, enc_buf.as_slice())?;
                    written_pdqmap.insert(keyed);
                }
            }
        }

        txn.commit()?;
        eprintln!(
            "[DEBUG-IGNORE] Imported {} ignored entries and {} pdqmap mappings into redb",
            written_entries.len(),
            written_pdqmap.len()
        );
        Ok((written_entries.len(), written_pdqmap.len()))
    }

    /// Set the ignored flag to `true` for the given content hashes, updating `timestamp`.
    /// Missing entries are inserted with `group_uuid = [0u8; 16]` so ignoring an
    /// unregistered file still persists. Returns the number of entries flipped or inserted.
    ///
    /// # Errors
    /// Returns [`DbError::DecryptionFailed`] or [`DbError::Postcard`] if an existing entry
    /// is undecryptable or malformed, or [`DbError`] on serialization/encryption/transaction failures.
    pub fn set_files_ignored(&self, content_hashes: &[[u8; 32]]) -> Result<usize, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let txn = self.state_env.begin_write()?;
        let mut count = 0usize;
        let mut enc_buf = Vec::with_capacity(128);
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);

        {
            let mut table = txn.open_table(self.ignored_db)?;
            for ch in content_hashes {
                let existing_bytes = table.get(ch)?.map(|guard| guard.value().to_vec());
                let mut entry = match existing_bytes {
                    Some(encrypted) => {
                        let Some(decrypted) =
                            self.decrypt_value(TableKind::Ignored, ch, &encrypted)
                        else {
                            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
                        };
                        IgnoredEntry::from_bytes(&decrypted)?
                    },
                    None => IgnoredEntry {
                        pdqhash: None,
                        group_uuid: [0u8; 16],
                        timestamp: now,
                        ignored: false,
                    },
                };
                if !entry.ignored {
                    entry.ignored = true;
                    entry.timestamp = now;
                    let bytes = entry.to_bytes()?;
                    Self::encrypt_into(
                        ignored_cipher,
                        TableKind::Ignored,
                        ch,
                        &bytes,
                        &mut enc_buf,
                    )?;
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
        let txn = self.state_env.begin_read()?;
        let table = txn.open_table(self.ignored_db)?;
        let Some(encrypted_guard) = table.get(content_hash)? else {
            return Ok(None);
        };

        let Some(decrypted) =
            self.decrypt_value(TableKind::Ignored, content_hash, encrypted_guard.value())
        else {
            return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
        };

        Ok(Some(IgnoredEntry::from_bytes(&decrypted)?))
    }

    /// Iterate all explicitly ignored entries (`ignored == true`).
    ///
    /// # Errors
    /// Returns [`DbError`] on database read/table failures.
    pub fn get_all_ignored(&self) -> Result<Vec<([u8; 32], IgnoredEntry)>, DbError> {
        let txn = self.state_env.begin_read()?;
        let table = txn.open_table(self.ignored_db)?;
        let mut results = Vec::new();
        let mut corrupt_count = 0usize;

        for result in table.iter()? {
            let (key_guard, encrypted_guard) = result?;
            let content_hash = *key_guard.value();
            let encrypted = encrypted_guard.value();

            let Some(decrypted) = self.decrypt_value(TableKind::Ignored, &content_hash, encrypted)
            else {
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
        let txn = self.state_env.begin_write()?;
        {
            let mut table = txn.open_table(self.ratings_db)?;
            if rating == 0 {
                let _ = table.remove(content_hash)?;
            } else {
                let clamped = rating.clamp(1, 5);
                let mut encrypted = Vec::with_capacity(1 + TOTAL_OVERHEAD);
                Self::encrypt_into(
                    self.ciphers.for_table(TableKind::Ratings),
                    TableKind::Ratings,
                    content_hash,
                    &[clamped],
                    &mut encrypted,
                )?;
                table.insert(content_hash, encrypted.as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    /// Load all persisted 1..=5 star ratings keyed by BLAKE3 `content_hash`.
    /// Strictly validates 1-byte rating payloads in `1..=5`.
    ///
    /// # Errors
    /// Returns [`DbError`] on database transaction/table failures.
    pub fn get_all_ratings(&self) -> Result<HashMap<[u8; 32], u8>, DbError> {
        let txn = self.state_env.begin_read()?;
        let table = txn.open_table(self.ratings_db)?;
        let mut out = HashMap::new();
        for result in table.iter()? {
            let (key_guard, val_guard) = result?;
            let content_hash = *key_guard.value();
            if let Some(dec) =
                self.decrypt_value(TableKind::Ratings, &content_hash, val_guard.value())
                && dec.len() == 1
                && let Some(&r) = dec.first()
                && (1..=5).contains(&r)
            {
                out.insert(content_hash, r);
            }
        }
        Ok(out)
    }

    /// Unignore a single file by `content_hash` by flipping `ignored` from `true` to `false`
    /// (preserving the row, its `group_uuid`, and `ignored_pdqmap_db`).
    ///
    /// Returns `Ok(false)` without modifying the database if the file is absent or already
    /// has `ignored == false`, making it safe to invoke on arbitrary CLI paths.
    ///
    /// # Errors
    /// Returns [`DbError::DecryptionFailed`] or [`DbError::Postcard`] if the stored entry
    /// cannot be decrypted or parsed (never deleting blindly), or [`DbError`] on transaction errors.
    pub fn remove_ignored(&self, content_hash: &[u8; 32]) -> Result<bool, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let txn = self.state_env.begin_write()?;
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);

        let flipped = {
            let mut table = txn.open_table(self.ignored_db)?;
            let Some(raw) = table.get(content_hash)?.map(|g| g.value().to_vec()) else {
                return Ok(false);
            };
            let Some(dec) = self.decrypt_value(TableKind::Ignored, content_hash, &raw) else {
                return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
            };
            let mut entry = IgnoredEntry::from_bytes(&dec)?;
            if !entry.ignored {
                return Ok(false);
            }
            entry.ignored = false;
            entry.timestamp = now;
            let bytes = entry.to_bytes()?;
            let mut enc_buf = Vec::with_capacity(bytes.len() + TOTAL_OVERHEAD);
            Self::encrypt_into(
                ignored_cipher,
                TableKind::Ignored,
                content_hash,
                &bytes,
                &mut enc_buf,
            )?;
            table.insert(content_hash, enc_buf.as_slice())?;
            true
        };

        txn.commit()?;
        Ok(flipped)
    }

    /// Unignore all entries matching a group UUID by flipping `ignored` from `true` to `false`
    /// within a single atomic transaction (preserving rows, group UUID, and `ignored_pdqmap_db`).
    /// Returns the number of entries flipped from `true` to `false`.
    ///
    /// # Errors
    /// Returns [`DbError::DecryptionFailed`] or [`DbError::Postcard`] if any stored entry
    /// fails decryption/deserialization, or [`DbError`] on transaction errors.
    pub fn remove_ignored_by_uuid(&self, uuid: &[u8; 16]) -> Result<usize, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let wtxn = self.state_env.begin_write()?;
        let mut to_update: Vec<([u8; 32], IgnoredEntry)> = Vec::new();
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);

        {
            let mut ignored_table = wtxn.open_table(self.ignored_db)?;
            for result in ignored_table.iter()? {
                let (key_guard, encrypted_guard) = result?;
                let content_hash = *key_guard.value();
                let Some(decrypted) =
                    self.decrypt_value(TableKind::Ignored, &content_hash, encrypted_guard.value())
                else {
                    return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
                };
                let mut entry = IgnoredEntry::from_bytes(&decrypted)?;
                if entry.group_uuid == *uuid && entry.ignored {
                    eprintln!(
                        "[DEBUG-UNIGNORE] Unignoring blake3={} (uuid={})",
                        hex::encode(content_hash),
                        Self::format_uuid(uuid),
                    );
                    entry.ignored = false;
                    entry.timestamp = now;
                    to_update.push((content_hash, entry));
                }
            }

            let mut enc_buf = Vec::with_capacity(128);
            for (ch, entry) in &to_update {
                let bytes = entry.to_bytes()?;
                Self::encrypt_into(ignored_cipher, TableKind::Ignored, ch, &bytes, &mut enc_buf)?;
                ignored_table.insert(ch, enc_buf.as_slice())?;
            }
        }

        wtxn.commit()?;
        Ok(to_update.len())
    }

    /// Unignore all entries matching a PDQ hash by flipping `ignored` from `true` to `false`
    /// within a single atomic transaction (preserving rows, group UUID, and `ignored_pdqmap_db`).
    /// Returns the number of entries flipped from `true` to `false`.
    ///
    /// # Errors
    /// Returns [`DbError::DecryptionFailed`] or [`DbError::Postcard`] if any stored entry
    /// fails decryption/deserialization, or [`DbError`] on transaction errors.
    pub fn remove_ignored_by_pdqhash(&self, pdqhash: &[u8; 32]) -> Result<usize, DbError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let wtxn = self.state_env.begin_write()?;
        let mut to_update: Vec<([u8; 32], IgnoredEntry)> = Vec::new();
        let ignored_cipher = self.ciphers.for_table(TableKind::Ignored);

        {
            let mut ignored_table = wtxn.open_table(self.ignored_db)?;
            for result in ignored_table.iter()? {
                let (key_guard, encrypted_guard) = result?;
                let content_hash = *key_guard.value();
                let Some(decrypted) =
                    self.decrypt_value(TableKind::Ignored, &content_hash, encrypted_guard.value())
                else {
                    return Err(DbError::DecryptionFailed { table: DB_FILE_NAME_IGNORED });
                };
                let mut entry = IgnoredEntry::from_bytes(&decrypted)?;
                if entry.pdqhash.as_ref() == Some(pdqhash) && entry.ignored {
                    entry.ignored = false;
                    entry.timestamp = now;
                    to_update.push((content_hash, entry));
                }
            }

            let mut enc_buf = Vec::with_capacity(128);
            for (ch, entry) in &to_update {
                let bytes = entry.to_bytes()?;
                Self::encrypt_into(ignored_cipher, TableKind::Ignored, ch, &bytes, &mut enc_buf)?;
                ignored_table.insert(ch, enc_buf.as_slice())?;
            }
        }

        wtxn.commit()?;
        Ok(to_update.len())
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
        let hash_cipher = ctx.ciphers.for_table(TableKind::Hash);

        let ct =
            AppContext::encrypt_value(hash_cipher, TableKind::Hash, &key_a, plaintext).unwrap();
        assert_ne!(&ct[24..], plaintext);

        // Correct key + table + AAD succeeds
        assert_eq!(
            ctx.decrypt_value(TableKind::Hash, &key_a, &ct).as_deref(),
            Some(plaintext.as_slice())
        );

        // Encrypting into reusable buffer matches decrypt_value
        let mut scratch = Vec::new();
        AppContext::encrypt_into(hash_cipher, TableKind::Hash, &key_a, plaintext, &mut scratch)
            .unwrap();
        assert_eq!(
            ctx.decrypt_value(TableKind::Hash, &key_a, &scratch).as_deref(),
            Some(plaintext.as_slice())
        );

        // Cross-table transplant fails (different subkey and table AAD)
        assert!(ctx.decrypt_value(TableKind::Ratings, &key_a, &ct).is_none());
        assert!(ctx.decrypt_value(TableKind::Features, &key_a, &ct).is_none());

        // Swapped DB key (AAD mismatch) fails
        assert!(ctx.decrypt_value(TableKind::Hash, &key_b, &ct).is_none());

        // Wrong master key fails
        assert!(other_ctx.decrypt_value(TableKind::Hash, &key_a, &ct).is_none());

        // Truncated or tampered ciphertext fails
        assert!(ctx.decrypt_value(TableKind::Hash, &key_a, &ct[..TOTAL_OVERHEAD - 1]).is_none());
        let mut tampered = ct.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(ctx.decrypt_value(TableKind::Hash, &key_a, &tampered).is_none());
    }

    #[test]
    fn v2_db_rejects_invalid_master_key_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let cache_path = dir.path().join("keycheck_v2.redb");
        let state_path = dir.path().join("phdupes_state.redb");
        {
            let _ctx =
                AppContext::open_for_test_with_paths(&cache_path, &state_path, None, [0x11u8; 32])
                    .unwrap();
        }
        // Cache DB rejects wrong master_key
        let err =
            AppContext::open_for_test_with_paths(&cache_path, &state_path, None, [0x22u8; 32])
                .unwrap_err();
        assert!(matches!(err, DbError::InvalidMasterKey), "expected InvalidMasterKey, got {err:?}");

        // Fresh cache DB + existing state DB also rejects wrong master_key
        let fresh_cache = dir.path().join("fresh_cache_v2.redb");
        let err2 =
            AppContext::open_for_test_with_paths(&fresh_cache, &state_path, None, [0x22u8; 32])
                .unwrap_err();
        assert!(
            matches!(err2, DbError::InvalidMasterKey),
            "expected InvalidMasterKey on state DB, got {err2:?}"
        );
    }

    #[test]
    fn cross_table_ciphertext_transplant_and_forged_rating_rejected() {
        let (_dir, ctx) = temp_ctx([0x19u8; 32]);
        let ch = [0x42u8; 32];
        let pdq = [0x55u8; 32];

        // Write a real PDQ hash (plaintext starts with PDQ_ALGO_VERSION == 2)
        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx).unwrap();
        tx.send((None, Some((ch, HashValue::PdqHash(pdq))), None, None, None)).unwrap();
        drop(tx);
        handle.join().unwrap();

        // Copy raw ciphertext from cache pdqhash table into state ratings_db under the same content_hash
        let raw_ct = {
            let rtxn = ctx.env.begin_read().unwrap();
            let ht = rtxn.open_table(ctx.hash_db).unwrap();
            ht.get(&ch).unwrap().unwrap().value().to_vec()
        };
        {
            let wtxn = ctx.state_env.begin_write().unwrap();
            let mut rt = wtxn.open_table(ctx.ratings_db).unwrap();
            rt.insert(&ch, raw_ct.as_slice()).unwrap();
            drop(rt);
            wtxn.commit().unwrap();
        }

        // Transplanted ciphertext must NOT decrypt as a 2-star rating
        assert!(ctx.get_all_ratings().unwrap().is_empty());

        // Even a validly encrypted multi-byte payload in ratings_db must be rejected
        let mut multi = Vec::new();
        AppContext::encrypt_into(
            ctx.ciphers.for_table(TableKind::Ratings),
            TableKind::Ratings,
            &ch,
            &[2u8, 0u8],
            &mut multi,
        )
        .unwrap();
        {
            let wtxn = ctx.state_env.begin_write().unwrap();
            let mut rt = wtxn.open_table(ctx.ratings_db).unwrap();
            rt.insert(&ch, multi.as_slice()).unwrap();
            drop(rt);
            wtxn.commit().unwrap();
        }
        assert!(ctx.get_all_ratings().unwrap().is_empty());
    }

    #[test]
    fn v1_to_v2_migration_preserves_user_state_and_leaves_v1_intact() {
        let dir = tempfile::tempdir().unwrap();
        let v1_path = dir.path().join("phdupes_redb");
        let v2_cache_path = dir.path().join("phdupes_redb_v2");
        let v2_state_path = dir.path().join("phdupes_state.redb");
        let master_key = [0x77u8; 32];

        let ch = [0x10u8; 32];
        let pdq = [0x20u8; 32];
        let uuid = [0x30u8; 16];
        let entry =
            IgnoredEntry { pdqhash: Some(pdq), group_uuid: uuid, timestamp: 1234, ignored: true };

        // Construct a v1 database encrypted with a single key and raw pdqhash key
        {
            let legacy_key = blake3::derive_key("phdupes:encryption_key", &master_key);
            let legacy_cipher = XChaCha20Poly1305::new((&legacy_key).into());
            let encrypt_v1 = |aad: &[u8], data: &[u8]| -> Vec<u8> {
                let mut nonce = [0u8; 24];
                getrandom::fill(&mut nonce).unwrap();
                let ct = legacy_cipher
                    .encrypt(&XNonce::from(nonce), Payload { msg: data, aad })
                    .unwrap();
                let mut out = Vec::with_capacity(24 + ct.len());
                out.extend_from_slice(&nonce);
                out.extend_from_slice(&ct);
                out
            };

            let v1_db = Database::create(&v1_path).unwrap();
            let wtxn = v1_db.begin_write().unwrap();
            {
                let mut it = wtxn.open_table(TABLE_IGNORED).unwrap();
                it.insert(&ch, encrypt_v1(&ch, &entry.to_bytes().unwrap()).as_slice()).unwrap();
            }
            {
                let mut pt = wtxn.open_table(TABLE_IGNORED_PDQMAP).unwrap();
                pt.insert(&pdq, encrypt_v1(&pdq, &uuid).as_slice()).unwrap();
            }
            {
                let mut rt = wtxn.open_table(TABLE_RATINGS).unwrap();
                rt.insert(&ch, encrypt_v1(&ch, &[4u8]).as_slice()).unwrap();
            }
            wtxn.commit().unwrap();
        }
        let v1_bytes_before = fs::read(&v1_path).unwrap();

        // Open split v2 databases with v1 migration into phdupes_state.redb
        {
            let ctx = AppContext::open_for_test_with_paths(
                &v2_cache_path,
                &v2_state_path,
                Some(&v1_path),
                master_key,
            )
            .unwrap();
            assert!(ctx.is_ignored(&ch));
            assert_eq!(ctx.get_group_uuid(&ch), Some(uuid));
            assert_eq!(ctx.get_all_ratings().unwrap().get(&ch), Some(&4));

            // Raw pdqhash must NOT be stored as plaintext key in v2 state ignored_pdqmap_db
            let rtxn = ctx.state_env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert!(pdqmap.get(&pdq).unwrap().is_none());
            let keyed = key_pdqhash(&ctx.pdq_key, &pdq);
            assert!(pdqmap.get(&keyed).unwrap().is_some());
        }

        // Deleting the cache DB must preserve all user state in phdupes_state.redb
        fs::remove_file(&v2_cache_path).unwrap();
        let reopened =
            AppContext::open_for_test_with_paths(&v2_cache_path, &v2_state_path, None, master_key)
                .unwrap();
        assert!(reopened.is_ignored(&ch));
        assert_eq!(reopened.get_group_uuid(&ch), Some(uuid));
        assert_eq!(reopened.get_all_ratings().unwrap().get(&ch), Some(&4));

        // v1 file must remain untouched on disk
        assert_eq!(fs::read(&v1_path).unwrap(), v1_bytes_before);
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
        let ch_unknown = [4u8; 32];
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

        // Raw pdqhash must not appear as plaintext key; keyed hash must exist
        {
            let rtxn = ctx.state_env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert!(pdqmap.get(&pdq_shared).unwrap().is_none());
            assert!(pdqmap.get(&key_pdqhash(&ctx.pdq_key, &pdq_shared)).unwrap().is_some());
        }

        let uuid1 = ctx.get_group_uuid(&ch1).unwrap();
        assert_eq!(ctx.get_group_uuid(&ch2), Some(uuid1));
        let uuid2 = ctx.get_group_uuid(&ch3).unwrap();
        assert_ne!(uuid1, uuid2);

        // Unignoring an unregistered or non-ignored file is a safe no-op
        assert!(!ctx.remove_ignored(&ch_unknown).unwrap());
        assert!(!ctx.remove_ignored(&ch1).unwrap());
        assert_eq!(ctx.get_group_uuid(&ch1), Some(uuid1));

        // 2. Ignore ch1, ch2, and ch3
        let flipped = ctx.set_files_ignored(&[ch1, ch2, ch3]).unwrap();
        assert_eq!(flipped, 3);
        assert!(ctx.is_ignored(&ch1));
        assert!(ctx.is_ignored(&ch2));
        assert!(ctx.is_ignored(&ch3));
        assert_eq!(ctx.get_all_ignored().unwrap().len(), 3);

        // 3. Re-registering must NOT overwrite ignored=true entries
        let re_reg = ctx
            .register_duplicate_groups(&[vec![(ch1, Some(pdq_shared)), (ch2, Some(pdq_shared))]])
            .unwrap();
        assert_eq!(re_reg, 0);
        assert!(ctx.is_ignored(&ch1));
        assert_eq!(ctx.get_group_uuid(&ch1), Some(uuid1));

        // 4. Prune must NEVER delete ignored_db or ignored_pdqmap_db entries
        let _stats = ctx.prune(0).unwrap();
        assert!(ctx.is_ignored(&ch1));
        assert!(ctx.is_ignored(&ch2));
        assert!(ctx.is_ignored(&ch3));

        // 5. Unignoring ch1 flips ignored=false while preserving group UUID & pdqmap
        assert!(ctx.remove_ignored(&ch1).unwrap());
        assert!(!ctx.remove_ignored(&ch1).unwrap());
        assert!(!ctx.is_ignored(&ch1));
        assert_eq!(ctx.get_group_uuid(&ch1), Some(uuid1));
        assert!(ctx.is_ignored(&ch2));

        // 6. Unignoring by PDQ hash flips remaining ignored entry (ch2) to false
        assert_eq!(ctx.remove_ignored_by_pdqhash(&pdq_shared).unwrap(), 1);
        assert_eq!(ctx.remove_ignored_by_pdqhash(&pdq_shared).unwrap(), 0);
        assert!(!ctx.is_ignored(&ch2));
        assert_eq!(ctx.get_group_uuid(&ch2), Some(uuid1));

        // 7. Unignoring by UUID flips ch3 to false while preserving group UUID & pdqmap
        assert_eq!(ctx.remove_ignored_by_uuid(&uuid2).unwrap(), 1);
        assert_eq!(ctx.remove_ignored_by_uuid(&uuid2).unwrap(), 0);
        assert!(!ctx.is_ignored(&ch3));
        assert_eq!(ctx.get_group_uuid(&ch3), Some(uuid2));
        {
            let rtxn = ctx.state_env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            assert_eq!(pdqmap.len().unwrap(), 2);
        }

        // 8. set_files_ignored upserts a missing content_hash
        assert_eq!(ctx.set_files_ignored(&[ch_unknown]).unwrap(), 1);
        assert!(ctx.is_ignored(&ch_unknown));
    }

    #[test]
    fn register_and_import_do_not_overwrite_corrupt_or_desync_pdqmap() {
        let (_dir, ctx) = temp_ctx([0x44u8; 32]);
        let ch_corrupt = [0x41u8; 32];
        let ch_ignored = [0x42u8; 32];
        let ch_other = [0x43u8; 32];
        let pdq_ignored = [0x51u8; 32];
        let pdq_other = [0x52u8; 32];

        // Inject a corrupted/undecryptable ciphertext directly into ignored_db
        {
            let wtxn = ctx.state_env.begin_write().unwrap();
            let mut it = wtxn.open_table(ctx.ignored_db).unwrap();
            it.insert(&ch_corrupt, &[0xDEu8; 64][..]).unwrap();
            drop(it);
            wtxn.commit().unwrap();
        }

        // Registering a group containing ch_corrupt must NOT overwrite ch_corrupt
        let reg = ctx.register_duplicate_groups(&[vec![(ch_corrupt, Some(pdq_ignored))]]).unwrap();
        assert_eq!(reg, 0);

        // Unignoring or setting ignored on ch_corrupt must return Err(DecryptionFailed) and NOT delete it
        assert!(matches!(ctx.remove_ignored(&ch_corrupt), Err(DbError::DecryptionFailed { .. })));
        assert!(matches!(
            ctx.set_files_ignored(&[ch_corrupt]),
            Err(DbError::DecryptionFailed { .. })
        ));

        // Setup: ch_ignored (U1, pdq_ignored) is ignored; ch_other (U2, pdq_other) exists
        ctx.register_duplicate_groups(&[vec![(ch_ignored, Some(pdq_ignored))]]).unwrap();
        ctx.set_files_ignored(&[ch_ignored]).unwrap();
        let u1 = ctx.get_group_uuid(&ch_ignored).unwrap();

        ctx.register_duplicate_groups(&[vec![(ch_other, Some(pdq_other))]]).unwrap();
        let u2 = ctx.get_group_uuid(&ch_other).unwrap();
        assert_ne!(u1, u2);

        // Group ch_other with ch_ignored (find_uuid_in_tables picks u2 first):
        // ch_ignored keeps u1, and pdq_ignored must NOT be overwritten to u2.
        ctx.register_duplicate_groups(&[vec![
            (ch_other, Some(pdq_other)),
            (ch_ignored, Some(pdq_ignored)),
        ]])
        .unwrap();

        let keyed_ignored = key_pdqhash(&ctx.pdq_key, &pdq_ignored);
        {
            let rtxn = ctx.state_env.begin_read().unwrap();
            let pdqmap = rtxn.open_table(ctx.ignored_pdqmap_db).unwrap();
            let raw = pdqmap.get(&keyed_ignored).unwrap().unwrap();
            let dec =
                ctx.decrypt_value(TableKind::IgnoredPdqMap, &keyed_ignored, raw.value()).unwrap();
            assert_eq!(dec.as_slice(), &u1);
        }

        // import_ignored_entries must NOT overwrite existing ignored=true or corrupt entries
        let overwrite_attempt = IgnoredEntry {
            pdqhash: Some(pdq_ignored),
            group_uuid: u2,
            timestamp: 999,
            ignored: false,
        };
        let (written, pdq_written) = ctx
            .import_ignored_entries(&[
                (ch_ignored, overwrite_attempt.clone()),
                (ch_corrupt, overwrite_attempt),
            ])
            .unwrap();
        assert_eq!(written, 0);
        assert_eq!(pdq_written, 0);
        assert!(ctx.is_ignored(&ch_ignored));
        assert_eq!(ctx.get_group_uuid(&ch_ignored), Some(u1));
    }

    #[test]
    fn feature_db_write_batch_merges_without_overwriting_exif_or_pdq_quality() {
        use crate::exif_types::{ExifValue, TAG_DERIVED_PDQ_QUALITY, TAG_MAKE};

        let (_dir, ctx) = temp_ctx([0x58u8; 32]);
        let ch = [0x61u8; 32];

        // 1. Write EXIF tags in first batch
        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx).unwrap();
        let mut exif_only = ImageFeatures::new(4000, 3000);
        exif_only.insert_tag(TAG_MAKE, ExifValue::String("Nikon".to_string()));
        tx.send((None, None, Some((ch, exif_only)), None, None)).unwrap();
        drop(tx);
        handle.join().unwrap();

        // 2. Write only PdqQuality in a second batch (must preserve TAG_MAKE and 4000x3000)
        let (tx2, rx2) = unbounded::<DbUpdate>();
        let handle2 = ctx.start_db_writer(rx2).unwrap();
        let mut pdq_only = ImageFeatures::new(0, 0);
        pdq_only.insert_tag(TAG_DERIVED_PDQ_QUALITY, ExifValue::Short(92));
        tx2.send((None, None, Some((ch, pdq_only)), None, None)).unwrap();
        drop(tx2);
        handle2.join().unwrap();

        let merged = ctx.get_features(&ch).unwrap().unwrap();
        assert_eq!(merged.resolution(), Some((4000, 3000)));
        assert_eq!(merged.get_tag(TAG_MAKE), Some(&ExifValue::String("Nikon".to_string())));
        assert_eq!(merged.pdq_quality(), Some(92));
    }

    #[test]
    fn prune_aborts_on_undecryptable_meta_and_preserves_user_state() {
        let (_dir, mut ctx) = temp_ctx([0x5Cu8; 32]);
        let mk_active = [0xA1u8; 32];
        let ch_active = [0xB1u8; 32];
        let ch_orphan = [0xB2u8; 32];

        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx).unwrap();
        tx.send((
            Some((mk_active, ch_active)),
            Some((ch_active, HashValue::PdqHash([0xC1u8; 32]))),
            None,
            None,
            None,
        ))
        .unwrap();
        // Write an orphaned hash entry with no matching meta_db entry
        tx.send((None, Some((ch_orphan, HashValue::PdqHash([0xC2u8; 32]))), None, None, None))
            .unwrap();
        drop(tx);
        handle.join().unwrap();

        ctx.set_rating(&ch_active, 5).unwrap();
        ctx.set_rating(&ch_orphan, 4).unwrap();
        ctx.set_files_ignored(&[ch_orphan]).unwrap();

        // Corrupt one meta_db entry -> prune() must abort without deleting anything
        let mk_corrupt = [0xA9u8; 32];
        {
            let wtxn = ctx.env.begin_write().unwrap();
            let mut mt = wtxn.open_table(ctx.meta_db).unwrap();
            mt.insert(&mk_corrupt, &[0xFFu8; 64][..]).unwrap();
            drop(mt);
            wtxn.commit().unwrap();
        }
        assert!(matches!(ctx.prune(3600), Err(DbError::DecryptionFailed { .. })));
        assert!(ctx.get_pdqhash(&ch_orphan).unwrap().is_some());

        // Remove the corrupt meta_db entry -> prune() sweeps orphaned cache hash
        // while leaving permanent user state (ratings_db and ignored_db) intact
        {
            let wtxn = ctx.env.begin_write().unwrap();
            let mut mt = wtxn.open_table(ctx.meta_db).unwrap();
            mt.remove(&mk_corrupt).unwrap();
            drop(mt);
            wtxn.commit().unwrap();
        }
        let stats = ctx.prune(3600).unwrap();
        assert_eq!(stats.meta_removed, 0);
        assert_eq!(stats.hash_removed, 1);
        assert!(ctx.get_pdqhash(&ch_active).unwrap().is_some());
        assert!(ctx.get_pdqhash(&ch_orphan).unwrap().is_none());

        let remaining = ctx.get_all_ratings().unwrap();
        assert_eq!(remaining.get(&ch_active), Some(&5));
        assert_eq!(remaining.get(&ch_orphan), Some(&4));
        assert!(ctx.is_ignored(&ch_orphan));
    }

    #[test]
    fn background_writer_batches_and_flushes_on_disconnect() {
        let (_dir, ctx) = temp_ctx([0x55u8; 32]);
        let (tx, rx) = unbounded::<DbUpdate>();
        let handle = ctx.start_db_writer(rx).unwrap();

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
        let handle = ctx.start_db_writer(rx).unwrap();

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

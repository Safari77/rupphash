use std::{
    borrow::Cow,
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    time::SystemTime,
};

use cap_std::fs::{
    Dir as CapDir, FileType as CapFileType, Metadata as CapMetadata, OpenOptions as CapOpenOptions,
};
#[cfg(windows)] use file_id::FileId;
#[cfg(any(windows, test))]
use siphasher::sip128::{Hasher128, SipHasher13};

// Standard filename limit for most filesystems
pub(crate) const MAX_FILENAME_BYTES: usize = 255;

/// Fixed domain-separated SipHash-1-3 keys for mixing Windows 128-bit `HighRes`
/// `(volume_serial_number, file_id)` pairs into a stable `u128` file key.
#[cfg(any(windows, test))]
const FILE_KEY_SIP_K0: u64 = 0x7068_6475_7065_735F; // "phdupes_"
#[cfg(any(windows, test))]
const FILE_KEY_SIP_K1: u64 = 0x6669_6C65_5F6B_6579; // "file_key"

/// Holds a capability-confined handle to the destination directory plus cached metadata.
///
/// The [`CapDir`] handle stays open for the entire confirm+move sequence across both
/// Unix and Windows, so all destination file operations resolve against the same
/// directory inode/handle the user confirmed in the dialog. This closes the TOCTOU
/// window where the path could be swapped between dialog display and the move itself.
#[derive(Debug)]
pub struct DestinationDir {
    pub path: PathBuf,
    pub mtime: Option<SystemTime>,
    pub fs_type: String,
    pub dir: CapDir,
}

impl DestinationDir {
    /// Open the destination directory and capture its metadata.
    ///
    /// # Errors
    /// Returns [`std::io::Error`] if `path` cannot be opened or is not a directory.
    pub fn open(path: &Path) -> std::io::Result<Self> {
        let dir = CapDir::open_ambient_dir(path, cap_std::ambient_authority())?;
        let meta: Option<CapMetadata> = dir.dir_metadata().ok();
        let mtime =
            meta.as_ref().and_then(|m| m.modified().ok()).map(cap_std::time::SystemTime::into_std);
        let fs_type = detect_fs_type(&dir);
        Ok(Self { path: path.to_path_buf(), mtime, fs_type, dir })
    }

    /// Convert the cached mtime to a [`jiff::Timestamp`] for UI display.
    /// Returns `None` if the mtime is missing or out of jiff's range.
    #[must_use]
    pub fn mtime_timestamp(&self) -> Option<jiff::Timestamp> {
        let mtime = self.mtime?;
        jiff::Timestamp::try_from(mtime).ok()
    }
}

/// Outcome of moving one source file into a [`DestinationDir`].
#[derive(Debug)]
pub struct MoveResult {
    pub source: PathBuf,
    /// Final destination path (may differ from `dest.path/src.file_name()`
    /// if the filename had to be truncated).
    pub destination: PathBuf,
    pub outcome: std::io::Result<()>,
}

/// Move every file in `sources` into `dest`. The destination directory's
/// open [`CapDir`] handle is reused for every file (TOCTOU-safe). Per-file
/// results are returned in input order; one failure does not abort the rest.
#[must_use]
pub fn move_files_into(dest: &DestinationDir, sources: &[PathBuf]) -> Vec<MoveResult> {
    sources.iter().map(|src| move_one(dest, src)).collect()
}

fn move_one(dest: &DestinationDir, src: &Path) -> MoveResult {
    // Extract the destination filename from the source.
    let Some(dst_name_os) = src.file_name() else {
        return MoveResult {
            source: src.to_path_buf(),
            destination: dest.path.clone(),
            outcome: Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "source path has no filename component",
            )),
        };
    };

    // Names stay as OsStr end to end so non-UTF-8 filenames are preserved without loss.
    let (final_name, outcome) = try_move_with_retry(dest, src, dst_name_os);
    MoveResult { source: src.to_path_buf(), destination: dest.path.join(&final_name), outcome }
}

/// Open the parent directory of `src` as a confined [`CapDir`] and return `(parent_dir, file_name)`.
fn open_source_parent(src: &Path) -> std::io::Result<(CapDir, OsString)> {
    let file_name = src.file_name().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "source path has no filename")
    })?;
    let parent = match src.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let dir = CapDir::open_ambient_dir(parent, cap_std::ambient_authority())?;
    Ok((dir, file_name.to_os_string()))
}

/// Run the move; on ENAMETOOLONG, truncate the filename and retry once.
fn try_move_with_retry(
    dest: &DestinationDir,
    src: &Path,
    dst_name: &OsStr,
) -> (OsString, std::io::Result<()>) {
    let outcome = try_move(dest, src, dst_name);

    if let Err(ref e) = outcome
        && is_name_too_long(e)
        && let Some(name_str) = dst_name.to_str()
    {
        let truncated = truncate_filename_to_limit(name_str);
        if truncated != name_str {
            eprintln!("Filename too long, retrying with: {truncated}");
            let retry = try_move(dest, src, OsStr::new(&truncated));
            return (OsString::from(truncated), retry);
        }
    }
    (dst_name.to_os_string(), outcome)
}

/// Single move attempt: atomic no-replace rename/link within the same fs,
/// copy+fsync+delete across fs boundaries. Always uses NOREPLACE / `linkat` /
/// `create_new` (`O_EXCL`) so an existing destination is never overwritten.
fn try_move(dest: &DestinationDir, src: &Path, dst_name: &OsStr) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        // 1. Try atomic renameat2 with RENAME_NOREPLACE on the kept-open dirfd.
        match try_renameat_noreplace(dest, src, dst_name) {
            Ok(()) => return Ok(()),
            Err(e) => {
                // AlreadyExists and InvalidFilename (ENAMETOOLONG) are user-meaningful;
                // only CrossesDevices, Unsupported, or InvalidInput (FAT/Android rejecting
                // RENAME_NOREPLACE) fall through to copy+unlink. Source and permission
                // errors (ENOENT, EACCES, EPERM, EROFS) are returned immediately.
                let raw = e.raw_os_error();
                let should_fallback = matches!(
                    raw,
                    Some(libc::EXDEV | libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)
                );
                if !should_fallback {
                    return Err(e);
                }
                eprintln!(
                    "[DEBUG] renameat2 failed: {e} (errno: {raw:?}). Trying copy fallback..."
                );
            },
        }

        // 2. Fallback: copy via open_with(create_new) on the kept-open CapDir, then unlink src.
        copy_move_into(dest, src, dst_name)
    }

    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    {
        use std::os::fd::AsFd;

        use rustix::fs::{AtFlags, linkat};

        // 1. Try atomic no-replace same-FS move via linkat + unlinkat on confined dirfds.
        //    Preserves inode, hard links, xattrs, and requires zero extra disk space.
        let (src_dir, src_name) = open_source_parent(src)?;
        match linkat(
            src_dir.as_fd(),
            src_name.as_os_str(),
            dest.dir.as_fd(),
            dst_name,
            AtFlags::empty(),
        ) {
            Ok(()) => {
                src_dir.remove_file(&src_name)?;
                return Ok(());
            },
            Err(err) => {
                let io_err: std::io::Error = err.into();
                let raw = io_err.raw_os_error();
                let should_fallback = matches!(
                    raw,
                    Some(
                        libc::EXDEV | libc::EOPNOTSUPP | libc::EINVAL | libc::EMLINK | libc::ENOSYS
                    )
                );
                if !should_fallback {
                    return Err(io_err);
                }
                eprintln!(
                    "[DEBUG] linkat failed: {io_err} (errno: {raw:?}). Trying copy fallback..."
                );
            },
        }

        // 2. Fallback: cross-FS / hardlink-unsupported copy+fsync+unlink.
        copy_move_into(dest, src, dst_name)
    }

    #[cfg(not(unix))]
    {
        // Windows: keep both source parent and destination pinned via CapDir handles.
        let (src_dir, src_name) = open_source_parent(src)?;
        let src_meta = src_dir.symlink_metadata(&src_name)?;
        if !is_regular_non_symlink(src_meta.file_type()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "source is not a regular file",
            ));
        }

        // hard_link gives atomic no-overwrite semantics on the same volume.
        if let Err(e) = src_dir.hard_link(&src_name, &dest.dir, dst_name) {
            if e.kind() == std::io::ErrorKind::AlreadyExists || is_name_too_long(&e) {
                return Err(e);
            }
            // Cross-volume or unsupported -> copy with create_new + delete.
            eprintln!("[DEBUG] hard_link failed: {e}. Trying copy fallback...");
            let reader = src_dir.open(&src_name)?.into_std();
            let mut opts = CapOpenOptions::new();
            opts.write(true).create_new(true);
            let writer = dest.dir.open_with(dst_name, &opts)?.into_std();
            let dst_display = dest.path.join(dst_name);
            if let Err(copy_err) = copy_windows_contents(&dst_display, reader, writer) {
                let _ = dest.dir.remove_file(dst_name);
                return Err(copy_err);
            }
        }
        src_dir.remove_file(&src_name)?;
        Ok(())
    }
}

#[cfg(not(unix))]
fn is_regular_non_symlink(ft: CapFileType) -> bool {
    ft.is_file() && !ft.is_symlink()
}

/// Restore access and modification timestamps via the open file handle
/// (avoids path-based TOCTOU). Best effort: logs a warning on failure.
fn restore_timestamps(writer: &std::fs::File, metadata: &std::fs::Metadata, dst_path: &Path) {
    let mut times = std::fs::FileTimes::new();
    let mut has_any = false;
    if let Ok(atime) = metadata.accessed() {
        times = times.set_accessed(atime);
        has_any = true;
    }
    if let Ok(mtime) = metadata.modified() {
        times = times.set_modified(mtime);
        has_any = true;
    }
    if has_any && let Err(e) = writer.set_times(times) {
        eprintln!("[WARN] Failed to restore timestamps on {dst_path:?}: {e}");
    }
}

#[cfg(not(unix))]
fn copy_windows_contents(
    dst_path: &Path,
    mut reader: std::fs::File,
    mut writer: std::fs::File,
) -> std::io::Result<()> {
    let metadata = reader.metadata()?;
    std::io::copy(&mut reader, &mut writer)?;
    restore_timestamps(&writer, &metadata, dst_path);
    writer.sync_all()?;
    Ok(())
}

/// Rename `src` to `dst` without overwriting an existing destination.
///
/// Uses Linux `renameat2(..., RENAME_NOREPLACE)` where supported, falling back
/// to a non-following `symlink_metadata` check plus `std::fs::rename` on
/// filesystems/platforms without `RENAME_NOREPLACE` (so dangling symlinks at
/// `dst` are detected and never overwritten).
///
/// # Errors
/// Returns [`std::io::Error`] with [`std::io::ErrorKind::AlreadyExists`] if `dst`
/// already exists (including as a dangling symlink), or the underlying filesystem error.
pub fn rename_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};

        match renameat_with(CWD, src, CWD, dst, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(err) => {
                let io_err: std::io::Error = err.into();
                let unsupported = matches!(
                    io_err.raw_os_error(),
                    Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)
                );
                if !unsupported {
                    return Err(io_err);
                }
            },
        }
    }

    rename_noreplace_fallback(src, dst)
}

fn rename_noreplace_fallback(src: &Path, dst: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dst) {
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("destination already exists: {}", dst.display()),
            ));
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
        Err(e) => return Err(e),
    }
    std::fs::rename(src, dst)
}

/// Atomic-no-replace rename using rustix's `renameat_with` (Linux/Android).
#[cfg(any(target_os = "linux", target_os = "android"))]
fn try_renameat_noreplace(
    dest: &DestinationDir,
    src: &Path,
    dst_name: &OsStr,
) -> std::io::Result<()> {
    use std::os::fd::AsFd;

    use rustix::fs::{RenameFlags, renameat_with};

    // Pin both source parent and destination directories via CapDir handles.
    let (src_dir, src_name) = open_source_parent(src)?;
    renameat_with(
        src_dir.as_fd(),
        src_name.as_os_str(),
        dest.dir.as_fd(),
        dst_name,
        RenameFlags::NOREPLACE,
    )?;
    Ok(())
}

/// Copy + fsync + delete via confined [`CapDir`] handles. Uses `O_NOFOLLOW | O_NONBLOCK`
/// when opening the source (rejecting symlinks and never blocking on FIFOs), `O_EXCL`
/// (`create_new`) so an existing destination is never overwritten, `fsync`s both the new
/// file and `dest.dir` before unlinking, and verifies `(dev, ino)` identity before
/// unlinking the source.
#[cfg(unix)]
fn copy_move_into(dest: &DestinationDir, src: &Path, dst_name: &OsStr) -> std::io::Result<()> {
    use std::os::{fd::AsFd, unix::fs::MetadataExt as _};

    use cap_std::fs::{MetadataExt as _, OpenOptionsExt as _};
    use rustix::fs::{Mode, OFlags, openat};

    let (src_dir, src_name) = open_source_parent(src)?;

    // Open source relative to pinned parent dir with O_NOFOLLOW | O_NONBLOCK so
    // symlinks fail with ELOOP and writerless FIFOs never block in open(2).
    let src_fd = openat(
        src_dir.as_fd(),
        src_name.as_os_str(),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    let reader = std::fs::File::from(src_fd);
    let src_meta = reader.metadata()?;
    if !src_meta.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "source is not a regular file",
        ));
    }
    let src_dev = src_meta.dev();
    let src_ino = src_meta.ino();

    // Create destination via CapDir with O_EXCL (create_new) and restrictive
    // mode 0o600; real permissions (masked to 0o0777) are restored after copy.
    // Everything that can fail after this point must unlink the destination so
    // a partial write (ENOSPC, EIO) never blocks retries with EEXIST.
    let mut dst_opts = CapOpenOptions::new();
    dst_opts.write(true).create_new(true).mode(0o600);
    let writer = dest.dir.open_with(dst_name, &dst_opts)?.into_std();

    if let Err(e) = copy_contents_and_metadata(dest, dst_name, &src_meta, reader, writer) {
        if let Err(unlink_err) = dest.dir.remove_file(dst_name) {
            eprintln!(
                "[WARN] Failed to remove partial file {:?}: {unlink_err}",
                dest.path.join(dst_name),
            );
        }
        return Err(e);
    }

    // Re-check source (dev, ino) via non-following lstat on the pinned parent dir
    // before unlinking so a concurrent replacement at `src` is never deleted.
    // The durable copy in `dest` is preserved on mismatch or unlink error.
    let cur_meta = src_dir.symlink_metadata(&src_name)?;
    let cur_ft: CapFileType = cur_meta.file_type();
    if !cur_ft.is_file()
        || cur_ft.is_symlink()
        || cur_meta.dev() != src_dev
        || cur_meta.ino() != src_ino
    {
        return Err(std::io::Error::other(
            "source file changed during copy; kept durable destination copy and left source intact",
        ));
    }

    src_dir.remove_file(&src_name)?;
    Ok(())
}

/// Everything between "destination created" and "source removed". Split out so
/// `copy_move_into` can unlink the destination on any failure in here.
#[cfg(unix)]
fn copy_contents_and_metadata(
    dest: &DestinationDir,
    dst_name: &OsStr,
    metadata: &std::fs::Metadata,
    mut reader: std::fs::File,
    mut writer: std::fs::File,
) -> std::io::Result<()> {
    use std::os::fd::AsFd;

    use xattr::FileExt;

    // Copy data.
    std::io::copy(&mut reader, &mut writer)?;

    // Restore extended attributes (ACLs, SELinux labels, user xattrs) on the
    // freshly created fd via xattr::FileExt before tightening permissions or
    // setting final timestamps, since writing security/ACL xattrs can alter
    // file mode bits or update ctime/mtime on some filesystems.
    //
    // Read through the open source handle to avoid path-based TOCTOU.
    if let Ok(names) = reader.list_xattr() {
        for name in names {
            if let Ok(Some(value)) = reader.get_xattr(&name) {
                let _ = writer.set_xattr(&name, &value);
            }
        }
    }

    // Restore permissions on the file handle (best effort), masking out
    // setuid/setgid/sticky bits (0o7777 -> 0o0777) for safety.
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode() & 0o0777;
        let perms = std::fs::Permissions::from_mode(mode);
        if let Err(e) = writer.set_permissions(perms) {
            eprintln!(
                "[WARN] Failed to restore permissions on {:?}: {e}",
                dest.path.join(dst_name),
            );
        }
    }

    // Restore timestamps via the file handle (avoids path-based TOCTOU).
    restore_timestamps(&writer, metadata, &dest.path.join(dst_name));

    // Fsync file data/inode and the destination directory entry before unlinking
    // the source so the moved file is crash-durable.
    writer.sync_all()?;
    if let Err(e) = rustix::fs::fsync(dest.dir.as_fd()) {
        // Ignore EINVAL/EROFS/EBADF only on virtual filesystems that disallow dir fsync;
        // propagate genuine I/O errors (EIO, ENOSPC, EDQUOT).
        let io_err: std::io::Error = e.into();
        if !matches!(io_err.raw_os_error(), Some(libc::EINVAL | libc::EROFS)) {
            return Err(io_err);
        }
    }

    Ok(())
}

/// Look up the filesystem type via `fstatfs` on Linux/Android. Other platforms
/// don't expose a portable `f_type` magic, so we report `"unknown"`.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn detect_fs_type(dir: &CapDir) -> String {
    use std::os::fd::AsFd;

    match rustix::fs::fstatfs(dir.as_fd()) {
        Ok(statfs) => {
            #[allow(clippy::cast_sign_loss)]
            let magic = statfs.f_type as u64;
            fs_magic_to_name(magic)
                .map_or_else(|| format!("unknown (0x{magic:x})"), ToOwned::to_owned)
        },
        Err(_) => "unknown".to_string(),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn detect_fs_type(_dir: &CapDir) -> String {
    "unknown".to_string()
}

/// Map a Linux `fstatfs` `f_type` magic number to a human-readable name.
/// Values from `<linux/magic.h>`.
#[cfg(any(target_os = "linux", target_os = "android"))]
const fn fs_magic_to_name(magic: u64) -> Option<&'static str> {
    Some(match magic {
        0xEF53 => "ext2/3/4",
        0x9123_683E => "btrfs",
        0x5846_5342 => "xfs",
        0xF2F5_2010 => "f2fs",
        0x0102_1994 => "tmpfs",
        0x4D44 => "vfat/msdos",
        0x5346_544E => "ntfs",
        0x7366_746E => "ntfs3",
        0x6969 => "nfs",
        0xFF53_4D42 => "cifs/smb",
        0xFE53_4D42 => "smb2",
        0x517B => "smb",
        0x6573_5546 => "fuse",
        0x7371_7368 => "squashfs",
        0x794C_7630 => "overlayfs",
        0xCA45_1A4E => "bcachefs",
        0x2FC1_2FC1 => "zfs",
        0x5346_414F => "afs",
        0xE0F5_E1E2 => "erofs",
        0x0102_1997 => "9p",
        0x3434 => "nilfs",
        0x5265_4973 => "reiserfs",
        0x8584_58F6 => "ramfs",
        0xF15F => "ecryptfs",
        0x9660 => "isofs",
        0x72B6 => "jffs2",
        0x28CD_3D45 => "cramfs",
        0x9FA0 => "proc",
        0x6265_6572 => "sysfs",
        0x1373 => "devtmpfs",
        0x1CD1 => "devpts",
        0x6367_7270 => "cgroup2",
        0x0027_E0EB => "cgroup",
        0x7363_6673 => "securityfs",
        0x6462_6720 => "debugfs",
        0x7472_6163 => "tracefs",
        0x4244 => "hfs",
        0x6E73_6673 => "nsfs",
        0xCAFE_4A11 => "bpf",
        _ => return None,
    })
}

/// Helper to detect if an error is "Filename too long".
fn is_name_too_long(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::InvalidFilename
        || err.raw_os_error() == Some(libc::ENAMETOOLONG)
}

/// Truncate a filename to fit within `MAX_FILENAME_BYTES`, preserving extension if possible.
fn truncate_filename_to_limit(filename: &str) -> String {
    if filename.len() <= MAX_FILENAME_BYTES {
        return filename.to_string();
    }

    let (base, ext) = if let Some(dot_pos) = filename.rfind('.')
        && dot_pos > 0
        && filename.len().saturating_sub(dot_pos) <= 20
        && let Some(parts) = filename.split_at_checked(dot_pos)
    {
        parts
    } else {
        (filename, "")
    };

    let ext_bytes = ext.len();
    let max_base_bytes = MAX_FILENAME_BYTES.saturating_sub(ext_bytes);

    if max_base_bytes == 0 {
        return truncate_str_to_byte_limit(filename, MAX_FILENAME_BYTES).to_string();
    }

    let truncated_base = truncate_str_to_byte_limit(base, max_base_bytes);
    format!("{truncated_base}{ext}")
}

/// Truncate a string to fit within a maximum byte limit, respecting UTF-8 boundaries.
const fn truncate_str_to_byte_limit(s: &str, max_bytes: usize) -> &str {
    s.split_at(s.floor_char_boundary(max_bytes)).0
}

/// Mix a Windows 64-bit volume serial number and 128-bit `HighRes` file ID into
/// a stable 128-bit key using SipHash-1-3.
#[cfg(any(windows, test))]
#[must_use]
fn mix_high_res_file_id(volume_serial_number: u64, file_id: u128) -> u128 {
    use std::hash::Hasher as _;

    let mut hasher = SipHasher13::new_with_keys(FILE_KEY_SIP_K0, FILE_KEY_SIP_K1);
    hasher.write(&volume_serial_number.to_le_bytes());
    hasher.write(&file_id.to_le_bytes());
    hasher.finish128().as_u128()
}

/// Return a stable OS file identity key (`u128`) for a regular file without
/// following symlinks or blocking on FIFOs.
///
/// Returns `None` for symlinks, directories, FIFOs, or paths that cannot be
/// opened/inspected.
#[must_use]
pub fn get_file_key(path: &Path) -> Option<u128> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use std::os::unix::fs::MetadataExt as _;

        use rustix::fs::{Mode, OFlags};

        // O_PATH requires no read permission (so mode-000 files stay indexed for
        // retry-after-chmod in --view mode), O_NOFOLLOW rejects symlinks with ELOOP,
        // and O_NONBLOCK prevents blocking on FIFOs.
        let fd = rustix::fs::open(
            path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()?;
        let file = std::fs::File::from(fd);
        let meta = file.metadata().ok()?;
        if !meta.file_type().is_file() {
            return None;
        }
        Some((u128::from(meta.dev()) << 64) | u128::from(meta.ino()))
    }

    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    {
        use std::os::unix::fs::MetadataExt as _;

        // lstat never follows symlinks, never opens/blocks on FIFOs, and does not
        // require read permission on the target file.
        let meta = std::fs::symlink_metadata(path).ok()?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return None;
        }
        Some((u128::from(meta.dev()) << 64) | u128::from(meta.ino()))
    }

    #[cfg(windows)]
    {
        let meta = std::fs::symlink_metadata(path).ok()?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return None;
        }
        let id = file_id::get_high_res_file_id(path).ok()?;
        Some(match id {
            FileId::Inode { device_id, inode_number } => {
                (u128::from(device_id) << 64) | u128::from(inode_number)
            },
            FileId::LowRes { volume_serial_number, file_index } => {
                (u128::from(volume_serial_number) << 64) | u128::from(file_index)
            },
            FileId::HighRes { volume_serial_number, file_id } => {
                mix_high_res_file_id(volume_serial_number, file_id)
            },
        })
    }

    #[cfg(not(any(unix, windows)))]
    {
        let meta = std::fs::symlink_metadata(path).ok()?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return None;
        }
        let hash = blake3::hash(path.to_string_lossy().as_bytes());
        let first_16 = hash.as_bytes().first_chunk::<16>()?;
        Some(u128::from_le_bytes(*first_16))
    }
}

/// Split a command template string into argv tokens respecting single and double quotes.
///
/// Inside double quotes, `\` escapes only `"` and `\` (so Windows paths like
/// `"C:\Program Files\app.exe"` stay intact). Outside quotes, `\` is literal on
/// Windows and escapes the following character on Unix. Empty quoted arguments
/// (`""` / `''`) are preserved.
///
/// # Errors
/// Returns [`std::io::Error`] with [`std::io::ErrorKind::InvalidInput`] if a
/// single- or double-quoted string is not closed.
pub fn split_command_line(cmd: &str) -> std::io::Result<Vec<String>> {
    split_command_line_impl(cmd, cfg!(windows))
}

fn split_command_line_impl(cmd: &str, windows_mode: bool) -> std::io::Result<Vec<String>> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut token_started = false;
    let mut quote: Option<char> = None;
    let mut chars = cmd.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
            },
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '\\' {
                    if let Some(&next) = chars.peek()
                        && (next == '"' || next == '\\')
                    {
                        let _ = chars.next();
                        current.push(next);
                    } else {
                        current.push('\\');
                    }
                } else {
                    current.push(ch);
                }
            },
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    token_started = true;
                },
                '\\' if !windows_mode => {
                    token_started = true;
                    if let Some(next) = chars.next() {
                        current.push(next);
                    } else {
                        current.push('\\');
                    }
                },
                c if c.is_whitespace() => {
                    if token_started {
                        args.push(std::mem::take(&mut current));
                        token_started = false;
                    }
                },
                c => {
                    token_started = true;
                    current.push(c);
                },
            },
            Some(_) => {},
        }
    }

    if quote.is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "unclosed quote in command line",
        ));
    }
    if token_started {
        args.push(current);
    }
    Ok(args)
}

/// Prefix a relative path starting with `-` with `./` so external tools cannot
/// misinterpret it as a command-line option flag.
#[cfg(any(unix, test))]
fn safe_path_arg(path: &Path) -> Cow<'_, Path> {
    if path.is_relative() {
        #[cfg(unix)]
        let starts_with_dash = {
            use std::os::unix::ffi::OsStrExt as _;
            path.as_os_str().as_bytes().first() == Some(&b'-')
        };
        #[cfg(not(unix))]
        let starts_with_dash = path.to_str().is_some_and(|s| s.starts_with('-'));

        if starts_with_dash {
            let mut prefixed = OsString::from("./");
            prefixed.push(path.as_os_str());
            return Cow::Owned(PathBuf::from(prefixed));
        }
    }
    Cow::Borrowed(path)
}

/// Replace all `{path}` placeholders in `template` with `path` losslessly as an [`OsString`].
fn substitute_path_arg(template: &str, path: &OsStr) -> OsString {
    let mut out = OsString::with_capacity(template.len().saturating_add(path.len()));
    let mut first = true;
    for part in template.split("{path}") {
        if !first {
            out.push(path);
        }
        out.push(part);
        first = false;
    }
    out
}

/// Open `path` with the Windows shell default handler via `ShellExecuteW`,
/// avoiding `cmd.exe` shell metacharacter interpretation.
#[cfg(windows)]
fn shell_open_windows(path: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;

    use windows_sys::Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL};

    let wide_path: Vec<u16> = path.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    if wide_path.iter().take(wide_path.len().saturating_sub(1)).any(|&u| u == 0) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path contains interior NUL byte",
        ));
    }
    let wide_op: [u16; 5] = [b'o' as u16, b'p' as u16, b'e' as u16, b'n' as u16, 0];

    // SAFETY: `wide_op` and `wide_path` are valid NUL-terminated UTF-16 buffers
    // that remain alive for the synchronous `ShellExecuteW` call; null pointers
    // are explicitly permitted by the Win32 API for hwnd, parameters, and directory.
    let result = unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            wide_op.as_ptr(),
            wide_path.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            SW_SHOWNORMAL,
        )
    };

    // Win32 ShellExecuteW returns an HINSTANCE > 32 on success.
    if (result as isize) <= 32 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Open the OS file manager focused on `path` (or its parent directory on Linux/Unix).
///
/// # Errors
/// Returns [`std::io::Error`] if spawning the OS file manager fails.
pub fn reveal_in_file_manager(path: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        let safe = safe_path_arg(path);
        std::process::Command::new("open").arg("-R").arg(safe.as_ref()).spawn()?;
        return Ok(());
    }
    #[cfg(target_os = "windows")]
    {
        let mut arg = OsString::from("/select,");
        arg.push(path);
        std::process::Command::new("explorer").arg(arg).spawn()?;
        return Ok(());
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let target = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let safe = safe_path_arg(target);
        std::process::Command::new("xdg-open").arg(safe.as_ref()).spawn()?;
        Ok(())
    }
}

/// Launch `path` using the configured `external_editor` template or the OS default handler.
///
/// When `editor_cmd` contains `{path}`, each placeholder is replaced losslessly as an
/// [`OsString`]; otherwise `path` is appended as the final argument.
///
/// # Errors
/// Returns [`std::io::Error`] if `editor_cmd` has invalid quoting or spawning fails.
pub fn open_with_external_app(path: &Path, editor_cmd: Option<&str>) -> std::io::Result<()> {
    if let Some(raw) = editor_cmd.map(str::trim).filter(|s| !s.is_empty()) {
        let tokens = split_command_line(raw)?;
        let Some((program, rest)) = tokens.split_first() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "external_editor command is empty",
            ));
        };
        let mut cmd = std::process::Command::new(program);
        let mut replaced = false;
        for arg in rest {
            if arg.contains("{path}") {
                cmd.arg(substitute_path_arg(arg, path.as_os_str()));
                replaced = true;
            } else {
                cmd.arg(arg);
            }
        }
        if !replaced {
            #[cfg(unix)]
            let final_path = safe_path_arg(path);
            #[cfg(not(unix))]
            let final_path = Cow::Borrowed(path);
            cmd.arg(final_path.as_ref());
        }
        cmd.spawn()?;
        return Ok(());
    }

    #[cfg(target_os = "macos")]
    {
        let safe = safe_path_arg(path);
        std::process::Command::new("open").arg(safe.as_ref()).spawn()?;
        return Ok(());
    }
    #[cfg(target_os = "windows")]
    {
        shell_open_windows(path)
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let safe = safe_path_arg(path);
        std::process::Command::new("xdg-open").arg(safe.as_ref()).spawn()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_str_respects_utf8_boundaries() {
        let s = "aé😊b"; // 'a' (1), 'é' (2), '😊' (4), 'b' (1) = 8 bytes
        assert_eq!(truncate_str_to_byte_limit(s, 0), "");
        assert_eq!(truncate_str_to_byte_limit(s, 1), "a");
        assert_eq!(truncate_str_to_byte_limit(s, 2), "a");
        assert_eq!(truncate_str_to_byte_limit(s, 3), "aé");
        assert_eq!(truncate_str_to_byte_limit(s, 6), "aé");
        assert_eq!(truncate_str_to_byte_limit(s, 7), "aé😊");
        assert_eq!(truncate_str_to_byte_limit(s, 8), "aé😊b");
        assert_eq!(truncate_str_to_byte_limit(s, 100), "aé😊b");
    }

    #[test]
    fn truncate_filename_preserves_extension_and_fits_limit() {
        let long_stem = "a".repeat(300);
        let name = format!("{long_stem}.jpeg");
        let truncated = truncate_filename_to_limit(&name);
        assert_eq!(truncated.len(), MAX_FILENAME_BYTES);
        assert!(truncated.ends_with(".jpeg"));
    }

    #[test]
    fn move_files_into_moves_and_refuses_overwrite() {
        let src_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();

        let src_file = src_dir.path().join("photo.jpg");
        std::fs::write(&src_file, b"image-bytes").unwrap();

        let dest = DestinationDir::open(dst_dir.path()).unwrap();
        let results = move_files_into(&dest, std::slice::from_ref(&src_file));
        assert_eq!(results.len(), 1);
        assert!(results[0].outcome.is_ok());
        assert!(!src_file.exists());
        assert_eq!(std::fs::read(dst_dir.path().join("photo.jpg")).unwrap(), b"image-bytes");

        // Second file with same name must fail with AlreadyExists and leave both intact
        let src_file2 = src_dir.path().join("photo.jpg");
        std::fs::write(&src_file2, b"new-bytes").unwrap();
        let results2 = move_files_into(&dest, std::slice::from_ref(&src_file2));
        assert!(results2[0].outcome.is_err());
        assert_eq!(
            results2[0].outcome.as_ref().unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(&src_file2).unwrap(), b"new-bytes");
        assert_eq!(std::fs::read(dst_dir.path().join("photo.jpg")).unwrap(), b"image-bytes");
    }

    #[test]
    fn rename_noreplace_renames_and_refuses_overwrite() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let src = dir.path().join("a.jpg");
        let dst = dir.path().join("b.jpg");
        std::fs::write(&src, b"first")?;

        rename_noreplace(&src, &dst)?;
        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst)?, b"first");

        let src2 = dir.path().join("c.jpg");
        std::fs::write(&src2, b"second")?;
        let err = rename_noreplace(&src2, &dst);
        assert!(
            matches!(&err, Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists),
            "expected AlreadyExists, got {err:?}"
        );
        assert_eq!(std::fs::read(&src2)?, b"second");
        assert_eq!(std::fs::read(&dst)?, b"first");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rename_noreplace_fallback_refuses_dangling_symlink() -> Result<(), Box<dyn std::error::Error>>
    {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir()?;
        let src = dir.path().join("real.jpg");
        let dangling = dir.path().join("dangling.jpg");
        std::fs::write(&src, b"real")?;
        symlink(dir.path().join("nonexistent_target"), &dangling)?;

        let err = rename_noreplace_fallback(&src, &dangling);
        assert!(
            matches!(&err, Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists),
            "expected AlreadyExists on dangling symlink, got {err:?}"
        );
        assert!(std::fs::symlink_metadata(&dangling)?.file_type().is_symlink());
        assert_eq!(std::fs::read(&src)?, b"real");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn copy_move_into_rejects_symlink_and_fifo_without_blocking()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::symlink;

        let src_dir = tempfile::tempdir()?;
        let dst_dir = tempfile::tempdir()?;
        let dest = DestinationDir::open(dst_dir.path())?;

        // 1. Symlink to regular file must be rejected by O_NOFOLLOW.
        let target = src_dir.path().join("target.jpg");
        std::fs::write(&target, b"secret")?;
        let link = src_dir.path().join("link.jpg");
        symlink(&target, &link)?;

        let link_err = copy_move_into(&dest, &link, OsStr::new("link.jpg"));
        assert!(link_err.is_err(), "copy_move_into must reject symlink");
        assert!(!dst_dir.path().join("link.jpg").exists());
        assert!(std::fs::symlink_metadata(&link)?.file_type().is_symlink());

        // 2. Writerless FIFO must fail promptly with InvalidInput (never block).
        let fifo = src_dir.path().join("pipe.jpg");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &fifo,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_bits_truncate(0o600),
            0,
        )?;
        let fifo_err = copy_move_into(&dest, &fifo, OsStr::new("pipe.jpg"));
        assert!(
            matches!(&fifo_err, Err(e) if e.kind() == std::io::ErrorKind::InvalidInput),
            "expected InvalidInput for FIFO, got {fifo_err:?}"
        );
        assert!(!dst_dir.path().join("pipe.jpg").exists());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn get_file_key_rejects_symlink_and_fifo_without_blocking()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir()?;
        let regular = dir.path().join("img.jpg");
        std::fs::write(&regular, b"hello")?;
        assert!(get_file_key(&regular).is_some());

        let link = dir.path().join("link.jpg");
        symlink(&regular, &link)?;
        assert_eq!(get_file_key(&link), None);

        let fifo = dir.path().join("pipe.jpg");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &fifo,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_bits_truncate(0o600),
            0,
        )?;
        assert_eq!(get_file_key(&fifo), None);
        assert_eq!(get_file_key(dir.path()), None);

        // Mode-000 regular files must still return a key (used by --view retry-after-chmod)
        let unreadable = dir.path().join("unreadable.jpg");
        std::fs::write(&unreadable, b"secret")?;
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000))?;
        let key = get_file_key(&unreadable);
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644))?;
        assert!(key.is_some());
        Ok(())
    }

    #[test]
    fn mix_high_res_file_id_avoids_xor_cancellation() {
        let a =
            mix_high_res_file_id(0x1111_2222_3333_4444, 0x1111_2222_3333_4444_0000_0000_0000_0001);
        let b =
            mix_high_res_file_id(0x5555_6666_7777_8888, 0x5555_6666_7777_8888_0000_0000_0000_0001);
        assert_ne!(a, b);
        // Deterministic across invocations
        assert_eq!(
            a,
            mix_high_res_file_id(0x1111_2222_3333_4444, 0x1111_2222_3333_4444_0000_0000_0000_0001)
        );
    }

    #[test]
    fn split_command_line_handles_quotes_spaces_windows_paths_and_errors() {
        assert_eq!(
            split_command_line("darktable --configdir \"/tmp/my cfg\" '{path}'").unwrap(),
            vec!["darktable", "--configdir", "/tmp/my cfg", "{path}"]
        );
        assert!(split_command_line("   ").unwrap().is_empty());

        // Preserves Windows backslashes inside double quotes and unquoted in Windows mode
        assert_eq!(
            split_command_line_impl(
                r#""C:\Program Files\darktable\bin\darktable.exe" C:\imgs\a.jpg {path}"#,
                true
            )
            .unwrap(),
            vec![r"C:\Program Files\darktable\bin\darktable.exe", r"C:\imgs\a.jpg", "{path}"]
        );

        // Preserves empty quoted args
        assert_eq!(split_command_line(r#"cmd "" '' arg"#).unwrap(), vec!["cmd", "", "", "arg"]);

        // Rejects unclosed quotes
        assert_eq!(
            split_command_line("darktable \"/unclosed").unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            split_command_line("darktable '/unclosed").unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn substitute_path_arg_preserves_non_utf8_and_safe_path_prefixes_dash() {
        use std::os::unix::ffi::OsStrExt as _;

        let raw_path = OsStr::from_bytes(b"/tmp/photo_\xff.jpg");
        let replaced = substitute_path_arg("--file={path}", raw_path);
        assert_eq!(replaced.as_bytes(), b"--file=/tmp/photo_\xff.jpg");

        let dash_rel = Path::new("-evil.jpg");
        assert_eq!(safe_path_arg(dash_rel).as_ref(), Path::new("./-evil.jpg"));
        let abs = Path::new("/tmp/-ok.jpg");
        assert_eq!(safe_path_arg(abs).as_ref(), Path::new("/tmp/-ok.jpg"));
    }
}

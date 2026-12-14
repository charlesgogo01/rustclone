//! Match names using the destination filesystem. Unicode folding only selects
//! candidates; existing names are resolved by the filesystem itself.
use crate::model::Endpoint;
use anyhow::{Context, Result, ensure};
use std::path::Path;
use unicode_normalization::UnicodeNormalization;

pub(crate) fn folded(key: &str) -> String {
    unicase::UniCase::unicode(key.nfd().collect::<String>())
        .to_folded_case()
        .nfd()
        .collect()
}

fn same_existing(a: &Path, b: &Path) -> Result<bool> {
    if !a.try_exists()? || !b.try_exists()? {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let a = a.metadata()?;
        let b = b.metadata()?;
        Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
    }
    #[cfg(not(unix))]
    Ok(same_file::is_same_file(a, b)?)
}

// Needed only when two candidate names are both absent. Unknown filesystems
// conservatively refuse an ambiguous pair before publishing a second write.
fn missing_names_alias(parent: &Path, a: &str, b: &str) -> Result<bool> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::unix::ffi::OsStrExt;
        let dir = parent
            .ancestors()
            .find(|p| p.is_dir())
            .context("no existing destination ancestor")?;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
        // SAFETY: path is a live NUL-terminated string.
        let sensitive = unsafe { libc::pathconf(path.as_ptr(), libc::_PC_CASE_SENSITIVE) };
        Ok(sensitive != 1 || a.nfd().eq(b.nfd()))
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let dir = parent
            .ancestors()
            .find(|p| p.is_dir())
            .context("no existing destination ancestor")?;
        let file = std::fs::File::open(dir)?;
        // GETFLAGS is also implemented by network and foreign filesystems.
        // Its EXT4 casefold bit has defined name semantics only on ext filesystems.
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: fstatfs initializes stat on success.
        if unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: the syscall above succeeded.
        let kind = unsafe { stat.assume_init() }.f_type;
        if i128::from(kind) != i128::from(libc::EXT4_SUPER_MAGIC) {
            // A case-sensitive spelling already present in this directory is
            // sufficient evidence for an ASCII-only pair. This also works on
            // overlay and shared mounts without relying on the host OS.
            if a.is_ascii() && b.is_ascii() && dir == parent {
                for entry in dir.read_dir()?.take(32) {
                    let name = entry?.file_name();
                    let Some(name) = name.to_str() else { continue };
                    let Some(i) = name.bytes().position(|b| b.is_ascii_alphabetic()) else {
                        continue;
                    };
                    let mut variant = name.to_owned();
                    if name.as_bytes()[i].is_ascii_lowercase() {
                        variant[i..i + 1].make_ascii_uppercase();
                    } else {
                        variant[i..i + 1].make_ascii_lowercase();
                    }
                    if !dir.join(variant).try_exists()? {
                        return Ok(false);
                    }
                }
            }
            return Ok(true);
        }
        let mut flags: libc::c_long = 0;
        // SAFETY: ioctl writes inode flags into the supplied integer.
        let ok = unsafe { libc::ioctl(file.as_raw_fd(), libc::FS_IOC_GETFLAGS, &mut flags) };
        Ok(ok != 0 || flags & 0x4000_0000 != 0)
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
    {
        let _ = (parent, a, b);
        Ok(true)
    }
}

pub(crate) fn equivalent(root: &Path, a: &str, b: &str) -> Result<bool> {
    if a == b {
        return Ok(true);
    }
    let mut parent = root.to_owned();
    for (x, y) in a.split('/').zip(b.split('/')) {
        if x != y {
            if folded(x) != folded(y) {
                return Ok(false);
            }
            let left = parent.join(x);
            let right = parent.join(y);
            if left.try_exists()? || right.try_exists()? {
                if !same_existing(&left, &right)? {
                    return Ok(false);
                }
                // Distinct hard links are distinct directory entries.
                #[cfg(unix)]
                let multiple_links = {
                    use std::os::unix::fs::MetadataExt;
                    let metadata = left.metadata()?;
                    metadata.is_file() && metadata.nlink() > 1
                };
                #[cfg(not(unix))]
                let multiple_links = left.is_file();
                if multiple_links {
                    let mut seen_left = false;
                    let mut seen_right = false;
                    for entry in parent.read_dir()? {
                        let name = entry?.file_name();
                        seen_left |= name == std::ffi::OsStr::new(x);
                        seen_right |= name == std::ffi::OsStr::new(y);
                        if seen_left && seen_right {
                            return Ok(false);
                        }
                    }
                }
            } else if !missing_names_alias(&parent, x, y)? {
                return Ok(false);
            }
        }
        parent.push(x);
    }
    Ok(a.split('/').count() == b.split('/').count())
}

pub(crate) fn overlap(a: &str, b: &str) -> Result<bool> {
    let left = Path::new(a);
    let right = Path::new(b);
    // An existing leaf or directory may have another name (including a hard link).
    for (leaf, tree) in [(left, right), (right, left)] {
        if leaf.try_exists()? {
            for ancestor in tree.ancestors() {
                if same_existing(leaf, ancestor)? {
                    return Ok(true);
                }
            }
        }
    }
    let (a, b) = (a.trim_matches('/'), b.trim_matches('/'));
    let n = a.split('/').count().min(b.split('/').count());
    let (a, b) = (
        a.split('/').take(n).collect::<Vec<_>>().join("/"),
        b.split('/').take(n).collect::<Vec<_>>().join("/"),
    );
    equivalent(Path::new("/"), &a, &b)
}

pub(crate) fn case_rename(src: &Endpoint, dst: &Endpoint) -> Result<bool> {
    if src.remote.is_some() || dst.remote.is_some() {
        return Ok(false);
    }
    let a = Path::new(&src.root);
    let b = Path::new(&dst.root);
    let (Some(parent), Some(other), Some(x), Some(y)) = (
        a.parent(),
        b.parent(),
        a.file_name().and_then(|s| s.to_str()),
        b.file_name().and_then(|s| s.to_str()),
    ) else {
        return Ok(false);
    };
    Ok(x != y
        && folded(x) == folded(y)
        && same_existing(parent, other)?
        && same_existing(a, b)?
        && equivalent(parent, x, y)?)
}

pub(crate) fn rename(task: &crate::model::Task, current: &crate::model::Snapshot) -> Result<()> {
    crate::comparison::unchanged(&task.object, current)?;
    let src = task.source.scoped(Some(&task.object.key));
    let dst = task.destination.scoped(Some(task.target_key()));
    ensure!(
        case_rename(&src, &dst)?,
        "case-only rename no longer identifies the same directory entry"
    );
    if !task.transfer.ignore_existing {
        std::fs::rename(&src.root, &dst.root)?;
        #[cfg(unix)]
        std::fs::File::open(
            Path::new(&dst.root)
                .parent()
                .context("rename parent missing")?,
        )?
        .sync_all()?;
    }
    Ok(())
}

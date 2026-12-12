//! A room's files: bytes either side uploads, kept on disk beside the room.
//!
//! A file travels apart from the messages, so the 64 KiB message cap never
//! meets it. A side uploads the bytes under a name it chooses, and sends a
//! message that names the file. The name is the address, `ROOM/file/<name>`,
//! and [`parse_name`] is its grammar.
//!
//! An upload says whether it adds a file or replaces one. An add is refused
//! when the name is taken and a replace when it is not, so nothing is
//! replaced by accident, and only the side that uploaded a file may replace
//! it. The old bytes stay served until the new ones are whole.
//!
//! A file arrives in one or more parts, because a proxy on the way caps one
//! request near 100 MB. Each later part names the offset it starts at, so a
//! part that failed is sent again at the same offset and nothing doubles. A
//! file is fetchable only once its last part is in. Until then its bytes sit
//! in a separate parts directory, so a broken upload never looks finished and
//! no name a side may choose collides with one.
//!
//! No size cap applies to one file. The relay refuses a part only when the
//! disk would fall under [`crate::config::Limits::file_floor`], and a room
//! keeps at most [`MAX_FILES`], dropping the oldest, so a guest cannot spend
//! the host's disk or its inodes.
//!
//! A persistent room keeps an index beside its room file: the clear epoch and
//! which side uploaded each file. That is what lets the replace rule outlive a
//! restart. A file the index does not name, such as one uploaded before the
//! index existed, has no known side, and nobody may replace it.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use axum::body::{Body, Bytes};
use futures_util::StreamExt;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::log;
use crate::room::{write_private, Who};

/// How many files one room keeps. The oldest goes when a new one comes.
pub const MAX_FILES: usize = 256;

/// The longest file name, in bytes.
pub const MAX_NAME: usize = 128;

/// How many bytes a part writes between two checks of the free space.
const FLOOR_CHECK: u64 = 8 * 1024 * 1024;

/// Whether an upload may take a free name or must replace a taken one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Add,
    Replace,
}

impl Mode {
    pub fn parse(s: &str) -> Option<Mode> {
        match s {
            "add" => Some(Mode::Add),
            "replace" => Some(Mode::Replace),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PutError {
    /// No unfinished upload of that name in this room.
    NoSuchFile,
    /// An add, and the room already holds a file of that name.
    Exists,
    /// A replace, and the room holds no file of that name.
    Missing,
    /// A replace of a file the other side uploaded, or whose side is unknown.
    NotYours,
    /// The name is a folder of another file, or another file is its folder,
    /// or the other side is uploading the same name.
    Clash,
    /// The part starts elsewhere than the end of what the relay holds.
    Offset(u64),
    /// Another part of the same file is still arriving.
    Busy,
    /// The disk would fall under the free-space floor.
    Full,
    /// The body broke off, or the disk failed.
    Broken,
}

/// A file once a part of it is in.
pub struct Stored {
    pub name: String,
    pub size: u64,
    /// Set once the last part is in.
    pub sha256: Option<String>,
    /// The upload replaced a file, whose old bytes are now gone.
    pub replaced: bool,
}

struct Entry {
    name: String,
    by: Option<Who>,
    size: u64,
    done: bool,
    busy: bool,
    /// An unfinished upload that replaces the finished file of its name.
    replace: bool,
}

struct Inner {
    entries: VecDeque<Entry>,
    epoch: u64,
}

pub struct Store {
    /// Finished files, each at its name.
    dir: PathBuf,
    /// Unfinished uploads, each at its name.
    parts: PathBuf,
    /// The index file, for a persistent room on a relay with a state directory.
    index: Option<PathBuf>,
    /// What a name is appended to for its full url.
    url: String,
    inner: Mutex<Inner>,
}

/// What a room's index holds: its epoch, and the side that uploaded each file.
pub struct Index {
    pub epoch: u64,
    owners: HashMap<String, Who>,
}

impl Store {
    /// An empty store. Its directories are made at the first upload.
    pub fn new(
        dir: PathBuf,
        parts: PathBuf,
        index: Option<PathBuf>,
        url: String,
        epoch: u64,
    ) -> Self {
        Self {
            dir,
            parts,
            index,
            url,
            inner: Mutex::new(Inner {
                entries: VecDeque::new(),
                epoch,
            }),
        }
    }

    /// The store a restarted relay finds on disk, oldest file first, each
    /// with the side `index` names for it.
    pub fn restore(
        dir: PathBuf,
        parts: PathBuf,
        index: Option<PathBuf>,
        url: String,
        epoch: u64,
        owners: Option<Index>,
    ) -> Self {
        let owners = owners.map(|i| i.owners).unwrap_or_default();
        // A part v0.6 left beside its finished files moves to the parts, where
        // a later part under its id finishes it. A finished file the index
        // names, under the same name, stays.
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(id) = name.strip_suffix(".part").filter(|id| is_legacy_id(id)) else {
                continue;
            };
            if owners.contains_key(&name) || !entry.path().is_file() {
                continue;
            }
            let moved =
                make_private_dir(&parts).and_then(|()| fs::rename(entry.path(), parts.join(id)));
            if moved.is_err() {
                remove(&dir, &name);
            }
        }
        let mut found: Vec<(std::time::SystemTime, Entry)> = Vec::new();
        for (root, done) in [(&dir, true), (&parts, false)] {
            let mut files = Vec::new();
            walk(root, "", &mut files);
            for (name, meta) in files {
                let at = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                found.push((
                    at,
                    Entry {
                        by: owners.get(&name).copied(),
                        replace: false,
                        name,
                        size: meta.len(),
                        done,
                        busy: false,
                    },
                ));
            }
        }
        found.sort_by_key(|(at, _)| *at);
        let mut entries: VecDeque<Entry> = found.into_iter().map(|(_, e)| e).collect();
        // An unfinished upload of a name that is also finished replaces it.
        let finished: std::collections::HashSet<String> = entries
            .iter()
            .filter(|e| e.done)
            .map(|e| e.name.clone())
            .collect();
        for e in entries.iter_mut().filter(|e| !e.done) {
            e.replace = finished.contains(&e.name);
        }
        let store = Self::new(dir, parts, index, url, epoch);
        {
            let mut inner = store.inner.lock().unwrap();
            inner.entries = entries;
            store.save(&inner);
        }
        store
    }

    /// The full url of the file `name`.
    pub fn url(&self, name: &str) -> String {
        format!("{}{name}", self.url)
    }

    /// The path and size of a finished file.
    pub fn get(&self, name: &str) -> Option<(PathBuf, u64)> {
        let inner = self.inner.lock().unwrap();
        let entry = inner.entries.iter().find(|e| e.name == name && e.done)?;
        Some((self.dir.join(&entry.name), entry.size))
    }

    /// Write one part of the file `name`, for side `who`. A part at offset 0
    /// starts the upload, as `mode` says; a later part continues it. `more`
    /// says another part follows.
    #[allow(clippy::too_many_arguments)]
    pub async fn put(
        &self,
        name: &str,
        who: Who,
        mode: Mode,
        offset: u64,
        more: bool,
        body: Body,
        floor: u64,
    ) -> Result<Stored, PutError> {
        self.claim(name, who, mode, offset)?;
        let part = self.parts.join(name);
        let written = write_part(&part, offset, body, floor).await;
        let size = match written {
            Ok(size) => size,
            Err(e) => {
                let mut inner = self.inner.lock().unwrap();
                if let Some(at) = position(&inner.entries, name, false) {
                    if offset == 0 {
                        inner.entries.remove(at);
                        remove(&self.parts, name);
                        self.save(&inner);
                    } else {
                        inner.entries[at].busy = false;
                    }
                }
                return Err(e);
            }
        };
        let sha256 = if more {
            None
        } else {
            Some(digest(&part).await?)
        };

        let mut inner = self.inner.lock().unwrap();
        let Some(at) = position(&inner.entries, name, false) else {
            // Dropped as the oldest, or cleared, while its part was arriving.
            remove(&self.parts, name);
            return Err(PutError::NoSuchFile);
        };
        let entry = &mut inner.entries[at];
        entry.busy = false;
        entry.size = size;
        // Only the last part replaces anything: until then the old bytes stay.
        let replaced = entry.replace && sha256.is_some();
        if sha256.is_some() {
            let target = self.dir.join(name);
            let moved = target
                .parent()
                .map_or(Ok(()), make_private_dir)
                .and_then(|()| fs::rename(&part, &target));
            if moved.is_err() {
                return Err(PutError::Broken);
            }
            prune(&self.parts, name);
            entry.done = true;
            entry.replace = false;
            let old = inner
                .entries
                .iter()
                .enumerate()
                .position(|(i, e)| i != at && e.name == name && e.done);
            if let Some(old) = old {
                inner.entries.remove(old);
            }
            self.save(&inner);
        }
        Ok(Stored {
            name: name.to_string(),
            size,
            sha256,
            replaced,
        })
    }

    /// Check that `who` may send this part, and mark the upload as arriving.
    fn claim(&self, name: &str, who: Who, mode: Mode, offset: u64) -> Result<(), PutError> {
        let mut inner = self.inner.lock().unwrap();
        let entries = &mut inner.entries;
        let incoming = position(entries, name, false);
        if offset > 0 {
            let at = incoming.ok_or(PutError::NoSuchFile)?;
            let entry = &mut entries[at];
            if entry.by.is_some_and(|by| by != who) {
                return Err(PutError::NoSuchFile);
            }
            if entry.busy {
                return Err(PutError::Busy);
            }
            if entry.size != offset {
                return Err(PutError::Offset(entry.size));
            }
            entry.busy = true;
            return Ok(());
        }

        // A first part. An unfinished upload of the same name by the same
        // side starts over; one by the other side keeps the name.
        if let Some(at) = incoming {
            let entry = &entries[at];
            if entry.busy {
                return Err(PutError::Busy);
            }
            if entry.by != Some(who) {
                return Err(PutError::Clash);
            }
            entries.remove(at);
        }
        let finished = entries.iter().find(|e| e.name == name && e.done);
        match (mode, finished) {
            (Mode::Add, Some(_)) => return Err(PutError::Exists),
            (Mode::Replace, None) => return Err(PutError::Missing),
            (Mode::Replace, Some(e)) if e.by != Some(who) => return Err(PutError::NotYours),
            _ => {}
        }
        if entries.iter().any(|e| nested(&e.name, name)) {
            return Err(PutError::Clash);
        }
        entries.push_back(Entry {
            name: name.to_string(),
            by: Some(who),
            size: 0,
            done: false,
            busy: true,
            replace: mode == Mode::Replace,
        });
        while entries.len() > MAX_FILES {
            let old = entries.pop_front().expect("more than MAX_FILES entries");
            remove(if old.done { &self.dir } else { &self.parts }, &old.name);
        }
        self.save(&inner);
        Ok(())
    }

    /// Delete every file and start the store over at `epoch`, for a clear.
    pub fn clear(&self, epoch: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.entries.clear();
        inner.epoch = epoch;
        self.remove_dirs();
        self.save(&inner);
    }

    /// Delete every file, for a room that is gone. Its index went with its
    /// room file.
    pub fn remove_all(&self) {
        self.inner.lock().unwrap().entries.clear();
        self.remove_dirs();
    }

    fn remove_dirs(&self) {
        for dir in [&self.dir, &self.parts] {
            if let Err(e) = fs::remove_dir_all(dir) {
                if e.kind() != io::ErrorKind::NotFound {
                    log::warn(format_args!("could not remove a room's files: {e}"));
                }
            }
        }
    }

    /// Write the index, when the room has one.
    fn save(&self, inner: &Inner) {
        let Some(path) = &self.index else { return };
        let files: Vec<Value> = inner
            .entries
            .iter()
            .filter_map(|e| Some(json!({ "name": e.name, "by": e.by?.as_str() })))
            .collect();
        let record = json!({ "epoch": inner.epoch, "files": files });
        if let Err(e) = write_private(path, record.to_string().as_bytes()) {
            log::warn(format_args!("could not save a room's file index: {e}"));
        }
    }
}

impl Index {
    /// The index at `path`, if one reads there.
    pub fn read(path: &Path) -> Option<Index> {
        let record: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
        let epoch = record.get("epoch")?.as_u64()?;
        let owners = record
            .get("files")?
            .as_array()?
            .iter()
            .filter_map(|f| {
                let name = parse_name(f.get("name")?.as_str()?)?;
                let by = Who::parse(f.get("by")?.as_str()?)?;
                Some((name.to_string(), by))
            })
            .collect();
        Some(Index { epoch, owners })
    }
}

fn position(entries: &VecDeque<Entry>, name: &str, done: bool) -> Option<usize> {
    entries
        .iter()
        .position(|e| e.name == name && e.done == done)
}

/// Whether one of two different names is a folder of the other.
fn nested(a: &str, b: &str) -> bool {
    let under = |inner: &str, outer: &str| {
        inner.len() > outer.len()
            && inner.starts_with(outer)
            && inner.as_bytes()[outer.len()] == b'/'
    };
    under(a, b) || under(b, a)
}

/// Every regular file under `root`, by its name relative to it. Anything that
/// is not a valid name, a symlink included, is left out.
fn walk(root: &Path, prefix: &str, out: &mut Vec<(String, fs::Metadata)>) {
    for entry in fs::read_dir(root.join(prefix))
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(meta) = entry.path().symlink_metadata() else {
            continue;
        };
        let leaf = entry.file_name().to_string_lossy().into_owned();
        let name = if prefix.is_empty() {
            leaf
        } else {
            format!("{prefix}/{leaf}")
        };
        if parse_name(&name).is_none() {
            continue;
        }
        if meta.is_dir() {
            walk(root, &name, out);
        } else if meta.is_file() {
            out.push((name, meta));
        }
    }
}

fn make_private_dir(dir: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

/// Append `body` to `part` at `offset`, and return the size it then has. On
/// any failure the part is cut back to `offset`, so the same part can be sent
/// again.
async fn write_part(part: &Path, offset: u64, body: Body, floor: u64) -> Result<u64, PutError> {
    let dir = part.parent().ok_or(PutError::Broken)?;
    make_private_dir(dir).map_err(|_| PutError::Broken)?;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(part)
        .await
        .map_err(|_| PutError::Broken)?;
    let result = async {
        file.set_len(offset).await.map_err(|_| PutError::Broken)?;
        file.seek(io::SeekFrom::Start(offset))
            .await
            .map_err(|_| PutError::Broken)?;
        if short_of_disk(dir, floor) {
            return Err(PutError::Full);
        }
        let mut size = offset;
        let mut since_check = 0;
        let mut stream = body.into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| PutError::Broken)?;
            file.write_all(&chunk).await.map_err(|_| PutError::Broken)?;
            size += chunk.len() as u64;
            since_check += chunk.len() as u64;
            if since_check >= FLOOR_CHECK {
                since_check = 0;
                if short_of_disk(dir, floor) {
                    return Err(PutError::Full);
                }
            }
        }
        file.flush().await.map_err(|_| PutError::Broken)?;
        Ok(size)
    }
    .await;
    if result.is_err() {
        let _ = file.set_len(offset).await;
    }
    result
}

/// The SHA-256 of a whole file, as lowercase hex.
async fn digest(path: &Path) -> Result<String, PutError> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|_| PutError::Broken)?;
    let mut hash = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf).await.map_err(|_| PutError::Broken)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}

/// Delete the file `name` under `root`, and every folder it leaves empty.
fn remove(root: &Path, name: &str) {
    if let Err(e) = fs::remove_file(root.join(name)) {
        if e.kind() != io::ErrorKind::NotFound {
            log::warn(format_args!("could not remove a room file: {e}"));
        }
    }
    prune(root, name);
}

/// Remove the folders of `name` under `root` that are empty, deepest first.
fn prune(root: &Path, name: &str) {
    let mut dir = Path::new(name).parent();
    while let Some(d) = dir.filter(|d| !d.as_os_str().is_empty()) {
        if fs::remove_dir(root.join(d)).is_err() {
            break;
        }
        dir = d.parent();
    }
}

#[cfg(unix)]
fn short_of_disk(dir: &Path, floor: u64) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return true;
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
        return true;
    }
    (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64) < floor
}

#[cfg(not(unix))]
fn short_of_disk(_dir: &Path, _floor: u64) -> bool {
    false
}

/// A file name as a side may choose it: letters, digits, `.`, `_` and `-`,
/// with `/` between folders, at most [`MAX_NAME`] bytes, no empty, `.` or `..`
/// segment, and no leading or trailing `/`. Exactly, because the public edge
/// forwards only that shape, and a name outside it is refused, never rewritten.
pub fn parse_name(s: &str) -> Option<&str> {
    let ok = !s.is_empty()
        && s.len() <= MAX_NAME
        && s.split('/').all(|seg| {
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        });
    ok.then_some(s)
}

/// A file id as v0.6 minted it: 32 lowercase hex digits.
fn is_legacy_id(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The bytes of a finished file, as a response body read in 64 KiB pieces.
pub async fn stream(path: &Path) -> io::Result<Body> {
    let file = tokio::fs::File::open(path).await?;
    let pieces = futures_util::stream::unfold(Some(file), |file| async move {
        let mut file = file?;
        let mut buf = vec![0u8; 64 * 1024];
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), Some(file)))
            }
            Err(e) => Some((Err(e), None)),
        }
    });
    Ok(Body::from_stream(pieces))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_the_grammar_and_nothing_looser() {
        for good in [
            "a",
            "report.pdf",
            "logs/2026-12-09/run_1.txt",
            ".hidden",
            "0123456789abcdef0123456789abcdef",
            &"x".repeat(MAX_NAME),
        ] {
            assert_eq!(parse_name(good), Some(good), "{good}");
        }
        for bad in [
            "",
            "/a",
            "a/",
            "a//b",
            "./a",
            "a/../b",
            "..",
            "a b",
            "a\\b",
            "é.txt",
            "a?b",
            "a%2fb",
            &"x".repeat(MAX_NAME + 1),
        ] {
            assert_eq!(parse_name(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_folder_and_a_file_in_it_are_nested() {
        assert!(nested("a", "a/b"));
        assert!(nested("a/b/c", "a/b"));
        assert!(!nested("a", "ab"));
        assert!(!nested("a/b", "a/c"));
        assert!(!nested("a", "a"));
    }
}

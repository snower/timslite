//! Persistent dataset dictionaries: stable `u32` business-key identifiers.
//!
//! Each dictionary is an append-only text file (`key,id\n`) stored under the
//! dataset type directory. The full mapping is loaded and validated once per
//! opened dataset instance; new keys are appended and synced before the new ID
//! is published to the in-memory map.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::error::{Result, TmslError};
use crate::util::is_path_safe_component;

/// A handle to a named dictionary owned by a dataset.
///
/// The handle owns its dictionary state directly; it never reaches back into the
/// owning dataset. Closing the dataset invalidates the shared state, so every
/// handle fails afterwards even while the handle is still alive.
#[derive(Clone)]
pub struct DatasetDictionary {
    inner: Arc<DictionaryInner>,
}

impl DatasetDictionary {
    /// Load a dictionary file and build a handle that owns its state.
    pub(crate) fn load(
        name: &str,
        path: PathBuf,
        dictionary_dir: &Path,
        dataset_dir: &Path,
        writable: bool,
    ) -> Result<Self> {
        let state = DictionaryState::load(name, &path, dictionary_dir, dataset_dir, writable)?;
        Ok(Self {
            inner: Arc::new(DictionaryInner {
                name: name.to_string(),
                path,
                read_only: !writable,
                state: RwLock::new(Some(state)),
            }),
        })
    }

    /// Release the loaded mapping and mark every handle closed. Recovers a
    /// poisoned lock so invalidation is never blocked by a panicked writer.
    pub(crate) fn invalidate(&self) {
        self.inner.invalidate();
    }

    /// Return the stable ID for `key`, allocating and persisting a new one when
    /// this is a writable dictionary and the key is unknown.
    pub fn key_identifier(&self, key: &str) -> Result<u32> {
        self.inner.key_identifier(key)
    }

    /// List every loaded key ordered by its numeric ID.
    pub fn list_keys(&self) -> Result<Vec<String>> {
        self.inner.list_keys()
    }
}

/// Shared dictionary state owned by the `DataSetInner` registry.
pub(crate) struct DictionaryInner {
    name: String,
    path: PathBuf,
    read_only: bool,
    /// `None` means the owning dataset closed and this handle is invalid.
    state: RwLock<Option<DictionaryState>>,
}

impl DictionaryInner {
    fn closed_error(&self) -> TmslError {
        TmslError::InvalidData(format!("dictionary {:?} is closed", self.name))
    }

    fn poisoned_error() -> TmslError {
        TmslError::InvalidData("dictionary lock poisoned".into())
    }

    fn not_found(key: &str) -> TmslError {
        TmslError::NotFound(format!("dictionary key {key:?} not found"))
    }

    fn invalidate(&self) {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    fn key_identifier(&self, key: &str) -> Result<u32> {
        validate_key(key)?;

        // Fast path: a known key only needs the dictionary read lock.
        {
            let guard = self.state.read().map_err(|_| Self::poisoned_error())?;
            let Some(state) = guard.as_ref() else {
                return Err(self.closed_error());
            };
            if let Some(id) = state.lookup(key) {
                return Ok(id);
            }
            if self.read_only {
                return Err(Self::not_found(key));
            }
        }

        // Slow path: re-check under the write lock used for append + sync. A
        // concurrent close may have invalidated between the two guards.
        let mut guard = self.state.write().map_err(|_| Self::poisoned_error())?;
        let Some(state) = guard.as_mut() else {
            return Err(self.closed_error());
        };
        if let Some(id) = state.lookup(key) {
            return Ok(id);
        }
        if self.read_only {
            return Err(Self::not_found(key));
        }
        state.allocate(key, &self.path)
    }

    fn list_keys(&self) -> Result<Vec<String>> {
        let mut snapshot = {
            let guard = self.state.read().map_err(|_| Self::poisoned_error())?;
            let Some(state) = guard.as_ref() else {
                return Err(self.closed_error());
            };
            state.snapshot()
        };
        snapshot.sort_by_key(|(id, _)| *id);
        Ok(snapshot.into_iter().map(|(_, key)| key).collect())
    }
}

/// Validate a dictionary name; it is used directly as a file name component.
pub(crate) fn validate_dictionary_name(name: &str) -> Result<()> {
    if !is_path_safe_component(name) {
        return Err(TmslError::InvalidData(format!(
            "invalid dictionary name {name:?}"
        )));
    }
    Ok(())
}

/// Reject a name that collides case-insensitively with an existing directory
/// entry before touching the target path. This keeps behavior identical on
/// case-sensitive and case-insensitive filesystems.
pub(crate) fn ensure_no_case_alias(dictionary_dir: &Path, name: &str) -> Result<()> {
    let entries = match std::fs::read_dir(dictionary_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    for entry in entries {
        let entry = entry?;
        let Some(existing) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if existing != name && existing.eq_ignore_ascii_case(name) {
            return Err(TmslError::AlreadyExists(format!(
                "dictionary {existing:?} conflicts case-insensitively with {name:?}"
            )));
        }
    }
    Ok(())
}

pub(crate) struct DictionaryState {
    keys: HashMap<String, u32>,
    write_state: WriteState,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteState {
    Normal,
    Uncertain,
}

impl DictionaryState {
    /// Load and fully validate the dictionary file.
    ///
    /// Writable loads create missing files/directories and synchronize the file
    /// and both ancestor directories before the mapping is used, so recovered
    /// complete rows are durable before IDs are handed out.
    pub(crate) fn load(
        name: &str,
        path: &Path,
        dictionary_dir: &Path,
        dataset_dir: &Path,
        writable: bool,
    ) -> Result<Self> {
        if writable {
            std::fs::create_dir_all(dictionary_dir)?;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            let mut content = Vec::new();
            file.read_to_end(&mut content)?;
            let keys = parse_dictionary(name, &content)?;
            file.sync_all()?;
            drop(file);
            sync_directory(dictionary_dir)?;
            sync_directory(dataset_dir)?;
            Ok(Self {
                keys,
                write_state: WriteState::Normal,
            })
        } else {
            let mut file = match File::open(path) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Err(TmslError::NotFound(format!(
                        "dictionary {name:?} not found at {path:?}"
                    )));
                }
                Err(err) => return Err(err.into()),
            };
            let mut content = Vec::new();
            file.read_to_end(&mut content)?;
            let keys = parse_dictionary(name, &content)?;
            Ok(Self {
                keys,
                write_state: WriteState::Normal,
            })
        }
    }

    fn lookup(&self, key: &str) -> Option<u32> {
        self.keys.get(key).copied()
    }

    /// Allocate and persist a new ID. The caller holds the dictionary write lock
    /// and has already rejected closed, read-only and uncertain states.
    fn allocate(&mut self, key: &str, path: &Path) -> Result<u32> {
        if self.write_state == WriteState::Uncertain {
            return Err(TmslError::InvalidData(format!(
                "dictionary write result is uncertain for {key:?}; reopen the dataset"
            )));
        }

        let next_id = u32::try_from(self.keys.len())
            .ok()
            .and_then(|len| len.checked_add(1))
            .ok_or_else(|| TmslError::InvalidData("dictionary ID space exhausted".into()))?;

        let mut line = Vec::with_capacity(key.len() + 12);
        line.extend_from_slice(key.as_bytes());
        line.push(b',');
        line.extend_from_slice(next_id.to_string().as_bytes());
        line.push(b'\n');

        // Never auto-create here: a vanished file must fail, not silently
        // detach the loaded map from a fresh empty dictionary.
        let mut file = OpenOptions::new().append(true).open(path)?;
        if let Err(err) = write_line(&mut file, &line) {
            self.write_state = WriteState::Uncertain;
            return Err(err);
        }
        if let Err(err) = sync_file(&mut file) {
            self.write_state = WriteState::Uncertain;
            return Err(err);
        }
        drop(file);

        self.keys.insert(key.to_string(), next_id);
        Ok(next_id)
    }

    fn snapshot(&self) -> Vec<(u32, String)> {
        self.keys
            .iter()
            .map(|(key, id)| (*id, key.clone()))
            .collect()
    }
}

/// Validate a dictionary key. Keys are UTF-8 and may contain spaces or non-ASCII
/// characters, but the file format has no escaping for the delimiter or newlines.
pub(crate) fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() {
        return Err(TmslError::InvalidData(
            "dictionary key must not be empty".into(),
        ));
    }
    if key.contains(',') {
        return Err(TmslError::InvalidData(
            "dictionary key must not contain ','".into(),
        ));
    }
    if key.contains('\r') || key.contains('\n') {
        return Err(TmslError::InvalidData(
            "dictionary key must not contain CR or LF".into(),
        ));
    }
    Ok(())
}

fn parse_dictionary(name: &str, content: &[u8]) -> Result<HashMap<String, u32>> {
    if content.is_empty() {
        return Ok(HashMap::new());
    }
    if content.last() != Some(&b'\n') {
        return Err(TmslError::InvalidData(format!(
            "dictionary {name:?} ends with an incomplete line"
        )));
    }

    let mut keys = HashMap::new();
    // Exclude the final LF so split does not emit a spurious empty row.
    let lines = content[..content.len() - 1].split(|byte| *byte == b'\n');
    for (expected, line) in (1_u64..).zip(lines) {
        if line.is_empty() {
            return Err(TmslError::InvalidData(format!(
                "dictionary {name:?} contains an empty line"
            )));
        }
        let text = std::str::from_utf8(line).map_err(|_| {
            TmslError::InvalidData(format!("dictionary {name:?} contains invalid UTF-8"))
        })?;
        let (key, id_text) = text.rsplit_once(',').ok_or_else(|| {
            TmslError::InvalidData(format!("dictionary {name:?} line is missing ','"))
        })?;
        validate_key(key)
            .map_err(|_| TmslError::InvalidData(format!("dictionary {name:?} has invalid key")))?;
        if id_text.is_empty() || !id_text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(TmslError::InvalidData(format!(
                "dictionary {name:?} has invalid ID {id_text:?}"
            )));
        }
        if id_text.len() > 1 && id_text.starts_with('0') {
            return Err(TmslError::InvalidData(format!(
                "dictionary {name:?} has non-canonical ID {id_text:?}"
            )));
        }
        let id: u32 = id_text.parse().map_err(|_| {
            TmslError::InvalidData(format!("dictionary {name:?} ID {id_text:?} exceeds u32"))
        })?;
        if u64::from(id) != expected {
            return Err(TmslError::InvalidData(format!(
                "dictionary {name:?} expected ID {expected} but found {id}"
            )));
        }
        if keys.contains_key(key) {
            return Err(TmslError::InvalidData(format!(
                "dictionary {name:?} contains duplicate key {key:?}"
            )));
        }
        keys.insert(key.to_string(), id);
    }
    Ok(keys)
}

fn write_line(file: &mut File, bytes: &[u8]) -> Result<()> {
    #[cfg(test)]
    if test_hooks::get() == test_hooks::FAIL_WRITE_PARTIAL {
        let half = bytes.len() / 2;
        file.write_all(&bytes[..half])?;
        return Err(TmslError::Io(std::io::Error::other(
            "injected dictionary write failure",
        )));
    }
    file.write_all(bytes)?;
    Ok(())
}

fn sync_file(file: &mut File) -> Result<()> {
    #[cfg(test)]
    if test_hooks::get() == test_hooks::FAIL_SYNC {
        return Err(TmslError::Io(std::io::Error::other(
            "injected dictionary sync failure",
        )));
    }
    file.sync_all()?;
    Ok(())
}

#[cfg(unix)]
fn sync_directory(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory(_dir: &Path) -> Result<()> {
    // Non-Unix targets sync the dictionary file only; parent-directory
    // durability is not promised there.
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;

    pub(crate) const FAIL_WRITE_PARTIAL: u8 = 1;
    pub(crate) const FAIL_SYNC: u8 = 2;

    thread_local! {
        static MODE: Cell<u8> = const { Cell::new(0) };
    }

    pub(crate) fn set(mode: u8) {
        MODE.with(|cell| cell.set(mode));
    }

    pub(crate) fn clear() {
        set(0);
    }

    pub(crate) fn get() -> u8 {
        MODE.with(Cell::get)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir()
            .join("timslite_dictionary_unit")
            .join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn load_inner(name: &str, dir: &Path) -> DictionaryInner {
        let dictionary_dir = dir.join("dictionary");
        let path = dictionary_dir.join(name);
        let state = DictionaryState::load(name, &path, &dictionary_dir, dir, true).unwrap();
        DictionaryInner {
            name: name.to_string(),
            path,
            read_only: false,
            state: RwLock::new(Some(state)),
        }
    }

    #[test]
    fn sync_failure_blocks_allocation_and_reload_recovers_complete_row() {
        let dir = temp_dir("sync_failure");
        let inner = load_inner("station", &dir);
        assert_eq!(inner.key_identifier("north").unwrap(), 1);

        test_hooks::set(test_hooks::FAIL_SYNC);
        assert!(inner.key_identifier("south").is_err());
        test_hooks::clear();

        // Already loaded keys stay readable, but the uncertain state blocks
        // further allocation on this instance.
        assert_eq!(inner.key_identifier("north").unwrap(), 1);
        assert!(inner.key_identifier("east").is_err());

        // The complete row written before the sync failure is recovered on a
        // fresh writable load; the uncertain instance is discarded.
        let recovered = load_inner("station", &dir);
        assert_eq!(recovered.key_identifier("north").unwrap(), 1);
        assert_eq!(recovered.key_identifier("south").unwrap(), 2);
        assert_eq!(recovered.key_identifier("east").unwrap(), 3);
    }

    #[test]
    fn partial_write_leaves_no_publication_and_reload_rejects_half_line() {
        let dir = temp_dir("partial_write");
        let inner = load_inner("station", &dir);
        assert_eq!(inner.key_identifier("north").unwrap(), 1);

        test_hooks::set(test_hooks::FAIL_WRITE_PARTIAL);
        assert!(inner.key_identifier("south").is_err());
        test_hooks::clear();

        assert_eq!(inner.key_identifier("north").unwrap(), 1);
        assert!(inner.key_identifier("east").is_err());

        // The half-written row is not silently repaired or renumbered.
        let dictionary_dir = dir.join("dictionary");
        let path = dictionary_dir.join("station");
        assert!(DictionaryState::load("station", &path, &dictionary_dir, &dir, true).is_err());
    }

    #[test]
    fn corrupted_file_is_not_published() {
        let dir = temp_dir("corrupted_load");
        let dictionary_dir = dir.join("dictionary");
        std::fs::create_dir_all(&dictionary_dir).unwrap();
        let path = dictionary_dir.join("station");
        std::fs::write(&path, b"north,1\nsouth,3\n").unwrap();
        assert!(DictionaryState::load("station", &path, &dictionary_dir, &dir, true).is_err());
    }

    #[test]
    fn invalidate_releases_state_and_closes_every_handle() {
        let dir = temp_dir("invalidate");
        let inner = Arc::new(load_inner("station", &dir));
        assert_eq!(inner.key_identifier("north").unwrap(), 1);

        inner.invalidate();
        assert!(inner.key_identifier("north").is_err());
        assert!(inner.list_keys().is_err());

        // Invalidation is idempotent.
        inner.invalidate();
        assert!(inner.key_identifier("north").is_err());
    }

    #[test]
    fn invalidate_recovers_poisoned_lock() {
        let dir = temp_dir("poison");
        let inner = Arc::new(load_inner("station", &dir));
        assert_eq!(inner.key_identifier("north").unwrap(), 1);

        let poisoned = Arc::clone(&inner);
        let joined = std::thread::spawn(move || {
            let _guard = poisoned.state.write().unwrap();
            panic!("poison dictionary lock");
        })
        .join();
        assert!(joined.is_err(), "writer thread must have panicked");

        // Invalidation must still clear state and close handles despite poison.
        inner.invalidate();
        assert!(inner.key_identifier("north").is_err());
    }
}

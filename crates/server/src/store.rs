//! One serialized authority per resource over an in-memory record map, with
//! optional file persistence. Development and test backend only: no
//! replication, and durability is a single local file per resource.
//!
//! File I/O runs inside `tokio::task::block_in_place`, so a slow disk never
//! stalls other tasks on the same worker thread. The authority's records lock
//! stays held across the write, which keeps commits serialized per resource and
//! ordered before they become visible.
use pintle_core::Transaction;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use tokio::sync::watch;

pub type Records = BTreeMap<String, String>;

/// Held wait subscriptions per authority, matching the Worker adapter.
const MAX_SUBSCRIBERS: usize = 16;
/// Path segment length for encoded authority names; below common filename limits.
const SEGMENT: usize = 200;

/// Buffered writes over the committed records. Dropped unapplied on error.
pub struct Tx<'a> {
    base: &'a Records,
    writes: Records,
}
impl Tx<'_> {
    /// Whether the authority has any state, committed or in this transaction.
    pub fn has_records(&self) -> bool {
        !self.base.is_empty() || !self.writes.is_empty()
    }
}
impl Transaction for Tx<'_> {
    fn get(&self, key: &str) -> Result<Option<String>, String> {
        Ok(self.writes.get(key).or_else(|| self.base.get(key)).cloned())
    }
    fn put(&mut self, key: &str, value: &str) -> Result<(), String> {
        self.writes.insert(key.into(), value.into());
        Ok(())
    }
}

/// The authority's single pending timer and the delay it was armed with.
pub struct Timer {
    // Read by tests to check which schedule won.
    #[cfg_attr(not(test), allow(dead_code))]
    delay: u64,
    task: tokio::task::JoinHandle<()>,
}
impl Timer {
    pub fn new(delay: u64, task: tokio::task::JoinHandle<()>) -> Self {
        Self { delay, task }
    }
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn delay(&self) -> u64 {
        self.delay
    }
}
/// Replace the timer in a locked slot, aborting the one it displaces.
pub fn replace_timer(slot: &mut Option<Timer>, next: Option<Timer>) {
    if let Some(old) = std::mem::replace(slot, next) {
        old.task.abort();
    }
}

pub struct Authority {
    records: Mutex<Records>,
    /// State directory and this authority's file inside it; `None` in memory mode.
    path: Option<(PathBuf, PathBuf)>,
    changed: watch::Sender<u64>,
    subscribers: AtomicUsize,
    timer: Mutex<Option<Timer>>,
    /// Random diagnostic marker for metrics, made on first use.
    instance: OnceLock<String>,
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Committed records change only by whole-map assignment after persistence,
    // so a panic inside a transition never leaves a partial state behind.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
impl Authority {
    pub(crate) fn load(path: Option<(PathBuf, PathBuf)>) -> Result<Self, String> {
        let records = match &path {
            Some((_, p)) => tokio::task::block_in_place(|| match std::fs::read_to_string(p) {
                Ok(raw) => serde_json::from_str(&raw).map_err(|e| e.to_string()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Records::new()),
                Err(e) => Err(e.to_string()),
            })?,
            None => Records::new(),
        };
        Ok(Self {
            records: Mutex::new(records),
            path,
            changed: watch::channel(0).0,
            subscribers: AtomicUsize::new(0),
            timer: Mutex::new(None),
            instance: OnceLock::new(),
        })
    }
    /// Run one synchronous transition. It commits every write or none: writes
    /// are buffered, persisted when a state directory is configured, and only
    /// then become visible. `notify` wakes held waiters afterwards.
    pub fn transact<T>(
        &self,
        notify: bool,
        f: impl FnOnce(&mut Tx<'_>) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut records = lock(&self.records);
        let mut tx = Tx {
            base: &records,
            writes: Records::new(),
        };
        let out = f(&mut tx)?;
        let writes = tx.writes;
        if !writes.is_empty() {
            let mut next = records.clone();
            next.extend(writes);
            if let Some((root, path)) = &self.path {
                tokio::task::block_in_place(|| persist(root, path, &next))?;
            }
            *records = next;
        }
        drop(records);
        if notify {
            self.changed.send_modify(|v| *v = v.wrapping_add(1));
        }
        Ok(out)
    }
    /// Read-only view for scheduling decisions.
    pub fn read<T>(&self, f: impl FnOnce(&Tx<'_>) -> Result<T, String>) -> Result<T, String> {
        let records = lock(&self.records);
        f(&Tx {
            base: &records,
            writes: Records::new(),
        })
    }
    /// Register interest before the transaction that might enqueue a wait, so a
    /// change committed in between is still observed.
    pub fn subscribe(self: &Arc<Self>) -> Option<Subscription> {
        let mut n = self.subscribers.load(Ordering::Acquire);
        loop {
            if n >= MAX_SUBSCRIBERS {
                return None;
            }
            match self
                .subscribers
                .compare_exchange(n, n + 1, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(current) => n = current,
            }
        }
        Some(Subscription {
            receiver: self.changed.subscribe(),
            authority: self.clone(),
        })
    }
    /// This in-memory authority's diagnostic marker. A reload after eviction or a
    /// restart gets a new one, as a reconstructed Durable Object does.
    pub fn instance(&self, make: impl FnOnce() -> String) -> &str {
        self.instance.get_or_init(make)
    }
    /// Lock the timer slot. Lock order: take this BEFORE the records lock
    /// (`read`/`transact`), never while holding it.
    pub fn timer_slot(&self) -> MutexGuard<'_, Option<Timer>> {
        lock(&self.timer)
    }
}

/// Take an exclusive advisory lock on a state directory for this process's
/// lifetime. A second server on the same directory would be a second deciding
/// authority for every resource in it, so it must refuse to start.
pub fn lock_dir(dir: &Path) -> Result<std::fs::File, String> {
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(".lock"))
        .map_err(|e| e.to_string())?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(format!(
            "state directory {} is locked by another pintle-server",
            dir.display()
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(e.to_string()),
    }
}

pub struct Subscription {
    receiver: watch::Receiver<u64>,
    authority: Arc<Authority>,
}
impl Subscription {
    /// Resolves after any later notifying transaction. A hint, never ownership.
    pub async fn changed(&mut self) {
        if self.receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.authority.subscribers.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Durably replace `path` with `records`: write a temporary file, sync it,
/// rename it over the old file, then sync the directory so the rename itself
/// survives a crash. Directories created for a new authority are synced up to
/// the state root, so their entries survive too.
fn persist(root: &Path, path: &Path, records: &Records) -> Result<(), String> {
    use std::io::Write;
    let parent = path.parent().ok_or("invalid state path")?;
    let created = !parent.exists();
    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
    file.write_all(
        serde_json::to_string(records)
            .map_err(|e| e.to_string())?
            .as_bytes(),
    )
    .map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    sync_dir(parent)?;
    if created {
        let mut dir = parent;
        while dir != root {
            dir = dir.parent().ok_or("state path outside root")?;
            sync_dir(dir)?;
        }
    }
    Ok(())
}
fn sync_dir(dir: &Path) -> Result<(), String> {
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| e.to_string())
}

/// Authority names map to files by hex encoding, split into path segments.
/// The mapping is injective, so distinct resources never share a file.
fn encode(name: &str) -> PathBuf {
    let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    let chunks: Vec<&str> = hex
        .as_bytes()
        .chunks(SEGMENT)
        .map(|c| std::str::from_utf8(c).expect("hex is ASCII"))
        .collect();
    let (last, dirs) = chunks.split_last().expect("names are non-empty");
    let mut path: PathBuf = dirs.iter().collect();
    path.push(format!("{last}.json"));
    path
}
fn decode(relative: &Path) -> Option<String> {
    let mut hex = String::new();
    for part in relative.iter() {
        hex.push_str(part.to_str()?.trim_end_matches(".json"));
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

pub struct Authorities {
    dir: Option<PathBuf>,
    map: Mutex<HashMap<String, Arc<Authority>>>,
}
impl Authorities {
    pub fn new(dir: Option<PathBuf>) -> Self {
        Self {
            dir,
            map: Mutex::new(HashMap::new()),
        }
    }
    pub fn get(&self, name: &str) -> Result<Arc<Authority>, String> {
        let mut map = lock(&self.map);
        if let Some(a) = map.get(name) {
            return Ok(a.clone());
        }
        let path = self.dir.as_ref().map(|d| (d.clone(), d.join(encode(name))));
        let authority = Arc::new(Authority::load(path)?);
        map.insert(name.into(), authority.clone());
        Ok(authority)
    }
    /// Drop idle authorities from memory; they reload from disk on next use.
    ///
    /// An authority is idle when the map holds the only reference. Requests,
    /// pending timer tasks and wait subscriptions each hold their own `Arc`, so
    /// none of them can be in progress. New references are only taken from the
    /// map under its lock, which this holds, so none can appear while it checks.
    /// Every commit is on disk before it becomes visible, so nothing is lost.
    /// Memory mode never evicts: its state exists nowhere else.
    pub fn evict_idle(&self) -> usize {
        if self.dir.is_none() {
            return 0;
        }
        let mut map = lock(&self.map);
        let before = map.len();
        map.retain(|_, a| Arc::strong_count(a) > 1);
        before - map.len()
    }
    #[cfg(test)]
    fn resident(&self) -> usize {
        lock(&self.map).len()
    }
    /// Names of every persisted authority, so timers resume after a restart.
    pub fn persisted(&self) -> Result<Vec<String>, String> {
        let Some(dir) = &self.dir else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        let mut stack = vec![dir.clone()];
        while let Some(current) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&current) else {
                continue;
            };
            for entry in entries {
                let path = entry.map_err(|e| e.to_string())?.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|e| e == "json") {
                    let relative = path.strip_prefix(dir).map_err(|e| e.to_string())?;
                    names.push(decode(relative).ok_or("undecodable state file")?);
                }
            }
        }
        Ok(names)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_through_paths() {
        for name in [
            r#"["t","n","mutex-v1","k"]"#.to_string(),
            format!(r#"["t","n","mutex-v1","{}"]"#, "é".repeat(64)),
        ] {
            let path = encode(&name);
            assert!(path.iter().all(|p| p.len() <= SEGMENT + 5));
            assert_eq!(decode(&path).as_deref(), Some(name.as_str()));
        }
    }

    #[test]
    fn state_directory_lock_is_exclusive() {
        let dir = std::env::temp_dir().join(format!(
            "pintle-lock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let first = lock_dir(&dir).unwrap();
        let second = lock_dir(&dir).unwrap_err();
        assert!(
            second.contains("locked by another pintle-server"),
            "{second}"
        );
        drop(first);
        drop(lock_dir(&dir).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn temp_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "pintle-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn idle_authorities_are_evicted_and_reloaded() {
        let dir = temp_dir("evict");
        let authorities = Authorities::new(Some(dir.clone()));
        // A long name spans several directory segments, all created on demand.
        let name = format!(r#"["t","n","mutex-v1","{}"]"#, "k".repeat(200));
        let a = authorities.get(&name).unwrap();
        a.transact(false, |tx| tx.put("fence", "7")).unwrap();
        let held = authorities.get(&name).unwrap();
        drop(a);
        assert_eq!(
            authorities.evict_idle(),
            0,
            "a held authority stays resident"
        );
        drop(held);
        assert_eq!(authorities.evict_idle(), 1);
        assert_eq!(authorities.resident(), 0);
        let reloaded = authorities.get(&name).unwrap();
        reloaded
            .read(|tx| {
                assert_eq!(tx.get("fence")?.as_deref(), Some("7"));
                Ok(())
            })
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn memory_only_authorities_are_never_evicted() {
        let authorities = Authorities::new(None);
        let a = authorities.get("resource").unwrap();
        a.transact(false, |tx| tx.put("fence", "1")).unwrap();
        drop(a);
        assert_eq!(authorities.evict_idle(), 0);
        authorities
            .get("resource")
            .unwrap()
            .read(|tx| {
                assert_eq!(tx.get("fence")?.as_deref(), Some("1"));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn failed_transitions_change_nothing() {
        let a = Authority::load(None).unwrap();
        a.transact(false, |tx| tx.put("k", "1")).unwrap();
        let err = a.transact(false, |tx| {
            tx.put("k", "2")?;
            tx.put("other", "x")?;
            Err::<(), _>("injected".to_string())
        });
        assert!(err.is_err());
        a.read(|tx| {
            assert_eq!(tx.get("k")?.as_deref(), Some("1"));
            assert_eq!(tx.get("other")?, None);
            Ok(())
        })
        .unwrap();
    }
}

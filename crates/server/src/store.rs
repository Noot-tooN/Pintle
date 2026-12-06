//! One serialized authority per resource over an in-memory record map, with
//! optional file persistence. Development and test backend only: no
//! replication, and durability is a single local file per resource.
use pintle_core::Transaction;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
impl Transaction for Tx<'_> {
    fn get(&self, key: &str) -> Result<Option<String>, String> {
        Ok(self.writes.get(key).or_else(|| self.base.get(key)).cloned())
    }
    fn put(&mut self, key: &str, value: &str) -> Result<(), String> {
        self.writes.insert(key.into(), value.into());
        Ok(())
    }
}

pub struct Authority {
    records: Mutex<Records>,
    path: Option<PathBuf>,
    changed: watch::Sender<u64>,
    subscribers: AtomicUsize,
    timer: Mutex<Option<tokio::task::JoinHandle<()>>>,
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Committed records change only by whole-map assignment after persistence,
    // so a panic inside a transition never leaves a partial state behind.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
impl Authority {
    fn load(path: Option<PathBuf>) -> Result<Self, String> {
        let records = match &path {
            Some(p) if p.exists() => {
                let raw = std::fs::read_to_string(p).map_err(|e| e.to_string())?;
                serde_json::from_str(&raw).map_err(|e| e.to_string())?
            }
            _ => Records::new(),
        };
        Ok(Self {
            records: Mutex::new(records),
            path,
            changed: watch::channel(0).0,
            subscribers: AtomicUsize::new(0),
            timer: Mutex::new(None),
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
            if let Some(path) = &self.path {
                persist(path, &next)?;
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
    /// Replace the pending timer. `None` cancels it.
    pub fn set_timer(&self, task: Option<tokio::task::JoinHandle<()>>) {
        if let Some(old) = std::mem::replace(&mut *lock(&self.timer), task) {
            old.abort();
        }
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

fn persist(path: &Path, records: &Records) -> Result<(), String> {
    use std::io::Write;
    let parent = path.parent().ok_or("invalid state path")?;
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
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())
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
        let path = self.dir.as_ref().map(|d| d.join(encode(name)));
        let authority = Arc::new(Authority::load(path)?);
        map.insert(name.into(), authority.clone());
        Ok(authority)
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

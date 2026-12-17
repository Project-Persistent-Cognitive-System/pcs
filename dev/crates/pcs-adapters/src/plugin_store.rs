//! Host-bound, opaque plugin checkpoints. This sidecar never opens the PCS database.
//! Conversation and media records belong in their security-labelled stores.
use std::{
    fs,
    io::{Cursor, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use pcs_core::{
    error::PcsError,
    future::BoxFuture,
    plugin::{valid_plugin_id, PluginSnapshot, PluginStorage, MAX_SNAPSHOT_BYTES},
};
use rusqlite::{params, Connection, OpenFlags, TransactionBehavior};
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

const APPLICATION: i32 = 0x5043_5350; // PCSP
const FORMAT: i32 = 1;

#[derive(Clone)]
pub struct PluginStore {
    path: PathBuf,
    id: String,
    schema_version: u32,
    cancel: CancellationToken,
    access: Arc<Semaphore>,
}

enum Request {
    Open,
    Load,
    Save(u64, Option<Value>),
}

fn storage(_: impl std::fmt::Display) -> PcsError {
    // SQLite errors can carry local paths or values. Do not echo them to a plugin.
    PcsError::Storage("plugin snapshot store unavailable".into())
}

pub(crate) fn check_path(path: &Path) -> Result<(), PcsError> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        let metadata = match fs::symlink_metadata(file) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(storage(error)),
        };
        #[cfg(windows)]
        let redirected = {
            use std::os::windows::fs::MetadataExt;
            metadata.file_attributes() & 0x400 != 0
        };
        #[cfg(not(windows))]
        let redirected = metadata.file_type().is_symlink();
        if !metadata.is_file() || redirected {
            return Err(PcsError::Storage("unsafe plugin store path".into()));
        }
    }
    Ok(())
}

impl PluginStore {
    /// The host supplies the actual instance DB path, including its offline suffix.
    pub async fn open(
        database: &Path,
        plugin_id: &str,
        schema_version: u32,
        cancel: CancellationToken,
    ) -> Result<Self, PcsError> {
        if !database.is_absolute()
            || database.file_name().is_none()
            || !valid_plugin_id(plugin_id)
            || schema_version == 0
        {
            return Err(PcsError::Config("invalid plugin storage binding".into()));
        }
        let mut name = database.as_os_str().to_owned();
        name.push(".plugins.sqlite3");
        let store = Self {
            path: name.into(),
            id: plugin_id.to_owned(),
            schema_version,
            cancel,
            access: Arc::new(Semaphore::new(1)),
        };
        store.submit(Request::Open).await?;
        Ok(store)
    }

    /// Cancel the host token first. The permit stays with the blocking operation
    /// even when its async caller is dropped before SQLite finishes.
    pub async fn drain(&self) -> Result<(), PcsError> {
        let _guard = self.access.acquire().await.map_err(storage)?;
        Ok(())
    }

    fn active(&self) -> Result<(), PcsError> {
        if self.cancel.is_cancelled() {
            return Err(PcsError::Cancelled("plugin storage revoked".into()));
        }
        Ok(())
    }

    async fn submit(&self, request: Request) -> Result<PluginSnapshot, PcsError> {
        let access = tokio::select! {
            biased;
            () = self.cancel.cancelled() => return Err(PcsError::Cancelled("plugin storage revoked".into())),
            permit = self.access.clone().acquire_owned() => permit.map_err(storage)?,
        };
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = access;
            store.execute(request)
        })
        .await
        .map_err(storage)?
    }

    fn execute(&self, request: Request) -> Result<PluginSnapshot, PcsError> {
        self.active()?;
        check_path(&self.path)?;
        let opening = matches!(request, Request::Open);
        if opening {
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&self.path) {
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(storage(e)),
            }
        }
        // BEGIN IMMEDIATE can allocate page 1 even for an empty file. Only
        // adopt an empty file, then check the format under the writer lock.
        let empty = opening && fs::metadata(&self.path).map_err(storage)?.len() == 0;
        let reading = matches!(request, Request::Load);
        let flags = if reading {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        };
        let mut conn =
            Connection::open_with_flags(&self.path, flags | OpenFlags::SQLITE_OPEN_NOFOLLOW)
                .map_err(storage)?;
        conn.busy_timeout(Duration::from_secs(2)).map_err(storage)?;
        conn.pragma_update(None, "trusted_schema", false)
            .map_err(storage)?;
        let behavior = if reading {
            TransactionBehavior::Deferred
        } else {
            TransactionBehavior::Immediate
        };
        let tx = conn.transaction_with_behavior(behavior).map_err(storage)?;
        self.active()?;
        let app: i32 = tx
            .pragma_query_value(None, "application_id", |r| r.get(0))
            .map_err(storage)?;
        let format: i32 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(storage)?;
        if empty && app == 0 && format == 0 {
            tx.execute_batch(
                "CREATE TABLE snapshots (
                plugin_id TEXT PRIMARY KEY,
                schema_version INTEGER NOT NULL CHECK (schema_version > 0),
                revision INTEGER NOT NULL CHECK (revision >= 0),
                payload BLOB
            ) STRICT, WITHOUT ROWID;",
            )
            .map_err(storage)?;
            tx.pragma_update(None, "application_id", APPLICATION)
                .map_err(storage)?;
            tx.pragma_update(None, "user_version", FORMAT)
                .map_err(storage)?;
        } else if (app, format) != (APPLICATION, FORMAT) {
            return Err(PcsError::Storage("incompatible plugin store format".into()));
        }
        if opening {
            tx.execute(
                "INSERT INTO snapshots(plugin_id, schema_version, revision) VALUES (?1, ?2, 0)
                ON CONFLICT(plugin_id) DO NOTHING",
                params![self.id, self.schema_version],
            )
            .map_err(storage)?;
        }
        let snapshot = match request {
            Request::Open | Request::Load => self.read(&tx)?,
            Request::Save(expected, value) => self.save(&tx, expected, value)?,
        };
        self.active()?;
        tx.commit().map_err(storage)?;
        Ok(snapshot)
    }

    fn read(&self, conn: &Connection) -> Result<PluginSnapshot, PcsError> {
        let (schema, revision, raw): (u32, u64, Option<Vec<u8>>) = conn
            .query_row(
                "SELECT schema_version,revision,payload FROM snapshots
             WHERE plugin_id=?1 AND (payload IS NULL OR length(payload)<=?2)",
                params![self.id, MAX_SNAPSHOT_BYTES],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(storage)?;
        if schema != self.schema_version {
            return Err(PcsError::Config(
                "incompatible plugin snapshot schema".into(),
            ));
        }
        let value = raw
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(storage)?;
        Ok(PluginSnapshot { revision, value })
    }

    fn save(
        &self,
        conn: &Connection,
        expected: u64,
        value: Option<Value>,
    ) -> Result<PluginSnapshot, PcsError> {
        let revision = expected
            .checked_add(1)
            .filter(|n| i64::try_from(*n).is_ok())
            .ok_or_else(|| PcsError::Storage("plugin revision exhausted".into()))?;
        let bytes = value.as_ref().map(encode).transpose()?;
        // Clearing is a versioned tombstone. Never delete the row and reset its revision.
        let changed = conn
            .execute(
                "UPDATE snapshots SET revision=?1,payload=?2
            WHERE plugin_id=?3 AND schema_version=?4 AND revision=?5",
                params![revision, bytes, self.id, self.schema_version, expected],
            )
            .map_err(storage)?;
        if changed != 1 {
            return Err(PcsError::Storage(
                "plugin snapshot revision conflict".into(),
            ));
        }
        // Decode with the same limits as a subsequent load. Any failure rolls
        // the transaction back, including a JSON value nested too deeply.
        self.read(conn)
    }
}

fn encode(value: &Value) -> Result<Vec<u8>, PcsError> {
    let mut bytes = vec![0; MAX_SNAPSHOT_BYTES];
    let mut writer = Cursor::new(bytes.as_mut_slice());
    serde_json::to_writer(&mut writer, value)
        .map_err(|_| PcsError::Storage("plugin snapshot exceeds byte limit".into()))?;
    let end = writer.position() as usize;
    bytes.truncate(end);
    Ok(bytes)
}

impl PluginStorage for PluginStore {
    fn load(&self) -> BoxFuture<'_, Result<PluginSnapshot, PcsError>> {
        Box::pin(self.submit(Request::Load))
    }

    fn compare_exchange(
        &self,
        expected: u64,
        value: Option<Value>,
    ) -> BoxFuture<'_, Result<PluginSnapshot, PcsError>> {
        Box::pin(self.submit(Request::Save(expected, value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    async fn open(db: &Path, id: &str) -> Result<PluginStore, PcsError> {
        PluginStore::open(db, id, 2, CancellationToken::new()).await
    }

    #[tokio::test]
    async fn namespaces_follow_host_instance_and_preserve_schema() -> TestResult {
        let dir = tempdir()?;
        let db = dir.path().join("pcs.db");
        fs::write(&db, b"host database sentinel")?;
        let initial = PluginSnapshot {
            revision: 0,
            value: None,
        };
        let store = open(&db, "audio").await?;
        assert!(dir.path().join("pcs.db.plugins.sqlite3").is_file());
        assert_eq!(store.load().await?, initial);
        let saved = store
            .compare_exchange(0, Some(json!({"offset": 7})))
            .await?;
        assert_eq!(saved.revision, 1);
        drop(store);
        let other = open(&db, "video").await?;
        let offline = open(&dir.path().join("pcs.db.offline"), "audio").await?;
        assert_eq!(other.load().await?, initial);
        assert_eq!(offline.load().await?, initial);
        for schema in [1, 3] {
            assert!(matches!(
                PluginStore::open(&db, "audio", schema, CancellationToken::new()).await,
                Err(PcsError::Config(_))
            ));
        }
        assert_eq!(open(&db, "audio").await?.load().await?, saved);
        assert_eq!(fs::read(db)?, b"host database sentinel");
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_cas_and_clear_reject_stale_writes_across_restarts() -> TestResult {
        let dir = tempdir()?;
        let db = dir.path().join("pcs.db");
        let (a, b) = tokio::join!(open(&db, "game"), open(&db, "game"));
        let (a, b) = (a?, b?);
        let (first, second) = tokio::join!(
            a.compare_exchange(0, Some(json!(1))),
            b.compare_exchange(0, Some(json!(2)))
        );
        assert_ne!(first.is_ok(), second.is_ok());
        let (saved, conflict) = match first {
            Ok(saved) => (saved, second.expect_err("stale write")),
            Err(conflict) => (second?, conflict),
        };
        assert!(matches!(conflict, PcsError::Storage(msg) if msg.contains("conflict")));
        assert_eq!(saved.revision, 1);
        assert_eq!(a.load().await?, saved);
        assert_eq!(b.compare_exchange(1, Some(Value::Null)).await?.revision, 2);
        assert_eq!(a.load().await?.value, Some(Value::Null));
        let cleared = a.compare_exchange(2, None).await?;
        assert_eq!(
            cleared,
            PluginSnapshot {
                revision: 3,
                value: None
            }
        );
        drop((a, b));
        let reopened = open(&db, "game").await?;
        for stale in [0, 1, 2, i64::MAX as u64, u64::MAX] {
            assert!(reopened
                .compare_exchange(stale, Some(json!(42)))
                .await
                .is_err());
        }
        assert_eq!(reopened.load().await?, cleared);
        assert_eq!(reopened.compare_exchange(3, None).await?.revision, 4);
        Ok(())
    }

    #[tokio::test]
    async fn limit_is_on_serialized_bytes_and_errors_do_not_echo_content() -> TestResult {
        let dir = tempdir()?;
        let store = open(&dir.path().join("pcs.db"), "settings").await?;
        let value = Value::String("x".repeat(MAX_SNAPSHOT_BYTES - 2));
        let saved = store.compare_exchange(0, Some(value)).await?;
        let too_big = Value::String(format!("sensitive{}", "\n".repeat(MAX_SNAPSHOT_BYTES / 2)));
        let err = store
            .compare_exchange(1, Some(too_big))
            .await
            .expect_err("over limit");
        assert!(!err.to_string().contains("sensitive"));
        let nested = (0..130).fold(Value::Null, |v, _| Value::Array(vec![v]));
        assert!(store.compare_exchange(1, Some(nested)).await.is_err());
        assert_eq!(store.load().await?, saved);
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_revokes_clones_and_queued_access() -> TestResult {
        let dir = tempdir()?;
        let db = dir.path().join("pcs.db");
        let cancel = CancellationToken::new();
        let store = PluginStore::open(&db, "device", 2, cancel.clone()).await?;
        let held = store.access.acquire().await?;
        let old = store.clone();
        let pending = tokio::spawn(async move { old.compare_exchange(0, Some(json!(9))).await });
        tokio::task::yield_now().await;
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), pending).await??;
        assert!(matches!(result, Err(PcsError::Cancelled(_))));
        drop(held);
        store.drain().await?;
        assert!(matches!(store.load().await, Err(PcsError::Cancelled(_))));
        assert!(matches!(
            store.compare_exchange(0, None).await,
            Err(PcsError::Cancelled(_))
        ));
        assert_eq!(open(&db, "device").await?.load().await?.revision, 0);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_bindings_and_unsafe_sidecars_fail_closed() -> TestResult {
        let dir = tempdir()?;
        let db = dir.path().join("pcs.db");
        let path = dir.path().join("pcs.db.plugins.sqlite3");
        assert!(open(Path::new("relative.db"), "device").await.is_err());
        assert!(open(&db, "../bad").await.is_err());
        assert!(
            PluginStore::open(&db, "device", 0, CancellationToken::new())
                .await
                .is_err()
        );
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(PluginStore::open(&db, "device", 2, cancel).await.is_err());
        assert!(!path.exists());
        fs::create_dir(&path)?;
        assert!(open(&db, "device").await.is_err());
        fs::remove_dir(&path)?;
        let foreign = path.clone();
        tokio::task::spawn_blocking(move || {
            Connection::open(foreign)?.execute_batch(
                "CREATE TABLE unrelated(data TEXT); INSERT INTO unrelated VALUES ('sentinel');",
            )
        })
        .await??;
        let before = fs::read(&path)?;
        assert!(open(&db, "device").await.is_err());
        assert_eq!(fs::read(path)?, before);
        Ok(())
    }

    #[tokio::test]
    async fn an_existing_handle_cannot_write_to_a_newer_format() -> TestResult {
        let dir = tempdir()?;
        let db = dir.path().join("pcs.db");
        let store = open(&db, "device").await?;
        let path = store.path.clone();
        tokio::task::spawn_blocking(move || {
            Connection::open(path)?.pragma_update(None, "user_version", FORMAT + 1)
        })
        .await??;
        assert!(store.load().await.is_err());
        assert!(store.compare_exchange(0, None).await.is_err());
        assert!(open(&db, "device").await.is_err());
        Ok(())
    }
}

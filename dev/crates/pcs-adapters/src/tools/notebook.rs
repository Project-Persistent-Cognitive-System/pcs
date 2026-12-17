//! Local labeled commitments in the shared SQLite WAL database.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use pcs_core::{
    clock::{TimeSource, UnixMs},
    error::{AccessError, PcsError, SecurityError},
    future::BoxFuture,
    ports::{ToolCallScope, ToolHandler},
    schema::{ToolDescriptor, ToolOutput},
    security::{ConfidentialityScope, IntegrityLevel, SecurityLabel},
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS notebook_entries (
    entry_id             TEXT PRIMARY KEY,
    title                TEXT NOT NULL,
    body                 TEXT NOT NULL,
    status               TEXT NOT NULL,
    integrity_level      INTEGER NOT NULL,
    confidentiality_json TEXT NOT NULL,
    due_unix_ms          INTEGER,
    updated_unix_ms      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS notebook_reminders (
    entry_id         TEXT PRIMARY KEY NOT NULL REFERENCES notebook_entries(entry_id) ON DELETE CASCADE,
    reminded_unix_ms INTEGER NOT NULL
);
CREATE TRIGGER IF NOT EXISTS notebook_reset_reminder
AFTER UPDATE OF due_unix_ms, status ON notebook_entries
WHEN OLD.due_unix_ms IS NOT NEW.due_unix_ms
  OR (OLD.status <> 'pending' AND NEW.status = 'pending')
BEGIN
    DELETE FROM notebook_reminders WHERE entry_id = NEW.entry_id;
END;";

const SELECT_COLUMNS: &str = "entry_id, title, body, status, due_unix_ms, updated_unix_ms, integrity_level, confidentiality_json";
const MIN_INTEGRITY: IntegrityLevel = IntegrityLevel::TrustedPeer;

#[derive(Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum NoteStatus {
    Pending,
    Done,
    Archived,
}

impl NoteStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Done => "done",
            Self::Archived => "archived",
        }
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum NoteArgs {
    Add {
        title: String,
        #[serde(default)]
        body: String,
        due_unix_ms: Option<i64>,
    },
    List {
        limit: Option<u32>,
    },
    SetStatus {
        #[schemars(with = "String")]
        entry_id: Uuid,
        status: NoteStatus,
    },
}

#[derive(Serialize)]
struct Note {
    entry_id: String,
    title: String,
    body: String,
    status: String,
    due_unix_ms: Option<i64>,
    updated_unix_ms: i64,
    #[serde(skip)]
    label: SecurityLabel,
}

pub struct NotebookTool {
    path: PathBuf,
    clock: Arc<dyn TimeSource>,
    access: Arc<Semaphore>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct DueNotebookAlert {
    pub entry_id: String,
    pub title: String,
    pub body: String,
    pub due_unix_ms: i64,
    pub label: SecurityLabel,
}

impl NotebookTool {
    pub async fn open(
        path: impl Into<PathBuf>,
        clock: Arc<dyn TimeSource>,
    ) -> Result<Self, PcsError> {
        let path = path.into();
        let initialize = path.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = connect(
                &initialize,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
            )?;
            let mode: String = conn
                .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
                .map_err(storage)?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(storage("notebook database did not enter WAL mode"));
            }
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(storage)?;
            tx.execute_batch(SCHEMA).map_err(storage)?;
            tx.commit().map_err(storage)
        })
        .await
        .map_err(storage)??;
        Ok(Self {
            path,
            clock,
            access: Arc::new(Semaphore::new(1)),
        })
    }

    /// Wait for a cancelled caller's already admitted SQLite operation to exit.
    /// The host stops tool admission before draining this handle.
    pub async fn drain(&self) -> Result<(), PcsError> {
        let _permit = self.access.acquire().await.map_err(storage)?;
        Ok(())
    }

    /// Claim each pending due date once, preserving the persisted security label.
    /// The host must use that label when selecting an arena and routing the alert.
    pub async fn claim_due_entries(&self, now: UnixMs) -> Result<Vec<DueNotebookAlert>, PcsError> {
        let permit = self.access.clone().acquire_owned().await.map_err(storage)?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut conn = connect(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(storage)?;
            let alerts = {
                let mut statement = tx.prepare(
                    "SELECT entry_id, title, body, due_unix_ms, integrity_level, confidentiality_json
                     FROM notebook_entries
                     WHERE status = 'pending' AND due_unix_ms IS NOT NULL AND due_unix_ms <= ?1
                       AND NOT EXISTS (
                           SELECT 1 FROM notebook_reminders
                           WHERE notebook_reminders.entry_id = notebook_entries.entry_id
                       )
                     ORDER BY due_unix_ms, entry_id",
                ).map_err(storage)?;
                let rows = statement.query_map([now.0], |row| {
                    Ok(DueNotebookAlert {
                        entry_id: row.get(0)?,
                        title: row.get(1)?,
                        body: row.get(2)?,
                        due_unix_ms: row.get(3)?,
                        label: read_label(row, 4, 5)?,
                    })
                }).map_err(storage)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(storage)?
            };
            {
                let mut mark = tx.prepare(
                    "INSERT INTO notebook_reminders (entry_id, reminded_unix_ms) VALUES (?1, ?2)",
                ).map_err(storage)?;
                for alert in &alerts {
                    mark.execute(params![alert.entry_id, now.0]).map_err(storage)?;
                }
            }
            tx.commit().map_err(storage)?;
            Ok(alerts)
        })
        .await
        .map_err(storage)?
    }
}

impl ToolHandler for NotebookTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: "notebook".into(),
            description: "List, add or update. Optional due_unix_ms must be in the future.".into(),
            parameters_schema: super::arguments_schema::<NoteArgs>(),
            min_integrity: MIN_INTEGRITY,
        }
    }

    fn invoke(
        &self,
        args: Value,
        scope: ToolCallScope,
    ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
        Box::pin(async move {
            check_scope(&scope)?;
            let args =
                serde_json::from_value(args).map_err(|error| tool_error(error.to_string()))?;
            let cancel = scope.cancel_token.clone();
            let permit = tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(cancelled()),
                permit = self.access.clone().acquire_owned() => permit.map_err(storage)?,
            };
            let path = self.path.clone();
            let clock = self.clock.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                check_cancel(&scope.cancel_token)?;
                execute(
                    connect(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?,
                    args,
                    scope,
                    clock.as_ref(),
                )
            })
            .await
            .map_err(storage)?
        })
    }
}

fn check_scope(scope: &ToolCallScope) -> Result<(), PcsError> {
    if scope.caller_label.integrity < MIN_INTEGRITY {
        return Err(SecurityError::InsufficientIntegrity {
            caller: scope.caller_label.integrity,
            required: MIN_INTEGRITY,
        }
        .into());
    }
    if !scope.caller_label.can_flow_to(&scope.target_clearance) {
        return Err(SecurityError::ConfidentialityFlowBlocked.into());
    }
    check_cancel(&scope.cancel_token)
}

fn execute(
    mut conn: Connection,
    args: NoteArgs,
    scope: ToolCallScope,
    clock: &dyn TimeSource,
) -> Result<ToolOutput, PcsError> {
    let label = &scope.caller_label;
    if let NoteArgs::List { limit } = args {
        return list(&conn, &scope, limit.unwrap_or(16).clamp(1, 100));
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    check_cancel(&scope.cancel_token)?;
    // A deadline can expire while this writer waits for another transaction.
    // Apply this only when arming a timer, never when claiming existing ones.
    let now = clock.unix_now().0;
    let check_deadline = |due: Option<i64>| {
        if due.is_some_and(|at| at <= now) {
            return Err(tool_error("due_unix_ms must be in the future or omitted"));
        }
        Ok(())
    };
    let result = match args {
        NoteArgs::Add {
            title,
            body,
            due_unix_ms,
        } => {
            if title.trim().is_empty() || title.len() > 512 || body.len() > 8192 {
                return Err(tool_error(
                    "title must contain 1 to 512 bytes and body at most 8192 bytes",
                ));
            }
            check_deadline(due_unix_ms)?;
            let entry_id = Uuid::now_v7();
            let confidentiality = serde_json::to_string(&label.confidentiality).map_err(storage)?;
            tx.execute(
                "INSERT INTO notebook_entries VALUES (?1, ?2, ?3, 'pending', ?4, ?5, ?6, ?7)",
                params![
                    entry_id.to_string(),
                    title.trim(),
                    body,
                    label.integrity as i64,
                    confidentiality,
                    due_unix_ms,
                    now
                ],
            )
            .map_err(storage)?;
            ToolOutput {
                content: json!({"entry_id":entry_id,"status":"pending"}),
                label: label.clone(),
            }
        }
        NoteArgs::SetStatus { entry_id, status } => {
            let sql = format!("SELECT {SELECT_COLUMNS} FROM notebook_entries WHERE entry_id = ?1");
            let row = tx
                .query_row(&sql, [entry_id.to_string()], read_note)
                .optional()
                .map_err(storage)?
                .filter(|note| note.label.can_flow_to(&scope.target_clearance))
                .ok_or_else(|| AccessError::TargetNotFound(entry_id.to_string()))?;
            if label.integrity < row.label.integrity {
                return Err(SecurityError::InsufficientIntegrity {
                    caller: label.integrity,
                    required: row.label.integrity,
                }
                .into());
            }
            if matches!(status, NoteStatus::Pending) && row.status != status.as_str() {
                check_deadline(row.due_unix_ms)?;
            }
            let joined = label.combine(&row.label);
            let confidentiality =
                serde_json::to_string(&joined.confidentiality).map_err(storage)?;
            tx.execute("UPDATE notebook_entries SET status = ?1, integrity_level = ?2, confidentiality_json = ?3, updated_unix_ms = ?4 WHERE entry_id = ?5",
                params![status.as_str(), joined.integrity as i64, confidentiality, now, entry_id.to_string()]).map_err(storage)?;
            ToolOutput {
                content: json!({"entry_id":entry_id,"status":status}),
                label: joined,
            }
        }
        NoteArgs::List { .. } => return Err(storage("notebook list requires a reader")),
    };
    check_cancel(&scope.cancel_token)?;
    tx.commit().map_err(storage)?;
    Ok(result)
}

fn list(conn: &Connection, scope: &ToolCallScope, limit: u32) -> Result<ToolOutput, PcsError> {
    let public = serde_json::to_string(&ConfidentialityScope::Public).map_err(storage)?;
    let target = if scope.target_clearance == ConfidentialityScope::PrincipalPrivate {
        None
    } else {
        Some(serde_json::to_string(&scope.target_clearance).map_err(storage)?)
    };
    let sql = format!("SELECT {SELECT_COLUMNS} FROM notebook_entries
        WHERE (?1 IS NULL OR confidentiality_json IN (?1, ?2)) ORDER BY updated_unix_ms DESC, entry_id ASC LIMIT ?3");
    let mut statement = conn.prepare(&sql).map_err(storage)?;
    let rows = statement
        .query_map(params![target, public, limit], read_note)
        .map_err(storage)?;
    let mut notes = Vec::new();
    let mut label = scope.caller_label.clone();
    for note in rows {
        check_cancel(&scope.cancel_token)?;
        let note = note.map_err(storage)?;
        if note.label.can_flow_to(&scope.target_clearance) {
            label = label.combine(&note.label);
            notes.push(note);
        }
    }
    Ok(ToolOutput {
        content: json!({"entries":notes}),
        label,
    })
}

fn read_note(row: &Row<'_>) -> rusqlite::Result<Note> {
    Ok(Note {
        entry_id: row.get(0)?,
        title: row.get(1)?,
        body: row.get(2)?,
        status: row.get(3)?,
        due_unix_ms: row.get(4)?,
        updated_unix_ms: row.get(5)?,
        label: read_label(row, 6, 7)?,
    })
}

fn read_label(
    row: &Row<'_>,
    integrity_column: usize,
    confidentiality_column: usize,
) -> rusqlite::Result<SecurityLabel> {
    let integrity = match row.get::<_, i64>(integrity_column)? {
        0 => IntegrityLevel::UntrustedExternal,
        1 => IntegrityLevel::TrustedPeer,
        2 => IntegrityLevel::PrincipalVerified,
        other => {
            return Err(rusqlite::Error::IntegralValueOutOfRange(
                integrity_column,
                other,
            ))
        }
    };
    let confidentiality = serde_json::from_str(&row.get::<_, String>(confidentiality_column)?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                confidentiality_column,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    Ok(SecurityLabel {
        integrity,
        confidentiality,
    })
}

fn connect(path: &Path, flags: OpenFlags) -> Result<Connection, PcsError> {
    let conn = Connection::open_with_flags(path, flags).map_err(storage)?;
    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(storage)?;
    conn.pragma_update(None, "foreign_keys", true)
        .map_err(storage)?;
    Ok(conn)
}

fn storage(error: impl std::fmt::Display) -> PcsError {
    PcsError::Storage(format!("notebook: {error}"))
}

fn tool_error(reason: impl Into<String>) -> PcsError {
    PcsError::Tool {
        tool_id: "notebook".into(),
        reason: reason.into(),
    }
}

fn cancelled() -> PcsError {
    PcsError::Cancelled("notebook operation cancelled".into())
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), PcsError> {
    if cancel.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{clock::TokioWallClock, security::ArenaKey};

    struct TemporaryDb(PathBuf);

    impl Drop for TemporaryDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn claim_due_entries_is_atomic_persistent_and_preserves_labels(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let file = TemporaryDb(
            std::env::temp_dir().join(format!("pcs-notebook-{}.sqlite3", Uuid::new_v4())),
        );
        let conn = Connection::open(&file.0)?;
        conn.execute_batch(
            "CREATE TABLE notebook_entries (
                entry_id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL,
                status TEXT NOT NULL, integrity_level INTEGER NOT NULL,
                confidentiality_json TEXT NOT NULL, due_unix_ms INTEGER, updated_unix_ms INTEGER NOT NULL
            );",
        )?;
        let labels = [
            (
                "public",
                IntegrityLevel::PrincipalVerified,
                ConfidentialityScope::Public,
            ),
            (
                "group",
                IntegrityLevel::UntrustedExternal,
                ConfidentialityScope::ArenaScoped("group".into()),
            ),
            (
                "private",
                IntegrityLevel::TrustedPeer,
                ConfidentialityScope::PrincipalPrivate,
            ),
        ];
        let expected: Vec<_> = labels
            .into_iter()
            .enumerate()
            .map(|(n, (id, integrity, confidentiality))| DueNotebookAlert {
                entry_id: id.into(),
                title: format!("title {id}"),
                body: format!("body {id}"),
                due_unix_ms: 98 + n as i64,
                label: SecurityLabel {
                    integrity,
                    confidentiality,
                },
            })
            .collect();
        for alert in &expected {
            conn.execute(
                "INSERT INTO notebook_entries VALUES (?1, ?2, ?3, 'pending', ?4, ?5, ?6, 0)",
                params![
                    alert.entry_id,
                    alert.title,
                    alert.body,
                    alert.label.integrity as i64,
                    serde_json::to_string(&alert.label.confidentiality)?,
                    alert.due_unix_ms,
                ],
            )?;
        }
        for (id, status, due) in [
            ("future", "pending", Some(301)),
            ("not scheduled", "pending", None),
            ("completed", "done", Some(99)),
            ("archived", "archived", Some(99)),
        ] {
            conn.execute(
                "INSERT INTO notebook_entries VALUES (?1, ?1, '', ?2, 1, '\"Public\"', ?3, 0)",
                params![id, status, due],
            )?;
        }

        let clock = Arc::new(TokioWallClock::new());
        let notebook = NotebookTool::open(file.0.clone(), clock.clone()).await?;
        let another = NotebookTool::open(file.0.clone(), clock.clone()).await?;
        let (one, two) = tokio::join!(
            notebook.claim_due_entries(UnixMs(100)),
            another.claim_due_entries(UnixMs(100))
        );
        let (one, two) = (one?, two?);
        assert!((one == expected && two.is_empty()) || (one.is_empty() && two == expected));
        assert!(notebook.claim_due_entries(UnixMs(105)).await?.is_empty());
        let reminded_at: i64 = conn.query_row(
            "SELECT reminded_unix_ms FROM notebook_reminders WHERE entry_id = 'public'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(reminded_at, 100);
        drop((notebook, another));
        let reopened = NotebookTool::open(file.0.clone(), clock).await?;
        assert!(reopened.claim_due_entries(UnixMs(110)).await?.is_empty());

        conn.execute(
            "UPDATE notebook_entries SET due_unix_ms = 200 WHERE entry_id = 'private'",
            [],
        )?;
        assert!(reopened.claim_due_entries(UnixMs(199)).await?.is_empty());
        let rearmed = reopened.claim_due_entries(UnixMs(200)).await?;
        assert!(matches!(rearmed.as_slice(), [alert] if
            alert.entry_id == "private" && alert.due_unix_ms == 200 && alert.label == expected[2].label));
        assert!(reopened.claim_due_entries(UnixMs(205)).await?.is_empty());

        conn.execute(
            "UPDATE notebook_entries SET status = 'pending' WHERE entry_id = 'private'",
            [],
        )?;
        assert!(reopened.claim_due_entries(UnixMs(210)).await?.is_empty());
        conn.execute(
            "UPDATE notebook_entries SET status = 'done' WHERE entry_id = 'private'",
            [],
        )?;
        conn.execute(
            "UPDATE notebook_entries SET status = 'pending' WHERE entry_id = 'private'",
            [],
        )?;
        assert_eq!(reopened.claim_due_entries(UnixMs(220)).await?, rearmed);
        assert!(reopened.claim_due_entries(UnixMs(225)).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn claim_due_entries_rejects_invalid_labels_without_claiming_any_rows(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let file = TemporaryDb(
            std::env::temp_dir().join(format!("pcs-notebook-{}.sqlite3", Uuid::new_v4())),
        );
        let notebook = NotebookTool::open(file.0.clone(), Arc::new(TokioWallClock::new())).await?;
        let conn = Connection::open(&file.0)?;
        conn.execute_batch(
            "INSERT INTO notebook_entries VALUES
             ('first', 'first', '', 'pending', 1, '\"Public\"', 1, 0),
             ('second', 'second', '', 'pending', 3, '\"Public\"', 2, 0);",
        )?;
        assert!(matches!(
            notebook.claim_due_entries(UnixMs(2)).await,
            Err(PcsError::Storage(_))
        ));
        conn.execute("UPDATE notebook_entries SET integrity_level = 0, confidentiality_json = 'bad-json' WHERE entry_id = 'second'", [])?;
        assert!(matches!(
            notebook.claim_due_entries(UnixMs(2)).await,
            Err(PcsError::Storage(_))
        ));
        let count: i64 = conn.query_row("SELECT count(*) FROM notebook_reminders", [], |row| {
            row.get(0)
        })?;
        assert_eq!(count, 0);
        conn.execute("UPDATE notebook_entries SET confidentiality_json = '\"PrincipalPrivate\"' WHERE entry_id = 'second'", [])?;
        let alerts = notebook.claim_due_entries(UnixMs(2)).await?;
        assert_eq!(alerts.len(), 2);
        assert_eq!(
            alerts[1].label,
            SecurityLabel {
                integrity: IntegrityLevel::UntrustedExternal,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn new_timers_require_progress_even_after_a_write_wait_but_restore_can_be_overdue(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::clock::MonoMs;
        use std::sync::atomic::{AtomicI64, Ordering};
        struct Wall(AtomicI64);
        impl TimeSource for Wall {
            fn mono_now(&self) -> MonoMs {
                MonoMs(0)
            }
            fn unix_now(&self) -> UnixMs {
                UnixMs(self.0.load(Ordering::SeqCst))
            }
            fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
                Box::pin(tokio::time::sleep(duration))
            }
        }

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("notes.sqlite3");
        let wall = Arc::new(Wall(AtomicI64::new(100)));
        let notebook = NotebookTool::open(&path, wall.clone()).await?;
        let scope = || ToolCallScope {
            arena_key: ArenaKey::from("private"),
            caller_label: SecurityLabel {
                integrity: IntegrityLevel::PrincipalVerified,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            target_clearance: ConfidentialityScope::PrincipalPrivate,
            cancel_token: CancellationToken::new(),
        };
        let add = |at| json!({"operation":"add","title":"check","due_unix_ms":at});
        for at in [i64::MIN, 99, 100] {
            assert!(matches!(
                notebook.invoke(add(at), scope()).await,
                Err(PcsError::Tool { .. })
            ));
        }

        let mut writer = Connection::open(&path)?;
        let held = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut queued = notebook.invoke(add(101), scope());
        // Submit the write at 100, then expire it before SQLite can accept it.
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                queued.as_mut().poll(cx).is_pending()
            ))
            .await
        );
        wall.0.store(101, Ordering::SeqCst);
        held.commit()?;
        assert!(matches!(queued.await, Err(PcsError::Tool { .. })));
        assert_eq!(
            writer.query_row("SELECT count(*) FROM notebook_entries", [], |r| r
                .get::<_, i64>(0))?,
            0
        );
        let id = notebook.invoke(add(102), scope()).await?.content["entry_id"].clone();
        notebook
            .invoke(json!({"operation":"add","title":"unscheduled"}), scope())
            .await?;
        assert!(notebook.claim_due_entries(UnixMs(101)).await?.is_empty());
        drop(notebook);
        wall.0.store(105, Ordering::SeqCst);
        let restored = NotebookTool::open(&path, wall.clone()).await?;
        let reminders = restored.claim_due_entries(wall.unix_now()).await?;
        assert_eq!(reminders.len(), 1);
        assert_eq!(id, reminders[0].entry_id);
        assert_eq!(reminders[0].label, scope().caller_label);
        let status = |v: &str| json!({"operation":"set_status","entry_id":id,"status":v});
        restored.invoke(status("pending"), scope()).await?;
        assert!(restored
            .claim_due_entries(wall.unix_now())
            .await?
            .is_empty());
        restored.invoke(status("done"), scope()).await?;
        assert!(matches!(
            restored.invoke(status("pending"), scope()).await,
            Err(PcsError::Tool { .. })
        ));
        assert!(restored
            .claim_due_entries(wall.unix_now())
            .await?
            .is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn notebook_filters_before_limit_and_propagates_aggregate_taint(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let file = TemporaryDb(
            std::env::temp_dir().join(format!("pcs-notebook-{}.sqlite3", Uuid::new_v4())),
        );
        let clock = Arc::new(TokioWallClock::new());
        let notebook = NotebookTool::open(file.0.clone(), clock.clone()).await?;
        let arena = ArenaKey::from("group");
        let scope = |integrity, confidentiality, target_clearance| ToolCallScope {
            arena_key: arena.clone(),
            caller_label: SecurityLabel {
                integrity,
                confidentiality,
            },
            target_clearance,
            cancel_token: CancellationToken::new(),
        };
        let public = || {
            scope(
                IntegrityLevel::PrincipalVerified,
                ConfidentialityScope::Public,
                ConfidentialityScope::Public,
            )
        };
        let low = scope(
            IntegrityLevel::UntrustedExternal,
            ConfidentialityScope::Public,
            ConfidentialityScope::Public,
        );
        assert!(matches!(
            notebook
                .invoke(json!({"operation":"add","title":"poison"}), low)
                .await,
            Err(PcsError::Security(
                SecurityError::InsufficientIntegrity { .. }
            ))
        ));

        let shared = notebook
            .invoke(json!({"operation":"add","title":"shared"}), public())
            .await?;
        let private = notebook
            .invoke(
                json!({"operation":"add","title":"secret"}),
                scope(
                    IntegrityLevel::TrustedPeer,
                    ConfidentialityScope::PrincipalPrivate,
                    ConfidentialityScope::PrincipalPrivate,
                ),
            )
            .await?;
        assert_eq!(
            private.label.confidentiality,
            ConfidentialityScope::PrincipalPrivate
        );
        assert!(matches!(notebook.invoke(json!({"operation":"set_status","entry_id":private.content["entry_id"],"status":"done"}), public()).await, Err(PcsError::Access(_))));
        notebook.invoke(json!({"operation":"set_status","entry_id":shared.content["entry_id"],"status":"done"}), public()).await?;

        let reopened = NotebookTool::open(file.0.clone(), clock).await?;
        let visible = reopened
            .invoke(json!({"operation":"list","limit":1}), public())
            .await?;
        assert_eq!(visible.content["entries"][0]["title"], "shared");
        assert_eq!(visible.content["entries"][0]["status"], "done");
        assert_eq!(visible.label.confidentiality, ConfidentialityScope::Public);
        let private_view = reopened
            .invoke(
                json!({"operation":"list"}),
                scope(
                    IntegrityLevel::PrincipalVerified,
                    ConfidentialityScope::Public,
                    ConfidentialityScope::PrincipalPrivate,
                ),
            )
            .await?;
        assert_eq!(
            private_view.content["entries"].as_array().map(Vec::len),
            Some(2)
        );
        assert_eq!(private_view.label, private.label);
        let feed = super::super::info_feed::InfoFeedTool
            .invoke(Value::Null, public())
            .await?;
        assert_eq!(feed.label.integrity, IntegrityLevel::UntrustedExternal);
        Ok(())
    }
}

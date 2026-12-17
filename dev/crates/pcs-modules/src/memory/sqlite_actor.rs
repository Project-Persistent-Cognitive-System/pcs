//! SQLite WAL actor: one write thread, a bounded pool of read-only connections.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, PoisonError},
    time::Duration,
};

use pcs_core::{
    clock::UnixMs,
    error::PcsError,
    ports::{EpisodeSource, LongTermEpisode},
    schema::{
        Disclosure, DisclosureSource, EmotionTrace, Entity, EntityFacet, EntityId, RecallRelease,
        RootDrives, SeedLoreFile, TemporalGoal, TurnEntry,
    },
    security::{ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const BUSY_TIMEOUT: Duration = Duration::from_millis(5_000);
const SCHEMA_VERSION: i64 = 1;
const COMMAND_CAPACITY: usize = 64;
const SEED_ORIGINS_KEY: &str = "episode_seed_origins_v1";
pub const SCHEMA: &str = r#"
-- 1. 元数据与向量空间一致性锁
CREATE TABLE IF NOT EXISTS schema_meta (
    meta_key   TEXT PRIMARY KEY,
    meta_value TEXT NOT NULL
);
-- 必含键: 'schema_version' ('1'), 'embedding_model_id', 'embedding_dim'

-- 2. 幂等冷启动种子登记表（防 default_seeds.toml 重复灌入）
CREATE TABLE IF NOT EXISTS seed_registry (
    seed_id         TEXT PRIMARY KEY,
    applied_unix_ms INTEGER NOT NULL
);

-- 3. 实体主表（仅存跨场域安全的公开基线与确定性身份硬锚点）
CREATE TABLE IF NOT EXISTS entities (
    entity_id         TEXT PRIMARY KEY,
    canonical_name    TEXT NOT NULL,
    aliases_json      TEXT NOT NULL, -- JSON Vec<String>
    hard_anchors_json TEXT NOT NULL, -- JSON BTreeMap<String, String> 如 {"cli":"local_principal"}
    baseline_style    TEXT NOT NULL,
    public_profile    TEXT NOT NULL, -- 严格仅含 Public 级非涉密印象摘要
    updated_unix_ms   INTEGER NOT NULL
);

-- 4. 实体密级分片表（根治 L0 人物关系卡跨场域私聊泄密，对应 P0-4）
CREATE TABLE IF NOT EXISTS entity_scoped_facets (
    entity_id            TEXT NOT NULL,
    scope_key            TEXT NOT NULL, -- "public" | "arena:<key>" | "principal_private"
    confidentiality_json TEXT NOT NULL, -- 序列化的 ConfidentialityScope
    trust                REAL NOT NULL, -- [-1.0, 1.0]
    warmth               REAL NOT NULL, -- [-1.0, 1.0]
    facet_summary        TEXT NOT NULL,
    updated_unix_ms      INTEGER NOT NULL,
    PRIMARY KEY (entity_id, scope_key),
    FOREIGN KEY (entity_id) REFERENCES entities(entity_id) ON DELETE CASCADE
);

-- 5. 情景记忆片段表（含双时间轴失效与安全格标签）
CREATE TABLE IF NOT EXISTS episodes (
    episode_id             TEXT PRIMARY KEY, -- UUIDv7 字符串
    arena_key              TEXT NOT NULL,
    integrity_level        INTEGER NOT NULL, -- 0=UntrustedExternal, 1=TrustedPeer, 2=PrincipalVerified
    confidentiality_json   TEXT NOT NULL,
    source_type            TEXT NOT NULL,    -- 'direct_observed' | 'tool_verified' | 'social_hearsay' | 'self_inferred'
    confidence             REAL NOT NULL,
    base_salience          REAL NOT NULL,
    access_count           INTEGER NOT NULL DEFAULT 1,
    content                TEXT NOT NULL,
    embedding_f32_le       BLOB,             -- 小端序连续 f32 字节流，长度 = 4 * embedding_dim
    created_unix_ms        INTEGER NOT NULL,
    last_accessed_unix_ms  INTEGER NOT NULL,
    valid_from_unix_ms     INTEGER NOT NULL,
    invalidated_at_unix_ms INTEGER           -- NULL 表示当前有效；非 NULL 表示已被新事实非破坏性失效
);

CREATE INDEX IF NOT EXISTS idx_episodes_arena_valid
    ON episodes(arena_key, invalidated_at_unix_ms);

-- 6. 实体-情景无谓词双部图关联边表（支撑 HippoRAG2 / LinearRAG 零生成 Token 建图与 petgraph PPR）
CREATE TABLE IF NOT EXISTS episode_entity_edges (
    episode_id TEXT NOT NULL,
    entity_id  TEXT NOT NULL,
    edge_weight REAL NOT NULL DEFAULT 1.0,
    PRIMARY KEY (episode_id, entity_id),
    FOREIGN KEY (episode_id) REFERENCES episodes(episode_id) ON DELETE CASCADE,
    FOREIGN KEY (entity_id) REFERENCES entities(entity_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_edges_entity ON episode_entity_edges(entity_id);

-- 7. 内置 NotebookTool 持久化表（强制条目级安全标签隔离，对应 P0-4）
CREATE TABLE IF NOT EXISTS notebook_entries (
    entry_id             TEXT PRIMARY KEY,
    title                TEXT NOT NULL,
    body                 TEXT NOT NULL,
    status               TEXT NOT NULL, -- 'pending' | 'done' | 'archived'
    integrity_level      INTEGER NOT NULL,
    confidentiality_json TEXT NOT NULL,
    due_unix_ms          INTEGER,
    updated_unix_ms      INTEGER NOT NULL
);
-- 8. 场域短期活跃会话窗口检查点（防重启丢失近期上下文与水位）
CREATE TABLE IF NOT EXISTS arena_checkpoints (
    arena_key         TEXT PRIMARY KEY,
    arena_seq         INTEGER NOT NULL,
    frozen_turns_json TEXT NOT NULL, -- JSON Vec<TurnEntry>（受 WINDOW_HIGH_WATER 上限约束）
    updated_unix_ms   INTEGER NOT NULL
);

-- 9. 心智稳态与情感/目标跨重启检查点
CREATE TABLE IF NOT EXISTS mind_checkpoint (
    singleton_id         INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    root_drives_json     TEXT NOT NULL, -- JSON RootDrives
    emotion_traces_json  TEXT NOT NULL, -- JSON Vec<EmotionTrace>（带安全标，恢复时按挂钟差重算剩余衰减）
    temporal_goals_json  TEXT NOT NULL, -- JSON Vec<TemporalGoal>
    saved_unix_ms        INTEGER NOT NULL
);
"#;

const MEDIA_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS episode_media (
    episode_id TEXT PRIMARY KEY REFERENCES episodes(episode_id) ON DELETE CASCADE,
    refs_json TEXT NOT NULL
);
"#;

// MC-1 additive tables. Older databases without a disclosure row derive a
// default tier on read; that derivation is never written back.
const DISCLOSURE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS episode_disclosure (
    episode_id      TEXT PRIMARY KEY REFERENCES episodes(episode_id) ON DELETE CASCADE,
    tier            TEXT NOT NULL CHECK (tier IN ('shareable','discretionary','sealed')),
    decided_by      TEXT NOT NULL CHECK (decided_by IN ('judge','default','principal','seed')),
    updated_unix_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS memory_release_log (
    release_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    episode_id       TEXT NOT NULL,
    viewer_arena_key TEXT NOT NULL,
    release          TEXT NOT NULL CHECK (release IN ('shareable','discretionary','pointer')),
    released_unix_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_release_log_time ON memory_release_log(released_unix_ms);
"#;

// An edit is an append-only version, not an overwrite of the evidence it corrects.
// The unique predecessor plus the in-transaction invalidation prevents forks.
const EDIT_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS episode_edits (
    episode_id TEXT PRIMARY KEY REFERENCES episodes(episode_id),
    previous_id TEXT UNIQUE REFERENCES episodes(episode_id),
    reason TEXT,
    actor TEXT NOT NULL CHECK (actor = 'principal'),
    edited_unix_ms INTEGER NOT NULL,
    original_tier TEXT NOT NULL CHECK (original_tier IN ('shareable','discretionary','sealed')),
    CHECK ((previous_id IS NULL AND reason IS NULL) OR
           (previous_id IS NOT NULL AND reason IS NOT NULL AND length(trim(reason)) > 0))
);
CREATE TABLE IF NOT EXISTS episode_change_log (
    change_id INTEGER PRIMARY KEY,
    episode_id TEXT NOT NULL REFERENCES episodes(episode_id),
    change_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_episode_changes ON episode_change_log(episode_id,change_id DESC);
"#;

/// Inspection source of episodes imported from seed lore.
pub(super) const SEED_LORE: &str = "seed_lore";

/// The release log keeps only the latest records.
pub const RELEASE_LOG_CAPACITY: i64 = 10_000;

#[derive(Debug, Clone)]
pub struct SqliteOptions {
    pub path: PathBuf,
    pub embedding_model_id: String,
    pub embedding_dim: usize,
    pub read_connections: usize,
}

#[derive(Debug, Clone)]
pub struct StoredEpisode {
    pub(super) inspection_source: &'static str,
    pub(super) edit: Option<Edit>,
    pub(super) audit: Vec<Audit>,
    pub(super) invalidation_reason: Option<String>,
    /// Legacy rows may have only a derived disclosure, with no persisted predecessor.
    pub(super) has_tier: bool,
    pub episode: LongTermEpisode,
    pub last_accessed_at: UnixMs,
    pub access_count: u64,
    pub invalidated_at: Option<UnixMs>,
}

const MAX_AUDIT_PREVIEW: usize = 16;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Audit {
    Disclosure {
        at_ms: UnixMs,
        actor: DisclosureSource,
        previous_tier: Option<Disclosure>,
        tier: Disclosure,
    },
    Invalidate {
        at_ms: UnixMs,
        actor: IntegrityLevel,
        reason: Option<String>,
    },
}

fn write_audit(conn: &Connection, id: &str, change: &Audit) -> Result<(), PcsError> {
    conn.execute(
        "INSERT INTO episode_change_log(episode_id,change_json) VALUES(?1,?2)",
        params![id, serde_json::to_string(change).map_err(storage)?],
    )
    .map_err(storage)?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct Edit {
    pub(super) previous_id: Option<Uuid>,
    pub(super) reason: Option<String>,
    pub(super) original_tier: Disclosure,
}

impl StoredEpisode {
    pub(super) fn record_change(&mut self, change: Audit) {
        if let Audit::Invalidate { reason, .. } = &change {
            self.invalidation_reason.clone_from(reason);
        }
        self.audit.insert(0, change);
        self.audit.truncate(MAX_AUDIT_PREVIEW);
    }

    pub fn newly_stored(episode: LongTermEpisode) -> Self {
        Self {
            last_accessed_at: episode.created_unix_ms,
            inspection_source: ordinary_inspection_source(episode.source),
            edit: None,
            audit: Vec::new(),
            invalidation_reason: None,
            has_tier: true,
            episode,
            access_count: 1,
            invalidated_at: None,
        }
    }
}

#[derive(Debug, Default)]
pub struct StoreSnapshot {
    pub episodes: Vec<StoredEpisode>,
    pub entities: Vec<Entity>,
}

#[derive(Debug, Clone)]
pub struct ArenaCheckpoint {
    pub arena_key: ArenaKey,
    pub arena_seq: u64,
    pub frozen_turns: Vec<TurnEntry>,
    pub updated_unix_ms: UnixMs,
}

// Keep the original four drive keys at the top level so old checkpoints load
// without a migration and older readers still see a valid RootDrives object.
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedDynamics {
    #[serde(flatten)]
    roots: RootDrives,
    #[serde(default)]
    slow_fatigue: f64,
    #[serde(default)]
    agency: std::sync::Arc<pcs_core::agency::Agency>,
    #[serde(default)]
    interactions: std::sync::Arc<pcs_core::feedback::InteractionHistory>,
}

#[derive(Debug, Clone)]
pub struct MindCheckpoint {
    pub agency: std::sync::Arc<pcs_core::agency::Agency>,
    pub slow_fatigue: f64,
    pub interactions: std::sync::Arc<pcs_core::feedback::InteractionHistory>,
    pub root_drives: RootDrives,
    pub emotion_traces: Vec<EmotionTrace>,
    pub temporal_goals: Vec<TemporalGoal>,
    pub saved_unix_ms: UnixMs,
}

pub enum WriteCommand {
    SaveArenaCheckpoint(ArenaCheckpoint),
    SaveMindCheckpoint(MindCheckpoint),
    StoreEpisode(LongTermEpisode),
    EditEpisode {
        episode: LongTermEpisode,
        edit: Edit,
    },
    InvalidateEpisode {
        episode_id: Uuid,
        invalidated_at: UnixMs,
    },
    InvalidateAs {
        episode_id: Uuid,
        at: UnixMs,
        actor: IntegrityLevel,
        reason: Option<String>,
    },
    UpsertEntity {
        entity: Entity,
        updated_at: UnixMs,
        replace_facets: bool,
    },
    RecordAccess {
        episodes: Vec<Uuid>,
        at: UnixMs,
    },
    /// Reports `false` when the episode does not exist.
    SetDisclosure {
        episode_id: Uuid,
        tier: Disclosure,
        decided_by: DisclosureSource,
        at: UnixMs,
    },
    /// Native entries are not cross-scope releases and are ignored.
    RecordRelease {
        viewer_arena: ArenaKey,
        entries: Vec<(Uuid, RecallRelease)>,
        at: UnixMs,
    },
}

/// One audited cross-scope release joined with its episode, if still stored.
#[derive(Debug, Clone)]
pub struct ReleaseRecord {
    pub release_id: i64,
    pub episode_id: Uuid,
    pub viewer_arena_key: ArenaKey,
    pub release: RecallRelease,
    pub released_unix_ms: UnixMs,
    pub content: Option<String>,
    pub label: Option<SecurityLabel>,
}

struct WriteJob {
    command: WriteCommand,
    committed: Box<dyn FnOnce(bool) + Send>,
    done: oneshot::Sender<Result<bool, PcsError>>,
}

struct Readers {
    idle: Mutex<Vec<Connection>>,
    permits: Arc<Semaphore>,
}

impl Readers {
    fn new(count: usize) -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            permits: Arc::new(Semaphore::new(count)),
        }
    }

    fn populate(&self, path: &Path, count: usize) -> Result<(), PcsError> {
        let mut connections = Vec::with_capacity(count);
        for _ in 0..count {
            let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(storage)?;
            conn.busy_timeout(BUSY_TIMEOUT).map_err(storage)?;
            conn.pragma_update(None, "query_only", true)
                .map_err(storage)?;
            let _: i64 = conn
                .query_row("SELECT count(*) FROM schema_meta", [], |r| r.get(0))
                .map_err(storage)?;
            connections.push(conn);
        }
        *self.idle.lock().unwrap_or_else(PoisonError::into_inner) = connections;
        Ok(())
    }
}

struct HandleState {
    // External readers release their pool reference before their sender.
    readers: Arc<Readers>,
    sender: mpsc::Sender<WriteJob>,
    stopped: CancellationToken,
    embedding_dim: usize,
}

#[derive(Clone)]
pub struct SqliteStoreHandle(Arc<HandleState>);

impl SqliteStoreHandle {
    pub async fn open(
        options: SqliteOptions,
        seeds: SeedLoreFile,
        now: UnixMs,
    ) -> Result<(Self, StoreSnapshot), PcsError> {
        Self::open_with_snapshot(options, seeds, now, Ok).await
    }

    /// Build the caller's first in-memory index on the writer before opening any reader.
    pub(super) async fn open_with_snapshot<T: Send + 'static>(
        options: SqliteOptions,
        seeds: SeedLoreFile,
        now: UnixMs,
        build: impl FnOnce(StoreSnapshot) -> Result<T, PcsError> + Send + 'static,
    ) -> Result<(Self, T), PcsError> {
        if options.embedding_model_id.trim().is_empty()
            || options.embedding_dim == 0
            || options.embedding_dim.checked_mul(4).is_none()
            || !(1..=Semaphore::MAX_PERMITS).contains(&options.read_connections)
        {
            return Err(storage("invalid SQLite vector space or reader count"));
        }
        let (sender, mut receiver) = mpsc::channel::<WriteJob>(COMMAND_CAPACITY);
        let (ready, started) = oneshot::channel();
        let stopped = CancellationToken::new();
        let guard = stopped.clone().drop_guard();
        let readers = Arc::new(Readers::new(options.read_connections));
        let worker_readers = Arc::clone(&readers);
        let count = options.read_connections;
        let embedding_dim = options.embedding_dim;
        std::thread::Builder::new()
            .name("pcs-sqlite-writer".into())
            .spawn(move || {
                let _shutdown_notice = guard;
                let initialized = (|| -> Result<_, PcsError> {
                    let canonical = database_path(&options.path)?;
                    let owner = WriterOwner::reserve(canonical.clone())?;
                    let mut connection = initialize(&canonical, &options, seeds, now)?;
                    let snapshot = read_consistent(&mut connection, embedding_dim)?;
                    let index = build(snapshot)?;
                    Ok((connection, owner, index))
                })();
                let (mut connection, _owner, index) = match initialized {
                    Ok(ready) => ready,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                if ready.send(Ok((_owner.0.clone(), index))).is_err() {
                    return;
                }
                while let Some(job) = receiver.blocking_recv() {
                    let result = execute(&mut connection, job.command, embedding_dim);
                    if let Ok(changed) = result {
                        (job.committed)(changed);
                    }
                    let _ = job.done.send(result);
                }
                // Last idle SQLite connections are closed on this OS thread.
                drop(worker_readers);
                drop(connection);
            })
            .map_err(storage)?;

        let (canonical, index) = started.await.map_err(storage)??;
        let open_readers = Arc::clone(&readers);
        let writer_alive = sender.clone();
        tokio::task::spawn_blocking(move || {
            let result = open_readers.populate(&canonical, count);
            drop(open_readers);
            drop(writer_alive);
            result
        })
        .await
        .map_err(storage)??;
        Ok((
            Self(Arc::new(HandleState {
                readers,
                sender,
                stopped,
                embedding_dim,
            })),
            index,
        ))
    }

    pub async fn write(&self, command: WriteCommand) -> Result<bool, PcsError> {
        self.write_with_commit(command, |_| {}).await
    }

    /// The callback runs on the writer after commit, even if the waiter was cancelled.
    /// It must only publish already validated in-memory data and must not reenter SQLite.
    pub(super) async fn write_with_commit(
        &self,
        command: WriteCommand,
        committed: impl FnOnce(bool) + Send + 'static,
    ) -> Result<bool, PcsError> {
        let (done, result) = oneshot::channel();
        self.0
            .sender
            .send(WriteJob {
                command,
                committed: Box::new(committed),
                done,
            })
            .await
            .map_err(|_| storage("SQLite write actor closed"))?;
        result.await.map_err(storage)?
    }

    pub async fn save_arena_checkpoint(&self, checkpoint: ArenaCheckpoint) -> Result<(), PcsError> {
        self.write(WriteCommand::SaveArenaCheckpoint(checkpoint))
            .await
            .map(|_| ())
    }

    pub async fn save_mind_checkpoint(&self, checkpoint: MindCheckpoint) -> Result<(), PcsError> {
        self.write(WriteCommand::SaveMindCheckpoint(checkpoint))
            .await
            .map(|_| ())
    }

    pub async fn load_arena_checkpoints(&self) -> Result<Vec<ArenaCheckpoint>, PcsError> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT arena_key, arena_seq, frozen_turns_json, updated_unix_ms FROM arena_checkpoints ORDER BY arena_key").map_err(storage)?;
            let mut cursor = stmt.query([]).map_err(storage)?;
            let mut result = Vec::new();
            while let Some(row) = cursor.next().map_err(storage)? {
                let key: String = row.get(0).map_err(storage)?;
                let checkpoint = ArenaCheckpoint {
                    arena_key: key.as_str().into(), arena_seq: row.get(1).map_err(storage)?,
                    frozen_turns: json_column(row, 2)?, updated_unix_ms: UnixMs(row.get(3).map_err(storage)?),
                };
                validate_window(&checkpoint)?;
                result.push(checkpoint);
            }
            Ok(result)
        }).await
    }

    pub async fn load_mind_checkpoint(&self) -> Result<Option<MindCheckpoint>, PcsError> {
        self.read(|conn| {
            let mut stmt = conn.prepare("SELECT root_drives_json, emotion_traces_json, temporal_goals_json, saved_unix_ms FROM mind_checkpoint WHERE singleton_id = 1").map_err(storage)?;
            let mut cursor = stmt.query([]).map_err(storage)?;
            cursor.next().map_err(storage)?.map(|row| {
                let saved: SavedDynamics = json_column(row, 0)?;
                Ok(MindCheckpoint {
                    root_drives: saved.roots,
                    slow_fatigue: saved.slow_fatigue,
                    agency: saved.agency,
                    interactions: saved.interactions,
                    emotion_traces: json_column(row, 1)?,
                    temporal_goals: json_column(row, 2)?,
                    saved_unix_ms: UnixMs(row.get(3).map_err(storage)?),
                })
            }).transpose()
        }).await
    }

    pub async fn snapshot(&self) -> Result<StoreSnapshot, PcsError> {
        let dim = self.0.embedding_dim;
        self.read(move |conn| read_consistent(conn, dim)).await
    }

    /// Newest first by release time, then by insertion order.
    pub async fn load_releases(&self, limit: usize) -> Result<Vec<ReleaseRecord>, PcsError> {
        let limit = i64::try_from(limit).map_err(storage)?;
        self.read(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT r.release_id, r.episode_id, r.viewer_arena_key, r.release, r.released_unix_ms,
                            e.content, e.integrity_level, e.confidentiality_json
                     FROM memory_release_log r LEFT JOIN episodes e ON e.episode_id = r.episode_id
                     ORDER BY r.released_unix_ms DESC, r.release_id DESC LIMIT ?1",
                )
                .map_err(storage)?;
            let mut rows = stmt.query([limit]).map_err(storage)?;
            let mut records = Vec::new();
            while let Some(row) = rows.next().map_err(storage)? {
                let release: String = row.get(3).map_err(storage)?;
                let integrity: Option<i64> = row.get(6).map_err(storage)?;
                let confidentiality: Option<String> = row.get(7).map_err(storage)?;
                let label = match (integrity, confidentiality) {
                    (Some(level), Some(scope)) => Some(SecurityLabel {
                        integrity: decode_integrity(level)?,
                        confidentiality: serde_json::from_str(&scope).map_err(storage)?,
                    }),
                    _ => None,
                };
                records.push(ReleaseRecord {
                    release_id: row.get(0).map_err(storage)?,
                    episode_id: Uuid::parse_str(&row.get::<_, String>(1).map_err(storage)?)
                        .map_err(storage)?,
                    viewer_arena_key: row.get::<_, String>(2).map_err(storage)?.as_str().into(),
                    release: RecallRelease::parse(&release)
                        .ok_or_else(|| storage("invalid SQLite release kind"))?,
                    released_unix_ms: UnixMs(row.get(4).map_err(storage)?),
                    content: row.get(5).map_err(storage)?,
                    label,
                });
            }
            Ok(records)
        })
        .await
    }

    async fn read<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T, PcsError> + Send + 'static,
    ) -> Result<T, PcsError> {
        let permit = Arc::clone(&self.0.readers.permits)
            .acquire_owned()
            .await
            .map_err(storage)?;
        let readers = Arc::clone(&self.0.readers);
        let writer_alive = self.0.sender.clone();
        tokio::task::spawn_blocking(move || {
            let _writer_alive = writer_alive;
            let readers = readers;
            let _permit = permit;
            let mut conn = readers
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop()
                .ok_or_else(|| storage("SQLite read pool lost a connection"))?;
            let result = operation(&mut conn);
            readers
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(conn);
            result
        })
        .await
        .map_err(storage)?
    }

    /// Await close after other handle clones have been dropped.
    pub async fn close(self) {
        let stopped = self.0.stopped.clone();
        drop(self);
        stopped.cancelled().await;
    }
}

fn storage(error: impl std::fmt::Display) -> PcsError {
    PcsError::Storage(error.to_string())
}

fn database_path(path: &Path) -> Result<PathBuf, PcsError> {
    let file = path
        .file_name()
        .filter(|name| *name != ":memory:")
        .ok_or_else(|| storage("SQLite WAL requires a database file"))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(storage)?;
    let candidate = parent.canonicalize().map_err(storage)?.join(file);
    match candidate.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(candidate),
        Err(error) => Err(storage(error)),
    }
}

static OPEN_WRITERS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

struct WriterOwner(PathBuf);

impl WriterOwner {
    fn writers() -> &'static Mutex<HashSet<PathBuf>> {
        OPEN_WRITERS.get_or_init(Mutex::default)
    }

    fn reserve(path: PathBuf) -> Result<Self, PcsError> {
        if !Self::writers()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.clone())
        {
            return Err(storage("SQLite write actor already open for this path"));
        }
        Ok(Self(path))
    }
}

impl Drop for WriterOwner {
    fn drop(&mut self) {
        Self::writers()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

fn initialize(
    path: &Path,
    options: &SqliteOptions,
    seeds: SeedLoreFile,
    now: UnixMs,
) -> Result<Connection, PcsError> {
    let mut conn = Connection::open(path).map_err(storage)?;
    conn.busy_timeout(BUSY_TIMEOUT).map_err(storage)?;
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(storage)?;
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(storage)?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(storage("SQLite could not enable WAL"));
    }
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(storage)?;
    conn.pragma_update(None, "foreign_keys", true)
        .map_err(storage)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let version: i64 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(storage)?;
    if !matches!(version, 0 | SCHEMA_VERSION) {
        return Err(storage(format!(
            "unsupported SQLite user_version {version}"
        )));
    }
    tx.execute_batch(SCHEMA).map_err(storage)?;
    tx.execute_batch(MEDIA_SCHEMA).map_err(storage)?;
    tx.execute_batch(DISCLOSURE_SCHEMA).map_err(storage)?;
    tx.execute_batch(EDIT_SCHEMA).map_err(storage)?;
    ensure_meta(
        &tx,
        "schema_version",
        &SCHEMA_VERSION.to_string(),
        version == 0,
    )?;
    ensure_meta(
        &tx,
        "embedding_model_id",
        &options.embedding_model_id,
        version == 0,
    )?;
    ensure_meta(
        &tx,
        "embedding_dim",
        &options.embedding_dim.to_string(),
        version == 0,
    )?;
    import_seeds(&tx, seeds, options.embedding_dim, now)?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)
        .map_err(storage)?;
    tx.commit().map_err(storage)?;
    Ok(conn)
}

fn ensure_meta(
    conn: &Connection,
    key: &str,
    expected: &str,
    can_create: bool,
) -> Result<(), PcsError> {
    let value: Option<String> = conn
        .query_row(
            "SELECT meta_value FROM schema_meta WHERE meta_key = ?1",
            [key],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage)?;
    match value {
        Some(actual) if actual == expected => Ok(()),
        None if can_create => {
            conn.execute(
                "INSERT INTO schema_meta (meta_key,meta_value) VALUES (?1,?2)",
                (key, expected),
            )
            .map_err(storage)?;
            Ok(())
        }
        _ => Err(storage(format!(
            "SQLite schema_meta {key} does not match requested settings"
        ))),
    }
}

fn execute(
    conn: &mut Connection,
    command: WriteCommand,
    dimension: usize,
) -> Result<bool, PcsError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let changed = match command {
        WriteCommand::SaveArenaCheckpoint(checkpoint) => {
            validate_window(&checkpoint)?;
            tx.execute("INSERT INTO arena_checkpoints(arena_key,arena_seq,frozen_turns_json,updated_unix_ms) VALUES (?1,?2,?3,?4)
                ON CONFLICT(arena_key) DO UPDATE SET arena_seq=excluded.arena_seq,frozen_turns_json=excluded.frozen_turns_json,updated_unix_ms=excluded.updated_unix_ms
                WHERE excluded.arena_seq >= arena_checkpoints.arena_seq",
                params![checkpoint.arena_key.0.as_ref(), checkpoint.arena_seq, serde_json::to_string(&checkpoint.frozen_turns).map_err(storage)?, checkpoint.updated_unix_ms.0]).map_err(storage)? != 0
        }
        WriteCommand::SaveMindCheckpoint(checkpoint) => {
            let drives: [f64;4] = checkpoint.root_drives.into();
            if !checkpoint.slow_fatigue.is_finite() || !drives.iter().all(|v| v.is_finite()) || checkpoint.emotion_traces.iter().any(|trace| !trace.initial_intensity.is_finite()) {
                return Err(storage("nonfinite mind checkpoint"));
            }
            let saved = SavedDynamics {
                roots: checkpoint.root_drives,
                slow_fatigue: checkpoint.slow_fatigue,
                agency: checkpoint.agency.clone(),
                interactions: checkpoint.interactions.clone(),
            };
            tx.execute("INSERT INTO mind_checkpoint VALUES(1,?1,?2,?3,?4) ON CONFLICT(singleton_id) DO UPDATE SET root_drives_json=excluded.root_drives_json,emotion_traces_json=excluded.emotion_traces_json,temporal_goals_json=excluded.temporal_goals_json,saved_unix_ms=excluded.saved_unix_ms",
                params![serde_json::to_string(&saved).map_err(storage)?,serde_json::to_string(&checkpoint.emotion_traces).map_err(storage)?,serde_json::to_string(&checkpoint.temporal_goals).map_err(storage)?,checkpoint.saved_unix_ms.0]).map_err(storage)? != 0
        }
        WriteCommand::StoreEpisode(episode) => {
            insert_episode(&tx, &episode, dimension)?;
            true
        }
        WriteCommand::EditEpisode { episode, edit } => {
            if let Some(previous) = edit.previous_id {
                let updated = tx.execute(
                    "UPDATE episodes SET invalidated_at_unix_ms = ?1
                     WHERE episode_id = ?2 AND invalidated_at_unix_ms IS NULL
                     AND confidentiality_json = ?3 AND integrity_level = ?4",
                    params![episode.created_unix_ms.0, previous.to_string(),
                        serde_json::to_string(&episode.label.confidentiality).map_err(storage)?,
                        encode_integrity(episode.label.integrity)],
                ).map_err(storage)?;
                if updated == 0 {
                    return Ok(false);
                }
            }
            insert_episode(&tx, &episode, dimension)?;
            tx.execute(
                "INSERT INTO episode_edits
                 (episode_id,previous_id,reason,actor,edited_unix_ms,original_tier)
                 VALUES (?1,?2,?3,'principal',?4,?5)",
                params![episode.episode_id.to_string(), edit.previous_id.map(|id| id.to_string()),
                    edit.reason, episode.created_unix_ms.0, edit.original_tier.as_str()],
            ).map_err(storage)?;
            true
        }
        WriteCommand::InvalidateEpisode { episode_id, invalidated_at } => tx.execute(
            "UPDATE episodes SET invalidated_at_unix_ms = ?1 WHERE episode_id = ?2 AND invalidated_at_unix_ms IS NULL",
            (invalidated_at.0, episode_id.to_string()),
        ).map_err(storage)? != 0,
        WriteCommand::InvalidateAs { episode_id, at, actor, reason } => {
            let id = episode_id.to_string();
            let changed = tx.execute(
                "UPDATE episodes SET invalidated_at_unix_ms = ?1
                 WHERE episode_id = ?2 AND invalidated_at_unix_ms IS NULL",
                (at.0, &id),
            ).map_err(storage)? != 0;
            if changed {
                write_audit(&tx, &id, &Audit::Invalidate { at_ms: at, actor, reason })?;
            }
            changed
        }
        WriteCommand::UpsertEntity {
            entity,
            updated_at,
            replace_facets,
        } => {
            upsert_entity(&tx, &entity, updated_at, replace_facets)?;
            true
        }
        WriteCommand::RecordAccess { episodes, at } => {
            let mut written = false;
            let mut statement = tx.prepare_cached(
                "UPDATE episodes SET
                   last_accessed_unix_ms = max(last_accessed_unix_ms, ?1),
                   access_count = CASE WHEN access_count < 9223372036854775807
                                       THEN access_count + 1 ELSE access_count END
                 WHERE episode_id = ?2 AND invalidated_at_unix_ms IS NULL"
            ).map_err(storage)?;
            for id in episodes {
                written |= statement.execute((at.0, id.to_string())).map_err(storage)? != 0;
            }
            written
        }
        WriteCommand::SetDisclosure { episode_id, tier, decided_by, at } => {
            let id = episode_id.to_string();
            let exists = tx
                .query_row("SELECT 1 FROM episodes WHERE episode_id = ?1", [&id], |_| Ok(()))
                .optional()
                .map_err(storage)?
                .is_some();
            if exists {
                let old = tx
                    .query_row("SELECT tier FROM episode_disclosure WHERE episode_id = ?1",
                        [&id], |row| row.get::<_, String>(0))
                    .optional().map_err(storage)?;
                let previous_tier = old.as_deref().and_then(Disclosure::parse);
                write_disclosure(&tx, &id, tier, decided_by, at)?;
                write_audit(&tx, &id, &Audit::Disclosure { at_ms: at, actor: decided_by, previous_tier, tier })?;
            }
            exists
        }
        WriteCommand::RecordRelease { viewer_arena, entries, at } => {
            let mut written = false;
            {
                let mut statement = tx.prepare_cached(
                    "INSERT INTO memory_release_log (episode_id,viewer_arena_key,release,released_unix_ms)
                     VALUES (?1,?2,?3,?4)",
                ).map_err(storage)?;
                for (id, release) in entries {
                    if release == RecallRelease::Native {
                        continue;
                    }
                    statement
                        .execute(params![id.to_string(), viewer_arena.as_ref(), release.as_str(), at.0])
                        .map_err(storage)?;
                    written = true;
                }
            }
            if written {
                tx.execute(
                    "DELETE FROM memory_release_log WHERE release_id <=
                       (SELECT release_id FROM memory_release_log ORDER BY release_id DESC LIMIT 1 OFFSET ?1)",
                    [RELEASE_LOG_CAPACITY],
                )
                .map_err(storage)?;
            }
            written
        }
    };
    tx.commit().map_err(storage)?;
    Ok(changed)
}

fn validate_window(checkpoint: &ArenaCheckpoint) -> Result<(), PcsError> {
    if checkpoint.frozen_turns.len() > super::WINDOW_HIGH_WATER
        || checkpoint
            .frozen_turns
            .iter()
            .any(|turn| turn.arena_seq > checkpoint.arena_seq)
    {
        return Err(storage("invalid arena checkpoint window"));
    }
    Ok(())
}

fn scope_key(scope: &ConfidentialityScope) -> String {
    match scope {
        ConfidentialityScope::Public => "public".into(),
        ConfidentialityScope::ArenaScoped(arena) => format!("arena:{arena}"),
        ConfidentialityScope::PrincipalPrivate => "principal_private".into(),
    }
}

fn upsert_entity(
    conn: &Connection,
    entity: &Entity,
    updated_at: UnixMs,
    replace_facets: bool,
) -> Result<(), PcsError> {
    for facet in entity.scoped_facets.values() {
        validate_facet(facet)?;
    }
    let aliases = serde_json::to_string(&entity.aliases).map_err(storage)?;
    let anchors = serde_json::to_string(&entity.hard_anchors).map_err(storage)?;
    conn.execute(
        "INSERT INTO entities (entity_id,canonical_name,aliases_json,hard_anchors_json,baseline_style,public_profile,updated_unix_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(entity_id) DO UPDATE SET
           canonical_name=excluded.canonical_name, aliases_json=excluded.aliases_json,
           hard_anchors_json=excluded.hard_anchors_json, baseline_style=excluded.baseline_style,
           public_profile=excluded.public_profile, updated_unix_ms=excluded.updated_unix_ms",
        params![entity.entity_id.as_ref(), entity.canonical_name, aliases, anchors,
                entity.baseline_style, entity.public_profile, updated_at.0],
    ).map_err(storage)?;
    if replace_facets {
        conn.execute(
            "DELETE FROM entity_scoped_facets WHERE entity_id = ?1",
            [entity.entity_id.as_ref()],
        )
        .map_err(storage)?;
    }
    for (scope, facet) in &entity.scoped_facets {
        conn.execute(
            "INSERT INTO entity_scoped_facets
               (entity_id,scope_key,confidentiality_json,trust,warmth,facet_summary,updated_unix_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(entity_id,scope_key) DO UPDATE SET confidentiality_json=excluded.confidentiality_json,
             trust=excluded.trust, warmth=excluded.warmth, facet_summary=excluded.facet_summary,
             updated_unix_ms=excluded.updated_unix_ms",
            params![entity.entity_id.as_ref(), scope_key(scope), serde_json::to_string(scope).map_err(storage)?,
                facet.trust, facet.warmth, facet.facet_summary, facet.updated_unix_ms.0],
        ).map_err(storage)?;
    }
    Ok(())
}

fn validate_facet(facet: &EntityFacet) -> Result<(), PcsError> {
    if !(-1.0..=1.0).contains(&facet.trust) || !(-1.0..=1.0).contains(&facet.warmth) {
        return Err(storage(
            "entity facet is outside the supported trust or warmth range",
        ));
    }
    Ok(())
}

fn insert_episode(
    conn: &Connection,
    episode: &LongTermEpisode,
    dimension: usize,
) -> Result<(), PcsError> {
    if !unit(episode.confidence) || !unit(episode.base_salience) {
        return Err(storage(
            "episode confidence and salience must be within [0, 1]",
        ));
    }
    let embedding = episode
        .embedding
        .as_deref()
        .map(|vec| encode_embedding(vec, dimension))
        .transpose()?;
    let id = episode.episode_id.to_string();
    conn.execute(
        "INSERT INTO episodes
           (episode_id,arena_key,integrity_level,confidentiality_json,source_type,confidence,base_salience,
            content,embedding_f32_le,created_unix_ms,last_accessed_unix_ms,valid_from_unix_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11)",
        params![id, episode.arena_key.as_ref(), encode_integrity(episode.label.integrity),
            serde_json::to_string(&episode.label.confidentiality).map_err(storage)?, source_name(episode.source),
            episode.confidence, episode.base_salience, episode.content, embedding,
            episode.created_unix_ms.0, episode.valid_from_unix_ms.0],
    ).map_err(storage)?;
    if !episode.attachments.is_empty() {
        conn.execute(
            "INSERT INTO episode_media (episode_id,refs_json) VALUES (?1,?2)",
            params![
                id,
                serde_json::to_string(&episode.attachments).map_err(storage)?
            ],
        )
        .map_err(storage)?;
    }
    // Same transaction as the episode itself.
    write_disclosure(
        conn,
        &id,
        episode.disclosure,
        episode.disclosure_source,
        episode.created_unix_ms,
    )?;
    let mut edges = conn
        .prepare_cached(
            "INSERT INTO episode_entity_edges (episode_id,entity_id) VALUES (?1,?2)
         ON CONFLICT(episode_id,entity_id) DO NOTHING",
        )
        .map_err(storage)?;
    for entity in &episode.entity_ids {
        edges.execute((&id, entity.as_ref())).map_err(storage)?;
    }
    Ok(())
}

fn write_disclosure(
    conn: &Connection,
    episode_id: &str,
    tier: Disclosure,
    decided_by: DisclosureSource,
    at: UnixMs,
) -> Result<(), PcsError> {
    conn.execute(
        "INSERT INTO episode_disclosure (episode_id,tier,decided_by,updated_unix_ms) VALUES (?1,?2,?3,?4)
         ON CONFLICT(episode_id) DO UPDATE SET tier=excluded.tier, decided_by=excluded.decided_by,
           updated_unix_ms=excluded.updated_unix_ms",
        params![episode_id, tier.as_str(), decided_by.as_str(), at.0],
    )
    .map_err(storage)?;
    Ok(())
}

/// Tier for an episode stored before MC-1, evaluated in table order.
pub(super) fn derived_disclosure(
    label: &SecurityLabel,
    source: EpisodeSource,
    inspection_source: &str,
) -> Disclosure {
    if label.confidentiality == ConfidentialityScope::Public {
        Disclosure::Shareable
    } else if inspection_source == SEED_LORE || source == EpisodeSource::SelfInferred {
        Disclosure::Sealed
    } else {
        Disclosure::Discretionary
    }
}

/// Seeds use their explicit tier, otherwise shareable when public and sealed elsewhere.
fn seed_disclosure(explicit: Option<Disclosure>, scope: &ConfidentialityScope) -> Disclosure {
    explicit.unwrap_or(if *scope == ConfidentialityScope::Public {
        Disclosure::Shareable
    } else {
        Disclosure::Sealed
    })
}

fn unit(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

fn encode_integrity(value: IntegrityLevel) -> i64 {
    match value {
        IntegrityLevel::UntrustedExternal => 0,
        IntegrityLevel::TrustedPeer => 1,
        IntegrityLevel::PrincipalVerified => 2,
    }
}

fn decode_integrity(value: i64) -> Result<IntegrityLevel, PcsError> {
    match value {
        0 => Ok(IntegrityLevel::UntrustedExternal),
        1 => Ok(IntegrityLevel::TrustedPeer),
        2 => Ok(IntegrityLevel::PrincipalVerified),
        _ => Err(storage(format!("invalid SQLite integrity_level {value}"))),
    }
}

pub(super) fn source_name(source: EpisodeSource) -> &'static str {
    match source {
        EpisodeSource::DirectObserved => "direct_observed",
        EpisodeSource::ToolVerified => "tool_verified",
        EpisodeSource::SocialHearsay => "social_hearsay",
        EpisodeSource::SelfInferred => "self_inferred",
    }
}

fn decode_source(value: &str) -> Result<EpisodeSource, PcsError> {
    match value {
        "direct_observed" => Ok(EpisodeSource::DirectObserved),
        "tool_verified" => Ok(EpisodeSource::ToolVerified),
        "social_hearsay" => Ok(EpisodeSource::SocialHearsay),
        "self_inferred" => Ok(EpisodeSource::SelfInferred),
        _ => Err(storage("invalid SQLite episode source_type")),
    }
}

fn encode_embedding(vector: &[f32], dimension: usize) -> Result<Vec<u8>, PcsError> {
    if vector.len() != dimension || vector.iter().any(|value| !value.is_finite()) {
        return Err(storage("invalid SQLite embedding vector or dimension"));
    }
    Ok(vector
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect())
}

fn decode_embedding(blob: &[u8], dimension: usize) -> Result<Vec<f32>, PcsError> {
    if dimension.checked_mul(4) != Some(blob.len()) {
        return Err(storage("invalid SQLite embedding BLOB dimension"));
    }
    blob.chunks_exact(4)
        .map(|chunk| {
            let bytes: [u8; 4] = chunk.try_into().map_err(storage)?;
            let value = f32::from_le_bytes(bytes);
            if value.is_finite() {
                Ok(value)
            } else {
                Err(storage("non-finite SQLite embedding component"))
            }
        })
        .collect()
}

/// Only administrative inspection projects these labels. Core recall retains the physical source.
fn ordinary_inspection_source(source: EpisodeSource) -> &'static str {
    match source {
        EpisodeSource::DirectObserved | EpisodeSource::ToolVerified => "verified_turn",
        other => source_name(other),
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct SeedOrigins {
    seed_episodes: BTreeSet<Uuid>,
    ambiguous_legacy: BTreeSet<Uuid>,
}

impl SeedOrigins {
    fn load(conn: &Connection) -> Result<Option<Self>, PcsError> {
        let raw: Option<String> = conn
            .query_row(
                "SELECT meta_value FROM schema_meta WHERE meta_key=?1",
                [SEED_ORIGINS_KEY],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)?;
        raw.map(|json| serde_json::from_str(&json).map_err(storage))
            .transpose()
    }

    fn save(&self, conn: &Connection) -> Result<(), PcsError> {
        let json = serde_json::to_string(self).map_err(storage)?;
        conn.execute(
            "INSERT INTO schema_meta(meta_key,meta_value) VALUES (?1,?2)
            ON CONFLICT(meta_key) DO UPDATE SET meta_value=excluded.meta_value",
            params![SEED_ORIGINS_KEY, json],
        )
        .map_err(storage)?;
        Ok(())
    }

    fn from_legacy(conn: &Connection) -> Result<Self, PcsError> {
        // Old imports inserted exactly one entity or episode per successful registration,
        // in one transaction at one timestamp. A registered ID with no matching entity
        // therefore accounts for at least one episode (stored entities cannot be deleted
        // through the actor). Only label the cohort if every possible candidate is needed.
        let mut stmt = conn
            .prepare(
                "WITH imports AS (
                SELECT r.applied_unix_ms, COUNT(*) - COUNT(e.entity_id) AS min_episodes
                FROM seed_registry r LEFT JOIN entities e ON e.entity_id=r.seed_id
                GROUP BY r.applied_unix_ms
             )
             SELECT ep.episode_id, ep.arena_key, ep.confidentiality_json, ep.created_unix_ms,
                    CASE WHEN ep.integrity_level=2 AND ep.confidence=1.0
                         AND ep.created_unix_ms=ep.valid_from_unix_ms THEN imports.min_episodes END
             FROM episodes ep LEFT JOIN imports ON imports.applied_unix_ms=ep.created_unix_ms
             WHERE ep.source_type='direct_observed' AND ep.embedding_f32_le IS NULL",
            )
            .map_err(storage)?;
        let mut rows = stmt.query([]).map_err(storage)?;
        let mut origins = Self::default();
        let mut cohorts = BTreeMap::<i64, (usize, Vec<Uuid>)>::new();
        while let Some(row) = rows.next().map_err(storage)? {
            let id =
                Uuid::parse_str(&row.get::<_, String>(0).map_err(storage)?).map_err(storage)?;
            origins.ambiguous_legacy.insert(id);
            let Some(minimum) = row.get::<_, Option<usize>>(4).map_err(storage)? else {
                continue;
            };
            let scope: ConfidentialityScope = json_column(row, 2)?;
            let arena: String = row.get(1).map_err(storage)?;
            if minimum > 0 && seed_arena(&scope).as_ref() == arena {
                let stamp: i64 = row.get(3).map_err(storage)?;
                cohorts
                    .entry(stamp)
                    .or_insert_with(|| (minimum, Vec::new()))
                    .1
                    .push(id);
            }
        }
        for (minimum, candidates) in cohorts.into_values() {
            if minimum == candidates.len() {
                for id in candidates {
                    origins.ambiguous_legacy.remove(&id);
                    origins.seed_episodes.insert(id);
                }
            }
        }
        Ok(origins)
    }

    fn inspection_source(&self, id: Uuid, source: EpisodeSource) -> &'static str {
        if source == EpisodeSource::DirectObserved {
            if self.seed_episodes.contains(&id) {
                return SEED_LORE;
            }
            if self.ambiguous_legacy.contains(&id) {
                return "direct_observed";
            }
        }
        ordinary_inspection_source(source)
    }
}

fn seed_arena(scope: &ConfidentialityScope) -> ArenaKey {
    match scope {
        ConfidentialityScope::ArenaScoped(key) => key.clone(),
        _ => "seed".into(),
    }
}

fn import_seeds(
    conn: &Connection,
    seeds: SeedLoreFile,
    dim: usize,
    now: UnixMs,
) -> Result<(), PcsError> {
    let stored_origins = SeedOrigins::load(conn)?;
    let mut changed = stored_origins.is_none();
    let mut origins = match stored_origins {
        Some(origins) => origins,
        None => SeedOrigins::from_legacy(conn)?,
    };
    for seed in seeds.seed_entities {
        if !register_seed(conn, &seed.seed_id, now)? {
            continue;
        }
        let facet = EntityFacet {
            trust: seed.trust,
            warmth: seed.warmth,
            facet_summary: seed.public_impression.clone(),
            updated_unix_ms: now,
        };
        let entity = Entity {
            entity_id: EntityId::from(seed.seed_id.as_str()),
            canonical_name: seed.canonical_name,
            aliases: seed.aliases,
            hard_anchors: seed.hard_anchors,
            baseline_style: seed.baseline_style,
            public_profile: seed.public_impression,
            scoped_facets: BTreeMap::from([(ConfidentialityScope::Public, facet)]),
        };
        upsert_entity(conn, &entity, now, false)?;
    }
    for seed in seeds.seed_episodes {
        if !register_seed(conn, &seed.seed_id, now)? {
            continue;
        }
        let arena_key = seed_arena(&seed.confidentiality);
        let episode_id = Uuid::now_v7();
        insert_episode(
            conn,
            &LongTermEpisode {
                attachments: Vec::new(),
                episode_id,
                arena_key,
                disclosure: seed_disclosure(seed.disclosure, &seed.confidentiality),
                disclosure_source: DisclosureSource::Seed,
                label: SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: seed.confidentiality,
                },
                source: EpisodeSource::DirectObserved,
                confidence: 1.0,
                base_salience: seed.salience,
                content: seed.content,
                embedding: None,
                created_unix_ms: now,
                valid_from_unix_ms: now,
                entity_ids: seed
                    .linked_seed_entities
                    .iter()
                    .map(|id| EntityId::from(id.as_str()))
                    .collect(),
            },
            dim,
        )?;
        origins.seed_episodes.insert(episode_id);
        changed = true;
    }
    if changed {
        origins.save(conn)?;
    }
    Ok(())
}

fn register_seed(conn: &Connection, seed_id: &str, now: UnixMs) -> Result<bool, PcsError> {
    if seed_id.trim().is_empty() {
        return Err(storage("empty SQLite seed_id"));
    }
    let count = conn.execute(
        "INSERT INTO seed_registry (seed_id,applied_unix_ms) VALUES (?1,?2) ON CONFLICT(seed_id) DO NOTHING",
        (seed_id, now.0),
    ).map_err(storage)?;
    Ok(count == 1)
}

fn read_consistent(conn: &mut Connection, dim: usize) -> Result<StoreSnapshot, PcsError> {
    let read = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .map_err(storage)?;
    let snapshot = StoreSnapshot {
        entities: read_entities(&read)?,
        episodes: read_episodes(&read, dim)?,
    };
    read.commit().map_err(storage)?;
    Ok(snapshot)
}

fn read_entities(conn: &Connection) -> Result<Vec<Entity>, PcsError> {
    let mut query = conn.prepare_cached(
        "SELECT entity_id,canonical_name,aliases_json,hard_anchors_json,baseline_style,public_profile FROM entities ORDER BY entity_id"
    ).map_err(storage)?;
    let mut result = BTreeMap::new();
    let mut rows = query.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let id: String = row.get(0).map_err(storage)?;
        result.insert(
            id.clone(),
            Entity {
                entity_id: EntityId::from(id.as_str()),
                canonical_name: row.get(1).map_err(storage)?,
                aliases: json_column(row, 2)?,
                hard_anchors: json_column(row, 3)?,
                baseline_style: row.get(4).map_err(storage)?,
                public_profile: row.get(5).map_err(storage)?,
                scoped_facets: BTreeMap::new(),
            },
        );
    }
    let mut query = conn.prepare_cached(
        "SELECT entity_id,scope_key,confidentiality_json,trust,warmth,facet_summary,updated_unix_ms FROM entity_scoped_facets"
    ).map_err(storage)?;
    let mut rows = query.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let id: String = row.get(0).map_err(storage)?;
        let key: String = row.get(1).map_err(storage)?;
        let scope: ConfidentialityScope = json_column(row, 2)?;
        if key != scope_key(&scope) {
            return Err(storage(
                "SQLite entity facet scope_key disagrees with its security scope",
            ));
        }
        let facet = EntityFacet {
            trust: row.get(3).map_err(storage)?,
            warmth: row.get(4).map_err(storage)?,
            facet_summary: row.get(5).map_err(storage)?,
            updated_unix_ms: UnixMs(row.get(6).map_err(storage)?),
        };
        validate_facet(&facet)?;
        let entity = result
            .get_mut(&id)
            .ok_or_else(|| storage("orphan SQLite entity facet"))?;
        entity.scoped_facets.insert(scope, facet);
    }
    Ok(result.into_values().collect())
}

fn json_column<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> Result<T, PcsError> {
    let text: String = row.get(column).map_err(storage)?;
    serde_json::from_str(&text).map_err(storage)
}

fn read_episodes(conn: &Connection, dim: usize) -> Result<Vec<StoredEpisode>, PcsError> {
    let origins =
        SeedOrigins::load(conn)?.ok_or_else(|| storage("missing episode seed origins"))?;
    let mut query = conn
        .prepare_cached(
            "SELECT episode_id,entity_id FROM episode_entity_edges ORDER BY episode_id,entity_id",
        )
        .map_err(storage)?;
    let mut rows = query.query([]).map_err(storage)?;
    let mut links = BTreeMap::<String, Vec<EntityId>>::new();
    while let Some(row) = rows.next().map_err(storage)? {
        let episode: String = row.get(0).map_err(storage)?;
        let entity: String = row.get(1).map_err(storage)?;
        links
            .entry(episode)
            .or_default()
            .push(EntityId::from(entity.as_str()));
    }
    let mut audit = BTreeMap::<String, Vec<Audit>>::new();
    let mut invalidations = BTreeMap::new();
    let mut history = conn.prepare_cached(
        "SELECT episode_id,change_json FROM episode_change_log ORDER BY episode_id,change_id DESC"
    ).map_err(storage)?;
    let mut records = history.query([]).map_err(storage)?;
    while let Some(record) = records.next().map_err(storage)? {
        let id: String = record.get(0).map_err(storage)?;
        let events = audit.entry(id.clone()).or_default();
        let change: Audit = json_column(record, 1)?;
        if let Audit::Invalidate {
            reason: Some(reason),
            ..
        } = &change
        {
            invalidations.insert(id, reason.clone());
        }
        if events.len() < MAX_AUDIT_PREVIEW {
            events.push(change);
        }
    }
    let mut query = conn.prepare_cached(
        "SELECT episodes.episode_id,arena_key,integrity_level,confidentiality_json,source_type,confidence,base_salience,
                content,embedding_f32_le,created_unix_ms,last_accessed_unix_ms,valid_from_unix_ms,
                invalidated_at_unix_ms,access_count,(SELECT refs_json FROM episode_media WHERE episode_media.episode_id=episodes.episode_id),
                d.tier,d.decided_by,x.previous_id,x.reason,x.original_tier
         FROM episodes LEFT JOIN episode_disclosure d ON d.episode_id=episodes.episode_id
         LEFT JOIN episode_edits x ON x.episode_id=episodes.episode_id
         ORDER BY created_unix_ms,episodes.episode_id"
    ).map_err(storage)?;
    let mut rows = query.query([]).map_err(storage)?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().map_err(storage)? {
        let id: String = row.get(0).map_err(storage)?;
        let key: String = row.get(1).map_err(storage)?;
        let source: String = row.get(4).map_err(storage)?;
        let blob: Option<Vec<u8>> = row.get(8).map_err(storage)?;
        let confidence = row.get(5).map_err(storage)?;
        let base_salience = row.get(6).map_err(storage)?;
        if !unit(confidence) || !unit(base_salience) {
            return Err(storage("SQLite episode has invalid confidence or salience"));
        }
        let access_count =
            u64::try_from(row.get::<_, i64>(13).map_err(storage)?).map_err(storage)?;
        if access_count == 0 {
            return Err(storage("SQLite episode has zero access_count"));
        }
        let episode_id = Uuid::parse_str(&id).map_err(storage)?;
        let source = decode_source(&source)?;
        let edit = if let Some(tier) = row.get::<_, Option<String>>(19).map_err(storage)? {
            Some(Edit {
                previous_id: row
                    .get::<_, Option<String>>(17)
                    .map_err(storage)?
                    .map(|id| Uuid::parse_str(&id))
                    .transpose()
                    .map_err(storage)?,
                reason: row.get(18).map_err(storage)?,
                original_tier: Disclosure::parse(&tier)
                    .ok_or_else(|| storage("invalid manual tier"))?,
            })
        } else {
            None
        };
        let inspection_source = if edit.is_some() {
            "manual"
        } else {
            origins.inspection_source(episode_id, source)
        };
        let label = SecurityLabel {
            integrity: decode_integrity(row.get(2).map_err(storage)?)?,
            confidentiality: json_column(row, 3)?,
        };
        let stored_tier: Option<String> = row.get(15).map_err(storage)?;
        let stored_source: Option<String> = row.get(16).map_err(storage)?;
        let has_tier = stored_tier.is_some();
        let (disclosure, disclosure_source) = match (stored_tier, stored_source) {
            (Some(tier), Some(decided_by)) => (
                Disclosure::parse(&tier)
                    .ok_or_else(|| storage("invalid SQLite disclosure tier"))?,
                DisclosureSource::parse(&decided_by)
                    .ok_or_else(|| storage("invalid SQLite disclosure source"))?,
            ),
            _ => (
                derived_disclosure(&label, source, inspection_source),
                DisclosureSource::Default,
            ),
        };
        found.push(StoredEpisode {
            inspection_source,
            edit,
            audit: audit.remove(&id).unwrap_or_default(),
            invalidation_reason: invalidations.remove(&id),
            has_tier,
            episode: LongTermEpisode {
                attachments: row
                    .get::<_, Option<String>>(14)
                    .map_err(storage)?
                    .map(|json| serde_json::from_str(&json))
                    .transpose()
                    .map_err(storage)?
                    .unwrap_or_default(),
                episode_id,
                arena_key: ArenaKey::from(key.as_str()),
                label,
                disclosure,
                disclosure_source,
                source,
                confidence,
                base_salience,
                content: row.get(7).map_err(storage)?,
                embedding: blob
                    .as_deref()
                    .map(|blob| decode_embedding(blob, dim))
                    .transpose()?,
                created_unix_ms: UnixMs(row.get(9).map_err(storage)?),
                valid_from_unix_ms: UnixMs(row.get(11).map_err(storage)?),
                entity_ids: links.remove(&id).unwrap_or_default(),
            },
            last_accessed_at: UnixMs(row.get(10).map_err(storage)?),
            invalidated_at: row.get::<_, Option<i64>>(12).map_err(storage)?.map(UnixMs),
            access_count,
        });
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::schema::{SeedEntity, SeedEpisode};

    fn seeds() -> SeedLoreFile {
        SeedLoreFile {
            seed_entities: vec![SeedEntity {
                seed_id: "ent_owner_default".into(),
                canonical_name: "阿泽".into(),
                aliases: vec!["泽哥".into()],
                hard_anchors: BTreeMap::from([("cli".into(), "local_principal".into())]),
                trust: 0.90,
                warmth: 0.85,
                baseline_style: "直接简短".into(),
                public_impression: "搭档".into(),
            }],
            seed_episodes: vec![SeedEpisode {
                seed_id: "mem_backstory_01".into(),
                content: "配置热载".into(),
                linked_seed_entities: vec!["ent_owner_default".into()],
                confidentiality: ConfidentialityScope::Public,
                salience: 0.75,
                disclosure: None,
            }],
        }
    }

    #[test]
    fn legacy_seed_origins_backfill_only_proven_imports_and_preserve_ambiguity(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("legacy.sqlite"),
            embedding_model_id: "test".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let mut conn = initialize(&options.path, &options, seeds(), UnixMs(10))?;
        let proven = read_consistent(&mut conn, 2)?.episodes[0]
            .episode
            .episode_id;
        drop(conn);
        let mut other = seeds();
        other.seed_episodes[0].seed_id = "second-seed".into();
        other.seed_episodes[0].confidentiality = ConfidentialityScope::ArenaScoped("team".into());
        let mut conn = initialize(&options.path, &options, other, UnixMs(20))?;
        let mut lookalike = read_consistent(&mut conn, 2)?
            .episodes
            .into_iter()
            .find(|row| row.episode.created_unix_ms == UnixMs(20))
            .ok_or("missing second seed")?
            .episode;
        let ambiguous = lookalike.episode_id;
        lookalike.episode_id = Uuid::now_v7();
        insert_episode(&conn, &lookalike, 2)?;
        let duplicate = lookalike.episode_id;
        lookalike.episode_id = Uuid::now_v7();
        lookalike.embedding = Some(vec![1.0, 0.0]);
        insert_episode(&conn, &lookalike, 2)?;
        // Simulate a pre-upgrade database. No manifest is supplied during migration.
        conn.execute(
            "DELETE FROM schema_meta WHERE meta_key=?1",
            [SEED_ORIGINS_KEY],
        )?;
        drop(conn);
        for _ in 0..2 {
            let mut conn =
                initialize(&options.path, &options, SeedLoreFile::default(), UnixMs(30))?;
            let rows = read_consistent(&mut conn, 2)?
                .episodes
                .into_iter()
                .map(|row| (row.episode.episode_id, row.inspection_source))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(rows[&proven], "seed_lore");
            assert_eq!(rows[&ambiguous], "direct_observed");
            assert_eq!(rows[&duplicate], "direct_observed");
            assert_eq!(rows[&lookalike.episode_id], "verified_turn");
        }
        Ok(())
    }

    #[test]
    fn failed_seed_batch_rolls_back_episodes_registry_and_provenance(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("atomic.sqlite"),
            embedding_model_id: "test".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let conn = initialize(&options.path, &options, seeds(), UnixMs(10))?;
        let records = |conn: &Connection| -> rusqlite::Result<(i64, i64, String)> {
            conn.query_row(
                "SELECT (SELECT count(*) FROM episodes), (SELECT count(*) FROM seed_registry),
                (SELECT meta_value FROM schema_meta WHERE meta_key=?1)",
                [SEED_ORIGINS_KEY],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        };
        let before = records(&conn)?;
        drop(conn);
        let mut batch = seeds();
        batch.seed_episodes[0].seed_id = "good".into();
        let mut invalid = batch.seed_episodes[0].clone();
        invalid.seed_id = "bad".into();
        invalid.salience = 1.5;
        batch.seed_episodes.push(invalid);
        assert!(matches!(
            initialize(&options.path, &options, batch, UnixMs(20)),
            Err(PcsError::Storage(_))
        ));
        let conn = initialize(&options.path, &options, SeedLoreFile::default(), UnixMs(30))?;
        assert_eq!(records(&conn)?, before);
        // Fail the last write, after both the new episode and its registration were inserted.
        conn.execute_batch("CREATE TRIGGER reject_origins BEFORE UPDATE ON schema_meta
            WHEN OLD.meta_key='episode_seed_origins_v1' BEGIN SELECT RAISE(ABORT, 'test write failure'); END")?;
        drop(conn);
        let mut retry = seeds();
        retry.seed_episodes[0].seed_id = "good".into();
        assert!(matches!(
            initialize(&options.path, &options, retry, UnixMs(40)),
            Err(PcsError::Storage(_))
        ));
        let conn = initialize(&options.path, &options, SeedLoreFile::default(), UnixMs(50))?;
        assert_eq!(records(&conn)?, before);
        Ok(())
    }

    #[test]
    fn sqlite_actor_schema_and_binary_codecs_follow_the_frozen_blueprint() -> Result<(), PcsError> {
        let blueprint = include_str!("../../../../IMPLEMENTATION_BLUEPRINT.md");
        let ddl = blueprint
            .split_once("## 2. 权威 SQLite")
            .and_then(|(_, section)| section.split_once("\x60\x60\x60sql"))
            .and_then(|(_, tail)| tail.split("\x60\x60\x60").next())
            .ok_or_else(|| storage("missing required SQLite DDL specification"))?;
        let spec = include_str!("../../../../v0.6/CORE_COGNITION_AND_MEMORY_SPEC.md");
        let checkpoints = spec
            .split_once("### 4.3")
            .and_then(|(_, s)| s.split_once("\x60\x60\x60sql"))
            .and_then(|(_, s)| s.split("\x60\x60\x60").next())
            .ok_or_else(|| storage("missing checkpoint DDL"))?;
        assert_eq!(
            SCHEMA.trim(),
            format!("{}\n{}", ddl.trim(), checkpoints.trim())
        );
        for (n, integrity) in [
            IntegrityLevel::UntrustedExternal,
            IntegrityLevel::TrustedPeer,
            IntegrityLevel::PrincipalVerified,
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(encode_integrity(integrity), n as i64);
            assert_eq!(decode_integrity(n as i64)?, integrity);
        }
        assert!(matches!(decode_integrity(3), Err(PcsError::Storage(_))));
        assert!(matches!(decode_integrity(-1), Err(PcsError::Storage(_))));
        let blob = encode_embedding(&[1.5, -0.5], 2)?;
        assert_eq!(blob, [0, 0, 192, 63, 0, 0, 0, 191]);
        assert_eq!(decode_embedding(&blob, 2)?, vec![1.5, -0.5]);
        assert!(matches!(
            decode_embedding(&blob, 3),
            Err(PcsError::Storage(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn sqlite_actor_cold_start_builds_before_ro_pool_and_reopens_without_reseeding(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("nested/pcs.sqlite3"),
            embedding_model_id: "test-embed".into(),
            embedding_dim: 2,
            read_connections: 2,
        };
        let (db, first) =
            SqliteStoreHandle::open_with_snapshot(options.clone(), seeds(), UnixMs(10), |store| {
                assert_eq!(std::thread::current().name(), Some("pcs-sqlite-writer"));
                assert_eq!(store.episodes.len(), 1);
                assert_eq!(store.entities.len(), 1);
                Ok(store.episodes[0].episode.episode_id)
            })
            .await?;
        let ro = db.read(|conn| {
            assert!(conn.is_readonly(rusqlite::DatabaseName::Main).map_err(storage)?);
            let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0)).map_err(storage)?;
            let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0)).map_err(storage)?;
            let tables: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
                [], |row| row.get(0),
            ).map_err(storage)?;
            let seed_count: i64 = conn.query_row("SELECT count(*) FROM seed_registry", [], |row| row.get(0)).map_err(storage)?;
            Ok((version, mode, tables, seed_count))
        }).await?;
        assert_eq!(ro, (1, "wal".to_owned(), 14, 2));
        assert!(matches!(
            SqliteStoreHandle::open(options.clone(), seeds(), UnixMs(11)).await,
            Err(PcsError::Storage(_))
        ));

        let id = Uuid::now_v7();
        let private = ConfidentialityScope::ArenaScoped("arena-a".into());
        let item = LongTermEpisode {
            attachments: vec![pcs_core::schema::MediaRef {
                id,
                media_type: "image/png".into(),
            }],
            episode_id: id,
            arena_key: "arena-a".into(),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: private,
            },
            source: EpisodeSource::ToolVerified,
            confidence: 0.8,
            base_salience: 0.4,
            content: "scoped".into(),
            embedding: Some(vec![1.5, -0.5]),
            created_unix_ms: UnixMs(20),
            valid_from_unix_ms: UnixMs(30),
            entity_ids: vec!["ent_owner_default".into()],
            disclosure: Disclosure::Sealed,
            disclosure_source: DisclosureSource::Judge,
        };
        assert!(db.write(WriteCommand::StoreEpisode(item)).await?);
        assert!(
            db.write(WriteCommand::InvalidateEpisode {
                episode_id: id,
                invalidated_at: UnixMs(35)
            })
            .await?
        );
        assert!(
            !db.write(WriteCommand::InvalidateEpisode {
                episode_id: id,
                invalidated_at: UnixMs(40)
            })
            .await?
        );
        let read = db.snapshot().await?;
        let stored = read
            .episodes
            .iter()
            .find(|row| row.episode.episode_id == id)
            .ok_or("missing stored episode")?;
        assert_eq!(stored.episode.embedding.as_deref(), Some(&[1.5, -0.5][..]));
        assert_eq!(
            stored.episode.attachments,
            [pcs_core::schema::MediaRef {
                id,
                media_type: "image/png".into()
            }]
        );
        assert_eq!(stored.invalidated_at, Some(UnixMs(35)));
        assert_eq!(
            (stored.episode.disclosure, stored.episode.disclosure_source),
            (Disclosure::Sealed, DisclosureSource::Judge)
        );
        assert_eq!(stored.episode.valid_from_unix_ms, UnixMs(30));
        assert_eq!(stored.episode.label.integrity, IntegrityLevel::TrustedPeer);
        db.close().await;

        let mismatch = SqliteOptions {
            embedding_dim: 3,
            ..options.clone()
        };
        assert!(matches!(
            SqliteStoreHandle::open(mismatch, seeds(), UnixMs(100)).await,
            Err(PcsError::Storage(_))
        ));
        let (reopened, snapshot) = SqliteStoreHandle::open(options, seeds(), UnixMs(100)).await?;
        assert_eq!(snapshot.episodes.len(), 2);
        assert_eq!(snapshot.episodes[0].episode.episode_id, first);
        assert_eq!(snapshot.episodes[0].episode.created_unix_ms, UnixMs(10));
        assert_eq!(snapshot.entities.len(), 1);
        reopened.close().await;
        Ok(())
    }

    fn episode(
        id: u128,
        scope: ConfidentialityScope,
        source: EpisodeSource,
        disclosure: Disclosure,
    ) -> LongTermEpisode {
        LongTermEpisode {
            attachments: Vec::new(),
            episode_id: Uuid::from_u128(id),
            arena_key: "room".into(),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: scope,
            },
            source,
            confidence: 0.9,
            base_salience: 0.9,
            content: format!("episode {id}"),
            embedding: None,
            created_unix_ms: UnixMs(5),
            valid_from_unix_ms: UnixMs(5),
            entity_ids: Vec::new(),
            disclosure,
            disclosure_source: DisclosureSource::Judge,
        }
    }

    #[test]
    fn failed_audit_insert_rolls_back_supersession_and_tier(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: directory.path().join("rollback.sqlite3"),
            embedding_model_id: "fixture".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let mut conn = initialize(&options.path, &options, SeedLoreFile::default(), UnixMs(1))?;
        let fixture = |id| {
            episode(
                id,
                ConfidentialityScope::Public,
                EpisodeSource::DirectObserved,
                Disclosure::Sealed,
            )
        };
        let old = fixture(1);
        let id = old.episode_id;
        execute(&mut conn, WriteCommand::StoreEpisode(old), 2)?;
        conn.execute_batch(
            "CREATE TRIGGER fail_edit BEFORE INSERT ON episode_edits
             BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END;
             CREATE TRIGGER fail_change BEFORE INSERT ON episode_change_log
             BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END;",
        )?;
        for command in [
            WriteCommand::EditEpisode {
                episode: fixture(2),
                edit: Edit {
                    previous_id: Some(id),
                    reason: Some("revision".into()),
                    original_tier: Disclosure::Sealed,
                },
            },
            WriteCommand::SetDisclosure {
                episode_id: id,
                tier: Disclosure::Shareable,
                decided_by: DisclosureSource::Principal,
                at: UnixMs(10),
            },
            WriteCommand::InvalidateAs {
                episode_id: id,
                at: UnixMs(11),
                actor: IntegrityLevel::PrincipalVerified,
                reason: None,
            },
        ] {
            assert!(execute(&mut conn, command, 2).is_err());
            let rows = read_consistent(&mut conn, 2)?.episodes;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].episode.episode_id, id);
            assert_eq!(rows[0].episode.disclosure, Disclosure::Sealed);
            assert!(rows[0].invalidated_at.is_none() && rows[0].audit.is_empty());
        }
        Ok(())
    }

    fn tiers(
        conn: &mut Connection,
    ) -> Result<BTreeMap<Uuid, (Disclosure, DisclosureSource)>, PcsError> {
        Ok(read_consistent(conn, 2)?
            .episodes
            .into_iter()
            .map(|row| {
                (
                    row.episode.episode_id,
                    (row.episode.disclosure, row.episode.disclosure_source),
                )
            })
            .collect())
    }

    #[test]
    fn disclosure_rows_commit_with_episodes_and_legacy_rows_derive_defaults(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("disclosure.sqlite"),
            embedding_model_id: "test".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let mut lore = seeds();
        let scoped = ConfidentialityScope::ArenaScoped("team".into());
        for (seed_id, scope, explicit) in [
            ("scoped-default", scoped.clone(), None),
            (
                "explicit",
                ConfidentialityScope::PrincipalPrivate,
                Some(Disclosure::Discretionary),
            ),
        ] {
            let mut seed = lore.seed_episodes[0].clone();
            seed.seed_id = seed_id.into();
            seed.content = seed_id.into();
            seed.confidentiality = scope;
            seed.disclosure = explicit;
            lore.seed_episodes.push(seed);
        }
        let mut conn = initialize(&options.path, &options, lore, UnixMs(1))?;
        let seeded = read_consistent(&mut conn, 2)?
            .episodes
            .into_iter()
            .map(|row| {
                (
                    row.episode.content.clone(),
                    (row.episode.disclosure, row.episode.disclosure_source),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            seeded["配置热载"],
            (Disclosure::Shareable, DisclosureSource::Seed)
        );
        assert_eq!(
            seeded["scoped-default"],
            (Disclosure::Sealed, DisclosureSource::Seed)
        );
        assert_eq!(
            seeded["explicit"],
            (Disclosure::Discretionary, DisclosureSource::Seed)
        );

        let rows = [
            (
                1,
                ConfidentialityScope::Public,
                EpisodeSource::DirectObserved,
            ),
            (2, scoped.clone(), EpisodeSource::SelfInferred),
            (3, scoped.clone(), EpisodeSource::DirectObserved),
            (
                4,
                ConfidentialityScope::PrincipalPrivate,
                EpisodeSource::ToolVerified,
            ),
        ];
        for (id, scope, source) in rows.clone() {
            assert!(execute(
                &mut conn,
                WriteCommand::StoreEpisode(episode(id, scope, source, Disclosure::Sealed)),
                2
            )?);
        }
        let stored = tiers(&mut conn)?;
        for (id, _, _) in &rows {
            assert_eq!(
                stored[&Uuid::from_u128(*id)],
                (Disclosure::Sealed, DisclosureSource::Judge)
            );
        }
        // A failing disclosure insert rolls back the episode in the same transaction.
        conn.execute_batch(
            "CREATE TRIGGER reject_disclosure BEFORE INSERT ON episode_disclosure
             BEGIN SELECT RAISE(ABORT, 'test write failure'); END",
        )?;
        let failed = execute(
            &mut conn,
            WriteCommand::StoreEpisode(episode(
                9,
                ConfidentialityScope::Public,
                EpisodeSource::DirectObserved,
                Disclosure::Shareable,
            )),
            2,
        );
        assert!(matches!(failed, Err(PcsError::Storage(_))));
        assert!(!tiers(&mut conn)?.contains_key(&Uuid::from_u128(9)));
        // Simulate a database written before MC-1.
        conn.execute_batch("DROP TABLE episode_disclosure")?;
        drop(conn);
        let mut conn = initialize(&options.path, &options, SeedLoreFile::default(), UnixMs(9))?;
        let derived = tiers(&mut conn)?;
        let expected = [
            (1, Disclosure::Shareable),
            (2, Disclosure::Sealed),
            (3, Disclosure::Discretionary),
            (4, Disclosure::Discretionary),
        ];
        for (id, tier) in expected {
            assert_eq!(
                derived[&Uuid::from_u128(id)],
                (tier, DisclosureSource::Default)
            );
        }
        let legacy_seeds = read_consistent(&mut conn, 2)?
            .episodes
            .into_iter()
            .filter(|row| row.inspection_source == "seed_lore")
            .map(|row| (row.episode.content, row.episode.disclosure))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(legacy_seeds["配置热载"], Disclosure::Shareable);
        assert_eq!(legacy_seeds["explicit"], Disclosure::Sealed);
        let written: i64 =
            conn.query_row("SELECT count(*) FROM episode_disclosure", [], |row| {
                row.get(0)
            })?;
        assert_eq!(written, 0);
        Ok(())
    }

    #[tokio::test]
    async fn set_disclosure_reports_missing_and_release_log_keeps_latest_records(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("release.sqlite"),
            embedding_model_id: "test".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let (db, _) = SqliteStoreHandle::open(options, SeedLoreFile::default(), UnixMs(1)).await?;
        let scoped = ConfidentialityScope::ArenaScoped("room".into());
        db.write(WriteCommand::StoreEpisode(episode(
            1,
            scoped.clone(),
            EpisodeSource::DirectObserved,
            Disclosure::Discretionary,
        )))
        .await?;
        let set = |id| WriteCommand::SetDisclosure {
            episode_id: Uuid::from_u128(id),
            tier: Disclosure::Shareable,
            decided_by: DisclosureSource::Principal,
            at: UnixMs(7),
        };
        assert!(!db.write(set(2)).await?);
        assert!(db.write(set(1)).await?);
        let row = db.snapshot().await?.episodes.remove(0);
        assert_eq!(
            (row.episode.disclosure, row.episode.disclosure_source),
            (Disclosure::Shareable, DisclosureSource::Principal)
        );
        let entries = (0..RELEASE_LOG_CAPACITY + 5)
            .map(|_| (Uuid::from_u128(1), RecallRelease::Shareable))
            .chain([(Uuid::from_u128(1), RecallRelease::Native)])
            .collect();
        assert!(
            db.write(WriteCommand::RecordRelease {
                viewer_arena: "viewer".into(),
                entries,
                at: UnixMs(8),
            })
            .await?
        );
        assert!(
            !db.write(WriteCommand::RecordRelease {
                viewer_arena: "viewer".into(),
                entries: vec![(Uuid::from_u128(1), RecallRelease::Native)],
                at: UnixMs(9),
            })
            .await?
        );
        assert!(
            db.write(WriteCommand::RecordRelease {
                viewer_arena: "later".into(),
                entries: vec![(Uuid::from_u128(1), RecallRelease::Pointer)],
                at: UnixMs(10),
            })
            .await?
        );
        let (count, oldest) = db
            .read(|conn| {
                conn.query_row(
                    "SELECT count(*), min(release_id) FROM memory_release_log",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .map_err(storage)
            })
            .await?;
        assert_eq!((count, oldest), (RELEASE_LOG_CAPACITY, 7));
        let latest = db.load_releases(2).await?;
        assert_eq!(latest.len(), 2);
        assert_eq!(latest[0].release, RecallRelease::Pointer);
        assert_eq!(latest[0].viewer_arena_key.as_ref(), "later");
        assert_eq!(latest[0].released_unix_ms, UnixMs(10));
        assert_eq!(latest[0].content.as_deref(), Some("episode 1"));
        assert_eq!(
            latest[0].label.as_ref().map(|label| &label.confidentiality),
            Some(&scoped)
        );
        assert_eq!(latest[1].release, RecallRelease::Shareable);
        assert!(latest[0].release_id > latest[1].release_id);
        db.close().await;
        Ok(())
    }
}

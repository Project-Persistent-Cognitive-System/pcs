# 存储契约

## 1. 事务边界

[sqlite_actor.rs](crates/pcs-modules/src/memory/sqlite_actor.rs) 由独立线程串行执行迁移、种子导入、写入和检查点。初始化完成后开放 WAL 只读连接。嵌入按启动维度读取有限的 little-endian f32。完整性 0、1、2 分别表示外部、同伴、委托人。未知编码拒绝解码。seed_id 重放幂等，冲突不覆盖原有身份。

| 数据 | 一致性与失效 |
| --- | --- |
| 情景与参与者 | 实体先落库，情景、边和有序媒体引用随写入提交。仅按已验证锚点认人 |
| 纠偏 | 旧情景保留。新版本、失效及审计同事务。手改正文不沿用旧向量和附件 |
| 近期窗口 | 每场域检查点按序号前进。与情景各自提交，不能把一份情景失效解释成所有窗口已撤销 |
| 心智 | 目标、驱力、关切和方法经验同步保存，近期审议原文不落盘 |
| 旁库 | [历史](crates/pcs-adapters/src/history.rs)与[插件快照](crates/pcs-adapters/src/plugin_store.rs)独立写入，禁止作为心智结算输入 |

## 2. 权威 SQLite 基础表

以下 DDL 与[检查点](v0.6/CORE_COGNITION_AND_MEMORY_SPEC.md)按顺序拼接，由 Rust 单测逐字对照 SCHEMA。保留 user_version 1。增量表由 MEDIA_SCHEMA、DISCLOSURE_SCHEMA、EDIT_SCHEMA 在同一实现中建表，分别管理媒体、披露与放行审计、修订链与变更记录。

```sql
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
```

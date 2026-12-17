# 回执、记忆与检查点

## 1. 事件身份

场域序号标记刺激，波次标记审议，任务标记执行，段序号标记交付。允许一条刺激引发多任务。发言仅保存实际交付前缀。中断后的未播文本不能成为 PCS 说过的话。模型生成、动作启动、工具返回、物理交付、目的达成各自取证。

## 2. 记忆

[归档器](../crates/pcs-modules/src/memory/mod.rs)按追加位置冻结窗口，重整前复核代次、取消、来源和失效。晚到同序号回执保留。外部发信人由硬锚点绑定，别名只影响召回。摘录无权创建意图或写人物档案。选行与预算见[摘录算法](../alpha/MEMORY.md)。

召回先验时间与清密范围。向量和词法产生情景及实体种子，PPR 只在原生可见的有效二部图上传播。[披露](../MEMORY_CONTINUITY_SPEC.md)独立决定是否给出跨域正文或指针。观察到某人不会提高输入完整性。

## 3. 心智

[动机仲裁](../alpha/DESIGN.md)仅采纳同场域、同标签、有效修订的广播。内部复核不产生独立外部样本。复盘最多三跳。到期事项保持原标签，提醒交付不能证明履约。

## 4. 恢复

### 4.3 检查点 DDL

场域恢复受追加水位约束。心智重启以非负挂钟差推进一次，再用单调时间。旧快照缺少新字段使用缺省值，禁止伪造经历。两张表接在[基础表](../IMPLEMENTATION_BLUEPRINT.md)之后。

```sql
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
```

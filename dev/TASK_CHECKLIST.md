# 验证门禁

从主仓根执行，要求递归检出、Rust 1.96.0、Python 3.11+。所有测试使用隔离实例。缺少模型或设备时标记未测。测试夹具不得向真实供应商发送请求。

```powershell
python -B dev/experiments/plugin-v2/topology.py --pins
cargo fmt --manifest-path dev/Cargo.toml --all -- --check
cargo clippy --manifest-path dev/Cargo.toml --workspace --all-targets --locked --offline -- -D warnings -D dead_code -D unused_imports
cargo test --manifest-path dev/Cargo.toml --workspace --all-targets --locked --offline
cargo test --manifest-path dev/Cargo.toml --workspace --doc --locked --offline
python -B dev/experiments/m0/test_metrics.py
python -B dev/experiments/alpha/test_audit.py
git diff --check
```

| 变更 | 验证对象 |
| --- | --- |
| 核心与并发 | 端口对象安全、单写快照、感知序号、可靠多播、撤销传播、队列饱和、取消释放、离散边界、时钟回拨 |
| 记忆 | DDL 与编码、种子幂等、过滤后 TopK 与 PPR、放行审计、晚到回执、无效行号、重启和二次重整 |
| 注意与动机 | [M0 九条件与 A/A](experiments/m0/README.md)、[M1 边界及节律](experiments/m1/README.md)，入站、静默、交付和履约分列 |
| 模型与控制 | 回环真实协议、计费缺项、截断、重试、配置冲突、失效与鉴权。运行 `test_config/control-auth-offline.py` 和 `dev/experiments/control_history.py` |
| 扩展与分发 | [真实进程与覆盖](experiments/alpha/README.md)、[四仓指针](alpha/REPOSITORIES.md)、[构建及解包](../README.md)。默认测试跳过的用例须另验 |

静态门禁按 [AGENTS](../AGENTS.md) 执行。稳定后一次维护 AOCI，执行 `verify`、`check`、`cognition system relations --json` 与 `index agent guide --agent codex --json`。没有孤立条目、悬空关系或未接线实现才能收尾。行为研究按[已冻结条件](alpha/ACCEPTANCE.md)分组，旧结论与新构建复验分开记录。

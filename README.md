# PCS · 0.1.1-alpha.3

PCS 在同一进程维护持续心智。外界感知、到期事项和空闲机会共用注意与执行通路。模型提出想法和动作，宿主核对权限、广播、实际交付和后续证据。无动作也能发生一次有效决定。

| 从这里读 | 实现范围 |
| --- | --- |
| [认知与行动](dev/alpha/DESIGN.md) · [动力学](research/architecture/homeostatic-emergence-mathematical-foundations.md) | 关切、目的、复核、经验、连续控制 |
| [记忆](dev/alpha/MEMORY.md) · [披露](dev/MEMORY_CONTINUITY_SPEC.md) | 发信归属、原话归档、按需选读、纠偏 |
| [架构与权限](research/architecture/pcs-architecture-rfc-v0.4.md) · [存储](dev/IMPLEMENTATION_BLUEPRINT.md) | 端口、并发、票据、数据所有权 |
| [模型目录](dev/PROVIDER_MODEL_CATALOG_SPEC.md) · [计量](dev/BILLING.md) · [控制 API](dev/CONTROL_API.md) | 候选、协议、尝试、遥测、配置 |
| [开发套件](dev/plugin-kit/README.md) · [进程插件](dev/PLUGIN_API.md) · [语音](plugins/live-voice/README.md) | 安装、授权、热替换与组合 |
| [实测与反例](dev/alpha/RESULTS.md) · [方法来源](research/references/reading-list.md) · [验证](dev/TASK_CHECKLIST.md) | 样本、对照、重跑和适用边界 |

## 获取与贡献

从 [四仓集成说明](dev/alpha/REPOSITORIES.md) 递归检出，按 [工程规范](AGENTS.md) 从 `main` 创建短分支。版本标签对应固定提交和依赖清单。0.1.1-alpha.3 沿用已有记忆系统、清单 API 2 和控制 API v1，新增跨仓契约验证、三平台源码 CI 与 Windows 发行包来源核验。自有代码和文档采用 [Apache-2.0](LICENSE)，第三方材料沿用各自条款，见[分发声明](THIRD_PARTY_NOTICES.md)。报告问题时先移除身份、模型密钥和对话原文，敏感问题只交给仓库维护者。

## Windows x64

[四仓检出与还原](dev/alpha/REPOSITORIES.md)。从递归检出的主仓根目录执行，使用 Rust 1.96.0、Python 3.11+、Node.js 26。示例使用 Cargo 默认输出路径。打包目录中不能有同名文件。

```powershell
npm.cmd ci --prefix webui
cargo fetch --manifest-path dev/Cargo.toml --locked
cargo fetch --manifest-path dev/plugin-kit/Cargo.toml --locked
cargo fetch --manifest-path plugins/live-voice/Cargo.toml --locked
python -B dev/experiments/plugin-v2/topology.py --pins
python -B dev/release/contract.py
cargo build --manifest-path plugins/live-voice/Cargo.toml --release --locked
cargo build --manifest-path dev/Cargo.toml --release --locked -p pcs-app
python -B dev/release/package.py --binary dev/target/release/pcs-app.exe --out ../pcs-build
python -B dev/release/smoke.py --archive ../pcs-build/PCS-0.1.1-alpha.3-windows-x64.zip
```

解压运行 `Start.cmd`，按[启动与配对](dev/release/README.md)连接回环控制台。默认离线，插件未启用。外部进程具有本机用户权限，仅安装可信载荷。旧安装包不能代表工作树中的记忆与路由修订。

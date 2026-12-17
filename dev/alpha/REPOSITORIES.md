# 四仓集成与发布

GitHub 组织 [Project-Persistent-Cognitive-System](https://github.com/Project-Persistent-Cognitive-System)。四仓各自维护 Git、AOCI、变更审查和工作流。两个 SDK 检出必须指向同一提交。主仓 [gitlinks](../../.gitmodules) 固定完整组合，禁止按分支最新值装配。

| 仓库 | 集成路径 | 版本来源 | 约束 |
| --- | --- | --- | --- |
| [pcs](https://github.com/Project-Persistent-Cognitive-System/pcs) | 根 | [Cargo.toml](../Cargo.toml) | 宿主五包与产品同号，集成使用 dev/Cargo.lock |
| [pcs-webui](https://github.com/Project-Persistent-Cognitive-System/pcs-webui) | webui | package.json | 产品同号，package-lock.json 两处一致，控制 API /api/v1 |
| [pcs-sdk](https://github.com/Project-Persistent-Cognitive-System/pcs-sdk) | dev/plugin-kit 与 plugins/live-voice/sdk | 三包 Cargo.toml | 三包同号，清单 API 2，IPC pcs.plugin.v2 |
| [pcs-plugin-live-voice](https://github.com/Project-Persistent-Cognitive-System/pcs-plugin-live-voice) | plugins/live-voice | Cargo.toml | 独立编号，manifest 和 WebUI 设置夹具相同 |

## 版本与兼容性

一个发布单元用一个 SemVer。正式版修复、兼容功能和不兼容变更分别提升 patch、minor、major。0.x 期间对外破坏性变更至少升 minor 并提供迁移说明。预发布用 `-alpha.N`、`-beta.N`、`-rc.N`，N 从 1 开始。既有无序号 alpha 保持原样。纯工程治理可以只产生新的提交，不能重发旧组件版本。发布序列只比较同一仓库。

主仓 [contract.py](../release/contract.py) 读取真实版本和接口，随 ZIP 记录四个提交、四份依赖锁摘要和契约。控制 API、清单 API、IPC 和端口（如 `music.bpm@1`）分别演进。可选能力必须显式协商，新增不兼容格式需要新契约；当前 v2 严格检查未知清单字段。替换和执行仍由宿主授权。声明匹配只证明格式条件，平台联调由对应提交的成功 CI 证明，正式支持范围以发行说明为准。

| 集成基线 | WebUI | SDK | Live Voice | 适用范围 |
| --- | --- | --- | --- | --- |
| 0.1.1-alpha | 0.1.1-alpha | 0.1.1-alpha | 0.1.1-alpha | 历史标签，保存在非公开开发历史中 |
| 0.1.1-alpha.3 | 0.1.1-alpha.3 | 0.1.1-alpha | 0.1.1-alpha | 本轮集成目标，Windows x64 试用包，其他平台只作源码验证 |

## 开发和维护

1. 从最新 `main` 建短分支，按 [AGENTS](../../AGENTS.md) 的类型和主题命名。PR 使用 Conventional Commits 标题，解释契约影响、回退和验证。默认 squash。维护线 `release/X.Y` 只接必要的主干修复，回移保留原提交引用。
2. 各组件先通过本仓门禁、AOCI 校验和 PR 合并。SDK 变化先更新语音仓的 sdk，再把 SDK、语音、WebUI **合并后**的 SHA 以一份集成 PR 更新到主仓。若只有部分组件变化，其他 gitlink 保持不动。组件构建成功不会自动改写上游。
3. 主仓 PR 按固定提交递归检出，在三平台运行契约、Rust、真实子进程与离线回放。Windows 另用本地服务跑浏览器、打包和解包验收。允许 fork 发起只读 PR。检出只使用上游固定仓库及校验过的指针，不读取部署密钥。
4. 获授权且对应组合验收通过后，在已合入主干或对应维护线的提交创建附注标签，例如 `git tag -a vX.Y.Z -m "PCS X.Y.Z"`，正式版优先签名。只推送选定标签，不推送本地检查点。CI 对新版本标签生成发行草稿。人工检查四仓版本、摘要、变更和支持范围后发布。失败保留证据，修正内容须使用新版本。旧标签禁止移动、重发或推断补打。
5. 回滚以旧产品提交及其原始 gitlink、制品校验和与匹配的数据备份为单位。共享分支用 revert 修复，禁止强制重置。持久化格式升级前说明降级限制。

## 检出与复验

```sh
git clone --recurse-submodules https://github.com/Project-Persistent-Cognitive-System/pcs.git
cd pcs
git submodule status --recursive
python -B dev/experiments/plugin-v2/topology.py --pins
python -B dev/release/test_contract.py
python -B dev/release/contract.py
```

先为三个 Cargo.toml 执行 cargo fetch --locked，工具链固定 Rust 1.96.0。完整流程见 [门禁](../TASK_CHECKLIST.md)。构建和验包使用同一干净提交，输出放在仓库外。公开起点之前的提交、实验编号和旧标签保留在独立私有历史仓。它们不在公开提交树中，也不得在公开仓补打同名标签。请勿将私有仓的分支、标签或镜像推送到公开仓。

## 自动化权限

[集成工作流](../../.github/workflows/ci.yml) 通过只读令牌从官方仓库检出固定提交，不保留 Git 凭据。语音的内层 SDK 与主仓直接依赖必须相同。普通 PR 在 GitHub 托管的临时环境运行，不向外部贡献提供密钥，不用特权事件执行 PR 代码。仅官方新标签的草稿作业有内容写权限。主干只接受经过三平台检查的 PR，须解决评审讨论，禁止强推、删除和合并提交。

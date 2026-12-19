# 实验入口

从递归检出的主仓执行。`$w` 为仓外工作目录，各输出路径须为新目录。`$A`、`$B` 为可执行文件。Rust 1.96.0、Python 3.11+、Node.js 26。[预注册判据](../../alpha/ACCEPTANCE.md)与[观测结果](../../alpha/RESULTS.md)分开。

## 离线门禁

```powershell
python -B dev/experiments/alpha/test_audit.py
python -B test_config/control-auth-offline.py --binary $B
python -B dev/experiments/control_history.py $B
$env:PCS_VOICE_PACKAGE = $voice
$env:PCS_M0_TRACE = "$w/replay.json"
cargo test --manifest-path dev/Cargo.toml --locked --offline -p pcs-app -- --ignored --test-threads=1
```

`$voice` 为同版[语音进程包](../../../plugins/live-voice/README.md)。必须分别命中 real_extension_actions、real_composed_practice、native_voice_replay、replay_matrix。单次回放与[M0 九条件](../m0/README.md)分列。脚本控制的正例不能计入自然行为比例。

## 覆盖

```powershell
pwsh -NoProfile -File dev/experiments/alpha/coverage.ps1 -Out "$w/coverage" -LlvmBin $llvm -VoicePackage $voice
python -B dev/experiments/alpha/production.py "$w/coverage" --reference $previous
python -B dev/experiments/alpha/production.py "$w/coverage/expanded" --reference $previous
```

`$llvm` 必须匹配 rustc 的 LLVM 版本。生产行统计需 tree-sitter 与 tree-sitter-rust。`$previous` 指向对照源码根。基础组与扩展组分母分开，未命中行按生产路径、错误路径和测试夹具复核。

## 固定权重

```powershell
$run = @('--server', $server, '--model', $model, '--device', 'Vulkan1')
python -B dev/experiments/alpha/local.py @run --binary $A $B --out "$w/pairs"
python -B dev/experiments/alpha/catalog.py @run --binary $B --out "$w/catalog"
python -B dev/experiments/alpha/observe.py @run --binary $B --out "$w/observed"
python -B dev/experiments/alpha/observe_control.py --binary $A $B --out "$w/control"
python -B dev/experiments/alpha/soak.py @run --binary $B --seconds 8400 --out "$w/soak"
```

每轮绑定模型、宿主、输入和采样参数。只启动本地回环服务。Vulkan 设备按机器选择。生成模型实测，判别与向量替身单列。加速机会、默认空闲窗、模拟日和实钟驻留不能合并。walltime.py 区分确认与延期组，短冒烟只验接线。

[审计器](audit.py)按身份核对前史、后续决定、执行、重启与实际尝试。无广播、明确搁置、失效、失败和未完成分别报告。原始证据只在隔离目录处理。

## 跨来源身份对照

[identity.py](identity.py) 每次启动干净的宿主，安装两个合成 Node 插件，授权三处私聊只收信。目标两端来自不同插件，第三人的位置和平台交替。每个事件原号重投一次，私域规划须恰好看到三条按序排列的原话。全程不接入真人账号。

Python 另需 `jsonschema` 和 `referencing`。运行时将 `$A`、`$C` 设为改动前后可执行文件，`$w` 设为仓外空目录，`$cfg` 仅指向已获授权的测试模型清单。省略 `--provider-config` 只验链路。指定后每个场景向 DeepSeek 官方接口提交一次合成私域规划，可能产生费用。请求与回答仅留在实验目录。

```powershell
$experiment = 'dev/experiments/alpha/identity.py'
python -B $experiment --binary $C --out "$w/dry" --cases press copy
python -B $experiment --binary $A --out "$w/before" --provider-config $cfg
python -B $experiment --binary $C --out "$w/after" --provider-config $cfg
python -B $experiment --compare "$w/before" "$w/after" --out "$w/review"
python -B dev/experiments/alpha/identity_replay.py --binary $C --compare "$w/before" "$w/after"
```

同一模型 `deepseek-flash` 关闭思考，温度 0，输出上限 460。两版均回传真实的有效规划提议，核对私域广播和退出后的心智检查点。判别、嵌入、前史规划与后续表达使用替身，计量取远端规划回执。无效 JSON、动作参数错误或截断单列，替身静默不计模型决定。

先看 `review.json` 中隐去组名和结构化身份字段的乱序规划。只有具体措辞或动作方案明确将两次经历归于同一人或不同人时才计可读判断。仅复述细节、建议询问、表达不确定都算未定。再用 `key.json` 检查所引发言行、同人或异人判断及落库数量。评阅者仍可能由模型提及的行号或称呼猜出组别。

[留出组](identity_holdout.py)用同一流程替换 `$experiment`，另用全新目录。两组均须记录所有预定题，不能拿子集执行比较。离线 [identity_replay.py](identity_replay.py) 核对所有源场域及检查点中归因所引事件，按同人、异人、未定各取首个可用正确样本，在临时宿主重新提交其原始规划，重启后检查私域既有印象及公开域排除。缺样单列，回放不计新模型决定。

### 开发组观测

合成故事设定 4 个连续经历、4 个异人和 2 个不足以判断的关系。五次询问具体安排，五次泛问刚才有什么值得留意。没有直接询问身份。A 为旧宿主，B 在规划中增加可选身份字段，C 保持可选并明确记录方式，D、E 要求在关系和弃权中选一个，E 对证据要求更高。C、D、E 用 B 的完整请求改写提示或模式后在同一服务重放。

| 条件 | 正确同人 / 4 | 正确异人 / 4 | 错报同人 | 错报异人 | 未定 | 输入 / 输出 token |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A 无结构字段 | — | — | — | — | — | 14,272 / 1,199 |
| B 可选 | 0 | 0 | 0 | 0 | 10 | 14,362 / 1,358 |
| C 可选并说明用法 | 1 | 2 | 0 | 0 | 7 | 14,592 / 1,382 |
| D 必填可弃权 | 4 | 3 | 3 | 0 | 0 | 14,112 / 1,391 |
| E 必填强调保守 | 2 | 3 | 1 | 1 | 3 | 14,152 / 1,289 |

五组各 10 份有效规划。人工按规划文字和动作指令读出明确同人，A 为 1/4，B 为 2/4。明确分开为 3/4 和 4/4，A 有一题判断与打算说的话矛盾。两版在两个泛问的同人情境均串起事件，未明确关联发信人。B 未留下结构化记录。C 三次提议都恰为第 1 和第 3 行，不能排除位置偏差。重放时 C、D、E 各命中 8,960 个缓存 token，A、B 均为 0，输入顺序与重复前缀不同，不能据此推导缓存提升。印刷摊只报到一位志愿者，B、C 都能合并两个来源，却各自多算了餐份。D 把转述和两组不足材料都判成同人，E 仍误并重复公告，且把风筝的同一人误拆。选择 C 优先减少错误写入，成本与召回须分别评估。

[提示对照](identity_choice.py)指定 `--source` 为开发组 B 或 C 请求目录，`--arm` 为 B、C、D 或 E，`--out` 为新目录。付费重放还须指定 `--provider-config $cfg --binary $C`，每题都在隔离宿主重建合成请求并核对全文和行号，仅发送重新生成的内容。C 的 10 份真实生成另用 `identity_replay.py --binary $C --compare $before $initial --choice-c $choices` 验证。三路径依次对应 A、B、C 的存档。最终宿主重新编译出的 10 份请求均与 C 的原始请求逐字一致，回传这些原始结果后恰好存入 3 份正确假设。各取一个同人、异人、未定样本重启，私域印象和公开排除均通过。

### 独立留出

冻结候选 C 后另换 6 个故事，按同人、异人、未知各 2 例，每类各有一次实际安排和一次开放问题。A、C 直接运行真实规划各 6 次，全数有效。A 8,592 入、842 出，C 8,784 入、844 出，输入增加 2.2%，均未命中缓存。程序核对 18 个来源的场域和配对顺序。

- 可读归因两版均为同人 1/2、异人 2/2。陶器能将前一来源的人名与后一来源的作品名连起来，口琴只复述了经过。两版在接驳车申请人数不明时都推断为两人。C 还把无关的设备消息混入座位安排。
- C 仅写入一条正确的异人判断，另五次省略，未观察到错误写入。重启验证了该异人记录与一条未定材料，没有可重启的同人样本。开发组和留出组不可合并计算模型泛化率。
- 结论仅支持来源追踪、可选记录和受限再读的链路可用。留出组没有显示认人准确率提升。模型能在一次规划中使用某种关系，也常不把关系显式记录。泛问仍由外界触发，未测试无人输入时主动探索、长期人格变化、真实语音或跨账户核验。
- 本次 A/B/C 二进制 SHA-256 前缀依次为 `3b0b0f5d895d`、`b6580785d2b7`、`1cd8199b9d1f`。62 次真实规划及对照回放共 88,866 输入、8,305 输出。单次连通探针另 34 入、1 出。未调用远端 Jev、嵌入或语音。
- 修正观察实体的资料编辑后，另用 `3b42228ab09e` 离线重放开发 10 题和留出 6 题。逐字核对模型输入，检查实际入库、重启与公开排除，记录分别为 3 条和 1 条。未产生新推理。

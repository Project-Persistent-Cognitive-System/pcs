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

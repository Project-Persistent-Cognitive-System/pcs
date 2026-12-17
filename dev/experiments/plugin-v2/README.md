# 插件验证

- `python -B dev/experiments/plugin-v2/topology.py --pins` 在主仓核八个成员、组件版本、独立锁与递归子模块提交。两份 SDK 必须指向同一提交。
- [真实进程测试](../alpha/README.md)覆盖安装授权、换代、标量组合与语音回放。[解包测试](../../release/smoke.py)检查实际发行布局和重启。
- 在 SDK 工作区构建 `cargo build --release --example roundtrip --locked`。从主仓运行 `python -B dev/experiments/plugin-v2/measure.py <可执行文件> --repeat 3`。按实例数分别报告往返、撤销各阶段、吞吐、采样 RSS 与 CPU。RSS 含共享页，短命进程可能漏采。旧 Windows 32 实例饱和往返中位数未达当时目标，不能只报最快一轮。

离线回放不验证云端语音、真实设备、多人通话或跨平台时延。

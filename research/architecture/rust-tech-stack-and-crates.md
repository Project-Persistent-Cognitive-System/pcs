# 编译边界

[集成清单](../../dev/Cargo.toml)声明八个成员。Rust 2021，验证固定 1.96.0。版本与特性取各仓 Cargo.lock。[拓扑检查](../../dev/experiments/plugin-v2/topology.py)读取离线锁定元数据和 Git 指针。

| 包 | 仓内依赖 | 所有权 |
| --- | --- | --- |
| pcs-core | 无 | 类型、安全格、时钟、状态、总线、异步端口与纯计算。禁止 unsafe、网络、数据库、外围实现 |
| pcs-infra | core | 配置、模型路由、协议、许可、媒体和计量 |
| pcs-modules | core | 认知与执行、SQLite 记忆、过滤后的向量检索与图扩散 |
| pcs-adapters | core | 本机感知与交付、控制接口、历史旁库、工具和插件快照 |
| pcs-app | 以上四包、plugin-ipc | 唯一集成入口，管理运行时、静态扩展、进程与路由 |
| pcs-plugin-protocol | 无 | v2 消息与边界值 |
| pcs-plugin-ipc | plugin-protocol | 有界传输、通道与平台适配 |
| pcs-plugin-sdk | plugin-ipc 与其协议类型 | 扩展运行时、快照、观察、动作和回执 |

三个实现包互不引用。跨层接口进入 core，禁止创建 util 或 common 中转包。独立插件只接 SDK，三个基础包不依赖宿主五包。WebUI 经网关消费控制 API，不读宿主数据库。语音只接[固定 SDK](../../dev/alpha/REPOSITORIES.md)。

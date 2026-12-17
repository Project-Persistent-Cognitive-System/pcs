# PCS 许可与再分发

自有代码、示例和文档采用 [Apache License 2.0](LICENSE)。第三方软件、数据、商标及图标保留各自的权利与条款。仓库中的供应商名称仅用于标识兼容接口。PCS 不包含供应商模型、服务授权或音频素材库。

| 分发对象 | 条款与来源 |
| --- | --- |
| 宿主源码 | [Cargo.lock](dev/Cargo.lock) 固定依赖。第三方 Rust 源码不随本仓交付。可用 Cargo 元数据核对版本、SPDX 表达式和上游仓库。 |
| 界面与网关 | [WebUI 声明](webui/THIRD-PARTY.txt) 覆盖 JS、CSS、运行时辅助代码及图标，构建时核对已引入模块的版本。 |
| 插件套件 | [SDK 声明](dev/plugin-kit/THIRD_PARTY_NOTICES.md) 列出协议生成工具和锁定依赖。 |
| 实时语音 | [插件打包说明](plugins/live-voice/README.md) 规定原生包与授权文件须一起分发，包含 Mozilla 信任锚的 [CDLA 文本](https://cdla.dev/permissive-2-0/)。 |

## Windows 集成包

[打包器](dev/release/package.py) 从 Windows x64 锁定图收集宿主普通、构建及传递依赖，包括可能未链接到最终程序的部分。包根 LICENSE 附 Apache-2.0 全文。THIRD-PARTY.txt 含界面、网关及 Rust 依赖的来源与许可，COPYRIGHT-library.html 随 Rust 1.96.0 标准库提供。plugin-kit 内有套件和实时语音各自的附带声明。未核对前不要单独拆分程序和声明。

- eventsource-stream 0.2.3 的[上游声明](https://github.com/jpopesculian/eventsource-stream/blob/3d46f1c758f9ee4681e9da0427556d24c53f9c01/Cargo.toml)允许 MIT 或 Apache-2.0。本包选用 Apache-2.0。
- ring 的 BoringSSL、fiat、once_cell 与各源文件 ISC 署名共同适用。同版 ring 的分文件署名见 plugin-kit/live-voice.THIRD-PARTY.txt。另收录 regex-syntax 的 Unicode 数据及 tracing-core 的 spin 声明。
- 宿主使用 [SQLite 公有领域版本](https://www.sqlite.org/copyright.html)。不包含 SQLCipher 或 petgraph 美术素材。Node.js 由用户单独安装。

更新依赖、平台或构建特性时须重新审查实际分发内容。源码包、独立插件和集成包分别验收。

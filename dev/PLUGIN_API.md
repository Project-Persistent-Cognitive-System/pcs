# PCS 插件宿主契约

0.1.1-alpha 继续接收 v2 双通道进程包，新的声明式数据端口与实例授权均为可选项。开发者合同随固定版本的 SDK 一起交付。

* [进程协议、生命周期与安装授权](plugin-kit/PLUGIN_API.md)
* [声明式实例设置](plugin-kit/PLUGIN_API.md#声明式实例设置)
* [可选的离散端口与替换授权](plugin-kit/PLUGIN_API.md#可选的离散端口与替换授权)
* [可运行的跨实例组合示例](plugin-kit/README.md#从已授权端口组合一项新能力)
* [控制面证据、动作与历史查询](CONTROL_API.md)

内核只处理场域、行动、结果和经验。宿主从管理员允许的实例、作用域与契约组成可签发的候选，不把插件声明的文字、模型的选择或既有记忆当作执行许可。发布包与源码中的开发套件目录均为 plugin-kit。清单和安装器不执行载荷，运行第三方代码前须另行评估系统权限。

## 可选通信端口

清单与安装授权需同时列出 features。旧 v2 插件默认为空。激活返回允许的子集。数据面 Port 为 channel、id、json、data。JSON 限 64 KiB 对象，非零 id 在本代内匹配请求与答复，零为单向事件。每实例最多 8 项待答，15 秒截止，超时不重放外部效果。超额、跨代或越权帧拒绝。二进制仅开放给 media.v1。

* interaction.v1 接收 login、logout、poll、refresh、cancel 和 session。只需账号交互时可单独授权该端口，或另外显式授权 native.v1。无需授予感知、动作、端点或媒体。无感知授权时 Node 不调用 sense，插件从 Start 之后的首个交互请求开始处理。profile 包含 state、稳定 account 与 peers，离线清空目录。每项 id 唯一、label 为展示名、kind 为 direct 或 group，最多 256 项。二维码可只发送一次，刷新后不得复用。期限与权限见 CONTROL_API.md。
* endpoint.v1 接收宿主推送的 access 全量权限。获准后才能发送 message(peer,sender,event,text)、incoming(peer,call)、ended(peer,call,session)。外部场域由宿主在插件、实例、账号、会话类型与端点元组上计算，私聊与语音共用对端锚点。群发言者只在群内可识别。消息不能自定密级或身份。send(peer,event,text) 只有 delivered 可签收，unknown 不重试。dial、answer、decline 带 peer、session 与可选 call。接通答 connected，拒接答 declined，hangup 按 session 幂等回收。
* media.v1 的实时接收方需启用 realtime，授权一项占用 speech 资源的持续动作。宿主仅在选定语音实例和获准端点间签发 media_session。先启动语音、等待 ready，再提交拨出或接听，connected 前不转发 PCM。双向独立序号从 1 递增，pcm 携 session、seq 与 640 字节单声道 16 kHz PCM16LE。端点在实际消费后回 consumed，flush 清未消费帧，closed 结束。宿主最多 12 帧在途，语音生产者另限 3 帧。音频不走感知、遥测或模型规划。转写须绑定当前任务与场域。语音回执仅证明端点声称消费，合成回放不等于真实远端收听。
* native.v1 限经操作员明确授权的 Node 包，需 --native-root 绝对普通目录。挂载已批准原生目录和按包实例划分的私有可写目录，并允许加载本地扩展和启动子进程。原生代码具有操作系统用户权限。仅为逐一审计过的包及组件启用，不得将目录、凭据或二进制纳入发布包。

主体可在对应场域选择 speak、comm.answer、comm.decline、comm.dial、comm.hangup。通话持有 duplex 轨道，消息可走独立 speech 轨道。宿主将通话租约和投影交给指定语音进程。进程退出、资源撤销或任务终止回收双方会话。现阶段一个端点实例和一个语音实例各仅容纳一通电话，持续动作终止即清退会话，不支持跨动作保留通话。默认人格仅在委托人私域进行空闲复核。授予 dial 使动作可进入该端点的候选，未触发审议时不会自动产生拨号任务。语音时长来自 PluginUsage 自报，LLM 和 Jev 仍用各自的物理请求记录。

## 来源、身份与重投

* `endpoint.v1` 的 `message.event`、`incoming.call` 各自在对应会话内唯一，跨重连、升级和重启重投时沿用原值。不同事件即使内容相同也要使用不同编号。插件应将平台的编号复用周期纳入源编号。编号须非空、无控制字符，最多 128 个 UTF-8 字节。
* 可选的 `message.quote` 或 `message.forward` 任一存在且非 `null`、非 `false` 时记作 `Relay`。保留传递方，引用内的姓名、账号或原作者声明不参与锚点生成。未标注时按 `Direct` 处理，宿主无法识别未声明的复制转述。来电只作 `Signal`，不生成发言人。
* 受权的通话 `Observe` 以连接对端为 `Transcript` 的锚点。插件发出 `uncertainty=true` 时记作无发言人的 `Report`。当前 SDK 只有请求号，限活跃任务内识别近期重复请求。尚无稳定的上游话段号和修订号，不能跨会话或按正文合并转写。插件应先合并临时片段再提交。
* 宿主按场域、事件种类、源编号构造 UUIDv8。每个端点实例在当前数据集的插件旁库保留 16 个分片，各最近 256 个消息或来电指纹。旁库只存指纹，不存正文和原始账号。重复编号即使换发言人或正文也不重发。超过保留窗口、切换数据集或清空旁库后不能保证去重。
* 接收队列按端点串行，最多 32 项。落盘预占后重新核验原场域票据，发送至感知路由失败时回滚，存储异常停止对应实例。预占与心智入库不在同一事务，期间进程崩溃可能漏收。该机制不提供端到端恰好一次交付。媒体帧不经过持久队列。

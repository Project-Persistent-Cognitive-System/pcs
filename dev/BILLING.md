# PCS 物理尝试与计费

适用于控制面 [历史及计费接口](CONTROL_API.md)。官方资料核对日期为 2026-12-15。价目表是注明版本的普通按量估算，账单核对以平台记录为准。

## 数据和来源

每次进入候选路由产生独立 `attempt_id`，重试及换模型保留各自记录。按 `run_id` 与 `logical_id` 可查看同一逻辑请求，缺标识时不可按时间接近合并。未真正发送的候选记录 `sent:false`。未选择的模型和复用已成功向量不会生成额外推理回执。管理面的模型发现和探活不经过推理路由，不计入这里。

`started_at_ms` 是路由开始时的 Unix 毫秒，`latency_ms` 按单调时钟计算并包含等待许可、流式消费或取消。实际调用发送时另记 `usage_details.sent_ms`。流式回执取累计快照，Anthropic 的输入与输出分段合并。协议层只采集白名单计数、状态和配置的模型标识，正文、鉴权头和完整地址不会写入用量记录。

| 来源 | 适用条件 |
| --- | --- |
| `provider` | 在符合预设、协议、默认 HTTPS 地址、最终响应地址和无附加头的连接上收到支持的平台金额。直接扣款优先于覆盖价 |
| `custom` | 管理员配置的本地供应商 ID 和模型 ID 精确命中。自定义代理仅可用自定义价 |
| `official` | 满足上述官方端点要求、未配置自定义价、命中受支持的远端模型和计费条件，采用快照标准价 |
| `plugin` | 插件自报量命中管理员指定价格。回执无法证明供应商扣款，不授予插件写入官方金额的权限 |
| `unknown` | 没有匹配价格、分项矛盾、流提前结束或其他证据不足 |
| `offline` | Mock 和离线插件回放。金额留空，不计入外部费用 |

`coverage` 可取 `full`、`partial`、`unknown` 或 `offline`。只有完整覆盖才填写总金额，部分覆盖仍可查看明细和缺项。计费历史的 `summary` 针对过滤后全集统计，`priced`、`unknown`（含部分覆盖）、`offline` 三项之和为 `attempts`。`totals` 汇总有金额的行，按币种分别求和，另有 `provider_totals`、`estimated_totals`、`plugin_totals`。展示时请区分三者并检查历史缺口。金额用浮点计算，展示时再舍入。默认保留 24 小时，停用历史会清空已记录的逐项费用。运行期旧版代谢和用量计数不受费率影响。

## 自定义费率

先 GET `/api/v1/billing/rates` 取得当前版本和清单，PUT 同一路径时提交完整 `rates` 及 `revision`，省略只读 `support`。冲突时保留草稿并重新核对。下面的演示价只说明格式。

```json
{
  "revision": 0,
  "rates": [
    {
      "provider_id": "example",
      "model_id": "example-chat",
      "currency": "CNY",
      "version": "example-1",
      "prices": {"input": 2, "cached_input": 0.2, "output": 4, "reasoning": 4},
      "tiers": [
        {"above_input_tokens": 32000, "prices": {"input": 3, "cached_input": 0.3, "output": 6, "reasoning": 6}}
      ]
    },
    {
      "provider_id": "example-voice",
      "model_id": "example-session",
      "currency": "USD",
      "version": "example-2",
      "prices": {"audio_seconds": 0.002}
    }
  ]
}
```

- 最多 256 个唯一的供应商与模型组合。币种为三个大写 ASCII 字母，价格在 0 至 10⁹ 之间，允许明确的零价。最多 16 级，按非负整数阈值严格升序。以整次输入总数严格大于的最高阈值选取整张单价表，不作累进，也不合并基础价格。每行记录入库时的费率修订与版本，历史数据不会被新费率重算。
- `input`、`output` 是包含子类的总量。计价先扣除对应子类，再按每百万 token 乘单价。输入子类有 `cached_input`、`cache_write`、`cache_write_1h`、`audio_input`、`image_input` 和 `video_input`。一小时写缓存包含在总写缓存内。输出子类有 `reasoning` 和 `audio_output`。Gemini 把候选及思考合成输出，OpenAI 兼容协议的思考已含在完成量内。
- 发现未提供单价的非零分项、缓存与媒体交集不明、分项与总量冲突时，保留未知或部分覆盖。只有总量的回执不能反推输入输出。Jev 仅有旧版总量时也不能推算扣款。时长价 `audio_seconds` 单位为每秒，不能把未标单位的插件计数当成时长。只按时长计价时仅填写这个键，若另含 token 单价，两种量都必须可核验。
- 分项明细 `breakdown` 的估算项含 `key`、`quantity`、`price` 和 `amount`。以 101 输入、10 缓存命中、12 输出含 3 思考为例，演示价对应 (91 × 2 + 10 × 0.2 + 9 × 4 + 3 × 4) / 1,000,000 = 0.000232 CNY。

## 20 个预设的覆盖范围

下表中 token 单价为每百万 token 的 USD 标准单价快照。未覆盖的地区、远端型号、阶梯、加急或批处理、合同折扣、免费额度、缓存存储、税费和工具费用，请自行核对。未知时不套用其他产品的单价。

| 预设 | 证据和范围 |
| --- | --- |
| `openai`、`openai_responses` | 按输入、命中、输出顺序，[GPT-4o](https://developers.openai.com/api/docs/models/gpt-4o) 2.5/1.25/10，[4o mini](https://developers.openai.com/api/docs/models/gpt-4o-mini) 0.15/0.075/0.6，[4.1 mini](https://developers.openai.com/api/docs/models/gpt-4.1-mini) 0.4/0.1/1.6。[text-embedding-3](https://developers.openai.com/api/docs/models/text-embedding-3-small) small 输入 0.02、large 输入 0.13 |
| `anthropic` | [Haiku 4.5](https://platform.claude.com/docs/en/models/haiku-4-5/overview) 输入 1、输出 5，读 0.1、5 分钟写 1.25、一小时写 2。PCS 默认请求短期缓存 |
| `gemini` | [2.5 Flash-Lite](https://aistudio.google.com/docs/pricing#gemini-2.5-flash-lite) 标准付费档文本、图片、视频输入 0.1，音频 0.3，文本命中 0.01，输出含思考 0.4 |
| `deepseek` | [官方价格](https://api-docs.deepseek.com/quick_start/pricing/) 高峰输入未命中、命中、输出分别为 deepseek-flash 0.30/0.006/1.20，deepseek-v4-pro 1.32/0.044/3.96。其他时段半价。按发送时 UTC 周一至周五 01–04、06–10（含起不含止）估算，排除中国节假日，依据 [2026 安排](https://www.beijing.gov.cn/cs/gncs/zcwj/202603/t20260327_4568275.html) 和 [2027 安排](https://www.forestry.gov.cn/lyj/1/szxx/20261105/695102.html)。日历覆盖 2026-12-15 至 2027-12-31，超出留空。跨时段以平台结算为准 |
| `typesafe_jev` | [Jev API](https://typesafe.ai/pricing) 输入 0.042，输出免费 |
| `xai` | [Grok 扣款字段](https://docs.grok.com/developers/cost-tracking) 取 `usage.cost_in_usd_ticks` 除以 10¹⁰，保留原始 ticks |
| `openrouter` | [用量回执](https://openrouter.ai/docs/cookbook/administration/usage-accounting) 取 `usage.cost`，排除上游参考价，按 [USD 计价的账户余额](https://openrouter.ai/support) 汇总 |
| `azure_openai` | [Azure](https://azure.microsoft.com/en-us/pricing/details/azure-openai/) 部署和计价模式需自行配置 |
| `moonshot` | [Kimi 缓存](https://platform.kimi.com/blog/posts/context-caching) 有独立存储费用，按站点和合同配置 |
| `zhipu` | [智谱价格页](https://bigmodel.cn/pricing) 未取得可冻结的型号单价，保留手工配置 |
| `dashscope` | [阿里云百炼](https://help.aliyun.com/zh/model-studio/model-pricing) 可按区域和模型录入阶梯与缓存价格 |
| `volcengine` | [火山方舟](https://docs.volcengine.com/docs/ark/model-service-pricing?lang=zh) 接入点和型号需自行匹配 |
| `minimax` | [MiniMax 服务条款](https://platform.minimax.io/protocol/paid-agreement) 订阅和按量模式需单独确认 |
| `mistral` | [Mistral](https://docs.mistral.ai/inference/pricing?currency=usd) 需选定币种与服务档位 |
| `siliconflow` | [硅基流动](https://www.siliconflow.cn/pricing) 需核对分时和站点，暂仅支持自定义价 |
| `ollama`、`vllm`、`sglang` | [Ollama](https://docs.ollama.com/api/openai-compatibility)、[vLLM](https://docs.vllm.ai/en/latest/serving/online_serving/openai_compatible_server/) 和 [SGLang](https://docs.sglang.io/cookbook/autoregressive/Llama/Llama3.3-70B) 支持兼容传输，端点运营成本由部署方提供 |
| `mock` | PCS 本地离线模拟，不访问平台 |

## 离线复测

在 `dev` 中使用 Rust 1.96.0 运行 `cargo test --locked --offline -p pcs-infra`。计费测试使用合成用量和内存端点身份，路由测试使用回环 HTTP 和 SSE。覆盖扣款优先级、别名端点拒认、官方与自定义阶梯、流式分项、重试关联、分币种汇总和未知量。未向付费服务发送验证请求。

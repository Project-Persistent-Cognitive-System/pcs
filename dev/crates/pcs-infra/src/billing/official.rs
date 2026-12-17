//! Published standard list-price snapshots. See dev/BILLING.md for model
//! coverage, exclusions, the source for each constant and review date.
use serde_json::{json, Value};

pub fn support() -> Value {
    let presets = [
        (
            "openai",
            "partial",
            "https://developers.openai.com/api/docs/models/gpt-4o",
            "仅指定 GPT-4o、4.1 mini 与 embedding-3 标准单价",
        ),
        (
            "openai_responses",
            "partial",
            "https://developers.openai.com/api/docs/models/gpt-4.1-mini",
            "指定模型的普通推理，未含内置工具或特别服务档位",
        ),
        (
            "azure_openai",
            "custom",
            "https://azure.microsoft.com/en-us/pricing/details/azure-openai/",
            "部署、地区与预置吞吐量须按合同设置",
        ),
        (
            "anthropic",
            "partial",
            "https://platform.claude.com/docs/en/models/haiku-4-5/overview",
            "Haiku 4.5 标准价，区分缓存读写和期限",
        ),
        (
            "gemini",
            "partial",
            "https://aistudio.google.com/docs/pricing",
            "仅 2.5 Flash-Lite 标准付费档，不含缓存存储费与免费额度",
        ),
        (
            "deepseek",
            "partial",
            "https://api-docs.deepseek.com/quick_start/pricing/",
            "仅 deepseek-flash 与 deepseek-v4-pro，按发送时刻和节假日估算",
        ),
        (
            "moonshot",
            "custom",
            "https://platform.kimi.com/blog/posts/context-caching",
            "按站点和模型配置，须另核缓存存储费用",
        ),
        (
            "zhipu",
            "custom",
            "https://bigmodel.cn/pricing",
            "中外站点与套餐须单独核对",
        ),
        (
            "dashscope",
            "custom",
            "https://help.aliyun.com/zh/model-studio/model-pricing",
            "可设置地区模型阶梯价，缺少分项无法推算",
        ),
        (
            "volcengine",
            "custom",
            "https://docs.volcengine.com/docs/ark/model-service-pricing?lang=zh",
            "需确认接入点映射及缓存费率",
        ),
        (
            "minimax",
            "custom",
            "https://platform.minimax.io/protocol/paid-agreement",
            "订阅与按量计费分开，需确认站点与计划",
        ),
        (
            "mistral",
            "custom",
            "https://docs.mistral.ai/inference/pricing?currency=usd",
            "请按区域、币种和服务等级配置",
        ),
        (
            "xai",
            "provider",
            "https://docs.grok.com/developers/cost-tracking",
            "仅官方端点 usage.cost_in_usd_ticks 回执优先",
        ),
        (
            "openrouter",
            "provider",
            "https://openrouter.ai/docs/cookbook/administration/usage-accounting",
            "仅官方端点 usage.cost，排除上游参考价",
        ),
        (
            "siliconflow",
            "custom",
            "https://www.siliconflow.cn/pricing",
            "站点、版本及分时价格须自行核对",
        ),
        (
            "ollama",
            "custom",
            "https://docs.ollama.com/api/openai-compatibility",
            "部署方计价，不能推断免费",
        ),
        (
            "vllm",
            "custom",
            "https://docs.vllm.ai/en/latest/serving/online_serving/openai_compatible_server/",
            "兼容接口，自行配置服务端费率",
        ),
        (
            "sglang",
            "custom",
            "https://docs.sglang.io/cookbook/autoregressive/Llama/Llama3.3-70B",
            "兼容接口，自行配置服务端费率",
        ),
        (
            "typesafe_jev",
            "official",
            "https://typesafe.ai/pricing",
            "只按输入计价，需有独立输入回执",
        ),
        ("mock", "offline", "", "离线模拟，无外部扣款回执"),
    ];
    Value::Array(presets.into_iter().map(|(preset,status,url,notes)|json!({
        "preset":preset,"status":status,"url":(!url.is_empty()).then_some(url),"notes":notes
    })).collect())
}

// UTC epoch-day ranges for China's published holiday periods. Peak hours
// are 01:00–04:00 and 06:00–10:00 UTC. Both fall within the same local day.
// Do not extrapolate a weekday tariff outside the reviewed calendar.
fn peak(ms: u64) -> Option<bool> {
    let day = ms / 86_400_000;
    if !(20_802..=21_183).contains(&day) {
        return None;
    }
    let holiday = matches!(day,
        20_819..=20_821 | 20_854..=20_862 | 20_911..=20_913 |
        20_939..=20_943 | 20_978 | 21_076 | 21_092..=21_098);
    Some(!holiday && (day + 3) % 7 < 5 && matches!(ms/3_600_000%24,1..=3 | 6..=9))
}

pub(super) fn lookup(d: &Value) -> Option<Value> {
    let model = d["remote_model"].as_str()?;
    let mut version = "2026-12-15/standard";
    let prices = match (d["preset"].as_str()?, model) {
        ("openai" | "openai_responses", "gpt-4o") => {
            json!({"input":2.5,"cached_input":1.25,"output":10.0})
        }
        ("openai" | "openai_responses", "gpt-4o-mini" | "gpt-4o-mini-2024-07-18") => {
            json!({"input":0.15,"cached_input":0.075,"output":0.6})
        }
        ("openai" | "openai_responses", "gpt-4.1-mini" | "gpt-4.1-mini-2025-04-14") => {
            json!({"input":0.4,"cached_input":0.1,"output":1.6})
        }
        ("openai" | "openai_responses", "text-embedding-3-small") => json!({"input":0.02}),
        ("openai" | "openai_responses", "text-embedding-3-large") => json!({"input":0.13}),
        ("gemini", "gemini-2.5-flash-lite") => json!({"input":0.1,"cached_input":0.01,
            "audio_input":0.3,"image_input":0.1,"video_input":0.1,"output":0.4,"reasoning":0.4}),
        ("anthropic", "claude-haiku-4-5" | "claude-haiku-4-5-20251001") => json!({
            "input":1.0,"cached_input":0.1,"cache_write":1.25,"cache_write_1h":2.0,"output":5.0
        }),
        ("typesafe_jev", _) => json!({"input":0.042,"image_input":0.042,"output":0.0}),
        ("deepseek", "deepseek-flash" | "deepseek-v4-pro") => {
            let peak = peak(d["sent_ms"].as_u64()?)?;
            version = if peak {
                "2026-12-15/peak"
            } else {
                "2026-12-15/off-peak"
            };
            let (input, cached, output) = match (model, peak) {
                ("deepseek-flash", true) => (0.30, 0.006, 1.20),
                ("deepseek-flash", false) => (0.15, 0.003, 0.60),
                (_, true) => (1.32, 0.044, 3.96),
                (_, false) => (0.66, 0.022, 1.98),
            };
            json!({"input":input,"cached_input":cached,"output":output,"reasoning":output})
        }
        _ => return None,
    };
    Some(json!({"currency":"USD","version":version,"prices":prices}))
}

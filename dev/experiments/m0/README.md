# M0 单变量回放

[场景](scenarios.json)冻结虚拟挂钟起点、六小时静默、多场域八次输入、合成负载和跨域到期提醒。每组在临时工作区执行离线宿主。50 ms 步进，3 秒结算尾。启动基线、分别冻结四个根驱力与三个调制器、恢复原始源码再跑一次，共九个条件。

```powershell
python -B dev/experiments/m0/test_metrics.py
python -B dev/experiments/m0/run.py --out ../m0-before
python -B dev/experiments/m0/run.py --out ../m0-after --against ../m0-before/results.json
python -B dev/experiments/m0/compare.py ../m0-before ../m0-after
```

- [运行器](run.py)只在临时副本插桩。核验冻结值、原始输入、解压轨迹摘要和 A/A。跨版本对比要求同场景及两个完整目录。临时输出不进入仓库。
- [测量](measure.py)按场域、序号、波次、任务及段序号逐级关联。分别统计缺判别、静默、规划失败、无动作广播、交付中断和完整交付。到期提醒按原标签各一次，未来条目零次。交付不能代替履约证据。
- [请求](attempts.py)按实际协议分模型类别。失败重试和未归属尝试保留。缺回执为空，合成负载不算实际消费。A/A 排除本次运行标识和 I/O 抖动，必须保留稳定调用数与行为。
- 旧固定空闲基线六小时产生 357 次发言。冻结精力或阈值都使同两次可选输入获得放行，效应不能相加。条件互信息按 0.05 分箱，无箱内变化的条件没有估计值。
- 单独运行 `replay_matrix` 只执行一次生产接线回放。`test_metrics.py` 用小型合成轨迹检验校验和、场景不匹配、提醒和复测门禁，不能替代九条件实验。

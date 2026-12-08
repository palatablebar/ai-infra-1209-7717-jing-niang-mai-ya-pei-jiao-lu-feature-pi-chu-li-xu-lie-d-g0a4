> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 精酿麦芽培焦炉推荐特征版本兼容与风门断流兜底引擎 (`malt_kiln_feats`)

面向精酿麦芽制麦工段与培焦炉工艺工程师的纯标准库线上特征服务，提供防未来化验穿越流式切分、跨代含水率特征契约桥接、风门断流三级兜底与版本指纹传播。

## 子包构成

- `src/malt_kiln_feats/kiln_ledger_store.py`：SQLite WAL 契约版本表、失效同步记录与原子快照导出
- `src/malt_kiln_feats/malt_stream_guard/`：严格按采样时间戳与化验完成时间拦截未来标签穿越
- `src/malt_kiln_feats/moisture_schema_bridge/`：v1/v2 含水率与风温单位桥接、分箱离散化及派生依赖环检测
- `src/malt_kiln_feats/kilnbed_welford_stat/`：大基数偏移压差与零方差传感轨迹单趟 Welford 统计
- `src/malt_kiln_feats/damper_outage_mux/`：双探头融合、衰减滑动均值与麦芽品种历史基线三级兜底及置信度校准
- `src/malt_kiln_feats/roast_batch_packer/`：变长烘烤周期掩码对齐与批不变特征归约
- `src/malt_kiln_feats/malt_contract_vault/`：契约升版乐观锁检验与下游模块 `config_hash` 失效广播
- `src/malt_kiln_feats/kiln_feat_audit/`：特征帧生成审计台账与不可写路径退化恢复
- `src/malt_kiln_feats/malt_drift_probe/`：特征分布 PSI 漂移、ECE 校准误差与空正样本安全评估

## 运行方式

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m malt_kiln_feats.cli demo
PYTHONPATH=src python3 -m malt_kiln_feats.cli degraded
PYTHONPATH=src python3 -m malt_kiln_feats.server --host 127.0.0.1 --port 8000
```

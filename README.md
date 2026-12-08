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
- `src/malt_kiln_feats/cutover_pin/`：焦香麦芽换版同炉钉版——版本无关公共特征规范化、炉批级不可变契约钉扎（升级/回滚并发安全）、特征帧与风门兜底共用同一契约快照、已出炉帧只追加不改写、千条报文 P95/内存压测与并发 fuzz

## 运行方式

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m malt_kiln_feats.cli demo
PYTHONPATH=src python3 -m malt_kiln_feats.cli degraded
PYTHONPATH=src python3 -m malt_kiln_feats.cli cutover-demo
PYTHONPATH=src python3 -m malt_kiln_feats.cli bench --messages 1000 --rounds 21 --check
PYTHONPATH=src python3 -m malt_kiln_feats.cli fuzz --operations 1200 --threads 6
PYTHONPATH=src python3 -m malt_kiln_feats.cli fault-replay --input sample_data/cutover_same_furnace.json
PYTHONPATH=src python3 -m malt_kiln_feats.server --host 127.0.0.1 --port 8000
```

换版钉版相关 HTTP 路由：`POST /api/cutover/frame`、`POST /api/cutover/batch`、`POST /api/cutover/reconcile`、`GET /api/cutover/pins`、`POST /api/contract/rollback`。

### 换版一致性不变式（cutover_pin）

1. **公共特征跨版一致**：所有含水报文经 SPEC 固定物理换算（湿基%→干基比、℃→K、rpm×2.85→cfm）得到 `common_features` 与 `canonical_signature`，与当前生效契约的分箱边/参数无关；等值物理报文在换版前后、v1/v2 报文间签名一致。
2. **炉批钉版**：每个 `cohort_id`（同炉批）首条报文到达时把当时 live 契约快照钉为不可变 `CohortVersionPin`（SQLite `cutover_cohort_pins` 持久化，重启可恢复）；之后全局升级或回滚只切换 live 指针，老炉批全程沿用首发版本的分档与对账口径，新炉批开批即采用新版分档。
3. **一帧一版**：单帧内含水率分箱与风门三级兜底接收同一个 `KilnContractSpec` 快照，帧载荷同时记录 `config_hash`/`feature_config_hash`/`damper_config_hash`，三者必须相等。
4. **已出炉帧不可改写**：帧走 `emitted_frame_audit` 严格 INSERT（批量单事务），升级/回滚/重开库均不 UPDATE 历史帧；每帧自带 `epoch_id`、`config_hash`、分箱边与版本来源，可追溯实际采用版本。
5. **预算**：单核 1000 条混合报文批处理 P95 ≈ 30 ms（上限 1 s），批处理 Python 峰值分配 ≈ 5 MiB（额外峰值上限 64 MiB），由 `cli bench --check` 与 `tests/test_cutover_pin.py` 守门。

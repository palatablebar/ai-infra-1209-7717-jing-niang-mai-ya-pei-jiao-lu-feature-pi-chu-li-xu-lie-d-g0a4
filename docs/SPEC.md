# 精酿麦芽培焦炉特征引擎 技术规格契约 (`SPEC`)

## 1. 版本契约映射与数学公式
1. **v1 -> v2 含水率与风温转换**：
   - v1 湿基含水率 $w_{\text{wet}} \in (0, 1)$（或百分数 $0..100$）转 v2 干基比 $r_{\text{dry}} = \frac{w_{\text{wet}}}{1 - w_{\text{wet}}}$。
   - v1 摄氏风温 $T_C$ 转 v2 开尔文 $T_K = T_C + 273.15$。
   - v1 风机转速 $N_{\text{rpm}}$ 按窑型系数 $\gamma = 2.85$ 换算风量 $Q_{\text{cfm}} = \gamma \cdot N_{\text{rpm}}$。
2. **Welford 单趟统计与容限**：
   $$\mu_k = \mu_{k-1} + \frac{x_k - \mu_{k-1}}{k}, \quad M_{2,k} = M_{2,k-1} + (x_k - \mu_{k-1})(x_k - \mu_k), \quad s = \sqrt{\max(0, M_{2,n}/n) + \varepsilon}$$
   相对 FP64 参考偏差 `< 1e-6`，全常数序列标准差返回 $\sqrt{\varepsilon}$，标准化值为 `0.0`。
3. **三级风门断流兜底优先级**：
   - `TIER_1_DUAL_PROBE`：双路热电偶与风门开度在线且差值在阈值内，按反方差加权融合。
   - `TIER_2_EMA_CARRY`：单路或双路断连但距最近有效读数 $\Delta t \le \text{max\_probe\_staleness\_sec}$，按半衰期 $\lambda = \ln(2)/\tau_{1/2}$ 衰减外推。
   - `TIER_3_VARIETY_PRIOR`：超时断流则回落 `variety_priors[malt_variety]` 历史基线。
4. **置信度温度校准与 OOD 残差**：
   $$\hat{p}_{\text{health}} = \sigma\left(\frac{z_{\text{health}}}{T}\right), \quad r_{\text{OOD}} = \sqrt{\sum_j \left(\frac{x_j - \mu_{\text{prior},j}}{\sigma_{\text{prior},j}}\right)^2}$$
   当 $r_{\text{OOD}} > \tau_{\text{OOD}}$ 时标记 `OOD_SENSOR_EXCURSION` 并拒绝作为高置信在线特征放行。

## 2. 原因码与状态字典
- `TEMPORAL_FUTURE_BLOCKED`：拦截 `assay_epoch > as_of_epoch` 的未来化验记录
- `FEATURE_GRAPH_CYCLE`：检测到派生特征依赖环
- `STALE_CONTRACT_VERSION`：契约升版乐观锁冲突
- `CONTRACT_HASH_MISMATCH`：下游特征缓存指纹失效
- `OOD_SENSOR_EXCURSION`：传感器遥测超出物理安全包络拒识
- `EMPTY_POSITIVE_BUCKET`：漂移或校准评测桶中无正例样本
- `LEDGER_MEMORY_FALLBACK`：SQLite 落盘路径不可写时降级内存台账
- `COHORT_PIN_IMMUTABLE`：同炉批已钉版本后拒绝改绑到另一契约 epoch
- `CUTOVER_VERSION_MISMATCH`：单帧内特征分箱与风门兜底解析到不同契约快照（防御性不变式违例）
- `CONTRACT_EPOCH_NOT_FOUND`：回滚/钉版引用了台账中不存在的契约 epoch
- `FRAME_ALREADY_EMITTED`：追加写入时 frame_uid 已存在（已出炉帧禁止覆盖）

## 3. 版本换版同炉钉版契约 (cutover_pin)
1. **版本无关公共特征**：规范化只使用第 1 节固定换算，输出 `CanonicalCommonFeatures{moisture_wet_pct, moisture_dry_ratio, plenum_kelvin, airflow_cfm, canonical_signature}`；`canonical_signature = sha256([round(r_dry,9), round(T_K,6), round(Q_cfm,4)])[:16]`。同一物理值在任意契约版本下签名一致。
2. **炉批钉扎**：`cohort_key` 取 `cohort_id/furnace_batch_id/kiln_batch_id/roast_batch_id/campaign_id/batch_id` 首个非空字段。首条报文经 `CutoverPinRegistry.resolve` 以当时 live 契约创建不可变 `CohortVersionPin` 并落 `cutover_cohort_pins` 表（`INSERT ... ON CONFLICT DO NOTHING`，首写胜）；显式 `open_cohort(epoch_id=...)` 可钉到历史版本用于对账重放；已存在 pin 改绑异 epoch 抛 `COHORT_PIN_IMMUTABLE`。
3. **升级/回滚**：`advance_contract_epoch` 单调新增 epoch；`rollback_to_epoch(t)` 在事务内把目标历史行重新置 `is_live=1`，不删除/不改写任何 epoch 行与帧，并写 `cutover_version_events`（UPGRADE/ROLLBACK）。回滚后新炉批钉到回滚后的 live 版本，既有 pin 与帧不受影响。
4. **一帧一快照**：`CutoverFrameEngine.build_frame` 只解析一次 pin，分箱（`bisect_right(edges, canonical)`）与 `DamperOutageMux.multiplex(contract=pin.contract)` 共用同一冻结快照；帧载荷记录 `epoch_id/config_hash/feature_config_hash/damper_config_hash/moisture_bin_edges`，且三个 hash 必须相等，否则抛 `CUTOVER_VERSION_MISMATCH`。
5. **只追加帧**：帧以唯一 `KCF-<sha256前12位>` uid 经严格 INSERT（批量单事务 `executemany`）写入 `emitted_frame_audit`；重复 uid 抛 `FRAME_ALREADY_EMITTED`；升级、回滚、进程重开均不 UPDATE 历史帧。
6. **性能与内存预算**：千条混合报文走 `CutoverBatchProcessor` 热路径（内存 pin 字典 + 单事务批量落库 + 复用 mux/packer）；验收门为批延迟 P95 ≤ 1000 ms、单批 Python 追踪峰值 ≤ 64 MiB，基准命令 `python -m malt_kiln_feats.cli bench --messages 1000 --rounds 21 --check`。

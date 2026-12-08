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

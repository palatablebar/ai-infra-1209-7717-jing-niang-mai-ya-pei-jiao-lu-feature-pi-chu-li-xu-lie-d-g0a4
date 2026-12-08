# 精酿麦芽培焦炉推荐特征版本兼容与风门断流兜底引擎 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（线上特征版本兼容与兜底）
- 工程定位：面向麦芽培焦工艺推荐，统一管理多代含水率与风温特征契约、时间点隔离防穿越、风门断流三级兜底及版本指纹失效传播，全链路状态持久化至 SQLite WAL。
- 目标场景：烘炉控制室调度推荐系统在传感器断连、新旧契约切换及回溯抽样时产出可核验特征帧。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `malt_stream_guard` | 点时间界隔离与历史窗口拟合防未来化验泄露 | `POST /api/stream/guard` | `src/malt_kiln_feats/malt_stream_guard/service.py` | `tests/test_malt_stream_guard.py` |
| `moisture_schema_bridge` | v1/v2 含水率换算、分箱映射与特征依赖环检测 | `POST /api/schema/bridge` | `src/malt_kiln_feats/moisture_schema_bridge/service.py` | `tests/test_moisture_schema_bridge.py` |
| `kilnbed_welford_stat` | 炉床压差与排气露点单趟 Welford 统计归约 | `POST /api/kilnbed/stat` | `src/malt_kiln_feats/kilnbed_welford_stat/service.py` | `tests/test_kilnbed_welford_stat.py` |
| `damper_outage_mux` | 三级风门断流兜底、OOD 异常拦截与温度缩放校准 | `POST /api/damper/mux` | `src/malt_kiln_feats/damper_outage_mux/service.py` | `tests/test_damper_outage_mux.py` |
| `roast_batch_packer` | 变长烘烤序列掩码打包与批不变归约 | `POST /api/roast/pack` | `src/malt_kiln_feats/roast_batch_packer/service.py` | `tests/test_roast_batch_packer.py` |
| `malt_contract_vault` | 契约升版乐观锁校验与 `config_hash` 广播失效 | `CLI upgrade-contract` / `POST /api/contract/upgrade` | `src/malt_kiln_feats/malt_contract_vault/service.py` | `tests/test_malt_contract_vault.py` |
| `kiln_feat_audit` | 特征帧审计台账落盘、不可写路径降级与原子导出 | `CLI audit-trail` / `GET /api/audit/frames` | `src/malt_kiln_feats/kiln_feat_audit/service.py` | `tests/test_kiln_feat_audit.py` |
| `malt_drift_probe` | PSI 漂移检测、ECE 评估与空正样本桶防护 | `POST /api/drift/probe` | `src/malt_kiln_feats/malt_drift_probe/service.py` | `tests/test_malt_drift_probe.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 未来脆度/色度化验标签混入当前训练帧 | 模型训练虚高、线上倒挂 | 仅允许 `assay_epoch <= as_of_epoch` 样本进入特征拟合与标签连接，修改未来样本不改变历史特征 | `src/malt_kiln_feats/malt_stream_guard/service.py` | `tests/test_malt_stream_guard.py::TestMaltStreamGuard::test_future_assay_mutation_does_not_alter_past_features` |
| 派生特征表达式存在循环依赖 | 递归求值栈溢出或死循环 | 执行三色 DFS 拓扑检验并在成环时返回完整环路径 | `src/malt_kiln_feats/moisture_schema_bridge/service.py` | `tests/test_moisture_schema_bridge.py::TestMoistureSchemaBridge::test_cyclic_feature_graph_rejected_with_path` |
| 炉床压差高基数叠加微小波动与平线读数 | `E[x^2]-E[x]^2` 负方差异常或除零 | 单趟 Welford 累加并将 `eps` 置于 `sqrt(var + eps)` 内 | `src/malt_kiln_feats/kilnbed_welford_stat/service.py` | `tests/test_kilnbed_welford_stat.py::TestKilnbedWelfordStat::test_high_baseline_pressure_catastrophic_cancellation` |
| 契约升版并发冲突与旧版缓存复用 | 陈旧提交覆盖新版，或桥接/兜底沿用旧分箱 | 事务乐观锁拒绝过期版本号；`config_hash` 轮换广播失效下游模块 | `src/malt_kiln_feats/malt_contract_vault/service.py` | `tests/test_malt_contract_vault.py::TestMaltContractVault::test_stale_contract_commit_rejected_and_hash_propagates` |
| 变长烘烤批处理与单条推理偏差 | 补零帧混入均值方差导致特征偏移 | 按样本 `valid_mask` 独立归约，保证单条与拼批误差 `<1e-6` | `src/malt_kiln_feats/roast_batch_packer/service.py` | `tests/test_roast_batch_packer.py::TestRoastBatchPacker::test_batch_invariance_single_vs_mixed_padded_batch` |

## 4. 核心一致性与工程不变式
- **时间因果不变式**：在任意 `as_of_epoch` 之前生成的特征向量，对 `as_of_epoch` 之后新增或篡改的化验记录完全不变。
- **契约指纹一致性**：`malt_contract_vault` 升版更新 `config_hash` 后，`moisture_schema_bridge`、`damper_outage_mux` 与 `kiln_feat_audit` 必须感知失效并按新契约重新计算。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库运行，离线自足，无外部数据库与网络调用。
- 已知非目标范围：不包含 PLC Modbus TCP 硬件总线驱动与实时 PID 阀门伺服控制。

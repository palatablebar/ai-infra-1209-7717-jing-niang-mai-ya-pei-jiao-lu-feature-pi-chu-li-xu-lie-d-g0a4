# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`run`、`bench`、`fuzz`/`fault-replay`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

## 焦香麦芽换版同炉钉版（cutover_pin）验收

```sh
# 叙事场景：同炉等值报文跨升级/回滚的公共特征一致、炉批钉版、帧不可改写
PYTHONPATH=src python3 -m malt_kiln_feats.cli cutover-demo

# 千条报文批处理 P95(<=1s) 与额外峰值内存(<=64MB) 守门，越界返回码 1
PYTHONPATH=src python3 -m malt_kiln_feats.cli bench --messages 1000 --rounds 21 --check

# 并发升级/回滚对抗回放（特征帧与风门兜底必须认同一版、同炉批不得分叉）
PYTHONPATH=src python3 -m malt_kiln_feats.cli fuzz --operations 1200 --threads 6

# 回放 scripts 样例脚本或既有样例
PYTHONPATH=src python3 -m malt_kiln_feats.cli fault-replay --input sample_data/cutover_same_furnace.json

# 一键三项验收（叙事不变式 + 性能/内存预算 + 并发 fuzz）
python3 scripts/cutover_check.py
```

专项测试：`PYTHONPATH=src python3 -m unittest tests.test_cutover_pin -v`（共 18 个用例，含 1000 条预算与子进程 bench 校验）。

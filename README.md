> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 远洋科考抓斗采样绞车缆绳配型排序微批梯度累积与重排等价（winchrope_rec）

面向远洋科考船深海抓斗采样绞车缆绳配型推荐的纯 Python 3.11 标准库微批精排系统。通过航次评分版本锚定缩放、规范键排序 `math.fsum` 精确归约、步进学习率衰减与 SQLite WAL 检查点撤回账本，保证单条、微批、全批、乱序与空档位填充五种形态下的模型梯度与推荐列表完全一致。

二期新增**多船并发缆绳报价编排层 `fleet_quote`**：多船分段报价并发时各自落账、各自出榜，分段中断/进程重启后从 SQLite 接续已收报价；轮次齐套后沿用现有 `score_dispatch` 入口对全量报价做唯一一次整批结算，各船终榜为整批榜单的确定性投影，最终排序与权重与同负载串行整批逐位一致；发布时机由策略裁决（单船齐套先发带翻榜风险标注的预览榜，全船 manifest 齐套或封存后发终榜）并返回中文缘由；并发压测的耗时（并发提报+出榜口径）与峰值内存均不超过同负载串行整批的两倍。详见 [docs/FLEET_QUOTES.md](docs/FLEET_QUOTES.md)。

## 快速开始（本机 Python 3.11 直跑）

零第三方依赖，在项目根目录直接运行测试与命令行工具：

```bash
# 运行全部标准库单元测试（1 秒内通过）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 若已安装 pytest，可直接执行
PYTHONPATH=src pytest -q

# 运行样例航次配型排序与五态对拍
PYTHONPATH=src python3 -m winchrope_rec.cli demo

# 运行 O(N) 吞吐、P95 延迟与内存峰值基准
PYTHONPATH=src python3 -m winchrope_rec.cli bench --items 100 --batches 6

# 运行五态等价、大偏置稳定化、冲突回滚与迟到航次撤回重放
PYTHONPATH=src python3 -m winchrope_rec.cli fault-replay

# 多船并发报价全流程：并发分段提报、单船齐套早发预览、中断后重启续跑、整批终榜等价
PYTHONPATH=src python3 -m winchrope_rec.cli fleet-demo

# 多船并发压测：并发提报+出榜/端到端耗时比与峰值内存比（2x 闸门，--enforce 失败退出码 1）
PYTHONPATH=src python3 -m winchrope_rec.cli fleet-bench --ships 8 --segments 4 --per-segment 32 --enforce
# 或直接运行独立压测脚本
python3 scripts/fleet_stress.py --enforce
```

## 系统模块划分

系统由七个物理独立的业务子包与一个多船报价编排子包组成，业务子包依赖关系为严格单向无环图（`M6 -> M1 -> M2 -> M3 -> M4 -> M5 -> M7`）；`fleet_quote` 与顶层 `pipeline.py` 同属编排层，只通过各子包 `contracts`/`service` 公开接口与 `WinchRopeEngine` 现有评分入口协作：

| 子包 | 职责说明 |
|---|---|
| `vessel_ledger` | SQLite WAL 航次评分版本表、检查点快照、幂等令牌、迟到航次撤回与乐观锁回滚；另持久化报价轮次、报价分段、船账摘要与榜单发布记录 |
| `cruise_intake` | 多航次海况抓斗采样候选缆绳接入、未激活空档位屏蔽、未来时间窗拦截与撤回过滤 |
| `tension_feat` | 破断拉力、自重比（反向对齐）、弯曲疲劳与防扭系数版本化平移缩放与零方差兜底 |
| `drum_combine` | 多航次分片按规范键排序，以 `math.fsum` 精确归约平滑边际梯度并执行确定性排序融合 |
| `rope_accum` | 缆绳精排模型微批梯度累积、步进学习率衰减、L2 裁剪与版本代次隔离 |
| `surge_arbiter` | 恶劣涌浪离群航次降权隔离、高载荷特种长尾缆绳配型保留与安全门禁裁决 |
| `match_verify` | 排序分值与推荐列表批前批后一致性对账、五态等价对拍与 O(N) 性能基准 |
| `fleet_quote` | 多船并发报价轮次编排：分段幂等落账、分船预览/终榜投影、重启续跑、发布时机裁决与 2× 并发压测 |

## 诊断 HTTP 接口

运行 `PYTHONPATH=src python3 -m winchrope_rec.cli serve --listen 127.0.0.1 --port 18521` 后暴露以下接口：

- `GET /healthz`：健康检查与当前航次评分版本。
- `GET /routes`：列举已注册 RPC 路由清单。
- `GET /rpc/winch/checkpoints`：查看最新有效检查点、涌浪暂扣记录与审计日志计数。
- `POST /rpc/winch/score-batch`：提交多航次缆绳候选微批并落盘检查点（支持幂等令牌与乐观锁校验；引擎内并发调用串行化，不再丢船）。
- `POST /rpc/winch/retract-voyage`：登记迟到恶劣涌浪航次撤回并失效旧检查点。
- `POST /rpc/winch/verify`：运行五态批不变与重排等价核验。
- `POST /rpc/winch/quote-round` / `POST /rpc/winch/quote-segment`：创建多船报价轮次、提交单船分段（幂等、可并发、可续跑）。
- `GET /rpc/winch/quote-round` / `GET /rpc/winch/ship-board`：查询轮次船账与单船配型榜（含发布时机裁决与缘由）。
- `POST /rpc/winch/quote-seal` / `quote-publish` / `quote-settle` / `quote-resume` / `quote-verify`：封存、按策略发布（预览/终榜）、整批结算、重启接续与整批等价对账。
- `POST /rpc/winch/fleet-bench`：返回多船并发 vs 串行整批的耗时/峰值内存 2× 闸门报告。

多船报价的完整契约、发布决策表、重启协议与压测口径见 [docs/FLEET_QUOTES.md](docs/FLEET_QUOTES.md)。

## 架构与契约文档

- 系统设计与二期演进边界：[docs/DESIGN.md](docs/DESIGN.md)
- 数据契约与状态流转说明：[docs/SPEC.md](docs/SPEC.md)
- 多船并发报价编排、发布时机与 2× 压测契约：[docs/FLEET_QUOTES.md](docs/FLEET_QUOTES.md)

## 可选容器部署

如需使用单容器方式启动诊断服务（映射宿主端口 `18521` 至容器 `8000`）：

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18521/healthz
docker compose down --remove-orphans
```

> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 远洋科考抓斗采样绞车缆绳配型排序微批梯度累积与重排等价（winchrope_rec）

面向远洋科考船深海抓斗采样绞车缆绳配型推荐的纯 Python 3.11 标准库微批精排系统。通过航次评分版本锚定缩放、规范键排序 `math.fsum` 精确归约、步进学习率衰减与 SQLite WAL 检查点撤回账本，保证单条、微批、全批、乱序与空档位填充五种形态下的模型梯度与推荐列表完全一致。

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
```

## 系统模块划分

系统由七个物理独立的业务子包组成，依赖关系为严格单向无环图（`M6 -> M1 -> M2 -> M3 -> M4 -> M5 -> M7`）：

| 子包 | 职责说明 |
|---|---|
| `vessel_ledger` | SQLite WAL 航次评分版本表、检查点快照、幂等令牌、迟到航次撤回与乐观锁回滚 |
| `cruise_intake` | 多航次海况抓斗采样候选缆绳接入、未激活空档位屏蔽、未来时间窗拦截与撤回过滤 |
| `tension_feat` | 破断拉力、自重比（反向对齐）、弯曲疲劳与防扭系数版本化平移缩放与零方差兜底 |
| `drum_combine` | 多航次分片按规范键排序，以 `math.fsum` 精确归约平滑边际梯度并执行确定性排序融合 |
| `rope_accum` | 缆绳精排模型微批梯度累积、步进学习率衰减、L2 裁剪与版本代次隔离 |
| `surge_arbiter` | 恶劣涌浪离群航次降权隔离、高载荷特种长尾缆绳配型保留与安全门禁裁决 |
| `match_verify` | 排序分值与推荐列表批前批后一致性对账、五态等价对拍与 O(N) 性能基准 |

## 诊断 HTTP 接口

运行 `PYTHONPATH=src python3 -m winchrope_rec.cli serve --listen 127.0.0.1 --port 18521` 后暴露以下接口：

- `GET /healthz`：健康检查与当前航次评分版本。
- `GET /routes`：列举已注册 RPC 路由清单。
- `GET /rpc/winch/checkpoints`：查看最新有效检查点、涌浪暂扣记录与审计日志计数。
- `POST /rpc/winch/score-batch`：提交多航次缆绳候选微批并落盘检查点（支持幂等令牌与乐观锁校验）。
- `POST /rpc/winch/retract-voyage`：登记迟到恶劣涌浪航次撤回并失效旧检查点。
- `POST /rpc/winch/verify`：运行五态批不变与重排等价核验。

## 架构与契约文档

- 系统设计与二期演进边界：[docs/DESIGN.md](docs/DESIGN.md)
- 数据契约与状态流转说明：[docs/SPEC.md](docs/SPEC.md)

## 可选容器部署

如需使用单容器方式启动诊断服务（映射宿主端口 `18521` 至容器 `8000`）：

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18521/healthz
docker compose down --remove-orphans
```

# 系统架构设计（winchrope_rec）

## 1. 背景与数值对齐目标

远洋科考船在不同海区与海况下执行抓斗底质采样，需要为绞车实时匹配兼具高破断拉力、低自重比、高弯曲疲劳寿命与优异防扭系数的特种缆绳。由于卫星回传链路存在分片重组与迟到重传，同一批航次候选可能以单条、微批或乱序形式抵达，并夹带未激活绞车空档位。

本系统通过以下机制实现严格重排等价与批尺寸不变：
1. **航次评分版本锚定**：`tension_feat` 从 `vessel_ledger` 读取固定版本的平移与缩放宽度表，自重比统一反向映射，缩放输出独立于微批宽度。
2. **规范键排序与 `math.fsum` 精确归约**：`drum_combine` 先按 `(voyage_id, rope_sku)` 规范排序，再用精确浮点累加合并平滑边际排序梯度与损失，并在 `rope_accum` 步进提交边界统一归一化与裁剪。
3. **步进序号绑定学习率衰减**：衰减学习率由已提交 `step_index` 唯一决定，确保单条累积与全批执行步长完全一致。
4. **确定性推荐重排**：推荐分值统一四舍五入至 8 位小数后按 `(-rounded_score, rope_sku, voyage_id)` 排序，杜绝同分候选名次漂移。

## 2. 模块单向依赖图（DAG）

```
vessel_ledger (M6)
   ├──> cruise_intake (M1)
   ├──> tension_feat (M2) <── cruise_intake (M1)
   │        └──> drum_combine (M3)
   │                 └──> rope_accum (M4) <── vessel_ledger (M6)
   │                          └──> surge_arbiter (M5) <── vessel_ledger (M6)
   └──────────────────────────> match_verify (M7) <── M1..M5
```

跨子包访问严格限制在 `contracts` 与 `service` 公开接口内。

## 3. 容错与风控设计

- **大偏置与极端尺度保护**：`tension_feat.stable_series_moments` 采用首项平移与最大幅值缩放，结合 `math.fsum` 防止 `1e9 + delta` 消去误差及 `1e120 / 1e-120` 上下溢。
- **高载荷特种长尾保护**：`surge_arbiter` 在降权涌浪超限航次时，对未触发硬隔离的 `DEEP-GRAB-ULTRA` / `SYNTH-ARMOR-HD` 高破断拉力长尾缆绳维持全权重，防止常规统计阈值误杀稀缺深海配型。
- **迟到航次撤回与乐观锁回滚**：迟到恶劣海况报告触发 `retract_voyage`，失效受影响检查点并在后续接入中自动过滤该航次；乐观锁冲突触发 `EpochLockError` 并立即清空内存挂起梯度。

## 4. 二期演进边界

1. **多绞车多缆径分组模型扩展**：`scoring_epochs` 与 `voyage_checkpoints` 按 `epoch_version` 隔离，二期可引入 `winch_group` 维度字段，并行托管铠装同轴缆与合成纤维缆两套独立配型排序序列。
2. **在线海况动态权重插件**：`surge_arbiter` 通过 `voyage_scale_map` 与 `sku_scale_map` 向 `drum_combine` 注入降权映射，二期可接入涌浪周期与船体横摇角多因子风险评估器而无需修改归约与累积核心。
3. **离线回放与 A/B 指标对账扩展**：`match_verify` 已封装无副作用五态试算与线性吞吐评测，二期可扩展离线 NDCG 排序质量回归模块直接消费 `FusedDrumRanking` 产物。

## 5. 多船并发报价编排（fleet_quote，二期已落地）

针对“多船并发提报缆绳报价时部分船出不了榜、分段中断续跑后榜单与整批不一致”的问题，在不改动 M1–M7 评分核契约的前提下新增编排子包 `fleet_quote` 与引擎只读入口 `WinchRopeEngine.preview_ranking`：

- **并发安全分层**：SQLite 单连接 + 可重入 `sql_lock` 串行账本访问；引擎 `_score_lock` 保护 `RopeAccumService` 内存挂起缓冲与乐观锁提交临界区；船预览走无状态 M1–M5 服务与轮次冻结锚点，可线程并发。
- **账榜分离与等价收敛**：分段/船账持久化于 `quote_segments/quote_ship_accounts`；船预览榜可早发（PROVISIONAL，带翻榜风险），轮次齐套/封存后唯一一次调用现有 `score_dispatch` 形成 FLEET FINAL 与步进权重，船终榜为舰队终榜的确定性投影，并用全新引擎串行整批对账至零漂移。
- **可恢复性**：所有状态在同一 SQLite WAL 文件；重启 `resume_round` 重建账榜，幂等分段与检查点令牌覆盖“提交后、落榜前崩溃”窗口。
- **发布时机**：`publication.classify_publication` 以 manifest 齐套、封存、静默窗、超时与签名漂移风险决定终榜/预览/等待，每条决策附带中文缘由。
- **性能预算**：并发臂总计算量 O(N)（船榜合计一遍、整批结算一遍即串行基线本身），无按段二次全量评分、无每船引擎；`FleetConcurrencyBench` 以 2× 时间/内存闸门固化验收，详见 [FLEET_QUOTES.md](FLEET_QUOTES.md)。

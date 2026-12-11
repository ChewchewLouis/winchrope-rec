# 数据契约与状态流转规范（winchrope_rec）

## 1. 核心数据结构

### 1.1 缆绳配型候选（`RopeOffer`）

| 字段 | 类型 | 说明与约束 |
|---|---|---|
| `rope_sku` | `str` | 缆绳型号唯一编码，兼作同分推荐的确定性排序次序键 |
| `voyage_id` | `str` | 科考航次分片标识（如 `VOY-PAC-01`、`VOY-IND-02`） |
| `duty_class` | `str` | 作业载荷等级（`STD-GALV`、`SYNTH-ARMOR-HD`、`DEEP-GRAB-ULTRA`） |
| `recorded_ts` | `int` | 航次海况采样 Unix 时间戳；超过 `horizon_ts` 的未来记录将被拦截 |
| `breaking_load_kn` | `float` | 最小破断拉力（kN） |
| `weight_buoyancy_ratio` | `float` | 缆绳水中自重比（越小越优，特征缩放阶段自动反向对齐） |
| `bend_fatigue_cycles` | `float` | 滑轮弯曲疲劳寿命循环次数 |
| `torque_balance_idx` | `float` | 防扭转平衡系数 |
| `wave_height_m` | `float` | 采样时刻有效涌浪高度（m） |
| `match_label` | `float` | 历史作业适配度标签，裁剪至 `[0.0, 1.0]` |
| `slot_active` | `bool` | `true` 表示有效档位，`false` 表示绞车空档位占位（零贡献屏蔽） |

### 1.2 航次评分版本（`ScoringEpochSpec`）

持久化于 `scoring_epochs` 表，包含 `epoch_version`、`fleet_profile`、`horizon_ts`、`window_depth_sec`、`scaler_anchors`、`base_lr`、`lr_decay`、`clip_radius`、`surge_wave_limit_m`、`min_breaking_load_kn` 与 `heavy_duty_classes`。

### 1.3 检查点快照（`VoyageCheckpoint`）

持久化于 `voyage_checkpoints` 表，记录 `ckpt_tag`、`epoch_version`、`lock_gen`、`step_index`、`coef_vector`、`intercept`、`seen_offers`、`batch_checksum` 与 `valid_flag`。

### 1.4 多船报价轮次与分段（fleet_quote 二期）

- `quote_rounds`：`round_id` 主键，`epoch_version`、`status`（`OPEN|SETTLED|CLOSED`）、`sealed`、`expected_ships_json`（预期船清单 manifest）、`policy_json`（发布策略）、轮次锚定权重 `anchor_lock_gen/anchor_step_index/anchor_coef_json/anchor_intercept`，以及结算后的 `final_dispatch_id/final_ckpt_tag/final_lock_gen/final_signature/final_coef_json/final_intercept` 与时间戳。
- `quote_segments`：联合主键 `(round_id, segment_id)`，记录 `ship_id`、`segment_seq`、`total_segments`、`ship_complete`、`checksum`（按 `(epoch, offers)` 规范 JSON 的 sha256 前 24 位）、`offers_json`（分段原始报价）、`offer_count`、`created_ts`。同键同 checksum 幂等重放；同键异 checksum 报 `QuoteSegmentConflict`。
- `quote_ship_accounts`：`(round_id, ship_id)` 主键的船账摘要（`segment_count/offer_count/total_segments/complete_flag/last_segment_id/last_arrival_ts`），由分段插入在同一事务内 SQL 聚合物化。
- `board_publications`：榜单发布流水，`scope` 为 `FLEET|SHIP`，`kind` 为 `LIVE|PROVISIONAL|FINAL`，含 `decision_code`、中文 `reason`、`flip_risk`、`ranking_signature`、`offer_count` 与 `payload_json`（完整榜单）。终榜只持久化 FLEET 一份，SHIP FINAL 由其按船投影重建。

## 2. 状态流转与风控规则

### 2.1 幂等批次提交与乐观锁

1. 依据 `(epoch_version, canonical_offers)` 生成 `batch_checksum`。
2. `idempotent_batches` 命中同 `dispatch_id` 且 `batch_checksum` 一致时直接返回原检查点，避免重复更新。
3. 写入新检查点要求 `expected_lock_gen == current_head.lock_gen`；冲突时抛出 `EpochLockError` 并立即清空内存挂起梯度缓冲。

### 2.2 涌浪航次与载荷三级裁决

- `ISOLATE`（权重 `0.0`）：航次最大浪高达到 `1.25 * surge_wave_limit_m` 及以上，整航次隔离并登记至 `surge_holds`。
- `DAMPEN`（权重 `[0.25, 1.0)`）：浪高介于 `(surge_wave_limit_m, 1.25 * surge_wave_limit_m)`，常规缆绳按涌浪超限比降权，但高破断拉力特种长尾配型保持全权重。
- 欠强缆绳拦截：破断拉力低于 `min_breaking_load_kn` 的缆绳直接置零权重并阻断自动放行。

### 2.3 迟到航次撤回与版本回滚

`retract_voyage` 将目标航次写入 `surge_holds (retracted=1, scale_factor=0.0)` 并失效当前版本检查点；`rollback_checkpoint` 可按目标 `lock_gen` 精确回退至历史安全快照。

### 2.4 多船并发报价、分段续跑与发布时机

1. **各自落账**：每船分段经 `POST /rpc/winch/quote-segment` 幂等写入 `quote_segments` 并物化 `quote_ship_accounts`；账本连接由 `sql_lock` 串行化，引擎评分入口由 `_score_lock` 串行化累积-提交临界区，多船线程并发不产生锁冲突或梯度串扰。
2. **各自出榜**：单船榜由 `preview_ranking` 复用现有 M1–M5 榜单计算序、以轮次锚定权重只读试算；发布策略在“单船分段齐套”时立即产出该船 `PROVISIONAL` 榜并记录翻榜风险与缘由，避免等齐全船队耽误备船。
3. **中断续跑**：分段与船账在 SQLite 文件中逐段提交；进程重启后 `quote-resume`/`resume_round` 重建全部已收报价与船账，缺失分段可继续提交；已结算轮次从 FLEET FINAL 快照投影恢复船榜，崩溃窗口内重复结算走幂等令牌与锚定权重建。
4. **整批一致**：manifest 全部到齐或轮次封存后，`quote-publish`/`quote-settle` 调用现有 `score_dispatch` 对全量报价做唯一一次整批提交（`expected_lock_gen=anchor_lock_gen`），FLEET FINAL 的排序签名与步进权重即串行整批结果；各船 FINAL 为其按 `(voyage_id, rope_sku)` 的投影，`quote-verify` 对账要求排序序列、8 位分值与权重漂移为 0。
5. **发布时机裁决**：系统按 `classify_publication` 的优先级输出 `PUBLISH_FINAL / PUBLISH_PROVISIONAL / HOLD / NO_DATA`、`reason_code`、中文 `reason` 与 `flip_risk`；超时兜底发高风险预览，静默窗/仍在流式分段时 HOLD，所有决策随接口返回并写入 `board_publications`。

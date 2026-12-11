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

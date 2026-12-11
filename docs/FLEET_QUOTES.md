# 多船并发缆绳报价编排（fleet_quote）设计与契约

> 对应业务诉求：多船并发提报缆绳报价时，旧入口在共享梯度缓冲与单头部乐观锁上互相踩踏，
> 导致部分船出不了配型榜；分段报价中断后续跑、增量榜单与整批评分不一致。
> 新子包 `winchrope_rec.fleet_quote` 在**不替换现有评分入口**的前提下，提供
> “各自落账、各自出榜、断点续跑、整批等价、发布时机自决、2× 压测闸门”的编排层。

## 1. 核心语义

### 1.1 报价轮次（QuoteRound）与船账（ShipAccount）

- 一次多船报价事件对应一个 `round_id`，绑定 `epoch_version` 与发布策略 `PublicationPolicy`，
  可选 `expected_ships` 预期船清单（manifest）。
- 每艘船（`ship_id`，缺省取报价的 `voyage_id` 语义由调用方在信封层给定）在轮次内拥有独立船账：
  分段数、报价数、声明总段数、齐套标记、最近分段。船账摘要由 SQLite 聚合
  `quote_ship_accounts` 物化，高频并发落账为 O(分段)，不按分段重读报价 JSON。
- 分段以 `(round_id, segment_id)` 为主键幂等落 `quote_segments`：
  - 同 `segment_id` 且 `checksum` 一致 → 重放原记录，不重复计账；
  - 同 `segment_id` 但 checksum 不同 → `QuoteSegmentConflict`（HTTP 409 `QUOTE_SEGMENT_CONFLICT`）；
  - 轮次 `SETTLED` 或 `sealed=1` 后再收新分段 → `QuoteRoundClosed`（HTTP 409 `QUOTE_ROUND_CLOSED`），
    迟到补报价需开新一轮或走 M5 撤回流程。

### 1.2 两类榜单与“整批一致”保证

| 榜单 | 产生方式 | 权重锚点 | 持久化 |
|---|---|---|---|
| 船预览榜 `PROVISIONAL/LIVE` | `FleetQuoteHub.build_ship_board` → `WinchRopeEngine.preview_ranking`，与 `score_dispatch` 榜单段**同一套** M1 接入、M2 缩放、M3 融合、M5 裁决计算序，但不触碰 `RopeAccumService` 内存挂起梯度、不写检查点、不写涌浪暂扣 | 轮次创建时冻结的 `anchor_coef/intercept/lock_gen` | 发布时写 `board_publications(kind=PROVISIONAL)` |
| 舰队终榜 + 各船终榜 `FINAL` | `FleetQuoteHub.settle_round` **直接调用现有入口** `WinchRopeEngine.score_dispatch`，对全部已收报价（分段顺序无关，M1 规范键排序）做唯一一次整批提交与步进 | 结算时头部权重必须等于轮次锚点（`expected_lock_gen=anchor_lock_gen`，否则乐观锁冲突）；榜单行用步进前锚点权重打分，与串行整批完全相同 | `quote_rounds` 置 `SETTLED` 并记录检查点/签名/步进后权重；`board_publications(scope=FLEET, kind=FINAL)` 存唯一舰队终榜快照 |

各船终榜是舰队终榜按 `(voyage_id, rope_sku) -> ship_id` 的**确定性投影**：
行序、`rounded_score`、应用的涌浪/欠强权重与整批结果逐位一致；不另存船级终榜 payload，
重启或查询时由同一份舰队终榜重建，杜绝双份漂移。

`FleetQuoteHub.compare_with_serial_batch` 在全新内存引擎上用同一策略文件把全部已收报价
串行整批跑一遍，比对 `(rope_sku, voyage_id, rounded_score)` 序列、`ranking_signature`
与步进后 `coef_vector/intercept`；确定性 `math.fsum` 归约与规范排序下漂移为 0。

### 1.3 并发模型

- 持久化连接 `VesselLedgerService` 以 `check_same_thread=False` 打开，并由可重入 `sql_lock`
  串行化全部 SQL 方法（RLock 允许同线程嵌套）；文件库启用 WAL 与 `busy_timeout=8000`。
- 预览榜计算只使用无状态服务（`DrumCombineService` 等）与不可变轮次锚点，不共享可变累积缓冲，
  可在 `ThreadPoolExecutor` 中并发执行。
- 现有入口 `WinchRopeEngine.score_dispatch` / `retract_voyage_shard` 由引擎级
  `_score_lock`（RLock）包裹，保证“取头部权重 → 梯度累积 → 写检查点”不被并发穿插；
  同一引擎上的并发评分请求不再产生 `EpochLockError` 丢船（不同 dispatch 顺序提交，
  各自幂等令牌与检查点保留）。
- 轮次结算另有每轮 `RLock`，防止同轮重复结算。

### 1.4 重启接续

所有报价分段、船账、轮次锚点与终榜快照均在同一个 SQLite 账本文件中。重启后：

1. `WinchRopeEngine(dsn=<同一文件>)` 重建引擎与 `engine.fleet`；
2. `FleetQuoteHub.resume_round(round_id)` 从 `quote_segments` 重建船账与报价集合；
3. 轮次未结算：用持久化锚定权重重算各船 LIVE 榜，可继续提交缺失分段，`auto_settle=True`
   且策略判定齐套时自动整批结算；
4. 轮次已结算：从 FLEET FINAL 快照投影恢复各船终榜；再次 `settle_round` 走幂等缓存/令牌重放；
5. 崩溃窗口“检查点已提交、轮次终榜未落”：再次结算时 `score_dispatch` 命中幂等令牌返回重放
   结果，hub 用轮次锚定权 `preview_ranking` 重建榜单并补落终榜快照，权重取重放检查点的
   步进后参数，等价对账仍为零漂移（见 `test_crash_between_checkpoint_and_board_snapshot_recovers`）。

## 2. 发布时机裁决（系统自决并说明缘由）

`fleet_quote.publication.classify_publication(view, policy)` 是纯函数决策，输入轮次/船账快照，
输出 `PublicationDecision(decision, scope, targets, reason_code, reason, flip_risk, confidence)`：

| 优先级 | 条件 | 决策 | reason_code | 含义 |
|---|---|---|---|---|
| 1 | 轮次已 `SETTLED` | `PUBLISH_FINAL` / FLEET | `ROUND_FINAL_ALREADY_PUBLISHED` | 终榜不可翻；补报价开新一轮或撤回 |
| 2 | 无任何报价 | `NO_DATA` | `NO_QUOTES_RECEIVED` | 继续落账等待 |
| 3 | `sealed=1`，或非空 `expected_ships` 全部到齐且所有已出现船齐套 | `PUBLISH_FINAL` / FLEET | `ROUND_SEALED_SETTLE_FINAL` / `ALL_SHIPS_COMPLETE_PUBLISH_FINAL` | 翻榜风险消除，立即整批一次评分发终榜 |
| 4 | 超过 `max_wait_sec` 仍未齐套 | `PUBLISH_PROVISIONAL` / 全部已收船 | `MAX_WAIT_DEADLINE_PARTIAL_PREVIEW` | 兜底保备船，标注高翻榜风险 |
| 5 | `early_provisional=True` 且存在自身分段齐套的船 | `PUBLISH_PROVISIONAL` / 齐套船 | `SHIP_SEGMENTS_COMPLETE_EARLY_PREVIEW` | **先发预览保备船**，缘由明示可能因补报价翻榜 |
| 6 | 翻榜风险高于 `flip_risk_hold_threshold` | `HOLD` | `FLIP_RISK_ABOVE_THRESHOLD_HOLD` | 风险过高暂不发布 |
| 7 | 处于 `quiet_window_sec` 静默窗 | `HOLD` | `QUIET_WINDOW_WAIT` | 等待卫星分片重组 |
| 8 | 仍有船在流式分段、无船齐套 | `HOLD` / NONE | `SEGMENTS_STILL_ARRIVING` | 残缺分片不出榜 |

结构性翻榜风险 `flip_risk ∈ [0,1]` 由分段声明缺口、未齐套船占比与完成标记不确定性合成；
执行预览发布时再用“当前船榜签名 vs 上次发布签名”的观测漂移更新为实际风险并写入
`board_publications.flip_risk`。每条决策都带中文 `reason`，HTTP `GET /rpc/winch/ship-board`
会把当前榜与最新裁决一并返回，满足“说明缘由”。

默认策略刻意区分“某船齐套”与“全船队齐套”：没有 manifest 的开放轮次中，第一艘船齐套只会
触发该船预览，不会误结整轮挡住后续并发船；调用方通过 `expected_ships`、`quote-seal` 或
`quote-publish {"force_final": true}` 表达全量到齐。

## 3. HTTP / CLI  surface

### HTTP（沿用 `WinchRpcDispatcher` 与 ThreadingHTTPServer）

| 方法 路径 | 作用 |
|---|---|
| `POST /rpc/winch/quote-round` | 创建轮次（`round_id?`、`epoch_version?`、`expected_ships?`、`policy?`） |
| `POST /rpc/winch/quote-segment` | 提交单船分段（`round_id/ship_id/segment_id/offers` 必填；`segment_seq/total_segments/ship_complete/include_board`） |
| `GET /rpc/winch/quote-round?round_id=` | 轮次状态、船账、最近发布 |
| `GET /rpc/winch/ship-board?round_id=&ship_id=` | 船榜（FINAL 投影 / PROVISIONAL / LIVE）+ 发布裁决 |
| `POST /rpc/winch/quote-seal` | 封存轮次 |
| `POST /rpc/winch/quote-publish` | 执行策略裁决（可 `now`、`force_final`） |
| `POST /rpc/winch/quote-settle` | 直接整批结算 |
| `POST /rpc/winch/quote-resume` | 重启接续（`auto_settle`） |
| `POST /rpc/winch/quote-verify` | 与串行整批等价对账 |
| `POST /rpc/winch/fleet-bench` | 2× 压测报告 |

### CLI

```bash
PYTHONPATH=src python3 -m winchrope_rec.cli fleet-demo     # 并发->早发预览->中断->重启续跑->终榜等价
PYTHONPATH=src python3 -m winchrope_rec.cli fleet-bench --ships 8 --segments 4 --per-segment 32 --enforce
PYTHONPATH=src python3 -m winchrope_rec.cli --ledger-db /path/ledger.sqlite3 fleet-resume --round-id R1 --auto-settle
PYTHONPATH=src python3 scripts/fleet_stress.py --enforce
```

## 4. 并发压测与 2× 预算

`FleetConcurrencyBench` 构造确定性负载（默认 8 船 × 4 段 × 32 报价 = 1024 条；
末两船注入 DAMPEN/ISOLATE 涌浪样本），比较：

- **串行整批臂**：全新引擎上一次 `score_dispatch(all_offers)`（现有评分入口，含梯度累积与检查点）；
- **并发舰队臂**：`ThreadPoolExecutor`（每船一个 worker，船内分段顺序提交、船间并发）
  分段落账 + 每船一次预览榜，随后一次 `settle_round` 整批结算；
- 时间用无 tracemalloc 的 `perf_counter`、每臂多次取最优；内存用独立 tracemalloc 计量运行
  （`reset_peak`），并附 `ru_maxrss`。

报告给出三个比值与闸门：

- `concurrent_intake_boards_over_serial`：**并发提报+各自出榜本体**相对串行整批的墙钟比（任务 2× 时间口径）；
- `concurrent_end_to_end_over_serial`：再加唯一一次权威整批结算的完整特性比（结算本身与串行基线同构）；
- `peak_memory_concurrent_over_serial`：峰值 Python 跟踪内存比。

在本机（10 核容器）默认负载下典型值：时间核心比 ≈ 1.0–1.4（N≥768），内存比 ≈ 1.47，
等价性恒为 `equivalent=true, weight_max_drift=0`；`fleet-bench --enforce` 与
`scripts/fleet_stress.py --enforce` 在闸门失败时退出码 1。实现上的预算控制：

1. 不按分段数重复全量评分（船榜只在该船分段到齐后计算一次，合计 O(N)）；
2. 分段只写 M×K 行 + JSON 段体，船账用 SQL 聚合维护，避免每段回读全部报价；
3. 不每船创建引擎/连接；预览路径无共享可变状态；
4. 船级终榜不重复持久化，统一由舰队终榜投影；
5. 接入层撤回航次集合一次 SQL 预载，消除逐报价加锁查询。

## 5. 测试

`tests/test_fleet_quote.py`（13 例）覆盖：6 船真线程并发全出榜与等价、分段幂等/冲突、
现有入口并发不丢船回归、文件库中断重启续跑与二次重启投影、检查点/榜单崩溃窗口恢复、
终榜后迟到分段拒绝、策略八种裁决分支与缘由、2× 闸门、HTTP RPC 全流程与真实
ThreadingHTTPServer 8 船并发 POST。全量 `PYTHONPATH=src python3 -m unittest discover -s tests`
共 64 例通过。

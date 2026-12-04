# 契约与索引规格说明 (`airline_notam_index`)

## 1. 时区归一化与半开时间窗

1. **UTC 强制归一**：通告 `effective_at` / `expiry_at` 与飞行计划 `window_start` / `window_end` 必须携带明确时区偏移（`Z` 或 `±HH:MM`），缺失时区的本地裸时间直接拒绝。所有时刻在入库前转换为 UTC 整型秒戳与规范 `Z` 字符串，并按 `floor(epoch_s / (bucket_minutes * 60))` 划入 15 分钟时间桶。
2. **半开有效区间 `[start, end)`**：
   - 单时刻归属判定：`start_epoch_s <= t < end_epoch_s`；
   - 两个半开区间 `[a_start, a_end)` 与 `[b_start, b_end)` 的交集时长为 `max(0, min(a_end, b_end) - max(a_start, b_start))`；
   - 相邻衔接时段（如 `[00:00Z, 04:00Z)` 与 `[04:00Z, 08:00Z)`）在 `04:00Z` 处零重叠且不遗漏。
3. **脏数据隔离**：缺网格、非标准网格编码（`^G\d{2}[NS]-\d{3}[EW]-L\d{2}$`）、高度倒挂（`upper_m <= lower_m` 或超过 3000m）、空摘要或时间窗倒挂的报文移入 `quarantined` 列表并附完整原因码，不阻塞同批合法报文入库。

## 2. 世代账本、乐观锁与单调撤单回滚

1. **不可变世代快照**：`index_epochs`、`epoch_delta_items`、`epoch_active_snapshot` 在 SQLite WAL 模式下按 `epoch_id = 1, 2, 3, ...` 单调递增写入；每个世代附带规范排序后活动通告集的 SHA-256 `snapshot_digest`。
2. **乐观锁防覆写**：增量发布与撤单回滚必须在 `BEGIN IMMEDIATE` 事务中验证 `MAX(epoch_id) == expected_epoch`；落后提交立即回滚事务并抛出 `StaleEpochWriteError`（HTTP `409 Conflict`）。
3. **撤单回滚规则**：回滚某批增量或回退到历史 `target_epoch_id` 时，先对历史快照重新计算 SHA-256 核验未遭篡改，随后将目标快照与当前世代的差分记入新世代（`epoch_id = head + 1`，`operation_kind = ROLLBACK_EPOCH`），保留完整历史审计轨迹。

## 3. 倒排分段缓存与多路检索数学定义

1. **缓存失效签名**：
   `cache_signature = sha256(f"ep={epoch_id}|snap={snapshot_digest}|op={operation_kind}|cfg={config_fingerprint}|alt_step={alt_step_m}")[:24]`
   同时校验世代 `parent_epoch` 指针构成无环链（DAG），任意环指针抛出 `SegmentChainCycleError`。
2. **批不变评估**：`WindowValidityEvaluator.evaluate_batch` 对批内每条航线独立执行窗口与高度交集计算，严禁共享跨计划归一化统计量，`batch=1` 与 `batch=N` 最大绝对误差 `< 1e-9`。
3. **尺度不变多路融合**：空间网格邻近分、报文词项 IDF 分、高度层重叠率分别转为并列感知 1-based 秩 `r_c` 和 `[0, 1]` 分位数 `q_c`，按 `rrf_mix` 与 `quant_mix` 加权融合，并叠加严重度系数与曝光位置去偏因子；放大任一通道正倍数不改变融合排序。
4. **数值稳定 LogSumExp / Softmax**：
   - `logsumexp_stable(x) = m + ln(Σ exp(x_i - m))`，其中 `m = max(x)`；
   - `softmax_stable(x)_i = exp(x_i - logsumexp_stable(x))`；
   - 在 `±500` 极端 Logits 下零 `NaN`/`Inf`，与 50 位精度 `Decimal` 参考值最大绝对误差 `< 1e-6`。
5. **空结果与失衡安全语义**：当有效时间窗或空间/词项通道无命中时，返回 `status_code = "EMPTY_RESULT"` 与诊断码；离线评估函数 `evaluate_retrieval_metrics_safe` 对零正样本或零命中返回明确状态码及 `None`/`0.0`，杜绝 `0/0` 异常。

## 4. 新版排序灰度裁定、凭证幂等与回执复算 (M8)

1. **排序版本画像不可变且带指纹**：`configs/ranking_versions.json` 注册 `v1`（即 `ranking_weights.json` 现行参数，清单 `Top10`）与 `v2`（紧凑试用画像，清单默认 `Top5`，融合权重/`RRF k`/`softmax_scale`/曝光衰减可不同）。每个画像的规范 JSON（版本号、标签、权重、`checklist_top_n`、受保护类型）计算 SHA-256 前 20 位 `profile_fingerprint`；撤回状态持久化于 `ranking_version_state`，撤回只阻止新签派选用，不删除画像与历史。
2. **逐航路禁飞覆盖闸门**：裁定对每条航线在同一不可变世代快照上分别全量复算 v1/v2 完整次序（截断放宽至全候选）。必覆盖集 = v1 实际排出且 `restriction_type` 属于画像 `protected_restriction_types`（默认 `PROHIBITED`）的通告；若任一必覆盖通告不在 v2 清单 `Top(checklist_top_n)` 内，该航路 `eligible=false`，原因码 `MANDATORY_NOTAM_DROPPED_FROM_CHECKLIST`（或 `MANDATORY_NOTAM_ABSENT_FROM_RANKED_CANDIDATES`），并在 `evidence.mandatory_positions` 给出各通告在两版中的名次。裁定输出 `eligible_plan_ids` / `ineligible_plan_ids` / `eligible_grid_cells` 作用域与 `scope_digest`。
3. **发布申请幂等签发凭证**：`ranking_release_applications.application_id` 为主键；同一申请的超时/并发重试在 `BEGIN IMMEDIATE` 内先查后插，始终返回首次签发的同一 `credential_id`（`RLC-` 前缀）与确定性 `credential_token`（`RCT-` + 申请/凭证/世代/摘要/画像指纹的 SHA-256），仅累加 `retry_count`，凭证行全库唯一。凭证作用域只含裁定通过的航路/网格，并绑定 `base_epoch` 与 `base_snapshot_digest`。
4. **并发世代防陈旧切换**：持凭证检索或 `authorize_plan` 时，重载当前世代头并校验 `epoch_id` 与 `snapshot_digest` 与凭证绑定值完全一致；任一不符抛出 `RankingRolloutStaleError`（HTTP `409 ranking_rollout_stale_epoch`，携带 expected/head 世代与摘要），受影响航路不得凭旧核查结果切换，必须对新世代重新裁定并申请。凭证还须处于 `ISSUED`、画像未撤回且 `flight_plan_id` 在作用域内，否则分别返回凭证错误/`403`/`422`。
5. **回执版本真相与冻结复算**：每张正式签派回执顶层记录 `ranking_version`（`v1`/`v2`）、`ranking_version_id` 别名、`ranking_profile_fingerprint`、完整 `ranking_profile` 与归一化 `query_snapshot`（网格/高度/UTC 窗/词项/`top_n`），`rollout_basis` 写明裁定决策（`BASELINE_V1` / `ELIGIBLE_V2_SELECTED` / `INELIGIBLE_FALLBACK_V1` / `CREDENTIAL_V2_ENFORCED`）、申请与凭证 id、世代绑定、原因码、被丢弃禁飞 id 与两版清单。无凭证的 v2 请求经实时闸门：通过则出 v2 回执，不通过则**回退 v1 出回执**并在依据中记录拒绝原因；显式凭证路径在世代/作用域失配时严格拒绝。
6. **撤回后可复算**：`POST /api/v1/receipts/<receipt_id>/replay`（或 CLI `replay-receipt`、`orch.replay_receipt`）使用回执冻结的画像与查询、回执 `active_epoch` 的不可变快照重跑检索，返回 `original_order` 与 `reproduced_order` 及 `order_match`；v2 撤回、服务重启或配置变更均不影响已签回执复算。

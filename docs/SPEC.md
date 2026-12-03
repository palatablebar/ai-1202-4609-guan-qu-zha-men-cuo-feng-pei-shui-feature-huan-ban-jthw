# 灌区闸门错峰配水特征换版接口与数据契约规范

## 1. 服务定位

- **包名**：`hydrogate`
- **使用角色**：灌区水情调度工程师
- **主业务对象**：支渠错峰轮灌时段推荐请求
- **主业务结果**：兼容流量单位换版与缺测兜底的闸门配水方案
- **核心指标字段**：`flow_rate_m3h`（标准单位 `m3/h`，兼容辅助单位 `L/s`，换算倍率 `3.6`）
- **业务分区字段**：`canal_branch`

## 2. SQLite WAL 数据表清单

| 表名 | 角色 | 主键 / 唯一约束 |
| --- | --- | --- |
| `hyd_edition_ledger` | 四维世代台账（lexicon/catalog/restriction/telemetry） | `PRIMARY KEY (hyd_domain_slot)` |
| `hyd_lexicon_rules` | 词典映射与生效时间窗规则 | `PRIMARY KEY (hyd_rule_id)` |
| `hyd_active_sluices` | 在线主目录记录 | `PRIMARY KEY (sluice_id)` |
| `hyd_staged_sluices` | 暂存待发布批次（坏行已隔离） | `PRIMARY KEY (hyd_batch_id, sluice_id)` |
| `hyd_catalog_snapshots` | 历史目录世代全量快照 | `PRIMARY KEY (hyd_generation)` |
| `hyd_restriction_rules` | 禁售/停权独立约束表（不随目录回滚覆盖） | `PRIMARY KEY (sluice_id, hyd_win_start)` |
| `hyd_telemetry_feed` | 双时点（采样/到达）遥测与实验观测流水 | 索引 `(sluice_id, hyd_sampled_at)` |
| `hyd_gate_feature_state` | 闸口级现役流量特征版本锁（单调修订号、特征摘要、schema 高水位） | `PRIMARY KEY (sluice_id)` |
| `hyd_issued_receipts` | 已签发回执与四维世代摘要台账（含 `hyd_feature_locks_json` 闸口特征锁） | `PRIMARY KEY (hyd_receipt_id)` |
| `hyd_runtime_state` | 授权凭据、Schema 版本与熔断开关状态 | `PRIMARY KEY (hyd_state_key)` |

## 3. HTTP API 端点与状态码

- `GET /healthz` → `200 OK`：返回 WAL 模式、各表计数、四维世代与熔断状态。
- `GET /routes` → `200 OK`：返回全部已注册路由清单。
- `GET /api/v1/editions` → `200 OK`：返回当前四维世代号与有效 Schema。
- `GET|POST /api/v1/sluices` → `200 OK`：执行主查询，返回 `sluice_plans`、词典解析、可见性决策、召回轨迹、遥测摘要及绑定世代的 `receipt`。
- `POST /api/v1/lexicon` → `200 OK` / `400 Bad Request`：写入或更新词典规则并递增 `lexicon` 世代。
- `POST /api/v1/catalog/stage` → `200 OK`：校验待发布批次，合法行写入暂存表，非法行原样返回至 `rejected`。
- `POST /api/v1/catalog/publish` → `200 OK` / `409 Conflict`：校验 `expected_generation` 乐观锁后签发新世代。
- `POST /api/v1/catalog/restore` → `200 OK` / `409 Conflict`：按历史快照恢复主目录并继续递增目录世代号，保留独立禁售约束。
- `POST /api/v1/restrictions` / `POST /api/v1/grants` / `POST /api/v1/telemetry` → `200 OK`：分别推进 `restriction` / `telemetry` 世代。`/api/v1/telemetry` 单条写入或 `{"points":[...]}` 批量写入均支持 `L/s`（旧表 v1）与 `m3/h`（新表 v2+）混用，按 Decimal 倍率 `3.6` 精确换算；每次写入使**该闸口**的特征版本锁单调 +1，全区 `hyd_telemetry_schema` 取版本号高水位（迟到的低版本补录不回退现役 schema）。
- `GET /api/v1/receipts/<receipt_id>` → `200 OK`（有效） / `409 Conflict`（世代已漂移或闸口特征摘要已换版） / `404 Not Found`。核验时词典/目录/限制仍按四维全局世代硬校对；`telemetry` 全局世代仅作展示，失效范围下沉为回执 `feature_locks` 覆盖闸口的逐把版本/摘要比对：未引用补录闸口的凭据保持有效，引用已换版闸口的凭据返回 `HYD_FEATURE_DIGEST_MISMATCH` 并在 `feature_mismatches` 中给出闸口 id。
- `POST /api/v1/receipts/<receipt_id>/feedback` → `200 OK` / `409 Conflict`（陈旧回执拦截，响应体 `check` 含 `feature_mismatches` 与新旧特征锁快照）。

## 3.1 混合单位与特征版本锁验收约定

- 同一物理流量无论以 `L/s`（如 `100 L/s`）还是 `m3/h`（如 `360 m3/h`）上报，经 `Decimal` 精确换算并量化到 `1e-6` 后必须得到同一标准值；推荐排序的分数键按 `1e-6` 分档并以 `sluice_id` 兜底，单位舍入误差不得改变推荐闸口顺序。
- 配水查询接口在新旧表混用（同一批遥测同时含 `schema_ver=v1,unit=L/s` 与 `schema_ver=v2/v3,unit=m3/h`）时必须返回 `200`、非空 `sluice_plans` 与带 `feature_locks` 的 `receipt`。
- 单闸旧表补录不得使全灌区凭据集体失效：只有回执推荐条目覆盖的闸口特征版本变化时才拦截该回执；目标闸口遥测版本升级（含 schema 升版）后，仍绑定旧 `feature_digest` 的凭据在核验与反馈提交时均被拒绝。

## 4. CLI 子命令约定

- `python3 -m hydrogate init-db [--force]`：建表并幂等装载 `sample_data/baseline_seed.json`。
- `python3 -m hydrogate status`：打印当前数据库状态与四维世代。
- `python3 -m hydrogate plan-sluices --query "..." [--at ...] [--zone ...]`：执行单次查询并输出结构化 JSON。
- `python3 -m hydrogate demo-dirty`：一键演示脏查询退化、零结果轨迹与坏行隔离。
- `python3 -m hydrogate stage / publish / restore / verify-receipt / feedback`：直接从终端验证目录发布、回滚与回执防漂移。

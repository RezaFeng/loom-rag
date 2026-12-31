# PR33 单机三容器运行时收敛、轻量控制面与统一 Guard-Channel 准入控制

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 依赖 PR02、PR06、PR17、PR18、PR25、PR32。

设计依据：[PR18 批量受理与弹性调度](PR18-bulk-scheduling.md)（要求“比较共享消费与保留 P1 消费者”）、[多进程运行清单](../RUNTIME_MANIFEST.md) 与 Codex 独立架构复盘（`scratch/codex_process_topology_review.md`、`scratch/codex_fast_slow_and_beat_review.md`）。保持 `alembic current == 0016_pr25_perf_indexes`、`kb_qos_policies` 表、三条逻辑队列（`p1_fasttrack`、`p2_bulk`、`maintenance`）与现有 5 个 Celery 任务名不变；不引入新的调度基础设施或数据库迁移。

## 问题与方案

当前默认部署运行 6 个同镜像 Python 容器（`api`、`worker-p1`、`worker-p2`、`worker-maintenance`、`beat`、`pg-dispatcher`），存在四类已实证的资源与排队缺陷：

1. **静态分池浪费与双倍常驻内存**：6 个 Python 容器空闲合计占用 **2,103.7 MiB**（约为 PG + Redis + Qdrant + RustFS 合计 315 MiB 的 6.7 倍），且 `worker-p1`/`worker-p2` 均配置 `--autoscale=16,2`，空闲即常驻 11 个 Python 进程。当前 P1/P2 仅按 `batch_uid is not None` 区分业务优先级（非按任务耗时的 SITA），静态拆分两个 Worker 容器在纯 P1 或纯 P2 突发时造成 50% 槽位闲置。
2. **低频后台进程重复且加载重型解析栈**：`worker-maintenance`（295.4 MiB）仅执行每小时 1 次的孤儿清理与探针；`beat`（250.9 MiB）仅配置 2 个定时项（10s 回填、3600s 孤儿清理），带本地 `celerybeat-schedule` 状态文件无法多副本高可用；且 `celery_app.py` 与 `pg_dispatcher.py` 顶层导入了 `qdrant_session`、`worker_runner` 与 `ingest_tasks`，导致非解析进程加载整套 `haystack`、`polars`、`numpy`、`decoders`（实测 `pg_dispatcher` 单独导入即占 ~328.7 MiB）。
3. **PG 派发准入仅统计 Broker 积压且按优先级分锁**：`claim_pending_dispatch_ingest_outbox_batch` 按 `priority` 分别加锁、仅统计 `run_status == QUEUED`（任务转为 `RUNNING` 即退出计数），无法约束统一执行池的真实并发上限，且未对连续 P1 下的 P2 提供防饥饿老化机制。
4. **空闲回填噪声与槽位释放补投空窗**：旧 `beat` 每 10 秒盲发 `loom_rag.releases.backfill`（即使 `kb_bindings.backfill_generation` 全为空）；任务完成释放槽位时未通过 `pg_notify` 立即唤醒 `pg-dispatcher`，易引入轮询空窗。

**收敛方案（干净切口，零兼容补丁）**：
- **3 个 Python 容器默认拓扑**：`api`（纯无状态在线检索与管理）+ `worker`（单一统一 Celery prefork Worker，消费 `p1_fasttrack,p2_bulk,maintenance`，默认 `--autoscale=4,1`，原生支持 `--scale worker=N`）+ `pg-dispatcher`（轻量异步控制面，吸收周期调度并彻底退役 `beat`、`worker-p1`、`worker-p2`、`worker-maintenance`）。多节点集群如需异构物理隔离，仍可通过覆盖 `-Q` 独立部署专属 Worker 容器。
- **控制面零解析依赖**：将 `WorkerClientPool` 抽离至轻量懒加载模块 [runtime_clients.py](../../app/services/runtime_clients.py)，移除 `celery_app.py` 顶层 `qdrant_session` 导入，让 [pg_dispatcher.py](../../app/tasks/pg_dispatcher.py) 直接通过 `celery_app.send_task(...)` 投递任务、严禁导入 `ingest_tasks` 或 `worker_runner`。
- **统一 Guard-Channel 准入与防饥饿**：在 [mutations.py](../../app/services/publication/mutations.py) 以全局单锁 `pg_advisory_xact_lock(1802, 1)` 与单条 SQL `UNION ALL` 快照统计 `RUNNING(未过期非空租约) + QUEUED(已投递/未过期派发中) + 活跃回填绑定 + 活跃旁路任务租约(side_lease:*)` 真实占用 `(active_p1, active_p2)`，执行 `N1 + N2 <= C`、`N2 <= C - R`（默认 `C=4, R=1`，且 `R` 自动钳制在 `[0, max(0, C-1)]` 防 `C=1` 时 P2 死锁），并结合 `p2_starvation_age_seconds`（默认 60s；配置为 `0` 表示在共享槽位立即公平轮转 1 槽且不侵占 P1 保留槽）老化防饥饿与无 5 分钟窗截断的多租户历史公平轮转；Broker 入库消息升级为 `ingest_dispatch/v3` 固定 9 字段强制携带 `dispatch_token`，由 `claim_run` 在 `(1802, 1)` 与行锁**之后**按锁后实时时间校验围栏（彻底消除等锁跨 TTL 窗口）；在所有有效占用退出事务（终态、重试、取消、取代、失联回收、派发失败回退、回填页提交）的**同一事务**内发送 `pg_notify('loom_ingest_outbox', ...)` 消除轮询空窗（本地实测 ~12–15ms）。
- **周期任务与旁路预算纳管**：退役 `celery_app.conf.beat_schedule`，由 `validate_celery_topology` 与 `pg-dispatcher` 共用唯一事实源 `resolve_periodic_scheduler_specs`，以 **PostgreSQL `pg_advisory_xact_lock(1802, 2)` 为唯一权威周期协调后端**（零 Redis/PG 双后端脑裂）：回填任务经 [backfill_lease.py](../../app/services/releases/backfill_lease.py) 在 `(1802, 1)` 下原子预留 `KbBinding` 派发租约并透传强制 `(binding_id, dispatch_token)` 给 Worker 精确认领（零可选凭证兜底）；孤儿清理常规要求共享 P2 槽空闲，首次退让时间持久化在 PG `periodic_cadence:*`，退让满 300s 后允许借用**空闲** P1 槽（仍硬约束 `N1 + N2 <= C` 永不超发，池满时标记 `side_lease:orphan_gc` 为 `PENDING` 由入库派发让渡 1 槽），并通过同 `cycle_id` 绑定 `periodic_cadence` 与 `side_lease:orphan_gc` 实现崩溃补投后的幂等冷却封闭；所有 `SIDE_TASK_LEASE` 旁路任务入口强制非空凭证，经 `claim_side_task_execution_lease` 一次性将派发凭证兑换为 35 字符独占执行凭证 `ex:<32hex>`（符合 `VARCHAR(36)` 列宽且杜绝重复消息双执行），后台续租 `renew_side_task_execution_lease` 失租立即取消业务协程，退出结算强制校验 `ex:` 持有者、`IN_FLIGHT` 与 `locked_until > now`（失败递增 `retry_count` 达上限转 `DEAD`），取消回滚由单事务批量原语复位未发送项且不消耗 `retry_count`。

## 用户故事

1. 单机离线内网部署操作员执行 `docker compose up -d` 后，常驻容器从 10 个降至 7 个（4 个底座 + `api`/`worker`/`pg-dispatcher` 3 个 Python 容器），空闲内存降低 ~1 GiB，且 `probe-queues` 三条队列全部就绪。
2. 知识管理员同时批量导入 6 篇大文档并单独上传 1 篇紧急文档时，`pg-dispatcher` 将 `P2` 在途限制在 `C - R = 3` 槽，第 4 个 Guard-Channel 保留槽立即承接 `P1` 文档；而在无 `P2` 任务时连续点击 4 篇重解析可瞬间吃满全部 4 槽（100% 利用率）。
3. 运维人员重启或多副本运行 `pg-dispatcher` 时，周期回填与每小时孤儿清理不丢失、不重复风暴，且当系统无待回填代际时不产生空闲 Celery 消息噪声。

## 实现决策与架构约束

- **领域与分层归属**：
  - [runtime_clients.py](../../app/services/runtime_clients.py)：纯懒加载客户端池单写点，供 `worker_runner`、`ingest_tasks` 与 `pg_dispatcher` 共享，遵守全部 8 条 `import-linter` 契约。
  - [mutations.py](../../app/services/publication/mutations.py)：统一准入锁 `pg_advisory_xact_lock(1802, 1)`、`get_ingest_slot_occupancy`、`claim_pending_ingest_outbox_unified` 与 `notify_ingest_slot_freed_in_tx`。
  - [dispatcher.py](../../app/services/ingestion/dispatcher.py)：应用用例 `dispatch_pending_ingest_outbox` 负责单事务认领 + 事务外并发投递 + 令牌围栏批结算。
  - [queries.py](../../app/services/releases/queries.py)：保持纯只读，仅提供轻量探测 `has_claimable_backfill_binding`，避免空转派发且不引入解析栈。
  - [backfill_lease.py](../../app/services/releases/backfill_lease.py)：承接写侧单事务周期认领与回滚 `claim_backfill_periodic_dispatch_in_pg`、`rollback_backfill_periodic_dispatch_in_pg` 及槽位预留 `reserve_backfill_dispatch_slot`，保持读写职责清晰分离。
  - [delivery.py](../../app/services/publication/delivery.py)：所有投递/确认/失败入口统一排除内部控制面事件（`DISPATCH_INGEST`、`SIDE_TASK_LEASE`），严禁误删或误死信租约记录。
  - [celery_app.py](../../app/tasks/celery_app.py)：保留三队列与 5 个任务名，清空 `beat_schedule`，新增 `PERIODIC_SCHEDULER_SPECS` 供拓扑校验。
  - [pg_dispatcher.py](../../app/tasks/pg_dispatcher.py)：独立轻量异步控制面，统一承担 `LISTEN/NOTIFY` 入库派发、非入库 Outbox 投递、对账与 PG 单权威周期调度，所有 Broker 投递/连接关闭/停机等待均施加有界超时，严禁加载解析栈。
- **两档内存预算（`pg-dispatcher`）**：
  - **常规控制面档（`< 150 MiB VmRSS`）**：冷导入、`LISTEN/NOTIFY`、`DISPATCH_INGEST`、`WEBHOOK_NOTIFY`、`STATUS_SWITCH`、对账与周期调度；零导入 `qdrant_client`/`numpy`/`haystack`/`polars`/`app.documents.decoders`/`office_oxide`。
  - **惰性维护投递档（`< 240 MiB VmRSS`）**：仅当存在 `DELETE_VERSION` / `UPDATE_TAGS` / `UPSERT_INDEX` 重试事件时按需惰性加载 `qdrant_client`/`numpy`/`RustFSClient`，仍严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide`。
- **不变量**：
  - `effective_reserved_p1 = min(max(0, reserved_p1_slots), max(0, total_slots - 1))`，保证 `max_p2_slots = total_slots - effective_reserved_p1 >= 1`，且包括退让超时后的 `orphan_gc` 在内，任何路径均严格遵守 `active_p1 + active_p2 <= total_slots`（永不超发）。
  - 单 SQL `UNION ALL` 快照统计所有活跃槽位（`kb_ingest_runs` + 活跃/在途 `kb_bindings` 回填 + 活跃 `side_lease:*` 旁路租约）；过期或 `lease_expires_at IS NULL` 的 `RUNNING` 记录不占槽位并由 `reclaim_expired_attempt` / `reclaim_corrupted_unbuilt_run` 回收。
  - `IngestDispatchMessage` 固定 `ingest_dispatch/v3` 9 字段强制携带 `dispatch_token`；`claim_run` 在 `pg_advisory_xact_lock(1802, 1)` 与行锁**之后**取锁后实时时间，委派 `publication` 域校验最新有效凭证，迟到/过期 `IN_FLIGHT` 消息回退 `PENDING` 等待重排，有效 `IN_FLIGHT` 抢先认领则原子提升为 `DELIVERED`。
  - `p2_starvation_age_seconds == 0` 表示有等待 P2 且共享槽空闲时立即公平让渡 1 槽（不侵占 `R` 保留槽）；多租户公平按全历史 `last_dispatch` 轮转，不受 5 分钟窗口截断。
  - 周期调度以 PostgreSQL `(1802, 2)` 为唯一权威协调器：孤儿清理与回填均通过单事务认领原语（`claim_orphan_gc_periodic_dispatch_in_pg`、`claim_backfill_periodic_dispatch_in_pg`，固定锁序 `(1802, 1) -> (1802, 2)`）原子完成周期短租约与槽位预留，彻底消除两步跨事务窗口；提交冷却执行锁后 `IN_FLIGHT` 与 `locked_until > now` 围栏并按 `cycle_id` 联动恢复封口；非退让满上限的 `orphan_gc` 重试严守共享 P2 预算，绝不提前借用 P1 保留槽；旁路任务兑换 `ex:<32hex>` 执行凭证时强制校验固定键、任务名与业务对象归属，续租循环与独立看门狗在异常或阻塞跨 TTL 时于硬截止处强制取消业务协程；任何异常或 `CancelledError` 均通过单事务回滚原语原子释放租约并保持未发送项 `retry_count` 不变；同步 Broker 调用使用 `threading.BoundedSemaphore(16)` 按存活线程数硬封顶，进程停机共享统一单调截止时间。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| Compose 服务 `worker-p1`、`worker-p2`、`worker-maintenance`、`beat` | Compose 服务 `worker` + `pg-dispatcher` | `docker-compose.yml`、`docker-compose.dev.yml`、`docs/RUNTIME_MANIFEST.md`、`scripts/benchmarks/pr32_stage2_eval.py`、`tests/api/test_pr25_gateway_runtime_perf.py` | PR33 | `rg` 零残留 + Compose YAML 断言 + 实盘 7 容器验活 |
| 配置项 `CELERY_P1_AUTOSCALE`、`CELERY_P2_AUTOSCALE`、`KB_DISPATCH_P1_IN_FLIGHT`、`KB_DISPATCH_P2_IN_FLIGHT` | `CELERY_WORKER_AUTOSCALE`、`KB_INGEST_TOTAL_SLOTS`、`KB_INGEST_RESERVED_P1_SLOTS`、`KB_INGEST_P2_STARVATION_AGE_SECONDS`、`KB_SCHEDULER_*` | `app/core/config.py`、`docker-compose.yml`、`.env.compose.example`、`app/services/ingestion/dispatcher.py`、`app/tasks/ingest_tasks.py`、`tests/` | PR33 | `rg` 零残留 + `test_pr33_three_process_convergence.py` 静态校验 |
| `celery_app.conf.beat_schedule` 非空调度项 | `PERIODIC_SCHEDULER_SPECS` + `pg_dispatcher.run_periodic_scheduler_tick` | `app/tasks/celery_app.py`、`app/tasks/pg_dispatcher.py`、`tests/unit/test_pr02_runtime_contracts.py`、`tests/unit/test_stage1_audit_fixes.py`、`tests/unit/test_stage3_runtime_fixes.py`、`tests/api/test_document_upload_architecture.py` | PR33 | `validate_celery_topology` 强制拒绝非空 `beat_schedule` + 单测反例 |
| 按优先级分锁的 `claim_pending_dispatch_ingest_outbox_batch` | 全局单锁统一准入 `claim_pending_ingest_outbox_unified` | `app/services/publication/mutations.py`、`app/services/ingestion/dispatcher.py`、`tests/integration/test_pr06_worker_recovery.py` | PR33 | 旧函数删除零引用 + 并发/过期租约/防饥饿单测 |
| `pg_dispatcher.py` 与 `celery_app.py` 顶层重依赖导入（`ingest_tasks`、`worker_runner`、`qdrant_session`） | `app/services/runtime_clients.py` + `celery_app.send_task(...)` | `app/tasks/pg_dispatcher.py`、`app/tasks/celery_app.py` | PR33 | 独立子进程导入断言零解析模块 + `VmRSS < 150 MiB` |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR33-AC01 | 独立 Python 子进程执行 `import app.tasks.pg_dispatcher`、`STATUS_SWITCH` 与 `DELETE_VERSION` 投递 | 冷导入与常规控制面零重型模块且 `VmRSS < 150 MiB`；`DELETE_VERSION` 惰性维护路径 `VmRSS < 240 MiB` 且严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide` | `tests/unit/test_pr33_three_process_convergence.py` 子进程实测 |
| PR33-AC02 | Guard-Channel 准入矩阵（`C=4, R=1` 与 `C=1, R=1`） | 纯 P1 突发认领 4/4；纯 P2 最多认领 3/4、新 P1 立即获第 4 槽；未过期 `RUNNING` 占槽、过期 `RUNNING` 不死锁；`C=1, R=1` 自动钳制 `effective_R=0` 放行 1 个 P2 | `tests/unit/test_pr33_three_process_convergence.py` 与 `test_pr06_worker_recovery.py` |
| PR33-AC03 | P1 持续饱和且 P2 队龄超过 `p2_starvation_age_seconds` | 在不突破 `N2 <= C - R` 前提下，老化 P2 优先获得 1 个共享槽，避免永久饥饿；终态/重试事务发出 `pg_notify` | `tests/unit/test_pr33_three_process_convergence.py` |
| PR33-AC04 | 周期调度器（空闲/有待回填/满载退让/PG 单权威重启与多副本不重发/Broker 异常与 `CancelledError` 回滚/有界停机） | 无回填目标时零派发；有目标且有 P2 槽时派发 1 次并透传 `(binding_id, dispatch_token)`；PG `(1802, 2)` 唯一权威确保重启/多副本无双发脑裂；退让满 300s 后借用空闲 P1 槽且永不突破 `N1+N2<=C`；`send_task` 抛错或 `CancelledError` 原子撤销 PG 周期锁与槽位租约；`SIGTERM` 有界退出 | `tests/unit/test_pr33_three_process_convergence.py` |
| PR33-AC05 | 静态门禁与定向回归测试 | `ruff check`/`format`、`lint-imports` 8/8、`deptry` 0、`mypy app` 0，全量受影响定向单测与集成契约测试全绿 | 静态与单测执行日志 |
| PR33-AC06 | 实盘 `ragpro_pr25` 切换至 3 容器拓扑并跑混合负载对照 | 常驻容器 7 个（4 底座 + `api`/`worker`/`pg-dispatcher`），`probe-queues` 三队列全 `ok`，`pg_dispatcher --once` 退出 0，实测空闲内存与进程数对照显著下降，6 篇 P2 并发期间新 P1 立即获得执行槽且全部 `SUCCEEDED` | `ragpro_pr25` 实测数据与日志 |
| PR33-AC07 | 切换清单零引用核查与反例验证 | 生产代码与 Compose 零残留已退役服务/配置/旧函数；恢复非空 `beat_schedule` 时 `validate_celery_topology` 立即报错拦截 | `rg` 检查输出与拓扑反例测试 |

## 验证入口

- 静态门禁：`uv run --no-sync ruff check ...`、`ruff format --check ...`、`uv run --no-sync lint-imports`、`uv run --no-sync deptry .`、`uv run --no-sync mypy app`。
- 定向测试：`tests/unit/test_pr33_three_process_convergence.py`、`tests/unit/test_pr02_runtime_contracts.py`、`tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`、`tests/unit/test_stage1_audit_fixes.py`、`tests/unit/test_stage3_runtime_fixes.py`、`tests/api/test_document_upload_architecture.py`、`tests/api/test_pr25_gateway_runtime_perf.py`、`tests/unit/test_pr25_ingest_publish_perf.py`、`tests/integration/test_pr06_worker_recovery.py`。
- 实盘验证：`ragpro_pr25` 三容器切换、`docker stats --no-stream`、cgroup working-set、`scripts/pr02_runtime.py probe-queues`、`python -m app.tasks.pg_dispatcher --once` 与 6 P2 + 1 P1 混合负载实测。

## 失败恢复与兼容

- 无数据库 schema 迁移（保持 `0016_pr25_perf_indexes`），无存量数据库表结构变更。
- **Broker 消息版本切换协议（`ingest_dispatch/v2` → `ingest_dispatch/v3`）**：
  - `v3` 新增强制受控字段 `dispatch_token`，新 Worker 会显式拒绝缺少 `dispatch_token` 的 `v2` 消息（抛 `ValueError`，不污染 `kb_ingest_runs` 状态）。
  - **无损升级切换步骤**：先停止旧 `pg-dispatcher` / `beat` 停止新派发，等待现有 `worker-p1`/`worker-p2` 排空已入队 `v2` 消息（或对残余未消费 `v2` 消息直接重启切换）；随后执行 `docker compose up -d --remove-orphans` 同步拉起新 `worker` 与新 `pg-dispatcher`。若切换瞬间存在零星残留 `v2` 消息被新 Worker 拒收，对应任务在 PG 中仍保持 `QUEUED`，`reconcile_ingest_runs` 将在 `stale_timeout_seconds`（默认 60s）后自动重新入队并由新 `pg-dispatcher` 以 `v3` 格式补投完成，零数据丢失。
  - **回退步骤**：停止新 `pg-dispatcher` 待在途 `v3` 任务排空后，切回前提交并执行 `docker compose up -d --remove-orphans` 恢复原容器拓扑，残留未执行 `QUEUED` 任务同样由对账补投恢复。
- 多副本扩缩容：横向扩容执行 `docker compose up -d --scale worker=N`，并按需调大 `KB_INGEST_TOTAL_SLOTS`（`N * 单容器并发`）；企业多节点集群如需物理隔离，可按队列覆盖 `-Q p1_fasttrack` / `-Q p2_bulk,maintenance` 独立启动同镜像 Worker 容器。

## 范围边界与后续

- 本 PR 聚焦单机默认三容器收敛与 PG 统一 Guard-Channel 准入，不引入基于文档页数/OCR 成本预测的动态 SITA 调度器。
- 多副本 `--scale worker=N` 场景下的自动槽位发现（免手动同步 `KB_INGEST_TOTAL_SLOTS`）留待后续多节点容量演进按需评估。

---

## PR 证据表（复制到实际 PR）

验证基线提交：`5585e7c897081131d130e92cf2881018a98058f8`（Tree：`3f65b1acf41c1178b5376bc73a0e71bad1cc1655`），数据库：`PostgreSQL 19.0`，队列：`Redis 7.4.12`；所有证据日志均生成于该提交之后且文件头记录上述提交与树哈希。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR33-AC01 | `app/services/runtime_clients.py`、`app/services/publication/delivery.py`、`app/tasks/celery_app.py`、`app/tasks/pg_dispatcher.py`、`app/{integrations,pipelines,services/releases,services/vocabulary}/__init__.py` | `test_pr33_three_process_convergence.py`（冷导入 + `STATUS_SWITCH` + `DELETE_VERSION` 子进程）与实盘 `ragpro_pr25-pg-dispatcher-1` | 冷导入与常规控制面零重型模块（`present=[]`、`VmRSS < 150 MiB`）；开启 `MODEL_GATEWAY` + `QDRANT` 投递 `STATUS_SWITCH` 无 `NameError` 且零加载 `qdrant_client`/`numpy`/`model_gateway`；`DELETE_VERSION` 惰性维护路径 `VmRSS < 240 MiB` 且严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide`；实盘 `pg-dispatcher` 空闲 working-set **`109.6 MiB`**（`VmRSS=109.6 MiB`，较旧 `342.5 MiB` 降 `68.0%`） | PASS | 无 |
| PR33-AC02 | `app/services/publication/mutations.py`、`app/services/ingestion/{dispatcher,transitions}.py`、`app/services/releases/{backfill_lease,evolution}.py`、`app/tasks/ingest_tasks.py` | `test_pr33_three_process_convergence.py` 与真 PG19 `test_pr06_worker_recovery.py`（`12 passed`） | 单 SQL `UNION ALL` 快照 + `TZ=UTC` 上海 epoch 转换 + `claim_run` 锁后实时钟凭证围栏（真 PG19 实测等锁跨 2s TTL 拒绝旧 token，`RUNNING<=1`）；`C=1` 满载 `orphan_gc` 退让超时不超发且入库/回填让渡 1 槽；旁路任务强制非空凭证、固定 `side_lease:orphan_gc` 键与任务/业务对象归属校验、`claim_side_task_execution_lease` 一次性兑换 35 字符 `ex:<32hex>`（符合 `VARCHAR(36)`），真 PG19 并发双 Worker 仅执行 1 次，续租异常与阻塞跨 TTL 均由看门狗在硬截止处取消业务协程，过期结算返回 `False`；NULL 租约经 `reclaim_corrupted_unbuilt_run` 集中回收并审计 | PASS | 无 |
| PR33-AC03 | `app/services/publication/mutations.py`、`app/services/ingestion/{mutations,transitions}.py`、`app/services/releases/evolution.py` | `test_pr33_three_process_convergence.py` 与真 PG19 `LISTEN loom_ingest_outbox` 实测 | 已有活跃 P2 时老化仍生效、`0` 阈值与 >10 分钟长任务跨租户公平轮转通过；覆盖全部有效占用退出事务（含 `QUEUED` 取消/取代、旧代际 `reschedule_stale_generation_runs_in_tx` 取代、`IN_FLIGHT` 失败回退、回填页完成同事务内 `notify_ingest_slot_freed_in_tx`） | PASS | 无 |
| PR33-AC04 | `app/tasks/pg_dispatcher.py`、`app/services/publication/{mutations,delivery}.py`、`app/services/releases/{queries,backfill_lease,evolution}.py`、`app/tasks/ingest_tasks.py` | `test_pr33_three_process_convergence.py`、真 PG19 `test_pr06_worker_recovery.py` 与实盘 `--once` / `SIGTERM` | 孤儿清理与回填周期认领融合为单事务 `(1802, 1)->(1802, 2)`（彻底消除两步跨事务窗口，A 暂停后 B 完成时 A 恢复零投递）；`commit_periodic_cadence_in_pg` 锁后 `IN_FLIGHT` 与 `locked_until > now` 围栏 + `cycle_id` 联动恢复封口（真 PG19 实测提交前崩溃恢复仅执行 1 次且仅在 3600s 后开启下周期）；非退让满上限的 `orphan_gc` 重试严守共享 P2 预算绝不提前借 P1 保留槽；回填强制 `(binding_id, dispatch_token)` 零无凭证兜底；单事务批量取消回滚连续 6 次取消保持 `retry_count == 0` 且中途失败整批回滚，周期异常回滚统一单事务；`BoundedSemaphore(16)` 严守存活 Broker 守护线程 `<= 16` + 统一停机截止时间（实盘 `SIGTERM` `1,031ms`、`--once` 退出 0） | PASS | 无 |
| PR33-AC05 | 全量受影响模块与测试（34 个 Python 文件） | `ruff` / `lint-imports` / `deptry .` / `mypy app` + 定向 pytest + 真 PG19 `test_pr06_worker_recovery.py`（日志绑定 `5585e7c`） | `ruff check`/`format` 34 文件全过、`lint-imports` 8/8（278 文件 1804 依赖）、`deptry` 0、`mypy app` 183 文件 0 错；`test_pr33_three_process_convergence.py` + `test_architecture_constraints.py` + `test_cutover.py` **`108 passed`**，PR33 涉及共享测试节点 **`11 passed`**（含 `test_pr23` 回填迁移用例，合计 `119 passed`）；真 PG19 + Redis 7.4.12 + RustFS `test_pr06_worker_recovery.py` **`12 passed`**（`-v` 全节点通过） | PASS | 未运行全量 `pytest`（按 `AGENTS.md` 风险定向验证） |
| PR33-AC06 | `docker-compose.yml`、`docker-compose.dev.yml`、`ragpro_pr25` | `docker compose -p ragpro_pr25`、`docker stats`、`probe-queues` 与 6 P2（`/v1/documents/upload` `batch_uid`）+ 1 P1 + 8 并发 `/v1/retrieve`（日志绑定 `5585e7c`） | 实盘 7 容器（`api` 339.5 + `worker` 297.0 + `pg-dispatcher` 109.6 = **`746.1 MiB`**，较旧 6 容器 `2,103.7 MiB` 降 `1,357.6 MiB / -64.53%`，Python 进程 `11 -> 4`）；`probe-queues` 3/3 `ok`；混合负载 `max_active_p2=3`、`max_active_p1=1`、`max_active_total=4`、`p2_running_at_p1_claim=3`、`p2_waiting_at_p1_claim=3`、`p1_queue_wait_ms=734.19ms`、`p1_e2e_s=2.094s`、`p1_finished_before_all_p2=true`，7/7 `SUCCEEDED`，8/8 `/v1/retrieve` HTTP 200（每条 5 条有效证据，`max 1,440.13ms`） | PASS | 无 |
| PR33-AC07 | 删除与切换清单 | `rg` 核查 + `test_pr33_three_process_convergence.py` + `test_pr02_runtime_contracts.py` | 旧四服务/四配置/旧按优先级分锁函数、Redis 周期双后端分支、旁路与回填无凭证兜底、零调用释放与旧两步周期认领函数（`release_backfill_dispatch_slot`、`claim_periodic_cadence_in_pg`、`release_periodic_cadence_in_pg`）及 `run_periodic_scheduler_tick` 废弃参数均已清除；`REFACTOR_PLAN` / `PR06` / `PR02` / `PR33` 同步收口；`ingest_dispatch/v2` 拒收且 `v3` 升级排空与补投恢复已验证；恢复非空 `beat_schedule` 时 `validate_celery_topology` 立即报错拦截 | PASS | 无 |

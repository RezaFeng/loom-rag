# PR33 单机三容器运行时收敛、轻量控制面与重任务 Guard-Channel 准入控制

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 依赖 PR02、PR06、PR17、PR18、PR25、PR32。

设计依据：[PR18 批量受理与弹性调度](PR18-bulk-scheduling.md)（要求“比较共享消费与保留 P1 消费者”）、[多进程运行清单](../RUNTIME_MANIFEST.md) 与 Codex 独立架构复盘（`ZERO_AMBIGUITY_APPROVED` 极简零自造轮子冻结规范）。保持 `alembic current == 0016_pr25_perf_indexes`、`kb_qos_policies` 表、三条逻辑队列（`p1_fasttrack`、`p2_bulk`、`maintenance`）与现有 5 个 Celery 任务名不变；零新增表、零数据库迁移、零自定义调度状态机、零持久化调度游标。

## 问题与方案

当前默认部署运行 6 个同镜像 Python 容器（`api`、`worker-p1`、`worker-p2`、`worker-maintenance`、`beat`、`pg-dispatcher`），存在四类已实证的资源与排队缺陷：

1. **静态分池浪费与双倍常驻内存**：6 个 Python 容器空闲合计占用 **2,103.7 MiB**（约为 PG + Redis + Qdrant + RustFS 合计 315 MiB 的 6.7 倍），且 `worker-p1`/`worker-p2` 均配置 `--autoscale=16,2`，空闲即常驻 11 个 Python 进程。当前 P1/P2 仅按 `batch_uid is not None` 区分业务优先级（非按任务耗时的 SITA），静态拆分两个 Worker 容器在纯 P1 或纯 P2 突发时造成 50% 槽位闲置。
2. **低频后台进程重复且加载重型解析栈**：`worker-maintenance`（295.4 MiB）仅执行每小时 1 次的孤儿清理与探针；`beat`（250.9 MiB）仅配置 2 个定时项（10s 回填、3600s 孤儿清理），带本地 `celerybeat-schedule` 状态文件无法多副本高可用；且 `celery_app.py` 与 `pg_dispatcher.py` 顶层导入了 `qdrant_session`、`worker_runner` 与 `ingest_tasks`，导致非解析进程加载整套 `haystack`、`polars`、`numpy`、`decoders`（实测 `pg_dispatcher` 单独导入即占 ~328.7 MiB）。
3. **PG 派发准入仅统计 Broker 积压且按优先级分锁**：`claim_pending_dispatch_ingest_outbox_batch` 按 `priority` 分别加锁、仅统计 `run_status == QUEUED`（任务转为 `RUNNING` 即退出计数），无法约束统一执行池的重任务并发上限，且未对连续 P1 下的 P2 重任务（入库与回填）提供防饥饿让行机制。
4. **空闲回填噪声与槽位释放补投空窗**：旧 `beat` 每 10 秒盲发 `loom_rag.releases.backfill`（即使 `kb_bindings.backfill_generation` 全为空）；任务完成释放槽位时未通过 `pg_notify` 立即唤醒 `pg-dispatcher`，易引入轮询空窗。

**收敛方案（干净切口，零自造轮子，全部复用原生 PG 与 Celery 原语）**：
- **3 个 Python 容器默认拓扑**：`api`（纯无状态在线检索与管理）+ `worker`（单一统一 Celery prefork Worker，消费 `p1_fasttrack,p2_bulk,maintenance`，默认 `--autoscale=4,1`，`worker_prefetch_multiplier=1`，原生支持 `--scale worker=N`）+ `pg-dispatcher`（轻量异步控制面，吸收空闲探测回填提示与整点 GC 尽力触发并彻底退役 `beat`、`worker-p1`、`worker-p2`、`worker-maintenance`）。多节点集群如需硬物理执行隔离，仍可通过同镜像覆盖 `-Q` 独立部署专属消费者。
- **控制面零解析依赖与有界 Broker I/O**：将 `WorkerClientPool` 抽离至轻量懒加载模块 [runtime_clients.py](../../app/services/runtime_clients.py)，移除 `celery_app.py` 顶层 `qdrant_session` 导入，让 [pg_dispatcher.py](../../app/tasks/pg_dispatcher.py) 通过 `BoundedSemaphore(16)` 有界守护线程与显式连接/读写超时调用 `celery_app.send_task(...)`，严禁导入 `ingest_tasks` 或 `worker_runner`。
- **重任务统一 Guard-Channel 准入与跨 TTL 围栏**：在 [admission.py](../../app/services/ingestion/admission.py) 与 [mutations.py](../../app/services/publication/mutations.py) 以全局唯一容量锁 `pg_advisory_xact_lock(1802, 1)`、`READ COMMITTED` 隔离级别与锁后单次 PG 时钟 `SELECT clock_timestamp()` 统计重任务有效占槽 `(N1, N2)`（活跃 `KbIngestRun` + 运行中 `KbBinding` 回填），严格执行 `N1 + N2 <= C`、`N2 <= C - R`（默认 `C=4, R=1`，`R` 自动钳制在 `[0, C-1]`），使 P2 重任务最多占用 `C - R` 个有效准入槽、为 P1 保留至少 `R` 个重任务准入名额；入库派发保留原有原生 SQL `ROW_NUMBER() OVER (PARTITION BY tenant_id ORDER BY id) + MAX(update_time)` 与 `FOR UPDATE OF KbOutboxEvent SKIP LOCKED`（零持久化调度游标），存在老化回填时通过两级预算让行（`ingest_budget = F - 1`、`p2_ingest_budget = F2 - 1`，冷却期内维持让行）防止持续入库下回填饥饿；`R == 0` 时基于现有业务时间戳提供零新增状态的尽力公平让行（明确不承诺跨任务类型、跨重启的严格数学 1:1 交替）；Broker 入库消息升级为 `ingest_dispatch/v3` 固定 9 字段强制携带 `dispatch_token`，覆盖入库派发认领、派发回执批结算、Worker `claim_run`、Worker `renew_lease_and_progress`、回填首次认领与回填页首续租的统一 `(1802, 1)` + 锁后 PG 时钟跨 TTL 防复活围栏；纯释放终态/取消/失败事务免取 `(1802, 1)` 并在同一事务发送 `pg_notify('loom_ingest_outbox', ...)`。
- **原生轻量辅助任务与无两阶段预留回填**：`kb_outbox_events` 回归纯粹业务发件箱（零 `SIDE_TASK_LEASE`、零 `periodic_cadence:*`、零 `scheduler_cursor:*`）。
  - **代际回填**：`start_generation_backfill` 与单页写回事务同事务 `pg_notify`；`pg-dispatcher` 仅在存在可认领绑定且 `F2 > 0` 时按 10s 轻量冷却发送无参 `TASK_BACKFILL` 提示（空闲零消息）；Worker 端 `run_backfill_batch()` 在 `(1802, 1)` + 锁后 PG 时钟下二次核验全局 `allow_bulk`、统一回填可认领谓词与 `F2 > 0` 后以 `FOR UPDATE SKIP LOCKED` 原子认领；页首续租、页内受保护写入、页末提交及异常回写全部在 `KbBinding FOR UPDATE` 后使用锁后 PG 时钟校验 `claim` 与 `lease_until > T_epoch`。
  - **每小时孤儿清理（`orphan_gc`）**：按 UTC 整点小时桶（固定 `ORPHAN_GC_INTERVAL_SECONDS = 3600`）尽力触发（Redis 启用时提供跨副本投递抑制，未启用时提供进程内抑制，允许故障导致单小时漏投或重复并由下一小时幂等恢复）；Worker 端通过独立非池化直连 `asyncpg.connect(dsn, timeout=5.0, command_timeout=60.0)` 获取 PostgreSQL 原生会话咨询锁 `pg_try_advisory_lock(1802, 3)` 并在嵌套 `finally` 中显式解锁与物理断连，进程崩溃由 PG 内核自动释放锁。
  - **词库候选抽取（`lexicon`）**：保持发布后 best-effort `apply_async(..., queue=QUEUE_P2_BULK, retry=False)` 语义，幂等写入待审词池，不占用重任务准入锁。

## 用户故事

1. 单机离线内网部署操作员执行 `docker compose up -d` 后，常驻容器从 10 个降至 7 个（4 个底座 + `api`/`worker`/`pg-dispatcher` 3 个 Python 容器），空闲内存降低 ~1 GiB，且 `probe-queues` 三条队列全部就绪。
2. 知识管理员同时批量导入 6 篇大文档并单独上传 1 篇紧急文档时，`pg-dispatcher` 将 P2 重任务在途准入限制在 `C - R = 3` 槽，为 P1 保留至少 `R = 1` 个重任务准入名额；而在无 P2 任务时连续上传 4 篇 P1 可瞬间吃满全部 4 槽（100% 利用率）。
3. 运维人员重启或多副本运行 `pg-dispatcher` 时，空闲无待回填代际零 Celery 噪声，有待回填时按共享 P2 容量与老化让行推进，每小时孤儿清理通过 PG 原生会话锁保证单实例并发互斥且崩溃自动解锁。

## 实现决策与架构约束

- **领域与分层归属（严格遵守单域表写入权与 8 条 `import-linter` 契约）**：
  - [runtime_clients.py](../../app/services/runtime_clients.py)：纯懒加载客户端池单写点，供 `worker_runner`、`ingest_tasks` 与 `pg_dispatcher` 共享。
  - [admission.py](../../app/services/ingestion/admission.py)：纯叶子服务模块，沉淀 `(1802, 1)` 锁后 PG 时钟读取、单条 SQL `UNION ALL` 重任务占槽统计 `get_heavy_slot_occupancy`、统一回填可认领谓词 `build_claimable_backfill_conditions` 与容量预算公式 `compute_heavy_slot_budgets`（零跨域写表）。
  - [mutations.py](../../app/services/publication/mutations.py)：独占写 `kb_outbox_events` 等本域表，提供 `claim_pending_ingest_outbox_unified`（含回填两级预算让行与 `R == 0` 尽力公平）、`settle_ingest_dispatch_claims_batch`（`(1802, 1)` + 锁后 PG 时钟围栏）、`verify_ingest_dispatch_admission_in_tx`、`promote_inflight_ingest_dispatch_in_tx` 与 `notify_ingest_slot_freed_in_tx`。
  - [transitions.py](../../app/services/ingestion/transitions.py)：独占写 `kb_ingest_runs`，在 `claim_run` 与 `renew_lease_and_progress` 内均获取 `(1802, 1)` 并以锁后 PG 时钟校验租约/派发凭证。
  - [queries.py](../../app/services/releases/queries.py) 与 [evolution.py](../../app/services/releases/evolution.py)：`queries.py` 复用统一回填可认领谓词提供轻量只读探测 `has_claimable_backfill_binding`；`evolution.py` 在 `run_backfill_batch` 首次认领与页首续租取 `(1802, 1)` + 锁后 PG 时钟，页内/页末/异常回写统一在 `KbBinding FOR UPDATE` 后用锁后 PG 时钟校验 `claim` 与 `lease_until > T_epoch`。
  - [delivery.py](../../app/services/publication/delivery.py)：所有通用业务发件箱投递入口仅排除 `DISPATCH_INGEST`。
  - [celery_app.py](../../app/tasks/celery_app.py)：保留三队列与 5 个任务名，清空 `beat_schedule`，保留静态 `PERIODIC_SCHEDULER_SPECS`（仅含 `reconcile-orphan-objects-3600s`）与常量 `ORPHAN_GC_INTERVAL_SECONDS = 3600`、`BACKFILL_HINT_COOLDOWN_SECONDS = 10`。
  - [pg_dispatcher.py](../../app/tasks/pg_dispatcher.py)：独立轻量异步控制面，承担 `LISTEN/NOTIFY` 入库派发、通用 Outbox 投递、对账与轻量背景提示（回填无参提示 + 每小时 GC 尽力触发），所有 Broker 投递与停机均施加有界超时，严禁加载解析栈。
  - [ingest_tasks.py](../../app/tasks/ingest_tasks.py)：薄 Celery 入口；词库保持发布后 best-effort `apply_async`；回填保持无参 `backfill_generation_task`；孤儿清理采用独立非池化 `asyncpg` 直连获取 `pg_try_advisory_lock(1802, 3)` 并嵌套 `finally` 解锁断连。
- **两档内存预算（`pg-dispatcher`）**：
  - **常规控制面档（`< 150 MiB VmRSS`）**：冷导入、`LISTEN/NOTIFY`、`DISPATCH_INGEST`、`WEBHOOK_NOTIFY`、`STATUS_SWITCH`、对账与背景提示；零导入 `qdrant_client`/`numpy`/`haystack`/`polars`/`app.documents.decoders`/`office_oxide`。
  - **惰性维护投递档（`< 240 MiB VmRSS`）**：仅当存在 `DELETE_VERSION` / `UPDATE_TAGS` / `UPSERT_INDEX` 重试事件时按需惰性加载 `qdrant_client`/`numpy`/`RustFSClient`，仍严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide`。
- **共享池能力边界与不变量**：
  - `C = max(1, total_slots)`，`R = min(max(0, reserved_p1_slots), C - 1)`，`F = max(0, C - N1 - N2)`，`F2 = min(F, max(0, C - R - N2))`（`allow_bulk=False` 时 `F2 = 0`，但已持有有效租约的任务可正常续租完成）。
  - 统一回填可认领谓词：`is_deleted == 0 AND backfill_generation IS NOT NULL AND 租户未 pause_bulk AND ((status == 'queued' AND COALESCE(retry_at, 0) <= T_epoch) OR (status == 'running' AND (lease_until IS NULL OR lease_until <= T_epoch)))`，与占槽谓词（`status == 'running' AND lease_until IS NOT NULL AND lease_until > T_epoch`）严格互补。
  - 触发回填让行时，`yield_backfill = 1` 同时扣减总入库预算 `ingest_budget = F - 1` 与 P2 预算 `p2_ingest_budget = F2 - 1`（即使回填提示处于 10s 冷却期内仍维持让行，防 P1/P2 入库抢走让行槽位）。
  - Guard-Channel 保证重任务（`ingest` 与 `backfill`）数据库准入容量不变量；辅助任务（`lexicon` 与每小时 `orphan_gc`）为 best-effort 轻量执行，共享池本身不承诺在极端辅助任务瞬时并发时的硬物理进程抢占。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| Compose 服务 `worker-p1`、`worker-p2`、`worker-maintenance`、`beat` | Compose 服务 `worker` + `pg-dispatcher` | `docker-compose.yml`、`docker-compose.dev.yml`、`docs/RUNTIME_MANIFEST.md`、`scripts/benchmarks/pr32_stage2_eval.py`、`tests/api/test_pr25_gateway_runtime_perf.py` | PR33 | `rg` 零残留 + Compose YAML 断言 + 实盘 7 容器验活 |
| 配置项 `CELERY_P1_AUTOSCALE`、`CELERY_P2_AUTOSCALE`、`KB_DISPATCH_P1_IN_FLIGHT`、`KB_DISPATCH_P2_IN_FLIGHT` | `CELERY_WORKER_AUTOSCALE`、`KB_INGEST_TOTAL_SLOTS`、`KB_INGEST_RESERVED_P1_SLOTS`、`KB_INGEST_P2_STARVATION_AGE_SECONDS` | `app/core/config.py`、`docker-compose.yml`、`.env.compose.example`、`app/services/ingestion/dispatcher.py`、`app/tasks/ingest_tasks.py`、`tests/` | PR33 | `rg` 零残留 + `test_pr33_three_process_convergence.py` 静态校验 |
| `celery_app.conf.beat_schedule` 非空调度项 | `PERIODIC_SCHEDULER_SPECS` + `pg_dispatcher.run_periodic_hints_tick` | `app/tasks/celery_app.py`、`app/tasks/pg_dispatcher.py`、`tests/unit/test_pr02_runtime_contracts.py`、`tests/unit/test_stage1_audit_fixes.py`、`tests/unit/test_stage3_runtime_fixes.py`、`tests/api/test_document_upload_architecture.py` | PR33 | `validate_celery_topology` 强制拒绝非空 `beat_schedule` + 单测反例 |
| 按优先级分锁的 `claim_pending_dispatch_ingest_outbox_batch` 与旧单条 `settle_ingest_dispatch_claim` | `claim_pending_ingest_outbox_unified` + `settle_ingest_dispatch_claims_batch` + `admission.py` | `app/services/publication/mutations.py`、`app/services/ingestion/dispatcher.py`、`tests/integration/test_pr06_worker_recovery.py` | PR33 | 旧函数删除零引用 + 并发/过期租约/防饥饿单测 |
| `pg_dispatcher.py` 与 `celery_app.py` 顶层重依赖导入（`ingest_tasks`、`worker_runner`、`qdrant_session`） | `app/services/runtime_clients.py` + `celery_app.send_task(...)` | `app/tasks/pg_dispatcher.py`、`app/tasks/celery_app.py` | PR33 | 独立子进程导入断言零解析模块 + `VmRSS < 150 MiB` |
| PR33 中间轮次引入的自造旁路/周期轮子（`SIDE_TASK_LEASE`、`backfill_lease.py`、`periodic_cadence:*`、`(1802, 2)`、`KB_SCHEDULER_*`） | 原生 PG `(1802, 1)` + `pg_try_advisory_lock(1802, 3)` + 无参 `TASK_BACKFILL` 提示 + best-effort `lexicon` | 全仓源码、Compose、配置与测试 | PR33 | `rg` 零残留 + `OutboxEventType` 与文件缺失断言 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR33-AC01 | 独立 Python 子进程执行 `import app.tasks.pg_dispatcher`、`STATUS_SWITCH` 与 `DELETE_VERSION` 投递 | 冷导入与常规控制面零重型模块且 `VmRSS < 150 MiB`；`DELETE_VERSION` 惰性维护路径 `VmRSS < 240 MiB` 且严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide` | `tests/unit/test_pr33_three_process_convergence.py` 子进程实测 |
| PR33-AC02 | 重任务 Guard-Channel 准入、回填占槽与跨 TTL 围栏矩阵（`C=4, R=1` 与 `C=1, R=1`） | 纯 P1 突发认领 4/4；纯 P2 最多认领 3/4；运行中未过期 `KbBinding` 计入 `N2`；过期或 `lease_until IS NULL` 的 `KbBinding(running)` 与 `KbIngestRun(RUNNING)` 不死锁且可恢复；`claim_run`、`renew_lease_and_progress`、`settle_ingest_dispatch_claims_batch`、回填认领与回填页首续租在 `(1802, 1)` + 锁后 PG 时钟下拒绝跨 TTL 复活与迟到回执；`C=1, R=1` 自动钳制 `R=0` | `tests/unit/test_pr33_three_process_convergence.py` 与真 PG19 `test_pr06_worker_recovery.py` |
| PR33-AC03 | 持续 P1、老化 P2 入库与老化回填三方竞争，以及 `R == 0` 尽力公平与释放 `pg_notify` | 老化回填触发 `yield_backfill = 1` 同时扣减 `ingest_budget = F - 1` 与 `p2_ingest_budget = F2 - 1`（冷却期内维持让行，P1 不抢槽）；`R == 0`（含 `C == 1`）按现有业务时间戳尽力交替不互饿；全部重任务释放事务同事务发出 `pg_notify` | `tests/unit/test_pr33_three_process_convergence.py` 与真 PG19 `LISTEN` 实测 |
| PR33-AC04 | 轻量背景提示、GC 会话互斥与有界退出 | 无可认领回填或 `F2 == 0` 时零 `TASK_BACKFILL` 投递；有目标且 `F2 > 0` 时发送无参 `TASK_BACKFILL` 提示并受 10s 冷却约束；GC 按 UTC 整点桶尽力触发且 Worker 通过独立非池化 `asyncpg` 拿 `pg_try_advisory_lock(1802, 3)` 并发互斥、嵌套 `finally` 解锁并物理断连；`BoundedSemaphore(16)` 限制 Broker 守护线程且 `SIGTERM` 有界退出 | `tests/unit/test_pr33_three_process_convergence.py` 与真 PG19 `test_pr06_worker_recovery.py` |
| PR33-AC05 | 静态门禁与跨 PR 定向回归测试 | `ruff check`/`format`、`lint-imports` 8/8、`deptry` 0、`mypy app` 0，`test_architecture_constraints.py`、`test_cutover.py` 与 `PR02/PR06/PR09/PR13/PR21/PR23/PR33` 定向回归全绿 | 静态与定向测试执行日志 |
| PR33-AC06 | 实盘 `ragpro_pr25` 三容器拓扑与混合负载实测 | 常驻容器 7 个（4 底座 + `api`/`worker`/`pg-dispatcher`），`probe-queues` 三队列全 `ok`，`pg_dispatcher --once` 退出 0，实测空闲内存与进程数显著下降；6 篇 P2 + 1 篇 P1 混合负载满足重任务 `max_active_p2 <= 3`、7/7 `SUCCEEDED`、并发 `/v1/retrieve` 全 200，同时如实记录数据库准入保证与实测 P1 排队延迟 | `ragpro_pr25` 实测数据与日志 |
| PR33-AC07 | 退役清单零引用核查与反例验证 | 生产代码、Compose 与配置零残留已退役服务/配置/自造轮子符号；恢复非空 `beat_schedule` 时 `validate_celery_topology` 立即报错拦截 | `rg` 检查输出与拓扑反例测试 |

## 验证入口

- 静态门禁：`uv run --no-sync ruff check ...`、`ruff format --check ...`、`uv run --no-sync lint-imports`、`uv run --no-sync deptry .`、`uv run --no-sync mypy app`。
- 定向单测：`tests/unit/test_architecture_constraints.py`、`tests/unit/test_cutover.py`、`tests/unit/test_pr02_runtime_contracts.py`、`tests/unit/test_stage1_audit_fixes.py`、`tests/unit/test_stage3_runtime_fixes.py`、`tests/unit/test_pr25_ingest_publish_perf.py`、`tests/unit/test_pr33_three_process_convergence.py`。
- 定向集成与 API 回归：`tests/integration/test_pr06_worker_recovery.py`、`tests/integration/test_pr09_retrieval_releases.py`、`tests/integration/test_pr13_release_rehearsal.py`、`tests/integration/test_pr21_qdrant.py`、`tests/api/test_pr23_qdrant_single_engine.py`、`tests/api/test_document_upload_architecture.py`、`tests/api/test_pr25_gateway_runtime_perf.py`。
- 实盘验证：`ragpro_pr25` 三容器切换、`docker stats --no-stream`、cgroup working-set、`scripts/pr02_runtime.py probe-queues`、`python -m app.tasks.pg_dispatcher --once`、`SIGTERM` 有界退出与 6 P2 + 1 P1 + 8 `/v1/retrieve` 混合负载实测。

## 失败恢复与兼容

- 无数据库 schema 迁移（保持 `0016_pr25_perf_indexes`），无存量数据库表结构变更。
- **Broker 消息版本切换协议（`ingest_dispatch/v2` → `ingest_dispatch/v3`）**：
  - `v3` 新增强制受控字段 `dispatch_token`，新 Worker 会显式拒绝缺少 `dispatch_token` 的 `v2` 消息（抛 `ValueError`，不污染 `kb_ingest_runs` 状态）。
  - **无损升级切换步骤**：先停止旧 `pg-dispatcher` / `beat` 停止新派发，等待现有 `worker-p1`/`worker-p2` 排空已入队 `v2` 消息；随后执行 `docker compose up -d --remove-orphans` 同步拉起新 `worker` 与新 `pg-dispatcher`。若切换瞬间存在零星残留 `v2` 消息被新 Worker 拒收，对应任务在 PG 中仍保持 `QUEUED`，`reconcile_ingest_runs` 将在 `stale_timeout_seconds`（默认 60s）后自动重新入队并由新 `pg-dispatcher` 以 `v3` 格式补投完成，零数据丢失。
  - **回退步骤**：停止新 `pg-dispatcher` 待在途 `v3` 任务排空后，切回前提交并执行 `docker compose up -d --remove-orphans` 恢复原容器拓扑，残留未执行 `QUEUED` 任务同样由对账补投恢复。
- 多副本扩缩容：横向扩容执行 `docker compose up -d --scale worker=N`，并按需调大 `KB_INGEST_TOTAL_SLOTS`（`N * 单容器并发`）；企业多节点集群如需硬物理隔离，可按队列覆盖 `-Q p1_fasttrack` / `-Q p2_bulk,maintenance` 独立启动同镜像 Worker 容器。

## 范围边界与后续

- 本 PR 聚焦单机默认三容器收敛与重任务 PG Guard-Channel 准入，不引入基于文档页数/OCR 成本预测的动态 SITA 调度器，不自造持久化公平游标或旁路任务分布式状态机。
- 多副本 `--scale worker=N` 场景下的自动槽位发现留待后续多节点容量演进按需评估。

---

## PR 证据表（复制到实际 PR）

验证基线提交：`b4650bbdfc768ded03dbae0d05b386113fe82c5a`（Tree：`e60c259e326b9d0508b7ebd381ac42cbb72d13c1`），数据库：`PostgreSQL 19.0`（`alembic current == 0016_pr25_perf_indexes`），队列：`Redis 7.4.12`，向量引擎：`Qdrant v1.21.0`。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR33-AC01 | `app/services/runtime_clients.py`、`app/services/publication/delivery.py`、`app/tasks/celery_app.py`、`app/tasks/pg_dispatcher.py` | `test_pr33_three_process_convergence.py`（冷导入 + `STATUS_SWITCH` + `DELETE_VERSION` 子进程）与实盘 `ragpro_pr25-pg-dispatcher-1` | 冷导入与常规控制面零重型模块（`present=[]`、`VmRSS < 150 MiB`）；`STATUS_SWITCH` 零加载 `qdrant_client`/`numpy`；`DELETE_VERSION` 惰性维护 `VmRSS < 240 MiB` 且严格零导入 `haystack`/`polars`/`app.documents.decoders`/`office_oxide`；实盘 `pg-dispatcher` 空闲 working-set **`83.52 MiB`**（`VmRSS=104.30 MiB`，较旧 `342.5 MiB` 降 `75.6%`） | PASS | 无 |
| PR33-AC02 | `app/services/ingestion/{admission,transitions,dispatcher}.py`、`app/services/publication/mutations.py`、`app/services/releases/evolution.py` | `test_pr33_three_process_convergence.py` 与真 PG19 `test_pr06_worker_recovery.py`（`13 passed`） | `(1802, 1)` + 锁后 PG `clock_timestamp()` 统计重任务占槽（入库 + 运行中回填）；`C=4,R=1` 纯 P1 吃满 4/4、纯 P2 上限 3/4；`C=1,R=1` 自动钳制 `R=0`；`running` 且 `lease_until IS NULL` 或过期 `KbBinding` 不占槽且可恢复（与占槽严格互补）；真 PG19 双会话实测 `claim_run`、`renew_lease_and_progress`（全局锁与仅目标行 `FOR UPDATE` 锁等待跨 1s TTL 均拒收且原租约/心跳/阶段/检查点不变）、`settle_ingest_dispatch_claims_batch`（仅目标行 `ORDER BY id FOR UPDATE` 锁等待跨 1s TTL 下同 token 成功/失败回执均拒收、同批合法项正常结算）与回填页首 `_lock_claim(acquire_capacity_lock=True)` 等锁跨 TTL 均拒绝复活与迟到回执 | PASS | 无 |
| PR33-AC03 | `app/services/publication/mutations.py`、`app/services/ingestion/{admission,mutations,transitions}.py`、`app/services/releases/evolution.py` | `test_pr33_three_process_convergence.py` 与真 PG19 `test_pr06_worker_recovery.py` / `test_pr09_retrieval_releases.py` | 老化回填触发两级预算让行（`yield_backfill=1` 同时扣减 `ingest_budget=F-1` 与 `p2_ingest_budget=F2-1`，10s 冷却期内维持让行，P1/P2 入库均不抢槽）并由 `ingest_dispatch_loop` 立即触发回填无参提示；`R==0`（含 `C==1`）基于现有业务时间戳实现尽力交替公平（防 P1/P2 互饿）；全部重任务释放及回填启动/页末提交同事务发 `pg_notify('loom_ingest_outbox', ...)` | PASS | 无 |
| PR33-AC04 | `app/tasks/{pg_dispatcher,ingest_tasks,celery_app}.py`、`app/services/releases/{queries,evolution}.py` | `test_pr33_three_process_convergence.py`、真 PG19 `test_pr06_worker_recovery.py`、`test_pr09`、`test_pr21` 与实盘 `--once` / `SIGTERM` | 无可认领回填或租户 `pause_bulk` 时零 `TASK_BACKFILL` 投递；有目标且 `F2>0` 时按 10s 冷却发无参提示；`orphan_gc` 按 UTC 整点桶 `loom:sched:orphan_gc:{hour_bucket}` 尽力触发，Worker 通过独立非池化 `asyncpg.connect(timeout=5.0, command_timeout=60.0)` 拿 `pg_try_advisory_lock(1802, 3)` 并发互斥（真 PG19 实测第二实例立返 `skipped_locked`、嵌套 `finally` 解锁断连与异常断连后自动解锁）；`BoundedSemaphore(16)` 封顶 Broker 守护线程；实盘 `--once` 退出 0、`SIGTERM` `665 ms` 优雅退出 | PASS | 无 |
| PR33-AC05 | 全量受影响模块与测试 | `ruff check`/`format`、`lint-imports`、`deptry .`、`mypy app` + 定向单测/API + 真 PG19/Qdrant/RustFS 集成 | `ruff check`/`format` 全过、`lint-imports` 8/8（277 文件 1799 依赖）、`deptry .` 0、`mypy app` 182 文件 0 错；`test_pr33_three_process_convergence.py` **`9 passed`**、`test_settle_ingest_dispatch_claims_batch_pg_casts` **`1 passed`**（此前基线全组定向单测/API 合计 `112 passed` + `test_pr23_ac04_docpack_backfill` `1 passed`）；真 PG19 + Redis 7.4.12 + RustFS + Qdrant 集成：`test_pr06_worker_recovery.py` **`13 passed`**（含 P1-01/P1-02 双会话行锁跨 TTL 反例）、`test_pr09_ac04_ac05_ac06_ac08` **`1 passed`**、`test_pr21_qdrant.py` **`3 passed`** | PASS | 未运行全量 `pytest`（按 `AGENTS.md` 风险定向验证） |
| PR33-AC06 | `docker-compose.yml`、`docker-compose.dev.yml`、`ragpro_pr25` | `docker compose -p ragpro_pr25`、`docker stats`、`probe-queues`、`--once` 与 6 P2（`batch_uid`）+ 1 P1 + 8 并发 `/v1/retrieve` | 实盘 7 容器（`api` `326.6 MiB` + `worker` `296.7 MiB` + `pg-dispatcher` `83.52 MiB` = **`706.82 MiB`**，较旧 6 容器 `2,103.7 MiB` 降 `1,396.88 MiB / -66.40%`，Python 进程 `11 -> 4`）；`probe-queues` 3/3 `ok`（`topology_issues=[]`）；混合负载 `max_active_p2=3`、`max_active_p1=1`、`max_active_total=4`、`p2_running_at_p1_claim=2`、`p2_waiting_at_p1_claim=3`、`p1_queue_wait_ms=1,338.18ms`、`p1_e2e_s=1.985s`、`p1_finished_before_all_p2=true`、7/7 `SUCCEEDED`、8/8 `/v1/retrieve` HTTP 200（每条 >= 5 证据，`max 1,765.13ms`） | PASS | 无 |
| PR33-AC07 | 删除与切换清单 | `rg` 零残留检查 + `test_pr33_ac07_compose_config_and_zero_wheel_residue` + `test_pr02_runtime_contracts.py` | 生产代码、Compose 与配置零残留旧四服务/四配置与全部自造轮子（`SIDE_TASK_LEASE`、`side_lease:`、`periodic_cadence:`、`scheduler_cursor:`、`backfill_lease.py`、`(1802, 2)`、`KB_SCHEDULER_*`）及仅供测试的 `reset_periodic_hint_state`；`evolution.py` 零 `from time import time`；恢复非空 `beat_schedule` 时 `validate_celery_topology` 立即报错拦截 | PASS | 无 |

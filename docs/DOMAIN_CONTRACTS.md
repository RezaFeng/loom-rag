# RAG-Pro 业务域边界、数据所有权、状态机与对外协议基线（PR01）

本文档为 `docs/REFACTOR_PLAN.md` 中 **PR 01（范围和契约）** 的权威工程契约基线，与可执行代码注册表 [domain_contracts.py](../app/core/domain_contracts.py) 及 [enums.py](../app/core/enums.py) 保持单一真值源同步。

适用依据：[AGENTS.md](../AGENTS.md)、[BACKEND_GUIDELINES.md](../BACKEND_GUIDELINES.md)、[PRODUCT.md](../PRODUCT.md)、[DESIGN.md](../DESIGN.md)、[总体架构](ARCHITECTURE.md)、[算子与流水线设计](PIPELINES.md)、[Haystack 运行时决策](ADR-0001-haystack-v2-runtime.md)、[本体决策](ONTOLOGY.md) 及 [重构计划](REFACTOR_PLAN.md)。

---

## 1. 当前实现与目标设计差距审计

基于基线提交 `9e0895d`（`pre-refactor-2026-12-26`）对 `app/`、`migrations/`、`web/` 及架构文档的逐项审计结论如下：

### 1.1 服务职责耦合与写入权偏差

| 现存位置 | 当前实现行为 | 与目标架构的差距 | 目标拆分归属与计划 PR |
| --- | --- | --- | --- |
| `release_service.py`（1,256 行） | 混杂不可变方案编译、知识库列表/创建、目录树读写、接入凭证生成/吊销、QoS 配额策略与监控总览；目录树与凭证以 JSON 写入 RustFS `kb-docpack` 桶的 `console/...` 路径，凭证吊销未接入 [deps.py](../app/api/deps.py) | 可变业务数据落对象存储而非 PostgreSQL；目录无 `revision` 并发冲突检测；凭证吊销不阻断实际请求；QoS 策略修改仅作用于单进程内存 | `releases` 仅保留方案与绑定；知识库与目录迁至 `catalog`；凭证迁至 `access` 并接入统一鉴权；配额与监控迁至 `operations`（PR03 退出旧存储写入，PR12 退出进程内策略） |
| [document_service.py](../app/services/document_service.py)（3,867 行） | 混杂预检、原件写盘、入库受理、API 进程内同步执行（`wait_timeout_ms > 0` 时以 `worker_id="api-inline"` 调用 `execute_claimed_ingest_run`）、构建落盘、文档生命周期、替代血缘级联、标签写入、DOM/切块/原件/页预览读取与孤儿对象清理 | API 请求内直接执行重解析与切块写入，超时回滚并重置状态；未将受理、Worker 认领、构建发布、文档生命周期与证据读取拆解为单一职责用例 | 拆分为 `ingestion`（受理/任务）、`publication`（构建/发布）、`documents`（源版本/生命周期/替代血缘）、`evidence`（受控读取）、`vocabulary`（语义与可执行本体）（PR 04–PR 08） |
| [ingest_tasks.py](../app/tasks/ingest_tasks.py)、`fencing_service.py`、`outbox_service.py` | 围栏代数 `processing_epoch`、心跳 `heartbeat_time`、崩溃计数 `crash_count` 耦合在 `kb_documents` 主表；`ack_outbox_target` 在发件箱确认时隐式提升 `active_version` / `active_build_uid`；无 Redis 时在 API 进程内派生 `asyncio.Task` 本地执行 | 无法区分多代际回填与常规升版的独立尝试租约；发件箱承担了本属 `publication` 事务的蓝绿发布指针切换职责；单机内联后台协程与独立 Worker 语义混杂 | 认领/续租/重排/取消/隔离归 `ingestion`；索引核验与原子发布归 `publication`；发件箱仅负责投递状态推进（PR02 退出本地执行，PR04 退出旧围栏，PR06 退出任务直写，PR07 退出 ACK 发布） |
| `retrieval_service.py`、[mcp_service.py](../app/services/mcp_service.py)、`table_service.py`、[document_service.py](../app/services/document_service.py) | 三处各自实现 `_is_doc_visible`、`_is_document_accessible` 与 SQL 内联可见性过滤条件；实测发现 [get_document_raw_file](../app/services/document_service.py#L2288)、[get_document_page_preview](../app/services/document_service.py#L2716)、[list_document_chunks](../app/services/document_service.py#L2541)、`/v1/retrieve` 与 MCP `kb_read` 已阻断 `DELETED` 文档，但 [get_document_dom](../app/services/document_service.py#L2338) 与 [read_document_docpack](../app/services/document_service.py#L2376) 漏检 `lifecycle_status == DELETED` | 跨 REST、MCP、原件、预览、DOM 与 DocPack 存在可见性判定漂移；未按代际生效构建指针统一核验 | 全部收敛到 `evidence` 共享受控读取用例并补齐 `/dom` 与 `/docpack` 的删除态 `404` 拦截，各协议适配层仅做入参解析与出参裁剪（PR 08） |

### 1.2 数据库迁移与已部署 Revision 审计

- **当前 Alembic 迁移链**：
  1. `0001_init_kb_core_schema.py`：创建 15 张核心 `kb_*` 表（`kb_releases`、`kb_bindings`、`kb_documents`、`kb_ingest_runs`、`kb_doc_builds`、`kb_doc_trees`、`kb_doc_chunks`、`kb_doc_references`、`kb_pending_lineage_tombstones`、`kb_canonical_tags`、`kb_tables_meta`、`kb_outbox_events`、`kb_concepts`、`kb_entities`、`kb_assertions`）。
  2. `0002_add_chat_sessions_and_turns.py`：历史阶段新增 `kb_chat_sessions` 与 `kb_chat_turns`。
  3. `0003_add_chat_model_and_thinking_mode.py`：历史阶段追加 `llm_model` 与 `thinking_mode` 列。
  4. `0004_drop_chat_tables.py`：随内置智能问答迁出至上游 Loom，正式删除 `kb_chat_turns` 与 `kb_chat_sessions`。
- **存量环境核查与保留决策**：
  - 本地开发库 `loom_rag.db` 经只读核实：已处于 `0004 (head)`（共 16 张表：`alembic_version` + 15 张核心 `kb_*` 表，0 张聊天表），库内保留 1 份生效文档（`v1`、`287` 条切块、`5` 张结构化表、`86` 个标准标签、`6` 条引用、`1` 条 `SUCCEEDED` 入库记录、`1` 条 Outbox、`1` 条发布与绑定记录），且 `.loom_storage/kb-raw/` 与 `.loom_storage/kb-docpack/` 中的原件与归档包与数据库记录一致（`0` 条孤儿任务）。
  - **重要迁移属性与回滚边界说明**：`0004_drop_chat_tables.py` 对 `kb_chat_turns` 与 `kb_chat_sessions` 为**破坏性删除迁移**——其 `upgrade()` 永久清空并删除两张聊天表，`downgrade()` 仅能重建两张空表且**未重建 `0002` 创建的 6 个二级索引**（`idx_kb_chat_sessions_session_uid`、`idx_kb_chat_sessions_tenant_archived_updated`、`idx_kb_chat_turns_turn_uid`、`idx_kb_chat_turns_session_uid`、`idx_kb_chat_turns_session_turn_index`、`idx_kb_chat_turns_tenant_session`）。因此，在 `0004 -> 0003` 回滚后**不支持继续链式 `downgrade` 至 `0001`**（`0002.downgrade()` 会尝试删除上述索引而失败）；如需回退到 `0003` 以前版本，必须使用数据库备份快照恢复或手工补建索引。同时，全部 15 张核心 `kb_*` 知识库表与数据在 `0003 -> 0004 -> 0003 -> 0004` 升降级过程中保持完整无损。对于仍停留在 `0002` 或 `0003` 且需要归档历史对话的环境，升级至 `0004` 前必须先行导出 `kb_chat_sessions` 与 `kb_chat_turns`。
  - 依据 [AGENTS.md](../AGENTS.md)“保护存量数据和已发布迁移历史”，**锁定保留 `0001 -> 0002 -> 0003 -> 0004` 已有迁移历史不篡改**。
  - 后续 PR 03 通过增量迁移 `0005+` 新增 `kb_credentials`、`kb_audit_logs`、`kb_catalogs`、`kb_directories`、`kb_doc_versions`、`kb_ingest_submissions`、`kb_active_pointers`、`kb_qos_policies` 以及模块化可执行本体表（`kb_ontology_modules`、`kb_ontology_links`、`kb_ontology_processes`、`kb_ontology_rules`、`kb_ontology_audits`、`kb_ontology_golden_cases`），同时干净退场 3 张旧表（`kb_pending_lineage_tombstones` 并入 `kb_doc_references` 文档替代与修订血缘、`kb_canonical_tags` 收归 `kb_concepts`、`kb_assertions` 升级替换为 `kb_ontology_processes` 与 `kb_ontology_rules`），并在隔离 **PostgreSQL 16** 中实测验证空库升级、已有 revision 升级、布尔列默认值（`server_default` 兼容性）、`alembic check` 与回退/恢复路径（本机未安装 PostgreSQL，PR 01 阶段仅在 SQLite 完成状态化升降级与 `alembic check` 验证）。

- **部署环境、外部调用方与迁移恢复分级盘点（已核实 / 仓库可见 / 仓库外待核实）**：

| 盘点类别 | 已核实（实盘验证） | 仓库可见（源码与契约明确） | 仓库外待核实范围与升级前提 |
| --- | --- | --- | --- |
| 数据库 revision 与存量数据 | 本地 `loom_rag.db` 处于 `0004 (head)`；15 张核心 `kb_*` 表完好（1 篇生效文档、287 切块、5 表格、86 标签、0 孤儿任务），与 `.loom_storage/` 一致 | 迁移链 `0001 -> 0002 -> 0003 -> 0004`；`0004` 删除 `kb_chat_turns` 与 `kb_chat_sessions`，`downgrade()` 仅重建空表 | 生产/测试环境实际 PostgreSQL 16 revision 与是否停留在 `0002/0003`；若仍需保留历史对话，升级 `0004` 前须先导出 `kb_chat_*` 并演练快照恢复 |
| 外部调用方与协议消费方 | 内置控制台 `web/`（6 项导航路由，已移除问答）、本地 REST/MCP 单测回放 | 三类公开入口：REST（`/v1/*`）、MCP（`/mcp` 与 `/v1/mcp` 六工具）、控制台（`/console/`） | 上游 Loom / 第三方网关及脚本是否强依赖 `DocumentSubmitOut.build_uid` 非空或旧 `wait_timeout_ms` 同步等待，分别在 PR04 与 PR02 切换前逐方核对 |

### 1.3 存储路径、状态模型与外部协议差距

1. **构建路径未完全隔离**：[storage.py](../app/integrations/storage.py) 中 `build_docpack_key` 仍生成 `{sha[0:2]}/{sha[2:4]}/{doc_uid}_v{doc_version}.zip`（缺少 `build_uid`），`build_parquet_key` 亦未包含 `build_uid`（仅 `table_store.py` 的 `build_table_columnar_key` 已含 `build_uid`），PR03 固定新键约束与存量映射，PR06 完成对象迁移和旧键退出。
2. **状态机耦合**：当前 `kb_documents.lifecycle_status` 默认值为 `INGESTING`（执行态混入业务生命周期）；`kb_ingest_runs.run_status` 使用 `PENDING` / `DEGRADED`（质量结果混入运行态），缺少 `QUEUED`、`RETRY_WAIT`、`SUPERSEDED`、`POISONED`；`kb_doc_builds` 缺少显式 `build_status`；`kb_outbox_events` 仅靠位图与 `payload_json["status"]` 表达失败态。PR 01 已在 [enums.py](../app/core/enums.py) 与 [domain_contracts.py](../app/core/domain_contracts.py) 锁定规范状态枚举与转换矩阵（PR03 准备数据迁移，PR04 切换命令、默认值和调用方并删除旧成员）。
3. **内置问答下线与控制台导航归属映射**：
   - 前端控制台（[AppShell.tsx](../web/src/components/layout/AppShell.tsx#L20-L27)、[App.tsx](../web/src/App.tsx#L57-L67)）已彻底移除内置对话页面（原 `02.02`）与聊天表（`kb_chat_sessions`/`kb_chat_turns` 已于迁移 `0004` 移除，对话与智能体编排由上游 Loom 负责），保留总览首页及五大业务模块：

| 产品业务模块（`PRODUCT.md`） | 控制台路由（`NavSection`） | 页面与功能承载 | 对应后端业务域 |
| --- | --- | --- | --- |
| 总览入口 | `home`（首页） | `00.01` 知识库总览、`00.02` 新建知识库 | `catalog`、`operations` |
| 知识库管理 | `kb`（知识库） | `01.01`–`01.07` 文档、上传、对照、库配置、目录、标签 | `catalog`、`documents`、`ingestion`、`publication`、`releases` |
| 检索测试 | `retrieval`（检索测试） | `02.01` 召回诊断、`02.03` 方案对比（原 `02.02` 问答已迁出） | `evidence`、`releases` |
| 词库与标签 | `ontology`（本体知识） | `03.04` 词库与标签、`03.07` 编辑标准标签、`03.01`–`03.03`/`03.05`–`03.06` 本体与标准版本 | `vocabulary`、`documents` |
| 开放接入 | `integrations`（开放接入） | `04.01` MCP 5 工具调测、`04.02` API 密钥管理 | `access`、`evidence` |
| 系统监控 | `monitor`（系统监控） | `05.01` 引擎与流控、`05.02` 降级策略 | `operations` |

   - 外部调用方已确认为三类入口：REST API（`/v1/*`）、无状态 MCP Streamable HTTP（`/mcp` 与 `/v1/mcp`，提供 4 个文档/证据工具 + 1 个授权库发现工具 `kb_list_kbs` + 1 个确定性流程校验工具 `kb_verify_process`）、内置调试控制台（`/console/`）。

---

## 2. 九个业务域边界与数据所有权

模块化单体按九个业务域组织 `app/services/<领域>/`、`app/models/<领域>/`、`app/schemas/<领域>/` 与 `tests/`，保持 `app/api` 与 `app/tasks` 为独立入口。**每张业务表在全局范围内仅有唯一写入域**，由自动化守卫测试 [test_architecture_constraints.py](../tests/unit/test_architecture_constraints.py) 强制校验。

| 业务域（`DomainName`） | 现存独占写表（15 张） | PR03 规划新增写表 | 独占写操作与状态负责范围 | 对其他模块公开的能力 |
| --- | --- | --- | --- | --- |
| **`access`** 接入与授权 | 无（现存于 RustFS JSON） | `kb_credentials`、`kb_audit_logs` | 凭证签发与吊销、上游主体映射、授权库交集求值、管理与状态转换审计落库 | 解析调用主体、校验目标库集合与历史模式权限、追加审计记录 |
| **`catalog`** 知识库目录 | 无（现存于 RustFS JSON） | `kb_catalogs`、`kb_directories` | 知识库元数据管理、目录树 `revision` CAS 编辑（防环）、目录默认标签与文档归属 | 查询授权知识库清单、目录树与受理时刻目录快照 |
| **`releases`** 方案与绑定 | `kb_releases`、`kb_bindings` | 无 | 静态编译登记不可变 `KbRelease`、弃用旧方案、按 `revision` CAS 切换绑定与 `active_generation` | 获取当前生效绑定与执行计划、隔离预览变更影响与重建范围 |
| **`documents`** 文档与版本 | `kb_documents`、`kb_doc_references`、`kb_pending_lineage_tombstones`（PR 03 并入 `kb_doc_references` 后退场） | `kb_doc_versions` | 分配 `doc_uid` 与不可变 `doc_version`、维护 `client_doc_id` 唯一性、控制文档业务生命周期、登记/撤销文档替代与 `AMENDS` 局部修订血缘及级联废止 | 登记源版本、核验生命周期与替代废止血缘、执行删除或废止、解析可见文档权威记录 |
| **`ingestion`** 入库任务 | `kb_ingest_runs` | `kb_ingest_submissions` | 提交幂等键校验、创建/认领/续租/更新阶段与检查点、临时故障转 `RETRY_WAIT`、连续 4 次崩溃转 `POISONED`、失败/取消/新目标取代 | 受理提交、Worker 认领与续租、任务进度查询、过期租约对账恢复 |
| **`publication`** 构建与发布 | `kb_doc_builds`、`kb_doc_trees`、`kb_doc_chunks`（PR14 退役）、`kb_tables_meta`、`kb_outbox_events` | `kb_active_pointers`（PR03）、`kb_chunk_evidences`（PR23：按 `build_uid` 隔离的在线切块证据与文号锚点表） | 登记构建清单与按 `build_uid` 隔离的派生产物、逐项核验目标索引可见性、同事务原子发布切换生效指针与退役旧构建、回收废弃资产、推进发件箱投递状态 | 准备与核验构建、原子发布、按 `(scope, doc_uid, generation)` 解析生效构建、孤儿产物清理 |
| **`evidence`** 检索与证据 | **无（纯只读查询与编排域）** | **无** | **严禁写入业务状态表**；仅消费已发布的只读索引与 PG 权威快照 | 统一受控混合召回、PG 门控与修订置顶、文档目录/精读/原件/页图/DocPack 读取、Parquet+DuckDB 只读表查询 |
| **`vocabulary`** 语义与可执行本体 | `kb_canonical_tags`（PR 03 收归 `kb_concepts`）、`kb_concepts`、`kb_entities`、`kb_assertions`（PR 03 升级替换） | `kb_ontology_modules`、`kb_ontology_links`、`kb_ontology_processes`、`kb_ontology_rules`、`kb_ontology_audits`、`kb_ontology_golden_cases` | 按业务模块分片的轻量可执行本体（术语/实体锚定、受控关系连接键、支持会签与子流程的 `Process`、安全 AST `Rule`）、过 `QualityGate` 默认 `ADVISORY` 自动上线、审计异议自动拟补丁与 Golden 回归门禁后升 `ENFORCED`、源文档换版差异继承与降级复核 | 按授权库交集加载局部本体子图、向 `kb_search` 下发已认证术语与流程契约卡、校验 `kb_query_table` 口径与连接键、纯代码执行 `kb_verify_process` 确定性流程校验 |
| **`operations`** 运行治理 | 无（现存于进程内存） | `kb_qos_policies` | 持久化跨进程生效的 QoS 配额/分时段限流/暂停批量策略版本；通过调用 `ingestion`/`publication` 公开命令触发受审计重试或死信重放 | 输出生效 QoS 策略、视觉/模型引擎健康态、队列与发件箱积压视图 |

> **评审核心问题自检**：
> - **每个状态由谁写？** 文档业务生命周期仅由 `documents` 写；入库任务运行态/租约/阶段仅由 `ingestion` 写；构建状态、代际生效构建指针与发件箱目标投递态仅由 `publication`（及受契约约束的同事务 Outbox 追加助手）写；方案与绑定 `revision` 仅由 `releases` 写；本体审核态仅由 `vocabulary` 写；`evidence` 零写权。
> - **每个版本由谁读取？** 所有外部入口（REST、MCP、原件下载、页图预览、DocPack、表格查询）统一经 `access` 校验授权库交集后，由 `evidence` 按 `releases.active_generation` → `publication.active_build_pointer` → `documents.lifecycle_status / effective_date` 三重门控读取；新版构建中或失败时读侧继续命中旧生效构建，删除或撤权后新请求立即不可见。

---

## 3. 核心业务实体、标识语义与数据/对外协议契约

### 3.1 核心业务实体与标识语义

| 标识字段 | 生成方式与作用域 | 权威语义与不可变约束 |
| --- | --- | --- |
| `(tenant_id, kb_id)` | 外部可信边界或服务端凭证绑定，长度 1–64 | 一切数据持久化、索引过滤、缓存键与游标校验的强制隔离作用域 |
| `doc_uid` | 应用层生成 `UUIDv7`，全局唯一 | 同一知识库内一份业务文档的稳定身份；换版与重解析保持不变 |
| `client_doc_id` | 上游业务系统传入，库内非空唯一 | 上游幂等业务标识；控制台“新增”与“替换此文档”显式区分别名与期望版本，文件名/大小仅作展示 |
| `doc_version` | 同文档内从 `1` 单调递增整数 | 每次原件内容变更产生新不可变源版本记录；仅改解析/切块算法沿用原 `doc_version` |
| `release_code` | 库内唯一不可变发布编码 | 锁定入库路由、检索 Profile、算子版本、模型修订、索引契约与编译摘要 `compiled_digest` |
| `generation` | 库内从 `1` 单调递增整数 | 表示一套相互兼容的物理索引代际；同一 `doc_version` 可在多代际并存各自已发布构建 |
| `submission_key` | 请求头 `Idempotency-Key`（作用域 `(tenant_id, kb_id, submission_key)` 唯一） | 关联规范化请求摘要（`raw_sha256`、`client_doc_id`、`title`、`mime_type`、`directory_id`、`vision_policy`、`effective_date`）与 `run_uid`：同键同摘要重放返回原 `doc_uid`/`run_uid`（`idempotent_hit=true`）；同键不同摘要或不同目标库返回 `409` / `40930`；HTTP 响应断连后调用方携带同键安全重连查询原任务 |
| `run_uid` | 应用层生成 `UUIDv7`，全局唯一 | 一次用户入库/重建/重试意图的追踪句柄；客户端轮询与取消一律面向 `run_uid` |
| `epoch` | 每次 Worker 成功认领时单调递增整数 | 防脑裂围栏令牌；仅最新持有者允许续租、更新检查点与提交发布 |
| `build_uid` | 每次新认领分配的 `UUIDv7` | 一次隔离写入尝试的产物与索引空间标识；受理态（`QUEUED`）允许为 `null`，认领后绑定；批次重试沿用本次 `build_uid`；`kb_doc_builds` 以 `build_uid` 为唯一键、`(run_uid, epoch)` 唯一，`(tenant_id, kb_id, doc_uid, doc_version, generation)` 建非唯一复合索引（PR 03 移除现存唯一约束 `uq_kb_doc_builds_scope_doc_ver_gen`），由独立 `kb_active_pointers` 维护 `(tenant_id, kb_id, doc_uid, generation)` 唯一生效指针 |
| `chunk_uid` / `table_uid` | 基于 `build_uid` 与序号的确定性 `UUIDv5` | 保证同构建批次重试幂等覆写、同文档重切块后旧尾块零污染 |

### 3.2 跨算子数据契约与按 `build_uid` 隔离的对象存储契约

- **流水线版本化契约**（定义于 [contracts.py](../app/pipelines/contracts.py) 与 [PIPELINES.md](PIPELINES.md) §3.1）：
  `SourceRef` → `UnifiedDOM`（`document_ir/v1`，原始扁平 2D `DOMNode` + `DocumentPage`，归并后为结构树；五层 `ContentLayer` + 三级 `BBoxPrecision`）→ `ChunkRecord` → `IndexBundle`（`index_bundle/v1`）；在线检索链路传递 `QueryPlan` → `RecallHit` → `EvidenceSet`（`evidence_set/v1`，`_meta.citations` 与正文 `[ref:cN]` 物理隔离）。
- **对象存储路径规范（全面按构建隔离）**：
  - 原件桶 `kb-raw`：`{sha256[0:2]}/{sha256[2:4]}/{sha256}`（内容寻址去重，回收须经引用计数与宽限期复核）。
  - 归档包桶 `kb-docpack`：`{sha256[0:2]}/{sha256[2:4]}/{doc_uid}_v{doc_version}_{build_uid}.zip`（Indexed ZIP64，支持尾部 HTTP Range 随机读取；PR06 按 PR03 登记的映射校验、迁移旧对象并移除旧键读取。无法核实的对象隔离待复核）。
  - 结构化表格桶 `kb-parquet`：`{tenant_id}/{kb_id}/{build_uid}/{table_uid}.parquet`（与 `table_store.py` 已对齐，PR 03 同步收口 `storage.py`）。

### 3.3 对外协议基线、差异对照与调用方迁移策略

| 协议入口 | 端点 / 工具 | 核心契约与防爆约束 | 新旧差异与调用方迁移说明 |
| --- | --- | --- | --- |
| **REST 入库与任务** | `POST /v1/documents`、`POST /v1/documents/upload`、`GET /v1/runs/{run_uid}`、`POST /v1/runs/{run_uid}/cancel` | 同步预检 `< 15ms` 拦截加密/坏包/无视觉纯扫描（`422`）及超 `100 MiB`（`413`）；`wait_timeout_ms=0`（控制台默认）直接返回 `202` + `run_uid`；短等待仅观察已提交 run，超时返回 `202` | 统一字段名为 `doc_uid` / `run_uid` / `release_code`；目标架构受理态 `build_uid` 可为 `null`（认领后填充），PR04 退出预分配；文档详情同时返回 `lifecycle_status`、`active_version`、`active_build_uid`、`latest_run` 与对外派生字段 `ingest_status` |
| **REST 检索与事件** | `POST /v1/retrieve`、`GET /v1/documents/{doc_uid}/(dom\|chunks\|raw\|docpack\|pages/{page_no}/preview)`、`GET /v1/events?after_seq=...` | 强制租户与授权库交集门控；`debug_trace` 仅管理/诊断模式返回；事件游标单调递增 | 读模型显式区分“最近任务状态”与“当前生效版本”；旧版文档失败后 `active_version` 保持旧版可读 |
| **MCP Streamable HTTP** | `POST /mcp` 与 `POST /v1/mcp`（JSON-RPC 2.0，无状态） | **现行 6 工具**（4 个正交防爆文档工具：`kb_search`、`kb_inspect_doc`、`kb_read`、`kb_query_table` + 1 个授权库发现工具 `kb_list_kbs` + 1 个确定性流程与规则校验工具 `kb_verify_process`，配对 REST `POST /v1/ontology/verify`，返回 `VERIFIED`/`BLOCKED`/`NEEDS_INPUT`/`REQUIRES_APPROVAL` + `explain` + `audit_id`）；**永久禁止 `kb_list_docs`** | 全集封顶 6 工具并通过自动化单测校验，`kb_search` 自动下发 `certified_terms` 与 `matched_processes` 契约卡；PR12 将已发布入参 `doc_id -> doc_uid`、`table_id -> table_uid` 的规范化限定在 MCP 协议层，领域内旧名退出 |
| **内置控制台** | `/console/`（单工作空间、100% 离线） | 保留总览入口（首页）与五大核心业务模块：**知识库管理**、**检索测试（召回诊断与方案对比）**、**词库与标签（含可执行本体与审计纠偏）**、**开放接入（MCP 工具调测与 REST 配置）**、**系统监控** | 内置智能问答（`02.02` 及 `kb_chat_*` 表）已下线迁至上游 Loom；控制台实时模式直接反映后端真实状态与失败原因，示例数据仅用于显式离线演示模式 |

> **破坏性协议退役与迁移策略（PR34）**：原 Dify 外部知识库兼容协议（`POST /v1/dify/retrieval`）已于 [PR34](specs/PR34-dify-retirement.md) 彻底破坏性退役（请求返回 `404`，OpenAPI 零声明，不保留兼容转发层）。原调用方统一迁移至标准 `POST /v1/retrieve`（支持 `tag_filters`、`profile`、`top_k`、`include_abolished` 与双层引用）或无状态 MCP Streamable HTTP（`/mcp` 与 `/v1/mcp` 的 `kb_search`、`kb_read`、`kb_query_table`、`kb_list_kbs`、`kb_verify_process`）。

完整 15 场景请求与响应 JSON 样例（含 202 异步受理、200 短等待完成、同键幂等重放、409/40930 幂等冲突、413/41301 超限、422/42201 无视觉纯扫描、200 任务轮询、200 旧生效+新失败文档详情、200 取消、409/40921 已终态取消冲突、REST 检索引用对齐、MCP `kb_search`/`kb_read`、403/40301 越权、404/40401 删除读拒及 PR 11 目标场景 `kb_search` 下发流程契约卡 + `kb_verify_process` 确定性校验）固化于 [protocol_examples.json](../tests/fixtures/pr01_baseline/protocol_examples.json) 并受自动化 Pydantic 契约测试守护。

#### 调用方契约变更与过渡期迁移矩阵

| 变更项 | 现有调用方代码位置 | 当前契约形态 | 目标契约形态与兼容过渡策略 | 计划切换 PR |
| --- | --- | --- | --- | --- |
| HTTP 短等待 | JSON、multipart、重解析 | 进程内执行或本地排队 | 投递后只观察已提交任务，超时返回 `202`。无通道时新提交返回 `50311` | PR 02 |
| 控制台上传 | [KnowledgeBasePage.tsx](../web/src/features/knowledge/KnowledgeBasePage.tsx) | `waitTimeoutMs=25000` | 默认改为 `waitTimeoutMs=0`，收到 `202 Accepted` 后按 `run_uid` 查询 | PR 05 |
| 派发失败 | 受理用例、Worker、巡检 | PR02 提交后直接投递，投递异常仅终结仍待认领的 run | 改为事务 Outbox，移除受理时依赖 Broker 的分支。PR06 验证对账补投 | PR 05 |
| `DocumentSubmitOut.build_uid` 可空化 | [document.py](../app/schemas/document.py#L122)（`build_uid: str`）、[api-client.ts](../web/src/lib/api-client.ts#L366)（`build_uid: string`） | 非空字符串（受理阶段预先分配） | 目标契约允许受理态 `QUEUED` 返回 `build_uid: null`（Worker 认领后填充）；PR 04 同步升级服务端 Schema 为 `str \| None` 与前端类型为 `string \| null`，外部集成方按 `run_uid` 追踪任务 | PR 04 |
| 文档详情同时暴露生效版本与最新任务 | [document.py](../app/schemas/document.py#L305)（仅暴露 `latest_run_uid` 与派生 `ingest_status`） | 单一 `ingest_status` 与 `latest_run_uid` | PR08 将 `ingest_status` 与 `latest_run_uid` 限定为公开只读投影，内部读取结构化 `latest_run`（`run_uid`、`doc_version`、`run_status`、`current_stage`、`error_code`），确保 v1 生效而 v2 失败时前端无需额外请求即可区分展示 | PR 08 |
| 提交幂等键 `Idempotency-Key` | REST `POST /v1/documents` 与 `/v1/documents/upload` 调用方 | 未强制登记提交幂等键 | PR05 新增可选 `Idempotency-Key` 请求头；控制台上传抽屉自动为每次用户点击生成稳定幂等键并在网络断连重试时复用；缺省由服务端生成本次提交键，走同一受理逻辑并在响应头返回键 | PR 05 |

---

### 3.4 企业部署阶段的写入权与切换边界

按[阶段 D](REFACTOR_PLAN.md)顺序执行。各单元完成前沿用现行部署，切换时一次性迁移已登记的调用者、配置及在途数据。

| 领域 | 命令与不变量 | 旧入口及唯一退出单元 |
| --- | --- | --- |
| documents | 按原件键协调写入登记与回收认领。写入者先登记，再传输，最后提交引用。回收只认领无引用、无在途写且过保留期的对象。删除中阻止新引用，结果未知先查存储再收敛 | 上传失败直接补偿删除、Redis 不可用即放行删除，PR17 |
| publication | 每次投递认领产生独立凭证，成功与失败回写同时检查状态、凭证与未过期。迟到回执不改变新持有者或重试计数 | 仅凭事件 ID 与状态回写，PR17 |
| ingestion | 补投与正常派发共用持久事件。批量属性随受理固定，调度、认领、模型请求及恢复继承。PG 续租与终态校验 owner、epoch、build 和到期时间 | 直接补投在 PR17 退出。散参消息、按重试猜优先级、重复调度入口在 PR18 退出 |
| operations | 模型额度按服务池跨实例协调。失联或旧请求状态不明时冻结新批量请求，恢复须核对在途占用。强制全局上限时由推理服务共同约束真实执行 | 以客户端时间提前驱逐共享租约及多实例静默本地放量，PR18 |
| ingestion / publication | 解析复用校验输入与算子签名，写入归属当前构建。发布前按清单验证可见性 | 累计全树快照与全量向量聚合，PR19 |
| releases | 迁移期间保留可恢复的旧集群与增量日志，验证后移除旧部署入口 | PG16、OpenSearch 2.x 运行配置和双版本映射，PR20 |
| releases / publication / evidence | 每代绑定一个向量后端。发布证明与目标集合一致，查询先授权并固定代际，最终结果批量复核。失败保留旧指针 | 固定目标位含义、向量始终写入 OpenSearch 的假设，PR21 |
| releases / publication / evidence / vocabulary | 检索收口为 `HybridVectorStore`（默认 `Qdrant v1.21.0` 稠密+稀疏双路，预留亿级 Milvus 槽位），`publication` 独占写 `kb_chunk_evidences` 承接在线正文回读与文号锚点；`evidence` 单次 PG 门控与回读合一 | OpenSearch 集成/召回/替身/容器、`opensearch-py`、`GET /v1/lexicon/ik-ext-dict`、`build_ik_ext_dict`、`legacy_subtokens` / `legacy_phrase_pairs`，PR23 |
| vocabulary / documents / evidence | 业务分类标签与专业同义词全部由 PG `kb_concepts` 配置驱动，支持 YAML/CSV 外部包导入与通用结构抽词；`kb_list_kbs` 暴露有界标签地图，`tag_filters` 支持同维度 OR、跨维度 AND；禁止融合层写死文档类别静态偏置 | `app/documents/tagging.py` 五组 IT 硬编码规则、`app/retrieval/query_ops.py` `_KNOWN_PREFIXES`/`_DOC_TYPE_CUES` 及硬编码类别提权分支，PR24 |

## 4. 六类状态机

### 4.1 六类正交状态机与进度/质量分离

任务执行阶段 `IngestStage`（`loading_source` → `parsing` → `chunking` → `embedding` → `indexing` → `publishing`）与完成质量 `IngestOutcome`（`NORMAL` / `DEGRADED`）独立存储，不污染状态机终态枚举。

#### 1. 文档业务生命周期状态机（`document_lifecycle`，归属 `documents`）

```mermaid
stateDiagram-v2
    [*] --> DRAFT
    DRAFT --> PENDING_EFFECTIVE: "首次发布(未来生效)"
    DRAFT --> ACTIVE: "首次发布(立即生效)"
    DRAFT --> ABOLISHED: "命中已生效替代废止血缘(防旧版复活)"
    DRAFT --> DELETED: "删除"
    PENDING_EFFECTIVE --> ACTIVE: "到期激活复核通过"
    PENDING_EFFECTIVE --> ABOLISHED: "生效前被新标准替代"
    PENDING_EFFECTIVE --> DELETED: "删除"
    ACTIVE --> ABOLISHED: "被新标准替代或人工废止"
    ACTIVE --> SUPERSEDED_CASCADE: "宿主规程废止级联失效"
    ACTIVE --> DELETED: "删除"
    ABOLISHED --> DELETED: "删除"
    SUPERSEDED_CASCADE --> DELETED: "删除"
    DELETED --> [*]
```

#### 2. 入库任务状态机（`ingest_run`，归属 `ingestion`）

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> RUNNING: "Worker CAS 认领(epoch+1, 分配 build_uid)"
    QUEUED --> CANCELLED: "主动取消"
    QUEUED --> SUPERSEDED: "新目标版本取代"
    RUNNING --> SUCCEEDED: "原子发布提交成功(附带 outcome)"
    RUNNING --> FAILED: "不可恢复错误或重试耗尽"
    RUNNING --> RETRY_WAIT: "临时故障或租约过期回收"
    RUNNING --> CANCELLED: "协作取消"
    RUNNING --> SUPERSEDED: "新目标版本取代"
    RUNNING --> POISONED: "第4次连续失联崩溃直接隔离"
    RETRY_WAIT --> QUEUED: "退避到期且目标仍有效重新入队"
    RETRY_WAIT --> CANCELLED: "主动取消"
    RETRY_WAIT --> SUPERSEDED: "新目标版本取代"
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
    SUPERSEDED --> [*]
    POISONED --> [*]
```

> 终态不可回改；人工重试必须创建关联原任务的**新 `run_uid`**。

#### 3. 构建状态机（`build`，归属 `publication`）

```mermaid
stateDiagram-v2
    [*] --> STAGING
    STAGING --> INDEXING: "DOM/切块/DocPack 清单落盘"
    STAGING --> DISCARDED: "任务失败/取消/租约过期"
    INDEXING --> VERIFIED: "各目标索引逐项成功且刷新可查"
    INDEXING --> DISCARDED: "索引核验失败或被取代"
    VERIFIED --> PUBLISHED: "同事务原子切换生效指针"
    VERIFIED --> DISCARDED: "发布竞争失败或文档已删"
    PUBLISHED --> RETIRED: "被新版或新构建替代"
    RETIRED --> [*]
    DISCARDED --> [*]
```

#### 4. 方案发布与库绑定状态机（`release`，归属 `releases`）

- 方案：`DRAFT -> PUBLISHED -> DEPRECATED`（`PUBLISHED` 不可变；`DEPRECATED` 为终态）。
- 库绑定 `KbBinding`：独立维护 `active_release_code`、`active_generation` 与单调递增 `revision`，仅允许 CAS 指向 `PUBLISHED` 方案；兼容改排仅切 `release_code`，切块/向量/分析器重建须走新 `generation` 回填追平后单事务 CAS 切换。

PR21 起，部署默认值只在创建新方案时解析。分离部署的 OpenSearch 映射排除向量字段，每代只允许一个向量写入目标。已发布方案固定向量提供方、模型版本、维度、距离、归一化、索引参数和物理目标标识。每份构建清单保存目标集合及逐目标验证结果。OpenSearch 一体化按一个物理目标验证词法和向量两类能力。独立部署须同时验证词法、向量目标的版本、块 ID、数量、内容或向量契约和查询可见性。缺项、未知目标、只获得写入回执或证明属于其他构建时拒绝 VERIFIED。发布事务复核当前目标与证明，异步清理只处理事件冻结的旧目标。

#### 5. 发件箱目标投递状态机（`outbox_target`，归属 `publication`）

- `PENDING -> IN_FLIGHT -> DELIVERED`（终态）；失败转 `RETRY_WAIT -> IN_FLIGHT`；永久错误或超限转 `DEAD`。
- **三级转换权限模型（`TransitionPermission`）**：状态机评估严格区分 `ALLOWED`（常规转换）、`REQUIRES_AUDITED_COMMAND`（受审计特殊重开）与 `FORBIDDEN`（禁止）。默认 `is_valid_state_transition("outbox_target", "DEAD", "PENDING")` 返回 `False`；仅在显式经由受审计运维命令 `replay_dead_outbox_target`（`requires_audit=True`、携带管理员授权与审计理由）时以 `allow_audited=True` 放行 `DEAD -> PENDING`。

#### 6. 可执行本体生效档位与演化状态机（`ontology_review`，归属 `vocabulary`）

- 初始态 `ADVISORY`（自动抽取通过 `QualityGate` 后默认上线跑影子审计，产出 `advisory_warnings` 与 `audit_id` 但绝不硬阻断）；
- `ADVISORY -> ENFORCED`（经管理员认证、受控 YAML 导入或审计补丁 100% 跑通历史 Golden 回归用例后升为强制硬拦截态）；
- `ENFORCED -> ADVISORY`（源文档换版导致绑定条款或表列发生实质变更时自动降级待复核，未改动条款自动继承 `ENFORCED`）；
- `ADVISORY | ENFORCED -> REJECTED | SUPERSEDED`（`REJECTED` 记负例指纹抑制重复误抽，`SUPERSEDED` 为被新版本替代或源文档删除/废止连带停用；二者均为终态不可回退）。详见 [ONTOLOGY.md](ONTOLOGY.md)。

### 4.2 十二条核心命令转换矩阵与故障恢复

每条命令严格按同一顺序执行：① 校验作用域与幂等键 → ② 基于来源状态/版本/epoch/revision 执行条件更新（CAS，同一命令内全部守卫采用严格 **AND** 语义，不混杂互斥条件）→ ③ 同事务写入审计与必要 Outbox → ④ 提交后再触发外部副作用。CAS 影响 0 行时必须明确区分 `REPLAY_IDEMPOTENT`（相同请求重放）、`STALE_EPOCH_FENCED`（过期持有者自退）与 `STATE_CONFLICT`（真正业务冲突，返回 `409`）。

| 命令 | 负责域（参与域） | 守卫条件（全部严格 AND） | 原子事务写入 | 失败与异常恢复路径 |
| --- | --- | --- | --- | --- |
| `accept_submission` | `ingestion`（`access`、`catalog`、`releases`、`documents`、`publication`） | 权限有效、原件过预检与限额、目录与发布有效、幂等键核验通过 | 源版本 + 幂等键 + `QUEUED` run + 通过 `publication` 同事务追加派发 Outbox + 审计 | 预检失败直返 `4xx`；PG 失败后补偿删除本次新写无引用原件；提交后进程退出或 Broker 中断由 PG 对账器补投 |
| `claim_run` | `ingestion`（`publication`） | run 为 `QUEUED`、目标未删/未取代、无未过期租约 | CAS 切 `RUNNING`、`epoch + 1`、写持有者与租约、分配新 `STAGING` `build_uid` | 重复消息 CAS 零行安全退出；双 Worker 竞争仅唯一胜出 |
| `renew_lease_and_progress` | `ingestion` | `RUNNING`、`owner` 匹配、`epoch` 匹配且租约未过期 | 刷新心跳与租约截止时间、推进 `IngestStage` 与检查点 | 返回 `STALE_EPOCH_FENCED` 时旧 Worker 立即自停，残留暂存产物待回收 |
| `fail_run_permanently` | `ingestion`（`publication`） | `RUNNING`、`owner` 匹配、`epoch` 与 `build_uid` 匹配、**租约未过期（`lease_unexpired`）**、确定不可恢复或重试耗尽 | run 转 `FAILED`（记录阶段/错误码）、未发布构建（`STAGING`/`INDEXING`/`VERIFIED`）转 `DISCARDED`、审计 | **原生效指针不受影响**（v1 继续可读，v2 报失败）；过期持有者无权终结任务；人工可发起新 `run_uid` |
| `report_transient_failure` | `ingestion`（`publication`） | `RUNNING`、`owner` 匹配、`epoch` 与 `build_uid` 匹配且租约未过期 | 废弃当前未发布构建（`STAGING`/`INDEXING`/`VERIFIED`）、CAS 将 run 转 `RETRY_WAIT` 并写入下次退避时间（**不递增崩溃计数**）、审计 | 仅限在途持有者主动上报临时网络/模型故障；过期持有者被 `STALE_EPOCH_FENCED` 拦截 |
| `reclaim_expired_attempt` | `ingestion`（`publication`） | 严格四条件 AND：`RUNNING`、`epoch` 匹配、`build_uid` 匹配且**已核实租约过期**（`lease_verified_expired`） | 废弃过期未发布构建（`STAGING`/`INDEXING`/`VERIFIED`）、递增崩溃计数一次并清除租约、前 3 次转 `RETRY_WAIT`、第 4 次从 `RUNNING` 直接转 `POISONED`、审计 | 仅在全部 4 条件成立的唯一组合（1/16）回收一次；其余 15/16 组合一律拒绝并保持状态/计数/当前构建不变；重复回收幂等无副作用；废弃后迟到发布被拒且原生效指针保留 |
| `enqueue_due_retry` | `ingestion`（`publication`） | `RETRY_WAIT`、退避时间已到期、目标文档未删/未取代 | CAS 从 `RETRY_WAIT` 转 `QUEUED`、经 `publication` 补写派发 Outbox、审计 | 重复扫描幂等无副作用；新目标已取代或文档已删除时停止重入队 |
| `verify_build_index` | `publication`（`ingestion`） | `owner` 匹配、构建仍属当前有效 `epoch` 且**租约未过期**、各目标索引逐项成功且刷新可查、清单块数与维度一致 | 构建由 `STAGING -> INDEXING -> VERIFIED` CAS 推进 | 部分失败保留待重试块清单；核验等待期间显式续租，超时或失联由 `reclaim_expired_attempt` 废弃未发布构建 |
| `publish_verified_build` | `publication`（`documents`、`ingestion`、`releases`） | 锁绑定/指针/run，二次校验版本、代际、`epoch`、期望构建、租约、未取消、未删与替代废止血缘 | 切代际生效构建指针为 `PUBLISHED`、旧构建 `RETIRED`、更新生命周期与关系边、run 转 `SUCCEEDED` + `outcome`、写清理与 Webhook Outbox、审计 | 失败则事务回滚、旧版继续服务；重复事件幂等返回原结果；过期/已取消/已删文档的事件被拒绝且废弃构建 |
| `cancel_or_supersede_run` | `ingestion`（`publication`） | run 处于非终态且精确匹配 `run_uid` | run 转 `CANCELLED` 或 `SUPERSEDED`、失效租约并丢弃未发布构建、审计 | 与发布并发时仅单方事务胜出；已提交 `SUCCEEDED` 不可被迟到取消改写（返回 `409/40921`） |
| `delete_or_abolish_document` | `documents`（`access`、`publication`、`vocabulary`） | 管理权限与期望文档 revision 匹配（`requires_audit=True`） | PG 内立即置 `DELETED`/`ABOLISHED` 并登记替代血缘、级联 `AMENDS` 为 `SUPERSEDED_CASCADE`、同事务停用依赖失效文档的本体规则、写异步清理 Outbox、审计 | PG 提交即刻撤销读可见性（新检索与精读零命中）；索引与对象按保留窗口异步回收 |
| `replay_dead_outbox_target` | `operations`（`access`、`publication`） | 管理员授权、目标处于 `DEAD`、提供审计理由与重放幂等键（`requires_audit=True`） | CAS 将 `outbox_target` 从 `DEAD` 重开为 `PENDING`、重置退避窗口并记入审计日志 | 唯一合法触发 `DEAD -> PENDING` 的受审计命令；重复重放按幂等键短路 |

---

## 5. 模块依赖方向与短事务边界

### 5.1 静态依赖 DAG（由 `import-linter` + ArchUnit 守卫双检）

```mermaid
flowchart TD
    api["app.api (HTTP 入口)"] --> svc["app.services.<domain> (九大业务域用例)"]
    tasks["app.tasks (Celery 入口)"] --> svc
    svc --> comp["app.components (Haystack 算子)"]
    svc --> cap["app.documents / retrieval / ontology / profiles"]
    svc --> pipe["app.pipelines (注册与编译器)"]
    svc --> integ["app.integrations (RustFS / HybridVectorStore / Model / MCP)"]
    svc --> db["app.db + app.models.<domain>"]
    svc --> schemas["app.schemas.<domain>"]
    comp --> cap
    comp --> pipe
    comp --> integ
    cap --> pipe
    db --> core["app.core (config / enums / domain_contracts) + app.utils"]
    schemas --> core
    pipe --> core
    integ --> core
```

- **入口隔离**：`app.api` 与 `app.tasks` 互相隔离；非 API 层严禁导入 `fastapi` 或 `starlette.requests`；路由层严禁直接操作数据库事务或导入 ORM 模型。
- **域间协作规则**：`app/models/<domain>`、`app/schemas/<domain>` 严禁跨兄弟域导入（含父包导出与相对导入）；`app/services/<domain>` 仅通过公开应用用例函数协作，严禁导入其他域的私有（`_` 前缀）模块/符号，严禁直接对非本域独占的 `kb_*` 表执行 `INSERT`/`UPDATE`/`DELETE`（含模型别名、模块限定与 `.__table__`）或修改受控状态列（含 `.values(...)` 与属性赋值）；只读域 `evidence` 严禁任何 ORM 写入与会话变更。
- **契约与执行分层**：`app/core/domain_contracts.py` 仅作为声明式真值源目录（表归属、状态机矩阵与命令协作元数据）；具体数据库条件更新（CAS）、租约校验与领域异常在 PR 04 按单写者原则落入各自 `app/services/<domain>/transitions.py`，并在 PR 03/PR 04 叠加真实 PostgreSQL 运行时事务与权限测试。
- **存量债冻结天花板**：在 PR 03–PR 08 拆解完成前，[test_architecture_constraints.py](../tests/unit/test_architecture_constraints.py) 对现存扁平服务文件的跨表写操作与受控列修改建立精确 `(table, column)` 缩减白名单，任何新增跨界写入均会触发 CI 失败。

### 5.2 短事务与外部副作用边界

1. **单会话短事务**：跨领域命令（如 `accept_submission`、`publish_verified_build`）由外层编排用例持有同一个 `AsyncSession`，依次调用各所属域的写操作（`auto_commit=False`），在同一 PG 事务内提交业务状态、审计记录与 Outbox 事件。
2. **远程调用全在事务外**：RustFS 上传/删除、模型网关（OCR/VLM/Embedding/Rerank/Tagging）、向量检索索引写入/核验（PR23 收口为 Qdrant / HybridVectorStore，退出 OpenSearch）与 Webhook HTTP 请求**一律在事务之外执行**，避免长事务锁表与连接池耗尽。
3. **测试替身显式注入**：禁止业务代码通过检测 `PYTEST_CURRENT_TEST` 或 `ENV=test` 隐式切换业务分支；测试替身一律通过显式配置或依赖注入传入。

---

## 6. 固定回归样本与预期证据基线

为支撑 PR 01–PR 08 持续端到端回放，仓库固化两份 100% 行业中立的回归文档与双库授权拓扑（夹具位于 [tests/fixtures/pr01_baseline/](../tests/fixtures/pr01_baseline/samples.py)）：

| 维度 | 基线定义 |
| --- | --- |
| **租户与知识库** | 租户 `tenant-baseline`；授权演示库 A：`kb-alpha`；已预置真实隔离文档的受控库 B：`kb-bravo`（对仅授权 `kb-alpha` 的主体必须返回 `403` / `40301` 且在列表与检索中零泄露） |
| **样本 1（Markdown，库 A）** | `client_doc_id = "std-iso-27001"`，标题《ISO/IEC 27001-2022 信息安全管理体系要求》；`v1` 条款 `8.2` 约定“每十二个月执行一次全面风险评估”并显式引用 `GB/T 35273-2020 第5.4条`；`v2` 换版修订为“每六个月执行一次全面风险评估，并在重大架构变更后三十日内完成复核” |
| **样本 2（原生中文 PDF，库 A）** | `client_doc_id = "std-gbt-35273"`，标题《GB/T 35273-2020 个人信息安全规范》（固化静态文件 [native_chinese.pdf](../tests/fixtures/pr01_baseline/native_chinese.pdf)，含完整 `Type0 / UniGB-UCS2-H / CIDFontType0 / ToUnicode` CMap，经 `pikepdf` 与 `pypdfium2` 独立验证精确提取中文、全部字符坐标严格落在 A4 可见页框 `[0, 0, 595, 842]` 内且目标短语逐字渲染非空白像素）；第 1 页含 `第1章 范围 / 1.1`；第 2 页含 `第5章 个人信息收集 / 5.4 征得授权同意的例外`；另配右侧排版越界反例样本、损坏 `/ToUnicode` 诊断样本与纯扫描 PDF 样本（无视觉服务返回 `422 / 42201`） |
| **样本 3（隔离 Markdown，库 B）** | `client_doc_id = "std-bravo-internal"`，标题《ISO/IEC 27001-2022 专项合规评估内部细则》（[sample_bravo_internal.md](../tests/fixtures/pr01_baseline/sample_bravo_internal.md)），含与库 A 重叠关键词“信息安全风险评估”及专属哨兵句，用于真实验证双库检索与 MCP 发现隔离 |
| **协议样例集** | [protocol_examples.json](../tests/fixtures/pr01_baseline/protocol_examples.json) 覆盖全部 15 个 REST / MCP / 取消 / 幂等冲突 / 越权 / 删除及 PR 11 可执行本体校验场景的完整请求与响应样例 |
| **必验回归闭环** | ① 向 `kb-alpha` 上传 Markdown v1 与 `native_chinese.pdf`、向 `kb-bravo` 上传隔离样本；② 验证仅授权 `kb-alpha` 时 `kb_list_kbs` 不返回 `kb-bravo`、REST `/v1/retrieve` 与 MCP `kb_search` 零命中 `kb-bravo` 哨兵句，且按 `ref_id` 精确对齐 `evidences` 与 `_meta.citations`（Markdown `8.2` + PDF 第 1/2 页）；③ 扩展授权至 `kb-alpha,kb-bravo` 后可检索库 B，而越权访问返回 `403/40301`；④ 纯扫描 PDF 在无视觉配置时返回 `422/42201`；⑤ Markdown v2 换版后命中新条款且不混入 v1；⑥ 删除后 `lifecycle_status = DELETED`，检索命中清零、`/raw` 与 `/pages/1/preview` 返回 `404`、`/chunks` 返回 `total = 0`、MCP `kb_read` 返回错误（`/dom` 与 `/docpack` 漏检项已登记于 §1.1，随 PR 08 收口 `evidence` 统一拦截） |

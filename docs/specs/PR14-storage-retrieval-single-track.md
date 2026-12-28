# PR14 存储与检索单轨化、O(K) 门控与向量纯洁性

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：PR13（基线迁移 `0007_pr09_binding_backfill_fields`）。

设计依据：[总体架构](../ARCHITECTURE.md) §3/§5/§6、[领域契约](../DOMAIN_CONTRACTS.md) §2/§3、[工程规范](../../BACKEND_GUIDELINES.md) §1.3。本次变更基于“生产环境必有 OpenSearch 与真实 Embedding 模型”的强架构前提，遵循干净切口原则，彻底消除存储三写、检索引擎双轨、全库 `allowed_build_uids` 预拉取及伪向量污染。

PR14 的生产基线为 OpenSearch。后续 [PR21](PR21-vector-targets.md) 允许按代际明确选择一个向量目标，保留 OpenSearch 全文入口、真实向量、有限候选 PG 复核及本规格全部退役约束。

## 问题与方案

1. **关系库写放大与存储职责越界**：当前每次发布除了写入 RustFS DocPack（已含 `chunks.json`）与 OpenSearch `_source`，还在 PostgreSQL `kb_doc_chunks` 全量落盘 `content_text`、`raw_text` 与手搓稀疏词频 `token_vector_json`，且 `kb_doc_trees.tree_json` 携带完整段落 `text` 与 `table_rows`。亿级切片规模下将导致 PG WAL、TOAST 与 VACUUM 膨胀失控。
2. **检索引擎双轨与寄生旁路**：生产代码并存 OpenSearch（`app/retrieval/opensearch_recall.py`）与手搓内存检索引擎 `HybridChunkIndexStore`（`app/retrieval/index_backend.py`），并衍生出 RustFS `.f32.bin` 向量旁路文件与 `search.py`、`delivery.py`、`components/retrieval.py` 中的大量双轨分支。
3. **在线检索 `O(N_docs)` 前置查询**：`app/services/evidence/search.py` 的 `_load_bounded_allowed_build_uids` 在上限内每次提问仍需执行两次 PG 批量查询并向 OpenSearch 下发 `build_uid` 大数组过滤器。
4. **向量流形污染与输入失真**：`app/services/publication/indexer.py` 默认 `allow_local_fallback=True` 会在 Embedding 瞬时失败时向同一 HNSW 索引写入字符哈希伪向量（`compute_local_dense_vector`）；同时 `indexer.py` 对已含标题前缀的 `chunk.chunk_text` 二次拼接 `doc_title + heading_path`，且在线查询未注入非对称 `query_instruction`。

**最短干净切口方案**：
- 退役 PG `kb_doc_chunks` 表与 `KbDocChunk` ORM；所有冷切块读取统一切向 RustFS DocPack `chunks.json` 唯一读取器；动态标签更新收归 `KbDocBuild.manifest_json` + Outbox 调用 OpenSearch `_update_by_query`。
- 瘦身 `kb_doc_trees.tree_json`，剥离正文 `text` 与 `table_rows`，仅保留导航目录骨架与 `[chunk_start, chunk_end)` 区间偏移。
- 删除生产路径的 `HybridChunkIndexStore`、`compute_sparse_vector`、`compute_local_dense_vector` 及 RustFS `.f32.bin` 向量旁路；收敛为极薄 `SearchIndexPort`，生产唯一实现为 OpenSearch，单测替身收归 `tests/`。
- 删除全链路 `allowed_build_uids` 下推；OpenSearch 仅按 `(tenant_id, kb_id, generation)` 过滤并按 `2× Top-K` 超取，候选集交由现有 `O(K)` `_apply_pg_visibility_gate` 做主键复核。
- 生产写入端强制真实 Embedding（经 QoS 退避重试仍失败则中止发布、不落残缺/伪向量），去重标题前缀，锁定 `index_contract.embedding.query_instruction` 与维度启动/发布强校验；保留在线检索超时时的 BM25 `degraded=True` 临时降级。

## 用户故事

1. **知识库管理员 / 检索调用方**：在百万文档规模的知识库中发起检索、精读（REST / MCP / Dify）或标签治理更新时，查询耗时保持 `O(K)` 恒定，不因文档数增长出现 `max_terms_count` 或绑定参数上限错误，标签热更新后立即可按新标签过滤。
2. **运维 / 平台工程师**：当内网 Embedding 服务瞬时故障时，新文档入库不会静默写入哈希伪向量污染 HNSW 索引，而是明确进入重试与失败告警；在线检索在 Embedding 超时窗口内自动降级 BM25 并返回 `degraded=true` 提示，不中断前台查询。
3. **方案演进操作员**：在仅调整 OpenSearch 分词器或字段映射（Embedding 模型未变）时，通过 OpenSearch 原生 `_reindex` 复用已索引向量完成重建，无需维护额外的 `.f32.bin` 冷向量旁路。

## 实现决策与架构约束

- **领域所有者与存储正交分工**：
  - **PostgreSQL（纯控制面，publication / documents / releases / vocabulary 域各自持有）**：状态机、`KbActivePointer`、`KbDocBuild`（`manifest_json` 持有 `caller_tags` / `directory_id` / `normalized_facets`）、轻量目录树 `KbDocTree`（不含正文与 `table_rows`）、表格元数据 `KbTableMeta`、`KbOutboxEvent`、血缘与本体表。彻底移除 `kb_doc_chunks`。
  - **OpenSearch（唯一热检索引擎，通过 `SearchIndexPort` 抽象）**：承担词法 BM25、真实稠密向量 kNN、精确短语检索与按 `build_uid` 批量标签刷新（`_update_by_query`）及物理删除（`_delete_by_query`）。
  - **RustFS（唯一冷资产库）**：原件、不可变 `DocPack`（内含 `chunks.json`、页面与视觉裁切资产）及结构化表 `Parquet`。不再生成或读取 `embeddings/{model}/{build_uid}.f32.bin`。
- **统一冷切块读取器（`load_build_chunks`）**：
  - 抽取自 `app/services/publication/rebuild.py` 的 `DocPackRangeReader.read_entry(..., "chunks.json")` 逻辑，提供统一的按 `(tenant_id, kb_id, doc_uid, build_uid)` 读取并合并当前 `KbDocBuild.manifest_json["normalized_facets"]` 的只读能力。
  - 承接全部 10 处原 `KbDocChunk` 消费方：`evidence/reader.py`、`evidence/search.py`、`mcp_service.py`、`publication/delivery.py`、`publication/mutations.py`、`releases/evolution.py`、`vocabulary/{concepts,governance,lexicon,rules}.py`。
  - 语料级扫描（词库抽取/概念统计）采用按 `build_uid` 分批受限并发读取 DocPack 或 OpenSearch 聚合，禁止单次全库加载进内存。
- **在线检索 `O(K)` 门控与状态守卫**：
  - OpenSearch 召回过滤仅包含 `tenant_id`、`kb_id`、`generation` 与业务标签/过滤条件，召回上限扩大至 `max(top_k * 2, 60)`（可配置上界），返回候选集后交由 `_apply_pg_visibility_gate` 按候选 `doc_uid` 主键点查 `KbDocument` + `KbActivePointer` 校验生效版本、构建指针与废止状态。
  - 若某批候选因大量未清理历史构建导致有效命中不足 `top_k`，最多允许补召回 1 轮排除已见无效 `build_uid` 并触发异步清理巡检，避免死循环。
- **动态标签原子更新**：
  - `publication/mutations.py` 在 PG 事务内仅更新 `KbDocBuild.manifest_json`（`caller_tags` / `directory_id` / `normalized_facets`）并同事务写入 Outbox `UPDATE_TAGS` 事件；事务外由 Outbox 投递器调用 OpenSearch `_update_by_query` 按 `(tenant_id, kb_id, build_uid)` 原子更新 `tags` 字段。
- **向量强契约与去重前缀**：
  - Embedding 文本构造严格使用单一规范前缀（不再重复拼接 `doc_title` 与 `heading_path`）；
  - `index_contract.embedding` 与配置显式声明 `query_instruction`（如 Qwen3-Embedding 查询指令模板）与 `dimensions`；
  - `/v1/health/ready` 与 Release 激活前探测 Embedding 网关并校验返回维度与契约完全一致，不匹配则拒绝就绪/拒绝激活。
  - 入库构建调用 `resolve_chunk_dense_vectors` 严格无本地兜底；失败时沿用既有 QoS 退避与 Outbox/Worker 重试机制，严禁写入空向量或伪向量。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| PG 表 `kb_doc_chunks` 及 ORM `KbDocChunk`（`app/models/document.py`） | RustFS DocPack `chunks.json` + 统一读取器 `load_build_chunks()` | `app/models/__init__.py`、`app/core/domain_contracts.py`、`evidence/{reader,search}.py`、`mcp_service.py`、`publication/{delivery,mutations}.py`、`releases/evolution.py`、`vocabulary/{concepts,governance,lexicon,rules}.py` 及对应测试 | PR14 | Alembic 迁移 `0008_pr14_drop_kb_doc_chunks.py` 升降级验证 + 全仓零 `KbDocChunk`/`kb_doc_chunks` 引用 |
| `kb_doc_trees.tree_json` 内的段落 `text` 与 `table_rows` | 目录骨架节点 + `[chunk_start, chunk_end)` 偏移，正文按需读 DocPack | `app/services/ingestion/worker_runner.py`、`app/services/evidence/reader.py`、`app/services/mcp_service.py` | PR14 | 实测落盘 `tree_json` 不含正文与 `table_rows`，`kb_inspect_doc` 与 `kb_read` 正常返回 |
| `HybridChunkIndexStore` 生产路径、`compute_sparse_vector`、`compute_local_dense_vector`、`allow_local_fallback` | `SearchIndexPort` + 唯一生产实现 `OpenSearchAdapter`（测试替身仅放 `tests/`） | `app/retrieval/index_backend.py`、`app/components/retrieval.py`、`app/services/evidence/search.py`、`app/services/publication/{delivery,indexer}.py` | PR14 | `app/` 零 `HybridChunkIndexStore` / `compute_local_dense_vector` / `allow_local_fallback` 引用；Embedding 故障反例验证拒绝发布 |
| RustFS `.f32.bin` 向量旁路（`build_dense_vector_sidecar_key` / `pack_dense_vectors_payload` / `unpack_dense_vectors_payload` / `persist_build_dense_vectors`） | OpenSearch `_source.dense_vec` + 原生 `_reindex` | `app/retrieval/index_backend.py`、`app/services/publication/{indexer,delivery,cleanup}.py`、`app/services/evidence/search.py` | PR14 | 全仓零 `.f32.bin` 读写与清理引用 |
| `_load_bounded_allowed_build_uids` 及全链路 `allowed_build_uids` 下推参数 | OpenSearch `(tenant_id, kb_id, generation)` 过滤 + 2× 超取 + `O(K)` `_apply_pg_visibility_gate` | `app/services/evidence/search.py`、`app/components/retrieval.py`、`app/pipelines/contracts.py`、`app/retrieval/opensearch_recall.py` | PR14 | 全仓零 `allowed_build_uids` 检索下推（保留 `rebuild.py` 局部构建校验变量重命名区分）；抓包确认查询不含全库 `build_uid` 数组 |
| `indexer.py:216` 对 `doc_title + heading_path` 的双重拼接 | 单一规范上下文前缀 + `query_instruction` | `app/services/publication/indexer.py`、`app/services/evidence/search.py` | PR14 | 单测断言发往 `/v1/embeddings` 的入库文本不含重复标题前缀、查询文本携带 `query_instruction` |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR14-AC01 | 在空库与 PR13 已有库执行 `alembic upgrade head` 并检查 `alembic check` | `kb_doc_chunks` 表与 3 个索引 cleanly 删除；无漂移；现有 `kb_doc_builds` / `kb_active_pointers` / `kb_doc_trees` 完整保留 | Alembic 升级日志与 schema 对比输出 |
| PR14-AC02 | 经真实 PG + RustFS + OpenSearch + Embedding 完成文档上传、发布、检索、精读（REST + MCP）与修订单置顶 | 全流程通过；PG 中无切片全文表，`kb_doc_trees.tree_json` 无正文与 `table_rows`；RustFS 无 `.f32.bin` 写入 | 端到端请求响应、PG 查询快照与 RustFS 对象列表 |
| PR14-AC03 | 向同一知识库灌入模拟大规模文档指针并执行在线检索 | OpenSearch 请求仅过滤 `(tenant_id, kb_id, generation)`，不含 `build_uid` 列表；PG 仅对召回候选 `K` 执行主键点查；已换版/废止/未生效构建被门控拦截 | OpenSearch 请求 DSL 日志、PG SQL 语句统计与命中结果 |
| PR14-AC04 | 注入 Embedding 网关故障：分别测试（a）新文档构建发布、（b）在线检索超时、（c）返回维度与契约不符 | （a）构建失败并保留旧生效版本可读，绝不写入伪向量或空向量发布；（b）在线检索降级 BM25 并返回 `degraded=true`；（c）健康检查/Release 激活拒绝启动 | 故障注入日志、版本状态与 API 响应 |
| PR14-AC05 | 执行文档标签在线修改与词库/概念治理任务 | `KbDocBuild.manifest_json` 更新并经 Outbox 触发 OpenSearch `_update_by_query` 刷新标签，随后按新标签检索命中；DocPack 原包未被篡改；词库/概念治理从 DocPack 正常读取 | 标签变更前后检索对比与 DocPack SHA-256 校验 |
| PR14-AC06 | 逐项执行删除与切换清单，运行 `test_cutover.py`、`test_architecture_constraints.py`、Ruff、mypy、deptry、lint-imports 与 pytest | 新入口全部 PASS；旧符号与双轨分支零引用；恢复 `HybridChunkIndexStore` 或伪向量写入被门禁拦截 | 零引用检索命令输出与全量自检报告 |

## 验证入口

- **后端静态与契约门禁**：`ruff check`、`ruff format --check`、`lint-imports`、`deptry`、`mypy`、`tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`。
- **数据库迁移验证**：在隔离 PostgreSQL 验证空库升级、从 `0007` 升级到 `0008`、`alembic check`。
- **集成验证**：通过真实 PG + RustFS + OpenSearch + Mock/真实 Embedding 服务验证上传发布、O(K) 门控、换版失败保留旧版、标签 Outbox 刷新、故障降级与 MCP 精读。

## 失败恢复与兼容

- **迁移策略**：来源版本 `0007_pr09_binding_backfill_fields`，目标版本 `0008_pr14_drop_kb_doc_chunks`。升级前预检确认所有活跃 `KbDocBuild` 均具备有效 `docpack_object_key` 且 OpenSearch 已完成目标代际索引同步；回退通过 Alembic downgrade 重建表结构并从 DocPack `chunks.json` 批量回灌（若有极端回滚需求）。
- **Outbox 投递失败恢复**：`UPSERT_INDEX` 与 `UPDATE_TAGS` 均具备幂等重试与死信告警；OpenSearch 瞬时不可用时任务保留在 Outbox 待退避重试，不影响 PG 主事务已提交状态。

## 范围边界与后续

- 本 PR 严格聚焦控制面/存储面/检索面单轨化与向量契约，不改变文档解析与视觉提供方协议。
- 视觉算子化配置解耦、PaddleOCR `/layout-parsing` 与 `mineru-vl-utils` 接入由 [PR15 视觉算子化与统一解析接入](PR15-vision-operatorization.md) 承接；本地 Office/PDF 引擎选型（路线 A `office-oxide` vs 路线 B `xberg`/`kreuzberg`）与单一 2D IR 收口在实测基准完成后定稿并纳入 PR15/PR16。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR14-AC01 | `migrations/versions/0008_pr14_drop_kb_doc_chunks.py`、`app/models/document.py`、`app/models/__init__.py`、`app/core/domain_contracts.py` | 真实 Docker PostgreSQL 16（`ragpro_pr13-postgres-1:25432`）隔离库 `loom_rag_pr14_alembic_test`：`uv run alembic upgrade 0007 -> 0008 -> alembic check -> downgrade 0007 -> upgrade head -> alembic check`；`tests/api/test_pr14_single_track.py::test_pr14_ac01_metadata_retires_kb_doc_chunks_table`；`KB_RUN_REAL_INTEGRATION=1 uv run pytest -q tests/integration/test_pr03_pg_persistence.py` | `0007` 为 26 张 `kb_*` 表含 `kb_doc_chunks`，升级 `0008` 后收敛为 25 张且 `to_regclass('public.kb_doc_chunks')=NULL`，`alembic check` 输出 `No new upgrade operations detected.`；降级 `0007` 与再升 `head` 均通过；`test_pr03_pg_persistence.py` 9/9 PASS | PASS | 无缺口 |
| PR14-AC02 | `app/services/publication/chunk_loader.py`、`app/services/ingestion/worker_runner.py`、`app/services/evidence/{reader,search}.py`、`app/services/mcp_service.py`、`app/components/retrieval.py` | `ENV=test uv run pytest -q tests/api/test_pr14_single_track.py::test_pr14_ac02_single_track_slim_tree_zero_sidecar_mcp_and_fail_closed`；真实 Docker PG16+RustFS+OpenSearch+Redis：`KB_RUN_REAL_INTEGRATION=1 uv run pytest -q tests/integration/test_pr06_worker_recovery.py tests/integration/test_pr07_publication.py` | 全链路上传/发布/检索/修订单置顶/REST+MCP 精读通过；`kb_doc_trees.tree_json` 无 `text`/`table_rows`；RustFS 零 `.f32.bin` 写入；OpenSearch 不可用时 fail-closed 返回 HTTP 503 / `50310`；真实基础设施集成 PR06+PR07 17/17 PASS | PASS | 无缺口 |
| PR14-AC03 | `app/services/evidence/search.py`、`app/retrieval/opensearch_recall.py`、`app/components/retrieval.py`、`app/pipelines/contracts.py` | `ENV=test uv run pytest -q tests/api/test_pr14_single_track.py::test_pr14_ac03_ok_visibility_gate_zero_build_uid_pushdown_and_one_shot_retry` | 45 篇活跃指针 + 8 条高相关脏构建下，OpenSearch 查询 DSL 正选 `filter` 零 `build_uid` 白名单下推（仅含 `tenant_id`/`kb_id`/`generation`），经 `O(K)` `_apply_pg_visibility_gate` 与单轮排除重试精准拦截全部脏构建 | PASS | 无缺口 |
| PR14-AC04 | `app/services/publication/indexer.py`、`app/services/evidence/search.py`、`app/services/health_service.py`、`app/services/releases/service.py` | `ENV=test uv run pytest -q tests/api/test_pr14_single_track.py::test_pr14_ac04_embedding_purity_build_failure_online_degradation_and_dim_rejection` | (a) P2_BULK Embedding 故障中止 v2 构建，保留 v1 可读且 OpenSearch 零伪向量；(b) P0_ONLINE 超时降级 BM25 返回 `_meta.degraded=true`；(c) 维度失配（返回 32 vs 契约 16）阻断 `/v1/health/ready`（HTTP 503）及 Release 发布激活 | PASS | 无缺口 |
| PR14-AC05 | `app/services/publication/mutations.py`、`app/services/publication/delivery.py`、`app/api/v1/routes/documents.py`、`app/services/vocabulary/{concepts,governance,lexicon,rules}.py` | `ENV=test uv run pytest -q tests/api/test_pr14_single_track.py::test_pr14_ac05_dynamic_tag_update_outbox_docpack_immutability_and_lexicon` | `PATCH /v1/documents/{doc_uid}/metadata` 原子更新 `manifest_json` 并派发 `UPDATE_TAGS` Outbox 触发 OpenSearch `_update_by_query`，新标签立即可检且冷读取器返回新标签，原 DocPack SHA-256 严格不可变 | PASS | 无缺口 |
| PR14-AC06 | 删除 `app/retrieval/index_backend.py`、`tests/fakes/*`、`tests/unit/test_cutover.py`、`pyproject.toml`（移除 `numpy`） | `uv run ruff check .`、`uv run ruff format --check .`、`uv run lint-imports`、`uv run deptry .`、`uv run mypy app`、`ENV=test uv run pytest -q tests/unit tests/api` | 静态门禁全绿（Ruff 0、Format 243/243、lint-imports 8/8、deptry 0、mypy 0）；`test_cutover.py` 60/60 PASS（零退役表/符号/参数引用）；`tests/unit` + `tests/api` 全量 407/407 PASS；无 `doc_title` 双重拼接且在线查询注入 `MODEL_EMBEDDING_QUERY_INSTRUCTION` | PASS | 无缺口 |

# PR08 统一证据与控制台

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖为 05、07

设计依据见[产品范围](../../PRODUCT.md)、[交互设计](../../DESIGN.md)、[领域契约](../DOMAIN_CONTRACTS.md) §3、6 和[流水线](../PIPELINES.md) §5、7。

## 问题与方案

不同读取入口各自过滤版本和权限，可能出现搜索正确、原件或精读却返回其他版本的情况。

将检索、精读、下载与预览收敛到 evidence 的共享查询。控制台串联真实上传、任务查询、命中定位和文档维护。

## 用户故事

1. 维护人员能从上传进度进入检索测试，并从命中跳转到对应原文。
2. 接入方用不同协议读取时得到同一授权范围内的现行证据。

## 实现决策与架构约束

- access 解析主体并与目标库求交。按绑定代际限制候选，PG 批量复核生效构建、生命周期、时间与关系。返回前对扩展证据、引用与表格执行相同核验。
- 控制台并列显示 active_version、active_build_uid、visible 和 latest_run，区分部分成功、空、失败和可重试。正文短锚点与引用元数据逐项对应，保留页码和定位精度。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 按最新任务推断可见版本、扁平 `document_service.py` 与 `table_service.py` 直接写、`retrieval_service.py`、`execute_claimed_ingest_run`、`fenced_update_document` | `app/services/evidence/`（`visibility.py`、`reader.py`、`tables.py`、`search.py`）纯只读读取生效指针；`documents/mutations.py`、`publication/tables.py`、`publication/mutations.py`、`ingestion/worker_runner.py` 负责写入 | REST (`/v1/retrieve`, `/v1/documents/*`, `/v1/tables/*`, `/v1/dify/retrieval`)、MCP (`kb_search`/`kb_inspect_doc`/`kb_read`/`kb_query_table`)、Web 控制台、单元/API/集成测试 | PR08 | `LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST` / `LEGACY_PRE_REFACTOR_OPAQUE_VALUES_ALLOWLIST` / `LEGACY_PRE_REFACTOR_PROTECTED_COLUMN_ALLOWLIST` 中 `document_service.py` 与 `table_service.py` 清零；`test_architecture_constraints.py` + `test_cutover.py` 51/51 PASS；`evidence/` 零写库 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 | 状态 |
| --- | --- | --- | --- | --- |
| PR08-AC01 | 经网关上传 Markdown 和中文 PDF，刷新再检索与精读 | 两份任务可恢复观察，8.2 和 PDF 第 1、2 页目标短语与独立预期一致，可跳到对应原文 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac01_ac02_upload_publish_and_cross_protocol_provenance`（真实 PG16 + RustFS + OpenSearch） | PASS |
| PR08-AC02 | 同一主体用 REST、MCP 搜索及精读，回放 Dify，再访问原件、页图、DOM、切片、归档和表格入口 | 各入口共享可见集合和版本，引用解析到同一构建，精度与原件相符 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac01_ac02_upload_publish_and_cross_protocol_provenance` | PASS |
| PR08-AC03 | 对两类样本分别换版、注入失败、重试并成功 | v1 可读且界面揭示 v2 失败。恢复后仅新内容可见，旧游标报告版本变化 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac03_ac07_replace_v2_failure_recovery_cursor_and_revocation` + `web/tests/pr08-evidence-console.test.tsx` | PASS |
| PR08-AC04 | B 主体证实哨兵存在，A 主体改库、复用 B 的引用、游标及资源标识 | 发现、分面、诊断和内容零泄露，直接越权拒绝 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac04_ac05_dual_principal_isolation_and_delete_all_endpoints` | PASS |
| PR08-AC05 | 已拿到引用后撤权，再恢复权限并删除，复用旧链接发新请求 | 撤权立即拒绝，删除后搜索零命中、原件和 DOM 404、MCP 读取失败，缓存入口遵守相同校验 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac04_ac05_dual_principal_isolation_and_delete_all_endpoints` + `test_pr01_ac10` | PASS |
| PR08-AC06 | 分别停 PG、停索引、查询无匹配词或返回降级成功 | 无法核验权限或版本时拒绝读取。依赖失败、真实空结果、降级有可区分反馈和 trace_id | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac06_fail_closed_pg_opensearch_empty_and_degraded` + `web/tests/pr08-evidence-console.test.tsx` | PASS |
| PR08-AC07 | 最新任务失败后从每个协议读取旧生效版并撤权 | 先读到同一生效构建，撤权后所有入口拒绝 | `tests/integration/test_pr08_evidence_closed_loop.py::test_pr08_ac03_ac07_replace_v2_failure_recovery_cursor_and_revocation` + `test_architecture_constraints.py` + `test_cutover.py` | PASS |

## 验证入口

从 `/console/` 使用真实依赖执行[固定回放](../../tests/fixtures/pr01_baseline/expected_evidence.json)。为 PDF 换版明确第二版变动短语及页码。参考[MCP 回归](../../tests/api/test_stage7_mcp.py)，逐入口存储脱敏结果。

## 失败恢复与兼容

读取失败按原任务查询恢复，版本变化从新游标开始。公开字段 ingest_status 和 latest_run_uid 仅作为只读投影，控制台改读生效版本与 latest_run。回切界面时仍由服务器实时授权，过期引用按当前规则重新解析。

## 范围边界与后续

本次为阶段 B 验收。任务丢失、重复激活、权限泄露、删除后可读、虚假成功任一出现均回到责任单元整改。完整协议预算和五模块验收在 PR12。

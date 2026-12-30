# PR27 解析算子模块化拆解、正交算子补齐与参数契约收口

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · [流水线设计](../PIPELINES.md) §3、§4 · [Haystack 运行时决策](../ADR-0001-haystack-v2-runtime.md) · 前置依赖：[PR15 视觉算子化接入](PR15-vision-operatorization.md)、[PR16 原生解析栈统一](PR16-native-parsing-unification.md)、[PR26 解耦式文档解析评测与回放工具](PR26-decoupled-parsing-eval-harness.md)

设计依据：[工程规范](../../BACKEND_GUIDELINES.md) §1.3、[架构约束检查](../../tests/unit/test_architecture_constraints.py)。本规格在保持既有入库 YAML 拓扑默认行为 100% 等价（由 PR26 基准快照零差异验证）的前提下，拆解 2,875 行单体闭包 [app/components/parsing.py](../../app/components/parsing.py)，补齐 4 个独立正交算子并修复全部缺失的 `OperatorSpec` 参数契约，为 PR28（分族入库流水线重塑）与 PR29（复杂文档表格/跨页表/合并单元格算法攻坚）建立清晰、独立可组合的算子目录。

## 问题与方案

### 问题

1. **巨石闭包耦合**：`app/components/parsing.py` 单文件达 2,875 行，全部 14 个算子揉在单个 ~2,000 行嵌套闭包 `build_ingest_handlers` 内，难以单独演进、定位瓶颈或复用单步算子。
2. **多粒度职责混杂**：`vision.resolve@1.0.0` 将“页级扫描/乱码 OCR 版面识别”与“元素级内嵌图表/公式分诊 VLM”绑死在一个算子中，导致 Office 文档无法只挂元素级配图解析；文档骨架打标 `tag_document_with_llm_skeleton` 仍硬编码在 `worker_runner.py` 流水线之外；表格规范化（KV 表头拆分、跨页续表拼接）与正文标题/目录修复绑在同一个 `structure.repair@1.0.0` 内无法独立编排。
3. **算子声明契约与底层能力严重脱节**：
   - `structure.repair@1.0.0` 底层读取了 `demote_toc_blocks`、`veto_pseudo_headings`、`merge_broken_headings`、`calibrate_outline_from_toc`、`demote_leaf_clause_headings` 5 个核心开关，但未登记在 `allowed_params` 中，YAML 配置会被编译器以 `40031` 直接拒绝；
   - `chunk.hybrid@1.0.0` 底层 `chunk_unified_dom` 支持 `profile`、`min_chunk_tokens`、`overlap_tokens`、`max_heading_tokens`、`always_emit_headings`、`table_str_augment` 等完整参数，但 `OperatorSpec` 仅暴露了 2 个参数；
   - `dom.assemble@1.0.0` 无法在 YAML 配置页窗大小，且 `doc.decode@1.0.0` 未暴露 `encoding_fallback`。
4. **存在零调用别名与空壳桩算子**：`page.resolve@1.0.0` 为 `vision.resolve@1.0.0` 的冗余协议别名，生产 YAML 零引用；`index.write@1.0.0` 仅将 `write_prepared=True` 后原样返回，并不执行真实索引写入（真实写入由 `app/services/publication/indexer.py` 承担）。

### 方案

1. **模块化拆解 `app/components/parsing/` 子包（删除单体 `app/components/parsing.py`）**：
   - 按单一职责拆分为 `specs.py`、`context.py`、`decoders.py`、`probe.py`、`vision_common.py`、`vision_page.py`、`vision_figure.py`、`dom.py`、`structure.py`、`chunking.py`、`tagging.py`、`bundle.py`、`__init__.py`。
   - 用强类型不可变 `IngestRuntimeDeps` 取代巨石闭包，各算子显式写入 `dom.metrics[...]`，`index.prepare@1.0.0` 优先从 `dom.metrics` 聚合算子指标。
2. **补齐 4 个独立正交算子，全量注册 16 个版本化解析算子**：
   - `vision.page_parse@1.0.0`（`document_ir/v1 -> document_ir/v1`）：专职扫描页/乱码页的分窗批处理与并发视觉解析；
   - `vision.figure_parse@1.0.0`（`dom_ref/v1 -> dom_ref/v1`）：专职内嵌图表/公式算力漏斗（递归兼容扁平节点与树形子树），完整暴露 `max_vision_elements`、`max_vlm_elements`、`skip_decorative`、`enable_zero_cost_xml`；
   - `table.normalize@1.0.0`（`dom_ref/v1 -> dom_ref/v1`）：独立表格规范化算子（`split_kv_headers`、`stitch_cross_page_tables`、`drop_empty_tables`）；
   - `tag.skeleton@1.0.0`（`("dom_ref/v1", "chunk_set/v1") -> "chunk_set/v1"`）：声明式骨架打标算子（`enable_llm`、`model_name`、`sample_chunks`、`max_excerpt_chars`），无数据库/标签池注入时优雅直通。
3. **补齐既有算子完整参数 Schema**：
   - `structure.repair@1.0.0` 完整暴露全部 10 个参数；
   - `chunk.hybrid@1.0.0` 完整暴露全部 8 个参数（可选覆盖项 `min_chunk_tokens` / `overlap_tokens` 登记于 `allowed_params` + `param_schema` 且不向 `default_params` 塞入 `None`，保证编译器静态校验与自适应推导兼容）；
   - `dom.assemble@1.0.0` 暴露 `window_pages` / `max_window_bytes` / `max_window_pixels`；`doc.decode@1.0.0` 暴露 `encoding_fallback`；`vision.resolve@1.0.0` 暴露元素预算参数。
4. **干净退役与唯一退出登记**：
   - PR27 直接物理删除 `page.resolve@1.0.0` 别名与 `index.write@1.0.0` 空壳桩，同步迁移受影响测试；
   - 既有 YAML 模板引用的 `vision.resolve@1.0.0` 收口为调用 `run_vision_page_parse` + `run_vision_figure_parse` 的薄组合算子（零重复逻辑），在 [docs/PIPELINES.md](../PIPELINES.md) 与本规格显式登记唯一退出 PR 为 **PR28**（在 PR28 讨论并切换分族 YAML 拓扑后彻底清除）。

## 用户故事

1. **解析流水线设计者**：可直接在 YAML 中按文档族自由组合 `vision.page_parse`、`vision.figure_parse`、`table.normalize`、`structure.repair`、`chunk.hybrid`、`tag.skeleton`，并调优全部底层开关而不再被编译器 `40031` 拦截。
2. **解析算法研发人员**：可在 `< 500` 行的独立模块内定位和修改单类算子，并用 PR26 评测回放盒一键验证默认路径零回归与调参前后指标变化。
3. **平台管理员**：通过 `GET /v1/admin/operators` 看到真实、完整的 16 个解析算子及其准确参数 Schema，不再看到冗余别名或空壳写算子。

## 实现决策与架构约束

- **目录归属与导入边界**：
  - `app/components/parsing/*` 归属 `app.components` 垂直层，保持 8 条 `import-linter` 契约与 `tests/unit/test_architecture_constraints.py` 白名单全绿；所有文件首行带 `# -*- coding: utf-8 -*-`，无延迟导入、无行业硬编码词汇。
- **端口类型与静态校验**：
  - `vision.figure_parse@1.0.0` 与 `table.normalize@1.0.0` 均采用 `dom_ref/v1 -> dom_ref/v1` 端口，支持在 `dom.assemble@1.0.0` 后按任意顺序编排；
  - `tag.skeleton@1.0.0` 采用 `("dom_ref/v1", "chunk_set/v1") -> "chunk_set/v1"` 双输入端口，与 `index.prepare@1.0.0` 端口对齐。
- **默认行为等价不变量**：
  - 所有新增参数默认值与重构前底层实现默认值完全一致，保证 PR26 锁定的 21 份真实业务文档快照与学术样本快照 **100% 零差异（Exact Snapshot Parity）**。

## 测试决策

- **模块化与契约单测（`tests/unit/test_pr27_parsing_operators_modularization.py`）**：覆盖子包结构、16 个算子注册、`structure.repair` 全 10 参数与 `chunk.hybrid` 全 8 参数编译及执行生效、4 个新算子在真实 Haystack DAG 内独立组合执行、退役符号零引用检查。
- **存量回归套件**：运行全部既有解析、编译器、检查点、性能与 API 闭环测试 + `test_cutover.py` + `test_architecture_constraints.py`。
- **PR26 基准零差异验证**：使用 `tools.parsing_eval` 复跑 `tests/datasets/` 21 份真实工程文档并与 PR26 基线快照执行逐文件 `diff`，要求 `SNAPSHOT PARITY: IDENTICAL (0 diffs)`。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 单体闭包文件 `app/components/parsing.py`（2,875 行） | `app/components/parsing/` 13 个职责单一子模块 | `app/components/builtin.py`、全部解析单测与评测适配器 | PR27 | `app/components/parsing.py` 已物理删除，全仓导入全部走包入口或公开子模块 |
| 协议别名 `page.resolve@1.0.0` | `vision.page_parse@1.0.0` | `tests/unit/test_stage4_parsing_operators.py` | PR27 | `app/`、`pipelines/`、`tools/`、`tests/` 零 `page.resolve@1.0.0` 业务调用 |
| 空壳写算子 `index.write@1.0.0` | 真实发布索引入口 `app/services/publication/indexer.py` | `tests/unit/test_stage4_parsing_operators.py`、`tests/unit/test_pipeline_compiler_and_executor.py`、`tests/api/test_stage3_rag_closed_loop.py` | PR27 | 生产与注册表零 `index.write@1.0.0`，在线写算子拦截 `40018` 由测试专用写算子独立验证 |
| 测试对私有辅助函数 `_stitch_cross_page_tables` / `_vision_page_result_to_resolved` 的直接导入 | `app.components.parsing.structure.stitch_cross_page_tables` 与 `app.components.parsing.vision_common.vision_page_result_to_resolved` | `tests/unit/test_pr25_parsing_pipeline_perf.py`、`tests/unit/test_vision_and_evidence_hardening.py` | PR27 | 零私有助手跨模块导入 |
| 复合过渡算子 `vision.resolve@1.0.0`（薄组合） | `vision.page_parse@1.0.0` + `vision.figure_parse@1.0.0` | `pipelines/{pdf-multimodal,native-pdf,image-vision,office-document}.yaml`、`app/pipelines/templates.py` | PR28 | 已登记在 `docs/PIPELINES.md` §4 与本规格，待 PR28 切换分族 YAML 拓扑后彻底删除 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR27-AC01 | 核查 `app/components/parsing/` 目录拆分、单文件行数与 16 个算子注册 | `app/components/parsing.py` 已删除，各子模块 `< 650` 行，16 个算子全部注册且 `import-linter`/`deptry`/`mypy`/`ruff` 全绿 | 目录统计、单测与静态检查输出 |
| PR27-AC02 | 经 `compile_pipeline` + `execute_pipeline` 传入 `structure.repair@1.0.0` 全部 10 参数及 `chunk.hybrid@1.0.0` 全部 8 参数 | 静态编译全部通过（原 5 个 `40031` 被拒开关恢复可用），且参数改动确定性改变 DOM 与切片结果 | `pytest` 编译与行为断言 |
| PR27-AC03 | 编排并执行包含 `vision.page_parse@1.0.0`、`vision.figure_parse@1.0.0`、`table.normalize@1.0.0`、`tag.skeleton@1.0.0` 的自定义 Haystack DAG | 4 个新算子均独立可编译可执行，分别产出准确视觉结果、规范化表格、打标分面与 `dom.metrics` 记录 | 自定义 DAG 执行测试日志 |
| PR27-AC04 | 扫描全仓验证 `page.resolve@1.0.0` 与 `index.write@1.0.0` 零残留，并验证在线图写算子 `40018` 门禁仍生效 | 退役算子零残留，`40018` 与 `test_cutover.py`、`test_architecture_constraints.py` 全绿 | 零引用检查与回归测试输出 |
| PR27-AC05 | 使用 PR26 评测工具复跑 `tests/datasets/` 21 份真实工程文档并与 PR26 基线快照执行逐字节对比 | 21/21 成功且输出 `SNAPSHOT PARITY: IDENTICAL (0 diffs)`；合成集与学术抽样全部通过 | `tools.parsing_eval` 比对日志 |

## 验证入口

- PR27 专项与全量解析回归：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr27_parsing_operators_modularization.py tests/unit/test_pr26_parsing_eval_harness.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_stage4_audit_fixes.py tests/unit/test_pipeline_compiler_and_executor.py tests/unit/test_pr25_parsing_pipeline_perf.py tests/unit/test_vision_and_evidence_hardening.py tests/unit/test_stage6_checkpoint_preview.py tests/unit/test_stage10_parsers_zstd.py tests/unit/test_pr10_format_matrix.py tests/api/test_stage3_rag_closed_loop.py tests/api/test_stage4_family_ingest_dags.py tests/unit/test_cutover.py tests/unit/test_architecture_constraints.py`
- PR26 基准快照零差异比对：`uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_pr27 --baseline-dir tests/datasets/.eval_out/user_baseline`
- 静态门禁：`uv run ruff check app tests tools && uv run ruff format --check app tests tools && uv run mypy app tools && uv run lint-imports && uv run deptry . && uv lock --check`

## 失败恢复与兼容

- 本 PR 不改变数据库 Schema、不修改已发布的 YAML 流水线模板，回退仅需还原代码提交，零数据迁移风险。

## 范围边界与后续

- **范围外**：本 PR 不修改 `pipelines/*.yaml` 拓扑顺序，不修改 `app/documents/decoders.py` 或 `app/documents/window_runner.py` 中的 `.doc` 表格解析/跨页续表/合并单元格算法。
- **后续承接**：PR28 与业务方评审并重塑各文档族的算子执行拓扑（同时退役 `vision.resolve@1.0.0` 并把 `worker_runner.py` 图外打标收归 `tag.skeleton@1.0.0`）；PR29 聚焦 `.doc`/PDF 表格识别、跨页续表、合并单元格与双栏目录树质量攻坚。

---

## PR 证据表（复制到实际 PR）

工作区基线：`refactor/25-ten-x-whole-repo-performance`（基线提交 `896dacf` + 当前工作区 PR26/PR27 变更）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR27-AC01：子包拆分、16 算子注册与静态架构门禁 | `app/components/parsing/`（13 模块，已删 `app/components/parsing.py`）与 `app/components/builtin.py` | `wc -l app/components/parsing/*.py`；`uv run ruff format --check app tests tools && uv run ruff check app tests tools && uv run mypy app tools && uv run lint-imports && uv run deptry . && uv lock --check`；`ENV=test uv run pytest -q --tb=short tests/unit/test_pr27_parsing_operators_modularization.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_architecture_constraints.py` | 13 模块共 3,438 行，单文件最大 `specs.py` 526 行（`< 650` 行）；282 文件格式全过、ruff 0 错、mypy 192 文件 0 错、lint-imports 8/8 KEPT、deptry 0 问题、uv lock 139 包一致；16 个解析算子全部注册通过 | PASS | 无；PR28 退役 `vision.resolve@1.0.0` 后重验注册数 |
| PR27-AC02：`structure.repair` 全 10 参、`chunk.hybrid` 全 8 参、`dom.assemble` 全 5 参、`doc.decode` 全 4 参静态编译与执行 | `app/components/parsing/{specs,structure,chunking,dom,decoders}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr27_parsing_operators_modularization.py::test_pr27_ac02_structure_and_chunk_full_param_contracts` | 原 5 个 `40031` 被拒结构参数及全部切块/归并/解码参数通过 `compile_pipeline` + `execute_pipeline`，参数切换确定性改变 DOM 与切块输出 | PASS | 无 |
| PR27-AC03：4 个新正交算子在真实 Haystack DAG 独立编译执行 | `app/components/parsing/{vision_page,vision_figure,structure,tagging}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr27_parsing_operators_modularization.py::test_pr27_ac03_four_new_operators_execute_in_haystack_dag`；`tests/api/test_stage3_rag_closed_loop.py::test_precheck_mixed_pdf_isolation_dify_and_admin_endpoints` | `vision.page_parse@1.0.0`、`vision.figure_parse@1.0.0`、`table.normalize@1.0.0`、`tag.skeleton@1.0.0` 全部独立编译运行通过，正确产出视觉节点、规范化表格、标签分面与 `dom.metrics`；管理端算子接口全部可见 | PASS | `vision.resolve@1.0.0` 保留至 PR28 切换分族 YAML 后彻底删除 |
| PR27-AC04：退役算子零残留与在线写算子 `40018` 门禁回归 | `app/components/parsing/`、`tests/unit/test_pipeline_compiler_and_executor.py`、`tests/unit/test_stage4_parsing_operators.py` | `rg -n "page\.resolve@1\.0\.0\|index\.write@1\.0\.0" app/ pipelines/`；15 目标定向解析/编译/架构/切口回归套件（含 `test_cutover.py`、`test_pr16_native_parsing_unification.py`、`test_stage4_family_ingest_dags.py` 等） | `app/` 与 `pipelines/` 零匹配（`RETIRED_OPS_ZERO_REFS_OK`）；15 目标套件 `167 passed, 1 deselected`（0 failed） | PASS | 见下方基线现存偏差说明（与 PR27 无关） |
| PR27-AC05：PR26 基准快照零差异验证 | `tools/parsing_eval/` 与 `app/components/parsing/**` | `uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_pr27 --baseline-dir tests/datasets/.eval_out/user_baseline`；OmniDocBench 12 篇原生 PDF 复跑比对 | 用户 21 份真实文档 `21/21 succeeded`、`697 headings, 250 tables, 979 chunks`、`SNAPSHOT PARITY: IDENTICAL (0 diffs)`；OmniDocBench 12 篇原生 PDF `IDENTICAL (0 diffs)` | PASS | 无 |

> **基线提交 `896dacf` 现存无关偏差记录（不在 PR27 改动范围内，未在本 PR 中修改非本域代码）**：
> 1. `tests/unit/test_vision_and_evidence_hardening.py::test_parse_element_single_step_formula_and_mineru_tight_crop_rescue`：基线提交 `896dacf` 在 `app/integrations/vision_spi.py:1136` 为 `element_tier == "ocr_only"` 增加了直走 `aio_content_extract(type="text")` 的快路径，跳过 `aio_two_step_extract`（原断言预期 `len(rescue_client.calls) == 1`，实测为 `0`）。PR27 未改动 `vision_spi.py`。
> 2. `tests/api/test_stage3_rag_closed_loop.py::test_document_closed_loop_blue_green_and_delete` 与 `test_tombstone_draft_exemption_and_amends_policy_cascade`：PR23 单引擎 Qdrant 稠密召回（`6887a8c`）在单文档库下总返回最邻近的活跃分块，且 `tests/fakes/embedding_fake.py:94` 在零词面重叠时仍给最低精排分 `0.35`，导致旧词条空结果断言收到活跃版块。两用例内的入库、DOM、切块与版本切换阶段均正常通过，且该文件中验证算子注册的 `test_precheck_mixed_pdf_isolation_dify_and_admin_endpoints` 已通过。

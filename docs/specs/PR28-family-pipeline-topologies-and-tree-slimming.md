# PR28 分族入库流水线定型、视觉算子拆分与目录树瘦身

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：PR27（解析算子模块化拆解与契约收口）。

设计依据：[流水线设计](../PIPELINES.md) §4、[PR27 规格](PR27-parsing-operator-modularization-and-contracts.md)、[工程规范](../../BACKEND_GUIDELINES.md) §1.3。

## 问题与方案

### 问题陈述

PR27 已拆分出 16 个解析算子，但当前生产入库 YAML 模板（`pipelines/*.yaml`、`app/pipelines/templates.py`）与 Worker 运行器（`app/services/ingestion/worker_runner.py`）仍存在 5 处结构缺陷：

1. **图外硬编码打标**：`worker_runner.py` 在 `execute_pipeline` 算出 `bundle_sha256` 之后，才在图外硬编码执行 `tag_document_with_llm_skeleton` 修改 `dom.tags` 与 `chunks`，导致 YAML 无法配置打标、离线评测无法复现打标，且索引包哈希未覆盖最终标签。
2. **元素级视觉时序倒挂**：`vision.resolve@1.0.0` 将整页视觉（`vision.page_parse`）与元素级插图识别（`vision.figure_parse`）绑在 `dom.assemble` 之前执行，导致页眉页脚装饰图在降级前被误送视觉模型、插图提示词拿到未修复的断行标题，且视觉识别产出的表格无法进入下游表格规范化。
3. **表格规范化双入口与跨 Sheet 误拼表**：`structure.repair@1.0.0` 仍保留 `stitch_cross_page_tables` 和 `split_kv_headers` 两个重复参数与表格执行逻辑；同时 `spreadsheet-table.yaml` 将每个 Sheet 映射为独立 `page_no`，运行默认跨页拼表会把相邻同列数工作表误拼成单表，且未挂 `vision.figure_parse@1.0.0` 导致工作表内嵌图片无法进入视觉解析。
4. **`native-pdf.yaml` 与 `pdf-multimodal.yaml` 完全重复**：无显卡内网环境缺少真正的纯 CPU 快速 PDF 模板。
5. **导航目录树膨胀**：`DOMNode.to_slim_outline_dict` 虽去除了正文 `text`，仍把全部 `paragraph` 叶子节点写入 PostgreSQL `kb_doc_trees.tree_json`，导致百页长文档单条记录膨胀至数 MB。

### 方案

1. 彻底退役过渡算子 `vision.resolve@1.0.0`（解析算子注册数由 16 收口为 15），并从 `structure.repair@1.0.0` 删除重复的 `stitch_cross_page_tables` 与 `split_kv_headers` 参数及内部表格逻辑，由 `table.normalize@1.0.0` 唯一负责表格规范化。
2. 为 `dom.assemble@1.0.0` 增加 `allow_partial_vision` 布尔参数（默认 `False`），支撑 `native-pdf.yaml` 作为真正的零视觉纯 CPU 快速通道（无 `vision.page_parse` / `vision.figure_parse`，扫描页优雅占位不抛 50304）。
3. 重排 6 套入库流水线（`pdf-multimodal`、`native-pdf`、`office-document`、`image-vision`、`spreadsheet-table`、`structured-text`），统一采用“整页视觉在 `dom.assemble` 前、插图视觉在 `structure.repair` 后、`table.normalize` 统一清洗表格、`tag.skeleton` 纳入图内位于 `index.prepare` 前”的干净链路；为 `spreadsheet-table` 挂入 `vision.figure_parse`（空资产 0.01 ms 跳过）并关闭跨页拼表；彻底删除 `worker_runner.py` 图外打标代码。
4. 瘦身 `DOMNode.to_slim_outline_dict` 与 `build_slim_outline_roots`：递归裁剪无子节点、无资产引用的 `paragraph` / `invisible_text` 叶子，将 Token 数聚合到父骨架节点；对无任何标题/表格/图件的纯平文本保留 1 个紧凑根摘要骨架节点以保证 `root_nodes` 非空。

## 用户故事

1. 作为知识库管理员，我希望在无 GPU 离线内网中选用 `native-pdf@1` 通道解析纯电子版 PDF，遇到个别扫描页时优雅标记跳过而不整篇失败，以便稳定完成大批量文档入库。
2. 作为知识库管理员，我希望上传带贴图或质检照片的 Excel 工作簿时既不会把不同 Sheet 误拼成同一张表，又能自动识别工作表中的内嵌图片。
3. 作为检索与解析工程师，我希望 PDF 和 Office 文档先完成页眉页脚降级和标题修复后再执行插图视觉解析，使页眉 Logo 不浪费视觉算力且视觉模型拿到准确章节标题。
4. 作为平台维护者，我希望文档骨架打标完全通过 `tag.skeleton@1.0.0` 在 DAG 内部声明式运行，且 `index.prepare@1.0.0` 的摘要哈希覆盖最终带标签切块。
5. 作为前端与数据库运维人员，我希望 `kb_doc_trees.tree_json` 仅存 `heading`/`table`/`figure`/`chart`/`formula`/`seal` 骨架与 `[chunk_start, chunk_end)` 区间，不因上万段落叶子膨胀拖慢查询。
6. 作为流水线作者，我希望如果误在 YAML 中引用已退役的 `vision.resolve@1.0.0` 或给 `structure.repair@1.0.0` 传已删除的表格参数，静态编译器能立即拒绝并给出明确错误码。

## 实现决策与架构约束

- **领域所有者**：解析算子归 `app/components/parsing/`，流水线模板与契约归 `app/pipelines/` 与 `pipelines/*.yaml`，入库编排归 `app/services/ingestion/worker_runner.py`。严格遵守 `import-linter` 分层与无行业硬编码门禁。
- **算子退役与参数切口**：
  - 彻底删除 `vision.resolve@1.0.0` 规格、处理函数与注册项，同步更新 `docs/PIPELINES.md` §4 退出记录。
  - 从 `structure.repair@1.0.0` 删除 `stitch_cross_page_tables`、`split_kv_headers` 及内部 `normalize_dom_tables` 调用（保留 8 个目录/标题/页眉页脚参数）。
  - 为 `dom.assemble@1.0.0` 新增 `allow_partial_vision: bool = False`，在无视觉上游时可声明式放行扫描页占位。
- **6 条入库流水线最终顺序**：
  - `pdf-multimodal`（10 节点）：`pdf.decode` -> `page.probe` -> `vision.page_parse(window_pages=32, mixed_missing=strict)` -> `dom.assemble` -> `structure.repair` -> `vision.figure_parse` -> `table.normalize(split_kv_headers=true, stitch_cross_page_tables=true, drop_empty_tables=false)` -> `chunk.hybrid(target_tokens=640, max_table_rows_per_chunk=12)` -> `tag.skeleton([tables, chunks])` -> `index.prepare([tables, tagged])`。
  - `native-pdf`（8 节点，`name: native-pdf`）：`pdf.decode` -> `page.probe` -> `dom.assemble(allow_partial_vision=true)` -> `structure.repair` -> `table.normalize(split_kv_headers=true, stitch_cross_page_tables=true, drop_empty_tables=false)` -> `chunk.hybrid` -> `tag.skeleton` -> `index.prepare`。
  - `office-document`（10 节点）：同 `pdf-multimodal`，首节点为 `office.decode`。
  - `image-vision`（10 节点）：`image.decode` -> `page.probe` -> `vision.page_parse` -> `dom.assemble` -> `structure.repair(demote_running_furniture=false)` -> `vision.figure_parse` -> `table.normalize(stitch_cross_page_tables=true)` -> `chunk.hybrid` -> `tag.skeleton` -> `index.prepare`。
  - `spreadsheet-table`（8 节点）：`sheet.decode` -> `page.probe` -> `dom.assemble` -> `vision.figure_parse` -> `table.normalize(split_kv_headers=true, stitch_cross_page_tables=false, drop_empty_tables=true)` -> `chunk.hybrid(profile=table)` -> `tag.skeleton` -> `index.prepare`。
  - `structured-text`（8 节点）：`text.decode` -> `page.probe` -> `dom.assemble` -> `structure.repair(demote_running_furniture=false)` -> `table.normalize(split_kv_headers=true, stitch_cross_page_tables=false, drop_empty_tables=false)` -> `chunk.hybrid` -> `tag.skeleton` -> `index.prepare`。
- **图内打标注入**：`worker_runner.py` 通过 `build_ingest_handlers` 注入 `taxonomy_pool_port`（单次构建内缓存标签池）、`tag_gateway`、`qos_priority`，并在 `exec_context` 传入 `llm_tagging_enabled` 与 `llm_tagging_model_name`；`tagging.py` 兼容参数与上下文配置，删除 `worker_runner.py` 原图外打标块。
- **目录树瘦身**：`to_slim_outline_dict` 仅递归保留骨架节点（`heading`/`table`/`figure`/`chart`/`formula`/`seal` 或含子节点/含 `asset_ref` 的节点），裁剪纯正文叶子并累计 `token_count`；`build_slim_outline_roots` 对无任何骨架节点的扁平纯文本文档产出 1 个紧凑根摘要节点，保证 `root_nodes` 非空且不含 `text`/`table_grid`。

## 测试决策

- **测试原则**：只验证外部可观测行为（静态编译校验、真实 Haystack DAG 执行结果、算子轨迹顺序、`KbDocTree.tree_json` 形态、打标分面落盘、退役算子被拒），严禁运行全量套件。
- **覆盖模块**：新增 `tests/unit/test_pr28_pipeline_topologies.py`，并定向迁移引用已退役 `vision.resolve@1.0.0` 或已删 `structure.repair` 表格参数的 6 个既有解析/DAG 测试文件。
- **测试先例**：参考 `tests/unit/test_pr27_parsing_operators_modularization.py`、`tests/unit/test_stage4_parsing_operators.py`、`tests/api/test_stage4_family_ingest_dags.py` 与 `tests/api/test_pr14_single_track.py`。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 复合过渡算子 `vision.resolve@1.0.0` | `vision.page_parse@1.0.0` + `vision.figure_parse@1.0.0` | `pipelines/*.yaml`、`app/pipelines/templates.py`、6 个解析与 DAG 测试文件 | PR28 | `rg "vision\.resolve@1\.0\.0" app/ pipelines/ tests/` 零命中，编译器拒绝未知算子 |
| `structure.repair@1.0.0` 的 `stitch_cross_page_tables` / `split_kv_headers` 参数与表格调用 | `table.normalize@1.0.0` | `app/components/parsing/{specs,structure}.py`、`test_pr27`、`test_stage4_parsing_operators.py` | PR28 | 传旧参数触发编译器 `40031` 拒绝 |
| `worker_runner.py` 图外骨架打标代码块 | 流水线内 `tag.skeleton@1.0.0` 节点 | `app/services/ingestion/worker_runner.py` | PR28 | 图外不再调用 `tag_document_with_llm_skeleton`，打标走算子轨迹与 `dom.metrics["tagging"]` |
| `native-pdf.yaml` 对 `pdf-multimodal` 的重复拷贝 | 独立纯 CPU `native-pdf`（`DEFAULT_NATIVE_PDF_INGEST_PIPELINE`） | `pipelines/native-pdf.yaml`、`app/pipelines/templates.py`、`test_stage4_audit_fixes.py` | PR28 | 编译摘要与 `pdf-multimodal` 明确不同，且零视觉节点 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR28-AC01 | 静态编译全部 6 个 `pipelines/*.yaml` 与 `INGEST_PIPELINE_TEMPLATES` 并核对注册算子列表 | 15 个解析算子全部注册；6 个 YAML 与 Python 模板编译摘要 100% 一致；`native-pdf` 无视觉节点且 `name == "native-pdf"`；`spreadsheet-table` 含 `vision.figure_parse` 且 `stitch_cross_page_tables == false` | `pytest` 编译与摘要断言 |
| PR28-AC02 | 尝试编译含 `vision.resolve@1.0.0` 或给 `structure.repair@1.0.0` 传 `stitch_cross_page_tables=True` 的流水线 | 均被 `compile_pipeline` 拒绝（未知算子 / `40031` 非法参数），且全仓 `app/`、`pipelines/`、`tests/` 零 `vision.resolve@1.0.0` 引用 | 反例断言与 `rg` 零引用输出 |
| PR28-AC03 | 执行含扫描页的 PDF 走 `native-pdf@1`，以及含页眉 Logo + 正文插图的文档走 `pdf-multimodal@1` | `native-pdf@1` 无需视觉模型优雅完成并产出占位告警；`pdf-multimodal@1` 中 `structure.repair` 先于 `vision.figure_parse` 执行，页眉 Logo 不触发视觉调用 | 定向 DAG 执行与轨迹顺序断言 |
| PR28-AC04 | 通过 Worker 入口执行入库并配置知识库受控标签池 | `tag.skeleton@1.0.0` 出现在算子轨迹中，`chunks` 携带正确标签分面，`worker_runner.py` 不存在图外二次打标 | API / Worker 测试与代码检查 |
| PR28-AC05 | 对含 100+ 段落的多章节文档和无标题单段文档生成 `slim_tree_payload` | 多章节文档 `tree_json` 零 `paragraph` 叶子且保留全部 `heading`/`table`/`figure` 与聚合 `token_count`/`chunk_start`/`chunk_end`；无标题文档保留 1 个紧凑根骨架且不含 `text`/`table_grid` | 单测与 `test_pr14_single_track.py` 断言 |

## 验证入口

- 退役零引用：`rg -n "vision\.resolve@1\.0\.0" app/ pipelines/ tests/`
- 定向测试：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr28_pipeline_topologies.py tests/unit/test_pr27_parsing_operators_modularization.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_stage4_audit_fixes.py tests/unit/test_pipeline_compiler_and_executor.py tests/unit/test_stage6_checkpoint_preview.py tests/unit/test_pr25_parsing_pipeline_perf.py tests/api/test_stage4_family_ingest_dags.py tests/api/test_pr14_single_track.py tests/api/test_pr24_configurable_taxonomy.py tests/unit/test_architecture_constraints.py`

## 失败恢复与兼容

- 本 PR 不涉及数据库表结构迁移；既有已落盘 DocPack 仍可读，新入库按新版 6 套模板与瘦身 `tree_json` 写入。回退只需还原提交。

## 范围边界与后续

- **范围外（明确不做）**：**不实现 Markdown / HTML 外部图床链接（`http://`/`https://`）的图片下载与拉取**；不修改 Office/PDF 底层解码算法（由 PR29、PR30 承接）；不修改在线检索侧邻块上下文策略（由 PR31 承接）。

---

## PR 证据表（复制到实际 PR）

工作区基线：`refactor/25-ten-x-whole-repo-performance`（基线提交 `896dacf` + 当前工作区 PR26–PR31 变更）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR28-AC01：6 套 YAML/模板编译一致与 15 算子注册 | `pipelines/*.yaml`、`app/pipelines/{templates,__init__}.py`、`app/components/parsing/specs.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr28_pipeline_topologies.py tests/unit/test_pr27_parsing_operators_modularization.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_stage4_audit_fixes.py tests/unit/test_pipeline_compiler_and_executor.py` | 15 个解析算子全部注册；6 套 YAML 与 Python 模板摘要 100% 一致；`native-pdf` 无视觉节点且 `name == "native-pdf"`；`spreadsheet-table` 含 `vision.figure_parse` 且关闭跨表拼接 | PASS | 无 |
| PR28-AC02：`vision.resolve` 与重复表格参数彻底退役 | `app/components/parsing/{specs,vision_figure,structure,__init__}.py`、`docs/PIPELINES.md` | `rg -n "vision\.resolve@1\.0\.0" app/ pipelines/ tests/`；`test_pr28_pipeline_topologies.py` 反例断言 | 全仓 `app/`、`pipelines/`、`tests/` 零 `vision.resolve@1.0.0` 匹配；编译引用 `vision.resolve@1.0.0` 或给 `structure.repair` 传 `stitch_cross_page_tables`/`split_kv_headers` 均被静态编译器拒绝 | PASS | 无 |
| PR28-AC03：`native-pdf` 纯 CPU 占位与新视觉顺序 | `app/components/parsing/dom.py`、`pipelines/{native-pdf,pdf-multimodal}.yaml` | `test_pr28_pipeline_topologies.py` + `tests/api/test_stage4_family_ingest_dags.py` + `tests/unit/test_stage6_checkpoint_preview.py` + `tests/unit/test_pr25_parsing_pipeline_perf.py` | `native-pdf@1` 遇扫描页优雅占位无 50304；`pdf-multimodal@1` 中 `structure.repair` 先于 `vision.figure_parse` 执行，页眉 Logo 被降级不触发视觉调用 | PASS | 无 |
| PR28-AC04：`tag.skeleton@1.0.0` 图内打标与图外代码清除 | `app/services/ingestion/worker_runner.py`、`app/components/parsing/tagging.py` | `tests/api/test_pr24_configurable_taxonomy.py` + `tests/unit/test_pr28_pipeline_topologies.py` | `tag.skeleton@1.0.0` 纳入算子轨迹，标签分面正常写入 `chunks`，`worker_runner.py` 原图外打标块已删除 | PASS | 无 |
| PR28-AC05：`kb_doc_trees.tree_json` 段落叶子裁剪与全仓门禁 | `app/pipelines/contracts.py`、`worker_runner.py` | `tests/api/test_pr14_single_track.py` + `tests/unit/test_pr28_pipeline_topologies.py`；全仓静态门禁（`ruff format --check`、`ruff check`、`mypy app tools`、`lint-imports`、`deptry .`、`uv lock --check`） | 多章节文档 `tree_json` 零 `paragraph` 叶子并保留聚合 `token_count`/`chunk_start`/`chunk_end`；无标题单段文档保留 1 个紧凑根骨架；Worker 定向套件 79 passed + 联合门禁 120 passed，ruff/mypy/lint-imports(8/8)/deptry/uv lock 全绿 | PASS | 无 |

# PR29 Office 列表与表格合并修复、OOXML 零成本直提与切块预算加固

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：PR27、PR28（可与 PR28 并行开发，文件集合零重叠）。

设计依据：[流水线设计](../PIPELINES.md)、[PR16 原生解析栈统一](PR16-native-parsing-unification.md)、[PR26 评测基线](PR26-decoupled-parsing-eval-harness.md)。

## 问题与方案

### 问题陈述

对 `tests/datasets/` 真实企业 `.doc`/`.docx`/`.xls` 文档集与 `office-oxide==0.1.17` 的实测暴露出 5 类高危缺陷：

1. **【P0】Word / PPT 自动编号与项目符号列表 100% 静默丢失**：`office-oxide` 对 `<w:numPr>` 段落输出 `{"type": "list", "items": [{"content": [...]}], "level": 0}`，而 `_emit_office_elements`、`_office_block_text` 与 `_emit_office_content_images` 均未处理 `type == "list"`。实测单份制度 `.doc` 文档丢失 296 个列表块、单份施工方案 `.docx` 表格单元格内丢失 44 个列表块与全部自动编号序号。
2. **Word 表格单元格内嵌图丢失且整篇文档挤在第 1 页**：`_emit_office_elements` 在 `elem_type == "table"` 时仅抽单元格文字，忽略单元格内图片（实测单份方案丢失 14 张表内附图）；且遇到 `page_break` 直接 `continue`，导致单节多页 Word 全标为 `page_no = 1`。
3. **老二进制 `.doc` 表格列错位、数字子表头漏检与全宽横幅重复膨胀**：
   - 二进制 `.doc` 表格因各行边界 twips 漂移常出现右端缺列行（如前 4 行 8 列、后 30 行 7 列），导致尾部单元格覆盖不完整。
   - `_detect_header_row_count` 在子表头含纯数字（如 `10月` 下方分列 `10`、`11`、`13`）时即使左侧列存在显式纵向合并 `row_span >= 2`，仍被纯数字规则否决导致二级表头丢失。
   - 表格首行为全宽单值横幅（如 `工作票1：...` 横跨全部列）时，`_flatten_header_rows` 将数十字符横幅拼进每一列列名，造成每块重复十余次。
4. **Stage 0 `ZERO_COST_XML` 空壳**：PR16 切换至 `office-oxide` 后，OOXML `.docx`/`.xlsx`/`.pptx` 中的 `<c:chart>` 缓存数值表与复杂 `<m:oMath>` 分式/上下标公式未再填充零成本直提通道。
5. **`chunk.hybrid` 存在 3 处确定性切块缺陷**：
   - `partition_table_rows_safecut` 只卡 `max_rows_per_chunk=12` 不卡 Token 预算，导致长文本表格与宽表切出 3,000–6,000 Token 巨块（真实数据集 `附录A` 与 `附录E` 健康分块比分别低至 `0.0` 与 `0.125`）。
   - `_decompose_unit_to_atoms` 硬切步长使用 `max_chars = max(cap * 2, 120)`，中文 1 字约 1 Token 导致硬切单块膨胀至 2 倍预算。
   - `_coalesce_drafts` 合并兄弟短子节并将 `heading_stack` 上卷至父章后留有空 `pass`，未同步更新 `prev.section_heading`，造成 `parent_node_id` 与目录树切块区间错位。

### 方案

1. 在 `app/documents/decoders.py` 的 Office 解析段全面支持 `list` 递归解析（正文流、表格单元格、文本框与内嵌图片）、表格单元格内嵌图抽取以及基于 `page_break` 的逻辑页码递增。
2. 在 `_office_table_grid` 补齐二进制 `.doc` 右端缺列行的网格对齐；在 `app/documents/table_span.py` 修复显式 `vmerge_coords` 下的多级数字子表头识别与全宽单值横幅标题剥离（通过 `LogicalTableGrid.banner_title` 单次呈现，绝不破坏既有 `TableGrid.to_expanded_rows()` 契约）。
3. 新增 `app/documents/ooxml_enrich.py`（基于已安装的 `lxml` + 有界 `zipfile`，禁用 XXE 与网络），从 OOXML 包直提 `<c:chart>` 缓存分类/数值行及复杂 `<m:oMath>` LaTeX 公式，打通 Stage 0 `ZERO_COST_XML`。
4. 升级 `partition_table_rows_safecut` 支持 `max_rows_per_chunk` 与 `max_tokens_per_chunk` 双预算卡控并在 `chunker.py` 接入 `body_budget`；修复 `_decompose_unit_to_atoms` 中文 Token 步长与 `_coalesce_drafts` 父标题节点上卷引用。

## 用户故事

1. 作为业务检索用户，我希望 Word 制度和施工方案里的所有自动编号条款、多级列表以及表格单元格内的分条要点都能完整入库被搜到，不再整段消失。
2. 作为工程审核人员，我希望 Word 表格单元格里的现场照片和设备示意图能被自动抽入资产池并交给视觉模型解析，不再漏图。
3. 作为文档审阅者，我希望带有分页符的多页 Word 文档具有递增的逻辑页码，且老 `.doc` 里的复杂合并单元格表格（如“月份+日期”二级表头、全宽表名横幅、右端不齐行）能被规整成干净准确的 Markdown 表格。
4. 作为向量检索运维人员，我希望宽表和长说明评审表按“行数上限 + Token 预算上限”双约束切块，单个表格切块不再超长被 Embedding 截断。
5. 作为文档编写者，我希望 `.docx`/`.xlsx`/`.pptx` 中原生绘制的图表数值和分式/上下标公式在无 GPU 时也能零成本提取出精确数值与 LaTeX。

## 实现决策与架构约束

- **领域所有者**：解码与 OOXML 增强归 `app/documents/decoders.py`（仅 Office 段）与 `app/documents/ooxml_enrich.py`，表格逻辑网格归 `app/documents/table_span.py`，切块器归 `app/documents/chunker.py`。全文件必须带 `# -*- coding: utf-8 -*-` 头，且严禁在 `app/**` 出现任何行业禁用词。
- **Office `list` 递归规则**：
  - `_office_block_text`、`_emit_office_content_images`、`_emit_office_elements` 统一支持 `elem_type == "list"` 与嵌套 `items`；有序列表保留序号前缀（如 `1. `），无序列表保留 `- ` 前缀，保留原有字体/字号/加粗格式。
- **表格单元格抽图与逻辑分页**：
  - `elem_type == "table"` 在产出 `table` 节点的同时扫描全部单元格 `content` 抽取内嵌图片生成 `figure` 节点并写入 `dom.assets`。
  - `decode_office` 维护跨节递增的 `current_page_no`，遇到 `page_break`（且当前页已有内容）时递增 `current_page_no` 并为每个逻辑页生成 `DocumentPage`。
- **表格网格与多级表头规则**：
  - 保持 `TableGrid.to_expanded_rows()` 既有水平填充语义不变，避免破坏存量单测。
  - `_office_table_grid` 对缺列行补齐尾部单元格覆盖至 `max_cols`。
  - `_detect_header_row_count` 若检测到 `vmerge_coords` 中存在 `(header_count, col)` 显式纵向跨行延续，即使子表头为纯数字（如日期/编号）也纳入复合表头。
  - `_flatten_header_rows` 识别首行全宽单值横幅（`num_cols >= 2` 且非空去重值仅 1 个，且下一行有 `>= 2` 个不同列名），将其抽离至 `LogicalTableGrid.banner_title` 单次渲染，不再污染全部列名。
- **OOXML 零成本直提**：
  - 仅针对 ZIP 容器格式（`.docx`/`.xlsx`/`.pptx`）在已通过 `validate_zip_archive_bounded` 后执行，使用 `lxml.etree.XMLParser(resolve_entities=False, no_network=True)`，单文件失败仅记 debug 日志不阻塞主解码。
- **切块 3 项修复**：
  - `partition_table_rows_safecut(grid, max_rows_per_chunk=12, *, max_tokens_per_chunk=None, header_tokens=0)` 在行组累加与超大 `RowspanGroup` 切片时同时遵守行数与 Token 双上限。
  - `_decompose_unit_to_atoms` 按实际 `_estimate_token_count` 步进切片（中文优先步长 `<= cap`），保证任意硬切原子不超过 `cap` Token。
  - `_coalesce_drafts` 接收 `heading_by_id` 映射，在兄弟短子节上卷至父章时同步把 `prev.section_heading` 更新为对应父级 `DOMNode`。

## 测试决策

- **测试原则**：用构造的真实 `.docx`（含 `<w:numPr>` 列表、表内列表、表内 PNG、分页符、`<c:chart>`、`<m:oMath>` 分式）、合成二进制 `.doc` 缺列/多级数字表头/横幅 `TableGrid`、超宽超长表格与长中文无标点段落进行外部行为验证，并在真实 `tests/datasets/` 样本上用 `tools.parsing_eval` 复测 `healthy_token_ratio` 与列表召回提升。
- **严禁运行全量套件**：只运行 PR29 新增单测与直接相关的解析/切块/架构测试。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `_emit_office_elements` 静默忽略 `list` 与 `page_break` | 递归列表发射与逻辑页码递增 | `app/documents/decoders.py` | PR29 | 列表与多页分页单测通过 |
| `_coalesce_drafts` 中未更新 `section_heading` 的空 `pass` 占位 | `heading_by_id` 父节点回溯更新 | `app/documents/chunker.py` | PR29 | 上卷合并切块的 `node_id`/`parent_node_id` 归属父章 |
| `partition_table_rows_safecut` 单一按行切片逻辑 | 行数 + Token 双预算 `safeCut` | `app/documents/table_span.py`、`app/documents/chunker.py` | PR29 | 宽表/长文本表切块全部受控于 `target_tokens` |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR29-AC01 | 解析含正文有序/无序/嵌套列表及表格单元格内列表的 `.docx`（及真实 `.doc` 样本） | 全部列表项文字完整落入 DOM 与切块，表格单元格内列表无丢失 | `test_pr29_office_tables_and_chunking.py` 断言 |
| PR29-AC02 | 解析含表内 PNG 图片与 3 处显式 `page_break` 的 `.docx` | 表内图片注册进 `dom.assets` 并产出 `figure` 节点；逻辑页码递增至 `1..4` 且产出对应 `DocumentPage` | 单测断言 |
| PR29-AC03 | 处理缺列 `.doc` 表格、`10月`+`10/11/13` 纵向合并多级数字表头及全宽标题横幅表格 | 网格列数矩形对齐；`header_row` 展平为 `10月/10` 等且保留横幅标题单次输出；`TableGrid.to_expanded_rows()` 既有契约无回归 | `test_pr29` 与 `test_pr15`/`test_pr16` 断言 |
| PR29-AC04 | 解析含 `<c:chart>` 缓存数据和 `<m:oMath>` 分式/上下标的 `.docx` | 零 VLM 调用下提取出图表数值行与 LaTeX 公式（`\frac`、`^`、`_`） | 单测断言 |
| PR29-AC05 | 对每行 200+ 字的 12 行评审表、1500 字无标点中文段及兄弟短子节执行 `chunk_unified_dom` | 表格自动拆为多块且每块不超 `target_tokens`；无标点中文原子 `<= body_budget`；兄弟短子节合并后 `section_heading` 与 `parent_node_id` 准确指向父章；真实 `tests/datasets/` `附录A`/`附录E` 健康分块比显著提升 | 单测与 `tools.parsing_eval` 实测前后对比 |

## 验证入口

- 定向测试：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr29_office_tables_and_chunking.py tests/unit/test_pr16_native_parsing_unification.py tests/unit/test_pr10_format_matrix.py tests/unit/test_pr15_vision_operatorization.py tests/unit/test_stage10_parsers_zstd.py tests/unit/test_architecture_constraints.py`
- 真实文档集回归：`uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_pr29`

## 失败恢复与兼容

- `ooxml_enrich.py` 遇损坏或非标准 OOXML 局部节点时降级跳过，不影响主体文本/表格解码；不修改数据库 Schema。

## 范围边界与后续

- **范围外**：不修改 PDF 解码、双栏排序或扫描页裁图（由 PR30 承接）；老二进制 `.doc` 内嵌 OLE Equation 3.0 公式图元直接走视觉公式算子，不自写二进制 MTEF 解析器。

---

## PR 证据表（复制到实际 PR）

工作区基线：`refactor/25-ten-x-whole-repo-performance`（基线提交 `896dacf` + 当前工作区 PR26–PR31 变更）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR29-AC01：Office 正文与表内 `list` 递归解析 | `app/documents/decoders.py`（`_office_list_lines`、`_emit_office_list_nodes`、`_office_block_text`） | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr29_office_tables_and_chunking.py`；`uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_pr30` | 合成 `.docx` 正文/嵌套/表内列表 100% 保留；真实样本《安全工作规程 第1部分》提取文本由 297,888 B 增至 719,868 B（+141.7%），青岩站方案由 279,672 B 增至 373,919 B（+33.7%） | PASS | 无 |
| PR29-AC02：表内内嵌图与 `page_break` 逻辑分页 | `app/documents/decoders.py`（`_emit_office_elements`、`decode_office`） | `test_pr29_office_tables_and_chunking.py`；`tools.parsing_eval` 实测 | 表内 PNG 写入 `dom.assets` 并产出 `figure`；显式分页符正确递增 `page_no`（第1部分样本 7 -> 18 页、青岩站 3 -> 5 页） | PASS | 无 |
| PR29-AC03：`.doc` 缺列补齐、纵向合并数字子表头与全宽横幅剥离 | `app/documents/{decoders,table_span}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr29_office_tables_and_chunking.py tests/unit/test_pr16_native_parsing_unification.py tests/unit/test_pr15_vision_operatorization.py tests/unit/test_pr10_format_matrix.py tests/unit/test_stage10_parsers_zstd.py` | 缺列网格补齐矩形覆盖；`10月`+`10/11/13` 展平准确；全宽横幅剥离至 `banner_title` 单次输出；47 passed（既有 `to_expanded_rows` 契约零回归） | PASS | 无 |
| PR29-AC04：OOXML `<c:chart>` 与 `<m:oMath>` 零成本直提 | `app/documents/ooxml_enrich.py`、`app/documents/decoders.py` | `test_pr29_office_tables_and_chunking.py`（安全 `lxml` 禁 XXE/网络） | 零 VLM 下提取图表数值二维表写入 `native_chart_rows`/`table_grid`，分式/上下标转写规范 LaTeX | PASS | 无 |
| PR29-AC05：表格双预算切块、中文硬切步长与兄弟短子节上卷 | `app/documents/{table_span,chunker}.py` | `test_pr29_office_tables_and_chunking.py`；21 份真实文档评测 `tools.parsing_eval` | 21/21 成功（均耗 159.7 ms），`avg_chunk_contract=0.9963`，总块数 979 -> 1487（`附录A` 1 -> 4 块、`附录E` 8 -> 80 块消除巨块截断）；中文无标点硬切与兄弟短子节上卷断言全过 | PASS | 无 |

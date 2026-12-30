# PR30 数字 PDF 版面阅读顺序、字号信号、三线表与多模态插图裁切贯通

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：PR28（`vision.figure_parse` 位于 `dom.assemble` 与 `structure.repair` 之后）、PR29。

设计依据：[流水线设计](../PIPELINES.md)、[PR15 视觉算子化接入](PR15-vision-operatorization.md)、[PR16 原生解析栈统一](PR16-native-parsing-unification.md)、[PR26 学术真值基线](PR26-decoupled-parsing-eval-harness.md)。

## 问题与方案

### 问题陈述

当前数字 PDF 与扫描 PDF 解析存在 5 处关键质量断链：

1. **多栏 PDF 阅读顺序错乱**：`decode_pdf` 直接按全页 `(y, x)` 排序，双栏/多栏论文、行业标准与手册的左右两栏同行文字被交叉拼成乱句。
2. **数字 PDF 缺失字号与加粗信号**：`_extract_text_and_bboxes_from_textpage` 未提取 `font_size_pt` 与 `is_bold`，导致 `structure_analyzer.py` 的排版字号标题提拔对无编号数字 PDF 完全失效，目录树退化成扁平列表。
3. **无竖线三线表漏检**：`decode_pdf` 仅使用 `pdfplumber.find_tables()` 默认线框策略，对学术论文、国标与金融报告中最常见的无竖线三线表几乎检不出，退化成破碎文本行。
4. **图文混排数字 PDF 100% 丢图**：只要数字 PDF 页内文字达到阈值，就不会触发整页视觉，而 `decode_pdf` 未抽取 PDF 内嵌 XObject 图片，导致架构图、电路图、流程图全部丢失。
5. **扫描 PDF 内嵌插图未裁图送 VLM**：`vision.page_parse@1.0.0` 从 MinerU / PaddleOCR 拿到 `figure`/`chart` 坐标框后未从页面光栅图裁出子图写入 `dom.assets`，导致下游 `vision.figure_parse@1.0.0` 拿不到图像字节去调 Level-B Qwen-VLM 解读示意图。

### 方案

1. 新增轻量布局模块 `app/documents/pdf_layout.py` 并在 `app/documents/decoders.py`（PDF 段）接入四项原生能力（全部复用已安装的 `pypdfium2`、`pdfplumber`、`pikepdf`、`Pillow`，零新增重依赖）：
   - **递归 XY-Cut 多栏阅读顺序**：先按水平投影切分跨栏通栏带（标题、通栏表），再在栏带内按竖向空白槽递归划分左右多栏，逐栏从上到下排序。
   - **行级 `font_size_pt` 与 `is_bold` 提取**：利用 `pypdfium2` 字符字号/字重接口（或 `pdfplumber` `chars` 回退）为每个数字 PDF 正文行写入精确字号与加粗标志。
   - **三线表有界二阶段检出**：先跑默认线框策略；当存在未覆盖的横线簇（`>= 3` 条水平线段）时运行 `vertical_strategy="text", horizontal_strategy="lines"` 回退，并施加“必须命中至少 2 条真实横线 + 行列数 `>= 2` + 非双栏长正文密度检查”防误报护栏。
   - **数字 PDF 内嵌 XObject 图片抽取**：对非扫描页从 `pikepdf` `page.images` 提取合法光栅图（过滤 `< 48x48` 装饰微图、蒙版与超大像素炸弹，单页上限 16 张），匹配 `pdfplumber` 图像坐标并注册进 `dom.assets` 产出 `figure` 节点。
2. 在 `app/components/parsing/vision_page.py` 与 `vision_common.py` 中，于清空 `page.image_bytes` 之前，针对视觉引擎检出的 `figure`/`chart`/`image` 区域（面积占整页 `1.5%..90%` 且裁出尺寸 `>= 48x48` px）用 Pillow 按 `bbox` 裁图、以 SHA-256 去重写入 `dom.assets`，并把 `asset_ref` 与 `meta["asset_id"]` 绑定到对应视觉节点，使 PR28 新链路中的下游 `vision.figure_parse@1.0.0` 自动接手完成 Level-B VLM 语义解读。

## 用户故事

1. 作为技术文档检索用户，我希望双栏论文和双栏产品手册在无 GPU 时也能按左栏读完再读右栏的正确顺序切块，不再左右串行乱码。
2. 作为知识库管理员，我希望没有 `1.1` / `第一章` 编号的方案书和学术 PDF 也能通过字号和加粗信号自动构建清晰的层级目录树。
3. 作为金融与标准分析人员，我希望数字 PDF 中的三线表被还原为结构化 `TableGrid` 表格节点而不是散乱文本行。
4. 作为工程架构师，我希望电子版 PDF 里的架构图、流程图以及扫描版 PDF 里的配图框都能自动进入 `dom.assets` 并由 `vision.figure_parse@1.0.0` 送入视觉模型解析。
5. 作为系统运维人员，我希望所有 PDF 增强逻辑在 CPU 毫秒级完成且受像素/数量预算保护，不引入新重型依赖，也不拖慢现有单栏简单 PDF 的解析速度。

## 实现决策与架构约束

- **领域所有者**：PDF 布局与抽取辅助归 `app/documents/pdf_layout.py` 与 `app/documents/decoders.py`（PDF 段），扫描页子图裁切归 `app/components/parsing/{vision_page,vision_common}.py`。全文件带 `# -*- coding: utf-8 -*-` 头，严禁在 `app/**` 使用任何行业禁用词。
- **XY-Cut 多栏切分约束**：
  - 仅在垂直空白槽宽度 `>= 35`（`[0, 1000]` 归一化坐标）、左右两侧各有 `>= 3` 个元素且跨槽元素占比 `< 5%` 时切分多栏（最多递归 3 栏），单栏文档严格保持原有从上到下顺序，零误切风险。
- **字号与加粗提取**：
  - 通过 `pypdfium2.raw.FPDFText_GetFontSize` 与 `FPDFText_GetFontWeight` / `FPDFText_GetFontInfo`（按行取字符众数/加权中位字号与粗体判定）零额外文件打开开销即可完成，无需对纯文本页强制打开 `pdfplumber`（保持 PR25 性能收益！）。
- **三线表防误报约束**：
  - 仅当 `line_or_rect_op_count >= 2` 且存在 `>= 3` 条未落入线框表区域的水平线条时触发 `vertical_strategy="text", horizontal_strategy="lines"`；候选表必须同时满足：至少覆盖 2 条水平规则线、`num_rows >= 2`、`num_cols >= 2`、单元格平均字符长度不超过长段落阈值（避免把双栏正文误判为表格）。
- **数字 PDF XObject 抽取与扫描页子图裁切预算**：
  - 单页最多抽取 `16` 张内嵌图，跳过 `< 48x48` px、超 2500 万像素或纯遮罩流；扫描页子图裁切限定归一化面积 `1.5%..90%`、最小 `48x48` px，按 SHA-256 去重写入 `dom.assets`，裁切完成后照常释放 `page.image_bytes` 保持内存有界。

## 测试决策

- **测试原则**：构造确定性的双栏 PDF、无编号字号层级 PDF、无竖线三线表 PDF、带内嵌 PNG XObject 的数字 PDF，以及带假 MinerU/PaddleOCR 整页结果 + 假 Qwen-VLM 的端到端 `pdf-multimodal` DAG 回归测试；并用 PR26 学术真值集（OmniDocBench 12 篇 + READoc/HRDoc）实测 `text_ned`、`table_teds_struct`、`outline_f1` 变化。
- **严禁运行全量套件**：只跑 PR30 定向单测、相关 PDF/算子单测与 `tools.parsing_eval` 学术集评测。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `decode_pdf` 全页简单 `(y, x)` 排序 | `pdf_layout.order_pdf_entries_xycut` 递归 XY-Cut 排序 | `app/documents/decoders.py` | PR30 | 双栏 PDF 顺序单测通过，单栏 PDF 无回归 |
| `decode_pdf` 中 `line_or_rect_op_count >= 4` 仅线框单策略 | `>= 2` 门控 + 线框优先 + 有界三线表回退 | `app/documents/decoders.py`、`app/documents/pdf_layout.py` | PR30 | 三线表检出且双栏正文零误报 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR30-AC01 | 解析合成双栏 PDF（顶部通栏标题 + 左右双栏段落） | 通栏标题居首，左栏全部段落连续排在右栏之前，无左右同行交叉串句 | `test_pr30_pdf_layout_and_vision_crop.py` 断言 |
| PR30-AC02 | 解析无任何数字编号、仅靠 18pt 粗体与 10.5pt 正文区分层级的数字 PDF，经 `dom.assemble` + `structure.repair` | 正文节点带准确 `font_size_pt`/`is_bold`，自动提拔为层级 `heading` 树而非扁平列表 | 单测断言 |
| PR30-AC03 | 解析标准三线表（仅顶/表头/底 3 条横线、无竖线）PDF 及纯双栏无表 PDF | 三线表检出为准确 `TableGrid`（列数/行数一致）；纯双栏正文不误判为表格 | 单测断言 |
| PR30-AC04 | 解析图文混排数字 PDF（足够正文 + 内嵌大于 `48x48` PNG 图 + 微小 `16x16` 装饰图） | 大图注册进 `dom.assets` 并产出 `figure` 节点送入 `vision.figure_parse`；微小图被过滤 | 单测断言 |
| PR30-AC05 | 扫描页 PDF 经完整 PR28 `pdf-multimodal` DAG 运行（假整页视觉返回含 `figure` 框结果 + 假 VLM） | `vision.page_parse` 按框裁图写入 `dom.assets` 后释放 `page.image_bytes`，下游 `vision.figure_parse` 成功调用 VLM 并把图解写入该节点文本 | 端到端 DAG 单测 + 学术集评测指标 |

## 验证入口

- 定向测试：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr30_pdf_layout_and_vision_crop.py tests/unit/test_pr28_pipeline_topologies.py tests/unit/test_pr16_native_parsing_unification.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_architecture_constraints.py`
- 学术集评测：`uv run python -m tools.parsing_eval run --manifest tests/datasets/academic/manifest.json --snapshot-dir tests/datasets/.eval_out/academic_pr30`

## 失败恢复与兼容

- 单页 `pikepdf` XObject 抽取或三线表回退异常时按页局部降级跳过，绝不阻塞整篇 PDF 主干文本解码；单页裁图失败记录 debug 日志并保留原图框占位。

## 范围边界与后续

- **范围外**：不引入本地重型版面深度学习模型（复杂杂志/密集公式扫描件继续由远端 MinerU-VL / PaddleOCR-VL 视觉服务处理）；不修改在线检索逻辑（由 PR31 承接）。

---

## PR 证据表（复制到实际 PR）

工作区基线：`refactor/25-ten-x-whole-repo-performance`（基线提交 `896dacf` + 当前工作区 PR26–PR31 变更）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR30-AC01：递归 XY-Cut 多栏阅读顺序 | `app/documents/pdf_layout.py`、`app/documents/decoders.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr30_pdf_layout_and_vision_crop.py`；学术 PDF 评测 `tools.parsing_eval run --input tests/datasets/academic/manifest.json` | 合成双栏/三栏 PDF 严格左栏优先、单栏无回归；OmniDocBench 12 篇 `avg_text_ned` 由 `0.4561` 降至 `0.4528`（越低越好），READoc 6 篇由 `0.5889` 降至 `0.5868` | PASS | 无 |
| PR30-AC02：数字 PDF 行级 `font_size_pt`/`is_bold` 提取与无编号建树 | `app/documents/{pdf_layout,decoders}.py` | `test_pr30_pdf_layout_and_vision_crop.py`；学术集评测 | `pypdfium2` 原生字号/字重采样零额外 `pdfplumber` 开销；无编号 18pt/14pt 粗体 PDF 正确提拔层级标题；OmniDocBench `avg_outline_f1` `0.1944 -> 0.2111`（+8.6%），READoc `avg_outline_f1` `0.5620 -> 0.5945`（+5.8%）、`avg_outline_teds` `0.2870 -> 0.3167`（+10.3%） | PASS | 学术集 `hrdoc_NAACL_2021.naacl-main.2.pdf` 仍为既有 30s 超时（21/22 成功，与基线一致） |
| PR30-AC03：无竖线三线表二阶段检出与防误报护栏 | `app/documents/{pdf_layout,decoders}.py` | `test_pr30_pdf_layout_and_vision_crop.py` + `tests/unit/test_pr25_parsing_pipeline_perf.py` | 3 条横线无竖线三线表检出准确 `TableGrid`；带横线双栏长正文零误报；纯文本页保持不打开 `pdfplumber` | PASS | 无 |
| PR30-AC04：数字 PDF 内嵌 XObject 图片抽取 | `app/documents/{pdf_layout,decoders}.py` | `test_pr30_pdf_layout_and_vision_crop.py` | `>= 48x48` PNG XObject 抽取注册进 `dom.assets` 产出 `figure` 节点，`16x16` 微图被过滤 | PASS | 无 |
| PR30-AC05：扫描页 `figure`/`chart` 按框裁图贯通 `vision.figure_parse` | `app/components/parsing/{vision_page,vision_common}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr30_pdf_layout_and_vision_crop.py tests/unit/test_pr28_pipeline_topologies.py tests/unit/test_pr16_native_parsing_unification.py tests/unit/test_stage4_parsing_operators.py tests/unit/test_pr25_parsing_pipeline_perf.py tests/unit/test_architecture_constraints.py` | 扫描页经新版 `DEFAULT_PDF_INGEST_PIPELINE` 裁图写入 `dom.assets` 并正常释放 `page.image_bytes`，下游 `vision.figure_parse` 成功调用假 VLM 写回图解；定向套件 43 passed + 联合门禁 120 passed | PASS | 无 |

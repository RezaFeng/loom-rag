# PR39 纯 CPU 扫描页版面分区、非 Guillotine 拓扑阅读序、原生分辨率区域对焦与扫描表 LynxTSR 结构化

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [总体架构 §3、§4](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR27](PR27-cpu-onnx-pdf-and-local-ocr.md)、[PR38](PR38-ocr-signal-retinex-and-curved-ribbon.md)

## Problem Statement

PR27 已为纯 CPU 环境提供零配置的 `LocalRapidOCRProvider` 兜底，但通过与官方 `PaddleOCR-VL-1.8` 及 `MinerU2.5-Pro` 的严格横向对比与三轮独立审计，当前本地 CPU 扫描件 OCR 仍存在四项制约文档解析质量的核心结构短板：

1. **无扫描页版面分区与页眉页脚隔离**：`LocalRapidOCRProvider` 将整页所有识别行平铺为 `VisionBlock(kind="paragraph")`，既无法区分标题、正文、表格、题注、公式、印章，也无法把页眉、页脚、页码和页边注释隔离到 `furniture` 层，导致非正文噪音直接污染正文召回与 `1-NED`。
2. **仅支持简单单通栏 + 居中双栏的启发式排序**：现行 `_find_vertical_gutter` 无法处理 3 栏及以上排版、报纸/研报常见的 L 型环绕、跨 1.5 栏插图等非 Guillotine 布局，导致复杂页面阅读顺序大面积倒置。
3. **整页 `max_side_len=2000` 缩放造成高密小字失真**：高分辨率多栏扫描件与密集表格在进入 `RapidOCR` 前被整页强压至最长边 2,000 像素，导致细小字号与标点/小数点细节被提前擦除，同时缺乏受张量面积预算约束的区域原生分辨率裁切与边界行保护。
4. **扫描页表格完全缺失结构化恢复**：PR27 仅在数字 PDF 路径接入了 `LynxTSR`，扫描页内的表格仍被扁平拆成无行列拓扑的普通段落，导致下游表格检索、DuckDB 聚合与 HTML 表格证据全部退化。

## Solution

严格恪守 `lint-imports` 分层边界（`app.integrations` 与 `app.documents` 互不导入，经 `app.utils` 共享纯 ONNX 单例与拓扑算法）、纯 ONNX Runtime CPU（零 OpenVINO、零 PyMuPDF）、严格 GPU 互斥以及反过拟合原则，将本地 CPU OCR 升级为五阶段结构化文档理解引擎：

1. **共享无重复会话的纯 ONNX 版面与表格层（`app/utils/onnx_layout_table.py`）**：将 `RapidLayout`（优先 `PP_DOC_LAYOUTV2`；当未配置显式路径且 `pp_doc_layoutv2.onnx` 未预置时，扫描 OCR 自动降级至随包内置的 7.1 MB Apache-2.0 `PP_LAYOUT_CDLA` `layout_cdla.onnx`，零联网开箱可用）与线程安全的 `LynxTSR` `(TableReader, threading.Lock)` 单例抽离至 `app/utils/onnx_layout_table.py`，由数字 PDF 管线（`app/documents/pdf_onnx.py`）与扫描 OCR 管线（`app/integrations/local_ocr.py`）共同复用，进程内零重复加载权重。
2. **分层 XY-Cut + Tarjan SCC 偏序图通用阅读序（`app/utils/reading_order.py`）**：将 `table`、`figure`、`formula` 作为原子区域参与页面级排序；优先对清晰空白分割执行递归 XY-Cut；对不可递归切分的非 Guillotine 子区域构造硬/软优先级偏序图 $G = (V, E_{\text{hard}} \cup E_{\text{soft}})$，经 Tarjan 强连通分量分解确定性消环，保证**区域守恒、无重复、严格无环与输入排列不变性**。
3. **原生分辨率区域对焦、PR38 信号融合与张量面积硬预算（`app/integrations/local_ocr.py`）**：
   - 单次统一歪斜探针与旋正（复用 PR38 `probe_pil_skew_geometry`）；
   - 接入 PR38 物理前检双极性 Retinex 与 `PP-OCRv6_det` 原始概率图弧长条带展开，彻底退役基于 `avg_conf < 0.72` 幸存者偏差的旧光照重试分支；
   - 对高分辨率或密集版面区域直接从原图原生分辨率裁切（带核心区 + 上下文重叠环 $\Delta$，抑制小裁片被 `736/min` 过度放大），按**原图质心唯一归属** + **内部裁片边界行跨区重裁** + **几何/基线/文本联合去重**合并结果；
   - 全页严格计量实际预处理张量面积预算 $\sum_i H_i W_i \le B_{\text{det}}$ 与 $\sum_j 48 W_j \le B_{\text{rec}}$，加设最大裁片数、最大识别宽度与页级截止时间；预算耗尽时平滑降级到已验证整页基线结果并记录降级状态；可选在模型目录存在 `PP-OCRv6_rec_medium.onnx` 时对低置信/空识别单行触发级联重识（缺权重时零报错静默跳过）。
4. **扫描页表格 `LynxTSR` 单次归属结构化恢复（`app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`）**：
   - 对扫描页识别出的 `table` 区域在原生分辨率裁片上结合 OCR 词元框调用 `LynxTSR`，强制执行 `n_rows >= 2 and n_cols >= 2`、单元格边界单调、合并跨度无冲突与**严格单次归属文本守恒**（跨多列整行框按空白缝/列切线切分，严禁把整行文本复制填入多个单元格；未归属表内文字保留于题注/备注）；
   - 使用形态学线条与列空白投影交叉校验表格合法性，当 `LynxTSR` 权重未配置或结构校验失败时，安全降级交付可追溯有序文本块（严禁虚构假网格）；当显式配置了失效的 `PDF_ONNX_TABLE_MODEL_DIR` / `LYNXTSR_WEIGHTS` 且 `KB_OFFLINE_STRICT=True` 时，快速抛出 `FileNotFoundError` 经 SPI 映射为不可用错误。
   - `LocalRapidOCRProvider.parse_page()` 产出完整结构化 `VisionBlock`（`heading`、`paragraph`、`table` 含 `html`/`table_rows`/`table_span_meta`、`caption`、`formula`、`seal`、`furniture`），确保 `furniture` 保留原始坐标供审计且被 `plain_text()` 与 `to_markdown()` 自动排除出正文投影。

## User Stories

1. 作为纯 CPU 部署的知识库用户，我希望上传含页眉页脚、多栏正文与表格的扫描 PDF 后，系统自动隔离页眉页脚到 `furniture` 层、以结构化 HTML/Markdown 表格还原扫描表，并在 `VisionPageResult` 中保留全部精确 `[0, 1000]` `bbox`/`polygon`。
2. 作为阅读复杂 3 栏研报或 L 型环绕报纸扫描件的检索用户，我希望无论页面存在多栏、跨栏标题还是嵌栏插图，系统都能按确定性、与输入顺序无关的阅读顺序输出正文块。
3. 作为处理高分辨率密集小字扫描件的资料员，我希望系统绕过整页 2,000 像素强制降采样，直接从原图原生分辨率区域裁切识别小字与标点，且不会因为分块裁切造成边界行截断或重复双读。
4. 作为平台 SRE，我希望原生分辨率裁切与弯曲条带展开受硬性张量面积预算（$B_{\text{det}}, B_{\text{rec}}$）、最大裁片数与页级超时保护，在遇到异常巨型图纸时绝不引发 Worker OOM，预算耗尽时优雅降级返回基线结果。
5. 作为运维工程师，我希望在零 GPU 的默认离线安装下无需额外下载 204 MB 权重即可利用随包内置 `layout_cdla.onnx` 获得开箱即用的版面分区能力；配置外部 `pp_doc_layoutv2.onnx` 与 `LynxTSR` 权重后自动升级为完整结构化表格管线；配置任意远端 GPU 视觉服务时依然 100% 保持严格 GPU 互斥。

## Implementation Decisions

1. **分层清洁的共享 ONNX 引擎与表格工具层（`app/utils/onnx_layout_table.py`、`app/documents/pdf_onnx.py`）**：
   - 将 `LayoutRegion`、`resolve_layout_model_path`、`resolve_table_model_dir`、`get_layout_engine`、`get_table_engine`、`clear_pdf_onnx_engine_cache`、以及扫描页兼容的 `detect_page_layout_regions`（优先加载 `PP_DOC_LAYOUTV2`；当未指定显式 `model_path` 且默认 `pp_doc_layoutv2.onnx` 缺失时，若允许回退则自动使用包内 `PP_LAYOUT_CDLA` `layout_cdla.onnx`）迁入 `app/utils/onnx_layout_table.py`。
   - `app/documents/pdf_onnx.py` 从 `app/utils/onnx_layout_table.py` 导入上述符号并保持原有对外 API 100% 兼容（数字 PDF 仍严格要求 `PP_DOC_LAYOUTV2` 与 `LynxTSR` 的 `KB_OFFLINE_STRICT` 契约）；`app/integrations/local_ocr.py` 同样仅导入 `app.utils.*`，满足 `lint-imports` 全部 8 条架构契约。
2. **通用非 Guillotine 拓扑阅读序算法（`app/utils/reading_order.py`）**：
   - 定义不可变区域节点 `OrderableBlock(block_id: str, bbox: tuple[int, int, int, int], kind: str, is_atomic: bool = False)`。
   - 排序函数 `sort_blocks_topological_reading_order(blocks: Sequence[OrderableBlock]) -> tuple[list[OrderableBlock], ReadingOrderDiagnostics]`：
     1. 规范化输入：按稳定空间键 `(y0, x0, y1, x1, block_id)` 预排序，从根源消除输入排列顺序依赖；
     2. 递归 **XY-Cut**：优先寻找不切割任何块的干净水平间隙（宽度/间距阈值按当前区域块高动态计算）做上下分段；若无水平切口，寻找不切割任何块的干净垂直间隙（排除首行缩进与过窄表内列隙）做从左到右分栏，递归求解子集合；
     3. **非 Guillotine 子图偏序 DAG 求解**：当子集元素数 $\ge 2$ 且无法被 XY-Cut 切分时，构造有向图 $G = (V, E_{\text{hard}} \cup E_{\text{soft}})$：
        - 硬边 $A \to B \in E_{\text{hard}}$：当水平重叠 $\operatorname{x\_overlap}(A, B) / \min(w_A, w_B) \ge 0.25$ 且 $y_1(A) \le y_0(B) + \epsilon_y$（垂直正上方），或 $A$ 为跨越多栏的宽标题且位于下方各栏上方；
        - 软边 $A \to B \in E_{\text{soft}}$（附正权重 $w(e)$）：基于左栏优先于右栏（无垂直覆盖冲突且存在空白河道支持，权重随河道宽度与纵向重叠度单调递增）及同列流向下邻接；
     4. **Tarjan SCC 确定性消环**：
        - 对 $G$ 执行 Tarjan 强连通分量分解；
        - 若所有 SCC 大小均为 `1`，直接按最小堆 Kahn 拓扑序输出（堆键为规范空间键 `(band_y, x0, y0, block_id)`）；
        - 对非平凡 SCC（$|C| > 1$）：记录冲突计数；若 $|C| \le 7$，枚举排列精确求解最小软边违约排序（相同违约权重按规范空间键破平）；若 $|C| > 7$，确定性迭代移除当前 SCC 内权重最小的软边（平分按 `(src_key, dst_key)` 破平）直至无环；若仅靠硬边已构成环（病态重框），该 SCC 确定性回退至几何顺序 `(band_y, x0, y0, block_id)` 并记录 `hard_cycle_fallback=True`。
     - **强制不变量**：输出长度等于输入长度、元素 ID 构成严格双射、无环、任意随机打乱输入顺序后输出序列完全一致。
3. **扫描页版面分区、原生分辨率对焦与预算治理（`app/integrations/local_ocr.py`、`app/core/config.py`）**：
   - 在 `BaseConfig` 的 `VISION_LOCAL_OCR_*` 区块新增可配置预算字段：
     - `VISION_LOCAL_OCR_LAYOUT_ENABLED: bool = True`
     - `VISION_LOCAL_OCR_DET_AREA_BUDGET: int = 12_000_000`（整页所有 Det 预处理张量面积上限 $\sum_i H_i W_i \le B_{\text{det}}$）
     - `VISION_LOCAL_OCR_REC_AREA_BUDGET: int = 4_000_000`（整页所有 Rec 识别条带面积上限 $\sum_j 48 W_j \le B_{\text{rec}}$）
     - `VISION_LOCAL_OCR_MAX_CROPS: int = 24`（单页原生分辨率最大裁片数）
     - `VISION_LOCAL_OCR_PAGE_DEADLINE_MS: int = 30_000`（单页本地 OCR 软截止时间）
   - 版面标签映射规范：
     - `doc_title`/`paragraph_title`/`title`/`section_header` $\rightarrow$ `heading`
     - `table` $\rightarrow$ `table`
     - `figure`/`image`/`chart` $\rightarrow$ `figure`
     - `figure_caption`/`table_caption`/`caption`/`figure_title`/`table_title` $\rightarrow$ `caption`
     - `formula`/`equation`/`display_formula`/`inline_formula` $\rightarrow$ `formula`
     - `seal` $\rightarrow$ `seal`
     - 位于顶部/底部页眉页脚区（`y1 <= 120` 或 `y0 >= 880`）的 `header`/`footer`/`number`/`page_number` 及左右页边（`x1 <= 120` 或 `x0 >= 880`）的 `aside_text` $\rightarrow$ `furniture`
     - 其余文本类区域 $\rightarrow$ `paragraph`
   - **原生分辨率区域对焦算法**：
     - 仅当图像最长边超过整页检测有效上限（`> 2000px`）或存在密集文字/表格版面区域使整页缩放后估计有效行高低于采样安全下限时，启用区域对焦裁切；小图直接走单次整页检测；
     - 每个待对焦区域以核心框 $[x_0, y_0, x_1, y_1]$ 外扩上下文重叠环 $\Delta = \max(16, \lfloor 0.04 \min(W, H) \rfloor)$ 像素直接从原生分辨率旋正图裁切；控制小裁片的缩放系数上限（避免 `RapidOCR` 的 `736/min_side` 把极小裁片无谓放大数倍）；
     - **唯一归属与边界重裁**：每条检测行将其像素质心映射回原图坐标系，仅归属核心框包含该质心的裁片；对距离内部切分边界 $< \epsilon_{\text{edge}}$ 的跨边界行，合并相邻条带执行一次补裁重识；
     - **联合去重**：跨裁片候选以多边形空间重叠（IoU/IoMin）+ 基线对齐 + 文本一致性联合判定重复，严禁仅按字符串去重（避免误删表格或表单中合理重复的字段值）；
     - **张量面积预算守卫**：每执行一个 Det 裁片或 Rec 条带均累加实际预处理尺寸 $H_i W_i$ 与 $48 W_j$ 并检查页级截止时间；一旦预算耗尽，停止新增高分辨率裁片，对其余未覆盖区域平滑回退整页基线检测结果并标记 `budget_degraded=True`。
   - **信号增强与曲线条带融合**：在 `run_local_ocr` 中用 PR38 的 `probe_pil_skew_geometry` + `probe_illumination_degradation` + `enhance_dual_polarity_retinex` 取代旧的 `_ILLUMINATION_RETRY_CONF_THRESHOLD = 0.72` 幸存者重试分支（注册 `_ILLUMINATION_RETRY_CONF_THRESHOLD` 至 `test_cutover.py` `RETIRED`）；对检测概率图存在稳定弯曲证据的行调用 PR38 `extract_text_ribbons_from_prob_map` 沿弧长展开后送入 `PP-OCRv6_rec` 动态宽度推理。
   - **可选 `Medium` 单行级联**：仅当模型目录内存在非空 `PP-OCRv6_rec_medium.onnx` 时，对低置信度（`< 0.65`）或“检测框存在但识别为空”的单行条带触发单行级联重识；缺文件时零开销跳过，保持 31 MB 默认包离线兼容性。
4. **扫描页表格 `LynxTSR` 单次归属与结构化 SPI 映射（`app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`）**：
   - 扫描 `table` 区域提取出 OCR 行/词元框后，调用 `extract_scanned_table_grid(...)`：
     - 若显式配置了缺失/损坏的 `table_model_dir` 且 `offline_strict=True`，直接抛出 `FileNotFoundError`；若未配置且本地无 `LynxTSR` 权重，安全返回 `None` 走可追溯有序正文回退；
     - 调用 `LynxTSR`（持线程锁）获得原始网格后校验：`n_rows >= 2 and n_cols >= 2`、行列边界严格单调、合并跨度不越界且两两互不重叠；结合形态学线条/空白列缝做合法性交叉校验（拦截把纯正文段落误判为假表）；
     - **跨列整行框拆分与严格单次归属**：若某条 OCR 检测框在水平方向同时跨越 $\ge 2$ 列切线，先按列切线投影及行内空白间隙拆分出子词元框（或按列裁片重识），再将每个最小文字单元严格按最大覆盖面积/中心点归属至唯一单元格——**同一 OCR 文本片段绝不重复填入多个格子**；未能归属到任何单元格的表内残余文本保留为紧随表格的附注块，满足文本守恒；
     - 产出携带 `TableGrid` 渲染结果（`html`、`markdown`、`table_rows`、`table_span_meta`）的 `LocalOcrBlock(kind="table", ...)`；结构校验失败时降级输出原表格区域内的有序 `paragraph` 块，严禁伪造表格。
   - 更新 `LocalOcrResult`（保留兼容的 `lines` 视图供既有单测平滑使用，同时新增 `blocks: tuple[LocalOcrBlock, ...]` 与 `budget_degraded: bool`）并在 `LocalRapidOCRProvider.parse_page()` 将全部 `blocks` 映射为对应类型的 `VisionBlock`（包括 `heading`、`paragraph`、`table`、`caption`、`formula`、`seal`、`furniture`）。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `_ILLUMINATION_RETRY_CONF_THRESHOLD`（基于 `avg_conf < 0.72` 幸存者偏差的光照重试） | PR38 物理前检 `probe_illumination_degradation` + `enhance_dual_polarity_retinex` | `app/integrations/local_ocr.py` | PR39 | `test_cutover.py` `RETIRED` 注册防回流；阴影页前检直接生效 |
| `_find_vertical_gutter`（仅支持居中双栏的窄启发式排序） | `app/utils/reading_order.py`（分层 XY-Cut + Tarjan SCC 偏序图） | `app/integrations/local_ocr.py` | PR39 | 3 栏、L 型环绕与排列不变性反例验证 |
| `LocalRapidOCRProvider` 扁平全量 `kind="paragraph"` 映射 | 版面分区 `LocalOcrBlock` $\rightarrow$ 结构化 `VisionBlock`（含 `table`、`heading`、`furniture`） | `app/integrations/vision_spi.py`、`app/integrations/local_ocr.py` | PR39 | `plain_text()`/`to_markdown()` 排除 `furniture` 且扫描表产出 `table_rows` 与 `html` |

## Testing Decisions

新增 `tests/unit/test_pr39_cpu_ocr_layout_foveation_tables.py` 并运行 `tests/unit/test_pr27_local_ocr.py`、`tests/unit/test_pr27_pdf_onnx.py`、`tests/unit/test_architecture_constraints.py`、`tests/unit/test_cutover.py`：

1. **非 Guillotine 阅读序与排列不变性切面**：构造 3 栏报纸、L 型环绕嵌图、跨栏标题 + 下方三栏、以及故意构造硬/软环路的重叠框图，随机打乱输入顺序 20 次，验证输出严格一致、区域零丢失零重复、无环且符合语义阅读序。
2. **扫描页版面分区与 `furniture` 隔离切面**：使用随包内置真实 `layout_cdla.onnx` + `PP-OCRv6` ONNX 权重处理合成带页眉页脚、标题与双栏正文的扫描图，验证 `furniture` 块保留精确 `[0, 1000]` 坐标同时被 `VisionPageResult.plain_text()` 与 `to_markdown()` 排除出正文。
3. **原生分辨率对焦、边界行保护与张量预算切面**：构造高分辨率（如 `3200×4400`）密集小字双栏合成扫描图，验证区域原生分辨率裁切恢复文字明显优于整页压缩放，且落于裁片切线上的跨边界文字行完整无截断、无重复双读；人为压低 `det_area_budget` / `rec_area_budget` / `max_crops`，验证预算耗尽后触发优雅降级并设置 `budget_degraded=True` 而绝不越界。
4. **扫描表 `LynxTSR` 单次归属与安全降级切面**：注入可控模拟 `TableReader` 分别测试 ① 3×3 含 `colspan`/`rowspan` 扫描表 + 跨两列整行 OCR 框（验证按列拆分配、零整行复制、文本 100% 守恒、输出合法 `VisionBlock(kind="table")` 含 `html`/`table_rows`/`table_span_meta`）；② 单列/非法网格/无权重场景（验证安全降级为有序 `paragraph` 块，绝不伪造假表）；③ 显式损坏 `table_model_dir` + `offline_strict=True`（验证快抛 `FileNotFoundError` $\rightarrow$ `VisionProviderUnavailableError`）。
5. **GPU 互斥与架构边界切面**：验证任意远端 GPU 提供方配置时 `local_ocr` 依旧 100% 不可注册且不参与回退；`lint-imports` 8/8 契约全部保持通过。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR39-AC01 | 对 3 栏、L 型环绕、跨栏标题与带环重叠框运行 `sort_blocks_topological_reading_order` 并随机打乱输入 20 次 | 区域严格守恒、无重复无环、20 次随机排列输出 100% 一致、环路被确定性安全打破 | `test_pr39_cpu_ocr_layout_foveation_tables.py` 输出 |
| PR39-AC02 | 真实本地 `layout_cdla.onnx` + `PP-OCRv6` 处理含页眉页脚与多栏正文的合成扫描页 | 正确产出结构化 `VisionBlock`；`furniture` 保留 `[0,1000]` 框且被 `plain_text()`/`to_markdown()` 排除；默认离线零报错 | `test_pr39_cpu_ocr_layout_foveation_tables.py` 输出 |
| PR39-AC03 | 高分辨率密集小字合成页与受限 `B_det`/`B_rec`/`max_crops` 预算运行区域原生对焦 | 跨边界行完整无截断无双读；实际张量面积严格不超预算；预算耗尽平滑降级并标记 `budget_degraded=True` | `test_pr39_cpu_ocr_layout_foveation_tables.py` 输出 |
| PR39-AC04 | 扫描表格区域测试：合法合并表 + 跨列整行 OCR 框、非法单列表/无权重回退、显式损坏权重目录离线快败 | 合法表产出完整 `table_rows`/`html`/`table_span_meta` 且单次归属无复制；非法/无权重降级有序文本不造假表；显式损坏路径快抛不可用错误 | `test_pr39_cpu_ocr_layout_foveation_tables.py` 输出 |
| PR39-AC05 | 运行 `test_pr27_local_ocr.py`、`test_pr27_pdf_onnx.py`、`test_cutover.py`、`test_architecture_constraints.py`、`ruff`、`lint-imports`、`deptry`、`mypy` | GPU 互斥 100% 保持；`_ILLUMINATION_RETRY_CONF_THRESHOLD` 已退役拦截；`lint-imports` 8/8 通过；零 `openvino` 与 PyMuPDF；全部静态与单测全绿 | 命令行汇总输出 |

## Out of Scope

- 引入 `openvino`、PyMuPDF 或大型视觉语言模型在 CPU 上推理；
- 独立训练/下载未随仓库声明的专用公式识别模型或版面分割 V3 掩码解码；
- 操作系统级 cgroup/子进程内存强制 kill 隔离（属于部署容器与 Celery Worker 运行时配置）。

## Further Notes

- **零配置离线可用性**：本机 `.venv` 已随轮子内置 `PP-OCRv6_det_small.onnx`、`PP-OCRv6_rec_small.onnx`、`ch_ppocr_mobile_v2.0_cls_mobile.onnx` 与 `layout_cdla.onnx`。在未额外部署 `pp_doc_layoutv2.onnx` 或 `LynxTSR` 权重的纯离线开箱环境中，扫描 OCR 自动启用内置 `PP_LAYOUT_CDLA` 版面分区并在表格区域安全回退有序文本；一旦挂载 `PDF_ONNX_LAYOUT_MODEL_PATH` 与 `PDF_ONNX_TABLE_MODEL_DIR`，无缝升级为 `PP_DOC_LAYOUTV2 + LynxTSR` 完整管线。
- **零数据库迁移**：本 PR 不改动 PG 表结构或 Alembic revision。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（PR39 提交 `36e51a3` -> 审计整改 `6327f3f` -> `a3e23a0`，整分支去桩减法收口 `8a106a5` -> `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**，已闭环全部 P1/P2）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR39-AC01 | `app/utils/reading_order.py`（`sort_blocks_topological_reading_order`、几何前沿扫描、Tarjan SCC） | `.venv/bin/pytest -q --tb=short tests/unit/test_pr39_cpu_ocr_layout_foveation_tables.py`（`ec31223`） | 3 栏报纸、齐平/错位 L 型环绕、风车、双栏+底表、非对称段高、不等高双栏尾页、交错双栏、KV 表单、`<=7` 与 `>7` 软环、硬环回退与退化块均通过 20 次随机打乱 100% 排列不变 | PASS | 无缺口 |
| PR39-AC02 | `app/utils/onnx_layout_table.py`、`app/documents/pdf_onnx.py`、`app/integrations/local_ocr.py`、`app/integrations/vision_spi.py` | `test_pr39_cpu_ocr_layout_foveation_tables.py` + 离线 `test_pr27_pdf_onnx.py`（`ec31223`） | 共享 ONNX 单例零重复加载；内置 `layout_cdla.onnx` + `PP-OCRv6` 实测分离 `furniture` 且保留 `[0,1000]` 坐标；`pdf_onnx.py` 维持 `allow_cdla_fallback=False` 严格离线快败 | PASS | 本地 `.venv` 未预置外部 204 MB `pp_doc_layoutv2.onnx` 与 `LynxTSR` 实权重，2 条数字 PDF 实权重用例（`test_pr27_pdf_onnx.py`）需在挂载权重后复演 |
| PR39-AC03 | `app/integrations/local_ocr.py`（单次解码无中间 PNG、`O(K log K)` 实际微批填充 `B_rec`、跨界保护与基线提升）、`app/utils/html_table.py`（`fade_red_seal_rgb`） | `test_pr39_cpu_ocr_layout_foveation_tables.py` + `test_pr27_local_ocr.py`（`ec31223`） | 3200×4400 原生对焦、跨水平/垂直切线及亚像素抖动零丢行零双读；spy `infer_argmax` 验证真实 ONNX 张量面积 `sum(B*H*W) == rec_area_used <= B_rec`；`max_crops=0` 与 `page_deadline_ms=1` 均精确生效 | PASS | 无缺口 |
| PR39-AC04 | `app/integrations/local_ocr.py`（`extract_scanned_table_grid`、`_verify_table_visual_evidence`、`_split_cross_column_ocr_line`） | `test_pr39_cpu_ocr_layout_foveation_tables.py`（`ec31223`） | 3×3 合并表与 6/8 列跨全行 OCR 框按行高定标精确拆分、单次归属零复制、表外附注守恒；纯白图与纯正文假表/无权重安全回退 `paragraph` 不造假表；显式坏路径快抛 `VisionProviderUnavailableError` | PASS | 扫描表真实 `LynxTSR` 权重端到端实测需在挂载 `eyes_splitter.onnx`/`head.onnx` 后复演 |
| PR39-AC05 | `tests/unit/test_cutover.py`、`app/core/config.py`、`app/integrations/vision_spi.py` | 5 项静态门禁 + 21 文件集成 pytest（`ec31223`） | 11 个旧光照/旧排序/测试桩符号（含 `_run_stub_ocr_engine`、`deskew_image_bytes`、`estimate_skew_angle`）已彻底删除并登记 `RETIRED`；GPU 互斥 100% 保持；`lint-imports` 8/8、`mypy` 173 文件 0 错 | PASS | 无缺口 |

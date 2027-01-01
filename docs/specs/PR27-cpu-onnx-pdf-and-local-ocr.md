# PR27 免费开源纯 CPU ONNX PDF 解析管线与默认开启本地 RapidOCR 兜底（无 OpenVINO）

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §3、§4](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR15](PR15-vision-operatorization.md)、[PR16](PR16-native-parsing-unification.md)、[PR25](PR25-parsing-retrieval-hardening.md) 与 PR26 基线（`3075f76`）

## Problem Statement

在 4 核 Xeon 纯 CPU（无 GPU）实测与生产基线审计中，当前 PDF 解析与无 GPU 扫描件受理存在两处明显短板：

1. **原生数字 PDF 的规则表提取与图内杂字污染到达上限**：现行 `decode_pdf` 依赖 `pdfplumber.find_tables()` 与启发式 `_extract_controlled_three_line_tables` 提取表格，缺乏版面分类能力。在真实学术与技术 PDF（如 BERT 16 页、RAG 19 页）上会漏提三线表/并排双表、把流程图方框误判为假表（BERT 约 15 张假表），并把图内文字（如 RAG 第 2 页 Figure 1）混入正文流。
2. **纯 CPU 环境完全缺失本地扫描件 OCR 兜底**：当前 `VisionProviderRegistry` 仅接入远端 HTTP 引擎（`PaddleOCR-VL`、`MinerU`、`Qwen-VL`）。在没有 GPU/NPU 视觉服务的内网纯 CPU 部署中，上传纯扫描 PDF、纯图片或套壳扫描件会在预检阶段直接返回 `HTTP 422 / 42201`（`ERR_NO_VISION_PROVIDER`），混合 PDF 在默认 `strict` 策略下直接返回 `422 / 42205`。

## Solution

基于用户已拍板的免费开源（Apache-2.0）、默认开启、严格 GPU 互斥、纯 ONNX Runtime CPU（**禁止引入 OpenVINO**）路线，完成两项最小闭环改造：

1. **免费开源数字 PDF ONNX 管线（零 OCR）**：在 `app/documents/pdf_onnx.py` 封装 `PP_DOC_LAYOUTV2`（`rapid-layout` ONNX Runtime CPU）版面检测与 `LynxTSR`（`lynxtsr>=0.2.0,<1`，约 46 MB FP32 ONNX，Apache-2.0，纯 CPU 零 OCR）无线/三线表结构识别。`decode_pdf` 保留 `pikepdf` 隐形层/书签/5 万矢量路径 OOM 熔断与 `pdfplumber` 闭合有线网格表（精确保留跨行/跨列合并格），对无线表/三线表由 `LynxTSR` 一次性切分行列与合并格（叠加 `num_cols >= 2` 门禁与 `±8px` 空白列缝微吸附），通过 `pypdfium2` 原子词元坐标（含 90°/270° 旋转标签）直接回填原生文字（零 OCR、小数点 100% 精确），剔除图框内杂字，将页眉页脚及页边 `aside_text` 归入 `ContentLayer.FURNITURE`，并彻底退役 `_extract_controlled_three_line_tables`、`extract_table_grid_with_slanet` 与手写列轨道规则 `reconstruct_native_digital_table_grid`。
2. **默认开启的本地 CPU 扫描件兜底（`LocalRapidOCRProvider`，无 OpenVINO）**：在 `app/integrations/local_ocr.py` 封装纯 ONNX Runtime CPU 的 `rapidocr`（`PP-OCRv6` small，约 30.3 MB，Apache-2.0）懒加载单例 runner（支持红章淡化与轻量纠偏）；在 `app/integrations/vision_spi.py` 接入 `LocalRapidOCRProvider`（独立分舱 `CircuitCompartment.VISION_LOCAL_OCR` 与进程内 `threading.BoundedSemaphore`），默认 `VISION_LOCAL_OCR_ENABLED=True`，但严格遵循 **GPU 互斥**：只要配置或注册了任意远端视觉提供方（`paddleocr` / `mineru` / `qwen_vlm`），`local_ocr` 绝不注册、绝不进入 `_resolve_chain()` 或 `_resolve_element_chain()`，即使远端调用失败也严禁静默回退至本地 OCR。不新增单文档本地 OCR 页数硬上限，直接复用既有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列治理。

## User Stories

1. 作为检索用户，我希望上传双栏、含三线表/并排双表/15 列密集表与复杂架构图的原生数字 PDF 后，系统在不走 OCR 且不依赖 PyMuPDF 商业授权的前提下准确还原全部真表（小数点零丢失）、剔除流程图杂字并将页眉页脚归入 `FURNITURE` 层。
2. 作为资料员，我希望含跨行/跨列合并格的中文有线表继续由矢量闭合线框精确还原，同时中文扫描页和纯图片在零 GPU、未配任何外部视觉 URL 的默认部署下自动完成 OCR 入库并输出归一化 `[0, 1000]` `prov_boxes`，重复上传命中 SHA-256 缓存。
3. 作为运维工程师，我希望只要配置了任意 GPU/VLM 视觉服务（`paddleocr` / `mineru` / `qwen_vlm`），系统就严格只走远端 GPU 服务，绝不把流量（或远端故障重试流量）悄悄切到 CPU `local_ocr`。
4. 作为运维工程师，我希望可通过环境变量 `VISION_LOCAL_OCR_ENABLED=false` 一键关闭本地 OCR，恢复 `NO_VISION` 与 `42201` / `42205` 拒收契约；并能通过本地模型路径配置（`PDF_ONNX_TABLE_MODEL_DIR` / `LYNXTSR_WEIGHTS`）配合 `KB_OFFLINE_STRICT=true` 在离线内网快速失败报错而不挂起联网下载。
5. 作为系统管理员，我希望在仅启用 `local_ocr` 且未配置通用 `MODEL_GATEWAY_BASE_URL` 时，健康检查视觉组件状态保持 `OK`（`enabled=true`, `detail="local_ocr"`），且 ONNX 线程数与并发受配置上限约束，直接受现有 `QoSGovernor` 队列与 `MODEL_VISION_MAX_PAGES_PER_DOC` 治理。

## Implementation Decisions

1. **依赖与禁令（`pyproject.toml`、`uv.lock`）**：
   - 新增运行时依赖：`numpy>=2.0,<3`、`onnxruntime>=1.22,<2`、`rapid-layout>=1.2.0,<2`、`lynxtsr>=0.2.0,<1`、`rapidocr>=3.10.0,<4`（原 `rapid-table` 已彻底移除）。
   - **严禁引入 `openvino`**（不得出现在 `pyproject.toml`、`uv.lock`、`.venv` 或 `app/`）。
   - `[tool.deptry.package_module_name_map]` 补充 `rapid-layout = "rapid_layout"`（已移除 `rapid-table`）；`[tool.mypy.overrides]` 补充 `onnxruntime.*`、`lynxtsr.*`、`rapid_layout.*`、`rapidocr.*`。
2. **共享枚举与配置（`app/core/enums.py`、`app/core/config.py`）**：
   - `CircuitCompartment` 新增 `VISION_LOCAL_OCR = "vision_local_ocr"`；`VisionProviderKind` 新增 `LOCAL_OCR = "local_ocr"`。
   - `BaseConfig` 新增：`VISION_LOCAL_OCR_ENABLED: bool = True`、`VISION_LOCAL_OCR_MODEL_DIR: str = ""`、`VISION_LOCAL_OCR_INTRA_THREADS: int = 2`、`VISION_LOCAL_OCR_INTER_THREADS: int = 1`、`VISION_LOCAL_OCR_MAX_CONCURRENCY: int = 1`、`PDF_ONNX_LAYOUT_ENABLED: bool = True`、`PDF_ONNX_LAYOUT_MODEL_PATH: str = ""`、`PDF_ONNX_TABLE_MODEL_DIR: str = ""`、`PDF_ONNX_INTRA_THREADS: int = 2`、`PDF_ONNX_INTER_THREADS: int = 1`。
   - `configured_vision_providers()` 仅当无任何远端提供方（`VISION_*_BASE_URL` 及 `KB_VISION_PROVIDERS` 中非 `local_ocr` 条目）且启用 `VISION_LOCAL_OCR_ENABLED`（或显式指定 `local_ocr`）时返回 `["local_ocr"]`。
   - 不新增 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC`，直接复用既有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列控制。
3. **无循环依赖分层与本地 OCR 适配器（`app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`、`app/services/health_service.py`、`app/services/document_service.py`）**：
   - `app/integrations/local_ocr.py` 仅依赖 `app.core` / `app.utils`（严禁导入 `app.documents` 或 `app.integrations.vision_spi`），实现纯 ONNX Runtime CPU 的 `RapidOCR`（`PP-OCRv6` small，禁用内存 arena、限制 `intra/inter` 线程数）懒加载单例 runner；支持 `KB_OFFLINE_STRICT=True` 本地权重存在性快速校验；内置 `fade_red_seal_for_ocr` 去红章、轻量 Pillow 投影方差歪斜检测与旋正、以及简化双栏/纵向阅读序排序。
   - `app/integrations/vision_spi.py` 实现薄适配器 `LocalRapidOCRProvider`（通过 `asyncio.to_thread` + `threading.BoundedSemaphore` 避免跨事件循环绑定问题），新增 `VisionRoutingState.LOCAL_CPU_OCR = "LOCAL_CPU_OCR"`，在 `from_settings()`、`_resolve_chain()` 与 `_resolve_element_chain()` 严格执行 GPU 互斥；`parse_page_with_fallback()` 对 `LOCAL_OCR` 同样透传 `fade_red_seal`、`has_red_seal`、`needs_deskew`。
   - `health_service._evaluate_vision()` 将 `local_ocr` 视作不依赖 `model_gateway` 的独立可用提供方。
   - `document_service.py` 在 `vision_registry is not None` 时以注册表为准（尊重测试显式注入空注册表），否则回退 `cfg.configured_vision_providers()`。
4. **免费开源数字 PDF ONNX 管线（`app/documents/pdf_onnx.py`、`app/documents/decoders.py`）**：
   - `app/documents/pdf_onnx.py` 仅依赖 `app.core` / `app.pipelines` / `app.profiles` / `app.utils`（严禁导入 `app.integrations` 与 `huggingface_hub`），提供 `PP_DOC_LAYOUTV2` 单例与线程安全的 `LynxTSR` `(TableReader, threading.Lock)` 单例（因 `TableReader` 复用可变 `488×488×3` 缓冲区，推理必须持锁）、线程封顶（复用 `app/utils/image_ops.py`）、`clear_pdf_onnx_engine_cache()` 与目录级离线严格校验（顺序检查 `PDF_ONNX_TABLE_MODEL_DIR` -> `LYNXTSR_WEIGHTS` -> 包内 `models/` 与本地 HuggingFace Hub 缓存，要求 `eyes_splitter.onnx` 与 `head.onnx` 均非空）。
   - 原生文字通过 `pypdfium2` 的 `FPDFText_GetLooseCharBox`（回退 `get_charbox`）与 `FPDFText_GetCharAngle`（叠加 `FPDFPage_GetRotation` 支持 `/Rotate 90/180/270` 与 90°/270° 旋转竖排标签聚合）按原子词元提取（已删除旧 `atomic_words` 死分支），再由 CJK 感知重聚器合并单元格文本（中文与全角标点邻接不插空格），且 `is_header=False` 交由 `table_span._detect_header_row_count()` 统一识别单行与多级复合表头。
   - `decode_pdf` 支持可选 `settings` 注入并单次打开 PDFium 页面/文本页句柄；仅在非扫描且有可见字符的数字化页面调用 `_analyze_pdf_page_onnx_layout()` 执行受像素上限保护的 120 DPI 版面检测（`FileNotFoundError` 透传并由 `parsing.py` 映射为 `503/50310`，其他布局异常降级为纯文本+有线表）；闭合矢量有线表走 `pdfplumber.find_tables()` 并剔除落入 `image`/`chart` 与高置信正文框的假表；未覆盖且去重后的 `table` 区域在 150 DPI 裁切小图上交由 `extract_table_grid_with_lynxtsr()`（强制 `n_rows >= 2 and n_cols >= 2` 门禁，合并感知 `±8px` / `>=2px` 空白列缝微吸附，且仅在严格降低刺穿数时生效）；仅剔除面积 `< 0.85` 的 `image` 框内杂字（保留 `chart` 图表原文与 `text`/标题/题注叠加文本，`has_box=False` 回退行免于几何误删）；将顶部/底部 `header`/`footer`/`number`（`y1 <= 120` 或 `y0 >= 880`）与左右页边 `aside_text`（`x1 <= 120` 或 `x0 >= 880`）标为 `ContentLayer.FURNITURE`；其余正文与表格复用 PR25 `_xy_cut_layout_order` + `_coalesce_pdfium_line_items`，并防止抑噪后误把数字页翻转为扫描页。
   - **干净切口**：彻底删除 `_extract_controlled_three_line_tables`、`extract_table_grid_with_slanet` 与 `reconstruct_native_digital_table_grid`，全部注册至 `tests/unit/test_cutover.py` `RETIRED`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `_extract_controlled_three_line_tables` | `app/documents/pdf_onnx.py`（`PP_DOC_LAYOUTV2` + `LynxTSR` 零 OCR 表格提取） | `app/documents/decoders.py` | PR27 | `test_cutover.py` `RETIRED` 注册防回流；全仓零引用 |
| `extract_table_grid_with_slanet`（及 `rapid-table` 依赖） | `extract_table_grid_with_lynxtsr`（`lynxtsr` 46 MB FP32 ONNX，零 OCR） | `app/documents/pdf_onnx.py`、`app/documents/decoders.py`、`pyproject.toml` | PR27 | `test_cutover.py` `RETIRED` 注册防回流；`test_pr27_pdf_onnx.py` 禁 `rapid_table`；`uv pip list` 无 `rapid-table` |
| `reconstruct_native_digital_table_grid` | `extract_table_grid_with_lynxtsr`（叠加 `num_cols >= 2` 门禁与空白列缝微吸附） | `app/documents/pdf_onnx.py`、`app/documents/decoders.py` | PR27 | `test_cutover.py` `RETIRED` 注册防回流；全仓零引用；OmniDocBench 与 5 篇论文盲测验证 |

## Testing Decisions

全部验证围绕正式入口、独立反例与真实样本展开：
1. **本地 OCR 与 GPU 互斥单元切面**：`tests/unit/test_pr27_local_ocr.py` 覆盖 `LocalRapidOCRProvider` ONNX 解析、红章/纠偏、SHA-256 缓存、线程数与并发信号量、`VISION_LOCAL_OCR_ENABLED=False`、`local_ocr` 与远端 GPU 提供方严格互斥、离线缺权重快速失败及健康检查独立状态。
2. **数字 PDF ONNX 管线单元切面**：`tests/unit/test_pr27_pdf_onnx.py` 覆盖三线表/无线小数表（`72.5`、`89.5`、`99.95%`）、中文 6×4 + 5 处合并有线表、流程图杂字抑制与超大 `image` 框保护、页眉页脚与页边 `aside_text` `FURNITURE` 标记、90°/270° 旋转表内标签、`LynxTSR` 单列/单行门禁、内列切线 `±8px` 空白列缝吸附、线程锁保护、目录级离线校验（残缺/0 字节/`LYNXTSR_WEIGHTS`）与退役函数清除。
3. **存量契约迁移与回归切面**：显式为既有测试中验证 `NO_VISION` / `42201` / `42205` 拒收契约的用例注入 `VISION_LOCAL_OCR_ENABLED=False`，保持原有业务拒绝断言 100% 完整；`tests/conftest.py` 默认关闭无关用例的 `PDF_ONNX_LAYOUT_ENABLED`（零改动 `app/`），解析用例显式开启。
4. **独立审计与真实论文/公开基准盲测切面**：在临时隔离目录（测后删除）对照评测 OmniDocBench（CVPR 2025，36 份原生数字 PDF / 50 张官方人工标注 HTML 真值表）与 4 篇 2025 年典型 RAG 论文（LightRAG / HippoRAG 2 / DeepRAG / Search-R1）+ BERT（16p）+ RAG（19p），确认 `LynxTSR` 显著优于 `SLANet_plus` 与手写原生列轨道规则；并用正式 `decode_pdf()` 端到端核验 5 篇论文与渲染中文扫描页。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR27-AC01 | 经 `decode_pdf()` 解析合成三线表、含小数无线表、中文 6×4 + 5 合并格有线表、含图框杂字、页眉页脚及页边 `aside_text`、90°/270° 旋转标签的数字 PDF，以及超 85% 面积误检 `image` 框、`LynxTSR` 单列门禁与空白列缝吸附用例 | 三线/无线表零 OCR 还原且小数点零丢失；中文合并表精确保留 `row_span`/`col_span`；图框内杂字被抑制而题注与正文保留；超大 `image` 框不误删整页正文；页眉页脚与页边 `aside_text` 归入 `FURNITURE`；90°/270° 旋转标签完整聚合成词；单列/单行框返回 `None`；切线刺穿普通词框时微吸附至零墨空白列缝 | `tests/unit/test_pr27_pdf_onnx.py` 输出 |
| PR27-AC02 | 默认 `BaseConfig()`（无任何外部视觉 URL）经 `LocalRapidOCRProvider` 与上传入口处理中文扫描 PDF 及纯图片（含红章/歪斜与二次重复上传） | 正常识别入库不返 422；中文召回达标、输出归一化 `[0, 1000]` `bbox`/`polygon`（`EXACT_ELEMENT`）；红章淡化与纠偏路径生效；二次上传命中 SHA-256 缓存 | `tests/unit/test_pr27_local_ocr.py` 与真实扫描页端到端结果 |
| PR27-AC03 | 分别测试 ① `VISION_LOCAL_OCR_ENABLED=False` 且无远端配置；② 任意远端（`paddleocr`/`mineru`/`qwen_vlm`）已配置或已注册且 `VISION_LOCAL_OCR_ENABLED=True`；③ 远端调用抛 500 故障 | ① 返回 `NO_VISION` 并维持 `42201`/`42205` 拒收契约；② `configured_vision_providers()`、`from_settings()`、`_resolve_chain()` 与 `_resolve_element_chain()` 均严格排除 `local_ocr`；③ 远端 500 直接上抛 502，严禁静默回退至 `local_ocr` | `tests/unit/test_pr27_local_ocr.py` 与迁移后的 `NO_VISION` 回归 |
| PR27-AC04 | 验证 ONNX 线程数、进程内并发 `BoundedSemaphore`、`CircuitCompartment.VISION_LOCAL_OCR`、`TableReader` 锁保护、`KB_OFFLINE_STRICT=True` 缺失/残缺/0 字节 `LynxTSR` 权重目录与 `LYNXTSR_WEIGHTS`，以及无 `MODEL_GATEWAY_BASE_URL` 时的 `_evaluate_vision()` | 线程参数与并发限制生效；不新增本地单文档页数硬上限（复用 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor`）；离线缺目录/缺文件/0 字节快速报错不挂起；健康检查视觉状态为 `OK` / `enabled=True` / `detail="local_ocr"` | `tests/unit/test_pr27_local_ocr.py` 与 `tests/unit/test_pr27_pdf_onnx.py` 输出 |
| PR27-AC05 | 临时目录下载 OmniDocBench 50 张真值表及 `bert_1810_04805.pdf`（16p）、`rag_2005_11401.pdf`（19p）、`deeprag_2025.pdf`（14p）、`hipporag2_icml2025.pdf`（19p）、`search_r1_2025.pdf`（31p），经正式 `decode_pdf()` 与盲测对照脚本实测 | 中文研报三线/无线表显著超越 `SLANet_plus` 与手写规则；BERT 8/8、RAG 7/7（0 图 1 杂字泄漏，小数完整）、DeepRAG T1 `35×15` 完整无截断、HippoRAG 2 `14/14`（无千分位/斜杠劈裂）、Search-R1 主表全对齐且单列提示框被拦截 | 盲测与 `decode_pdf()` 实测记录（临时目录测后清理） |
| PR27-AC06 | 核查 `_extract_controlled_three_line_tables`、`extract_table_grid_with_slanet`、`reconstruct_native_digital_table_grid`、`rapid-table`、`openvino` 与 `PYTEST_CURRENT_TEST` | 退役符号彻底删除并被 `test_cutover.py` 拦截；`pyproject.toml`/`uv.lock`/`.venv`/`app/` 零 `rapid-table` 与 `openvino`；`app/` 零 `PYTEST_CURRENT_TEST` | `test_cutover.py`、`rg` 与 `uv pip list` 输出 |
| PR27-AC07 | 运行全套静态门禁、定向回归与真实 4 服务 Docker 集成测试 | `ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app` 全绿；PR27/cutover/架构/解析回归通过 | 命令行汇总输出 |

## Out of Scope

- 引入 PyMuPDF 商业授权依赖或 `openvino` 推理后端；
- 在 CPU 上接入重型 `PP-StructureV3` 全家桶、`SLANeXt`、Docling/PyTorch 或公式/印章/图表大模型；
- 扫描页内的自动表格结构重建（第一版 `LocalRapidOCRProvider` 聚焦高准确度纯文本与精确四点框，后续按需叠加轻量 `LynxTSR`）；
- Alembic 数据库表结构变更与外部协议破坏性改动。

## Further Notes

- **零数据库迁移**：PR27 不修改 PG 表结构或 Alembic revision。
- **离线权重部署**：支持 `VISION_LOCAL_OCR_MODEL_DIR`、`PDF_ONNX_LAYOUT_MODEL_PATH`、`PDF_ONNX_TABLE_MODEL_DIR`（或 `LYNXTSR_WEIGHTS`）显式指向离线挂载目录；默认缓存缺文件且 `KB_OFFLINE_STRICT=True` 时快速报错（解析入口映射为 `503/50310`，不误报为 `422/42204 ERR_CORRUPT_PDF`）。
- **关于 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC`**：按用户要求不额外设置本地 OCR 专用单文档页数默认值，统一复用现有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列治理。
- **ONNX 权重官方下载地址与校验和（合计约 280 MB，零 OpenVINO）**：

| 用途 | 文件名 | 大小 | 官方下载地址 | SHA-256 | 对应环境变量 |
| --- | --- | --- | --- | --- | --- |
| 数字 PDF 版面检测（`PP_DOC_LAYOUTV2`） | `pp_doc_layoutv2.onnx` | 204.1 MB | `https://www.modelscope.cn/models/RapidAI/RapidLayout/resolve/v1.2.0/onnx/pp_doc_layout/pp_doc_layoutv2.onnx` | `0bd2ea0997fe0789f0300292291f8bbf897d890b44a9a3bd5be72afd6198aa90` | `PDF_ONNX_LAYOUT_MODEL_PATH` |
| 数字 PDF 无线/三线表（`LynxTSR`） | `eyes_splitter.onnx` | 41.8 MB | `https://huggingface.co/torvexlabs/lynxtsr/resolve/main/eyes_splitter.onnx` | `49fce9ac7aed286352c6590e5e3fd954039b309ada764f92d6a0c49566402198` | `PDF_ONNX_TABLE_MODEL_DIR`（或 `LYNXTSR_WEIGHTS`） |
| 数字 PDF 无线/三线表（`LynxTSR`） | `head.onnx` | 4.0 MB | `https://huggingface.co/torvexlabs/lynxtsr/resolve/main/head.onnx` | `f1e88cd6255c7083ce0a49fbd0210949686a0be921984e21e5507d9b114103bb` | `PDF_ONNX_TABLE_MODEL_DIR`（或 `LYNXTSR_WEIGHTS`） |
| 扫描件本地 CPU OCR 检测（`PP-OCRv6 small`） | `PP-OCRv6_det_small.onnx` | 9.5 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/det/PP-OCRv6_det_small.onnx` | `090f04abcd9d9a7498bc4ebf677e4cb9bdce1fe4197ddb7e529f1ef44e1ff94f` | `VISION_LOCAL_OCR_MODEL_DIR` |
| 扫描件本地 CPU OCR 识别（`PP-OCRv6 small`） | `PP-OCRv6_rec_small.onnx` | 20.3 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/rec/PP-OCRv6_rec_small.onnx` | `6f327246b50388f3c176ae304bd95767ea6dc0c9ae92153ef8cbe210b3c14884` | `VISION_LOCAL_OCR_MODEL_DIR` |
| 扫描件本地 CPU OCR 方向分类（`PP-OCRv4 cls`） | `ch_ppocr_mobile_v2.0_cls_mobile.onnx` | 0.6 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv4/cls/ch_ppocr_mobile_v2.0_cls_mobile.onnx` | `e47acedf663230f8863ff1ab0e64dd2d82b838fceb5957146dab185a89d6215c` | `VISION_LOCAL_OCR_MODEL_DIR` |

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`fix/pr26-tier1-tests-rerank-chunker`（`3075f76`）-> 工作分支 `feat/pr27-cpu-onnx-pdf-and-local-ocr`

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR27-AC01 | `app/documents/pdf_onnx.py`、`app/documents/decoders.py`、`app/utils/image_ops.py`、`tests/unit/test_pr27_pdf_onnx.py` | 11 文件定向回归（含 `test_pr27_pdf_onnx.py` 12/12）+ `native_chinese.pdf` 正式 `decode_pdf()` 冒烟 | **11 文件合计 `156 passed`**（修复 `test_pr27_pdf_onnx.py` 新增回归夹具后 `12 passed in 5.78s`）；中文 CID（`GB/T 35273-2020 个人信息安全规范`）零拆字、全角标点邻接无多余空格、`25°C` 同行不拆、18pt 跨行标签不吞子行、`/Rotate 90` 旋转页显示坐标正确；合并感知空白列缝微吸附（`>=2px` 且严格降刺穿数）；`chart` 原文与叠加 `text` 保留、`has_box=False` 不误删、抑噪不误翻 `is_scan_page`；`is_header=False` 正确识别多级复合表头；`textpage`/`page` 单次打开并在异常时 `finally` 关闭 | PASS | 无缺口 |
| PR27-AC02 | `app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`、`app/utils/html_table.py`、`app/utils/image_ops.py`、`tests/unit/test_pr27_local_ocr.py` | 默认 `BaseConfig()`（零外部 GPU URL）端到端 + `test_pr27_local_ocr.py`（7/7） | `vision_available=True`；上传 `200` 中文召回 `40/40`、SHA-256 缓存命中；审计后补强：`LocalRapidOCRProvider` 兜底包装全部 `Exception` 子类、EXIF Orientation=6 在 `run_local_ocr`/`deskew`/`fade_red_seal` 尺寸一致、NumPy 向量化去红章保留白底原字节不变、统一 Otsu + 展开画布 L2 投影纠偏（0° 直页不误旋、灰底老化纸 `-6.5°` 准确检出）、扫描 2 列 KV 表单与页中全宽段落及 Y 抖动同行阅读序正常 | PASS | 无缺口 |
| PR27-AC03 | `app/core/config.py`、`app/integrations/vision_spi.py`、`app/services/document_service.py`、`app/api/v1/routes/documents.py`、迁移后的 `NO_VISION` 测试文件 | 对抗脚本（A1–A7）+ `test_pr27_local_ocr.py` + `test_pr15_vision_operatorization.py` | A1–A6 全通；审计后对齐 `/v1/documents/upload-capabilities` 与 `document_service.py` 口径（`app.state.vision_registry` 显式为空时返 `vision_available=False`），并在存在远端 GPU 提供方时使 `list_kinds()` 排除 `LOCAL_OCR` | PASS | 无缺口 |
| PR27-AC04 | `app/integrations/local_ocr.py`、`app/documents/pdf_onnx.py`、`app/components/parsing.py`、`app/services/health_service.py`、`app/utils/image_ops.py` | `test_pr27_local_ocr.py` + `test_pr27_pdf_onnx.py` | 共享 `clamp_thread_count` 收口至 `[1, os.cpu_count()]`；`BoundedSemaphore` 与 `CircuitCompartment.VISION_LOCAL_OCR` 独立隔离；`clear_pdf_onnx_engine_cache()` 公开清理；`LynxTSR`/布局缺失离线快抛 `FileNotFoundError`，经 `parsing.py` 映射为 `503/50310`（非 `422/42204 ERR_CORRUPT_PDF`）；非 `FileNotFoundError` 布局异常优雅降级为纯文本+有线表；`_evaluate_vision()` 独立返 `OK`/`local_ocr` | PASS | 无缺口 |
| PR27-AC05 | `app/documents/pdf_onnx.py`、`app/documents/decoders.py` | 隔离临时目录盲测对照（OmniDocBench 36 份数字 PDF / 50 张人工真值表 + 4 篇 2025 RAG 论文）+ 正式 `decode_pdf()` 实测 5 篇论文（`verify_5papers.py`，测后已删 `/tmp/pr27_lynx_verify`） | **OmniDocBench 4 路盲测**（中文研报三线/无线表 n=18）：`LynxTSR` TEDS **`0.7507`** / TEDS-S **`0.8081`** / Adj-F1 **`0.7991`** / 列精确 `16/18`，显著高于 `SLANet_plus`（`0.7021 / 0.7631 / 0.7375 / 15/18`）与手写列轨道规则（`0.6516 / 0.6916 / 0.6935 / 11/18`）；**5 篇真实论文 `decode_pdf()`**：BERT（16p）`21.91s / 877.9 MB` `8/8` 表（T1 `6×10` 完整，`p1 arXiv` 进 `FURNITURE`）；RAG（19p）`20.61s / 892.4 MB` `7/7` 表（`p2` 图 1 零泄漏、`72.5/89.5/75.1/91.6` 全在）；DeepRAG（14p）`17.00s / 911.8 MB` `7/7` 表（T1 `35×15` 完整无截断）；HippoRAG 2（19p）`23.98s / 968.6 MB` `14/14` 表（无千分位/斜杠劈裂，T9 `Avg` 恢复）；Search-R1（31p）`38.84s / 1053.6 MB` `8` 表（T1–T7 全 `Nx9` 对齐，p.26 单列提示框已过滤） | PASS | 极窄相邻双数字列（OmniDocBench `jps.21547`）及极紧凑 `\multirow{2}` 行（RAG T2/T6 前两行）仍偶有轻度合并，后续可按需叠加 PDF 矢量横线/灰底色块约束 |
| PR27-AC06 | `app/documents/pdf_onnx.py`、`app/documents/decoders.py`、`tests/unit/test_cutover.py`、`pyproject.toml`、`uv.lock` | `uv run pytest -q --tb=short tests/unit/test_cutover.py` + `rg` + `uv pip list` | `_extract_controlled_three_line_tables`、`extract_table_grid_with_slanet`、`reconstruct_native_digital_table_grid`、`bbox_px`、`_SpanItem` 6 废字段与 `atomic_words` 死分支已彻底清理；`app/` 零 `rapid_table`、`openvino` 与 `PYTEST_CURRENT_TEST`；零 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC` | PASS | 无缺口 |
| PR27-AC07 | 审计修复与全仓静态门禁（集成基线见 `1642f9b`/`5651029`） | `ruff check app tests`、`ruff format --check app tests`、`lint-imports`、`deptry .`、`mypy app`；11 文件定向 pytest + 真实 `native_chinese.pdf` 冒烟 | 5 项静态门禁全绿（`ruff`/`format` 257 文件、`lint-imports` 8/8、`deptry` 171 文件、`mypy` 170 文件 0 errors）；11 文件定向回归合计 `156 passed`；`native_chinese.pdf`（2 页）`IS_SCAN=[False, False]` 且 `GB/T 35273-2020 个人信息安全规范` 完整无拆字 | PASS | 无缺口 |

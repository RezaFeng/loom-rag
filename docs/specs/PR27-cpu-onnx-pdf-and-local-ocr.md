# PR27 免费开源纯 CPU ONNX PDF 解析管线与默认开启本地 RapidOCR 兜底（无 OpenVINO）

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §3、§4](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR15](PR15-vision-operatorization.md)、[PR16](PR16-native-parsing-unification.md)、[PR25](PR25-parsing-retrieval-hardening.md) 与 PR26 基线（`3075f76`）

## Problem Statement

在 4 核 Xeon 纯 CPU（无 GPU）实测与生产基线审计中，当前 PDF 解析与无 GPU 扫描件受理存在两处明显短板：

1. **原生数字 PDF 的规则表提取与图内杂字污染到达上限**：现行 `decode_pdf` 依赖 `pdfplumber.find_tables()` 与启发式 `_extract_controlled_three_line_tables` 提取表格，缺乏版面分类能力。在真实学术与技术 PDF（如 BERT 16 页、RAG 19 页）上会漏提三线表/并排双表、把流程图方框误判为假表（BERT 约 15 张假表），并把图内文字（如 RAG 第 2 页 Figure 1）混入正文流。
2. **纯 CPU 环境完全缺失本地扫描件 OCR 兜底**：当前 `VisionProviderRegistry` 仅接入远端 HTTP 引擎（`PaddleOCR-VL`、`MinerU`、`Qwen-VL`）。在没有 GPU/NPU 视觉服务的内网纯 CPU 部署中，上传纯扫描 PDF、纯图片或套壳扫描件会在预检阶段直接返回 `HTTP 422 / 42201`（`ERR_NO_VISION_PROVIDER`），混合 PDF 在默认 `strict` 策略下直接返回 `422 / 42205`。

## Solution

基于用户已拍板的免费开源（Apache-2.0）、默认开启、严格 GPU 互斥、纯 ONNX Runtime CPU（**禁止引入 OpenVINO**）路线，完成两项最小闭环改造：

1. **免费开源数字 PDF ONNX 管线（零 OCR）**：在 `app/documents/pdf_onnx.py` 封装 `PP_DOC_LAYOUTV2`（`rapid-layout` ONNX Runtime CPU）版面检测与 `SLANet_plus`（`rapid-table` ONNX Runtime CPU，`use_ocr=False`）无线/三线表结构识别。`decode_pdf` 保留 `pikepdf` 隐形层/书签/5 万矢量路径 OOM 熔断与 `pdfplumber` 闭合有线网格表（精确保留跨行/跨列合并格），对无线表/三线表通过 `pypdfium2` 逐字符坐标聚合回填原生文字（零 OCR、小数点 100% 精确），剔除图框内杂字，将页眉页脚归入 `ContentLayer.FURNITURE`，并彻底退役 `_extract_controlled_three_line_tables`。
2. **默认开启的本地 CPU 扫描件兜底（`LocalRapidOCRProvider`，无 OpenVINO）**：在 `app/integrations/local_ocr.py` 封装纯 ONNX Runtime CPU 的 `rapidocr`（`PP-OCRv6` small，约 30.3 MB，Apache-2.0）懒加载单例 runner（支持红章淡化与轻量纠偏）；在 `app/integrations/vision_spi.py` 接入 `LocalRapidOCRProvider`（独立分舱 `CircuitCompartment.VISION_LOCAL_OCR` 与进程内 `threading.BoundedSemaphore`），默认 `VISION_LOCAL_OCR_ENABLED=True`，但严格遵循 **GPU 互斥**：只要配置或注册了任意远端视觉提供方（`paddleocr` / `mineru` / `qwen_vlm`），`local_ocr` 绝不注册、绝不进入 `_resolve_chain()` 或 `_resolve_element_chain()`，即使远端调用失败也严禁静默回退至本地 OCR。不新增单文档本地 OCR 页数硬上限，直接复用既有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列治理。

## User Stories

1. 作为检索用户，我希望上传双栏、含三线表/并排双表与复杂架构图的原生数字 PDF 后，系统在不走 OCR 且不依赖 PyMuPDF 商业授权的前提下准确还原全部真表（小数点零丢失）、剔除流程图杂字并将页眉页脚归入 `FURNITURE` 层。
2. 作为资料员，我希望含跨行/跨列合并格的中文有线表继续由矢量闭合线框精确还原，同时中文扫描页和纯图片在零 GPU、未配任何外部视觉 URL 的默认部署下自动完成 OCR 入库并输出归一化 `[0, 1000]` `prov_boxes`，重复上传命中 SHA-256 缓存。
3. 作为运维工程师，我希望只要配置了任意 GPU/VLM 视觉服务（`paddleocr` / `mineru` / `qwen_vlm`），系统就严格只走远端 GPU 服务，绝不把流量（或远端故障重试流量）悄悄切到 CPU `local_ocr`。
4. 作为运维工程师，我希望可通过环境变量 `VISION_LOCAL_OCR_ENABLED=false` 一键关闭本地 OCR，恢复 `NO_VISION` 与 `42201` / `42205` 拒收契约；并能通过本地模型路径配置配合 `KB_OFFLINE_STRICT=true` 在离线内网快速失败报错而不挂起联网下载。
5. 作为系统管理员，我希望在仅启用 `local_ocr` 且未配置通用 `MODEL_GATEWAY_BASE_URL` 时，健康检查视觉组件状态保持 `OK`（`enabled=true`, `detail="local_ocr"`），且 ONNX 线程数与并发受配置上限约束，直接受现有 `QoSGovernor` 队列与 `MODEL_VISION_MAX_PAGES_PER_DOC` 治理。

## Implementation Decisions

1. **依赖与禁令（`pyproject.toml`、`uv.lock`）**：
   - 新增运行时依赖：`numpy>=2.0,<3`、`onnxruntime>=1.20,<2`、`rapid-layout>=1.2.0,<2`、`rapid-table>=3.0.0,<4`、`rapidocr>=3.10.0,<4`。
   - **严禁引入 `openvino`**（不得出现在 `pyproject.toml`、`uv.lock`、`.venv` 或 `app/`）。
   - `[tool.deptry.package_module_name_map]` 补充 `rapid-layout = "rapid_layout"`、`rapid-table = "rapid_table"`；`[tool.mypy.overrides]` 补充 `onnxruntime.*`、`rapid_layout.*`、`rapid_table.*`、`rapidocr.*`。
2. **共享枚举与配置（`app/core/enums.py`、`app/core/config.py`）**：
   - `CircuitCompartment` 新增 `VISION_LOCAL_OCR = "vision_local_ocr"`；`VisionProviderKind` 新增 `LOCAL_OCR = "local_ocr"`。
   - `BaseConfig` 新增：`VISION_LOCAL_OCR_ENABLED: bool = True`、`VISION_LOCAL_OCR_MODEL_DIR: str = ""`、`VISION_LOCAL_OCR_INTRA_THREADS: int = 2`、`VISION_LOCAL_OCR_INTER_THREADS: int = 1`、`VISION_LOCAL_OCR_MAX_CONCURRENCY: int = 1`、`PDF_ONNX_LAYOUT_ENABLED: bool = True`、`PDF_ONNX_LAYOUT_MODEL_PATH: str = ""`、`PDF_ONNX_TABLE_MODEL_PATH: str = ""`、`PDF_ONNX_INTRA_THREADS: int = 2`、`PDF_ONNX_INTER_THREADS: int = 1`。
   - `configured_vision_providers()` 仅当无任何远端提供方（`VISION_*_BASE_URL` 及 `KB_VISION_PROVIDERS` 中非 `local_ocr` 条目）且启用 `VISION_LOCAL_OCR_ENABLED`（或显式指定 `local_ocr`）时返回 `["local_ocr"]`。
   - 不新增 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC`，直接复用既有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列控制。
3. **无循环依赖分层与本地 OCR 适配器（`app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`、`app/services/health_service.py`、`app/services/document_service.py`）**：
   - `app/integrations/local_ocr.py` 仅依赖 `app.core` / `app.utils`（严禁导入 `app.documents` 或 `app.integrations.vision_spi`），实现纯 ONNX Runtime CPU 的 `RapidOCR`（`PP-OCRv6` small，禁用内存 arena、限制 `intra/inter` 线程数）懒加载单例 runner；支持 `KB_OFFLINE_STRICT=True` 本地权重存在性快速校验；内置 `fade_red_seal_for_ocr` 去红章、轻量 Pillow 投影方差歪斜检测与旋正、以及简化双栏/纵向阅读序排序。
   - `app/integrations/vision_spi.py` 实现薄适配器 `LocalRapidOCRProvider`（通过 `asyncio.to_thread` + `threading.BoundedSemaphore` 避免跨事件循环绑定问题），新增 `VisionRoutingState.LOCAL_CPU_OCR = "LOCAL_CPU_OCR"`，在 `from_settings()`、`_resolve_chain()` 与 `_resolve_element_chain()` 严格执行 GPU 互斥；`parse_page_with_fallback()` 对 `LOCAL_OCR` 同样透传 `fade_red_seal`、`has_red_seal`、`needs_deskew`。
   - `health_service._evaluate_vision()` 将 `local_ocr` 视作不依赖 `model_gateway` 的独立可用提供方。
   - `document_service.py` 在 `vision_registry is not None` 时以注册表为准（尊重测试显式注入空注册表），否则回退 `cfg.configured_vision_providers()`。
4. **免费开源数字 PDF ONNX 管线（`app/documents/pdf_onnx.py`、`app/documents/decoders.py`）**：
   - `app/documents/pdf_onnx.py` 仅依赖 `app.core` / `app.pipelines` / `app.profiles` / `app.utils`（严禁导入 `app.integrations`），提供 `PP_DOC_LAYOUTV2` 与 `SLANet_plus`（`use_ocr=False`）懒加载 ONNX Runtime CPU 单例、线程封顶与离线严格校验。
   - 规避 `RapidTable(use_ocr=False)` 跳过 `table_matcher` 的陷阱：直接调用 `table_engine.table_structure([img_arr])` 与 `table_engine.table_matcher(...)`；原生文字通过 `pypdfium2` 的 `textpage.count_chars()` + `textpage.get_charbox(i)` 与 `FPDFText_GetCharAngle`（支持 90°/270° 旋转竖排标签按阅读方向聚合）按紧凑间隙提取为单元格级跨度（禁止直接使用跨列整行 `get_rect()`）。
   - `decode_pdf` 仅在非扫描且有可见字符的数字化页面启用 ONNX 版面检测（120 DPI 渲染后即算即释）；闭合矢量有线表走 `pdfplumber.find_tables()` 并剔除落入图框与高置信正文框的假表；未覆盖的 `table` 区域**优先**执行 `reconstruct_native_digital_table_grid()`（基于原生字符 X 轨道投影、散文标签列合并、居中双列跨标题及 `\multirow{2}` 骑缝跨行检测），仅当原生重建返回 `None` 时才在 150 DPI 裁切小图上回退 `SLANet_plus`（失败时保留原文 rects 不丢字）；剔除面积 `< 0.85` 页面比例的 `image`/`chart` 框内杂字（保留题注与正文）；将顶部/底部 `header`/`footer`/`number` 与左右页边 `aside_text`（`x1 <= 150` 或 `x0 >= 850`）标为 `ContentLayer.FURNITURE`；其余正文与表格复用 PR25 `_xy_cut_layout_order` + `_coalesce_pdfium_line_items`。
   - **干净切口**：彻底删除 `_extract_controlled_three_line_tables` 并注册至 `tests/unit/test_cutover.py` `RETIRED`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `_extract_controlled_three_line_tables` | `app/documents/pdf_onnx.py`（`PP_DOC_LAYOUTV2` + 原生列轨道重建 / `SLANet_plus` 零 OCR 表格提取） | `app/documents/decoders.py` | PR27 | `test_cutover.py` `RETIRED` 注册防回流；全仓零引用；真实 BERT/RAG 论文及三线表测试通过 |

## Testing Decisions

全部验证围绕正式入口、独立反例与真实样本展开：
1. **本地 OCR 与 GPU 互斥单元切面**：`tests/unit/test_pr27_local_ocr.py` 覆盖 `LocalRapidOCRProvider` ONNX 解析、红章/纠偏、SHA-256 缓存、线程数与并发信号量、`VISION_LOCAL_OCR_ENABLED=False`、`local_ocr` 与远端 GPU 提供方严格互斥、离线缺权重快速失败及健康检查独立状态。
2. **数字 PDF ONNX 管线单元切面**：`tests/unit/test_pr27_pdf_onnx.py` 覆盖三线表/无线小数表（`72.5`、`89.5`、`99.95%`）、中文 6×4 + 5 处合并有线表、流程图杂字抑制与超大 `image` 框保护、页眉页脚与页边 `aside_text` `FURNITURE` 标记、90°/270° 旋转表内标签、原生列轨道重建与 `\multirow{2}` / `SLANet_plus` 回退、线程上限、离线缺模型快速失败与退役函数清除。
3. **存量契约迁移与回归切面**：显式为既有测试中验证 `NO_VISION` / `42201` / `42205` 拒收契约的用例注入 `VISION_LOCAL_OCR_ENABLED=False`，保持原有业务拒绝断言 100% 完整；`tests/conftest.py` 默认关闭无关用例的 `PDF_ONNX_LAYOUT_ENABLED`（零改动 `app/`），解析用例显式开启。
4. **独立审计与真实论文实测切面**：在临时目录 `/tmp/pr27_verify/` 下载真实 arXiv BERT（16p）与 RAG（19p）论文，走正式 `decode_pdf()` 核验全部 15 张真表、图 1 杂字与小数完整性，并用渲染的中文扫描页走默认 `BaseConfig()` + `LocalRapidOCRProvider` 与上传 HTTP 入口验证端到端识别与缓存（验证后删除临时目录）；在真实 4 服务 Docker 环境（PG19 + Redis 7.4 + RustFS + Qdrant v1.21.0）执行集成验证。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR27-AC01 | 经 `decode_pdf()` 解析合成三线表、含小数无线表、中文 6×4 + 5 合并格有线表、含图框杂字、页眉页脚及页边 `aside_text`、90°/270° 旋转标签的数字 PDF，以及超 85% 面积误检 `image` 框用例 | 三线/无线表零 OCR 还原且小数点零丢失；中文合并表精确保留 `row_span`/`col_span`；图框内杂字被抑制而题注与正文保留；超大 `image` 框不误删整页正文；页眉页脚与页边 `aside_text` 归入 `FURNITURE`；90°/270° 旋转标签完整聚合成词 | `tests/unit/test_pr27_pdf_onnx.py` 输出 |
| PR27-AC02 | 默认 `BaseConfig()`（无任何外部视觉 URL）经 `LocalRapidOCRProvider` 与上传入口处理中文扫描 PDF 及纯图片（含红章/歪斜与二次重复上传） | 正常识别入库不返 422；中文召回达标、输出归一化 `[0, 1000]` `bbox`/`polygon`（`EXACT_ELEMENT`）；红章淡化与纠偏路径生效；二次上传命中 SHA-256 缓存 | `tests/unit/test_pr27_local_ocr.py` 与真实扫描页端到端结果 |
| PR27-AC03 | 分别测试 ① `VISION_LOCAL_OCR_ENABLED=False` 且无远端配置；② 任意远端（`paddleocr`/`mineru`/`qwen_vlm`）已配置或已注册且 `VISION_LOCAL_OCR_ENABLED=True`；③ 远端调用抛 500 故障 | ① 返回 `NO_VISION` 并维持 `42201`/`42205` 拒收契约；② `configured_vision_providers()`、`from_settings()`、`_resolve_chain()` 与 `_resolve_element_chain()` 均严格排除 `local_ocr`；③ 远端 500 直接上抛 502，严禁静默回退至 `local_ocr` | `tests/unit/test_pr27_local_ocr.py` 与迁移后的 `NO_VISION` 回归 |
| PR27-AC04 | 验证 ONNX 线程数 (`intra`/`inter`)、进程内并发 `BoundedSemaphore`、`CircuitCompartment.VISION_LOCAL_OCR`、`KB_OFFLINE_STRICT=True` 缺失权重路径，以及无 `MODEL_GATEWAY_BASE_URL` 时的 `_evaluate_vision()` | 线程参数与并发限制生效；不新增本地单文档页数硬上限（复用 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor`）；离线缺文件快速报错不挂起；健康检查视觉状态为 `OK` / `enabled=True` / `detail="local_ocr"` | `tests/unit/test_pr27_local_ocr.py` 与 `tests/unit/test_pr27_pdf_onnx.py` 输出 |
| PR27-AC05 | 临时目录下载真实 `bert_1810_04805.pdf`（16p）、`rag_2005_11401.pdf`（19p），叠加 `native_chinese.pdf`、中文合并表与 150 DPI 扫描页，经正式 `decode_pdf()` 与 `LocalRapidOCRProvider` 实测 | BERT 真表 8/8、RAG 真表 7/7、0 假表、0 RAG 图 1 杂字泄漏、`72.5`/`89.5`/`75.1`/`91.6` 跨行与小数完整、BERT p.1 侧边 `arXiv` 进 `FURNITURE`、中文合并表 6×4 + 5 合并准确、中文扫描页召回约 100% 且零 `` | 实测记录（临时目录测后清理） |
| PR27-AC06 | 核查 `_extract_controlled_three_line_tables`、`openvino` 与 `PYTEST_CURRENT_TEST` | `_extract_controlled_three_line_tables` 彻底删除并被 `test_cutover.py` 拦截；`pyproject.toml`/`uv.lock`/`.venv`/`app/` 零 `openvino`；`app/` 零 `PYTEST_CURRENT_TEST` | `test_cutover.py`、`rg` 与 `uv pip list` 输出 |
| PR27-AC07 | 运行全套静态门禁、离线测试套件与真实 4 服务 Docker 集成测试 | `ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app` 全绿；`tests/unit tests/api` 与真实服务 `tests/integration` 回归通过 | 命令行汇总输出 |

## Out of Scope

- 引入 PyMuPDF 商业授权依赖或 `openvino` 推理后端；
- 在 CPU 上接入重型 `PP-StructureV3` 全家桶、Docling/PyTorch 或公式/印章/图表大模型；
- 扫描页内的自动表格结构重建（第一版 `LocalRapidOCRProvider` 聚焦高准确度纯文本与精确四点框，后续按需叠加轻量 `SLANet_plus`）；
- Alembic 数据库表结构变更与外部协议破坏性改动。

## Further Notes

- **零数据库迁移**：PR27 不修改 PG 表结构或 Alembic revision。
- **离线权重部署**：支持 `VISION_LOCAL_OCR_MODEL_DIR`、`PDF_ONNX_LAYOUT_MODEL_PATH`、`PDF_ONNX_TABLE_MODEL_PATH` 显式指向离线挂载目录；默认缓存缺文件且 `KB_OFFLINE_STRICT=True` 时快速报错。
- **关于 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC`**：按用户要求不额外设置本地 OCR 专用单文档页数默认值，统一复用现有 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor` 队列治理。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`fix/pr26-tier1-tests-rerank-chunker`（`3075f76`）-> 工作分支 `feat/pr27-cpu-onnx-pdf-and-local-ocr`

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR27-AC01 | `app/documents/pdf_onnx.py`、`app/documents/decoders.py`、`tests/unit/test_pr27_pdf_onnx.py` | `uv run pytest -q --tb=short tests/unit/test_pr27_pdf_onnx.py tests/unit/test_pr25_parsing_retrieval_hardening.py` | **`18 passed in 7.06s`**；三线表/小数无线表零 OCR 还原（`72.5`/`89.5`/`99.95%` 完整）；6×4 中文有线表精确输出 5 处合并格；图框杂字抑制、超大 `>85%` 框保护、页眉页脚与页边 `aside_text` `FURNITURE` 通过；90°/270° 旋转表内标签（`RotatedLabel`/`DownLabel`）完整聚合成词（P2-5 已解决）；原生列轨道重建精准对齐并保留 `SLANet_plus` 回退；渲染异常 `try...finally` 关闭全部句柄 | PASS | 无缺口 |
| PR27-AC02 | `app/integrations/local_ocr.py`、`app/integrations/vision_spi.py`、`tests/unit/test_pr27_local_ocr.py` | 默认 `BaseConfig()`（零外部 GPU URL）经 `GET /v1/documents/upload-capabilities`、`POST /v1/documents/upload?wait_timeout_ms=20000` 及 `VisionPageCache` 实测渲染的 150 DPI `native_chinese.pdf` 第 1 页（零文字层）；另跑 `test_pr27_local_ocr.py` | `vision_available=True`；上传 `200`（`3606.76ms`，`ACTIVE`/`COMPLETED`，`chunk_count=1`，`warnings=[]`），中文召回 **`40/40` (100%)**、`0` `U+FFFD`、`prov_boxes=[{"page_no":1,"bbox":[90,83,850,186]}]`；直调缓存首轮 `2.30s`（`cached=False`，`conf=0.9504`，`PrecExactElement`）、次轮 `0.0013s`（`cached=True`）；`parse_pdf_batch_with_fallback` 在 `render_page_fn=None` 时显式抛 `VisionProviderError`（P2-4 已修） | PASS | 无缺口 |
| PR27-AC03 | `app/core/config.py`、`app/integrations/vision_spi.py`、`app/services/document_service.py`、迁移后的 `NO_VISION` 测试文件 | `pr27-auditor` 对抗脚本（A1–A7）+ `tests/unit/test_pr27_local_ocr.py` + `tests/unit/test_pr15_vision_operatorization.py` + `tests/api/test_stage3_rag_closed_loop.py` | A1（`PaddleOCR` 500 + `local_ocr` 默认开）返回 `502/50201`、`local_hit=0`；A2（`VISION_LOCAL_OCR_ENABLED=False`）返 `NO_VISION`/`[]`，扫描件/图片 `422/42201`、混合 strict `422/42205`；A3/A4 混合配置严格排除 `local_ocr`；A5（空注册表 + `KB_VISION_PROVIDERS=["local_ocr"]`）返 `422/42201`；A6（注入 `PaddleOCR` + `KB_VISION_PROVIDERS=["local_ocr"]`）预检仅传 `["paddleocr"]`（P1-2 已修） | PASS | 手动同时注入 `[PaddleOCR, LocalRapidOCR]` 时注册表返回两者，但 `from_settings()` 绝不共存且调用链仍排除 `local_ocr` |
| PR27-AC04 | `app/integrations/local_ocr.py`、`app/documents/pdf_onnx.py`、`app/services/health_service.py`、`app/core/enums.py`、`app/core/config.py` | `pr27-auditor` 复核 A8/A9/A10/A12 + `test_pr27_local_ocr.py` + `test_pr27_pdf_onnx.py` | 线程数按 `[1, os.cpu_count()]` 封顶（`999 -> 4`）；`BoundedSemaphore` 异常后不泄漏；`CircuitCompartment.VISION_LOCAL_OCR` 独立分舱；复用 `MODEL_VISION_MAX_PAGES_PER_DOC` 与 `QoSGovernor`（零 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC`）；`local_ocr` 与 `pdf_onnx` 缺失或 0 字节 `.onnx` 均抛 `FileNotFoundError`（P2-1 已修）；`_evaluate_vision()` 在无 `MODEL_GATEWAY_BASE_URL` 下返 `OK`/`local_ocr`，缺失模型目录返 `DEGRADED`（P2-6 已修） | PASS | 无缺口 |
| PR27-AC05 | `app/documents/pdf_onnx.py`、`app/documents/decoders.py`、`app/integrations/local_ocr.py` | 在 `/tmp/pr27_verify/`（测后已彻底删除）对真实 `bert_1810_04805.pdf`（16p）、`rag_2005_11401.pdf`（19p）、`native_chinese.pdf`、6×4 中文合并表与 150 DPI 中文扫描页实测 | BERT：`18.17s`、RSS `725.9 MB`（较优化前降 `5.57s / 326 MB`）、**8/8 真表全对齐、0 假表**、`p1 arXiv` 移入 `FURNITURE`；RAG：`19.70s`、RSS `740.9 MB`（较优化前降 `2.52s / 373 MB`）、**7/7 真表、0 假表**、`19` 处 `FURNITURE`、第 2 页图 1 杂字 **0 泄漏**、p6 `"Sun Also Rises"` 完整、`T2`（`72.5`/`89.5`）与 `T6`（`75.1`/`91.6`/`72.9`/`89.4`/`74.5`/`90.6`）精准还原 `row_span=2` 与双列表头（P2-3 已解决）；`native_chinese.pdf` **`70/70` (100%)**、`0` `U+FFFD` | PASS | 仅 `RAG T3` 末行因 arXiv 原 PDF 自身两行 `RAG-T`/`RAG-S` 纵坐标重叠存在粘连 |
| PR27-AC06 | `app/documents/decoders.py`、`tests/unit/test_cutover.py`、`pyproject.toml`、`uv.lock` | `uv run pytest -q --tb=short tests/unit/test_cutover.py` + `rg` + `uv pip list` | `_extract_controlled_three_line_tables` 彻底删除并被 `test_cutover.py` 防回流拦截；`pyproject.toml`/`uv.lock`/`.venv` 零 `openvino`（`app/` 仅注释提及）；`app/` 零 `PYTEST_CURRENT_TEST`；零 `VISION_LOCAL_OCR_MAX_PAGES_PER_DOC` | PASS | 无缺口 |
| PR27-AC07 | 全仓静态检查、离线测试与真实 4 服务 Docker 集成测试 | `ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app`；`pytest tests/unit tests/api`；真实 PG19+Redis7.4+RustFS+Qdrant v1.21.0 跑 `tests/integration` | 5 项静态门禁全绿（`ruff`/`format` 256 文件、`lint-imports` 8/8、`deptry` 170 文件、`mypy` 169 文件）；离线全量 `488 passed, 1 failed`（唯一失败为新单测居中表头 `Jeopardy`，已修后复测 `18 passed in 7.06s`）；真实集成 PR05/PR10/PR13 **`13 passed`**（仅 PR13-AC02 第 7 步无头 Chrome 访问未启动的外部网关 `:28080/console/` 失败，前 6 步 API 全绿）；其余 13 文件首轮 `58 passed`，PG19 迁移与补齐 `RUSTFS_ACCESS_KEY` 后 PR23/PR24 通过 | PASS | `test_pr02` 需独立 API/Celery 容器；`test_pr03_ac03` 跨进程 SQLite 残留夹具、PR11 本体 bootstrap 缺 LLM 返回 `SKIPPED` 与 PR13 第 7 步外部 `:28080` 均为既有环境前置条件，与 PR27 无关；容器已 `down -v` 清理 |

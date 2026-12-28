# PR15 视觉算子化解耦与双引擎标准协议接入

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：[PR14 存储与检索单轨化](PR14-storage-retrieval-single-track.md)。

设计依据：[总体架构](../ARCHITECTURE.md) §4、[流水线设计](../PIPELINES.md) §3、[工程规范](../../BACKEND_GUIDELINES.md) §1.3。本文档固定视觉层算子化配置解耦与双引擎标准协议接入，直接产出与 [PR16 原生解析栈统一](PR16-native-parsing-unification.md) 对齐的单一 2D `DOMNode` 结构。

## 问题与方案

1. **视觉网关全局单一协议耦合**：`app/core/config.py` 使用单一 `MODEL_VISION_PROTOCOL` 同时控制 `PaddleOCRProvider`、`MinerUProvider` 与 `QwenVlmFallbackProvider`，导致现场混合部署（例如 PaddleOCR 走官方 `/layout-parsing` 产线、昇腾 NPU MinerU 2.5 走 OpenAI `/v1`、Qwen-VL 走独立端口）无法正交配置。
2. **PaddleOCR-VL 协议错位**：当前 `PaddleOCRProvider` 将整页 150 DPI PNG + `"OCR:"` 发给 `/v1/chat/completions`，绕过了真实产线的 `PP-DocLayoutV4` 版面检测、D²RO 阅读顺序、表格/公式/印章/图表识别与精确坐标。
3. **MinerU 退化为逐页整图扁平文本**：`MinerUProvider` 调用虚拟路径 `/v1/vision/mineru` 或把 MinerU 2.5 当普通聊天模型发单图中文 Prompt，未执行官方两阶段解耦推理（全局版面检测 + 原图高清裁块并发识别 + OTSL→HTML），所有视觉块退化为整页框 `[0, 0, 1000, 1000]`；且已实现的 `slice_sub_pdf()` 处于零调用状态。
4. **现存 4 处已知轻量偏差**：`reader.py` 预览缓存回写漏匹配 `"pypdfium2"`、`precheck.py` 流式 PDF 预检未剥离 `3 Tr / 7 Tr` 隐藏 OCR 层、`parsing.py` 漏注册 `WEBP` 且多页 TIFF 未写入单帧 PNG 字节、`window_runner.py` 复合表 KV 切分未兼容已展开 `colspan` 的等宽行。

**最短干净切口方案**：
- 废除全局 `MODEL_VISION_PROTOCOL`，为 `PaddleOCR-VL`、`MinerU`、`Qwen-VL` 建立各自独立的算子化端点配置（独立 `base_url`、`api_key`、`model_name`、`timeout`），缺失配置即不注册对应算子。
- **PaddleOCR-VL 单轨接入 `POST /layout-parsing`**：接入 `slice_sub_pdf()` 按 `<= 8` 页微批切片（规避服务端默认 10 页截断），强制传 `"visualize": false` 与 `"restructurePages": false`，核验返回页数完整性，按 `dataInfo.pages[i].{width,height}` 归一化精确 `body_bbox` / `polygon`，完整保留 HTML 表格（`rowspan`/`colspan`）、LaTeX 公式、印章文字与 Chart 数据表。
- **MinerU 单轨接入纯 Apache-2.0 官方包 `mineru-vl-utils`**：通过标准 OpenAI `/v1` 接口（`MinerUClient(backend="http-client", server_url=...)`）一套客户端无分支同时兼容企业昇腾 NPU 上的 MinerU 2.5（`ascend-vllm` / `ascend-lmdeploy` / `GPUStack`）与 GPU 上的 MinerU 4.x，直接获得两阶段高清裁块并发推理、单块错误隔离、官方 `otsl2html`、公式配平与真实块级 `bbox`。
- **Qwen-VL 独立算子化**：仅承接 `figure_triage` 裁切后的高难图表/手写体单块回退，不参与整页版面解析。
- 同步修复上述 4 处现存轻量偏差，并在走纯 OCR 的红章压表场景按需引入轻量白底浅红印泥淡化掩码。

## 用户故事

1. **离线内网运维人员**：可在同一套配置中将 PaddleOCR 指向 `/layout-parsing` 产线服务、将 MinerU 指向昇腾 NPU 的 `ascend-vllm /v1` 节点、将 Qwen-VL 指向独立多模态推理节点，无需在网关侧写协议转换胶水层。
2. **业务审阅人员 / 上游智能体**：点击扫描 PDF、带红章表格或复杂公式页的证据引用时，前端预览精确高亮到对应块级坐标框（含倾斜多边形与题注范围），表格结构保留合并单元格并能直通 DuckDB 结构化查询。
3. **运维排障人员**：当某视觉提供方超时或单页部分元素异常时，系统保留单块失败隔离与明确降级告警，不发生静默丢页（如 >10 页被截断）或带宽爆炸（返回巨型可视化底图）。

## 实现决策与架构约束

- **视觉算子独立配置契约（`app/core/config.py` + `app/integrations/vision_spi.py`）**：
  - 删除 `MODEL_VISION_PROTOCOL`；
  - 分别提供：
    - `VISION_PADDLEOCR_BASE_URL` / `VISION_PADDLEOCR_API_KEY` / `VISION_PADDLEOCR_MODEL`（唯一协议：`POST /layout-parsing`，未配置 URL 时回退 `MODEL_GATEWAY_BASE_URL` 仅当显式启用）；
    - `VISION_MINERU_BASE_URL` / `VISION_MINERU_API_KEY` / `VISION_MINERU_MODEL`（唯一协议：`mineru-vl-utils` OpenAI `/v1`，通吃 NPU 2.5 与 GPU 4.x）；
    - `VISION_QWEN_VLM_BASE_URL` / `VISION_QWEN_VLM_API_KEY` / `VISION_QWEN_VLM_MODEL`（唯一协议：OpenAI `/v1/chat/completions` 单图元素级）；
  - 每个视觉提供方独立接入 `QoSGovernor` 隔离舱（按提供方分舱熔断，互不拖垮）。
- **PaddleOCR `/layout-parsing` 防爆不变量**：
  - 连续视觉页先经 `coalesce_page_ranges()` 聚合，再经 `slice_sub_pdf()` 按 **单批 <= 8 页** 切分发送；
  - 请求体强制 `"visualize": false`、`"restructurePages": false`；
  - 强校验 `len(layoutParsingResults) == expected_page_count`，不一致立即报错重试，杜绝静默丢页；
  - 块坐标严格使用响应内 `dataInfo.pages[i].{width, height}` 归一化至 `[0, 1000]`，严禁使用原始未矫正 PDF 尺寸硬除。
- **MinerU `mineru-vl-utils` 接入约束**：
  - 引入纯 Apache-2.0 依赖 `mineru-vl-utils>=2.1.1,<3`（仅依赖 `httpx` + `pillow>=11` + `pydantic>=2`，零 PyTorch 冲突）；
  - 启用 `isolate_block_errors=True`，将返回的 `ContentBlock(type, bbox, angle, content)` 与官方 `otsl2html` 结果直接映射为统一 2D 块结构，彻底废除整页伪框 `[0, 0, 1000, 1000]` 与 `VisionPageResult.text: str` 扁平传递。
- **HTML 表格唯一解析入口**：
  - PaddleOCR 返回的 HTML `<table>` 与 `mineru-vl-utils` 经 `otsl2html` 生成的 HTML `<table>` 共用同一份基于 `lxml` 的二维合并单元格提取器，彻底废除 `worker_runner.py` 中对 Markdown 按 `.split("|")` 反拆 HTML 的脆弱路径。
- **与 PR16 单一 2D IR 对齐**：
  - 视觉算子（PaddleOCR `/layout-parsing`、MinerU `mineru-vl-utils`、Qwen-VL）与原生解析器（PR16 `office-oxide` + `pdfplumber/pypdfium2`）共用同一套 2D `DOMNode`（`body_bbox` / `group_bbox` / `polygon` + 显式 `TableGrid` + `asset_ref`），严禁新增平行中间表示层。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 全局配置 `MODEL_VISION_PROTOCOL` | 各视觉算子独立配置（`VISION_PADDLEOCR_*` / `VISION_MINERU_*` / `VISION_QWEN_VLM_*`） | `app/core/config.py`、`app/integrations/vision_spi.py`、`.env*`、对应测试 | PR15 | 全仓零 `MODEL_VISION_PROTOCOL` 引用 |
| `PaddleOCRProvider` 的 `/v1/chat/completions` 整页 `"OCR:"` 双轨分支 | `PaddleOCRProvider` 单轨 `POST /layout-parsing` + `slice_sub_pdf(max_pages=8)` | `app/integrations/vision_spi.py`、`app/components/parsing.py` | PR15 | 整页调用仅发往 `/layout-parsing`，请求体含 `visualize=false` |
| `MinerUProvider` 虚拟路径 `/v1/vision/mineru` 与单图中文 Prompt 聊天调用 | `mineru-vl-utils` `MinerUClient(backend="http-client")` | `app/integrations/vision_spi.py`、`app/components/parsing.py` | PR15 | 全仓零 `/v1/vision/mineru` 引用；验证返回真实块级 `bbox` |
| `VisionPageResult.text: str` 整页扁平拼接与 `window_runner.py` 整页假框 `[0, 0, 1000, 1000]` | 结构化 2D 块列表（精确 `body_bbox` / `group_bbox` / `polygon` + HTML/Grid 表格） | `app/integrations/vision_spi.py`、`app/documents/window_runner.py`、`app/services/ingestion/worker_runner.py` | PR15 | 扫描页 DOM 节点全部具备元素级 `bbox` 与真实合并表 |
| `worker_runner.py` 对 Markdown 表格 `.split("|")` 反向拼 HTML | 统一结构化表格单元格直接渲染 HTML（含 `html.escape` 与 `rowspan`/`colspan`） | `app/services/ingestion/worker_runner.py` | PR15 | 含合并单元格与 `<`/`&` 字符的表格输出无损且防 XSS |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR15-AC01 | 同时配置 PaddleOCR（`/layout-parsing`）、MinerU（OpenAI `/v1`）与 Qwen-VL 三个独立地址与密钥 | 三个视觉算子独立注册、互不覆盖，单方故障熔断不影响其他两方 | 注册表状态与分舱熔断单测/集成日志 |
| PR15-AC02 | 输入 15 页扫描 PDF 走 PaddleOCR 算子 | 自动切片为 `8 + 7` 页两批子 PDF 请求，每批强制 `visualize=false`、`restructurePages=false`，返回 15 页完整块级坐标、HTML 表格、公式与印章块；若模拟服务端少返回 1 页则拒绝接受并报错重试 | HTTP 请求抓包、切片页数日志与反例测试 |
| PR15-AC03 | 输入扫描 PDF 分别对接 MinerU 2.5（OpenAI `/v1` 模拟/真实 NPU）与 MinerU 4.x（OpenAI `/v1`） | 均通过 `mineru-vl-utils` 两阶段提取产出真实块级 `bbox` 与合并表 HTML；单块识别报错时其余块不受影响 | 两代协议回放结果与坐标精度断言 |
| PR15-AC04 | 回归验证 4 项现存偏差：进程内 PDFium 预览缓存回写、含 `3 Tr` 隐形 OCR 层扫描 PDF 流式预检拦截、WEBP/多页 TIFF 解码、已展开 `colspan` 的复合表 KV 切分 | 4 项偏差全部修复且有独立回归用例保护 | 对应 4 组回归 pytest 输出 |
| PR15-AC05 | 执行删除与切换清单核查及全量自检 | `MODEL_VISION_PROTOCOL`、`/v1/vision/mineru`、整页假框回退路径零残留；`ruff` / `mypy` / `deptry` / `lint-imports` / `pytest` 全绿 | 零引用检查与全量自检报告 |

## 验证入口

- **协议契约与替身回放**：针对 PaddleOCR `/layout-parsing` 真实响应结构（含 `dataInfo.pages`、`prunedResult.parsing_res_list`、`table`/`chart`/`seal`/`formula`）与 `mineru-vl-utils` OpenAI `/v1` 两阶段调用构造完整回放测试。
- **真实内网联调**：在客户/开发环境的 PaddleOCR `/layout-parsing` 与昇腾 NPU MinerU 2.5 `/v1` 节点跑通中文扫描规程与红章表格样本。

## 失败恢复与兼容

- 视觉服务超时、限流或返回页数不匹配时沿用页面级缓存（`VisionPageCache`）与 Worker 断点续跑，已成功子批次不重复消耗算力。
- 无兼容旧 `MODEL_VISION_PROTOCOL` 的隐式别名；升级时同步更新 `.env.example`、`.env.compose.example` 与部署文档。

## 范围边界与后续

- 本 PR 聚焦视觉提供方算子化与协议纠正；本地 Office/PDF 解码栈统一至 `office-oxide` + `pdfplumber/pypdfium2` 并卸载 `docling/torch` 由 [PR16 原生解析栈统一](PR16-native-parsing-unification.md) 承接；真流式内存封顶与 MCP `structured_table_card` / 块级裁图句柄由后续 PR 承接。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR15-AC01 | `app/core/config.py`（`configured_vision_providers`）、`app/integrations/vision_spi.py`（`VisionProviderRegistry.from_settings` / `provider_compartment`）、`app/core/enums.py`（独立 `VISION_PADDLEOCR` / `VISION_MINERU` / `VISION_QWEN_VLM` 分舱，删除通用 `VISION`）、`app/services/health_service.py`（独立端点健康评估） | Linux / Python 3.12 / `ENV=test`；`uv run pytest tests/unit/test_pr15_vision_operatorization.py -q -k ac01` | `test_pr15_ac01_decoupled_vision_registration_and_compartment_isolation` 通过：三端点独立注册为 `FULL_TRIAD`，分舱熔断隔离（PaddleOCR 连续失败打开 `VISION_PADDLEOCR`，MinerU/Qwen-VL 保持 CLOSED 并可继续解析），独立端点健康状态不受共享模型网关 DEGRADED 误伤 | PASS | 真实现网三端点并发压测留待内网联调复验 |
| PR15-AC02 | `app/integrations/vision_spi.py`（`PaddleOCRProvider.parse_pdf_batch` / 子 PDF 微批 `slice_sub_pdf` / `dataInfo.pages` 归一化 / `visualize=false` / `restructurePages=false` / 页数完整性守卫）、`app/utils/html_table.py`（`parse_html_table_to_grid` / `TableGrid.to_html` / `fade_red_seal_for_ocr`）、`app/components/parsing.py`（PDF 批解析入口与 `effective_registry` 修复） | Linux / Python 3.12 / `ENV=test`；`uv run pytest tests/unit/test_pr15_vision_operatorization.py -q -k "ac02"` | 两条用例通过：15 页扫描 PDF 自动拆为 `8+7` 两批（`fileType=0`、`visualize=false`、`restructurePages=false`），返回 15 页块级坐标精确归一化；模拟少返回 1 页触发 `502/50201` 与 `VisionProviderError(拒绝静默丢页)` 且不回退逐页光栅化；HTML 合并表保留 `rowspan`/`colspan` 与转义，红章淡化掩码有效 | PASS | 真实 PaddleOCR `/layout-parsing` 服务吞吐由内网联调复验 |
| PR15-AC03 | `app/integrations/vision_spi.py`（`MinerUProvider` 经 `mineru-vl-utils` `MinerUClient(backend="http-client")` + `aio_two_step_extract` / `aio_batch_two_step_extract`、`_convert_mineru_blocks_to_page_result`、`convert_otsl_to_html`、单块失败隔离） | Linux / Python 3.12 / `ENV=test`；`uv run pytest tests/unit/test_pr15_vision_operatorization.py -q -k ac03` | `test_pr15_ac03_mineru_mineru_vl_utils_two_step_otsl_bbox_and_block_isolation` 通过：校验客户端构造参数（`http-client`、`server_headers`、`skip_model_name_checking=True`、`isolate_block_errors=True`、`use_tqdm=False`），标题/正文/表格 OTSL→HTML/公式/失败块/furniture 映射与真实归一化 `bbox` 断言通过，`degraded=True` 且失败块不污染正文，批量提取调用 `aio_batch_two_step_extract` 并保持页序 | PASS | 真实昇腾 NPU MinerU 2.5 / GPU MinerU 4.x 节点回放由内网联调复验 |
| PR15-AC04 | `app/services/evidence/reader.py`（`pypdfium2` 预览缓存白名单）、`app/documents/precheck.py`（`pikepdf` 流式剥离 `3 Tr / 7 Tr` 隐形 OCR 层）、`app/components/parsing.py` + `app/services/ingestion/worker_runner.py` + `app/pipelines/templates.py` + `pipelines/default-release.yaml`（WEBP 全链路由与多页 TIFF 逐帧 PNG 载荷）、`app/documents/window_runner.py`（`_split_kv_header_and_detail` / `_extract_kv_pair_from_row` 展开复合表头切分） | Linux / Python 3.12 / `ENV=test`；`uv run pytest tests/unit/test_pr15_vision_operatorization.py -q -k ac04`，以及旧回归用例 `tests/unit/test_stage10_parsers_zstd.py::test_live_image_decode_and_precheck_enforce_bomb_guard_and_l2_probes` | 4 条独立回归用例通过：pypdfium2 预览写回 DocPack 且二次命中 `rustfs_cache`；纯隐形 OCR 层 PDF 判纯扫描 `422/42201`、混合页 `422/42205` 与 `allow_partial` 告警；WEBP 上传命中 `image-vision` 并经视觉解析产出切块，多页 TIFF 两帧输出不同 PNG 载荷且无缓存碰撞；复合 `colspan` 表头在有无 span 元数据下均正确切分 KV 与明细表 | PASS | 无 |
| PR15-AC05 | 全仓清理：删除 `MODEL_VISION_PROTOCOL`、`MODEL_VISION_VLM_NAME`、`MODEL_PADDLEOCR_NAME`、`MODEL_MINERU_NAME`、`/v1/vision/*` 旧协议、`use_openai_chat` 与扁平 `VisionPageResult.text/tables` 字段；`tests/unit/test_pr15_vision_operatorization.py`（零残留扫描与无损表格 HTML 用例） | Linux / Python 3.12 / 工作区快照（基于 PR14 `061c2bf`）；`uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run deptry . && uv run mypy app`；`ENV=test uv run pytest -q` | 静态门禁全绿：Ruff 0 问题、246 文件格式一致、8 条 import-linter 契约全 KEPT、deptry 无依赖问题、mypy 0 问题；全量后端测试 `424 passed, 65 skipped, 0 failed`（跳过的 65 项为需外部真实基础设施的集成/端到端用例）；零残留扫描与 `TableGrid` 行合并/转义/防 XSS 往返用例通过 | PASS | 真实外部基础设施集成项按既有环境开关在部署环境复验 |

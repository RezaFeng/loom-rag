# PR16 原生解析栈统一（office-oxide + pdfplumber/pypdfium2）与单一 2D IR 收口

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：[PR15 视觉算子化接入](PR15-vision-operatorization.md)。

设计依据：[总体架构](../ARCHITECTURE.md) §4、[流水线设计](../PIPELINES.md) §2/§3、[工程规范](../../BACKEND_GUIDELINES.md) §1.3 及本地真实企业样本实测基准（南网安规 `.doc` 1.55 MB、110kV 高支模施工方案 `.docx` 1.45 MB、中文 CID/矢量合并表 PDF、多工作表 `.xls`/`.xlsx`、带图 `.pptx`）。

## 问题与方案

1. **巨型依赖包袱**：全仓仅在 `.docx`/`.pptx` 两处调用了 `docling`，却把 `docling` + CPU `torch` + `torchvision`（数百 MB 容器体积）拖进了主镜像，且单份 1.45 MB `.docx` 耗时高达 6.98 秒并连续报 WMF/LibreOffice 告警。
2. **手搓二进制解析代码膨胀与失真**：`app/documents/decoders.py` 膨胀至 5,701 行，其中手搓了 ~1,450 行 OLE2/BIFF8/BIFF12 解析器与 ~700 行 PDF `/ObjStm`/CMap 解析器；在真实南网 `.doc` 上把 56 张合并表错拆为 97 张碎片表且丢失全部标题。
3. **数字 PDF 表格拍平**：`decode_pdf` 仅按行取字，未恢复数字 PDF 矢量线框表，导致规程定值表无法进入下游 Parquet/DuckDB 链路。
4. **中间表示四层套娃**：当前存在 `DoclingDocument` → `DecodedBlock` → `UnitStream` → `UnifiedDOM/DOMNode` 四层搬运，丢弃了合并单元格拓扑、块级精确坐标与字体排版统计特征。

**最短干净切口方案（路线 A，已实测验证）**：
- **全部 6 种微软 Office（`.doc`/`.docx`/`.xls`/`.xlsx`/`.ppt`/`.pptx`）单轨收归 `office-oxide`（Rust PyO3，MIT/Apache-2.0，2.6 MiB wheel，支持 Linux `x86_64` 与 `aarch64`）**：
  - 统一使用 `office_oxide.Document.from_bytes(raw_bytes, fmt).to_ir()` **直读 Rust IR**（严禁走 `save_as(".docx")` 中转，已实测该中转在复杂 `vMerge` 表处会触发 `python-docx` `grid_offset` 报错）；
  - 直接获取精确 `col_span`/`row_span`、章节 `heading` 与中文自定义样式名、字号（`font_size_half_pt`）、页眉页脚、演讲备注与内嵌图片原始字节（PNG/JPEG/WMF 实质配图 100% 保留）；
  - 适配器规则：仅正文流顶层 `heading` 映射为标题节点，表格单元格内部节点一律归属表格文本，禁止单元格样式污染目录树。
- **长尾电子表格（`.xlsb`/`.ods`）**：唯一使用已装 Rust 组件 `python-calamine`，删除 `pyxlsb`、`xlrd`、`openpyxl` 与手搓 BIFF 解析代码。
- **数字 PDF（文本 + 矢量表）单轨组合**：
  - `pdfplumber`（MIT 轻库，仅调用 `page.find_tables()` 纯矢量几何构表，严禁调用 `pdfminer.six` 文本提取以规避中文 CID `(cid:...)` 乱码）；
  - `pypdfium2` 作为全系统唯一 PDF 取字与渲染引擎，按 `pdfplumber` 返回的单元格矩形通过 `textpage.get_text_bounded(...)` 回填无乱码中文单元格文本，表格外正文仍由 `pypdfium2` 按阅读顺序提取（剔除落入表格区域的重复文本行）。
- **彻底瘦身依赖与单一 2D IR 收口**：
  - 从 `pyproject.toml` 卸载 `docling`、`docling-core`、`torch`、`torchvision`（含 `pytorch-cpu` index）、`python-docx`、`python-pptx`、`openpyxl`、`xlrd`、`pyxlsb`、`olefile`；
  - 删除 `app/documents/docling_adapter.py` 与 `app/documents/decoders.py` 中 ~3,000+ 行手搓二进制 OLE2 / BIFF / OOXML / PDF ObjStm 代码；
  - 直接将 `DOMNode`（及配套显式 `TableGrid` / `body_bbox` / `group_bbox` / `polygon` / `asset_ref` / `font_size_pt` / `style_name`）升级为全链路唯一 2D IR，废除 `DecodedBlock` / `UnitStream` 多层搬运，原生解码器与 PR15 视觉算子（PaddleOCR / MinerU / Qwen-VL）统一输出同一种结构。

## 用户故事

1. **企业运维 / 离线交付工程师**：离线容器镜像彻底去除 CPU PyTorch 与 Docling，镜像体积缩小数百 MB，在 `x86_64` 与鲲鹏 `aarch64` 均可通过纯预编译 wheel 零编译离线安装。
2. **海量文档入库任务**：解析 1.5 MB 复杂合并表 `.doc` 从失真手搓/11 秒外部转换降至 ~50 ms 且 56 张合并表零错拆；1.45 MB 带图 `.docx` 从 7 秒降至 ~210 ms（提速 33×）且 100% 保留全部实质配图与 `col_span`/`row_span`。
3. **数字 PDF 表格检索与分析**：纯数字 PDF 中的有线框规程定值表与台账表在无 GPU 环境下也能毫秒级恢复合并单元格并直通 Parquet/DuckDB 沙箱查询，无 `(cid:...)` 乱码。

## 实现决策与架构约束

- **格式路由唯一归属（零双轨）**：
  - `.doc` / `.docx` / `.xls` / `.xlsx` / `.ppt` / `.pptx` → `office-oxide` (`from_bytes` + `to_ir()`)；
  - `.xlsb` / `.ods` → `python-calamine`；
  - `.pdf`（原生数字页）→ `pypdfium2`（唯一取字/字号/渲染）+ `pdfplumber.find_tables()`（纯矢量表几何框，`pypdfium2.get_text_bounded` 填字）；
  - `.pdf`（扫描/复杂视觉页）与图片 → PR15 视觉算子（PaddleOCR `/layout-parsing` / MinerU `mineru-vl-utils` / Qwen-VL）；
  - `.md` / `.html` / `.txt` / `.csv` / `.ofd` → 保留轻量标准解析器（`markdown-it-py` / `lxml` / `csv` / OFD XML）。
- **单一 2D IR 契约（升级 `DOMNode`，消灭中间套娃）**：
  - 节点直接携带：`body_bbox`、`group_bbox`、`polygon`、`precision`、`table_grid`（显式 `row_span`/`col_span` 网格，同时支持向下无损导出 HTML/Markdown/Parquet）、`asset_ref`（DocPack `.webp` 路径）、`style_name`、`font_size_pt`、`is_bold`；
  - `structure_analyzer.py` 直接消费 `DOMNode.style_name` / `font_size_pt` / `is_bold` 识别国标自定义中文样式与无编号标题；
  - `worker_runner.py` 与 `table_store.py` 直接消费 `DOMNode.table_grid`，彻底消灭 Markdown 表格反拆。
- **内存与安全边界**：
  - 保留既有 ZIP 炸弹/解压配额校验与受控像素/字节上限；
  - `office-oxide` 提取的内嵌图片在进入 `figure_triage.py` 前过滤装饰性微图（如 `< 32×32 px`），实质配图转码/归档至 DocPack；WMF/EMF 无法直接光栅化时记录明确元数据告警而不崩溃中断。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 依赖 `docling`、`docling-core`、`torch`、`torchvision`、`python-docx`、`python-pptx`、`openpyxl`、`xlrd`、`pyxlsb`、`olefile` 及 `pytorch-cpu` index | `office-oxide` + `python-calamine` + `pdfplumber` + `pypdfium2` | `pyproject.toml`、`uv.lock`、`Dockerfile`、`app/documents/`、对应测试 | PR16 | `deptry` 通过；`uv.lock` 与镜像中零 `torch`/`docling` |
| `app/documents/docling_adapter.py` | `office_oxide` IR 适配器 + 统一 2D `DOMNode` | `app/documents/decoders.py`、`app/components/parsing.py`、相关单测 | PR16 | 文件已物理删除，全仓零 `docling_adapter` / `docling` 引用 |
| `app/documents/decoders.py` 中手搓 OLE2/BIFF8/BIFF12/OOXML/PDF ObjStm 解析代码 | `office-oxide`（6 种 Office）+ `python-calamine`（`.xlsb`/`.ods`）+ `pypdfium2`/`pikepdf`/`pdfplumber`（PDF） | `app/documents/decoders.py`、`tests/unit/` 旧二进制解码单测 | PR16 | 旧函数零引用，业务断言全部迁移至统一解码入口 |
| `DecodedBlock` / `UnitStream` / `UnitPage` 多层搬运结构 | 统一 2D `DOMNode`（含 `TableGrid` 与双层 BBox/多边形） | `app/pipelines/contracts.py`、`app/components/parsing.py`、`app/documents/{dom_builder,window_runner}.py` | PR16 | 全仓零中间搬运类型残留 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR16-AC01 | 解析中文复杂合并表 `.doc` / `.docx` / `.xls` / `.xlsx` / `.ppt` / `.pptx`（含嵌套合并格、中文样式、页眉页脚、演讲备注与内嵌 PNG/JPEG/WMF 图） | 全部经 `office-oxide.to_ir()` 正常输出统一 2D `DOMNode`，合并单元格 `col_span`/`row_span` 与实质配图 100% 保留，表格内单元格样式不污染目录树 | 逐格式结构化断言与耗时基线 |
| PR16-AC02 | 解析中文 CID 字体 PDF 与含矢量合并表数字 PDF | 表格外框与跨行/跨列拓扑由 `pdfplumber.find_tables()` 还原，单元格中文由 `pypdfium2` 无乱码填字（零 `(cid:...)` 出现），并成功入 Parquet/DuckDB | PDF 解析输出与 DuckDB 查询结果 |
| PR16-AC03 | 解析 `.xlsb` / `.ods` 表格样本及加密/损坏 Office 文件 | `.xlsb`/`.ods` 经 `python-calamine` 正确提取；加密或损坏文件返回规范错误码，不崩溃、不泄漏内存 | 正常与异常反例测试输出 |
| PR16-AC04 | 核对依赖树、离线构建与旧代码清理 | `pyproject.toml` / `uv.lock` 无 `docling`/`torch`/`python-docx`/`openpyxl`/`python-pptx`/`xlrd`/`pyxlsb`/`olefile`；`docling_adapter.py` 已删除；全量自检（Ruff/mypy/deptry/lint-imports/pytest/cutover）全绿 | 依赖检查、零引用检查与全量 pytest 报告 |

## 验证入口

- **单元测试与格式回归**：覆盖全部 6 种 Office、`.xlsb`/`.ods`、中文 CID + 矢量合并表 PDF、加密/损坏反例、表格 DuckDB 贯通与 `structure_analyzer` 目录树回归。
- **端到端与离线构建验证**：验证离线镜像构建体积显著下降及 `x86_64`/`aarch64` wheel 解析无外网访问。

## 失败恢复与兼容

- 遇到 `office-oxide` `damage` 告警时写入 `KbDocTree.warnings_json` 供控制台透明展示；若遇到不可解析的畸形文件按既有入库失败状态机落盘并保留旧生效版本可读。
- 生产环境通过独立发布镜像升级，不保留旧 `docling` 回退开关。

## 范围边界与后续

- 本 PR 完成本地解析栈统一与单一 2D IR 收口；后续 PR17 可承接 `WindowedPassRunner` 磁盘 mmap 真流式内存封顶与 MCP `structured_table_card` / DocPack `.webp` 块级裁图直出。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR16-AC01 | `app/documents/decoders.py`（`decode_office` 经 `office_oxide.Document.from_bytes(...).to_ir()` 单轨解析、`_office_table_grid`、`_office_content_font_names`）、`app/utils/html_table.py`（`TableGrid`） | Linux / Python 3.12 / `ENV=test`；`uv run pytest -q tests/unit/test_pr16_native_parsing_unification.py::test_pr16_ac01_six_office_formats_merged_tables_styles_media_and_notes` | 通过：`.doc`/`.docx`/`.xls`/`.xlsx`/`.ppt`/`.pptx` 均经 `office-oxide.to_ir()` 输出 `document_ir/v1` 扁平 2D `DOMNode`；DOCX 合并表锚点 `(0,0)=(2,1)`、`(0,1)=(1,2)`、展开行与 `TableGrid` 一致；中文样式 `CnChapterTitle` 捕获 `font_size_pt=18.0`、`is_bold=true`、`meta.font_names=['仿宋']`；PNG/JPEG/WMF 资产字节保留且 WMF 记 `OFFICE_VECTOR_METAFILE` 告警；页眉页脚归 `FURNITURE`、演讲备注归 `NOTES`；表格内 `Heading1` 单元格样式未污染目录树。旧版 `.doc`/`.xls`/`.ppt` 中文、合并 span、备注与图片断言同测通过 | PASS | `office-oxide 0.1.17` IR 未透出中文自定义段落样式名字段（`style_name` 为空），已以字号/加粗/字体名特征兜底；待上游 IR 暴露后补断言复验 |
| PR16-AC02 | `app/documents/decoders.py`（`decode_pdf`：`pdfplumber.find_tables()` 矢量构表 + `pypdfium2.TextPage.get_text_bounded` 回填 + `pikepdf` 容器处理）、`app/documents/table_store.py`（`extract_structured_tables` / `serialize_columnar_table` / `deserialize_parquet_arrow_table` / `execute_arrow_table_query` / `create_locked_duckdb_sandbox`） | Linux / Python 3.12 / `ENV=test`；`uv run pytest -q tests/unit/test_pr16_native_parsing_unification.py::test_pr16_ac02_chinese_cid_pdf_vector_tables_and_parquet_duckdb_flow` | 通过：中文 CID PDF 由 `pypdfium2` 取字、零 `(cid:`，provenance 为 `pypdfium2+pdfplumber+pikepdf`；矢量合并表由 `pdfplumber.find_tables()` 还原并由 `pypdfium2.get_text_bounded` 填字，`TableGrid` 合并与展开行断言通过；20 行中文台账经 `extract_structured_tables`→`serialize_columnar_table`→`deserialize_parquet_arrow_table`→`execute_arrow_table_query` 过滤 `额定电压 eq 220kV` 排序 `-延迟` limit 3 返回 `DEV-19,DEV-16,DEV-13`，`create_locked_duckdb_sandbox` 分组结果为 `[(110,7),(220,7),(330,6)]` | PASS | 无 |
| PR16-AC03 | `app/documents/decoders.py`（`decode_spreadsheet` 经 `python-calamine`、`_office_error_to_custom` 加密/损坏错误映射） | Linux / Python 3.12 / `ENV=test`；`uv run pytest -q tests/unit/test_pr16_native_parsing_unification.py::test_pr16_ac03_calamine_spreadsheets_and_encrypted_corrupt_office_errors` | 通过：`.xlsb`/`.ods` 经 `CalamineWorkbook` 解码，`source` 标记 `python-calamine`，中文单元格与合并区域正确；加密 OOXML/OLE2 `.doc`/`.xls` 均抛 `422/42202` 且响应不泄漏明文；损坏的 `.docx`/`.xlsx`/`.pptx`/`.doc`/`.xls`/`.ppt`/`.xlsb`/`.ods` 均抛 `422/42204` 且 detail ≤ 400 字符、无崩溃 | PASS | 无 |
| PR16-AC04 | `pyproject.toml` / `uv.lock`（卸载 `docling`/`docling-core`/`torch`/`torchvision`/`python-docx`/`python-pptx`/`openpyxl`/`xlrd`/`pyxlsb`/`olefile` 与 `pytorch-cpu` index，新增 `office-oxide`/`pdfplumber`/`python-calamine`/`pypdfium2`）；删除 `app/documents/docling_adapter.py`；`app/pipelines/contracts.py`（统一 2D `DOMNode`/`DocumentPage`/`TableGrid`，唯一 `document_ir/v1`）；同步 `docs/{ARCHITECTURE,DOMAIN_CONTRACTS,PIPELINES,REFACTOR_PLAN}.md` 与 PR06 契约；`tests/unit/test_pr16_native_parsing_unification.py`（依赖树/零残留扫描） | Linux / Python 3.12 / 工作区快照；静态：`uv run ruff check app tests`、`uv run ruff format --check app tests`、`uv run lint-imports`、`uv run deptry .`、`uv run mypy app`、`uv lock --check`；回归：`ENV=test uv run pytest -q tests --ignore=tests/integration` 与 `ENV=test uv run pytest -q tests/integration`；离线镜像：`UV_PROJECT_ENVIRONMENT=/tmp/ragpro-prod-venv uv sync --frozen --no-dev --no-install-project --python /usr/bin/python3.12` 后 `docker build --network=none --build-context prebuilt_venv=/tmp/ragpro-prod-venv --build-arg GIT_COMMIT_SHA=$(git rev-parse --short HEAD) -t loom-rag:pr16-offline .`，并 `docker run --rm --network=none loom-rag:pr16-offline ...` 冒烟 | 静态门禁全绿：Ruff 0 问题、231 文件格式一致、lint-imports `8 kept, 0 broken`、deptry `Success! No dependency issues found`、mypy `No issues found`、`uv lock --check` 解析 143 包；`test_pr16_ac04_dependency_tree_and_zero_legacy_cutover` 通过，生产/测试源码与配置中旧栈 token 零残留（含 `DecodedBlock`/`UnitStream`/`UnitPage`/`unit_stream/v1`/旧依赖 import/`.save_as(`）；全量非集成回归 `421 passed`（433.08s），`tests/integration` 在未启用真实基础设施时 `7 passed, 65 skipped`；离线镜像体积由 `loom-rag:pr13-local` 的 `3,780,651,887` 字节降至 `loom-rag:pr16-offline` 的 `374,949,891` 字节（-90.1%）；离线容器内 `banned_present=[]`、`required_missing=[]`、`imports_ok`、`app_import_ok`、`no_unit_tests_in_image`，`verify-lockfile --metadata-path /app/BUILD_METADATA.json` 返回 `status=ok`、`checked_count=38`、`metadata_verified=true`、`async_opensearch=true`；`uv.lock` 中 `office-oxide`/`python-calamine`/`pypdfium2`/`pillow` 均含 `manylinux` `x86_64` 与 `aarch64` wheel（解析无需外网）；控制台仅更新 mock detail 字符串：`pnpm typecheck` 通过、`rtk proxy pnpm lint` 0 errors/2 既有 warnings、前端 vitest `43 passed`（本机 Node v26 下通过 `NODE_OPTIONS=--localstorage-file=...` 提供 jsdom localStorage） | PASS | `linux/arm64` 真机断网安装与运行未在本机执行（`UNVERIFIED`，需在鲲鹏 ARM64 目标机按同一离线命令复验）；`office-oxide 0.1.17` 未透出中文自定义段落样式名（见 AC01） |

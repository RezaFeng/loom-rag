# PR26 解耦式文档解析评测与回放工具

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · [流水线设计](../PIPELINES.md) §3、§4、§9 · [Haystack 运行时决策](../ADR-0001-haystack-v2-runtime.md) · 前置依赖：[PR15 视觉算子化接入](PR15-vision-operatorization.md)、[PR16 原生解析栈统一](PR16-native-parsing-unification.md)、[PR25 全仓 10x+ 性能收口](PR25-ten-x-whole-repo-performance.md)

设计依据：[工程规范](../../BACKEND_GUIDELINES.md)、[评测参考索引](../reference/06-evaluation-security-and-papers-index.md)（OmniDocBench / TEDS / HRDoc / READoc）。本规格在正式拆解 [app/components/parsing.py](../../app/components/parsing.py)（PR27）与重构分族入库流水线（PR28）之前，先行建立与生产业务代码 `app/` 完全物理和逻辑解耦的离线解析评测、视觉录播、中间态热回放与 2D 视觉诊断工具 `tools/parsing_eval/`。

## 问题与方案

### 问题

1. **缺乏可复现的解析回归安全网**：后续优化将拆解 2,875 行的 `app/components/parsing.py` 并细化目录树识别、跨页表格还原与领域自适应切块。缺少确定性快照比对和客观结构指标时，改动极易引入隐性退化（伪标题抬头、`rowspan`/`colspan` 错列、法条被拦腰切断、坐标退化为 `[0, 0, 1000, 1000]` 整页假框）。
2. **本地业务语料覆盖不均衡**：核查用户上传至 `tests/datasets/` 的 21 份真实电力工程文档（84 MB）发现：
   - **Word 规程与方案覆盖充分**：包含 7 份原生二进制 OLE2 `.doc`（最大 32 MB，含 44 张表与 19 张内嵌图）、4 份 `.docx`、9 份实际为 OOXML ZIP 但以 `.doc` 命名的企业真实文件；
   - **表格薄弱**：仅 1 份 `附录E...xls`（实际为 OOXML `.xlsx`，单工作表）；
   - **PDF / 扫描件 / Markdown / HTML 完全空白**：0 份 `.pdf`（既无原生多页带目录树 PDF，也无复杂合并表 PDF 或扫描页），且无人工标注的标准真值（Ground Truth）。
3. **重型外部观测平台不适合离线解析调优**：基于对话/短文本 Span 的外部实验服务（如 Arize Phoenix）无法直接叠加 2D BBox 坐标框、渲染跨页合并表或提供零依赖的字节级快照回归校验，且会引入额外服务状态与容器依赖膨胀。

### 方案

1. **独立工具包与单向薄适配（零侵入 `app/`）**：
   - 在仓库顶层新增独立包 `tools/parsing_eval/`，不修改 `app/` 下任何生产代码，不向 `pyproject.toml` / `uv.lock` 新增任何第三方依赖，不修改 `Dockerfile`（生产离线镜像体积与清单零变化）。
   - 核心评测模块（`schema.py`、`metrics.py`、`snapshots.py`、`cassette.py`、`html_report.py`、`datasets.py`、`synthetic.py`、`cli.py`）禁止导入 `app.*`；`app/` 禁止导入 `tools.*`；仅由单一适配器 `tools/parsing_eval/adapters/rag_pro.py` 经公开的 `compile_pipeline` / `execute_pipeline` 在进程内无数据库（零 PG/Redis/Qdrant/RustFS）执行入库流水线并转换为通用中立结构 `CanonicalParseOutput`。
2. **三类互补评测集（公开真值 + 合成真值 + 真实业务基线）**：
   - **学术公开真值集（`tests/datasets/academic/`，由 `fetch-academic` 按清单下载并校验 SHA-256）**：
     - **OmniDocBench 子集（12 页中英文复杂 PDF）**：涵盖中文合并单元格表格、研报/书籍多栏版面、多标题与页眉页脚，提供有序正文文本、标题与 HTML 表格真值；
     - **HRDoc 子集（4 份多页论文 PDF）**：提供显式父子关系构建的多级章节目录树（`title`/`sec1`/`sec2`/`sec3`）真值；
     - **READoc 子集（6 份多页技术文档/论文 PDF）**：提供完整多级 Markdown 目录树（`#`/`##`/`###`）、正文与表格真值。
   - **确定性离线合成集（`tools/parsing_eval/synthetic.py`）**：纯内存生成带已知真值的多章中文矢量表 PDF、多级合并表 `.docx`、多工作表 `.xlsx` 台账与配对视觉录播磁带的扫描 PDF，供离线 CI 在 `< 3s` 内零网络全量运行。
   - **用户实测集（`tests/datasets/` 21 份真实文档）**：批量执行并锁定人类可读三件套快照（`outline.txt`、`tables.html`、`chunks.md`），为 PR27 重构提供 100% 零差异校验基线；将 `/tests/datasets/` 加入 `.gitignore` 避免企业内部二进制文件与下载语料污染 Git 历史。
3. **四维确定性算分 + 录播/跳步回放 + 离线 2D 画框 HTML 报告**：
   - 纯 Python 确定性计算：`text_ned`（归一化编辑距离 + 乱码/噪声检查）、`outline_f1` / `outline_teds`（标题精确率/召回率/F1 + Zhang-Shasha 有序树编辑距离相似度）、`table_teds_struct` / `table_teds_full`（基于 `bs4/lxml` HTML 表格 DOM 的结构与全文树编辑距离相似度）、`chunk_contract_score`（原子条款完整率、路径覆盖、非整页假框占比与 Token 健康度）。
   - `VisionCassette` 按 `(provider, sha256)` 录制/回放视觉结果；`IntermediateCache` 支持缓存解码后的 `document_ir/v1` 中间态，实现从 `dom.assemble` / `structure.repair` / `chunk.hybrid` 起跑的毫秒级热回放。
   - `html_report.py` 使用已有 `pypdfium2`/`Pillow` 生成单文件零外链离线 HTML：左侧在原页图上叠画彩色 SVG `BBox` 框与阅读顺序号，右侧并排展示目录树、渲染 HTML 表格、切片与统一 Diff。

## 用户故事

1. **解析算子重构工程师**：在拆解 `app/components/parsing.py` 前后执行 `uv run python -m tools.parsing_eval run --baseline-dir ...`，对 21 份真实工程文档和合成集执行逐字节三件套快照比对，确认重构零意外行为漂移。
2. **解析算法优化工程师**：调优目录层级修复、跨页表拼接或切块策略时，开启 `--use-ir-cache` 跳过前半段解码毫秒级重跑，直接查看 `outline_teds` / `table_teds_struct` / `chunk_contract_score` 升降，并打开单文件 2D 画框 HTML 定位错框或错行页面。
3. **离线 CI 与交付工程师**：在断网环境运行 `pytest` 仅通过离线合成集与本地视觉磁带在数秒内完成门禁验证；确认 `app/` 零反向依赖 `tools/`、锁文件与离线 Docker 镜像未增加任何包。

## 实现决策与架构约束

- **边界与依赖隔离**：
  - `tools/parsing_eval/` 归属开发/评测工具层，不进入生产运行时导入图；[pyproject.toml](../../pyproject.toml) 仅将 `"tools"` 加入 `[tool.deptry] extend_exclude`，不新增任何 `[project].dependencies`。
  - AST 架构测试强制锁死两条边界：1) `app/**/*.py` 零 `tools` 导入；2) `tools/parsing_eval/**/*.py` 除唯一适配层 `tools/parsing_eval/adapters/rag_pro.py` 外零 `app` 导入。
- **中立数据契约（`tools/parsing_eval/schema.py`）**：
  - 定义 `EvalHeadingNode`、`EvalTableBlock`、`EvalLayoutBox`、`EvalChunkItem`、`CanonicalParseOutput`、`GroundTruthSpec`、`DocumentEvalScore`、`SuiteEvalReport`。
  - `RagProPipelineAdapter` 严格经由 `detect_document_format` 识别真实文件魔数（解决 `.doc`/`.xls` 扩展名实为 OOXML ZIP 的路由问题），再调用 `compile_pipeline` 与 `execute_pipeline` 正常业务入口，禁用任何测试专用旁路逻辑。
- **确定性指标实现约束（`tools/parsing_eval/metrics.py`）**：
  - 长文本编辑距离采用 `O(min(N, M))` 滚动数组 DP，超过 8,000 字符按分块对齐计算，确保百 KB 文档在 `< 50 ms` 完成。
  - 有序树编辑距离采用标准 Zhang-Shasha 算法，统一服务于目录树 `outline_teds` 与 HTML 表格 `table_teds_struct` / `table_teds_full`；超大表格（> 300 节点）对称截断并标注截断标志，避免二次方耗时卡死。
- **人类可读三件套快照（`tools/parsing_eval/snapshots.py`）**：
  - 每份文档导出确定性排序的 `outline.txt`、`tables.html`、`chunks.md` 与 `meta.json`；`compare_snapshot_dirs` 输出标准 `unified_diff` 与 `is_identical` 布尔判据。
- **安全与隐私 hygiene**：
  - `/tests/datasets/` 加入 `.gitignore`，严禁将用户内部文档或下载的公开 PDF 提交到 Git；仅将轻量的学术样本清单 `tools/parsing_eval/manifests/academic_samples.json` 纳入版本控制。
  - 诊断 HTML 严禁引用任何外部 HTTP/HTTPS CDN 资源，保证内网断网环境直接双击浏览器可完整展示。

## 测试决策

- **静态与解耦门禁**：AST 扫描断言双向解耦，叠加 `ruff check`、`ruff format --check`、`mypy app tools`、`lint-imports`、`deptry .`、`uv lock --check`。
- **离线确定性单测（`tests/unit/test_pr26_parsing_eval_harness.py`）**：
  - 覆盖 4 份离线合成真值样本（PDF/DOCX/XLSX/扫描磁带 PDF）全链路评测、三件套快照零差异回归与注入篡改后的 Diff 捕获、Vision Cassette 离线零真实调用回放、IR 缓存热回放等价性、四维指标反例敏感度（篡改标题/拆坏 `rowspan`/切断原子条款/退化整页假框均导致分数严格下降）以及离线 HTML 零外链校验。
- **真实语料回放验证**：执行 `fetch-academic` 拉取 22 份学术真值样本并跑完基线评测，同时批量回放 `tests/datasets/` 21 份真实工程文档并验证二次回放 0 Diff。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 本 PR 为纯新增解耦工具，无退役生产符号；新增边界防回流守卫 | `tools/parsing_eval/`（唯一适配器 `adapters/rag_pro.py`） | `tests/unit/test_pr26_parsing_eval_harness.py` 双向 AST 边界断言 | PR26 | `app/` 零 `tools` 引用，评测核心零 `app` 引用 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR26-AC01 | 扫描 `app/` 与 `tools/parsing_eval/` 全部 `.py` 文件 AST，核对 `uv.lock` 与 `Dockerfile` | `app/` 零导入 `tools`；评测核心除 `adapters/rag_pro.py` 外零导入 `app`；`app/` 与 `Dockerfile` 零业务改动，`uv lock --check` 通过 | AST 单测输出、`git status` 与 `uv lock --check` |
| PR26-AC02 | 执行 `fetch-academic` 拉取 OmniDocBench（12 页）+ HRDoc（4 份多页目录树）+ READoc（6 份多页 TOC）并运行基线评测 | 22 份 PDF 与真值文件完整落盘并通过 SHA-256 校验，生成 `manifest.json` 与四维基线得分报告，无未捕获异常 | CLI 抓取与评测日志、`manifest.json` 汇总指标 |
| PR26-AC03 | 对 `tests/datasets/` 21 份真实工程文档执行两次批量回放与快照比对 | 21 份文档全部经真实格式探测解析完成（含 10 份 OOXML 伪装 `.doc`/`.xls`），产出三件套快照，二次回放 `is_identical=True`（0 差异） | 21 份文档统计摘要与 `diff` 命令输出 |
| PR26-AC04 | 测试 `VisionCassette` 录播回放、`IntermediateCache` 热回放与四维指标破坏性反例 | 视觉磁带二次回放真实调用次数为 0；IR 热回放与全链路输出完全一致；注入伪标题、删 `rowspan`、切断原子条款、假框 `[0,0,1000,1000]` 时对应指标严格下降 | `pytest` 反例与回放断言日志 |
| PR26-AC05 | 生成 2D 画框 HTML 诊断报告并执行全套静态检查 | 生成含内嵌 `data:image/`、`<svg` BBox 叠画、`<table>` 的单文件 HTML，零 `http://`/`https://` 外链；`ruff` / `mypy` / `lint-imports` / `deptry` / `pytest` 全绿 | HTML 断言与全量自检输出 |

## 验证入口

- CLI 抓取学术集：`uv run python -m tools.parsing_eval fetch-academic --out-dir tests/datasets/academic`
- CLI 评测学术集与画框报告：`uv run python -m tools.parsing_eval run --input tests/datasets/academic/manifest.json --snapshot-dir tests/datasets/.eval_out/academic_snap --html-dir tests/datasets/.eval_out/academic_html --json-out tests/datasets/.eval_out/academic_report.json`
- CLI 回放用户语料与基线比对：`uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_baseline`
- 离线单测与架构守卫：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr26_parsing_eval_harness.py tests/unit/test_architecture_constraints.py`

## 失败恢复与兼容

- 学术集下载脚本支持幂等断点续传：按 SHA-256 跳过已完整落盘的文件，单文件网络异常明确报错不留半截损坏文件（先写 `.tmp` 再原子替换）。
- `/tests/datasets/` 由 `.gitignore` 屏蔽，任何本地样本或评测输出不会进入版本库。

## 范围边界与后续

- **范围外**：本 PR 不改动 `app/components/parsing.py` 或 `pipelines/*.yaml`，也不接入外部 Phoenix 服务。
- **后续承接**：PR27 拆解 `app/components/parsing.py` 巨石算子与对齐参数契约（直接复用 PR26 零差异快照校验）；PR28 重塑分族入库 Pipeline；PR29+ 依据 PR26 学术与业务基线暴露出的具体短板逐项优化目录树、复杂表与切块效果。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR26-AC01 | `.gitignore`、`pyproject.toml`、`tools/parsing_eval/**`、`tests/unit/test_pr26_parsing_eval_harness.py` | Linux / Python 3.12 / `refactor/25-ten-x-whole-repo-performance`；`ENV=test uv run pytest -q tests/unit/test_pr26_parsing_eval_harness.py::test_pr26_ac01_ast_complete_decoupling_from_app`、`uv run lint-imports && uv run deptry . && uv lock --check`、`git status -sb` | 通过：`app/` 零 `tools` 导入，评测核心除 `tools/parsing_eval/adapters/rag_pro.py` 外零 `app` 导入；`Dockerfile` 无 `COPY tools/`；`/tests/datasets/` 已忽略；`app/` 零修改；`lint-imports` 8/8 KEPT、`deptry` 0 issues、`uv lock --check` 139 包一致 | PASS | 无 |
| PR26-AC02 | `tools/parsing_eval/datasets.py`、`tools/parsing_eval/manifests/academic_samples.json`、`tests/datasets/academic/manifest.json` | `uv run python -m tools.parsing_eval fetch-academic --out-dir tests/datasets/academic --tracked-manifest tools/parsing_eval/manifests/academic_samples.json`；`uv run python -m tools.parsing_eval run --input tests/datasets/academic/manifest.json --snapshot-dir tests/datasets/.eval_out/academic_baseline --html-dir tests/datasets/.eval_out/academic_html --json-out tests/datasets/.eval_out/academic_report.json` | 22 份学术 PDF（12 OmniDocBench `ori_pdfs` + 4 HRDoc 多页目录树 + 6 READoc 多页 TOC）全部落盘并校验 SHA-256；评测基线：21/22 成功（`hrdoc_NAACL_2021.naacl-main.2.pdf` 触发既有 `pdf.decode@1.0.0` 30s 超时 `[50401]`，已作为 PR27/PR29 待优化基线问题记录），OmniDocBench 12/12（`text_ned=0.4561`, `table_teds_struct=0.4873`, `table_teds_full=0.2729`, `outline_f1=0.1944`）、HRDoc 3/4（`outline_f1=0.7743`, `outline_teds=0.3104`）、READoc 6/6（`text_ned=0.5889`, `outline_f1=0.5620`, `outline_teds=0.2870`），全量 0 乱码 | PASS | `hrdoc_NAACL_2021.naacl-main.2.pdf` 在现行 `pdf.decode` 耗时 >30s、三线表与双栏 PDF 得分偏低均属待测基线现状，留待 PR27–PR29 优化 |
| PR26-AC03 | `tools/parsing_eval/snapshots.py`、`tools/parsing_eval/adapters/rag_pro.py`、`tools/parsing_eval/cli.py` | `uv run python -m tools.parsing_eval run --input tests/datasets --snapshot-dir tests/datasets/.eval_out/user_baseline --html-dir tests/datasets/.eval_out/user_html --json-out tests/datasets/.eval_out/user_report.json`；二次回放 `--baseline-dir tests/datasets/.eval_out/user_baseline` | 21/21 份用户上传文档（含 7 份 OLE2 `.doc`、4 份 `.docx`、9 份 OOXML 伪装 `.doc`、1 份 OOXML 伪装 `.xls`）全部成功，平均耗时 135.6–151.4 ms/篇，产出 697 标题、250 表格、979 切片、0 乱码；二次回放输出 `SNAPSHOT PARITY: IDENTICAL (0 diffs)`；基线已定位宽表切片超长问题（`附录E...xls` `healthy_token_ratio=0.125`，`附录A...doc` `0.0`） | PASS | 用户 21 份文档暂无人工真值，当前以零差异快照基线与切块健康度监控为主 |
| PR26-AC04 | `tools/parsing_eval/cassette.py`、`tools/parsing_eval/metrics.py`、`tools/parsing_eval/adapters/rag_pro.py`、`tests/unit/test_pr26_parsing_eval_harness.py` | `ENV=test uv run pytest -q tests/unit/test_pr26_parsing_eval_harness.py::test_pr26_ac04_vision_cassette_ir_hot_replay_and_metric_sensitivity` | 通过：`VisionCassette` 录制后二次离线回放 `live_calls=0, hits=1`；`IntermediateCache` 跳步热回放与全链路快照 `is_identical=True`；注入伪标题、删 `rowspan`、切断原子条款与假框 `[0,0,1000,1000]` 后四维指标均严格下降 | PASS | 无 |
| PR26-AC05 | `tools/parsing_eval/html_report.py`、`tests/unit/test_pr26_parsing_eval_harness.py` | `uv run ruff check app tests tools && uv run ruff format --check app tests tools && uv run mypy app tools`；`ENV=test uv run pytest -q --tb=short tests/unit/test_pr26_parsing_eval_harness.py tests/unit/test_architecture_constraints.py` | 单文件 HTML 含 `data:image/webp;base64,`、`<svg class="bbox-svg"`、`<table` 且零 `http://`/`https://` 外链；全量静态门禁 `ruff` 0 问题、269 文件格式一致、`mypy app tools` 180 文件 0 错误、`pytest` 17 passed | PASS | 无 |

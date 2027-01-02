# PR37 旗舰评测套件生产等价性对齐、指纹缓存与 6 类数据集无关 OCR 错误归因

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [旗舰评测复现指南](../reference/rag-flagship-benchmark-guide.md) · 基线 `cea7b0b`

## Problem Statement

在首轮与第三轮独立审计中，已固化的 Colab 旗舰评测脚本（`scripts/benchmarks/colab_flagship/`）暴露出五项会影响消融结论可信度的评测框架偏差：

1. **检索评测脚本未与生产精排语义对齐且错误分类折叠**：`run_retrieval_3way.py` 沿用旧截断方式并将所有远端精排异常折叠计入单一超时计数，未能区分真实传输超时、HTTP 状态错误、协议完整性违例与容量跳过；同时 `.npz` 向量缓存仅依赖宽松文件名，未绑定语料内容、模型名、维度、查询指令与归一化标志的 SHA-256 指纹，存在跨配置误命中旧缓存风险。
2. **OCR 评测脚本硬编码关闭生产探针**：`run_ocr_vision_3way.py` 调用本地 OCR 或视觉 SPI 时未调用生产歪斜探针与红章探针，导致评测路径与生产解析路径（`parsing.py`）不等价。
3. **异常退出仍写入 `DONE` 或返回退出码 0**：`run_loom_vlm_ablation.py` 等脚本在部分页面识别报错或返回页数不齐时缺乏严格的非零退出门禁，可能误把不完整实验当成有效基线。
4. **混合指标掩盖版面与表格误差结构**：单一整页 `1-NED` 同时混杂了页眉页脚噪音、重复检测、漏检、字符识别错误、阅读顺序错位与表格结构错乱，且未将同源多退化副本（如同一源页的 5 种退化图）分组统计。
5. **缺少数据集无关的量化归因工具**：团队在评估 CPU OCR 算法升级前后，缺少一份不依赖数据集名称与样本 ID、能够自动把残差拆解为 6 类正交物理/结构误差的独立诊断模块。

## Solution

保持公开数据集仅作观测与回归的红线（严禁针对数据集编写分支逻辑），在 `scripts/benchmarks/colab_flagship/` 完成评测框架等价性加固并新增 6 类数据集无关 OCR 错误归因模块：

1. **检索评测生产等价性与指纹缓存**：更新 `run_retrieval_3way.py`，采用与 PR35 等价的查询锚定精排输入窗与联合 Token 预算（`top_n = W`），输出细粒度 5 类精排状态计数（`rerank_ok`、`rerank_timeout`、`rerank_http_error`、`rerank_protocol_error`、`rerank_capacity_skipped`），并将 `.npz` 向量缓存键与头部元数据绑定 `SHA-256(corpus_sha256 | model | dim | query_instruction | normalize)`，指纹不符时拒绝复用并自动重建。
2. **OCR 评测探针等价性与严格失败退出**：更新 `run_ocr_vision_3way.py` 与 `run_loom_vlm_ablation.py`，接入生产歪斜估计（`estimate_pil_skew_angle`）与红章探测信号，使 `needs_deskew`、`has_red_seal` 与生产解析路径一致；当任一页面出现错误（`err > 0`）或实测页数不等于预期页数时，严禁写入 `DONE` 标记并强制以非零退出码终止，同时产出结构化失败清单。
3. **三视图分离指标与同源页面分组**：输出分离的 **`body_only_1_ned`**（排除 `furniture` 与 `table`）、**`all_content_1_ned`**（正文 + 表格线性视图）与 **`table_teds` / `table_teds_struct`**（基于 HTML 表格树编辑距离的结构与内容评分）；新增 `group_by_source_page_id` 聚合，对同一源页面衍生的多退化样本给出分组均值与最差值并标记配对诊断属性。
4. **数据集无关 6 类 OCR 错误归因模块（`ocr_error_attribution.py`）**：提供纯函数与 CLI 入口，对任意 `(gt_blocks_or_text, pred_blocks)` 样本输出 6 类正交误差分解，不读取任何数据集名、样本 ID 或业务硬编码。

## User Stories

1. 作为算法工程师，我希望检索评测脚本的精排输入构造与生产代码一致，并明确区分远端超时、HTTP 报错与协议残缺，以便准确归因精排质量与延迟问题。
2. 作为评测执行者，我希望向量缓存文件绑定语料与模型契约的 SHA-256 指纹，并在替换模型、维度或查询指令后自动失效重建，避免误用旧缓存污染对比结果。
3. 作为视觉与 CPU OCR 研发工程师，我希望评测脚本走真实的生产歪斜/红章探针，在 VLM/OCR 出现任意页失败时非零退出而非伪造 `DONE`，从而保证每份基线报告 100% 完整可信。
4. 作为审计者，我希望评测报告把正文 `1-NED`、含表全内容 `1-NED` 与表格 `TEDS` 分开呈现，并对同源退化样本按源页面分组统计，避免把 5 张重复源页的配对诊断当成独立大样本泛化结论。
5. 作为 CPU OCR 迭代工程师，我希望使用与数据集无关的 6 类错误归因器，定量定位误差究竟来自页眉页脚泄露、重复框、漏检、字符识别 CER、阅读顺序错位还是表格结构失真。

## Implementation Decisions

1. **缓存指纹契约（`scripts/benchmarks/colab_flagship/run_retrieval_3way.py`）**：
   - 定义确定性缓存指纹函数 `compute_embedding_cache_fingerprint(*, corpus_texts, model_name, dimensions, query_instruction, normalize)`：对规范化排序的文档文本序列流式计算 `corpus_sha256`，再对 JSON 规范串计算 `cache_sha256`（取 16 位十六进制入文件名并将完整 64 位 SHA-256 写入 `.npz` 的 `fingerprint` 元数据字段）。
   - 加载 `.npz` 时严格核对存储的 `fingerprint == expected_fingerprint` 且形状匹配；不匹配或缺失指纹字段时视为失效并重新编码。
2. **检索评测生产等价选窗与 5 类精排错误计数（`run_retrieval_3way.py`）**：
   - 精排输入按生产等价的查询锚定连续窗口与联合 Token 预算构造，强制请求 `top_n = len(window)`，校验返回索引完整双射与有限实数分值。
   - 区分统计：`rerank_ok`、`rerank_timeout`（超时异常）、`rerank_http_error`（非 2xx HTTP 状态）、`rerank_protocol_error`（JSON 破损、索引残缺/重复、NaN/Inf）与 `rerank_capacity_skipped`（超预算跳过）。
3. **OCR 评测探针等价性、严格退出门禁与分离指标（`run_ocr_vision_3way.py`、`run_loom_vlm_ablation.py`）**：
   - 复用生产 `estimate_pil_skew_angle` 与红章检测辅助逻辑，向 `LocalRapidOCRProvider` / `VisionProviderRegistry.recognize_page` 传入真实的 `needs_deskew` 与 `has_red_seal`。
   - 引入统一退出门禁 `assert_complete_ocr_run(expected_pages, processed_pages, error_count, done_marker_path)`：若 `error_count > 0` 或 `processed_pages != expected_pages`，禁止写入 `DONE` 文件（若已存在旧 `DONE` 则清理），写入带错误详情的 `*.failed.json` 并返回非零退出码。
   - 在单页与汇总结果中同时产出 `body_only_1_ned`、`all_content_1_ned`、`table_teds`、`table_teds_struct` 与 `source_page_grouped`（按 `source_page_id` 分组计算组均值、组最差值与有效独立源页数 `unique_source_pages`）。
4. **6 类数据集无关 OCR 错误归因算法（`scripts/benchmarks/colab_flagship/ocr_error_attribution.py`）**：
   - 函数签名 `attribute_ocr_errors(gt_body_text, pred_blocks, *, gt_tables=(), pred_tables=(), gt_furniture_text="") -> OcrErrorAttribution`（及批量汇总 `aggregate_ocr_attributions` + CLI）：
     1. **`furniture_leakage_chars`**：识别被预测进正文层（`kind != "furniture"`）但落入页眉/页脚/页码边栏带（或匹配 `gt_furniture_text`）且不在 `gt_body_text` 中的泄露字符数；
     2. **`duplicate_detection_chars`**：通过预测行间空间重叠（IoU/IoMin）与相邻重复滑窗 n-gram 统计由重复检测框引入的多余字符数；
     3. **`missed_detection_chars`**：将 `gt_body_text` 拆分为行/句段，统计在预测行集合中无任何高重合对齐（字符重合率低于阈值）的完全漏检字符数；
     4. **`recognition_cer_chars`**：在已建立一一对齐的 `(gt_segment, pred_segment)` 对内部，计算规范化 Levenshtein 编辑距离总和，剥离排序与漏检影响后纯度量化识别字符误差；
     5. **`reading_order_inversions`**：将预测正文块按各自与 `gt_body_text` 的最佳匹配起始偏移重排为规范理想序 `reordered_pred`，定义阅读序损失：
        $$\Delta_{\text{order}} = \max\bigl(0.0,\, \operatorname{sim}(\text{gt}, \text{reordered\_pred}) - \operatorname{sim}(\text{gt}, \text{raw\_pred})\bigr)$$
        并同时计算对齐块序列的逆序对比例（Kendall 逆序率）；
     6. **`table_structure_teds_loss`**：通过确定性 HTML 表格 DOM 树编辑距离计算 `table_teds_full` 与忽略单元格文本的 `table_teds_struct`，输出结构损失 $1 - \text{TEDS}_{\text{struct}}$ 与内容损失 $\max(0, \text{TEDS}_{\text{struct}} - \text{TEDS}_{\text{full}})$。
   - **反过拟合硬约束**：模块内严禁出现任何数据集名、样本 ID 或针对公开榜单路径的条件分支。
5. **复现文档更新**：在 `docs/reference/rag-flagship-benchmark-guide.md` 补充缓存指纹校验、三视图指标、同源页面分组及 6 类错误归因 CLI 的使用说明。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 无指纹 `.npz` 向量缓存读写与单一 `timeout` 异常折叠计数 | SHA-256 指纹绑定缓存与 5 类精排状态计数 | `scripts/benchmarks/colab_flagship/run_retrieval_3way.py` | PR37 | 缓存参数变更自动失效单测与 5 类错误计数单测 |
| OCR 评测硬编码 `needs_deskew=False` 与错误页下仍返回 `0`/写 `DONE` | 生产歪斜/红章探针与严格非零退出门禁 | `scripts/benchmarks/colab_flagship/run_ocr_vision_3way.py`、`run_loom_vlm_ablation.py` | PR37 | 注入单页异常验证零 `DONE` 写入且退出码非零 |

## Testing Decisions

新增 `tests/unit/test_pr37_benchmark_harness_and_attribution.py`，纯本地零外部 GPU/网络依赖验证：

1. **缓存指纹与 5 类错误计数切面**：验证修改模型名、维度、query instruction、normalize 或任意单条语料文本都会改变缓存指纹并触发重建；验证模拟超时、HTTP 500、残缺索引响应与超预算跳过分别计入正确计数器。
2. **严格失败退出与同源分组切面**：验证 1 页出错时拒绝写 `DONE` 并抛/返回非零状态；验证 5 条同源页面退化记录被聚合为 1 个独立源页组并正确输出组均值与最差值。
3. **6 类错误归因合成反例切面**：分别构造 6 个孤立可控合成样本——① 仅页眉页脚渗入正文、② 仅重复检测框双读同一行、③ 仅整段漏检、④ 仅单行字符替换误差、⑤ 仅两栏顺序颠倒、⑥ 仅表格合并单元格结构错乱——验证对应主误差桶显著占优且非目标桶接近零；同时验证纯干净完美预测全部 6 类误差均为 `0`。
4. **反过拟合静态切面**：AST/文本扫描 `ocr_error_attribution.py` 确认零公开数据集名称硬编码。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR37-AC01 | 变更语料、模型名、维度或指令校验 `.npz` 缓存指纹；注入 4 种远端精排异常 | 任意契约字段变化均令旧缓存失效重建；`ok`/`timeout`/`http_error`/`protocol_error`/`capacity_skipped` 5 桶计数精确分离 | `test_pr37_benchmark_harness_and_attribution.py` 输出 |
| PR37-AC02 | 分别传入歪斜合成页与单页报错回调执行 OCR 评测辅助函数 | 歪斜页传递真实 `needs_deskew=True`；出现任意页错误或页数缺失时严禁写 `DONE` 且返回非零退出码 | `test_pr37_benchmark_harness_and_attribution.py` 输出 |
| PR37-AC03 | 计算含正文、页眉页脚与 HTML 表的样本三视图指标及同源 5 退化样本分组 | `body_only_1_ned` 独立于表格与页眉页脚；`table_teds`/`table_teds_struct` 精确反映表格结构；同源样本正确归并为 1 独立源页组 | `test_pr37_benchmark_harness_and_attribution.py` 输出 |
| PR37-AC04 | 对 6 类孤立合成误差样本与 1 份完美样本运行 `ocr_error_attribution.py` | 完美样本 6 桶全 0；6 类合成样本各自精确命中对应误差桶，模块零数据集名硬编码 | `test_pr37_benchmark_harness_and_attribution.py` 输出 |
| PR37-AC05 | 运行 `ruff check`、`ruff format --check`、`bash -n` 与指南链接检查 | 全部脚本与文档检查退出码 `0` | 命令行汇总输出 |

## Out of Scope

- 重新租用 Colab GPU 重跑外部系统（RAGFlow / FastGPT）或 GPU VLM 全量评测；
- 修改生产 `app/` 检索或 OCR 核心代码（由 PR35、PR36、PR38、PR39 交付）。

## Further Notes

- 评测模块仅位于 `scripts/benchmarks/colab_flagship/`，不引入任何 `pyproject.toml` 运行时新依赖，避免污染生产镜像体积。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（PR37 提交 `95ec5e6` -> 审计整改 `16ea89f`，整分支复用生产选窗收口 `8a106a5` / `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**，已闭环 2 P1 + 2 P2 + 跨 PR 选窗统一）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR37-AC01 | `scripts/benchmarks/colab_flagship/run_retrieval_3way.py`（直接复用 `app.retrieval.rerank_multihop`）、`gpu_model_server.py` | `.venv/bin/pytest -q --tb=short tests/unit/test_pr37_benchmark_harness_and_attribution.py`（`ec31223`） | 64 位 SHA-256 指纹与 L2 `normalize` 变更自动重建缓存；精排选窗与校验 100% 复用生产 `rerank_multihop`（保留 `"不少于 180 天"`）；5 类异常分桶精确分离 | PASS | 无缺口 |
| PR37-AC02 | `scripts/benchmarks/colab_flagship/run_ocr_vision_3way.py`、`run_loom_vlm_ablation.py`、`eval_vidore_helper.py`、`run_all_colab.sh` | `test_pr37_benchmark_harness_and_attribution.py` + `bash -n run_all_colab.sh`（`ec31223`） | 透传真实 `estimate_pil_skew_angle` 与 `probe_pil_red_seal`；Suite 7 ViDoRe 精排走生产选窗；任一页错误或缺失清理旧 `DONE` 并以非零退出 | PASS | 实机 Colab GPU 全套重跑不在本 PR 范围 |
| PR37-AC03 | `scripts/benchmarks/colab_flagship/ocr_error_attribution.py`（`compute_three_view_ocr_metrics`、`group_by_source_page_id`、`compute_html_table_teds`） | `test_pr37_benchmark_harness_and_attribution.py`（`ec31223`） | `body_only_1_ned`、`all_content_1_ned`、`table_teds`/`table_teds_struct` 精确分离；5 同源退化样本聚合为 `unique_source_pages=1` 并标注配对诊断 | PASS | 无缺口 |
| PR37-AC04 | `scripts/benchmarks/colab_flagship/ocr_error_attribution.py` | `test_pr37_benchmark_harness_and_attribution.py` + `Gemini Carbon (High)` 400 组编辑距离 / 300 组树编辑距离随机对拍（`ec31223`） | 完美样本 6 桶全 0；6 类孤立合成反例（含裸页码/眉题正文子串反例）正交命中目标桶；AST 扫描零公开数据集名硬编码 | PASS | 无缺口 |
| PR37-AC05 | `docs/reference/rag-flagship-benchmark-guide.md`、全部脚本 | `.venv/bin/ruff check`、`ruff format --check`、`bash -n`、13 条指南相对链接校验（`ec31223`） | 全部静态检查退出码 `0`，相对链接 `broken=0` | PASS | 无缺口 |

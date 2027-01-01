# PR25 原生 PDF 解析加固、无特权检索主链路收口与在线检索低延迟优化

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §3、§7](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR16](PR16-native-parsing-unification.md)、[PR19](PR19-bounded-ingestion.md)、[PR23](PR23-qdrant-single-engine-cutover.md)、[PR24](PR24-configurable-taxonomy-agent-facets.md)

## Problem Statement

完成 PR23 单引擎 Qdrant 收口与 PR24 行业中立标签体系后，原生文档解析与在线检索主链路在复杂企业文档与高并发真实查询下仍暴露 8 类阻断性精度与性能隐患：

1. **数字 PDF 双栏串行与斜向水印吞噬正文**：`decode_pdf` 行聚合缺少水平间隙上限且以 `max(prev_h, cur_h)` 计算纵容差，导致双栏左右同行被焊死、45° 斜向水印大框吞噬十几行正文；随后全局 `(y0, x0)` 排序会主动打乱原本干净的左右栏阅读序。
2. **跨页续表双轨割裂、多级表头污染、三线表漏检与跨页溯源框错位**：`window_runner.py` 与 `parsing.py` 重复实现续表逻辑且均硬编码 `skip_leading_rows=1`（2–3 级复合表头子表头沦为脏数据行）；2 页 PDF 因未达 `furniture_min_repeat_pages=3` 被孤立页码打断续表；`parsing.py` 未限制 `page_no == active_last_page + 1` 导致同页误拼；跨页拼接丢弃续页表框，导致 `chunker.py` 将第 1 页底部框误贴到第 2 页 `prov_boxes`；学术/工程常见三线表（仅水平线无竖线）在 `lines+lines` 下完全漏提。
3. **CMap 乱码探针存在非 CJK 盲区**：缺 `/ToUnicode` 的 PDF 字体常解码出 C0/C1 控制字符或成片 Latin-1 变音符，此时 `cjk_count < 6`，现行 `probe_text_garbled` 误判 `is_garbled=False` 放行全乱码入库。
4. **规则锚点特权通道破坏行业中立且引发精度事故**：`recall.anchor@1.0.0` 与 `ExactAnchor` 意图以标准文号/条款号作为特权通道，不仅在普通小数/版本号（如 `85.5 度`、`1.21.0`）或裸子串匹配（`1.1` 误配 `11.1`）时劫持 Top-8，还会将离散规则分塞入 3-Sigma DBSF 触发全通道退化 RRF；同时 `query_ops.py` 同义词匹配大小写敏感且无英文词边界（与 `lexicon.py` 不一致），`AMENDS`/`CITES` 的 `_chunk_matches_clause` 也存在裸子串越界风险。
5. **默认检索链路过度叠加且精排/融合/稀疏编码存在数学失真**：默认 `enterprise-hybrid` 包含 `recall.stat_multihop`（在 DBSF 尺度下永不触发、退化 RRF 时 100% 盲触且丢弃原查询词）与 `rank.dpp`（Cross-Encoder 负 logit 经 `max(score, 1e-6)` 归零后反而把最离题噪声块挑进 Top-8，且对同章互补条款施以多样性误杀）；Cross-Encoder 内部 `_MAX_REMOTE_RERANK_CANDIDATES = 32` 暗截断把队尾的 `hierarchy_ref_walk` 扩展证据 100% 挡在精排门外；`fusion.dbsf` 的 QuDAR 动态赋权在多条高相关同章切块下会反将稠密路压权至 12%；`sparse_encoder.py` 的 `doc_len` 计入 `doc_title`/`heading_path`/`py:` 乘数压扁正文 TF，且缺乏 NFKC/破折号归一、两级 ASCII 子词与汉字-数字跨界词项。
6. **扫描/乱码页红章与歪斜探针在常规路径失活且存在跨窗口 PNG 内存驻留**：`decode_pdf` 仅在 `oom_guard` 路径调用红章/歪斜探针，常规扫描/乱码页无法激活 `PaddleOCR` 现成的红章淡化与纠偏能力；`_build_page_vision_payload` 将临时光栅化 PNG 持久挂在 `page.image_bytes` 上，大文档跨窗口驻留易击穿内存预算。
7. **在线检索延迟放大与局部重试双目标不一致**：`_collect_parent_preamble_hits` 按文档循环拉取 2000 块导致 N+1 查询；`QdrantHybridVectorStore.search_hybrid` 每次查询多花 1 次 `collection_exists` RPC 且读路径硬编码 `ReadConsistencyType.ALL`；`index_and_verify_build` 在 `only_doc_ids` 局部重试时仅局部写 PG `kb_chunk_evidences`，导致首次 Qdrant 中途失败后重试永久卡死 `pg_chunk_evidence_count_mismatch`。

## Solution

以“原生解析几何精确、检索主链路极简无特权、稀疏词法语言级增强、在线读路径低延迟高一致”为目标，实施 6 组精准加固与 Option A 干净切口退役：

1. **数字 PDF 布局与表格加固（P0-1、P0-2、P1-2）**：`decode_pdf` 先提表并剔除表内 rects，再在 `[0, 1000]` 归一化坐标上运行优先贯通 X-Cut 的递归 XY-Cut（带最小栏宽与视觉行带数防悬挂缩进误切护栏），叶块内按三道行合并护栏（纵向对齐/上下标投影重叠、行高比 `<= 2.5` 拦截 45° 斜向水印、水平间隙上限）聚合；在未被常规表格覆盖且含 `>= 3` 条宽水平线的带状区局部启用受控三线表提取；在 `table_span.py` 沉淀唯一最长公共前导表头函数（`k in 0..3`），`window_runner.py` 专责显式 `"续表"`/`^`/`vmerge`，`parsing.py` 在 `furniture` 降级后专责跨页续表（跳过孤立页码行、严格 `page_no == active_last_page + 1`、支持贴边对齐无表头几何续表），并在 `meta["page_bboxes"]` 留存各页真实表框供 `chunker.py` 生成精确跨页 `prov_boxes`。
2. **CMap 乱码探针与低内存扫描探针（P0-3、P1-1、R6-7）**：`probe_text_garbled` 计入非空白 C0/C1 控制符与缺乏 ASCII 英文词结构的高密 Latin-1 变音符；`decoders.py` 抽离 `probe_pil_red_seal` / `probe_pil_skew_angle`，普通扫描页在 `decode_pdf` 即算即释（不写 `page.image_bytes`），乱码页在 `vision.resolve` 光栅化时顺手探针，且 `_build_page_vision_payload` 不再向 `page.image_bytes` 持久化临时 PNG。
3. **彻底退役 `recall.anchor@1.0.0` 与 `ExactAnchor`（Option A 干净切口）**：删除 `recall.anchor@1.0.0`、`ExactAnchor`、`AnchorRecallCallback`、`evaluate_anchor_match`、`score_anchor_candidates`、`_recall_anchors_from_pg`、`QueryPlan` 的 `std_code`/`clause_no`/`year` 字段、`rerank_multihop` 硬编码文号条款加分及前端退役映射，并在 `test_cutover.py` 注册永久防回流；保留入库元数据与 `AMENDS`/`CITES` 边，同时修复 `_chunk_matches_clause` 数字点号边界并将大小写不敏感英文词边界 `_term_appears_in_query` 下沉至 `app/utils/` 供 `lexicon.py` 与 `query_ops.py` 共享。
4. **默认模板减法、精排 3 段配额与纯净等权 DBSF（P0-5）**：从默认 `enterprise-hybrid` 移出 `recall.stat_multihop` 与 `rank.dpp`（同步从 `ontology-assisted` 移出 `rank.dpp`，从 `lexical-fast` 移出无意义单路 `fusion.rrf`）；精排废除 32 暗截断，默认 `limit=40`（硬上限 `64`）并按“修订/保护 -> 扩展保底 -> 主召回补满”3 段配额组装送审窗口；`fusion.dbsf` 删除 QuDAR，采用纯净等权 3-Sigma DBSF 且单路局部容错（单命中 `0.85`、零方差保序衰减）；同步修好可选注册算子 `rank.dpp`/`rank.mmr`（负 logit 单调正映射 + `raw_text` 相似度）与 `recall.stat_multihop`（保留原词 + 高区分度实体，弃用 CJK 盲滑窗）。
5. **无状态稀疏编码器语言级升级（R4）**：增加 NFKC 与破折号折叠、收紧 ASCII 词项正则、两级 ASCII 子词派生（保留分册号与字母数字交界拆词）、纯语言级“汉字↔数字”跨界词项、`doc_len` 仅统计正文真实词项（`_BM25_AVG_LEN = 600.0`）并剥离 `heading_path` 前导 `doc_title`、查询侧中文单字降权 `0.35` 并过滤纯语法疑问虚词（保留否定词），使所有跨行业标准文号与红头发文字号在零特权通道下自然稳拿 Top-1。
6. **在线检索低延迟与局部重试修复（P1-3）**：`_collect_parent_preamble_hits` 改为按 `(build_uid, node_id)` 单次批量 SQL；`QdrantHybridVectorStore.search_hybrid` 省去前置 `collection_exists` RPC 并取消在线读 `ReadConsistencyType.ALL`（仅 `verify_build` 保留）；`index_and_verify_build` 在 `only_doc_ids` 局部重试时仍幂等全量写 PG `kb_chunk_evidences`。

## User Stories

1. 作为检索用户，我希望上传双栏排版、含悬挂缩进列表及 45° 斜向水印的原生 PDF 后，正文按“通栏标题 → 左栏自上而下 → 右栏自上而下 → 通栏表格”正确还原，水印自动降级为页眉页脚层，以便检索与精读不再串行乱序。
2. 作为资料员，我希望跨页 2–3 级复合表头续表、带孤立页码的 2 页续表、贴边对齐无重复表头续表以及常见三线表都能完整还原为结构化表格且跨页证据框精准落在对应页表框内，以便表格数据与溯源定位一致。
3. 作为资料员，我希望缺少 `/ToUnicode` 映射而输出控制符或成片 Latin-1 乱码的 PDF 页面被自动识别为乱码并送视觉路径重识，而纯英文技术文档零误判，以便杜绝乱码静默入库。
4. 作为检索用户，我希望无论输入带长破折号/无空格的标准文号、分册号、红头发文字号、设备型号子串还是小写英文缩写同义词，系统都能在无特权通道的统一混合检索下稳拿 Top-1，且提问“油温超过 85.5 度”或 `AMENDS` 匹配 `1.1` 时绝不发生小数/子串误配劫持。
5. 作为检索用户，我希望默认检索结果能同时纳入父章节/引用扩展证据与 Cross-Encoder 精排，不再因 32 条暗截断丢弃扩展证据，也不因负 logit 归零或 QuDAR 失真把离题噪声块顶进 Top-8。
6. 作为系统运维工程师，我希望大批量扫描 PDF 在开启红章/歪斜探针后保持有界 O(1) 位图内存，在线检索消除父块 N+1 查询与多余 Qdrant RTT，且索引局部重试后 PG 与 Qdrant 双目标核验一次通过。

## Implementation Decisions

1. **数字 PDF 布局与行合并（`app/documents/decoders.py`）**：
   - `decode_pdf` 先提取常规 `table_records`（`lines+lines`）与受控三线表（仅在未被常规表格覆盖且含 `>= 3` 条宽度 `>= page_width * 0.35` 水平线的带状区局部 `crop(band_bbox)` 调用 `{"horizontal_strategy": "lines", "vertical_strategy": "text"}`，仅收编 `num_rows >= 2 and num_cols >= 2`），再剔除中心落入任意表格框的原始 PDFium rects。
   - 在 `[0, 1000]` 归一化坐标上运行递归 XY-Cut：优先尝试贯通 X-Cut（无框横跨的垂直空白带 `gutter >= 25`、左右子区宽均 `>= 180`、按 `cy` 聚类后的左右独立视觉行带数满足 `min(left_lines, right_lines) >= 2 and max(left_lines, right_lines) >= 3`）；仅当贯通 X-Cut 被通栏元素阻断时才做 Y-Cut（在宽 `>= 520` 或横跨 `[460, 540]` 的通栏元素上下边界水平空白或显著段距 `y_gap >= 40` 处横切）。
   - 叶块内 `_coalesce_pdfium_line_items` 施加三道护栏：① 纵向对齐 `abs(cur_cy - prev_cy) <= min(prev_h, cur_h) * 0.6` 或纵向投影重叠 `>= 0.4 * min(prev_h, cur_h)`；② 行高比 `max(prev_h, cur_h) / max(1, min(prev_h, cur_h)) <= 2.5`；③ 水平间隙 `gap <= max(28, round(min(prev_h, cur_h) * 1.8))`。
2. **跨页续表收口与跨页 `prov_boxes`（`app/documents/table_span.py`、`app/documents/window_runner.py`、`app/components/parsing.py`、`app/documents/chunker.py`）**：
   - `table_span.py` 提供唯一纯函数计算两张表最长公共前导表头行数 `k in 0..3`（逐行规范化比较）。
   - `window_runner.py`（`_try_stitch_continuation_grid`）仅处理显式 `"续表"` / `^` / `vmerge`，使用共享函数动态 `skip_leading_rows=k` 并记录 `page_bboxes`。
   - `parsing.py`（`_stitch_cross_page_tables`，位于 `_demote_running_furniture` 之后）严格限定 `node.page_no == active_last_page + 1`（同页仅显式 `"续表"` 拼接），跳过夹在两表间的孤立页码短行，支持多级重复表头动态 `skip_leading_rows=k` 与无重复表头贴边几何续表（无间隔正文、跨相邻页、同列数、均非整页默认框且为 `EXACT_ELEMENT`、上表底边 `>= 750`、下表顶边 `<= 250`、左右 X 对齐偏差 `<= 25`，`skip_leading_rows=0`），并将每页真实表框写入 `active_table.meta["page_bboxes"][str(page_no)]`（同页多段取外接并集）。
   - `chunker.py` 生成跨页表格切块 `prov_boxes` 时优先按 `pno` 读取 `node.meta.get("page_bboxes", {}).get(str(pno))`，缺失再回退 `node.bbox`。
3. **CMap 乱码探针与低内存 PIL 探针（`app/documents/precheck.py`、`app/documents/decoders.py`、`app/components/parsing.py`）**：
   - `probe_text_garbled` 将非空白 C0/C1 控制符计入 `bad_char_count`；当 `cjk_count < 6` 且有效字符 `>= 8` 时，若 Latin-1/Extended 变音符（`0x00C0..0x024F`）占比 `>= 0.30` 且缺乏正常 ASCII 英文词结构，判 `is_garbled=True`。
   - `decoders.py` 抽离 `probe_pil_red_seal(img)` 与 `probe_pil_skew_angle(img)`；`decode_pdf` 对常规 `is_scan=True` 页直接 `pdfium_page.render(scale=1.0).to_pil()` 即算即释，不写 `page.image_bytes`；`parsing.py` 对 `is_garbled` 页在送视觉光栅化时补跑探针，且 `_build_page_vision_payload` 不再向 `page.image_bytes` 持久写入临时 PNG。
4. **Option A 干净切口与边界统一（`app/components/retrieval.py`、`app/components/builtin.py`、`app/retrieval/*`、`app/services/evidence/search.py`、`app/utils/`、`web/src/lib/api-client.ts`）**：
   - 彻底删除 `recall.anchor@1.0.0`、`ExactAnchor`、`AnchorRecallCallback`、`evaluate_anchor_match`、`score_anchor_candidates`、`_recall_anchors_from_pg`、`_anchor_recall_callback`、`QueryPlan.std_code/clause_no/year`、`rerank_multihop` 硬编码文号条款加分与前端退役映射；保留入库 `doc_code_parser.py`、`KbDocument`/`ChunkRecord`/`kb_chunk_evidences` 既有列与 `citations.py`（零 Alembic 迁移）。
   - 修复 `search.py` `_chunk_matches_clause`：多段编号用 `(?<![0-9.])` + `re.escape(needle)` + `(?![0-9.])`，纯整数用 `第\s*N\s*条` 或精确边界匹配，禁止裸子串包含。
   - 将 `_term_appears_in_query` 下沉至 `app/utils/` 供 `lexicon.py` 与 `query_ops.py` 共用（满足 `import-linter` 分层约束）。
5. **默认模板减法、精排 3 段配额、纯净等权 DBSF、可选算子修复与稀疏编码升级（`app/pipelines/templates.py`、`pipelines/*.yaml`、`app/retrieval/rerank_multihop.py`、`app/retrieval/fusion_dpp.py`、`app/utils/sparse_encoder.py`、`app/services/publication/indexer.py`）**：
   - 默认 `enterprise-hybrid` 精简为 `plan -> routed -> [lexical(60), semantic(60)] -> fused(fusion.dbsf) -> visible -> expanded(graph.hierarchy_ref_walk) -> amended(policy.amends_co_recall) -> reranked(rank.cross_encoder, limit=40, timeout_ms=450) -> evidence(evidence.pack, top_k=8, max_tokens=3500)`；`ontology-assisted` 移出 `rank.dpp`；`lexical-fast` 移出 `anchor` 与单路 `fusion.rrf`。
   - `rerank_cross_encoder` 取消 32 暗截断，尊重 `limit`（硬上限 `64`），窗口内按 3 段配额组装：① `is_amendment` 全保 + `protected` 最多占 `W // 2`；② `is_ref_walk`/`stat_multihop` 保底 `min(len(expanded), max(4, W // 4))`；③ 主召回补满 `W`；精排同分按上游原始索引 `orig_idx` 稳定保序。
   - `fuse_adaptive_dbsf` 删除 QuDAR，全部非空连续通道等权均值；单路局部容错：`len >= 2` 且 `std > 1e-12` 走 3-Sigma `[0, 1]`，`len == 1` 且 `score > 0` 赋 `0.85`，`len >= 2` 且 `std <= 1e-12` 赋 `max(0.30, 0.60 - 0.005 * rank_idx)`；保留 `_SOFT_BOOST_FACTOR = 1.2` 与 `protected`。
   - `rerank_cholesky_dpp` 质量项改为线性归一 `[0, 1]` 后 `math.exp(clamped_alpha * norm)`（全相等赋 `1.0`），`rerank_cholesky_dpp` 与 `rerank_mmr` 统一使用 `raw_text or chunk_text`；`recall.stat_multihop` 保留原查询词（`1.0`）+ 仅补高区分度 ASCII 标识与书名/引号实体（`0.4`），弃用 CJK 盲滑窗并修复触发阈值。
   - `sparse_encoder.py`：NFKC + 破折号折叠、收紧 `_ASCII_TOKEN_PATTERN`、两级 ASCII 子词派生（`0.55`）+ 字母数字交界拆词、汉字↔数字跨界词项（`1.0`）、文档侧剥离 `heading_path` 前导 `doc_title`、`indexer.py` 传 `raw_text or chunk_text`、`doc_len` 仅统计正文真实词项（`_BM25_AVG_LEN = 600.0`）、查询侧中文单字降权 `0.35` 并过滤 ~40 个纯语法疑问虚词（严禁过滤否定词）。
6. **低延迟与局部重试修复（`app/services/evidence/search.py`、`app/integrations/qdrant.py`、`app/services/publication/indexer.py`）**：
   - `_collect_parent_preamble_hits` 单次批量 SQL 按 `(build_uid, node_id)` 拉取目标父块，仅冷构建回退 DocPack；
   - `QdrantHybridVectorStore.search_hybrid` 省去前置 `collection_exists` 并移除在线读 `ReadConsistencyType.ALL`；
   - `index_and_verify_build` 在 `only_doc_ids` 局部重试时仍全量幂等写入 PG `kb_chunk_evidences`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `recall.anchor@1.0.0`、`AnchorRecallCallback`、`"ExactAnchor"`、`evaluate_anchor_match`、`score_anchor_candidates`、`_recall_anchors_from_pg`、`_anchor_recall_callback` | 无特权双路混合检索（语言级 `sparse_encoder` + 稠密向量 + 纯净等权 `fusion.dbsf`） | `app/components/retrieval.py`、`app/components/builtin.py`、`app/retrieval/hybrid_recall.py`、`app/retrieval/query_ops.py`、`app/services/evidence/search.py`、`app/pipelines/{contracts,haystack_runtime,templates}.py`、`pipelines/{enterprise-hybrid,lexical-fast}.yaml`、`web/src/lib/api-client.ts` 及检索测试 | PR25 | `test_cutover.py` `RETIRED` 注册防回流；全仓零引用；跨行业文号与红头发文字号无锚点稳拿 Top-1 |
| `QueryPlan.std_code` / `QueryPlan.clause_no` / `QueryPlan.year` 及 `rerank_multihop.py` 离线交互分硬编码文号条款加分 | 通用词元覆盖率 + 语言级跨界词项与子词派生 | `app/pipelines/contracts.py`、`app/pipelines/haystack_runtime.py`、`app/retrieval/query_ops.py`、`app/retrieval/rerank_multihop.py`、`app/components/retrieval.py` | PR25 | 字段与硬编码分支清零；`test_cutover.py` 与静态类型检查通过 |
| 默认模板中的 `recall.stat_multihop@1.0.0`（`enterprise-hybrid`）、`rank.dpp@1.0.0`（`enterprise-hybrid`、`ontology-assisted`）及 `lexical-fast` 单路 `fusion.rrf@1.0.0` | 默认主链路精简直连；已修复的 `recall.stat_multihop` 与 `rank.dpp` 保留为按需可选注册算子 | `app/pipelines/templates.py`、`pipelines/*.yaml`、`tests/api/test_carbon_audit_fixes.py` 等 | PR25 | 默认模板 YAML/Python 一致性单测通过；可选算子经自定义方案独立验证通过 |
| `fusion.dbsf` 中的 QuDAR 动态权重（`delta`、`channel_deltas` 动态加权） | 纯净等权 3-Sigma DBSF + 单路局部容错 | `app/retrieval/fusion_dpp.py`、`tests/unit/test_stage5_retrieval_operators.py` | PR25 | QuDAR 逻辑清零；同章高相关反例与单命中 `0.85` 回归通过 |
| `rerank_multihop.py` 中 `_MAX_REMOTE_RERANK_CANDIDATES = 32` 暗截断 | 尊重算子 `limit`（默认 40、硬上限 64）+ 3 段保底配额窗口 | `app/retrieval/rerank_multihop.py`、`app/pipelines/templates.py` | PR25 | 扩展命中保底进入远端精排回归通过 |

## Testing Decisions

全部验收围绕外部可观测业务行为与独立反例展开，复用 3 个最高层验证切面：
1. **解析与检索反例单元/契约切面**：`tests/unit/test_pr25_parsing_retrieval_hardening.py` 逐项覆盖双栏 PDF、三线表、多级/无表头续表、跨页 `prov_boxes`、CMap 乱码探针、稀疏编码、纯净 DBSF、3 段精排配额、DPP 负 logit、PIL 探针零驻留、批量父块 SQL、Qdrant 无前置 `collection_exists` 及局部重试 PG 全量写入；
2. **离线 API 与检索全链路切面**：迁移并运行 `tests/api/test_pr24_configurable_taxonomy.py`、`tests/api/test_stage5_retrieval_parity_and_fallbacks.py`、`tests/api/test_carbon_audit_fixes.py`、`tests/unit/test_stage5_retrieval_operators.py`、`tests/unit/test_pr23_qdrant_single_engine.py`，验证零特权通道下跨行业文号/红头文件 Top-1、同义词边界、`AMENDS`/`CITES` 精确匹配与默认链路行为；
3. **静态门禁、架构守卫与前端构建切面**：`ruff`、`lint-imports`、`deptry`、`mypy`、`test_cutover.py`、`test_architecture_constraints.py` 与 `web/` 全套 `test/typecheck/lint/build`。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR25-AC01 | 构造含通栏标题 + 中部双栏正文 + 通栏表格、悬挂缩进编号列表、以及 45° 跨页斜向文本水印的数字 PDF，经 `decode_pdf` 与 `structure.repair` 解析 | 双栏按“通栏标题 → 左栏 → 右栏 → 通栏表格”顺序输出，零左右同行焊死；悬挂缩进列表不被误切为双栏；45° 斜向水印不吞噬正文并被降级至 `FURNITURE` 层；`m²`/`10³` 上下标保留同行 | `test_pr25_parsing_retrieval_hardening.py` 布局与水印反例输出 |
| PR25-AC02 | 构造 ① 带孤立页码的 2 页 2 级复合表头续表、② 贴边对齐无重复表头跨页续表、③ 同页两张同表头独立子表、④ 含 `>= 3` 条宽水平线的三线表，经 `decode_pdf`、`parsing` 与 `chunker` 流水线验证 | ① 2 级重复表头完整剥离零脏行且不被页码打断；② 贴边无表头续表正确拼接；③ 同页非显式续表不被误拼；④ 三线表局部提取成功且普通段落零误判；跨页切块 `prov_boxes` 指向各页真实表框 | `test_pr25_parsing_retrieval_hardening.py` 续表、三线表与 `prov_boxes` 坐标断言 |
| PR25-AC03 | 对含 C0/C1 控制符串、高密 Latin-1 变音符乱码串及纯 ASCII 英文技术段落调用 `probe_text_garbled` | C0/C1 与无英文词结构的高密 Latin-1 乱码返回 `is_garbled=True`；纯英文技术段落保持 `is_garbled=False` 零误报 | `test_pr25_parsing_retrieval_hardening.py` 乱码探针正反例结果 |
| PR25-AC04 | 在彻底退役 `recall.anchor@1.0.0` 与 `ExactAnchor` 后，对跨行业标准文号（含长破折号、无空格、分册号）、红头发文字号、普通小数查询（`85.5 度`）、`AMENDS`/`CITES` 条款边（`1.1` vs `11.1`）及同义词（小写 `gis巡视`、`SELECT` vs `CT`）执行检索与 API 回归 | 全部跨行业文号与红头文件在无锚点通道下稳拿 Top-1，`intent == "StandardHybrid"`；`85.5 度` 零劫持；`_chunk_matches_clause` `1.1` 绝不误配 `11.1`/`1.10`；`gis巡视` 命中 `GIS` 同义词，`SELECT` 不误触 `CT` | `test_pr24_configurable_taxonomy.py`、`test_stage5_retrieval_parity_and_fallbacks.py` 与 `test_pr25_parsing_retrieval_hardening.py` 实测输出 |
| PR25-AC05 | 验证默认模板结构、Cross-Encoder 40 窗口 3 段配额、纯净等权 DBSF（单命中 `0.85`、零方差保序衰减、无 QuDAR 反例）、修复后的可选 `rank.dpp`（负 logit 与 `raw_text`）及 `recall.stat_multihop`（保留原词）与 `sparse_encoder.py` 升级 | 默认模板不含 `stat_multihop`/`dpp`/`anchor`；队尾 `is_ref_walk` 扩展命中保底进入 40 窗口精排；稀疏单命中获 `0.85` 且同章高相关不被 QuDAR 压权；负 logit 在 DPP 下保序不归零；`doc_len` 仅计正文真实词项且否定词不被过滤 | `test_pr25_parsing_retrieval_hardening.py`、`test_stage5_retrieval_operators.py`、`test_carbon_audit_fixes.py` 输出 |
| PR25-AC06 | 对常规扫描 PDF 页与乱码 PDF 页运行 `decode_pdf` 与 `vision.resolve`（含 `_build_page_vision_payload`），核查红章/歪斜元数据与 `page.image_bytes` | 普通扫描页与乱码页均真实产出红章/歪斜探针元数据，且 `decode_pdf` 与 `_build_page_vision_payload` 均不向 `page.image_bytes` 持久化临时 PNG 字节 | `test_pr25_parsing_retrieval_hardening.py` 探针与内存驻留断言 |
| PR25-AC07 | 分别测试 `_collect_parent_preamble_hits` SQL 查询次数、`QdrantHybridVectorStore.search_hybrid` RPC 与读一致性配置、`index_and_verify_build` 在 `only_doc_ids` 局部重试下的 PG 写入行为 | 父块预取单次批量 SQL 完成（冷构建才回退 DocPack）；`search_hybrid` 零 `collection_exists` RPC 且不设 `ReadConsistencyType.ALL`（`verify_build` 保留 `ALL`）；`only_doc_ids` 重试仍幂等全量写 PG `kb_chunk_evidences` 通过计数核验 | `test_pr25_parsing_retrieval_hardening.py` 与 `test_pr23_qdrant_single_engine.py` 输出 |
| PR25-AC08 | 运行全套静态门禁（`ruff`、`lint-imports`、`deptry`、`mypy`）、退役守卫 `test_cutover.py`、架构约束 `test_architecture_constraints.py` 与 `web/` 全套验证 | 全部退役符号零引用且受 `test_cutover.py` 防回流拦截；静态门禁、后端回归与前端 `test/typecheck/lint/build` 全绿 | 静态门禁命令输出、pytest 汇总与 `web/` 构建日志 |

## Out of Scope

- 引入 `jieba`、外置静态分词词典或远程 BGE-M3 Sparse 模型（保持纯本地无状态稀疏编码与离线降级契约）；
- 中文 Bigram 语言模型乱码检测或纯 `/ToUnicode` 字典硬判；
- PDF 内容流斜向水印剥离或图像水印修补；
- 全局 `pdfplumber` `text+text` 无框线表格猜测或无坐标支撑的跨页异构表强拼；
- Alembic 数据库表结构变更（保留 `kb_chunk_evidences` 与 `kb_documents` 既有列）。

## Further Notes

- **零数据库迁移**：PR25 不修改任何 PG 表结构或 Alembic revision；入库阶段 `doc_code_parser.py`、`KbDocument.std_series_key/std_year`、`ChunkRecord.std_code/doc_year` 与 `citations.py` 完整保留。
- **存量索引兼容**：`sparse_encoder.py` 保持 `token_to_sparse_id` CRC32 哈希维度空间 100% 兼容，查询侧单字降权与虚拟词过滤对存量 Qdrant 索引立即可生效；重建/新发布文档自动获得去前缀精确 `doc_len` 与两级子词/跨界词增强。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`dev`（`be6592f`）-> 工作分支 `feat/pr25-parsing-retrieval-hardening`

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR25-AC01 | `app/documents/decoders.py`（`_find_best_x_cut`、`_xy_cut_layout_order`、`_sort_leaf_text_rects`、`_coalesce_pdfium_line_items`、`decode_pdf`） | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py -k ac01 tests/api/test_console_dynamic_endpoints.py -k pdfium_line_coalescing` | 通栏标题+顶部短居中作者行+双栏正文+底部居中短页码 `"- 1 -"`（间距 `< 40`）真实 PDF 按“标题→左栏→右栏”还原；悬挂缩进不误切；单栏宽 Tab 间距（`gap=90`）正常合并且横跨中缝不粘连；45° 水印大框不吞正文且跨 3 页降级 `FURNITURE`；`10³m²` 上下标保留同行 | PASS | 无缺口 |
| PR25-AC02 | `app/documents/table_span.py`、`app/documents/window_runner.py`、`app/components/parsing.py`、`app/documents/chunker.py`、`app/documents/decoders.py` | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py -k ac02` | `count_common_leading_header_rows` 受 `_detect_header_row_count`（含展开纵向合并表头识别）与纯数值行护栏约束，2 级复合表头续表正确剥离 2 行零脏行，跨页首条相同数据行零丢失；孤立页码行不打断；贴边无表头几何续表正确拼接；同页非显式续表不误拼；跨页 `prov_boxes` 指向各页真实表框；受控三线表（`intersection_y_tolerance=15`）局部提取成功 | PASS | 无缺口 |
| PR25-AC03 | `app/documents/precheck.py`（`probe_text_garbled`）、`app/components/parsing.py`（`page.probe`） | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py -k ac03` | C0/C1 控制符与高密 Latin-1 变音符串返回 `is_garbled=True` 且 `page.probe` 正确标记 `needs_vision=True`；纯 ASCII 英文段落与算术乘除公式 `"10×20×30×40÷5"`（排除 `U+00D7`/`U+00F7`）均保持 `is_garbled=False` 零误报 | PASS | 无缺口 |
| PR25-AC04 | `app/retrieval/query_ops.py`、`app/utils/term_match.py`、`app/services/vocabulary/lexicon.py`、`app/services/evidence/search.py`、`app/components/{retrieval,builtin}.py`、`app/pipelines/{contracts,haystack_runtime}.py`、`scripts/pr22/prepare.py`、`web/src/lib/api-client.ts` | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py tests/api/test_pr24_configurable_taxonomy.py tests/api/test_stage5_retrieval_parity_and_fallbacks.py` | `recall.anchor@1.0.0` 与 `ExactAnchor` 彻底退役；跨行业标准文号与红头发文字号无锚点通道下稳拿 Top-1（`intent == "StandardHybrid"`）；`85.5 度`/`1.21.0` 零劫持；`_chunk_matches_clause` `1.1` 不误配 `11.1`/`1.10`；`gis巡视` 命中 `GIS` 同义词，`SELECT`/`cosmos` 不误触 `CT`/`OS`；`OTHER_TENANT_SECRET77` 在 `profile="fast"` 严格返空；`scripts/pr22/prepare.py` 已同步切离已删字段 | PASS | 无缺口 |
| PR25-AC05 | `app/pipelines/templates.py`、`pipelines/{enterprise-hybrid,lexical-fast,ontology-assisted}.yaml`、`app/retrieval/{rerank_multihop,fusion_dpp}.py`、`app/utils/sparse_encoder.py`、`app/services/publication/indexer.py` | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py tests/unit/test_stage5_retrieval_operators.py tests/unit/test_dom_chunker_fusion_dpp.py tests/api/test_carbon_audit_fixes.py` | 默认模板精简（`enterprise-hybrid` 10 节点、`lexical-fast` 6 节点、`ontology-assisted` 11 节点，YAML/Python 摘要一致）；`rerank_cross_encoder` 40 窗口 3 段配额保底送审 6 条队尾 `is_ref_walk` 且同分按上游 `orig_idx` 稳定保序；纯净等权 DBSF 单命中 `0.85` 且抗 QuDAR 反例；DPP 负 logit 保序且用 `raw_text`；`should_trigger_stat_multihop` 串联 `ref_walk` 不盲目触发；稀疏编码全绿 | PASS | 无缺口 |
| PR25-AC06 | `app/documents/decoders.py`（`probe_pil_red_seal`、`probe_pil_skew_angle`、`decode_pdf`）、`app/components/parsing.py`（`_build_page_vision_payload`、`vision.resolve`） | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py -k ac06` | 普通扫描 PDF 页与乱码 PDF 页均真实产出 `has_red_seal=True` 且 `page.image_bytes is None`（零跨窗口 PNG 驻留） | PASS | 无缺口 |
| PR25-AC07 | `app/services/evidence/search.py`（`_collect_parent_preamble_hits`）、`app/integrations/qdrant.py`（`search_hybrid`）、`app/services/publication/indexer.py`（`index_and_verify_build`） | `uv run pytest -q --tb=short tests/unit/test_pr25_parsing_retrieval_hardening.py -k ac07 tests/api/test_pr23_qdrant_single_engine.py` | 3 文档父块预取仅 1 次批量 SQL（按 `(build_uid, node_id)` 元组精确匹配无笛卡尔积）；`search_hybrid` 零 `collection_exists` RPC、无在线 `ReadConsistencyType.ALL` 且 HTTP 404 与 gRPC `NOT_FOUND` 均平滑返空；`only_doc_ids` 局部重试仍全量幂等写 PG `kb_chunk_evidences` 通过双目标核验 | PASS | 无缺口 |
| PR25-AC08 | `tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`、`web/src/lib/api-client.ts` | `uv run ruff format --check app tests scripts/pr22/prepare.py && uv run ruff check app tests scripts/pr22/prepare.py && uv run lint-imports && uv run deptry . && uv run mypy app`；全量离线 `tests/unit tests/api`（`460/466` 通过，6 项证实为 `dev@be6592f` 既有基线失败）；本地真实四件套集成 15 文件（`56 passed` + `alembic check` PASS，7 项证实为 `dev@be6592f` 既有基线失败）；`pnpm --dir web test/typecheck/lint/build` 全绿 | 5 项后端静态门禁全绿（8/8 import-linter contracts、deptry 0 issues、mypy 0 issues）；`test_cutover.py` 登记全部 PR25 退役符号并零引用通过；前端 49 tests + build 全绿；全量真实四件套验证捕获并修复了 `sparse_encoder.py` 下划线拆分假阳性回归（`test_pr07_ac06` 转绿） | PASS | 1) `dev@be6592f` 基线既有 6 项离线失败（`test_pr01`、`test_stage1`、`test_stage2`、`test_document_upload_architecture` 及 `test_stage3_rag_closed_loop.py`×2）与 7 项集成失败（`test_pr04_ac06/ac08`、`test_pr05_ac05`、`test_pr08`×4），均已在隔离 worktree 复跑证实与 PR25 无关；2) `test_pr02_real_infrastructure.py`、`test_pr13_release_rehearsal.py`、`test_multi_instance_ha.py` 需额外起 Compose 应用集群容器（api/worker），本轮未起 |

## 公开评测集 A/B 实测报告（`dev@be6592f` vs `PR25@ee4b2c8`）

### 评测环境与严格控制变量

- **对照源码**：`dev@be6592f`（隔离 `git worktree` 真实加载原版 `sparse_encoder.py`、`fusion_dpp.py`、`decoders.py`） vs `PR25@ee4b2c8`（当前分支真实代码）。
- **向量引擎**：真实容器 `mirror.gcr.io/qdrant/qdrant:v1.21.0@sha256:2cbc4543e574deb7df55e41eea0acfe577765ed5c3eebd850e9b6000466aeb23`（Cosine Dense + Native IDF Sparse，同输入、同 Dense 向量）。
- **编码与精排模型**：中文 `Xenova/bge-small-zh-v1.5`（ONNX quantized）、英文 `Xenova/bge-small-en-v1.5`（ONNX quantized）、精排 `Xenova/bge-reranker-base`（ONNX quantized, `max_length=256`, raw logit）。
- **可复跑脚本**：[`scripts/pr25_public_benchmark.py`](../../scripts/pr25_public_benchmark.py)（临时依赖经 `uv run --with datasets --with huggingface_hub --with onnxruntime --with "tokenizers<1"` 运行，零修改 `pyproject.toml` / `uv.lock`）。

### 1. `mteb/LeCaRDv2`（revision `566865fc50a5`，3,795 篇中文长篇判决书 / 159 道官方题；ONNX 精排前 40 题）

| 对照组 | nDCG@10 | MRR@10 | Recall@10 | Recall@40 |
| --- | ---: | ---: | ---: | ---: |
| Dense Only | 0.5707 | 0.7840 | 0.2132 | 0.5121 |
| dev Sparse (`dev@be6592f`) | 0.7140 | 0.9139 | 0.2804 | 0.6665 |
| PR25 Sparse (`PR25@ee4b2c8`) | 0.7100 | 0.8935 | 0.2827 | 0.6682 |
| RRF (k=60, PR25 sparse + dense) | 0.6906 | 0.8540 | 0.2722 | 0.6662 |
| **dev Default (QuDAR DBSF + Old DPP)** | **0.6587** | 0.8734 | 0.2586 | 0.3637 |
| **PR25 Default (Clean DBSF, no DPP)** | **0.6974 (+0.0387)** | 0.8640 | **0.2739 (+0.0153)** | **0.6672 (+0.3035)** |
| PR25 Clean DBSF + Fixed DPP | 0.6575 | 0.8680 | 0.2586 | 0.3571 |
| dev Rerank (32-win + Old DPP, 40 题, `max_len=256`) | 0.5787 | 0.8058 | 0.2426 | 0.3536 |
| PR25 Rerank (40-win, no DPP, 40 题, `max_len=256`) | 0.5471 | 0.7971 | 0.2226 | 0.6604 |
| PR25 Rerank (40-win + Fixed DPP, 40 题, `max_len=256`) | 0.5333 | 0.8050 | 0.2210 | 0.3158 |

- **Qdrant 检索延迟（159 题，长文高维稀疏）**：`dev` P50/P95/P99 = `113.47 / 391.51 / 650.12 ms` vs `PR25` P50/P95/P99 = `106.55 / 415.46 / 633.40 ms`（P50 `-6.1%`，P99 `-2.6%`）。
- **如实说明**：`LeCaRDv2` 判决书长达 5,000–15,000 字，受 4 vCPU 耗时约束将 ONNX `bge-reranker-base` 截断在 `max_length=256`（仅覆盖文首法院/原被告模板段），因此在整文档口径下 256-token 精排显著低于融合前分（`0.5471` vs `0.6974`），此项如实记录不隐藏；生产链路为切块后（~600 token）精排。默认主链路（`dev Default` → `PR25 Default`）`nDCG@10` 实测提升 **`+0.0387`**。

### 2. `hfl/cmrc2018` dev（848 篇唯一段落 / 全量 3,219 道官方题）

| 对照组 | nDCG@10 | MRR@10 | Recall@10 | Recall@40 |
| --- | ---: | ---: | ---: | ---: |
| Dense Only | 0.9541 | 0.9460 | 0.9792 | 0.9885 |
| dev Sparse (`dev@be6592f`) | 0.9809 | 0.9753 | 0.9975 | 0.9994 |
| **PR25 Sparse (`PR25@ee4b2c8`)** | **0.9882 (+0.0073)** | **0.9847 (+0.0094)** | **0.9984** | 0.9994 |
| RRF (k=60, PR25 sparse + dense) | 0.9749 | 0.9695 | 0.9913 | 0.9997 |
| **dev Default (QuDAR DBSF + Old DPP)** | **0.9728** | 0.9657 | 0.9944 | 0.9988 |
| **PR25 Default (Clean DBSF, no DPP)** | **0.9761 (+0.0033)** | **0.9693 (+0.0036)** | **0.9966** | **0.9997** |
| PR25 Clean DBSF + Fixed DPP | 0.9738 | 0.9673 | 0.9938 | 0.9978 |

- **Qdrant 检索延迟（3,219 题）**：`dev` P50/P95/P99 = `9.74 / 11.55 / 13.03 ms` → **`PR25` P50/P95/P99 = `6.26 / 7.41 / 8.93 ms`（P50 `-35.7%`，P95 `-35.8%`，P99 `-31.5%`）**。

### 3. `yixuantt/MultiHopRAG`（revision `71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82`，609 篇英文新闻 / 全量 2,255 道官方多跳证据题）

| 对照组 | nDCG@10 | MRR@10 | Recall@10 | Recall@40 |
| --- | ---: | ---: | ---: | ---: |
| Dense Only | 0.5812 | 0.6758 | 0.6983 | 0.9186 |
| dev Sparse (`dev@be6592f`) | 0.7498 | 0.8358 | 0.8538 | 0.9763 |
| PR25 Sparse (`PR25@ee4b2c8`) | 0.7477 (-0.0021) | 0.8266 | 0.8567 (+0.0029) | 0.9786 (+0.0023) |
| RRF (k=60, PR25 sparse + dense) | 0.6965 | 0.7829 | 0.8173 | 0.9843 |
| **dev Default (QuDAR DBSF + Old DPP)** | **0.6992** | 0.7906 | 0.8120 | 0.9011 |
| **PR25 Default (Clean DBSF, no DPP)** | **0.7122 (+0.0130)** | **0.7916** | **0.8289 (+0.0169)** | **0.9852 (+0.0841)** |
| PR25 Clean DBSF + Fixed DPP | 0.6870 | 0.7817 | 0.8004 | 0.8889 |

- **Qdrant 检索延迟（2,255 题）**：`dev` P50/P95/P99 = `9.89 / 11.38 / 13.02 ms` → **`PR25` P50/P95/P99 = `6.17 / 7.22 / 8.62 ms`（P50 `-37.6%`，P95 `-36.6%`，P99 `-33.8%`）**。

### 4. 公开 arXiv 真实 PDF 解析对照（`dev@be6592f` vs `PR25@ee4b2c8`）

| 公开 PDF 样本 | 页数 | 版本 | 检出表格数 | 双栏左右交错切跳次数（`R→L`） | 解析耗时 (ms) |
| --- | ---: | --- | ---: | ---: | ---: |
| `bert_1810_04805.pdf`（ACL 双栏 + booktabs 三线表） | 16 | `dev@be6592f` | 21 | 609 | 2692.9 |
| `bert_1810_04805.pdf`（ACL 双栏 + booktabs 三线表） | 16 | **`PR25@ee4b2c8`** | **23 (+2)** | **6 (-99.0%)** | 3025.0 |
| `rag_2005_11401.pdf`（NeurIPS 单栏 + booktabs 三线表） | 19 | `dev@be6592f` | 6 | 41（单栏内窄公式/图注） | 2422.3 |
| `rag_2005_11401.pdf`（NeurIPS 单栏 + booktabs 三线表） | 19 | **`PR25@ee4b2c8`** | **8 (+2)** | 48 | 2794.8 |

### 核心实测结论

1. **默认混合检索主链路（`dev Default` → `PR25 Default`）全三套公开数据集一致正增益**：`LeCaRDv2` `nDCG@10` **`+0.0387`**、`MultiHopRAG` `nDCG@10` **`+0.0130`**（`Recall@40` **`+0.0841`**）、`CMRC2018 dev` `nDCG@10` **`+0.0033`**；三套数据集均证实移除默认 DPP 后 `nDCG@10` 优于开启 Fixed DPP（`+0.0399` / `+0.0252` / `+0.0023`），且纯净等权 DBSF 在三套数据集上全部优于 `RRF (k=60)`（`+0.0068` / `+0.0157` / `+0.0012`）。
2. **Qdrant 在线检索低延迟收益显著**：去掉每查询前置 `collection_exists` RPC 与在线 `ReadConsistencyType.ALL` 后，`CMRC2018` 与 `MultiHopRAG` 实测 **P50/P95 延迟直降 `35.7%–37.6%`**。
3. **真实公开双栏 PDF 解析质变**：ACL 双栏论文 `bert_1810_04805.pdf` 的跨栏交错切跳次数由 **`609` 骤降至 `6`（下降 `99.0%`）**，且两篇论文各自多检出 `+2` 张 booktabs 三线表。

## 本地全量离线与真实四件套集成补验（2027-01-01）

### 捕获并修复的真实回归

- 在本地真实四件套容器（`PG19 + Redis 7.4 + RustFS + Qdrant v1.21.0`）上运行 `tests/integration/test_pr07_publication.py::test_pr07_ac06_rechunk_fewer_chunks_and_rebuild_from_published_manifests` 时，捕获 **1 处 PR25 新引入回归**：`app/utils/sparse_encoder.py` 误将下划线 `_` 放入 `_ASCII_PRIMARY_SPLIT_PATTERN` 并对含 `_` 的词项执行字母数字拆分，导致搜 `AC06_V1_TAIL_MARKER` 误撞到无关文档 `AC06_V2_EXACT_CLAUSE`（交集 3 个子词哈希）。
- **修复**：按 Unicode UAX #29 / Lucene StandardTokenizer 标准，从 `_ASCII_PRIMARY_SPLIT_PATTERN` 移除 `_`（保留 `-` 和 `/`），并在 `_derive_ascii_subtokens` 中对含 `_` 的分段/词项跳过字母数字拆分；在 `tests/unit/test_pr25_parsing_retrieval_hardening.py` 补充原子 snake_case 标识符零碰撞回归断言。
- **复验**：`ruff check` / `ruff format --check` / `mypy app/utils/sparse_encoder.py` 零问题，`test_pr25_parsing_retrieval_hardening.py` + `test_cutover.py` + `test_dom_chunker_fusion_dpp.py` 共 `89 passed`，完整 `test_pr07_publication.py`、`test_pr11_governance_ontology.py`、`test_pr23_qdrant_single_engine.py`、`test_pr24_configurable_taxonomy.py` 在真实四件套上全部通过。

### 全量测试账单（隔离 `dev@be6592f` worktree 复核）

- **全量离线套件（`tests/unit tests/api`，466 项）**：首跑 `459 passed, 7 failed`；其中 `test_stage8_ontology_api.py::test_live_ontology_assisted_retrieval_and_ingest_link_port` 系并发跑 Docker 集成测试时的 CPU 争抢超时（单跑 `6.18s passed`），实际 **`460/466 passed`**。其余 6 项在 `dev@be6592f` 隔离 worktree 复跑全部失败（`6 failed in 14.40s`），确认 **PR25 新回归 = `0`**。
- **本地真实四件套集成（15 个文件，`alembic upgrade head` 到 `0015_dedup_evidence_raw_text` + `alembic check` 无漂移）**：补齐 `RUSTFS_ENABLED=true REDIS_ENABLED=true` 并修复 `sparse_encoder.py` 后，`test_alembic_and_lifespan`、`test_pr03`、`test_pr07`、`test_pr09`、`test_pr10`、`test_pr11`、`test_pr12`、`test_pr18`、`test_pr21_qdrant`、`test_pr23_qdrant_single_engine`、`test_pr24_configurable_taxonomy` 均通过，总计 **`56 passed, 7 failed, 1 skipped`**。剩余 7 项（`test_pr04_ac06`、`test_pr04_ac08`、`test_pr05_ac05` 及 `test_pr08` 4 项 `create_api_credential` 默认 `retrieve_only` 导致 `40302`）在 `dev@be6592f` 复跑全部失败（`4 failed in 14.01s`），确认 **PR25 新回归 = `0`**。
- **未运行项**：`test_pr02_real_infrastructure.py`、`test_pr13_release_rehearsal.py`、`test_multi_instance_ha.py`（需要额外启动 Compose 全套 `api`/`worker` 应用容器，本轮仅起了四件套基础设施）。

## 与真实 RAGFlow (`v0.27.3`) 同公开评测集 A/B 实测报告

### 控制变量与公平性说明

- **RAGFlow 真实源码**：浅克隆 `infiniflow/ragflow` tag **`v0.27.3`**（最后一个纯 Python 完整版；已核实最新 Go 版 `v1.1.0` 的 `internal/service/nlp/{retrieval.go,reranker.go}` 为 `v0.27.3` `rag/nlp/{search,query}.py` float64 逐行等价移植，默认参数一致：`DOC_ENGINE=elasticsearch`、`vector_similarity_weight=0.3`、`similarity_threshold=0.2`、`rerank_candidates_count=64`、`knn_top_k=1024`、`knn_num_candidates=2048`）。
- **双引擎真实容器**：`loom-rag PR25` 跑真实 **Qdrant `v1.21.0`**；`RAGFlow v0.27.3` 跑真实 **Elasticsearch `8.11.3`**（加载 RAGFlow 原版 `conf/mapping.json`，单节点统一 `number_of_shards=1` 避免小语料 IDF 分片失真，为 384 维英文向量按其运行时行为补 `*_384_vec` 动态模板）。
- **严格同输入**：同语料、同 `Xenova/bge-small-{zh,en}-v1.5` ONNX 向量、同 `Xenova/bge-reranker-base` ONNX 精排 raw logits（并集打分一次确保同 `(q, doc)` 绝对同分）、同指标函数。三套检索均 **`es_errors = 0`**。
- **可复跑脚本**：[`scripts/pr25_ragflow_benchmark.py`](../../scripts/pr25_ragflow_benchmark.py)（不修改 `pyproject.toml` / `uv.lock`；因 `v0.27.3` 为 Python 版，`ragflow_total` 含 Python `token_similarity` 计算开销，故同时单独汇报 **`ragflow_es_2rtt`** 纯 ES 双往返耗时以便公平参照 Go 版 `v1.1.0`）。

### 1. 三套公开检索集 + 精排全量对比

| 数据集 | 方案 | nDCG@10 | MRR@10 | Recall@10 | Recall@40 | 建库 (s) | 检索 P50/P95 (ms) | 容器内存 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **CMRC2018 dev**<br>(848 篇 / 3,219 题) | `loom-rag PR25 Sparse` | **0.9882** | **0.9847** | **0.9984** | 0.9994 | 1.87 | — | Qdrant `282.1 MiB` |
| | **`loom-rag PR25 Default`** | **0.9761** | **0.9693** | **0.9966** | **0.9997** | 1.87 | **`8.85 / 13.90`**<br>(Qdrant `8.02 / 12.82`) | Qdrant `282.1 MiB` |
| | `RAGFlow ES Lexical Only` | 0.9673 | 0.9615 | 0.9845 | 0.9882 | 6.17 | — | ES `2.593 GiB` |
| | `RAGFlow Default (v_w=0.3, thr=0.2)` | 0.9331 | 0.9219 | 0.9674 | 0.9885 | 6.17 | ES 2-RTT `20.16 / 32.39`<br>Python 总 `191.02 / 324.62` | ES `2.593 GiB` |
| | `RAGFlow Tuned (v_w=0.7, thr=0.0)` | **0.9808** | **0.9769** | 0.9925 | 0.9935 | 6.17 | 同上 | ES `2.593 GiB` |
| **MultiHopRAG**<br>(609 篇 / 2,255 题) | `loom-rag PR25 Sparse` | 0.7477 | 0.8266 | **0.8566** | **0.9786** | 7.18 | — | Qdrant `267.9 MiB` |
| | **`loom-rag PR25 Default`** | **0.7121** | **0.7912** | **0.8289** | **0.9852** | 7.18 | **`9.04 / 10.94`**<br>(Qdrant `7.89 / 9.75`) | Qdrant `267.9 MiB` |
| | `RAGFlow ES Lexical Only` | **0.7483** | **0.8299** | 0.8516 | 0.9782 | 27.20 | — | ES `2.667 GiB` |
| | `RAGFlow Default (v_w=0.3, thr=0.2)` | 0.5771 | 0.6442 | 0.7269 | 0.9421 | 27.20 | ES 2-RTT `45.79 / 55.64`<br>Python 总 `370.36 / 423.83` | ES `2.667 GiB` |
| | `RAGFlow Tuned (v_w=0.7, thr=0.0)` | 0.6518 | 0.7490 | 0.7659 | 0.9440 | 27.20 | 同上 | ES `2.667 GiB` |
| *精排 100 题*<br>(`max_len=384`) | `loom-rag PR25 Rerank (40-win, raw logit)` | 0.6297 | 0.7362 | 0.7350 | **0.9775** | — | — | — |
| | **`RAGFlow RerankByModel (64-win, 0.7tk+0.3rk)`** | **0.6758** | **0.7754** | **0.7800** | 0.9525 | — | — | — |
| | `RAGFlow RerankByModel (64-win, 0.3tk+0.7rk)` | 0.6314 | 0.7399 | 0.7317 | 0.9492 | — | — | — |
| **LeCaRDv2**<br>(3,795 篇 / 159 题) | `loom-rag PR25 Sparse` | **0.7100** | **0.8935** | **0.2827** | **0.6682** | 42.95 | — | Qdrant `250.0 MiB` |
| | **`loom-rag PR25 Default`** | **0.6974** | **0.8640** | **0.2739** | **0.6672** | 42.95 | **`113.53 / 404.00`**<br>(Qdrant `109.90 / 379.68`) | Qdrant `250.0 MiB` |
| | `RAGFlow ES Lexical Only` | 0.2178 | 0.4534 | 0.0661 | 0.1034 | 192.27 | — | ES `2.699 GiB` |
| | `RAGFlow Default (v_w=0.3, thr=0.2)` | 0.3553 | 0.6722 | 0.1170 | 0.2514 | 192.27 | ES 2-RTT `609.60 / 1329.70`<br>Python 总 `2356.05 / 4572.44` | ES `2.699 GiB` |
| | `RAGFlow Tuned (v_w=0.7, thr=0.0)` | 0.3837 | 0.7077 | 0.1298 | 0.2639 | 192.27 | 同上 | ES `2.699 GiB` |
| *精排 40 题*<br>(`max_len=256`) | **`loom-rag PR25 Rerank (40-win, raw logit)`** | **0.5560** | **0.8344** | **0.2198** | **0.6604** | — | — | — |
| | `RAGFlow RerankByModel (64-win, 0.7tk+0.3rk)` | 0.3308 | 0.7336 | 0.1014 | 0.2385 | — | — | — |
| | `RAGFlow RerankByModel (64-win, 0.3tk+0.7rk)` | 0.3197 | 0.7186 | 0.1029 | 0.2353 | — | — | — |

- **RAGFlow 回退诊断（全部 `es_errors = 0`）**：`CMRC2018` `15/3,219` 触发一轮空召回回退；`MultiHopRAG` `0/2,255`；`LeCaRDv2` **`126/159`（79.2%）** 触发一轮空召回降 `min_match=0.1`、**`47/159`（29.6%）** 最终丢掉词法回退纯向量。根因：`es_conn.py` 将 `query_string(minimum_should_match=30%)` 同时放入 `knn.filter`，长查询在严格词面比例门槛下大面积被拦。

### 2. 两篇公开 arXiv PDF 全量解析对比（同 4 vCPU 无 GPU，独立子进程测真实峰值 RSS）

| 公开 PDF 样本 | 解析器 | 页数 | 总耗时 (s) | 单页耗时 (s) | 峰值内存 RSS (MB) | 检出表格数 | 左右栏切跳 (`R→L`) | 跨栏粘连行 | 关键表格核验 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `bert_1810_04805.pdf`<br>(ACL 双栏 + booktabs) | **`loom-rag PR25`** | 16 | **`4.02`** | **`0.251`** | **`244.1`** | 23 | **`6`** | 0 | 3/3 ✅ |
| | `RAGFlow PlainParser` | 16 | `3.29` | `0.206` | `506.4` | 0 | N/A（无坐标） | N/A | 3/3 ✅ |
| | `RAGFlow DeepDoc` | 16 | `149.14` | `9.321` | `6250.6` | 8 | `465` | 0 | 3/3 ✅ |
| `rag_2005_11401.pdf`<br>(NeurIPS 单栏 + booktabs) | **`loom-rag PR25`** | 19 | **`3.31`** | **`0.174`** | **`241.0`** | 8 | 48（窄公式/图注） | 0 | 2/2 ✅ |
| | `RAGFlow PlainParser` | 19 | `3.10` | `0.163` | `503.9` | 0 | N/A（无坐标） | N/A | 2/2 ✅ |
| | `RAGFlow DeepDoc` | 19 | `150.76` | `7.935` | `3634.9` | 8 | **`3`** | 4 | 2/2 ✅ |

- **源码级核实说明**：`RAGFlow v0.27.3` `deepdoc/parser/pdf_parser.py` 在 `1131–1133` 行 `_concat_downward` 首段直接 `return` 且在 `1028–1034` 行注释掉了 `_assign_column`，导致双栏论文 `bert_1810_04805.pdf` 产出 `465` 次左右栏交错切跳（`loom-rag PR25` 仅 `6` 次）；同时 `DeepDoc` 在 `bert` 论文将部分小表/子表合并为 8 个 `layout_type="table"` 框，`loom-rag` 检出 23 个表框。
- **诚实的优劣势总结**：
  - **我们赢在哪**：1) 默认混合检索在全部三套公开数据集上大幅领先 RAGFlow 默认值（`+0.0430` / `+0.1350` / `+0.3421`），`Recall@40` 全部更高，且长查询不会因硬门槛大面积漏召回；2) Qdrant 单容器内存仅 `250–282 MiB`（ES 的 **`1/9`–`1/11`**），线上检索延迟快 **`2.5×`–`5.8×`**（对比 Python 总耗时快 `20×`–`41×`），建库快 `3.3×`–`4.5×`；3) 原生 PDF 解析在 4 核 CPU 上快 **`37×`–`46×`**、内存省 **`15×`–`26×`**，且双栏栏序远优于 `DeepDoc v0.27.3`。
  - **RAGFlow 赢在哪（值得吸收）**：1) **精排混算词面分**：当整篇文档超过 Cross-Encoder 截断窗口（`MultiHopRAG` `max_len=384`）时，RAGFlow 的 `0.7*词面 + 0.3*精排` 得分 `0.6758`，明显高于我们纯看精排 raw logit 的 `0.6297`（`+0.0461`），说明超长表格/长条款场景下保留一点词面兜底非常有用；2) **调高向量权重后的短文本精度**：`CMRC2018` 手动调到 `v_w=0.7` 后 `nDCG@10` 达 `0.9808`（比我们默认 `0.9761` 高 `+0.0047`，但 `Recall@40` 仍低 `0.0062`），`MultiHopRAG` 纯词法也与我们基本打平（`0.7483` vs `0.7477`）；3) 单栏论文 `rag_2005_11401.pdf` 上 DeepDoc 的视觉版面框对窄公式/图注的栏序切分更干净（`3` vs `48`）。


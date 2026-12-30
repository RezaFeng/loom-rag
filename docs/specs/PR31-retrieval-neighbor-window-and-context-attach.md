# PR31 在线检索证据打包邻块窗口与章节导言附着

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 前置依赖：PR14、PR23、PR25（与 PR28/PR29/PR30 文件完全隔离，可并行开发）。

设计依据：[流水线设计](../PIPELINES.md)、[领域契约](../DOMAIN_CONTRACTS.md)、[PR25 性能收口](PR25-ten-x-whole-repo-performance.md)。

## 问题与方案

### 问题陈述

当前在线检索采用单粒度 640-token 切块（在亿级 Qdrant 成本约束下合理，无需双倍存向量），但现有的“父子上下文补全”依赖在精排前将章节首块（`parent_node_id`）作为低分独立候选（硬编码上限 `0.45`、`protected=False`）塞入候选列表，存在两个核心体验缺陷：

1. **高概率被精排淘汰且占坑位**：章节第 1 块通常是泛泛导言，与具体细则问句相关性低，进入 Cross-Encoder Rerank 后经常直接被刷掉，或挤占有限的 `top_k` 证据坑位。
2. **缺失真正紧邻的上下块语境**：问答命中长章节第 8 块时，最缺的上下文往往是同章节紧邻的第 7 块与第 9 块（`chunk_index ± 1`），而不是数页之前的第 1 块；且既有冷路径回退受 2,000 块上限截断，超长文档后半部无法获取上下文。

### 方案

1. 保持单粒度向量存储不变（零额外向量成本），把上下文补全升级为 **`evidence.pack@1.0.0` 精排后、可见性门控后的单次 SQL 批量附着**：
   - 在 `app/components/retrieval.py` 为 `evidence.pack@1.0.0` 新增 4 个可选参数：`attach_neighbors`（默认 `True`）、`neighbor_window`（默认 `1`，范围 `0..3`）、`attach_section_preamble`（默认 `True`）、`max_context_tokens_per_hit`（默认 `240`，范围 `0..1024`）。
   - 保持 `build_retrieve_handlers` 兼容同步单测（`neighbor_context_callback is None` 时 `evidence.pack` 仍为同步函数返回 `EvidenceSet`；在线 `search.py` 注入异步 `neighbor_context_callback` 时注册异步处理函数在 DAG 内部完成附着）。
2. 在 `app/services/evidence/search.py` 实现单次 SQL 批量点查加载器：
   - 仅针对最终入选的 `<= top_k`（默认 `<= 8`）条证据，一次 `SELECT` 批量读取 `KbChunkEvidence` 中同 `(tenant_id, kb_id, build_uid)` 的 `chunk_index ± 1..w` 邻块及 `node_id == parent_node_id` 章节首块（完全 O(`top_k`) 索引点查，彻底消除 2,000 块整篇冷拉上限，5 万块超长书同样毫秒级命中）。
   - 严格限定只附着**同文档、同构建、同章节**（`heading_path` 一致或同 `parent_node_id`/`node_id` 血缘）且未重复出现在 `evidences` 主列表中的邻块/导言，按 `max_context_tokens_per_hit` 裁剪后写入每条证据的 `context_before`、`context_after`、`section_preamble` 扩展字段，**绝不破坏既有 `[ref:cN]` 主 `content`、`raw_text`、`citations` 与 OpenAPI/MCP/Dify 协议兼容**。

## 用户故事

1. 作为问答上游智能体，当我检索命中某规范第 8 个切块时，我希望该证据自动附带同章节第 7 块与第 9 块的紧邻上下文以及所属章节简短导言，且不挤占我的 `top_k` 独立证据名额。
2. 作为知识库检索运维人员，我希望上下文补全只在最终入选的 `<= top_k` 条证据上做一次批量索引点查，不把低分导言送进 Rerank 浪费推理算力，也不因 5 万块超长手册触发截断或全表扫描。
3. 作为权限合规审计员，我希望附着的邻块与导言严格受当前生效构建（`active_build_uid`）和租户/知识库隔离范围约束，绝不跨章节串文或泄露已废止/未授权版本。
4. 作为既有 OpenAPI/MCP/Dify 调用方，我希望原有 `evidences[].content`（`[ref:cN]` 锚点）、`raw_text` 与 `_meta.citations` 结构完全向后兼容，无升级破坏。

## 实现决策与架构约束

- **领域所有者**：检索算子声明归 `app/components/retrieval.py`，证据打包模型归 `app/retrieval/citations.py`，在线只读点查归 `app/services/evidence/search.py`。全文件带 `# -*- coding: utf-8 -*-` 头，严禁任何行业禁用词，严禁修改入库域或解析域代码。
- **同步/异步兼容设计**：
  - `build_retrieve_handlers` 新增可选参数 `neighbor_context_callback: Callable[..., Any] | None = None`。
  - 当 `neighbor_context_callback is None` 时保留同步 `_handle_evidence_pack`，确保既有单测直接同步调用 `handlers["evidence.pack@1.0.0"](...)` 零破坏；当在线 `search.py` 传入 `neighbor_context_callback` 时使用异步 `_handle_evidence_pack_async` 在 `execute_pipeline` 内原生 `await` 完成附着。
- **单次批量查询与安全过滤**：
  - 使用 SQLAlchemy `tuple_(KbChunkEvidence.build_uid, KbChunkEvidence.chunk_index).in_(neighbor_pairs)` 与 `tuple_(KbChunkEvidence.build_uid, KbChunkEvidence.node_id).in_(preamble_pairs)`（SQLite 与 PG 均支持 `tuple_.in_`；或按 `build_uid` 分组构造 `or_(and_(build_uid == b, chunk_index.in_(idxs)), ...)` 以确保 SQLite/PG 100% 兼容且走联合索引！优先选用 `or_(and_(build_uid == b, ...))` 分组条件，零方言兼容风险）。
  - 复用 `search.py` 既有 `raw_text` 偏移还原逻辑，保证 PR15 压缩去重后的 `raw_text=NULL` 行可无损回读。
  - 严格同章节校验：邻块必须与命中块 `doc_uid`、`build_uid` 一致，且 `heading_path == hit.heading_path` 或共享相同非空 `parent_node_id`/`node_id`；若邻块已在本次 `evidences` 选中集合中则跳过不重复附着。
  - 令牌预算护栏：`context_before`、`context_after`、`section_preamble` 三项合计受 `max_context_tokens_per_hit` 约束，超限时按比例或顺序截断，绝不撑爆上游 LLM 上下文。

## 测试决策

- **测试原则**：验证真实 SQLite/PG 会话下的单次批量查询（含 SQL 查询次数计数断言 `<= 1`）、超长 `chunk_index > 2500` 文档的邻块与导言精准命中、跨章节/跨构建隔离拒绝、已选中块去重、Token 预算截断以及同步无回调调用兼容。
- **严禁运行全量套件**：只运行 PR31 新增单测与直接相关的检索单测/API 测试。

## 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 仅靠 Rerank 前低分塞入导言、缺少同章节邻块窗口 | `evidence.pack@1.0.0` 精排后单次批量邻块 + 导言附着 | `app/components/retrieval.py`、`app/retrieval/citations.py`、`app/services/evidence/search.py` | PR31 | 邻块与导言不占 `top_k`、不进 Rerank、单次 SQL 查出 |

## 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR31-AC01 | 检索命中同章节第 8 块（前后存在第 7、9 块及第 1 块导言，且第 6 块属另一章节） | `evidences[0]` 附带第 7 块 `context_before`、第 9 块 `context_after` 及第 1 块 `section_preamble`；绝不附着第 6 块跨章内容；`len(evidences)` 与 `[ref:c1]` 主文本不受影响 | `test_pr31_neighbor_context_attach.py` 断言 |
| PR31-AC02 | 在 `chunk_index = 2600` 的超长构建（`> 2000` 块）上命中并触发 `evidence.pack` | 单次 SQL 批量查询精准返回 `2599`/`2601` 邻块与对应 `parent_node_id` 导言，零 2,000 块截断，不触发整篇冷拉 | 单测 + SQL 查询次数断言 |
| PR31-AC03 | 设置 `max_context_tokens_per_hit=40` 与相邻块同时命中 `top_k` 的场景 | 附着文本严格裁剪在 40 Token 内；已在 `evidences` 主列表里的邻块不重复附着 | 单测断言 |
| PR31-AC04 | 同步无回调调用 `handlers["evidence.pack@1.0.0"](...)` 与全参数编译检查 | 4 个新参数全部通过 `compile_pipeline`；非法 `neighbor_window=9` 被 `40031` 拒绝；既有检索单测零回归 | `test_pr31` 与 `test_stage5_retrieval_operators.py` 断言 |

## 验证入口

- 定向测试：`ENV=test uv run pytest -q --tb=short tests/unit/test_pr31_neighbor_context_attach.py tests/unit/test_stage5_retrieval_operators.py tests/unit/test_pr25_retrieval_mcp_perf.py tests/api/test_stage5_retrieval_parity_and_fallbacks.py tests/unit/test_architecture_constraints.py`

## 失败恢复与兼容

- 若邻块批量点查遇到数据库瞬时异常，记录告警并优雅降级返回不带附着上下文的原始 `EvidenceSet`，绝不阻断在线检索主结果返回；不涉及数据库 Schema 变更。

## 范围边界与后续

- **范围外**：不修改入库切块粒度、不增加 Qdrant 向量条目、不删除 `expand.hierarchy_ref_walk@1.0.0` 中的 1–2 跳 `CITES` 跨文档引用游走能力。

---

## PR 证据表（复制到实际 PR）

工作区基线：`refactor/25-ten-x-whole-repo-performance`（基线提交 `896dacf` + 当前工作区 PR26–PR31 变更）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR31-AC01：同章节邻块与导言附着、跨章节隔离 | `app/retrieval/citations.py`、`app/services/evidence/search.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr31_neighbor_context_attach.py` | 命中块精准附着同章节 `context_before`/`context_after`/`section_preamble` 且还原偏移压缩 `raw_text`，跨章/异构建严格隔离，`[ref:cN]` 主内容与 `top_k` 不受影响 | PASS | 无 |
| PR31-AC02：超长文档单次批量点查 | `app/services/evidence/search.py`（`_attach_neighbor_and_preamble_context`） | `test_pr31_neighbor_context_attach.py`（`chunk_index=2599/2600/2601` + `before_cursor_execute` 计数） | 超越 2,000 块上限仍 100% 命中，SQL 查询次数实测 `== 1` | PASS | 无 |
| PR31-AC03：Token 预算裁剪与已选中块去重 | `app/retrieval/citations.py`（`attach_neighbor_context_to_evidence_set`） | `test_pr31_neighbor_context_attach.py` | `max_context_tokens_per_hit=40` 严格裁剪；已入选主列表的相邻块不重复附着 | PASS | 无 |
| PR31-AC04：算子参数契约、同步兼容与异常优雅降级 | `app/components/retrieval.py`、`app/services/evidence/search.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr31_neighbor_context_attach.py tests/unit/test_stage5_retrieval_operators.py tests/unit/test_pr25_retrieval_mcp_perf.py tests/api/test_stage5_retrieval_parity_and_fallbacks.py tests/unit/test_architecture_constraints.py` | 4 个新参数编译全过、`neighbor_window=9` 触发 `40031` 拒绝；无回调同步调用兼容、DB 异常优雅降级；定向套件 74 passed + 联合门禁 120 passed，ruff/mypy/lint-imports/deptry 全绿 | PASS | 无 |

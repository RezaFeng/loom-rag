# PR36 MCP 三集合授权契约（T ⊆ C ⊆ A）与跨库自治召回单次全局精排架构

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.2、§3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §8、§10](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR08](PR08-evidence.md)、[PR12](PR12-integrations-operations.md)、[PR34](PR34-dify-retirement.md)、[PR35](PR35-rerank-integrity-window-and-deadline.md)

## Problem Statement

第四轮独立审计结合源码内存复现，证实当前 MCP 跨库与指定多库检索存在六项结构性缺陷：

1. **透传鉴权模式指定多库 Header 误拒 403**：当上游网关传递 `X-Authorized-KB-IDs: hr_kb,legal_kb` 而省略 `X-KB-ID` 时，`_parse_forwarded_tenant_scope` 默认将 `kb_id` 设为 `default` 并校验 `default in parsed_authorized`，在进入 MCP 路由前即误抛 `HTTP 403 / 40301`。
2. **MCP URL 指定多库在工具省略目标时静默丢库**：当连接携带 `?kb_ids=hr_kb,legal_kb` 且工具调用 `kb_search` 省略 `kb_ids` 时，`resolve_mcp_request_kb_scope` 将首项 `hr_kb` 设为默认库，`_resolve_target_kb_ids` 又只取默认库，导致 `legal_kb` 被静默丢弃而不报错。
3. **通配发现空集合隐式回退默认库且缺少有界上限截断**：当主体具备 `*` 授权且省略目标时，现行代码在发现结果为空时隐式回退 `[default_kb_id]`，且未在查询阶段执行 `LIMIT effective_limit + 1` 的有界扇出拦截与 `kb_list_kbs` 引导。
4. **N 库串行重复执行完整检索流水线**：`mcp_service.py` 通过循环对每个库串行调用完整 `execute_retrieval()`，造成相同查询被重复向量化 N 次、远端精排最多调用 N 次（且可能追加重试）、证据打包执行 N 次后再重拼压缩。
5. **跨库 DBSF 标准化制造不可消除的噪声放大与异构混排**：每个库各自按 $D_k(s) = \operatorname{clip}(\tfrac{1}{2} + \tfrac{s-\mu_k}{6\sigma_k}, 0, 1)$ 独立归一化。若无关库 B 的原始相似度仅为相关库 A 的正仿射变换 $s_B = a s_A + b\ (a>0)$，两库独立归一化分值完全一致，无关库强行抢占有限 TopK；同时单个库精排超时回退 DBSF 后，Cross-Encoder 分与 DBSF 分在同一结果集中直接混排。
6. **跨库并发会话与复合文档身份隐患**：单次调用内新建的 `asyncio.Lock` 无法保护跨并发任务共享的同一 `AsyncSession`（且内部回调含 `rollback()`）；修订宿主过滤集合 `surviving_host_uids` 仅以 `doc_uid` 为键，跨库出现同名 `doc_uid` 时发生碰撞误留修订。

## Solution

撤回“跨库公平交织”等治标方案，确立严格的三集合授权代数与跨库“库内自治召回 + 全局统一候选评估 + 最多一次全局精排 + 单次全局证据打包”应用用例：

1. **三集合授权代数（$T \subseteq C \subseteq A$）**：显式区分授权集合 $A$（由可信凭据或网关头确定）、连接限定集合 $C$（由 MCP URL `?kb_id=`/`?kb_ids=` 收窄）与工具目标集合 $T$（由当前工具参数确定）。修复省略 `X-KB-ID` 时的默认库定位与省略工具 `kb_ids` 时的全集合继承，拒绝一切非法/冲突/混用通配参数，对 `*` 执行有界发现（`LIMIT effective_limit + 1`，超限引导 `kb_list_kbs`，空集返回空结果），并保证输出对 `kb_ids` 输入排列顺序严格不变。
2. **统一跨库检索应用用例（`execute_multi_kb_retrieval`）**：放在只读证据服务层 `app/services/evidence/search.py`，MCP 仅负责协议解析与参数转换。单目标（$|T| = 1$）直达原生单库流水线；多目标（$|T| > 1$）按七阶段执行：短事务批量读 PG 快照后释放事务 $\rightarrow$ 按有效模型契约去重执行 $G \le |T|$ 次查询向量化 $\rightarrow$ 有界并发执行各库自治 Qdrant 召回（保留原始相似度）$\rightarrow$ 批量 PG 可见性门控、精排前过期构建重试与复合键 `(tenant_id, kb_id, doc_uid)` 库内政策扩展 $\rightarrow$ 全局可比基础预排序与单一全局送审选窗 $\rightarrow$ 在 `RequestDeadline` 与方案 B 准入下执行 `0` 或 `1` 次全局 Cross-Encoder 精排 $\rightarrow$ 最终授权与版本复核及单次全局 `evidence.pack`（硬卡 `<= 3500` Token、顺序重编 `[ref:c1..cK]`）。

## User Stories

1. 作为通过可信网关转发 `X-Authorized-KB-IDs: hr_kb,legal_kb`（省略 `X-KB-ID`）接入的上游智能体，我希望连接鉴权正常通过而非误报 `403`，并在调用 `kb_search` 省略 `kb_ids` 时同时检索已授权的 `hr_kb` 与 `legal_kb`。
2. 作为使用 `?kb_ids=hr_kb,legal_kb` 挂载 MCP 连接的编排应用，我希望在工具未显式传入 `kb_ids` 时检索全部连接限定库，而不是静默丢失除首个库之外的其他知识库。
3. 作为拥有通配 `*` 授权的管理员或智能体，我希望省略 `kb_ids` 时系统有界发现可检索库（不超过配置上限，协议上限 16），当库数为 0 时诚实返回空结果而非回退未授权默认库，当库数超限时返回明确错误并引导先调用 `kb_list_kbs`。
4. 作为多库检索用户，我希望当真答案 100% 位于 A 库而 B 库仅包含无关噪声文档时，最终 TopK 由 A 库的真实高相关证据占满，绝不被 B 库的库内 DBSF 标准化分数稀释或被按库强制配额抢占。
5. 作为混合配置多库（如 A 库走混合检索、B 库走纯词法或禁止正文外发远端精排）的知识库管理员，我希望系统尊重每个库的自治召回与数据外发边界，兼容组合下自动采用全局统一可比排序，冲突组合（一库强制远端精排、另一库禁止外发）明确拒绝执行。
6. 作为系统运维工程师，我希望跨 8 个共享同一 Embedding 模型的知识库执行 `kb_search` 时，仅发起 1 次查询向量化、至多 1 次全局精排与 1 次全局证据打包，且绝不在并发任务间共享同一个 SQLAlchemy `AsyncSession`。

## Implementation Decisions

1. **三集合授权代数与边界校验（`app/api/deps.py`、`app/api/v1/routes/mcp.py`、`app/services/mcp_service.py`）**：
   - **集合 $A$（授权集合）**：在 `_parse_forwarded_tenant_scope` 中区分调用方是否显式提供 `x_kb_id`。
     - 显式提供 `x_kb_id` 时，校验 `"*" in A or x_kb_id in A`，否则抛 `HTTP 403 / 40301`；
     - 省略 `x_kb_id` 且提供非空 `X-Authorized-KB-IDs` 时，不再用 `KB_DEFAULT_KB_ID` 触发误拒：若 `"*" in A` 或 `KB_DEFAULT_KB_ID in A` 则默认库取 `KB_DEFAULT_KB_ID`，否则按首声明顺序（或排序稳定首项）选取 `A` 中首个具体库作为单库默认定位 `kb_id`，同时完整保留 `authorized_kb_ids = A`。
   - **集合 $C$（连接限定集合，$C \subseteq A$）**：在 `resolve_mcp_request_kb_scope` 中返回结构化 `McpConnectionScope(default_kb_id, scoped_kb_ids, authorized_kb_ids, is_wildcard)`：
     - 同时传入非空 `?kb_id=` 与 `?kb_ids=` 且集合不一致、传入全空白参数（如 `?kb_ids= , `）、或混传 `*` 与具体库（如 `?kb_ids=*,hr_kb`）时，统一返回 `HTTP 400 / 40001`；
     - 非开发免权放开模式下，集合 $C$ 中任一具体库不在 $A$ 中时整次拒绝 `HTTP 403 / 40301`；
     - 连接显式指定多个具体库时，`scoped_kb_ids` 保留全部去重后的具体库列表。
   - **集合 $T$（工具目标集合，$T \subseteq C \subseteq A$）**：在 `kb_search` 与辅助解析函数中严格执行五类场景契约：
     - 参数校验：显式传入 `kb_ids=[]`、含空白元素、混传 `*` 与具体 ID 或元素数 `> 16` 抛出 `McpInvalidParamsError`（MCP `isError=true`）；任一目标不在 $C$（或 $A$）内时整次抛 `CustomException(403, custom_code=40301)`（映射为 MCP `isError=true` + `status_code=403`）；
     - 场景 ① 单库（$|T|=1$）：直接走原生单库 `execute_retrieval`；
     - 场景 ② 工具显式多库子集：校验全部归属 $C$ 后去重并规范化排序；
     - 场景 ③ 连接限定多库且工具省略 `kb_ids`：继承 $T = C$；若连接未另行收窄且 $A$ 为多具体库集合（不含 `*` 且无单库凭据绑定），继承 $T = A$（超限则引导 `kb_list_kbs`）；
     - 场景 ④ 通配 `*` 且省略目标：按 `effective_limit = min(16, cfg.MCP_WILDCARD_MAX_KBS)` 执行 `LIMIT effective_limit + 1` 有界发现；`0` 库直接返回空检索结果（删除 `discovered_ids or [default_kb_id]` 隐式回退）；超过 `effective_limit` 返回明确错误引导调用 `kb_list_kbs` 指定 `kb_ids`；
     - 排列不变性：将 $T$ 规范化为排序去重元组，确保 `kb_ids=["hr_kb", "legal_kb"]` 与 `kb_ids=["legal_kb", "hr_kb"]` 返回完全一致的结果集与排序。
2. **统一跨库检索七阶段架构（`app/services/evidence/search.py`）**：
   - 新增配置 `MCP_WILDCARD_MAX_KBS: int = 16` 与 `RETRIEVE_MULTI_KB_MAX_CONCURRENCY: int = 4`。
   - 新增应用用例 `execute_multi_kb_retrieval(...)`（并在 `app/services/evidence/__init__.py` 导出）：
     - **阶段 1（短 PG 批量读与策略兼容检查）**：在单次短只读查询中批量加载所有 `kb_id in T` 的 `KbBinding` 与 `KbRelease`，为每库构建不可变 `_KbRetrievalPlan`（含 `active_generation`、`release_code`、`vector_target`、`resolved_profile`、`compiled_pipeline`、`active_policies`、`allow_remote_rerank`、`require_remote_rerank`）。明确区分调用方“省略 `profile`”与“显式指定 `profile`”：显式指定在某库不存在时返回明确错误；若库 A 要求强制远端精排而库 B 禁止正文外发远端，返回不兼容计划错误；若所有库允许同一远端精排且调用方未指定 `lexical-fast`，启用全局一次精排；若任一库禁止远端精排且无库强制要求，全局跳过远端精排采用共同允许的基础排序。读取完毕即结束/回滚只读事务，禁止在后续并发阶段复用同一 `AsyncSession`。
     - **阶段 2（$G$ 次共享查询编码）**：按有效编码契约键 `(gateway_base_url, effective_embedding_model, embedding_dim, query_instruction, normalized_query)` 去重分组（优先尊重 `vector_target.model` 与索引代际契约），在统一的 `RequestDeadline` 下并发执行 $G \le |T|$ 次查询向量化。
     - **阶段 3（有界并发库内自治召回）**：将 `tag_filters`、`doc_year`、`std_code` 等条件尽可能下推至召回过滤；通过 `asyncio.Semaphore(RETRIEVE_MULTI_KB_MAX_CONCURRENCY)` 有界并发执行各库 Qdrant 召回，保留每条命中在归一化前的原始稠密相似度 `raw_dense_score` 与库内通道信号，并为所有候选打上来源 `kb_id` 标识。
     - **阶段 4（批量 PG 可见性门控、精排前过期构建重试与复合身份政策扩展）**：依次使用只读 PG 会话（绝不并发共享同一 `AsyncSession`）执行各库可见性门控、单次小集合 `must_not` 过期构建重试（完成于精排之前，避免重跑精排）、以及各库自治的 `hierarchy_ref_walk` 与 `amends_co_recall`。全链路使用复合键 `(tenant_id, kb_id, doc_uid)` 与 `(kb_id, chunk_uid)`，彻底消除跨库同名 `doc_uid` 在 `known_visibility_map` 与 `surviving_host_uids` 中的碰撞。
     - **阶段 5（全局可比基础预排序与单一全局选窗）**：
       - **禁止跨库比较库内 DBSF 分值**；
       - 计算跨库可比的全局基础分 $S_{\text{base}}(h)$：
         - 若所有参与库共享同一有效 Embedding 空间与距离度量（$G = 1$ 且有效查询稠密向量可用）：对全池候选的原始稠密相似度做**单次全池联合归一化**（跨库共享同一全局最小/最大或原始余弦刻度），并与基于统一分词器计算的全局词法交互分（短语命中 + 词元覆盖 + 有序二元组近邻 + 标题对齐）组合；
         - 若存在异构向量空间（$G > 1$）或混入纯词法库：保留各库自治语义召回带来的候选覆盖，对全池统一采用确定性全局词法交互分作为 $S_{\text{base}}(h)$，并在元信息记录 `ranking_mode="global_lexical_base"`；
       - 构造单一全局送审窗口 $W$（调用 `_select_rerank_window` 保障 `is_amendment` 全保与 `protected` 配额，并允许每个非空库至少有 `1` 条最高分候选进入*送审窗口* $W$ 接受全局评审；**最终 TopK 严禁按库强制配额分配**，若真答案全在 A 库则 A 库可占满 100% TopK）。
     - **阶段 6（`0` 或 `1` 次全局 Cross-Encoder 精排）**：在 `RequestDeadline` 与 PR35 方案 B 事前准入下最多调用一次远端 `rerank_cross_encoder`。成功时全池统一采用 Cross-Encoder 分（`ranking_mode="global_cross_encoder"`）；被事前拒入或远端失败时全池原子回退到 $S_{\text{base}}$，严禁混入单库 DBSF 分。
     - **阶段 7（最终授权/版本复核与单次全局证据打包）**：交付前再次核验有效构建与可见性快照，执行单次全局 `evidence.pack` 与 MCP `<= 3500` Token 裁剪，统一顺序生成 `[ref:c1..cK]`、携带 `kb_id` 的双层引用、复合键去重的 `amends_notices` 以及聚合 `facets`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `mcp_service.py` 中逐库循环串行调用 `execute_retrieval` 与事后按库内 `score` 拼接排序 | `app/services/evidence/search.py` 的 `execute_multi_kb_retrieval` | `app/services/mcp_service.py` | PR36 | 多库 `kb_search` 验证向量化次数 $G$、精排次数 $\le 1$、全局打包次数 `= 1` |
| `discovered_ids or [default_kb_id]` 通配空集隐式回退 | 空结果返回与 `LIMIT effective_limit + 1` 有界发现 | `app/services/mcp_service.py` | PR36 | 空租户 `*` 通配检索返回空命中且零查询 `default` 库 |
| 单键 `surviving_host_uids: set[str]`（仅 `doc_uid`） | 复合身份键 `set[tuple[str, str]]`（`(kb_id, doc_uid)`） | `app/services/mcp_service.py`、`app/services/evidence/search.py` | PR36 | 跨库同名 `doc_uid` 修订隔离反例通过 |

## Testing Decisions

新增 `tests/unit/test_pr36_mcp_scope_and_multi_kb.py` 并运行现有 MCP / 权限 / 证据回归，直接覆盖外部接口契约与第四轮审计全部必测反例：

1. **连接鉴权与三集合边界切面**：分别在 FastAPI 依赖层（HTTP 403/400）与 MCP 工具层（`isError=true` + 结构化错误码）测试 `X-Authorized-KB-IDs: hr_kb,legal_kb` 省略 `X-KB-ID`、`?kb_ids=hr_kb,legal_kb` 省略工具 `kb_ids`、冲突参数、空列表、混传 `*`、越权库、空通配发现、超过 16 库溢出引导 `kb_list_kbs`，以及 `kb_ids` 排列不变性。
2. **跨库数学排序与反噪声切面**：构造库 A 含 3 条强相关文档、库 B 含 5 条弱相关但分数呈正仿射变换 $s_B = a s_A + b$ 的噪声文档，验证无论有精排还是精排降级，库 A 均可占满 Top3（彻底消除 DBSF 噪声放大）。
3. **跨库资源效率与并发安全切面**：使用计数测试替身验证 4 个同模型库仅触发 `1` 次查询 embedding、`<= 1` 次远端 rerank、且零并发共用 `AsyncSession`；验证 2 个异构向量模型库触发 `2` 次 embedding 并在无精排时落入 `global_lexical_base`；验证一库强制远端精排、另一库禁止外发时明确报错。
4. **跨库复合身份与请求期变更切面**：构造库 A 与库 B 拥有相同 `doc_uid` 但仅库 B 含 `AMENDS` 修订单，验证过滤仅命中库 A 时不误带库 B 修订单；模拟请求期间发生版本切换或撤权，验证最终交付门控正确拦截。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR36-AC01 | ① 转发头 `X-Authorized-KB-IDs: hr_kb,legal_kb` 省略 `X-KB-ID`；② `?kb_ids=hr_kb,legal_kb` 且工具省略 `kb_ids`；③ 非法/冲突/越权参数 | ① 不误报 403 且检索两库；② 两库均被检索无静默丢库；③ 非法参数返回 `400`/参数错误，任一越权库整次返回 `403/40301` | `test_pr36_mcp_scope_and_multi_kb.py` 输出 |
| PR36-AC02 | `*` 通配授权省略目标：分别在 0 库、3 库、17 库租户执行 `kb_search`；并对比 `["a","b"]` 与 `["b","a"]` 排序 | 0 库返回空结果（不回退 `default`）；3 库全部检索；17 库触发 `LIMIT 17` 溢出报错并引导 `kb_list_kbs`；排列顺序改变时结果与顺序完全一致 | `test_pr36_mcp_scope_and_multi_kb.py` 输出 |
| PR36-AC03 | 4 个同模型库跨库检索（库 A 全真答案，库 B 正仿射噪声），分别测试精排成功与精排拒入/失败 | embedding 调用 `= 1`，rerank 调用 `<= 1`，全局打包 `= 1`；库 A 占满全部 TopK，零混排 DBSF 与 Cross-Encoder 分数 | `test_pr36_mcp_scope_and_multi_kb.py` 输出 |
| PR36-AC04 | ① 异构向量模型库 + 禁外发库组合；② 强制远端精排库 + 禁外发库冲突组合；③ 跨库同名 `doc_uid` 修订碰撞；④ 并发会话守卫 | ① 异构按 $G$ 次编码、禁外发走 `global_lexical_base`；② 冲突组合明确拒绝；③ 复合键 `(tenant_id, kb_id, doc_uid)` 零串库；④ 零共享并发 `AsyncSession` 调用 | `test_pr36_mcp_scope_and_multi_kb.py` 输出 |
| PR36-AC05 | 运行 `ruff`、`lint-imports`、`deptry`、`mypy` 与 MCP/检索/权限全量相关测试 | 全部静态检查与回归全绿，无任何 Dify/450ms 回流 | 命令行汇总输出 |

## Out of Scope

- 为不同 Embedding 模型训练在线分数校准模型或跨集合离线统一语料 IDF 索引表；
- 修改 MCP 既有 6 个工具名称或新增除 `kb_search` 之外的跨库写操作工具；
- 修改单库检索流水线的默认召回算子拓扑。

## Further Notes

- **异构向量空间边界声明**：当多库采用不同 Embedding 模型且远端精排不可用或被禁止时，系统明确采用共同的本地词法与交互打分作为 `global_lexical_base`（保留各库语义召回覆盖），并在 `_meta` 记录真实 `ranking_mode` 与降级原因，不伪称跨模型稠密余弦分可直接比较。
- **零数据库迁移**：本 PR 不改动 PG 表结构或 Alembic revision。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（PR36 提交 `c75d0fb` -> 审计整改 `5681597`，整分支减法收口 `8a106a5` / `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**，已闭环 2 P0 + 2 P1 + 1 P2）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR36-AC01 | `app/api/deps.py`、`app/api/v1/routes/mcp.py`、`app/services/mcp_service.py` | `.venv/bin/pytest -q --tb=short tests/unit/test_pr36_mcp_scope_and_multi_kb.py tests/unit/test_stage10_mcp_sdk.py tests/api/test_stage7_mcp.py`（`ec31223`） | 省略 `X-KB-ID` 不误报 403；`?kb_ids=a,b` 省略工具目标完整继承不丢库；冲突/空白/空列表/混 `*`/越权（含非通配 `?kb_id=*`）全拦截 | PASS | 无缺口 |
| PR36-AC02 | `app/services/catalog/service.py`（`discover_tenant_kb_ids_bounded`）、`app/services/mcp_service.py` | `test_pr36_mcp_scope_and_multi_kb.py`（`ec31223`） | 0 库返回空（零回退 `default`）；3 库全检索；17 库触发 `LIMIT 17` 报错引导 `kb_list_kbs`；3 种 `kb_ids` 排列输出完全一致 | PASS | 无缺口 |
| PR36-AC03 | `app/services/evidence/search.py`（`execute_multi_kb_retrieval`）、`app/retrieval/rerank_multihop.py`（`preserve_kb_diversity`）、`app/retrieval/citations.py` | `test_pr36_mcp_scope_and_multi_kb.py`（`ec31223`） | 4 同模型库 `embed=1, rerank<=1, pack=1`；正仿射噪声与负余弦噪声（`d_global=0.0` 保护 IIA）下真答案库占满 100% TopK，零混排 DBSF | PASS | 无缺口 |
| PR36-AC04 | `app/services/evidence/search.py`（单/多库共享 `_compile_kb_retrieve_plan`、`_verify_live_principal_authorization`）、`app/profiles/policies.py` | `test_pr36_mcp_scope_and_multi_kb.py`（`ec31223`） | 异构 `embed=2` + `global_lexical_base`；单库与多库禁外发零 `/v1/rerank` 外发；冲突计划报 `400/40024`；复合键 `(tenant_id, kb_id, doc_uid)` 零串库；中途部分撤权原子拒收零本体泄漏；并发会话重入探针 `max_concurrent_db_calls == 1` | PASS | 无缺口 |
| PR36-AC05 | `tests/unit/test_cutover.py`、全套静态门禁与 MCP/检索回归 | 5 项静态门禁 + 21 文件集成 pytest（`ec31223`） | `_resolve_target_kb_ids`、`surviving_host_uids` 已登记 `RETIRED` 拦截；静态门禁全 `0`，集成测试 290/290 全绿 | PASS | 真实 PG19 并发连接池压测需在容器环境另行验证 |

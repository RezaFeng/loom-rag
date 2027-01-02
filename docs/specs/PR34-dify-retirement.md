# PR34 Dify 兼容协议、控制台调试入口与测试夹具彻底退役

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.3](../DOMAIN_CONTRACTS.md) · [总体架构 §10](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR08](PR08-evidence.md)、[PR12](PR12-integrations-operations.md)、[PR23](PR23-qdrant-single-engine-cutover.md) 与基线 `cea7b0b`

## Problem Statement

当前仓库在开放接入层同时维护标准 REST（`/v1/retrieve`）、无状态 MCP Streamable HTTP（`/mcp` 与 `/v1/mcp`）以及历史遗留的 Dify 外部知识库兼容协议（`POST /v1/dify/retrieval`）。该兼容路径带来三项持续维护成本与架构摩擦：

1. **协议与分值语义耦合**：`execute_dify_retrieval` 是当前生产代码中唯一消费外部 `score_threshold` 并强制将原始分数单调缩放至 `[0.0, 1.0]` 的检索入口。该兼容契约制约精排原生单调分数（Cross-Encoder logit / sigmoid）与后续跨库全局排序演进。
2. **双形态元数据过滤与冗余维护面**：Dify 专用的 `metadata_condition` 求值链、4 个 Pydantic Schema、独立路由、前端控制台联调按钮与示例卡片，以及跨 11 个测试文件与协议夹具的重复断言，持续拉高每次检索契约变更的维护成本。
3. **产品方向已明确收敛**：上游编排已确立统一采用标准 REST 与 MCP 原生协议，不再兼容 Dify 外部知识库接口。按仓库干净切口原则，必须彻底移除所有 Dify 生产代码、控制台入口、专用夹具与旧契约描述，同时无损保留原测试守护的授权隔离、凭证吊销、历史版本门控与标签过滤断言。

## Solution

采用一次性干净切口（零兼容别名、零转发路由、零测试专用生产补丁），彻底退役 Dify 外部知识库兼容协议：

1. **后端路由、契约与用例彻底删除**：删除 `POST /v1/dify/retrieval` 独立路由及其注册，删除全部 Dify Pydantic 契约模型，删除 `execute_dify_retrieval` 与仅服务于 Dify 的分值归一化及元数据条件求值辅助函数；保留仍由 MCP 使用的 `index_citations_by_ref_id`。
2. **前端控制台清理与构建产物更新**：移除 `web/src/` 中的 Dify API 调用、检索测试页 Dify 协议校验按钮与状态提示、开放接入页 Dify 地址/示例卡片与文案、演示凭证中的 Dify 名称，更新前端单测并重新构建受版本管理的 `web/dist`。
3. **测试反例无损迁移与退役门禁固化**：将原由 Dify 用例承载的授权隔离、跨库 `403/40301` 拦截、凭证吊销 `401/40101`、换版失败保活 v1、以及 `service_token` / `gateway_hmac` 鉴权反例等价迁移至 REST `/v1/retrieve` 与 MCP `kb_search`；移除纯 Dify 协议样例与纯 Dify 元数据算子单测；将全部退役符号与 `"/v1/dify/retrieval"` 字面量注册至 `tests/unit/test_cutover.py` 防回流。
4. **权威文档与契约同步修订**：同步更新仓库根指引、产品边界、架构文档、领域契约、流水线设计、重构计划与多进程运行清单中的现行开放协议清单（收敛为 REST、MCP 与内置控制台）。

## User Stories

1. 作为平台架构师，我希望代码库彻底移除 Dify 兼容路由、Schema、分值归一化与元数据求值分支，以便检索域和精排链路不再背负外部 `[0.0, 1.0]` 阈值兼容负担。
2. 作为上游智能体研发工程师，我希望开放协议文档与 OpenAPI 声明仅暴露正式维护的 REST 与 MCP 接口，并在请求已退役的 `/v1/dify/retrieval` 时获得明确的 `404` 响应，以便及时识别破坏性下线并迁移到正式入口。
3. 作为控制台操作员，我希望在检索测试页和开放接入页只看到正式支持的 REST 与 MCP 调试能力及配置示例，避免点击已失效的 Dify 联调按钮产生误导。
4. 作为质量保障工程师，我希望 Dify 退役过程中所有跨库授权隔离、凭证吊销、历史版本门控和 Qdrant 读路径校验的独立反例均在 REST 与 MCP 入口以同等强度保留，不因删旧代码而削弱安全与一致性覆盖。
5. 作为代码审计者，我希望自动化退役门禁能够静态拦截任何重新引入 Dify 符号或 `/v1/dify/retrieval` 路由字面量的改动，防止兼容补丁回流。

## Implementation Decisions

1. **后端接口、Schema 与证据服务清理**：
   - 删除 Dify 独立路由模块并解除其在 v1 汇总路由中的挂载；OpenAPI 声明中不再包含 `/v1/dify/retrieval` 与 `Dify 兼容协议` 标签。
   - 从检索契约模块中删除 `DifyRetrievalSettingIn`、`DifyRetrievalIn`、`DifyRecordOut` 与 `DifyRetrievalOut`。
   - 从只读证据检索服务模块中删除 `execute_dify_retrieval`、`_normalize_dify_scores`、`_tag_value_matches`、`_evaluate_dify_field_operator` 与 `_matches_dify_metadata_condition`，并从证据服务包导出清单移除 `execute_dify_retrieval`。确认 `index_citations_by_ref_id` 仍由 MCP 工具使用，予以保留。
   - 保持无数据库表或 Alembic 迁移变更（核实 Dify 路径为纯协议适配层，不拥有任何 PG 表）。
2. **前端控制台与构建产物收敛**：
   - 移除前端 API 客户端中的 `difyRetrieve` 方法。
   - 移除检索测试页中的 `difySummary` 状态、`runDifyCheck` 处理逻辑及“校验 Dify 协议”按钮。
   - 移除开放接入页中的 `difySnippet`、`/v1/dify/retrieval` 入口卡片、请求示例和文案中的 Dify 字样，调整导航与页签文案为 `REST 接入`。
   - 将演示数据与前端集成测试中的 Dify 凭证示例名替换为中性业务名称（如 `外部编排平台接入` / `生产智能体接入`），确保所有前端单测、类型检查、Lint 与构建全绿，并提交同步重编的 `web/dist`。
3. **测试反例迁移与协议样例修订**：
   - 从基线协议样例集中删除 `13_dify_retrieval_200` 场景并同步更新加载器说明。
   - 删除仅验证 Dify 专属协议行为的用例（Dify 分值 `[0.0, 1.0]` 归一化、Dify `metadata_condition` 比较算子、`DifyRetrievalIn`/`Out` Schema 校验）。
   - 逐一检查并保留所有跨协议安全与一致性测试中的业务保护断言：多租户与跨库 `403/40301` 拦截、吊销主体凭证后立即 `401/40101`、`service_token` 与 `gateway_hmac` 鉴权强制生效、v2 换版失败期间 v1 保持可读、以及 Qdrant 单引擎检索与 AMENDS 置顶均在 REST `/v1/retrieve` 与 MCP `kb_search` 上完整断言。
4. **退役门禁防回流**：
   - 将 `dify_retrieval`、`execute_dify_retrieval`、`_normalize_dify_scores`、`_tag_value_matches`、`_evaluate_dify_field_operator`、`_matches_dify_metadata_condition`、`DifyRetrievalSettingIn`、`DifyRetrievalIn`、`DifyRecordOut`、`DifyRetrievalOut` 加入退役检查集合 `RETIRED`。
   - 在源码字符串字面量门禁中新增对 `"/v1/dify/retrieval"` 的拦截，禁止 `app/` 中再次出现该路径。
5. **权威文档同步**：
   - 修订现行权威文档（仓库开发指引、产品文档、总体架构、领域契约、流水线设计、重构计划、多进程运行清单）中的开放协议列表，明确外部入口为 REST（`/v1/*`）、MCP（`/mcp` 与 `/v1/mcp`）与内置控制台（`/console/`），并在领域契约 §3.3 注明 Dify 兼容协议已于 PR34 破坏性退役及调用方迁移至 `/v1/retrieve` 或 MCP `kb_search` 的策略。历史已交付规格（PR01–PR27）保持历史档案原貌不改写历史证据。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `POST /v1/dify/retrieval` 与 `dify_retrieval` 路由模块 | `POST /v1/retrieve`（REST）与 MCP `kb_search` | `app/api/v1/router.py`、外部 Dify 调用方（破坏性下线，迁移至 REST/MCP） | PR34 | 路由文件删除、OpenAPI 零匹配、请求返回 `404`、`test_cutover.py` 拦截 |
| `DifyRetrievalSettingIn`、`DifyRetrievalIn`、`DifyRecordOut`、`DifyRetrievalOut` | `RetrieveIn` / `RetrieveOut` 与 `McpSearchArgs` | `app/schemas/retrieval.py`、`tests/unit/test_pr01_domain_contracts_and_baseline.py` | PR34 | `test_cutover.py` `RETIRED` 注册防回流；全仓源码与测试零引用 |
| `execute_dify_retrieval`、`_normalize_dify_scores`、`_tag_value_matches`、`_evaluate_dify_field_operator`、`_matches_dify_metadata_condition` | `execute_retrieval` 与统一跨库检索用例（PR36） | `app/services/evidence/search.py`、`app/services/evidence/__init__.py` | PR34 | `test_cutover.py` `RETIRED` 注册防回流；`index_citations_by_ref_id` 保留且 MCP 正常 |
| 前端 `kbApi.difyRetrieve`、检索测试页 Dify 校验按钮、开放接入页 Dify 卡片与演示文案 | 检索测试页标准 `/v1/retrieve` 与开放接入页 REST/MCP 配置 | `web/src/lib/api-client.ts`、`RetrievalPage.tsx`、`IntegrationsPage.tsx`、`App.tsx`、`demo-data.ts`、`web/tests/`、`web/dist` | PR34 | `rg -i dify web/src web/tests` 零命中；`pnpm test`/`typecheck`/`lint`/`build` 全绿 |
| 协议样例 `13_dify_retrieval_200` 与纯 Dify 测试断言 | REST `/v1/retrieve` 与 MCP `kb_search` 样例与反例 | `tests/fixtures/pr01_baseline/protocol_examples.json` 及 11 个单测/API/集成测试文件 | PR34 | `rg -i dify app tests` 零生产与运行测试残留（仅保留退役门禁字面量） |

## Testing Decisions

测试聚焦于外部可见协议行为、零残留门禁与安全反例等效性：

1. **退役与架构门禁切面**：在 `tests/unit/test_cutover.py` 验证所有退役符号与 `/v1/dify/retrieval` 字面量在 `app/` 零残留，并补充临时恢复旧符号时被静态门禁拦截的反例；同步运行 `tests/unit/test_architecture_constraints.py` 验证分层与依赖约束无损。
2. **协议与安全反例切面**：通过 FastAPI `TestClient` 回放迁移后的 `test_pr01_domain_contracts_and_baseline.py`、`test_stage3_rag_closed_loop.py`、`test_stage5_retrieval_parity_and_fallbacks.py`、`test_codex_audit_regressions.py`、`test_carbon_audit_fixes.py`、`test_pr23_qdrant_single_engine.py`、`test_codex_reaudit_fixes.py`、`test_console_dynamic_endpoints.py`，验证 `POST /v1/dify/retrieval` 返回 `404` 且 REST/MCP 授权、吊销、版本隔离与标签过滤全部通过。
3. **前端行为与产物切面**：在 `web/` 下运行 `pnpm test`、`pnpm typecheck`、`pnpm lint` 与 `pnpm build`，验证开放接入页与检索测试页无 Dify 残留且构建产物与源码一致。
4. **测试先例**：参照 PR14 退役 `kb_doc_chunks` 与 PR25 退役 `recall.anchor` 的 `test_cutover.py` 门禁写法与阶段回归迁移方式。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR34-AC01 | 向应用发送 `POST /v1/dify/retrieval` 并检查 `/openapi.json` | 端点返回 `404`，OpenAPI 路径与 schema 中零 Dify 条目；REST `/v1/retrieve` 与 MCP `/mcp` 保持正常 | API 回归输出与 OpenAPI 校验 |
| PR34-AC02 | 全仓检索 `dify` 并运行 `tests/unit/test_cutover.py`（含恢复旧符号反例） | `app/`、`web/src/`、`web/tests/`、运行中测试文件（除退役门禁清单自身）及现行权威契约零 Dify 残留；恢复任一退役符号被门禁拦截 | `rg` 输出与 `test_cutover.py` 结果 |
| PR34-AC03 | 执行迁移后的授权隔离、跨库 `403/40301`、吊销 `401/40101`、`service_token`/`gateway_hmac`、换版保活 v1 与 Qdrant 检索测试 | 全部业务安全与版本断言在 REST 与 MCP 入口以同等强度通过，无删减条件或跳过用例 | 定向 `pytest` 输出 |
| PR34-AC04 | 在 `web/` 执行 `pnpm test`、`pnpm typecheck`、`pnpm lint`、`pnpm build` | 全部前端检查与构建通过，`web/dist` 与源码同步更新且不包含 `/v1/dify/retrieval` | `pnpm` 命令输出与 `rg` 检查 |
| PR34-AC05 | 执行 `ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app` 与文档相对链接核查 | 全部静态门禁退出码 `0`，修订后的权威文档相对链接全部有效 | 静态门禁汇总输出 |

## Out of Scope

- 修改 REST `/v1/retrieve` 的响应字段结构或新增通用布尔查询 DSL；
- 重构精排超时预算或 MCP 跨库多库召回架构（分别由 PR35 与 PR36 交付）；
- 改写历史已完成规格（PR01–PR27）中的历史交付证据记录。

## Further Notes

- **破坏性变更与迁移说明**：PR34 属于外部协议破坏性变更，下线 `POST /v1/dify/retrieval`。原接入方应迁移至标准 `POST /v1/retrieve`（支持 `tag_filters`、`profile`、`top_k`、`include_abolished` 与双层引用）或无状态 MCP Streamable HTTP（`/mcp` 的 `kb_search`、`kb_read`、`kb_query_table`、`kb_list_kbs`）。
- **零数据库迁移**：本 PR 不改动任何 PG 表或 Alembic revision。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（规格基线 `5dbf4db`，PR34 提交 `3408ac4`，整分支收口 `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR34-AC01 | `app/api/v1/router.py`（已删 `routes/dify.py`）、`app/schemas/retrieval.py`、`app/services/evidence/search.py`、`tests/unit/test_cutover.py` | `.venv/bin/pytest -q --tb=short tests/unit/test_cutover.py tests/api/test_stage5_retrieval_parity_and_fallbacks.py`（`ec31223`） | `POST /v1/dify/retrieval` 实测返回 `404`，`/openapi.json` 路径/Schema/Tags 零 Dify 条目；`/v1/retrieve` 与 `/mcp` 返回 `200` | PASS | 无缺口 |
| PR34-AC02 | `tests/unit/test_cutover.py`、权威文档 8 份 | `rg -i 'dify\|retrieval_setting\|knowledge_id\|metadata_condition\|score_threshold' app web/src web/tests` + `tests/unit/test_cutover.py`（`ec31223`） | `app/`、`web/src/`、`web/tests/`、`web/dist/` 零残留；10 退役符号 + 2 路径字面量回流反例全部被 `test_cutover.py` 拦截 | PASS | 无缺口 |
| PR34-AC03 | 12 份迁移后的单测/API/集成测试文件 | 集成 21 文件 pytest（`ec31223`，含 `test_pr01`、`test_stage3`、`test_stage5`、`test_codex_audit_regressions`、`test_carbon_audit_fixes`、`test_codex_reaudit_fixes`、`test_pr23`、`test_console_dynamic_endpoints`）+ 集成测试 `--collect-only` | 290/290 全部通过（`test_pr23` 复跑 `7 passed`）；3 份外部容器集成测试收集 `11 tests collected` | PASS | 真实 PG19/RustFS/Qdrant 多容器集成回放（`tests/integration/test_pr08..13_*.py`）需在 Docker 集成环境另行复演 |
| PR34-AC04 | `web/src/lib/api-client.ts`、`RetrievalPage.tsx`、`IntegrationsPage.tsx`、`App.tsx`、`demo-data.ts`、`web/tests/pr12-integrations-console.test.tsx`、`web/dist/` | `pnpm install --frozen-lockfile --prefer-offline && NODE_OPTIONS="--no-experimental-webstorage" pnpm test && pnpm typecheck && pnpm lint && pnpm build`（`3408ac4`） | `pnpm test` 10 文件 50/50 通过（含 `PR34-FE-01`）；`typecheck`/`lint`/`build` 全绿；`web/dist` 零 `/v1/dify/retrieval` 残留 | PASS | 无缺口 |
| PR34-AC05 | 全仓静态门禁与修订文档 | `.venv/bin/ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app` + 10 份文档 164 条相对链接校验（`ec31223`） | 5 项静态门禁全部退出码 `0`（`lint-imports` 8/8、`mypy` 173 文件 0 错、`deptry` 174 文件 0 问题）；相对链接 `broken=0` | PASS | 无缺口 |

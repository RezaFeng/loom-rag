# PR24 零硬编码业务标签分类、受控词库闭环与智能体分面发现

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §5、§7、§10](../ARCHITECTURE.md) · [本体设计](../ONTOLOGY.md) · 前置 [PR11](PR11-governance.md)、[PR23](PR23-qdrant-single-engine-cutover.md)

## Problem Statement

当前文档自动打标与查询分析逻辑中仍残留面向 IT 软件行业的硬编码规则与有限标准前缀清单，导致交付电网、能源、制造、医疗或政企客户时无法做到零改代码适配。同时，企业知识库内天然混存安全规程、技术标准、试验报告、运行周报与汇报材料等多种文档：若在检索底座写死“规程固定加权防周报淹没”，反而会在用户明确排查上周周报或试验异常时产生错误偏斜；真正的业务范围选择应交由上游对话智能体（如 Loom）结合意图识别完成。但目前上游智能体无法通过 `kb_list_kbs` 得知目标库配置了哪些分类标签，现有扁平 AND 过滤也无法表达“文档类型属于安全规程或技术标准，且专业域属于变电”这类组合筛选，且专业同义词缺少批量词包导入导出及从文档术语章节、表头低成本沉淀的行业中立闭环。

## Solution

将 RAG-Pro 源码彻底收口为 **100% 行业中立底座**，把业务文档分类标签与专业同义词全部收敛为知识库级数据库配置与外部 YAML/CSV 数据包资产，辅以不阻塞发布的通用结构候选抽词与 `Spec-Diff Veto` 审核护栏；保持检索排序中立（零硬编码文档类别提权/降权），同时通过既有 `kb_list_kbs` 向上游智能体暴露有界“馆藏标签地图”、将标签过滤升级为**同维度多值 OR / 跨维度 AND** 布尔语义并持续返回真实 `facets` 分布，让上游智能体自主完成意图路由、范围收窄与多轮追问。

## User Stories

1. 作为平台交付工程师，我希望同一套离线镜像与零行业硬编码代码库可直接交付电网、石化、制造、医疗或金融客户，以便免除行业定制代码分支的维护负担。
2. 作为知识库管理员，我希望在尚未导入任何行业词包的新建知识库上传非 IT 文档时，系统仅保留显式标签与通用文号/年份结构属性，绝不臆造写死的 IT 标签，以便保持分类数据干净可信。
3. 作为检索用户，我希望无论文档使用国标、电力行标、企业标准、医药行标、国际标准还是机关/企业红头发文字号，都能通过统一文号锚点精确命中对应条款，以便跨行业开箱即用。
4. 作为知识库管理员，我希望通过 YAML 或 CSV 一次性幂等导入或导出知识库的分类标签维度树与专业同义词表，并在校验失败时看到逐行原因且整批回滚，以便低成本初始化与迁移词库。
5. 作为租户管理员，我希望维护租户级公共基础分类模板供下属知识库只读继承，同时允许单库按需覆盖且各知识库与跨租户严格隔离，以便兼顾集团统一口径与部门差异化。
6. 作为资料员，我希望在线修改单篇文档标签或归并标准标签别名后秒级在检索过滤中生效，无需重新解析原件或重算向量，且外部向量同步抖动时不泄露旧标签范围，以便高效治理存量资料。
7. 作为知识库管理员，我希望上传包含《术语和定义》《符号与缩略语》章节、文内括号简称或结构化表头的文档后，后台自动抽取候选同义词进入待审池而不拖慢文档发布，以便降低人工录入成本。
8. 作为领域审核员，我希望系统自动拦截电压等级、机组编号、数值单位或正反动作不同的危险同义词合并，且我驳回过的错词在文档换版后不再重复弹出，以便防止专业术语污染。
9. 作为检索用户，我希望同义词审核转正后无需重建索引即在查询期生效并附带权威术语释义，以便用现场简称也能稳定找回规范条款。
10. 作为上游智能体（如 Loom），我希望在路由前调用既有 `kb_list_kbs` 即可感知各授权知识库有哪些标签维度与高频分类计数，且大词表下输出受严格 Token 上限保护，以便精准规划检索策略。
11. 作为上游智能体，当我识别用户询问安全红线或技术标准时，我希望下发“安全规程或技术标准且专业域为变电”的布尔标签过滤，以便精准隔离周报与汇报材料噪声。
12. 作为上游智能体，当我识别用户询问近期周报异常或试验报告数据时，我希望按报告类标签过滤或直接检索，且底层不因写死规程加权而压制报告命中，以便准确回答运行态势类问题。
13. 作为上游智能体，当用户提问模糊时，我希望先做无过滤检索并依据返回的命中 `facets` 分布按类别归纳证据或发起澄清追问，以便自然引导多轮业务定位。
14. 作为安全管理员，我希望词包导入、标签编辑与同义词转正严格受管理权限与租户作用域控制并记录审计，只读检索凭证一律拒绝篡改，以便保障知识治理安全。

## Implementation Decisions

1. **源码零行业硬编码与通用文号语法识别**：彻底删除文档打标模块与查询分析模块中写死的 IT 行业规则表、默认行业兜底枚举、有限标准前缀枚举及文档类别静态触发词；检索融合与排序层移除一切基于特定文档类别的固定静态加权或降权偏置。标准文号与发文字号识别改为跨行业通用结构模式，统一覆盖字母编号型标准（如 `GB/T`、`DL/T`、`Q/GDW`、`SH/T`、`YY/T`、`ISO/IEC` 等）与中文红头发文字号（如 `××〔2025〕×号`），并可与当前知识库已登记系列前缀协同复核。
2. **数据库驱动的可配置标签体系与模板继承**：由 `vocabulary` 域在既有 `kb_concepts` 上统一管理每个知识库的标签维度、规范名、受控别名、业务说明、可选离线匹配提示词与审核状态。写操作严格按 `(tenant_id, kb_id)` 隔离；知识库可显式声明只读继承同租户公共模板库，读取时按“本库同名覆盖公共库”合并且单库修改绝不反向影响公共模板。文档入库打标按三级确定性顺序执行：调用方显式标签 → 通用结构提取属性（年份/文号） → 读取当前库生效标签池进行有界骨架约束归类（保留同模板哈希缓存；无大模型时仅按库内规范名、别名与提示词做确定性匹配；标签池为空时安全不产出业务分类标签）。
3. **免重解析改标同步与一致性格栅**：修改单篇文档标签或归并标准标签时，在同一 PG 短事务内更新文档/词库权威状态、更新 `publication` 所属的 `kb_chunk_evidences` 标签分面并追加事务 Outbox，事务外经 `HybridVectorStore.update_tags` 原地刷新活跃构建的 Payload 标签，严禁触发原件重解析与向量重算。即便外部向量写入短暂抖动，在线检索的 PG 二次可见性门控即刻按新标签生效杜绝越界，Outbox 按退避策略重试直至两端一致。
4. **外部词包导入导出与非阻塞通用结构抽词闭环**：在管理 API 提供幂等、原子事务校验的 YAML/CSV 词包批量导入（`POST /v1/lexicon/packages/import`）与导出（`GET /v1/lexicon/packages/export`）；若批次含格式错误或违反 `Spec-Diff Veto` 护栏，整批事务回滚并逐行返回拒绝原因。行业示例词包仅作为外围可选参考资产存放在仓库示例目录，应用主代码零默认加载或静态引用。文档发布 `ACTIVE` 后由 P2 低优异步任务扫描跨行业通用结构（术语定义/缩略语章节、正文括号简称模式、结构化表格表头别名）抽取候选同义词，失败或延迟严禁阻塞文档发布；候选词强制经过 `Spec-Diff Veto`（阻断数值、单位、编号、相别、正反词差异）与负例指纹过滤后写入 `ADVISORY` 待审池，未转正前不影响默认在线检索（除非显式开启影子预览）；人工确认转正为 `ENFORCED` 后查询期即刻按衰减权重注入稀疏检索向量，并在结果中返回 `certified_terms` 释义；人工驳回词写入负例指纹，在文档换版后持续拦截不复发。
5. **智能体“馆藏标签地图”与布尔分面过滤契约**：严格维持 MCP 6 工具封顶不变，扩展既有 `kb_list_kbs` 返回每个授权知识库的有界 `taxonomy_summary`（仅统计当前有效且获授权文档，各维度按频次截断至 Top-N 并附溢出计数，受工具 Token 防爆预算约束），并配对提供 REST `GET /v1/lexicon/taxonomy`。将 REST `tag_filters` 与 MCP `kb_search(filters=...)` 升级为**同维度多值 OR、跨维度 AND** 布尔语义（例如 `["doc_type:安全规程", "doc_type:技术标准", "org_domain:变电"]` 等价于 `(doc_type IN [安全规程, 技术标准]) AND (org_domain == 变电)`）；单值过滤保持完全向后兼容，传入不存在的标签值严格返回 0 条命中（严禁静默丢弃过滤条件退化为全库检索）；过滤语义在向量引擎下推与 PG 在线门控两侧严格一致，且宽泛查询持续返回真实命中结果 `facets` 计数。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `app/documents/tagging.py` 中 `_DOC_TYPE_RULES`、`_ORG_DOMAIN_RULES`、`_AUDIENCE_RULES`、`_LIFECYCLE_PHASE_RULES`、`_TOPIC_DOMAIN_RULES` 与 `_DEFAULT_DIMENSION_FALLBACKS` IT 硬编码 | `vocabulary` 域 PG `kb_concepts` 知识库可配置标签池与动态骨架打标 | 文档打标、解析算子、入库与打标单测 | PR24 | 常量彻底删除；`app/` 扫描 IT 硬编码规则与词条零命中；空库及多行业词包回归通过 |
| `app/retrieval/query_ops.py` 中 `_KNOWN_PREFIXES` 与 `_DOC_TYPE_CUES` 硬编码常量 | 跨行业通用标准文号/发文字号语法提取 + 库级受控配置 | 查询分析模块、检索服务与单测 | PR24 | 常量彻底删除；多行业标准文号与红头发文字号通用回归通过 |
| 检索融合与排序层中基于硬编码文档类别的静态提权/降权分支 | 中立相关性排序 + 上游智能体基于 `taxonomy_summary` / `facets` 下发的显式布尔 `tag_filters` | 融合排序模块、证据检索服务与检索单测 | PR24 | 静态偏置分支清除；同库混装规程与周报的双向过滤及中立排序对照通过 |

## Testing Decisions

高质量验收测试只验证跨行业中立性、租户/库隔离、护栏拦截、不阻塞发布及布尔分面过滤等外部业务行为，严禁编写断言内部正则常量或私有匹配表的脆弱单测。全部验收复用仓库现有的 **3 个最高层外部切面**：
1. **业务网关、MCP 与控制台切面**：经 REST（`/v1/documents`、`/v1/retrieve`、`/v1/lexicon/packages/*`、`/v1/lexicon/taxonomy`）、MCP（`kb_list_kbs`、`kb_search`）与控制台【词库与标签】页面驱动完整上传、导入、审核、改标与检索闭环；
2. **隔离四件套与独立 Worker 切面**：基于 PR23 的真实 `PG19 + Redis 7 + RustFS + Qdrant v1.21.0 + Celery Worker`，构造多租户、多知识库、模板继承与 Outbox/P2 异步故障注入场景；
3. **架构写入权与退役门禁切面**：复用既有架构约束测试与退役门禁测试，校验硬编码清零、示例包零代码耦合以及 `vocabulary`/`publication`/`evidence` 域边界不被破坏。

测试先例沿用 PR01 双库授权隔离、PR08 证据统一门控、PR11 `vocabulary` 治理与 `Spec-Diff Veto` / `ADVISORY -> ENFORCED` 生命周期用例、PR12 MCP 6 工具契约用例、PR23 单引擎底座，以及既有架构与退役守卫套件。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR24-AC01 | 新建零配置空知识库（不导任何行业词包），上传含 `GB/T`、`DL/T`、`Q/GDW`、`SH/T`、`YY/T`、`ISO/IEC` 标准文号与红头发文字号的非 IT 文档，并经正常上传与 `/v1/retrieve` 查询 | 严禁自动臆造写死的 IT 行业标签；调用方显式标签与年份/文号结构属性准确保留；全部跨行业标准文号与红头发文字号均通过统一锚点精准命中 | 文档详情标签快照、各文号查询请求与命中结果 |
| PR24-AC02 | 租户 A 下建公共模板库、继承模板且本地覆盖并导入行业包 A 的库 1、导入行业包 B 的库 2，另建租户 B 库 3；分别测试隔离、改标免重解析同步，并在改标时注入 Qdrant 临时写入失败 | 继承生效且本地覆盖不污染模板库，同租户双库与跨租户 100% 隔离（越权导入/查询返回 `403`）；改标不触发重解析/重向量化；Qdrant 临时故障时 PG 门控即刻生效零旧标签越界，Outbox 重试后两端最终一致 | 多库对照查询、任务日志（零重解析）、Outbox 重试与最终同步证据 |
| PR24-AC03 | 经 `POST /v1/lexicon/packages/import` 与 `GET /v1/lexicon/packages/export` 依次测试：① 合法 YAML/CSV 导入；② 相同包重复导入；③ 含格式错行或 `Spec-Diff Veto` 冲突（`110kV` vs `220kV`、`#1主变` vs `#2主变`、`合闸` vs `分闸`）的批次；④ 导出并导入空白新库 | ① 正常建树建词；② 重复导入幂等零重复记录；③ 错误或违规批次整批原子回滚、零半截脏数据并逐行返回拒绝明细；④ 导出再导入还原完全一致的分类与同义词定义 | 导入导出响应、回滚前后数据库行数与逐行诊断日志 |
| PR24-AC04 | 上传含《术语和定义》章节、正文括号简称与表格表头的文档，对一组注入 P2 抽词任务慢/失败，对另一组混合合法简称与违规规格对；随后分别测试未审前检索、审核转正后检索、驳回后上传 v2 换版 | P2 抽词延迟或失败绝不阻塞文档 `ACTIVE` 发布与立即检索；合法候选入 `ADVISORY` 且未转正前不污染默认查询；转正 `ENFORCED` 后免重建索引即刻经稀疏路命中并下发 `certified_terms`；违规对被 `Spec-Diff Veto` 100% 拦截；驳回词写入负例指纹在 v2 换版后不再重复弹出 | 发布耗时日志、待审列表、拦截审计、转正前后检索对照与 v2 复抽结果 |
| PR24-AC05 | 准备含生效文档、已删文档与未授权库的多库环境，并在某库写入超过 200 个跨维度标签；分别调用 MCP `kb_list_kbs` 与 REST `GET /v1/lexicon/taxonomy` | MCP 工具总数仍严格不超过 6 个；`taxonomy_summary` 仅计入当前有效且获授权文档（已删/废止/未授权库零泄露）；超高基数标签按维度确定性截断至 Top-N 并附溢出计数，总输出严格低于工具 Token 防爆上限 | MCP 工具列表声明、响应体大小、截断与权限对照核验 |
| PR24-AC06 | 单库混装 5 篇规程类与 50 篇周报/试验报告类（含重叠业务关键词），经 MCP `kb_search` 与 REST `/v1/retrieve` 依次执行：① 组合过滤 `["doc_type:安全规程", "doc_type:技术标准", "org_domain:变电"]`；② 过滤 `["doc_type:运行周报", "doc_type:试验报告"]`；③ 单值过滤与不存在的标签值过滤；④ 无过滤宽泛检索 | ① 严格按同维度 OR、跨维度 AND 执行，零报告混入；② 仅返回报告且不被硬编码规程权重压制；③ 单值向后兼容，不存在的标签严格返回 0 命中（绝不静默丢弃过滤）；④ 宽泛检索按中立相关性排序并准确返回多维 `facets` 分布 | 四组请求响应、命中文档清单与 `facets` 计数核对 |
| PR24-AC07 | 运行退役检查套件、架构约束守卫与权限反例（以只读检索凭证尝试导入词包、改标或审批同义词） | 源码中所有 IT 硬编码常量、有限前缀表与静态类别偏置清零；外部示例词包目录零运行期代码耦合；越权写词库全部返回 `403` 并落审计日志 | 退役测试输出、静态扫描结果与 403 审计记录 |

## Out of Scope

- 多轮对话记忆、用户意图识别模型、自动查询改写策略或澄清追问编排（全部归属上游智能体平台如 Loom，RAG-Pro 只提供确定性的标签体系、标签地图与分面过滤）；
- 绕过人工审核或绕过 `Spec-Diff Veto` 将自动抽取的候选同义词直接静默升为 `ENFORCED`；
- 面向单一特定行业的内置静态代码逻辑或默认打包入运行镜像的私有客户词典。

## Further Notes

- **外部协议兼容性**：`tag_filters` 沿用字符串数组线缆格式（`["dimension:value", ...]`），既有单值过滤调用方零破坏升级；OpenAPI 与 MCP 工具参数描述同步明确“同维度多值 OR、跨维度 AND”语义与空命中行为。
- **示例词包治理**：外部行业参考模板（如通用企业、电力运维示例包）仅作为可选参考数据存放于示例目录，由实施人员按客户业务审查裁剪后经标准导入接口载入。
- **后续闭环衔接**：上游智能体记录的零命中查询与人工纠偏审计单（见 [本体设计](../ONTOLOGY.md) §4.2）后续可直接接入本 PR 建立的 `ADVISORY -> ENFORCED` 待审词库与 `Spec-Diff Veto` 护栏。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR24-AC01 | `app/documents/tagging.py`、`app/documents/window_runner.py`、`app/documents/chunker.py`、`app/utils/doc_code_parser.py`、`app/profiles/policies.py`、`app/retrieval/query_ops.py`、`app/services/evidence/search.py` | 离线 API 套件：`uv run pytest -q --tb=short tests/api/test_pr24_configurable_taxonomy.py tests/api/test_stage6_tagging_lexicon_webhook.py`；真实四件套集成：`KB_RUN_REAL_INTEGRATION=1 ... uv run pytest -q --tb=short tests/integration/test_pr24_configurable_taxonomy.py`（PG19 + Redis 7.4 + RustFS + Qdrant `v1.21.0`） | 空白库入库返回零臆造 IT 标签；自定义标签导入后全链路仅在受控标签池内打标；通用文号解析正确识别 `GB/T`、`DL/T`、`Q/GDW`、`SH/T`、`YY/T`、`ISO/IEC`、`CORP-SEC` 与红头发文字号 `国网运检〔2025〕18号` 并命中 `ExactAnchor`（离线 152 passed，实测 2 passed） | PASS | 无缺口 |
| PR24-AC02 | `app/services/vocabulary/packages.py`、`app/services/vocabulary/tags.py`、`app/services/documents/mutations.py`、`app/services/publication/mutations.py`、`app/api/v1/routes/lexicon.py`、`app/api/v1/routes/documents.py`、`app/api/v1/routes/admin.py` | 离线 API 套件：`tests/api/test_pr24_configurable_taxonomy.py`；真实 PG19 + Qdrant `v1.21.0`：`tests/integration/test_pr24_configurable_taxonomy.py` | 公共模板库继承与本地覆盖不污染模板库，同租户双库及跨租户 100% 隔离（越权返回 `403`）；`PATCH /v1/documents/{doc_uid}/metadata` 与标签合并免重解析/免重向量化，同事务更新 `kb_chunk_evidences` 并走 `UPDATE_TAGS` Outbox；Qdrant 故障期间 PG 门控即刻零旧标签越界，Outbox 重试后两端一致 | PASS | 无缺口 |
| PR24-AC03 | `app/services/vocabulary/packages.py`、`app/documents/precheck.py`、`app/schemas/lexicon.py`、`app/api/v1/routes/lexicon.py`、`examples/lexicon_packages/{general_enterprise,power_grid_om}.yaml`、`web/src/features/ontology/OntologyPage.tsx` | 离线 API 套件：`tests/api/test_pr24_configurable_taxonomy.py`；前端测试：`NODE_OPTIONS="--no-experimental-webstorage" pnpm --dir web test`；真实 PG19 集成：`tests/integration/test_pr24_configurable_taxonomy.py` | 合法 YAML/CSV 正常建树建词且重复导入幂等；格式错行与 `Spec-Diff Veto` 冲突（`110kV/220kV`、`#1主变/#2主变`、`合闸/分闸`）整批原子回滚并返回逐行诊断明细；导出再导入空白库定义 100% 还原；前端 49/49 用例与 typecheck/lint/build 全绿 | PASS | 无缺口 |
| PR24-AC04 | `app/services/vocabulary/lexicon.py`、`app/services/ingestion/worker_runner.py`、`app/tasks/ingest_tasks.py`、`app/tasks/celery_app.py`、`app/services/evidence/search.py`、`app/api/v1/routes/lexicon.py` | 离线 API 套件：`tests/api/test_pr24_configurable_taxonomy.py`；契约单测：`tests/unit/test_pr02_runtime_contracts.py`；真实四件套集成：`tests/integration/test_pr24_configurable_taxonomy.py` | P2 抽词挂钩失败或延迟不阻塞文档 `ACTIVE` 发布与立即检索；合法简称入 `ADVISORY` 未审前零污染，`APPROVE -> ENFORCED` 免重建索引即刻经 Qdrant 稀疏路命中并下发 `_meta.certified_terms`；规格冲突 100% 拦截；`REJECT` 写入负例指纹后 v2 换版不再复抽 | PASS | 无缺口 |
| PR24-AC05 | `app/services/vocabulary/packages.py`、`app/services/mcp_service.py`、`app/schemas/mcp.py`、`app/schemas/lexicon.py`、`app/api/v1/routes/lexicon.py` | 离线 API 套件：`tests/api/test_pr24_configurable_taxonomy.py`、`tests/api/test_stage7_mcp.py` | MCP 工具总数严格维持 6 个；`kb_list_kbs` 与 `GET /v1/lexicon/taxonomy` 返回的 `taxonomy_summary` 仅统计有效且获授权文档（已删/未授权零泄露）；200+ 高基数标签按维度确定性截断至 Top-N 并附溢出计数，响应体积严格受控 | PASS | 无缺口 |
| PR24-AC06 | `app/utils/tag_filter_ops.py`、`app/integrations/qdrant.py`、`app/services/evidence/search.py`、`app/schemas/retrieval.py`、`tests/fakes/vector_store_fake.py`、`web/src/features/retrieval/RetrievalPage.tsx` | 离线 API 套件：`tests/api/test_pr24_configurable_taxonomy.py`、`tests/unit/test_stage5_retrieval_operators.py`；真实 Qdrant `v1.21.0` 集成：`tests/integration/test_pr24_configurable_taxonomy.py` | 5 篇规程 + 50 篇周报/试验报告混装实测：`["doc_type:安全规程", "doc_type:技术标准", "org_domain:变电"]` 严格按同维度 OR、跨维度 AND 执行（真实 Qdrant `MatchAny + Filter.must` 验证通过），零周报混入；仅滤报告时无静态规程加权压制；单值向后兼容，不存在的标签严格返回 0 命中；宽泛检索排序中立并准确返回多维 `facets` | PASS | 无缺口 |
| PR24-AC07 | `tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`、`app/api/deps.py`、`app/api/v1/routes/lexicon.py`、`app/api/v1/routes/documents.py` | 静态门禁：`uv run ruff format --check ... && uv run ruff check ... && uv run lint-imports && uv run deptry . && uv run mypy app`；离线回归：`uv run pytest -q --tb=short tests/unit/test_cutover.py tests/unit/test_architecture_constraints.py ...`（152 passed）；`alembic check` | 源码中 11 个退役 IT 硬编码/前缀/打标常量全部清零，外部示例词包 `examples/lexicon_packages/` 零运行期代码耦合，架构守卫 12/12 与退役反例全绿；`retrieve_only` 凭证越权写词库/改标/审批全部返回 `403` 并写入 `kb_audit_logs` 审计日志 | PASS | 无缺口 |

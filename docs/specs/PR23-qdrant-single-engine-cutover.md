# PR23 Qdrant 单引擎收口与 OpenSearch 彻底退役

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §6、§7、§12.2](../ARCHITECTURE.md) · 前置 [PR21](PR21-vector-targets.md)、[PR22](PR22-enterprise-capacity.md)

## Problem Statement

在离线内网交付中，同时维护 OpenSearch（JVM 集群及中文分词/拼音插件版本锁链）与 Qdrant 独立向量引擎会带来显著的安装运维复杂度、内存与尾延迟开销，以及 PostgreSQL、OpenSearch、Qdrant 三端一致性对账风险。仓库默认裸 OpenSearch 映射未启用中文插件，在专业教材与长篇规程上的召回质量明显偏弱；而满血中文插件的 OpenSearch + Qdrant 组合在同机资源下吞吐仅 `35–90 QPS`（`P99 165–426 ms`），4 个公开中文垂类基准的综合 `nDCG@10`（`0.5943`）仍低于 Qdrant `v1.21.0` 单引擎（`0.6065`，`108–242 QPS`、`P99 55–115 ms`）。同时，若直接在线从对象存储冷归档 `DocPack` 随机回读 Top-K 候选切块正文，会产生约 15 倍读放大，拖垮高并发在线检索延迟。

## Solution

将开发与主流企业私有部署（千万级切块以内）的检索与存储底座统一收口为 **PostgreSQL 19 + Redis 7 + RustFS + Qdrant `v1.21.0`** 四件套：通过引擎中立的混合检索网关契约 `HybridVectorStore` 由 Qdrant 单集合同时承载多租户稠密向量与原生 IDF 中文稀疏检索（并保留未来亿级规模平滑对接分布式 Milvus 2.5/2.6+ 的同构扩展能力），在 PostgreSQL 19 新增按构建强隔离的在线切块证据与文号锚点表 `kb_chunk_evidences` 承担三重可见性门控、精确文号召回与毫秒级正文回读，RustFS `DocPack` 专注完整 `UnifiedDOM`、页图与跨页表格冷归档，同时彻底退役 OpenSearch 及遗留 IK 词典热更入口。

## User Stories

1. 作为离线实施人员，我希望交付栈收口为 PostgreSQL 19、Redis 7、RustFS、Qdrant 四件套，以便免除 JVM 集群与中文分词插件版本锁链，实现内网一键冷启动。
2. 作为平台运维人员，我希望通过统一就绪探针一次性核验四大必需基础设施状态，以便在任一底座异常时阻止带病接管流量。
3. 作为业务检索用户，我希望用自然中文提问时单引擎一次批查即可兼顾语义理解与字面关键词匹配，以便获得比双引擎更高的召回质量与更低延迟。
4. 作为标准与设备查询用户，我希望输入标准文号、条款号或英文数字设备型号时精确命中对应条款，以便避免被语义相近文本稀释。
5. 作为领域检索用户，我希望使用已审核生效的专业简称或文档标题全拼即可命中目标文档，且正文不会被同音错字污染，以便兼顾输入容错与证据准确度。
6. 作为外部集成调用方（REST / MCP / Dify），我希望底层切换单引擎后原有检索、全文精读、表格受控查询与页码坐标引用契约完全稳定，以便上游零改造升级。
7. 作为文档管理员，我希望 Qdrant 向量或 PostgreSQL 在线证据任一侧缺块或未达到可查状态时立即阻断发布，以便维持旧版本持续可读并杜绝半发布。
8. 作为文档管理员，我希望文档换版过程中发生模型或写入故障时旧生效版本继续对外服务，且任务详情明确给出失败阶段与原因，以便保障业务连续性。
9. 作为安全与合规管理员，我希望跨知识库同名条款严格按授权范围隔离，且凭证吊销、文档删除或废止提交后新检索与精读即刻零命中，以便满足审计合规要求。
10. 作为平台管理员，我希望存量 OpenSearch 代际无需外部重传原件，直接基于 RustFS 可信 `DocPack` 分页回填至 Qdrant 代际并支持中断续跑，以便低风险完成历史数据迁转。
11. 作为资料员，我希望在存量代际回填追平期间继续正常上传换版、修改标签或删除文档，以便切代后新增不丢、改标不回退且已删文档绝不复活。
12. 作为值班人员，我希望并发触发切代时仅单一事务按修订号胜出，且过期任务或迟到事件无法覆盖新指针或误删有效构建，以便杜绝并发竞态事故。
13. 作为上游集成方，我希望语义向量模型故障时能按方案声明显式降级为纯稀疏与文号词法召回并附带降级标记，或在禁止降级时收到明确错误码，以便区分正常结果与降级结果。
14. 作为平台架构演进负责人，我希望业务域通过引擎中立的稠密与稀疏存储契约解耦底层向量库，以便后续面对亿级切块接入分布式 Milvus 时无需改写业务用例。

## Implementation Decisions

1. **单一混合向量网关契约（`HybridVectorStore`）**：在基础设施集成层定义与具体引擎解耦的混合检索契约，覆盖目标集合初始化、按构建幂等写入、写入后一致性与可见性核验、单次稠密与稀疏并发召回及标量过滤、活跃构建标签原地同步、按构建删除与分页回收。稀疏向量统一建模为确定性 `{uint32_token_id: float_weight}`，标量过滤统一表达为作用域、标签分面与排除构建；业务服务域与检索编排层严禁泄漏底层引擎 SDK 专有类型。一期唯一默认且开发/常规生产同构实现为锁定摘要的 `Qdrant v1.21.0`，保留与分布式 Milvus 2.5/2.6+ 在稠密/稀疏数据结构和过滤语义上的同构扩展位，但未经独立集成验收前严禁合入空壳驱动。
2. **Qdrant 单集合双路索引与向量纯洁性**：每个物理代际集合同时承载命名稠密向量 `dense`（余弦距离、落盘存储、关闭全局图并启用基于 `tenant_id` 与 `kb_id` 的多租户局部 HNSW 子图）与命名稀疏向量 `sparse`（启用引擎原生 `IDF` 修正与落盘索引）。Payload 严格限定为稳定标识与过滤标量（`tenant_id`、`kb_id`、`doc_uid`、`build_uid`、`generation`、`tags`），严禁写入切块正文、长标题或坐标框明细，维持向量层零文本纯洁性。
3. **无状态确定性中文稀疏编码与查时注入**：索引期不依赖外置分词器插件或可变词典状态，保留小写 ASCII 字母/数字/设备型号整体词项，对连续中文字符切分单字与相邻双字词项，并按需仅对文档标题与章节路径生成带显式前缀的全拼词项（避免正文同音扩散），词频做长度饱和归一后确定性哈希映射为 `uint32` 稀疏维度。查询期将用户原始词项与当前授权库在 `kb_concepts` 中已生效的受控同义词（按衰减权重）共同编码为查询稀疏向量，经单次批查并发返回稠密与稀疏候选 ID，实现专业同义词免索引重建即时生效。
4. **PostgreSQL 在线切块证据与文号锚点表（`kb_chunk_evidences`）**：通过增量 Alembic 迁移新增由 `publication` 域独占写入的 `kb_chunk_evidences` 表（按 `(build_uid, chunk_uid)` 唯一隔离，与 PR14 退役的无构建隔离旧表 `kb_doc_chunks` 彻底切割），存储活跃及在途构建的正文、原文、标题路径、页码、标准文号、条款号、年份、标签分面与坐标框，并建立作用域+构建+文号/条款号锚点索引及清理索引。`evidence` 域严格保持零写权：在线检索先从 Qdrant 拉取无负载候选 ID，若查询包含标准文号或条款号则并行从 `kb_chunk_evidences` 拉取精确锚点进入 `Protected Pool`，融合后再以有限候选 ID 集合执行单次 PG 联查（`kb_active_pointers`、`kb_documents`、`kb_chunk_evidences`），一步完成三重可见性门控、标签二次校验与 Top-K 证据回读；完整 `UnifiedDOM`、页图预览与跨页表格继续由 RustFS `DocPack` 与 Parquet 承载。
5. **双目标核验、原子发布与对称清理**：`publication` 在事务外完成 Qdrant 点集持久化写入与 PG `kb_chunk_evidences` 批量写入后，`verify_build_index` 必须同时核验 Qdrant 点数、归属作用域、稠密维度、非空文本稀疏向量及精确查询可见性，以及 PG `kb_chunk_evidences` 块数与构建清单逐项一致，且当前持有者 `epoch` 与租约未过期，方可将构建推进为 `VERIFIED`；任一侧缺块、维度错位或不可查均阻断发布并维持旧生效指针。构建废弃（`DISCARDED`）或退役（`RETIRED`）过保留窗后，清理用例对称删除 Qdrant 对应 `build_uid` 点与 PG `kb_chunk_evidences` 对应行，严禁触及活跃构建。
6. **存量代际从 `DocPack` 回填切换与运行时收口**：增量迁移仅追加新版本而不改写既有迁移历史，将存量 `opensearch` 绑定显式标记为待切代；管理员通过既有方案回填入口发起基于 RustFS `DocPack` 的分页重建，持久化游标与增量水位以覆盖回填期间的上传换版、改标与删除，验证两端清单一致后按 `expected_revision` CAS 单事务切代。`releases` 冻结的向量契约默认且锁定 `qdrant`，创建或绑定已退役的 `opensearch` 及未启用提供方时明确返回 `422 / 42214`；编排配置、健康探针、控制台监控/词库页面及离线 [运行清单](../RUNTIME_MANIFEST.md) 同步移除 OpenSearch 服务与 IK 扩展词典接口。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `app/integrations/opensearch.py`、`app/retrieval/opensearch_recall.py`、`tests/fakes/opensearch_fake.py`、`pipelines/opensearch-hybrid.yaml` | `HybridVectorStore`（Qdrant `v1.21.0` 双路召回）+ PG `kb_chunk_evidences` 文号锚点与在线回读 | `publication`、`evidence`、检索算子、应用生命周期装配、集成与单元测试 | PR23 | 文件彻底删除；生产代码、流水线与运行脚本全仓扫描 `opensearch` 零命中；退役反例断言通过 |
| `GET /v1/lexicon/ik-ext-dict`、`build_ik_ext_dict`、`QueryPlan.legacy_phrase_pairs`、`legacy_subtokens` 参数 | 查询期从 PG `kb_concepts` 读取受控同义词直接注入稀疏查询向量 | 词库路由、词库服务、查询分析、流水线契约、控制台前端与单测 | PR23 | 路由、函数与前端调用全部删除；请求 `/v1/lexicon/ik-ext-dict` 返回 `404`；全仓零引用扫描通过 |
| `OPENSEARCH_*` 环境变量、`VECTOR_DEFAULT_PROVIDER="opensearch"` 分支、词法索引标识 `kb_lex_*` | `QDRANT_*` 连接配置与 `VECTOR_DEFAULT_PROVIDER="qdrant"` | 全局配置、健康检查、方案冻结契约、编排配置与环境示例 | PR23 | 配置项与分支彻底清除；新建 `vector_provider="opensearch"` 方案返回 `422 / 42214` |
| Compose 中的 `opensearch` 服务与卷、依赖清单中的 `opensearch-py` | Compose 中的 `qdrant` `v1.21.0` 锁定镜像服务与 `qdrant-client` | Compose 编排、离线运行脚本、依赖锁文件、[运行清单](../RUNTIME_MANIFEST.md) | PR23 | 依赖一致性检查、`deptry`、退役门禁测试与零 OpenSearch 容器四件套冷启动通过 |

## Testing Decisions

高质量验收测试只验证外部可观测业务行为与数据不变式（检索命中、引用坐标、授权边界、原子切换、故障报错与落盘终态），严禁耦合底层向量 SDK 内部调用形态或私有辅助函数。全部验收复用仓库现有的 **3 个最高层外部切面**：
1. **网关与开放协议切面**：经 HTTP 网关调用上传、检索 `/v1/retrieve`、文档精读/预览/表格、管理端方案回填与切代、Dify `/v1/dify/retrieval`、MCP（`kb_search`、`kb_read`、`kb_query_table`）及控制台 `/console/`；
2. **隔离四件套与独立 Worker 切面**：启动零 OpenSearch 的真实 `PG19 + Redis 7 + RustFS + Qdrant v1.21.0` 与独立 Celery Worker，在真实数据上执行迁移、回填、并发竞争与故障注入；
3. **架构写入权与退役门禁切面**：执行既有架构约束守卫与退役检查套件，验证 `publication` 对 `kb_chunk_evidences` 的独占写权、`evidence` 零写权及旧入口零回流。

测试先例沿用 PR01 固定双库基线样本（`kb-alpha` / `kb-bravo`、Markdown v1/v2、`native_chinese.pdf`、`protocol_examples.json`）、PR07 原子发布、PR08 证据闭环与撤权、PR09/PR21 游标回填与 CAS 切代、PR10 表格精读、PR12 开放协议与控制台、PR14 向量纯洁性检查，以及现有架构与退役单测。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR23-AC01 | 在零 OpenSearch 隔离环境冷启动 PG19 + Redis + RustFS + Qdrant `v1.21.0`，核查 `/v1/health/ready` 与控制台监控/词库页；经网关上传基线 Markdown、`native_chinese.pdf` 与含表样本并走通 REST `/v1/retrieve`、Dify、MCP（`kb_search`/`kb_read`/`kb_query_table`）、页预览与 `DocPack` 全文精读 | 四件套健康就绪，控制台无 OpenSearch 或 `ik-ext-dict` 报错；各协议命中预期正文、表格与页码坐标；Qdrant 集合仅含 `dense`/`sparse` 向量与标量字段，Payload 严禁出现切块正文 | Compose 服务清单、健康检查响应、控制台冒烟记录、Qdrant 样例点与各协议出处核对 |
| PR23-AC02 | 经 REST `/v1/retrieve` 与 MCP `kb_search` 依次回放 5 类中文查询：① 语义问句；② 精确标准文号与条款号；③ 英文数字设备型号；④ 新增审核通过的受控同义词（不重传不重建索引）；⑤ 文档标题全拼查询（同时在无关文档正文放同音词） | ①②③ 均准确命中目标条款与型号（文号走精确锚点置顶）；④ 同义词免重建索引即刻命中；⑤ 标题全拼命中目标文档且正文同音干扰块不污染前列 | 5 类查询请求响应、命中排名与同义词生效前后对照 |
| PR23-AC03 | 对已发布 v1 文档触发 v2 入库并逐项注入半失败：① 校验前删掉 Qdrant 中 1 个点或 PG `kb_chunk_evidences` 中 1 行；② 写入未达可见状态；③ 过期 Worker `epoch` 重放提交；④ v2 向量模型失败 | 全部异常场景均阻断构建进入 `VERIFIED` / `PUBLISHED`，绝不出现半发布；生效指针稳定停留在 v1 且 v1 持续 100% 可查；过期 `epoch` 返回围栏拒绝且无状态污染 | 故障注入日志、构建状态、生效指针与 v1/v2 对照查询结果 |
| PR23-AC04 | 预置含真实 RustFS `DocPack` 的存量 `opensearch` 代际绑定，执行 `alembic upgrade head` 与 `alembic check`；经管理 API 启动回填，中途强杀重启 Worker，同时并发执行在线 v2 上传、改标与删文档，最后并发发起两次切代请求 | 无需重传原件即从 `DocPack` 续跑完成 `kb_chunk_evidences` 与 Qdrant 重建；并发增删改全部追平且已删文档零复活；CAS 切代仅唯一胜者成功，重复重放不产生多余激活 | 迁移与检查输出、游标续跑日志、切代前后 `revision` 与检索对账结果 |
| PR23-AC05 | 在授权库 `kb-alpha` 与真实受限库 `kb-bravo` 写入重叠条款与哨兵文本，分别用双库凭证与仅 `kb-alpha` 凭证经 REST / MCP / Dify / 预览接口查询；随后执行撤权、文档删除与废止，并运行退役构建清理 | 双库凭证可查见 `kb-bravo`（证明目标真实存在）；仅 `kb-alpha` 凭证越权命中恒为 0 且直访返回 `40301`；撤权/删除/废止后下一请求即刻零可见；清理同步删除 Qdrant 对应 `build_uid` 点与 PG 证据行，有效构建零误删 | 越权对照日志、403/404 响应、清理前后 Qdrant 点数与 PG 行数 |
| PR23-AC06 | 分别注入：① Embedding 模型中断（对照 `allow_lexical_fallback=true` 与 `false` 两套方案）；② Qdrant 停服；③ PostgreSQL 中断 | ① 允许降级时走 Qdrant `sparse` + PG 文号召回并在响应显式标注降级原因，不允许时返回明确错误（严禁伪空 `200`）；②③ 底座不可用时 `/v1/health/ready` 报未就绪且检索返回明确 `503` 错误码 | 故障注入时序、健康检查与各场景 HTTP/业务错误码 |
| PR23-AC07 | 经管理 API 尝试创建或绑定 `vector_provider="opensearch"` 及未启用提供方的方案，并请求已退役的 `GET /v1/lexicon/ik-ext-dict` | 退役与未启用提供方确定返回 `422 / 42214`，`/v1/lexicon/ik-ext-dict` 返回 `404`，既有正常 Qdrant 绑定与检索零受影响 | 拒绝响应报文与既有绑定状态快照 |
| PR23-AC08 | 运行退役检查套件、架构写入权守卫、静态依赖/分层/类型检查与全仓旧引用扫描，并构造反例尝试恢复 OpenSearch 或写越权访问 `kb_chunk_evidences` | 切换清单全部清零；`publication` 独占写 `kb_chunk_evidences` 与 `evidence` 零写权守卫生效；任何试图恢复 OpenSearch、`ik-ext-dict` 或 `legacy_subtokens` 的反例均被门禁拦截 | 门禁测试输出、`lint-imports`/`deptry`/`mypy`/`ruff` 与零引用扫描结果 |

## Out of Scope

- 分布式 Milvus 2.5/2.6+ 生产驱动的正式实现与亿级联调（在有亿级切块或客户既有集群需求时，基于本 PR 定义的 `HybridVectorStore` 契约另立独立 PR 验收交付）；
- 源码中既有 IT 行业硬编码规则清除、数据库驱动文档分类标签体系、词包导入导出及智能体标签地图发现（由 [PR24](PR24-configurable-taxonomy-agent-facets.md) 承接）；
- 永久多引擎并行投票架构、自研通用向量/全文引擎以及视觉多向量延迟交互检索。

## Further Notes

- **迁移保护与回退**：严禁修改既有 Alembic 迁移历史；对存量部署升级前必须保留 PostgreSQL 升级前快照与既有索引备份，若在切代前发现核验异常，保持旧绑定冻结并按快照回退，禁止混用新旧引擎目录。
- **客户端连接复用**：按 [PR22](PR22-enterprise-capacity.md) 连接复用实测结论（复用客户端吞吐提升约 6 倍），`HybridVectorStore` 客户端实例必须由应用与 Worker 生命周期长期持有，严禁按单次检索请求新建连接。
- **离线交付基线**：镜像版本与 `sha256` 摘要统一锁定于 [运行清单](../RUNTIME_MANIFEST.md)，升级补丁版本须重跑受影响集成用例。

---

## PR 证据表（复制到实际 PR）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR23-AC01 | `app/integrations/vector_store.py`、`app/integrations/qdrant.py`、`docker-compose.yml`、`docs/RUNTIME_MANIFEST.md`、`web/` | 零 OpenSearch 四件套（PG19 + Redis 7.4 + RustFS + Qdrant `v1.21.0@sha256:2cbc4543...`）；`tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac01_*`、`tests/integration/test_pr23_qdrant_single_engine.py`、`pnpm --dir web test/build` | 四件套 8.6s Healthy，版本号实测 `1.21.0`；REST/Dify/MCP/DocPack/表格查询全通，Qdrant 载荷 0 正文；前端 44/44 通过且产物零旧引用 | PASS | 无 |
| PR23-AC02 | `app/utils/sparse_encoder.py`、`app/retrieval/hybrid_recall.py`、`app/services/evidence/search.py` | `tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac02_*`、`tests/integration/test_pr23_qdrant_single_engine.py` | 5 类中文查询（语义、文号+条款锚点、ASCII 型号、免重建同义词、标题全拼防正文同音污染）在内存替身与真 Qdrant `v1.21.0` 全部命中 | PASS | 无 |
| PR23-AC03 | `app/services/publication/indexer.py`、`app/services/publication/transitions.py`、`app/services/publication/mutations.py` | `tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac03_*`、`tests/integration/test_pr23_qdrant_single_engine.py`、`tests/integration/test_pr07_publication.py` | Qdrant 缺 1 点、PG `kb_chunk_evidences` 缺 1 行、过期 epoch 重放与 v2 向量故障均阻断发布，v1 持续可读 | PASS | 无 |
| PR23-AC04 | `migrations/versions/0014_pr23_qdrant_chunk_evidences.py`、`app/services/releases/evolution.py` | PG19 `alembic upgrade 0013 -> 0014` & `alembic check`；`tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac04_*`、`tests/integration/test_pr21_qdrant.py` | PG19 与 SQLite 升级回退及 `alembic check` 无漂移；DocPack 分页续跑、并发换版/改标/删文档追平及并发 CAS 切代（409 冲突）全部通过 | PASS | 无 |
| PR23-AC05 | `app/services/evidence/search.py`、`app/services/publication/cleanup.py`、`app/services/publication/mutations.py` | `tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac05_*`、`tests/integration/test_pr23_qdrant_single_engine.py` | 跨库越权 0 命中且直访 403/40301；删除即时不可见；退役构建清理同步清空 Qdrant 点与 PG 证据行，活跃构建零误删 | PASS | 无 |
| PR23-AC06 | `app/services/evidence/search.py`、`app/services/health_service.py`、`app/pipelines/haystack_runtime.py` | `tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac06_*`、`tests/api/test_stage5_retrieval_parity_and_fallbacks.py` | Embedding 故障在 `allow_lexical_fallback=true` 下显式降级稀疏召回，在 `false` 下严格 503；Qdrant 停服就绪与检索均报 503 且恢复即回 200 | PASS | 无 |
| PR23-AC07 | `app/integrations/vector_store.py`、`app/services/releases/service.py`、`app/api/v1/routes/lexicon.py` | `tests/api/test_pr23_qdrant_single_engine.py::test_pr23_ac07_*`、`tests/api/test_stage6_tagging_lexicon_webhook.py`、`tests/integration/test_pr21_qdrant.py` | 创建/绑定 `opensearch` 或未启用 `milvus` 稳定返回 `422 / 42214`；`GET /v1/lexicon/ik-ext-dict` 返回 `404` | PASS | 无 |
| PR23-AC08 | `tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`、`pyproject.toml` | `ruff format --check`、`ruff check`、`lint-imports`、`deptry .`、`mypy app`、`pytest tests/unit/test_cutover.py tests/unit/test_architecture_constraints.py`、`rg` 全仓扫描 | 全部静态门禁绿（8/8 分层、0 依赖告警、162 源码 0 类型错）；78/78 退役与写入权守卫通过；生产与编排零 OpenSearch 残留 | PASS | 无 |

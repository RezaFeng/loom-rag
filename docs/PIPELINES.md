# 企业知识库组件设计提案 · 算子、流水线与仓库分层

本设计补充[总体规范](ARCHITECTURE.md)，并与[领域边界与契约基线](DOMAIN_CONTRACTS.md)保持标识、状态机与协议一致。采用 Python 3.12 和 Haystack 2.x，配置示例为产品协议草案，由受控模板转换为 Haystack 组件和连接。[组件选型](reference/09-component-reuse.md)

电力规程库可选用[领域本体与检索增强方案](ONTOLOGY.md)，按条款记录适用条件、例外和证据。方案包含算子接入、控制台演示和试点评测设计。

## 1. 产品边界与总体结构

将 rag-pro 交付为独立的无头知识库服务。上游业务系统负责用户身份、授权和对话，知识库负责把文件转成可追溯的证据，支持按需精读和表格计算。默认按 REST、Dify 和 MCP 接入，内部 Python 包可随服务演进。客户差异用知识库绑定的方案表达。

**建议每个知识库绑定一个发布版本。** 一个版本包含文件路由表、若干入库图、索引契约、若干检索图和强制策略。一个库可以同时装 PDF、Excel、Markdown，也可以对同一份索引选择快速检索和精排检索。文档格式决定如何解析，业务场景决定如何检索，两者通过索引契约衔接。

| 场景 | 入库选择 | 检索选择 | 绑定策略 |
| --- | --- | --- | --- |
| 企业制度库 | Office、PDF、网页转章节与段落 | 关键词与向量并行，RRF 融合，按需精排 | 当前有效版本、原文定位 |
| 设备台账 | 工作表、CSV、跨页表转表目录与行摘要 | 先定位表，确定性过滤聚合，返回行列出处 | 限定字段与单位，保留原值 |
| 电力规程 | 增加标准号、条款、替代关系抽取 | 精确条款保送、混合融合、引用扩展 | 替代废止血缘防复活、强制联带修订单 |

~~~mermaid
flowchart TB
    A[业务系统 / 智能体] --> G[认证与知识库授权]
    UI[内置控制台] --> G
    G --> C[方案管理与评测]
    C --> P[注册表与编译器]
    P --> R[不可变发布版本]
    G --> I[入库受理]
    I --> W[离线执行器]
    R --> W
    R --> Q[在线执行器]
    G --> Q
    W --> B[分批构建与发布]
    B --> S[(OpenSearch)]
    B --> F[(RustFS)]
    B --> D[(PostgreSQL)]
    Q --> H[受控召回与精读]
    H --> S
    H --> D
    H --> F
    W --> M[模型网关与 Redis 配额]
    Q --> M
~~~

FastAPI 和 Celery Worker 共享 Python 包与应用镜像，独立扩容。PG 管状态，Redis 管消息和模型配额，RustFS 管文件。OpenSearch 提供词法检索与证据定位。当前向量由 OpenSearch 承载，分离部署优先验证 Qdrant。独立向量方案见[架构 §12.2](ARCHITECTURE.md)和[目标契约](DOMAIN_CONTRACTS.md)。

## 2. 哪些部分交给配置

| 归属 | 允许的变化 | 示例 |
| --- | --- | --- |
| 算子 | 单独替换、调参、评测的算法 | PDF 解码、版面还原、切块、向量召回、RRF、DPP |
| 提供方 | 同种能力的具体实现及连接参数 | OCR、VLM、Embedding、Reranker、搜索引擎 |
| 子图 | 复用一组有顺序约束的步骤 | 扫描页识别、表格结构化、混合召回 |
| 行业策略 | 由管理员绑定，业务调用方只读 | 标准号规则、废止关系、修订单联带 |
| 运行时 | 所有路径强制执行 | 身份范围、资源上限、版本校验、发布事务、审计 |

一个算子应当有可描述的输入、输出、失败语义和独立评测价值。分词内部循环、数据库连接、日志记录保留为普通代码。模型提供方由逻辑名称引用，部署配置解析地址与凭证。新增算法以 Python 工厂注册并随镜像交付，已有算法的组合可在线发布。只有部署管理员可登记外部能力。

## 3. 数据契约与 Python 接口

### 3.1 跨步骤的数据类型

| 类型 | 必要信息 | 使用约定 |
| --- | --- | --- |
| SourceRef | 对象键、摘要、长度、探测类型、来源 ID | 原件只读，支持范围读取 |
| Document IR | 统一 2D DOMNode（含 TableGrid、双层 BBox/多边形、资产引用）与 DocumentPage 页元数据 | 原始解码输出扁平 2D 节点，归并后形成结构树，有界窗口消费，支持取消 |
| DOMRef | 结构树索引、节点流引用、资产引用、告警 | 延用 Unified DOM 五层，正文默认参与索引 |
| ChunkSetRef | 块序号、父节点、祖先路径、检索文本、原文片段、出处数组 | 允许多个页框、表格范围或偏移，生成摘要与原文分字段 |
| IndexBundle | 块清单、向量、关系、表元数据、文档包、校验值 | 分批生成，发布器验证完整性 |
| QueryPlan | 原查询、扩展词、过滤条件、意图、查询向量引用 | 鉴权范围由执行器独立传入 |
| RankedList | 路名、候选引用、名次、原分、得分方向、命中理由 | 同一块可携带多路命中明细 |
| EvidenceSet | 可见块、出处、关联证据、预算消耗、降级标识 | 引用跟随版本，输出按协议裁剪 |

每个产物带 schema 版本和来源链。PDF 使用页码、归一化坐标与精度，工作表使用 sheet、行列区间，网页和文本使用结构路径及原文偏移。合并、切分、OCR 和补全标题时保留源节点映射。页级识别结果只提供页级定位。

### 3.2 算子边界

在 Haystack 中使用 @component、带类型的 run 参数和 output_types 定义端口。以下是用于说明文档传递的最小组件。

~~~python
from haystack import Document, component

@component
class DropBlankText:
    @component.output_types(documents=list[Document])
    def run(self, documents: list[Document]) -> dict[str, list[Document]]:
        return {"documents": [doc for doc in documents if (doc.content or "").strip()]}
~~~

Pydantic 验证配置并拒绝未知参数。注册表将算子名与版本绑定到已安装的工厂。应用解析 from 对应的端口并调用 add_component 和 connect。异步检索走 AsyncPipeline.run_async，批处理在 Worker 中运行 Pipeline。请求范围和可变状态按调用隔离，插件由部署包安装。

### 3.3 编译与执行语义

1. 解析 YAML 或等价 JSON，展开固定版本子图，补齐默认值，解析算子精确版本。发布物锁定实现构建号、模型修订、词典快照、契约版本和规范化配置摘要。
2. 校验唯一节点、无环、入口可达、出口完整、端口类型与基数、可用能力、最大并发和超时。校验每条降级路径能产生合法出口。拒绝在线图调用写算子，拒绝不兼容的索引字段或向量空间。错误定位到节点和参数。
3. 以数据依赖构图，独立分支可并发。条件分支使用枚举路由与显式默认项。聚合器区分空结果、跳过、失败，按声明顺序合并，平分按稳定 ID 排序。多跳封装为有轮数、去重集和总候选上限的算子。
4. 编译器按绑定策略插入强制处理。所有召回出口先过可见性校验，所有最终结果经过策略装配与引用校验。执行器根据发布摘要缓存计划，每个请求或任务固定一个版本。

## 4. 入库流水线

文件预检先校验大小、真实类型、加密状态、解压预算和解析能力，再按文件路由表选择图。未知格式返回明确原因。解析进程使用独立临时目录、受限资源和超时，配置只允许选择已登记的解码器。

| 输入族 | 前半段算子 | 可共享的后半段 |
| --- | --- | --- |
| PDF、OFD | 原生对象解码 → 页探针 → 按页选择文字层、区域 OCR 或整页视觉 | 阅读顺序、去页眉、章节、跨页表 |
| PNG、JPEG、TIFF | 拆页 → 方向校正 → 视觉识别 | 同上，保留置信度与定位精度 |
| DOCX、DOC、PPTX、PPT | Office 解码 → 样式、列表、幻灯片与备注映射 | DOM 归一、标题继承、图文关联 |
| XLSX、XLSB、XLS、CSV | 行组读取 → 合并单元格、表头、类型及单位识别 | 表摘要、行块、可选 Parquet |
| HTML、Markdown、TXT | 编码识别 → 结构解析 → 正文提取 | DOM 归一、章节切块 |

以下 YAML 定义建议的最小配置语法。节点名即输出名，input 是入口，数组表示多输入。示例中的复合算子可在编译期展开。发布器统一消费 IndexBundle。

~~~yaml
kind: ingest
name: mixed-pdf
version: 1
input: source_ref/v1
nodes:
  - {id: pages, op: pdf.decode@1.0.0, from: input}
  - {id: probed, op: page.probe@1.0.0, from: pages}
  - id: resolved
    op: page.resolve@1.0.0
    from: probed
    with: {window_pages: 32, vision: [ocr, layout, vlm], mixed_missing: mark}
  - {id: tree, op: dom.assemble@1.0.0, from: resolved}
  - {id: chunks, op: chunk.hybrid@1.0.0, from: tree, with: {target_tokens: 640}}
  - {id: vectors, op: embed.batch@1.0.0, from: chunks, with: {model: text_v1}}
  - {id: bundle, op: index.prepare@1.0.0, from: [tree, chunks, vectors]}
output: bundle
~~~

**离线执行粒度**。任务按文档认领，页流按窗口背压，向量按批次调度。32 页是初始窗口上限，同时按像素和字节限额收缩。跨窗口保留标题栈和未闭合表格，跨行合并处使用 safeCut。已闭合节点写 DocPack。纯扫描件缺视觉能力沿用 422，混合件允许显式缺页占位并记录页号，严格库可拒绝发布。

**恢复粒度**。在 DOM、切块、向量批次完成后持久化清单。窗口级续跑还需保存已落盘片段、读取游标和跨窗状态，缺失任一项则从上个完整阶段重放。复用键包含租户、库、源摘要、上游产物摘要、算子及参数、模型和词典版本。非确定性调用仅复用已保存的实际输出。临时错误限次退避，坏文件直接失败，重复崩溃文件按原规范隔离。示例要求完整向量，模型离线时可选择另行发布的词法方案。

**PR27/PR28 算子边界与退役收口**。PR27 将 `app/components/parsing/` 拆分为单一职责的版本化入库算子并退役冗余别名 `page.resolve@1.0.0` 与空壳写算子 `index.write@1.0.0`；PR28 进一步彻底退役复合过渡算子 `vision.resolve@1.0.0`，将解析算子收口为 **15 个**（6 个家族/通用解码算子 + `page.probe@1.0.0`、`vision.page_parse@1.0.0`、`vision.figure_parse@1.0.0`、`dom.assemble@1.0.0`、`structure.repair@1.0.0`、`table.normalize@1.0.0`、`chunk.hybrid@1.0.0`、`tag.skeleton@1.0.0`、`index.prepare@1.0.0`）。同时从 `structure.repair@1.0.0` 移除重复表格参数，由 `table.normalize@1.0.0` 唯一负责表格规范化，6 条分族入库拓扑（含独立纯 CPU `native-pdf`）统一采用整页视觉前置、插图视觉后置、图内骨架打标与瘦身目录树落盘。

## 5. 在线检索与证据交付

在线图在进程内传递候选，受请求总时限、候选数和 token 预算约束。示例把查询向量化封装在语义召回子图中，与 BM25 并发执行。

~~~yaml
kind: retrieve
name: enterprise-hybrid
version: 1
input: query/v1
nodes:
  - {id: plan, op: query.analyze@1.0.0, from: input}
  - {id: lexical, op: recall.bm25@1.0.0, from: plan, with: {limit: 60}}
  - id: semantic
    op: recall.dense@1.0.0
    from: plan
    with: {model: text_v1, limit: 60}
    on_unavailable: skip
  - {id: merged, op: fusion.rrf@1.0.0, from: [lexical, semantic], with: {k: 60}}
  - id: ranked
    op: rank.cross_encoder@1.0.0
    from: [plan, merged]
    with: {limit: 50}
    timeout_ms: 450
    on_unavailable: {use: merged}
  - {id: evidence, op: evidence.select@1.0.0, from: ranked, with: {top_k: 8}}
output: evidence
~~~

融合时按库、文档、版本、构建和块标识去重，每路从第 1 名起累加 1/(k + rank)。建议以 RRF 做通用基线，同时保留规范的 DBSF 动态加权方案，通过同一评测集择优。DBSF 遇样本过少或零方差时回退名次融合。各路分数与名次独立保存。检索图的 top_k 还受调用方请求和协议上限约束。

| 对应原规范第 7 章 | 组合方式 |
| --- | --- |
| 1 分析、2 路由 | 可选同义词扩展，按意图选择已发布子图。精确文号增加 anchor 路，表格问题先找表 |
| 3 并行召回、4 门控 | 编译器根据依赖并发调度。recall 统一下推范围，批量校验 PG 可见性，过滤后可限次补取 |
| 5 融合 | 选择 RRF 或 DBSF，领域标签可软提权，精确条款单独保送 |
| 6 层级引用、7 补查 | 父子扩展、RefWalk、低置信度二次查询分别开关，新增候选复用受控召回 |
| 8 精排、9 多样性 | 可选择 Cross Encoder、MMR 或 DPP，保护条款保留名额。精排超时沿用上一步排序 |
| 10 引用 | 服务端校验有效版本与出处，按 REST、Dify、MCP 格式输出，诊断信息按权限返回 |

**强制规则**。从可信网关或服务凭证取得租户和授权库集合，请求库与之求交，空集直接拒绝。检索、分面、目录、表查询、精读、原件下载和缓存命中均使用同一范围。索引过滤后按 PG 当前版本、构建、有效期与生命周期复核。历史模式需专门授权。PG 校验失败时关闭本次读取。原始索引聚合可能包含废止文档，分面默认按已验证候选统计并标注口径。

**行业规则**。电力方案最终按选中条款批量查询生效修订单，将修订单与宿主组成证据组，联带校验后置顶。预算不足优先裁剪普通结果，必要时返回明确的修订提示和授权精读句柄。修订关系核验失败时阻断该组。精读也执行相同策略。表格统计走 kb_query_table 的过滤聚合 DSL，检索命中只负责定位目标表。

**跨库和失败语义**。按授权库的索引契约和方案分组执行，异构模型各算查询向量，再对各组有效名次融合。逐库保留强制证据组。可选分支仅在超时、熔断或提供方不可用时降级。若所有召回均失败则返回服务错误，成功但无匹配返回空集。为输出和复核预留时间，客户端取消时停止所有分支。

## 6. 知识库绑定、发布与数据一致性

### 6.1 一个库的绑定示例

~~~yaml
kind: release
name: company-policy
version: 3
ingest_routes:
  application/pdf: mixed-pdf@1
  text/markdown: structured-text@1
  text/csv: spreadsheet@1
retrieve_profiles:
  default: enterprise-hybrid@1
  fast: lexical-only@1
index_contract:
  schema: chunks/v1
  analyzer: zh_v1
  embedding: {model: text_v1, revision: r3, dimensions: 1024, metric: cosine}
policies: [current-version@1, source-required@1]
~~~

这里的模型维度是示例值。structured-text、spreadsheet 和 lexical-only 是待实现模板。生产绑定需解析全部引用，检查字段、分析器、模型修订、查询与文档前缀、维度、归一化和距离度量。相同维度的不同模型也需要独立向量空间。行业策略由管理员绑定到库，发布校验必须包含该库要求的全部策略。

### 6.2 原七张表上的建议增量

| 数据归属 | 键与主要字段 | 用途 |
| --- | --- | --- |
| 新增 kb_releases | tenant_id、kb_id、release_code 唯一，定义快照、编译摘要、依赖锁、创建人 | 发布后只读，支持审计与复现 |
| 新增 kb_bindings | tenant_id、kb_id 主键，active_release_code、active_generation、revision | CAS 切换，记录方案与索引代际 |
| 新增 kb_ingest_runs | run_uid 主键，范围、doc_uid、doc_version、generation、release_code、epoch、状态、checkpoint_ref、错误 | 每次构建的进度和恢复记录 |
| 新增 kb_doc_builds | `build_uid` 主键/唯一，`(run_uid, epoch)` 唯一；`(tenant_id, kb_id, doc_uid, doc_version, generation)` 建非唯一复合索引（允许同一源版本与代际存在多次构建尝试及 `STAGING`/`DISCARDED`/`RETIRED`/`PUBLISHED` 历史），记录原件与产物清单 | 同一源版本在重试或跨代际回填时互不覆盖，保留旧引用与审计轨迹 |
| 新增 kb_active_pointers | `(tenant_id, kb_id, doc_uid, generation)` 唯一，指向当前已发布 `active_build_uid`、`doc_version` 与发布版本戳 | 原子切换各代际当前唯一生效构建指针，读侧与检索门控的权威真值源 |
| 扩展原表与映射 | 树、关系来源、表目录、检索块和对象键（DocPack 与 Parquet 均按 build_uid 隔离）携带构建标识。Outbox 增加目标掩码、构建与去重键 | 精确清理，支持同一文档版本重切块 |

文档版本表示源内容修订，release_code 表示配置版本，generation 表示一套兼容索引，build_uid 表示一次隔离写入。一个文档可以只换算法而沿用源版本。九大业务域的表所有权与六类状态机详细约束见[领域边界与契约基线](DOMAIN_CONTRACTS.md)。原七表中树的主键需加入构建标识，关系按来源构建过滤。全局替代废止血缘独立于构建保存在 `kb_doc_references` 中（PR 03 合并并退场旧墓碑表）。

### 6.3 单文档写入与恢复

1. 原件写入隔离对象路径。PG 事务登记文档、目标版本、固定方案、提交幂等键、任务及 Outbox。用范围、上游文档 ID、源摘要、目标代际及入库计划摘要判断幂等，避免同文件重建被短路。Redis 唤醒失败由 PG 定期补投。
2. Worker 通过 CAS 认领并续租。每次新认领分配独立 build_uid，重试同一批次使用基于 build_uid 和块序号的确定性 ID。丢失租约的旧进程只能写自己的暂存空间。采用构建标识可避免同版本重切后遗留尾块。
3. 逐条检查 Bulk 结果，仅重试临时失败项。对照清单核对块数、维度、对象和检索可见性，批量刷新后再激活。索引内记录可供搜索的状态，暂存块由 PG 构建门控排除。
4. 同一 PG 事务核对最新版本、epoch、目标代际、删除状态与替代废止血缘，选定构建，更新 active_version 与关系，写清理和通知事件。失败则旧版继续服务。删除或废止先在 PG 生效，索引异步回收。每次返回前对最终证据再做批量复核。
5. Outbox 按事件冻结的实际目标幂等消费，所有必要目标确认后才完成。回收按原件键协调在途写与持久引用，保留回滚和恢复依赖。状态不明时延后回收。旧引用失效时明确提示版本变化。

### 6.4 变更影响与回滚

| 变更 | 最早需要重跑的位置 | 上线方式 |
| --- | --- | --- |
| 召回配额、融合权重、精排、查询词典 | 查询阶段 | 影子评测后切 release，回滚指向前版 |
| 文档向量模型或前缀 | 已存切块 | 新向量空间回填，配套切换查询模型 |
| 向量后端、维度、距离或归一化 | 已验证的兼容向量或已存切块 | 分页重建、增量追平、影子双读、PG 条件切换。旧代追平后才可回切 |
| 分词索引分析器、字段映射 | 已存索引输入 | 新索引代际，复用兼容产物 |
| 切块策略、标题注入 | DOM | 重建块和受影响的向量、引用 |
| OCR、格式解码或阅读顺序 | 受影响原件或可复用页产物 | 按格式和产物依赖定位重建范围 |

大规模重建先记录源快照和增量水位，后台构建新代，持续追平上传、换版、删除和废止。切换时以库级发布锁短暂串行化写入提交，核对最新文档清单与积压，CAS 一次切换方案和代际。旧任务提交发现代际变化时重新投递到新代。回滚期双写或保留可重放事件，旧代追平后才能回切。跨存储以 PG 绑定解析具体物理索引。涉及身份和废止的决策始终读当前权威状态。

## 7. 对外协议与管理入口

| 入口 | 行为 |
| --- | --- |
| POST /v1/documents 与 POST /v1/documents/upload | 沿用 wait_timeout_ms、200/202 和预检 422/413。受理时返回 doc_uid、run_uid、release_code（未认领前 build_uid 可为空） |
| GET /v1/runs/{run_uid} 与 POST /v1/runs/{run_uid}/cancel | 返回阶段、进度、告警、失败原因与可重试状态；协作取消按精确 run_uid 生效 |
| POST /v1/retrieve | 可选 profile 指向授权库已发布的检索方案。响应包含证据、出处、降级原因、trace_id |
| Dify /v1/dify/retrieval 与 MCP 工具契约（现行 5 工具 + PR 11 第 6 工具 `kb_verify_process`） | 适配原协议，外部知识库 ID 由服务端映射到授权范围，协议专用字段在适配层转换；MCP 现行提供 `kb_search`、`kb_inspect_doc`、`kb_read`、`kb_query_table` 与 `kb_list_kbs`，PR 11 新增确定性流程校验工具 `kb_verify_process` |
| GET /v1/admin/operators | 建议新增。按类型返回端口、参数约束、可用版本和依赖健康状态 |
| POST /v1/admin/releases/validate、/preview | 建议新增。校验返回编译诊断和重建范围。预览隔离写入，支持样例解析及检索对照 |
| POST /v1/admin/kbs/{id}/releases | 建议新增。携带期望 revision 和目标方案，返回发布结果或回填任务 ID。回滚复用同一流程 |

控制台沿用 [产品定义](../PRODUCT.md) 的五个业务模块。在知识库管理内选择模板和发布版本，在检索测试内并排对比方案。高级抽屉展示每个节点的参数、耗时、分数变化、缺页与回退原因。先通过模板和表单编辑同一份声明，后续可视化编辑器复用端口元数据与后端校验。管理操作单独鉴权，审计记录操作者、变更摘要、前后版本、范围及结果。

## 8. 仓库代码分类建议

当前脚手架提供 main、core/config、api/v1 与 tests/api。下列为目标目录，业务模块随首个用例加入。

~~~text
app/
├── main.py                     # create_app，注册路由与生命周期
├── core/config.py              # Pydantic Settings
├── api/
│   ├── deps.py                 # 身份、授权范围、请求级数据库会话
│   └── v1/
│       ├── router.py           # 聚合 APIRouter
│       └── routes/             # health、documents、retrieve、ontology、dify
├── schemas/                    # 共享请求和响应模型
├── services/                   # 应用用例与事务
├── db/                         # SQLAlchemy 引擎、会话和连接管理
├── models/                     # SQLAlchemy 持久化模型
├── pipelines/                  # 注册与模板，入库、检索、建模图
├── components/                 # Haystack 业务算子
├── documents/                  # DOM、来源与生命周期
├── retrieval/                  # 受控召回、融合、证据
├── ontology/                   # 概念、映射、验证和审核
├── profiles/                   # 行业规则
├── integrations/               # 模型、搜索、存储、数据源和 MCP
└── tasks/                    # Celery 应用与任务入口
~~~

根目录的 migrations/ 放 Alembic 迁移，pipelines/ 放版本化配置，tests/ 按 api、unit、integration 分组。路由只处理输入输出与依赖注入。services 供 HTTP、MCP 和 Worker 共用。领域代码独立于 FastAPI，请求模型与 ORM 实体分别定义。

| 常见需求 | 修改位置 | 最小验收 |
| --- | --- | --- |
| 新增 CAJ | components/parsers/caj.py、pipelines 注册表、文件路由 | 解包后接 PDF 子图，页码能追溯回原件 |
| 新增排序算法 | retrieval/rank、pipelines 注册表、检索模板 | 固定候选回放，比较前十名与耗时 |
| 替换内网 OCR | integrations/models 和提供方配置 | 同一组扫描页验证文字、区域框和超时行为 |
| 新增行业方案 | profiles 下新包、模板与评测样本 | 通用库运行结果稳定，行业规则在检索和精读都生效 |
| 增加向量库 | integrations 下新实现、indexing 回填及装配 | 双读对比、删除一致、切换回滚演练 |

## 9. 企业运行、评测与验收

- **资源调度**。沿用 P0 在线、P1 即时上传、P2 批量三级优先级。按模型池分配 Redis 租约，叠加租户并发和任务内存、临时盘、像素、批量字节上限。Redis 故障时暂停新增批量模型调用，在线按可用能力退回词法。恢复后从 PG 对账续跑。
- **观测与审计**。用 trace_id 关联请求、方案、构建与阶段。统计队列等待、每页耗时、RSS、召回数量、门控剔除、超时、降级、发布积压。指标标签限于算子、版本和结果分类。原文、查询、凭证与签名 URL 默认从日志中移除。调试采样单独授权并设保留期。
- **容量与恢复**。按实际样本估算块总数 × 向量维度 × 元素字节数，再实测 ANN、倒排、副本和双代回填占用。按磁盘水位和目标并发压测决定分片与拆库。备份 PG、原件、产物清单及配置快照，演练从一致水位恢复、重建索引和重放删除事件。三种目标架构分别验证解析 CLI、字体、模型连接和断网运行。
- **对照评测**。按格式与业务意图分层抽取样本，固定文档快照和标注，分别测 OCR 字错率、表格单元格准确率、出处命中率、Recall@20、nDCG@10、精确条款首位命中率、P95/P99、每千页模型调用量。每次只替换一个算子或参数，保留候选差异和失败样例。质量与时延阈值按客户样本建立基线。

| 必测故障或边界 | 验收结果 |
| --- | --- |
| 篡改库 ID、跨库引用、复用旧游标、直接访问表 | 越权返回条数为零，分面和诊断同样隔离 |
| 混合 PDF 在第 32、33 页续表，视觉服务中断 | 表头、行和页出处一致，缺页可定位，严格模式阻止发布 |
| Bulk 部分失败、进程重启、旧 Worker 恢复、事件重复 | 成功批可复用，旧任务无法激活，缺块版本不可见 |
| 同文件重切后块数减少、换版时并发检索、重建中删除 | 只返回复核时有效的构建，旧尾块和已删除文件零命中 |
| 旧标准后到、宿主被替代、精排挤出修订单 | 旧标准零复活，现行条款的有效修订单完整联带 |
| 语义服务停机、精排超时、PG 不可用 | 分别验证词法回退、融合回退和拒绝未经核验的读取 |

## 10. 实施顺序

1. **跑通最小闭环**。先做 Markdown 与原生 PDF 两条入库路径，共享 DOM、切块、BM25 与引用。实现注册、串并行、端口校验、单库绑定、任务恢复和版本门控。用同一问题验证上传、检索、精读、换版、删除。
2. **证明组合能力**。加入向量、RRF、DBSF、精排和降级，交付两套检索模板和回放评测。验收同一份索引切换排序、同一套切块处理不同格式、错误组合在发布前被定位。
3. **完成原规范一期覆盖**。补齐 Office、OFD、图片、扫描与混合 PDF、HTML、CSV、TXT、复杂表格、行业策略、MCP、Dify、调试控制台和离线交付矩阵。执行故障注入与权限回归。
4. **进入规模化交付**。用真实分布验证增量回填、双代切换、容量与恢复，再按需求扩展 CAD、行业文件和独立向量库。

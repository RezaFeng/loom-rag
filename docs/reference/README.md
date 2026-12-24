# RAG / GraphRAG / Ontology 技术参考资料库（2026-12）

> **调研基准日期**：`2026-12-24`  
> **适用读者**：`rag-pro` 架构师、Python 后端研发、检索/算法研发、开源合规审查人员  
> **对应项目文档**：[总体架构规范](../ARCHITECTURE.md) · [算子与流水线提案](../PIPELINES.md)

本目录汇总了截至 2026 年底最新、经实测检索核实的 RAG、GraphRAG、Ontology（本体）、双时态/版本感知检索、多模态文档解析、Agentic Retrieval、MCP 2026 协议及评测安全资料，并在每篇专题末尾给出**面向 `rag-pro` 约束边界的落地建议**。

---

## 文档导航

[09 · 优先复用现成组件的实施选型](09-component-reuse.md) 给出首版 Python SDK、客户数据平台和可选外部服务的分工。

[08 · DBX 接入与自动建模](08-dbx.md) 覆盖源侧导出、CLI 周期采集、MCP 核查和专家映射验证。

新增专题 [07 · Semantica 与专家辅助建模](07-semantica-and-assisted-modeling.md) 介绍从文档和关系库生成领域本体、映射与证据的流程，以及专家纠正后的增量复用。

| 文件 | 主题定位 | 核心内容摘要 |
| :--- | :--- | :--- |
| [01-rag-architecture-and-agentic-retrieval.md](./01-rag-architecture-and-agentic-retrieval.md) | 现代 RAG 范式、Agentic 检索与 MCP `2026-07-28` | RAG 综述、CRAG/Adaptive RAG、Long Context vs RAG vs Agentic Grep、PageIndex 无向量树索引、RAPTOR、RAGFlow v1.1、Search-R1 与 Deep Research、MCP `2026-07-28` 无状态协议重构 |
| [02-graphrag-advances-and-benchmarks.md](./02-graphrag-advances-and-benchmarks.md) | GraphRAG 代际演进、实证基准与 PG 一体化 | Microsoft GraphRAG v3.3 / DRIFT / LazyGraphRAG、LightRAG、HippoRAG 2、LinearRAG、NodeRAG、HyperGraphRAG、PathRAG、ArchRAG、Youtu-GraphRAG、RAG-Anything、GraphRAG-Bench 反思、PG+AGE/内存 PPR 方案、`GB/Z 295.2-2026` |
| [03-ontology-temporal-and-versioned-rag.md](./03-ontology-temporal-and-versioned-rag.md) | 本体约束（Ontology）、双时态与版本感知 RAG | OG-RAG、KAG/OpenSPG、OntGQA/ORT、OL-KGC、OntoGPT/LinkML/OAK/SHACL、Zep/Graphiti 双时态、VersionRAG、T-GRAG、TechDocRAG、电力行标 `DL/T 2938/2939—2025` 与 `GB/Z 233-2026`、轻量 PG-Native 本体方案 |
| [04-multimodal-parsing-embedding-and-chunking.md](./04-multimodal-parsing-embedding-and-chunking.md) | 多模态解析、视觉多向量、切块与向量模型 | OmniDocBench 格局（PaddleOCR-VL / MinerU 2.5 / Docling / DeepSeek-OCR）、ColPali/ColQwen 与 MUVERA、Contextual Retrieval vs Late Chunking vs DOM 切块、Qwen3-Embedding/Reranker、BGE-M3、OpenSearch 3.x 新特性 |
| [05-open-source-projects-landscape.md](./05-open-source-projects-landscape.md) | 2026-12 开源项目全景选型与合规红线 | 6 大赛道 34 个代表仓库 GitHub API 实测数据（Stars、最新 Release/更新日期、SPDX 许可证与央国企合规风险标记）及开源协议红线速查 |
| [06-evaluation-security-and-papers-index.md](./06-evaluation-security-and-papers-index.md) | 分层评测、安全攻防与论文/标准总索引 | RAGAS v0.4.4、RAGChecker、BRIGHT、专项基准（GraphRAG-Bench / OmniDocBench / ViDoRe / VersionQA / Time-LongQA）、PoisonedRAG 与四道防线、已核实论文与 5 项标准总索引表 |

---

## 2024 → 2026 RAG 技术演进全景

```mermaid
flowchart LR
    S1["Stage 1: Naive RAG\n固定切块 + 单向量 Top-K\n(已淘汰)"]
    S2["Stage 2: Modular & Hybrid\nBM25 + Dense + Sparse + Rerank\n结构化解析 / 上下文补全"]
    S3["Stage 3: Graph & Ontology RAG\nLightRAG / HippoRAG 2 / LinearRAG\nOG-RAG / KAG / 双时态与版本谱系"]
    S4["Stage 4: Agentic & Context Eng.\n自适应路由 / 无向量树索引(PageIndex)\nRL 多轮检索(Search-R1) / MCP 无状态协议"]
    S1 --> S2 --> S3 --> S4
```

1. **Stage 1（Naive RAG）**：固定长度切块 + 单向量相似度检索。在长规程、多级表格、跨条款推理、版本废止和精确编号检索上系统性失效。
2. **Stage 2（Modular & Hybrid RAG）**：引入版面感知解析、多路混合召回（BM25 + Dense + Neural Sparse）、归一化融合（RRF / DBSF）、Cross-Encoder Reranker 及上下文补全（Contextual Retrieval / Late Chunking / DOM 祖先路径注入）。已成为企业生产的**必选基线**。
3. **Stage 3（GraphRAG & Ontology-Grounded RAG）**：针对跨文档多跳推理、复杂实体网络与领域规则约束演进出两大方向：
   - **效率与增量方向**：放弃 Microsoft GraphRAG v1 全库重型 LLM 社区摘要，转向 LazyGraphRAG、LightRAG（增量增删）、HippoRAG 2（PPR）、LinearRAG（免关系抽取）与 PathRAG（路径剪枝）。
   - **约束与时态方向**：引入领域本体（OG-RAG、KAG/OpenSPG、OntoGPT+LinkML+SHACL）抑制 OpenIE 噪声，并引入双时态与版本谱系（Graphiti/Zep、VersionRAG、T-GRAG）解决法规/规程演进冲突。
4. **Stage 4（Agentic RAG / Context Engineering / Vectorless Reasoning）**：检索不再是写死的一次性前置步骤，而是由外部强推理 Agent（或 RL 训练模型如 Search-R1）按需调用工具——结合目录树导航（PageIndex / TreeRAG）、受控精读、表格 SQL 与 Hybrid 检索形成闭环；协议层全面转向无状态 **MCP `2026-07-28`**。

---

## 对 `rag-pro` 架构设计的映射总表

> **项目硬约束**：Python 应用镜像（FastAPI 与 Celery）+ 4 个成熟离线开源底座（RustFS / PostgreSQL 16 或 openGauss / Redis 7 / OpenSearch 3.x，二期可选 Qdrant）｜100% 绝对离线国产化内网｜**零独立图数据库、零 Kafka、零 AGPL/GPL 传染性组件**｜聚焦国企电力长规范、复杂表格、扫描公文与新旧版本防复活。

### 一、立即对齐（一期架构评审应重点校准）

| 序号 | 2026 关键结论 | 对应 `rag-pro` 设计章节 | 校准动作建议 |
| :--- | :--- | :--- | :--- |
| 1 | **MCP `2026-07-28` 破坏性重构为完全无状态核心**（单 POST 端点、无 `Mcp-Session-Id`/无 `initialize`、新增 `server/discover`、`Mcp-Method`/`Mcp-Name` 头路由） | [ARCHITECTURE.md 第 10.2 节](../ARCHITECTURE.md)、[PIPELINES.md 第 7 节](../PIPELINES.md) | 将 MCP `Streamable HTTP` 契约直接对标 `2026-07-28` 规范，天然契合无状态多实例负载均衡与网关免解析路由 |
| 2 | **GraphRAG-Bench 实证：简单查询 Hybrid 更优，仅多跳/强层级依赖/全局归纳需要图** | [ARCHITECTURE.md 第 7.2 节](../ARCHITECTURE.md) | 坚持一期 `LightweightRouterOp` + Hybrid + 确定性 `RefWalk` + `AMENDS` 强制共召回，不盲目上马全库 LLM 抽图 |
| 3 | **国标/行标正式落地**（`GB/Z 295.2-2026` 图检索增强生成、`DL/T 2938/2939—2025` 电力知识图谱） | [ARCHITECTURE.md 第 5、6、13 章](../ARCHITECTURE.md) | 术语、边类型枚举与元数据导出格式提前对齐国标/行标，便于央国企验收与后续信创审计 |
| 4 | **双时态与版本谱系成为企业规程刚需**（`VersionRAG` 揭示标准 RAG 版本问答仅 58–64% 准确率；`Graphiti` 倡导逻辑失效而非硬删） | [ARCHITECTURE.md 第 6.2、6.4 节](../ARCHITECTURE.md) | 在现有围栏令牌 + 墓碑表 + `AMENDS` 联带基础上，建议在关系边/版本表预留 `valid_from`、`valid_to`、`ingested_at`、`invalidated_at` 双时态字段 |
| 5 | **小而专 VLM 解析与基础向量模型代际跃迁**（`PaddleOCR-VL` 0.9B Apache-2.0、`Qwen3-Embedding/Reranker` Apache-2.0 + MRL） | [ARCHITECTURE.md 第 4、6.3 章](../ARCHITECTURE.md) | `VisionProvider` SPI 优先验证 `PaddleOCR-VL`；Embedding 默认推荐 `Qwen3-Embedding-0.6B/4B` 并启用 MRL 降维配合量化压减内存；评估 OpenSearch 3.x Neural Sparse 作为可选第三路召回算子 |

### 二、二期平滑演进（复用一期预留槽位）

| 序号 | 技术方向 | 参考方案 | 落地方式 |
| :--- | :--- | :--- | :--- |
| 1 | **轻量级 Schema-Guided / Ontology 约束层** | KAG/OpenSPG、OG-RAG、Youtu-GraphRAG、LinkML/SHACL | 在 PG 扩展轻量受控本体词表（上位类 `parent_id` + 电力实体类目 + 受控关系枚举）与 Python 声明式 Schema 校验；多跳检索参考 **LinearRAG（仅借鉴论文思想，纯 Python 自实现）+ HippoRAG 2（双部图 PPR）+ PathRAG（路径剪枝）**，零独立图库 |
| 2 | **视觉多向量检索（CAD / 复杂扫图）** | ColPali → ColQwen2.5/3 + MUVERA / 量化 | 挂入 Phase 2 `Qdrant v1.21+` 集群，服务于第 13 章 `.dwg/.dxf` 瓦片与复杂图表检索 |
| 3 | **无向量文档树导航与专题 Wiki 编译** | PageIndex、TreeRAG（RAGFlow v0.27+） | 强化 `kb_inspect_doc` 输出结构化 DOM 目录树（TOC + 摘要）供外部强推理 Agent 递归精读；复用二期 `Topic Wiki Compiler` 槽位构建溯源经验页 |

### 三、明确规避的反模式

- **全库静态社区摘要图**（如早期 Microsoft GraphRAG 默认建图模式）：索引 Token 成本极高，且无法低成本响应规程废止与增量删除。
- **引入独立图数据库**（Neo4j / FalkorDB 独立集群）：违背 `rag-pro`「1 应用容器 + 4 成熟底座、零重武器」硬红线，且放大跨库一致性与国产化信创运维负担。
- **把长循环 Agent 编排耦合进无头知识库内核**：`rag-pro` 的职责是提供高可靠、可追溯、可计量的检索/精读/SQL 原语；多轮规划与生成由上游平台或 Agent 框架负责。
- **引入传染性或非商用开源协议组件**：严禁将 **GPL-3.0**（如 `DEEP-PolyU/LinearRAG` 源码）、**AGPL-3.0**（如 `PyMuPDF`）、**SSPL** 或 **CC-BY-NC**（如部分非商用 Embedding 权重）直接集成进 `ragpro` 商用交付物。

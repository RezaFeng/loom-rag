# 05 · 2026-12 开源项目全景选型与合规红线

> **数据抓取基准日期**：`2026-12-24`（Stars、最近推送时间、Release 标签、SPDX 许可证均通过 GitHub API 实测获取；标 `-` 或 `NOASSERTION` 表示仓库未声明标准 SPDX，引入前须人工审阅 `LICENSE` 文件。）

---

## 1. 企业级 RAG 与知识库引擎

| 项目 | Stars | 最新 Release / 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [infiniflow/ragflow](https://github.com/infiniflow/ragflow) | 95,837 | `v1.1.0` (`2026-12-07`) / `2026-12-24` | `Apache-2.0` | ✅ 安全 | Agent-Native Database、TreeRAG 知识编译、四层 Agent Memory、核心 Go 化；**重点参考其知识编译与评测/Memory 抽象** |
| [VectifyAI/PageIndex](https://github.com/VectifyAI/PageIndex) | 41,418 | `2026-12-23` | `MIT` | ✅ 安全 | 无向量、基于推理的层级 TOC 树索引；**重点参考其“先目录推理定位、再精读原文”交互范式** |
| [Tencent/WeKnora](https://github.com/Tencent/WeKnora) | 39,925 | `v0.9.1` (`2026-11-24`) / `2026-12-23` | `NOASSERTION` | ⚠ 人工复核 | 腾讯开源企业级知识平台（10+ 文档格式、多工作空间 RBAC、多 IM 集成）；参考其企业接入与工程设计 |
| [HKUDS/RAG-Anything](https://github.com/HKUDS/RAG-Anything) | 25,817 | `2026-12-23` | `MIT` | ✅ 安全 | 基于 MinerU + LightRAG 的跨模态知识图谱（文本/图表/公式统一节点）；参考其跨模态实体关联模型 |

---

## 2. GraphRAG 与本体 / 图谱框架

| 项目 | Stars | 最新 Release / 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [HKUDS/LightRAG](https://github.com/HKUDS/LightRAG) | 41,304 | `v1.5.9rc2` (`2026-12-09`) / `2026-12-22` | `MIT` | ✅ 安全 | EMNLP 2025；双层检索（实体邻域 + 宏观主题）+ **原生增量增删**；最实用的轻型 GraphRAG 参考标杆 |
| [microsoft/graphrag](https://github.com/microsoft/graphrag) | 37,201 | `v3.3.0` (`2026-10-08`) / `2026-12-21` | `MIT` | ✅ 安全 | 模块化 GraphRAG（含 Local / Global / **DRIFT** Search）；参考其 DRIFT 与 LazyGraphRAG 延迟计算理念 |
| [OpenSPG/KAG](https://github.com/OpenSPG/KAG) | 9,244 | `v0.8.0` (`2025-06-28`) / `2026-11-19` | `Apache-2.0` | ✅ 安全 | 蚂蚁集团 Schema 约束逻辑推理框架（图文互索引、多粒度索引、MCP）；**本体约束 RAG 首要架构参考** |
| [OSU-NLP-Group/HippoRAG](https://github.com/OSU-NLP-Group/HippoRAG) | 4,205 | `2026-10-06` | `MIT` | ✅ 安全 | HippoRAG / HippoRAG 2（Dense 段落 + Sparse 三元组双部图 PPR）；**二期 Python 内存 PPR 算法参考** |
| [OpenSPG/openspg](https://github.com/OpenSPG/openspg) | 2,331 | `2025-07-05` | `Apache-2.0` | ✅ 安全 | OpenSPG 语义可编程图引擎底座（KAG 上游） |
| [TencentCloudADP/youtu-graphrag](https://github.com/TencentCloudADP/youtu-graphrag) | 1,280 | `2026-02-26` | `NOASSERTION` | ⚠ 人工复核 | ICLR 2026；Seed Schema 引导建图 + 四层知识树 + 共享 Schema Agent 检索 |
| [monarch-initiative/ontogpt](https://github.com/monarch-initiative/ontogpt) | 1,138 | `2026-11-23` | `BSD-3-Clause` | ✅ 安全 | SPIRES 递归子 Schema 本体抽取 + OAK URI 锚定防幻觉；参考其分层抽取模式 |
| [linkml/linkml](https://github.com/linkml/linkml) | 754 | `2026-12-22` | `Apache-2.0` | ✅ 安全 | 单一 YAML 建模并编译输出 JSON-Schema / SHACL / RDF-OWL；**推荐作为领域本体定义参考格式** |
| [DEEP-PolyU/LinearRAG](https://github.com/DEEP-PolyU/LinearRAG) | 578 | `2026-07-05` | **`GPL-3.0`** | 🚫 **禁直接集成** | ICLR 2026；免 LLM 关系抽取 Tri-Graph + PPR。**仅可参考论文思想以 Python 独立实现** |
| [GraphRAG-Bench/GraphRAG-Benchmark](https://github.com/GraphRAG-Bench/GraphRAG-Benchmark) | 528 | `2026-06-07` | `MIT` | ✅ 安全 | 官方 GraphRAG 多级评测基准（检验何时用图 vs 向量） |
| [LHRLAB/HyperGraphRAG](https://github.com/LHRLAB/HyperGraphRAG) | 468 | `2026-11-02` | `MIT` | ✅ 安全 | NeurIPS 2025；超图 $n$ 元关系建模（参考复杂多条件规程事实表达） |
| [Terry-Xu-666/NodeRAG](https://github.com/Terry-Xu-666/NodeRAG) | 412 | `2025-03-19` | `MIT` | ✅ 安全 | 异构节点统一图谱（摘要/语义单元/实体统一建模） |
| [BUPT-GAMMA/PathRAG](https://github.com/BUPT-GAMMA/PathRAG) | 376 | `2025-12-17` | `-` | ⚠ 人工复核 | AAAI；基于流的距离感知路径剪枝；**参考其路径去冗余输出格式** |

---

## 3. Agent 记忆与图谱 SDK

| 项目 | Stars | 最新 Release / 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [topoteretes/cognee](https://github.com/topoteretes/cognee) | 34,158 | `v1.6.19` (`2026-12-24`) | `Apache-2.0` | ✅ 安全 | Agent 长期记忆 SDK（ECL 管道、混合图/向量/关系存储、MCP 支持） |
| [getzep/graphiti](https://github.com/getzep/graphiti) | 33,868 | `v1.0.1` (`2026-12-17`) / `2026-12-21` | `Apache-2.0` | ✅ 安全 | **双时态知识图谱引擎**（`t_valid`/`t_invalid` 逻辑失效 + 混合检索 + MCP）；**版本账本核心参考** |
| [neo4j/neo4j-graphrag-python](https://github.com/neo4j/neo4j-graphrag-python) | 1,358 | `2026-12-22` | `NOASSERTION` | ⚠ 依赖 Neo4j | Neo4j 官方 GraphRAG 包（`rag-pro` 不引入独立图库，仅参考其 Retriever 抽象） |
| [FalkorDB/GraphRAG-SDK](https://github.com/FalkorDB/GraphRAG-SDK) | 1,047 | `2026-12-23` | `Apache-2.0` | ✅ 依赖 FalkorDB | 自动本体发现 + 结构化/非结构化混合构图 + `MENTIONED_IN` 溯源边设计 |

---

## 4. Agentic Deep Research 与 RL 检索框架

| 项目 | Stars | 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [stanford-oval/storm](https://github.com/stanford-oval/storm) | 32,088 | `2025-09-30` | `MIT` | ✅ 安全 | 多视角模拟访谈 + 大纲驱动长篇引用综述生成（可供上游平台调用 `rag-pro` MCP） |
| [assafelovic/gpt-researcher](https://github.com/assafelovic/gpt-researcher) | 31,309 | `2026-12-19` | `Apache-2.0` | ✅ 安全 | 端到端自动研究与报告生成 Agent |
| [langchain-ai/open_deep_research](https://github.com/langchain-ai/open_deep_research) | 12,668 | `2026-08-10` | `MIT` | ✅ 安全 | 基于 LangGraph 的可定制状态机深度研究工作流 |
| [PeterGriffinJin/Search-R1](https://github.com/PeterGriffinJin/Search-R1) | 5,633 | `2025-11-13` | `Apache-2.0` | ✅ 安全 | 基于 veRL 的 RL 交错推理-检索训练框架（Retrieved Token Masking） |

---

## 5. 文档解析、视觉检索与向量/重排模型

| 项目 | Stars | 最新 Release / 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [PaddlePaddle/PaddleOCR](https://github.com/PaddlePaddle/PaddleOCR) | 94,895 | `v3.8.0` (`2026-12-03`) | `Apache-2.0` | ✅ 安全 | 含 **PaddleOCR-VL**（~0.9B，OmniDocBench 领跑）；**`VisionProvider` 首选对接** |
| [opendatalab/MinerU](https://github.com/opendatalab/MinerU) | 85,636 | `mineru-4.4.6-released` (`2026-12-13`) / `2026-12-24` | `NOASSERTION` | ⚠ 人工复核 | PDF/Office 高精度转 Markdown/JSON（MinerU 2.5 两阶段解耦）；部署前须复核最新商用协议 |
| [docling-project/docling](https://github.com/docling-project/docling) | 72,378 | `v2.159.2` (`2026-12-23`) | `MIT` | ✅ 安全 | 企业文档解析框架（CPU/GPU 友好，结构化表格与 JSON 导出稳健） |
| [deepseek-ai/DeepSeek-OCR](https://github.com/deepseek-ai/DeepSeek-OCR) | 24,273 | `2026-01-27` | `MIT` | ✅ 安全 | MoE 光学压缩 OCR（高吞吐大批量灌库） |
| [FlagOpen/FlagEmbedding](https://github.com/FlagOpen/FlagEmbedding) | 12,438 | `2026-10-27` | `MIT` | ✅ 安全 | **BGE-M3 / BGE-reranker** 官方库（Dense + Sparse + Multi-vector） |
| [illuin-tech/colpali](https://github.com/illuin-tech/colpali) | 2,871 | `2026-09-21` | `MIT` | ✅ 安全 | ColPali / ColQwen 视觉文档多向量检索参考实现（Phase 2 CAD/扫图） |
| [QwenLM/Qwen3-Embedding](https://github.com/QwenLM/Qwen3-Embedding) | 2,103 | `2025-09-30` | `-`（模型权重为 Apache-2.0） | ✅ 权重复核 | Qwen3-Embedding & Reranker（0.6B/4B/8B，MRL 弹性降维）；**推荐主力离线模型** |

---

## 6. 检索、向量与图存储底座

| 项目 | Stars | 最新 Release / 最近更新 | SPDX 协议 | 合规标记 | 核心定位与对 `rag-pro` 的参考价值 |
| :--- | ---: | :--- | :--- | :--- | :--- |
| [qdrant/qdrant](https://github.com/qdrant/qdrant) | 36,165 | `v1.21.0` (`2026-12-21`) / `2026-12-24` | `Apache-2.0` | ✅ 安全 | Rust 高性能分布式向量库（量化/多向量/MUVERA）；**`rag-pro` Phase 2 既定底座** |
| [pgvector/pgvector](https://github.com/pgvector/pgvector) | 24,103 | `2026-12-23` | `NOASSERTION`（PostgreSQL License 类） | ✅ 安全 | PostgreSQL 向量扩展生态事实标准 |
| [opensearch-project/OpenSearch](https://github.com/opensearch-project/OpenSearch) | 14,187 | `3.10.1` (`2026-11-24`) / `2.19.9` (`2026-12-16`) | `Apache-2.0` | ✅ 安全 | BM25 + Faiss/Disk 向量 + Neural Sparse + Hybrid 管道；**`rag-pro` Phase 1 既定底座** |
| [apache/age](https://github.com/apache/age) | 4,985 | `PG18/v1.8.0-rc0` (`2026-07-09`) / `2026-11-23` | `Apache-2.0` | ✅ 原生PG可用 | PG 内嵌 openCypher 图扩展（**注意 `openGauss` 兼容性限制**） |
| [infiniflow/infinity](https://github.com/infiniflow/infinity) | 4,803 | `2026-12-23` | `Apache-2.0` | ✅ 安全 | AI 原生混合检索引擎（RAGFlow 生态），可作为长期性能基准对照 |
| [tensorchord/VectorChord](https://github.com/tensorchord/VectorChord) | 1,857 | `1.1.1` (`2026-02-28`) / `2026-08-06` | `NOASSERTION` | ⚠ 人工复核 | PG 磁盘友好亿级向量扩展（pgvecto.rs 继任者） |

---

## 7. 开源协议红线速查（央国企离线交付）

| 区域 | 典型协议 | 代表项目 / 风险 | 准入规则 |
| :--- | :--- | :--- | :--- |
| **绿色安全区** | `Apache-2.0`、`MIT`、`BSD-3-Clause`、`PostgreSQL` | OpenSearch、Qdrant、PaddleOCR-VL、Docling、LightRAG、KAG、Graphiti、LinkML、OntoGPT、RAGAS | 可直接集成、打包分发并商业交付，保留版权声明与 NOTICE |
| **黄色审查区** | `NOASSERTION` / 未标注 / 双协议 / 混合模型权重许可 | `MinerU`、`WeKnora`、`PathRAG`、`youtu-graphrag`、`VectorChord`、部分新模型权重 | **集成进交付镜像前须法务/研发逐文件核查主仓库与子依赖 LICENSE** |
| **红色禁区** | **`GPL-3.0`**、**`AGPL-3.0`**、**`SSPL`**、**`CC-BY-NC`** | `DEEP-PolyU/LinearRAG`（GPL-3.0）、`PyMuPDF`（AGPL-3.0）、Elasticsearch（SSPL/AGPLv3）、部分非商用 Jina 权重 | **严禁直接链接或打包进 `ragpro` 商用交付物**；仅可借鉴公开论文思想独立重写，或由客户另行采购商业授权 |

> **评测框架补充**：`explodinggradients/ragas`（16,678★，`v0.4.4`，`2026-11-14`，`Apache-2.0`）、`amazon-science/RAGChecker`（1,143★，`Apache-2.0`）、`xlang-ai/BRIGHT`（224★，`CC-BY-4.0`）。

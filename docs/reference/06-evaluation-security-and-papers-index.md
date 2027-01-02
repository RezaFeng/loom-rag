# 06 · 分层评测体系、RAG 安全纵深防御与论文/标准总索引

> **调研基准日期**：`2026-12-24`  
> **关键词**：RAGAS · RAGChecker · BRIGHT · PoisonedRAG · Indirect Prompt Injection · SLOT Taxonomy · 评测基准 · 论文总索引

---

## 1. 现代分层评测体系（对接 [PIPELINES.md 第 9 章](../PIPELINES.md)）

现代 RAG 评测早已告别“人工肉眼 Vibe Check”，转向**模块解耦诊断 + 推理密集压力测试 + CI/CD 自动化回归**：

### 1.1 三大核心评测框架 / 基准

| 工具 / 基准 | 来源与许可 | 解决什么问题 | 核心指标与工程用法 |
| :--- | :--- | :--- | :--- |
| **RAGAS** | `explodinggradients/ragas` `v0.4.4`（16.7k★，Apache-2.0） | 持续集成回归监控 | 聚焦 RAG Triad：`Faithfulness`（忠实度/防幻觉）、`Answer Relevance`、`Context Precision`、`Context Recall`；适合挂载进 CI/CD 做发版门禁 |
| **RAGChecker** | Amazon Science（NeurIPS，[`arXiv:2408.08067`](https://arxiv.org/abs/2408.08067)，Apache-2.0） | **根因诊断（黑盒拆解）** | 基于声明级蕴含（Claim-level Entailment）**精确分离检索器错误 vs 生成器错误**（如：漏召回、注入噪声过多 vs 忽视正确上下文、无依据脑补） |
| **BRIGHT** | ICLR 2025（[`arXiv:2407.12883`](https://arxiv.org/abs/2407.12883)，`CC-BY-4.0`） | **推理密集型检索压测** | 包含跨代码/数学/专业论坛等 1,384+ 真实复杂查询，检验常规向量模型在“字面不相似但逻辑强相关”场景下的真实崩溃点 |

### 1.2 专项能力基准速览
- **GraphRAG-Bench**（[`arXiv:2506.05690`](https://arxiv.org/abs/2506.05690)）：检验单跳 vs 多跳 vs 全局归纳，量化“何时用图才有净收益”。
- **OmniDocBench**（OpenDataLab）：文档解析端到端基准（正文、复杂表格 TEDS、公式 LaTeX、阅读顺序）。
- **ViDoRe**：ColPali / ColQwen 视觉文档多向量检索基准。
- **VersionQA**（`VersionRAG` 配套）/ **Time-LongQA**（`T-GRAG` 配套）：版本演进冲突与长周期时态检索准确率基准。
- **可复用旗舰评测手册（横向消融 + 纵向三方对比）**：见 [`rag-flagship-benchmark-guide.md`](rag-flagship-benchmark-guide.md)（脚本位于 [`scripts/benchmarks/colab_flagship/`](../../scripts/benchmarks/colab_flagship/)），涵盖 `loom-rag` 内部 CPU OCR vs GPU VLM / 检索融合精排消融，以及与 `RAGFlow v1.1.0`、`FastGPT v4.18.4` 在 9 套 2024–2026 公开基准上的同源对比方法。

### 1.3 离线业务回归样本

- 乱序补传已废止的旧标准，核对生效版本与证据出处。
- 查询发生局部修订的条款，检查有效修订单和原条款的关联。
- 使用跨页台账验证聚合结果、单位与行列定位。
- 用红章、水印和倾斜扫描件跟踪 CER、TEDS 与视觉服务不可用时的任务状态。

---

## 2. RAG 安全威胁模型与纵深防御

随着企业知识库成为 Agent 的核心输入源，**主攻击面已从“用户 Prompt”转移至“数据管道与知识库本身”**。

### 2.1 代表性威胁
- **PoisonedRAG（知识库投毒）**（USENIX Security，[`arXiv:2402.07867`](https://arxiv.org/abs/2402.07867)）：攻击者无需触碰大模型权重，只需向百万级库中注入极少量（论文实验仅需约 5 篇）经优化的对抗文本，即可成为“向量磁铁”稳抢目标查询 Top-K 并操控模型回答。
- **间接提示词注入（Indirect Prompt Injection）**：在 PDF 白底白字、隐藏元数据或文档正文中嵌入伪造指令，劫持下游 LLM 执行越权工具调用或数据外泄。
- **多租户/权限越界泄漏**：扁平向量索引未在检索底层强制执行租户与权限过滤，导致跨部门敏感文档被检索召回。
- **SLOT 安全分类框架**：从 Attack **S**urface（攻击面）、**L**ayer（系统层级）、**O**bjective（目标）、**T**arget（靶标）四维梳理 RAG 全链路风险。

### 2.2 工程验证建议

| 环节 | 核对内容 |
| --- | --- |
| 入库 | 用隐藏文本和异常图层验证解析结果，核对原件摘要、版本与审核记录 |
| 检索 | 下推租户与知识库过滤，用真实受限库验证撤权、删除、废止后的拒绝路径 |
| 排序 | 用同源重复块检查候选多样性和对有效证据的挤占 |
| 证据交付 | 将文档内容作为数据传递，核对引用、原文定位和授权边界。协议与版本规则见[领域契约](../DOMAIN_CONTRACTS.md) |

---

## 3. 核心论文总索引（全部已核实 arXiv ID）

| # | 论文简称 / 标题 | 领域 | arXiv / 发表信息 |
| ---: | :--- | :--- | :--- |
| 1 | **Reasoning RAG via System 1 or System 2** (Agentic RAG Survey) | Agentic 综述 | [`arXiv:2501.09136`](https://arxiv.org/abs/2501.09136) |
| 2 | **A Survey of Graph Retrieval-Augmented Generation for Customized LLMs** | GraphRAG 综述 | [`arXiv:2408.08921`](https://arxiv.org/abs/2408.08921) |
| 3 | **Search-R1**: Training LLMs to Reason and Leverage Search Engines with RL | RL 检索 Agent | [`arXiv:2503.09516`](https://arxiv.org/abs/2503.09516) |
| 4 | **RAPTOR**: Recursive Abstractive Processing for Tree-Organized Retrieval | 层次摘要树 | [`arXiv:2401.18059`](https://arxiv.org/abs/2401.18059) |
| 5 | **From Local to Global**: A Graph RAG Approach (Microsoft GraphRAG) | GraphRAG 奠基 | [`arXiv:2404.16130`](https://arxiv.org/abs/2404.16130) |
| 6 | **LightRAG**: Simple and Fast Retrieval-Augmented Generation | 增量 GraphRAG | [`arXiv:2410.05779`](https://arxiv.org/abs/2410.05779) · EMNLP 2025 |
| 7 | **HippoRAG 2**: From RAG to Memory | 双部图 PPR | [`arXiv:2502.14802`](https://arxiv.org/abs/2502.14802) · ICML |
| 8 | **LinearRAG**: Linear Graph RAG on Large-scale Corpora | 免关系抽取图 | [`arXiv:2510.10114`](https://arxiv.org/abs/2510.10114) · ICLR 2026 |
| 9 | **NodeRAG**: Structuring Graph-based RAG with Heterogeneous Nodes | 异构节点图 | [`arXiv:2504.11544`](https://arxiv.org/abs/2504.11544) |
| 10 | **HyperGraphRAG**: Hypergraph-Structured Knowledge Representation | 超图 $n$ 元关系 | [`arXiv:2503.21322`](https://arxiv.org/abs/2503.21322) · NeurIPS 2025 |
| 11 | **PathRAG**: Pruning Graph-based RAG with Relational Paths | 路径剪枝 | [`arXiv:2502.14902`](https://arxiv.org/abs/2502.14902) · AAAI |
| 12 | **ArchRAG**: Attributed Community-based Hierarchical RAG | 属性社区层级 | [`arXiv:2502.09891`](https://arxiv.org/abs/2502.09891) · AAAI |
| 13 | **Youtu-GraphRAG**: Vertically Unified Agents for Graph RAG | Schema 引导图 | [`arXiv:2508.19855`](https://arxiv.org/abs/2508.19855) · ICLR 2026 |
| 14 | **When to use Graphs in RAG** (**GraphRAG-Bench**) | GraphRAG 基准 | [`arXiv:2506.05690`](https://arxiv.org/abs/2506.05690) · ICLR |
| 15 | **RAG-Anything**: All-in-One RAG Framework | 跨模态图谱 | [`arXiv:2510.12323`](https://arxiv.org/abs/2510.12323) |
| 16 | **OG-RAG**: Ontology-Grounded RAG for Large Language Models | 本体超图 RAG | [`arXiv:2412.15235`](https://arxiv.org/abs/2412.15235) |
| 17 | **KAG**: Boosting LLMs in Professional Domains via Knowledge Augmented Generation | Schema+逻辑推理 | [`arXiv:2409.13731`](https://arxiv.org/abs/2409.13731) |
| 18 | **Zep**: A Temporal Knowledge Graph Architecture for Agent Memory (Graphiti) | 双时态图谱 | [`arXiv:2501.13956`](https://arxiv.org/abs/2501.13956) |
| 19 | **VersionRAG**: Version-Aware RAG for Evolving Documents | 版本谱系 RAG | [`arXiv:2510.08109`](https://arxiv.org/abs/2510.08109) |
| 20 | **T-GRAG**: Dynamic GraphRAG for Resolving Temporal Conflicts | 时态冲突消解 | [`arXiv:2508.01680`](https://arxiv.org/abs/2508.01680) |
| 21 | **ColPali**: Efficient Document Retrieval with Vision Language Models | 视觉多向量检索 | [`arXiv:2407.01449`](https://arxiv.org/abs/2407.01449) |
| 22 | **MinerU2.5**: Decoupled VLM for High-Resolution Document Parsing | 文档解析 VLM | [`arXiv:2509.22186`](https://arxiv.org/abs/2509.22186) |
| 23 | **PaddleOCR-VL**: Boosting Multilingual Document Parsing via Compact VLMs | 轻量解析 VLM | [`arXiv:2510.14528`](https://arxiv.org/abs/2510.14528) · [`arXiv:2603.24326`](https://arxiv.org/abs/2603.24326) |
| 24 | **Qwen3 Embedding**: Advancing Text Embedding and Reranking | 向量/重排基座 | [`arXiv:2506.05176`](https://arxiv.org/abs/2506.05176) |
| 25 | **Late Chunking**: Contextual Chunk Embeddings | 长上下文切块 | [`arXiv:2409.04701`](https://arxiv.org/abs/2409.04701) |
| 26 | **RAGChecker**: A Fine-grained Framework for Diagnosing RAG | 诊断评测框架 | [`arXiv:2408.08067`](https://arxiv.org/abs/2408.08067) · NeurIPS |
| 27 | **BRIGHT**: Benchmark for Reasoning-Intensive Retrieval | 推理检索基准 | [`arXiv:2407.12883`](https://arxiv.org/abs/2407.12883) · ICLR 2025 |
| 28 | **PoisonedRAG**: Knowledge Corruption Attacks to RAG | 投毒安全攻击 | [`arXiv:2402.07867`](https://arxiv.org/abs/2402.07867) · USENIX Security |

> 补充非 arXiv 重要文献：*A Survey of RAG-Reasoning Systems*（ACL Anthology）、*When Facts Change: Temporal Knowledge Conflict Resolution in LLMs*（ACL 2026）、*TechDocRAG*（MDPI）、*VERITAS*（MDPI, 2026-12）、*Anthropic Contextual Retrieval*（anthropic.com, 2024）、《基于知识图谱协同多智能体的电力规程问答方法》（昆明理工大学学报, 2026）。

---

## 4. 核心协议与国家/行业标准总索引

| 标准 / 规范编号 | 全称 | 发布 / 实施时间 | 发布机构 |
| :--- | :--- | :--- | :--- |
| **`MCP 2026-07-28`** | Model Context Protocol Specification（Stateless Core & Single POST Streamable HTTP） | `2026-07-28`（文档修订 `2026-11-18`） | modelcontextprotocol.io |
| **`GB/Z 295.2-2026`** | 《人工智能 知识图谱与大规模预训练模型集成 第2部分：图检索增强生成》 | `2026-09-24` 发布实施 | 国家标准化管理委员会 |
| **`GB/Z 233-2026`** | 《人工智能电力大模型系统技术要求》 | 2026 年发布 | 国家标准化管理委员会 |
| **`DL/T 2938—2025`** | 《电力领域知识图谱技术导则》 | `2025-06-30` 发布，`2025-12-30` 实施 | 国家能源局 |
| **`DL/T 2939—2025`** | 《电力领域知识图谱应用指南》 | `2025-06-30` 发布，`2025-12-30` 实施 | 国家能源局 |

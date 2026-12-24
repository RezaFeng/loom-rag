# 04 · 多模态解析、视觉文档检索、切块与 Embedding 前沿

> **调研基准日期**：`2026-12-24`  
> **关键词**：OmniDocBench · PaddleOCR-VL · MinerU 2.5 · Docling · DeepSeek-OCR · ColPali · ColQwen · MUVERA · Contextual Retrieval · Late Chunking · Qwen3-Embedding · BGE-M3 · OpenSearch 3.x

---

## 1. 文档解析格局（2026 OmniDocBench）

2026 年文档解析最大的趋势是：**0.9B–3B 参数的“小而专”视觉语言模型（VLM）全面超越 100B+ 通用多模态大模型**，在文本、表格（TEDS）、数学公式（LaTeX）和阅读顺序上达到更高精度，同时显存需求骤降，极其适配绝对离线国产算力内网。

| 模型 / 框架 | 仓库与最新版本（2026-12） | 架构与参数量 | OmniDocBench 表现 | 开源协议 | 核心优势与适用场景 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **PaddleOCR-VL** | `PaddlePaddle/PaddleOCR` v3.8.0（94.9k★）<br>[`arXiv:2510.14528`](https://arxiv.org/abs/2510.14528) · [`arXiv:2603.24326`](https://arxiv.org/abs/2603.24326) | NaViT 动态分辨率视觉编码 + 紧凑 LLM（~0.9B） | **第一梯队领跑（~96.3%）** | **Apache-2.0** | 100+ 语言、单次前向完成版面+文字+表格、显存极低、**商用零雷区** |
| **MinerU 2.5 / Pro** | `opendatalab/MinerU` `mineru-4.4.6-released`（85.6k★）<br>[`arXiv:2509.22186`](https://arxiv.org/abs/2509.22186) | 两阶段解耦（降采样全局版面 + 原生分辨率局部识别，1.2B） | **第一梯队（~95.7%）** | **需核查 ⚠**（GitHub 标 `NOASSERTION`，注意商用/衍生依赖许可） | 科研论文、复杂公式、多栏阅读顺序强，与 `RAG-Anything` 深度集成 |
| **Docling / Granite-Docling** | `docling-project/docling` v2.159.2（72.4k★） | 模块化版面/表格结构识别（支持 CPU/GPU） | 工程定位侧重确定性结构导出 | **MIT** | 企业财务表格、规范化 JSON/Markdown 输出、CPU 环境友好 |
| **DeepSeek-OCR** | `deepseek-ai/DeepSeek-OCR`（24.3k★） | MoE VLM（~3B 总参数 / ~570M 激活） | 竞争梯队 | **MIT** | 光学上下文压缩、**大批量高吞吐离线灌库**优势突出 |

---

## 2. 无 OCR 视觉文档多向量检索（ColPali / ColQwen）

对于多栏复杂排版、统计图表、工程图纸、老旧扫描件等“传统 OCR 一经线性化就丢失空间关系”的文档，**Visual Document Retrieval（VDR）** 直接将**页面图像**编码为多向量（Late Interaction）：

- **演进路径**：**ColPali**（PaliGemma-3B，[`arXiv:2407.01449`](https://arxiv.org/abs/2407.01449)，`illuin-tech/colpali` MIT）→ **ColQwen2 / ColQwen2.5 / ColQwen3**（基于 Qwen-VL 底座，中文与密集图文混排能力大幅提升，持续领跑 **ViDoRe** 基准）。
- **核心机制（MaxSim Late Interaction）**：不对整页压成 1 个向量，而是保留每页数百个视觉 Patch 向量；查询时计算每个查询 Token 与页面所有 Patch 的最大相似度之和，精确定位表格某一行、脚注或图例。
- **生产存储挑战与压缩解法**：
  - 原始多向量存储开销极高（百万页即对应数亿级向量）。
  - 工程主流缓解方案包括：**二值/非对称量化**、PLAID 类倒排聚类、**MUVERA**（将可变多向量集合编码为紧凑固定维度单向量用于 HNSW 粗筛，再回原多向量重排），以及 GLIE（生成式按需解压）。
  - 该路线与 `rag-pro` Phase 2 引入的 **`Qdrant v1.21+`** 多向量及量化能力高度契合。

---

## 3. 切块与上下文保真策略对比

| 策略 | 代表来源 | 工作原理 | LLM 成本 | 优缺点与适用性 |
| :--- | :--- | :--- | :--- | :--- |
| **Anthropic Contextual Retrieval** | Anthropic（2024） | 入库时由 LLM 阅读“全文+单块”生成定位前缀并拼在块首，配合 BM25 + Rerank（报告漏召下降 30%–50%+） | **高**（每块调一次 LLM） | 语义补全极强，但 50TB 全量灌库时内网算力难以承受 |
| **Jina Late Chunking** | [`arXiv:2409.04701`](https://arxiv.org/abs/2409.04701) | 整篇/长节先输入长上下文 Embedding 模型得到已做全文自注意力的 Token 向量，再按块 Span 做 Mean Pooling | **零 LLM 成本** | 优雅且保留代词指代，但要求推理引擎暴露 **Token 级向量输出**（标准 OpenAI `/embeddings` 兼容接口通常不提供） |
| **DOM 层级切块 + 祖先标题路径注入** | `rag-pro` `HybridChunker` | 按章节/条款/表格边界切块，将 `文档名 > 章节号 > 条款标题` 与父节点语义前缀拼入索引字段 | **零 LLM 成本** | 天然适配长规程与复合表格，稳定性 100%；高价值规程库可按配置对摘要/无标题块叠加轻量化 Contextual 前缀 |

---

## 4. 2026 开源 Embedding、Neural Sparse 与 Reranker 梯队

### 4.1 开源模型选型对比

| 模型家族 | 参数规模 | 协议 | 核心特性 | 离线内网建议 |
| :--- | :--- | :--- | :--- | :--- |
| **Qwen3-Embedding & Qwen3-Reranker**（[`arXiv:2506.05176`](https://arxiv.org/abs/2506.05176)） | 0.6B / 4B / 8B | **Apache-2.0** | 32K 长上下文、**MRL 弹性降维**、**Instruction-Aware**（查询加任务指令提升显著）、多语言与代码强 | **首推主力组合**：`0.6B/4B Embedding` + `4B Reranker`（显存/精度均衡） |
| **BGE-M3 / BGE-reranker-v2-m3** | ~0.57B | **MIT** | **Dense + Sparse（词权重）+ Multi-vector 三合一**，ONNX/国产加速卡适配成熟 | 若需要低成本接入 **Neural Sparse 稀疏召回**，优先选用 |
| **Microsoft Harrier-OSS-v1** | 含 27B 重型版 | MIT | MTEB 多语言榜单顶尖水平 | 仅限算力极为充裕或离线评测对照，内网常规部署过重 |
| **Jina Embeddings v4/v5** | 多规格 | 部分 **CC-BY-NC** ⚠ | 长上下文与任务蒸馏强、多模态探索活跃 | **商用交付前必须核查对应版本许可证**，规避非商用限制 |

### 4.2 OpenSearch 3.x（至 `v3.10.1`）关键 AI 检索能力
经 GitHub Release 核实，OpenSearch 3.x 已推进至 **`3.10.1`（`2026-11-24`）**，除传统 BM25（`analysis-ik`）与 Faiss HNSW/Disk 量化外，新增三大与 `rag-pro` 强相关的能力：
1. **Neural Sparse Search**：利用标准倒排结构（`rank_features`）与 **Neural Sparse ANN** 存储神经网络稀疏词权重，在毫秒级延迟下显著弥补纯 BM25 的同义词/语义鸿沟，且内存开销远低于 Dense 向量。
2. **原生 Hybrid Search 管道**：内置 `min_max`、`l2` 归一化与算术/几何均值及 **RRF** 融合处理器（注意：若要实现 `rag-pro` 的 DBSF + QuDAR 自适应权重与保送池逻辑，仍推荐在 Python 层编排）。
3. **Agentic Search 与 MCP 集成**：OpenSearch 3.3+ 提供自然语言查询规划与 MCP 服务插件（`rag-pro` 因自带强隔离咽喉 `app/retrieval/recall` 与 PG 门控，**不直接暴露 OpenSearch 内建 MCP 给外部**，但可参考其接口模式）。

---

## 5. 对 `rag-pro` 架构设计的落地建议

1. **`VisionProvider` 优先级明确为 `PaddleOCR-VL` → `MinerU 2.5+` → `Qwen 3.5+ VLM` 兜底**
   - `PaddleOCR-VL`（Apache-2.0，~0.9B）在精度、显存与商用合规三维度最适配国产离线内网；接入 `MinerU` 时在交付清单标注需核查其最新许可条款（或作为客户自备外部服务对接）。
2. **采用 `Qwen3-Embedding` + MRL 裁剪压缩 50TB 索引成本**
   - 借助 Qwen3 的 Matryoshka（MRL）特性，在验证集确认无明显掉点后将高维向量按需裁剪（如 `1024` 维），叠加 OpenSearch 3.x `on_disk` 量化（Phase 1）与 Qdrant 量化（Phase 2），大幅降低 JVM / 内存占用。
   - **切记统一 Instruction 前缀**：Query 侧带任务指令、Document 侧不带，并在索引契约（[PIPELINES.md 第 3.3 节](../PIPELINES.md)）中锁定模板哈希防止换模静默漂移。
3. **预留 Neural Sparse 作为可选第三路召回算子**
   - 在 [PIPELINES.md](../PIPELINES.md) 算子注册表中预留 `sparse.recall@1.0.0`（对接 OpenSearch 3.x `rank_features` + `BGE-M3` 稀疏权重）。电力规程缩略语密集，Neural Sparse 可在不引入 LLM 查询改写延迟的前提下补强召回。
4. **Phase 2 视觉多向量路径**
   - 仅对“CAD 接线图 / 复杂扫描图表”等高视觉信息密度文档启用 `ColQwen` + `Qdrant`（MUVERA/二值量化），绝不对普通纯文本规范页做昂贵的视觉 Patch 向量化。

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
  - 视觉多向量需要单独验证每页向量数、过滤后召回、定位精度和存储开销。现有[单机对照](vector-engine-lab-20261228.md)只覆盖单向量检索。

---

## 3. 切块与上下文保真策略对比

| 策略 | 代表来源 | 工作原理 | LLM 成本 | 优缺点与适用性 |
| :--- | :--- | :--- | :--- | :--- |
| **Anthropic Contextual Retrieval** | Anthropic（2024） | 入库时由 LLM 阅读“全文+单块”生成定位前缀并拼在块首，配合 BM25 + Rerank（报告漏召下降 30%–50%+） | **高**（每块调一次 LLM） | 语义补全极强，但 50TB 全量灌库时内网算力难以承受 |
| **Jina Late Chunking** | [`arXiv:2409.04701`](https://arxiv.org/abs/2409.04701) | 整篇/长节先输入长上下文 Embedding 模型得到已做全文自注意力的 Token 向量，再按块 Span 做 Mean Pooling | **零 LLM 成本** | 优雅且保留代词指代，但要求推理引擎暴露 **Token 级向量输出**（标准 OpenAI `/embeddings` 兼容接口通常不提供） |
| **DOM 层级切块 + 祖先标题路径注入** | 章节路径与表格结构 | 按条款、章节或表格边界切块，将标题路径写入索引字段 | 无需生成模型 | 用跨页表格、缺失标题和多级条款样本验证边界与出处 |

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
[PR20](../specs/PR20-runtime-upgrade.md) 将 3.10.1 列为升级目标。可对照稀疏检索、原生混合检索与应用侧融合的结果，按同一授权范围检查过滤、排序与证据出处。MCP 由应用统一执行授权和版本校验。

---

## 5. 待验证的方案

1. 用同一组中文扫描件对照视觉提供方的文字、表格和版面识别结果，记录显存、时延、降级路径及离线许可条件。
2. 比较 Qwen3-Embedding 原始维度与 MRL 裁剪、量化后的召回及全栈资源。按[索引契约](../DOMAIN_CONTRACTS.md)固定模型版本、维度和距离，记录查询指令与文档模板。
3. 用规程缩略语和编号查询对照 BGE-M3 稀疏召回与现有混合检索。
4. 用接线图和复杂扫描图表比较 ColQwen 多向量与局部裁剪方案。向量后端选择和生产准入分别依照 [PR21](../specs/PR21-vector-targets.md) 和 [PR22](../specs/PR22-enterprise-capacity.md)。

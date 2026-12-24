# 01 · 现代 RAG 范式、Agentic 检索与 MCP `2026-07-28`

> **调研基准日期**：`2026-12-24`  
> **关键词**：Modular RAG · Agentic RAG · Context Engineering · Vectorless Tree Index · PageIndex · Search-R1 · MCP `2026-07-28`

---

## 1. 核心学术综述与演进脉络

Naive RAG（线性 `Query → Top-K Vector → Generate`）在工业生产中已被淘汰。随着基座模型上下文窗口扩张与推理能力增强，系统瓶颈已全面转移至**检索精度、证据结构保真与时效治理**。

### 1.1 关键综述论文
- **Agentic RAG 综述**：*Reasoning RAG via System 1 or System 2: A Survey on Reasoning Agentic Retrieval-Augmented Generation for Industry Challenges*（[`arXiv:2501.09136`](https://arxiv.org/abs/2501.09136)）—— 系统梳理了将检索与多步推理结合的 Agentic RAG 模式，涵盖工业落地中的延迟/成本（System 1 快路径 vs System 2 慢推理）权衡。
- **RAG-Reasoning 协同综述**：*A Survey of RAG-Reasoning Systems*（ACL Anthology）—— 将融合划分为两类：**Reasoning-Enhanced RAG**（用逻辑规划拆解复杂查询、迭代检索）与 **RAG-Enhanced Reasoning**（向推理模型注入缺失的外部领域前提，防止专业事实幻觉）。
- **鲁棒性与全景综述**：*Retrieval-Augmented Generation: A Comprehensive Survey of Architectures, Enhancements, and Robustness Frontiers*（arXiv）—— 覆盖预检索优化、后检索精排、多模态对齐及安全鲁棒性前沿。

### 1.2 主流 Agentic 控制流模式
- **Corrective RAG (CRAG)**：在检索后引入轻量化置信度评估器；若候选相关性不足，自动触发查询重写或回退检索路径，而非盲目将噪声喂给生成器。
- **Adaptive RAG**：前置意图/复杂度路由分类器，将请求分流至“免检索（参数知识） / 单跳 Hybrid / 多跳图或工具迭代”，平衡延迟与召回深度。

---

## 2. Context Engineering：Long Context vs. Hybrid RAG vs. Agentic Grep

2026 年工程界关于“长上下文与 Agentic 文件检索是否取代向量库”形成清晰分工。在代码库与本地 Markdown 笔记场景，以 `ripgrep`/文件读取为核心的 Agentic Retrieval 已广泛取代向量索引；但在**大规模多租户二进制企业文档库（PDF/Office/扫描件）**场景，三者呈互补关系：

| 维度 | Long Context（1M+ 窗口） | Agentic Filesystem / Grep 检索 | Hybrid RAG（BM25 + Dense + Sparse + Rerank） |
| :--- | :--- | :--- | :--- |
| **最佳适用场景** | 有界小语料（单份合同、单一小项目）、需全局交叉比对 | 活跃代码库、Markdown 知识库、精确符号/配置键查找 | 大规模（GB–50TB）非结构化/多模态企业文档、模糊语义查询、多租户强隔离 |
| **索引维护成本** | 零索引（但需依赖 Prompt Caching 降本） | 零索引（文件系统即真值源，无同步滞后） | 需异步解析、切块、向量化与版本蓝绿切换 |
| **核心优势** | 保留完整上下文与交叉引用 | 精确 Token 命中率高、可多轮自主迭代 | 低延迟毫秒级初筛、支持跨格式/扫描件/多租户 ACL 与版本门控 |
| **主要瓶颈** | **Lost in the Middle**（100K–200K Token 后注意力衰减显著）与高额推理成本 | 依赖结构化文本环境、多轮工具往返延迟、对口语化/同义语义盲区明显 | 切块边界割裂上下文、语义漂移、黑盒调优难度高 |

**核心结论**：工业界的主流实践是**自适应混合工具化（Adaptive Tool-Use）**——不把检索写死为单次向量 Top-K，也不靠硬塞长上下文解决问题，而是为 Agent 提供**搜索 + 目录导航 + 定点原文精读 + 确定性 SQL** 四类正交原语。

---

## 3. 无向量树索引与层级结构化检索

针对长规程、财报、技术规范等“硬切块必丢上下文”的场景，2025–2026 年出现了以结构化树为核心的新范式：

### 3.1 PageIndex（`VectifyAI/PageIndex`，41.4k★，MIT）
- **定位**：无向量、基于推理的长文档树索引（Vectorless, Reasoning-based RAG）。
- **工作流**：
  1. **建树（Indexing）**：不按固定字数切片，而是沿自然页码、章节、标题边界构建层级目录树（TOC Tree），保持条款、表格和跨页论述完整。
  2. **推理导航（Retrieval）**：由 LLM Agent 像人类专家翻阅手册一样，先看顶层目录判断目标章节，再递归下钻至精确节点，最后拉取完整原文并生成可追溯引用。
- **优势**：零向量库依赖、天然保留章节语义边界、检索路径完全可解释（可追溯每一步翻目录的理由）。
- **局限**：单次查询需要多轮 LLM 推理，延迟和 Token 消耗高于单次 Hybrid；跨上万份文档的全局粗筛仍需倒排/向量索引前置缩小候选文档集。

### 3.2 RAPTOR（[`arXiv:2401.18059`](https://arxiv.org/abs/2401.18059)）
- 通过对文本块自底向上递归聚类与摘要，构建多抽象层级摘要树，使系统既能命中叶节点的微观数值，也能命中上层节点的宏观总结。适合经验汇总型长文档，但在要求逐字合规的安规/标准条文中，**摘要绝不能替代原文条款**。

### 3.3 企业级引擎标杆：RAGFlow v0.27 → v1.1.0
- 根据 2026-12 GitHub 实测，`infiniflow/ragflow`（95.8k★，Apache-2.0，v1.1.0 发布于 `2026-12-07`）已明确从“RAG 引擎”演进为 **Agent-Native Database**：
  - **Knowledge Compilation（v0.27+）**：引入 TreeRAG 思路，离线将非结构化文件编译为 Wiki、Graph、Tree 和思维导图等结构化知识资产，实现“先精确定位、再按需展开精读”。
  - **四层 Agent Memory**：将交互日志、工作记忆、情景记忆与抽取后的语义事实（`memory_facts`）分层持久化，支撑长周期个性与经验连续性。
  - **工程底座升级**：核心组件引入 Go 重写并支持单进程独立部署模式，证明 Go 在高性能无头知识库工程化上的优势。

---

## 4. RL 驱动的检索-推理协同（Deep Research 范式）

围绕“模型自主决定何时检索、搜什么、何时停止”，2025–2026 年开源生态形成了两条主线：

### 4.1 强化学习原生检索模型：Search-R1
- **论文与仓库**：[`arXiv:2503.09516`](https://arxiv.org/abs/2503.09516) / `PeterGriffinJin/Search-R1`（5.6k★，Apache-2.0）。
- **核心机制**：基于 **veRL** 训练框架（支持 PPO、GRPO、REINFORCE），让模型在推理链中通过 `<search>...</search>` 交错调用本地 BM25/Dense 检索器或外部搜索 API。其关键稳定化技术是 **Retrieved Token Masking**——在计算策略梯度损失时屏蔽外部检索返回内容，仅对模型自身生成的推理与查询动作计算梯度。
- **同期工作**：**R1-Searcher** 与 **ReSearch** 同样采用结果导向奖励（Outcome Reward），无需昂贵的人工轨迹标注即可涌现多跳追问、交叉验证与自我纠错能力。

### 4.2 开源 Deep Research 编排框架
| 框架 | 核心特点 | 适用场景 |
| :--- | :--- | :--- |
| **`assafelovic/gpt-researcher`**（31.3k★，Apache-2.0） | Planner 拆题 + 并发检索网页/私有文档 + 过滤聚合生成带引用报告 | 端到端自动化研报生成 |
| **`langchain-ai/open_deep_research`**（12.7k★，MIT） | 基于 LangGraph 的状态机循环编排，支持检查点与人工介入审批 | 需深度定制研究控制流的业务 |
| **`stanford-oval/storm`**（32.1k★，MIT） | 模拟多视角专家访谈，先构建严谨大纲再撰写带细粒度引用的长文 | 长篇知识综述与百科预编写 |
| **Local Deep Research** | 面向隐私/离线环境，连接 Ollama / llama.cpp 与本地向量/图库 | 离线内网私有数据深度研究 |

---

## 5. 协议层重大变更：MCP `2026-07-28` 无状态重构

> **核实来源**：`modelcontextprotocol.io` 版本文档（核实于 `2026-12-24`，最新规范版本为 `2026-07-28`，文档最后修订于 `2026-11-18`，并已确立 6 个月固定发布节奏）。

`2026-07-28` 是 MCP 迄今最大的破坏性架构升级，核心目标是将其改造为**彻底无状态、原生适配云原生负载均衡与 API 网关**的协议：

### 5.1 五大核心变更
1. **彻底无状态（移除会话与握手）**：
   - 完全移除 `Mcp-Session-Id` 请求头以及连接期 `initialize` / `notifications/initialized` 握手。
   - 每个请求改为自描述模式，在 `_meta` 字段携带 `io.modelcontextprotocol/protocolVersion` 和 `io.modelcontextprotocol/clientCapabilities`。
   - 任意请求可被轮询分发到任意无状态服务实例，彻底告别黏性会话（Sticky Session）。
2. **单 POST 端点（移除 GET 流端点）**：
   - 旧版 Streamable HTTP 同时暴露 POST 与 GET 端点；`2026-07-28` 移除了 GET 长连接流端点，服务端仅保留单一 MCP HTTP `POST` 端点。
   - 响应可为单个 JSON 对象，或**严格限定于该次请求的 SSE 流**（承载进度/日志通知及最终结果）。
3. **HTTP Header 路由与可缓存列表接口**：
   - 方法名与工具名镜像到 HTTP 请求头（如 `Mcp-Method`、`Mcp-Name`、`Mcp-Param-*`），API 网关/代理无需解析 JSON-RPC 请求体即可完成鉴权、限流、路由与审计。
   - `tools/list`、`resources/list`、`prompts/list` 不再依赖会话状态，可直接被网关缓存。
4. **强制能力发现（`server/discover`）**：
   - 服务端必须实现 `server/discover` RPC，供客户端预先探测协议版本、服务身份与能力集；版本不匹配时统一返回 `UnsupportedProtocolVersionError`。
5. **订阅流与扩展框架升级**：
   - 使用 `subscriptions/listen`（基于单次长生命周期 POST 响应流）替代旧订阅机制，通过 `io.modelcontextprotocol/subscriptionId` 标识事件。
   - 确立正式的 Extensions 扩展框架，`Tasks` 迁出核心规范转入官方扩展，并引入 **Multi Round-Trip Requests (MRTR)** 处理无状态环境下的服务端反向采样/问询。

### 5.2 MCP 传输层演进对比

| 维度 | Legacy HTTP+SSE（2024） | Early Streamable HTTP（2025） | Stateless Streamable HTTP（`2026-07-28`） |
| :--- | :--- | :--- | :--- |
| **连接模型** | 常驻双连接（`/sse` + `/messages`） | 单路径，POST + GET 混合 | **单一 `POST` 端点 + 请求级响应/SSE** |
| **会话状态** | 强有状态 | 依赖 `Mcp-Session-Id` | **完全无状态（`_meta` 自描述）** |
| **初始化握手** | 必须 `initialize` | 必须 `initialize` | **已移除（可选 `server/discover` 探测）** |
| **负载均衡** | 必须黏性会话 | 需共享会话或黏性路由 | **原生轮询水平扩展** |
| **网关路由** | 需解析 JSON-RPC Body | 需解析 Body | **基于 `Mcp-Method` / `Mcp-Name` 头直路由** |

---

## 6. 对 `rag-pro` 架构设计的落地建议

1. **直接对齐 MCP `2026-07-28` 无状态规范（一期校准）**
   - [ARCHITECTURE.md 第 10.2 节](../ARCHITECTURE.md)已设计无状态 `ragpro` 与 4 大正交 MCP 工具（`kb_search`、`kb_inspect_doc`、`kb_read`、`kb_query_table`）。建议直接按 `2026-07-28` 实现单 POST 端点、移除 `Mcp-Session-Id`、补齐 `server/discover` 及 `Mcp-Method`/`Mcp-Name` 请求头读取与校验。
   - **收益**：与国企内网 Nginx/APISIX/Kong 网关天然兼容，多实例水平扩容零状态同步成本。
2. **借鉴 PageIndex 升级「先导航、再精读」双模式**
   - `rag-pro` 在 PostgreSQL 中已持久化完整的 `DOM 导航树`。无需引入新的树索引数据库，只需让 `kb_inspect_doc` 返回轻量结构化 TOC 树（章/节/条编号、标题、页码区间、是否挂有 `AMENDS` 修订单、可选节点短摘要），外部强推理 Agent 即可实现**无碎片目录推理定位 + `kb_read` 整条精读**。
   - 对于常规查询仍走 10 算子 Hybrid 管道（毫秒级响应），形成类似 System 1（Hybrid 快路）与 System 2（目录推理精读慢路）的互补组合。
3. **坚持无头组件边界，不把 Deep Research 循环写死在内核**
   - 保持 `rag-pro` 作为纯粹、可审计的证据与计算底座；类似 Search-R1 / LangGraph / GPT-Researcher 的长循环规划由上游智能体平台调用 MCP 4 工具完成。
   - 若未来在内置控制台提供“多步调试问答”，应作为独立旁路调优功能存在，不影响核心无状态数据面。

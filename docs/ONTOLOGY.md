# 企业级轻量可执行本体架构规范（RAG-Pro × Loom）

本文档定义 RAG-Pro 面向 B 端企业的**可执行、可校验、渐进演化轻量本体（Executable & Verifiable Ontology）**底座设计，作为 [领域边界与契约基线](DOMAIN_CONTRACTS.md) 与 [PR11 知识治理规格](specs/PR11-governance.md) 的权威依据。

本方案不引入重型独立图数据库或学术 RDF/OWL 推理机，依托既有 **PostgreSQL 19.0 + Python 确定性求值内核 + OpenSearch** 离线交付，解决 B 端企业大量内部专有名词、业务流程、关联关系与合规红线的**业务真实性（Business Grounding）**问题——核心原则是：**让流程与规则进入代码级确定性执行与校验链路，而不是仅仅贴在 Prompt 中祈祷大模型遵守。**

---

## 1. 系统边界：RAG-Pro 与上游 Loom 的协同分工

1. **RAG-Pro（无单据状态的语义、证据与合规约束底座）**：
   - 托管版本化的企业术语词典、业务对象与关系图、业务流程定义及合规规则；
   - 在内部用本体约束自身检索对齐与结构化台账查询（`kb_query_table`）；
   - 向 Loom 暴露纯代码执行的确定性校验能力，毫秒级返回机器裁决码、规则解释轨迹、原文证据出处与审计 ID；
   - **严禁持久化实时业务单据实例（如 ERP/工单运行态）或直接调用外部业务系统写接口**。
2. **上游 Loom（智能体编排与动作执行平台）**：
   - 负责多轮对话、实时单据/会话上下文管理、缺失槽位追问、触发真实业务系统 Action 及人工审批流。
3. **零硬编码握手协议（先检索发现，再传码校验）**：
   - Loom 不硬编码任何企业 `process_code`。用户提问时，Loom 先调用 `kb_search` 检索相关条款；
   - 因流程节点与原文切块双向锚定，`kb_search` 命中条款时在结构化响应中自动附带 **已认证术语定义（`certified_terms`）** 与 **流程契约卡（`matched_processes`：含 `process_code`、`stages`、`actions`、`required_slots`）**；
   - Loom 按契约卡收集参数后，调用 MCP 第 6 工具 **`kb_verify_process`**（配对 REST `POST /v1/ontology/verify`），传入 `{process_code, current_stage, proposed_action, actor_role, facts}` 获取确定性裁决；
   - 固定业务工作流亦可在 Loom 配置期通过 `GET /v1/ontology/processes` 下拉绑定 `process_code`。

```mermaid
sequenceDiagram
    participant U as 企业用户 / 业务系统
    participant L as 上游 Loom 智能体平台
    participant R as RAG-Pro 语义与约束底座

    U->>L: 发起业务请求
    L->>R: 1. kb_search / kb_query_table（内嵌术语对齐与台账口径校验）
    R-->>L: 返回原文证据 + certified_terms + matched_processes 流程契约卡
    L->>R: 2. kb_verify_process（纯 Python 代码求值，零 LLM）
    R-->>L: 返回 VERIFIED / BLOCKED / NEEDS_INPUT / REQUIRES_APPROVAL + explain + audit_id
    alt NEEDS_INPUT
        L-->>U: 按 missing_slots 追问缺失业务参数
    else BLOCKED
        L-->>U: 按确定性违规规则与原文出处拒绝执行
    else VERIFIED / REQUIRES_APPROVAL
        L->>L: 触发业务系统动作或进入指定角色审批流
    end
    U->>R: 3. 基于 audit_id 上报异议 → 控制台纠偏 + 历史回归全绿 → 演化新版本
```

---

## 2. 面向大规模 B 端的四大可执行原语与分片模型

为支撑“数千份文档、数十条业务线、数百个跨部门流程”的长远规模，本体绝不塞进单一静态大文件，而是在 PostgreSQL 中**按业务模块（`kb_ontology_modules`）分片持久化并建立检索索引**（单模块支持标准 YAML 导入导出）；每次检索或校验仅按索引局部加载命中的 1–3 个流程与相关子图，延迟不随全库规模增长。

| 原语与规划表（归属 `vocabulary` 域） | 建模职责 | 在执行与校验链路中的确定性作用 |
| --- | --- | --- |
| **`Concept / Entity`**<br/>（`kb_concepts`、`kb_entities`） | 企业内部专有名词、同义别名/缩写、官方定义、消歧说明、属性类型/计量单位，以及到**文档条款**与**结构化台账列（`kb_tables_meta`）**的双向锚定 | ① 替代高噪声的“PMI 自动造词与 OpenSearch IK 分词器热更”，仅在查询期执行租户/库隔离的受控同义对齐与释义注入；<br/>② `kb_query_table` 强制按本体校验列名映射、口径与单位 |
| **`Link`**<br/>（`kb_ontology_links`） | 强类型业务关联边 `(source_type, relation, target_type)`、基数及合法表连接键（如 `[station_id, asset_no]`） | 约束跨表与跨实体查询路径，防止跨站错连与行数膨胀（文档间 `SUPERSEDES`/`AMENDS`/`CITES` 血缘统一归属 `documents` 域的 `kb_doc_references`，PR03 彻底移除独立墓碑表） |
| **`Process`**<br/>（`kb_ontology_processes`） | **可组合有向流程图**：定义阶段节点（`stages`）、动作流转边（`from_stage -> action -> to_stage`）、执行角色（`actor_roles`）、必填槽位（`required_slots`），原生支持**多前置条件/多角色会签集合**与**跨文档子流程挂接（`sub_process_ref`）** | `kb_verify_process` 纯代码校验当前阶段是否允许推进至目标动作、多部门会签前置是否齐备及必填参数是否缺失 |
| **`Rule`**<br/>（`kb_ontology_rules`） | 挂载在流程边或对象上的前置红线、阈值审批与显式例外；基于 **Python `ast` 白名单受限表达式**（零 `eval`），支持四则/比较/集合/单位归一、**“细则覆盖总则”效力层级（`precedence / overrides`）**及**开放世界三值求值（`True / False / UNKNOWN`）** | 确定性产出四种机器裁决（`VERIFIED`、`BLOCKED`、`NEEDS_INPUT`、`REQUIRES_APPROVAL`）与逐条 `explain` 证据链；缺参数时不误判为假，而是收集 `missing_slots` 返回 `NEEDS_INPUT`；同级冲突保留双方原文出处显式告警 |

---

## 3. 零直连上传冷启动与异步算力保护

1. **数据源严格走文件上传（不直连外部生产数据库）**：
   - 一期仅基于上传进 RAG-Pro 知识库的**非结构化业务文档**（制度、SOP、标准规程等 PDF/Word/Markdown/OFD）与**结构化数据/字典文件**（Excel/CSV 台账、导出的 SQL DDL、数据字典及 YAML 本体模块）自动构建初版本体，保持 100% 离线安全与零外部业务库直连依赖。
2. **主入库与本体抽取异步解耦（保护共享内网 GPU 算力）**：
   - 文档解析、切块、表格转 Parquet 与基础检索索引完成后**立即原子发布 `ACTIVE`**，绝不被本体大模型抽取阻塞；
   - 本体自动初建走 **P2 低优先级后台异步队列**；先通过纯代码结构预筛（仅对含术语定义章、结构化表头、编号流程步骤或“应当/不得/须经/审批/除外”等规范约束特征的章节与表格触发抽取，普通通知公告与流水附件自动跳过）；
   - 抽取结果先经纯代码 **`OntologyQualityGate`（结构质量门禁）**校验（无循环继承、无悬空关系端点、字段/单位合法、100% 具备原文坐标或表格列出处），通过后立即自动上线进入 **`ADVISORY`** 档位，用户无需前置手工逐条建图即可看到可运行的初版业务图谱。

---

## 4. 双档位生效、审计驱动纠偏与防污染演化闭环

### 4.1 本体生效档位状态机（`ontology_review`）

```mermaid
stateDiagram-v2
    [*] --> ADVISORY: "自动抽取过 QualityGate / 草案导入"
    ADVISORY --> ENFORCED: "管理员认证 / 审计补丁回归全绿发布"
    ADVISORY --> REJECTED: "驳回并记录负例指纹(抑制重抽)"
    ADVISORY --> SUPERSEDED: "新版本替代或源文档删除/废止"
    ENFORCED --> ADVISORY: "源文档条款或表列变更自动降级待复核"
    ENFORCED --> SUPERSEDED: "新认证版本替代或源文档删除/废止"
    ENFORCED --> REJECTED: "受审计撤回并拉黑"
    REJECTED --> [*]
    SUPERSEDED --> [*]
```

- **`ADVISORY`（影子审计态，自动初建默认档）**：正常参与检索对齐与 `kb_verify_process` 求值、落库生成 `audit_id` 并在响应中返回 `advisory_warnings`，**绝不返回硬阻断 `BLOCKED`**，防止初版自动抽取误差误伤线上正常业务。
- **`ENFORCED`（强制执行态）**：经管理员确认、受控 YAML 导入或审计纠偏转正后生效；违反硬规则时向 Loom 确定性返回 `BLOCKED` / `NEEDS_INPUT` / `REQUIRES_APPROVAL`。

### 4.2 使用中审计纠偏与回归防退化（`kb_ontology_audits` & `kb_ontology_golden_cases`）

1. **低门槛上报，严禁未审批直改**：Loom 侧（人工覆写或用户点报错）可通过 `POST /v1/ontology/audits/{audit_id}/feedback` 提交异议原因进入控制台“待纠偏队列”，**严禁由终端用户反馈直接自动改写线上本体**，防止提示注入或规避审批造成规则污染。
2. **自动拟定补丁 + 沉淀永久回归用例**：系统结合该次审计输入与原文条款，自动拟定结构化补丁（合并同义词/字段映射、追加例外条件、调整流程前置节点、或标为 `REJECTED` 负例指纹抑制重抽），同时将这笔真实审计单自动转化为一条永久 **Golden 回归测试用例**。
3. **历史回归 100% 全绿方可原子发布**：管理员确认补丁时，引擎先在纯代码沙箱中重跑该知识库历史全部 Golden 用例（确保修好新问题不破坏旧规则），全通过后生成新的本体快照随 `KbRelease` 原子切换上线，支持一键回滚。

---

## 5. 源文档换版联动与多知识库授权隔离

### 5.1 源文档/台账换版与废止联动（保住人工心血，阻断过期红线）
- **未改动条款/表列 → 自动无感继承**：同文档升版（`v1 -> v2`）时，基于章节与条款正文指纹比对，未发生实质变更的条款/列上已确认的 `ENFORCED` 术语、流程与规则自动平移绑定至 `v2`，零重复审核。
- **正文已修改条款/表列 → 自动降级回 `ADVISORY` 待复核**：源条款内容发生实质变化时，挂接其上的旧 `ENFORCED` 规则**自动降级为 `ADVISORY`**（打标 `source_changed_pending_review`），立即停止按旧条文硬拦截，并同步生成 `v2` 新草案供管理员一键对比切换。
- **源文档删除或废止 → 同事务立即停用**：在 `delete_or_abolish_document` 同一 PG 事务内，仅依赖该失效文档的流程与规则立即置为 `SUPERSEDED` 停用，杜绝“规程已废止但旧规则继续拦截”的合规漏洞。

### 5.2 多知识库作用域与授权交集门控
- **单库写隔离**：本体编写、审计单与纠偏版本严格按 `(tenant_id, kb_id)` 隔离，部门库修改互不污染。
- **显式只读继承**：业务线知识库可显式声明只读继承同租户的公共基础库（如集团通用制度库），求值时本库专项细则优先覆盖公共库总则。
- **零越权泄漏**：检索与 `kb_verify_process` 运行期严格以当前调用凭证的 `authorized_kb_ids` 求交裁剪可见本体模块——未获授权的知识库，其术语、流程与规则对调用方 100% 不可见。

---

## 6. 实用性验收原则

所有可执行本体能力均按 [PR11 知识治理规格](specs/PR11-governance.md) 以客观业务指标验收：
1. **确定性合规安全红线（零容忍）**：越权本体可见次数、已废止文档规则继续拦截次数、缺失关键参数时误判为放行次数、`ADVISORY` 规则触发硬阻断次数均须为 `0`。
2. **业务真实性与效率验证**：在同一脱敏业务集上对照 `基线混合检索`、`术语与台账口径对齐`、`完整可执行流程校验与审计演化` 三组，量化统计流程误判率、缺参精准追问率、人工纠偏后同类错误复发率及纯代码校验 P95 延迟（目标 `< 10ms`）。

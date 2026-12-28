# 企业级外部多模态知识库服务架构设计规范（ARCHITECTURE）

**Python 3.12 / FastAPI / Haystack 2.x**。部署现状见[运行清单](RUNTIME_MANIFEST.md)，PR16 后的目标与退出条件见[重构计划 §5](REFACTOR_PLAN.md)。容量、性能与平台兼容性按实际版本和负载验收。

---

## 第 1 章：设计目标、业务约束与核心架构原则

### 1.1 业务场景与文档复杂度
本组件作为独立的外部知识库底座，外挂服务于任意智能体平台（Dify、Coze、FastGPT、自研 ReAct Agent 等），承载国企生产与管理全生命周期文档：
- **长规范文档**：《电力安全工作规程》、国标/行标/企标（`GB/T`、`DL/T`、`Q/GDW`、`Q/CSG`）、继电保护作业指导书（100–1,000 页，强条款层级作用域、密集跨条款引用、**严禁召回已废止旧版**）。
- **复杂结构化表格**：继电保护定值单、主变压器预防性试验报告、设备台账 BOM（上半截 KV 表单头 + 下半截多级复合表头、跨行跨列合并单元格 `rowspan/colspan`、跨 3–10 页续表）。
- **扫描件与公文**：红头发文、圆/椭圆红章压字、倾斜/弯曲拍照件、满页斜向防泄密工号水印、老旧方正/WPS 导出的 CMap 乱码伪文字层 PDF、国产 OFD。
- **混合图文与课件**：设备拆解图文指导书、事故通报 PPT、知网学术论文、CAD 一次/二次接线图及电力专用文件（`.scd`/CIM/E/COMTRADE）。

### 1.2 工程边界
1. **容量演进模型**。1–50 TB 是分批导入的规划范围。原件字节、切块数量、向量维度、过滤选择性和在线并发分别测量。扩容与后端选择见 §12.2。
2. **离线与算力边界**：100% 绝对离线内网；外部 `PaddleOCR` 与 `MinerU` 为**热插拔接入**（双接 / 单接 / 均未接），均未接时自动退化至内网已有的 **`Qwen 3.5+` 多模态大模型**兜底；三者均无则对纯扫描件同步报错。
3. **权限与生命周期边界**：不做底层复杂 RBAC/文档级 ACL，直接透传外部智能体平台的多租户隔离键 **`(tenant_id, kb_id)`**；核心攻坚**新旧文档蓝绿热更新、跨文档标准废止替换（含乱序入库防复活）与局部修改单（`AMENDS`）强制联动**。
4. **模态分期策略**：
   - **一期（MVP 必保）**：Office 全系（`.docx/.xlsx/.pptx/.xlsb` + 97–2003 `.doc/.xls/.ppt`）、国产 `.ofd`、`.pdf`（原生数字 / 图文混排 / 扫描红头盖章 / 长规范 / 复杂表格）、图片（单/多页 TIFF/PNG/JPEG）、HTML/Markdown/CSV/TXT。
   - **二期（一期预留扩展槽）**：CAD（`.dwg/.dxf`）、知网（`.caj`）、电力专用文件（IEC 61850 `.scd/.icd`、CIM/E、COMTRADE 元数据）、以及按专题库可选开启的异步 **Topic Wiki 编译层**。
5. **交付**。uv 锁定依赖，API 与 Celery Worker 使用同一应用镜像分进程运行。通过 REST、Dify 与 Python MCP SDK 提供服务。

---

## 第 2 章：部署与 FastAPI 工程规范

~~~mermaid
flowchart TD
    client[业务系统 / 控制台 / MCP] --> api[FastAPI + Uvicorn]
    api --> service[应用服务]
    service --> online[Haystack AsyncPipeline]
    service --> pg[(PostgreSQL)]
    pg --> dispatcher[Outbox 投递]
    dispatcher --> redis[(Redis)]
    redis --> worker[Celery Worker]
    worker --> batch[Haystack Pipeline]
    batch --> os[(OpenSearch 全文及默认向量)]
    batch -.独立向量部署.-> vector[(Qdrant 或 Milvus)]
    online -.按代际选择.-> vector
    batch --> objects[(RustFS)]
    worker --> pg
    online --> os
    online --> pg
    online --> objects
    online --> models[内网模型服务]
    batch --> models
~~~

### 2.1 服务边界

[PR20](specs/PR20-runtime-upgrade.md) 以 PostgreSQL 19、OpenSearch 3.10.1 为升级目标。PG 保存业务状态、执行权和发布指针，RustFS 保存原件与构建产物，OpenSearch 承担全文及默认向量检索。独立向量服务按 §12.2 选装。Redis 负责 Celery 消息和按实际模型池共享的额度。Celery 管执行进程，Haystack 管算子图。API 与 Worker 共用应用镜像并独立伸缩。openGauss 按驱动、DDL 与事务语义单独验证。

### 2.2 请求与任务生命周期

- create_app 组装 FastAPI，Pydantic Settings 负责配置。共享客户端、异步连接池和只读模板由 lifespan 按进程初始化和释放。
- APIRouter 按业务分组挂载到 /v1。Pydantic 定义请求、响应与错误模型。用 Depends 注入身份、授权范围和请求级 SQLAlchemy AsyncSession。并发任务各用独立会话。应用服务管理事务，Alembic 在部署阶段单独执行迁移。
- 异步接口处理网络 I/O，同步 SDK 使用受限线程池。CPU 密集解析、OCR 和批量重建由 Worker 执行。Worker 在子进程独立创建连接，消息只携带运行 ID 与版本引用。
- 入库受理与 Outbox 同事务提交。Celery 按任务与构建版本幂等执行，恢复点写入 PG。客户端等待超时返回 202，后台继续执行。所有协议使用同一授权与版本门控。

### 2.3 领域边界

采用 [app 分包](PIPELINES.md)。Haystack 执行图，应用管理模板、策略与发布。结合文档定义与 SQLAlchemy Inspector 读取的授权元数据生成[领域本体](ONTOLOGY.md)，专家审核后发布映射。大表优先在源端聚合，批量同步复用数据平台。[建模流程](reference/07-semantica-and-assisted-modeling.md)

## 第 3 章：零配置无感自适应文档解析引擎（Ingestion & Parsing Engine）

### 3.1 统一文档结构

原生解码器、PDF/Office 转换与视觉算子统一输出版本化 2D `UnifiedDOM`，节点 `DOMNode` 直接携带内容、层级、出处、合并单元格 `TableGrid`、双层坐标/多边形、资源引用与排版特征。保留正文、页眉页脚、背景、隐藏内容和备注五层，默认检索正文。标题、段落、图像、表格和缺页占位均可追溯到原文。页框归一到 0–1000，精度区分元素、区域和页级。保留表格合并范围、标题与脚注。Haystack Document 承载切块文本与来源引用。

### 3.2 格式解码

1. 检查文件签名、加密、ZIP 路径穿越和解压预算。
2. 现代与旧版微软 Office（`.doc`/`.docx`/`.xls`/`.xlsx`/`.ppt`/`.pptx`）统一经 `office-oxide` 的 `from_bytes().to_ir()` 解码；`.xlsb`/`.ods` 由 `python-calamine` 解码。数字 PDF 由 `pypdfium2` 唯一取字与渲染，结合 `pdfplumber.find_tables()` 恢复矢量线框合并表并回填单元格文本；`pikepdf` 负责隐形层、加密与容器结构。HTML、Markdown、CSV、OFD 按格式选择轻量解析组件。
3. OFD 专用适配器提取版面、图像和签章元数据，扫描页送内网视觉服务。

4. **PDF 与图片零分支统一分页流**：
   - 图片（含多页 TIFF）在解码层伪装为“0 可见字符 + 全页位图”的逻辑 PDF 页，零 `if is_image` 分支复用全部视觉与结构 Pass；
   - 通过进程内 `pypdfium2` 与 `pikepdf` 执行逐页文本提取、按页光栅化与 `SliceSubPDF` 子 PDF 切片，避免外部短进程开销。

### 3.3 三级微观自动探针（纯 CPU 1–15ms/页，削减 85%–95% 无效外部 OCR）

1. **L2 页面级五维体检（单本 PDF 内按页微观分流）**：
   - **探针 1（隐形层与转曲检测）**：严格剥离 PDF 渲染模式 `Tr=3/7` 的陈旧不可见 OCR 层（存入 `LayerInvisible`）；统计长宽比 `< 12.0` 的非线框矢量闭合路径（`>= 150` 且可见字符 `< 20` 判为文字转曲页送 OCR）；单页路径 `> 50,000`（如嵌入 CAD 接线图）触发 OOM 熔断直接按 150 DPI 光栅化。
   - **探针 2（4 层级联中文 CMap 乱码探针，`< 0.5ms/页`）**：① 查字体字典 `Type0 + Identity-H` 缺失 `/ToUnicode`；② 显式坏字符 `U+FFFD`/PUA/`(cid:)` 占比 `>= 3%`；③ **补齐中文盲区**：GB2312 一级常用字（3,755 字）覆盖率 `< 55%` 直接判乱码；④ 边界区间 `[55%, 78%]` 用 随包分发的 **2MB 静态 CJK Bigram 哈希表**测二元组命中率，`< 18%` 判为方正/WPS 汉字偏移乱码，按页丢弃原生层升级全页 OCR。
   - **探针 3（斜向水印零损剥离）**：数字页按 OCG 水印图层 / Form XObject 复用 / 倾斜角 `[15°,75°]` + 半透明 + 跨页重复直接打标 `LayerBackground` 剔除；扫描页按浅灰中峰阈值定向抑制。
   - **探针 4（投影方差歪斜角检测，8–15ms）**：仅对 `|θ| >= 0.8°` 且高信噪比页向外部 PaddleOCR 按需开启 `use_layout_deform / useDocOrientationClassify`，端正页关闭以省 20%–35% 外部延迟。
   - **探针 5（红头/红章像素探针，3–5ms）**：在 600px 缩略图执行双空间掩膜 `(H∈[0,12]∪[166,179] ∧ S≥55 ∧ V≥50) ∧ (R-max(G,B)≥45)`，**仅对有红章页开启 `useSealRecognition: true`**，压黑字时并行 R 通道去红校验。
2. **L3 元素/块级自触发精修 Pass（4 阶段线性 `PassRunner`，零重型 DAG）**：
   - `Stage 1 Normalize`：编码 NFC 归一、页眉页脚（Y 坐标带 + 跨页 SimHash）归入 `LayerFurniture`、水印归入 `LayerBackground`。
   - `Stage 2 VisionEnrich`：连续扫描页区间合并（Range Coalescing），调度热插拔 `VisionProvider`（见第 4 章）并将结果无感写回 DOM。
   - `Stage 3 StructureRepair`：
     - **跨页续表缝合**：5 重判据（显式 `续表` 标 / 首尾贴边无间隔 / 列宽对齐 / 表头兼容）拼接跨页表，自动剔除续页重复表头并修复跨页腰斩残行；
     - **定值单/试验表 KV+明细变点切分**：计算每行结构指纹（列数、奇偶列长度比、冒号键特征、数值列占比），在突变变点处将单一大表自动解耦为 `TitleBanner + KVHeader + MultiHeaderDetailGrid + KVFooter`，并将 `KVHeader`（变电站/主变号/保护型号）作为元数据作用域注入下部明细块；
     - **零 LLM 统一标题层级归一与自然退化树**：融合容器大纲/PDF 书签三级校验（`FULL/SKELETON/IGNORE`）+ 多族中英文条款正则投票（`第X章/节/条`、`1.1.1`、`（一）`）+ 排版字号聚类 + 伪层级退化守卫 + 代价最优折叠留存 `key_items`。**取消“建树 vs 不建树”业务开关**：300 页安规自然长成 4–5 层深树，3 页通知自然退化为 1 层浅树，Excel/PPT 自然形成 `Workbook→Sheet→Table` / `Deck→Slide` 树。
   - `Stage 4 SemanticEnrich`：提取跨条款/跨标准显式引用边（`CITES`/`AMENDS`/`SUPERSEDES`）与零内置词表动态骨架打标（见第 5 章）。

### 3.4 32 页滑动窗口流式引擎（`WindowedPassRunner`）与统一 `HybridChunker`

- 默认窗口上限 32 页，按像素和内存预算收缩。资产与闭合节点分批溢写，跨窗口保留标题栈和未闭合表格。整文档加载的解析器按实测内存限制并发。
- **唯一一套树感知切块器 `HybridChunker`**：遍历统一 DOM 的 `LayerBody` 树：① 维护祖先标题栈，将完整路径（`《变电安规》 > 第6章 > 6.2.3 条`）自动前置注入每片（超长条文续片重挂祖先链）；② 表格节点通过 **`safeCut` 级联计算 `spanThrough[i]`** 绝不拆断 `rowspan` 合并行，每片自动克隆多级表头、KV 头上下文及表底注，并同步展开为 STR 行列路径文本；③ 同父级过短兄弟段落合并至目标窗口（默认 `512–800 tokens`）。

---

## 第 4 章：可插拔外部视觉感知 SPI 与 `Qwen 3.5+` 多模态兜底体系

### 4.1 `VisionProvider` 能力注册与四态优雅运行矩阵

按 OCR、表格、版面和签章能力注册提供方，报告健康状态、批量上限、定位精度和模型版本。视觉适配器按区域或页返回带来源的结构补丁。

| 外部接入形态 | Office / OFD / 纯数字 PDF | 数字 PDF 内嵌表格 | 扫描 PDF / 纯图片 / 乱码页 / 嵌图 |
| :--- | :--- | :--- | :--- |
| **① 双接（PaddleOCR + MinerU）** | 100% 本地零成本无损直提 | 矢量线框优先本地；无线/复杂表走 `PaddleOCR` | 常规扫描/红章页走 `PaddleOCR`（开启 `Serving.return_urls: true` 防 Base64 OOM）；多栏密集公式/超难扫描表及低置信度升级页用 `SliceSubPDF` 打包走 `MinerU`（互为热备，严禁跨引擎混比置信度分数） |
| **② 仅接 PaddleOCR** | 100% 本地无损直提 | 统一路由 `PaddleOCR (SLANeXt)` | 全量路由 `PaddleOCR` 分片并发 |
| **③ 仅接 MinerU** | 100% 本地无损直提 | 本地线框 + 复杂表路由 `MinerU` | 全量 `SliceSubPDF` 批量路由 `MinerU`（红章像素探针仅打标“含章”） |
| **④ 两者均未接 → `Qwen 3.5+` 兜底** | 100% 本地无损直提 | **本地纯 CPU 矢量线框交点 + 坐标投影表格重建**（零外部调用） | 自动路由至内网 **`Qwen 3.5+` 多模态接口**（受下方防幻觉铁笼约束） |
| **⑤ 三者均未配置 / 全不可用** | 100% 本地无损直提 | 本地纯 CPU 矢量线框表格重建 | **上传入口 `< 15ms` 同步拦截返回 `HTTP 422 ERR_NO_VISION_PROVIDER`** |

### 4.2 `Qwen 3.5+` 多模态兜底防幻觉铁笼与无视觉同步拦截
1. **三级 `BBoxPrecision` 溯源降级**：严禁要求 VLM 输出单元格级 BBox（防 Output Token 暴涨 5 倍截断与漂移）；正文与表块降级为 `PrecPageAnchor`（或通过 CPU 形态学 6ms 粗提表框 `PrecRegionBand`），跨页续表缝合在 `PrecPageAnchor` 下自动切换为纯 DOM 序列拓扑判据。
2. **渲染分辨率与采样参数铁笼**：
   - 正文页 `150 DPI`、密集表页 `200 DPI` JPEG (`q=85`，宽高 28px 对齐，单页 ~2.7k–4.5k Vision Tokens)；`> 35` 行超密扫描表按水平投影波谷**拆为双重叠条带**分别识别再合并；
   - 锁定 **`temperature = 0`** 且 **`repetition_penalty <= 1.02`**（严禁高重复惩罚导致模型篡改 `<tr><td>` 标签与定值单重复数字！）；
   - 开启 `stream = true` 客户端实时 **N-gram 复读机断流器**（连续重复片段立即断开并切低倍率重试），单页结果按 `SHA256(page_img + model_ver)` 缓存进 RustFS。
3. **`POST /v1/documents` `< 15ms` 同步预检**：当系统无任何可用 `VisionProvider` 时，接收文件头后零渲染执行：① 秒拦纯图片；② 检查 `.docx/.pptx/.ofd` ZIP 内可见文字 `< 30` 字且含大图（识破“Word/OFD 套壳扫描件”）；③ 对 PDF 执行 **16 页分层均匀抽样 `/Contents` 算子扫描**（剔除 `3 Tr` 隐形层）。纯扫描件当场同步返回 `HTTP 422 ERR_NO_VISION_PROVIDER`；混合 PDF 默认 `vision_policy=strict` 拦截返回 `422 ERR_PARTIAL_VISION_REQUIRED`，调用方显式传 `allow_partial` 时才放行数字页入库并在扫描页位置插入 `NodeVisionSkip` 显式占位符。

---

## 第 5 章：零预置词表自生长标签体系与语料自举词库

彻底抛弃“研发手工预造内置行业词表”，保持引擎 **100% 行业中立（Domain-Agnostic）**，标签在文档解析生成统一 DOM 之后自动生长：

### 5.1 三源解析后打标与 DOM 子树作用域继承
1. **来源 1（最高优）**：上游调用方透传的 `caller_tags` / `caller_attrs`。
2. **来源 2（`< 1ms` 纯通用编码规则）**：无行业绑定的通用正则——提取文件形态、公历年份、通用标准编号语法（如 `[A-Z]{1,4}(?:/[A-Z]{1,4})?\s*\d+(?:\.\d+)*-\d{4}`，通吃 `DL/T`、`GB/T`、`SH/T`、`Q/XXX`、`IEC`）及中文红头发文字号（`XX〔2025〕18号`）。
3. **来源 3（`< 900 Tokens` 骨架调 1 次 `Qwen 3.5+`）**：
   - 从统一 DOM 抽取 5 槽位紧凑骨架（文档名 + 红头/封面元数据 + 顶层 `H1–H3` 目录树含 `node_id` + 首尾摘要 + 表题列表），总量硬控 `< 900 Tokens`；
   - **同模板表单指纹缓存**：对高重复表单（如数万份同模板试验报告）计算骨架结构 `xxhash64` 缓存，省掉 **60%–80%** 打标 LLM 调用；
   - **单次调用解决跨章污染**：同一 JSON 响应同时输出全局 `doc_tags` 与顶层 `H1 section_tags(node_id)`（仅增 ~100 Output Tokens）；`HybridChunker` 遍历 DOM 树时压栈继承、出章弹栈，第 5 章“主变压器”绝不污染第 9 章“电力电缆”；无 LLM 环境自动降级为 DOM 标题中心词 + TF-IDF/TextRank。

### 5.2 动态标准标签池（Canonical Tag Registry）与 `Spec-Diff Veto`
- **锁死 5 大跨行业通用元维度**：`doc_type`（文档形态）、`subject`（核心对象）、`business_activity`（业务活动）、`spec_param`（关键规格参数）、`org_domain`（业务领域），从根源消灭自定义 Key 碎片化。
- **动态复用防碎片**：按 `(tenant_id, kb_id)` 隔离标准标签池；每次打标前拉取池内 **Top-15 高频锚点 + Top-25 向量近邻已有标签**注入 Prompt 强制优先复用，并顺带抽取文内显式简称（`inline_aliases`，如“以下简称‘主变’”）。
- **后台异步同义归并 + 硬核护栏 `Spec-Diff Veto`**：后台合并高余弦相似度候选标签前，前置确定性规格/反义词否决器——**凡数字、单位（`110kV` vs `220kV`）、`#1/#2` 编号、相别或正反修饰词（高/低、内/外、主/备）不一致，100% 硬件否决合并**；合法同义归并后，查询侧 `TERMS` 扩展 0ms 生效，夜间静默刷 Payload。

### 5.3 受控术语查询期对齐与轻量可执行本体构建（替代 IK 分词器热更）
- **废除高噪声无监督造词与底层分词器热更**：不再使用 `DF+PMI+左右邻字熵` 自动挖词并通过 `remote_ext_dict` 动态改写 OpenSearch `analysis-ik` 分词器（避免多租户串味及索引/查询分词漂移带来的 `legacy_subtokens` 补丁债务）。
- **受控术语与可执行本体双轨协同**（详见 [ONTOLOGY.md](ONTOLOGY.md)）：
  1. 专业名词与同义缩写统一收归按 `(tenant_id, kb_id)` 隔离（支持显式只读继承同租户公共基础库）的 `kb_concepts` 术语与实体锚定表，仅在**查询期（Query-Time）**做带授权门控的同义词扩展、释义注入及 `kb_query_table` 字段口径校验；
  2. 主入库链路先完成解析并秒级发布 `ACTIVE`，随后由后台 **P2 低优异步队列**基于章节与表格结构特征按需抽取术语、对象关系、流程节点与候选规则，过 `OntologyQualityGate` 后以 `ADVISORY` 影子审计态自动上线，并通过运行期审计纠偏与 Golden 回归门禁渐进演化为 `ENFORCED`。

---

## 第 6 章：存储架构、数据模型 DDL 与新旧文档生命周期一致性

### 6.1 「热内联 / 冷对象」存储边界
- **热数据**。OpenSearch 保存召回与证据定位所需的正文、标题、版本和出处。独立向量目标只保存向量、标识及过滤元数据。压缩率、索引驻留内存、原生内存、页缓存和双代磁盘峰值分别实测。
- **冷重资产（RustFS v1.1.0）**：
  - `kb-raw/{sha256[0:2]}/{sha256[2:4]}/{sha256}`：原始文件去重存储；
  - `kb-docpack/{sha256[0:2]}/{sha256[2:4]}/{doc_uid}_v{doc_version}_{build_uid}.zip`：**按构建隔离的单文档 Indexed ZIP64 归档包**（条目级独立 Zstd/Store 压缩，严禁单流 `.tar.zst`），打包存放完整 `Unified DOM`、超大表格完整 HTML、裁剪图与高清页图，支持尾部目录 HTTP Range 精确随机跳读，将亿级小对象压降至千万级防 `xl.meta` inode 爆炸（注：现存旧路径 `{doc_uid}_v{ver}.zip` 将在重构 PR03/PR06 统一迁至含 `{build_uid}` 隔离键，详见[领域边界与契约基线](DOMAIN_CONTRACTS.md)）；
  - `kb-parquet/{tenant_id}/{kb_id}/{build_uid}/{table_uid}.parquet`：按构建隔离的规整结构化明细表。

### 6.2 PostgreSQL 数据模型

数据库结构由[已发布迁移](../migrations/versions/)与[领域模型](../app/models/)定义。入库任务、构建、文档有效性、库绑定和事件投递按[领域契约 §4](DOMAIN_CONTRACTS.md)分别转换。任务心跳只更新租约和必要进度。为到期重试、过期租约与在途事件核对真实执行计划、锁等待及 WAL。部署前按实际 revision、扩展和存量数据演练升级与恢复。

### 6.3 索引布局

[当前映射](../app/integrations/opensearch.py)与[写入核验](../app/services/publication/indexer.py)是 OpenSearch 基线。按代际固定目标、分词器、距离函数、向量维度与精度。独立向量模式下新建仅含词法和证据字段的 OpenSearch 目标，向量写入一个选定引擎。分片、副本、量化和刷新策略依据真实负载决定。每个引擎分别核验过滤、持久化及可见性。

### 6.4 跨库一致性与新旧版本生命周期闭环
1. **幂等标识**。同一 `build_uid` 与块序号生成稳定索引 ID，保留证据 `chunk_uid`。每个必要目标均按构建清单核验，发布前在 PG 事务内复核证明与当前绑定。
2. **蓝绿热切换 + 乱序替代防复活**：新版解析写入 `doc_version = v2` 至检索引擎后，在 PG 同事务切 `active_version = v2` 并落 Outbox 清理 `v1`；当新标准声明替代旧标准时，在统一文档血缘表 `kb_doc_references` 登记 `SUPERSEDES` 关系（支持目标旧文档未入库时按 `dst_std_key` 延迟匹配、保留 `.1/.2` 分册号并豁免“征求意见稿”；PR 03 增量迁移将存量 `kb_pending_lineage_tombstones` 合并入 `kb_doc_references` 后移除），后续乱序补传的历史旧版入库前先查替代血缘，命中直接标为 `ABOLISHED`；宿主规程被替代时事务内**级联废止附属 `AMENDS` 修改单（`SUPERSEDED_CASCADE`）**并同步停用关联的旧本体规则。
3. **读侧门控**。PG 批量核验授权范围、有效期、版本和生效构建。返回前复核新增引用与修订单。

---

## 第 7 章：召回与检索编排

### 7.1 受控召回

词法、向量、补召回和跨库检索逐库固定获授权的租户、知识库、代际与过滤条件。向量命中按稳定 ID 批量取回正文并核验构建。沿用有限候选集的 PG 门控，最终证据再次复核版本和授权。跨引擎按同一问集校准融合策略，历史模式单独授权。

### 7.2 Haystack AsyncPipeline 十步检索模板

1. **`QueryAnalyzeOp`（`< 5ms` 零 LLM）**：正则提取文号、条款号、年份；按 `(tenant_id, kb_id)` 从内存加载语料自举同义词表执行带衰减权重扩展，并对刚热更的词自动构建 `dis_max(整词^2.0 OR 历史碎词短语^1.6)` 兼容老文档。
2. **`LightweightRouterOp`（零 LLM 四级分流）**：分为 `ExactAnchor`（点名文号/条款）、`StandardHybrid`（常规）、`TabularQuery`（表格过滤/统计）、`DeepMultiHop`（跨文档归因）。
3. **`ParallelRecallOp`（`AsyncPipeline` 并行扇出）**：同时拉取多字段加权 BM25（`doc_title^3 + heading_path^2 + chunk_text^1` + `match_phrase/slop`）、Dense 向量 ANN 及精确文号保送池（`Protected Pool`）。
4. **`PGPrimaryKeyGateOp`（`~0.2ms`）**：剔除任何刚被删除、换版或废止的幽灵候选。
5. **`AdaptiveHybridFusionOp`（锚点保送 + DBSF 归一化 + Margin 动态加权 + 软提权）**：
   - 精确匹配用户指定文号+条款号的现行块进入 `Protected` 保送集；
   - 各路分数经 **DBSF 3-Sigma 分布归一化**统一映射至 `[0, 1]`：
     $$\hat{s}_k(d) = \text{clamp}\left(\frac{s_k(d) - (\mu_k - 3\sigma_k)}{6\sigma_k},\ 0,\ 1\right)$$
   - 基于头部置信度陡峭度 $\Delta_k = \hat{s}_{k,(1)} - \hat{s}_{k,(10)}$（借鉴 ACL'26 `QuDAR`）动态调整 $w_{\text{bm25}}$ 与 $w_{\text{dense}}$；
   - 对自动识别出的领域标签执行**软提权（Soft Boost `× 1.15~1.25`，绝不做硬过滤以防误杀通用总则条款）**。
6. **`HierarchyAndRefWalkOp`（上下文重构与合规安全防线）**：
   - 同父子块命中超阈值自动上卷父条款，深层条款自动补全父章总则导言；
   - 沿 `kb_doc_references` 执行 1–2 跳 **`RefWalk` 引用闭包**拉取被引用的条款/附表；
   - **安全生产强保障**：只要命中条款挂有有效的 `AMENDS` 局部修订通知，**强制置顶共召回**，绝不把生产安全寄托于大模型自觉追查！
7. **`StatMultiHopOp`（仅 `DeepMultiHop` 首轮置信度低时触发）**：借鉴 SAG2 零 LLM 统计扩展，从高分种子抽取高 IDF 实体短语并发补查一轮 `AND` 交错召回。
8. **`CrossEncoderRerankOp`**：调用内网 Reranker 对 Top-50 精排，**硬卡 `450ms` 超时**，超时/熔断无缝回退至融合排序。
9. **`CholeskyDPPOp`（`< 1ms` 矩阵运算）**：对 Top-K 执行局部贪心 Cholesky DPP 多样性重排，防止同一文档雷同段落霸榜。
10. **`DualCitationPackOp`**：组装精简文本给 LLM（仅带 3-token `[ref:c1]` 短锚点），将完整 `doc_id`、现行/废止标识、`page_no`、`prov_boxes` 高亮坐标与 RustFS 预签名原页截图 URL 放入独立旁路结构 `_meta.citations` 直达前端 UI。

---

## 第 8 章：结构化表格查询

针对 50TB 场景下百万级 Excel/跨页参数表查询（彻底规避 PG 动态 `CREATE TABLE` 导致的 `pg_attribute` 4,600 万行与 90GB `relcache` OOM）：
1. **零配置双轨分流**：`rows < 20` 或异构规程限值表仅转 HTML + STR 行列三元组入检索库；`rows >= 20` 且表头规整的台账/试验明细表，在清洗脏数值（剥离量纲后缀 `kV/MVA/Ω` 并保留原列）后导出标准 `.parquet` 存入 RustFS，并在 PG `kb_tables_meta` 写入 1 行目录元数据。
2. 通过 kb_tables_meta 校验范围和版本。DuckDB 只读查询已授权的 Parquet，限制外部文件、网络、扩展、资源预算和结果大小。Pydantic 校验 DSL，字段由目录白名单映射，值参数绑定，SQLGlot 辅助方言校验。

---

## 第 9 章：共享内网算力反压治理（QoS）与多实例高可用自愈

### 9.1 保护客户内网公共模型池（Redis `ZSET` 租约 + Min-RTT AIMD + 三级 QoS）
绝不使用单进程信号量或崩溃易泄漏的 `INCR/DECR` 计数器，采用轻量 **Redis Lua `ZSET` 加权租约信号量**（自动驱逐超时死租约；VLM 视觉页 `weight = 3`，文本打标/Embed `weight = 1`）：
- **三级严格优先级水位**：
  - `P0_ONLINE`（在线检索 Query Embedding / Rerank）：独占 `reserved_p0` 保底槽位，**无视离线退避，绝对不卡前台用户**；
  - `P1_FASTTRACK`（聊天窗口即时上传小文件）：抢占中优槽位；
  - `P2_BULK`（后台批量存量刷库）：仅消费空闲剩余配额。
- **延迟膨胀前置退避（Windowed Min-RTT AIMD）**：不依赖客户内网网关配置 429，实时追踪每个外部模型池的滑动基准 RTT——当 `ewma_rtt > 2.5 × base_rtt` 即温和乘性缩窗礼让前台智能体；遇 `429/503` 触发带 3s 节流锁的全局指数退避冷却；叠加**日夜潮汐配置**（日间微批 8–16，夜间 64）与 `Celery 批量队列暂停消费` 防止 Worker 领任务占内存空等。
- **五舱独立熔断有损降级**：`llm_tagging` 熔断时零阻塞跳过（夜间异步补标）；`embedding` 宕机自动降级纯 OpenSearch BM25；`reranker` 超 450ms 自动回退融合排序。

### 9.2 多实例派发、恢复与缩容

- PG 以受理事务中的 Outbox 保证可恢复投递。多派发器按短租约分批认领，Broker I/O 在事务外。成功与失败回写均校验认领凭证及有效期。滞留任务经同一路径登记补投，限制在途量、扫描量与补投速率。
- 满批且有余量时继续派发。空闲时退避，允许 PG 通知唤醒，定期扫描兜底。Celery 按 ID 投递，Worker 在 PG 认领入库任务并获得新 `run_epoch` 和 `build_uid`。缩容先停领，允许在途完成，超期由对账回收。迟到持有者的续租、发布与清理均须拒绝。
- 对模型池以共享时钟计租约。配额状态失联或空实例接管时暂停新批量调用，核对旧请求后逐步恢复。原件以对象键串行协调写入和回收，引用或租约状态不明时推迟删除。故障反例见 [PR17](specs/PR17-ownership-recovery.md)。

---

## 第 10 章：外部智能体接入协议（REST OpenAPI & 原生 MCP 工具契约）

### 10.1 双态入库与 Dify 兼容检索 REST API
- **文档入库 `POST /v1/documents?wait_timeout_ms=8000` 与 `POST /v1/documents/upload`**：
  - 前置 `< 15ms` 同步预检（加密/坏包/无视觉纯扫描直接同步返回 `422`，超限返回 `413`）；
  - 受理固定原件引用、方案、代际与提交幂等键，返回 `doc_uid`、`run_uid`、`release_code`（未认领前 `build_uid` 可为空）；客户端统一通过 `GET /v1/runs/{run_uid}` 查询进度、通过 `POST /v1/runs/{run_uid}/cancel` 主动取消；
  - 控制台默认 `wait_timeout_ms=0` 直返 `202 Accepted` + `run_uid`；可选短等待仅观察已提交运行结果，超时平滑返回 `202 Accepted`；
  - 批量同步基于 `(tenant_id, kb_id, client_doc_id) + sha256` 及提交幂等键防重，通过 `kb_outbox_events` 同时提供 **2s 微批防风暴 Webhook** 与 **`GET /v1/events?after_seq=...` 增量拉取游标**（完美穿透国网单向防火墙隔离区）。
- **编排态直连检索**：提供标准 `/v1/retrieve` 及开箱即用的 **Dify 外部知识库协议 `/v1/dify/retrieval`**。

### 10.2 无状态 MCP (`Streamable HTTP`) 原生工具契约（现行 5 工具 + PR 11 目标第 6 校验工具）

砍除易引发百万库翻页死循环的 `kb_list_docs`，将引用追溯内化至 `kb_read`，收敛为 **4 个高正交、强防爆核心文档/证据工具 + 1 个有界授权知识库发现工具 `kb_list_kbs` + 1 个面向 Loom 的纯代码确定性流程校验工具 `kb_verify_process`（PR 11 落地，全集封顶 6 工具）**（全链路由服务端硬卡 Token 天花板 + 双层 Citation 物理隔离，详见[领域边界与契约基线](DOMAIN_CONTRACTS.md)与[可执行本体规范](ONTOLOGY.md)）：

| 工具名 | 核心职责 | 关键入参 | 服务端防爆与智能设计 |
| :--- | :--- | :--- | :--- |
| **`kb_search`** | 主力混合检索 + 分面透视 + 本体语义下发 | `query`, `kb_ids[]`, `filters` (标签/年份/文号), `top_k` (≤10), `include_abolished` | 硬上限 `<= 3.5k tokens`；自动附带命中文档的**标签分面统计 `facets`**、置顶挂接 `AMENDS` 修订补丁警示，并在 PR 11 自动附带命中的 `certified_terms` 官方释义与 `matched_processes` 流程契约卡；文本内仅嵌 `[ref:c1]`，BBox 走 `_meta.citations`。 |
| **`kb_inspect_doc`** | 查看文档目录树与表格清单 | `doc_uid`（兼容 `doc_id`）, `part` (分片页码) | **短文档（`total_tokens <= 2000`）单次直接内联返回全文**（省掉多余 Tool Call）；长文档返回折叠目录树 + 内含结构化表清单（`table_uid` + 列名）。 |
| **`kb_read`** | 按条款/节点/页码精读与引用追踪 | `doc_uid`（兼容 `doc_id`）, `node_id` 或 `page_range`, `cursor` | 硬上限 `<= 6k tokens`（段落/表行安全截断）；自动附带父章前提导言、**强制置顶关联 `AMENDS` 修订通知**、返回文内 `refs_out` 跳转句柄与无状态 HMAC `next_cursor`（含下一节标题剧透、版本变更检测与 `STOP_IF_SUFFICIENT` 止损提示）。 |
| **`kb_query_table`** | 结构化大表精确筛选与聚合计算 | `table_uid`（兼容 `table_id`）, `filters[]`, `group_by[]`, `aggregations[]`, `order_by`, `limit` (≤50) | Parquet+DuckDB 只读沙箱执行；模糊列名自动纠偏并在 PR 11 受本体口径/单位/连接键强校验；超 50 行硬截断并**自动附带全量命中行的数值统计摘要 `summary_stats`（count/min/max/avg/sum）**。 |
| **`kb_list_kbs`** | 发现当前连接已授权的知识库摘要 | `keyword`（可选名称/标识过滤） | 仅返回当前鉴权主体有权限访问的知识库清单（`kb_id`、名称、文档/切块/表格统计、当前发布编码与默认库标识），用于多库路由，**绝不枚举文档列表**。 |
| **`kb_verify_process`**（PR 11 目标） | 确定性业务流程与合规规则校验 | `process_code`, `current_stage`, `proposed_action`, `actor_role`, `facts`, `kb_ids[]` | 纯 Python 确定性代码求值（零 LLM、毫秒级）；校验多前置会签条件、跨文档子流程挂接与“细则覆盖总则”规则，返回 `VERIFIED`/`BLOCKED`/`NEEDS_INPUT`/`REQUIRES_APPROVAL` + `explain` + 原文引用 + `audit_id`（`ADVISORY` 规则仅告警不硬拦）。 |

### 10.3 白盒诊断与测试控制台专用 REST 接口（仅 `KB_ENABLE_CONSOLE=true` 或内网管理鉴权放行）
- **`POST /v1/retrieve` 扩展参数 `debug_trace: true`**：在响应中附带 `trace.stages[]`，逐算子返回 `stage_name`、`duration_ms`、词法/同义词扩展词、各路原始分与 DBSF 归一化分、QuDAR 动态权重 $(w_{\text{bm25}}, w_{\text{dense}})$、标签 Soft Boost 乘数、`RefWalk` 与 `AMENDS` 补召回列表、Rerank 前后名次位移及 Cholesky DPP 剔除明细。
- **`GET /v1/documents/{doc_id}/dom`**：读取统一 DOM 目录树、5 级 `ContentLayer` 节点分布、表格 KV+明细拆解结构及 `Warnings` / 页级微观探针路由轨迹。
- **`GET /v1/documents/{doc_id}/chunks`**：分页拉取该文档经 `HybridChunker` 生成的全部检索块（含 `heading_path`、`tag_facets`、`prov_boxes`、Token 数）。
- **`GET /v1/documents/{doc_id}/pages/{page_no}/preview`**：按需从 RustFS Indexed ZIP64 `DocPack`（或流式 `pdfium-cli`）返回单页预览图，供前端叠加绘制 BBox 高亮框。
- **`GET /v1/admin/qos/metrics` & `GET /v1/admin/tags/pool`**：实时输出热插拔视觉引擎健康态、Redis `ZSET` 共享算力池 `P0/P1/P2` 并发水位与 RTT 退避曲线、标准标签池与待决废止墓碑列表。

---

## 第 11 章：内置测试与白盒调优前端架构（React + Animate UI Base UI）

### 11.1 定位与零容器嵌入式托管架构
该前端并非重型终端用户门户，而是面向**研发联调、解析质检、检索调参、MCP 沙盘测试及客户离线 POC 现场验收**的白盒工作台（KB Workbench & X-Ray Console）：
- React 控制台经 pnpm 构建至 web/dist，随镜像交付。FastAPI StaticFiles 按配置挂载 /console/，深链回退限定在该路径。
- **100% 离线合规规范**：所有图标（`@animate-ui/icons-lucide-*` / `lucide-react`）、界面与等宽字体（WOFF2 本地子集）及画布渲染脚本均离线打包进 `web/dist`，**严禁引用任何 Google Fonts 或外网 CDN 资源**。

### 11.2 前端技术栈与 Animate UI (Base UI) 工程规范
严格遵循 Animate UI v2（`https://animate-ui.com/docs`）的 **Base UI 原语路线**与动效克制纪律：

| 层次 | 选型与锁定版本 | 工程职责与规范要点 |
| :--- | :--- | :--- |
| **框架与构建** | `React 19` + `TypeScript 5.x` + `Vite 6` | 本地研发 `vite.config.ts` 代理 `/v1/*` 与 `/mcp` 至 `api:8080`；构建产出纯静态 SPA。 |
| **样式引擎** | `Tailwind CSS v4`（`@import "tailwindcss"`） | Tailwind v4 的独立 `translate` 属性与 Motion 的 `transform` 正交组合，弹窗居中与位移零冲突。 |
| **无头原语底座** | **`@base-ui/react` (`^1.8.0`)** | Base UI 1 正式版（禁用 v1 beta `@base-ui-components/react`），提供无障碍、键盘友好的 `Dialog`、`Drawer/Sheet`、`Popover`、`PreviewCard`、`Tooltip`、`Tabs`、`Accordion`、`Collapsible`、`Select`、`Menu`、`Switch`、`Progress`、`Toast`。 |
| **动效原语层** | **`@animate-ui/react` (`^2.0.0`)** + **`motion` (`^14.0.0`)** + `@animate-ui/cli` | 采用 shadcn/ui Base UI 风格（`components.json` 配置 Base UI 底座及 `"registries": { "@animate-ui": "https://animate-ui.com/r/{name}.json" }`），执行 `pnpm dlx @animate-ui/cli@latest animate all` 自动将组件原语导入切换为 **`@animate-ui/react/primitives/base-ui/*`** 并清除冲突的 `data-starting-style` / `tw-animate` 过渡类；直接复用内置 `TabsHighlight`、`CopyButton`、`SlidingNumber`、`CountingNumber`、`AutoHeight`、`ScrollFade`、`CodeBlock`、`ThemeToggler` 及 `<AnimateIcon animateOnHover asChild>`。 |
| **数据与大数据渲染** | `@tanstack/react-query` v5 + `@tanstack/react-router` + `@tanstack/react-virtual` | 负责 `202 Accepted` 入库轮询与缓存；**千页 DOM 树、万级 Chunk 列表与宽表预览必须使用虚拟滚动**，杜绝浏览器主线程卡顿。 |

- **企业级亮色后台视觉与 UX 规范（对标电网平台 `nw-*` 设计系统）**：
  - **按业务功能划分的 5 大平铺一级菜单**：`知识库管理`（默认首页，左知识库目录 + 右文档列表/上传抽屉/原文解析详情）、`检索测试`、`词库与标签`、`开放接入`（MCP 联调与 API 接入指南）、`系统监控`（解析引擎与任务队列），本地单用户工作空间不展示多余多租户外壳与冗余顶栏；
  - **高可读性排版与渐进式披露**：全站正文、表格主列、按钮、输入框与下划线 Tabs 统一采用 `14px` 基准字号（控件高 `36px`）、`#FFFFFF` 主画布 + `#F5F7FB` 侧栏 + `#2264E5` 电网蓝主色；主界面只保留自然中文业务信息，底层 10 算子耗时、分数拆解、页级探针轨迹与原始 JSON 均收纳于右侧滑出抽屉 `AppDrawer` 按需展开。

- **高频调试工作台动效纪律（Motion Gate）**：
  - 应用根部统一包裹 `AnimateUIProvider`（`@animate-ui/react/provider`，对齐 [DESIGN.md](../DESIGN.md) 云桌面性能预算设置 **`tempo={0.75}`**）与 `ReducedMotionConfig`（完整响应系统 `prefers-reduced-motion` 无障碍设置）；
  - 高频操作（Tab 切换、DOM 树折叠展开、菜单高亮、快捷键面板）仅使用短促物理弹簧 `spring.press` / `transition.menu` / `spring.highlight`，**禁止无意义的入场等待与 hover 缩放抖动**；所有动效参数从 `@animate-ui/react/utils/motion` Token 读取并通过 `useTempoTransition()` 继承全局节拍。

### 11.3 五大核心测试与白盒调优工作台设计

1. **多租户沙箱与视觉/QoS 监控台（Sandbox & Health Dashboard）**：
   - 顶部全局 `Select` 快速切换模拟 `tenant_id` / `kb_id`；
   - 实时展示热插拔 `VisionProvider` 在线矩阵（`PaddleOCR` / `MinerU` / `Qwen 3.5+ VLM` 当前活跃降级档位）以及 Redis `ZSET` 共享算力池 `P0/P1/P2` 并发水位、Min-RTT 退避系数（采用 `SlidingNumber` / `CountingNumber` 与 Base UI `Progress` 平滑刷新）。
2. **无感解析 X-Ray 双栏对照检查器（Ingestion & Unified DOM X-Ray）**：
   - 拖拽批量上传测试文档，支持切换 `wait_timeout_ms=8000` 同步直通车、`vision_policy=strict|allow_partial`，直观验证无视觉引擎时 `<15ms` `HTTP 422 ERR_NO_VISION_PROVIDER` 拦截反馈；
   - **左栏（原页可视化溯源画布）**：渲染原页预览图并叠加 SVG 归一化 `[0, 1000]` `prov_boxes` 彩色框（用线型区分 `PrecExactElement` / `PrecRegionBand` / `PrecPageAnchor`），提供 **5 级 `ContentLayer` 图层显隐开关**（`BODY` / `FURNITURE` 页眉页脚 / `BACKGROUND` 水印 / `INVISIBLE` `Tr=3` 隐形层 / `NOTES`），一眼验收水印剥离、红章识别与 CMap 乱码重识效果；
   - **右栏（Base UI + Animate UI `Tabs` 滑动高亮切换 4 视图）**：
     - `DOM Tree`：基于 `@animate-ui/react/primitives/base-ui/collapsible` 的自然深浅退化目录树，点击任意条款节点左栏自动跳页高亮 BBox；
     - `Table & KV Lab`：对比定值单/试验表自动拆出的 `KVHeader` 与 `MultiHeaderDetailGrid`、跨页续表缝合 HTML、STR 行列三元组及 `.parquet` 数据预览；
     - `Chunks`：虚拟滚动检视 `HybridChunker` 切片、前置注入的 `heading_path` 祖先链与 Token 统计；
     - `Trace & Warnings`：展示逐页三级微观探针耗时、外部引擎路由明细（原生 vs PaddleOCR vs MinerU vs Qwen VLM）及非致命告警。
3. **10 算子混合检索白盒瀑布流沙盘（Retrieval Pipeline Debugger）**：
   - 支持切换 `/v1/retrieve`（开启 `debug_trace: true`）与 `/v1/dify/retrieval` 协议，配置 `top_k`、`include_abolished` 与显式 `tag_facets` 过滤；
   - 左侧输出带 `[ref:c1]` 锚点的最终结果与 `facets` 分面分布（悬浮/点击 `[ref:c1]` 由 Base UI `PreviewCard` / `Sheet` 丝滑弹出原页截图并高亮对应 `BBox`，并醒目展示置顶注入的 **`AMENDS` 局部修订警示卡**）；
   - 右侧以 `@animate-ui/react/primitives/base-ui/accordion` 展开 **10 算子耗时与中间态瀑布流**：对比 BM25/Dense 原始分 → DBSF 归一化分 → QuDAR Margin 动态权重 → 标签 Soft Boost → `RefWalk` 引用补召回 → Rerank 名次位移 → Cholesky DPP 剔除项。
4. **原生 MCP 工具交互调测台（MCP Tool Playground）**：
   - **单工具协议调测模式**：内置无状态 MCP `Streamable HTTP` 客户端，提供表单化调用 `kb_list_kbs`、`kb_search`、`kb_inspect_doc`、`kb_read`（一键沿 HMAC `next_cursor` 翻页并校验版本失效提示）与 `kb_query_table`（可视化拼装 JSON 过滤聚合 DSL，校验模糊列名纠偏与 `summary_stats`），双栏对比“送给上游智能体的精简正文 Token 数”与“旁路 `_meta.citations` 坐标 JSON（基于 Animate UI `CodeBlock` + `CopyButton`）”。
   - **产品边界说明**：多轮对话、智能体 ReAct 编排与最终答案生成由上游智能体平台（如 Loom / Dify）承担，本控制台不内置聊天问答模块。
5. **自生长标签池、语料自举词库与新旧版本血缘台（Tagging, Lexicon & Lineage）**：
   - 按 5 大元维度浏览/手动归并 `kb_canonical_tags` 标准标签池，审计 `Spec-Diff Veto` 拦截日志；
   - 一键触发并预览语料自举生成的 IK 分词词表与租户同义词表；
   - 可视化展示同标准系列的新旧替换链、`AMENDS` 挂载关系及 `kb_pending_lineage_tombstones` 待决废止墓碑，便于现场演示“先传 2025 版、再传 2018 版”乱序拦截效果。

### 11.4 `web/` 前端工程目录结构

```text
web/
├── components.json             # shadcn/ui Base UI 底座 + @animate-ui registry 配置
├── package.json                # react 19, @base-ui/react ^1.8, @animate-ui/react ^2.0, motion ^14
├── vite.config.ts              # 静态构建至 dist/ + 本地 /v1 与 /mcp 代理
└── src/
    ├── main.tsx                # AnimateUIProvider (tempo=0.75) + ReducedMotionConfig + QueryClient
    ├── components/
    │   ├── ui/                 # 由 @animate-ui/cli 动画化后的 Base UI 基础组件
    │   └── animate-ui/         # 按需引入的 registry 扩展（icons, buttons, code-block）
    ├── features/
    │   ├── dashboard/          # 多租户沙箱 + 视觉引擎健康态 + QoS 水位监控
    │   ├── ingest-xray/        # 上传测试 + 原页 5层/BBox 叠加画布 + DOM/Table/Chunk 透视
    │   ├── retrieval-lab/      # 10 算子白盒瀑布流 + PreviewCard 溯源高亮
    │   ├── mcp-playground/     # 5 工具无状态协议调测（4 文档工具 + kb_list_kbs 授权库发现）
    │   └── taxonomy-lineage/   # 动态标签池 + 语料自举词库 + 版本墓碑血缘管理
    └── lib/
        ├── api-client.ts       # 强类型 REST / SSE 客户端（统一透传 X-Tenant-ID / X-KB-ID）
        └── mcp-client.ts       # 浏览器端无状态 MCP Streamable HTTP 调试客户端
```

---

## 第 12 章：100% 绝对离线国产化交付清单与两阶段容量演进路线

### 12.1 绝对离线交付排雷检查表
- 依据 uv.lock 预制镜像、离线 Wheel、模型权重、解析工具及字体。逐平台验收 amd64、arm64、loong64，关注 PyArrow、DuckDB 和 OCR 原生依赖。缺少兼容包时使用内网服务。设置本地模型路径和 HF_HUB_OFFLINE，断网冷启动验证所有启用能力。

- **公文字体与存储调优**：容器预装合规开源中文字体与 `fontconfig` 映射（覆盖仿宋_GB2312 / 楷体_GB2312 / 小标宋 / Symbol 电气符号）；RustFS 底层盘统一 XFS `mkfs.xfs -i size=512`，开启后台 Scanner 限速防 I/O 抖动。

### 12.2 全文固定，向量后端按知识库代际选择

| 部署 | 召回与写入 | 进入支持矩阵的依据 |
| --- | --- | --- |
| OpenSearch 一体化（默认） | 同一目标承载全文和向量，保留原生组合查询 | 升级后用标注集复核分数、召回、容量和恢复 |
| OpenSearch + Qdrant（候选） | OpenSearch 负责词法和证据，Qdrant 负责向量 | 验证租户过滤、分片再平衡、快照恢复与总成本 |
| OpenSearch + Milvus（候选） | OpenSearch 负责词法和证据，Milvus 负责向量 | 验证写后可见性、查询扩容、元数据与对象存储依赖及总成本 |

每个生效代际只有一个向量后端。部署配置只为新方案提供默认值。切换时由新代际回填、追平增量、影子查询并验证所有必需目标，最终由 PG 条件切换绑定。旧代在回滚窗口内保留并按需追平。单引擎别名只在本引擎内有效。

以相同召回质量下的吞吐、过滤后有效命中、在线 P99、持续导入影响、扩缩容恢复时间及整套部署成本选型。独立向量引擎的接入与生产准入分别见 [PR21](specs/PR21-vector-targets.md) 和 [PR22](specs/PR22-enterprise-capacity.md)。

---

## 第 13 章：二期平滑扩展槽位设计

一期架构已在 `ContainerDecoder`、`NodeKind` 与 `kb_documents` 预留了完全正交的二期扩展口，后续扩展无需改动任何主流程与表结构：
1. **CAD 图纸（`.dwg/.dxf`）**。提取图签与图层文本作为词法输入。独立评测局部裁剪与视觉多向量的召回收益和成本后再确定后端。
2. **知网论文（`.caj`）**：新增 `CAJDecoder` 沙箱解包转标准 PDF 流后直接无缝接入既有四阶段 Pass 管线。
3. **电力专用文件（IEC 61850 `.scd/.icd`、CIM/E、COMTRADE）**：新增流式 XML/头解析器 `PowerDomainDecoder`，将变电站-间隔-IED-逻辑节点拓扑直接写入 `kb_doc_references` 关系表与 `kb_tables_meta` 台账 Parquet。
4. **专题 Wiki 编译层（Topic Wiki Compiler）**：按知识库开关异步启用，仅面向“故障复盘库 / 设备技改经验库”等经验汇总类知识库（**严禁用于需逐字合规的《安规》/标准**），后台定期将分散通报编译为 `doc_kind = 'COMPILED_WIKI'` 虚拟文档页，每段强绑原件 `chunk_id` 溯源链。

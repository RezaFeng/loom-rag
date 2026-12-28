# 企业级外部多模态知识库服务架构设计规范（ARCHITECTURE）

**v2 · Python 3.12 / FastAPI / Haystack 2.x**。当前实现为 API 脚手架。业务流程与部署为目标设计，容量、性能及国产兼容性指标需在客户环境验证。

---

## 第 1 章：设计目标、业务约束与核心架构原则

### 1.1 业务场景与文档复杂度
本组件作为独立的外部知识库底座，外挂服务于任意智能体平台（Dify、Coze、FastGPT、自研 ReAct Agent 等），承载国企生产与管理全生命周期文档：
- **长规范文档**：《电力安全工作规程》、国标/行标/企标（`GB/T`、`DL/T`、`Q/GDW`、`Q/CSG`）、继电保护作业指导书（100–1,000 页，强条款层级作用域、密集跨条款引用、**严禁召回已废止旧版**）。
- **复杂结构化表格**：继电保护定值单、主变压器预防性试验报告、设备台账 BOM（上半截 KV 表单头 + 下半截多级复合表头、跨行跨列合并单元格 `rowspan/colspan`、跨 3–10 页续表）。
- **扫描件与公文**：红头发文、圆/椭圆红章压字、倾斜/弯曲拍照件、满页斜向防泄密工号水印、老旧方正/WPS 导出的 CMap 乱码伪文字层 PDF、国产 OFD。
- **混合图文与课件**：设备拆解图文指导书、事故通报 PPT、知网学术论文、CAD 一次/二次接线图及电力专用文件（`.scd`/CIM/E/COMTRADE）。

### 1.2 已锁定的六大工程边界
1. **容量演进模型**：50TB 为终态存量+增量总容量，**按批次渐进式入库**（非一夜瞬时灌入），需平滑支持从 1TB 起步水平扩容至 50TB（数亿至十亿级 Chunk）。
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
    batch --> os[(OpenSearch)]
    batch --> objects[(RustFS)]
    worker --> pg
    online --> os
    online --> pg
    online --> objects
    online --> models[内网模型服务]
    batch --> models
~~~

### 2.1 服务边界

一个应用镜像和四个基础服务。API 和 Worker 可在同一主机启动，按负载分别扩容。PostgreSQL 16 管理权威状态，Redis 7 作为 broker 和资源租约存储，RustFS 管原件与派生物，OpenSearch 3.x 提供词法和向量检索。openGauss 按目标驱动、DDL 与事务语义单独验证。详见[组件选型](reference/09-component-reuse.md)。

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
- **热数据（OpenSearch 3.x 压缩 `_source`）**：开启 `index.codec: "zstd_no_dict"`（压缩比 ~4×，解压比 zlib 快 3–4 倍）与 **`index.knn.derived_source.enabled: true`**（自动剥离占 80% 体积的向量浮点 JSON）。50TB 提纯文本单副本 `_source` 仅 **450–600GB**（每数据节点 ~100GB NVMe）。直接内联 `chunk_text (<=4KB)`、`heading_path`、`prov_boxes`，**保证常规混合检索 + Top-50 Rerank + Unified Highlighter 原生高亮 0 次 RustFS 访问**！
- **冷重资产（RustFS v1.1.0）**：
  - `kb-raw/{sha256[0:2]}/{sha256[2:4]}/{sha256}`：原始文件去重存储；
  - `kb-docpack/{sha256[0:2]}/{sha256[2:4]}/{doc_uid}_v{doc_version}_{build_uid}.zip`：**按构建隔离的单文档 Indexed ZIP64 归档包**（条目级独立 Zstd/Store 压缩，严禁单流 `.tar.zst`），打包存放完整 `Unified DOM`、超大表格完整 HTML、裁剪图与高清页图，支持尾部目录 HTTP Range 精确随机跳读，将亿级小对象压降至千万级防 `xl.meta` inode 爆炸（注：现存旧路径 `{doc_uid}_v{ver}.zip` 将在重构 PR03/PR06 统一迁至含 `{build_uid}` 隔离键，详见[领域边界与契约基线](DOMAIN_CONTRACTS.md)）；
  - `kb-parquet/{tenant_id}/{kb_id}/{build_uid}/{table_uid}.parquet`：按构建隔离的规整结构化明细表。

### 6.2 核心 PostgreSQL 16 DDL（全面兼容信创 `openGauss`）

> *openGauss 兼容纪律与重构口径说明*：所有 `UUIDv7 / UUIDv5` 由 Python 应用层生成（不依赖 PG 专有函数）；认证使用 `SCRAM-SHA-256`；热更新状态表设 `fillfactor = 80` 激活 HOT Update 防 MVCC 膨胀。下方 7 张表为初版概念示例 DDL；生产 ORM 模型与重构目标统一采用 `doc_uid` / `run_uid` / `build_uid` / `release_code` 标识命名，并将文档生命周期（以 `DRAFT` 替代 `INGESTING`）、入库任务、构建、方案绑定、发件箱目标与本体审核拆分为六类独立状态机，完整数据所有权与转换矩阵见[领域边界与契约基线](DOMAIN_CONTRACTS.md)与 [Pipeline 第 6 节](PIPELINES.md)。

```sql
-- 1. 文档热状态表（窄表，高频心跳与版本栅栏，防大 JSONB 拖慢 MVCC）
CREATE TABLE kb_documents (
    doc_id            UUID PRIMARY KEY,                     -- 应用生成 UUIDv7
    tenant_id         VARCHAR(64) NOT NULL,
    kb_id             VARCHAR(64) NOT NULL,
    client_doc_id     VARCHAR(256),                         -- 上游幂等业务 ID
    title             TEXT NOT NULL,
    std_series_key    VARCHAR(128),                         -- 归一化标准系列号(保留分册如 DL/T_596.1)
    std_year          SMALLINT,                             -- 标准年份
    doc_sha256        CHAR(64) NOT NULL,
    latest_version    INT NOT NULL DEFAULT 1,               -- 写栅栏 Fencing Token（防慢 Worker ABA）
    active_version    INT NOT NULL DEFAULT 0,               -- 读可见快照版本号（0=尚未发布）
    lifecycle_status  VARCHAR(32) NOT NULL DEFAULT 'INGESTING',
                      -- INGESTING | ACTIVE | PENDING_EFFECTIVE | ABOLISHED | SUPERSEDED_CASCADE | DELETED
    effective_date    DATE,
    superseded_by     UUID,
    ingest_status     VARCHAR(32) NOT NULL DEFAULT 'QUEUED',
                      -- QUEUED | PROCESSING | COMPLETED | COMPLETED_WITH_DEGRADATION | FAILED | POISONED
    processing_epoch  BIGINT NOT NULL DEFAULT 0,            -- 单调递增执行围栏令牌
    crash_count       SMALLINT NOT NULL DEFAULT 0,          -- >=4 触发 Poison Pill 熔断
    heartbeat_at      TIMESTAMPTZ,
    raw_s3_key        TEXT NOT NULL,
    docpack_s3_key    TEXT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, kb_id, client_doc_id)
) WITH (fillfactor = 80);

CREATE INDEX idx_docs_active_reconcile ON kb_documents (ingest_status, heartbeat_at)
    WHERE ingest_status IN ('QUEUED', 'PROCESSING');
CREATE INDEX idx_docs_series ON kb_documents (tenant_id, kb_id, std_series_key, std_year);

-- 2. 文档冷表：导航 DOM 树与诊断告警（垂直拆分）
CREATE TABLE kb_doc_trees (
    doc_id        UUID NOT NULL,
    doc_version   INT NOT NULL,
    tree_json     JSONB NOT NULL,      -- 轻量化目录树（node_id, parent_id, title, pages, token_count, key_items）
    total_tokens  INT NOT NULL DEFAULT 0,
    warnings_json JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (doc_id, doc_version)
);

-- 3. 跨条款/跨文档强类型关系边（省去独立图数据库，PG 2跳递归 < 5ms）
CREATE TABLE kb_doc_references (
    id            BIGSERIAL PRIMARY KEY,
    tenant_id     VARCHAR(64) NOT NULL,
    kb_id         VARCHAR(64) NOT NULL,
    src_doc_id    UUID NOT NULL,
    src_node_id   VARCHAR(64),
    rel_type      VARCHAR(24) NOT NULL, -- CITES | AMENDS | SUPERSEDES
    dst_doc_id    UUID,                 -- 目标文档已入库时绑定
    dst_std_key   VARCHAR(128),         -- 目标标准号归一化键（支持跨文档延迟解析）
    dst_clause    VARCHAR(64),          -- 目标条款号（如 5.3.2 / 附录B）
    status        VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_refs_src ON kb_doc_references (src_doc_id, rel_type) WHERE status = 'ACTIVE';
CREATE INDEX idx_refs_dst ON kb_doc_references (dst_doc_id, rel_type) WHERE status = 'ACTIVE';

-- 4. 待决废止/修订墓碑表（根除“先传2025新版、后传2018旧版”乱序复活漏洞）
CREATE TABLE kb_pending_lineage_tombstones (
    id                BIGSERIAL PRIMARY KEY,
    tenant_id         VARCHAR(64) NOT NULL,
    kb_id             VARCHAR(64) NOT NULL,
    target_std_key    VARCHAR(128) NOT NULL, -- 被废止的旧标准归一化键（保留 .1/.2 分册）
    target_max_year   SMALLINT,              -- 隔代缺环高水位线（如 < 2025 全拦截）
    declared_by_doc   UUID NOT NULL,
    rel_type          VARCHAR(24) NOT NULL,  -- SUPERSEDES | AMENDS
    effective_date    DATE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_tombstone_lookup ON kb_pending_lineage_tombstones (tenant_id, kb_id, target_std_key);

-- 5. 动态标准标签池（Canonical Tag Registry，按租户/知识库隔离）
CREATE TABLE kb_canonical_tags (
    tag_id        BIGSERIAL PRIMARY KEY,
    tenant_id     VARCHAR(64) NOT NULL,
    kb_id         VARCHAR(64) NOT NULL,
    dimension     VARCHAR(32) NOT NULL, -- doc_type | subject | business_activity | spec_param | org_domain
    canonical     VARCHAR(128) NOT NULL,
    aliases       JSONB NOT NULL DEFAULT '[]'::jsonb,
    doc_freq      INT NOT NULL DEFAULT 1,
    merged_into   BIGINT,               -- 异步同义归并指向
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, kb_id, dimension, canonical)
);

-- 6. 结构化表格目录表（单表存百万张表元数据，彻底杜绝动态 CREATE TABLE 导致的 pg_class 崩溃）
CREATE TABLE kb_tables_meta (
    table_id      UUID PRIMARY KEY,
    tenant_id     VARCHAR(64) NOT NULL,
    kb_id         VARCHAR(64) NOT NULL,
    doc_id        UUID NOT NULL,
    doc_version   INT NOT NULL,
    table_title   TEXT,
    kv_context    JSONB,                -- 上半截剥离出的设备/站所 KV 上下文
    schema_json   JSONB NOT NULL,       -- 列名、清洗类型、原始中文列名映射
    row_count     INT NOT NULL,
    parquet_s3    TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_tables_doc ON kb_tables_meta (doc_id, doc_version);

-- 7. 无 Kafka 跨库一致性事务发件箱（驱动 OpenSearch / Qdrant 同步与 Webhook 回调）
CREATE TABLE kb_outbox_events (
    seq_id        BIGSERIAL PRIMARY KEY,
    tenant_id     VARCHAR(64) NOT NULL,
    kb_id         VARCHAR(64) NOT NULL,
    doc_id        UUID NOT NULL,
    doc_version   INT NOT NULL,
    event_type    VARCHAR(32) NOT NULL, -- UPSERT_INDEX | DELETE_VERSION | STATUS_SWITCH | WEBHOOK_NOTIFY
    payload       JSONB NOT NULL,
    done_mask     INT NOT NULL DEFAULT 0, -- 位图记录多目标完成态（Bit0=OpenSearch, Bit1=Qdrant）
    locked_until  TIMESTAMPTZ,
    retry_count   SMALLINT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_outbox_pending ON kb_outbox_events (seq_id) WHERE done_mask < 3;
```

### 6.3 OpenSearch 3.x 生产 Index Settings & Strict Mapping（与 Phase 2 Qdrant 100% 同构）

```json
{
  "settings": {
    "index": {
      "number_of_shards": 12,
      "number_of_replicas": 1,
      "routing_partition_size": 4,
      "codec": "zstd_no_dict",
      "knn": true,
      "knn.derived_source.enabled": true
    },
    "analysis": {
      "char_filter": {
        "grid_norm": {
          "type": "mapping",
          "mappings": ["＃ => #", "ＫＶ => kV", "ｋｖ => kV", "KV => kV", "— => -"]
        },
        "preserve_std_code": {
          "type": "pattern_replace",
          "pattern": "([A-Za-z]+/[A-Za-z]+)\\s+(\\d+(?:\\.\\d+)*(?:-\\d+)?)",
          "replacement": "$1_$2"
        }
      },
      "analyzer": {
        "kb_ik_index": {
          "type": "custom",
          "char_filter": ["grid_norm", "preserve_std_code"],
          "tokenizer": "ik_max_word",
          "filter": ["lowercase"]
        },
        "kb_ik_search": {
          "type": "custom",
          "char_filter": ["grid_norm", "preserve_std_code"],
          "tokenizer": "ik_smart",
          "filter": ["lowercase"]
        }
      }
    }
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "chunk_id":       { "type": "keyword" },
      "tenant_id":      { "type": "keyword" },
      "kb_id":          { "type": "keyword" },
      "doc_id":         { "type": "keyword" },
      "doc_version":    { "type": "integer" },
      "node_id":        { "type": "keyword" },
      "parent_node_id": { "type": "keyword" },
      "doc_title":      { "type": "text", "analyzer": "kb_ik_index", "search_analyzer": "kb_ik_search" },
      "heading_path":   { "type": "text", "analyzer": "kb_ik_index", "search_analyzer": "kb_ik_search" },
      "chunk_text":     { "type": "text", "analyzer": "kb_ik_index", "search_analyzer": "kb_ik_search", "index_options": "positions" },
      "std_code":       { "type": "keyword" },
      "doc_year":       { "type": "short" },
      "effective_ts":   { "type": "epoch_second" },
      "lifecycle_status": { "type": "keyword" },
      "tag_facets":     { "type": "keyword" },
      "custom_num_1":   { "type": "double" },
      "custom_date_1":  { "type": "epoch_second" },
      "page_start":     { "type": "integer" },
      "prov_boxes":     { "type": "object", "enabled": false },
      "dense_vec": {
        "type": "knn_vector",
        "dimension": 1024,
        "data_type": "float",
        "mode": "on_disk",
        "compression_level": "32x",
        "space_type": "cosinesimil",
        "method": { "name": "hnsw", "engine": "faiss", "parameters": { "ef_construction": 128, "m": 16 } }
      }
    }
  }
}
```

### 6.4 跨库一致性与新旧版本生命周期闭环
1. **幂等标识**。按 `build_uid` 与块序号生成确定性 `chunk_uid`。本章 DDL 和映射为基础示例，正式表所有权、六类状态机及构建/发布/绑定/目标掩码契约以[领域边界与契约基线](DOMAIN_CONTRACTS.md)与 [Pipeline 第 6 节](PIPELINES.md) 为准。
2. **蓝绿热切换 + 乱序替代防复活**：新版解析写入 `doc_version = v2` 至检索引擎后，在 PG 同事务切 `active_version = v2` 并落 Outbox 清理 `v1`；当新标准声明替代旧标准时，在统一文档血缘表 `kb_doc_references` 登记 `SUPERSEDES` 关系（支持目标旧文档未入库时按 `dst_std_key` 延迟匹配、保留 `.1/.2` 分册号并豁免“征求意见稿”；PR 03 增量迁移将存量 `kb_pending_lineage_tombstones` 合并入 `kb_doc_references` 后移除），后续乱序补传的历史旧版入库前先查替代血缘，命中直接标为 `ABOLISHED`；宿主规程被替代时事务内**级联废止附属 `AMENDS` 修改单（`SUPERSEDED_CASCADE`）**并同步停用关联的旧本体规则。
3. **读侧门控**。PG 批量核验授权范围、有效期、版本和生效构建。返回前复核新增引用与修订单。

---

## 第 7 章：召回与检索编排

### 7.1 受控召回

app.services.retrieval.recall 统一下推授权租户、库与状态，历史模式单独授权。补召回复用相同门控。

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

### 9.2 多实例高可用与任务 100% 不丢闭环
- **防脑裂围栏令牌**：Redis 仅作低延迟唤醒器，PG `kb_documents` 为唯一真值源；Worker 通过 CAS 认领递增 `processing_epoch`、每 20s 续约 `heartbeat_at`，一旦失联苏醒发现 `RowsAffected == 0` 立即自杀放弃写盘。
- **自愈 Reconciler + Poison Pill 熔断**：多实例通过 PG 原生 `pg_try_advisory_xact_lock` 抢锁，每 15s 扫 `idx_docs_active_reconcile` 部分索引（`< 2ms`），自动补投因 Redis 主从切换丢失或 Worker 宕机僵死的任务；对连续 4 次搞崩 Worker 的畸形毒文档置为 `POISONED` 终态隔离。
- boto3 连接池访问 RustFS，opensearch-py 批写逐项检查响应，仅重试临时失败项。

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

### 12.2 0 → 50TB 两阶段平滑演进路线
- **Phase 1（0 → 10TB / ≤ 1 亿 Chunk）**：落地 `OpenSearch 3.x` 单集群（`LexicalStore` 与 `VectorStore` 均指向 OpenSearch），零双写一致性负担、运维最简、交付最快。
- **Phase 2（10TB → 50TB / 1–10 亿 Chunk，或引入 ColPali/ColQwen 视觉多向量）**：
  1. 部署无外部依赖的 `Qdrant v1.18+` 分布式集群（开启 `shard_key` 租户/分桶分片 + TurboQuant 4-bit / 1.5–2bit 非对称量化 + MUVERA ColPali）；
  2. 切换配置将 `VectorStore` 指向 Qdrant，后台任务从 PG + OpenSearch `_source` 流式双写回填向量（或重算新一代国产 Embedding 维度）；
  3. 灰度验证召回一致后，通过 Alias 原子切换查询流量并剥离 OpenSearch 中的 `dense_vec` 字段，释放 70%+ JVM 内存，让 OpenSearch 专职中文词法、短语与分面聚合。

---

## 第 13 章：二期平滑扩展槽位设计

一期架构已在 `ContainerDecoder`、`NodeKind` 与 `kb_documents` 预留了完全正交的二期扩展口，后续扩展无需改动任何主流程与表结构：
1. **CAD 图纸（`.dwg/.dxf`）**：新增 `CADDecoder`，提取图签（Title Block）元数据 + 图层文本块属性入文本索引，矢量转分块高清 PNG 瓦片走 Phase 2 `Qdrant` ColPali/MUVERA 视觉多向量 + 局部裁剪。
2. **知网论文（`.caj`）**：新增 `CAJDecoder` 沙箱解包转标准 PDF 流后直接无缝接入既有四阶段 Pass 管线。
3. **电力专用文件（IEC 61850 `.scd/.icd`、CIM/E、COMTRADE）**：新增流式 XML/头解析器 `PowerDomainDecoder`，将变电站-间隔-IED-逻辑节点拓扑直接写入 `kb_doc_references` 关系表与 `kb_tables_meta` 台账 Parquet。
4. **专题 Wiki 编译层（Topic Wiki Compiler）**：按知识库开关异步启用，仅面向“故障复盘库 / 设备技改经验库”等经验汇总类知识库（**严禁用于需逐字合规的《安规》/标准**），后台定期将分散通报编译为 `doc_kind = 'COMPILED_WIKI'` 虚拟文档页，每段强绑原件 `chunk_id` 溯源链。

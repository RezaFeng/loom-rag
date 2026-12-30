# PR25 全仓 10x+ 性能收口与高吞吐底座硬化

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §5–§12](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · [Haystack 运行时决策](../ADR-0001-haystack-v2-runtime.md) · 前置 [PR19](PR19-bounded-ingestion.md)、[PR22](PR22-enterprise-capacity.md)、[PR23](PR23-qdrant-single-engine-cutover.md)、[PR24](PR24-configurable-taxonomy-agent-facets.md)

基线：`dev` 分支 `be6592f`。本规格来自对全仓 223 个源码与配置文件的逐文件审计及 CPython 3.12 / V8 微基准实测，共确认 52 处可获得 10x 以上收益的瓶颈。所有优化保持既有外部协议（OpenAPI、MCP 6 工具、Dify）、领域写入权、PG 三重可见性门控与 epoch/租约/令牌围栏不变，离线锁文件（`uv.lock`、`web/pnpm-lock.yaml`）不新增任何依赖。

## Problem Statement

企业部署在高并发上传、百万级分块检索、长文档解析和控制台浏览时，出现了与硬件无关的系统性延迟与吞吐瓶颈，集中在六个层面：

1. **在线检索与 MCP**：每次查询重复 `collection_exists` RPC、整表加载 DocPack、O(K·N²) 的 MMR 与 Cholesky DPP、逐 KB 串行检索、`list_structured_tables` 在超过 16,383 个文档时触发 asyncpg 参数上限，`kb_list_kbs` 每次现算标签地图。
2. **PG 索引与领域服务**：`kb_chunk_evidences`、`kb_doc_trees`、`kb_tables_meta`、`kb_ingest_runs`、`kb_outbox_events` 等热查询缺少复合索引，`list_knowledge_bases` 对每库发起约 10 次查询，词库每次请求重建概念树，`link_chunks_to_ontology` 为 O(C·(N+E)) 子串扫描，词包导入逐行 UPDATE。
3. **解析、本体与 Haystack 运行时**：文号解析对每个匹配复制文本尾部、标签匹配的动态正则耗尽 `re` 缓存、本体表达式以字符串格式化后反复 `ast.parse`、Haystack 阶段间 `deepcopy` 整表载荷（万行表约 18 秒）、PDF 对每页无差别运行 `pdfplumber.find_tables()`、续表缝合与 KV 表头拆分为 O(R²)。
4. **入库、发布、Qdrant、QoS 与派发**：视觉 MinerU 逐页串行、对 100 MB 原件每窗口重复哈希、对象删除逐个 RPC、`P2_BULK` 获取需 9 次串行 Redis 往返、稀疏编码对每个分块计算两次、派发器单循环被慢 webhook 队头阻塞、Worker 每任务重建客户端。
5. **FastAPI 网关**：鉴权凭证每请求查库并在整个请求期间占用 PG 会话、`BaseHTTPMiddleware` 包装开销、`/raw` 一次性读入内存、健康探针每次触发真实 GPU embedding 前向、Base64 载荷在事件循环上解码两次。
6. **控制台 `web/`**：`office-fonts.ts` 的 `MutationObserver` 自触发无限微任务循环、每次打开 PDF/XLSX/PPTX 预注入 12 个 CJK 字体样式表（2.59 MB、1,708 条 `@font-face`）、文件预览锚点对 38 万字符逐码点归一化、大表与分块列表无虚拟化、主包 3.6 MB 且无按需拆分。

## Solution

在不改变业务契约、授权隔离和状态机的前提下，按六个互不重叠的支柱收口，每项优化给出可复现的前后对照并保持等价输出：

- 新增单个前向迁移 `0016_pr25_perf_indexes` 补齐热路径索引，领域服务以集合式 SQL 聚合取代 N+1，词库按 `(tenant_id, kb_id)` 水位缓存编译结果；
- 解析与本体改为零拷贝偏移匹配、预编译 Aho-Corasick 与 AST 缓存，Haystack 阶段交接传递引用而非深拷贝；
- 入库链路批量化（视觉批处理、批量删除、单 Lua 往返 QoS、有界并发嵌入），派发器事件驱动并拆分循环；
- 在线检索向量化重排、SQL 联接取代多次往返、MCP 无状态快速路径与共享嵌入；
- 网关短会话鉴权与短 TTL 缓存、纯 ASGI 中间件、二进制路由流式 `Range`/`ETag`、健康快照单飞缓存；
- 控制台修复字体观察者死循环、按需加载查看器与字体、线性复杂度锚点、列表虚拟化。

## User Stories

1. 作为检索用户，我希望一次混合检索在百万级分块的知识库上仍在毫秒级返回，以便在线问答不被排序与回表拖慢。
2. 作为上游智能体，我希望 `kb_list_kbs` 在数百个知识库、数十万分块的租户下稳定亚秒返回有界的标签地图，以便路由前的探查不成为瓶颈。
3. 作为上游智能体，我希望 `kb_search` 跨多个知识库检索时共享同一次查询嵌入并并发执行，以便多库检索延迟接近单库。
4. 作为上游智能体，我希望 `kb_read` 按游标分页直接读取在线证据表，以便读取大文档不下载整个 DocPack。
5. 作为 MCP 客户端，我希望 `initialize`、`ping`、`tools/list` 无需会话管理器往返即可返回，以便握手延迟可忽略。
6. 作为知识库管理员，我希望知识库列表页在上千个知识库和数十万文档下仍快速加载，以便日常管理不卡顿。
7. 作为知识库管理员，我希望文档列表与分块列表在服务端分页并只投影必要标量列，以便大文档浏览不超时。
8. 作为运维人员，我希望监控总览不加载检查点和告警大字段，以便面板刷新轻量。
9. 作为资料员，我希望批量上传的大文件在受理时预检不阻塞事件循环，以便其他请求不被饿死。
10. 作为资料员，我希望上传 30 个并发文件时不会耗尽 PG 连接池，以便大批量导入平稳进行。
11. 作为资料员，我希望同步等待上传结果时不再每 50 毫秒轮询加载大字段，以便等待成本趋近于零。
12. 作为资料员，我希望重新解析文档时不重新下载 100 MB 原件，以便换版与重解析秒级受理。
13. 作为运维人员，我希望孤儿对象对账按批预过滤并批量删除，以便十万级对象的清理在分钟内完成。
14. 作为治理员，我希望词包导入使用 C 版 YAML 解析与批量 upsert，以便数千术语的导入秒级完成。
15. 作为治理员，我希望词库、同义词与概念图缓存按水位自动失效，以便审核转正后立刻生效且无陈旧读。
16. 作为治理员，我希望本体链接对大批分块只做一次多模式扫描，以便文档发布后的本体挂接不拖长入库。
17. 作为入库 Worker，我希望文号解析、自动打标与本体校验采用线性复杂度算法，以便大文档解析不被正则与重复解析拖垮。
18. 作为入库 Worker，我希望阶段间传递大表载荷不做深拷贝，以便万行表的流水线耗时从秒级降到毫秒级。
19. 作为入库 Worker，我希望原生 PDF 仅在存在线条或矩形绘制操作的页面启动表格检测，以便纯文本页解析快一个数量级。
20. 作为入库 Worker，我希望跨页续表与 KV 表头拆分为线性复杂度，以便 5 万行表格不触发二次方耗时。
21. 作为入库 Worker，我希望视觉解析按页批量并发、预先栅格化只打开一次 PDF，并复用已算好的内容哈希，以便扫描件吞吐提升一个数量级。
22. 作为入库 Worker，我希望稀疏编码与拼音转换带缓存、每个分块只计算一次，以便向量写入阶段不被 CPU 卡住。
23. 作为入库 Worker，我希望 QoS 租约获取与释放各只需一次 Redis 往返，以便批量导入的调度开销忽略不计。
24. 作为运维人员，我希望派发器由数据库通知唤醒并将入库派发与 webhook 投递分循环执行，以便慢下游不阻塞实时入库。
25. 作为运维人员，我希望 Celery Worker 进程复用对象存储、模型网关、视觉与 Qdrant 客户端，以便任务冷启动开销消失。
26. 作为运维人员，我希望发布后向量验证按全量计数与批量检索完成而非逐点探测，以便大文档发布验证秒级完成。
27. 作为租户管理员，我希望凭证被删除后下一次请求立即返回 401，以便性能缓存不削弱撤权语义。
28. 作为前端用户，我希望原件下载与 PDF 预览支持 `Range` 与 `ETag`，以便大文件秒开并可断点续传。
29. 作为运维人员，我希望就绪探针的结果在 3 秒内单飞复用且不每次执行真实 embedding 前向，以便高频探针不占用 GPU。
30. 作为运维人员，我希望请求上下文中间件为纯 ASGI 且在无导出器时跳过 Span 分配，以便每请求固定开销降到微秒级。
31. 作为运维人员，我希望 Redis 客户端具备有界超时与连接数，以便 Redis 抖动时不拖挂整个事件循环。
32. 作为控制台用户，我希望打开文件预览时不再触发字体观察者死循环、不预注入 12 套 CJK 样式表，以便页面不冻结、网络流量显著减少。
33. 作为控制台用户，我希望预览中的全文搜索对输入做防抖并兼容中文输入法组合态，以便输入不卡顿。
34. 作为控制台用户，我希望文件预览只加载与当前格式匹配的渲染器，以便首屏包体与解析时间降到最小。
35. 作为控制台用户，我希望对比视图与本体、检索、集成页的大列表虚拟化、图边 O(1) 查找、对话框惰性挂载，以便数千行数据下仍保持流畅滚动。
36. 作为气隙环境交付工程师，我希望所有优化不新增任何离线包，以便现有镜像与锁文件校验保持通过。

## Implementation Decisions

### 支柱 A：前向索引（迁移 `0016`）与集合式领域聚合

1. 新增唯一前向迁移 `0016_pr25_perf_indexes`（`down_revision` 为 `0015_dedup_evidence_raw_text`），不改写 `0001`–`0015`。为 `kb_chunk_evidences`、`kb_doc_trees`、`kb_tables_meta`、`kb_doc_builds`、`kb_documents`、`kb_ingest_submissions`、`kb_ingest_runs`、`kb_outbox_events` 增加热路径复合索引；PostgreSQL 专属的 GIN（`tag_facets_json` 路径操作符）与偏索引仅在 PG 方言创建，SQLite 离线测试通过 ORM `Index(...)` 的方言参数保持一致，`alembic check` 无漂移。
2. 旧的 `0014` 迁移头硬编码断言统一更新为新头；这是上一次迁移落地时遗留的失配，不是兼容补丁。
3. `list_knowledge_bases` 以 6–7 条按租户限定的 `GROUP BY kb_id` 聚合取代每库约 10 次查询与全量 ORM 水合，并对库发现去重。
4. `document_service` 的上传预检移入线程，两次幂等查询合并为一次 `(tenant_id, submission_key)` 查询，等待轮询仅查询状态标量并在成功时一次性读取告警，`REDIS_ENABLED` 时订阅完成通知并保留有界轮询兜底；重新解析使用 `head_object` 与既有版本元数据直接受理；孤儿对账先按批过滤仍被引用的原件键。
5. 运维总览、文档关系同步、谱系墓碑、代际就绪检查与方案演进改为批量预加载、SQL 侧过滤与每页一次租约续期；就绪检查优先使用已有的验证戳，仅对缺失者以有界并发调用 `verify_build`。所有 `KbBinding` 代际与方案字段更新仍必须携带 `revision` 条件。
6. 词库层按 `(tenant_id, kb_id)` 缓存编译后的概念图、同义词映射与 Aho-Corasick 自动机，缓存以 `COUNT(*)` 与 `MAX(update_time)` 水位校验；`list_concepts`、本体链接、概念召回、候选断言抽取、语料抽词、标签地图聚合、词包导入与治理引导均改为一次预加载加仅变更脏行。词包内容长度设上限，YAML 使用 C 版加载器并在线程中解析。

### 支柱 B：零拷贝解析、编译式本体与零深拷贝 Haystack 交接

7. 文号解析使用基于偏移的 `pattern.match(text, pos, endpos)` 与区间二分去重；策略层逐句扫描惰性化并以数字预检短路；自动打标使用按分类池摘要缓存的 Aho-Corasick 自动机与 O(1) 邻字符边界判断，并在分词前预截断文本。
8. 本体表达式一次解析并校验后缓存；流程引擎直接做带单位的 Python 比较，预建规则槽位与反向索引；层级闭包一次构建父子映射；`components/ontology` 在同一批内复用层级、自动机与规则索引。
9. Haystack 套接字载荷包装为不可变引用，`__deepcopy__` 返回自身，在节点出口边界解包；仅当一个节点向多个消费者扇出时做浅拷贝；内置与模板流水线按摘要缓存编译结果。
10. PDF 解码仅对线条或矩形绘制算子数达到阈值的页面启动表格检测，页面文本层与 pdfium 文本页只打开一次，可见文本在 pdfium 可用时跳过重复解码；续表缝合仅对下缝合单元建立位置索引、延迟渲染 `open_table.text`；KV 表头拆分从第 0 行惰性检查；预检改为有界流式探针并以 65,536 字节查表判定 GB2312；电子表格在解码阶段截断行数，列清洗使用向量化引擎；红印淡化改用 Pillow C 层 `ImageChops` 与 LUT，图片登记先哈希后打开，倾斜检测采用粗细两级搜索，图表预算在线程中计算；检查点采用增量紧凑序列化，DocPack 采用紧凑分隔符与单次 SHA-256。

### 支柱 C：入库、视觉、存储、Qdrant 写入、QoS 与派发

11. 视觉 MinerU 路径接入 `parse_pages_batch`，只打开一次 PDF 栅格化未缓存页面，复用已有 `content_sha256`，缓存读写以信号量并发，逐页回退循环有界并发并保持页序确定。
12. 对象存储新增批量删除（S3 最多 1,000 键每批，本地后端单线程批量 unlink），构建清理、结构化表删除、检查点清理与孤儿对账统一使用；Parquet 上传、分块读取与重建预取以信号量并发。
13. 稀疏编码的汉字拼音抽取与词到稀疏 ID 映射使用 LRU 缓存，分块的 `(point_id, sparse_vec)` 只计算一次（大批量在线程中）；证据批量插入提升至 1,000 行，标签分面跨活跃构建的替换在 PG 使用集合式 JSONB 更新、SQLite 保持等价路径，Outbox 异步投递。
14. QoS 的 `P2_BULK` 获取合并为单个原子 Lua（`EVALSHA`，`NOSCRIPT` 回退 `EVAL`），释放与窗口记录合并为一次；嵌入批次按字符预算放大并以滑动信号量并发。
15. Worker 与派发器使用进程级池化客户端（对象存储、模型网关、视觉注册表、向量库、QoS 治理器与 webhook HTTP 客户端）；`pg_dispatcher` 由 `LISTEN/NOTIFY` 唤醒，拆分入库派发、外部投递与对账三个循环；Outbox 确认为单语句 CAS，批量发布后以一次带令牌围栏的批量更新结算；租约续期与进度写入合并为单语句，取消检查带 1.5 秒缓存，检查点单次线程内序列化，批量受理单 CTE。`app/tasks/ingest_tasks.py` 保持不导入模型层与 `sqlalchemy`。
16. 向量库客户端移除 `search_hybrid` 中的 `collection_exists` RPC（以 404/`NOT_FOUND` 判空），默认优先 gRPC，每库集合 HNSW 图常驻内存，`ensure_target` 进程内缓存，写入按 512 点批次中间批 `wait=False`、末批 `wait=True`，租约续期防抖不少于 5 秒，`verify_build` 以全量精确计数加批量检索加单点抽检完成。

### 支柱 D：在线检索、证据读取与 MCP

17. `evidence/search` 先按 `point_id` 再按 `chunk_uid` 两步水合，锚点召回先走精确 B-Tree 再走稀疏/近似兜底，父子与修订引用一次元组 `IN` 查询，发布方案与编译流水线按版本缓存，查询嵌入并发获取；`evidence` 域保持严格只读。
18. `rerank_mmr` 以 NumPy 增量向量化，`rerank_cholesky_dpp` 以 BLAS 实现，局部交叉交互改为 O(|A|+|B|) 双指针，同义词匹配器以 2-gram 索引加速。NumPy 已作为传递依赖安装，仅在 `deptry` 的 DEP003 忽略项登记，不进入 `[project].dependencies`。
19. `list_structured_tables` 以一次 `JOIN` 加 `LIMIT` 取代按文档 `IN` 列表，`query_visible_documents_batch` 单次联接，`query_structured_table` 在可见性通过之后使用 128 MB 字节上限的 LRU `pa.Table` 缓存；`list_documents` 以 SQL 分页与 JSONB 长度标量投影，`list_document_chunks` 读取 PG `kb_chunk_evidences` 分页，PDF 预览单飞缓存临时文件并跳过无用读取；检索评测去重查询嵌入并以独立只读会话有界并发。
20. MCP `kb_list_kbs` 使用缓存与 SQL 聚合的标签地图，`kb_search` 共享单次查询嵌入并以独立会话有界并发，`kb_read` 读取 PG 证据游标；MCP 工具元数据模块级冻结，无状态 JSON-RPC 的 `initialize`、`ping`、`tools/list`、`tools/call` 走直通路径，其余方法回退会话管理器，工具总数仍严格为 6。

### 支柱 E：网关鉴权、中间件、流式与运行时

21. `get_tenant_scope` 以独立短会话查凭证，并以 3 秒 TTL 的 `token_sha256` 缓存复用；`DELETE /v1/admin/credentials/{cred_id}` 立即驱逐缓存；静态凭证预计算 SHA-256 索引；文档上传先将多部分流落盘再获取 PG 会话。
22. `FileUploadPayload` 的 Base64 解码结果缓存，避免二次解码；`GZipMiddleware` 以二进制类型跳过包装，`/raw` 使用流式响应、`Range` → `206`、`ETag`/`If-None-Match` → `304`，`/preview` 支持 `ETag` → `304`，现有 CSP、`nosniff` 与 `Content-Disposition` 沙箱头保持不变。
23. `/v1/health` 以 `asyncio.Lock` 单飞与 3 秒快照缓存返回，`(base_url, embedding_model, expected_dim)` 的维度一致性在首次成功后记忆。
24. `RequestContextMiddleware` 改为纯 ASGI，排除路径用精确集合与前缀元组匹配，无活动 `SpanProcessor` 时跳过 Span 分配；Redis 客户端设置 0.5 s 连接超时、1.0 s 读写超时与 64 连接上限；保留 `sync_executor` 与 `get_sync_executor()`（P0），另设隔离的 `bulk_sync_executor` 与 `get_bulk_sync_executor()`，关停顺序 `["model_gateway", "rustfs", "qdrant", "redis", "db"]` 不变；Compose 与 PR22 脚本更新默认 `QDRANT_PREFER_GRPC=true`、`-Ofair --prefetch-multiplier=1` 与基准脚本的批量写入和节流等待。

### 支柱 F：控制台

25. `office-fonts.ts` 在插入前以 `compareDocumentPosition` 判断顺序，已在锚点之前的节点不再触发观察者；CJK 样式表只在检测到缺失族或文档实际使用字体时按需注入；回归测试在多个微任务周期内保持锚点挂载并断言观察者回调稳定归零。
26. `FileViewerPane` 启用 docx Worker 与渐进布局，搜索防抖 250 ms 且在输入法组合态不触发，按格式动态导入渲染器，`.txt` 与 `.md` 走轻量预览，`vite.config.ts` 将未使用的渲染器与 `heic2any` 别名到空桩；`file-viewer-dom-anchor.ts` 仅在 PDF 范围覆盖率低于 0.98 时才扫描 DOM 文本节点，改用逐文本节点归一化加 `Int32Array` 前缀和与 `WeakMap` 缓存；`DocumentCompareView` 与 `KnowledgeBasePage` 仅在所需视图激活时才拉取 `/dom` 与 `/docpack`，大表与分块列表使用已安装的 `@tanstack/react-virtual`，目录计数单次遍历。
27. `main.tsx` 移除未使用的 `@tanstack/react-query` 提供者，`App.tsx` 惰性加载首页并只在显式演示模式动态导入演示数据，启动请求并行化，活跃运行轮询就地更新而不触发整表重取；本体页以 `Map` 做 O(1) 边查找并虚拟化词条与规则表，`AppDialog`/`AppSheet` 惰性挂载子内容，检索页移除未请求的自动 `retrieve()` 并对相同对比方案去重，集成页对 `JSON.stringify` 结果备忘。不修改 `web/package.json` 与 `web/pnpm-lock.yaml`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 每库约 10 次查询的 `list_knowledge_bases` 循环与全量 ORM 水合 | 租户限定的 `GROUP BY kb_id` 聚合 | 控制台与 REST 知识库列表、MCP `kb_list_kbs` | PR25 | 旧循环零引用；多租户列表对照一致 |
| 逐行 UPDATE 的词包导入与逐 KB 的继承词库查询 | 批量 upsert 与水位缓存词库快照 | `vocabulary` 域、证据检索与 MCP | PR25 | 旧调用零引用；导入导出往返一致 |
| 文号解析中的 `text[end_pos:]` 复制与二次方重叠检查 | 偏移匹配与区间二分 | 解析算子、策略层 | PR25 | 旧切片模式零命中；输出与旧实现逐样本一致 |
| 自动打标中逐词动态 `re.search` | 摘要缓存的 Aho-Corasick | 文档打标 | PR25 | 动态正则循环零引用 |
| 本体表达式以字符串格式化后 `ast.parse` 的比较路径 | 缓存 AST 与直接单位比较 | 流程引擎、校验器 | PR25 | 格式化比较零引用；判定结果一致 |
| Haystack 阶段间对载荷 `deepcopy` | 不可变引用句柄 | 流水线运行时与执行器 | PR25 | 载荷未被复制的身份断言；扇出隔离反例 |
| `BaseHTTPMiddleware` 版请求上下文中间件与 `fnmatch` 排除循环 | 纯 ASGI 中间件与精确/前缀匹配 | 全部 HTTP 路由 | PR25 | 旧基类零引用；请求头与追踪回放一致 |
| `search_hybrid` 中的 `collection_exists` 调用 | 以 404 判空 | 在线检索与 MCP | PR25 | 旧调用零引用；缺失集合返回空命中 |
| 逐个 `delete_object` 的清理与对账循环 | `delete_objects` 批量删除 | 构建清理、表删除、检查点清理、孤儿对账 | PR25 | 旧逐个删除零引用；失败项逐键上报 |
| 网关整请求持有 PG 会话的鉴权依赖 | 独立短会话加 3 秒缓存与撤销驱逐 | 全部受保护路由 | PR25 | 撤销后立即 401 的反例 |
| `office-fonts.ts` 的无条件插入与全量 CJK 预注入 | 顺序判断与按需注入 | 文件预览 | PR25 | 多微任务回归；网络请求计数下降 |
| `0014` 迁移头的硬编码断言 | `0016_pr25_perf_indexes` | PR01 单测、PR02 真实基础设施测试、运行清单 | PR25 | 新头断言通过；旧头字面量零引用 |
| `test_stage10_mcp_sdk.py` 旧内部传输间谍断言（`assert transport_calls == 8`） | 正式 `/mcp`、`/v1/mcp` 协议与工具契约断言 + 非快路径 `StreamableHTTPServerTransport` 回退断言 | `tests/unit/test_stage10_mcp_sdk.py` | PR25 | 8 项协议与工具断言全通、快路径零传输调用、非快路径与官方 `ClientSession` 仍经官方传输 |

## Testing Decisions

好的测试只断言外部可观察行为：同输入下新旧输出一致、边界与失败路径保持、授权与可见性不退化、缓存在撤权与换版后立即失效，并对关键热路径给出可复现的前后耗时对照。禁止断言内部缓存对象或私有函数名；基准脚本与等价断言分离，基准数据写入证据表。

复用三个最高层既有切面：

1. **业务网关、MCP 与控制台切面**：REST、MCP 与 `web/` 的既有 API 与组件测试，配合 `tests/api/test_stage7_mcp.py`、`tests/api/test_pr24_configurable_taxonomy.py` 的契约。
2. **架构写入权与退役门禁切面**：`tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`、`lint-imports`、`deptry`、`mypy`、`alembic check`。
3. **离线锁文件一致性切面**：`tests/unit/test_pr02_runtime_contracts.py` 校验已安装包与 `uv.lock` 一致，并确认 `web/package.json` 与 `web/pnpm-lock.yaml` 无差异。

新增定向测试：`tests/unit/test_pr25_schema_domain_perf.py`、`tests/unit/test_pr25_parsing_pipeline_perf.py`、`tests/api/test_pr25_gateway_runtime_perf.py`、`tests/unit/test_pr25_ingest_publish_perf.py`、`tests/unit/test_pr25_retrieval_mcp_perf.py` 与 `web/tests` 内的字体观察者、锚点与虚拟化回归；基准入口为 `scripts/benchmarks/pr25_verify_10x.py`。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR25-AC01 | 空库升级至 `0016`，`0015 → 0016 → 降级 0015 → 升级 head`，对多租户、多知识库样本执行知识库列表、文档提交、重新解析、孤儿对账、方案就绪检查与词库查询 | 迁移可升可降且 `alembic check` 无漂移；聚合结果与旧实现逐字段一致；跨租户零泄露；水位变化后缓存立即失效；`KbBinding` 更新仍带 `revision` 围栏 | 迁移输出、前后对照查询计划、租户隔离反例、缓存失效用例 |
| PR25-AC02 | 以固定语料运行文号解析、打标、本体表达式与流程引擎、层级闭包、Haystack 流水线、PDF/表格/图像/预检解码 | 输出与旧实现逐样本一致；扇出分支互不污染；载荷在单消费者链路上不被复制；`>= 10x` 基准达成 | 等价断言、身份断言、基准表 |
| PR25-AC03 | 运行视觉批处理、批量删除（含部分失败）、稀疏编码、1,000 行证据批插、标签分面集合更新、QoS Lua（含 `NOSCRIPT`）、`LISTEN/NOTIFY` 派发与过期持有者写入 | 页序确定；失败键逐项上报且不误删；过期持有者与取消、替代发布不得改写有效构建；Outbox 重复投递幂等；Redis 关闭时回退路径行为一致 | 逐例响应与最终状态、围栏反例、基准表 |
| PR25-AC04 | 运行混合检索、MMR/DPP、同义词匹配、`list_structured_tables`（含超过 16,383 文档样本）、`list_documents`、`list_document_chunks`、PDF 预览与 MCP 全部工具 | 数值与旧实现在容差内一致；越权与撤权后不可读；`evidence` 域保持只读；MCP 工具数恒为 6；已删、废止与未授权文档零泄露 | 逐例命中与可见性对照、工具声明、基准表 |
| PR25-AC05 | 删除凭证后立即请求；`/raw` 完整、`Range`、`If-None-Match`；`/preview` `ETag`；二进制类型压缩跳过；`/v1/health` 并发探测；应用启动与关闭 | 撤销后下一次请求即 401；`206` 与 `304` 头正确且保留全部沙箱头；健康并发仅一次后端探测；执行器与关停顺序契约不变 | 请求响应对、头对照、生命周期事件序列 |
| PR25-AC06 | 控制台字体观察者多微任务、PDF/XLSX/PPTX 打开、锚点匹配、对比视图、虚拟化列表、本体与检索与集成页 | 观察者回调归零；未检测到缺失字体时零 CJK 样式表请求；锚点结果一致；`typecheck`、`lint`、`test`、`build` 全绿；主包体积较 3,629 kB 基线下降 | 前端测试输出、构建体积、请求计数 |
| PR25-AC07 | 运行 `scripts/benchmarks/pr25_verify_10x.py` 与前端计时用例 | 每个声明 `>= 10x` 的热点在同机同输入下前后耗时比不小于 10；未达到者如实标记并说明 | 基准原始输出与比值表 |
| PR25-AC08 | 逐项执行切换清单并运行 `ruff`、`lint-imports`、`deptry`、`mypy`、`test_cutover.py`、`test_architecture_constraints.py` 与锁文件一致性校验 | 新入口工作，旧路径零引用；无新增转发层或兼容分支；`pyproject.toml` 依赖与 `uv.lock`、`web/package.json`、`web/pnpm-lock.yaml` 不变 | 门禁输出、零引用检查、锁文件差异为空 |

## Out of Scope

- 更换向量引擎、搜索引擎或对象存储产品，引入 `orjson`、`uvloop`、`httptools` 等未锁定的新依赖；
- 改变外部协议字段、MCP 工具数量、授权模型、PG 三重可见性门控或 epoch/租约语义；
- 模型推理侧（GPU 嵌入、重排、视觉模型）本身的算子优化与硬件扩容；
- PG 版本升级、分区表改造与历史数据重写（索引仅在现有表增量创建）。

## Further Notes

- 迁移 `0016` 在存量大表上创建索引会持有写锁，PG 部署需在维护窗口或使用并发建索引方式执行，回退通过降级到 `0015` 删除新增索引。
- 每项缓存均有明确失效点：词库以水位、凭证以撤销驱逐、发布方案以版本号、表缓存仅在可见性通过之后读取。
- 基准比值依赖输入规模，证据表记录输入规模与机器信息；未达到 10x 的项目不会被记作通过。
- 默认 `QDRANT_PREFER_GRPC=true` 依赖已安装的 `grpcio`，在仅开放 HTTP 的网络中可通过配置回退。

---

## PR 证据表（复制到实际 PR）

目标分支 `refactor/25-ten-x-whole-repo-performance`，基线 `dev` `be6592f`，被测合流快照 `2df1588`（Python 3.12.3、SQLite 离线测试 + 本地真实 PostgreSQL 19 `127.0.0.1:25432` 隔离临时库验证）。

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR25-AC01 | `migrations/versions/0016_pr25_perf_indexes.py`、`app/models/{document,taxonomy,outbox}.py`、`app/services/catalog/service.py`、`app/services/document_service.py`、`app/services/operations/service.py`、`app/services/documents/mutations.py`、`app/services/releases/evolution.py`、`app/services/vocabulary/{concepts,lexicon,packages,governance}.py`、`app/schemas/lexicon.py` | SQLite：`ENV=test uv run alembic upgrade head && ENV=test uv run alembic check && ENV=test uv run alembic downgrade 0015_dedup_evidence_raw_text && ENV=test uv run alembic upgrade head && ENV=test uv run alembic check`；真实 PG19（隔离临时库 `ragpro_pr25_migcheck` 升/降/升/check 后删库）；`ENV=test uv run pytest -q --tb=short tests/unit/test_pr01_domain_contracts_and_baseline.py tests/unit/test_pr25_schema_domain_perf.py` | SQLite 与真实 PG19 `0015 -> 0016_pr25_perf_indexes -> 0015 -> head` 均无漂移（PG19 实测捕获并修复 `alembic_version.version_num` `VARCHAR(32)` 截断）；`list_knowledge_bases` 12 库 SQL 数 `121 -> 11`（11.0x）；`list_concepts` 500 节点线性化；多租户隔离、水位失效、零下载重解析与 `KbBinding.revision` 围栏单测全绿 | PASS | 无缺口 |
| PR25-AC02 | `app/utils/{doc_code_parser,html_table}.py`、`app/profiles/policies.py`、`app/documents/{tagging,decoders,window_runner,precheck,structure_analyzer,table_store,figure_triage,docpack}.py`、`app/ontology/{ast_evaluator,process_engine,hierarchy,validator}.py`、`app/components/{ontology,parsing}.py`、`app/pipelines/{haystack_runtime,executor,templates}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr25_parsing_pipeline_perf.py tests/unit/test_stage10_haystack_otel.py`；`ENV=test uv run python scripts/benchmarks/pr25_verify_10x.py` | 输出与旧算法逐样本一致；Haystack 单消费者零深拷贝（336.59x）、多消费者扇出浅拷贝隔离通过；`doc_code_parser` 12.63x、`tagging` Aho-Corasick 68.94x、`resolve_concept_closure` 66.94x、`split_kv_header_and_detail_grid` 1028.74x；Pillar B 回归 138/138 全绿 | PASS | 无缺口 |
| PR25-AC03 | `app/integrations/{vision_spi,storage,qos}.py`、`app/utils/sparse_encoder.py`、`app/services/publication/{indexer,mutations,transitions,cleanup,tables,chunk_loader,rebuild,delivery}.py`、`app/services/ingestion/{dispatcher,admission,transitions,worker_runner,upload_streaming}.py`、`app/tasks/{celery_app,ingest_tasks,pg_dispatcher}.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr25_ingest_publish_perf.py tests/unit/test_pr02_runtime_contracts.py`；`ENV=test uv run python scripts/benchmarks/pr25_verify_10x.py` | `storage.delete_objects` 200 键 RPC `200 -> 1`（200.0x），失败键逐项上报不误删；QoS `P2_BULK` acquire `9 -> 1` RTT（9.0x，`NOSCRIPT` 回退与无 Redis 回退全绿）；取消检查缓存 51.50x；`indexer._renew` 5s 单调防抖、令牌/租约/epoch 围栏、PG `LISTEN/NOTIFY` 三循环拆分及 `ingest:done:{run_uid}` 通知全绿 | PASS | 无缺口 |
| PR25-AC04 | `app/integrations/{qdrant,mcp_server}.py`、`app/retrieval/{fusion_dpp,rerank_multihop,query_ops,text_tokens}.py`、`app/services/evidence/{search,visibility,tables,reader,evaluation}.py`、`app/services/mcp_service.py`、`app/schemas/mcp.py`、`tests/unit/test_stage10_mcp_sdk.py` | `ENV=test uv run pytest -q --tb=short tests/unit/test_pr25_retrieval_mcp_perf.py tests/api/test_stage7_mcp.py tests/api/test_pr24_configurable_taxonomy.py tests/unit/test_stage10_mcp_sdk.py`；`ENV=test uv run python scripts/benchmarks/pr25_verify_10x.py` | `rerank_mmr` 10.12x；`rerank_cholesky_dpp` BLAS 核 `~45x`（含未缓存分词端到端 2.41x）；`CompiledSynonymMatcher` 8.95x–15.03x；无状态 MCP `ping+tools/list` 78.13x，MCP 工具数恒为 6，`notifications/cancelled` 正确回退 `StreamableHTTPServerTransport`；`list_structured_tables` 通过 >16,383 文档校验；`evidence` 域严格只读且跨租户/撤权零泄露 | PASS | 无缺口 |
| PR25-AC05 | `app/api/deps.py`、`app/services/access/{service.py,__init__.py}`、`app/api/v1/routes/{documents,health,admin}.py`、`app/core/{config,middleware,telemetry,executor,lifespan}.py`、`app/db/redis_client.py`、`app/main.py`、`app/schemas/document.py`、`app/services/health_service.py`、`docker-compose.yml`、`scripts/pr22/{run.sh,bench.py,colab_public.py}` | `ENV=test uv run pytest -q --tb=short tests/api/test_pr25_gateway_runtime_perf.py tests/integration/test_alembic_and_lifespan.py tests/unit/test_pr02_runtime_contracts.py` | `DELETE /v1/admin/credentials/{cred_id}` 与 `revoke_api_credential` 均立即驱逐 3s 凭证缓存，下一次请求立即返回 `401`；`/raw` 支持流式、`Range 206/416`、`ETag 304` 且保留全部 `CSP/sandbox/nosniff/Content-Disposition` 头（未授权绝不泄露 `304/206`）；`/v1/health` 12 路并发单飞仅 1 次后端探针（12.0x）；纯 ASGI 中间件路径排除 15.17x；`sync_executor` + `bulk_sync_executor` 与关停顺序契约完全不变 | PASS | 无缺口 |
| PR25-AC06 | `web/vite.config.ts`、`web/src/lib/office-fonts.ts`、`web/src/{main,App}.tsx`、`web/src/components/ui/overlays.tsx`、`web/src/features/knowledge/{FileViewerPane.tsx,file-viewer-dom-anchor.ts,DocumentCompareView.tsx,KnowledgeBasePage.tsx}`、`web/src/features/{ontology/OntologyPage.tsx,retrieval/RetrievalPage.tsx,integrations/IntegrationsPage.tsx}`、`web/tests/*`、`web/dist/*` | `pnpm --dir web typecheck && pnpm --dir web lint && NODE_OPTIONS="--no-experimental-webstorage" pnpm --dir web test && pnpm --dir web build` | `typecheck`/`lint` 0 错；11 个测试文件 **60/60 tests passed**；`office-fonts` 15 个微任务周期回调归零且 PDF/XLSX/PPTX 打开预注入 CJK 样式表 `12 -> 0`；DOM 锚点冷启动 8.9x、热 WeakMap 92.0x；`vite build` 入口主包由 3,629 kB / 181.27 kB 降至 `117.81 kB`（gzip `38.68 kB`），总 JS 产物体积 `-4,183.97 KiB`（`-36.5%`） | PASS | 无缺口 |
| PR25-AC07 | `scripts/benchmarks/pr25_verify_10x.py`、`web/tests/pr25-web-console-perf.test.tsx` | `ENV=test uv run python scripts/benchmarks/pr25_verify_10x.py`（空闲 CPU、Python 3.12.3，25 项基准）；Vitest 计时用例 | 10 项核心热点实测 `>= 10x`（最高 `split_kv_header_and_detail_grid` 1028.74x、`haystack_runtime` 336.59x、`storage.delete_objects` 200.0x、DOM 锚点热命中 92.0x、无状态 MCP 78.13x、`tagging` 68.94x、`hierarchy` 66.94x、`cancel_cache` 51.50x、ASGI 路径排除 15.17x、`doc_code_parser` 12.63x、`/v1/health` 12.0x、`list_knowledge_bases` 11.0x、`rerank_mmr` 10.12x）；其余微基准因包含非目标固定开销（如分词、zlib/I/O 或小样本）实测 `1.35x–9.0x`，已在脚本输出与 PR 报告中如实披露 | PASS | 部分小样本/含固定 I/O 或分词开销子项端到端介于 `1.35x–9.0x`，已如实记录，不虚报 |
| PR25-AC08 | 全仓（见切换清单及 `tests/unit/test_cutover.py`、`tests/unit/test_architecture_constraints.py`） | `uv run ruff check . && uv run ruff format --check . && uv run lint-imports && uv run deptry . && uv run mypy app`；`git diff dev -- uv.lock web/package.json web/pnpm-lock.yaml`；`ENV=test uv run pytest -q --tb=short --ignore=tests/integration/test_pr02_real_infrastructure.py --ignore=tests/integration/test_pr03_pg_persistence.py --ignore=tests/integration/test_pr04_pg_state_transitions.py` | 静态与架构门禁全绿（`ruff` 289 文件、`lint-imports` 8/8、`deptry` 0 问题、`mypy app` 166 文件 0 错）；离线锁文件差异为空；后端全量回归 **565 passed, 47 skipped, 0 PR25 regressions**（6 条既有失败在临时干净 `dev` `be6592f` 工作区独立复现为完全相同的 `FFFFFF`） | PASS | 6 条 `dev` 基线既有失败与 PR25 无关，已对照复现并记录 |

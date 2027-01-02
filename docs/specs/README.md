# RAG-Pro 重构规格索引

[重构计划](../REFACTOR_PLAN.md) §5 的每个交付单元对应一份规格。编号表示计划顺序，GitHub PR 用链接关联交付单元。本文档集以 `9e0895d` 和 PR01 工作区的目标设计为起点。验收结果绑定实际提交，启动后续单元时先复核已合并的契约、迁移和接口。

| 交付单元 | 前置依赖 | 本次要证明的结果 |
| --- | --- | --- |
| [PR01 范围和契约](PR01-domain-boundaries.md) | 起点 | 领域写入权、迁移与可重复的样本基线 |
| [PR02 可重复环境](PR02-runtime-infrastructure.md) | 01 | 空环境启动、独立进程、队列与健康检查 |
| [PR03 数据所有权](PR03-persistence.md) | 01，集成验收依赖 02 | PG 升级、约束与并发写入 |
| [PR04 业务状态转换](PR04-state-transitions.md) | 03 | 真实事务中的命令、拒绝与竞争 |
| [PR05 上传与任务查询](PR05-document-acceptance.md) | 02、04 | 浏览器上传、受理与结果恢复 |
| [PR06 独立执行与恢复](PR06-worker-recovery.md) | 02、04、05 | Worker 恢复与隔离构建清单 |
| [PR07 索引与原子发布](PR07-publication.md) | 04、06 | 真实 BM25、原子激活和删除 |
| [PR08 统一证据与控制台](PR08-evidence.md) | 05、07 | 经网关从上传到检索、精读和撤权 |
| [PR09 方案演进与检索质量](PR09-retrieval-releases.md) | 08 | 回放评测、代际切换与回滚 |
| [PR10 复杂文档与表格](PR10-formats-tables.md) | 08 | 逐格式验收、跨页表和受控查询 |
| [PR11 知识治理与轻量可执行本体](PR11-governance.md) | 08，重建验收依赖 09 | 审核、替代、修改单与本体试点 |
| [PR12 开放接入与运维](PR12-integrations-operations.md) | 08，完整协议验收依赖 09 至 11 | 协议回放、控制台和运维闭环 |
| [PR13 上线演练](PR13-release-rehearsal.md) | 09 至 12 | 离线部署、容量、恢复和回切 |
| [PR14 存储与检索单轨化](PR14-storage-retrieval-single-track.md) | 13 | 退役 `kb_doc_chunks`、拆除双轨检索、O(K) 门控与向量纯洁性 |
| [PR15 视觉算子化接入](PR15-vision-operatorization.md) | 14 | 视觉网关配置解耦、PaddleOCR `/layout-parsing` 与 `mineru-vl-utils` 统一接入 |
| [PR16 原生解析栈统一](PR16-native-parsing-unification.md) | 15 | 收归 `office-oxide` + `pdfplumber/pypdfium2`、卸载 `docling/torch` 与单一 2D IR 收口 |

## PR16 后的企业部署阶段

| 交付单元 | 前置依赖 | 本次要证明的结果 |
| --- | --- | --- |
| [PR17 原件回收与派发所有权](PR17-ownership-recovery.md) | 16 | 并发上传同一原件、补投与失联恢复时，只有当前持有者能改变状态 |
| [PR18 批量受理与弹性调度](PR18-bulk-scheduling.md) | 17 | 批量导入有界，扩缩容期间即时上传与在线检索满足约定延迟 |
| [PR19 大文件解析与索引写入](PR19-bounded-ingestion.md) | 18 | 限制窗口、向量和索引内存，失败微批独立恢复，消除重复计算 |
| [PR20 数据库与搜索版本升级](PR20-runtime-upgrade.md) | 19 | PG19 和 OpenSearch 3.10.1 经存量升级、离线安装和回退验证 |
| [PR21 向量目标与代际回填](PR21-vector-targets.md) | 20 | 每个代际固定一个向量后端，真实入口可回填、切换、删除和回滚 |
| [PR22 企业容量与故障演练](PR22-enterprise-capacity.md) | 20，独立向量模式另依赖 21 | 在同等召回质量和资源预算下验证持续发布、检索、扩缩容及恢复 |
| [PR23 Qdrant 单引擎收口与 OpenSearch 彻底退役](PR23-qdrant-single-engine-cutover.md) | 21、22 | 收口为 Qdrant `v1.21.0` 稠密+稀疏单引擎与 PG 在线证据表，抽象 `HybridVectorStore`，彻底清理 OpenSearch |
| [PR24 零硬编码业务标签分类、受控词库闭环与智能体分面发现](PR24-configurable-taxonomy-agent-facets.md) | 11、23 | 清除源码行业硬编码，落地数据库驱动标签/同义词包闭环，向上游智能体暴露标签地图与布尔分面过滤 |
| [PR25 原生 PDF 解析加固、无特权检索主链路收口与在线检索低延迟优化](PR25-parsing-retrieval-hardening.md) | 16、19、23、24 | 双栏 XY-Cut/三线表/续表加固、乱码与低内存探针、退役 `recall.anchor`/`ExactAnchor`、默认链路减法、纯净等权 DBSF、语言级稀疏编码与低延迟优化 |
| [PR27 免费开源纯 CPU ONNX PDF 解析管线与默认开启本地 RapidOCR 兜底（无 OpenVINO）](PR27-cpu-onnx-pdf-and-local-ocr.md) | 15、16、25、26 | `pypdfium2 + PP_DOC_LAYOUTV2 + LynxTSR`（46 MB FP32 ONNX，Apache-2.0）零 OCR 数字 PDF 解析、退役 `_extract_controlled_three_line_tables` / `SLANet_plus` / 手写原生列轨道规则、默认开启 `LocalRapidOCRProvider`（纯 ONNX Runtime、严格 GPU 互斥、复用队列治理） |
| [PR34 Dify 兼容协议、控制台调试入口与测试夹具彻底退役](PR34-dify-retirement.md) | 08、12、23 | 彻底删除 `/v1/dify/retrieval`、Dify Schema/服务/前端入口及 `web/dist` 同步重编，安全与版本反例无损迁至 REST/MCP，`test_cutover.py` 防回流 |
| [PR35 精排响应完整性门禁、查询锚定选窗与请求截止时间事前准入](PR35-rerank-integrity-window-and-deadline.md) | 14、25、34 | A-05 精排响应索引双射与有限值校验、查询锚定连续窗口与联合 Token 预算、彻底拔除 450ms 硬编码、单调时钟 `RequestDeadline` 传播与方案 B 工作量分桶事前准入 |
| [PR36 MCP 三集合授权契约与跨库自治召回单次全局精排架构](PR36-mcp-scope-and-global-multi-kb-retrieval.md) | 08、12、34、35 | $T \subseteq C \subseteq A$ 三集合授权代数（修复省略头误 403 与静默丢库、有界通配发现），跨库 $G$ 次共享编码、复合身份可见性扩展、消除跨库 DBSF 噪声放大、`<= 1` 次全局精排与单次全局打包 |
| [PR37 旗舰评测套件生产等价性对齐与 6 类数据集无关 OCR 错误归因](PR37-benchmark-parity-and-ocr-error-attribution.md) | 27 | 评测精排生产等价选窗与 5 类异常分桶、SHA-256 向量缓存指纹、真实歪斜/红章探针与严格非零退出门禁、三视图分离指标、同源分组与 6 类数据集无关 OCR 错误归因 |
| [PR38 第一性原理双极性 Retinex 光照恢复与 DBNet 概率图弧长条带展开算子](PR38-ocr-signal-retinex-and-curved-ribbon.md) | 27 | 严格恒等不变量 $F(I)=I$、单次 $\pi$-周期 15° 歪斜探针、物理前检双极性 Retinex（保护反白/空白/红章）、`PP-OCRv6_det` 原始概率图弧长条带展开与局部/全局雅可比守卫 |
| [PR39 纯 CPU 扫描页版面分区、非 Guillotine 拓扑阅读序、原生分辨率对焦与扫描表 LynxTSR](PR39-cpu-ocr-layout-foveation-and-tables.md) | 27、38 | `app/utils/onnx_layout_table.py` 共享单例、`XY-Cut + Tarjan SCC` 排列不变阅读序、原生分辨率区域对焦与张量面积硬预算、扫描表 `LynxTSR` 单次归属结构化与 `furniture` 隔离 |

各项初始状态为 UNVERIFIED。单机探针、替身故障回放和容量验收分别记录。用 [PR 证据表](TEMPLATE.md) 绑定提交、版本、命令、原始记录与缺口。PR22 的支持矩阵按实际通过的部署组合发布。

## 领取与验收

1. 按 [AGENTS.md](../../AGENTS.md) 核对工作区，读当前规格及引用的设计。依赖编号指上表对应单元。仅集成验收依赖的工作可先用固定输入开发，最终用真实前置交付重放。
2. 用 [模板](TEMPLATE.md) 补充后续变化。每行 AC 同时定义操作、判据和应保留的证据。多种格式、协议或故障共用一行时逐例附结果。新增编号向后追加，拆分时保留来源编号与取舍记录。
3. 实现者在 PR 描述中填写证据表，审计者按同一编号独立复现。实际命令从 [仓库自检说明](../../README.md) 和前置单元交付的运行清单获取。测试先例用于定位入口，业务预期来自规格与权威契约。
4. 阶段 A（01–04）验收到真实 PG 命令竞争。阶段 B（05–08）验收到双样本经网关上传、检索、换版、撤权、删除。丢任务、重复激活、越权、删除后可读和虚假成功均须在扩大功能面前解决。阶段 C（09–13）按依赖推进，交付前在目标环境重跑全链路。

## 删除与切换验收

每个交付单元最后一项 AC 核对切换清单。按[工程规范 §1.3](../../BACKEND_GUIDELINES.md)运行退役检查（`tests/unit/test_cutover.py`，PR02 起提供）与[写入权检查](../../tests/unit/test_architecture_constraints.py)，附新入口回放、旧路径零引用以及恢复旧路径时被拦截的证据。按清单逐个复核动态注册、外部调用方与数据迁移。涉及已发布协议时，核对公开声明、调用方和版本策略。表级退出早于文件级退出时，先删除涉及该表的全部权限。

## 跨阶段共用数据

- 以 [预期证据](../../tests/fixtures/pr01_baseline/expected_evidence.json) 定位真实授权库 A、受限库 B、Markdown 两个版本和双页中文 PDF。先以 B 的授权主体证实目标内容存在，再以仅有 A 权限的主体执行反例。
- [协议样例](../../tests/fixtures/pr01_baseline/protocol_examples.json) 同时包含现行与目标行为。按 [领域契约](../DOMAIN_CONTRACTS.md) §3.3 标记切换批次。目标字段在相应 PR 落地时通过真实入口回放。
- 同一场景逐层验证。例如失联先在 PR01 固定守卫和状态边，在 PR04 竞争真实事务，在 PR06 杀进程，在 PR07 验证迟到发布，在 PR13 核对故障恢复后的业务结果。

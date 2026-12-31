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
| [PR25 全仓 10x+ 性能收口与高吞吐底座硬化](PR25-ten-x-whole-repo-performance.md) | 19、22、23、24 | 在不改变业务契约与授权隔离的前提下，经新增索引、集合式聚合、零拷贝解析、批量入库、向量化检索、短会话网关与按需控制台获得 10x 以上实测收益 |
| [PR26 解耦式文档解析评测与回放工具](PR26-decoupled-parsing-eval-harness.md) | 15、16、25 | 搭建与 `app/` 完全解耦的轻量解析评测与分段回放盒，接入 OmniDocBench/HRDoc/READoc 学术真值集与用户实测集基线快照，支持四维确定性算分与 2D 画框 HTML 诊断 |
| [PR27 解析算子模块化拆解与契约收口](PR27-parsing-operator-modularization-and-contracts.md) | 15、16、26 | 将 2,875 行 `app/components/parsing.py` 拆分为 13 个单一职责子模块，补齐 `vision.page_parse`/`vision.figure_parse`/`table.normalize`/`tag.skeleton` 与全部缺失算子参数契约，退役 `page.resolve`/`index.write` 并保持基线快照零差异 |
| [PR28 分族入库流水线定型、视觉算子拆分与目录树瘦身](PR28-family-pipeline-topologies-and-tree-slimming.md) | 27 | 落地 6 套分族入库 YAML（含纯 CPU `native-pdf` 与带插图识别的 `spreadsheet-table`），彻底退役 `vision.resolve`、清理 `structure.repair` 重复表格参数、将骨架打标纳入 DAG 并裁剪 `tree_json` 段落叶子膨胀 |
| [PR29 Office 列表与表格合并修复、OOXML 零成本直提与切块预算加固](PR29-office-decoding-tables-and-chunk-budgets.md) | 27、28 | 修复 Office `list` 静默丢失、表内图与分页符、`.doc` 缺列/多级数字表头/全宽横幅，恢复 OOXML 图表公式零成本直提，并落地表格行数+Token 双预算与中文切块修复 |
| [PR30 数字 PDF 版面阅读顺序、字号信号、三线表与多模态插图裁切贯通](PR30-pdf-layout-figures-and-vision-cropping.md) | 28、29 | 落地数字 PDF XY-Cut 多栏排序、字号/加粗提取、无竖线三线表检出、XObject 内嵌图抽取，以及扫描页 `figure`/`chart` 按框裁图贯通至 `vision.figure_parse` |
| [PR31 在线检索证据打包邻块窗口与章节导言附着](PR31-retrieval-neighbor-window-and-context-attach.md) | 14、23、25 | 在 `evidence.pack@1.0.0` 精排与可见性门控之后通过单次批量点查附着同章节 `chunk_index ± 1` 邻块与章节导言，消除 2,000 块上限与精排淘汰问题 |
| [PR32 入库正确性修复、矢量图元光栅化、受控评测与调度检索定向加固](PR32-zero-config-adaptive-scheduling-and-metafile-rendering.md) | 02、06、15、18、25、28、29 | 保持 `0016` 基线与现有调度拓扑，分阶段完成异常链与 8 类 `QoSDeferred` 重试、LLM 打标隔离、`metafile-render` WMF/EMF（含 AutoCAD Placeable WMF）光栅化与按资产证据消警、`E01..E09` 受控实测，以及分舱 AIMD RTT、Embedding 批处理背压和高并发检索防取消 500/504 加固 |
| [PR33 单机三容器运行时收敛、轻量控制面与统一 Guard-Channel 准入控制](PR33-three-process-runtime-convergence-and-guard-channel-admission.md) | 02、06、17、18、25、32 | 收敛默认 6 Python 容器为 3 容器（`api`、`worker`、`pg-dispatcher`），退役 `beat`/`worker-p1`/`worker-p2`/`worker-maintenance`，剥离控制面重型解析栈导入，落地全局单锁 Guard-Channel 准入（单 SQL 快照、派发令牌围栏、旁路容量纳管、P2 防饥饿老化与 `pg_notify` 槽位释放唤醒）与两阶段防重周期调度 |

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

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

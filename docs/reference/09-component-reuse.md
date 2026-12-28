# 09 · 优先复用现成组件的实施选型

建议首版保留 FastAPI、PostgreSQL、Redis、OpenSearch 和 RustFS 的交付拓扑。先复用客户业务视图、数据服务和内网模型，应用内优先采用 Python SDK。需要大批量复制或跨库分析时，再由数据平台承担相应工作。下文是选型建议，基于项目公开文档，尚未在目标机器完成联调或性能验收。

## 1. 数据接入按客户条件选择一条路径

| 现场条件 | 直接复用 | rag-pro 负责 |
| --- | --- | --- |
| 只有单一业务库 | 授权只读视图、预聚合表、SQLAlchemy 2.x 连接池、Inspector 和对应数据库驱动 | 将业务问题映射到已核准的参数化查询，按调用者授权限定范围，返回来源与时间 |
| 客户有数据目录或中台 | [OpenMetadata](https://github.com/open-metadata/OpenMetadata) API、客户数据字典、指标 API | 读取字段、责任人、定义和现有血缘，关联本体版本。元数据访问权与明细访问权分别核验 |
| 隔离区、国产库驱动难部署 | 客户导出或 [DBX](08-dbx.md) 的结构、码表与脱敏样本，明细按需交付 Parquet | 导入快照和采集时间，按证据完整程度生成提案 |
| 已有跨库查询平台 | [Trino Python 客户端](https://github.com/trinodb/trino-python-client) 或客户数仓 API | 复用授权视图、资源组和查询模板。用执行计划核对过滤及聚合下推效果 |
| 必须复制大量历史数据 | 优先使用客户现有同步任务。缺少同步平台时选 [SeaTunnel JDBC Source](https://github.com/apache/seatunnel/blob/dev/docs/en/connectors/source/Jdbc.md) 分片抽取，接 [S3File Sink](https://github.com/apache/seatunnel/blob/dev/docs/en/connectors/sink/S3File.md) 输出 Parquet | 消费已完成批次，校验文件与源快照标识，按稳定主键幂等更新选定知识索引 |
| 必须持续捕捉修改和删除 | 按源库验证 [SeaTunnel MySQL CDC](https://github.com/apache/seatunnel/blob/dev/docs/en/connectors/source/MySQL-CDC.md) 等连接器，已有 [Debezium](https://github.com/debezium/debezium) 时消费下游标准变更 | 记录源事件位置，处理撤销与重放，旧事件不得复活已删除证据 |

SeaTunnel 属于可选的外部数据集成作业，Trino 属于查询服务，两者有独立运行成本。SeaTunnel 的开发分支资料用于确认能力方向，交付时按选定发行版核验 JDBC 驱动、分片键、CDC 类型、RustFS 端点及离线插件。普通 JDBC 并行抽取的一致性取决于源快照。增量文件需保留操作类型、稳定键和顺序信息，按实际连接器组合验证删除与恢复语义。

### 30 亿条工单的首选路径

客户定义按设备和月份汇总的授权视图，或提供已有指标接口。问题“近三年严重缺陷至少三次的主变适用哪些规程”拆成设备集合查询与规程证据检索。源端按权限、时间和等级过滤并聚合。应用按设备类型、工况等条件复用同一组规程证据，分页返回设备与引用。工单明细留在源库。上线前观察源端扫描量和业务查询延迟，高成本请求转已有汇总表或离线作业。

## 2. Python 应用组件

| 层 | 复用方案 | 业务职责 |
| --- | --- | --- |
| API | FastAPI、Pydantic Settings、Uvicorn、官方 MCP Python SDK | 身份、证据预算、REST 和 Dify 契约 |
| 流程与后台任务 | Haystack 2.x、Celery、Redis | 版本模板、强制门控、恢复点与发布事务 |
| 持久化 | SQLAlchemy 2.x、Alembic、opensearch-py、boto3 | 版本、来源与索引一致性 |
| 文件与分析 | office-oxide、python-calamine、pdfplumber、pypdfium2、内网 OCR、Polars、PyArrow、DuckDB、SQLGlot | 原生 Office/PDF 解码、文档结构、条款切块、表格与引用 |
| 自动建模 | 内网模型与 Pydantic，按需评估 Semantica、LinkML、RDFLib、pySHACL | 受控类型、条件、专家纠正与增量映射 |
| 评测 | RAGAS、RAGChecker、OpenTelemetry | 脱敏评测集、证据质量与延迟对照 |

基础环境由 pyproject.toml 和 uv.lock 定义。大型模型组件、离线研究工具按功能隔离安装，逐项验证许可、目标架构 Wheel 和断网冷启动。首批联调使用一份规程、两张授权视图和两套检索模板，验证跨站错配纠正、模型超时、重启恢复和文档废止。

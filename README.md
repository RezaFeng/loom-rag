# loom-rag · 企业级通用知识库引擎

Python 3.12 + FastAPI + SQLAlchemy 2.0 + Alembic + Haystack 算子化流水线。面向 100% 离线企业内网环境，提供可编排的文档解析、统一 DOM 结构化切块、多路混合检索、版本生命周期与修订单联动及领域本体扩展能力。

## 工程规范与架构文档

- [后端编码规范](BACKEND_GUIDELINES.md) — 顶层 `app/` 三层架构、PEP 604/585 类型注解、统一响应/异常、Alembic 迁移及 Ruff 排版规范
- [总体架构规范](docs/ARCHITECTURE.md) — 服务边界、解析引擎、视觉兜底、存储 DDL、十步检索与离线交付
- [算子与流水线设计](docs/PIPELINES.md) — Haystack 算子边界、DAG 编译校验、知识库发布绑定与分阶段实施路线
- [领域本体决策](docs/ONTOLOGY.md) — 受控概念、适用条件匹配、例外判定与试点验收
- [控制台产品定义](PRODUCT.md) · [界面设计规范](DESIGN.md) · [研究资料索引](docs/reference/README.md)

## 仓库分层（目标结构）

```text
app/
├── api/            # 路由层：参数解析、依赖注入、响应封装（严禁直接操作数据库事务）
├── core/           # 核心基础设施：配置、业务枚举、异常、统一响应、中间件、生命周期
├── db/             # 数据连接层：异步 SQLAlchemy 会话、Redis 连接池
├── models/         # ORM 模型层：统一 kb_ 表前缀，无数据库级外键约束
├── schemas/        # Pydantic v2 接口契约层（In / Out / Update / Query）
├── services/       # 业务逻辑与事务控制层
├── pipelines/      # 算子注册表、DAG 编译器与异步执行器
├── components/     # 预检、DOM 解析、混合切块与召回融合算子
├── tasks/          # Celery 异步任务队列入口
└── utils/          # 无状态通用工具函数
migrations/         # Alembic 异步迁移脚本
tests/              # 镜像 app/ 结构的自动化测试
```

## 分阶段开发路线

1. **Stage 1（PR #1）**：符合 `BACKEND_GUIDELINES.md` 的 FastAPI 三层脚手架、配置/异常/脱敏日志中间件、异步 DB/Redis 生命周期与 Alembic 基础配置。
2. **Stage 2（PR #2）**：核心领域 ORM 模型（11 张 `kb_*` 表，覆盖发布绑定、文档版本栅栏、入库运行、DOM 树、引用/待决废止墓碑、标准标签池、表格目录与事务发件箱）及首版 Alembic 迁移。
3. **Stage 3（PR #3）**：算子注册表、DAG 编译器与异步执行器、统一 DOM 与树感知 `HybridChunker`、受控召回/PG 门控/乱序防复活/`AMENDS` 强联带闭环接口与 Dify 适配。
4. **后续阶段**：多模态 OCR/VLM 适配器、OpenSearch/Qdrant 索引同步、领域本体试点与内置 React 调试控制台。

## 本地开发与验证（Stage 1 起可用）

```bash
uv sync --locked
ENV=development uv run alembic upgrade head
uv run local_run.py
```

提交前自检：

```bash
uv run ruff check .
uv run ruff format --check .
ENV=test uv run alembic check
ENV=test uv run pytest -q
```

# loom-rag · 企业级通用知识库引擎

Python 3.12 + FastAPI + SQLAlchemy 2.0 + Alembic + Haystack 算子化流水线。面向 100% 离线企业内网环境，提供可编排的文档解析、统一 DOM 结构化切块、多路混合检索、版本生命周期与修订单联动及领域本体扩展能力。

## 工程规范与架构文档

- [后端编码规范](BACKEND_GUIDELINES.md) — 顶层 `app/` 三层架构、PEP 604/585 类型注解、统一响应/异常、Alembic 迁移及 Ruff 排版规范
- [总体架构规范](docs/ARCHITECTURE.md) — 服务边界、解析引擎、视觉兜底、存储 DDL、十步检索与离线交付
- [开发指引](AGENTS.md) · [重构计划与验收顺序](docs/REFACTOR_PLAN.md)
- [算子与流水线设计](docs/PIPELINES.md) — Haystack 算子边界、DAG 编译校验、知识库发布绑定与分阶段实施路线
- [领域本体决策](docs/ONTOLOGY.md) — 受控概念、适用条件匹配、例外判定与试点验收
- [控制台产品定义](PRODUCT.md) · [界面设计规范](DESIGN.md) · [研究资料索引](docs/reference/README.md)

## 仓库分层（对齐 `docs/PIPELINES.md` §8）

```text
app/
├── main.py                     # create_app：路由、中间件、生命周期与 /console/ 静态托管
├── core/                       # 核心基础设施：config、enums、executor、middleware、lifespan、异常与统一响应
├── api/
│   ├── deps.py                 # 多租户授权范围（TenantScope）与请求级数据库会话依赖
│   └── v1/
│       ├── router.py           # 聚合 v1 APIRouter
│       └── routes/             # 路由模块（health 等，严禁直接操作数据库事务）
├── schemas/                    # Pydantic v2 接口契约层（In / Out / Update / Query）
├── services/                   # 业务逻辑与事务控制层
├── db/                         # 异步 SQLAlchemy 引擎/会话与 Redis 连接池
├── models/                     # ORM 模型层：统一 kb_ 表前缀，无数据库级外键约束
├── pipelines/                  # 算子注册表、DAG 编译器与异步执行器
├── components/                 # Haystack 业务算子
├── documents/                  # Unified DOM、来源与版本生命周期
├── retrieval/                  # 受控召回、融合、精排与证据封装
├── ontology/                   # 领域本体概念、映射与验证
├── profiles/                   # 行业策略规则包
├── integrations/               # 模型网关、OpenSearch、RustFS、QoS 治理（信号量/AIMD/五舱熔断）
└── tasks/                      # Celery 优先级队列（p1_fasttrack / p2_bulk）与子进程连接池钩子
migrations/                     # Alembic 异步迁移脚本
pipelines/                      # 版本化流水线配置目录
tests/
├── api/                        # HTTP 接口、脱敏中间件、租户交集鉴权与 /console/ SPA 回退测试
├── unit/                       # 配置优先级、生命周期回收、线程池、QoS 治理与集成客户端单测
└── integration/                # Alembic 迁移与完整应用生命周期集成测试
```

## 分阶段开发路线

1. **Stage 1（PR #1）**：符合 `BACKEND_GUIDELINES.md` 与 `PIPELINES.md` §8 的 FastAPI 三层脚手架、配置/枚举/脱敏日志中间件、有界同步线程池、OpenSearch/RustFS/模型网关/QoS 治理客户端、Celery 优先级队列与子进程生命周期钩子、`/console/` 作用域 SPA 托管与 Alembic 基础配置。
2. **Stage 2（PR #2）**：核心领域 ORM 模型（11 张 `kb_*` 表，覆盖发布绑定、文档版本栅栏、入库运行、DOM 树、引用/待决废止墓碑、标准标签池、表格目录与事务发件箱）及首版 Alembic 迁移。
3. **Stage 3（PR #3）**：算子注册表、DAG 编译器与异步执行器、统一 DOM 与树感知 `HybridChunker`、受控召回/PG 门控/乱序防复活/`AMENDS` 强联带闭环接口与 Dify 适配。
4. **后续阶段**：多模态 OCR/VLM 适配器、OpenSearch/Qdrant 索引同步、领域本体试点与内置 React 调试控制台。

## 本地开发与验证（Stage 1 起可用）

```bash
uv sync --locked
ENV=development uv run alembic upgrade head
uv run local_run.py
```

### 控制台与离线资源

在构建机的 web 目录执行 `pnpm install --frozen-lockfile` 和 `pnpm build`。前端构建会准备文件预览器资源。离线交付时复制完整的 web/dist，包含 file-viewer 目录。

需要精确还原 Office 字体时，在构建前使用本地授权字体库执行 `node scripts/build-office-fonts.mjs <字体库目录>`。生成脚本需要 cn-font-split、uvx、fonttools 和 brotli，字体名称和目录见 [生成脚本](web/scripts/build-office-fonts.mjs)。生成的 office-fonts 目录由部署环境提供，按授权范围随离线包分发。

### 提交前全量自检

```bash
uv run ruff check .
uv run ruff format --check .
uv run lint-imports
uv run deptry .
uv run mypy app
ENV=test uv run alembic upgrade head
ENV=test uv run alembic check
ENV=test uv run pytest -q
```

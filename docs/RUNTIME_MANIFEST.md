# PR02/PR23 可重复多进程运行清单（RUNTIME MANIFEST）

本文档定义 `loom-rag` 在真实依赖拓扑（PostgreSQL 19.0 + Redis 7.4 + RustFS + Qdrant v1.21.0）下的同一镜像多进程启动清单、锁定镜像摘要、端口与存储约定、环境变量分类、启停/离线包/浏览器校验流程以及故障注入与恢复操作，对应规格见 [PR02 可重复环境](specs/PR02-runtime-infrastructure.md) 与 [PR23 单引擎切换至 Qdrant](specs/PR23-qdrant-single-engine-cutover.md)。

---

## 1. 镜像与进程拓扑（全部锁定 `sha256` 摘要，禁止 `:latest`）

应用侧使用单一镜像 `loom-rag:pr20-local`（由仓库根目录 [Dockerfile](../Dockerfile) 构建，基础镜像锁定为 `python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64` 与 `ghcr.io/astral-sh/uv:0.11.16@sha256:88bc6eb1ccd4b82efd0e1b530caffabddf50dc2bf612e66c14ea25b8ee8a4d3d`；构建期执行 `scripts/pr02_runtime.py verify-lockfile` 强校验已安装依赖与 `uv.lock` 一致并写入 `/app/BUILD_METADATA.json`），通过 [docker-compose.yml](../docker-compose.yml) 启动 4 个基础服务、1 个一次性初始化任务与 3 个常驻 Python 应用容器（总计 7 个常驻容器）。

### 1.1 基础设施服务

| 服务 | 锁定镜像与摘要 | 拉取策略 | 默认宿主机端口 | 持久化卷 | 健康检查 |
| --- | --- | --- | --- | --- | --- |
| `postgres` | `public.ecr.aws/docker/library/postgres:19@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8` | `if_not_present` | `25432 -> 5432` | `pg19_data` | `SHOW server_version_num 返回 190000` |
| `redis` | `redis:7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe` | `if_not_present` | `26379 -> 6379` | `redis_data` | `redis-cli ping` |
| `rustfs` | `rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c` | `if_not_present` | `29000 -> 9000`（S3）<br>`29001 -> 9001`（控制台） | `rustfs_data` | `curl --fail http://127.0.0.1:9000/health/ready` |
| `qdrant` | `mirror.gcr.io/qdrant/qdrant:v1.21.0@sha256:2cbc4543e574deb7df55e41eea0acfe577765ed5c3eebd850e9b6000466aeb23` | `if_not_present` | `26333 -> 6333`（HTTP）<br>`26334 -> 6334`（gRPC） | `qdrant_data` | `bash /dev/tcp/127.0.0.1/6333 GET /readyz 返回 200 OK` |

> 默认工程名为 `COMPOSE_PROJECT_NAME=ragpro_pr02`，宿主机端口避开常见端口（`8000`、`15433`、`18080`、`19000`、`19001`、`5180`），所有清理操作必须严格限定在 `-p <project>` 内。本地已有离线缓存镜像但无法联网拉取时，可通过 `RAGPRO_QDRANT_IMAGE` 显式覆盖并在交付证据中分开记录目标版本与实测镜像版本。

### 1.2 应用进程角色（同镜像分进程）

| 服务名 | 启动命令 | 职责与边界 | 端口 |
| --- | --- | --- | --- |
| `init` | `python scripts/pr02_runtime.py bootstrap` | 一次性初始化：配置预检、Alembic 升级、创建 RustFS 三桶、校验 Qdrant/Redis | 无 |
| `api` | `uvicorn app.main:app --host 0.0.0.0 --port 8080` | 在线 HTTP/MCP/Dify 接口与 `/console/` 静态托管；禁止后台接管解析 | `28080 -> 8080` |
| `worker` | `celery -A app.tasks.celery_app:celery_app worker -Q p1_fasttrack,p2_bulk,maintenance --autoscale=${CELERY_WORKER_AUTOSCALE:-4,1} -Ofair --prefetch-multiplier=1 -l info -n worker@%h` | 统一 Celery prefork 执行池，消费全部 3 条逻辑队列，原生支持 `--scale worker=N` | 无 |
| `pg-dispatcher` | `python -m app.tasks.pg_dispatcher` | 独立轻量 PG 控制面守护进程：Guard-Channel 统一准入派发（`N1+N2<=C, N2<=C-R`）、发件箱投递、对账与轻量背景提示（10s 冷却无参回填提示、每小时孤儿清理），零解析栈导入 | 无 |

---

## 2. 存储桶、检索索引与任务队列约定

- **RustFS 独立存储桶**（由 `bootstrap` 幂等创建）：
  - `kb-raw`：原始文件按 SHA-256 去重存储
  - `kb-docpack`：单文档 Indexed ZIP64 归档包
  - `kb-parquet`：结构化表格 Parquet 产物
- **Qdrant 单引擎混合检索与 PG 在线证据表（PR23）**：
  - 统一通过 `HybridVectorStore` 协议由 Qdrant（目标镜像 `v1.21.0`，客户端驱动锁定 `qdrant-client==1.21.0`）单引擎承载稠密（`dense` Cosine，多租户 HNSW `m=0, payload_m=16, on_disk=True`）与稀疏（`sparse` `Modifier.IDF` 无状态中文字符 1/2-gram + ASCII 型号词 + 可选标题拼音）双路召回。
  - Qdrant Payload 严禁存放切块正文、标题与坐标文本，仅保留租户/知识库/代际/文档/构建/切块序号与标签标量（`tenant_id`/`kb_id` 启用 `is_tenant=True` 载荷索引）。
  - 切块原文、标题路径、条款号、结构化页码/坐标与上下文锚点统一由 PostgreSQL `kb_chunk_evidences` 表按构建隔离托管，与 Qdrant 同步核验后准入发布。
  - 驱动锁定 `qdrant-client==1.21.0`、`pypinyin==0.56.0` 与 `asyncpg==0.32.0`。
- **Celery 显式三队列与远端注册核验**：
  - `p1_fasttrack`：`loom_rag.ingest.run_document`、`loom_rag.runtime.queue_probe`
  - `p2_bulk`：`loom_rag.ingest.run_document`、`loom_rag.runtime.queue_probe`
  - `maintenance`：`loom_rag.runtime.queue_probe`、`loom_rag.reconcile_orphan_objects`

---

## 3. 环境变量分类（详见 `.env.compose.example`）

完整样例见 [.env.compose.example](../.env.compose.example)，分为三组：

1. **必需基础设施（Required Infrastructure）**：
   - `DB_BACKEND=postgresql`、`POSTGRESQL_*`
   - `REDIS_ENABLED=true`、`REDIS_*`、`CELERY_BROKER_URL`、`CELERY_RESULT_BACKEND`、`CELERY_TASK_QUEUE=maintenance`
   - `RUSTFS_ENABLED=true`、`RUSTFS_ENDPOINT_URL`、`RUSTFS_ACCESS_KEY`、`RUSTFS_SECRET_KEY`、`RUSTFS_BUCKET_*`
   - `VECTOR_DEFAULT_PROVIDER=qdrant`、`QDRANT_ENABLED=true`、`QDRANT_URL=http://qdrant:6333`、`QDRANT_GRPC_PORT=6334`、`QDRANT_PREFER_GRPC=false`
   - 离线约束：`KB_OFFLINE_STRICT=true`、`HF_HUB_OFFLINE=1`、`TRANSFORMERS_OFFLINE=1`
2. **可选模型与视觉服务（Optional Model & Vision Services）**：
   - `MODEL_GATEWAY_BASE_URL`、`MODEL_LLM_NAME`、`MODEL_EMBEDDING_NAME`、`MODEL_RERANKER_NAME`
   - `KB_VISION_PROVIDERS`、`VISION_PADDLEOCR_MODEL`、`VISION_MINERU_MODEL`、`VISION_QWEN_VLM_MODEL`
   - 未配置时保持核心就绪（`/v1/health/ready` 为 `200`），健康响应显式标注降级能力（`NO_VISION` / 纯稀疏检索），纯扫描 PDF 同步返回 `422 / 42201`。
3. **显式测试与集成开关（Explicit Test & Integration Switches）**：
   - `KB_STRICT_INTEGRATION=true`：强制启用全部真实依赖，缺项即启动失败，严禁静默退化到 SQLite/本地目录/内存替身。
   - `KB_RUN_REAL_INTEGRATION=1`：显式放行真实容器集成测试。
   - `UV_OFFLINE=1`：在本地预置 `vendor/wheels/` 或 BuildKit uv 缓存时启用离线构建。

---

## 4. 离线镜像构建、交付包与生命周期命令

### 4.1 构建镜像与锁文件校验

```bash
# 在线或复用 BuildKit uv 缓存构建（构建期自动运行 verify-lockfile 并写入 BUILD_METADATA.json）
docker build --build-arg GIT_COMMIT_SHA="$(git rev-parse --short HEAD)" -t loom-rag:pr20-local .

# 离线构建（同构 Linux x86_64 Python 3.12 宿主机预同步 --no-dev 虚拟环境，完全断网）
UV_PROJECT_ENVIRONMENT=/tmp/ragpro-prod-venv uv sync --frozen --no-dev --no-install-project --offline
docker build --network=none --build-arg GIT_COMMIT_SHA="$(git rev-parse --short HEAD)" --build-context prebuilt_venv=/tmp/ragpro-prod-venv -t loom-rag:pr20-local .
rm -rf /tmp/ragpro-prod-venv

# 离线构建（同版本 uv 缓存或已准备 vendor/wheels/）
docker build --network=none --build-context uv_cache="${HOME}/.cache/uv" -t loom-rag:pr20-local .
docker build --network=none --build-arg UV_OFFLINE=1 -t loom-rag:pr20-local .

# 独立校验本地环境与 uv.lock 一致性
uv run --no-sync --offline python scripts/pr02_runtime.py verify-lockfile
```

### 4.2 离线镜像交付包（`offline-bundle`）

```bash
# 1. 检视 7 个锁定镜像（应用 + 2 构建底座 + 4 基础设施）的本地摘要
uv run --no-sync --offline python scripts/pr02_runtime.py offline-bundle --mode inspect

# 2. 导出离线归档 tar、images.manifest.json 与 SHA256SUMS
uv run --no-sync --offline python scripts/pr02_runtime.py offline-bundle --mode export --output-dir ./offline-bundle

# 3. 目标离线机核对 SHA256SUMS 并导入全部镜像
uv run --no-sync --offline python scripts/pr02_runtime.py offline-bundle --mode load --output-dir ./offline-bundle
```

### 4.3 冷启动、健康检查、样本导入、探针与离线控制台浏览器校验

```bash
cp .env.compose.example .env.compose

# 1. 从空白卷启动隔离环境（使用独立工程名 -p）
docker compose -p ragpro_pr02 --env-file .env.compose up -d --no-build

# 2. 查看所有服务状态与健康检查
docker compose -p ragpro_pr02 ps

# 3. 检查存活与就绪接口
curl -fsS http://127.0.0.1:28080/v1/health/live
curl -fsS http://127.0.0.1:28080/v1/health/ready

# 4. 导入 PR01 固定 Markdown v1 与原生中文 PDF 样本，校验真实 Qdrant + PG 证据回读与精确引用标识
docker compose -p ragpro_pr02 exec -T api \
  python scripts/pr02_runtime.py seed-samples --api-base http://127.0.0.1:8080

# 5. 等待三队列 Worker 上线、校验活动队列与远端任务注册表，并发送脱敏探针
docker compose -p ragpro_pr02 exec -T api \
  python scripts/pr02_runtime.py probe-queues --trace-id pr02-smoke-001 --wait-workers-seconds 30

# 6. 验证独立 PG 派发对账单轮执行
docker compose -p ragpro_pr02 exec -T pg-dispatcher \
  python -m app.tasks.pg_dispatcher --once

# 7. 验证离线控制台静态资源零外链与无头 Chromium DOM 水合渲染
uv run --no-sync --offline python scripts/pr02_runtime.py verify-console-browser \
  --url http://127.0.0.1:28080/console/
```

### 4.4 本地联调叠加层（`docker-compose.dev.yml`）与生产构建区分

| 场景 | Compose 文件与环境变量 | 何时需重建镜像 | 日常重启命令 |
| --- | --- | --- | --- |
| **本地开发联调** | `-f docker-compose.yml -f docker-compose.dev.yml --env-file .env.compose.local`（`.env.compose.local` 已加入 `.gitignore`） | 仅首次启动、修改 `pyproject.toml`/`uv.lock` 依赖或新增迁移时构建（可用 `--build-context prebuilt_venv=./.venv` 离线打包） | 改了 `app/`、`pipelines/` 或 `web/dist/` 直接 `restart api worker pg-dispatcher`（2 秒生效，不重建镜像、不重启数据卷） |
| **生产与离线交付** | 仅 `-f docker-compose.yml --env-file .env.compose`（**禁止叠加 `docker-compose.dev.yml`**） | 每次代码、流水线或前端发布均须重新构建并导出锁定镜像 | `docker compose --env-file .env.compose -f docker-compose.yml up -d --no-build --remove-orphans` |

> 宿主机配置了 `HTTP_PROXY` 时，本地验活命令需加 `--noproxy '*'`，例如：`curl -fsS --noproxy '*' http://127.0.0.1:28080/v1/health/ready`。

### 4.5 重启（保留数据）、停止与隔离清理

```bash
# 仅重启应用或全栈（保留 pg19_data / redis_data / rustfs_data / qdrant_data）
docker compose -p ragpro_pr02 restart api
docker compose -p ragpro_pr02 down && docker compose -p ragpro_pr02 --env-file .env.compose up -d --no-build

# 启动第二个 API 实例验证无后台接管（映射至隔离宿主机端口 28081）
docker compose -p ragpro_pr02 run -d --no-deps --name ragpro_pr02-api-2 -p 28081:8080 api

# 停止并彻底清理当前隔离工程的容器、网络与卷（绝不影响宿主机其他工程）
docker compose -p ragpro_pr02 down -v
```

---

## 5. 故障注入与恢复矩阵

| 注入场景 | 注入命令 | 预期表现 | 恢复命令与验收 |
| --- | --- | --- | --- |
| 停止 Worker 与控制面验证无 API 接管（PR02-AC03） | `docker compose -p ragpro_pr02 stop pg-dispatcher worker` | 停止 `pg-dispatcher` 与统一 `worker` 隔离周期噪声后，派发探针或上传文档返回 `202`，`queue-depth` 深度精确锁定；重启 `api` 或启动第二实例后三队列深度完全不变、无 `api-inline` 执行 | `docker compose -p ragpro_pr02 start worker pg-dispatcher`，三队列深度回落至 `0` |
| 停止 PostgreSQL | `docker compose -p ragpro_pr02 stop postgres` | `/v1/health/live` 保持 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `database` 不可用及受损能力 | `docker compose -p ragpro_pr02 start postgres`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 Redis | `docker compose -p ragpro_pr02 stop redis` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `redis` 不可用 | `docker compose -p ragpro_pr02 start redis`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 RustFS | `docker compose -p ragpro_pr02 stop rustfs` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `rustfs` 不可用 | `docker compose -p ragpro_pr02 start rustfs`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 Qdrant | `docker compose -p ragpro_pr02 stop qdrant` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `qdrant` 不可用；严格模式下 `/v1/retrieve` 直接返回 `503 / 50310` 禁止静默降级 | `docker compose -p ragpro_pr02 start qdrant`，恢复后 `/v1/health/ready` 与 `/v1/retrieve` 均恢复 `200` |
| 缺失严格集成配置 | `KB_STRICT_INTEGRATION=true QDRANT_ENABLED=false uv run python scripts/pr02_runtime.py preflight` | 非零退出并明确列出缺失依赖，禁止静默降级至替身 | 补齐配置后 `preflight` 返回 `0` |

### 迁移失败与快照恢复

- 若 `init` 阶段的 `alembic upgrade head` 失败，容器退出为非零状态并阻止 `api` 与 Worker 启动；保留 `pg19_data` 卷与 `docker compose -p ragpro_pr02 logs init` 日志用于排查。
- 生产/预发布升级前使用 `pg_dump -Fc` 导出隔离快照；回退时停止应用进程并按快照 `pg_restore --clean` 还原后，再以目标镜像重新执行 `bootstrap`。

## PR23 升级、回填切换与恢复

1. **升级前冻结与备份**：升级前停止旧 Worker 与 `pg-dispatcher`，使用 `pg_dump -Fc` 备份 PostgreSQL，保留 RustFS 对象与存量卷快照。
2. **数据库迁移**：执行 `alembic upgrade head` 与 `alembic check`，生成按构建隔离的在线证据表 `kb_chunk_evidences` 及热路径性能索引（当前迁移头 `0016_pr25_perf_indexes`）。
3. **代际切换与回填**：新知识库默认绑定 `vector_provider=qdrant`；存量历史方案通过 `POST /v1/admin/kbs/{kb_id}/releases` 提交 `vector_provider=qdrant` 新方案，`POST /v1/releases/backfill` 从 RustFS DocPack 离线重建并双写 Qdrant + `kb_chunk_evidences`，全部构建通过双目标核验且 `GET /v1/releases/backfill` 就绪后，调用 `POST /v1/releases/switch` 完成代际切换。
4. **严格语义模式与回滚**：仅在允许语义模型故障时自动降级到稀疏召回的场景设置 `index_contract.allow_lexical_fallback=true`；若设为 `false`，嵌入模型不可用时在线检索严格返回 `503` 拒绝静默降级。回退上一版本应用时须同时恢复升级前匹配的 PG 与索引快照。

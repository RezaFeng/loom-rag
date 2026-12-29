# PR02 可重复多进程运行清单（RUNTIME MANIFEST）

本文档定义 `loom-rag` 在真实依赖拓扑（PostgreSQL 19.0 + Redis 7 + RustFS + OpenSearch）下的同一镜像多进程启动清单、锁定镜像摘要、端口与存储约定、环境变量分类、启停/离线包/浏览器校验流程以及故障注入与恢复操作，对应规格见 [PR02 可重复环境](specs/PR02-runtime-infrastructure.md)。

---

## 1. 镜像与进程拓扑（全部锁定 `sha256` 摘要，禁止 `:latest`）

应用侧使用单一镜像 `loom-rag:pr20-local`（由仓库根目录 [Dockerfile](../Dockerfile) 构建，基础镜像锁定为 `python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64` 与 `ghcr.io/astral-sh/uv:0.11.16@sha256:88bc6eb1ccd4b82efd0e1b530caffabddf50dc2bf612e66c14ea25b8ee8a4d3d`；构建期执行 `scripts/pr02_runtime.py verify-lockfile` 强校验已安装依赖与 `uv.lock` 一致并写入 `/app/BUILD_METADATA.json`），通过 [docker-compose.yml](../docker-compose.yml) 启动 4 个基础服务与 7 个独立应用进程角色。

### 1.1 基础设施服务

| 服务 | 锁定镜像与摘要 | 拉取策略 | 默认宿主机端口 | 持久化卷 | 健康检查 |
| --- | --- | --- | --- | --- | --- |
| `postgres` | `public.ecr.aws/docker/library/postgres:19@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8` | `if_not_present` | `25432 -> 5432` | `pg19_data` | `SHOW server_version_num 返回 190000` |
| `redis` | `redis:7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe` | `if_not_present` | `26379 -> 6379` | `redis_data` | `redis-cli ping` |
| `rustfs` | `rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c` | `if_not_present` | `29000 -> 9000`（S3）<br>`29001 -> 9001`（控制台） | `rustfs_data` | `curl --fail http://127.0.0.1:9000/health/ready` |
| `opensearch` | `public.ecr.aws/opensearchproject/opensearch:3.10.1@sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108` | `if_not_present` | `29200 -> 9200` | `opensearch310_data` | `curl -fsS http://127.0.0.1:9200/_cluster/health` |

> 默认工程名为 `COMPOSE_PROJECT_NAME=ragpro_pr02`，宿主机端口避开常见端口（`8000`、`15433`、`18080`、`19000`、`19001`、`5180`），所有清理操作必须严格限定在 `-p <project>` 内。

### 1.2 应用进程角色（同镜像分进程）

| 服务名 | 启动命令 | 职责与边界 | 端口 |
| --- | --- | --- | --- |
| `init` | `python scripts/pr02_runtime.py bootstrap` | 一次性初始化：配置预检、Alembic 升级、创建 RustFS 三桶、校验 OpenSearch/Redis | 无 |
| `api` | `uvicorn app.main:app --host 0.0.0.0 --port 8080` | 在线 HTTP/MCP/Dify 接口与 `/console/` 静态托管；禁止后台接管解析 | `28080 -> 8080` |
| `worker-p1` | `celery -A app.tasks.celery_app:celery_app worker -Q p1_fasttrack --autoscale=2,1 -l info -n worker-p1@%h` | P1 交互式实时入库队列消费者 | 无 |
| `worker-p2` | `celery -A app.tasks.celery_app:celery_app worker -Q p2_bulk --autoscale=2,1 -l info -n worker-p2@%h` | P2 批量导入与回填队列消费者 | 无 |
| `worker-maintenance` | `celery -A app.tasks.celery_app:celery_app worker -Q maintenance -c 1 -l info -n worker-maint@%h` | 运维巡检、对账、孤儿清理与队列探针消费者 | 无 |
| `beat` | `celery -A app.tasks.celery_app:celery_app beat -l info` | 周期性调度对象巡检至 `maintenance` 队列 | 无 |
| `pg-dispatcher` | `python -m app.tasks.pg_dispatcher` | 独立 PG 事务发件箱与对账轮询守护进程 | 无 |

---

## 2. 存储桶、索引与任务队列约定

- **RustFS 独立存储桶**（由 `bootstrap` 幂等创建）：
  - `kb-raw`：原始文件按 SHA-256 去重存储
  - `kb-docpack`：单文档 Indexed ZIP64 归档包
  - `kb-parquet`：结构化表格 Parquet 产物
- OpenSearch 3.10.1 在一体化模式或仍有 kb_chunks_* 索引时，所有节点须加载 opensearch-knn 3.10.1.0。纯词法模式需配置 VECTOR_DEFAULT_PROVIDER=qdrant、QDRANT_URL，保留 zstd_no_dict 所需的 opensearch-custom-codecs。移除 k-NN 前须确认存量方案、回切和重建均已脱离 OpenSearch 向量索引。就绪检查核验切块映射、维度和分片。默认单主分片、零副本，一体化使用 zstd_no_dict、derived source 和 Faiss HNSW 余弦距离，磁盘模式 32x。驱动锁定 opensearch-py 3.2.0 和 asyncpg 0.32.0。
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
   - `OPENSEARCH_ENABLED=true`、`OPENSEARCH_HOSTS`
   - 离线约束：`KB_OFFLINE_STRICT=true`、`HF_HUB_OFFLINE=1`、`TRANSFORMERS_OFFLINE=1`
2. **可选模型与视觉服务（Optional Model & Vision Services）**：
   - `MODEL_GATEWAY_BASE_URL`、`MODEL_LLM_NAME`、`MODEL_EMBEDDING_NAME`、`MODEL_RERANKER_NAME`
   - `KB_VISION_PROVIDERS`、`MODEL_PADDLEOCR_NAME`、`MODEL_MINERU_NAME`、`MODEL_VISION_VLM_NAME`
   - 未配置时保持核心就绪（`/v1/health/ready` 为 `200`），健康响应显式标注降级能力（`NO_VISION` / 纯词法检索），纯扫描 PDF 同步返回 `422 / 42201`。
3. **显式测试与集成开关（Explicit Test & Integration Switches）**：
   - `KB_STRICT_INTEGRATION=true`：强制启用全部真实依赖，缺项即启动失败，严禁静默退化到 SQLite/本地目录/内存替身。
   - `KB_RUN_REAL_INTEGRATION=1`：显式放行 `tests/integration/test_pr02_real_infrastructure.py`。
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

# 4. 导入 PR01 固定 Markdown v1 与原生中文 PDF 样本，校验真实 OpenSearch 后端与精确引用标识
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

### 4.4 重启（保留数据）、停止与隔离清理

```bash
# 仅重启应用或全栈（保留 pg19_data / redis_data / rustfs_data / opensearch310_data）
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
| 停止 Beat 与三队列 Worker 验证无 API 接管（PR02-AC03） | `docker compose -p ragpro_pr02 stop beat worker-p1 worker-p2 worker-maintenance` | 停止 `beat` 隔离周期噪声后，派发探针或上传文档返回 `202`，`queue-depth` 深度精确锁定；重启 `api` 或启动第二实例后三队列深度完全不变、无 `api-inline` 执行 | `docker compose -p ragpro_pr02 start worker-p1 worker-p2 worker-maintenance beat`，三队列深度回落至 `0` |
| 停止 PostgreSQL | `docker compose -p ragpro_pr02 stop postgres` | `/v1/health/live` 保持 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `database` 不可用及受损能力 | `docker compose -p ragpro_pr02 start postgres`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 Redis | `docker compose -p ragpro_pr02 stop redis` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `redis` 不可用 | `docker compose -p ragpro_pr02 start redis`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 RustFS | `docker compose -p ragpro_pr02 stop rustfs` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `rustfs` 不可用 | `docker compose -p ragpro_pr02 start rustfs`，恢复后 `/v1/health/ready` 返回 `200` |
| 停止 OpenSearch | `docker compose -p ragpro_pr02 stop opensearch` | `/v1/health/live` 为 `200`；`/v1/health/ready` 返回 `503`（`code=50310`），标注 `opensearch` 不可用；严格模式下 `/v1/retrieve` 直接返回 `503 / 50310` 禁止静默降级 | `docker compose -p ragpro_pr02 start opensearch`，恢复后 `/v1/health/ready` 与 `/v1/retrieve` 均恢复 `200` |
| 缺失严格集成配置 | `KB_STRICT_INTEGRATION=true OPENSEARCH_ENABLED=false uv run python scripts/pr02_runtime.py preflight` | 非零退出并明确列出缺失依赖，禁止静默降级至替身 | 补齐配置后 `preflight` 返回 `0` |

### 迁移失败与快照恢复

- 若 `init` 阶段的 `alembic upgrade head` 失败，容器退出为非零状态并阻止 `api` 与 Worker 启动；保留 `pg19_data` 卷与 `docker compose -p ragpro_pr02 logs init` 日志用于排查。
- 生产/预发布升级前使用 `pg_dump -Fc` 导出隔离快照；回退时停止应用进程并按快照 `pg_restore --clean` 还原后，再以目标镜像重新执行 `bootstrap`。

## PR20 升级与恢复

1. 记录源库版本、扩展、时区、排序规则、角色授权、序列、Alembic revision、行数与在途任务。冻结写入并记录最后提交的业务事件与构建清单。保留旧卷，准备匹配的角色。确认无 vector 类型依赖后用源端 pg_dump -Fc 导出，在新项目的 PG19 空库以 pg_restore --exit-on-error 恢复。PG19 卷挂载 /var/lib/postgresql。
2. 在新库运行 alembic upgrade head 和 alembic check，核对版本、幂等键、审计、约束、序列与权限。使用新搜索卷，按生效清单从 RustFS DocPack 重建，核对查询、撤权及删除。分别确认 PG 和搜索水位后才恢复写入。
3. 核对交付方提供的 SHA256SUMS，使用同版本的 offline-bundle --mode load 校验清单和镜像 ID。配置模型网关、凭据和端口后执行 docker compose --env-file .env.compose up -d --pull never --no-build。
4. 切换中断时维持冻结。若已有新写入，先在隔离副本按业务事件顺序回放新增、换版、标签、撤权与删除，再以最后写入水位检查幂等键和生效清单。回退需要恢复匹配的应用、数据库和索引，增量无法对齐时保持冻结。

## PR21 Qdrant 分离部署

使用 Qdrant 1.15.5 和 qdrant-client 1.15.1。离线镜像包导出和加载均加 --with-qdrant。Compose 启用 --profile qdrant，设置 QDRANT_URL=http://qdrant:6333 和 QDRANT_API_KEY，或配置外部 Qdrant 地址。默认 VECTOR_DEFAULT_PROVIDER=opensearch，设为 qdrant 后仅影响新方案。切换前停止旧消费者，备份 PG、索引和 RustFS，运行 alembic upgrade head。存在 Qdrant 方案时回退应用须恢复匹配的升级前快照。

已有库通过 POST /v1/admin/kbs/{kb_id}/releases 提交完整方案，设置 activate=false、definition.index_contract.vector_provider=qdrant，embedding 指定模型、维度和 cosine。仅在允许语义故障降级时设置 index_contract.allow_lexical_fallback=true。POST /v1/releases/backfill 提交 target_release_code 和 expected_revision，Beat 每 10 秒投递到 p2_bulk，每批至多 16 个文档。GET /v1/releases/backfill 查看进度。ready 后携带目标代际、方案与最新修订号调用 POST /v1/releases/switch。回切前向回填接口显式指定上一代 target_generation 与对应方案，追平后调用 POST /v1/releases/rollback。

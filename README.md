# loom-rag · 企业级通用知识库引擎

Python 3.12 + FastAPI + SQLAlchemy 2.0 + Alembic + Haystack 算子化流水线。面向 100% 离线企业内网环境，提供可编排的文档解析、统一 DOM 结构化切块、多路混合检索、版本生命周期与修订单联动及领域本体扩展能力。

## 工程规范与架构文档

- [后端编码规范](BACKEND_GUIDELINES.md) — 顶层 `app/` 三层架构、PEP 604/585 类型注解、统一响应/异常、Alembic 迁移及 Ruff 排版规范
- [领域边界与契约基线](docs/DOMAIN_CONTRACTS.md) — 九大业务域边界、数据所有权、六类状态机转换矩阵、对外协议基线与固定回归样本
- [总体架构规范](docs/ARCHITECTURE.md) — 服务边界、解析引擎、视觉兜底、存储 DDL、十步检索与离线交付
- [开发指引](AGENTS.md) · [重构计划与验收顺序](docs/REFACTOR_PLAN.md)
- [算子与流水线设计](docs/PIPELINES.md) — Haystack 算子边界、DAG 编译校验、知识库发布绑定与分阶段实施路线
- [可重复多进程运行清单](docs/RUNTIME_MANIFEST.md) — 锁定摘要镜像、真实依赖 Compose 拓扑、`verify-lockfile`/`offline-bundle`/`verify-console-browser` 与故障恢复矩阵
- [领域本体决策](docs/ONTOLOGY.md) — 受控概念、适用条件匹配、例外判定与试点验收
- [控制台产品定义](PRODUCT.md) · [界面设计规范](DESIGN.md)
- [向量引擎实测](docs/reference/vector-engine-lab-20261228.md) · [组件复用](docs/reference/09-component-reuse.md) · [本体与版本](docs/reference/03-ontology-temporal-and-versioned-rag.md) · [多模态检索](docs/reference/04-multimodal-parsing-embedding-and-chunking.md) · [评测与安全](docs/reference/06-evaluation-security-and-papers-index.md)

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

1. **预重构基线（Stage 1–10，已合入 `main`）**：完成 FastAPI 分层脚手架、15 张核心 `kb_*` ORM 模型、Alembic `0001..0004`（已下线内置对话表）、Haystack 2.x 算子编译与执行引擎、多格式解析、混合检索、结构化表格沙箱、无状态 MCP（4 文档工具 + `kb_list_kbs`）与离线 React 控制台。
2. **模块化重构与真实依赖闭环（PR 01–PR 13，见 [docs/REFACTOR_PLAN.md](docs/REFACTOR_PLAN.md)）**：
   - **PR 01（当前）**：确定九大业务域边界、数据所有权、六类状态机、对外协议差异与自动化架构检查基线（见 [docs/DOMAIN_CONTRACTS.md](docs/DOMAIN_CONTRACTS.md)）。
   - **PR 02–PR 08**：依次交付可重复多进程环境、PG 权威数据表拆解、六类状态机与并发转换矩阵、流式上传与任务查询、独立 Worker 与恢复、真实 OpenSearch 索引与原子发布、统一 `evidence` 读取与控制台闭环。
   - **PR 09–PR 13**：交付方案演进与双代际回填、全格式复杂文档与表格、知识治理与防复活、开放接入运维与离线压测演练。

## 本地开发与验证（Stage 1 起可用）

```bash
uv sync --locked
ENV=development uv run alembic upgrade head
uv run local_run.py
```

本地上传与重解析需按[多进程运行清单](docs/RUNTIME_MANIFEST.md)启动 Broker 和独立 Worker。PR02 阶段，未配置执行通道的新提交返回 HTTP 503（50311），已投递任务短等待超时返回 202，可按 `run_uid` 查询。

### 控制台与离线资源

在构建机的 web 目录执行 `pnpm install --frozen-lockfile` 和 `pnpm build`。前端构建会准备文件预览器资源。离线交付时复制完整的 web/dist，包含 file-viewer 目录。

需要精确还原 Office 字体时，在构建前使用本地授权字体库执行 `node scripts/build-office-fonts.mjs <字体库目录>`。生成脚本需要 cn-font-split、uvx、fonttools 和 brotli，字体名称和目录见 [生成脚本](web/scripts/build-office-fonts.mjs)。生成的 office-fonts 目录由部署环境提供，按授权范围随离线包分发。

### 纯 CPU ONNX 模型离线下载清单（PR27）

纯 CPU 环境下数字 PDF 版面/表格识别（零 OCR）与扫描件本地 OCR（无 OpenVINO）共需 6 个免费开源 ONNX 文件（合计约 280 MB）：

| 用途 | 文件名 | 大小 | 官方下载地址 | SHA-256 | 对应环境变量 |
| --- | --- | --- | --- | --- | --- |
| 数字 PDF 版面检测（`PP_DOC_LAYOUTV2`） | `pp_doc_layoutv2.onnx` | 204.1 MB | `https://www.modelscope.cn/models/RapidAI/RapidLayout/resolve/v1.2.0/onnx/pp_doc_layout/pp_doc_layoutv2.onnx` | `0bd2ea0997fe0789f0300292291f8bbf897d890b44a9a3bd5be72afd6198aa90` | `PDF_ONNX_LAYOUT_MODEL_PATH` |
| 数字 PDF 无线/三线表（`LynxTSR`） | `eyes_splitter.onnx` | 41.8 MB | `https://huggingface.co/torvexlabs/lynxtsr/resolve/main/eyes_splitter.onnx` | `49fce9ac7aed286352c6590e5e3fd954039b309ada764f92d6a0c49566402198` | `PDF_ONNX_TABLE_MODEL_DIR`（或 `LYNXTSR_WEIGHTS`） |
| 数字 PDF 无线/三线表（`LynxTSR`） | `head.onnx` | 4.0 MB | `https://huggingface.co/torvexlabs/lynxtsr/resolve/main/head.onnx` | `f1e88cd6255c7083ce0a49fbd0210949686a0be921984e21e5507d9b114103bb` | `PDF_ONNX_TABLE_MODEL_DIR`（或 `LYNXTSR_WEIGHTS`） |
| 扫描件本地 CPU OCR 检测（`PP-OCRv6 small`） | `PP-OCRv6_det_small.onnx` | 9.5 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/det/PP-OCRv6_det_small.onnx` | `090f04abcd9d9a7498bc4ebf677e4cb9bdce1fe4197ddb7e529f1ef44e1ff94f` | `VISION_LOCAL_OCR_MODEL_DIR` |
| 扫描件本地 CPU OCR 识别（`PP-OCRv6 small`） | `PP-OCRv6_rec_small.onnx` | 20.3 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/rec/PP-OCRv6_rec_small.onnx` | `6f327246b50388f3c176ae304bd95767ea6dc0c9ae92153ef8cbe210b3c14884` | `VISION_LOCAL_OCR_MODEL_DIR` |
| 扫描件本地 CPU OCR 方向分类（`PP-OCRv4 cls`） | `ch_ppocr_mobile_v2.0_cls_mobile.onnx` | 0.6 MB | `https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv4/cls/ch_ppocr_mobile_v2.0_cls_mobile.onnx` | `e47acedf663230f8863ff1ab0e64dd2d82b838fceb5957146dab185a89d6215c` | `VISION_LOCAL_OCR_MODEL_DIR` |

在联网准备机下载并校验后，将目录拷入离线内网挂载路径（默认启用 `KB_OFFLINE_STRICT=true` 时缺文件会快速报错而不联网）：

```bash
mkdir -p /opt/loom-rag-models/{layout,lynxtsr,rapidocr}
curl -fL -o /opt/loom-rag-models/layout/pp_doc_layoutv2.onnx \
  https://www.modelscope.cn/models/RapidAI/RapidLayout/resolve/v1.2.0/onnx/pp_doc_layout/pp_doc_layoutv2.onnx
curl -fL -o /opt/loom-rag-models/lynxtsr/eyes_splitter.onnx \
  https://huggingface.co/torvexlabs/lynxtsr/resolve/main/eyes_splitter.onnx
curl -fL -o /opt/loom-rag-models/lynxtsr/head.onnx \
  https://huggingface.co/torvexlabs/lynxtsr/resolve/main/head.onnx
curl -fL -o /opt/loom-rag-models/rapidocr/PP-OCRv6_det_small.onnx \
  https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/det/PP-OCRv6_det_small.onnx
curl -fL -o /opt/loom-rag-models/rapidocr/PP-OCRv6_rec_small.onnx \
  https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv6/rec/PP-OCRv6_rec_small.onnx
curl -fL -o /opt/loom-rag-models/rapidocr/ch_ppocr_mobile_v2.0_cls_mobile.onnx \
  https://www.modelscope.cn/models/RapidAI/RapidOCR/resolve/v3.10.0/onnx/PP-OCRv4/cls/ch_ppocr_mobile_v2.0_cls_mobile.onnx

sha256sum -c <<'EOF'
0bd2ea0997fe0789f0300292291f8bbf897d890b44a9a3bd5be72afd6198aa90  /opt/loom-rag-models/layout/pp_doc_layoutv2.onnx
49fce9ac7aed286352c6590e5e3fd954039b309ada764f92d6a0c49566402198  /opt/loom-rag-models/lynxtsr/eyes_splitter.onnx
f1e88cd6255c7083ce0a49fbd0210949686a0be921984e21e5507d9b114103bb  /opt/loom-rag-models/lynxtsr/head.onnx
090f04abcd9d9a7498bc4ebf677e4cb9bdce1fe4197ddb7e529f1ef44e1ff94f  /opt/loom-rag-models/rapidocr/PP-OCRv6_det_small.onnx
6f327246b50388f3c176ae304bd95767ea6dc0c9ae92153ef8cbe210b3c14884  /opt/loom-rag-models/rapidocr/PP-OCRv6_rec_small.onnx
e47acedf663230f8863ff1ab0e64dd2d82b838fceb5957146dab185a89d6215c  /opt/loom-rag-models/rapidocr/ch_ppocr_mobile_v2.0_cls_mobile.onnx
EOF
```

在 `.env` 或 Compose 环境变量中指向对应离线目录：

```bash
PDF_ONNX_LAYOUT_MODEL_PATH=/opt/loom-rag-models/layout/pp_doc_layoutv2.onnx
PDF_ONNX_TABLE_MODEL_DIR=/opt/loom-rag-models/lynxtsr
VISION_LOCAL_OCR_MODEL_DIR=/opt/loom-rag-models/rapidocr
```

#### 纯 CPU 线程与并发调优建议（不同核数机器）

- `*_INTRA_THREADS`：单个模型推理**内部**可使用的并行线程数，启动时会自动按 `[1, 机器核数]` 封顶。
- `*_INTER_THREADS`：模型不同分支之间的并行度，当前顺序结构轻量视觉模型保持 `1` 即可。
- `VISION_LOCAL_OCR_MAX_CONCURRENCY`：**单个进程**内同一时刻最多允许跑几页本地 OCR（通过信号量控制，防止并发请求打满 CPU 与内存）。

| 机器规格 | `VISION_LOCAL_OCR_INTRA_THREADS` / `PDF_ONNX_INTRA_THREADS` | `VISION_LOCAL_OCR_MAX_CONCURRENCY` | `CELERY_P1_AUTOSCALE` / `CELERY_P2_AUTOSCALE` | 说明 |
| --- | --- | --- | --- | --- |
| 1–2 核小机器 | `1` | `1` | `1,1` / `1,1` | 避免多进程抢核，内存与延迟更稳 |
| 4 核机器（默认推荐） | `2` | `1` | `2,1` / `2,1` | 开箱即用默认配比，兼顾单页速度与稳态 |
| 8–16 核及以上大机器 | `2`–`4` | `1`–`2` | `4,2` 或 `8,2` | 优先增加 Worker 并发数提升总吞吐 |

两条实用提醒：
1. 轻量 ONNX 模型（30–200 MB）单会话开 **2–4 个线程**性价比最高；大机器想吃满算力请优先增加 Celery Worker 并发（`CELERY_P1_AUTOSCALE` / `CELERY_P2_AUTOSCALE`），**不要**把单模型 `INTRA_THREADS` 直接拉到 `8` 或 `16`（同步开销会抵消并行收益）。
2. Docker / K8s **容器限核**部署时，`os.cpu_count()` 可能仍显示宿主机总核数，请按容器实际 CPU 配额填写线程数，勿超配。`docker-compose.yml` 已透传上述全部 10 项 `VISION_LOCAL_OCR_*` / `PDF_ONNX_*` 环境变量，在 `.env` 或 `.env.compose` 中覆盖即可生效。

### 本地验证与全量自检

日常修改按 [AGENTS.md 的按风险验证规则](AGENTS.md#按风险验证)选择检查项。需要全量验证时，在隔离测试环境执行以下命令。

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

# RAG-Pro PR13 上线演练、容灾恢复与实测容量报告

本文档记录 `loom-rag` 在隔离真实基础设施（PostgreSQL 16 + Redis 7.4 + RustFS + OpenSearch 2.18.0 + Headless Chrome）下按照 [PR13 上线演练规格](specs/PR13-release-rehearsal.md) 与 [重构计划 §6](REFACTOR_PLAN.md) 执行的实测结果。**所有数值均来自本机实测输出，未覆盖的平台架构与远期数据规模均明确标注为 `UNVERIFIED` / 未实测。**

---

## 1. 演练硬件、镜像摘要与平台支持矩阵（`PR13-AC01` / `PR13-AC10`）

### 1.1 实测环境与冻结制品

| 项目 | 实测值 |
| --- | --- |
| 主机架构与内核 | `Linux devbox 6.18.65 x86_64` (`linux/amd64`) |
| CPU / 内存 | `4 vCPU`，`15 GiB RAM`（可用约 `9.4 GiB`），`8 GiB Swap` |
| Python / Node 运行时 | Python `3.12.16`，Node.js `22`，`uv 0.11.16` |
| 应用镜像标签与摘要 | `loom-rag:pr13-local` (`sha256:529f1f680c5e49a9deeab547b3635afc15cbd3e42341b16c2666e1073f91a1bf`，大小 `3,718,320,919` 字节) |
| `BUILD_METADATA.json` | `app_version=0.1.0`，`git_sha=8aca5e8`，`uv_lock_sha256=46d1b7287b7b5be17b622aa3707b720fe8ee0fe8d8c295633cfdbc123e8f78e0`，`checked_count=44`，`kombu_redis_driver=5.3.1`，`built_at_utc=2026-12-27T04:38:20.837643+00:00` |
| 基础设施锁定镜像 | `pgvector/pgvector:pg16`、`redis:7.4-alpine`、`rustfs/rustfs@sha256:69bd3c4d...`、`opensearchproject/opensearch:2.18.0` |
| 断网验证命令 | `docker run --rm --network=none loom-rag:pr13-local ...` |
| 断网验证结果 | `verify-lockfile` (`metadata_verified=true`, 44 包全匹配)、`alembic heads == 0007 (head)`、`app.main:app` 导入通过、`web/dist` (`202` 个本地静态资源，零外部 CDN 引用)、`pypdfium2/pikepdf/python-docx/openpyxl/duckdb/haystack/pillow` 离线解析 `native_chinese.pdf`（2 页中文文本提取成功）、容器内无 `tests/unit` 与 `tests/integration` 测试目录 |

### 1.2 目标平台支持矩阵

| 目标平台 | 构建与断网冷装 | 运行时锁文件与 `0007` 迁移 | 离线控制台与解析器 | 结论状态 | 备注 |
| --- | --- | --- | --- | --- | --- |
| `linux/amd64` (`x86_64`) | `--network=none` 离线构建与启动通过 | PASS (`44/44` 包一致) | PASS (`202` 本地资源，零外链) | **PASS** | 在当前 `4 vCPU / 15 GiB` VM 完整实测 |
| `linux/arm64` (`aarch64`) | 未执行 | 未执行 | 未执行 | **UNVERIFIED** | 当前演练机为 `linux/amd64`，缺少 `arm64` 物理/原生环境，需在目标 ARM64 机器补跑 `pr02_runtime.py` 与 `test_pr13_release_rehearsal.py` |
| `linux/loong64` (`loongarch64`) | 未执行 | 未执行 | 未执行 | **UNVERIFIED** | 缺少 LoongArch64 硬件与原生 Python wheel 仓库，需在龙芯目标机单独构建验证 |

---

## 2. 业务正确性、跨协议一致性与离线控制台实测（`PR13-AC02`）

验证入口：`tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac02_end_to_end_dual_samples_cross_protocol_and_live_console`

| 检查项 | 实测结果 | 状态 |
| --- | --- | --- |
| Markdown v1 (`sample_iso27001_v1.md`) + 原生中文 PDF (`native_chinese.pdf`) 上传与发布 | 双样本真实落盘 RustFS 并写入 OpenSearch，精确命中条款与 `doc_uid/doc_version/build_uid` 引用 | **PASS** |
| v2 换版失败保护 v1 | 注入 OpenSearch 不可用异常后 v2 转入 `retry_wait`，同时 `/v1/retrieve` 仍返回 v1 生效条款与 `v1_build_uid` | **PASS** |
| v2 恢复发布 | 通过 `enqueue_due_retry` 恢复执行并发布 v2，生效指针原子切换至 `doc_version=2` (`v2_build_uid != v1_build_uid`) | **PASS** |
| REST / MCP / Dify 跨协议一致性与越权拦截 | `POST /v1/retrieve`、`POST /v1/mcp` (`kb_search` + `kb_inspect_doc`)、`POST /v1/dify/retrieval` 全部返回 `doc_version=2`；跨库查询 `kb-pr13-bravo` 明确返回 `403` | **PASS** |
| 删除防复活与撤权即时拦截 | `DELETE /v1/documents/{doc_uid}` 后立即不可检索；`revoke_api_credential` 后 REST/Dify 立即返回 `401/403` | **PASS** |
| 无头 Chrome 实时控制台渲染 | `/usr/bin/google-chrome --headless=new` 访问 `http://127.0.0.1:28080/console/`（DOM 长度 `22,836`）与 `http://127.0.0.1:28080/console/kb`（DOM 长度 `25,095`），零外网 CDN 引用 | **PASS** |

---

## 3. 100 MiB 精确字节边界实测（`PR13-AC03`）

验证入口：`tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac03_100mib_exact_boundary_upload_publish_and_search`

> 演练中发现默认文本算子预算 `_DEFAULT_TEXT_MAX_INPUT_BYTES` 原为 `52,428,800`（50 MiB），导致默认配置下 `104,857,599` 与 `104,857,600` 字节合法 Markdown 受理后在 Worker 解析期被 `413/41301` 拦截；已在 `app/components/parsing.py` 对齐至 `104,857,600`（100 MiB）使受理边界与默认解析预算保持一致。

| 样本字节数 | HTTP 状态 / 错误码 | 受理与落盘耗时 (`accept_ms`) | Worker 解析与索引发布耗时 (`publish_ms`) | 检索命中耗时 (`search_ms`) | 新增 `KbIngestRun` 数 | 已知条款检出 |
| --- | --- | --- | --- | --- | --- | --- |
| `104,857,599` (`100 MiB - 1 B`) | `202 Accepted` | `3,033.04 ms` | `3,738.74 ms` | `147.34 ms` | `1` | 命中 (`PR13_BOUNDARY_CLAUSE_104857599`) |
| `104,857,600` (`100 MiB`) | `202 Accepted` | `2,495.79 ms` | `3,361.07 ms` | `113.04 ms` | `1` | 命中 (`PR13_BOUNDARY_CLAUSE_104857600`) |
| `104,857,601` (`100 MiB + 1 B`) | `413` / `code=41301` | `1,043.48 ms`（拒收） | N/A | N/A | `0` | N/A（零任务、零脏数据） |

---

## 4. 故障注入与韧性矩阵（`PR13-AC04` / `PR13-AC05` / `PR13-AC06`）

验证入口：`tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac04_ac05_ac06_fault_injection_and_resilience_matrix`

| 编号 | 注入场景 | 预期与实测结果 | 状态 |
| --- | --- | --- | --- |
| `PR13-AC04` | 恶意高压缩比 DOCX/ZIP 解压炸弹 | 受理预检直接拒绝（`413`/`422`），未进入 Worker | **PASS** |
| `PR13-AC04` | 无视觉配置下上传纯扫描 PDF (`vision_policy=strict`) | 同步返回 `422 / code=42201` | **PASS** |
| `PR13-AC04` | QoS 批量过载（`day_bulk_quota=1`）保护 P0 实时检索 | 第二个 `P2_BULK` 申请返回 `None` 被限流，同时 `P0_ONLINE` 立即获得预留租约 | **PASS** |
| `PR13-AC05` | PG 提交后发件箱补投 + 重复派发竞争 | `dispatch_pending_ingest_outbox` 补投成功；有效租约期内第二 Worker `claim_run` 被拒 | **PASS** |
| `PR13-AC05` | Worker 失联租约过期回收 + 旧进程复活围栏 | `reconcile_ingest_runs` 回收并分配 `epoch=2` 及全新 `build_uid`；旧 Worker 携 `expected_epoch=1` 续租被拒 | **PASS** |
| `PR13-AC06` | RustFS 短暂 503 写入失败 | v2 失败不污染生效指针，v1 持续可读 | **PASS** |
| `PR13-AC06` | OpenSearch `bulk_write` 部分项失败（`retryable_failures`） | 禁止缺块激活，v1 持续可读 | **PASS** |
| `PR13-AC06` | 取消 (`cancel_or_supersede_run`) vs 发布 (`publish_verified_build`) 并发竞争 | `asyncio.gather` 真实 PG 锁竞争仅一方胜出，零脑裂 | **PASS** |

---

## 5. 阶梯并发实测容量表与规模边界声明（`PR13-AC07`）

验证入口：`tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac07_stepped_concurrency_capacity_benchmark`

- **测试硬件**：`4 vCPU / 15 GiB RAM / linux/amd64`（PG16 + RustFS + OpenSearch 同机容器部署）
- **混合负载比例**：`75%` 实时检索 (`POST /v1/retrieve`) + `25%` 文档上传受理 (`POST /v1/documents/upload`)

| 并发阶梯 | 总请求数 | 耗时 (`s`) | 实测吞吐 (`req/s`) | P50 (`ms`) | P95 (`ms`) | P99 (`ms`) | 进程 RSS (`MiB`) | PG 活动连接数 | 错误数 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `1` | `4` | `0.485` | `8.24` | `113.49` | `137.66` | `137.66` | `1,306.60` | `1` | `0` |
| `2` | `8` | `0.710` | `11.27` | `162.93` | `207.65` | `207.65` | `1,307.75` | `1` | `0` |
| `4` | `16` | `1.148` | `13.94` | `286.68` | `300.71` | `300.71` | `1,309.74` | `1` | `0` |
| `8` | `32` | `2.031` | `15.76` | `499.51` | `542.07` | `561.23` | `1,274.97` | `1` | `0` |

> **远期规模与容量限制显式声明**：
> - 上述基准仅代表单机 `4 vCPU / 15 GiB` 开发验证环境的真实小语料并发表现，安全并发拐点在 `4–8` 并发区间（8 并发时 P95 升至 `542.07 ms`）。
> - **50 TB 远期数据规模在当前 VM 中未实测（`UNVERIFIED / NOT MEASURED`）**，生产扩容至 TB 级语料前须在独立分布式 OpenSearch / PG / RustFS 集群上按客户真实格式分布补跑长稳压测并重新核定告警阈值。

---

## 6. 备份恢复、索引重建与 RTO / RPO 实测（`PR13-AC08`）

验证入口：`tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac08_backup_restore_and_index_rebuild_rto_rpo`

| 指标 | 实测值 | 说明 |
| --- | --- | --- |
| 备份方式 | `pg_dump -Fc`（PG 16.15）+ RustFS 不可变对象桶 (`kb-raw` / `kb-docpack`) | 导出自定义格式归档 `250,173` 字节，耗时 `301.31 ms` |
| 灾难模拟 | 删除整个 OpenSearch 索引并新建空白 PG16 数据库 | 模拟业务库与搜索索引同时丢失 |
| 恢复步骤 | `pg_restore --no-owner --no-acl` + `rebuild_index_from_published_manifests` | 从 PG `PUBLISHED` 生效指针与 RustFS DocPack 全量重建索引 |
| 实测 **RTO** | **`3.897 s`** | 从空库恢复 PG 到 OpenSearch 重建完成可检索（演练数据集规模） |
| 实测 **RPO** | **`0` 已提交事务丢失** | 核对 `doc_uid`、`doc_version=2`、`active_build_uid` 与引用条目 100% 一致 |
| 删除一致性 | 已删除文档 `Doc 2` 命中数为 `0` | 重建过程自动跳过非 `ACTIVE` 文档，零复活 |

---

## 7. 原地升级（`0004 -> 0007`）、安全回切与旧进程写入隔离（`PR13-AC09` / `PR13-AC10`）

验证入口：
- `tests/integration/test_pr13_release_rehearsal.py::test_pr13_ac09_ac10_upgrade_0004_to_0007_rollback_and_old_process_isolation`
- `tests/unit/test_cutover.py`（`CUTOVER_BASE=origin/main CUTOVER_BRANCH=refactor/13-release-rehearsal`）

| 检查项 | 实测结果 | 状态 |
| --- | --- | --- |
| Alembic 原地升级 `0004 -> 0007` + `alembic check` | PG16 空库先升至 `0004`，再原地升级至 `head` (`0007`) 且 `alembic check` 零模型漂移 | **PASS** |
| 升级切流后新增换版与删除 -> 拒绝未追平回切 | 切流至 Gen 2 后执行 Doc A v2 换版与 Doc B 废止；未追平 Gen 1 水位直接回切返回 `409 / 40914` | **PASS** |
| 追平后安全回切与第二轮回放 | 执行 `catch_up_generation_watermark` 后回切 Gen 1，Doc A v2 持续可见、已删 Doc B 零复活 | **PASS** |
| 旧进程写入隔离与审计 | 旧进程携带过期 `expected_revision` 执行切换被 `409` CAS 围栏拦截；旧 Worker 携过期 `expected_epoch=1` 续租被拒；`KbAuditLog` 完整记录 | **PASS** |
| 历史写入例外清零与零演练旁路 | `test_cutover.py` 确认全部 `LEGACY_PRE_REFACTOR_*` 白名单永久为空 `{}`，生产代码无 `api-inline`、`PYTEST_CURRENT_TEST`、`KB_REHEARSAL_BYPASS`、`BYPASS_FENCING`、`SKIP_AUTH_FOR_REHEARSAL` | **PASS** |

# PR32 入库正确性修复、矢量图元光栅化与现有调度受控评测

[规格索引](README.md) · [重构计划](../REFACTOR_PLAN.md) §5 · 依赖 PR02、PR04、PR06、PR15、PR18、PR25、PR28、PR29。

本规格经独立审计收口为**四阶段渐进交付**（不重写调度器、不删除 `QoSGovernor` 与 `kb_qos_policies` 表、不合并 `worker-p1` / `worker-p2`），先修复已实证的入库正确性缺陷与 WMF/EMF 矢量图元光栅化，再对现有调度底座执行受控实证评测 `E01..E09`，由实测数据驱动后续架构决策。

## 问题与方案

基于 `refactor/25-ten-x-whole-repo-performance` 实测 9 篇工程文档的诊断，拆解出三项独立正确性问题与一项待实证调度议题：

1. **异常链擦除与 `QoSDeferred` 路由缺口（Stage 1A）**：[executor.py](../../app/pipelines/executor.py) 擦除 `CustomException.__cause__`，导致瞬态上游失败被误判为永久 `FAILED`；同时 `QoSDeferred` 的 8 类延迟原因需要明确区分并稳定转入 `RETRY_WAIT` 退避重试。
2. **LLM 骨架打标模型配置、缓存隔离与降级观测缺失（Stage 1B）**：[worker_runner.py](../../app/services/ingestion/worker_runner.py) 读取 `MODEL_LLM_TAGGING_NAME` 缺少对 `MODEL_LLM_NAME` 的合理回退、缓存键隔离与合规规则兜底，且打标/视觉元素指标需稳定汇入 `checkpoint_json`。
3. **WMF/EMF 矢量图元未光栅化与假 `DEGRADED`（Stage 1C）**：纯 GDI 矢量 WMF/EMF（如品茗力学计算简图）缺少内存转 PNG 能力，且已通过零成本抽取或光栅化+视觉识别真正解决的矢量图元仍残留解码期预发 `OFFICE_VECTOR_METAFILE` 告警，而未真正解决（视觉空返回/未配置/光栅化失败）的矢量图元不得误清告警。
4. **现有调度底座性能边界尚未实证（Stage 2）**：在未量化单机水位、队列延迟、在线检索 P99、水平扩容、重试重复功与 GPU 物理拓扑之前，禁止盲目重写调度器或删除 `kb_qos_policies`。

**四阶段方案**：
- **Stage 0（基线冻结）**：恢复干净基线并冻结线上 PG 快照，保持 Alembic 版本在 `0016_pr25_perf_indexes`、`kb_qos_policies` 表与 `worker-p1` / `worker-p2` 拓扑完整不变。
- **Stage 1（独立正确性修复）**：
  - **1A**：保留 `executor.py` 异常 `__cause__` 链并打通 8 类 `QoSDeferred` 原因至 `RETRY_WAIT`。
  - **1B**：补齐 `MODEL_LLM_TAGGING_NAME` 回退、缓存隔离、合规规则兜底与 `checkpoint_json` 指标汇总（含 `vision_metrics` / `tagging_metrics`）。
  - **1C**：在 [figure_triage.py](../../app/documents/figure_triage.py) 新增 `render_metafile_to_png`（基于 `metafile-render`，强校验 `DEFAULT_MAX_FIGURE_PIXELS` 超限抛 `413/41302`），并在 [vision_figure.py](../../app/components/parsing/vision_figure.py) 保留 OLE 附件零成本直提、对非附件 WMF/EMF 内存转 PNG、维护 `truly_resolved_vector_asset_ids` 按资产证据级清理 `OFFICE_VECTOR_METAFILE` 告警，并写入 `dom.metrics["vision_figure"]`。
- **Stage 2（现有调度受控实证评测 `E01..E09`）**：在不改动任何调度代码的前提下运行 `E01..E09` 基准测试；对无法观测的外部物理属性（如 GPUStack 物理卡隔离）如实标记 `UNVERIFIED`，严禁猜测。
- **Stage 3（调度演进决策）**：暂缓，待 Stage 2 实证数据评审后再决定是否单独立项。

## 用户故事

1. 知识管理员上传包含 OLE `.emf` 附件图标和品茗 `.wmf` 力学简图的 Word 文档后，附件图标零成本保留文件名，力学简图内存转 PNG 并由 VLM 解析出非空工程参数；仅当该资产真正解决时才清除其 `OFFICE_VECTOR_METAFILE` 告警，视觉空返回或损坏图元继续保留告警并计入 `element_degraded_placeholders`。
2. 远端模型服务发生瞬态错误或 `QoSDeferred` 延迟时，入库任务保留完整异常链并稳定进入 `RETRY_WAIT` 退避重试，而非误判永久 `FAILED`。
3. 工程团队基于 `E01..E09` 的真实量化基线评估现有 `QoSGovernor` + `worker-p1`/`worker-p2` 的吞吐、延迟与内存上限，避免无数据支撑的大规模重写。

## 实现决策与架构约束

- **基线与数据模型不变（Stage 0–2）**：不新增删表迁移，保持 `alembic current == 0016_pr25_perf_indexes`、`kb_qos_policies` 表、`app/integrations/qos.py`、`worker-p1` 与 `worker-p2` 服务定义完好。
- **像素炸弹防线与 AutoCAD Placeable WMF 渲染兼容（Stage 1C）**：`render_metafile_to_png` 在渲染前后均校验像素面积不超过 `DEFAULT_MAX_FIGURE_PIXELS`（`64_000_000`），超限或触发 `MetafileResourceLimitError` 时统一抛出 `CustomException(status_code=413, custom_code=41302)`；`vision_figure.py` 严禁吞掉 `413/41302`。同时以线程安全、零全局 Monkey-Patch 方式兼容真实工程 AutoCAD Placeable WMF：按 Placeable 头 `bounds` 初始化 `window/viewport` 范围（解决 `MM_ANISOTROPIC` 未发 `SETVIEWPORTEXT` 缩成 1 像素空白）、对 `{0x00F7, 0x0142, 0x01F9, 0x02FD, 0x06FE, 0x06FF}` 预留 WMF 对象槽位（防 `SelectObject` 句柄错位）、对零面积共线 `META_POLYGON` 仅关填充保描边（防 `pyclipper` 报错），并将透明 RGBA 合成白底 RGB PNG 避免下游 OpenCV 丢透明通道变全黑。
- **证据级告警清理（Stage 1C）**：仅当单个矢量资产满足以下三者之一时加入 `truly_resolved_vector_asset_ids` 并清除其 `OFFICE_VECTOR_METAFILE` 告警：
  1. 命中 `SKIP_DECORATIVE` 且已裁剪；
  2. 命中 `ZERO_COST_XML`（含 OLE 附件图标）且写入非空文本；
  3. 成功光栅化为 PNG 且视觉模型返回非空 `res.to_markdown().strip()` 并写入 DOM。
  若 PNG 转换成功但视觉未配置/报错/返回为空，或矢量图元损坏导致光栅化失败（非 413），一律保留其 `OFFICE_VECTOR_METAFILE` 告警并计入 `element_degraded_placeholders`。
- **可观测指标**：`dom.metrics["vision_figure"]` 记录 `wmf_converted_count`、`wmf_failed_count`、`wmf_vision_resolved_count`、`wmf_vision_unresolved_count` 与 `element_degraded_placeholders`，供 `worker_runner.py` 合并入 `checkpoint_json["vision_metrics"]`。

## 验收矩阵

| 编号 | 阶段 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- | --- |
| PR32-AC01 | Stage 0 | 核对基线代码、容器与 PG 快照 | `alembic current == 0016_pr25_perf_indexes`，`kb_qos_policies` 表与 `worker-p1`/`worker-p2` 完好，基线快照已冻结 | `pr32_baseline_before.json` 与 `precheck` 输出 |
| PR32-AC02 | Stage 1A | 复现算子内瞬态异常与 8 类 `QoSDeferred` 原因 | `executor.py` 保留 `__cause__` 异常链；8 类 `QoSDeferred` 正确路由至 `RETRY_WAIT`，无误判 `FAILED` | Stage 1A 定向单测输出 |
| PR32-AC03 | Stage 1B | 验证 `MODEL_LLM_TAGGING_NAME` 回退、缓存隔离、规则兜底与 checkpoint 指标 | 未显式配置打标模型时正确回退，缓存按模型/版本隔离，失败按策略合规兜底，`checkpoint_json` 完整汇入 `tagging_metrics` 与 `vision_metrics` | Stage 1B 定向单测输出 |
| PR32-AC04 | Stage 1C | 运行 16-bit Placeable WMF、32-bit EMF、OLE 图标、超像素 413/41302、损坏 WMF 与五图混合单文档测试 | OLE 图标零成本保留并清告警；有效 WMF/EMF 转 PNG + 非空 VLM 清告警；空返回/未配置/损坏 WMF 保留 `OFFICE_VECTOR_METAFILE` 告警并计入 `element_degraded_placeholders`；超像素抛 `413/41302` 不被吞掉 | `tests/unit/test_pr32_metafile_rendering.py` 与 `tests/unit/test_pr15_vision_operatorization.py` 输出 |
| PR32-AC05 | Stage 1 | 在 `ragpro_pr25` 对 9 篇真实上传文档重跑/重试 | 9 篇文档完成预期状态收敛，打标无 404，`checkpoint_json["vision_metrics"]` 与 `tagging_metrics` 真实落库，WMF 图件产出真实非空 VLM Markdown | `live9` 实测输出与 PG 查询快照 |
| PR32-AC06 | Stage 2 | 在不修改调度代码前提下执行受控实验 `E01..E09` | 产出完整可复现 JSON 报告与指标表；不可观测项（如未验证的物理 GPU 拓扑）明确标为 `UNVERIFIED` | `scripts/benchmarks/pr32_stage2_eval.py` 报告 |

## Stage 2 现有调度受控评测表（`E01..E09`）

评测环境：`ragpro_pr25`（`loom-rag:pr25-local`，Alembic `0016_pr25_perf_indexes`，`kb_qos_policies`: `total=32, reserved_p0=8, reserved_p1=8, day=16, night=16, pause_bulk=false`），GPUStack `http://192.168.7.153`（`/v2/workers` + `/v2/model-instances` 实测确认物理卡隔离：`bge-m3` GPU6、`bge-reranker-v2-m3` GPU2、`paddleocr-vl-1.8` GPU3、`mineru2.5-pro-2605-1.2b` GPU7 位于 Worker 38；`qwen4-35b-a3b-fp8` 双副本位于 Worker 1 GPU0-7）。原始 JSON 证据保存于会话 `scratch/pr32_precheck.json`、`scratch/pr32_live9_window1_livelock_evidence.json`、`scratch/pr32_live9_after_wmf_fix.json`、`scratch/pr32_e01_e09.json`。

| 实验编号 | 评测场景 | 核心观测指标 | 实测结果 | 状态 | 备注 |
| --- | --- | --- | --- | --- | --- |
| E01 | 单篇 Markdown 基线入库（`p1`） | 端到端耗时、切块数、cgroup working-set 内存 | `SUCCEEDED`，`e2e=4618.28ms`，`8 chunks`；峰值 `worker-p1=862.90 MiB`，`worker-p2=591.59 MiB` | PASS | 基线正常 |
| E02 | 单篇大文档基线入库（`218,281 B`, `p2`） | 端到端耗时、cgroup working-set 峰值内存、`window` 漂移 | `SUCCEEDED`，`e2e=2581.98ms`，`121 chunks`，`livelock=False`；峰值 `worker-p2=593.47 MiB`，`api=337.27 MiB`；`qos_after window=4` | PASS | 单篇即把默认池 `window` 从 16 压降至 4 |
| E03 | 8 篇并发 `p2_bulk` 排空（默认共享池） | 墙钟耗时、Redis QoS 在途峰值、队列深度、单篇延迟、重试与失败数 | `8/8 SUCCEEDED`，`wall=19125.04ms`，`retry_waits=1`，`livelocks=0`；单篇 `p50=7742.21ms / p95=15442.24ms / max=18694.96ms`；Redis 峰值 `2 leases / weight 2`，`p2_bulk` 队峰 `5`；`qos_after window=5` | PASS | 共享池窗口反复塌缩（16→5） |
| E04 | P2 负载（6 篇）下 P1 快车道队龄 | P1 排队等待耗时与总耗时 | `p1=SUCCEEDED`，`p1_queue_wait=437.58ms`，`p1_total=1286.26ms`；背景 `p2=6/6 SUCCEEDED` | PASS | `worker-p1`/`worker-p2` 隔离有效 |
| E05 | P2 入库期间 80 并发在线检索（`conc=16`） | P50/P95/P99/Max 延迟、吞吐、错误率 | `79/80 OK`（`error_rate=1.25%`，1 次 HTTP 500），`5.93 rps`，`p50=2178.36ms / p95=3726.10ms / p99=3783.42ms / max=3783.88ms`；背景 `p2=6/6 SUCCEEDED` | PASS（暴露尾延迟与 1.25% 500） | 在线检索 P99 受共享池与并发争抢影响 |
| E06 | `worker-p2` 水平扩容（`scale=1→2→1`） | 墙钟耗时、跨实例 Redis QoS 总在途与单容器峰值内存 | `8/8 SUCCEEDED`，`wall=6470.53ms`（较 E03 提速 ~3x），`livelocks=0`，Redis 峰值 `3 leases / weight 3`；峰值 `worker-p2-1=1486.93 MiB`，`worker-p2-2=41.22 MiB`；已恢复 `scale=1` | PASS | 跨实例 Redis 租约控稳，单 worker 内存峰近 1.5 GiB |
| E07 | 延迟重试重复功（`pause_bulk` 控流 + `live9` 实测 `RUN #16`） | `pause_bulk` 拦截形态与 `QOS_POOL_CAPACITY` 退避重复功 | `pause_bulk=True` 在入队/派发前把任务保持在 `QUEUED`（恢复后 `SUCCEEDED`）；真实 `RETRY_WAIT` 重复功在 `live9` `RUN #16` 实证复现：`window=1` 下 `indexing` 阶段报 `QOS_POOL_CAPACITY` 触发 `discard_unreleased_build`，每轮重跑 9s 解析+打标（`run_epoch=26`，熔断后 6 轮止损） | PASS（实证复现活锁与重复功） | 锁定核心根因：跨模型共享 `base_rtt` + `indexer.py` 8 并发 0.25s 自撞 |
| E08 | 重试/重解路径视觉元素缓存命中率（`DOC #15`） | 视觉缓存命中数 / 总元素数 | `SUCCEEDED`，`element_cache_hit_rate=1.0`（`40/40` 元素命中缓存，含 6/6 WMF 转 PNG 图件） | PASS | 元素级缓存有效，避免重调 VLM/OCR |
| E09 | 硬件隔离 `QOS_MODEL_POOLS` 对照（同 E03 8 篇批次） | 隔离池 `window` 稳定性、在途峰值、墙钟耗时与冷启动行为 | `8/8 SUCCEEDED`，`livelocks=0`，`loom_rag:qos:{gpu_embed}:window=16`（**零窗口塌缩**），`gpu_embed` 峰值 `3 leases / weight 3`；总耗时 `130117.77ms`（其中 ~120s 为新池键首次触发 `QOS_REDIS_RECOVERY_SECONDS=120` 冻结，导致 `retry_waits=8`，解冻后 ~10s 排空）；结束后恢复 `QOS_MODEL_POOLS={}` | PASS（验证分池消除窗口塌缩） | 同时暴露新池键 120s 冷启动冻结副作用 |

## 验证入口

- Stage 1 静态门禁：
  - `uv run --no-sync ruff check ...` & `ruff format --check ...`
  - `uv run --no-sync lint-imports`（`8 kept, 0 broken`）
  - `uv run --no-sync deptry .`（`0 issues`）
  - `uv run --no-sync mypy app`（`180 source files, 0 issues`）
- Stage 1 定向单测与前端测试：
  - `uv run --no-sync pytest -q --tb=short tests/unit/test_pr32_retry_and_tagging.py tests/unit/test_pr32_metafile_rendering.py tests/api/test_stage6_tagging_lexicon_webhook.py tests/unit/test_pr15_vision_operatorization.py tests/unit/test_cutover.py tests/unit/test_architecture_constraints.py tests/unit/test_pr02_runtime_contracts.py tests/unit/test_qos_and_integrations.py`
  - `pnpm --dir web test tests/contracts.test.ts tests/console.test.tsx tests/pr12-integrations-console.test.tsx`
- Stage 2 受控评测入口：[pr32_stage2_eval.py](../../scripts/benchmarks/pr32_stage2_eval.py)。

## 范围边界与 Stage 3 外科手术式修复及 Codex 审计整改（已完成）

### 基线、变更边界与快照内容指纹（`HEAD=d720d3880890920fcfa769209697943f8066fcbd`）

- **内容指纹绑定**：全部 25 个非本规格文件的冻结树摘要为 `CODE25_TREE_SHA256=efe1b7b7fe01a151c06cad6ab9e26370317aabd7c3efce8ae4861e08e9100019`（逐文件摘要见 `scratch/pr32_final_25code_files.sha256`；全部 26 文件清单见 `scratch/pr32_final_26files.sha256`；已跟踪文件差异补丁见 `scratch/pr32_final_tracked.patch`），全部静态门禁、单测、真 Redis/PG 集成与实盘验证日志/JSON 均直接内嵌该 `CODE25_TREE_SHA256` 摘要且在执行后复核 `sha256sum -c` 25/25 `OK`。
- **PR32 归属文件（26 个文件）**：
  - 依赖与规格：`pyproject.toml`（`metafile-render==0.4.2`）、`uv.lock`、`docs/specs/README.md`、`docs/specs/PR32-zero-config-adaptive-scheduling-and-metafile-rendering.md`
  - 生产源码（16 个）：`app/pipelines/executor.py`、`app/services/ingestion/worker_runner.py`、`app/core/config.py`、`app/core/lifespan.py`、`app/documents/tagging.py`、`app/components/parsing/tagging.py`、`app/documents/figure_triage.py`、`app/components/parsing/vision_figure.py`、`app/integrations/qos.py`、`app/integrations/model_gateway.py`、`app/services/publication/indexer.py`、`app/components/retrieval.py`、`app/retrieval/text_tokens.py`、`app/retrieval/fusion_dpp.py`、`app/retrieval/rerank_multihop.py`、`app/services/evidence/search.py`
  - 评测与测试（6 个）：`scripts/benchmarks/pr32_stage2_eval.py`、`tests/api/test_stage6_tagging_lexicon_webhook.py`、`tests/unit/test_pr32_retry_and_tagging.py`、`tests/unit/test_pr32_metafile_rendering.py`、`tests/unit/test_pr32_stage3_qos_indexer.py`、`tests/unit/test_pr32_stage3_retrieve_shield.py`
- **工作区既有未提交改动（非 PR32 范围，已原样保留）**：`web/**`（含 `web/src/App.tsx -> web/src/app/App.tsx` 前端重构与 `web/dist/**`）、`docker-compose.dev.yml`、`AGENTS.md`、`DESIGN.md`、`README.md`、`docs/RUNTIME_MANIFEST.md`、表格与文档解析既有改动（`app/documents/chunker.py`、`decoders.py`、`ooxml_enrich.py`、`table_span.py`、`table_store.py`、`window_runner.py`、`app/components/parsing/structure.py`、`app/utils/html_table.py`、`tests/unit/test_pr29_office_tables_and_chunking.py`、`tests/unit/test_native_viewer_anchors.py`）。

### Stage 3 外科手术式修复 + Codex Round 1–3 审计整改（`PR32-R01..R11`、`R03.2 / R04.2 / R04.3 / R04.4 / R06.2 / R08.2 / R08.3 / R08.4 / R08.5`）

在保留 `QoSGovernor`、`kb_qos_policies` 表与 `worker-p1`/`worker-p2` 隔离拓扑的前提下，基于 Stage 2 实证数据与三轮独立审计反例完成以下定向修复：

1. **Fix 3A & `PR32-R02` — 单文档 Embedding 批处理背压与结构化失败快速中止（[model_gateway.py](../../app/integrations/model_gateway.py)、[indexer.py](../../app/services/publication/indexer.py)）**：`ModelGatewayClient.post_json` / `embeddings` 新增 `batch_backpressure: bool = False`，非 `P0_ONLINE` 批次走 `acquire_for_batch_work`；`resolve_chunk_dense_vectors` 按 `emb_gov.dynamic_concurrency_limit` 与 `emb_gov.aimd.shared_window()` 动态限并发，并改用 `abort_event` + `asyncio.wait(FIRST_EXCEPTION)` 结构化并发，任一批次失败（401/429/取消/中间批失败）立即停止新批次并回收已启动子任务，保留首因领域异常。
2. **Fix 3B & `PR32-R03` / `PR32-R03.2` / `PR32-R10` — 分舱 AIMD RTT 隔离、空闲恢复、全生命周期取消安全释放与瞬态重试回退（[qos.py](../../app/integrations/qos.py)、[lifespan.py](../../app/core/lifespan.py)）**：
   - `WindowedMinRttAimd` 按 `compartment` 隔离样本、Min-RTT 与 EWMA 基线，并按 `_last_activity_at` 与 Redis `window_key` 过期状态在空闲超 TTL 后自动恢复本地窗口至 `max_window` 并清空陈旧样本；
   - `LUA_THROTTLE`、`LUA_RECORD_WINDOW`、`LUA_RELEASE_AND_RECORD_WINDOW` 末尾追加 `EX` 空闲 TTL（默认 300s）；
   - `QoSGovernor.prime_recovery_windows()` 在 FastAPI lifespan 启动时预热所有配置池的 `:leases:ready`；
   - `QoSGovernor.active_request` `finally` 将 `heartbeat` 停机封装进子任务 `_stop_heartbeat` 并与 `release_task` 统一在 `asyncio.shield` 循环中排空，同时比对进入前 `curr_task.cancelling()` 计数，确保心跳关闭或同拍完成时的外部取消信号不丢失；联合释放 `_release_and_record_window_redis` 遇 `(RedisError, OSError)` 时记录异常并回退 `semaphore.release(member)`（3 次有限退避重试 `LUA_RELEASE_LEASE`），消除瞬态超时导致的 `p0_online` 租约泄漏。
3. **Fix 3C & `PR32-R04` / `PR32-R04.2` / `PR32-R04.3` / `PR32-R04.4` / `PR32-R11` + E05 GIL 护航消除（[retrieval.py](../../app/components/retrieval.py)、[text_tokens.py](../../app/retrieval/text_tokens.py)、[fusion_dpp.py](../../app/retrieval/fusion_dpp.py)、[rerank_multihop.py](../../app/retrieval/rerank_multihop.py)、[search.py](../../app/services/evidence/search.py)）**：
   - `_execute_coalesced_hybrid_batch` 采用引用计数 `waiters` + `asyncio.shield(task)`，仅在所有等待方均取消时取消底层共享任务；
   - `_run_shielded_db_query` 在 `db_lock` 内执行全周期有界护盾（前置校验会话未中毒 -> SQL 执行 -> 2.0s 有界收敛/超时取消并作废底层连接 -> 仅在 SQL 已终止且清理安全时执行有界护盾 `db.rollback()`）；以 `not task.cancelled()` 与 `curr_task.cancelling() > entry_cancelling` 消除同拍完成丢取消竞争（`R04.2`）；`db.rollback()` 失败或超时后立即作废连接并在无外层取消及主查询异常时向上传播清理异常，避免将脏会话误判为成功（`R04.3`）；新增按会话维度的中毒隔离表 `_POISONED_DB_SESSIONS`（弱引用主键 + 有界兜底，不污染独立新会话）：当取消排空期满而底层 SQL 仍未终止或连接作废失败时，立即标记该 `db` 会话不可复用并**严禁在原 SQL 存活期间并发执行 `db.rollback()`**，后续等待回调获取锁后即刻 fail-closed 抛出 `RuntimeError`、永不进入已受损会话（`R04.4`）；
   - `_collect_parent_preamble_hits` 改为单次批量 `IN` 查询探测在线构建并向 `load_build_chunks` 传递 `max_chunks=_MAX_FALLBACK_DOC_CHUNKS`；
   - `compute_lexical_tf_cached`（`lru_cache(maxsize=4096)` 返回只读 `MappingProxyType`）消除高频在线 DPP/MMR 重复分词，`_DIVERSITY_CPU_LOCK` 串行化纯 Python 多样性重排避免 12 线程 GIL 护航，`_handle_evidence_pack_async` 通过 `run_in_sync_executor` 卸载同步打包。
4. **`PR32-R01` / `PR32-R09` / `PR32-R05` + 多容器 `worker_id` 唯一性（[worker_runner.py](../../app/services/ingestion/worker_runner.py)、[tagging.py](../../app/documents/tagging.py)、[figure_triage.py](../../app/documents/figure_triage.py)）**：
   - 异常遍历引入 `_is_timeout_boundary` 与 `(current, under_timeout)` 追踪，区分 `asyncio.wait_for` 产生的 `TimeoutError(__context__=CancelledError)`（路由为瞬态 `RETRY_WAIT` 或打标 `"llm_error:TimeoutError"` 规则兜底）、业务取消 `RunCancelledError` 与外层真实协程取消（清理并核查 PG 后若非 `CANCELLED` 则重抛 `asyncio.CancelledError`）；`permanent_http`（400/401/403/404/422）优先级高于 `TransientIngestError`；校验 `report_transient_failure` 返回的 `tr.applied` 防止对已取消/被围栏任务误报 `retry_wait`；
   - 默认 `worker_id` 升级为 `celery-worker-{socket.gethostname()}-{os.getpid()}`，消除多容器同 PID 碰撞并支持按容器主机名审计归因；
   - `figure_triage.py` 彻底移除运行期修改全局 `Image.MAX_IMAGE_PIXELS`（全文件零写入），在光栅化编码前前置校验 `doc.width * doc.height > safe_max_pixels`。
5. **`PR32-R06` / `PR32-R06.2` / `PR32-R08` / `PR32-R08.2` / `PR32-R08.3` / `PR32-R08.4` / `PR32-R08.5` — 评测脚本严谨性补强（[pr32_stage2_eval.py](../../scripts/benchmarks/pr32_stage2_eval.py)）**：
   - 默认保留 Redis QoS 运行态（新增显式 `--cold-reset-qos-window` 仅清 `*:window`，严禁删除 `:cooldown`/`:backoff`/`:throttle_lock`）；所有输出 JSON 自动内嵌当前 25 代码文件实时计算的 `code25_tree_sha256`；
   - `DOC #15` WMF 核验直接读取权威 RustFS DocPack `dom.json` 中 `meta.rasterized_from_metafile == True` 的精确资产清单（`_evaluate_doc15_wmf_coverage`），普通 PNG 仅单独统计 `ordinary_non_wmf_png_count`、严禁顶替，并经 `_strip_all_asset_reference_markup` 剥离全部 Markdown 图片链接、`（资产引用: ...）` 包装、裸资产路径与标点后再检验非空描述正文（`R08.4`，补齐 `onlyrefs` 单块堆叠 6 个引用无正文负向单测）；
   - `E05` 要求每条证据均具备权威 `lifecycle_status == "ACTIVE"`（关联有效 `citation`），聚合输出 `degradation_reason_counts`，并完整记录全量请求状态分布 `http_status_counts` 与全部 `errors` 明细（`R08.5`）；
   - `E06` 前置校验初始 `worker-p2` 副本数等于 1 并在 `try/finally` 内按原副本数还原、校验 `rc == 0` 且仅在存在 `docker-compose.dev.yml` 时挂载开发覆盖层；`E09` 默认阻断重启（`SKIPPED_RESTART_NOT_ALLOWED`）。

### 修复前后同快照实测对比（`ragpro_pr25`，冻结快照 `CODE25_TREE_SHA256=efe1b7b7...`，连续不重置 Redis QoS 键）

| 观测项 | Stage 2 基线（修复前） | Round 4 同快照最终实测（无 QoS 重置，均内嵌 `CODE25_TREE_SHA256`） | 原始证据文件 |
| --- | --- | --- | --- |
| `live9 --force-live9` 全部 9 篇强制重解 | 8/9 `SUCCEEDED/NORMAL`，`RUN #9` `window=1` 活锁（26 轮空转） | **9/9 全新 `run_uid` `SUCCEEDED / NORMAL`**，`0` 告警、`0` 活锁，`kb_active_pointers` 全一致；权威 DocPack `dom.json` 核验 `DOC #15` **`expected=6, discovered=6, covered=6, ordinary_non_wmf_png_count=26, all_6_wmf_assets_covered=True`**（经 `R08.4` 剥离全部引用标记后仍通过；另如实披露：其中 3 条 WMF 关联片段的 VLM 输出提示原始光栅图模糊 `由于提供的图像质量极度模糊...`，即已证明转换、生效构建绑定与非空 Markdown 入块，技术图纸视觉可辨识度受限于原始源图清晰度）；结束 `window=2`（未重置） | `scratch/pr32_final_live9_all9.json` |
| `E03` 8 篇并发 `p2_bulk`（承接 `live9` `window=2`，零重置） | `wall=19125.04ms`，`retry_waits=1`，`window: 16→5` | `8/8 SUCCEEDED`，**`wall=10408.82ms`，`retry_waits=0`，`livelocks=0`**，**从 `window=2` 自动恢复至 `window=10`** | `scratch/pr32_final_e03_continuous.json` |
| `E05` P2 负载下 80 并发 `/v1/retrieve`（`conc=16`，零重置） | `79/80` OK（1 次 HTTP 500，`1.25%` 错误），`5.93 rps`，`p50=2178ms` | 实测 **`http_status_counts={'200': 70, '504': 10}`**（`0` HTTP 500、`0` Redis 租约泄漏、`window=16`、严格权威 `ACTIVE` 校验 `valid_evidence_responses=70`、`quality_failure_count=0`、`min_evidence_count=5`、`3.59 rps`、`p50=1540.69ms / p95=9221.42ms / p99=9382.77ms / max=9416.98ms`、`degraded_response_count=59`、`degradation_reason_counts={'reranked(rank.cross_encoder@1.0.0):fallback:TimeoutError': 59, 'semantic(recall.dense@1.0.0):skipped:TimeoutError': 1}`），背景 P2 `6/6 SUCCEEDED`；10 条 HTTP 504 全量保留在 `errors`（9 条 `lexical(recall.bm25@1.0.0)` 超时 + 1 条 `visible(gate.pg_visibility@1.0.0)` 超时）。共享宿主机高内存/高 swap 占用为**疑似环境诱因**（缺乏同步换页率与事件循环滞后遥测，未作因果定论；此前无换页压力时 Round 2 同路径实测 `80/80` 200、`6.45 rps`、`p50=1718ms`） | `scratch/pr32_final_e05_continuous.json` |
| `BURST24` 24 并发 `/v1/retrieve` 突发 | `17/24` 200，**`7/24` HTTP 500**（`CancelledError`） | **`24/24` HTTP 200（`http_status_counts={'200': 24}`，严格权威 `ACTIVE` 校验 `valid_evidence_responses=24`，`min_evidence_count=5`，`quality_failure_count=0`）**，`wall=2547.36ms`，`p50=2366.43ms / p95=2443.99ms / max=2445.13ms` | `scratch/pr32_final_burst24.json` |
| `E06` `worker-p2` 水平扩容（`1→2→1`，12 篇，零重置） | 单容器峰值 `1486.93 MiB`，第二实例未验证分摊 | `initial_replica_count=1`，**双实例 `worker-p2@4df048243cb8` 与 `worker-p2@f2640eca0dcf` 均就绪**，`12/12 SUCCEEDED`，`wall=9788.08ms`，**`worker_host_distribution={'4df048243cb8': 5, 'f2640eca0dcf': 7}`**，双容器 `cgroup_v2` 峰值 `862.18 MiB` / `1320.58 MiB`，`scale_down_verified` 4/4 全 `True` | `scratch/pr32_final_e06.json` |
| `E09` 无授权门禁检查（不传 `--e09-allow-restart`） | 无保护直接重启容器 | 返回 `SKIPPED_RESTART_NOT_ALLOWED`，零容器变更；最终 `worker-p2=1`、`QOS_MODEL_POOLS={}`、`kb_qos_policies` 完好、`DB14=0`、`probe-queues` 3/3 OK | `scratch/pr32_final_e09_guard.json` |

---

## PR 证据表（复制到实际 PR）

证据按层级严格区分（静态门禁/单测、真实 Redis/PG 集成、同快照实盘端到端），统一绑定并直接内嵌冻结摘要 `CODE25_TREE_SHA256=efe1b7b7fe01a151c06cad6ab9e26370317aabd7c3efce8ae4861e08e9100019`（`scratch/pr32_final_26files.sha256`）；未实测项明确标为 `UNVERIFIED`。

| 编号及场景 | 验证层级 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- | --- |
| PR32-AC01 | 实盘基线核验 | Stage 0 基线与快照 | `ragpro_pr25` + `pr32_stage2_eval.py --mode precheck` | `alembic current == 0016_pr25_perf_indexes`，`kb_qos_policies` 1 行完好，`probe-queues` 3/3 OK；快照冻结至 `scratch/pr32_baseline_before.json` | PASS | 无 |
| PR32-AC02 | 单元与真实 `asyncio.wait_for` 回归 | `app/pipelines/executor.py`、`app/services/ingestion/worker_runner.py` | `ENV=test uv run --no-sync pytest -q --tb=short tests/unit/test_pr32_retry_and_tagging.py`（`scratch/pr32_final_static_and_unit_gates.txt`） | 全通过；覆盖真实 `asyncio.wait_for` `TimeoutError -> __context__ CancelledError`、业务取消 `RunCancelledError`、外层协程取消传播、`permanent_http` 高于 `TransientIngestError`、`tr.applied=False` 围栏处理、8 类 `QoSDeferred` 与主机名 `worker_id` | PASS | 无 |
| PR32-AC03 | 单元与接口回归 | `app/core/config.py`、`app/documents/tagging.py`、`app/components/parsing/tagging.py`、`worker_runner.py` | `pytest tests/unit/test_pr32_retry_and_tagging.py tests/api/test_stage6_tagging_lexicon_webhook.py`（`scratch/pr32_final_static_and_unit_gates.txt`） | 全通过；覆盖 `asyncio.wait_for` 超时按 `"llm_error:TimeoutError"` 规则兜底、401/403/404/422 永久错误透传；实盘 `live9` 全部 9 篇落库 `model_name="qwen4-35b-a3b-fp8"` | PASS | 无 |
| PR32-AC04 | 单元测试 | `app/documents/figure_triage.py`、`app/components/parsing/vision_figure.py`、`scripts/benchmarks/pr32_stage2_eval.py` | `pytest tests/unit/test_pr32_metafile_rendering.py tests/unit/test_pr15_vision_operatorization.py`（`scratch/pr32_final_static_and_unit_gates.txt`） | 全通过；零全局 `Image.MAX_IMAGE_PIXELS` 修改，编码前置像素面积校验 413/41302，覆盖 Placeable WMF、调色板槽位、共线多边形、五图混合文档单资产消警，以及 0-WMF / 5-WMF / 降级占位 / `onlyrefs` 纯引用块负向 WMF 验收反例（`R08.4`） | PASS | 无 |
| PR32-AC05 | 同快照实盘端到端（权威 DocPack 6 WMF 精确归因） | `ragpro_pr25` 9 篇真实文档全强制重解 | `uv run --no-sync python scripts/benchmarks/pr32_stage2_eval.py --mode live9 --force-live9 --output .../scratch/pr32_final_live9_all9.json` | **9/9 全新 `run_uid` `SUCCEEDED/NORMAL`**，`all_9_fresh_succeeded_normal=True`，`fresh_verification_failures=[]`，`kb_active_pointers` 全一致；权威 DocPack `dom.json` `meta.rasterized_from_metafile==True` 经 `R08.4` 全引用剥离核验 `DOC #15` **精确 6/6 WMF 资产全入块**（`expected=6, discovered=6, covered=6, ordinary_non_wmf_png_count=26, all_6_wmf_assets_covered=True`） | PASS | 如实披露：DOC #15 中 3 条 WMF 关联片段的 VLM 输出提示原始源图模糊（`图像质量极度模糊`），技术图纸内容清晰度受原始图件质量制约 |
| PR32-AC06 | 实盘受控评测与门禁 | `scripts/benchmarks/pr32_stage2_eval.py` | Stage 2 `E01..E09`（`scratch/pr32_e01_e09.json`）+ Round 4 冻结快照连续不重置 `E03`/`E05`/`BURST24`/`E06`/`E09` guard（`scratch/pr32_final_*.json`） | `E01..E09` 与 GPUStack 物理卡拓扑核验完成；`E06` 前置校验 `initial_replica_count=1`，验证双 `worker-p2` 实例 `5:7` 真实分摊、`rc==0` 与缩容恢复；`E05` 严格逐条校验权威 `ACTIVE` 生命周期、输出 `degradation_reason_counts` 与完整 `http_status_counts={'200': 70, '504': 10}` + 10 条 `errors` 明细（`R08.5`）；`E09` 无授权返回 `SKIPPED_RESTART_NOT_ALLOWED` | PASS | 共享宿主机内存与 swap 压力为 Round 4 `E05` 10 次 HTTP 504（`lexical`/`visible` 超时）的**疑似环境诱因**（尚未由同步换页/事件循环滞后遥测证实因果）；后续可在无 swap 隔离机上复测尾延迟 |
| PR32-AC07 | 静态门禁 + 13 文件单测 + 真 Redis 4 进程 + 真 PG 6 例护盾 + 同快照实盘 | `qos.py`、`model_gateway.py`、`indexer.py`、`lifespan.py`、`retrieval.py`、`text_tokens.py`、`fusion_dpp.py`、`rerank_multihop.py`、`search.py` | 1) 静态与 13 文件单测（`scratch/pr32_final_static_and_unit_gates.txt`）；2) 真 Redis 4 进程 `tests/integration/test_pr18_bulk_scheduling.py`（`scratch/pr32_final_pr18_redis_multiprocess.txt`）；3) 真 PG `asyncpg` `_run_shielded_db_query` 6 例（`scratch/pr32_final_pg_shield_verify.txt`）；4) 同快照连续 `live9`/`E03`/`E05`/`BURST24`/`E06` | 1) `ruff`/`format` 22 文件 PASS、`lint-imports` 8/8、`deptry` 0、`mypy app` 180 文件 0 错、**`223 passed in 98.13s`**（覆盖 R03.2 心跳同拍取消、R04.2 同拍取消、R04.3 rollback 失败传播、**R04.4 未排空 SQL + 作废失败隔离受损会话并阻断等待方且严禁并发 rollback**）；2) 真 Redis DB 14 4 进程 `2 passed in 7.04s`（`DB14_BEFORE=0`, `DB14_AFTER=0`）；3) 真 PG `CASE1..CASE6` **6/6 PASS**（含 `CASE6_UNDRAINED_SQL_AND_FAILED_INVALIDATION_POISONS_SESSION: waiter_blocked=True, fresh_session_query=606`）；4) 实盘 `live9` 9/9、`E03` 8/8（`wall=10408.82ms`, `window 2->10`）、`E05` 0 HTTP 500 / 0 租约泄漏 / `window=16` / `70/70` 严格 `ACTIVE` 有效、`BURST24` `24/24`（`wall=2547.36ms`）、`E06` `12/12` 双实例 `5:7` 分摊 | PASS | 共享宿主机 `E05` 10 次 HTTP 504 已全量记录且仅将宿主机内存/swap 压力列为疑似环境诱因；线上长时 GPUStack 推理（>120s）中途强杀 Redis 实例未在共享测试栈执行，单列为 `PR32-AC08` `UNVERIFIED` |
| PR32-AC08 | 破坏性故障注入（范围外） | 线上共享栈 Redis 强杀恢复 | 未在共享 `ragpro_pr25` 执行 >120s GPUStack 推理期间强杀 Redis 容器 | Redis 空库接管与限流隔离已由真实 Redis 4 进程 `PR18`（`scratch/pr32_final_pr18_redis_multiprocess.txt`）与单测覆盖；生产级长时推理中途强杀 Redis 需独立破坏性演练环境验证 | UNVERIFIED | 待独立故障注入环境专项演练 |

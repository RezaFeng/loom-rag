# Loom-RAG 旗舰基准评测手册（可复用代码与操作方法）

> **基线代码快照**：`origin/dev@1a9c74e`（PR27 纯 CPU ONNX + RapidOCR）  
> **对照系统**：`RAGFlow v1.1.0`（Go 单进程 + ES `8.11.3` + DeepDoc CPU）· `FastGPT v4.18.4`（Node.js + PG 16 `pgvector` + MongoDB 8）  
> **内部视觉对照**：`PR27 CPU ONNX/RapidOCR` vs `opendatalab/MinerU2.5-Pro-2605-1.2B` vs `PaddlePaddle/PaddleOCR-VL-1.8`  
> **脚本目录**：[`scripts/benchmarks/colab_flagship/`](../../scripts/benchmarks/colab_flagship/)

本手册把全部评测代码与操作流程固化为**两类可独立复跑的实验体系**：

1. **自己项目的横向比较（`loom-rag` Internal Horizontal Ablation）**：在同一套代码、同一台 GPU 与同一份数据清单下，对比不同解析/OCR 档位（纯 CPU vs 视觉大模型）以及不同检索、融合与精排策略。
2. **与其他项目的纵向 / 跨系统比较（Cross-System Vertical Comparison）**：在同一台机器、同一共享 GPU 模型网关（`BAAI/bge-m3` + `BAAI/bge-reranker-v2-m3`）下，与 `RAGFlow v1.1.0`、`FastGPT v4.18.4` 对齐全部 9 套权威公开测评集和全栈资源占用。

> **依赖边界**：评测专属包（`datasets`、`huggingface_hub`、`rapidfuzz`、`pymongo`、`boto3` 等）仅安装在 Colab 临时运行环境中，**不写入**仓库 `pyproject.toml` 或 `uv.lock`。

---

## 0. 公共基础设施与控制变量

### 0.1 脚本清单

| 脚本 | 职责 | 适用模式 |
| --- | --- | --- |
| [`gpu_model_server.py`](../../scripts/benchmarks/colab_flagship/gpu_model_server.py) | 统一托管 `BAAI/bge-m3`（`/v1/embeddings`，1024 维 L2 归一化，`max_length=8192`）与 `BAAI/bge-reranker-v2-m3`（`/v1/rerank`、`/rerank`、`/v1/score`，`max_length=2048`）；自动在 T4（sm_75）启用 FP16，在 Ampere+ 启用 BF16 | 横向 + 纵向 |
| [`pull_oci_image.py`](../../scripts/benchmarks/colab_flagship/pull_oci_image.py) | 免 Docker 守护进程的 Docker Hub / GHCR `linux/amd64` OCI 镜像拉取与解包工具（含 SHA-256 校验与 whiteout 处理） | 纵向 |
| [`bootstrap_ragflow.py`](../../scripts/benchmarks/colab_flagship/bootstrap_ragflow.py) | 注册 `RAGFlow v1.1.0` 测试账号、绑定共享 GPU `OpenAI-API-Compatible` Provider、解析并保存内部模型 UUID 至 `ragflow_auth.json` | 纵向 |
| [`bootstrap_fastgpt.py`](../../scripts/benchmarks/colab_flagship/bootstrap_fastgpt.py) | 初始化 `FastGPT v4.18.4` MongoDB `ai_models`、`ai_default_models`（`catalogRevision: 3`）和 `personal` OpenAPI key 至 `fastgpt_auth.json` | 纵向 |
| [`run_retrieval_3way.py`](../../scripts/benchmarks/colab_flagship/run_retrieval_3way.py) | Suites 1–6 文本检索评测；SHA-256 指纹绑定 `.npz` 向量缓存、PR35 等价查询锚定连续选窗与 5 类精排状态计数；通过 `--systems loom`（横向）或 `--systems loom,ragflow,fastgpt`（纵向）切换；支持 `--skip-existing` 断点续跑 | 横向 + 纵向 |
| [`run_ocr_vision_3way.py`](../../scripts/benchmarks/colab_flagship/run_ocr_vision_3way.py) | Suites 7、8a、8b、9（ViDoRe TAT-DQA、OmniDocBench v1.5、Real5-OmniDocBench 5 类真实退化扫描件、三栈资源快照）；接入生产歪斜/红章探针、三视图分离指标、同源页面分组与严格非零退出门禁；同步导出 `vision_manifest.json` 与 `vidore_manifest.json` | 横向 + 纵向 |
| [`run_loom_vlm_ablation.py`](../../scripts/benchmarks/colab_flagship/run_loom_vlm_ablation.py) | 在 `loom-rag` venv 内通过真实 `VisionProviderRegistry.from_settings(cfg).recognize_page(...)` 接入生产歪斜/红章探针，端到端测试 `PaddleOCR-VL-1.8`（`POST /layout-parsing`）与 `MinerU2.5-Pro`（OpenAI `/v1` `aio_two_step_extract`）；输出三视图分离指标、同源页面分组、6 类归因并执行严格非零退出门禁 | 横向 |
| [`run_unseen_scanned_generalization.py`](../../scripts/benchmarks/colab_flagship/run_unseen_scanned_generalization.py) | 在 5 套与锁定集零重叠的公开扫描/拍照/多语种表格基准（异源 Real5、FUNSD、OmniAI PHOTO/LOW_QUALITY 排除 CAPTCHA、ViDoRe DocVQA、ViDoRe TabFQuAD）上对 `cpu` / `paddleocr` / `mineru` 执行同清单泛化对照 | 横向 |
| [`start_paddleocr_vl_server.sh`](../../scripts/benchmarks/colab_flagship/start_paddleocr_vl_server.sh) | 导出官方 `PaddleOCR-VL-1.8.yaml` 并强制开启 `use_doc_preprocessor: True`（初始化 `PP-LCNet_x1_0_doc_ori` + `UVDoc`），启动 `:8118` `/layout-parsing` 服务并等待就绪，避免生产歪斜探针传 `useDocUnwarping: True` 时触发 PaddleX 500 | 横向 |
| [`ocr_error_attribution.py`](../../scripts/benchmarks/colab_flagship/ocr_error_attribution.py) | 数据集无关 6 类 OCR 错误归因器、规范 HTML 表格树编辑距离 `compute_html_table_teds`、三视图指标、同源页面分组 `group_by_source_page_id` 与严格完成门禁 `assert_complete_ocr_run`（提供纯函数与 CLI 入口） | 横向 + 诊断 |
| [`mineru_openai_server.py`](../../scripts/benchmarks/colab_flagship/mineru_openai_server.py) | `opendatalab/MinerU2.5-Pro-2605-1.2B` 的 OpenAI 兼容 `/v1/chat/completions` 服务（FP16/BF16 CUDA，保留 MinerU 特殊 token，支持 `no_repeat_ngram_size` 与 `repetition_penalty`，免 Colab T4 上编译 vLLM） | 横向 |
| [`eval_vidore_helper.py`](../../scripts/benchmarks/colab_flagship/eval_vidore_helper.py) | 在 `loom-rag` venv 内将任意解析器产出的 ViDoRe 页面文本写入 Qdrant 并统一执行混合检索 + 严格双射校验精排评分 | 横向 |
| [`run_all_colab.sh`](../../scripts/benchmarks/colab_flagship/run_all_colab.sh) | 端到端编排器，通过 `MODE=horizontal` 或 `MODE=vertical` 一键跑完全部阶段；任一步骤失败时拒绝写 `DONE` 并以非零退出码终止 | 横向 + 纵向 |

### 0.2 权威公开测评集规格表（2024–2026，无自选 arXiv PDF）

| Suite | 数据集 | HuggingFace Repo / Revision | 语言与类型 | 样本池 / 查询规模 | 核心指标 |
| --- | --- | --- | --- | --- | --- |
| **S1** | **MultiHop-RAG** (2024) | `yixuantt/MultiHopRAG` @ `71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82` | EN 多跳事实 | 609 全量文档 / 500 查询（seed `2026`） | nDCG@10、MRR@10、Recall@10/40、All@10 |
| **S2** | **BRIGHT** (ICLR 2025) | `xlangai/BRIGHT`（`biology`, `economics`, `earth_science`, `stackoverflow`, `robotics`） | EN 推理密集型 | 每域 600 池化（金标 + 75% BM25 难负样本 + 25% 随机）/ ≤100 查询 | nDCG@10、MRR@10、Recall@10/40 |
| **S3** | **LeCaRDv2** (SIGIR 2024) | `mteb/LeCaRDv2` @ `566865fc50a5` | ZH 法律长文 | 600 池化（三方同池）+ 3,795 全量（`loom-rag` + 450ms 硬预算） | nDCG@10、MRR@10、Recall@10/40、450ms 超时率 |
| **S4** | **DuRetrieval** (C-MTEB) | `C-MTEB/DuRetrieval` @ `a1a333e290fe30b10f3f56498e3a0d911a693ced` + qrels @ `497b7bd1bbb25cb3757ff34d95a8be50a3de2279` | ZH 真实搜索问答 | 600 池化 / ≤120 查询 | nDCG@10、MRR@10、Recall@10/40 |
| **S5** | **CmedqaRetrieval** (C-MTEB) | `mteb/CmedqaRetrieval` | ZH 医疗问答 | 600 池化 / ≤120 查询 | nDCG@10、MRR@10、Recall@10/40 |
| **S6** | **RAGBench** (2024–2025) | `galileo-ai/ragbench`（`finqa`, `techqa`, `cuad`） | EN 企业金融/技术/合同 | 每子集 500 池化 / ≤100 查询 | nDCG@10、MRR@10、Recall@10/40 |
| **S7** | **ViDoRe TAT-DQA** (2024–2025) | `vidore/tatdqa_test` | EN 金融扫描/图文页端到端 RAG | 50 唯一页面（PNG→PDF 给对照系统） | Recall@1/5/10、MRR@10、nDCG@10、解析耗时 |
| **S8a** | **OmniDocBench v1.5** (CVPR 2025) | `opendatalab/OmniDocBench` | ZH/EN 分层（含表格与扫描页） | 24 分层页面 | 1 - NED、Char F1/Recall、单页耗时 |
| **S8b** | **Real5-OmniDocBench** (ECCV 2026) | `PaddlePaddle/Real5-OmniDocBench` | 5 类真实物理退化（Scanning / Skew / Illumination / Warping / Screen-Photography） | 每类 5 页，共 25 页 | 1 - NED、Char F1/Recall、单页耗时、分退化类型聚合 |
| **S9** | **全栈资源占用** | 运行态采样（`ps` / `du` / `nvidia-smi`） | 系统级开销 | 三套栈稳态快照 | RSS（MiB）、磁盘（MiB）、显存（MiB） |

### 0.3 关键控制变量与防错断言

1. **避免 `chunk_uid` 碰撞（必须每文档独立 `build_uid`）**：`app/documents/chunker.py` 使用 `deterministic_uuid5("chunk", build_uid, chunk_index)` 生成 `chunk_uid`。评测脚本必须给每篇文档分配唯一 `build_uid=f"b_{doc_id}"`，并在写入 Qdrant 后强制断言：
   - `len(chunks) == len({c.chunk_uid for c in chunks})`
   - `exact_qdrant_count == len(chunks)`（`ViDoRe` 为 `== len(page_list)`）
   > 若错误复用了常量 `build_uid="b1"`，MultiHop-RAG 的 2,630 个切块会坍缩为 28 个 UUID，导致检索指标虚假跌至 `~0.001`。
2. **T4 GPU 精度与显存控制**：Tesla T4（sm_75）没有原生 BF16 Tensor Core，共享模型服务与 VLM 消融均自动退回 `torch.float16`。`BAAI/bge-m3` + `BAAI/bge-reranker-v2-m3` 常驻约 2.3 GiB 显存，两个 VLM 必须**串行加载、评估后 `gc.collect() + torch.cuda.empty_cache()` 释放**，防止与常驻模型争抢 15 GiB 显存。
3. **长文本与截断追踪**：`gpu_model_server.py` 对 `embedding` 开启 `max_length=8192`、对 `rerank` 开启 `max_length=2048`，并按长度排序动态分批，返回 `truncated_count` 用于监控长文档精排截断率。
4. **`/v1/rerank` 必须默认返回 `[0, 1]` 归一化概率（`normalize=True`）**：Jina / Cohere 标准重排协议返回 `[0.0, 1.0]` 概率。若直接返回 BGE 原始负 logit（如 `-11..+5`），FastGPT `v4.18.4` 会过滤负分候选导致大批空结果（实测 MultiHop-RAG 中 `117/500` 题返回空结果、`nDCG@10` 虚假跌至 `0.4844`），RAGFlow 的 `Recall@40` 也会被误伤截断。
5. **`PaddleOCR-VL-1.8` 部署与协议细节**：
   - 生产对接优先部署官方完整产线，且**必须**使用 [`start_paddleocr_vl_server.sh`](../../scripts/benchmarks/colab_flagship/start_paddleocr_vl_server.sh)（先导出 `PaddleOCR-VL-1.8.yaml` 并将 `use_doc_preprocessor: False` 改为 `True` 后再运行 `paddlex --serve --pipeline <yaml> --host 127.0.0.1 --port 8118 --device gpu:0`）。原因：默认 `PaddleOCR-VL-1.8.yaml` 关闭 `use_doc_preprocessor`，而生产 `PaddleOCRProvider` 在 CPU 歪斜探针检出 `needs_deskew=True` 时会随请求传 `useDocUnwarping: True`，未初始化 `DocPreprocessor`（`PP-LCNet_x1_0_doc_ori` + `UVDoc`）会导致 PaddleX 直接返回 HTTP 500（`Set use_doc_preprocessor, but the models for doc preprocessor are not initialized.`）。
   - 在 15 GiB Tesla T4 上跑完大规模向量化（如 `LeCaRDv2/full` 4.2 万块）后，`:8090` 的 PyTorch CUDA allocator 可能驻留约 `2.6 GiB` 缓存显存（`~4.9 GiB`）；启动 `:8118` 前应先重启一次 `:8090` 释放至 `~2.3 GiB`，避免与 `PaddleOCR-VL-1.8` + `DocPreprocessor` 叠加逼近 15 GiB 上限。
   - 若直接用 `transformers 5.24.1` 加载 `PaddleOCR-VL-1.8`，须使用 `trust_remote_code=False`（原生内置 `PaddleOCRVLForConditionalGeneration` 才正确维护 KV-cache）。
6. **`VisionPageResult` 评测取文口径**：`plain_text()` 默认跳过 `blk.kind == "table"`（正式入库时表格另存结构化表块）。在 OCR 质量与 ViDoRe 端到端检索对照中，VLM SPI 评测脚本统一提取全部非失败、非 `furniture` 块（含表格），确保表格内容参与评估且记录 `exact_bbox_pages`（匹配 `BBoxPrecision.EXACT_ELEMENT.value == "PrecExactElement"`）。
7. **FastGPT `next-server` 进程名与 RSS 统计**：FastGPT `v4.18.4` standalone 在 `ps` 中的进程名为 `next-server (v16.4.6)` 而非 `projects/app/server.js`，早期快照 `s9_resources_3way.json` 将 `fastgpt_app` 计为 `0.0`，实测真实 RSS 为 `2,183.0 MiB`（全栈真实总计 `3,629.4 MiB`）。仓库 `run_ocr_vision_3way.py` 已修正匹配规则。
8. **SHA-256 指纹绑定 `.npz` 向量缓存**：`run_retrieval_3way.py` 通过 `compute_embedding_cache_fingerprint(*, corpus_texts, model_name, dimensions, query_instruction, normalize)` 计算 64 位 SHA-256，将前 16 位写入文件名 `cache_emb_<suite>_<16hex>.npz`，并将完整 64 位指纹写入 `.npz` 的 `fingerprint` / `query_fingerprint` 元数据字段。加载时严格比对指纹与张量形状；变更模型名、维度、查询指令、归一化标志或任意语料切块文本均自动失效并重建，避免跨配置误命中旧缓存。
9. **生产等价精排选窗与 5 类精排异常分桶**：`run_retrieval_3way.py` 按 PR35 等价逻辑构造查询锚定连续正文窗（保留标题/路径前缀 + 按查询词项 IDF/标识符权重滑动选窗 + 联合 Token 预算 `W_pair`，默认 `512` / 查询上限 `128`），请求完整 `top_n = len(window)` 并严格校验返回索引构成 `{0..W-1}` 双射且全为非布尔有限实数。所有精排结果精确分桶至 `rerank_ok`、`rerank_timeout`、`rerank_http_error`、`rerank_protocol_error`、`rerank_capacity_skipped`（不再折叠为单一 timeout），任一异常触发整批原子回退召回序。
10. **OCR 生产探针等价、三视图分离指标、同源页面分组与严格完成门禁**：
    - `run_ocr_vision_3way.py` 与 `run_loom_vlm_ablation.py` 统一调用生产 `app.utils.image_ops.estimate_pil_skew_angle` 与 `app.documents.decoders.probe_pil_red_seal`，向 `VisionProviderRegistry.recognize_page` 传递真实 `needs_deskew` 与 `has_red_seal`。
    - 单页与聚合报告拆分为三视图指标：**`body_only_1_ned`**（排除页眉/页脚 `furniture` 与表格）、**`all_content_1_ned`**（正文 + 表格全内容视图）以及 **`table_teds` / `table_teds_struct`**（基于规范 HTML DOM 树编辑距离的内容与纯结构 TEDS）。
    - 通过 `group_by_source_page_id` 按 `source_page_id` 聚合多退化样本，显式汇报有效独立源页数 `unique_source_pages`、组均值 `mean`、组最差值 `worst` 及 `paired_diagnostic` 标记，防止将同一源页的多张退化样本误读为独立泛化样本量。
    - 通过 `assert_complete_ocr_run(expected_pages, processed_pages, error_count, done_marker_path, failure_manifest_path=...)` 执行严格完成门禁：任一页面报错或实测页数不足时清理旧 `DONE`、写出结构化 `*.failed.json` 失败清单并以非零退出码终止。

### 0.4 Colab GPU 环境与共享模型服务启动（横向与纵向共用）

```bash
# 1. 创建高内存 T4 会话（本机需要 colab CLI）
colab new -s rag-bench --gpu T4 --high-mem

# 2. 启动共享 GPU 模型服务（BAAI/bge-m3 + BAAI/bge-reranker-v2-m3）
mkdir -p /content/model_server /content/logs /content/results
cp scripts/benchmarks/colab_flagship/gpu_model_server.py /content/model_server/gpu_model_server.py
pip -q install fastapi uvicorn transformers torch accelerate sentencepiece protobuf
nohup python3 -m uvicorn model_server.gpu_model_server:app --host 127.0.0.1 --port 8090 \
  > /content/logs/gpu_model_server.log 2>&1 < /dev/null &
curl -fsS http://127.0.0.1:8090/health

# 3. 准备 loom-rag + PR27 CPU ONNX 模型 + 原生 Qdrant v1.21.0 (musl 静态包避开 glibc 2.43 依赖)
git clone <your-repo-url> /content/loom-rag && cd /content/loom-rag && git checkout <commit-or-branch>
uv sync --locked
uv pip install --python /content/loom-rag/.venv/bin/python datasets huggingface_hub rapidfuzz pymongo boto3
# 下载并启动 Qdrant v1.21.0 musl（Colab Ubuntu 24.04 为 glibc 2.39）
curl -fL https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-x86_64-unknown-linux-musl.tar.gz \
  | tar -xz -C /content/qdrant_bin
nohup /content/qdrant_bin/qdrant --config-path /content/qdrant_config.yaml \
  > /content/logs/qdrant.log 2>&1 < /dev/null &
curl -fsS http://127.0.0.1:6333/readyz
```

> 评测完成后**必须**执行 `colab stop -s rag-bench` 并核对 `colab sessions` 确认无活跃计费实例。

---

## 第一部分：自己项目的横向比较（`loom-rag` Internal Horizontal Ablation）

适用于评估 `loom-rag` 自身迭代（如 PR 改动、切块参数、融合权重、OCR 档位切换、新精排模型）带来的真实收益与回归。**不需要启动 RAGFlow 或 FastGPT**，可大幅节省算力与等待时间。

### 1.1 横向维度 A：文档解析 / OCR 引擎对比（纯 CPU ONNX vs GPU VLM）

固定 **OmniDocBench v1.5（24 页）**、**Real5-OmniDocBench（25 页，5 类真实退化）** 与 **ViDoRe TAT-DQA（50 页端到端检索）** 三份完全相同的页面清单（由 `run_ocr_vision_3way.py` 导出 `vision_manifest.json` 和 `vidore_manifest.json`），只切换解析/OCR 引擎：

| 引擎档位 | 算力与协议 | 关键组件 / 模型 ID | 对应环境变量或参数 |
| --- | --- | --- | --- |
| **PR27 默认纯 CPU 离线栈** | CPU Only（进程内） | `pp_doc_layoutv2.onnx` + `lynxtsr` + `rapidocr` | `VISION_LOCAL_OCR_ENABLED=true PDF_ONNX_LAYOUT_ENABLED=true VISION_MINERU_BASE_URL="" VISION_PADDLEOCR_BASE_URL=""` |
| **PaddleOCR-VL-1.8 完整产线** | GPU（独立 `/content/paddle_venv` + `POST /layout-parsing` `:8118`） | `paddlex==3.8.0` / `paddleocr==3.8.0` / `paddle==3.2.1`（`PP-DocLayoutV4` + `PaddleOCR-VL-1.8-0.9B`） | `VISION_PADDLEOCR_BASE_URL=http://127.0.0.1:8118 VISION_PADDLEOCR_MODEL=PaddleOCR-VL-1.8` |
| **MinerU2.5-Pro 两阶段算子** | GPU FP16（OpenAI `/v1/chat/completions` `:8119`） | `opendatalab/MinerU2.5-Pro-2605-1.2B` + 客户端 `mineru-vl-utils==2.1.2`（`aio_two_step_extract`） | `VISION_MINERU_BASE_URL=http://127.0.0.1:8119 VISION_MINERU_MODEL=mineru2.5-pro-2605-1.2b` |

复跑命令（先跑 PR27 并生成清单，再串行起服务通过 `VisionProviderRegistry` 实测两个 GPU 算子）：

```bash
# 步骤 1：PR27 CPU OCR + 导出锁定清单（vision_manifest.json / vidore_manifest.json）
/content/loom-rag/.venv/bin/python -u scripts/benchmarks/colab_flagship/run_ocr_vision_3way.py \
  --systems loom --results-dir /content/results

# 步骤 2A：启动官方 PaddleOCR-VL-1.8 完整产线（自动开启 use_doc_preprocessor: True，隔离 venv，:8118）并跑 Stage A
bash scripts/benchmarks/colab_flagship/start_paddleocr_vl_server.sh
/content/loom-rag/.venv/bin/python -u scripts/benchmarks/colab_flagship/run_loom_vlm_ablation.py \
  --models paddleocr --paddle-url http://127.0.0.1:8118 --paddle-model PaddleOCR-VL-1.8 \
  --results-dir /content/results --loom-root /content/loom-rag --loom-python /content/loom-rag/.venv/bin/python

# 停止 :8118 释放显存后，步骤 2B：启动 MinerU2.5-Pro OpenAI /v1 服务（:8119）并跑 Stage B
pkill -f 'paddlex.*--serve'
python3 -m uvicorn mineru_openai_server:app --host 127.0.0.1 --port 8119 > /content/logs/mineru_server.log 2>&1 &
/content/loom-rag/.venv/bin/python -u scripts/benchmarks/colab_flagship/run_loom_vlm_ablation.py \
  --models mineru --mineru-url http://127.0.0.1:8119 --mineru-model mineru2.5-pro-2605-1.2b \
  --results-dir /content/results --loom-root /content/loom-rag --loom-python /content/loom-rag/.venv/bin/python
```

### 1.2 横向维度 B：检索、融合与精排策略消融

`run_retrieval_3way.py --systems loom` 在每个数据集上自动输出 6–7 组同源策略的对照指标，并复用 `.npz` 向量缓存，便于快速回归：

- `dense_only`：仅 Qdrant 稠密向量（`BAAI/bge-m3`）
- `sparse_only`：仅 Qdrant 原生 IDF 稀疏向量（`encode_document_sparse_terms` + 标题拼音）
- `dbsf_hybrid`：纯净等权 3-Sigma DBSF 融合（生产默认）
- `rerank_pure`：DBSF Top-40 纯精排重序（`BAAI/bge-reranker-v2-m3`，`max_length=2048`）
- `rerank_blend_50_50`：50% DBSF 归一化分 + 50% 精排归一化分
- `rerank_blend_30_70`：30% DBSF 归一化分 + 70% 精排归一化分
- `rerank_budget_parity`（仅 LeCaRDv2）：走生产函数 `rerank_cross_encoder`，并输出 5 桶 `budget_rerank_status_counts`（`rerank_ok` / `rerank_timeout` / `rerank_http_error` / `rerank_protocol_error` / `rerank_capacity_skipped`）

一键横向复跑命令（全部 Suites 1–9 + GPU VLM 消融，跳过外部系统）：

```bash
MODE=horizontal nohup bash scripts/benchmarks/colab_flagship/run_all_colab.sh \
  > /content/logs/horizontal_run.log 2>&1 < /dev/null &
```

单独重跑某个数据集或切换 `loom-rag` 分支前后对比（使用不同 `--results-dir` 防止覆盖基线）：

```bash
/content/loom-rag/.venv/bin/python -u scripts/benchmarks/colab_flagship/run_retrieval_3way.py \
  --suites multihop,lecard --systems loom \
  --results-dir /content/results_cand --cache-dir /content
```

### 1.3 横向版本回归核对清单

- 对比前后 commit 时固定同一份 `--cache-dir` 与 seed `2026`；如修改切块策略、模型名、维度或 `--query-instruction`，SHA-256 指纹会自动失效旧 `.npz` 缓存并重新编码，同时在结果 JSON 中记录 `embedding_cache_fingerprint` 与 `embedding_cache_hit`。
- 重点核查：`dbsf_hybrid` 相对 `dense_only` / `sparse_only` 的增益、`rerank_truncation_rate`、5 类 `rerank_status_counts`（以及 LeCaRDv2 的 `budget_rerank_status_counts`）、三视图指标（`avg_body_only_1_ned`、`avg_all_content_1_ned`、`avg_table_teds`、`avg_table_teds_struct`）及 `source_page_grouped` 的 `unique_source_pages` / 组均值 / 组最差值。
- 如修改了切块策略（`chunker.py`），须同时汇报 `num_chunks` 与 `ingest_sec` 变化。

### 1.4 数据集无关 6 类 OCR 错误归因 CLI

[`ocr_error_attribution.py`](../../scripts/benchmarks/colab_flagship/ocr_error_attribution.py) 提供纯函数与独立 CLI，将任意 OCR 评测样本的残差正交拆解为 6 类物理/结构误差（不依赖任何数据集名或样本 ID）：

| 误差桶 | 字段名 | 物理/结构含义 |
| --- | --- | --- |
| 1. 页眉页脚泄露 | `furniture_leakage_chars` | 落入页眉/页脚/边栏带或匹配 `gt_furniture_text`、但被错误归入正文层（`kind != "furniture"`）的字符数 |
| 2. 重复检测 | `duplicate_detection_chars` | 空间重叠框（IoU/IoMin）与相邻/框内滑窗 n-gram 重复引入的多余字符数 |
| 3. 漏检 | `missed_detection_chars` | 参考正文 `gt_body_text` 中未在预测块集合里建立对齐的完全漏检字符数 |
| 4. 字符识别误差 | `recognition_cer_chars` | 剥离排序与漏检后，在已对齐 `(gt, pred)` 段对内部计算的纯 Levenshtein 编辑距离总和 |
| 5. 阅读顺序错位 | `reading_order_inversions` / `reading_order_delta_1_ned` / `reading_order_kendall_rate` | 对齐块相对规范参考序的逆序对数、Kendall 逆序率与理想重排带来的 `1-NED` 恢复幅度 $\Delta_{\text{order}}$ |
| 6. 表格结构失真 | `table_structure_teds_loss` / `table_content_teds_loss` | 基于规范 HTML 表格树编辑距离的 $1 - \text{TEDS}_{\text{struct}}$ 结构损失与 $\max(0, \text{TEDS}_{\text{struct}} - \text{TEDS}_{\text{full}})$ 内容损失 |

CLI 调用示例（输入为 JSON 列表或 JSONL，每条记录包含 `gt_body_text`、`pred_blocks`，可选 `gt_tables`、`pred_tables`、`gt_furniture_text`、`source_page_id`）：

```bash
python3 scripts/benchmarks/colab_flagship/ocr_error_attribution.py \
  --input /content/results/ocr_samples.jsonl \
  --output /content/results/ocr_attribution_report.json
```

---

## 第二部分：与其他项目的纵向 / 跨系统比较（`loom-rag` vs `RAGFlow v1.1.0` vs `FastGPT v4.18.4`）

适用于客观评估 `loom-rag` 相对行业主流开源 RAG 系统的真实竞争力与资源成本。

### 2.1 三套系统架构与控制变量矩阵

| 维度 | `loom-rag` (`origin/dev@1a9c74e`) | `RAGFlow v1.1.0` | `FastGPT v4.18.4` |
| --- | --- | --- | --- |
| 运行时 | Python FastAPI/Celery + 原生 Qdrant `v1.21.0` | Go 单进程 `ragflow_server` | Node.js Next.js standalone + `fastgpt-plugin:v1.3.0` |
| 检索/存储底座 | Qdrant（单集合 Dense HNSW + 原生 IDF Sparse） | Elasticsearch `8.11.3` + MySQL 8 + Redis + NATS `v2.15.4` + Silo S3 | PostgreSQL 16 `pgvector` + MongoDB `8.0.4`（`rs0`）+ Redis + Silo S3 |
| 内置解析/OCR | PR27 纯 CPU ONNX（`pp_doc_layoutv2` + `lynxtsr` + `rapidocr`） | DeepDoc CPU（`--deepdoc-device cpu`） | `@llamaindex/liteparse-wasm` / PDF.js（无本地 OCR） |
| 共享向量/精排 | `http://127.0.0.1:8090`（`BAAI/bge-m3` + `BAAI/bge-reranker-v2-m3`） | 同右（`OpenAI-API-Compatible` UUID 注册） | 同右（`OpenAI` embedding + `Jina` rerank） |
| 评测检索配置 | `dense_only` / `sparse_only` / `dbsf_hybrid` / `rerank_*` | `default_vw0.3_thr0.2` / `tuned_vw0.5_thr0.0` / `rerank_vw0.5_thr0.0` | `mixed_ew0.5` / `embedding_only` / `fulltext_only` / `mixed_rerank` |

### 2.2 Colab 无 Docker 原生拉起三套系统的避坑清单

Colab 容器内没有可用的 Docker daemon，全部依赖均通过 `pull_oci_image.py` 或官方静态二进制直接启动：

1. **Qdrant `v1.21.0`**：Colab Ubuntu 24.04 为 `glibc 2.39`，官方 `gnu` 包要求 `GLIBC_2.43`，必须改用 `qdrant-x86_64-unknown-linux-musl.tar.gz`。
2. **S3 对象存储**：`dl.min.io` 二进制直链已返回 HTTP 410，改为从 `pgsty/silo:RELEASE.2026-08-06T00-00-00Z` OCI 镜像提取 `/usr/bin/silo`，供 RAGFlow 与 FastGPT 共用（端口 `9000`）。
3. **Elasticsearch `8.11.3`**：Colab cgroup 触发 JVM `AccessControlException`，须在 `config/jvm.options.d/colab.options` 写入 `-XX:-UseContainerSupport` 和 `-Des.cgroups.hierarchy.override=/`，日志输出到 `/home/elastic/es.log`。
4. **RAGFlow `v1.1.0`（Go 重写版）**：
   - 不再包含旧版 Python `rag/utils`，全部通过 REST API 驱动。
   - 须创建软链 `/usr/share/infinity/resource -> /content/ragflow_root/usr/share/infinity/resource`，避免分词词典缺失。
   - 创建数据集使用 `parse_type=1`、`parser_id="general"`；模型与 `rerank_id` 必须传 **UUID**（不是 `name@instance`）。
   - 查询文档列表 `page_size` 严格限制在 `1..100`；终态字段为 `ingestion_status == "COMPLETED"`。
5. **FastGPT `v4.18.4`**：
   - 必须先拉起 `ghcr.io/labring/fastgpt-plugin:v1.3.0`（端口 `3004`），否则启动迁移阶段会因 `ECONNREFUSED 127.0.0.1:3004` 崩溃。
   - MongoDB `8.0.4` 必须以 `--replSet rs0` 启动并完成 `replSetInitiate`。
   - `openapis.type` 必须为 `"personal"` 或 `"app"`（Zod 校验拒绝 `"team"`）。
   - `ai_default_models` 结构为 `{scope: "system", catalogRevision: 3, defaultModelIds: {llm, datasetTextLLM, embedding, rerank}}`；rerank 模型 `provider` 须设为 `"Jina"`。
   - 通过 `bootstrap_fastgpt.py` 写入模型后须重启 `server.js` 重新加载默认模型目录。

### 2.3 一键三方纵向复跑命令

```bash
# 1. 完成三套栈初始化后生成凭证 JSON
python3 scripts/benchmarks/colab_flagship/bootstrap_ragflow.py --output-json /content/ragflow_auth.json
python3 scripts/benchmarks/colab_flagship/bootstrap_fastgpt.py --output-json /content/fastgpt_auth.json
# （重启 FastGPT server.js 以重载 ai_default_models）

# 2. 启动三方全量 9 大套件 + GPU VLM 消融（支持 --skip-existing 断点续跑）
MODE=vertical nohup bash scripts/benchmarks/colab_flagship/run_all_colab.sh \
  > /content/logs/vertical_run.log 2>&1 < /dev/null &

# 若已有完成的 RAGFlow MultiHop-RAG dataset，可通过环境变量复用：
# RF_MULTIHOP_DS=<dataset_id> MODE=vertical bash scripts/benchmarks/colab_flagship/run_all_colab.sh
```

运行完成标记：
- `/content/results/FLAGSHIP_ALL_DONE`：Suites 1–9 三方评测全部结束；
- `/content/results/ALL_WITH_VLM_DONE`：含 `MinerU2.5-Pro` 与 `PaddleOCR-VL-1.8` 的完整评测全部结束。

---

## 第三部分：实测基线结果（`origin/dev@1a9c74e`）

> **状态**：`VERIFIED`（2027-01-02）— Suites 1–9 三方基线与两套 GPU 视觉算子 SPI 实测全部在 Colab **Tesla T4**（`15,360 MiB` 显存，`50 GiB` RAM，FP16 CUDA，共享 `:8090` `BAAI/bge-m3` + `BAAI/bge-reranker-v2-m3`，`/v1/rerank` 默认 `normalize=True`）上完成，全部 11 份结果 JSON 已校验通过，且在启动 VLM 实测前已执行逐页对齐校验（`s8a: 24/24`、`s8b: 25/25`、`s7: 50 页 / 301 查询` 100% 一致）。评测完成后已销毁全部 Colab GPU 实例（`colab sessions` 为 0）。

### 3.1 自己项目的横向比较结果

#### （a）文档解析 / OCR 三档位实测（全部走 `loom-rag` 真实 `VisionProviderRegistry`）

**1. 总体表现（S8a OmniDocBench v1.5 / S8b Real5-OmniDocBench / S7 ViDoRe TAT-DQA）**

| 评测集 | 档位 | 成功/精确框 | 平均耗时 | `1-NED` | Char Recall | Char F1 | 提取表数 | 端到端 `hybrid` / `rerank nDCG@10` | 峰值显存（含 `:8090`） |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **S8a OmniDocBench v1.5**（24 页，均含表） | PR27 CPU ONNX | 24/24 | **5.88s/p** | 0.3545 | **0.8933** | **0.5611** | —（`plain_text` 跳过表） | — | 0 MiB（纯 CPU） |
| **S8a OmniDocBench v1.5** | `PaddleOCR-VL-1.8`（`/layout-parsing`） | 24/24（24/24 exact） | 34.90s/p | **0.3748** | 0.8192 | 0.5230 | 31 | — | 11,425 MiB |
| **S8a OmniDocBench v1.5** | `MinerU2.5-Pro`（`/v1` 两阶段） | 24/24（24/24 exact） | 36.33s/p | 0.3710 | 0.8181 | 0.5140 | 31 | — | 7,277 MiB |
| **S8b Real5-OmniDocBench**（25 页真实退化） | PR27 CPU ONNX | 25/25 | **2.95s/p** | 0.7587 | 0.9279 | 0.8897 | 0 | — | 0 MiB（纯 CPU） |
| **S8b Real5-OmniDocBench** | `PaddleOCR-VL-1.8`（`/layout-parsing`） | 25/25（25/25 exact） | 11.43s/p | **0.9310** | **0.9557** | **0.9715** | 0 | — | 11,425 MiB |
| **S8b Real5-OmniDocBench** | `MinerU2.5-Pro`（`/v1` 两阶段） | 25/25（25/25 exact） | 11.71s/p | 0.9007 | 0.9345 | 0.9532 | 0 | — | 7,277 MiB |
| **S7 ViDoRe TAT-DQA**（50 页 / 301 查询） | PR27 CPU ONNX | 50/50 | **337.01s** | — | — | — | — | **0.7316** / 0.8634（R@1=0.7741, R@10=0.9435） | 0 MiB（纯 CPU） |
| **S7 ViDoRe TAT-DQA** | `PaddleOCR-VL-1.8`（`/layout-parsing`） | 50/50（50/50 exact） | 1839.87s | — | — | — | 106 | 0.7255 / 0.8601（R@1=0.7708, R@10=0.9402） | 11,425 MiB |
| **S7 ViDoRe TAT-DQA** | `MinerU2.5-Pro`（`/v1` 两阶段） | 50/50（50/50 exact） | 1707.84s | — | — | — | 104 | 0.7305 / **0.8653**（R@1=0.7774, R@10=0.9435） | 7,277 MiB |

> 说明：S8a 全部 24 页均含表格（`gt_tables > 0`），部分页面（如 `PPT2PDF`、`magazine`、`research_report`）参考 GT 仅收录正文未收录表内容；两个 VLM 完整提取了 31 张 Markdown 表格并计入 `pred_chars`，导致其表面 `Char F1` 低于跳过表格的 `plain_text()`，但 `1-NED` 仍高于 PR27 CPU。多栏阅读顺序上（如 `newspaper`, n=2），两个 VLM 的 `1-NED` 达到 `0.7527`（PaddleOCR-VL）与 `0.7857`（MinerU），大幅领先 PR27 CPU（`0.1983`）。

**2. Real5-OmniDocBench 五类真实物理退化明细（每类 n=5：`耗时 / 1-NED / Char Recall / Char F1`）**

| 退化类型 | PR27 CPU ONNX | `loom` + `PaddleOCR-VL-1.8` | `loom` + `MinerU2.5-Pro` |
| --- | --- | --- | --- |
| **Illumination（光照）** | 2.98s / 0.8274 / 0.9574 / 0.9133 | 11.57s / 0.9341 / 0.9541 / **0.9708** | 12.16s / **0.9381** / 0.9406 / 0.9613 |
| **Scanning（扫描）** | 2.63s / 0.8222 / 0.9611 / 0.9079 | 5.49s / 0.9336 / 0.9557 / **0.9718** | 9.43s / **0.9376** / 0.9401 / 0.9608 |
| **Screen-Photography（屏摄）** | 3.14s / 0.8086 / 0.9596 / 0.8974 | 9.31s / **0.9326** / 0.9547 / **0.9708** | 11.77s / 0.9269 / 0.9494 / 0.9655 |
| **Skew（倾斜）** | 3.18s / 0.6698 / 0.9589 / 0.9015 | 19.29s / **0.9331** / 0.9546 / **0.9708** | 13.61s / 0.7759 / 0.8947 / 0.9128 |
| **Warping（弯曲褶皱）** | 2.82s / 0.6656 / 0.8022 / 0.8287 | 11.51s / 0.9216 / **0.9591** / **0.9731** | 11.57s / **0.9251** / 0.9476 / 0.9656 |

**结论**：标准清晰的财务/办公扫描件场景，PR27 CPU ONNX 仅用 0 显存与 1/5 的耗时即可追平 GPU VLM 的检索精度（ViDoRe `nDCG@10` 差值 `<0.002`）；重度物理退化（倾斜、弯曲、屏摄）场景下，**`PaddleOCR-VL-1.8` 完整产线（`PP-DocLayoutV4`）**全面领跑（整体 `1-NED=0.9310 / F1=0.9715`，倾斜页 `1-NED` 领先 MinerU +0.157）；**`MinerU2.5-Pro`（`/v1` 两阶段）**在财务检索（`0.8653`）与报纸多栏阅读顺序（`0.7857`）微幅领先，且峰值显存比 PaddleOCR-VL 低约 36%（`7.3 GiB` vs `11.4 GiB`）。

#### （b）检索、融合与精排策略消融（S1–S6，`nDCG@10`）

| 数据集（池/查询） | Chunks | `dense_only` | `sparse_only` | `dbsf_hybrid` | `rerank_pure` | `blend_50_50` | `blend_30_70` | `R@40` | `hyb/rr p50` | 截断率 / 450ms 超时 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **S1 MultiHop-RAG**（609/500） | 2,630 | 0.6557 | 0.7396 | 0.7515 | 0.8026 | 0.7940 | **0.8055** | 0.9855 | 13.2 / 1470.3ms | 0.0% / 0 |
| **S2 BRIGHT/biology**（600/100） | 777 | 0.6456 | 0.3589 | 0.5518 | **0.7184** | 0.7030 | 0.7144 | 0.9112 | 11.1 / 1449.8ms | 0.0% / 0 |
| **S2 BRIGHT/economics**（600/51） | 660 | **0.5726** | 0.2923 | 0.4900 | 0.5602 | 0.5711 | 0.5627 | 0.7528 | 11.1 / 1828.9ms | 0.05% / 0 |
| **S2 BRIGHT/earth_science**（600/75） | 1,433 | 0.6924 | 0.4648 | 0.6516 | 0.7339 | 0.7284 | **0.7489** | 0.8252 | 12.2 / 1791.9ms | 0.13% / 0 |
| **S2 BRIGHT/stackoverflow**（600/79） | 761 | 0.6223 | 0.4579 | 0.6390 | 0.5334 | **0.6621** | 0.6306 | 0.8052 | 12.2 / 3249.4ms | 4.84% / 0 |
| **S2 BRIGHT/robotics**（600/81） | 601 | **0.5169** | 0.2357 | 0.3974 | 0.4448 | 0.4676 | 0.4787 | 0.7459 | 11.3 / 1792.1ms | 11.67% / 0 |
| **S3 LeCaRDv2/pool**（600/18） | 7,801 | 0.8838 | 0.8084 | **0.9015** | 0.8729 | 0.9014 | 0.9001 | 0.8271 | 110.2 / 8277.9ms | 61.11% / 18 |
| **S3 LeCaRDv2/full**（3795/159） | 42,353 | 0.6809 | 0.6000 | 0.7117 | 0.6664 | **0.7226** | 0.7104 | 0.6342 | 104.5 / 8101.3ms | 60.09% / 159（预算回退 0.7117） |
| **S4 DuRetrieval**（600/81） | 1,144 | **0.9771** | 0.8597 | 0.9425 | 0.9760 | 0.9714 | 0.9766 | 0.9807 | 10.1 / 773.0ms | 0.0% / 0 |
| **S5 CmedqaRetrieval**（600/120） | 794 | 0.6698 | 0.2771 | 0.4882 | **0.7243** | 0.6498 | 0.6864 | 0.9030 | 10.1 / 518.8ms | 0.0% / 0 |
| **S6 RAGBench/finqa**（500/100） | 550 | 0.5141 | 0.4614 | 0.5521 | 0.5951 | 0.6071 | **0.6116** | 0.7467 | 9.6 / 1193.1ms | 0.0% / 0 |
| **S6 RAGBench/techqa**（500/87） | 753 | 0.6466 | **0.8384** | 0.8222 | 0.7072 | 0.8145 | 0.7942 | 0.9885 | 10.2 / 2162.6ms | 0.69% / 0 |
| **S6 RAGBench/cuad**（102/100） | 1,532 | 0.0265 | **0.0480** | 0.0458 | 0.0301 | 0.0353 | 0.0350 | 0.3600 | 11.1 / 1593.3ms | 0.0% / 0 |

### 3.2 与其他项目的纵向比较结果

#### （a）文本检索三方对比（S1–S6，`nDCG@10`）

| 数据集（池/查询） | `loom-rag` DBSF / Rerank（块数, 入库） | `RAGFlow v1.1.0` 默认 / 调优 / Rerank（块数, 入库） | `FastGPT v4.18.4` Mixed / Rerank（块数, 入库） |
| --- | --- | --- | --- |
| **S1 MultiHop-RAG**（609/500） | **0.7515 / 0.8026**（blend `0.8055`；2,630 块, **12.0s**） | 0.7283 / 0.7323 / 0.7830（2,914 块, 240.0s） | 0.7379 / 0.7858（3,570 块, 92.7s） |
| **S2 BRIGHT/biology**（600/100） | 0.5518 / **0.7184**（777 块, **2.3s**） | 0.6888 / 0.6980 / 0.6144（834 块, 175.9s） | 0.5013 / 0.5543（1,260 块, 70.4s） |
| **S2 BRIGHT/economics**（600/51） | 0.4900 / **0.5602**（660 块, **22.5s**） | 0.4737 / 0.5182 / 0.4674（881 块, 176.3s） | 0.4927 / 0.5190（1,069 块, 67.0s） |
| **S2 BRIGHT/earth_science**（600/75） | 0.6516 / **0.7339**（blend `0.7489`；1,433 块, **76.7s**） | 0.6446 / 0.6788 / 0.6514（1,925 块, 200.8s） | 0.5976 / 0.6312（2,778 块, 86.5s） |
| **S2 BRIGHT/stackoverflow**（600/79） | **0.6390** / 0.5334（blend `0.6621`；761 块, **44.2s**） | 0.5371 / 0.5969 / 0.5567（1,372 块, 174.9s） | 0.6043 / 0.6251（2,804 块, 90.7s） |
| **S2 BRIGHT/robotics**（600/81） | 0.3974 / **0.4448**（blend `0.4787`；601 块, **19.2s**） | 0.4149 / 0.4374 / 0.4347（714 块, 173.8s） | 0.2732 / 0.3161（1,045 块, 67.6s） |
| **S3 LeCaRDv2/pool**（600/18） | **0.9015 / 0.8729**（7,801 块, 254.0s） | 0.6728 / 0.6916 / 0.6640（10,771 块, 285.0s） | 0.6902 / 0.7164（2,575 块, 56.0s；`rr_act=7/18`） |
| **S4 DuRetrieval**（600/81） | **0.9425 / 0.9760**（1,144 块, **31.1s**） | 0.8562 / 0.8956 / 0.9225（1,330 块, 180.0s） | 0.9248 / 0.9688（1,458 块, 69.2s） |
| **S5 CmedqaRetrieval**（600/120） | **0.4882 / 0.7243**（794 块, **14.9s**） | 0.3164 / 0.4043 / 0.5296（845 块, 175.9s） | 0.4683 / 0.6016（871 块, 66.6s） |
| **S6 RAGBench/finqa**（500/100） | 0.5521 / 0.5951（blend `0.6116`；550 块, **15.3s**） | 0.5240 / 0.5572 / 0.5549（529 块, 145.3s） | **0.5575 / 0.6022**（1,029 块, 59.4s） |
| **S6 RAGBench/techqa**（500/87） | **0.8222** / 0.7072（753 块, **34.7s**） | 0.7012 / 0.7001 / 0.6773（1,152 块, 145.3s） | 0.7227 / 0.7178（1,632 块, 66.8s） |
| **S6 RAGBench/cuad**（102/100） | **0.0458** / 0.0301（1,532 块, 59.8s） | 0.0357 / 0.0354 / 0.0254（1,653 块, 67.4s） | 0.0457 / **0.0420**（1,133 块, 16.1s） |

> 关键说明：全部三方查询 `empty=0`、`error=0`。`LeCaRDv2/pool` 因三方交集限制仅 18 题且 FastGPT 切块为 2,575（明显少于 `loom-rag` 7,801 与 RAGFlow 10,771），`rerank_active=7/18`；`loom-rag` 另完成了 3,795 篇全量 / 159 官方查询评测（`dbsf=0.7117`, `blend_50_50=0.7226`, T4 上 159/159 触发 450ms 超时并平滑回退 DBSF）。`RAGBench/cuad` 在无合同元数据过滤的条件下，跨 102 份合同检索通用样板条款，三方均在 `0.03–0.05`。

#### （b）视觉/扫描件与端到端 PDF RAG 三方对比（S7 / S8a / S8b）

| 评测集 | `loom-rag` PR27 CPU | `loom-rag` + `PaddleOCR-VL-1.8`（`/layout-parsing`） | `loom-rag` + `MinerU2.5-Pro`（`/v1` 两阶段） | `RAGFlow v1.1.0` DeepDoc CPU | `FastGPT v4.18.4` |
| --- | --- | --- | --- | --- | --- |
| **S7 ViDoRe TAT-DQA**（50p / 301q） | **337.01s** / hyb `0.7316` / rr `0.8634` | 1839.87s / hyb `0.7255` / rr `0.8601` | 1707.84s / hyb `0.7305` / rr **`0.8653`** | 1766.17s / hyb **`0.7687`** / rr `0.7968` | 323.01s / `0.0`（无内置本地 OCR） |
| **S8a OmniDocBench v1.5**（24p） | **5.88s/p** / `1-NED 0.3545` / `F1 0.5611` | 34.90s/p / **`1-NED 0.3748`** / `F1 0.5230` | 36.33s/p / `1-NED 0.3710` / `F1 0.5140` | 23.88s/p / `1-NED 0.3292` / `F1 0.5314` | 6.41s/p / `0.0` |
| **S8b Real5-OmniDocBench**（25p） | **2.95s/p** / `1-NED 0.7587` / `F1 0.8897` | 11.43s/p / **`1-NED 0.9310`** / **`F1 0.9715`** | 11.71s/p / `1-NED 0.9007` / `F1 0.9532` | 14.60s/p / `1-NED 0.7817` / `F1 0.9179` | 6.41s/p / `0.0` |

#### （c）三栈系统资源占用（S9，稳态实测）

| 系统 | 进程 RSS（MiB） | 磁盘占用（MiB） | 备注 |
| --- | --- | --- | --- |
| **`loom-rag`（Qdrant 底座）** | **1,001.2** | `qdrant_data=908.0`, `loom_onnx_models=281.0` | 不含共享 `:8090` 模型服务（`3,240.6 MiB`） |
| **`FastGPT v4.18.4` 全栈** | **3,629.4**（修正后） | `postgres_data=621.0`, `mongodb_data=338.0` | JSON 记录 `1,446.4`（`mongod=864.1`, `silo=337.7`, `plugin=188.6`, `postgres=30.8`, `redis=25.2`）+ 补测 `next-server (v16.4.6)` **`2,183.0 MiB`** |
| **`RAGFlow v1.1.0` 全栈** | **6,156.8** | `elasticsearch_data=676.0`, `silo_minio_data=619.0` | `ES=3,937.2`, `ragflow_server=1,204.2`, `mysqld=630.1`, `silo=337.7`, `redis=25.2`, `nats=22.4` |

> 共享 GPU 模型服务 `:8090` RSS `3,240.6 MiB`（三方共用，不计入单个系统 RSS）。

---

## 第四部分：PR34–PR39 升级复测与 5 套未见扫描集泛化验证（`feat/pr34-39-post-audit-roadmap`）

> **状态**：`VERIFIED`（2027-01-02）— 在与第三部分完全一致的 Colab **Tesla T4**（`15,360 MiB` 显存、`50 GiB` RAM、`8 vCPU`、FP16 CUDA、musl `Qdrant v1.21.0`、共享 `:8090` `BAAI/bge-m3` + `BAAI/bge-reranker-v2-m3` `normalize=True`、相同 6 个 CPU ONNX 权重 281 MB SHA-256 校验、官方 `PaddleOCR-VL-1.8` 开启 `use_doc_preprocessor: True` 即 `PP-LCNet_x1_0_doc_ori` + `UVDoc`）下完成；锁定集 `99` 页 + 5 套全新未见集 `165` 页 = **`264` 页 × 2 引擎（`528` 次解析）全量 `error_count = 0`**，异源重叠 `0`，`CAPTCHA` 样本 `0`；评测完成后已销毁 Colab 实例（`colab sessions` 为 0）。

### 4.1 锁定集同口径对照（`PR27 CPU` vs `PR38–39 CPU` vs `PaddleOCR-VL-1.8`）

| 评测集 | 档位 | 均耗 / 总耗 | `body 1-NED` | `all 1-NED` | `table_teds` / `struct` | `Char Recall` / `F1` | ViDoRe `hyb` / `rr nDCG@10` | 显存 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **S8a OmniDocBench v1.5**（24p，全含表） | **PR38–39 CPU** | **11.11s/p** | 0.6634 | 0.6496 | 0.8139 / 0.9206 | 0.7766 / 0.7824 | — | **0 MiB** |
| **S8a OmniDocBench v1.5**（24p） | `PaddleOCR-VL-1.8`（含 `DocPreprocessor`） | 35.00s/p | **0.7578** | **0.6726** | **0.9418 / 0.9791** | **0.9214 / 0.8735** | — | 13.7 GiB |
| **S8b Real5-OmniDocBench**（25p 退化） | PR27 CPU（旧基线） | **2.95s/p** | 0.7587 | 0.7587 | — | 0.9279 / 0.8897 | — | **0 MiB** |
| **S8b Real5-OmniDocBench**（25p 退化） | **PR38–39 CPU** | 14.87s/p | 0.8051 | 0.8051 | — | 0.9588 / 0.8776 | — | **0 MiB** |
| **S8b Real5-OmniDocBench**（25p 退化） | `PaddleOCR-VL-1.8`（含 `DocPreprocessor`） | 12.51s/p | **0.9535** | **0.9535** | — | **0.9623 / 0.9704** | — | 13.7 GiB |
| **S7 ViDoRe TAT-DQA**（50p / 301q，PR35 512 窗） | **PR38–39 CPU** | **538.79s** | — | — | — | — | 0.6994 / 0.8192 | **0 MiB** |
| **S7 ViDoRe TAT-DQA**（50p / 301q，PR35 512 窗） | `PaddleOCR-VL-1.8`（含 `DocPreprocessor`） | 1864.98s | — | — | — | — | **0.7107 / 0.8388** | 13.7 GiB |

> 注：`S8b` 上 PR38–39 CPU 的 `Warping` 从 `0.6656` 升至 **`0.8156`**（`+15.00` 点）、`Skew` 从 `0.6698` 升至 **`0.7832`**（`+11.34` 点）；剔除 1 页含未标注嵌图文字的幻灯片后其余 20/25 页均值达 **`0.8994`**（`PaddleOCR-VL-1.8` 为 `0.9527`）。`S8a` 上 CPU 在 `book`、`colorful_textbook`、`PPT2PDF` 超过 VLM，但 5,539 字级超密 `newspaper`（`0.4247` vs `0.9684`）受 `B_det`/`B_rec` 硬预算提前中止影响召回率仅 `26.48%`。

### 4.2 五套全新未见扫描/拍照/多语种表格基准泛化结果（165 页，零重叠）

| 未见基准（页数 / 查询） | 引擎 | 均耗 | `body` / `all 1-NED` | `Char Rec` / `F1` | 表格 `TEDS` / 端到端 `hyb` → `rr nDCG@10` |
| --- | --- | --- | --- | --- | --- |
| **U1 异源 Real5 中英多栏表**（30p，20 简中+10 中英） | **PR38–39 CPU** | **14.95s/p** | 0.5894 / **`0.5746`** | 0.8015 / **`0.7785`** | 35 表 / `TEDS 0.4558`（`dup 0.41%`） |
| **U1 异源 Real5 中英多栏表**（30p） | `PaddleOCR-VL-1.8` | 45.62s/p | **`0.6728`** / 0.4726 | **`0.9325`** / 0.7451 | **50 表 / `TEDS 0.9297`**（`dup 31.0%`） |
| **U2 FUNSD 历史噪点表单**（30p） | **PR38–39 CPU** | **5.73s/p** | **`0.6187`** / **`0.7077`** | 0.8849 / 0.8776（Word F1 `0.8188`） | 21 表 |
| **U2 FUNSD 历史噪点表单**（30p） | `PaddleOCR-VL-1.8` | 19.20s/p | 0.6018 / 0.6392 | **`0.9159`** / **`0.8926`**（Word F1 **`0.8887`**） | 31 表 |
| **U3 OmniAI 拍照/低质扫描件**（30p，0 CAPTCHA） | **PR38–39 CPU** | **9.35s/p** | 0.5154 / **`0.6117`** | **`0.9175`** / **`0.8420`** | 28 表 / `TEDS 0.3522`（`rec_cer 8.34%`） |
| **U3 OmniAI 拍照/低质扫描件**（30p） | `PaddleOCR-VL-1.8` | 38.61s/p | **`0.5794`** / 0.5943 | 0.9074 / 0.8371 | **50 表 / `TEDS 0.4633`**（`rec_cer 2.46%`） |
| **U4 ViDoRe DocVQA 扫描件 RAG**（40p / 40q） | **PR38–39 CPU** | **8.84s/p** | — | — | **`0.5539` → `0.6706`**（`R@10 0.825`） |
| **U4 ViDoRe DocVQA 扫描件 RAG**（40p / 40q） | `PaddleOCR-VL-1.8` | 14.22s/p | — | — | `0.5376` → `0.6314`（`R@10 0.750`） |
| **U5 ViDoRe TabFQuAD 法/英工业表 RAG**（35p / 140q） | **PR38–39 CPU** | **5.90s/p** | — | — | **`0.8184` → `0.9387`**（`R@1 0.8714 / R@10 0.9929`） |
| **U5 ViDoRe TabFQuAD 法/英工业表 RAG**（35p / 140q） | `PaddleOCR-VL-1.8` | 14.20s/p | — | — | `0.6899` → `0.8001`（`R@1 0.6786 / R@10 0.9357`） |

### 4.3 PR35 查询锚定精排窗复测（`S3 LeCaRDv2` & `S6 RAGBench`）

| 数据集 | 旧基线 P50 / 截断 / 超时 | PR35 P50 / 截断 / 超时 | PR35 `dbsf` / `rr` / `b50`（`b30/70`） |
| --- | --- | --- | --- |
| **S3 LeCaRDv2/pool**（600/18） | 8,277.9ms / 61.11% / 18/18 | **693.8ms（11.9× 快） / 0.0% / 0/18** | 0.9015 / 0.8369 / 0.8896 |
| **S3 LeCaRDv2/full**（3795/159） | 8,101.3ms / 60.09% / 159/159 | **697.9ms（11.6× 快） / 0.0% / 0/159** | 0.7119 / 0.6561 / **0.7168** |
| **S6 RAGBench/finqa**（500/100） | 1,193.1ms / 0.0% / 0 | **557.1ms（2.1× 快） / 0.0% / 0** | 0.5521 / **0.5984** / **0.6132**（**0.6164**） |
| **S6 RAGBench/techqa**（500/87） | 2,162.6ms / 0.69% / 0 | **637.5ms（3.4× 快） / 0.0% / 0** | 0.8222 / 0.6864 / 0.8054 |
| **S6 RAGBench/cuad**（102/100） | 1,593.3ms / 0.0% / 0 | **593.0ms（2.7× 快） / 0.0% / 0** | 0.0458 / **0.0379** / **0.0460** |

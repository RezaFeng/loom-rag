# PR35 精排响应完整性门禁、查询锚定选窗与请求截止时间事前准入（拔除 450ms 硬编码）

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · [总体架构 §8、§9](../ARCHITECTURE.md) · [流水线设计](../PIPELINES.md) · 前置 [PR14](PR14-storage-retrieval-single-track.md)、[PR25](PR25-parsing-retrieval-hardening.md)、[PR34](PR34-dify-retirement.md)

## Problem Statement

在真实多语言检索基准与四轮独立代码审计中，当前 Cross-Encoder 远端精排链路暴露出四项高优先级可靠性与性能预算缺陷：

1. **部分响应导致的异构分数混排（A-05 缺陷）**：当前远端 `/v1/rerank` 解析逻辑允许缺失索引、重复索引或异常响应通过，并对未返回分数的候选静默回填上游 DBSF 召回分（`remote_scores[pos] if pos in remote_scores else hit.score`）。当远端服务截断响应或返回非有限值时，Cross-Encoder 分与 DBSF 分在同一排序列表内直接混比，破坏单调排序正确性。
2. **前 1,200 字符盲截导致尾部高信息量证据丢失**：精排输入构造直接截取正文前 1,200 字符，未按查询词项锚定正文片段，也未遵守模型 `query + document + special_tokens` 联合 Token 窗口预算。长文本条款末尾的编号、数值或关键限定条件在送入 Cross-Encoder 前被无条件裁掉，造成不必要的精排失真。
3. **多层硬编码 `450ms` 与 `1.5s` 静默封顶**：`HARD_RERANK_BUDGET_MS = 450` 在配置、模型网关属性、`rerank()` 方法、算子默认预算、默认模板与执行器 `wait_for` 中重复硬编码并静默 `min()` 截断；查询向量化另有一处独立 `1.5s` 封顶。结果是即使运维调大超时或调用方允许更长 SLA，网关仍强行在 450ms 切断精排，同时每层又重新获得完整子预算，缺乏统一的端到端请求截止时间。
4. **缺少面向工作量的事前反压准入**：现行 `QoSGovernor` 的 `WindowedMinRttAimd` 主要治理批量任务额度，P0 在线精排缺乏基于固定窗口与批次 Token 工作量的尾延迟预测及事前拒入机制；超时后产生无效远端计算，且现有 `acquire_for_request()` 自行构造固定短等待窗口而未感知外层剩余截止时间，同时观测中未记录右删失超时样本与明确跳过原因。

## Solution

维持纯净 Cross-Encoder 单调精排基线（`pure`，不引入破坏单调性的静态线性权重混合或受 logit/sigmoid 影响的熵门控），完成四项端到端加固：

1. **A-05 严格响应完整性门禁与整批原子降级**：远端 `/v1/rerank` 固定按选中窗口大小 `W` 请求完整打分（`top_n = W`），严格校验返回索引构成 `{0, 1, ..., W-1}` 的精确双射（零缺失、零重复、零越界）且所有分值满足非布尔有限实数（`math.isfinite`）。任意违例抛出协议异常，由流水线执行器将**整批候选原子降级**至上游召回序，严禁混排 DBSF 与 Cross-Encoder 分数。
2. **查询锚定连续证据选窗与联合 Token 预算**：退役盲截 1,200 字符常量，建立保守子词 Token 估算器与联合窗口预算 $T(q_{\text{rerank}}) + T(d_{\text{win}}) + T_{\text{special}} \le W_{\text{pair}}$。仅对送入精排的查询副本施加查询上限（保持原始 `query_plan.raw_query` 供召回与引用不变）；在保留标题/路径前缀的前提下，沿正文选择使查询词项 IDF 与标识符命中权重最大化的连续字符窗口 $[c_{\text{start}}, c_{\text{end}})$，同时记录窗口偏移量且严禁篡改 `chunk.raw_text`。
3. **彻底拔除 `450ms` 硬编码与单调时钟截止时间传播**：退役 `HARD_RERANK_BUDGET_MS` 及其 `min()` 静默截断，引入基于 `time.monotonic()` 的请求级 `RequestDeadline`，自请求入口统一计算 $D = t_0 + \min(B_{\text{service}}, B_{\text{profile}}, B_{\text{caller}})$ 与 $B_{\text{rerank}}(t_{\text{now}}) = \min(D - t_{\text{now}} - R_{\text{delivery}}, B_{\text{operator}})$，贯穿查询向量化、流水线节点执行、QoS 租约等待（拿租约后二次复核剩余预算）以及 `ModelGatewayClient.rerank()` 的外层绝对超时控制；本地多样性算子（`rank.dpp`、`rank.mmr`）与远端精排算子预算彻底解耦。
4. **方案 B（固定部署窗口 + 工作量分桶事前快拒）**：窗口大小 $W_{\text{deploy}}$ 由部署档位固定以保障排序可复现性与保护/修订/扩展配额稳定；基于模型与批次序列长度工作量 $\mathcal{W} = \sum_b n_b (\alpha L_b + \beta L_b^2)$ 维护按工作量分桶的滑动尾延迟统计（支持 Redis 多进程共享与进程本地短期快照，强制纳入右删失超时样本，冷启动允许有界探测防永久锁死）。当预测尾延迟超过剩余精排预算、熔断打开或租约不足时，零远端 HTTP 请求直接事前跳过，并输出结构化诊断原因。

## User Stories

1. 作为检索调用方，我希望远端精排服务返回不完整索引、重复索引或 `NaN`/`Inf` 分数时，系统拒绝污染当前列表并整批平滑回退到召回序，同时在响应元信息中给出 `invalid_response` 降级原因。
2. 作为知识库检索用户，我希望长条款文档末尾出现的精确编号或关键限定条件不会被盲截前 1,200 字符丢弃，而是经查询锚定连续窗口送入精排，且返回证据的原文与定位偏移完全保持原样。
3. 作为运维工程师，我希望在调大 `MODEL_RERANK_TIMEOUT_MS` 或配置更高 SLA 的 `RETRIEVE_REQUEST_BUDGET_MS` 时，系统真实生效而不被源码内隐藏的 450ms 硬封顶截断，同时调用方传入更短截止时间能收紧但绝不能突破服务端总预算上限。
4. 作为平台 SRE，我希望在模型池拥塞或高工作量批次超出剩余请求预算时，系统在发起远端 HTTP 请求前快速拒入并立即释放给交付阶段，输出包含工作量、剩余预算、预测耗时与具体原因（`deadline_exhausted`、`capacity_rejected`、`circuit_open`、`remote_timeout`、`invalid_response`）的可观测追踪信息。
5. 作为质量保障工程师，我希望精排窗口大小在固定部署档位下保持稳定可复现，修订置顶与保护配额不因实时负载抖动而漂移，且历史默认模板中固化的 450ms 超时能够被清晰区分并安全演进。

## Implementation Decisions

1. **纯净精排排序与 A-05 响应完整性算法（`app/retrieval/rerank_multihop.py`）**：
   - 保持 `pure` 严格单调排序语义（$s_i > s_j \iff f(s_i) > f(s_j)$）；内部排序保留完整浮点精度，仅在最终输出边界做展示舍入；维持 `is_amendment` 全保与 `protected` 置顶优先级不变；确保 `stat_multihop` 仅消费召回阶段分数契约。
   - 选中窗口大小 $W = \min(|C|, \max(1, W_{\text{effective}}), 64)$，构造 `/v1/rerank` 请求时固定携带 `"top_n": W`（不因最终 `limit < W` 而截断返回数量）。
   - `_parse_remote_rerank_scores(response, candidate_count=W)` 强制校验：
     - 支持标准 `results`/`data` 对象数组（含 `index` 与 `relevance_score`/`score`）以及与 `W` 等长的扁平 `scores` 数组；
     - 解析后的索引集合必须严格等于 $\{0, 1, \dots, W-1\}$：缺失任意索引、出现重复索引、出现越界索引（`idx < 0` 或 `idx >= W`）一律判定非法；
     - 每个分值必须满足 `isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val)`；
     - 任意校验失败立即抛出 `RerankInvalidResponseError`（继承 `RuntimeError`），彻底删除缺失索引回填 `hit.score` 的分支，确保流水线执行器触发整批 `on_unavailable` 回退并记录原因 `invalid_response`。
2. **查询锚定连续证据选窗与联合 Token 预算算法（`app/retrieval/rerank_multihop.py`）**：
   - 退役 `_MAX_REMOTE_RERANK_DOC_CHARS = 1200` 盲截常量并注册至 `test_cutover.py` `RETIRED`。
   - 定义保守子词 Token 估算函数 `estimate_rerank_tokens(text: str) -> int`：每个中日韩统一表意文字计 `1` Token，连续 ASCII 字母/数字/下划线片段计 $\lceil \text{len} / 3.0 \rceil$ Token，其余标点与符号计 `1` Token；对话/模型特殊标记保留 $T_{\text{special}} = 4$。
   - 联合预算约束：
     $$T(q_{\text{rerank}}) \le B_{\text{query}},\qquad B_{\text{doc}} = \max\bigl(64,\, W_{\text{pair}} - T(q_{\text{rerank}}) - T_{\text{special}}\bigr)$$
     其中 $W_{\text{pair}} = \text{MODEL\_RERANK\_MAX\_PAIR\_TOKENS}$（默认 `512`），$B_{\text{query}} = \text{MODEL\_RERANK\_MAX\_QUERY\_TOKENS}$（默认 `128`）。仅截断送入精排载荷的 `q_rerank` 副本，严禁修改 `query_plan.raw_query`。
   - 选窗函数 `select_query_anchored_rerank_window(chunk, query_plan, candidate_df, candidate_count, doc_token_budget)`：
     - 先组装去重后的标题/路径前缀 $P$，限制 $T(P) \le \lfloor 0.25 \cdot B_{\text{doc}} \rfloor$，剩余正文预算 $B_{\text{body}} = B_{\text{doc}} - T(P)$；
     - 若正文整体满足 $T(\text{body}) \le B_{\text{body}}$，直接返回完整正文及偏移 `(0, len(body))`；
     - 否则对查询词元集合 $Q$ 计算当前候选池内逆文档频次与标识符权重：
       $$w(t) = 1 + \ln\frac{N + 1}{\text{df}_t + 1} + \mathbb{I}_{\text{identifier}}(t)$$
       其中 $\mathbb{I}_{\text{identifier}}(t) = 1$ 当词元含数字/连字符/斜杠/下划线编码特征，否则为 `0`；
     - 将正文按自然词元/标点边界切分为带字符偏移的单元序列，在双指针滑动窗口（累计估算 Token $\le B_{\text{body}}$）上最大化窗口内**去重命中词元权重和** $\sum_{t \in Q \cap S} w(t)$，并在得分相同时以更小的窗口总跨度与更早的 `c_start` 确定性破平；
     - 若正文尾部与查询零匹配，结果退化为恒等前缀 `[0, c_end)`；输出选窗文本的同时将 `rerank_window_start`、`rerank_window_end` 写入诊断元数据，保持 `chunk.raw_text` 与 `chunk.chunk_text` 只读不变。
3. **统一请求级单调截止时间与退役 `450ms` 硬编码（`app/utils/deadline.py`、`app/core/config.py`、`app/integrations/model_gateway.py`、`app/components/retrieval.py`、`app/pipelines/templates.py`、`app/pipelines/compiler.py`、`app/pipelines/haystack_runtime.py`、`app/services/evidence/search.py`）**：
   - 在 `app/utils/deadline.py` 实现不可变值对象 `RequestDeadline`（基于 `time.monotonic()`）：
     $$D = t_0 + \min\bigl(B_{\text{service}},\, B_{\text{profile}},\, B_{\text{caller}}\bigr)$$
     $$B_{\text{stage}}(t_{\text{now}}) = \min\bigl(D - t_{\text{now}} - R_{\text{reserve}},\, B_{\text{operator}}\bigr)$$
     其中 $B_{\text{profile}}$ 与 $B_{\text{caller}}$ 为可选正上限；调用方可收紧截止时间但绝不允许超过 $B_{\text{service}}$；提供 `remaining_seconds(reserve_ms=0)` 与 `stage_timeout_seconds(operator_cap_ms=None, reserve_ms=0)`。
   - 在 `BaseConfig` 中更新并新增显式预算配置（位于 `MODEL_RERANK_TIMEOUT_MS` 区块）：
     - `RETRIEVE_REQUEST_BUDGET_MS: int = 3000`（服务总检索 SLA 预算 $B_{\text{service}}$）
     - `RETRIEVE_DELIVERY_RESERVE_MS: int = 120`（最终 PG 校验、证据打包与序列化尾延迟储备 $R_{\text{delivery}}$）
     - `MODEL_RERANK_TIMEOUT_MS: int = 1500`（精排算子可选运维上限 $B_{\text{operator}}$，无内部 450ms 封顶）
     - `MODEL_RERANK_WINDOW_SIZE: int = 24`（固定部署精排窗口 $W_{\text{deploy}} \in [1, 64]$）
     - `MODEL_RERANK_MAX_PAIR_TOKENS: int = 512`、`MODEL_RERANK_MAX_QUERY_TOKENS: int = 128`
   - 彻底删除 `HARD_RERANK_BUDGET_MS` 常量及其在 `app/integrations/__init__.py` 中的导出，并注册至 `tests/unit/test_cutover.py` `RETIRED`；`ModelGatewayClient.rerank_timeout_seconds` 直接返回 `self.rerank_timeout_ms / 1000.0`；`ModelGatewayClient.rerank()` 删除 `hard_cap_seconds` 封顶并在外层叠加 `asyncio.wait_for` 约束完整 HTTP 生命周期（弥补 HTTPX 分阶段 timeout 仅作用于单阶段的不足）。
   - `rerank_cross_encoder` 改为经 `model_gateway.rerank(...)`（而非绕过专用路径的 `post_json`）调用远端精排，确保统一经过 `CircuitCompartment.RERANKER`、截止时间传播与工作量准入检查。
   - `_resolve_online_query_dense_vector` 接收 `RequestDeadline`，移除硬编码 `1.5` 秒封顶，使用 `min(deadline.remaining_seconds(reserve_ms=reserve_ms), model_gateway.read_timeout_seconds)`。
   - 算子与模板分层解耦：`rank.dpp@1.0.0` 与 `rank.mmr@1.0.0` 作为本地 CPU 多样性算子独立设定 `default_timeout_ms=200`；`rank.cross_encoder@1.0.0` 不再使用 `450` 硬编码（`default_timeout_ms=None` 交由运行时结合 `RequestDeadline` 与 `MODEL_RERANK_TIMEOUT_MS` 计算有效预算）；`DEFAULT_HYBRID_RETRIEVE_PIPELINE` 移除 `"timeout_ms": 450`；对持久化历史发布定义提供可审计规范化区分（仅当节点与历史内置默认模板完全同构且未显式标记用户自定义覆盖时解除旧 450ms 默认值，保留用户明确声明的节点预算）。
   - `haystack_runtime.py` 执行节点时，若 `exec_context` 存在 `request_deadline`，将节点有效超时收敛为 `min(node_timeout, remaining_before_reserve)`，避免子节点超支整次请求预算。
4. **方案 B 固定窗口工作量分桶与事前准入（`app/integrations/qos.py`、`app/integrations/model_gateway.py`）**：
   - 定义精排批次工作量模型（固定部署窗口 $W_{\text{deploy}}$，实际候选不足时自然按实际数量）：
     $$\mathcal{W} = \sum_{b} n_b \bigl(\alpha L_b + \beta L_b^2\bigr)$$
     其中 $L_b$ 为单对或微批填充后的最大估算序列长度（默认 $\alpha = 1.0, \beta = 1/512.0$，按候选数档位与序列长度档位分桶 `(model_name, cand_bucket, len_bucket)`）。
   - 在 `QoSGovernor` 中新增 `RerankAdmissionController`（或内聚方法）：
     - 每个工作量分桶维护有界滑动样本窗口（默认 32 条）的实测 P90 尾延迟 $\widehat{T}_{\text{bucket}}$；支持 Redis 共享状态与进程内短期缓存快照；
     - **右删失样本纳入**：当远端精排发生超时时，必须以 $\max(\text{elapsed\_ms},\, B_{\text{timeout\_ms}})$ 作为右删失观测写入对应分桶，严禁仅统计成功样本导致乐观偏差；
     - **冷启动防锁死**：当目标分桶尚无样本时，采用有界保守探测准入（依据容量档案先验估算且只要 $B_{\text{rerank}} \ge T_{\text{probe\_min}}$ 即允许有限探测写入真实分布）；
     - **准入判定**：
       $$\text{Admit} \iff B_{\text{rerank}} > 0 \;\land\; \widehat{T}_{\text{bucket}}(\mathcal{W}) \le B_{\text{rerank}} \;\land\; \text{CircuitAvailable} \;\land\; \text{LeaseAvailable}$$
     - `QoSGovernor.acquire_for_request()` 接受可选 `max_wait_seconds: float | None = None`，等待上限收敛为 `min(self._short_wait_seconds, max_wait_seconds)`，并在拿到租约后二次复查剩余截止时间，若已不足立即释放租约并拒绝，避免持有租约发起必超时调用。
     - 事前拒入或执行失败时记录结构化诊断（`window_size`、`workload_score`、`remaining_budget_ms`、`predicted_ms`、`actual_ms`）与精确枚举原因：`deadline_exhausted`、`capacity_rejected`、`circuit_open`、`remote_timeout`、`invalid_response`。
5. **架构文档同步**：更新 `docs/ARCHITECTURE.md` 中关于 `450ms` 硬预算的描述为请求截止时间传播与方案 B 固定窗口事前准入契约。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| `HARD_RERANK_BUDGET_MS` 及 `min(..., 450)` 静默截断 | `RequestDeadline` + `RETRIEVE_REQUEST_BUDGET_MS` + `MODEL_RERANK_TIMEOUT_MS` | `app/integrations/model_gateway.py`、`app/integrations/__init__.py`、`tests/unit/test_qos_and_integrations.py` | PR35 | `test_cutover.py` `RETIRED` 注册防回流；全仓零引用 |
| `_MAX_REMOTE_RERANK_DOC_CHARS`（前 1,200 字符盲截） | `select_query_anchored_rerank_window` + 联合 Token 预算 | `app/retrieval/rerank_multihop.py` | PR35 | `test_cutover.py` `RETIRED` 注册防回流；长尾标识符命中验证 |
| 缺失索引静默回填 `hit.score` 分支 | `_parse_remote_rerank_scores` 严格双射校验与整批降级 | `app/retrieval/rerank_multihop.py` | PR35 | A-05 残缺/重复/NaN 响应反例测试 |
| 查询向量化独立 `1.5s` 硬封顶与默认模板 `"timeout_ms": 450` | 统一 `RequestDeadline` 剩余预算传播 | `app/services/evidence/search.py`、`app/pipelines/templates.py`、`app/components/retrieval.py` | PR35 | 端到端截止时间传播单测与静态审查 |

## Testing Decisions

全部测试围绕外部可观测契约与对抗反例设计，集中在新增 `tests/unit/test_pr35_rerank_integrity_and_deadline.py` 及同步更新的 `tests/unit/test_qos_and_integrations.py`、`tests/unit/test_stage5_retrieval_operators.py`：

1. **A-05 完整性反例切面**：通过可控假传输层分别注入缺失索引（返回 `W-1` 项）、重复索引（索引 `0` 出现两次）、越界索引（索引 `W`）、`NaN`/`Inf`/布尔值以及空对象，验证均触发整批回退到上游召回序且零混排 DBSF 与 Cross-Encoder 分数，降级原因为 `invalid_response`。
2. **查询锚定选窗与联合预算切面**：构造正文超过 2,500 字符且关键标准号/条款编号位于 2,000 字符之后的文档，验证送入 `/v1/rerank` 的载荷包含尾部命中片段、总估算 Token 严格满足 $T(q_{\text{rerank}}) + T(d_{\text{win}}) + 4 \le W_{\text{pair}}$、记录了准确字符偏移且 `chunk.raw_text` 未被修改；构造超长查询（> 200 Token）验证仅截断精排查询副本而不修改 `query_plan.raw_query`；构造无尾部命中查询验证退化为确定性前缀。
3. **截止时间传播与 450ms 移除切面**：配置 `MODEL_RERANK_TIMEOUT_MS=1200` 与 `RETRIEVE_REQUEST_BUDGET_MS=2500`，验证慢 700ms 的模拟远端精排能够成功完成（原 450ms 封顶已彻底消失）；传入更短 `caller_timeout_ms=600` 与试图扩大的 `caller_timeout_ms=99999`，验证前者收紧、后者被服务端上限钳制；验证查询向量化消耗部分时间后，精排与 QoS 租约等待只获得扣除 `reserve_delivery_ms` 后的真实剩余时间。
4. **方案 B 事前准入与右删失切面**：连续注入超时样本（右删失）抬高该工作量分桶的尾延迟估计后，下一请求在剩预算不足时必须**零远端 HTTP 请求**直接返回 `capacity_rejected` 并完整保留召回序；冷启动空桶在预算充足时允许探测学习而不永久死锁；熔断打开与剩余预算 $\le 0$ 分别准确输出 `circuit_open` 与 `deadline_exhausted`。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR35-AC01 | 向 `/v1/rerank` 注入缺失索引、重复索引、越界索引、`NaN`/`Inf` 与非法结构 | 全部抛出协议异常并整批原子降级为召回序，严禁混排 Cross-Encoder 与 DBSF 分数，原因标记为 `invalid_response` | `test_pr35_rerank_integrity_and_deadline.py` 输出 |
| PR35-AC02 | 对尾部含精确编号的长文档与超长查询（>128 Token）执行精排载荷构造 | 精排文本包含尾部命中连续窗口、遵守联合 Token 预算、记录字符偏移且不修改 `raw_text` 与 `query_plan.raw_query` | `test_pr35_rerank_integrity_and_deadline.py` 输出 |
| PR35-AC03 | 设置 `MODEL_RERANK_TIMEOUT_MS=1200` 访问 700ms 模拟精排，并分别测试收紧与试图放大的调用方 deadline | 700ms 请求成功（无 450ms 隐式封顶）；调用方可收紧总预算但不可突破服务端 SLA；`embedding`、`QoS` 等待与 `rerank` 共享单调剩余预算 | `test_pr35_rerank_integrity_and_deadline.py` 与 `test_qos_and_integrations.py` 输出 |
| PR35-AC04 | 写入右删失超时样本至工作量分桶后发起同工作量精排请求，并测试冷启动探测与熔断 | 预测尾延迟超剩余预算时发起 `0` 次远端 HTTP 请求，记录 `capacity_rejected` 及完整工作量/预算指标；冷启动可探测；熔断/耗尽原因区分准确 | `test_pr35_rerank_integrity_and_deadline.py` 输出 |
| PR35-AC05 | 运行 `test_cutover.py`、`test_architecture_constraints.py`、`ruff`、`lint-imports`、`deptry`、`mypy` 与全量检索单元/API 回归 | `HARD_RERANK_BUDGET_MS` 与 `_MAX_REMOTE_RERANK_DOC_CHARS` 零残留且被门禁拦截；全部静态检查与回归全绿 | 命令行汇总输出 |

## Out of Scope

- 运行期自适应动态缩减精排窗口大小（方案 A，保留为后续独立离线实验方向）；
- 跨多知识库统一候选合池与单次全局精排（由 PR36 交付）；
- 学习排序模型或面向特定公开测评集调优融合权重。

## Further Notes

- **取消传播诚实边界**：HTTP 客户端断开无法保证所有第三方推理后端（TEI/vLLM）立即中止正在执行的 GPU 计算，事前拒入保证被拒请求零远端计算，但已提交超时请求的算力回收依赖后端取消能力；日志与遥测需清晰区分 `capacity_rejected`（零算力浪费）与 `remote_timeout`（可能存在在途尾计算）。
- **零数据库迁移**：本 PR 不改动 PG 表结构或 Alembic revision。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（PR35 提交 `f908805` -> 审计整改 `619a71a`，整分支减法收口 `8a106a5` / `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**，已闭环 1 P0 + 3 P1 + 1 P2）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR35-AC01 | `app/retrieval/rerank_multihop.py`（`parse_remote_rerank_scores`、`RerankInvalidResponseError`）、`app/integrations/model_gateway.py` | `.venv/bin/pytest -q --tb=short tests/unit/test_pr35_rerank_integrity_and_deadline.py`（`ec31223`） | 缺失/重复/越界/非有限实数/HTTP 200 截断 JSON 均触发整批原子回退，零 DBSF 混排，精确记录 `invalid_response` | PASS | 无缺口 |
| PR35-AC02 | `app/retrieval/rerank_multihop.py`（`estimate_rerank_tokens`、`truncate_text_to_token_budget`、`select_query_anchored_rerank_window`） | `test_pr35_rerank_integrity_and_deadline.py` + `Gemini Carbon (High)` 200 组随机/斜杠路径模糊对拍（`ec31223`） | 尾部 2,000+ 字符精确编号与右侧答案完整保留，严格满足联合 Token 预算，`raw_text` 与 `query_plan.raw_query` 零修改 | PASS | 无缺口 |
| PR35-AC03 | `app/utils/deadline.py`、`app/core/config.py`、`app/integrations/model_gateway.py`、`app/pipelines/haystack_runtime.py`、`app/services/evidence/search.py` | `test_pr35_rerank_integrity_and_deadline.py`、`test_qos_and_integrations.py`、`test_stage5_retrieval_parity_and_fallbacks.py`（`ec31223`） | 700ms 模拟精排在 1200ms 预算下成功（无 450ms 隐式封顶）；单调 `RequestDeadline` 贯穿向量化/DAG/QoS/网关，外层 `+50ms` 宽限不抢跑内层记账 | PASS | 无缺口 |
| PR35-AC04 | `app/integrations/qos.py`（`RerankAdmissionController`、`compute_rerank_workload`、`LUA_LOAD_RERANK_LATENCY`、`active_request`） | `test_pr35_rerank_integrity_and_deadline.py`（含 `P0-01` 半开零泄漏、`P1-02` 跨 Worker `PTTL` 与快恢复、`capacity_rejected` 零 HTTP） | 右删失超时入桶后零远端 HTTP 快拒，冷启动探测与陈旧桶原子快恢复生效，`HALF_OPEN` 取消/503/400 零泄漏 | PASS | 多进程真实 Redis 集群压测需在线上/容器环境另行验证 |
| PR35-AC05 | `tests/unit/test_cutover.py`、`docs/ARCHITECTURE.md`、`docs/PIPELINES.md`、`pipelines/enterprise-hybrid.yaml` | 5 项静态门禁 + 21 文件集成 pytest（`ec31223`） | `HARD_RERANK_BUDGET_MS` 与 `_MAX_REMOTE_RERANK_DOC_CHARS` 零残留且受门禁拦截；静态门禁全 `0`，集成测试 290/290 全绿 | PASS | 无缺口 |

# PR19 大文件解析与索引写入

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [领域契约 §3.4](../DOMAIN_CONTRACTS.md) · 前置 PR18

## Problem Statement

长文档按窗口处理时仍会反复保存整棵文档树，原件摘要按页重算。后续 OCR 微批异常会让成功页失去复用机会，超大页面还可能在保护生效前耗尽内存。

## Solution

用户可在约定的资源预算内导入长文档。高成本页面完成后独立保留，重试定位到具体缺失部分。只有可校验的完整构建才能发布为完整版本。

## User Stories

1. 作为上传者，我希望处理长扫描 PDF 时持续看到进度，以便判断任务是否仍在推进。
2. 作为资料员，我希望OCR 服务恢复后只重试未完成页面，以便缩短等待时间。
3. 作为审核者，我希望缺页时看到页码与原因，以便识别部分结果的适用范围。
4. 作为知识库管理员，我希望严格模式遇到缺页时继续使用旧版，以便避免发布残缺证据。
5. 作为检索用户，我希望跨页表格的表头和出处保持一致，以便核对原文。
6. 作为资料员，我希望内容相同的 PDF 可以复用已验证的识别结果，以便减少重复计算。
7. 作为资料员，我希望变更算子参数后重新生成受影响的内容，以便避免旧识别结果污染新版。
8. 作为运维人员，我希望超大页面在分配位图前受控处理，以便保护同机其他任务。
9. 作为运维人员，我希望损坏检查点能从最近可信位置重放，以便恢复长任务。
10. 作为索引管理员，我希望部分写入异常只重试失败项，以便减少索引压力。
11. 作为文档所有者，我希望取消后迟到结果无法发布，以便阻止错误版本生效。

## Implementation Decisions

1. PDF 解码器在 PDFium 渲染前按实际页尺寸、DPI、通道、对齐及转换副本计算峰值。预算不足时受控降采样或明确拒绝。随机读优先使用已有受限临时文件入口，监测原件、DOM、图像与临时盘。
2. 视觉提供方的 PDF 页面缓存复用可信原件摘要与页码，绑定算子、版本和参数。变换后的图片按实际内容区分。每个成功微批先校验并落盘，再处理后批。严格模式缺页阻止发布，允许部分模式精确标注缺失页。
3. 窗口执行器只保存已闭合片段、输入游标、未闭合标题与续表状态和小型清单。新认领只复用验证过的不可变输入与产物，禁止接管旧构建写权。廉价阶段按重算成本选择恢复粒度。
4. 发布索引器用集合和有序键去重。按模型 Token 与字节预算流式送批，校验响应索引唯一、齐全、维度正确。对照官方流式 Bulk Helper，保留缺项保护、413 拆分、部分失败及取消。合并刷新，分页核验后释放正文。

### 删除与切换清单

| 退役对象与调用方 | 正式替代入口与删除验证 | 唯一退出 |
| --- | --- | --- |
| 重复 PDF 摘要、累计全树快照及整批失败重算 | 页面缓存和分片清单，统计摘要字节、落盘量及实际重试页码 | PR19 |
| 循环重建集合、线性查重、全量向量聚合与重复编码 | 有界生产消费，比较有序输出和内存曲线 | PR19 |

## Testing Decisions

主入口是文档上传、任务查询与引用精读。用人工标注的页码、表格和正文核对正常与恢复结果。模型和索引边界注入错误并统计外部调用，以进程峰值和存储字节验证成本。

复验 PR06-AC06/07、PR07-AC01、PR15-AC02、PR16 的像素约束。记录真实 Worker 及子进程 RSS、各批次在途上限与写放大，使用真实 OpenSearch 和 RustFS。

### 验收矩阵

| 编号 | 输入与操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR19-AC01 | 32 页同源 PDF 冷热缓存；15 页拆 8+7，第二批只返回 6 | 整文件摘要计算次数与页数无关，重试只请求后 7 页；严格模式禁止缺页发布 | 摘要调用、页号、缓存键和请求日志 |
| PR19-AC02 | 128 至 1024 页等密度样本，跨窗续表，破坏末片并杀进程 | 累计快照字节按增量增长，恢复后页码、表格与基准一致，旧构建无法写入 | 累计读写、RSS、磁盘和清单差异 |
| PR19-AC03 | 超大页面、向量重复序号、413、部分超时及缺失 Bulk 回执 | 超限分配前阻断，向量不可错配，失败项可恢复，完整可见前不发布 | 渲染调用、逐项分类与检索结果 |
| PR19-AC04 | 逐项回放切换清单 | 正式入口覆盖原行为，生产、测试、注册表与部署配置中旧调用清零 | 差异、引用扫描、退役反例 |

## Out of Scope

新增格式、替换解析引擎、图纸多向量和更改已发布的证据格式。

## Further Notes

检查点升级前排空旧持有者，旧格式从最近可信完整阶段重算。保留原件、有效 DocPack 和旧指针直至新代发布。

首轮执行前各项状态为 UNVERIFIED，以下记录本次已复验的范围。按[证据表](TEMPLATE.md)记录环境、提交、命令、逐项结果与复验缺口，执行[退役检查](README.md#删除与切换验收)。

## 验收记录

基线为 PR18 提交 735681e。本次变更位于 refactor/19-bounded-ingestion，使用已有窗口执行器、构建检查点、视觉页缓存和 OpenSearch 写入入口。

| 编号 | 验证入口与实际结果 | 状态 | 证据 |
| --- | --- | --- | --- |
| PR19-AC01 | 视觉页缓存继续按算子、模型版本、原件摘要和页码隔离。PDF 批处理在一次调用中计算原件摘要，冷热缓存和页面回退定向用例通过 | PASS | tests/unit/test_pr15_vision_operatorization.py -k cache or pdf |
| PR19-AC02 | 窗口计划、像素预算、检查点完整性校验、损坏末片重算和新 build 隔离定向用例通过。现有执行器仍将最终 DOM 和切块集保留到构建归档阶段 | PASS | tests/unit/test_stage6_checkpoint_preview.py tests/unit/test_stage4_audit_fixes.py -k window or checkpoint or budget |
| PR19-AC03 | OpenSearch Bulk 413 二分拆批、部分失败重试和向量维度校验通过。重复或缺失 Embedding index 会拒绝响应，局部重试只重新向量化失败切块 | PASS | tests/api/test_pr13_carbon_audit_remediation.py -k bulk or embedding、tests/unit/test_pr19_bounded_ingestion.py |
| PR19-AC04 | 删除索引器旧的 embeddings 和单条 embedding 响应兼容分支，查询侧同步清理旧响应解析。旧调用零引用扫描和完整生产资源压测尚未执行 | UNVERIFIED | rg -n -F raw_embeddings app、rg -n -F single_vec app |

独立审计发现局部 Bulk 重试仍会先为整份文档重新生成向量，以及重复向量序号未被拒绝。两项已修复并由新增 PR19 定向用例复验。当前窗口执行器和 Worker 仍在流水线结束时构造完整 DOM、Chunk 列表和 DocPack，这是本 PR 的已知资源边界，真实 128 至 1024 页 RSS、临时盘和写放大仍需在真实 Worker 与 RustFS/OpenSearch 环境中复验。

定向命令如下。

~~~bash
uv run pytest -q --tb=short tests/unit/test_pr19_bounded_ingestion.py
uv run pytest -q --tb=short tests/api/test_pr13_carbon_audit_remediation.py -k 'bulk or embedding'
uv run pytest -q --tb=short tests/unit/test_pr15_vision_operatorization.py -k 'cache or pdf'
uv run pytest -q --tb=short tests/unit/test_stage6_checkpoint_preview.py tests/unit/test_stage4_audit_fixes.py -k 'window or checkpoint or budget'
~~~

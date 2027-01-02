# PR38 第一性原理双极性 Retinex 光照恢复与 DBNet 概率图弧长条带展开算子

[规格索引](README.md) · [计划 §5](../REFACTOR_PLAN.md) · [总体架构 §4](../ARCHITECTURE.md) · 前置 [PR27](PR27-cpu-onnx-pdf-and-local-ocr.md)

## Problem Statement

在纯 CPU ONNX 本地 OCR（`PP-OCRv6 small`）面对真实拍摄、阴影扫描与纸张弯曲文档时，当前底层图像与检测信号处理层存在三处第一性原理瓶颈：

1. **歪斜估计范围受限且缺乏单次统一探针契约**：现行 `estimate_pil_skew_angle` 默认上限为 `10°`，且未过滤竖排边栏/印章等次要方向族；调用链路中探针与纠偏可能重复估角，增加不必要的重采样与误差漂移。
2. **光照增强触发存在幸存者偏差且破坏反白内容**：当前 `flatten_illumination_for_ocr` 仅在 OCR 幸存行的 `avg_conf < 0.72` 时触发重试，无法救回已被阴影完全吞没导致漏检的文字区域；且单极性除法 `arr / bg` 会破坏深底白字反白标题、PPT 暗色横幅、红章及插图区域，并在空白常量区放大底噪。
3. **RapidOCR 外接矩形 `minAreaRect` 截断弯曲文本行**：现行 `RapidOCR` 内部在拿到 `PP-OCRv6_det` 概率图 `[1, 1, H, W]` 后立即二值化并拟合最小外接四点矩形，导致纸张拱起或透视弯曲的文本行被拉成过宽的矩形框，混入上下相邻行笔画或直接截断行首行尾字符，而实际上 `PP-OCRv6_det` 原始概率图与 `PP-OCRv6_rec` 动态宽度输入 `[1, 3, 48, W]` 已在纯 CPU ONNX Runtime 下直接可用。

## Solution

在零外部新增依赖、严格遵守 `app.utils` 零内部耦合边界（仅依赖标准库、NumPy、Pillow、ONNX Runtime）的前提下，按第一性原理构建具备**严格恒等退化不变量**的纯几何/信号层算子模块（`app/utils/image_ops.py` 与 `app/utils/ocr_signal_ribbon.py`）：

$$F(I) = \begin{cases} I, & \text{缺乏足够独立的物理或几何形变证据，或可逆性/碰撞守卫未通过} \\ W(I), & \text{形变可辨识、变换严格可逆且通过连续域与邻域碰撞验证} \end{cases}$$

1. **单次统一 $\pi$-周期歪斜探针**：将 `estimate_pil_skew_angle` 默认范围扩展至 `15°`，引入结构化的 `SkewProbeResult`（绑定 EXIF 旋正后尺寸、估计角度、能量增益与触发标志），在投影前过滤低长宽比/竖向孤立干扰，确保调用方每页至多估角一次且恒等分支（`|angle| < 0.8°`）返回原图零重采样。
2. **物理前检双极性 Retinex 光照恢复**：在 OCR 检测*之前*直接基于原始像素观测局部背景梯度、阴影动态范围与前景双峰性判定是否需要光照恢复；构造局部高分位上包络 $U(x,y)$ 与低分位下包络 $L(x,y)$，分别提取暗字证据 $U - I$ 与亮字（反白）证据 $I - L$，保护暗底白字反白横幅、空白常量区、高饱和印章与连续色调插图；对干净平整页严格保持恒等 $F(I)=I$。
3. **`DBNet` 原始概率图弧长条带展开与严格可逆守卫**：直接消费 `PP-OCRv6_det` ONNX 推理输出的 `[1, 1, H, W]` 原始浮点概率图（单次 Det 复用），对每个连通文本分量提取中心线并按弧长 $s \in [0, L]$ 参数化 $c(s)$ 与单位法向 $n(s)$。直线行零开销走原四点裁剪；仅当存在稳定曲率证据且同时满足局部雅可比严格为正 $|\kappa(s)| w(s) \le 1 - \epsilon_J$、全局法线段零自交、以及相邻连通分量碰撞低于安全阈值时，沿 $F(s, t) = c(s) + t n(s)$ 向量化双线性重采样为 `[3, 48, W_dyn]` 动态宽度识别条带，并保留浮点逆映射将密集边界点精准还原至原图 `[0, 1000]` `polygon` 与 `bbox`。同时提供二维位移场 Banach 压缩守卫 `verify_displacement_contraction`，以 $\sup_x \|\nabla u(x)\|_2 \le \rho < 1$ 拒绝保面积极端剪切（如 $\det J = 1$ 但 $\operatorname{diag}(100, 0.01)$）。

## User Stories

1. 作为 OCR 引擎开发者，我希望干净无阴影无弯曲的正常扫描页在经过光照与弯曲算子时触发恒等分支直接返回原像素，避免零角度插值、空白底噪放大或无谓 CPU 开销。
2. 作为上传暗影拍摄件或带深色反白表头 PPT 的用户，我希望系统在检测前即基于物理背景梯度自动均衡阴影区域，同时完整保留深底白字反白栏与彩色红章，不再受首轮 OCR 幸存者置信度偏差制约。
3. 作为上传书页弯曲或折叠扫描件的用户，我希望弯曲文本行沿其真实中心线弧长展开成平直条带送入 `PP-OCRv6_rec`，避免被矩形外框裁切首尾或混入邻行杂字，并且证据高亮多边形精准贴合原图弯曲文字位置。
4. 作为平台安全与鲁棒性审计者，我希望任何几何展开或位移场算子都带有严格数学可逆性与防折叠守卫，一旦曲率过大或法线交叉立即安全回退至标准边界框裁剪，绝不产生撕裂、折叠或错位坐标。

## Implementation Decisions

1. **统一 $\pi$-周期歪斜探针（`app/utils/image_ops.py`）**：
   - 新增不可变数据结构 `SkewProbeResult(angle_deg: float, needs_deskew: bool, gain_ratio: float, transposed_size: tuple[int, int])` 与函数 `probe_pil_skew_geometry(image, *, max_angle=15.0, angle_threshold=0.8, min_gain_ratio=1.05, max_probe_side=512) -> SkewProbeResult`。
   - 保留 `estimate_pil_skew_angle` 兼容调用签名并将默认 `max_angle` 提升至 `15.0`，内部委托 `probe_pil_skew_geometry`。
   - 在计算水平投影能量前，对二值墨迹连通/形态学掩码抑制强竖向长条与超大块状图/印章噪声，避免垂直元素劫持主文字行方向；当 `not needs_deskew` 时 `angle_deg == 0.0`。
2. **物理前检双极性 Retinex（`app/utils/ocr_signal_ribbon.py`）**：
   - **前检观测函数 `probe_illumination_degradation(rgb_arr: np.ndarray) -> IlluminationProbe`**：
     - 将图像划分为 $8 \times 8$ 粗网格，计算各网格局部 90 分位背景亮度 $B_{90}$ 与 10 分位暗部亮度 $B_{10}$；
     - 统计跨网格背景跨度 $\Delta B = \max(B_{90}) - \min(B_{90})$、相邻网格最大背景梯度 $\|\nabla B_{90}\|_{\max}$ 与全局阴影区占比（低于全局顶背景 75% 的网格比例）；
     - 仅当存在显著非均匀光照或低对比度阴影证据（如 $\Delta B \ge 32$ 且平滑局部背景梯度显著，或暗阴影区存在可辨文本前景）时返回 `needs_retinex=True`；均匀白底或均匀暗底页面返回 `needs_retinex=False`。
   - **双极性包络恢复函数 `enhance_dual_polarity_retinex(image_bytes_or_arr, *, probe=None)`**：
     - 若 `probe` 判定 `not needs_retinex`，**直接原样返回输入对象（`is` 同引用或逐字节相等，零重编码）**；
     - 在降采样尺度计算平滑上包络 $U(x, y)$（形态学最大滤波 + 盒状平滑，回插原尺寸）与下包络 $L(x, y)$（形态学最小滤波 + 盒状平滑），局部动态范围 $R(x, y) = U(x, y) - L(x, y)$；
     - 构造双极性归一化对比通道：
       $$E_{\text{dark}} = \operatorname{clip}\left(\frac{U - I}{\max(R, \epsilon_0)}, 0, 1\right),\qquad E_{\text{light}} = \operatorname{clip}\left(\frac{I - L}{\max(R, \epsilon_0)}, 0, 1\right)$$
     - 局部极性判定与保护掩码：
       - **常量区保护**：$R(x, y) < \tau_{\text{const}}$（如 `14.0`）的空白或平坦区域权重置 `0`，严格保持原像素不放大底噪；
       - **高饱和印章与彩色插图保护**：在低饱和灰度通道或基于色度 $C = \max(R, G, B) - \min(R, G, B)$ 保护高色度红章与连续色调照片块，不破坏原色信息；
       - **反白区域保护**：对局部背景中位数偏暗且前景表现为显著亮峰（$I - L$ 主导）的反白横幅/深底 PPT 块，基于 $E_{\text{light}}$ 保持高对比白字或温和增强，避免单极性 `I / U` 除法将反白文字抹平；
       - 其余暗字阴影区由 $1 - E_{\text{dark}}$ 平滑均衡为清晰白底黑字，输出高对比 RGB 图像。
3. **`DBNet` 原始概率图弧长条带展开与严格数学守卫（`app/utils/ocr_signal_ribbon.py`）**：
   - **Banach 压缩位移场守卫 `verify_displacement_contraction(grad_u: np.ndarray, *, rho_max: float = 0.45) -> bool`**：
     - 对给定 $2 \times 2$ 雅可比位移梯度场 $\nabla u(x)$ 逐点计算谱范数（最大奇异值）$\|\nabla u(x)\|_2$，强制要求 $\sup_x \|\nabla u(x)\|_2 \le \rho_{\max} < 1$ 且有限。该充分条件同时保证凸域全局单射与双 Lipschitz 稳定逆：
       $$(1 - \rho)\|x - y\| \le \|F(x) - F(y)\| \le (1 + \rho)\|x - y\|$$
       显式拦截 $\det J = 1$ 的极端保面积拉伸反例（如 $J = \operatorname{diag}(100, 0.01)$ 对应 $\nabla u = \operatorname{diag}(99, -0.99)$，$\|\nabla u\|_2 = 99 \gg \rho_{\max}$）。
   - **原始 `PP-OCRv6_det` 概率图推理辅助 `run_dbnet_probability_map(det_session, rgb_arr, *, max_side_len=2000)`**：
     - 按 `PP-OCRv6_det` 标准预处理（32 对齐、RGB/BGR 均值方差归一化）直接调用 ONNX Runtime `det_session.run(...)`，返回 `(prob_map: np.ndarray[H, W], scale_x: float, scale_y: float)`，避免重复跑 Det。
   - **连通分量中心线提取与弧长条带展开 `extract_text_ribbons_from_prob_map(prob_map, rgb_arr, *, scale_x=1.0, scale_y=1.0, unclip_ratio=1.6, curve_ratio_thresh=0.12, min_jacobian=0.15, max_rec_width=1024)`**：
     - 对 $P \ge \tau_{\text{bin}}$（`0.3`）执行纯 NumPy/BFS 连通域标记，过滤面积过小或平均概率 $< \tau_{\text{box}}$（`0.5`）的噪声分量；
     - 对每个分量先求主轴投影坐标系 $(u, v)$：沿主轴 $u$ 采样 $K$ 个等距切片的加权中点 $(x_k, y_k)$ 与局部半厚 $r_k$，做 Savitzky-Golay / 加权移动平滑得到光滑中心线 $c(s)$（按累计欧氏弧长 $s \in [0, L]$ 重参数化，计算单位切向 $c'(s)$、单位法向 $n(s)$ 与离散有符号曲率 $\kappa(s)$），半宽 $w(s) = \text{unclip\_ratio} \cdot r(s)$；
     - 测量中心线相对首尾弦的最大法向偏移 $\delta_{\max}$ 与归一化曲率比 $\gamma = \delta_{\max} / \max(2\bar{w}, 1.0)$：
       - **直线恒等快速分支（$\gamma < \tau_{\text{curve}}$）**：保持标准最小外接 4 点透视裁剪（`is_curved=False`），绝不对直线行做曲线重采样；
       - **弯曲弧长展开分支（$\gamma \ge \tau_{\text{curve}}$）**：依次执行三项硬数学守卫：
         1. **局部雅可比正性守卫**：对所有采样点 $s_k$ 校验 $|\kappa(s_k)| w(s_k) \le 1 - \epsilon_J$（$\epsilon_J = 0.15$），确保 $\det J(s, t) = 1 - \kappa(s) t \ge \epsilon_J > 0$；
         2. **全局法线无自交守卫**：构造沿 $s_0 < s_1 < \dots < s_M$ 的相邻切片四边形，校验每个微元四边形有向面积严格为正且非相邻法线段 $[c(s_i) - w n(s_i), c(s_i) + w n(s_i)]$ 零相交；
         3. **邻行碰撞守卫**：将采样网格坐标映射回概率图域，校验条带落入其他独立连通分量掩码的比例 $< 0.15$；
         - 任一守卫失败则自动回退标准 4 点多边形裁剪并标记 `ribbon_fallback_reason`；
         - 全部守卫通过则构造采样网格 $F(s_j, t_i) = c(s_j) + t_i n(s_j)$（$H_{\text{rec}} = 48$，$W_{\text{dyn}} = \operatorname{clamp}(\lceil 48 \cdot L / (2\bar{w}) \rceil, 32, W_{\max})$），通过向量化双线性插值从原图 `rgb_arr` 采样 `[48, W_dyn, 3]` 识别条带（支持直接送入 `PP-OCRv6_rec` `[1, 3, 48, W_dyn]`），并生成由密集上下包络点构成的浮点逆映射多边形 `polygon_px` 与外接框 `bbox_px`。

### 删除与切换清单

| 退役对象 | 正式替代入口 | 生产、测试及外部调用方 | 唯一退出 PR | 删除验证 |
| --- | --- | --- | --- | --- |
| 纯新增通用信号/几何层能力（PR39 接管并退役 `local_ocr.py` 中的 `avg_conf < 0.72` 幸存者触发逻辑） | `app/utils/image_ops.py`（`probe_pil_skew_geometry`）与 `app/utils/ocr_signal_ribbon.py` | 本 PR 交付经独立单测与真实 `PP-OCRv6` ONNX 权重验证的纯算子，PR39 接入 `local_ocr.py` | PR38（接管清理在 PR39 完成） | `lint-imports` 确认 `app.utils` 零内部耦合；全部合成形变与恒等反例通过 |

## Testing Decisions

新增 `tests/unit/test_pr38_ocr_signal_ribbon.py`，采用**纯合成可控形变 + 真实本地 `PP-OCRv6_det_small.onnx` / `PP-OCRv6_rec_small.onnx` 推理**双层验证（严禁引入任何公开榜单图像或硬编码）：

1. **恒等不变量切面（$F(I) = I$）**：输入干净白底黑字合成页，验证 `probe_pil_skew_geometry` 返回 `needs_deskew=False, angle_deg=0.0`，`probe_illumination_degradation` 返回 `needs_retinex=False`，`enhance_dual_polarity_retinex` 返回完全未改动的原始对象引用/字节流，且直线文本行在 `extract_text_ribbons_from_prob_map` 中走 `is_curved=False` 快速路径。
2. **双极性 Retinex 物理反例切面**：① 合成带强对角阴影梯度（左亮 245 $\rightarrow$ 右暗 75）的文本页，验证前检正确触发且恢复后暗区对比度显著提升；② 合成带深蓝底白字反白横幅 + 空白边栏 + 红色印章的混合页，验证恢复后反白白字清晰保留（不被单极性除法吞没）、空白区标准差无噪声放大、红章高色度通道保持完好。
3. **几何守卫与雅可比反例切面**：① 验证 `verify_displacement_contraction` 拒绝 $\det J = 1$ 的极端保面积剪切 $J = \operatorname{diag}(100, 0.01)$ 与 $\rho > 0.45$ 的强形变，接受温和收缩场；② 合成高曲率自交螺旋/急弯掩码，验证 $|\kappa(s)| w(s) \ge 1 - \epsilon_J$ 或法线相交守卫正确拦截并安全回退，绝不崩溃或输出折叠条带；③ 合成紧密相邻双弯行验证邻行碰撞守卫生效。
4. **真实 ONNX `PP-OCRv6` 弯曲文本端到端切面**：生成可控正弦/圆弧弯曲合成文字图像（含中英文与数字编号），分别送入真实本地 `PP-OCRv6_det_small.onnx` 概率图 + 弧长条带展开 + `PP-OCRv6_rec_small.onnx` 动态宽度推理，与标准水平外接框裁剪对比，验证弧长条带展开恢复的字符准确率显著高于外接矩形裁剪，且逆映射 `polygon` 精确覆盖原图弯曲文字像素。

### 验收矩阵

| 编号 | 输入或操作 | 预期结果与禁止的副作用 | 复核证据 |
| --- | --- | --- | --- |
| PR38-AC01 | 干净平整白底页输入歪斜探针、光照前检与概率图检测 | `needs_deskew=False`、`needs_retinex=False`、Retinex 原样返回原像素零重编码、直线行走 `is_curved=False` 零曲线重采样 | `test_pr38_ocr_signal_ribbon.py` 输出 |
| PR38-AC02 | 强阴影梯度合成页、深底白字反白横幅页、带红章与大面积空白页 | 阴影区对比度显著恢复；反白文字保留不抹平；空白区无底噪放大；红章不被破坏；`12.5°` 合成倾斜页单次估角误差 $\le 0.5°$ | `test_pr38_ocr_signal_ribbon.py` 输出 |
| PR38-AC03 | 向雅可比/压缩守卫与条带提取器输入 $J=\operatorname{diag}(100,0.01)$、急弯自交掩码与紧邻双行掩码 | 极端保面积剪切被拒绝；曲率违例与法线交叉触发安全回退零崩溃；邻行污染率超阈触发拦截 | `test_pr38_ocr_signal_ribbon.py` 输出 |
| PR38-AC04 | 合成正弦/圆弧弯曲文字图经真实本地 `PP-OCRv6_det_small.onnx` 原始概率图 $\rightarrow$ 弧长展开 $\rightarrow$ `PP-OCRv6_rec_small.onnx` 动态宽度推理 | 输出合法 `[1,3,48,W_dyn]` 条带与有限置信度文本；识别准确度优于外接矩形裁剪；密集 `polygon` 准确贴合原图弯曲笔画 | `test_pr38_ocr_signal_ribbon.py` 真实 ONNX 推理输出 |
| PR38-AC05 | 运行 `ruff check`、`ruff format --check`、`lint-imports`、`deptry .`、`mypy app` 与 `test_architecture_constraints.py` | `app.utils` 零内部耦合、零 `openvino`/PyMuPDF、全部静态门禁退出码 `0` | 命令行汇总输出 |

## Out of Scope

- 在单张扫描图上无先验地求解整页高自由度 B-Spline / 薄板样条非刚性位移场（默认仅启用行级弧长展开，整页高阶非刚性场需后续独立留出验证）；
- 将上述算子接入 `LocalRapidOCRProvider` 版面分区与扫描表管线（由 PR39 完成端到端装配）；
- 专用数学公式序列化模型的引入与评估。

## Further Notes

- **坐标量化精度说明**：所有内部几何展开与逆映射均保留 `float64` / `float32` 浮点精度，仅在输出 `[0, 1000]` 归一化 `polygon`/`bbox` 时执行最终取整，量化误差严格控制在 $\pm 0.5 / 1000$ 相对页宽/高以内。
- **零数据库迁移与零新增依赖**：完全复用仓库已锁定的 `numpy`、`pillow`、`onnxruntime`、`rapidocr`。

---

## PR 证据表（复制到实际 PR）

- 目标分支与基线：`feat/pr34-39-post-audit-roadmap`（PR38 提交 `78546e5` -> 审计整改 `7db6139`，整分支减法收口 `8a106a5` / `ec31223`，独立审计模型 `Gemini Carbon (High)`：**APPROVE**，已闭环 4 P1）

| 编号及场景 | 实现位置 | 环境、入口与命令 | 实际结果及证据 | 状态 | 缺口、影响及复验 |
| --- | --- | --- | --- | --- | --- |
| PR38-AC01 | `app/utils/image_ops.py`（`probe_pil_skew_geometry`）、`app/utils/ocr_signal_ribbon.py`（`probe_illumination_degradation`、`enhance_dual_polarity_retinex`） | `.venv/bin/pytest -q --tb=short tests/unit/test_pr38_ocr_signal_ribbon.py`（`ec31223`） | 干净白底/均匀暗底页 `needs_deskew=False (0.0°)`、`needs_retinex=False`，Retinex 同引用 `is` 零重编码返回，直线行走 `is_curved=False` 零曲线重采样 | PASS | 无缺口 |
| PR38-AC02 | `app/utils/image_ops.py`、`app/utils/ocr_signal_ribbon.py` | `test_pr38_ocr_signal_ribbon.py`（`ec31223`） | `±12.5°`（含竖条/块状干扰）估角误差 `<= 0.5°`；阴影区对比度恢复；蓝底与 `chroma=0` 深灰底反白横幅保留；空白区无底噪放大；红章与连续色调照片完整保护 | PASS | 无缺口 |
| PR38-AC03 | `app/utils/ocr_signal_ribbon.py`（`verify_displacement_contraction`、`_check_micro_quads_positive`、`_check_simple_closed_polygon`） | `test_pr38_ocr_signal_ribbon.py` + `Gemini Carbon (High)` 独立反例（`ec31223`） | 闭式谱范数拦截 `J=diag(100,0.01)` 与纯剪切；`392°` 重叠螺旋与窄颈 Ω 精确回退 `normal_self_intersection`；紧邻双弯行触发 `neighbor_collision`；单遍 `O(HW)` 600 碎点耗时 `38.7ms`（`1984×1408` `120.4ms`） | PASS | 无缺口 |
| PR38-AC04 | `app/utils/ocr_signal_ribbon.py`（`run_dbnet_probability_map`、`extract_text_ribbons_from_prob_map`） | 真实本地 `PP-OCRv6_det_small.onnx` + `PP-OCRv6_rec_small.onnx` 端到端测试（`test_pr38_ocr_signal_ribbon.py`，`ec31223`） | 圆弧 `acc 1.000`（外接框 `0.417`）、正弦 `acc 0.957`（外接框 `0.087`）、`-59°` 上倾 `1.000`、`210°` 马蹄拱形 `1.000`、公章圆弧 `1.000`，密集多边形贴合原图笔画 | PASS | 无缺口 |
| PR38-AC05 | `app/utils/image_ops.py`、`app/utils/ocr_signal_ribbon.py` | 5 项静态门禁 + `test_architecture_constraints.py`（`ec31223`） | `app.utils` 零外部业务耦合，`lint-imports` 8/8、`mypy` 173 文件 0 错、`deptry`/`ruff` 全 `0`，零 `openvino`/PyMuPDF/数据集硬编码 | PASS | 无缺口 |

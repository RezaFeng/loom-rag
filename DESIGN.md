---
name: 电网知识库服务控制台 (RAG-Pro Console)
description: 对标电网平台规范的亮色企业级知识库管理与调测后台设计系统
colors:
  canvas: "#FFFFFF"
  rail-bg: "#F5F7FB"
  surface-subtle: "#F7F9FD"
  kpi-bg: "#FAFCFF"
  stage-bg: "#EEF1F6"
  ink-primary: "#192A42"
  ink-body: "#1D2939"
  ink-secondary: "#475467"
  ink-muted: "#65758C"
  ink-placeholder: "#8594A8"
  brand-accent: "#2264E5"
  brand-accent-hover: "#1B56CC"
  brand-soft: "#EAF1FF"
  nav-active-bg: "#E6EEFE"
  border-default: "#E3EAF3"
  border-control: "#DCE4F0"
  border-row: "#EDF2F8"
  semantic-success: "#0F8A5F"
  semantic-warning: "#B45309"
  semantic-danger: "#C81E1E"
  semantic-violet: "#7050D8"
typography:
  page-title:
    fontFamily: "PingFang SC, Hiragino Sans GB, Microsoft YaHei, Noto Sans CJK SC, system-ui, sans-serif"
    fontSize: "22px"
    fontWeight: 600
    lineHeight: 1.36
  section-title:
    fontFamily: "PingFang SC, Hiragino Sans GB, Microsoft YaHei, Noto Sans CJK SC, system-ui, sans-serif"
    fontSize: "16px"
    fontWeight: 600
    lineHeight: 1.5
  body:
    fontFamily: "PingFang SC, Hiragino Sans GB, Microsoft YaHei, Noto Sans CJK SC, system-ui, sans-serif"
    fontSize: "14px"
    fontWeight: 400
    lineHeight: 1.65
  label:
    fontFamily: "PingFang SC, Hiragino Sans GB, Microsoft YaHei, Noto Sans CJK SC, system-ui, sans-serif"
    fontSize: "12px"
    fontWeight: 500
    lineHeight: 1.5
  code:
    fontFamily: "JetBrains Mono, Fira Code, ui-monospace, SFMono-Regular, monospace"
    fontSize: "13px"
    fontWeight: 400
    lineHeight: 1.6
rounded:
  sm: "6px"
  md: "8px"
  lg: "12px"
  pill: "9999px"
spacing:
  sm: "8px"
  md: "16px"
  lg: "24px"
  page-x: "36px"
  page-y: "28px"
components:
  button-primary:
    backgroundColor: "{colors.brand-accent}"
    textColor: "{colors.canvas}"
    rounded: "{rounded.md}"
    height: "36px"
    padding: "0 16px"
  button-secondary:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink-primary}"
    rounded: "{rounded.md}"
    height: "36px"
    padding: "0 14px"
  input-default:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink-primary}"
    rounded: "{rounded.md}"
    height: "36px"
    padding: "0 12px"
---

# Design System: 电网知识库服务控制台

## Overview

**Creative North Star: "电网精密工具台"**

界面以纯净白底与克制冷灰蓝层次为核心，去除一切无意义的装饰、重复标题与多租户冗余外壳，让业务管理员与研发工程师一眼看清文档状态、检索结果与服务健康度。设计语言严格遵循南网/国网电网平台规范（`电网智能体.pen`），以清晰的信息层级、舒适的 14px 中文基准字号与渐进式右侧诊断抽屉替代高噪音工程仪表盘。

**Key Characteristics:**
- 左侧 5 大平铺业务导航（`208px` 展开 / `60px` 收起）直达主工作区，取消冗余全局顶栏。
- 14px 基准正文与 36px 统一交互控件高度，彻底消除 10px–11px 眯眼小字。
- 一屏聚焦单一主任务，每张表格控制在 4–5 列并保障零横向裁切。
- 业务结论在前、白盒算子诊断收纳进右侧滑出抽屉（`AppDrawer`）。

## Colors

克制冷调中性色承载 90% 画面，仅用电网蓝承载主按钮、选中导航与当前标签页指示条；语义色只用于真实状态反馈。

### Primary
- **电网蓝 Brand Accent** (`#2264E5`)：主操作按钮、品牌标识、下划线 Tabs 激活条与焦点环。
- **深交互蓝 Hover Accent** (`#1B56CC`)：主按钮悬停态、选中菜单文字与行内主操作链接。
- **柔蓝底色 Soft Accent** (`#EAF1FF` / `#E6EEFE`)：左侧导航选中态、蓝色指标图标底色与文本选中高亮。

### Neutral
- **纯白工作区 Canvas** (`#FFFFFF`)：主工作区与表格主体底色。
- **侧栏底色 Rail** (`#F5F7FB`)：左侧业务导航栏背景。
- **表头与目录面 Subtle Surface** (`#F7F9FD`)：40px 表头、知识库目录面板与只读代码预览框。
- **指标卡底色 KPI Surface** (`#FAFCFF`)：顶部业务 KPI 指标卡背景。
- **深蓝墨主字 Primary Ink** (`#192A42`)：标题、表格主列与关键数值。
- **正文墨色 Body Ink** (`#1D2939` / `#475467`)：检索命中片段、条款正文与次要描述。
- **辅助灰字 Muted Ink** (`#65758C` / `#8594A8`)：表头文字、时间/页码辅信息与输入占位符。
- **发丝边框 Hairline Borders** (`#E3EAF3` / `#DCE4F0` / `#EDF2F8`)：卡片轮廓、控件描边与表格行分割线。

**The Plain-Chinese First Rule.** 主界面标题、导航、表头与状态胶囊全部使用自然中文业务词汇；原始英文枚举、算法参数与 JSON 仅允许出现在诊断抽屉与接口调试区。

## Typography

**Primary UI Sans:** `"PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans CJK SC", system-ui, sans-serif`，搭配 `JetBrains Mono` 仅用于标准文号、接口路径与代码载荷。

### Hierarchy
- **Page Title** (600, 22px / 30px, `text-wrap: balance`): 页面唯一主标题。
- **Section / Drawer Title** (600, 16px / 24px): 卡片区块与右侧抽屉标题。
- **Body & Primary Controls** (400–500, 14px / 22px; 长文 14px–15px / 26px–28px): 导航项、标签页、按钮、输入框、表格主内容与条款正文。
- **Metadata & Pills** (500–600, 12px–13px / 20px): 表头列名、24px 状态胶囊与辅助计数；数字统一启用 `tabular-nums`。

## Layout

- 采用 `左侧固定导航栏 (208px/60px) + 右侧自适应白底工作区 (max-w-1440px, px-9 py-7)` 两栏结构，无额外顶部全局面包屑栏。
- 知识库管理采用 `左目录 (25%) + 右文档表 (75%)` 结构；词库与标签、开放接入、系统监控均采用 `页面标题 → 14px 下划线 Tabs → 单一宽裕内容区` 纵向节律（`gap: 20px–24px`）。

## Elevation & Depth

以 1px 发丝边框（`#E3EAF3`）与淡灰蓝面层（`#F5F7FB` / `#F7F9FD` / `#FFFFFF`）表达层级，常规卡片零投影；仅下拉浮层与右侧抽屉使用轻柔冷色调阴影（`0 10px 28px rgba(25, 42, 66, 0.12)` / `-12px 0 32px rgba(25, 42, 66, 0.10)`）。

## Shapes

- 卡片与表格外框：`12px` 圆角。
- 按钮、输入框、下拉框与导航选中项：`8px` 圆角。
- 状态胶囊：`9999px` 全圆角（`h-6`）。

## Components

- **Buttons (`ActionButton`)**：`36px` 高、`14px` 字号、8px 圆角；主按钮 `#2264E5` 白字，次按钮白底 `#DCE4F0` 描边，聚焦态 `2px` 淡蓝环。
- **Inputs & Selects (`AppInput` / `AppSelect`)**：与按钮同高 `36px`、`14px` 字号，聚焦时边框转 `#2264E5`。
- **Underline Tabs (`UnderlineTabsList`)**：`40px` 高、`14px` 字号、`2px` `#2264E5` 滑移指示条，无厚重胶囊底块。
- **Data Tables**：`40px` `#F7F9FD` 表头、`60px` 行高、`#EDF2F8` 行分割线、悬停 `#F8FAFF`，列数控制在 4–5 列。
- **Slide-Over Drawer (`AppDrawer`)**：右侧滑出（`520px` / `640px`），承接上传文档、原文定位预览与底层诊断详情。

## Do's and Don'ts

### Do:
- **Do** 保持正文、表格主列、按钮与标签页字号不低于 `14px`。
- **Do** 在每个页面只保留 1 个主操作按钮，将低频或底层调试参数收纳至右侧抽屉或折叠区。
- **Do** 对状态、耗时、操作列使用 `whitespace-nowrap` 防止断行成窄竖条。

### Don't:
- **Don't** 在主界面暴露多租户选择器、数据库表名或 `DBSF / QuDAR / AIMD / ZSET` 等底层算法缩写。
- **Don't** 在单个页面内以 2×2 网格同时塞入 4 张高密度表格。
- **Don't** 在卡片标题上方添加 eyebrow 标签，或在圆角卡片单侧添加彩色竖条边框。

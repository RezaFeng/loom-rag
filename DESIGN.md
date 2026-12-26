---
name: 电网知识库服务控制台 (RAG-Pro Console)
description: 对标电网平台规范（nw-*）的亮色企业级知识库管理与白盒调测控制台工程级设计系统
colors:
  page-bg: "#F7F9FC"
  canvas: "#FFFFFF"
  rail-bg: "#F5F7FB"
  surface-subtle: "#F7F9FD"
  surface-hover: "#F8FAFF"
  surface-muted: "#F3F6FB"
  surface-readonly: "#F1F5F9"
  kpi-bg: "#FFFFFF"
  scrim: "rgba(16, 31, 69, 0.32)"
  nw-ink: "#192A42"
  nw-body: "#475467"
  nw-muted: "#65758C"
  nw-placeholder: "#8594A8"
  nw-accent: "#2264E5"
  nw-accent-hover: "#1B56CC"
  nw-accent-active: "#1745A3"
  nw-accent-disabled: "#A8C5F8"
  nw-focus-ring: "#2264E5"
  nw-line: "#E3EAF3"
  nw-soft: "#EAF1FF"
  nw-nav: "#101F45"
  nw-cyan: "#047E94"
  nw-violet: "#7050D8"
  nw-type-muted: "#56667D"
  nw-type-accent: "#1B56CC"
  nav-active-bg: "#E6EEFE"
  border-control: "#DCE4F0"
  border-control-hover: "#C5D2E6"
  border-row: "#EDF2F8"
  border-accent-soft: "#B9CDF7"
  switch-off-bg: "#CBD5E1"
  semantic-success-bg: "#E7F7F0"
  semantic-success-ink: "#0D7A53"
  semantic-success-border: "#CBEFD9"
  semantic-warning-bg: "#FFF4E5"
  semantic-warning-ink: "#B45309"
  semantic-warning-border: "#F5D0A9"
  semantic-danger-bg: "#FEECEC"
  semantic-danger-ink: "#C62828"
  semantic-danger-hover: "#B91C1C"
  semantic-danger-border: "#F5C2C2"
  semantic-violet-bg: "#F2EEFF"
  semantic-violet-ink: "#7050D8"
  semantic-violet-border: "#DDD6FE"
  file-pdf-bg: "#FEE2E2"
  file-pdf-ink: "#C62828"
  file-ofd-bg: "#EDE9FE"
  file-ofd-ink: "#6D28D9"
  file-xls-bg: "#DCFCE7"
  file-xls-ink: "#15803D"
  file-doc-bg: "#EAF1FF"
  file-doc-ink: "#1B56CC"
typography:
  section-heading:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "22px"
    fontWeight: 600
    lineHeight: 1.3
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  kpi-value:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "22px"
    fontWeight: 600
    lineHeight: 1.25
    letterSpacing: "-0.01em"
    color: "{colors.nw-ink}"
  dialog-title:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "16px"
    fontWeight: 600
    lineHeight: 1.4
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  card-title:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "15px"
    fontWeight: 600
    lineHeight: 1.45
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  nav-item:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "14px"
    fontWeight: 500
    lineHeight: 1.4
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  body:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "13px"
    fontWeight: 400
    lineHeight: 1.5
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  label:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "12px"
    fontWeight: 500
    lineHeight: 1.4
    letterSpacing: "0"
    color: "{colors.nw-muted}"
  badge:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "11px"
    fontWeight: 500
    lineHeight: 1.3
    letterSpacing: "0"
    color: "{colors.nw-ink}"
  badge-dense:
    fontFamily: "Noto Sans SC, PingFang SC, Microsoft YaHei, system-ui, sans-serif"
    fontSize: "10px"
    fontWeight: 500
    lineHeight: 1.2
    letterSpacing: "0"
    color: "{colors.nw-type-accent}"
  code:
    fontFamily: "JetBrains Mono, ui-monospace, SFMono-Regular, monospace"
    fontSize: "12px"
    fontWeight: 400
    lineHeight: 1.55
    letterSpacing: "0"
    color: "{colors.nw-ink}"
rounded:
  checkbox: "4px"
  badge: "6px"
  control: "8px"
  card: "10px"
  dialog: "12px"
  full: "9999px"
spacing:
  base: "4px"
  scale: [4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24]
  sidebar-collapsed: "48px"
  sidebar-expanded: "200px"
  tree-pane: "272px"
  topbar-height: "52px"
  tabsbar-height: "42px"
  page-padding-y: "20px"
  page-padding-x: "24px"
  section-gap: "16px"
  card-grid-gap: "14px"
  card-padding: "16px 18px"
  card-padding-lg: "18px 20px"
  table-head-height: "40px"
  table-row-height: "62px"
  table-row-compact: "44px"
  overlay-header-height: "54px"
  overlay-footer-height: "60px"
  overlay-padding: "20px 22px"
  form-field-gap: "16px"
  form-label-gap: "6px"
  control-height-sm: "32px"
  control-height-md: "36px"
zIndex:
  base: 0
  stickyHeader: 10
  chrome: 20
  popover: 30
  scrim: 40
  overlay: 50
  toast: 60
motion:
  provider: "@animate-ui/react/provider"
  tempo: 0.75
  checkAnimation: "pop"
  reducedMotionDefault: "user"
  cloudDesktopMode: "enabled"
  allowBackdropBlur: false
  allow3DPerspective: false
  allowStagger: false
  allowLoopWithoutVisibilityCheck: false
---

# Design System: 电网知识库服务控制台

## 1. Overview & 信息架构

**Creative North Star: "电网精密工具台"**

本规范完整对齐 `知识库.pen`（6 个业务分区、23 张 `1440×900` 原型页）与 `电网智能体.pen` 的 `nw-*` 色彩版式体系，并针对**离线内网云桌面（VDI / 瘦客户机 / 远程桌面协议）**锁定动效与组件工程标准。

### 一级导航与 23 屏原型清单

| 一级导航 | Lucide 图标 | 原型分区与页面（`1440×900`） |
| --- | --- | --- |
| **首页** | `house` | `00.01` 知识库总览、`00.02` 新建知识库弹窗 |
| **知识库** | `folder-tree` | `01.01` 文档列表（收起态）、`01.02` 文档列表（展开态）、`01.03` 上传文档抽屉、`01.04` 原文与解析对照（只读核验）、`01.05` 库配置、`01.06` 目录管理弹窗、`01.07` 编辑文档标签弹窗 |
| **检索测试** | `search` | `02.01` 召回诊断（含 9 步中文检索过程）、`02.03` 方案对比抽屉（原 `02.02` 智能问答已下线并由上游智能体平台承担） |
| **本体知识** | `network` | `03.01` 本体图谱、`03.02` 规则审核、`03.03` 新建本体关系抽屉、`03.04` 词库与标签、`03.05` 标准版本、`03.06` 登记替代关系弹窗、`03.07` 编辑标准标签弹窗 |
| **开放接入** | `plug` | `04.01` MCP 工具调测、`04.02` API 密钥管理抽屉 |
| **系统监控** | `activity` | `05.01` 引擎与流控、`05.02` 服务异常自动降级策略抽屉 |

> **与 [PRODUCT.md](PRODUCT.md) 五大业务模块的映射关系**：`PRODUCT.md` 定义的五个业务模块依次对应本控制台导航路由（见 `web/src/App.tsx` `VALID_NAV_SECTIONS` 与 `web/src/components/layout/AppShell.tsx` `NAV_ITEMS`）：`知识库管理` → `kb`（`01 知识库`）、`检索测试` → `retrieval`（`02 检索测试`）、`词库与标签` → `ontology`（`03 本体知识`，其中 `03.04 词库与标签`、`03.07 编辑标准标签` 承载词库与标签治理，并与 `03.01`–`03.03`/`03.05`–`03.06` 领域本体与标准血缘同屏收口）、`开放接入` → `integrations`（`04 开放接入`）、`系统监控` → `monitor`（`05 系统监控`），另配 `home`（`00 首页`）作为知识库总览入口；控制台不内置聊天问答模块。

**不可违反的全局原则：**
1. **组件只能引用现成库**：严禁手写基础控件、下拉定位、弹窗焦点陷阱、标签页切换器或动效原语，一律基于 shadcn/ui（Base UI）+ `@animate-ui/react` + `lucide-react` 组合。
2. **动效严格遵循 Animate UI / Base UI 与云桌面性能预算**：关闭大面积模糊与 3D 透视，仅合成层 `transform` + `opacity`，全局 `tempo={0.75}`。
3. **侧栏展开/收起按钮固定在头像上方**（`NavBottom` 首项），严禁放入顶部栏。
4. **全面自然中文优先**：除 `04 开放接入` 的 MCP 工具名与 JSON 载荷外，全站（含白盒检索过程与系统监控）统一使用自然中文业务词汇。

---

## 2. Colors & State Matrix（颜色与交互态规范）

冷灰蓝中性色承载 90% 画面，仅用电网蓝（`nw-accent`）承载主操作、当前选中态与焦点；语义色严格用于真实状态反馈。

### 2.1 基础令牌（对齐 `nw-*` 变量）

| Token | Hex / Value | 用途 |
| --- | --- | --- |
| `--color-page-bg` | `#F7F9FC` | 页面主背景底色 |
| `--color-canvas` | `#FFFFFF` | 卡片、表格、弹窗、抽屉、顶栏纯白底色 |
| `--color-rail-bg` | `#F5F7FB` | 左侧导航栏底色 |
| `--color-surface-subtle` | `#F7F9FD` | 表头、目录树面板、内嵌浅底区块 |
| `--color-surface-hover` | `#F8FAFF` | 表格行、列表项悬停/高亮底色 |
| `--color-surface-muted` | `#F3F6FB` | 分段切换底槽、中性按钮/徽章底色 |
| `--color-surface-readonly` | `#F1F5F9` | 只读继承标签、禁用输入框底色 |
| `--color-scrim` | `rgba(16, 31, 69, 0.32)` | 弹窗/抽屉纯色遮罩（**云桌面严禁叠 `backdrop-blur`**） |
| `--color-nw-ink` | `#192A42` | 主标题、正文重点、表格主列、关键数值 |
| `--color-nw-body` | `#475467` | 次级正文、表格说明列 |
| `--color-nw-muted` | `#65758C` | 表头文字、时间戳、次级图标、辅助说明 |
| `--color-nw-placeholder` | `#8594A8` | 输入框占位符文字 |
| `--color-nw-type-muted` | `#56667D` | 侧栏未激活图标、中性行内操作 |
| `--color-nw-accent` | `#2264E5` | 主按钮、品牌底色、选中态、下划线指示条、聚焦环 |
| `--color-nw-type-accent` | `#1B56CC` | 蓝底标签文字、行内主链接、主按钮 Hover |
| `--color-nw-soft` | `#EAF1FF` | 蓝色标签底色、头像底色 |
| `--color-nav-active-bg` | `#E6EEFE` | 左侧导航激活项底色 |
| `--color-nw-line` | `#E3EAF3` | 卡片外框、顶栏/侧栏/表头分割线 |
| `--color-border-control` | `#DCE4F0` | 按钮、输入框、下拉框、弹窗边框 |
| `--color-border-control-hover` | `#C5D2E6` | 次按钮与输入控件 Hover 边框 |
| `--color-border-row` | `#EDF2F8` | 表格行分割线 |
| `--color-border-accent-soft` | `#B9CDF7` | 蓝色可删标签、选中结果卡边框 |
| `--color-switch-off-bg` | `#CBD5E1` | Switch 关闭态轨道底色 |
| `--color-nw-cyan` | `#047E94` | 图谱/检索语义辅助色 |
| `--color-nw-violet` | `#7050D8` | 本体与规则语义辅助色 |

### 2.2 控件交互态矩阵

| 控件 / 变体 | Default | Hover（仅精细指针） | Active / Pressed | Focus-Visible | Disabled |
| --- | --- | --- | --- | --- | --- |
| **Primary Button** | bg `#2264E5` / text `#FFFFFF` / border `#2264E5` | bg `#1B56CC` / border `#1B56CC` | bg `#1745A3` + `scale(0.97)` | `2px solid #2264E5` offset `2px` | bg `#A8C5F8` / border `#A8C5F8` / opacity `0.65` |
| **Outline Button** | bg `#FFFFFF` / text `#192A42` / border `#DCE4F0` | bg `#F7F9FD` / border `#C5D2E6` | bg `#EEF2F7` + `scale(0.97)` | `2px solid #2264E5` offset `2px` | bg `#F1F5F9` / text `#8594A8` / border `#E3EAF3` |
| **Ghost Button / Nav** | bg `transparent` / text `#56667D` | bg `#F3F6FB` / text `#192A42` | bg `#E6EEFE` / text `#1B56CC` | `2px solid #2264E5` offset `1px` | text `#8594A8` / opacity `0.5` |
| **Danger Text / Button** | text `#C62828` / bg `transparent`（实心则 `#C62828` 白字） | bg `#FEECEC`（实心则 `#B91C1C`） | bg `#FECACA` + `scale(0.97)` | `2px solid #C62828` offset `2px` | opacity `0.5` |
| **Input / Select** | bg `#FFFFFF` / text `#192A42` / border `#DCE4F0` | border `#C5D2E6` | — | border `#2264E5` + `0 0 0 2px #EAF1FF` | bg `#F1F5F9` / text `#8594A8` / border `#E3EAF3` |
| **Input Error** | border `#C62828` / bg `#FFFFFF` | border `#B91C1C` | — | border `#C62828` + `0 0 0 2px #FEECEC` | — |
| **Switch** | Off `#CBD5E1` / On `#2264E5` / 滑块 `#FFFFFF` | 亮度微调（不变形） | 滑块随 `spring.thumb` 过渡 | `2px solid #2264E5` offset `2px` | opacity `0.5` |
| **Table Row** | bg `#FFFFFF` | bg `#F8FAFF` | bg `#EAF1FF`（选中行） | inset `2px #2264E5` | — |

### 2.3 语义色与文件格式图标色

| 类别 | 背景色 | 文字/图标色 | 描边色 | 适用场景 |
| --- | --- | --- | --- | --- |
| **成功 / 正常 / 现行** | `#E7F7F0` | `#0D7A53` | `#CBEFD9` | 已就绪、已发布、现行有效、通过预检、正常 |
| **警告 / 修订 / 试探** | `#FFF4E5` | `#B45309` | `#F5D0A9` | 解析中、有修订、局部修改单、试探恢复中 |
| **危险 / 拦截 / 加密** | `#FEECEC` | `#C62828` | `#F5C2C2` | 文件已加密、冲突拦截、删除标签、吊销密钥 |
| **本体 / 规则** | `#F2EEFF` | `#7050D8` | `#DDD6FE` | 已开启本体规则、断言已核对、图谱分类 |
| **信息 / 专属标签** | `#EAF1FF` | `#1B56CC` | `#B9CDF7` | 文档专属业务标签、筛选选中态 |
| **中性 / 归档 / 继承** | `#F1F5F9` | `#56667D` | `#DCE4F0` | 已归档、已废止、目录继承只读标签 |
| **PDF 图标** | `#FEE2E2` | `#C62828` | — | 文档列表 / 弹窗摘要中的 PDF 标识块 |
| **OFD 图标** | `#EDE9FE` | `#6D28D9` | — | OFD 电子签章文件标识块 |
| **XLS / XLSX 图标** | `#DCFCE7` | `#15803D` | — | 表格与台账文件标识块 |
| **DOC / DOCX 图标** | `#EAF1FF` | `#1B56CC` | — | Word 文档标识块 |

### 2.4 对比度底线
- 正文、按钮、表头、表单标签与占位提示必须满足 WCAG AA（文字对比度 ≥ `4.5:1`，大字号 `≥ 18px` 与图标 ≥ `3:1`）。
- 禁止在彩色背景上使用纯中性灰作为次要文字，必须基于该色相加深。

---

## 3. Typography（字体与排版规范）

### 3.1 离线字体栈（零外网 CDN）
- **UI 无衬线**：`"Noto Sans SC", "PingFang SC", "Microsoft YaHei", system-ui, sans-serif`
- **等宽字体**：`"JetBrains Mono", ui-monospace, SFMono-Regular, monospace`（**仅限**标准文号、接口路径、密钥前缀与 JSON 代码块；严禁把等宽体用于中文标题或普通表格文案）。

### 3.2 8 级完整字阶表

| 角色 | 字号 | 字重 | 行高 | 字距 | 字体族 | 默认颜色 Token | 适用位置 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **Section Heading** | `22px` | `600` | `1.3` | `0` | Sans | `nw-ink` | 分区总标题、页面唯一主标题 |
| **KPI Value** | `22px` | `600` | `1.25` | `-0.01em` | Sans (`tabular-nums`) | `nw-ink` | 首页/词库 KPI 大数值 |
| **Dialog / Sheet Title** | `16px` | `600` | `1.4` | `0` | Sans | `nw-ink` | 弹窗与抽屉标题 |
| **Card / Block Title** | `15px` | `600` | `1.45` | `0` | Sans | `nw-ink` | 卡片、知识库标题、区块标题 |
| **Nav Item** | `14px` | `400` / `600`（激活） | `1.4` | `0` | Sans | `nw-ink` / `nw-accent` | 展开侧栏菜单项、面包屑当前页 |
| **Body & Controls** | `13px` | `400` / `500`（主按钮） | `1.5` | `0` | Sans | `nw-ink` | 按钮、输入框、下拉框、表格主列、正文 |
| **Label & Table Head** | `12px` | `500`（表头 `600`） | `1.4` | `0` | Sans | `nw-muted` | 表头列名、表单辅助提示、筛选选项 |
| **Badge / Pill** | `11px` | `500` | `1.3` | `0` | Sans | 语义文字色 | 状态标签、业务标签（表格副行密集标签可 `10px`） |
| **Code / Mono** | `12px` | `400` | `1.55` | `0` | Mono (`tabular-nums`) | `nw-ink` | 标准文号、API 端点、密钥前缀、JSON 载荷 |

### 3.3 排版纪律
- **数字对齐**：KPI、表格数值、页码、耗时、进度百分比统一加 `tabular-nums`。
- **防止折行塌陷**：表格的状态列、耗时列、日期列、操作列强制 `whitespace-nowrap shrink-0`。
- **超长截断**：文件名单行超出时使用 `truncate` 并通过 `Tooltip` 展示全名。
- **行宽控制**：长篇中文条款/回答正文限制 `65ch–75ch`，数据表允许宽表铺开。

---

## 4. Spacing, Dimensions & Z-Index（间隔与尺寸规范）

### 4.1 基础步进
所有内外边距与间距取自 `4px` 体系：`4 / 6 / 8 / 10 / 12 / 14 / 16 / 18 / 20 / 22 / 24px`。

### 4.2 页面与容器精确尺寸表

| 结构 / 容器 | 关键尺寸 | 内边距 (`padding`) | 内部间距 (`gap`) | 圆角 |
| --- | --- | --- | --- | --- |
| **Sidebar（收起态）** | 宽 `48px` | `12px 0` | 图标组 `4px` / 顶部 `16px` / 底部 `10px` | 图标项 `8px` |
| **Sidebar（展开态）** | 宽 `200px` | `12px 10px` | 菜单项 `4px` / 图标与字 `10px` | 菜单项 `8px` |
| **AppTopBar** | 高 `52px` | `0 20px` | 左侧 `10px` / 右侧 `8px` | 无（底边框 `1px #E3EAF3`） |
| **TabsBar** | 高 `42px` | `0 20px` | 标签间 `24px` | 底部指示条 `2px` 高 |
| **PageBody** | 自适应（建议 `1280px–1600px`） | `20px 24px` | 区块间 `16px`（首页 `14px–18px`） | — |
| **目录树面板 (`TreePane`)** | 宽 `272px` | `14px 12px` | 行高 `34px` / 层级缩进 `16px` | 节点选中 `8px` |
| **普通卡片 / KPI 卡** | 自适应 | `16px 18px`（知识库卡 `18px 20px`） | 网格间 `14px` / 卡内 `10px–14px` | `10px` |
| **数据表格 (`Table`)** | 表头 `40px` / 标准行 `62px` / 紧凑行 `44px` | 单元格 `0 16px`（紧凑 `0 12px`） | 操作链接间 `10px–12px` | 外框 `12px`（紧凑 `10px`） |
| **顶栏/工具条控件** | 高 `32px` | 按钮 `0 12px` / 下拉 `0 10px` | 图文间距 `6px` | `8px` |
| **表单控件 (`Input`/`Select`)** | 高 `36px` | `0 12px` | 标签到控件 `6px` / 字段间 `16px` | `8px` |
| **Dialog（居中弹窗）** | 宽 `460px` / `500px` / `520px` | 头 `54px` (`0 22px`)、体 `20px 22px`、底 `60px` (`0 22px`) | 表单字段 `16px` / 底栏按钮 `8px` | `12px` |
| **Sheet（右侧抽屉）** | 宽 `520px` / `580px` / `760px`，高 `100vh` | 同 Dialog | 同 Dialog | `0`（左边框 `1px #DCE4F0`） |
| **Badge / Tag** | 高 `22px`（可删/可勾 `24px`，表格副行 `18px`） | `0 8px`（带图标 `0 6px`） | 图标与字 `4px` | **`6px`** |
| **File Ext 图标块** | `34px × 34px`（弹窗摘要 `32px × 32px`） | — | 与文件名 `12px` | `8px`（摘要 `6px`） |

### 4.3 图标尺寸阶梯（统一 Lucide，`strokeWidth={1.75}`）
- `16px`：侧栏一级导航、弹窗/抽屉关闭 `x`、折叠展开按钮 `panel-left-open/close`、快捷入口图标。
- `14px`：按钮前缀图标、Select 下拉 `chevrons-up-down`、搜索 `search`、目录树文件夹。
- `13px`：面包屑分隔 `chevron-right`、复制按钮 `copy`。
- `11px`：目录编辑 `pencil`、标签勾选 `check`。
- `10px`：可删业务标签 `x`。

### 4.4 Z-Index 层级表
| 层级名称 | 值 | 元素 |
| --- | --- | --- |
| `base` | `0` | 普通文档流内容、卡片、表格 |
| `stickyHeader` | `10` | 表格吸顶表头、固定筛选栏 |
| `chrome` | `20` | `Sidebar`、`AppTopBar`、`TabsBar` |
| `popover` | `30` | `Select` 下拉、`Popover`、`TagPicker` 浮层、`Tooltip` |
| `scrim` | `40` | `Dialog` / `Sheet` 遮罩层 |
| `overlay` | `50` | `Dialog` / `Sheet` 面板内容 |
| `toast` | `60` | 全局轻量通知 `Toast` |

---

## 5. Standard Ready-Made Component Inventory（现成组件强制引用规范）

**工程铁律：所有基础控件、浮层、导航、反馈与表格原语必须直接引用现成库，严禁自造。**
- 交互原语：`@base-ui/react`（通过 shadcn/ui Base UI 模板 + `@animate-ui/cli` 接入 `@animate-ui/react/primitives/base-ui/*`）。
- 动效与实用组件：`@animate-ui/react/primitives/*`、`@animate-ui/react/utils/motion`。
- 图标：`lucide-react`（严禁使用 Unicode 字符或 emoji 充当图标）。
- 业务表格：`@tanstack/react-table` + shadcn `Table`。

### 5.1 现成组件引用与规格矩阵

| 界面组件 | 必须引用的现成原语 / 包路径 | 规格与约束 |
| --- | --- | --- |
| **Button** | `@animate-ui/react/primitives/buttons/button` + shadcn `Button` | 5 种变体（`primary` / `outline` / `ghost` / `danger` / `link`），顶栏/弹窗 `h-8 (32px)`、表单 `h-9 (36px)`，圆角 `8px`，按压走 `spring.press` |
| **Input / SearchInput** | shadcn `Input`（Base UI `Field`） | 高 `36px`（工具条检索 `32px`），圆角 `8px`，占位符 `#8594A8`，支持错误态与清空按钮 |
| **Select** | `@animate-ui/react/primitives/base-ui/select` | 高 `36px`（顶栏切库 `32px`），右侧 Lucide `chevrons-up-down`，浮层原点 `var(--transform-origin)` |
| **Combobox / TagPicker** | `@animate-ui/react/primitives/base-ui/combobox` + `popover` + `Badge` | **禁止手写下拉定位**；目录继承标签只读灰底，专属标签蓝底带 Lucide `x`，搜索框支持创建新标签 |
| **Switch** | `@animate-ui/react/primitives/base-ui/switch` | `38×22px`，`9999px` 全圆角，滑块 `18×18px`；`render` 为 `<button>` 时须传 `nativeButton` |
| **Checkbox** | `@animate-ui/react/primitives/base-ui/checkbox` | `16×16px`，`4px` 圆角，选中态 `#2264E5` + Lucide `check`；**禁止缩放按压** |
| **Tabs** | `@animate-ui/react/primitives/tabs`（含 `TabsHighlight`） | `42px` 高下划线标签栏，`2px #2264E5` 滑移指示条，无厚重胶囊底块；严禁用手写 state 替换面板 |
| **Breadcrumb** | shadcn `Breadcrumb` | 顶栏左侧唯一导航组件，Lucide `chevron-right` 分隔；严禁自造 `[← 返回列表]` |
| **Pagination** | shadcn `Pagination` | 标准 `< 上一页 [1] 2 下一页 >`；左侧仅保留一处总数统计，禁止顶部重复统计徽章 |
| **Badge / Status Tag** | shadcn `Badge` | **统一 `6px` 圆角**（禁用 `9999px`），高 `22px–24px`，严格对应 2.3 语义色表 |
| **Dialog** | `@animate-ui/react/primitives/base-ui/dialog` | 居中 `460px–520px`，`12px` 圆角，遮罩 `rgba(16, 31, 69, 0.32)`，右上角 Lucide `x`，支持 Esc 关闭与焦点陷阱 |
| **Sheet / Drawer** | `@animate-ui/react/primitives/base-ui/dialog`（侧边定位）或 `drawer` | 右侧贴边 `520px / 580px / 760px`，无圆角，左边框 `1px #DCE4F0`，禁止自写 portal 与滚动锁 |
| **Tooltip** | `@animate-ui/react/primitives/tooltip` | 收起侧栏纯图标与长文件名必配；热切换（warm tooltip）零延迟直显 |
| **CodeBlock + CopyButton** | shadcn `CodeBlock` + `@animate-ui/react/primitives/buttons/copy` | 仅限 `04 开放接入` 等开发调测区；复制成功图标原位切换并配合 `role="status"` 播报 |
| **Progress** | `@animate-ui/react/primitives/base-ui/progress` | 解析进度条与队列并发条，高 `4px`，圆角 `9999px`；必须处理 `locale` 防 SSR/水合差异 |
| **Sidebar** | shadcn `Sidebar` + `Collapsible` | `48px` 收起 / `200px` 展开，展开/收起按钮固定在 `NavBottom` 头像上方 |
| **Table** | `@tanstack/react-table` + shadcn `Table` | 表头 `40px`、标准行 `62px`，4–6 列防挤压，空态与骨架屏加载态必配 |
| **Toast** | shadcn `Sonner` / `@base-ui/react/toast` | 右上或右下轻量反馈（保存成功、复制成功、拦截提示），支持手动关闭 |

### 5.2 Base UI + Animate UI 集成硬规则
1. **卸载控制**：`Portal` 外包裹 `AnimatePresence` 并传 `keepMounted`；`Select`/`Combobox`/`Menu` 需配合 `actionsRef` 处理首帧未画出即关闭时的卸载。
2. **保留库元素**：通过 Base UI 的 `render={<motion.div ... />}` 挂载动画，严禁破坏 `data-*` 状态属性、ARIA 语义与键盘导航。
3. **触发锚点**：所有锚定浮层（`Select`、`Popover`、`Tooltip`、`Menu`）统一设置 `transformOrigin: 'var(--transform-origin)'`。
4. **原生按钮契约**：`Checkbox`、`Radio`、`Switch` 的 `render` 为 `<button>` 时必须显式传 `nativeButton`。
5. **弹性布局安全**：部分 Base UI 原语末尾附带隐藏 `<span>`（如 `Progress`），父容器必须使用 `flex flex-col gap-*`，避免 `space-y-*` 产生多余间距。

---

## 6. Motion & Cloud Desktop Performance（动效规范与云桌面性能预算）

本产品运行于**离线内网云桌面（VDI / 瘦客户机 / 远程协议编码）**，动效目标是在不损失专业反馈的前提下，**最大限度降低每帧重绘面积（dirty rect）、CPU 合成压力与持续视频帧传输开销**。

### 6.1 全局底座与节奏
根应用必须统一包裹：
```tsx
import { AnimateUIProvider } from '@animate-ui/react/provider';
import { ReducedMotionConfig } from '@animate-ui/react/utils/motion';

<AnimateUIProvider tempo={0.75} checkAnimation="pop">
  <ReducedMotionConfig>{children}</ReducedMotionConfig>
</AnimateUIProvider>
```
- **统一 Token 来源**：所有组件必须通过 `useTempoTransition()` 或 `useMotionTokens()` 读取 `@animate-ui/react/utils/motion` 令牌，**禁止手写弹簧参数或魔数时长**。
- **`tempo={0.75}`**：将 Animate UI 原有节奏整体收紧 25%，高频操作落在 `90ms–165ms`，浮层/抽屉落在 `150ms–300ms`，干净利落、减少远程画面传输拖影。

### 6.2 云桌面性能硬约束（强制）
1. **禁用大面积模糊（`blur`）**：
   - 遮罩层严格使用纯色半透明 `rgba(16, 31, 69, 0.32)`，**严禁 `backdrop-filter: blur(...)`**。
   - 关闭 `Dialog`、`Sheet`、`Tabs`、`Disclosure` 的 `blur.surface` / `blur.panel` / `blur.disclosure`（设为 `none`），仅允许在 `16px` 小图标切换（`CopyButton`）处按需保留极轻模糊或直接纯透明缩放。
2. **禁用 3D 透视翻转**：
   - 覆盖 `Dialog` 默认的 `perspective(500px) rotateX(-20deg)`，改为纯 2D 居中微缩放 `scale(0.96) -> scale(1)` + `opacity: 0 -> 1`，避免瘦客户机软件光栅化锯齿与丢帧。
3. **仅动画合成层属性**：
   - 严格限定 `transform`（按压与持续运动优先写 `transform: 'scale(0.97)'` 字符串走 WAAPI）与 `opacity`。
   - 悬停态仅过渡颜色/边框/背景（`transition-colors` 或 `transition-[border-color,background-color]`），**严禁 `transition-all`**，严禁在常驻元素上滥用 `will-change`。
4. **禁止长尾回弹与无意义瀑布流**：
   - 优先无过冲或极小过冲令牌（`spring.slide`、`spring.selection`、`spring.highlight`、`spring.reflow`、`ease.soft`、`ease.out`、`ease.away`），避免持续 400ms+ 微震荡反复触发远程协议脏区域编码。
   - 表格行、目录树节点、卡片列表**禁止 `stagger` 入场**、**禁止滚动揭露（scroll reveal）**。
5. **弱网 / 低配降级开关**：
   - 完整接入 `ReducedMotionConfig` + `useShouldReduceMotion()`（中和所有 `transform` 字符串）；在云桌面低帧率或用户开启“减少动态效果”时，自动退化为极短纯透明度淡入淡出（`≤ 120ms`），且**保留完整焦点环与功能反馈**。
6. **无障碍与质量底线**：
   - 键盘操作（Tab / Enter / Arrow / Esc）与指针动效同权；`:focus-visible` 聚焦环**零延迟立即显示**且不被 `overflow: hidden` 裁切（使用 `overflow: clip` 或内嵌环）；所有退出中元素设 `inert`；快速连续触发必须 `retarget` 而非重启（禁用高频切换的 `AnimatePresence mode="wait"`，改用 `mode="popLayout"`）；不可见标签页或离屏状态自动暂停加载动画。

### 6.3 场景 — 原语 — Token — 云桌面配置对照表

| 交互场景 | 现成原语 / 机制 | Animate UI Token | 云桌面最终行为（`tempo={0.75}`） |
| --- | --- | --- | --- |
| **按钮按压** | `Button`（`whileTap`） | `scale.press` (`0.97`) + `spring.press` | ~90ms 瞬时微缩，悬停**不缩放**仅变色 |
| **卡片按压** | 可点击卡片（`00.01`） | `scale.choice` (`0.985`) + `spring.press` | 极轻按压反馈；悬停仅改边框/底色，不上浮大阴影 |
| **下划线 Tabs 切换** | `Tabs` + `TabsHighlight` | `spring.selection`（滑移）+ `transition.panelOut` / `panelIn` | 蓝条顺滑滑移；面板禁用 `blur.panel`，仅 `opacity` + `4px–8px` 位移 |
| **侧栏展开 / 收起** | `Sidebar`（`48px <-> 200px`） | `transition.collapse` (`ease.inOut`) + `transition.collapseLabel` | 约 `210ms` 同步伸缩，文字纯透明度淡入淡出（无模糊） |
| **Select / Popover / TagPicker** | Base UI `Select` / `Popover` / `Combobox` | `transition.menu` / `spring.pop` + `scale.menu (0.9)` / `scale.popover (0.85)` | 从 `var(--transform-origin)` 触发点展开，无模糊 |
| **Dialog 居中弹窗** | Base UI `Dialog` | `spring.dialog`（入）/ `transition.dismiss`（出）+ `transition.overlay` | 纯色遮罩淡入；弹窗 **2D `scale(0.96 -> 1)` + `opacity`**（禁 3D 与模糊） |
| **Sheet 右侧抽屉** | Base UI `Dialog`（edge） | `transition.sheet`（入）/ `transition.dismiss`（出） | `translateX(100% -> 0%)`，贴边无回弹，约 `300ms` 入 / `150ms` 出 |
| **CopyButton 图标切换** | `CopyButton` | `transition.swap` + `scale.icon (0.5)` | `copy` 与 `check` 原位切换，无布局抖动 |
| **Switch / Checkbox** | Base UI `Switch` / `Checkbox` | `spring.thumb` / `spring.checkPop`（`checkAnimation="pop"`） | 开关滑块平滑切换；复选框**不缩放**，仅勾选标记弹入 |
| **业务标签增删** | `TagPicker` 胶囊列表 | `spring.reflow`（重排）/ `transition.popOut`（移除） | ~115ms 缩放淡出并收拢相邻标签 |
| **Progress 进度条** | Base UI `Progress` | `spring.progress` | 平滑过渡，无无限流光条纹（避免后台持续重绘） |
| **Toast 轻量通知** | Base UI `Toast` / `Sonner` | `spring.toast`（入）/ `transition.dismiss`（出）+ `scale.toast (0.96)` | 纯透明度 + 短位移动画，禁用 `blur.surface` |

### 6.4 Animate UI 禁用清单（云桌面黑名单）
以下组件/特效**严禁**在本后台使用：
- 全部 `backgrounds/*`（气泡、星空、粒子、等高线、渐变背景等）。
- `Particles`、`Ripple Button`、`Liquid Button`、`Flip Button`、`Tilt`、`Magnetic`、`Cursor`、`Click`。
- `Typing Text`、`Morphing Text`、`Rolling Text`、`Shimmering Text`、`Gradient Text`、`Splitting Text`、`Highlight Text`。
- 全屏路由转场 `PageTransition`（`iris`/`wipe`/`bands`/`chop` 等高重绘面积转场）。
- 表格与长列表的 `Effects` 瀑布流、视差滚动、`AnimatePresence mode="wait"` 高频切换。

---

## 7. UX Copy, Symbols & Form Guardrails

### 7.1 自然中文与禁用词对照
除 `04 开放接入` MCP 工具名与 JSON 载荷外，严禁在界面暴露数据库表名、中间件数据结构名、英文枚举与生造复合词：

| 禁用词 / 工程直译 | 标准自然中文表达 |
| --- | --- |
| `墓碑` / `待决废止墓碑` / `墓碑生效` | `已废止标准拦截名单` / `拦截生效中` / `禁止旧版再次入库` |
| `毒文档` / `构建与毒文档` | `异常文档` / `构建与异常文档` |
| `五舱熔断器` / `熔断器闭合` / `半开` | `服务异常自动降级策略` / `全部服务正常` / `试探恢复中` |
| `语料自举` / `自动沉淀` / `五大元维度` | `文档自动发现` / `系统自动提取` / `分类维度` |
| `锚点保送` / `重析` / `血缘` / `跨页缝合` | `精准文号优先` / `重新解析` / `版本关系` / `跨页合并` |
| `ZSET` / `AIMD` / `QuDAR` / `DBSF` / `RefWalk` / `ETag` | `任务并发配额与分时段限流` / `动态限流` / `关键词与语义融合权重` / `关联引用条款` / `词库自动更新` |
| `断言审核` / `APPLIES_TO` / `all_of` / `except_if` | `规则审核` / `适用于` / `需同时满足` / `满足即排除` |
| `P0_ONLINE` / `P1_FASTTRACK` / `P2_BULK` / `探活` | `在线检索队列` / `即时上传队列` / `后台批量队列` / `立即检测` |

### 7.2 符号禁令
- **严禁使用 `·`（中点）作为分隔符**（含标题、副行、表格、卡片、标签与图层名）。
- **严禁在标签、按钮、链接、表头中滥用装饰符号**：`↗`、`→`、`←`、`⇄`、`↑`、`⚠`、`✓`、`^`、`•`、`!`、`×` 及非问句 `?`。所有关闭、勾选、方向、编辑动作统一使用 Lucide 图标。

### 7.3 表单与信息克制
- **不让用户手填系统内部信息**：禁止提供知识库 `标识编码` 输入框、`目录排序` 数字框、后端超时策略（如 `同步直通 8s 超时转异步`）以及默认生效的「治理与检索策略」勾选框；内部表 ID（如 `table_id`）必须使用中文名称下拉选择器。
- **单工作空间假设**：离线内网控制台不展示多租户选择器，不出现 `X-Tenant-ID`。
- **零教程小字与零重复计数**：删除所有能通过 UI 结构直接理解的解释性小字；不放与分页总数重复的统计徽章。
- **标签增删改闭环**：目录（`01.06`）、文档（`01.03` / `01.07`）与标准标签库（`03.04` / `03.07`）必须各自具备清晰的增删改入口，并区分只读继承标签与可编辑专属标签。

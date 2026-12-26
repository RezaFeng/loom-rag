# loom-rag 后端编码规范

> 适用范围：服务端 Python 代码，包括 `app/`、`migrations/`、`tests/`、`scripts/` 等目录（基于 Python 3.12+、FastAPI、SQLAlchemy 2.0、Pydantic v2 及 Ruff）。

## 目录

1. [项目结构与分层](#1-项目结构与分层)
2. [命名与类型注解（PEP 8 & PEP 484）](#2-命名与类型注解pep-8--pep-484)
3. [导入规范与文件头](#3-导入规范与文件头)
4. [配置参数](#4-配置参数)
5. [数据模型与迁移](#5-数据模型与迁移)
6. [Schema 与接口契约](#6-schema-与接口契约)
7. [路由与服务层边界](#7-路由与服务层边界)
8. [业务枚举](#8-业务枚举)
9. [异常、日志与异步编程](#9-异常日志与异步编程)
10. [文档字符串与注释（PEP 257）](#10-文档字符串与注释pep-257)
11. [代码排版与自动化检查](#11-代码排版与自动化检查)
12. [测试规范](#12-测试规范)

---

## 1. 项目结构与分层

### 1.1 整体分层架构

采用“**路由层（API） → 服务层（Service） → 模型层（Model）**”三层架构，严禁跨层逆向调用（如 Service 层直接依赖 FastAPI 的 `Request` 对象，或 Model 层调用 Service 层）：

```text
app/
├── api/            # 路由层：参数解析、依赖注入、权限校验、响应封装
├── core/           # 核心基础设施：配置(config)、枚举(enums)、异常、响应、安全、中间件、生命周期
├── db/             # 数据连接层：异步 SQLAlchemy 会话、Redis 客户端
├── models/         # ORM 模型层：持久化模型定义（可按业务领域分子目录）
├── schemas/        # Pydantic 契约层：请求与响应模型（可按业务领域分子目录）
├── services/       # 业务逻辑层：事务控制、复杂查询、第三方交互
├── tasks/          # 异步任务队列（Celery）与后台任务定义
└── utils/          # 通用无状态工具函数
```

### 1.2 业务领域划分原则

- 初期模块较少时，模型、Schema、服务可直接按模块文件放在对应顶层目录下。
- 随着业务扩展，优先按业务领域拆分子目录（统一使用小写复数或约定俗成的 `snake_case` 命名，如 `users`、`orders`、`system`），保持 `models`、`schemas`、`services`、`tests` 之间的目录命名一致。

### 1.3 干净切口与严禁强行兼容旧代码

- 内部函数、服务接口、算子与测试代码演进时直接迁移调用方并删除旧实现，严禁保留兼容旧代码的补丁逻辑（如废弃布尔覆盖开关、同一内部契约同时兼容 `dict` 与 `list` 的双形态容忍分支、废弃别名转发函数或注释保留的死代码）。
- 严禁在业务代码中通过检测 `PYTEST_CURRENT_TEST` 等测试环境变量隐藏或切换运行语义；不同运行拓扑（如真实分布式集成与离线单元测试）一律通过显式配置或依赖注入表达。
- 确需跨 PR 分阶段切换的存量边界，仅允许在权威契约（如 `docs/DOMAIN_CONTRACTS.md` 与架构守卫白名单）中登记唯一退出 PR 编号，并在对应 PR 彻底移除。

| 发现的模式 | 处理方式 | 复验 |
| --- | --- | --- |
| 私有旧名转发到新用例、别名导出 | 同步迁移生产和测试调用，保留承担协议映射的入口 | 查定义、导入别名、属性引用、调度注册及实际消费者 |
| 捕获 TypeError 再换旧参数、缺少 ping 视为成功 | 统一方法签名，替身显式实现接口 | 接口内部类型错误应透传或上报，缺能力时健康状态可辨别 |
| 以预期值补齐必填字段，如 `citation.get("doc_version", 2) == 2` | 使用 `citation["doc_version"] == 2` 并核对来源构建 | 删除字段应触发断言失败 |
| 生产入口根据替身或执行环境切换消费者 | 注入同一 ID 派发协议，测试中装配测试队列 | 缺执行通道时拒绝新受理，检查入库记录与存储副作用 |

从仓库根核查当前工作区。将 `main` 替换为本次实际目标引用。

```bash
CUTOVER_BASE=main CUTOVER_BRANCH="$(git branch --show-current)" uv run pytest -q tests/unit/test_cutover.py tests/unit/test_architecture_constraints.py
```

CI 扫描已登记的退役符号，并检查仅有测试静态引用、函数体只有一次调用的模块级私有函数。带装饰器的注册入口由评审核对。CI 比较目标提交与当前写表、受控列、会话及退出批次清单。分支 `refactor/NN-主题` 按编号检查到期项。首次建立清单时以引入清单的提交为基线。框架路由、任务注册、反射调用与持久化格式由评审核对调用证据，疑似死代码需确认实际引用后再移除。

---

## 2. 命名与类型注解（PEP 8 & PEP 484）

### 2.1 命名规范（PEP 8）

| 代码元素 | 命名风格 | 示例 | 说明 |
| :--- | :--- | :--- | :--- |
| 模块 / 包 | `snake_case`（全小写+下划线） | `admin_user.py` | 简短、语义明确 |
| 类 / 异常 / 枚举 | `CapWords`（大驼峰） | `Admin`, `CustomException` | 异常类建议以 `Error` 或 `Exception` 结尾 |
| 函数 / 方法 / 变量 | `snake_case` | `get_active_user()`, `user_id` | 动词开头命名函数，名词命名变量 |
| 常量 | `UPPER_SNAKE_CASE`（全大写） | `DEFAULT_PAGE_SIZE` | 模块级配置或固定阈值 |
| 私有属性 / 方法 | `_leading_underscore`（单下划线前缀） | `_build_query()` | 仅限模块或类内部使用 |
| Schema 契约后缀 | `In` / `Out` / `Update` / `Query` | `UserCreateIn`, `UserOut` | 明确区分输入、输出与查询参数 |

### 2.2 静态类型注解（PEP 484 / PEP 604）

- **强制类型标注**：所有公共函数、方法签名（参数与返回值）及类属性必须编写完整类型注解；无返回值显式标注 `-> None`。
- **现代类型语法（PEP 604 & PEP 585）**：统一使用内置泛型与联合运算符，禁止新增从 `typing` 导入 `List`、`Dict`、`Tuple`、`Set`、`Optional`、`Union`：

```python
# 推荐（Python 3.12+ 标准）
def fetch_items(ids: list[int], tag: str | None = None) -> dict[str, Any]:
    """按 ID 列表与可选标签查询数据。"""
    ...


# 禁止（旧版写法）
from typing import Dict, List, Optional


def fetch_items(ids: List[int], tag: Optional[str] = None) -> Dict[str, Any]:
    """旧版类型注解示例。"""
    ...
```

---

## 3. 导入规范与文件头

### 3.1 文件头

每个新建的 Python 文件开头写 UTF-8 编码声明、创建时的实时本地时间、作者 `yangyuexiong` 和文件名（多人协作时 `@Author` 可填写实际创建者）：

```python
# -*- coding: utf-8 -*-
# @Time    : YYYY-MM-DD HH:MM:SS
# @Author  : yangyuexiong
# @File    : 文件名.py
```

### 3.2 导入顺序与规范（PEP 8 / isort）

- **分组顺序**：严格分为三组，组间空一行，组内按字母序排列：
  1. Python 标准库（`import os`, `from pathlib import Path`）
  2. 第三方库（`from fastapi import Depends`, `from sqlalchemy import String`）
  3. 本项目内模块（`from app.core.enums import LoginType`）
- **绝对导入优先**：项目内一律使用以 `app.` 开头的绝对导入，禁止使用多层级相对导入（如 `from ...models import X`）。
- **延迟导入**：应用内导入默认写在文件头。确需在函数内或条件分支中导入 `app` 模块以打破循环依赖时，在上一行写 `# 延迟导入：原因`。
- **私有符号隔离**：禁止从其他模块导入以下划线开头的名称；需要跨模块复用时改为公开名称（在本模块内使用 `as _别名` 重命名不受限）。

---

## 4. 配置参数

**配置参数按前缀分组顺序追加。**

- 在 `app/core/config.py` 的 `BaseConfig` 新增配置参数时，沿用已有配置顺序：相同前缀的参数集中写在对应配置组内，并在该组末尾依次追加。
- 新增前缀的配置组接在配置声明区末尾、校验器（`field_validator`）与属性方法（`@property`）之前。
- 不得随意插入类开头、打散既有分组或搬动无关配置；保留人工已整理的配置顺序。
- 敏感配置（密钥、数据库密码、第三方 Token）不得硬编码生产默认值，必须通过环境变量注入。

---

## 5. 数据模型与迁移

### 5.1 表与字段注释

每张新表和每个新增字段都写中文 `comment`；沿用 `CustomBaseModel` 风格，并在 Alembic 迁移中同步表和字段注释。

### 5.2 模型定义统一布局

- 持久化业务模型继承 `CustomBaseModel`。
- 类文档字符串（如有）之后，依次紧邻声明 `__table_name__` 和 `__table_args__`。
- `__table_name__` 必须显式填写不带项目统一前缀的表名后缀，由基类添加前缀，不依赖类名推导。
- `__table_args__` 统一使用多行元组：索引、唯一约束等放在前面，包含中文表注释的配置字典放在最后并保留尾逗号；仅有表注释时也使用单元素元组。
- 必要的 `__enable_auto_id__`、`__enable_audit_columns__` 等模型开关放在表配置之后、字段之前，并分别用空行分隔。
- 表配置块（及开关）结束后空一行再定义字段，字段使用 SQLAlchemy 2.0 风格的 `Mapped[...] = mapped_column(...)`。
- 格式整理保留既有索引、约束和字段语义，不因示例使用 `Index` 而替换已有 `UniqueConstraint`。

模型定义示例：

```python
class Admin(CustomBaseModel):
    """系统管理员模型。"""

    __table_name__ = "admin"
    __table_args__ = (
        Index("uq_admin_username", "username", unique=True),
        Index("uq_admin_mail", "mail", unique=True),
        {
            "comment": "用户表",
        },
    )

    username: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="用户名")
    # 其余字段按同样格式定义。
```

### 5.3 关联关系与数据库约束

- 一对多、多对多的关联只保存关联 ID 或关联表记录，**不设置数据库级外键约束（ForeignKey）**；业务层负责关联存在性、权限与级联清理校验。
- 高频查询条件（如 `user_id`、`status`、`create_time`）必须建立合理索引，避免全表扫描。

### 5.4 ORM 模型目录与 Alembic 迁移

- `app/models/` 顶层保留 `__init__.py` 和 `base.py`。业务模型可直接放在 `app/models/<模型文件>.py`，业务规模扩大后可按领域组织为 `app/models/<领域>/<模型文件>.py`。
- 新增 ORM 模型时，必须在 `app/models/__init__.py` 显式导入并更新 `__all__`，确保 Alembic 执行 `import app.models` 时能自动探测元数据。领域包的 `__init__.py` 保持轻量。
- 移动模型文件时同步更新历史迁移里的 Python 导入，保留迁移执行逻辑。每次生成迁移脚本后，必须人工审查 `upgrade()` 与 `downgrade()` 逻辑，并用 `uv run alembic upgrade head` 和 `uv run alembic check` 核对。

---

## 6. Schema 与接口契约

- 每个 Schema 字段都用 `Field` 提供中文 `description` 和与字段类型、约束一致的 `examples`，供 OpenAPI 文档展示。
- 严格校验边界：字符串字段按需指定 `min_length` / `max_length`，数值字段指定 `ge` / `le`，避免无限制大文本或非法数值穿透到数据库。
- `model_config` 仅在需要额外校验或对象转换（如 `ConfigDict(from_attributes=True)`）时配置。
- `app/schemas/` 顶层保留 `__init__.py`、通用字段和分页契约 `common.py` 与 `pagination.py`。业务请求和响应按模块或领域放在 `app/schemas/` 下（如 `app/schemas/<领域>/<契约文件>.py`），调用方直接从契约定义文件导入。
- 移动或调整 Schema 时对比生成的 OpenAPI 文档，确认组件名、字段和 `$ref` 保持兼容。

---

## 7. 路由与服务层边界

- 每个新路由写中文 `summary`、明确指定 `response_model`（如适用）和中文函数文档字符串。
- 成功响应统一使用 `api_response`，业务异常统一抛出 `CustomException`，保持 HTTP 状态码和业务码语义一致。
- 路由优先使用 `GET`、`POST`、`PUT`、`DELETE`；仅在明确的业务场景需要 `PATCH` 等其他方法时使用，并在文档字符串中说明原因。
- **职责严格隔离**：路由层只做参数转换、依赖注入和响应封装；复杂查询与事务控制放在 `app/services/`（或 `app/services/<领域>/`）下。**路由函数中严禁直接调用 `commit`、`rollback`、`refresh` 或 `flush`。**

---

## 8. 业务枚举

**有限业务取值必须使用统一枚举。**

- 跨模块复用的类型、状态、角色、可见性、能力、策略等统一在 `app/core/enums.py` 按业务领域定义，字符串值继承 `enum.StrEnum`。当枚举数量增多时，可拆分为 `app/core/enums/<领域>.py` 并在 `app/core/enums/__init__.py` 显式导入与维护 `__all__`。
- 调用方统一从 `app.core.enums` 导入，例如 `from app.core.enums import LoginType`。
- Schema 类型与默认值、服务分支、授权判断、状态转换及 ORM 默认值引用枚举成员，禁止新增 `login_type == "single"`、`visibility == "public"` 等散落的魔法字符串（Magic String）。
- 新增取值先修改枚举及对应验证/分支，再补兼容性验证。
- 不同业务领域即使值相同（如任务和审批的 `running`）也分别建模，避免耦合。
- 数据库继续保存既有字符串，JSON 对外值保持兼容，不为枚举抽取修改历史迁移。
- 第三方协议键、任意用户内容、错误说明及文档示例不机械替换成业务枚举。

---

## 9. 异常、日志与异步编程

### 9.1 异常处理规范

- **禁止裸捕获**：严禁使用裸 `except:` 或宽泛的 `except Exception: pass` 吞掉异常。捕获具体异常类型，若需兜底捕获必须记录完整堆栈。
- **异常链保留**：重新抛出自定义异常时，使用 `raise CustomException(...) from exc` 保留原始根因（PEP 3134）。
- **外部调用超时与重试**：调用第三方 HTTP 服务或外部依赖时，必须显式设置连接与读取超时（`timeout`），禁止无限期挂起。

### 9.2 结构化日志规范

- 禁止在业务代码中遗留 `print()` 调试语句，统一使用 `loguru` 的 `logger`。
- 日志级别语义清晰：`DEBUG`（开发细节）、`INFO`（关键业务节点，如任务启动/完成）、`WARNING`（可恢复异常或降级）、`ERROR`（业务失败或未预期异常）。
- **日志脱敏**：严禁在日志中打印用户明文密码、API Key、Token 及敏感个人隐私数据；关键链路日志需携带 `request_id` 或关键业务标识（如 `user_id`、`task_id`）便于追踪。

### 9.3 异步编程红线（Asyncio）

- **严禁在 `async def` 协程中执行同步阻塞操作**：如同步 `requests.get()`、`time.sleep()`、大文件同步读写或 CPU 密集型计算（如 `bcrypt` 哈希）。必须使用 `httpx.AsyncClient`、`asyncio.sleep()`、异步文件库，或通过 `asyncio.to_thread()` 卸载到线程池。

---

## 10. 文档字符串与注释（PEP 257）

- **模块与类**：每个公开模块和类都应有简洁的中文文档字符串说明职责。
- **函数与方法**：每个新定义的函数（含异步函数、方法、迁移和测试函数）写中文文档字符串。单行简短说明用 `"""一句话说明用途。"""`；复杂函数使用 Google 风格补全 `Args`、`Returns` 与 `Raises`：

```python
async def create_user(payload: UserCreateIn) -> UserOut:
    """创建后台用户并返回脱敏后的用户信息。

    Args:
        payload: 用户创建请求参数。

    Returns:
        创建完成后的用户响应对象。

    Raises:
        CustomException: 当用户名或邮箱已存在时抛出。
    """
```

- **注释原则**：注释应解释 **“为什么这么做（Why）”** 而非复述代码表面在 **“做什么（What）”**。优先使用中文；仅在专业术语、协议字段、工具指令（如 `# noqa`、`# type: ignore`）时使用英文。

---

## 11. 代码排版与自动化检查

### 11.1 单行长度

- Python 代码以 **160 字符**为单行上限：能在一行写完的函数签名或表达式不拆行。
- 超过上限时按参数、调用或结构边界换行，保持一致的缩进与清晰的括号层级，避免反斜杠 `\` 续行。
- 项目 `pyproject.toml` 中的 Ruff `line-length = 160` 与本规范保持一致。

### 11.2 换行后同层参数或元素必须逐项独占一行

- **适用结构**：函数/异步函数定义、函数或方法调用、类的继承/关键字参数，以及列表、元组、集合、字典、分组导入等。
- **基本规则**：只要括号内已经换行，就必须在左括号后换行，将该层每个完整参数、元素或键值项分别放在独立行，右括号独占一行；不得将多个同层项目挤在同一行。
- **嵌套结构分别判断**：内部能在 160 字符内单行写完时可保持单行；内部发生换行时也必须逐项展开。
- **推导式**：列表/集合/字典推导式等单个表达式按其语法结构换行，不将其子句误当成多个参数。
- **尾逗号**：多行结构在语法允许时**必须保留尾逗号**（Magic Trailing Comma），确保格式化器保持多行展开且减少后续 Git Diff 冲突。
- **单行结构**：仍可保留多个参数或元素；非空字典遵循 [11.3](#113-非空字典字面量必须换行) 的强制多行规则。

换行排版示例：

```python
# 单行在 160 字符以内时可保留。
def func(a: int, b: int, c: int) -> None:
    """示例：单行签名无须拆分。"""
    return


# 发生换行后，每个完整参数独占一行，且末尾保留逗号。
MAX_RETRY_COUNT: int = Field(
    default=3,
    ge=1,
    description="任务失败后的最大重试次数",
    examples=[3],
)

func(
    1,
    2,
    3,
)

list1 = [
    1,
    2,
    3,
]
```

### 11.3 非空字典字面量必须换行

- 左花括号后换行，每个键值项独占一行，末尾保留逗号，右花括号独占一行；空字典仍可写为 `{}`。
- 这条规则优先于“能在一行写完的表达式不拆行”。

### 11.4 `return` 中的函数调用

- 按完整参数换行：能在一行写完时写成 `return f1(v1=1, v2=2)`。
- 需要换行时，左括号后换行、每个参数独占一行、右括号独占一行；不能把多个参数挤在同一行，也不将本可单行写完的调用拆行。
- 参数值自身需要换行时，保持其内部结构的独立缩进。

字典与返回调用排版示例：

```python
d = {
    "a": 1,
    "b": 2,
}


def a() -> int:
    """返回简短调用的结果。"""
    return f1(v1=1, v2=2)


def b() -> int:
    """返回需要换行的调用结果。"""
    return f1(
        v1=long_value_1,
        v2=long_value_2,
    )
```

### 11.5 `pyproject.toml` 自动化质量门禁配置

项目在 `pyproject.toml` 中统一启用了 **Ruff（代码风格、FastAPI/异步/安全/时区/文档规则）+ `import-linter`（三层单向架构与框架隔离契约）+ `deptry`（依赖卫生检查）+ `mypy`（含 `pydantic.mypy` 插件）**：

- **Ruff 核心规则集**：`E, W, F, I, UP, B, ASYNC, FAST, ANN, TID, SLF, BLE, S, T10, T20, DTZ, D, PT, C4, PIE, SIM, PERF, RUF`。
- **FastAPI 与中文兼容策略**：通过 `flake8-bugbear.extend-immutable-calls` 放行 FastAPI 依赖注入函数（替代全局忽略 `B008`）；忽略 `UP009`（保留 UTF-8 文件头）、`D400/D415`（兼容中文句号）、`RUF001-003`（兼容中文全角标点）、`ANN401`（允许基础设施层使用 `Any`）及 `SIM300`（兼容 `BaseConfig` 大写属性）。
- **架构与依赖守卫**：`import-linter` 强约束 `app.api → app.services → app.components → app.pipelines → app.db → app.models` 单向依赖并禁止非 API 层导入 `fastapi`；`deptry` 校验生产依赖声明完整性。

---

## 12. 测试规范

- **目录镜像**：`tests/` 目录结构尽量与 `app/` 保持对应（如 `tests/services/test_user.py`），测试文件统一以 `test_` 开头。
- **异步测试**：统一使用 `pytest`，异步测试可通过 `asyncio.run()` 或按需引入 `pytest-asyncio` 执行，测试函数必须编写中文文档字符串说明测试场景。
- **外部依赖隔离**：单元测试中涉及第三方 API、Redis、消息队列等外部依赖时，必须使用 `unittest.mock` 或 `monkeypatch` 进行隔离，保证测试可离线、快速、幂等执行。
- **提交前自检**：提交代码前本地需通过 `uv run ruff check .`、`uv run ruff format --check .`、`uv run lint-imports`、`uv run deptry .`、`uv run mypy app`、`ENV=test uv run alembic check` 及 `ENV=test uv run pytest -q`。

# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : base.py
"""SQLAlchemy 2.0 声明式基类、统一表前缀与上海时区审计字段定义。"""

import json
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any, ClassVar

import pytz
from sqlalchemy import BigInteger, DateTime, Integer, event
from sqlalchemy.engine import Dialect
from sqlalchemy.orm import DeclarativeBase, Mapped, declared_attr, mapped_column
from sqlalchemy.types import TypeDecorator

TZ = pytz.timezone("Asia/Shanghai")
TABLE_PREFIX = "kb_"


class Base(DeclarativeBase):
    """SQLAlchemy 声明式元数据基类。"""


def shanghai_now(*, naive: bool = False) -> datetime:
    """返回上海时区当前时间，可按需去除时区信息。"""
    dt = datetime.now(TZ)
    if naive:
        return dt.replace(tzinfo=None)
    return dt


def shanghai_datetime(value: datetime | None, *, naive: bool = False) -> datetime | None:
    """将时间统一转换到上海时区，保留空值并支持去除时区信息。"""
    if value is None:
        return None
    localized_value = TZ.localize(value) if value.tzinfo is None else value.astimezone(TZ)
    if naive:
        return localized_value.replace(tzinfo=None)
    return localized_value


class ShanghaiDateTime(TypeDecorator[datetime]):
    """在应用层上海时间与数据库时间列之间执行方言感知转换。"""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        """按数据库方言转换入库时间，PostgreSQL 保留时区信息。"""
        return shanghai_datetime(value, naive=dialect.name != "postgresql")

    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        """将数据库读取的时间统一转换为无时区的上海本地时间。"""
        del dialect
        return shanghai_datetime(value, naive=True)


class CustomBaseModel(Base):
    """业务持久化模型抽象基类，统一前缀、自增主键与审计时间字段。"""

    __abstract__ = True
    _json_string_fields: ClassVar[set[str]] = set()
    __table_prefix__ = TABLE_PREFIX
    __table_name__: str | None = None
    __enable_auto_id__ = True
    __enable_audit_columns__ = True

    @declared_attr.directive
    def __tablename__(cls) -> str:
        """基于显式声明的 __table_name__ 生成带统一前缀的表名。"""
        suffix = cls.__dict__.get("__table_name__")
        if not suffix:
            raise TypeError(f"{cls.__name__} 必须显式声明 __table_name__")
        return f"{cls.__table_prefix__}{suffix}"

    @declared_attr  # type: ignore[arg-type]
    def id(cls) -> Mapped[int] | None:
        """在启用自增主键开关时声明主键列。"""
        if not getattr(cls, "__enable_auto_id__", True):
            return None
        return mapped_column(Integer, primary_key=True, autoincrement=True, comment="主键 ID", sort_order=-1000)

    @declared_attr  # type: ignore[arg-type]
    def create_time(cls) -> Mapped[datetime] | None:
        """在启用审计字段开关时声明创建时间列。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(
            ShanghaiDateTime(),
            nullable=False,
            default=lambda: shanghai_now(naive=True),
            comment="创建时间",
            sort_order=1000,
        )

    @declared_attr  # type: ignore[arg-type]
    def update_time(cls) -> Mapped[datetime] | None:
        """在启用审计字段开关时声明更新时间列。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(
            ShanghaiDateTime(),
            nullable=False,
            default=lambda: shanghai_now(naive=True),
            onupdate=lambda: shanghai_now(naive=True),
            comment="更新时间",
            sort_order=1001,
        )

    @declared_attr  # type: ignore[arg-type]
    def create_timestamp(cls) -> Mapped[int] | None:
        """在启用审计字段开关时声明创建秒级时间戳。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(
            BigInteger,
            nullable=False,
            default=lambda: int(time.time()),
            comment="创建时间戳",
            sort_order=1002,
        )

    @declared_attr  # type: ignore[arg-type]
    def update_timestamp(cls) -> Mapped[int] | None:
        """在启用审计字段开关时声明更新秒级时间戳。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(
            BigInteger,
            nullable=False,
            default=lambda: int(time.time()),
            onupdate=lambda: int(time.time()),
            comment="更新时间戳",
            sort_order=1003,
        )

    @declared_attr  # type: ignore[arg-type]
    def is_deleted(cls) -> Mapped[int | None] | None:
        """在启用审计字段开关时声明逻辑删除标识。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(BigInteger, nullable=True, default=0, comment="逻辑删除标识（0未删除，1已删除）", sort_order=1004)

    @declared_attr  # type: ignore[arg-type]
    def status(cls) -> Mapped[int | None] | None:
        """在启用审计字段开关时声明通用状态标识。"""
        if not getattr(cls, "__enable_audit_columns__", True):
            return None
        return mapped_column(BigInteger, nullable=True, default=1, comment="通用状态（1启用，0停用）", sort_order=1005)

    def touch(self) -> None:
        """手动刷新当前记录的更新时间与秒级时间戳。"""
        mapper_columns = self.__mapper__.columns
        now = shanghai_now(naive=True)
        if "update_time" in mapper_columns:
            self.update_time = now
        if "update_timestamp" in mapper_columns:
            self.update_timestamp = int(time.time())

    def _serialize_value(self, key: str, value: Any) -> Any:
        """将日期、高精度小数和 JSON 字符串字段转换为接口安全值。"""
        if isinstance(value, date) and not isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, datetime):
            localized_value = shanghai_datetime(value)
            if localized_value is not None:
                return localized_value.strftime("%Y-%m-%d %H:%M:%S")
            return value
        if isinstance(value, Decimal):
            return float(value)
        if key in self._json_string_fields and isinstance(value, str):
            stripped = value.strip()
            if (stripped.startswith("{") and stripped.endswith("}")) or (stripped.startswith("[") and stripped.endswith("]")):
                try:
                    return json.loads(stripped)
                except json.JSONDecodeError:
                    return value
        return value

    def to_dict(self, exclude: set[str] | None = None, include: set[str] | None = None) -> dict[str, Any]:
        """按包含或排除列集合将 ORM 实体序列化为字典。"""
        excluded = exclude or set()
        data: dict[str, Any] = {}
        for column in self.__mapper__.columns:
            key = column.key
            if include is not None and key not in include:
                continue
            if key in excluded:
                continue
            data[key] = self._serialize_value(key, getattr(self, key, None))
        return data


@event.listens_for(CustomBaseModel, "before_insert", propagate=True)
def _before_insert_set_audit_timezone(_mapper: Any, _connection: Any, target: CustomBaseModel) -> None:
    """插入前统一审计时间到上海时区并补齐时间戳。"""
    mapper_columns = target.__mapper__.columns
    now = shanghai_now(naive=True)
    now_ts = int(time.time())
    if "create_time" in mapper_columns:
        create_time = shanghai_datetime(getattr(target, "create_time", None), naive=True) or now
        target.create_time = create_time
    if "update_time" in mapper_columns:
        update_time = shanghai_datetime(getattr(target, "update_time", None), naive=True) or now
        target.update_time = update_time
    if "create_timestamp" in mapper_columns and getattr(target, "create_timestamp", None) is None:
        target.create_timestamp = now_ts
    if "update_timestamp" in mapper_columns and getattr(target, "update_timestamp", None) is None:
        target.update_timestamp = now_ts


@event.listens_for(CustomBaseModel, "before_update", propagate=True)
def _before_update_set_audit_timezone(_mapper: Any, _connection: Any, target: CustomBaseModel) -> None:
    """更新前统一刷新上海更新时间与秒级时间戳。"""
    mapper_columns = target.__mapper__.columns
    if "update_time" in mapper_columns:
        update_time = shanghai_datetime(getattr(target, "update_time", None), naive=True) or shanghai_now(naive=True)
        target.update_time = update_time
    if "update_timestamp" in mapper_columns:
        target.update_timestamp = int(time.time())

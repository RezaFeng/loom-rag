# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:07:00
# @Author  : yangyuexiong
# @File    : celery_app.py
"""Celery 异步任务应用实例定义。"""

from celery import Celery

from app.core.config import get_config


def create_celery_app() -> Celery:
    """按应用配置创建并返回 Celery 实例。"""
    settings = get_config()
    instance = Celery(
        settings.APP_NAME,
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
    )
    instance.conf.update(
        task_default_queue=settings.CELERY_TASK_QUEUE,
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        timezone="Asia/Shanghai",
        enable_utc=False,
    )
    return instance


celery_app = create_celery_app()

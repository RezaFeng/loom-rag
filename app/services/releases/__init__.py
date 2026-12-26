# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""releases 业务域公开能力入口：不可变方案登记、编译预演、发布与 CAS 绑定切换。"""

from app.services.releases.service import (
    activate_kb_release,
    ensure_default_binding,
    list_kb_releases,
    list_registered_operators,
    preview_kb_release,
    publish_kb_release,
    register_immutable_release,
    switch_binding_cas,
    validate_single_pipeline,
)

__all__ = [
    "activate_kb_release",
    "ensure_default_binding",
    "list_kb_releases",
    "list_registered_operators",
    "preview_kb_release",
    "publish_kb_release",
    "register_immutable_release",
    "switch_binding_cas",
    "validate_single_pipeline",
]

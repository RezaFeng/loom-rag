# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:08:00
# @Author  : yangyuexiong
# @File    : local_run.py
"""本地开发启动入口脚本。"""

import uvicorn

from app.core.config import get_config


def main() -> None:
    """按当前环境配置启动 Uvicorn 开发服务。"""
    settings = get_config()
    uvicorn.run(
        "app.main:app",
        host=settings.RUN_HOST,
        port=settings.RUN_PORT,
        reload=settings.IS_DEV,
        access_log=False,
    )


if __name__ == "__main__":
    main()

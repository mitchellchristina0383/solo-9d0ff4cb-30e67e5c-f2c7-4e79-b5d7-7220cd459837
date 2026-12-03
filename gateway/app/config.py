"""网关运行配置（全部可由环境变量覆盖，Docker Compose 中注入）。"""
from __future__ import annotations

import os


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


ORIGIN_BASE_URL = os.getenv("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
GATEWAY_DEFAULT_MAX_AGE = _int("GATEWAY_DEFAULT_MAX_AGE", 10)
ORIGIN_READ_TIMEOUT_S = float(os.getenv("ORIGIN_READ_TIMEOUT_S", "60"))
GATEWAY_HOST = os.getenv("GATEWAY_HOST", "0.0.0.0")
GATEWAY_PORT = _int("GATEWAY_PORT", 8000)
#: 人为 gzip 压缩延迟（毫秒），仅用于演练“迟到压缩”竞态；生产保持 0。
GATEWAY_GZIP_DELAY_MS = _int("GATEWAY_GZIP_DELAY_MS", 0)

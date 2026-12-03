"""终端 Accept-Encoding 协商与确定性 gzip 压缩（仅网关 ↔ 终端方向）。

设计要点：
- 回源（网关 → 源站）始终取 identity 原格式，源站 ETag 只对应原格式正文；
- gzip 变体由网关在缓存正文上派生，压缩输出必须确定（``mtime=0``），
  否则同一正文两次压缩字节不同、派生 ETag 与缓存复用都无从谈起；
- gzip 响应使用独立的强 ETag（在源站 ETag 上派生 ``"zh-1" -> "zh-1-gz"``），
  与 identity ETag 互不相同的缓存键语义由 ``Vary: Accept-Encoding`` 承载。
"""
from __future__ import annotations

import gzip
import hashlib

#: gzip 压缩级别：6 是 zlib 默认级别，模板量级（KB 级）下与 9 体积差别极小、CPU 更省。
GZIP_COMPRESSLEVEL = 6


def accepts_gzip(accept_encoding: str | None) -> bool:
    """解析 ``Accept-Encoding``，判断终端是否接受 gzip。

    遵循 RFC 9110 §12.5.3 的核心规则：显式 ``gzip`` 条目的 q 值优先；
    未列出 gzip 时看通配 ``*``；q=0 表示拒绝。缺省（无该头）即不接受。
    """
    if not accept_encoding:
        return False
    gzip_q: float | None = None
    star_q: float | None = None
    for part in accept_encoding.split(","):
        token = part.strip()
        if not token:
            continue
        name, _, params = token.partition(";")
        name = name.strip().lower()
        q = 1.0
        for p in params.split(";"):
            p = p.strip().lower()
            if p.startswith("q="):
                try:
                    q = float(p[2:])
                except ValueError:
                    q = 0.0
        if name in ("gzip", "x-gzip"):
            gzip_q = q if gzip_q is None else max(gzip_q, q)
        elif name == "*":
            star_q = q if star_q is None else max(star_q, q)
    if gzip_q is not None:
        return gzip_q > 0
    if star_q is not None:
        return star_q > 0
    return False


def gzip_compress(body: bytes) -> bytes:
    """确定性 gzip 压缩：``mtime=0`` 使同一输入永远得到同一字节串。"""
    return gzip.compress(body, compresslevel=GZIP_COMPRESSLEVEL, mtime=0)


def derive_gzip_etag(identity_etag: str | None, compressed: bytes) -> str:
    """为 gzip 变体派生**强** ETag。

    正常路径：在源站（identity）强 ETag 值内追加 ``-gz`` 后缀，
    如 ``"zh-1" -> "zh-1-gz"`` —— 与 identity ETag 强相关、可肉眼追溯、
    且随源站版本自然失效。源站 ETag 缺失或竟是弱 ETag（W/）时，
    退回对压缩字节取内容哈希，保证仍然是强校验器。
    """
    if identity_etag:
        base = identity_etag.strip()
        if not base.lower().startswith("w/") and base.startswith('"') and base.endswith('"') and len(base) > 2:
            return base[:-1] + '-gz"'
    return '"gz-' + hashlib.sha256(compressed).hexdigest()[:16] + '"'

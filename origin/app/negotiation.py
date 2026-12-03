"""Accept-Language 归一化契约（源站与网关各自保留一份相同实现）。

样例源站只区分三个语言桶：
- ``zh``：Accept-Language 以 zh 开头（zh-CN / zh-TW / zh-Hans ...）
- ``en``：以 en 开头（en-US / en-GB ...）
- ``default``：缺省、``*`` 或其它语言 -> 公版兜底

真实部署应按 RFC 4647 做 q 值加权与语言匹配；本项目为确定性自测采用首标签前缀匹配。
"""
from __future__ import annotations


def normalize_language(accept_language: str | None) -> str:
    if not accept_language:
        return "default"
    first = accept_language.split(",")[0].strip()
    tag = first.split(";")[0].strip().lower()
    if tag.startswith("zh"):
        return "zh"
    if tag.startswith("en"):
        return "en"
    return "default"

"""Accept-Language 归一化契约（与 origin/app/negotiation.py 保持一致）。"""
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

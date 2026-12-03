"""对本地样例源站的异步 HTTP 客户端（httpx）。"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx


class OriginUpstreamError(RuntimeError):
    """源站不可达或返回无法处理的响应。"""


@dataclass
class OriginResponse:
    status: int
    headers: dict[str, str]  # 全部小写键
    body: bytes


class OriginClient:
    def __init__(self, base_url: str, read_timeout_s: float = 60.0) -> None:
        self.base_url = base_url.rstrip("/")
        self._timeout = httpx.Timeout(connect=5.0, read=read_timeout_s, write=10.0, pool=5.0)
        self._client: httpx.AsyncClient | None = None

    async def startup(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.base_url,
                timeout=self._timeout,
                headers={"User-Agent": "label-gateway/1.0 (+fastapi)"},
            )

    async def shutdown(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> OriginResponse:
        await self.startup()
        assert self._client is not None
        try:
            resp = await self._client.request(method, path, json=json_body, headers=headers or {})
        except httpx.HTTPError as exc:  # 连接拒绝/超时/断连等
            raise OriginUpstreamError(f"调用源站 {method} {path} 失败: {exc}") from exc
        return OriginResponse(
            status=resp.status_code,
            headers={k.lower(): v for k, v in resp.headers.items()},
            body=resp.content,
        )

    async def get_template(self, accept_language: str | None, if_none_match: str | None) -> OriginResponse:
        headers: dict[str, str] = {}
        if accept_language:
            headers["Accept-Language"] = accept_language
        if if_none_match:
            headers["If-None-Match"] = if_none_match
        # 回源始终取 identity 原格式：缓存正文与源站 ETag 都对应原格式；
        # gzip 只是网关 ↔ 终端之间的表示层，绝不在回源时引入。
        headers["Accept-Encoding"] = "identity"
        return await self.request("GET", "/templates/inbound-label", headers=headers)

    # ---- 运维接口透传 -----------------------------------------------------
    async def admin_get(self, path: str) -> tuple[int, Any]:
        resp = await self.request("GET", path)
        try:
            return resp.status, _json(resp.body)
        except ValueError:
            return resp.status, {"_raw": resp.body.decode("utf-8", "replace")}

    async def admin_post(self, path: str, payload: dict[str, Any] | None = None) -> tuple[int, Any]:
        resp = await self.request("POST", path, json_body=payload or {})
        try:
            return resp.status, _json(resp.body)
        except ValueError:
            return resp.status, {"_raw": resp.body.decode("utf-8", "replace")}


def _json(body: bytes) -> Any:
    import json

    return json.loads(body.decode("utf-8"))

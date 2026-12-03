"""Vary: Accept-Language 感知的网关缓存 + 同语言单飞 ETag 复验。

三条必须由代码保证的不变量（也是 tests/concurrency_check.py 的断言对象）：

1. **语言分桶**：缓存键为 ``(模板路径, 语言桶)``，``zh / en / default`` 各自独立，
   拿到中文新模板后英文请求绝不会读到中文正文。

2. **同语言并发复验单飞**：某个键过期后，第一个请求成为 leader 回源并把
   ``asyncio.Future`` 挂到条目上；同一时刻到达的同键请求全部 await 同一个
   Future，因此源站只收到一次复验请求（携带 leader 选中的 ETag）。
   注意：单飞范围是单个 uvicorn worker 进程；Compose 中网关固定 ``--workers 1``。

3. **304 只用发起复验时选中的正文 + 代次防迟到回灌**：
   - 发起复验时立即快照 ``selected_body = entry.body`` 与 ``selected_etag``；
   - 收到 304 时只续用这个快照，不重新读取可能已被换版流程替换/摘除的条目正文；
   - 每次换版/清缓存都会 ``generation += 1`` 并把条目从字典摘除；
   - 复验响应回来时若 ``entry.generation != 发起时 gen``，说明复验期间发生了
     换版/失效：提交一律丢弃（计入 ``commit_rejected``），迟到的 304/200 都不能
     把旧公版重新写回缓存。本次发起请求的调用方仍拿到它发起时选中（或源站刚返回）
     的正文，语义不丢响应。
"""
from __future__ import annotations

import asyncio
import hashlib
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from .origin_client import OriginResponse, OriginUpstreamError

FetchOrigin = Callable[[str | None, str | None], Awaitable[OriginResponse]]


def parse_max_age(cache_control: str | None, default: int) -> int:
    """从 ``Cache-Control: max-age=N`` 解析秒数；缺失/非法时回退 default。"""
    if not cache_control:
        return default
    for part in cache_control.split(","):
        token = part.strip().lower()
        if token.startswith("max-age="):
            try:
                return max(0, int(token.split("=", 1)[1].strip()))
            except ValueError:
                return default
    return default


@dataclass
class Entry:
    key: str
    body: bytes | None = None
    etag: str | None = None
    content_type: str = "text/plain; charset=utf-8"
    cache_control: str = ""
    max_age: int = 10
    expires_at: float = 0.0
    #: 缓存代次：换版/清缓存时 +1；在途复验携带发起时的代次，提交前比对。
    generation: int = 0
    inflight: asyncio.Future["CachedResult"] | None = None
    waiters: int = 0
    updated_at: float = 0.0
    last_outcome: str = ""
    origin_request_id: str | None = None


@dataclass
class CachedResult:
    key: str
    body: bytes
    content_type: str
    etag: str | None
    #: HIT / MISS / REVALIDATED_304 / REVALIDATED_200 /
    #: REVALIDATED_304_GENERATION_REJECTED / REVALIDATED_200_GENERATION_REJECTED /
    #: MISS_LATE_REJECTED / STALE_FALLBACK
    cache_status: str
    #: committed / rejected / none
    commit: str
    generation: int
    expires_at: float
    origin_request_id: str | None = None
    note: str = ""


class CacheStore:
    def __init__(self, default_max_age: int = 10) -> None:
        self._entries: dict[str, Entry] = {}
        self.default_max_age = default_max_age
        self.metrics: dict[str, int] = {
            "hit": 0,
            "miss": 0,
            "revalidate_304": 0,
            "revalidate_200": 0,
            "joined_singleflight": 0,
            "stale_fallback": 0,
            "commit_rejected_generation": 0,
            "invalidations": 0,
            "force_expire": 0,
        }

    # ------------------------------------------------------------------ #
    # 管理操作
    # ------------------------------------------------------------------ #
    def clear(self, reason: str = "manual-clear") -> int:
        """清空全部条目；对在途条目做代次 +1，使其迟到提交被拒绝。"""
        for entry in self._entries.values():
            entry.generation += 1
        removed = len(self._entries)
        self._entries.clear()
        self.metrics["invalidations"] += 1
        return removed

    # 语义别名：换版时调用，等价于全局失效
    def invalidate_all(self, reason: str) -> int:
        return self.clear(reason)

    def invalidate(self, key: str) -> bool:
        entry = self._entries.pop(key, None)
        if entry is None:
            return False
        entry.generation += 1
        self.metrics["invalidations"] += 1
        return True

    def expire(self, key: str) -> bool:
        """把条目标记为过期（保留正文/ETag 以触发 ETag 复验）。"""
        entry = self._entries.get(key)
        if entry is None:
            return False
        entry.expires_at = 0.0
        self.metrics["force_expire"] += 1
        return True

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        entries: list[dict[str, Any]] = []
        for entry in self._entries.values():
            if entry.inflight is not None:
                state = "revalidating"
            elif entry.body is not None and now < entry.expires_at:
                state = "fresh"
            else:
                state = "stale"
            body = entry.body or b""
            entries.append(
                {
                    "key": entry.key,
                    "state": state,
                    "etag": entry.etag,
                    "generation": entry.generation,
                    "waiters": entry.waiters,
                    "body_bytes": len(body),
                    "body_sha256_16": hashlib.sha256(body).hexdigest()[:16],
                    "body_preview": body[:120].decode("utf-8", "replace").replace("\n", " ⏎ "),
                    "max_age": entry.max_age,
                    "expires_in_s": round(max(0.0, entry.expires_at - now), 2),
                    "last_outcome": entry.last_outcome,
                    "origin_request_id": entry.origin_request_id,
                }
            )
        return {"metrics": dict(self.metrics), "entry_count": len(entries), "entries": entries}

    # ------------------------------------------------------------------ #
    # 读路径
    # ------------------------------------------------------------------ #
    async def get_template(
        self,
        key: str,
        language_header: str | None,
        fetch_origin: FetchOrigin,
    ) -> CachedResult:
        now = time.time()
        entry = self._entries.get(key)

        # 1) 新鲜直接命中
        if entry is not None and entry.inflight is None and entry.body is not None and now < entry.expires_at:
            self.metrics["hit"] += 1
            return self._to_result(entry, "HIT", "committed", entry.generation)

        # 2) 已有同键在途复验 -> 加入单飞，共享同一个结果
        if entry is not None and entry.inflight is not None:
            self.metrics["joined_singleflight"] += 1
            entry.waiters += 1
            try:
                return await entry.inflight
            finally:
                entry.waiters -= 1

        # 3) 成为 leader（以上判断到此处之间无 await，事件循环内不会有协程穿插）
        if entry is None:
            entry = Entry(key=key, max_age=self.default_max_age)
            self._entries[key] = entry

        loop = asyncio.get_running_loop()
        future: asyncio.Future[CachedResult] = loop.create_future()
        entry.inflight = future
        generation_at_start = entry.generation

        try:
            if entry.body is None:
                result = await self._load_full(entry, language_header, generation_at_start, fetch_origin)
            else:
                result = await self._revalidate(entry, language_header, generation_at_start, fetch_origin)
            if not future.done():
                future.set_result(result)
            return result
        except BaseException as exc:  # 包括上游不可达等，需唤醒所有等待者
            if not future.done():
                future.set_exception(exc)
            raise
        finally:
            entry.inflight = None

    # ------------------------------------------------------------------ #
    # 回源实现
    # ------------------------------------------------------------------ #
    def _commit(self, entry: Entry, resp: OriginResponse, now: float) -> None:
        entry.body = resp.body
        entry.etag = resp.headers.get("etag")
        entry.content_type = resp.headers.get("content-type", entry.content_type)
        entry.origin_request_id = resp.headers.get("x-origin-request-id", entry.origin_request_id)
        entry.updated_at = now
        entry.cache_control = resp.headers.get("cache-control", "")
        entry.max_age = parse_max_age(entry.cache_control, entry.max_age or self.default_max_age)
        entry.expires_at = now + entry.max_age
        entry.last_outcome = "200"

    def _apply_revalidation_freshness(self, entry: Entry, resp: OriginResponse, now: float) -> None:
        cc = resp.headers.get("cache-control", "")
        if cc:
            entry.cache_control = cc
            entry.max_age = parse_max_age(cc, entry.max_age or self.default_max_age)
        entry.expires_at = now + entry.max_age

    def _to_result(
        self,
        entry: Entry,
        cache_status: str,
        commit: str,
        generation: int,
        *,
        body_override: bytes | None = None,
        note: str = "",
    ) -> CachedResult:
        return CachedResult(
            key=entry.key,
            body=entry.body if body_override is None else body_override,
            content_type=entry.content_type,
            etag=entry.etag,
            cache_status=cache_status,
            commit=commit,
            generation=generation,
            expires_at=entry.expires_at,
            origin_request_id=entry.origin_request_id,
            note=note,
        )

    async def _load_full(
        self,
        entry: Entry,
        language_header: str | None,
        generation_at_start: int,
        fetch_origin: FetchOrigin,
    ) -> CachedResult:
        resp = await fetch_origin(language_header, None)
        now = time.time()
        if resp.status != 200:
            raise OriginUpstreamError(f"首次拉取模板失败：源站状态 {resp.status}")

        if entry.generation != generation_at_start:
            # 首拉期间缓存被换版流程失效（理论上条目可能已被摘除）：不提交。
            self.metrics["commit_rejected_generation"] += 1
            return CachedResult(
                key=entry.key,
                body=resp.body,
                content_type=resp.headers.get("content-type", entry.content_type),
                etag=resp.headers.get("etag"),
                cache_status="MISS_LATE_REJECTED",
                commit="rejected",
                generation=generation_at_start,
                expires_at=0.0,
                origin_request_id=resp.headers.get("x-origin-request-id"),
                note="首次回源期间缓存代次已失效，结果仅返回本次请求",
            )

        self._commit(entry, resp, now)
        self.metrics["miss"] += 1
        return self._to_result(entry, "MISS", "committed", generation_at_start)

    async def _revalidate(
        self,
        entry: Entry,
        language_header: str | None,
        generation_at_start: int,
        fetch_origin: FetchOrigin,
    ) -> CachedResult:
        # ★ 发起复验瞬间选中的正文与 ETag 快照。
        #   此后无论换版、摘除还是别的协程如何改动条目，304 续用的都只能是它。
        selected_body: bytes = entry.body or b""
        selected_etag = entry.etag

        try:
            resp = await fetch_origin(language_header, selected_etag)
        except OriginUpstreamError as exc:
            # 源站故障：若有旧正文，降级返回发起时选中的正文（stale-while-error）
            self.metrics["stale_fallback"] += 1
            return CachedResult(
                key=entry.key,
                body=selected_body,
                content_type=entry.content_type,
                etag=selected_etag,
                cache_status="STALE_FALLBACK",
                commit="none",
                generation=generation_at_start,
                expires_at=entry.expires_at,
                origin_request_id=entry.origin_request_id,
                note=f"源站复验不可用，沿用发起复验时选中的正文：{exc}",
            )

        now = time.time()

        if resp.status == 304:
            self.metrics["revalidate_304"] += 1
            if entry.generation != generation_at_start:
                # 迟到的 304 撞上换版失效：绝不回写缓存（尤其不能让公版重新入缓存）。
                self.metrics["commit_rejected_generation"] += 1
                return CachedResult(
                    key=entry.key,
                    body=selected_body,  # 本次调用方仍拿到发起时选中的正文
                    content_type=entry.content_type,
                    etag=selected_etag,
                    cache_status="REVALIDATED_304_GENERATION_REJECTED",
                    commit="rejected",
                    generation=generation_at_start,
                    expires_at=entry.expires_at,
                    origin_request_id=entry.origin_request_id,
                    note="304 迟到且复验期间已换版/失效：仅返回发起时选中正文，未写回缓存",
                )

            # 正常 304：续用 selected_body（显式赋值也保证不引用“可能被换过”的新正文）
            entry.body = selected_body
            new_etag = resp.headers.get("etag")
            if new_etag:
                entry.etag = new_etag
            if resp.headers.get("x-origin-request-id"):
                entry.origin_request_id = resp.headers["x-origin-request-id"]
            self._apply_revalidation_freshness(entry, resp, now)
            entry.updated_at = now
            entry.last_outcome = "304"
            return self._to_result(
                entry,
                "REVALIDATED_304",
                "committed",
                generation_at_start,
                body_override=selected_body,
                note="304：续用发起复验时选中的正文，并按新 max-age 续期",
            )

        if resp.status == 200:
            self.metrics["revalidate_200"] += 1
            if entry.generation != generation_at_start:
                # 复验期间源站已发新版、网关也已换版失效：迟到的 200 同样不得入缓存。
                self.metrics["commit_rejected_generation"] += 1
                return CachedResult(
                    key=entry.key,
                    body=resp.body,
                    content_type=resp.headers.get("content-type", entry.content_type),
                    etag=resp.headers.get("etag"),
                    cache_status="REVALIDATED_200_GENERATION_REJECTED",
                    commit="rejected",
                    generation=generation_at_start,
                    expires_at=0.0,
                    origin_request_id=resp.headers.get("x-origin-request-id"),
                    note="复验期间发生换版：迟到的新正文只返回本次请求，不写入缓存",
                )
            self._commit(entry, resp, now)
            return self._to_result(entry, "REVALIDATED_200", "committed", generation_at_start)

        # 5xx / 其它状态：不更新缓存，降级沿用选中的旧正文
        self.metrics["stale_fallback"] += 1
        return CachedResult(
            key=entry.key,
            body=selected_body,
            content_type=entry.content_type,
            etag=selected_etag,
            cache_status="STALE_FALLBACK",
            commit="none",
            generation=generation_at_start,
            expires_at=entry.expires_at,
            origin_request_id=entry.origin_request_id,
            note=f"源站复验返回 {resp.status}，沿用发起时选中的旧正文",
        )

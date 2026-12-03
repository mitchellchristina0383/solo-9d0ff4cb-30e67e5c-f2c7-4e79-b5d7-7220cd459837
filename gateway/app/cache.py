"""Vary: Accept-Language / Accept-Encoding 感知的网关缓存 + 同语言单飞 ETag 复验。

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

gzip 变体缓存（同一正文只压缩一次）另有三条不变量：

4. **压缩单飞 + 复用**：每个条目最多缓存一份对应当前正文的 gzip 字节
   （``entry.gzip_*``）。第一个接受 gzip 的请求成为压缩 leader，并发请求
   await 同一个 ``gzip_inflight`` Future；304 续期不换正文，gzip 变体继续有效；
   只有 200 提交新正文（``_commit``）才作废旧变体。identity 请求完全不触碰
   压缩路径，绝不等待压缩。

5. **迟到压缩不回写**：压缩 leader 记录 ``(generation, entry, selected_body)``
   快照，完成时三者任一失效（换版/清缓存代次变化、条目被摘除、正文被 200
   替换）都**不**把压缩结果写回条目；结果只交给已经选中这份正文的在途请求，
   响应标记 ``Cache-Control: no-store``，用完即释放。

6. **两种格式各自的强 ETag**：identity 响应沿用源站强 ETag；gzip 响应用
   派生强 ETag（``"zh-1" -> "zh-1-gz"``）。回源复验永远只带源站 ETag。
"""
from __future__ import annotations

import asyncio
import hashlib
import time
from dataclasses import dataclass, field, replace
from typing import Any, Awaitable, Callable

from .encoding import accepts_gzip, derive_gzip_etag, gzip_compress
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
    # ---- gzip 变体缓存（始终对应当前 body；_commit 新正文时整体作废） ----
    #: 已压缩字节；None = 尚未为本正文压缩过
    gzip_body: bytes | None = None
    #: gzip 变体的强 ETag（由源站 ETag 派生）
    gzip_etag: str | None = None
    #: 压缩后是否更小（更小才向终端发送 gzip）；判定结果同样按正文缓存
    gzip_usable: bool = False
    #: 在途压缩单飞 Future；同一正文同一时刻至多一个压缩任务
    gzip_inflight: asyncio.Future["GzipOutcome"] | None = None
    gzip_waiters: int = 0


@dataclass
class GzipOutcome:
    """一次压缩的结果（leader 与所有单飞等待者共享同一份）。"""

    #: 压缩后是否更小
    usable: bool
    #: 完成时正文是否已失效（换版/清缓存/被 200 替换）——迟到的结果不回写缓存
    late: bool
    body: bytes
    etag: str | None
    identity_len: int
    gzip_len: int


@dataclass
class CachedResult:
    key: str
    body: bytes
    content_type: str
    #: 当前所发格式对应的强 ETag：identity=源站 ETag；gzip=派生 ETag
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
    # ---- 编码协商结果（apply_encoding 填充；identity 单飞共享对象绝不被改写，
    #      每个请求拿到的是 replace() 出来的私有副本） ----
    #: 实际发送的编码：identity / gzip
    content_encoding: str = "identity"
    #: 源站（identity）强 ETag，观测用；回源复验只用这个值
    identity_etag: str | None = None
    #: not-accepted / hit / compressed / shared / late / not-smaller / uncached
    gzip_status: str = "not-accepted"
    #: False 时响应必须带 Cache-Control: no-store（迟到/未入缓存的结果）
    cacheable: bool = True
    #: 内部：提交该正文的缓存条目（非 committed 结果为 None，不走变体缓存）
    entry: Entry | None = field(default=None, repr=False, compare=False)


class CacheStore:
    def __init__(self, default_max_age: int = 10, gzip_delay_ms: int = 0) -> None:
        self._entries: dict[str, Entry] = {}
        self.default_max_age = default_max_age
        #: 人为压缩延迟（毫秒），仅用于演练“迟到压缩”竞态；生产为 0。
        self.gzip_delay_ms = max(0, gzip_delay_ms)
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
            # ---- gzip 变体缓存 ----
            "gzip_compressions": 0,       # 实际执行的压缩次数（同一正文只压一次）
            "gzip_hit": 0,                # 直接复用条目内已缓存的 gzip 变体
            "gzip_shared": 0,             # 加入在途压缩单飞的请求数
            "gzip_late_rejected": 0,      # 压缩完成时正文已失效：不回写、用完即释放
            "gzip_not_smaller": 0,        # 压缩后不小于原文：按正文判定一次后走 identity
            "gzip_uncached": 0,           # 未入缓存正文（迟到拒绝/stale 降级）的逐请求压缩
            "gzip_served": 0,             # 实际以 gzip 发出的响应数
            "gzip_bytes_saved": 0,        # 累计为终端节省的字节（identity 长 - gzip 长）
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
            if entry.gzip_inflight is not None:
                gzip_state = "compressing"
            elif entry.gzip_body is not None:
                gzip_state = "ready" if entry.gzip_usable else "not-smaller"
            else:
                gzip_state = "none"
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
                    "gzip_state": gzip_state,
                    "gzip_bytes": len(entry.gzip_body) if entry.gzip_body is not None else None,
                    "gzip_etag": entry.gzip_etag,
                    "gzip_waiters": entry.gzip_waiters,
                }
            )
        return {
            "metrics": dict(self.metrics),
            "gzip_delay_ms": self.gzip_delay_ms,
            "entry_count": len(entries),
            "entries": entries,
        }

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
        # 新正文提交：旧正文的 gzip 变体全部作废；在途压缩与条目解除关联——
        # 它的提交校验（entry.body is selected_body）会失败，结果按“迟到”处理，
        # 只交给已经选中旧正文的在途请求（no-store），不写回新条目状态。
        entry.gzip_body = None
        entry.gzip_etag = None
        entry.gzip_usable = False
        entry.gzip_inflight = None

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
            entry=entry,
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
                cacheable=False,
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
                    cacheable=False,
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
                    cacheable=False,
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

    # ------------------------------------------------------------------ #
    # 编码协商：identity 照常（绝不等待压缩）；gzip 变体单飞压缩 + 按正文缓存
    # ------------------------------------------------------------------ #
    async def apply_encoding(self, result: CachedResult, accept_encoding: str | None) -> CachedResult:
        """按终端 ``Accept-Encoding`` 把 identity 结果转换为最终响应结果。

        规则（与需求逐条对应）：
        - 终端不接受 gzip -> 原样返回 identity，完全不触碰压缩路径；
        - 接受 gzip 且压缩后更小 -> 发送 gzip，使用派生强 ETag；
        - 压缩后不更小 -> 仍发 identity（判定结果随正文缓存，不再重复压缩）；
        - 同一正文只压缩一次：并发请求单飞共享，304 续期后继续复用；
        - 换版/清缓存后迟到的压缩结果只交给已选中该正文的在途请求，
          响应 ``cacheable=False``（no-store），不写回缓存、用完即释放。
        """
        base = replace(result, identity_etag=result.etag)
        if not accepts_gzip(accept_encoding):
            return replace(base, gzip_status="not-accepted")

        entry = base.entry
        # 非缓存提交的正文（迟到拒绝 / stale 降级），或结果生成后条目正文已被替换：
        # 不进变体缓存，逐请求压缩，响应一律 no-store。
        if entry is None or entry.body is not base.body:
            return await self._compress_uncached(base)

        # 1) 本正文已有缓存的压缩判定 -> 直接复用（304 续期后同样走这里）
        if entry.gzip_body is not None:
            if entry.gzip_usable:
                self.metrics["gzip_hit"] += 1
                return self._gzip_hit_result(base, entry)
            return replace(base, gzip_status="not-smaller")

        # 2) 同一正文已有在途压缩 -> 加入单飞，共享同一个结果
        inflight = entry.gzip_inflight
        if inflight is not None:
            self.metrics["gzip_shared"] += 1
            entry.gzip_waiters += 1
            try:
                outcome = await inflight
            finally:
                entry.gzip_waiters -= 1
            return self._apply_gzip_outcome(base, outcome, shared=True)

        # 3) 成为压缩 leader（以上判断到此处无 await，事件循环内不会穿插）
        return await self._compress_lead(entry, base)

    def _gzip_hit_result(self, base: CachedResult, entry: Entry) -> CachedResult:
        assert entry.gzip_body is not None
        self.metrics["gzip_served"] += 1
        self.metrics["gzip_bytes_saved"] += len(base.body) - len(entry.gzip_body)
        return replace(
            base,
            body=entry.gzip_body,
            etag=entry.gzip_etag,
            content_encoding="gzip",
            gzip_status="hit",
        )

    def _apply_gzip_outcome(self, base: CachedResult, outcome: GzipOutcome, *, shared: bool) -> CachedResult:
        if not outcome.usable:
            return replace(base, gzip_status="not-smaller")
        self.metrics["gzip_served"] += 1
        self.metrics["gzip_bytes_saved"] += outcome.identity_len - outcome.gzip_len
        if outcome.late:
            # 迟到压缩：只供本次（已选中该正文的）请求使用，不可缓存，不写回条目
            return replace(
                base,
                body=outcome.body,
                etag=outcome.etag,
                content_encoding="gzip",
                gzip_status="late",
                cacheable=False,
            )
        return replace(
            base,
            body=outcome.body,
            etag=outcome.etag,
            content_encoding="gzip",
            gzip_status="shared" if shared else "compressed",
        )

    async def _compress_lead(self, entry: Entry, base: CachedResult) -> CachedResult:
        """压缩 leader：对发起时选中的正文做确定性压缩，并按代次/正文快照提交。"""
        loop = asyncio.get_running_loop()
        future: asyncio.Future[GzipOutcome] = loop.create_future()
        entry.gzip_inflight = future
        selected_body: bytes = base.body
        generation_at_start = entry.generation
        key = entry.key
        try:
            if self.gzip_delay_ms > 0:
                # 人为延迟仅用于演练“迟到压缩”竞态（异步睡眠，不阻塞事件循环）
                await asyncio.sleep(self.gzip_delay_ms / 1000.0)
            compressed = gzip_compress(selected_body)
            self.metrics["gzip_compressions"] += 1
            usable = len(compressed) < len(selected_body)
            if not usable:
                self.metrics["gzip_not_smaller"] += 1
            gz_etag = derive_gzip_etag(base.identity_etag or base.etag, compressed)

            # 提交校验：换版/清缓存（代次变化、条目被摘除）或正文已被 200 替换，
            # 都视为迟到 —— 不写回缓存，结果只交给在途请求（no-store）。
            still_current = (
                entry.generation == generation_at_start
                and self._entries.get(key) is entry
                and entry.body is selected_body
            )
            if still_current:
                entry.gzip_body = compressed
                entry.gzip_etag = gz_etag
                entry.gzip_usable = usable
                late = False
            else:
                late = True
                self.metrics["gzip_late_rejected"] += 1

            outcome = GzipOutcome(
                usable=usable,
                late=late,
                body=compressed,
                etag=gz_etag,
                identity_len=len(selected_body),
                gzip_len=len(compressed),
            )
            if not future.done():
                future.set_result(outcome)
            return self._apply_gzip_outcome(base, outcome, shared=False)
        except BaseException as exc:  # 唤醒所有压缩等待者
            if not future.done():
                future.set_exception(exc)
            raise
        finally:
            # 只摘除“自己这个”future：正文被 200 替换后可能已有新一轮压缩挂上
            if entry.gzip_inflight is future:
                entry.gzip_inflight = None

    async def _compress_uncached(self, base: CachedResult) -> CachedResult:
        """对未入缓存的正文（迟到拒绝 / stale 降级）逐请求压缩：不缓存、no-store。"""
        if self.gzip_delay_ms > 0:
            await asyncio.sleep(self.gzip_delay_ms / 1000.0)
        compressed = gzip_compress(base.body)
        self.metrics["gzip_uncached"] += 1
        if len(compressed) >= len(base.body):
            return replace(base, gzip_status="not-smaller")
        gz_etag = derive_gzip_etag(base.identity_etag or base.etag, compressed)
        self.metrics["gzip_served"] += 1
        self.metrics["gzip_bytes_saved"] += len(base.body) - len(compressed)
        return replace(
            base,
            body=compressed,
            etag=gz_etag,
            content_encoding="gzip",
            gzip_status="uncached",
            cacheable=False,
        )

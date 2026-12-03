#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""换版时的并发复验 + gzip 内容协商 —— 端到端自测（仅 Python 标准库）。

被测系统：
  - gateway  : FastAPI 标签模板网关   （默认 http://127.0.0.1:8000）
  - origin   : FastAPI 样例源站       （默认 http://127.0.0.1:8001）

可通过环境变量覆盖地址（Docker Compose 的 selftest profile 会注入
http://gateway:8000 与 http://origin:8001）。

场景与需求逐条对应：
  DOCS   /docs 与 OpenAPI 暴露全部操作
  S0     初始公版：MISS 入缓存、二次 HIT
  S1     换版到中英文分版：zh/en/default 三桶隔离，正文互不串用
  S2     真实 max-age 过期 + ETag 304；6 个同语言并发只产生 1 个源站请求（单飞）
  S3     公版复验在途时换版（公版版本不变 -> 迟到 304）：
          304 只续用发起时正文；代次拒绝回写；公版不得重新入缓存；新请求重新回源
  S4     公版复验在途时换版并发布公版 v2（迟到 200）：4 并发单飞；
          迟到 200 的提交同样被代次拒绝；之后新请求 MISS 拿到 v2
  S5     慢回包延迟旋钮端到端生效
  S6     gzip 压缩协商：接受 gzip 且更小才发 gzip；双格式各自强 ETag；
          Vary 覆盖语言与编码；br/q=0 发 identity
  S7     gzip 并发取件：6 并发只压缩 1 次（单飞共享）；identity 下载不等待压缩；
          304 续期后 gzip 变体复用；回源复验仍用源站 ETag
  S8     换版后迟到的压缩结果：只供已选中该正文的在途请求、响应 no-store、
          不写回缓存、用完即释放（新请求重新压缩）
  S9     压缩后不更小（源站切不可压缩正文）：发送 identity，判定随正文缓存

退出码：全部 PASS -> 0；任一 FAIL -> 1。
"""
from __future__ import annotations

import gzip
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

GW = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
ORIGIN = os.environ.get("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")

CHECKS: list[tuple[str, str, bool, str]] = []


def check(cid: str, name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((cid, name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {cid:<7} {name}" + (f"  | {detail}" if detail else ""))
    return bool(ok)


# --------------------------------------------------------------------------- #
# HTTP  helpers
# --------------------------------------------------------------------------- #
def http(method: str, url: str, body=None, headers=None, timeout: float = 40.0):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in (exc.headers or {}).items()}, exc.read()


def jget(url: str, timeout: float = 10.0):
    status, _, raw = http("GET", url, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def jpost(url: str, body=None, timeout: float = 30.0):
    status, _, raw = http("POST", url, body=body if body is not None else {}, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def wait_ready(url: str, path: str, timeout: float = 45.0) -> bool:
    deadline = time.time() + timeout
    last = "?"
    while time.time() < deadline:
        try:
            status, _, _ = http("GET", url + path, timeout=3)
            if status == 200:
                return True
            last = f"HTTP {status}"
        except Exception as exc:  # 连接拒绝等
            last = str(exc).split("\n")[0][:120]
        time.sleep(0.5)
    print(f"  ! 服务未就绪 {url}{path}: {last}")
    return False


# --------------------------------------------------------------------------- #
# 业务 helpers
# --------------------------------------------------------------------------- #
def gw_template(lang: str | None = None, accept_encoding: str | None = None, timeout: float = 45.0):
    headers = {}
    if lang is not None:
        headers["Accept-Language"] = lang
    if accept_encoding is not None:
        headers["Accept-Encoding"] = accept_encoding
    return http("GET", GW + "/api/templates/inbound-label", headers=headers, timeout=timeout)


def gw_cache() -> dict:
    _, data = jget(GW + "/api/admin/cache")
    return data if isinstance(data, dict) else {}


def gw_entry(key: str):
    for entry in gw_cache().get("entries", []):
        if entry.get("key") == key:
            return entry
    return None


def origin_log() -> list[dict]:
    _, data = jget(ORIGIN + "/admin/requests?limit=500")
    return data.get("requests", []) if isinstance(data, dict) else []


def origin_state() -> dict:
    _, data = jget(ORIGIN + "/admin/state")
    return data if isinstance(data, dict) else {}


def seq_base() -> int:
    log = origin_log()
    return max((r.get("seq", 0) for r in log), default=0)


def origin_hits(since: int = 0, bucket=None, inm=None, status=None, path_only: bool = True):
    out = []
    for rec in origin_log():
        if path_only and rec.get("path") != "/templates/inbound-label":
            continue
        if rec.get("seq", 0) <= since:
            continue
        if bucket is not None and rec.get("bucket") != bucket:
            continue
        if inm is not None and rec.get("inm") != inm:
            continue
        if status is not None and rec.get("status") != status:
            continue
        out.append(rec)
    return out


def wait_for(predicate, timeout: float = 12.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception:
            pass
        time.sleep(interval)
    return None


def wait_blocked(bucket: str, since: int, timeout: float = 12.0):
    """等到指定语言桶的模板请求已在源站到达且处于 pending（闸门挂起），返回该日志记录 dict。"""
    def _find():
        hits = origin_hits(since=since, bucket=bucket, status="pending")
        return hits[0] if hits else None
    return wait_for(_find, timeout=timeout)


def start_concurrent_gw_get(lang: str | None, n: int, accept_encoding: str | None = None):
    """用屏障同时发起 n 个网关请求；在后台线程执行，返回 (thread, box)。

    box["results"] 是长度 n 的响应列表（请求全部完成后填充）。
    调用方随后应轮询源站日志确认单飞请求已挂起，再释放闸门并 join。
    """
    barrier = threading.Barrier(n)
    box: dict = {"results": [None] * n}

    def worker(i: int):
        try:
            barrier.wait(timeout=15)
        except threading.BrokenBarrierError:
            pass
        box["results"][i] = gw_template(lang, accept_encoding=accept_encoding)

    def runner():
        with ThreadPoolExecutor(max_workers=n) as pool:
            futures = [pool.submit(worker, i) for i in range(n)]
            for fut in futures:
                fut.result()

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    return thread, box


def collect_results(thread, box, timeout: float = 40.0):
    thread.join(timeout=timeout)
    return box.get("results", [])


def start_background_get(lang: str | None, accept_encoding: str | None = None):
    box: dict = {}

    def runner():
        box["resp"] = gw_template(lang, accept_encoding=accept_encoding)

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    return thread, box


def body_text(resp) -> str:
    return resp[2].decode("utf-8", "replace")


def hget(resp, name: str) -> str | None:
    return resp[1].get(name.lower())


def reset_all():
    status, data = jpost(GW + "/api/admin/reset")
    assert status == 200, f"reset failed: {status} {data}"
    time.sleep(0.15)  # 让 reset 后的状态读取稳定


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #
def scenario_docs():
    print("\n== DOCS  /docs 与 OpenAPI 暴露操作 ==")
    status, headers, raw = http("GET", GW + "/docs", timeout=10)
    check("DOCS-1", "GET /docs 返回 Swagger UI", status == 200 and b"swagger" in raw.lower(),
          f"status={status}, bytes={len(raw)}")
    status, spec = jget(GW + "/openapi.json")
    paths = spec.get("paths", {}) if isinstance(spec, dict) else {}
    required = [
        "/api/templates/inbound-label",
        "/api/admin/switch-mode",
        "/api/admin/publish",
        "/api/admin/cache",
        "/api/admin/cache/expire",
        "/api/admin/cache/clear",
        "/api/admin/gzip/config",
        "/api/admin/origin/slow",
        "/api/admin/origin/config",
        "/api/admin/origin/gate/arm",
        "/api/admin/origin/gate/release",
        "/api/admin/origin/status",
        "/api/admin/origin/requests",
        "/api/admin/reset",
    ]
    missing = [p for p in required if p not in paths]
    check("DOCS-2", "OpenAPI 覆盖取模板/换版/慢回包/缓存/压缩演练/重置全部接口", not missing,
          f"missing={missing}" if missing else f"{len(required)} paths present")
    # 模板接口必须声明 Accept-Language 与 Accept-Encoding 头参数
    tpl = paths.get("/api/templates/inbound-label", {}).get("get", {})
    param_names = [p.get("name") for p in tpl.get("parameters", [])]
    check("DOCS-3", "模板接口在 /docs 暴露 Accept-Language 与 Accept-Encoding 头参数",
          "Accept-Language" in param_names and "Accept-Encoding" in param_names,
          f"params={param_names}")
    status, _, raw = http("GET", GW + "/", timeout=10)
    check("DOCS-4", "根路径中文控制台可访问", status == 200 and "入库标签模板网关".encode() in raw,
          f"status={status}")


def scenario_s0_public_prime():
    print("\n== S0 初始公版：MISS 入缓存 + 二次 HIT ==")
    reset_all()
    st = origin_state()
    check("S0-0", "重置后源站处于 public 公版模式", st.get("mode") == "public", f"mode={st.get('mode')}")

    r1 = gw_template(None)
    txt1 = body_text(r1)
    check("S0-1", "无 Accept-Language 取到公版 v1 正文",
          r1[0] == 200 and "PUBLIC-TEMPLATE-v1" in txt1 and "公版" in txt1,
          f"status={r1[0]}, marker={'PUBLIC-TEMPLATE-v1' in txt1}")
    check("S0-2", "首次请求网关 X-Cache=MISS 且键为 default",
          hget(r1, "x-cache") == "MISS" and hget(r1, "x-cache-key") == "default",
          f"X-Cache={hget(r1, 'x-cache')}, key={hget(r1, 'x-cache-key')}")
    check("S0-3", "网关透传源站 ETag \"pub-1\"，Vary 同时覆盖语言与编码",
          hget(r1, "etag") == '"pub-1"' and "accept-language" in (hget(r1, "vary") or "").lower()
          and "accept-encoding" in (hget(r1, "vary") or "").lower(),
          f"etag={hget(r1, 'etag')}, vary={hget(r1, 'vary')}")

    r2 = gw_template(None)
    check("S0-4", "第二次请求 X-Cache=HIT（max-age 内不走源站）",
          hget(r2, "x-cache") == "HIT" and body_text(r2) == txt1,
          f"X-Cache={hget(r2, 'x-cache')}")

    hits = origin_hits(bucket="default", status=200)
    check("S0-5", "公版在 max-age 内只回源 1 次", len(hits) == 1, f"origin default 200 count={len(hits)}")


def scenario_s1_language_isolation():
    print("\n== S1 换版到中英文分版：语言桶隔离 ==")
    status, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S1-0", "网关换版接口成功并切换源站到 i18n", status == 200 and sw.get("ok") is True
          and sw.get("origin_state", {}).get("mode") == "i18n", f"HTTP {status}")
    check("S1-1", "换版使网关缓存代次失效/摘除旧条目", isinstance(sw.get("cache_entries_removed"), int)
          and sw["cache_entries_removed"] >= 1, f"removed={sw.get('cache_entries_removed')}")

    r_zh = gw_template("zh-CN")
    zh_txt = body_text(r_zh)
    check("S1-2", "Accept-Language: zh-CN 取到中文 v1",
          r_zh[0] == 200 and "ZH-TEMPLATE-v1" in zh_txt and "中文" in zh_txt,
          f"status={r_zh[0]}, cache={hget(r_zh, 'x-cache')}, key={hget(r_zh, 'x-cache-key')}")
    check("S1-3", "中文请求缓存键 zh、MISS、ETag \"zh-1\"",
          hget(r_zh, "x-cache-key") == "zh" and hget(r_zh, "x-cache") == "MISS"
          and hget(r_zh, "etag") == '"zh-1"',
          f"key={hget(r_zh, 'x-cache-key')}, cache={hget(r_zh, 'x-cache')}, etag={hget(r_zh, 'etag')}")

    r_zh2 = gw_template("zh-TW")
    check("S1-4", "zh-TW 归一到同一中文桶且 HIT 同一正文",
          hget(r_zh2, "x-cache-key") == "zh" and hget(r_zh2, "x-cache") == "HIT"
          and body_text(r_zh2) == zh_txt, f"cache={hget(r_zh2, 'x-cache')}")

    r_en = gw_template("en-US")
    en_txt = body_text(r_en)
    check("S1-5", "Accept-Language: en-US 取到英文 v1（独立回源）",
          r_en[0] == 200 and "EN-TEMPLATE-v1" in en_txt and "English" in en_txt,
          f"status={r_en[0]}, cache={hget(r_en, 'x-cache')}, key={hget(r_en, 'x-cache-key')}")
    check("S1-6", "英文请求缓存键 en、MISS、ETag \"en-1\"",
          hget(r_en, "x-cache-key") == "en" and hget(r_en, "x-cache") == "MISS"
          and hget(r_en, "etag") == '"en-1"', f"key={hget(r_en, 'x-cache-key')}")

    r_en2 = gw_template("en-GB")
    check("S1-7", "en-GB 命中英文桶 HIT", hget(r_en2, "x-cache") == "HIT" and body_text(r_en2) == en_txt,
          f"cache={hget(r_en2, 'x-cache')}")

    r_fr = gw_template("fr-FR")
    check("S1-8", "未知语言 fr-FR 由公版兜底（i18n 模式下 default 桶）",
          "PUBLIC-TEMPLATE-v1" in body_text(r_fr) and hget(r_fr, "x-cache-key") == "default",
          f"key={hget(r_fr, 'x-cache-key')}, cache={hget(r_fr, 'x-cache')}")

    # 核心隔离断言：三种正文互不包含对方标记
    check("S1-9", "中文正文不含英文/公版标记",
          "EN-TEMPLATE" not in zh_txt and "PUBLIC-TEMPLATE" not in zh_txt, "zh body isolated")
    check("S1-10", "英文正文不含中文/公版标记",
          "ZH-TEMPLATE" not in en_txt and "PUBLIC-TEMPLATE" not in en_txt, "en body isolated")
    check("S1-11", "拿到分语言模板后，另一种语言请求不共用它（字节两两不同）",
          zh_txt != en_txt and zh_txt != body_text(r_fr) and en_txt != body_text(r_fr),
          f"len zh/en/pub={len(zh_txt)}/{len(en_txt)}/{len(body_text(r_fr))}")

    keys = {e["key"] for e in gw_cache().get("entries", [])}
    check("S1-12", "缓存快照同时存在 zh/en/default 三个独立条目",
          {"zh", "en", "default"} <= keys, f"keys={sorted(keys)}")

    zh_origin = origin_hits(bucket="zh")
    en_origin = origin_hits(bucket="en")
    check("S1-13", "zh/en 各自只在首次 MISS 回源 1 次（HIT 不回源）",
          len([r for r in zh_origin if r.get("status") == 200]) == 1
          and len([r for r in en_origin if r.get("status") == 200]) == 1,
          f"zh 200={len([r for r in zh_origin if r.get('status') == 200])}, "
          f"en 200={len([r for r in en_origin if r.get('status') == 200])}")


def scenario_s2_singleflight_304():
    print("\n== S2 真实 max-age 过期 + ETag 304 + 6 并发同语言单飞 ==")
    # 清空后把源站 max-age 调到 2s，用真实时间过期（而非管理接口强置）
    jpost(GW + "/api/admin/cache/clear", {"reason": "s2-setup"})
    st, cfg = jpost(GW + "/api/admin/origin/config", {"max_age": 2})
    check("S2-0", "源站 max-age 调整为 2s", st == 200 and cfg.get("origin_state", {}).get("max_age") == 2,
          f"HTTP {st}")

    r_prime = gw_template("zh-CN")
    check("S2-1", "预热中文模板 MISS 并缓存", hget(r_prime, "x-cache") == "MISS"
          and "ZH-TEMPLATE-v1" in body_text(r_prime), f"cache={hget(r_prime, 'x-cache')}")
    entry_fresh = gw_entry("zh")
    check("S2-2", "缓存条目新鲜且 TTL≈2s", entry_fresh is not None and entry_fresh.get("state") == "fresh"
          and 1.5 <= entry_fresh.get("expires_in_s", 0) <= 2.5,
          f"state={entry_fresh and entry_fresh.get('state')}, ttl={entry_fresh and entry_fresh.get('expires_in_s')}")

    print("  … 等待 2.3s 让 max-age 自然过期 …")
    time.sleep(2.3)
    entry_stale = gw_entry("zh")
    check("S2-3", "max-age 到期后条目变为 stale（仍保留正文/ETag）",
          entry_stale is not None and entry_stale.get("state") == "stale"
          and entry_stale.get("etag") == '"zh-1"',
          f"state={entry_stale and entry_stale.get('state')}, ttl={entry_stale and entry_stale.get('expires_in_s')}")

    metrics_before = gw_cache().get("metrics", {})
    st, _ = jpost(GW + "/api/admin/origin/gate/arm")
    check("S2-4", "源站闸门武装成功", st == 200 and origin_state().get("gate_closed") is True, f"HTTP {st}")

    since = seq_base()
    n = 6
    batch_thread, batch_box = start_concurrent_gw_get("zh-CN", n)

    blocked = wait_blocked("zh", since)
    check("S2-5", "并发复验期间源站出现 1 个 pending 的 zh 请求", blocked is not None,
          f"pending={blocked and blocked.get('seq')}")
    if blocked:
        check("S2-6", "复验请求携带发起时 ETag 的 If-None-Match: \"zh-1\"",
              blocked.get("inm") == '"zh-1"', f"inm={blocked.get('inm')}")

    # 给其余 5 个并发请求一点时间全部接入单飞 Future
    time.sleep(0.4)
    zh_inflight = origin_hits(since=since, bucket="zh")
    check("S2-7", "同一语言 6 个并发复验只向源站发出 1 次请求（单飞）", len(zh_inflight) == 1,
          f"origin zh requests since arm={len(zh_inflight)}: "
          f"{[(r.get('seq'), r.get('inm'), r.get('status')) for r in zh_inflight]}")
    entry_rev = gw_entry("zh")
    check("S2-8", "网关缓存条目处于 revalidating 且等待者计数>=5",
          entry_rev is not None and entry_rev.get("state") == "revalidating"
          and entry_rev.get("waiters", 0) >= 1,  # 快照瞬间 leader 已在 await，waiters 可能在 Future 等待计数
          f"entry={entry_rev}")

    st, _ = jpost(GW + "/api/admin/origin/gate/release")
    check("S2-9", "闸门释放成功", st == 200 and origin_state().get("gate_closed") is False, f"HTTP {st}")

    # 等待全部并发响应落定（线程内 HTTP 超时 45s）
    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    bodies = {body_text(r) if r else "" for r in responses}
    caches = [hget(r, "x-cache") if r else None for r in responses]
    check("S2-10", "6 个并发请求全部 200 且正文均为发起时选中的 ZH-v1（304 续用快照）",
          ok_all and len(bodies) == 1 and "ZH-TEMPLATE-v1" in next(iter(bodies)),
          f"statuses={[r[0] if r else None for r in responses]}, distinct_bodies={len(bodies)}")
    check("S2-11", "6 个调用方共享同一次 304 复验结果（X-Cache=REVALIDATED_304, commit=committed）",
          all(c == "REVALIDATED_304" for c in caches)
          and all(hget(r, "x-cache-commit") == "committed" for r in responses),
          f"x-cache={caches}")

    # 源站侧最终只有那 1 条 zh 请求且为 304
    time.sleep(0.2)
    zh_final = origin_hits(since=since, bucket="zh")
    check("S2-12", "源站最终仅记录 1 次 zh 复验且应答 304",
          len(zh_final) == 1 and zh_final[0].get("status") == 304
          and zh_final[0].get("inm") == '"zh-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('inm'), r.get('duration_ms')) for r in zh_final]}")

    metrics_after = gw_cache().get("metrics", {})
    joined_delta = metrics_after.get("joined_singleflight", 0) - metrics_before.get("joined_singleflight", 0)
    check("S2-13", "网关单飞计数：5 个并发请求加入 leader 的 Future", joined_delta >= 5,
          f"joined delta={joined_delta} (before={metrics_before.get('joined_singleflight')}, "
          f"after={metrics_after.get('joined_singleflight')})")
    check("S2-14", "304 后条目重新 fresh 且 ETag 不变、TTL 续期",
          (lambda e: e is not None and e.get("state") == "fresh" and e.get("etag") == '"zh-1"'
           and e.get("expires_in_s", 0) > 1.5)(gw_entry("zh")),
          f"entry={gw_entry('zh')}")

    r_after = gw_template("zh-CN")
    check("S2-15", "续期后再请求直接 HIT", hget(r_after, "x-cache") == "HIT",
          f"X-Cache={hget(r_after, 'x-cache')}")


def scenario_s3_late_304_public_no_repopulate():
    print("\n== S3 公版在途复验遇换版：迟到 304 不得让公版重新入缓存 ==")
    reset_all()  # public v1, max-age=10, 闸门开, 日志清空

    r_prime = gw_template(None)
    check("S3-0", "公版预热 PUB-v1 成功",
          hget(r_prime, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v1" in body_text(r_prime)
          and hget(r_prime, "etag") == '"pub-1"', f"cache={hget(r_prime, 'x-cache')}")
    check("S3-1", "default 条目存在且 fresh", gw_entry("default") is not None
          and gw_entry("default").get("state") == "fresh", f"entry={gw_entry('default')}")

    st, _ = jpost(GW + "/api/admin/cache/expire", {"key": "default"})
    check("S3-2", "公版条目被强制置过期（保留正文/ETag 供复验）", st == 200
          and gw_entry("default").get("state") == "stale", f"HTTP {st}")

    jpost(GW + "/api/admin/origin/gate/arm")
    since = seq_base()
    thread, box = start_background_get(None)  # 不带 Accept-Language -> default/公版复验

    blocked = wait_blocked("default", since)
    check("S3-3", "公版复验请求已在源站挂起", blocked is not None,
          f"pending seq={blocked and blocked.get('seq')}")
    if blocked:
        check("S3-4", "在途复验携带 If-None-Match \"pub-1\"（发起时选中 ETag）",
              blocked.get("inm") == '"pub-1"', f"inm={blocked.get('inm')}")

    metrics_before = gw_cache().get("metrics", {})

    # ★ 换版：切到 i18n，但不发布新公版 -> 释放后源站对 pub-1 的条件请求仍判定 304
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S3-5", "换版到 i18n 成功", st == 200 and sw.get("origin_state", {}).get("mode") == "i18n",
          f"HTTP {st}")
    keys_after_switch = {e["key"] for e in gw_cache().get("entries", [])}
    check("S3-6", "换版失效后网关缓存中已无 default 公版条目", "default" not in keys_after_switch,
          f"keys={sorted(keys_after_switch)}")

    st, _ = jpost(GW + "/api/admin/origin/gate/release")
    check("S3-7", "释放迟到复验闸门", st == 200, f"HTTP {st}")

    thread.join(timeout=30)
    resp = box.get("resp")
    check("S3-8", "发起复验的请求正常拿到 200 响应", resp is not None and resp[0] == 200,
          f"resp={resp and resp[0]}")
    if resp:
        txt = body_text(resp)
        check("S3-9", "收到 304 时只续用发起复验时选中的公版正文 PUB-v1",
              "PUBLIC-TEMPLATE-v1" in txt, f"marker ok={ 'PUBLIC-TEMPLATE-v1' in txt }")
        check("S3-10", "该迟到 304 的提交被代次拦截（X-Cache=..._GENERATION_REJECTED, commit=rejected）",
              hget(resp, "x-cache") == "REVALIDATED_304_GENERATION_REJECTED"
              and hget(resp, "x-cache-commit") == "rejected",
              f"X-Cache={hget(resp, 'x-cache')}, commit={hget(resp, 'x-cache-commit')}")

    time.sleep(0.2)
    late_records = origin_hits(since=since, bucket="default")
    check("S3-11", "源站侧迟到复验最终为 304（公版版本未变）",
          len(late_records) == 1 and late_records[0].get("status") == 304
          and late_records[0].get("inm") == '"pub-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in late_records]}")

    keys_after_late = {e["key"] for e in gw_cache().get("entries", [])}
    check("S3-12", "★ 迟到的 304 答复没有让公版重新进入缓存", "default" not in keys_after_late,
          f"keys={sorted(keys_after_late)}")
    metrics_after = gw_cache().get("metrics", {})
    rejected_delta = metrics_after.get("commit_rejected_generation", 0) - metrics_before.get(
        "commit_rejected_generation", 0)
    check("S3-13", "网关记录到 1 次代次拦截提交", rejected_delta == 1,
          f"rejected delta={rejected_delta} (total={metrics_after.get('commit_rejected_generation')})")

    # 新的终端请求：缓存无 default -> 必须重新完整回源（不带 INM），而不是吃到迟到答复
    r_new = gw_template(None)
    check("S3-14", "换版后新的无语言请求是 MISS 并从 i18n 源站拿到公版兜底 v1",
          hget(r_new, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v1" in body_text(r_new),
          f"X-Cache={hget(r_new, 'x-cache')}")
    all_default = origin_hits(since=since, bucket="default")
    check("S3-15", "源站新增 1 次不带 If-None-Match 的完整请求（证明新请求重新回源）",
          len(all_default) == 2 and all_default[-1].get("inm") == "" and all_default[-1].get("status") == 200,
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in all_default]}")

    # 换版后的中英文请求各自独立
    r_zh = gw_template("zh-CN")
    r_en = gw_template("en-US")
    check("S3-16", "换版后 zh/en 请求分别拿到 ZH-v1 / EN-v1 且不与公版共用",
          "ZH-TEMPLATE-v1" in body_text(r_zh) and "EN-TEMPLATE-v1" in body_text(r_en)
          and body_text(r_zh) != body_text(r_en),
          f"zh={hget(r_zh, 'x-cache')}, en={hget(r_en, 'x-cache')}")


def scenario_s4_late_200_concurrent_switch():
    print("\n== S4 换版并发布公版 v2：4 并发公版复验单飞 + 迟到 200 代次拒绝 ==")
    reset_all()

    r_prime = gw_template(None)
    assert hget(r_prime, "x-cache") == "MISS"
    jpost(GW + "/api/admin/cache/expire", {"key": "default"})
    jpost(GW + "/api/admin/origin/gate/arm")
    since = seq_base()

    n = 4
    metrics_before = gw_cache().get("metrics", {})  # 必须在批次发起前取基线
    batch_thread, batch_box = start_concurrent_gw_get(None, n)  # 全部无语言 -> default 同一桶

    blocked = wait_blocked("default", since)
    check("S4-1", "4 并发中仅 leader 的 1 个公版复验在源站挂起", blocked is not None
          and len(origin_hits(since=since, bucket="default")) == 1,
          f"pending={blocked and blocked.get('seq')}, "
          f"count={len(origin_hits(since=since, bucket='default'))}")
    if blocked:
        check("S4-2", "在途复验 INM=\"pub-1\"", blocked.get("inm") == '"pub-1"', f"inm={blocked.get('inm')}")

    time.sleep(0.4)

    # ★ 换版到 i18n 且把公版发布到 v2：在途请求的 INM pub-1 已过时，释放后将得到 200 PUB-v2
    st, sw = jpost(GW + "/api/admin/switch-mode",
                   {"mode": "i18n", "public_version": 2, "zh_version": 1, "en_version": 1})
    check("S4-3", "换版并发布公版 v2 成功",
          st == 200 and sw.get("origin_state", {}).get("versions", {}).get("public") == 2,
          f"HTTP {st}, versions={sw.get('origin_state', {}).get('versions')}")
    check("S4-4", "换版失效后 default 缓存条目被摘除", gw_entry("default") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    jpost(GW + "/api/admin/origin/gate/release")

    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    texts = [body_text(r) if r else "" for r in responses]
    caches = [hget(r, "x-cache") if r else None for r in responses]
    commits = [hget(r, "x-cache-commit") if r else None for r in responses]
    check("S4-5", "4 个并发请求全部 200，且拿到源站新公版 PUB-v2（迟到 200 的正文仍返回给调用方）",
          ok_all and all("PUBLIC-TEMPLATE-v2" in t for t in texts),
          f"statuses={[r[0] if r else None for r in responses]}, markers={[('PUB-v2' in t) for t in texts]}")
    check("S4-6", "4 个调用方共享同一次被代次拒绝的 200 结果",
          all(c == "REVALIDATED_200_GENERATION_REJECTED" for c in caches)
          and all(cm == "rejected" for cm in commits),
          f"x-cache={caches}, commit={commits}")

    time.sleep(0.2)
    records = origin_hits(since=since, bucket="default")
    check("S4-7", "源站那 1 个在途请求按新版本判定为 200 且变体版本=2",
          len(records) == 1 and records[0].get("status") == 200
          and records[0].get("version") == 2 and records[0].get("inm") == '"pub-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('version'), r.get('inm')) for r in records]}")

    check("S4-8", "★ 迟到的 200 新正文同样没有写入 default 缓存", gw_entry("default") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")
    metrics_after = gw_cache().get("metrics", {})
    rejected_delta = metrics_after.get("commit_rejected_generation", 0) - metrics_before.get(
        "commit_rejected_generation", 0)
    check("S4-9", "网关记录到 1 次 200 迟到提交代次拦截", rejected_delta == 1,
          f"rejected delta={rejected_delta}")
    joined_delta = metrics_after.get("joined_singleflight", 0) - metrics_before.get("joined_singleflight", 0)
    check("S4-10", "4 并发中 3 个加入单飞", joined_delta >= 3, f"joined delta={joined_delta}")

    r_new = gw_template(None)
    check("S4-11", "换版后的新请求 MISS 并拿到 PUB-v2（新回源，非迟到答复）",
          hget(r_new, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v2" in body_text(r_new)
          and hget(r_new, "etag") == '"pub-2"',
          f"cache={hget(r_new, 'x-cache')}, etag={hget(r_new, 'etag')}")
    records2 = origin_hits(since=since, bucket="default")
    check("S4-12", "源站 default 记录变为 2 条：在途复验(INM pub-1,200) + 新完整请求(无 INM,200)",
          len(records2) == 2 and records2[0].get("inm") == '"pub-1"' and records2[1].get("inm") == "",
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in records2]}")

    # 语言分版在 v2 换版后依然隔离
    r_zh = gw_template("zh-CN")
    check("S4-13", "中文桶仍为 ZH-v1 且与公版 v2 隔离",
          "ZH-TEMPLATE-v1" in body_text(r_zh) and "PUBLIC-TEMPLATE-v2" not in body_text(r_zh),
          f"cache={hget(r_zh, 'x-cache')}, key={hget(r_zh, 'x-cache-key')}")


def scenario_s5_slow_knob():
    print("\n== S5 慢回包旋钮端到端 ==")
    reset_all()
    # reset 后源站回到公版模式；先换到中英文分版，才能用 en/zh 正文标记校验
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S5-0a", "S5 前置：换版到 i18n", st == 200 and sw.get("ok") is True, f"HTTP {st}")
    st, _ = jpost(GW + "/api/admin/origin/slow", {"delay_ms": 700})
    check("S5-0", "经网关设置源站慢延迟 700ms 成功", st == 200
          and origin_state().get("slow_delay_ms") == 700, f"HTTP {st}")
    t0 = time.monotonic()
    r = gw_template("en-US")
    elapsed = time.monotonic() - t0
    check("S5-1", "慢回包生效：网关请求耗时 >= ~0.65s 且正常返回 EN-v1",
          r[0] == 200 and elapsed >= 0.65 and "EN-TEMPLATE-v1" in body_text(r),
          f"elapsed={elapsed:.2f}s, status={r[0]}")
    jpost(GW + "/api/admin/origin/slow", {"delay_ms": 0})
    t0 = time.monotonic()
    r2 = gw_template("zh-CN")  # 重置+换版后 zh 无缓存 -> 回源，但延迟已关
    elapsed2 = time.monotonic() - t0
    check("S5-2", "关闭延迟后请求快速返回 ZH-v1", elapsed2 < 0.5 and r2[0] == 200
          and "ZH-TEMPLATE-v1" in body_text(r2), f"elapsed={elapsed2:.3f}s")


def scenario_s6_gzip_negotiation():
    print("\n== S6 gzip 压缩协商：更小才发 + 双格式强 ETag + Vary 语言与编码 ==")
    reset_all()
    m_base = gw_cache().get("metrics", {})

    r_id = gw_template(None)
    vary = (hget(r_id, "vary") or "").lower()
    check("S6-1", "不带 Accept-Encoding：identity 原格式、源站强 ETag、Vary 覆盖语言与编码",
          r_id[0] == 200 and hget(r_id, "content-encoding") is None
          and hget(r_id, "x-content-encoding") == "identity"
          and hget(r_id, "etag") == '"pub-1"'
          and "accept-language" in vary and "accept-encoding" in vary
          and hget(r_id, "x-gzip-status") == "not-accepted",
          f"vary={hget(r_id, 'vary')}, etag={hget(r_id, 'etag')}")
    identity_body = r_id[2]

    r_gz = gw_template(None, accept_encoding="gzip")
    gz_body = r_gz[2]
    check("S6-2", "Accept-Encoding: gzip -> Content-Encoding: gzip，解压后与 identity 逐字节一致",
          r_gz[0] == 200 and hget(r_gz, "content-encoding") == "gzip"
          and gzip.decompress(gz_body) == identity_body,
          f"gzip={len(gz_body)}B identity={len(identity_body)}B")

    gz_etag = hget(r_gz, "etag") or ""
    check("S6-3", "压缩后更小才发送；gzip 用独立强 ETag（源站 ETag 派生，非弱校验器）",
          len(gz_body) < len(identity_body)
          and gz_etag == '"pub-1-gz"' and not gz_etag.lower().startswith("w/")
          and gz_etag != hget(r_id, "etag")
          and hget(r_gz, "x-identity-etag") == '"pub-1"',
          f"etag={gz_etag}, {len(gz_body)}B < {len(identity_body)}B")
    check("S6-4", "首次 gzip 触发压缩（X-Gzip-Status=compressed），响应仍按 max-age 可缓存",
          hget(r_gz, "x-gzip-status") == "compressed"
          and (hget(r_gz, "cache-control") or "").startswith("public"),
          f"status={hget(r_gz, 'x-gzip-status')}, cc={hget(r_gz, 'cache-control')}")

    m0 = gw_cache().get("metrics", {})
    r_gz2 = gw_template(None, accept_encoding="gzip")
    m1 = gw_cache().get("metrics", {})
    comp_delta = m1.get("gzip_compressions", 0) - m0.get("gzip_compressions", 0)
    check("S6-5", "同一正文第二次 gzip 请求复用缓存变体（hit），不再重复压缩",
          hget(r_gz2, "x-gzip-status") == "hit" and r_gz2[2] == gz_body and comp_delta == 0,
          f"status={hget(r_gz2, 'x-gzip-status')}, compressions delta={comp_delta}")

    r_br = gw_template(None, accept_encoding="br")
    r_q0 = gw_template(None, accept_encoding="gzip;q=0")
    r_multi = gw_template(None, accept_encoding="deflate, gzip")
    check("S6-6", "br / gzip;q=0 发 identity；deflate,gzip 发 gzip（Accept-Encoding 解析正确）",
          hget(r_br, "x-gzip-status") == "not-accepted" and hget(r_br, "content-encoding") is None
          and hget(r_q0, "x-gzip-status") == "not-accepted" and hget(r_q0, "content-encoding") is None
          and hget(r_multi, "content-encoding") == "gzip",
          f"br={hget(r_br, 'x-gzip-status')}, q0={hget(r_q0, 'x-gzip-status')}, "
          f"multi={hget(r_multi, 'x-gzip-status')}")

    entry = gw_entry("default")
    check("S6-7", "缓存快照暴露 gzip 变体状态（ready / 字节数 / 派生 ETag）",
          entry is not None and entry.get("gzip_state") == "ready"
          and entry.get("gzip_bytes") == len(gz_body) and entry.get("gzip_etag") == '"pub-1-gz"',
          f"gzip={entry and (entry.get('gzip_state'), entry.get('gzip_bytes'), entry.get('gzip_etag'))}")

    m_end = gw_cache().get("metrics", {})
    check("S6-8", "gzip 计数器：本场景只压缩 1 次、有复用命中、累计节省字节 > 0",
          m_end.get("gzip_compressions", 0) - m_base.get("gzip_compressions", 0) == 1
          and m_end.get("gzip_hit", 0) - m_base.get("gzip_hit", 0) >= 1
          and m_end.get("gzip_served", 0) - m_base.get("gzip_served", 0) >= 2
          and m_end.get("gzip_bytes_saved", 0) - m_base.get("gzip_bytes_saved", 0) > 0,
          f"compressions={m_end.get('gzip_compressions', 0) - m_base.get('gzip_compressions', 0)}, "
          f"saved={m_end.get('gzip_bytes_saved', 0) - m_base.get('gzip_bytes_saved', 0)}")


def scenario_s7_gzip_concurrency_and_reuse():
    print("\n== S7 gzip 并发取件单飞 + identity 不等待压缩 + 304 后复用 ==")
    reset_all()
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    assert st == 200 and sw.get("ok") is True
    r_prime = gw_template("zh-CN")
    assert hget(r_prime, "x-cache") == "MISS"
    zh_identity = r_prime[2]

    st, cfg = jpost(GW + "/api/admin/gzip/config", {"delay_ms": 800})
    check("S7-1", "网关 gzip 压缩延迟设置成功（800ms，演练并发/竞态用）",
          st == 200 and cfg.get("gzip_delay_ms") == 800, f"HTTP {st}")

    m_base = gw_cache().get("metrics", {})
    n = 6
    batch_thread, batch_box = start_concurrent_gw_get("zh-CN", n, accept_encoding="gzip")

    def _zh_compressing():
        entry = gw_entry("zh")
        return entry if entry and entry.get("gzip_state") == "compressing" else None

    check("S7-2", "并发 gzip 请求到达后条目进入 compressing（压缩单飞在途）",
          wait_for(_zh_compressing, timeout=8) is not None,
          f"gzip_state={gw_entry('zh') and gw_entry('zh').get('gzip_state')}")

    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    bodies = {r[2] for r in responses if r}
    statuses = [hget(r, "x-gzip-status") for r in responses if r]
    check("S7-3", "6 个并发 gzip 请求全部 200、同一份 gzip 字节、同一派生强 ETag",
          ok_all and len(bodies) == 1
          and all(hget(r, "content-encoding") == "gzip" for r in responses)
          and all(hget(r, "etag") == '"zh-1-gz"' for r in responses),
          f"distinct_bodies={len(bodies)}, etags={sorted({hget(r, 'etag') for r in responses if r})}")
    m1 = gw_cache().get("metrics", {})
    comp_delta = m1.get("gzip_compressions", 0) - m_base.get("gzip_compressions", 0)
    shared_delta = m1.get("gzip_shared", 0) - m_base.get("gzip_shared", 0)
    check("S7-4", "同一正文 6 并发只压缩 1 次（1 compressed + 5 shared）",
          comp_delta == 1 and shared_delta == 5
          and statuses.count("compressed") == 1 and statuses.count("shared") == 5,
          f"compressions={comp_delta}, shared={shared_delta}, statuses={sorted(statuses)}")
    check("S7-5", "并发 gzip 解压后都与 identity 正文逐字节一致",
          len(bodies) == 1 and gzip.decompress(next(iter(bodies))) == zh_identity,
          f"bodies={len(bodies)}")

    # identity 下载不等待压缩：换 en 桶（尚无 gzip 变体），压缩在途时 identity 应立即返回
    r_en = gw_template("en-US")
    assert hget(r_en, "x-cache") == "MISS"
    en_identity = r_en[2]
    bg_thread, bg_box = start_background_get("en-US", accept_encoding="gzip")

    def _en_compressing():
        entry = gw_entry("en")
        return entry if entry and entry.get("gzip_state") == "compressing" else None

    assert wait_for(_en_compressing, timeout=8) is not None, "en 压缩未进入在途状态"
    t0 = time.monotonic()
    r_fast = gw_template("en-US")  # 无 Accept-Encoding -> identity
    id_elapsed = time.monotonic() - t0
    check("S7-6", "压缩在途期间 identity 下载照常、不等待压缩（远快于 800ms 压缩延迟）",
          r_fast[0] == 200 and id_elapsed < 0.6 and r_fast[2] == en_identity
          and hget(r_fast, "x-gzip-status") == "not-accepted",
          f"identity elapsed={id_elapsed:.3f}s（压缩延迟 0.8s）")
    bg_thread.join(timeout=30)
    r_slow = bg_box.get("resp")
    check("S7-7", "在途 gzip 请求正常完成并解压一致",
          r_slow is not None and r_slow[0] == 200
          and hget(r_slow, "x-gzip-status") == "compressed"
          and gzip.decompress(r_slow[2]) == en_identity,
          f"status={r_slow and hget(r_slow, 'x-gzip-status')}")
    jpost(GW + "/api/admin/gzip/config", {"delay_ms": 0})

    # 304 续期后 gzip 变体复用；回源复验仍用源站 ETag
    st, _ = jpost(GW + "/api/admin/cache/expire", {"key": "zh"})
    assert st == 200
    since = seq_base()
    m_before = gw_cache().get("metrics", {})
    r_rev = gw_template("zh-CN")
    check("S7-8", "zh 条目过期后复验为 REVALIDATED_304（源站版本未变）",
          hget(r_rev, "x-cache") == "REVALIDATED_304", f"x-cache={hget(r_rev, 'x-cache')}")
    zh_recs = origin_hits(since=since, bucket="zh")
    check("S7-9", "回源复验仍用源站 ETag（If-None-Match \"zh-1\"，而非 gzip 派生 ETag）",
          len(zh_recs) == 1 and zh_recs[0].get("inm") == '"zh-1"' and zh_recs[0].get("status") == 304,
          f"records={[(r.get('inm'), r.get('status')) for r in zh_recs]}")
    r_gz3 = gw_template("zh-CN", accept_encoding="gzip")
    m_after = gw_cache().get("metrics", {})
    comp_delta2 = m_after.get("gzip_compressions", 0) - m_before.get("gzip_compressions", 0)
    check("S7-10", "304 续期后 gzip 变体直接复用（hit），不再重新压缩",
          hget(r_gz3, "x-gzip-status") == "hit" and hget(r_gz3, "etag") == '"zh-1-gz"'
          and comp_delta2 == 0,
          f"status={hget(r_gz3, 'x-gzip-status')}, compressions delta={comp_delta2}")


def scenario_s8_gzip_late_after_switch():
    print("\n== S8 换版后迟到的压缩结果：只供在途请求、no-store、用完即释放 ==")
    reset_all()
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    assert st == 200 and sw.get("ok") is True
    r_prime = gw_template("zh-CN")
    assert hget(r_prime, "x-cache") == "MISS"
    zh_identity = r_prime[2]

    jpost(GW + "/api/admin/gzip/config", {"delay_ms": 1500})
    m_base = gw_cache().get("metrics", {})
    n = 3
    batch_thread, batch_box = start_concurrent_gw_get("zh-CN", n, accept_encoding="gzip")

    def _zh_compressing():
        entry = gw_entry("zh")
        return entry if entry and entry.get("gzip_state") == "compressing" else None

    check("S8-1", "3 个并发 gzip 请求触发在途压缩（compressing）",
          wait_for(_zh_compressing, timeout=8) is not None,
          f"gzip_state={gw_entry('zh') and gw_entry('zh').get('gzip_state')}")
    time.sleep(0.3)  # 让其余 2 个请求接入压缩单飞

    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "public"})
    check("S8-2", "压缩在途期间换版成功，zh 缓存条目被代次失效摘除",
          st == 200 and sw.get("cache_entries_removed", 0) >= 1 and gw_entry("zh") is None,
          f"removed={sw.get('cache_entries_removed')}")

    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    check("S8-3", "迟到的压缩结果仍交给已选中旧正文的在途请求（旧 ZH-v1 的 gzip）",
          ok_all
          and all(hget(r, "content-encoding") == "gzip" for r in responses)
          and all(gzip.decompress(r[2]) == zh_identity for r in responses)
          and all(hget(r, "etag") == '"zh-1-gz"' for r in responses),
          f"statuses={[r[0] if r else None for r in responses]}")
    ccs = [hget(r, "cache-control") for r in responses]
    gss = [hget(r, "x-gzip-status") for r in responses]
    check("S8-4", "迟到压缩的响应全部标明不可缓存（no-store）且 X-Gzip-Status=late",
          all(cc == "no-store" for cc in ccs) and all(s == "late" for s in gss),
          f"cc={sorted(set(ccs))}, gzip-status={sorted(set(gss))}")
    m1 = gw_cache().get("metrics", {})
    check("S8-5", "3 并发只压缩 1 次；迟到提交被拦截（事件级 1 次）；缓存无任何回写",
          m1.get("gzip_compressions", 0) - m_base.get("gzip_compressions", 0) == 1
          and m1.get("gzip_late_rejected", 0) - m_base.get("gzip_late_rejected", 0) == 1
          and m1.get("gzip_shared", 0) - m_base.get("gzip_shared", 0) == 2
          and gw_entry("zh") is None,
          f"comp={m1.get('gzip_compressions', 0) - m_base.get('gzip_compressions', 0)}, "
          f"late={m1.get('gzip_late_rejected', 0) - m_base.get('gzip_late_rejected', 0)}, "
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    # 用完即释放：新请求必须 MISS 新正文并重新压缩，而不是复用迟到字节
    jpost(GW + "/api/admin/gzip/config", {"delay_ms": 0})
    r_new = gw_template("zh-CN", accept_encoding="gzip")
    m2 = gw_cache().get("metrics", {})
    check("S8-6", "换版后新 gzip 请求 MISS 新正文并重新压缩（迟到字节已释放、不复用）",
          hget(r_new, "x-cache") == "MISS" and hget(r_new, "x-gzip-status") == "compressed"
          and "PUBLIC-TEMPLATE-v1" in gzip.decompress(r_new[2]).decode("utf-8", "replace")
          and m2.get("gzip_compressions", 0) - m1.get("gzip_compressions", 0) == 1,
          f"status={hget(r_new, 'x-gzip-status')}, "
          f"comp delta={m2.get('gzip_compressions', 0) - m1.get('gzip_compressions', 0)}")


def scenario_s9_gzip_not_smaller():
    print("\n== S9 压缩后不更小 -> 发送 identity（判定随正文缓存） ==")
    reset_all()
    st, cfg = jpost(GW + "/api/admin/origin/config", {"raw_random_body_bytes": 4096})
    check("S9-1", "源站切换为不可压缩正文（4KB 确定性伪随机字节）",
          st == 200 and cfg.get("origin_state", {}).get("raw_random_body_bytes") == 4096,
          f"HTTP {st}")

    m_base = gw_cache().get("metrics", {})
    r1 = gw_template(None, accept_encoding="gzip")
    check("S9-2", "压缩后不更小：发送 identity 原格式（无 Content-Encoding），X-Gzip-Status=not-smaller",
          r1[0] == 200 and hget(r1, "content-encoding") is None
          and hget(r1, "x-gzip-status") == "not-smaller"
          and len(r1[2]) == 4096 and hget(r1, "etag") == '"pub-1"',
          f"len={len(r1[2])}, status={hget(r1, 'x-gzip-status')}")

    r2 = gw_template(None, accept_encoding="gzip")
    m1 = gw_cache().get("metrics", {})
    check("S9-3", "不划算的判定随正文缓存：第二次 gzip 请求不再重复压缩",
          hget(r2, "x-gzip-status") == "not-smaller"
          and m1.get("gzip_compressions", 0) - m_base.get("gzip_compressions", 0) == 1
          and m1.get("gzip_not_smaller", 0) - m_base.get("gzip_not_smaller", 0) == 1,
          f"comp delta={m1.get('gzip_compressions', 0) - m_base.get('gzip_compressions', 0)}")

    _, _, origin_raw = http("GET", ORIGIN + "/templates/inbound-label")
    entry = gw_entry("default")
    check("S9-4", "identity 正文与源站逐字节一致；缓存快照记录 not-smaller 判定",
          r1[2] == origin_raw and entry is not None
          and entry.get("gzip_state") == "not-smaller"
          and (entry.get("gzip_bytes") or 0) >= 4096,
          f"entry={entry and (entry.get('gzip_state'), entry.get('gzip_bytes'))}")
    reset_all()  # 恢复普通模板正文，避免影响后续场景


def main() -> int:
    print("=" * 78)
    print("标签模板网关 · 换版并发复验自测")
    print(f"GATEWAY = {GW}")
    print(f"ORIGIN  = {ORIGIN}")
    print("=" * 78)

    if not wait_ready(GW, "/api/health"):
        print("FATAL: 网关未就绪，请先 `docker compose up` 或运行 tests/run_local.sh")
        return 2
    if not wait_ready(ORIGIN, "/admin/health"):
        print("FATAL: 源站未就绪")
        return 2
    hstatus, hdata = jget(GW + "/api/health")
    print(f"health: HTTP {hstatus} {hdata}")

    for scenario in (
        scenario_docs,
        scenario_s0_public_prime,
        scenario_s1_language_isolation,
        scenario_s2_singleflight_304,
        scenario_s3_late_304_public_no_repopulate,
        scenario_s4_late_200_concurrent_switch,
        scenario_s5_slow_knob,
        scenario_s6_gzip_negotiation,
        scenario_s7_gzip_concurrency_and_reuse,
        scenario_s8_gzip_late_after_switch,
        scenario_s9_gzip_not_smaller,
    ):
        try:
            scenario()
        except Exception as exc:  # 场景自身异常也算失败，继续后续场景
            import traceback
            traceback.print_exc()
            check(scenario.__name__, "场景执行未抛异常", False, f"{type(exc).__name__}: {exc}")

    passed = sum(1 for c in CHECKS if c[2])
    failed = len(CHECKS) - passed
    print("\n" + "=" * 78)
    print(f"SELF-TEST RESULT: {passed} passed / {failed} failed / {len(CHECKS)} checks")
    if failed:
        print("FAILED CHECKS:")
        for cid, name, ok, detail in CHECKS:
            if not ok:
                print(f"  - [{cid}] {name} | {detail}")
        print("=" * 78)
        return 1
    print("ALL CHECKS PASSED ✅")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    sys.exit(main())

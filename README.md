# 库房打印终端 · 入库标签模板网关（FastAPI + Docker Compose）

库房打印终端经网关下载入库标签模板。同一个模板地址
`GET /api/templates/inbound-label` 起初对应**公版**模板；在 `/docs` 一键换版后，
源站按 `Accept-Language` 返回**中文 / 英文**分版。网关严格遵守源站的
`Vary: Accept-Language` 与 `Cache-Control: max-age`，过期用 `ETag` 复验，
同一语言的并发复验在网关内**单飞**（源站只收到一次请求），并通过**缓存代次**
保证两条竞态不变量：

1. 收到 304 时，只续用**发起复验那一刻选中的正文**；
2. 换版后迟到的复验答复（无论 304 还是 200）都**不能回写缓存**，
   另一种语言的请求也绝不会共用其它语言的模板正文。

本次新增：**模板下载 API 的 gzip 内容协商**，降低打印终端集中取件时的流量——

3. 终端声明 `Accept-Encoding: gzip` **且压缩后更小**才发送 gzip
   （`Content-Encoding: gzip`）；**原格式下载照常，绝不等待压缩**；
4. 两种格式**各自使用强 ETag**（identity 用源站 ETag `"zh-1"`，gzip 用派生强
   ETag `"zh-1-gz"`），响应 `Vary: Accept-Language, Accept-Encoding` 按语言与
   编码两个维度区分；**回源复验仍只用源站 ETag**；
5. **同一份缓存正文只压缩一次**：并发取件经压缩单飞共享同一份 gzip 字节，
   源站返回 304 续期后原变体继续复用；
6. 换版或清缓存后，**迟到的压缩结果**只交给已经选中这份正文的在途请求，
   响应标明 `Cache-Control: no-store`，不写回缓存、**用完即释放**。

---

## 1. 架构与数据流

```
库房打印终端 / 浏览器 / 自测脚本
        │  GET /api/templates/inbound-label
        │  Accept-Language: zh-CN | en-US | (空)
        │  Accept-Encoding: gzip | (空/br/…)
        ▼
┌──────────────────────────────────────────────┐
│  gateway  (FastAPI, 单 worker, :8000)         │
│  ┌──────────────────────────────────────────┐ │
│  │ CacheStore（按语言桶 zh/en/default 分键）  │ │
│  │  fresh HIT / stale ETag 复验 / 单飞 Future│ │
│  │  304 正文快照 + generation 代次提交校验     │ │
│  │  gzip 变体缓存：entry.gzip_* 按正文缓存     │ │
│  │  压缩单飞 gzip_inflight + 迟到提交拦截      │ │
│  └───────────────┬──────────────────────────┘ │
│                  │ httpx (AsyncClient)         │
│                  │ Accept-Encoding: identity   │  ← 回源始终取原格式
└──────────────────┼────────────────────────────┘
                   │  GET /templates/inbound-label
                   │  Accept-Language + If-None-Match(源站 ETag)
                   ▼
┌──────────────────────────────────────────────┐
│  origin  样例源站 (FastAPI, :8001)            │
│  · 内容协商：public 模式全返公版；             │
│    i18n 模式 zh→中文、en→英文、其余→公版兜底  │
│  · 每版稳定 ETag ("pub-1"/"zh-2" …)           │
│  · 响应头 Vary: Accept-Language                │
│  · Cache-Control: max-age=<可配>              │
│  · 304 条件复验；慢延迟 + 确定性闸门(gate)     │
│  · 确定性伪随机正文旋钮（演练 gzip 不划算）     │
│  · /admin/* 换版、发版、慢回包、请求日志       │
└──────────────────────────────────────────────┘
```

两个服务都是 FastAPI；`docker-compose.yml` 编排 `origin`、`gateway` 两个常驻服务，
以及一个 `test` profile 下的一次性 `selftest` 容器。

### 关键竞态是怎么被代码封死的

缓存条目 `Entry` 以**语言归一化桶**为键（`gateway/app/lang.py` 与
`origin/app/negotiation.py` 同一份契约：`zh* → zh`、`en* → en`、其余/缺省 →
`default`）。核心逻辑在 `gateway/app/cache.py`：

- **分语言隔离**：缓存键含语言桶，`zh` 条目永远不会被 `en` 请求读到；
  网关响应带 `Vary: Accept-Language, Accept-Encoding` 与 `X-Cache-Key` 便于核对。
- **同语言单飞**：条目过期后，第一个请求成为 leader，把一个
  `asyncio.Future` 挂到 `entry.inflight`；同键并发请求直接 `await` 同一个
  Future（计数 `joined_singleflight`、快照里的 `waiters` 可观测）。
  leader 回源只发一次带 `If-None-Match` 的复验请求。
- **304 只用发起时正文**：进入复验时立即快照
  `selected_body = entry.body`、`selected_etag = entry.etag`；
  收到 304 后只把这个快照续期写回（`entry.body = selected_body`），
  不重新读取可能已被换版流程改动/摘除的条目。
- **代次防迟到回灌**：每次换版/清缓存都对条目 `generation += 1` 并从字典摘除
  （`CacheStore.clear / invalidate_all`）。复验返回时若
  `entry.generation != 发起时 gen`，提交一律丢弃并计入
  `commit_rejected_generation`，响应头给出
  `X-Cache: REVALIDATED_304_GENERATION_REJECTED` /
  `REVALIDATED_200_GENERATION_REJECTED` 与 `X-Cache-Commit: rejected`。
  发起请求的调用方仍拿到它该得的响应（304 场景是发起时选中的旧正文，
  200 场景是源站刚返回的新正文），但缓存里不会留下任何迟到内容——
  公版因此不可能被迟到复验重新灌回 `default` 键。

### gzip 变体缓存的不变量（`gateway/app/cache.py` + `gateway/app/encoding.py`）

- **协商规则**：`accepts_gzip()` 按 RFC 9110 解析 `Accept-Encoding`
  （显式 `gzip` 的 q 值优先，其次 `*`；`q=0` 即拒绝；无该头即不接受）。
  接受 gzip 时网关对缓存正文做确定性压缩（`gzip.compress(mtime=0)`，同一正文
  字节恒定），**只有压缩后严格更小才发送 gzip**，否则发送 identity 并把
  “不划算”的判定随正文缓存（`gzip_usable=False`），不再重复压缩。
- **双格式强 ETag**：identity 响应沿用源站强 ETag；gzip 响应用派生强 ETag
  （`"zh-1" → "zh-1-gz"`；源站 ETag 缺失或为弱 ETag 时退回压缩字节的
  内容哈希 `"gz-<sha256-16>"`）。两者都是强校验器（无 `W/` 前缀）。
  **回源复验永远只带源站 ETag**（`If-None-Match: "zh-1"`，自测 S7-9 断言），
  回源请求固定 `Accept-Encoding: identity`，缓存正文始终是原格式。
- **同一正文只压缩一次**：第一个接受 gzip 的请求成为压缩 leader，把
  `gzip_inflight` Future 挂到条目上；并发 gzip 请求 `await` 同一个 Future
  （计数 `gzip_shared`），全部共享同一份压缩字节。压缩完成后变体缓存在
  `entry.gzip_body/gzip_etag/gzip_usable` 上：fresh HIT 直接复用
  （`gzip_hit`），**304 续期不换正文、变体继续有效**；只有 200 提交新正文
  （`_commit`）才整体作废旧变体。
- **identity 绝不等待压缩**：编码协商发生在 identity 缓存路径之外
  （`get_template` 返回后才做 `apply_encoding`），不带 gzip 的请求完全不触碰
  压缩路径——自测 S7-6 实测压缩在途 800ms 期间 identity 请求 1ms 返回。
- **迟到压缩不回写**：压缩 leader 快照 `(generation, entry, selected_body)`，
  完成时三者任一失效（换版/清缓存使代次 +1 并摘除条目、条目被替换、
  正文被 200 换掉）都**不**把结果写回条目；结果只交给已经选中这份正文的
  在途请求（含压缩单飞的等待者），响应带 `Cache-Control: no-store` 与
  `X-Gzip-Status: late`，计数 `gzip_late_rejected`，用完即释放——
  后续请求必须重新压缩（自测 S8 全组断言）。
- **未入缓存正文的逐请求压缩**：迟到拒绝（`*_GENERATION_REJECTED`）与
  stale 降级的结果不属于任何缓存条目，接受 gzip 时逐请求压缩、不缓存、
  响应同样 no-store（`X-Gzip-Status: uncached`）。

> 单飞（复验单飞与压缩单飞）范围都是**单个网关进程的事件循环**，所以
> Compose 中网关固定 `--workers 1`（Dockerfile 内有注释）。多副本水平扩展的
> 方案见文末未完成项。

---

## 2. 目录结构

```
/workspace
├── docker-compose.yml            # 编排 origin / gateway / selftest(profile=test)
├── .gitignore
├── README.md                     # 本文档（实现 + 实测结果 + 未完成项）
├── origin/                       # 本地 HTTP 样例源站（FastAPI）
│   ├── Dockerfile
│   ├── requirements.txt          # fastapi / uvicorn
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # 模板协商、ETag/304、max-age、换版/发版、慢延迟、闸门、
│       │                         #   确定性伪随机正文（gzip 不划算演练）、日志
│       └── negotiation.py        # Accept-Language 归一化契约
├── gateway/                      # 标签模板下载网关（FastAPI）
│   ├── Dockerfile                # 单 worker（单飞前提）
│   ├── requirements.txt          # fastapi / uvicorn / httpx（版本与实测一致）
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # /api/templates/...（gzip 协商）与全部 /api/admin/*、/ 控制台
│       ├── cache.py              # ★ 分桶缓存 / 单飞 / 304 快照 / 代次 / gzip 变体缓存与压缩单飞
│       ├── encoding.py           # ★ Accept-Encoding 解析、确定性 gzip、派生强 ETag
│       ├── lang.py               # 语言桶归一化
│       ├── origin_client.py       # httpx 异步源站客户端（回源固定 identity）
│       ├── config.py              # 环境变量配置（含 GATEWAY_GZIP_DELAY_MS）
│       └── console.html           # 零外部依赖的中文运维控制台（/ 路径，含 gzip 观测）
└── tests/
    ├── Dockerfile                # selftest 镜像（仅标准库脚本）
    ├── concurrency_check.py     # ★ 102 项端到端断言（确定性闸门/压缩延迟同步）
    ├── run_local.sh             # 无 Docker 时一键起服务+跑自测
    ├── .dockerignore
    └── results/
        ├── self-test-output.txt  # 正式复现运行：102/102（run_local.sh 落盘）
        ├── repeat-run-1.txt      # 稳定性复跑 1：102/102
        └── repeat-run-2.txt     # 稳定性复跑 2：102/102
```

---

## 3. 启动方式

### 3.1 推荐：Docker Compose

```bash
# 在仓库根目录
docker compose up --build          # 前台启动；或  docker compose up -d --build
```

启动后：

| 地址 | 用途 |
|---|---|
| http://localhost:8000/docs | **网关 Swagger UI**：取模板（含 Accept-Encoding）、换版、慢回包、压缩延迟全部可 Try it out |
| http://localhost:8000/ | 零依赖中文运维控制台（同样可完成全部操作，自动刷新缓存/日志/gzip 状态） |
| http://localhost:8000/openapi.json | OpenAPI 描述（17 个路径） |
| http://localhost:8001/docs | 样例源站自己的 Swagger（观测协商/ETag/闸门接口） |
| http://localhost:8001/admin/state | 源站模式、版本、max-age、闸门、计数 |

停止：`docker compose down`。

运行内置并发自测（一次性容器，结果直接打印）：

```bash
docker compose --profile test run --rm selftest
```

### 3.2 本机无 Docker 复现（本沙箱就是这样验证的）

需要 Python 3.11+ 与 `fastapi==0.115.6 uvicorn[standard]==0.34.0 httpx==0.28.1`
（可用 `uv venv`/`pip install -r gateway/requirements.txt`），然后：

```bash
PYTHON=/path/to/python bash tests/run_local.sh
# 脚本会启动 :8001 origin 与 :8000 gateway、等待健康检查、运行 102 项自测，
# 输出同时写入 tests/results/self-test-output.txt，退出码即自测结果。
```

也可以手动起两个进程后直接 `python tests/concurrency_check.py`
（地址可用 `GATEWAY_BASE_URL` / `ORIGIN_BASE_URL` 覆盖）。

---

## 4. 可直接试跑的 API 调用（等价 /docs 操作）

**① 取模板 · gzip 协商**——打开 `GET /api/templates/inbound-label`，在
`Accept-Language` / `Accept-Encoding` 头参数里填值：

```bash
# 终端接受 gzip：压缩后更小 -> 发送 gzip 变体（独立强 ETag "zh-1-gz"）
curl -i http://localhost:8000/api/templates/inbound-label \
     -H 'Accept-Language: zh-CN' -H 'Accept-Encoding: gzip' -o /tmp/label.gz
# 关键响应头：
#   HTTP/1.1 200 OK
#   Content-Encoding: gzip            ETag: "zh-1-gz"        X-Identity-ETag: "zh-1"
#   Vary: Accept-Language, Accept-Encoding
#   X-Cache: MISS|HIT|REVALIDATED_304|...   X-Gzip-Status: compressed|hit|shared|...
#   Cache-Control: public, max-age=10
gunzip -c /tmp/label.gz            # 解压后与 identity 正文逐字节一致

# 原格式终端（不带 Accept-Encoding）：照常 identity，绝不等待压缩
curl -i http://localhost:8000/api/templates/inbound-label -H 'Accept-Language: zh-CN'
#   ETag: "zh-1"   X-Gzip-Status: not-accepted   （无 Content-Encoding）

# 明确拒绝 gzip 的终端同样收到 identity
curl -i http://localhost:8000/api/templates/inbound-label -H 'Accept-Encoding: gzip;q=0'

# 观察流量收益：gzip 响应 Content-Length 明显更小；累计节省见
curl -s http://localhost:8000/api/admin/cache | python3 -m json.tool | grep gzip
#   "gzip_compressions": 1, "gzip_hit": …, "gzip_served": …, "gzip_bytes_saved": …
```

**② 换版**——`POST /api/admin/switch-mode`：

```bash
# 初始公版模式（任何语言都返回 PUBLIC-TEMPLATE-v1）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"public"}'

# 换成中英文分版（同时令网关缓存代次失效、摘除旧条目）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"i18n"}'

# 换版同时发布新版本（可只传需要的变体）
curl -X POST http://localhost:8000/api/admin/switch-mode -H 'Content-Type: application/json' \
     -d '{"mode":"i18n","public_version":2,"zh_version":2,"en_version":1}'

# 或只发布某语言新版本（对应缓存桶温和置过期，下次请求走 ETag 复验拿 200 新正文）
curl -X POST http://localhost:8000/api/admin/publish \
     -H 'Content-Type: application/json' -d '{"variant":"zh","version":2}'
```

**③ 模拟源站慢回包 / 网关慢压缩**——三种手段：

```bash
# 源站固定延迟：每个模板请求 sleep delay_ms（端到端可测耗时）
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":0}'      # 关闭

# 确定性闸门：武装后模板请求在源站挂起（用于并发复验同步），释放后才应答
curl -X POST http://localhost:8000/api/admin/origin/gate/arm
# ... 此时发并发请求 / 换版 ...
curl -X POST http://localhost:8000/api/admin/origin/gate/release

# 网关 gzip 压缩人为延迟：演练“换版后迟到压缩”竞态（0=关闭，生产保持 0）
curl -X POST http://localhost:8000/api/admin/gzip/config \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'
```

**④ 亲手复现“迟到压缩”**（30 秒可完成）：

```bash
curl -X POST http://localhost:8000/api/admin/reset                       # 回到公版 v1
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"i18n"}'
curl -s http://localhost:8000/api/templates/inbound-label \
     -H 'Accept-Language: zh-CN' -o /dev/null                            # 预热中文模板
curl -X POST http://localhost:8000/api/admin/gzip/config \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'          # 武装压缩延迟
curl -s -D - http://localhost:8000/api/templates/inbound-label \
     -H 'Accept-Language: zh-CN' -H 'Accept-Encoding: gzip' -o /tmp/late.gz &
sleep 0.3                                                                # 等压缩开始
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"public"}'          # 压缩期间换版
wait                                                                     # 等迟到响应
# 响应：Content-Encoding: gzip + ETag "zh-1-gz"（旧中文正文的 gzip）
#       Cache-Control: no-store   X-Gzip-Status: late   <- 不可缓存、不写回、用完即释放
curl -X POST http://localhost:8000/api/admin/gzip/config \
     -H 'Content-Type: application/json' -d '{"delay_ms":0}'             # 关闭延迟
```

观测与重置：

```bash
curl http://localhost:8000/api/admin/cache            # 缓存条目/gzip 变体状态/代次/metrics
curl http://localhost:8000/api/admin/origin/requests   # 源站请求日志（seq/桶/INM/304|200/pending）
curl -X POST http://localhost:8000/api/admin/cache/expire -H 'Content-Type: application/json' -d '{"key":"zh"}'
# key 也接受别名："public"/"pub" 映射到 default 公版桶，"zh-CN"/"en-US" 等按归一化映射
curl -X POST http://localhost:8000/api/admin/reset     # 一键回到公版 v1 初始态并清空缓存

# 演练“压缩不划算”：源站正文换成 4KB 确定性伪随机字节（不可压缩）
curl -X POST http://localhost:8000/api/admin/origin/config \
     -H 'Content-Type: application/json' -d '{"raw_random_body_bytes":4096}'
curl -X POST http://localhost:8000/api/admin/cache/clear -H 'Content-Type: application/json' -d '{}'
curl -i http://localhost:8000/api/templates/inbound-label -H 'Accept-Encoding: gzip'
#   -> identity 原格式，X-Gzip-Status: not-smaller（判定随正文缓存，不再重复压缩）
curl -X POST http://localhost:8000/api/admin/reset     # 恢复正常模板
```

---

## 5. 自测方案与实测结果

### 5.1 自测如何做到确定性

`tests/concurrency_check.py` 纯标准库、黑盒 HTTP，共 **102 条断言**，分 11 组。
并发场景不靠 sleep 猜时序，而是用源站**闸门**与网关**压缩延迟旋钮**同步：
武装闸门/延迟 → 屏障同时发起 N 个并发请求 → 轮询 `/admin/requests` 或
`/api/admin/cache` 直到源站出现 `pending` 记录 / 条目进入 `compressing`
→ 断言中间态 → 在挂起/压缩期间执行换版 → 释放 → 收集全部响应并核对缓存快照
与计数。每个场景开头先 `POST /api/admin/reset`，可重复执行。

| 组别 | 断言数 | 覆盖的需求点 |
|---|---:|---|
| DOCS | 4 | `/docs` 200、OpenAPI 14 个关键路径齐全、模板接口声明 Accept-Language 与 Accept-Encoding 参数、中文控制台 200 |
| S0 公版预热 | 6 | 初始公版正文/ETag/Vary（语言+编码）；MISS→HIT；max-age 内源站仅 1 次 |
| S1 语言隔离与换版 | 14 | switch-mode 生效并失效缓存；zh/en/default 三桶隔离；三正文标记互不含、字节两两不同；各语言仅首次回源 |
| S2 过期+304+6 并发单飞 | 16 | 真实 `max-age=2` 等待 2.3s 自然过期；6 并发只产生 **1** 个源站请求（INM `"zh-1"`）；快照 `waiters=5`；6 响应同为 `REVALIDATED_304/committed`；续期后 TTL≈1.79s 且再请求 HIT |
| S3 迟到 304 不回灌公版 | 17 | 公版复验挂起期间换 i18n → 缓存 `keys=[]`；释放后源站 304；发起方拿到发起时正文 PUB-v1，`..._GENERATION_REJECTED/rejected`；缓存仍无 default；新请求无 INM 完整回源 MISS |
| S4 换版发公版 v2 + 4 并发 | 13 | 4 并发仅 1 个源站请求；迟到答复为 **200 且 version=2**；4 个调用方共享 `REVALIDATED_200_GENERATION_REJECTED`；缓存保持空；之后新请求 MISS 拿到 `"pub-2"` |
| S5 慢回包旋钮 | 4 | 经网关设 700ms 延迟，实测请求耗时 **0.70s**；关闭后 zh 请求 **0.004s** |
| S6 gzip 压缩协商 | 8 | 无 AE→identity；gzip→`Content-Encoding: gzip` 且解压逐字节一致；**更小才发**（580B<973B）；gzip 独立强 ETag `"pub-1-gz"`；Vary 双维度；br/`q=0`→identity；二次请求 hit 不重压；快照暴露变体状态；压缩 1 次/节省字节计数 |
| S7 gzip 并发与复用 | 10 | 800ms 压缩延迟下 6 并发只压缩 **1** 次（1 compressed+5 shared）、同字节同 ETag；**identity 在压缩在途期间 0.001s 返回不等待**；过期复验 `REVALIDATED_304`；**回源 INM 仍是 `"zh-1"`**；304 后 gzip hit 不重压 |
| S8 迟到压缩 | 6 | 1500ms 压缩延迟下 3 并发压缩在途时换版：3 响应均为旧 ZH-v1 的 gzip、`no-store`、`X-Gzip-Status: late`；只压缩 1 次、迟到拦截 1 次、缓存零回写；新请求 MISS 新正文并**重新压缩**（迟到字节已释放） |
| S9 压缩不划算 | 4 | 源站 4KB 不可压缩正文：gzip 请求收到 identity（`not-smaller`，无 Content-Encoding）；判定随正文缓存不再重压；正文与源站逐字节一致 |

### 5.2 实测结果（本沙箱真实执行）

- 环境：Linux x86_64，Python 3.11.2，独立 venv 安装
  `fastapi 0.115.6 / uvicorn 0.34.0 / httpx 0.28.1`（与两份
  `requirements.txt` 钉版一致），用与 Dockerfile 相同的
  `uvicorn app.main:app` 命令分别在 :8001/:8000 起服务。
- **正式运行**（`bash tests/run_local.sh`，自带起服务/健康等待/落盘）：
  `SELF-TEST RESULT: 102 passed / 0 failed / 102 checks`，脚本退出码 0，
  完整输出见 [`tests/results/self-test-output.txt`](tests/results/self-test-output.txt)。
- **稳定性复跑**：对同一组服务连续再跑两轮，均为 `102 passed / 0 failed`、
  退出码 0，日志见
  [`repeat-run-1.txt`](tests/results/repeat-run-1.txt)、
  [`repeat-run-2.txt`](tests/results/repeat-run-2.txt)。
- 服务日志无任何 traceback/5xx：网关访问日志全部 `200`；两轮复跑期间源站
  模板响应统计为 `44 × 200`、`6 × 304`——每轮恰 3 次 304（S2 中文复验、
  S3 迟到公版复验、S7-8 中文复验），与断言一一对应。
- gzip 行为实测摘录（见各结果文件）：S6 同一正文压缩 1 次、
  `gzip_bytes_saved` 累计 1179B；S7 `compressions=1, shared=5`、
  identity 在 0.8s 压缩延迟下 0.001s 返回；S8 `comp=1, late=1` 且换版后
  缓存 `keys=[]`；S9 4KB 随机正文压缩成 4119B（≥4096）→ 判定 not-smaller
  且不再重复压缩。
- `docker-compose.yml` 已用 PyYAML 解析通过，服务/构建上下文/健康检查/
  test profile 结构完整；所有 Python 文件 `py_compile` 通过。

> 说明（如实记录）：**本沙箱没有 Docker 运行时**（无 `docker`/`docker compose`
> 二进制、无 `/var/run/docker.sock`、当前用户非 root），因此未能在这里实际执行
> `docker compose build/up` 与 `selftest` 容器。Docker 路径的等价性由以下事实
> 支撑：镜像基于 `python:3.11-slim`、依赖钉版与本机实测 venv 完全相同、
> 启动命令与 Dockerfile CMD 一致、Compose 网络内使用的
> `ORIGIN_BASE_URL=http://origin:8001` 仅替换为本机 `127.0.0.1`。
> 在装有 Docker 的环境执行第 3.1 节命令即可复现全部结果。

---

## 6. 收尾核对：改动清单

本次在既有工程（HEAD 为上一轮基线）上的改动：

```
新增  gateway/app/encoding.py        # Accept-Encoding 解析 / 确定性 gzip / 派生强 ETag
修改  gateway/app/cache.py           # Entry 增加 gzip 变体缓存与压缩单飞；apply_encoding；
                                     #   _commit 作废旧变体；快照与 metrics 增加 gzip_*；
                                     #   迟到拒绝结果统一 cacheable=False（no-store）
修改  gateway/app/main.py            # 模板端点接入 Accept-Encoding 协商与双格式 ETag/Vary；
                                     #   新增 POST /api/admin/gzip/config；origin/config 透传新旋钮
修改  gateway/app/origin_client.py   # 回源固定 Accept-Encoding: identity
修改  gateway/app/config.py          # GATEWAY_GZIP_DELAY_MS（演练旋钮，默认 0）
修改  gateway/app/console.html       # 控制台：编码/ETag/Vary 观测、gzip 变体列、压缩延迟旋钮
修改  origin/app/main.py             # 新增 raw_random_body_bytes 确定性伪随机正文旋钮
修改  docker-compose.yml             # gateway 注入 GATEWAY_GZIP_DELAY_MS=0
修改  tests/concurrency_check.py     # 74 -> 102 断言：更新 S0-3/DOCS-2/DOCS-3，新增 S6-S9
更新  tests/results/*.txt            # 三轮 102/102 实测记录
更新  README.md                      # 本文档
```

自查要点：

- `python -m py_compile` 全部通过；`docker-compose.yml` YAML 解析通过。
- 自测脚本经三轮完整运行（含一次经 `run_local.sh` 的全新进程链路）全部 102/102。
- 手工 `/docs` 等价走查（重置→公版 MISS/HIT→gzip 协商→换版→迟到压缩→
  not-smaller→缓存快照→/docs 与 / 均 200）结果与断言一致。
- 未执行 git commit（按约定仅在用户要求时提交）；工作区改动即上述文件。

---

## 7. 未完成项与已知限制

1. **未在本机真实跑 Docker**：沙箱无 Docker 守护进程且无 root，Compose 构建/
   `selftest` 容器未实际执行；已用同版本依赖 + 同启动命令的本机进程完成等价实测。
   目标环境若 Docker Hub/PyPI 网络受限，需准备基础镜像与 wheel 缓存。
2. **单飞仅限单进程**：复验单飞与压缩单飞都在单个网关进程的事件循环内；
   网关固定 1 worker。若要多副本/多 worker 水平扩展，需要把单飞锁与缓存
   （含 gzip 变体）放到共享存储（如 Redis `SET NX` + pub/sub 等待），
   否则同一语言的并发复验/压缩可能在不同进程各执行一次。
3. **压缩在事件循环内同步执行**：模板为 KB 级，压缩耗时微秒级，未放线程池；
   若未来正文很大，应改用 `loop.run_in_executor` 避免阻塞事件循环
   （人为延迟旋钮用的是 `asyncio.sleep`，不阻塞）。
4. **仅支持 gzip**：未支持 `br`/`zstd`（需要引入 brotli/zstandard 第三方库，
   样例保持零新增依赖）；`Accept-Encoding` 解析覆盖了显式 q 值与 `*`，
   但未做完整的 q 值排序择优（gzip 是唯一可提供的压缩编码，无择优必要）。
5. **终端条件请求仍未实现**：网关对终端始终回 200 + 强 ETag，不处理终端的
   `If-None-Match`（与原有限制一致）；两种格式的强 ETag 目前供终端/中间缓存
   按 `Vary` 区分表示使用。若后续支持终端 304，需按 `(语言, 编码)` 分别比对
   对应格式的 ETag。
6. **gzip 变体与正文同生命周期、无内存上限**：每个语言桶至多一份 gzip 字节，
   随条目失效释放；样例单模板场景无 LRU/配额，生产多资源场景需要加容量管理。
7. **语言匹配为简化契约**：采用 `Accept-Language` 首标签前缀归一
   （`zh*`/`en*`/其余公版），未实现 RFC 4647 的 q 值加权与
   `zh-Hant/zh-Hans` 细分；样例源站与网关共享同一约定，适合演练，
   生产应换成完整内容协商库并按完整 header 值做 Vary 键。
8. **缓存新鲜度计算简化**：以“收到响应时刻 + `max-age`”作为过期点，
   未校正 `Date`/`Age`，也未实现 `stale-while-revalidate`。
   本任务要求的 max-age 过期与 ETag 复验主路径已完整覆盖。
9. **Swagger UI 资源走 CDN**：FastAPI 默认 `/docs` 的 swagger-ui 静态资源
   来自 jsDelivr；完全离线的浏览器里 Swagger 界面可能加载不全
   （`/docs` 本身与 `/openapi.json` 正常）。已提供**零外部依赖**的
   中文控制台 `GET /`（`gateway/app/console.html`）完成全部操作；
   如需离线 `/docs`，可 vendored swagger-ui-dist 并用
   `FastAPI(docs_url=None)` + 自定义路由挂载静态资源。
10. **运维能力为样例级**：没有鉴权/TLS、Prometheus 指标、结构化日志与
    速率限制；`/api/admin/*`（含 gzip 延迟旋钮）与源站 `:8001` 端口在
    Compose 中对宿主暴露，仅用于本地演练，生产部署应收敛端口并加访问控制；
    `GATEWAY_GZIP_DELAY_MS` 应保持 0。
11. **故障注入覆盖有限**：已实现“源站不可用/非 2xx 时沿用发起时正文”的
    stale 降级分支（`STALE_FALLBACK`，gzip 请求走逐请求 uncached 压缩），
    但自测未自动化覆盖源站 500、连接重置、客户端断连取消等路径；
    闸门有 30s 兜底超时防止永久挂起。

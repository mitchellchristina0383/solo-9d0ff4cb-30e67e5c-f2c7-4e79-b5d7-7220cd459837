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

---

## 1. 架构与数据流

```
库房打印终端 / 浏览器 / 自测脚本
        │  GET /api/templates/inbound-label
        │  Accept-Language: zh-CN | en-US | (空)
        ▼
┌──────────────────────────────────────────────┐
│  gateway  (FastAPI, 单 worker, :8000)         │
│  ┌──────────────────────────────────────────┐ │
│  │ CacheStore（按语言桶 zh/en/default 分键）  │ │
│  │  fresh HIT / stale ETag 复验 / 单飞 Future│ │
│  │  304 正文快照 + generation 代次提交校验     │ │
│  └───────────────┬──────────────────────────┘ │
│                  │ httpx (AsyncClient)         │
└──────────────────┼────────────────────────────┘
                   │  GET /templates/inbound-label
                   │  Accept-Language + If-None-Match
                   ▼
┌──────────────────────────────────────────────┐
│  origin  样例源站 (FastAPI, :8001)            │
│  · 内容协商：public 模式全返公版；             │
│    i18n 模式 zh→中文、en→英文、其余→公版兜底  │
│  · 每版稳定 ETag ("pub-1"/"zh-2" …)           │
│  · 响应头 Vary: Accept-Language                │
│  · Cache-Control: max-age=<可配>              │
│  · 304 条件复验；慢延迟 + 确定性闸门(gate)     │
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
  网关响应同样带 `Vary: Accept-Language` 与 `X-Cache-Key` 便于核对。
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

> 单飞范围是**单个网关进程的事件循环**，所以 Compose 中网关固定
> `--workers 1`（Dockerfile 内有注释）。多副本水平扩展的方案见文末未完成项。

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
│       ├── main.py               # 模板协商、ETag/304、max-age、换版/发版、慢延迟、闸门、日志
│       └── negotiation.py        # Accept-Language 归一化契约
├── gateway/                      # 标签模板下载网关（FastAPI）
│   ├── Dockerfile                # 单 worker（单飞前提）
│   ├── requirements.txt          # fastapi / uvicorn / httpx（版本与实测一致）
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # /api/templates/... 与全部 /api/admin/* 运维接口、/ 控制台
│       ├── cache.py              # ★ 分桶缓存 / 单飞 / 304 快照 / generation 代次
│       ├── lang.py               # 语言桶归一化
│       ├── origin_client.py       # httpx 异步源站客户端
│       ├── config.py              # 环境变量配置
│       └── console.html           # 零外部依赖的中文运维控制台（/ 路径）
└── tests/
    ├── Dockerfile                # selftest 镜像（仅标准库脚本）
    ├── concurrency_check.py     # ★ 74 项端到端断言（确定性闸门同步）
    ├── run_local.sh             # 无 Docker 时一键起服务+跑自测
    ├── .dockerignore
    └── results/
        ├── self-test-output.txt  # 正式复现运行：74/74（run_local.sh 落盘）
        ├── repeat-run-1.txt      # 稳定性复跑 1：74/74
        └── repeat-run-2.txt     # 稳定性复跑 2：74/74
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
| http://localhost:8000/docs | **网关 Swagger UI**：取模板、换版、慢回包全部可 Try it out |
| http://localhost:8000/ | 零依赖中文运维控制台（同样可完成全部操作，自动刷新缓存/日志） |
| http://localhost:8000/openapi.json | OpenAPI 描述（16 个路径） |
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
# 脚本会启动 :8001 origin 与 :8000 gateway、等待健康检查、运行 74 项自测，
# 输出同时写入 tests/results/self-test-output.txt，退出码即自测结果。
```

也可以手动起两个进程后直接 `python tests/concurrency_check.py`
（地址可用 `GATEWAY_BASE_URL` / `ORIGIN_BASE_URL` 覆盖）。

---

## 4. 在 /docs 上的操作脚本（等价 curl）

**① 取模板**——打开 `GET /api/templates/inbound-label`，在
`Accept-Language` 头参数里填 `zh-CN` / `en-US` / 留空：

```bash
curl -i http://localhost:8000/api/templates/inbound-label \
     -H 'Accept-Language: zh-CN'
# 关键响应头：
#   X-Cache: MISS | HIT | REVALIDATED_304 | REVALIDATED_200 | *_GENERATION_REJECTED | STALE_FALLBACK
#   X-Cache-Key: zh | en | default
#   X-Cache-Commit: committed | rejected | none
#   ETag: "zh-1"     Vary: Accept-Language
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

**③ 模拟源站慢回包**——两种手段：

```bash
# 固定延迟：每个模板请求 sleep delay_ms（端到端可测耗时）
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":0}'      # 关闭

# 确定性闸门：武装后模板请求在源站挂起（用于并发复验同步），释放后才应答
curl -X POST http://localhost:8000/api/admin/origin/gate/arm
# ... 此时发并发请求 / 换版 ...
curl -X POST http://localhost:8000/api/admin/origin/gate/release
```

观测与重置：

```bash
curl http://localhost:8000/api/admin/cache            # 缓存条目/状态/代次/metrics
curl http://localhost:8000/api/admin/origin/requests   # 源站请求日志（seq/桶/INM/304|200/pending）
curl -X POST http://localhost:8000/api/admin/cache/expire -H 'Content-Type: application/json' -d '{"key":"zh"}'
# key 也接受别名："public"/"pub" 映射到 default 公版桶，"zh-CN"/"en-US" 等按归一化映射
curl -X POST http://localhost:8000/api/admin/reset     # 一键回到公版 v1 初始态并清空缓存
```

---

## 5. 自测方案与实测结果

### 5.1 自测如何做到确定性

`tests/concurrency_check.py` 纯标准库、黑盒 HTTP，共 **74 条断言**，分 7 组。
并发场景不靠 sleep 猜时序，而是用源站**闸门**同步：武装闸门 → 屏障同时发起 N 个
并发请求 → 轮询 `/admin/requests` 直到源站出现 1 条 `pending` 记录（单飞 leader
已挂在闸门上）→ 断言源站请求数/INM/网关 waiters → 在挂起期间执行换版 →
释放闸门 → 收集全部响应并核对缓存快照与计数。每个场景开头先
`POST /api/admin/reset`，可重复执行。

| 组别 | 断言数 | 覆盖的需求点 |
|---|---:|---|
| DOCS | 4 | `/docs` 200、OpenAPI 13 个关键路径齐全、模板接口声明 Accept-Language 参数、中文控制台 200 |
| S0 公版预热 | 6 | 初始公版正文/ETag/Vary；MISS→HIT；max-age 内源站仅 1 次 |
| S1 语言隔离与换版 | 14 | switch-mode 生效并失效缓存；zh-CN/zh-TW→中文桶，en-US/en-GB→英文桶，fr-FR→公版兜底；三正文标记互不含、字节两两不同；快照三键独立；各语言仅首次回源 |
| S2 过期+304+6 并发单飞 | 16 | 真实 `max-age=2` 等待 2.3s 自然过期；6 并发只产生 **1** 个源站请求（INM `"zh-1"`）；快照 `waiters=5`；6 响应同为 `REVALIDATED_304/committed` 且正文唯一；源站终态 304（闸门等待 453ms）；`joined_singleflight` 增量 5；续期后 TTL≈1.79s 且再请求 HIT |
| S3 迟到 304 不回灌公版 | 17 | 公版复验 seq=2（INM `"pub-1"`）挂起期间换 i18n（公版版本不变）→ 缓存 `keys=[]`；释放后源站 304；发起方拿到发起时正文 PUB-v1，响应为 `..._GENERATION_REJECTED/rejected`；缓存仍无 default；代次拦截计数 +1；新请求 seq=3 无 INM 完整回源 MISS |
| S4 换版发公版 v2 + 4 并发 | 13 | 4 并发仅 1 个源站请求；换版并发布 `public_version=2`；迟到答复为 **200 且 version=2**；4 个调用方共享 `REVALIDATED_200_GENERATION_REJECTED`；缓存保持空、拦截 +1、单飞加入 +3；之后新请求 MISS 拿到 `"pub-2"`；源站恰有 2 条 default 记录（旧 INM 复验 + 无 INM 新请求）；中文桶仍 ZH-v1 且与 PUB-v2 隔离 |
| S5 慢回包旋钮 | 4 | 经网关设 700ms 延迟，实测请求耗时 **0.70s** 且返回 EN-v1；关闭后 zh 请求 **0.004s** 返回 ZH-v1 |

### 5.2 实测结果（本沙箱真实执行）

- 环境：Linux x86_64，Python 3.11.2，独立 venv 安装
  `fastapi 0.115.6 / uvicorn 0.34.0 / httpx 0.28.1`（与两份
  `requirements.txt` 钉版一致），用与 Dockerfile 相同的
  `uvicorn app.main:app` 命令分别在 :8001/:8000 起服务。
- **正式运行**（`bash tests/run_local.sh`，自带起服务/健康等待/落盘）：
  `SELF-TEST RESULT: 74 passed / 0 failed / 74 checks`，脚本退出码 0，
  完整输出见 [`tests/results/self-test-output.txt`](tests/results/self-test-output.txt)。
- **稳定性复跑**：对同一组服务连续再跑两轮，均为 `74 passed / 0 failed`、
  退出码 0，日志见
  [`repeat-run-1.txt`](tests/results/repeat-run-1.txt)、
  [`repeat-run-2.txt`](tests/results/repeat-run-2.txt)。
- 服务日志无任何 traceback/5xx：网关访问日志全部 `200`；两轮复跑期间
  源站模板响应统计为 `133 × 200`、`4 × 304`——恰好对应每轮 S2 的中文 304
  与 S3 的迟到公版 304（S4 的迟到答复按设计是 200）。
- 跨两轮的网关累计计数与断言互相吻合：
  `joined_singleflight=16`（每轮 S2 加入 5 + S4 加入 3）、
  `commit_rejected_generation=4`（每轮 S3/S4 各拦截 1 次迟到提交）、
  `revalidate_304=4`、`revalidate_200=2`。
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

工程从空仓库（HEAD 为空提交）新增如下文件，`git status` 中均为未跟踪新文件：

```
docker-compose.yml                 # Compose 编排（origin/gateway/selftest）
.gitignore
README.md                          # 本文档
origin/Dockerfile  origin/requirements.txt  origin/.dockerignore
origin/app/__init__.py  origin/app/main.py  origin/app/negotiation.py
gateway/Dockerfile  gateway/requirements.txt  gateway/.dockerignore
gateway/app/__init__.py  gateway/app/main.py  gateway/app/cache.py
gateway/app/lang.py  gateway/app/origin_client.py  gateway/app/config.py
gateway/app/console.html
tests/Dockerfile  tests/concurrency_check.py  tests/run_local.sh  tests/.dockerignore
tests/results/self-test-output.txt  tests/results/repeat-run-1.txt  tests/results/repeat-run-2.txt
```

自查要点：

- `python -m py_compile` 全部通过；`docker-compose.yml` YAML 解析通过。
- 自测脚本经三轮完整运行（含一次经 `run_local.sh` 的全新进程链路）全部 74/74。
- 手工 `/docs` 等价走查（重置→公版 MISS/HIT→换版→zh/en 分版 MISS→
  缓存快照→/docs 与 / 均 200）结果与断言一致。
- 未执行 git commit（按约定仅在用户要求时提交）；工作区改动即上述文件。

---

## 7. 未完成项与已知限制

1. **未在本机真实跑 Docker**：沙箱无 Docker 守护进程且无 root，Compose 构建/
   `selftest` 容器未实际执行；已用同版本依赖 + 同启动命令的本机进程完成等价实测。
   目标环境若 Docker Hub/PyPI 网络受限，需准备基础镜像与 wheel 缓存。
2. **单飞仅限单进程**：网关固定 1 worker；若要多副本/多 worker 水平扩展，
   需要把单飞锁与缓存放到共享存储（如 Redis `SET NX` +  pub/sub 等待），
   否则同一语言的并发复验可能在不同进程各发一次源站请求。
3. **语言匹配为简化契约**：采用 `Accept-Language` 首标签前缀归一
   （`zh*`/`en*`/其余公版），未实现 RFC 4647 的 q 值加权与
   `zh-Hant/zh-Hans` 细分；样例源站与网关共享同一约定，适合演练，
   生产应换成完整内容协商库并按完整 header 值做 Vary 键。
4. **缓存新鲜度计算简化**：以“收到响应时刻 + `max-age`”作为过期点，
   未校正 `Date`/`Age`，也未实现 `stale-while-revalidate`、
   网关对终端的条件请求（网关自身目前对终端始终回 200 + ETag 头）。
   本任务要求的 max-age 过期与 ETag 复验主路径已完整覆盖。
5. **Swagger UI 资源走 CDN**：FastAPI 默认 `/docs` 的 swagger-ui 静态资源
   来自 jsDelivr；完全离线的浏览器里 Swagger 界面可能加载不全
   （`/docs` 本身与 `/openapi.json` 正常）。已提供**零外部依赖**的
   中文控制台 `GET /`（`gateway/app/console.html`）完成全部操作；
   如需离线 `/docs`，可 vendored swagger-ui-dist 并用
   `FastAPI(docs_url=None)` + 自定义路由挂载静态资源。
6. **运维能力为样例级**：没有鉴权/TLS、Prometheus 指标、结构化日志与
   速率限制；`/api/admin/*` 与源站 `:8001` 端口在 Compose 中对宿主暴露，
   仅用于本地演练，生产部署应收敛端口并加访问控制。
7. **故障注入覆盖有限**：已实现“源站不可用/非 2xx 时沿用发起时正文”的
   stale 降级分支（`STALE_FALLBACK`），但自测未自动化覆盖源站 500、
   连接重置、客户端断连取消等路径；闸门有 30s 兜底超时防止永久挂起。

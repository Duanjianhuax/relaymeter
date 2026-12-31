# relaymeter

**面向 LLM 流量的计量中继** —— 单二进制的 OpenAI 兼容网关，按请求记录 token 用量与美元成本。

[English](README.md) | 简体中文

> **当前状态：M2b 完成 —— 多上游路由 + 故障转移 + 按 Key 配额 + Anthropic / DashScope 适配器。**
> 一个模型别名可由多个 provider 按权重服务（平滑加权轮询），并可用 `weight=0` 的备用 provider
> 在主侧失败时接管；每个 API Key 有 RPM 窗口与每日预算；原生 Anthropic（Messages API）与
> DashScope 适配器均已接入。带退避的重试、按 provider 熔断、以及基于 `X-Request-Id` 的幂等重放
> 已就位（M3）：带退避的重试、按 provider 熔断、基于 `X-Request-Id` 的幂等重放、请求 trace、
> Prometheus 指标、以及只读 admin API。剩余缺口都在「路线图」里写明。

## 已经能做什么

- **OpenAI 兼容透传。** `POST /v1/chat/completions` 与 `GET /v1/models`。
  出站只重写 `model` 一个字段（客户端别名 → 上游模型名），其余请求体逐字节转发，
  上游响应体原样返回。
- **流式（SSE）。** `stream: true` 时逐帧转发给客户端（每帧 `http.Flusher`，不缓冲）。
  网关自动补 `stream_options.include_usage` 以读到最后一帧的用量；上游若漏掉结尾的
  `[DONE]` 会补上。同时记录 `ttfb_ms` 与 `total_ms` 的耗时分解。
- **如实的流式记账。** 客户端中途断开 → 请求记为 `incomplete`，保留已消耗成本；
  上游在已发出部分字节后出错 → 向流内注入一帧 `data: {"error":...}`，请求记为 `failed`。
  两种情况都不会被悄悄丢弃。
- **多上游路由。** 一个别名映射到多个按权重绑定的 provider。正常流量按**平滑加权轮询**
  分发（大量请求下近乎精确）。`weight = 0` 表示**备用**：不接正常流量，只在主侧失败时接管。
  **只有可重试错误**（连接失败 / 超时 / 5xx / 429）才转移，最多跨 provider 一次；
  客户端 4xx 原样透传。每次转移记为请求上的一条 `retry_event`。
  **限流放大注意：** 429（被限流）属可重试错误，会触发转移到备用；若主备共享同一上游配额，
  一次客户端请求就变成两次上游调用，可能**加剧**限流。这是所有网关都有的重试放大权衡，
  不是 bug——在意的话把备用配在独立配额上。
- **带退避的重试。** 一次客户端请求最多发 3 次上游调用（首次 + 同上游重试 + 跨上游转移共享
  这一个预算）。同上游重试先退避 200ms、再 600ms（±20% 抖动）；跨上游转移不等待。
  重试事件按「重试次数」记（3 次尝试 → 2 条事件）。
- **按 provider 熔断。** 每个 provider 一个熔断器，**按每次尝试**计故障（5xx / 超时 / 连接错误，
  以及上游 401/403——即 provider 自身密钥坏了）。连续 **5** 次故障后熔断 **30s**，从候选列表中
  剔除（其它 provider 照常服务，不拒绝整个请求）。窗口过后进入**半开**，只放行**一个**探测请求：
  成功则闭合，失败则再熔断 30s。`429` 与非鉴权的 `4xx` **不计**——它们不能说明上游不健康。
  上游 **401/403（渠道凭据失效）计入**故障数，但**从不重试**：密钥填错的话每次重试都会同样失败，
  连续 5 次鉴权失败后熔断打开，该别名开始返回 `503 circuit_open`——看到这个先查 provider 的 key，
  别去查网关。
  若全部候选在发起前就已熔断，请求返回 `503 circuit_open`，落库 `status = error`、`cost = 0`，
  不触达上游；若熔断在**请求中途**打开（已尝试过一次且失败），同样 503，但落库 `status = failed`
  ——这一行的上游已经被碰过。
- **幂等重放（`X-Request-Id`）。** 带 `X-Request-Id` 的**非流式**请求最多真正执行一次：
  首个请求正常执行并存下结果；同 ID 的请求若在它仍在跑时到达 → `409 request_in_progress`；
  若在它跑完后到达 → `200`，返回**逐字节相同**的首次响应，并带 `X-Idempotent-Replay: true`。
  重放和 409 都不是真实请求——不占 RPM、也不受日预算阻挡。首次失败的请求同样可重放
  （相同状态码 + body），不会重新打上游。**边界：** 流式请求（`stream: true`）不参与幂等
  ——SSE 无法重放；响应体超过 **64KB** 时不存、不重放（返回 `X-Idempotency: skipped`，重发会真的再执行）。
  超过 60s 的 `running` 记录视为所属进程崩溃，可被重新抢占，进程崩溃不会永久锁死某个 ID。
- **API Key 鉴权。** 客户端 key 以 SHA-256 哈希存储，明文仅在种子时刻展示一次；
  上游 provider key 用 AES-256-GCM 加密落库。
- **计量。** 每个请求算出 `prompt_tokens`、`completion_tokens`、`cost_usd`（6 位小数），
  价格取自别名的每百万 token 单价。上游未返回 `usage` 时按字符数估算，
  并在该行标记 `estimated = true`。
- **按 Key 配额。** 每个 API Key 有 `rpm_limit`（内存 60s 滑动窗口，每次请求都会裁剪掉
  过期时间戳，内存有界）与 `daily_budget_usd`（按自然日、**仅汇总当前这个 key** 从 `requests`
  表种子累计，之后内存累加）。自然日在**服务器本地时区的零点**切换（由 limiter 的时钟决定）。
  超任一限制 → `429`，`rate_limited` 或 `quota_exceeded`。预算计入 `ok`/`failed`/`incomplete`
  三类请求的真实已消耗成本。**预算是软限制：** 请求到达时检查、完成后才计入成本，
  所以已在途的并发请求可能超支各自约一笔请求的成本。配额是**进程内**的——多实例各算各的。
  `rpm_limit = 0` 或 `daily_budget_usd = 0` 表示**不限制**，不是「禁止」（判据都走 `> 0`）。
  要停用一个泄漏的 key，请直接禁用该 key，而不是把限额填 0。被限流的 429 请求同样写入
  `requests` 表（`status = error`、`cost = 0`），所以基于该表算的「请求量」**包含被拒的请求**——
  若只想要真实上游调用量，请排除 `error_code IN ('rate_limited', 'quota_exceeded')`。
- **SQLite 持久化**（WAL、纯 Go 驱动、无 CGO）：`providers`、`models`、`model_targets`、
  `api_keys`、`requests`、`traces`、`idempotency` 七张表。
- **Provider 适配器。** OpenAI 兼容（默认）、Anthropic（Messages API）、DashScope（原生生成 API）。
  每个适配器都双向翻译——请求与响应——成网关及其 OpenAI SDK 客户端期望的 OpenAI 形状：
  - *Anthropic：* system → 顶层 `system`、`max_tokens` 填默认值；content blocks →
    `choices[].message`、`stop_reason` → `finish_reason`。其**流式被翻译成 OpenAI chunk 帧**
    （`message_start` / `content_block_delta` / `message_delta` → 带 `choices[].delta` 的
    `chat.completion.chunk`）；`usage` 由 `message_start`（输入）与 `message_delta`（输出）拼出。
  - *DashScope：* `input.messages` / `parameters` 嵌套、流式用 `incremental_output`；
    `output.choices[].message` → `choices[].message`。其流**没有 `[DONE]` 哨兵**，适配器自行合成
    结尾的 finish + usage + `[DONE]` 帧；非终止帧上的 `"null"` finish_reason 被归一化掉。
  - 若 provider 暴露的是 DashScope 的 OpenAI「兼容模式」，应使用 `openai` 类型并填
    `.../compatible-mode` 的 base URL。
- **健康检查。** `GET /healthz` → `{"ok":true}`。

## 路线图

| 能力 | 状态 |
|---|---|
| 流式（`stream: true`） | ✅ 已实现（M2a） |
| 多上游、权重、故障转移 | ✅ 已实现（M2b 第 1 部分） |
| 配额 / RPM 限流 | ✅ 已实现（M2b 第 2 部分） |
| Anthropic 适配器 | ✅ 已实现（M2b 第 3 部分） |
| DashScope 适配器 | ✅ 已实现（M2b 第 3 部分） |
| Tool / function calling | 仅 openai 型上游透传；anthropic / dashscope 返回 `400 unsupported_parameter` |
| 带退避的重试、尝试总预算 | ✅ 已实现（M3 第 1 部分） |
| 熔断（5 次故障 / 30s / 半开探测 1 个） | ✅ 已实现（M3 第 2 部分） |
| 幂等重放（`X-Request-Id`，非流式，≤64KB） | ✅ 已实现（M3 第 3 部分） |
| Trace 回放、Prometheus 指标 | ✅ 已实现（M3 第 4 部分） |
| Web 控制台（Vue 3） | ✅ 已实现（M4） |
| Admin API（只读 traces/requests/metrics） | ✅ 已实现（M3 第 4 部分）—— provider/密钥仍用 YAML 种子文件写入 |
| CI、lint 门禁、带版本号的产物 | ✅ 已实现（M5） |
| lint 存量清理（89 条既有问题） | ⬜ 未开始（M6）—— 台账见 [`docs/lint.md`](docs/lint.md) |

## 快速开始

三条命令起服务（Go 1.27+，无 CGO）：

```bash
# 1. 填两个必填密钥：RELAYMETER_ENC_KEY，以及 RELAYMETER_ADMIN_TOKEN
#    （不设后者则 admin 端口和 /ui/ 都不启动）。
cp .env.example .env

# 2. 构建二进制（同时把前端打进二进制）。
make web && make build

# 3. 载入 env 并启动。数据面 :8080，admin + /ui/ :9090。
set -a; . ./.env; set +a; ./relaymeter
```

还需要种子：`cp bootstrap.example.yaml bootstrap.yaml`（并设
`RELAYMETER_BOOTSTRAP=./bootstrap.yaml`），首次启动时创建 1 个 provider、1 个别名、1 个客户端 key。
`RELAYMETER_ENC_KEY` 支持原始 32 字节字符串、hex、base64 三种写法。
`./relaymeter --help` 打印全部 flag/env，`./relaymeter -version` 打印构建版本。

| 环境变量 | 默认值 | 不设会怎样 |
|---|---|---|
| `RELAYMETER_ENC_KEY` | — | **致命**：进程拒绝启动（加密上游 key 的 AES 密钥为必填） |
| `RELAYMETER_ADMIN_TOKEN` | — | admin API 与 `/ui/` **都不启动**（fail-closed，打一条 `WARN`）。数据面照常服务。 |
| `RELAYMETER_LISTEN_ADDR` | `:8080` | 数据面用默认地址 |
| `RELAYMETER_ADMIN_ADDR` | `127.0.0.1:9090` | admin/metrics 绑 loopback:9090 |
| `RELAYMETER_DB_PATH` | `./relaymeter.db` | 在 CWD 旁新建 SQLite 文件 |
| `RELAYMETER_BOOTSTRAP` | （无） | 不种子；DB 从空开始（无 provider/key → 客户端调用 401/404） |
| `RELAYMETER_LOG_LEVEL` | `info` | 保持 `info` |

### 发一个请求

```bash
curl -s http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-demo-REPLACE_ME" \
  -H "Content-Type: application/json" \
  -d '{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}'
```

上游 JSON 原样返回，同时 `requests` 表落一行带 token 数与 `cost_usd`：

```bash
sqlite3 relaymeter.db \
  "select alias, prompt_tokens, completion_tokens, cost_usd from requests order by id desc limit 1;"
```

### 流式请求

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-demo-REPLACE_ME" \
  -H "Content-Type: application/json" \
  -d '{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"数到5"}]}'
```

帧边到边刷出，结尾一定补 `data: [DONE]`。该流式请求在 `requests` 中记为
`stream=1`，带 `ttfb_ms`、`total_ms`，`status` ∈ `ok` / `failed` / `incomplete` / `error`。
前三者触达了上游（后两者仍记录已消耗成本）；`error` 表示网关侧拒绝、未触达上游
（鉴权失败 / 别名不存在 / 参数不支持 / 限流 / 超预算），`cost_usd = 0`。

### 观测：admin API 与 /metrics

admin API 与 `/metrics` 监听在**独立端口**（`RELAYMETER_ADMIN_ADDR`，默认
`127.0.0.1:9090`），避免 alias/provider 这类 label 从面向客户端的端口泄露。它 **fail-closed**：
未设置 `RELAYMETER_ADMIN_TOKEN` 时不启动 admin 端口（仅打一条 WARN）。除 `/admin/healthz`
外，每个端点都要求 `X-Admin-Token` 头（常量时间比较）；token 错或缺失 → `401 {"error":"unauthorized"}`。

| 端点 | 用途 |
|---|---|
| `GET /admin/healthz` | `{"status":"ok","version":"..."}` —— 探活，无需 token |
| `GET /admin/traces?id=<request_id>` | 单条可回放 trace；不存在 → `404` |
| `GET /admin/requests?limit=50&status=&alias=` | 最近请求，按时间倒序；`limit` 上限 200 |
| `GET /metrics` | Prometheus 文本暴露格式 |

```bash
curl -s -H "X-Admin-Token: $TOKEN" http://127.0.0.1:9090/admin/traces?id=<id>
curl -s -H "X-Admin-Token: $TOKEN" http://127.0.0.1:9090/metrics
```

每个请求都会写一条 trace（按请求 id 索引），`events` 是按时间升序的 JSON 数组
——`attempt` / `retry` / `failover` / `circuit_open` / `error` / `done`，超过 64 条时补一条
`truncated`——以及按 200 rune 截断的 body preview 和整段 body 的 sha256。

暴露 5 个指标（label 绝不含 `key_id`/`tenant`；未触达上游时 `provider="unknown"`；
`status` 取值与 `requests.status` 的四值一致）：

| 指标 | label |
|---|---|
| `relaymeter_requests_total` | `provider`、`alias`、`status` |
| `relaymeter_tokens_total` | `provider`、`type`（`prompt`\|`completion`）|
| `relaymeter_cost_usd_total` | `provider`、`alias` |
| `relaymeter_upstream_latency_seconds` | `provider`（直方图，桶 0.05…30）|
| `relaymeter_idempotent_replays_total` | 无 |

幂等重放只让 `relaymeter_idempotent_replays_total` 加一：它不触达上游、不增 `requests_total`、
不写 trace 行。

### 观测：Web 控制台（`/ui/`）

单页运维台已 embed 进二进制，挂在 `/ui/`（admin 端口，HTML 本身无需 token）。先构建前端，
再重建二进制让新产物 embed 进去：

```bash
make web     # cd web && npm ci && npm run build → internal/admin/dist/
make build   # 通过 //go:embed 把 dist/ 打进 ./relaymeter
```

打开 `http://127.0.0.1:9090/ui/`，把 `RELAYMETER_ADMIN_TOKEN` 填进右上角 token 输入框
（存 `sessionStorage`，以 `X-Admin-Token` 发出）。未填前页面显示「未授权」、不发任何
`/admin/*` 请求。控制台只读既有的 admin 端点，不新增 API 面。

截图（均在 admin 端口，已注入 token）：请求列表 + 指标卡与口径说明（卡片自进程启动起计数，
下方表格是落库历史）、带事件时间线的 trace 抽屉、以及按错误状态过滤的视图：

![请求列表](docs/screenshots/01-list.png)

![trace 抽屉](docs/screenshots/02-drawer.png)

![错误过滤](docs/screenshots/03-filter-error.png)

**Prometheus 抓取**：`/metrics` 同样要 token，抓取配置必须带上 `X-Admin-Token` 头，
否则每次 scrape 都是 `401`：

```yaml
scrape_configs:
  - job_name: relaymeter
    static_configs: [{ targets: ['127.0.0.1:9090'] }]
    http_headers:
      X-Admin-Token:
        values: ['<token>']
```

## 目录结构

```
cmd/relaymeter/        main 包 —— 参数/环境装配、HTTP 服务
internal/config/       环境变量 + YAML 种子加载、AES 密钥解码
internal/cryptoutil/   上游 provider key 的 AES-GCM 封存
internal/store/        SQLite 访问、手写 SQL、迁移
internal/provider/     OpenAI 兼容上游适配器（非流式 + SSE 流式）
internal/router/       别名 → provider 解析
internal/metering/     token 计量与成本计算
internal/proxy/        HTTP 层：鉴权、路由、转发、SSE 流、落库
internal/trace/        每请求 trace 时间线（events）+ preview/sha256
internal/metrics/      手写 Prometheus 暴露（5 个系列，无第三方依赖）
internal/admin/        admin API + /metrics（独立端口，token fail-closed）
```

**请求路径。** `cmd/relaymeter` 装配各服务。`/v1/chat/completions` 进入 `proxy`，先鉴权客户端 key、
查配额，再让 `router` 把别名解析成带权重的 provider。`proxy` 负责重试 / 转移 / 熔断 / 幂等逻辑，
调用某个 `provider` 适配器（OpenAI / Anthropic / DashScope）访问上游。每次尝试都写 `trace` 事件、
更新 `metrics`，请求结束后经 `store`（SQLite）落库，`metering` 负责算 token 与成本。只读的
`admin` 服务重读 `store` + `metrics` 并提供 `/ui/`。

## 已知边界

- **Tool / function calling** 仅对 `openai` 型上游透传。Anthropic 与 DashScope 适配器**不**翻译
  tool 调用——带 `tools` 的请求打到这两类 provider 会返回 `400 unsupported_parameter`。这是
  M2b 有意划定的范围边界，不是 bug。
- 日预算配额是**进程内**的（多实例部署各算各的），且是**软限制**（在途请求可能超支约一笔请求的成本）。
- 流式请求不参与幂等重放（SSE 无法重放）；超过 64KB 的响应会正常返回但不存盘、不重放。

## 质量门禁

CI 跑 `gofmt`、`go vet`、`go test`、lint 门禁与前端构建。lint 只对**新增**代码把关：M4 基线时
既存的问题记在 [`docs/lint.md`](docs/lint.md)，用
`golangci-lint run --new-from-rev=<基线> ./...` 排除，因此存量不会悄悄增长。存量清理由 M6 完成。

## 技术栈

Go 1.27 · `net/http`（标准库 mux，不用框架）· `modernc.org/sqlite`（纯 Go、无 CGO、
手写 SQL、不用 ORM）· `log/slog` · `gopkg.in/yaml.v3` · `crypto/aes`（GCM）

## 许可

[Apache-2.0](LICENSE)

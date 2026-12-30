# relaymeter

**面向 LLM 流量的计量中继** —— 单二进制的 OpenAI 兼容网关，按请求记录 token 用量与美元成本。

[English](README.md) | 简体中文

> **当前状态：M2b 完成 —— 多上游路由 + 故障转移 + 按 Key 配额 + Anthropic / DashScope 适配器。**
> 一个模型别名可由多个 provider 按权重服务（平滑加权轮询），并可用 `weight=0` 的备用 provider
> 在主侧失败时接管；每个 API Key 有 RPM 窗口与每日预算；原生 Anthropic（Messages API）与
> DashScope 适配器均已接入。带退避的重试与其余韧性工作进入 M3。剩余缺口都在「路线图」里写明，
> 不留隐含窟窿。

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
| 熔断 | M3 |
| Trace 回放、Prometheus 指标 | M3 |
| Web 控制台（Vue 3） | M4 |
| Admin API | 未开始 —— provider/密钥目前用 YAML 种子文件写入 |

## 快速开始

```bash
make build                                  # 产出 ./relaymeter
cp .env.example .env                        # 填 RELAYMETER_ENC_KEY
cp bootstrap.example.yaml bootstrap.yaml    # 种子：1 个 provider、1 个别名、1 个 key
./relaymeter --help                         # 打印全部支持的环境变量
./relaymeter
```

`RELAYMETER_ENC_KEY` 支持原始 32 字节字符串、hex、base64 三种写法。

| 环境变量 | 含义 |
|---|---|
| `RELAYMETER_ENC_KEY` | **必填** —— 用于加密上游 provider key 的 AES 密钥 |
| `RELAYMETER_LISTEN_ADDR` | 监听地址，默认 `:8080` |
| `RELAYMETER_DB_PATH` | SQLite 文件路径，默认 `./relaymeter.db` |
| `RELAYMETER_BOOTSTRAP` | YAML 种子文件路径 |
| `RELAYMETER_LOG_LEVEL` | `debug` / `info` / `warn` / `error` |
| `RELAYMETER_ADMIN_ADDR` | 预留给 Admin API（M1 未使用） |
| `RELAYMETER_ADMIN_TOKEN` | 预留给 Admin API（M1 未使用） |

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
```

## 技术栈

Go 1.27 · `net/http`（标准库 mux，不用框架）· `modernc.org/sqlite`（纯 Go、无 CGO、
手写 SQL、不用 ORM）· `log/slog` · `gopkg.in/yaml.v3` · `crypto/aes`（GCM）

## 许可

[Apache-2.0](LICENSE)

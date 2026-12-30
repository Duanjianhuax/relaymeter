# relaymeter

**面向 LLM 流量的计量中继** —— 单二进制的 OpenAI 兼容网关，按请求记录 token 用量与美元成本。

[English](README.md) | 简体中文

> **当前状态：M2a —— 已支持流式。** 网关逐帧转发 SSE 流，并从流本身计量用量。
> 多上游权重、故障转移、配额，以及 Anthropic / DashScope 适配器尚未开始（M2b）；
> 剩余缺口都在下面的「路线图」里写明，不留隐含窟窿。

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
- **API Key 鉴权。** 客户端 key 以 SHA-256 哈希存储，明文仅在种子时刻展示一次；
  上游 provider key 用 AES-256-GCM 加密落库。
- **别名路由。** 客户端只认模型别名，由别名解析到「provider + 上游模型」，
  调用方无需知道背后是哪家。
- **计量。** 每个请求算出 `prompt_tokens`、`completion_tokens`、`cost_usd`（6 位小数），
  价格取自别名的每百万 token 单价。上游未返回 `usage` 时按字符数估算，
  并在该行标记 `estimated = true`。
- **SQLite 持久化**（WAL、纯 Go 驱动、无 CGO）：`providers`、`models`、`api_keys`、
  `requests`、`traces`、`idempotency` 六张表。
- **健康检查。** `GET /healthz` → `{"ok":true}`。

## 路线图

| 能力 | 状态 |
|---|---|
| 流式（`stream: true`） | ✅ 已实现（M2a） |
| 多上游、权重、故障转移 | M2b |
| 配额 / RPM 限流 | M2b |
| Anthropic、DashScope 适配器 | M2b |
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
`stream=1`，带 `ttfb_ms`、`total_ms`，`status` ∈ `ok` / `failed` / `incomplete`
（后两者仍记录已消耗成本）。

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

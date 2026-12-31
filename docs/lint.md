# Lint 台账 — relaymeter

**基线提交（M4 收尾）：** `d7fbfb6ad8ba8e72f6c2e75cc6a1baf28ada6d0b`

**门禁命令（CI 与本地同一行）：**

```
golangci-lint run --new-from-rev=d7fbfb6ad8ba8e72f6c2e75cc6a1baf28ada6d0b ./...
```

`--new-from-rev` 只对基线之后新增的问题报错；基线时已存在的全部放过。门禁 exit code 必须为 0。

**全量命令（本台账来源）：**

```
golangci-lint run ./...
```

**对账：** `golangci-lint run ./...` 输出 **89** 条问题；本台账逐条列出 **89** 条。两个数字相等。

- errcheck 34 · revive 51 · staticcheck 2 · unused 2

> 本台账是「只记账不修」的产物。清理按 §末尾计划在 M6 分组进行，本单一条存量都没改。
> 三个资源类 linter（bodyclose / sqlclosecheck / rowserrcheck）在全量输出里 **0 条**。

---

## P0 — 可能是真 bug（errcheck：关键路径的资源/IO 未检查）

本组 17 条，全部是 `errcheck`，全部在**生产代码**里。逐条判定见「判定」列。

| # | 文件:行 | linter | 原因 | 判定 |
|---|---|---|---|---|
| 1 | cmd/relaymeter/main.go:34 | errcheck | `fmt.Fprintf` 写 usage 文本的返回值未检查 | 真问题(低危)：用法/help 文本写入失败无法也无需补救（写向 stdout/stderr，进程随后退出）；现在不改，M6 可加 `_ =` 显式忽略。 |
| 2 | cmd/relaymeter/main.go:42 | errcheck | `fmt.Fprint` 写 usage 文本的返回值未检查 | 同上：usage 文本输出失败不可恢复，不构成运行时 bug；M6 显式忽略。 |
| 3 | cmd/relaymeter/main.go:79 | errcheck | `defer st.Close()` 的返回值未检查 | 非 bug：进程退出时关闭 SQLite（WAL 已 checkpoint），close 错误在关机路径无法处理；M6 可显式忽略。 |
| 4 | internal/provider/anthropic.go:81 | errcheck | `defer resp.Body.Close()` 返回值未检查 | 非 bug：body 已在下方 `io.ReadAll` 读完，关闭失败不丢数据也不影响响应解析。 |
| 5 | internal/provider/anthropic.go:123 | errcheck | 非 2xx 错误分支里 `resp.Body.Close()` 返回值未检查 | 非 bug：body 已经 `readAll` 进错误对象，close 错误无可利用信息，错误仍按上游状态码返回。 |
| 6 | internal/provider/dashscope.go:79 | errcheck | `defer resp.Body.Close()` 返回值未检查 | 非 bug：同 anthropic，body 已完整读取后再关闭，close 错误不影响结果。 |
| 7 | internal/provider/dashscope.go:121 | errcheck | 非 2xx 错误分支 `resp.Body.Close()` 未检查 | 非 bug：body 已读入错误对象，close 失败不改变已确定的错误返回。 |
| 8 | internal/provider/openai.go:82 | errcheck | `defer resp.Body.Close()` 未检查 | 非 bug：body 读毕后关闭，close 错误不丢数据。 |
| 9 | internal/provider/openai_stream.go:44 | errcheck | 非 2xx 分支 `resp.Body.Close()` 未检查 | 非 bug：错误 body 已读出，close 失败不改变返回的错误。 |
| 10 | internal/proxy/sse.go:66 | errcheck | `defer sess.Close()`（流式会话）返回值未检查 | 非 bug：handler 退出时关闭上游流；此时响应已发送完毕，close 错误无处上报，且不改变已落库的状态。M6 可显式忽略并加注释。 |
| 11 | internal/store/store.go:153 | errcheck | `defer rows.Close()` 未检查 | 非 bug：**rowserrcheck 通过**——本函数结束前 `return false, rows.Err()` 已覆盖迭代错误；close 错误在已读完全部行后不携带新信息。 |
| 12 | internal/store/store.go:203 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上，末尾 `rows.Err()` 已检查，7 处 rows 循环模式一致且都被 rowserrcheck 认可。 |
| 13 | internal/store/store.go:266 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上，`rows.Err()` 已在返回处检查。 |
| 14 | internal/store/store.go:298 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上。 |
| 15 | internal/store/store.go:397 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上。 |
| 16 | internal/store/store.go:450 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上。 |
| 17 | internal/store/store.go:532 | errcheck | `defer rows.Close()` 未检查 | 非 bug：同上。 |

**P0 结论：** 17 条中无一条是「资源泄漏 / 未读 body / 迭代错误被吞」的真 bug。7 处 `rows.Close()` 全部有配套的 `rows.Err()`（rowserrcheck 0 命中佐证）；10 处 `resp.Body.Close()` 全部在 body 读完/读入错误对象之后；2 处 usage `fmt.Fprint*` 与 1 处 shutdown 期 `st.Close()` 属不可恢复路径。均排入 M6，用显式 `_ =` 或带注释的忽略处理，不改行为。

---

## P1 — 可维护性（revive：导出符号缺注释 / 包级文档）

本组 23 条，全部 `revive`。均**不影响行为**，属于对外/包接口的可读性。M6 分组补注释即可。

| # | 文件:行 | linter | 原因 | 判定 |
|---|---|---|---|---|
| 18 | internal/config/config.go:1 | revive | 包缺 package comment | 风格偏好：内部应用包，非对外库；补一行包注释即可。 |
| 19 | internal/config/config.go:40 | revive | 导出类型 `ProviderSeed` 缺注释 | 风格偏好：种子结构体，补注释。 |
| 20 | internal/config/config.go:69 | revive | 导出类型 `KeySeed` 缺注释 | 风格偏好：同上。 |
| 21 | internal/provider/anthropic.go:65 | revive | 导出方法 `Anthropic.Complete` 缺注释 | 风格偏好：Provider 接口实现，补方法注释。 |
| 22 | internal/provider/anthropic.go:103 | revive | 导出方法 `Anthropic.Stream` 缺注释 | 风格偏好：同上。 |
| 23 | internal/provider/dashscope.go:63 | revive | 导出方法 `DashScope.Complete` 缺注释 | 风格偏好：同上。 |
| 24 | internal/provider/dashscope.go:101 | revive | 导出方法 `DashScope.Stream` 缺注释 | 风格偏好：同上。 |
| 25 | internal/provider/iface.go:40 | revive | 导出常量 `ErrUnknown` 所在块缺注释 | 风格偏好：错误类型枚举，补块注释。 |
| 26 | internal/provider/openai.go:63 | revive | 导出方法 `OpenAICompat.Complete` 缺注释 | 风格偏好：同上。 |
| 27 | internal/store/idempotency.go:15 | revive | `IdemClaimed` 注释未以该名字开头 | 风格偏好：注释语义正确，只是格式；改成 `// IdemClaimed ...` 形态。 |
| 28 | internal/store/idempotency.go:17 | revive | `IdemRunning` 注释未以该名字开头 | 风格偏好：同上。 |
| 29 | internal/store/idempotency.go:19 | revive | `IdemReplay` 注释未以该名字开头 | 风格偏好：同上。 |
| 30 | internal/store/store.go:15 | revive | 空白导入 `_ "modernc.org/sqlite"` 缺说明注释 | 风格偏好：这是驱动注册的惯用空白导入，补一行 `// register sqlite driver` 注释即可。 |
| 31 | internal/store/store.go:181 | revive | `Store.UpsertProvider` 缺注释 | 风格偏好：补方法注释。 |
| 32 | internal/store/store.go:192 | revive | `Store.GetProvider` 缺注释 | 风格偏好：同上。 |
| 33 | internal/store/store.go:197 | revive | `Store.ListProviders` 缺注释 | 风格偏好：同上。 |
| 34 | internal/store/store.go:233 | revive | `Store.UpsertModel` 缺注释 | 风格偏好：同上。 |
| 35 | internal/store/store.go:244 | revive | `Store.GetModel` 缺注释 | 风格偏好：同上。 |
| 36 | internal/store/store.go:260 | revive | `Store.ListModels` 缺注释 | 风格偏好：同上。 |
| 37 | internal/store/store.go:280 | revive | `Store.UpsertModelTarget` 缺注释 | 风格偏好：同上。 |
| 38 | internal/store/store.go:314 | revive | `Store.UpsertKey` 缺注释 | 风格偏好：同上。 |
| 39 | internal/store/store.go:326 | revive | `Store.GetKeyByHash` 缺注释 | 风格偏好：同上。 |
| 40 | internal/store/store.go:354 | revive | `Store.InsertRequest` 缺注释 | 风格偏好：同上。 |

---

## P2 — 风格（行长/命名/可简化/测试参数/死代码）

本组 49 条：revive 28（unused-parameter 27 + time-naming 1）、errcheck 17（全在测试里）、staticcheck 2、unused 2。均**不影响行为**。

| # | 文件:行 | linter | 原因 | 判定 |
|---|---|---|---|---|
| 41 | internal/proxy/failover.go:22 | revive | 变量 `backoffSecond` 是 `time.Duration` 却带 `Second` 后缀（值为 600ms） | 风格偏好：命名误导（后缀与单位不符），行为正确；M6 重命名 `backoffSecond`→`backoffStep` 之类。 |
| 42 | internal/provider/anthropic_test.go:129 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：测试桩，改 `_` 即可。 |
| 43 | internal/provider/anthropic_test.go:235 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 44 | internal/provider/dashscope_test.go:200 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 45 | internal/proxy/breaker_test.go:194 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 46 | internal/proxy/breaker_test.go:420 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 47 | internal/proxy/failover_test.go:66 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 48 | internal/proxy/failover_test.go:71 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 49 | internal/proxy/failover_test.go:118 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 50 | internal/proxy/failover_test.go:123 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 51 | internal/proxy/idem_test.go:63 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 52 | internal/proxy/idem_test.go:201 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 53 | internal/proxy/idem_test.go:225 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 54 | internal/proxy/retry_test.go:22 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 55 | internal/proxy/retry_test.go:139 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 56 | internal/proxy/retry_test.go:227 | revive | 测试 handler 参数 `w` 未使用 | 风格偏好：同上。 |
| 57 | internal/proxy/retry_test.go:256 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 58 | internal/proxy/retry_test.go:294 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 59 | internal/proxy/sse_test.go:170 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 60 | internal/proxy/sse_test.go:304 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 61 | internal/proxy/tools_test.go:86 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 62 | internal/proxy/tools_test.go:152 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 63 | internal/proxy/tools_test.go:175 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 64 | internal/proxy/tools_test.go:179 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 65 | internal/proxy/tools_test.go:218 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 66 | internal/proxy/tools_test.go:244 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 67 | internal/proxy/trace_test.go:149 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 68 | internal/proxy/trace_test.go:220 | revive | 测试 handler 参数 `r` 未使用 | 风格偏好：同上。 |
| 69 | cmd/relaymeter/main_test.go:21 | errcheck | `defer st.Close()` 未检查 | 风格偏好：测试清理，无需检查。 |
| 70 | internal/provider/anthropic_test.go:69 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：测试 handler 写固定响应体，写失败不影响断言。 |
| 71 | internal/provider/anthropic_test.go:134 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 72 | internal/provider/anthropic_test.go:135 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 73 | internal/provider/anthropic_test.go:159 | errcheck | `sess.Close()` 未检查 | 风格偏好：测试流式会话关闭。 |
| 74 | internal/provider/anthropic_test.go:237 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 75 | internal/provider/anthropic_test.go:238 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 76 | internal/provider/anthropic_test.go:251 | errcheck | `sess.Close()` 未检查 | 风格偏好：同上。 |
| 77 | internal/provider/dashscope_test.go:63 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 78 | internal/provider/dashscope_test.go:118 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 79 | internal/provider/dashscope_test.go:135 | errcheck | `sess.Close()` 未检查 | 风格偏好：同上。 |
| 80 | internal/provider/dashscope_test.go:202 | errcheck | `io.WriteString(w,...)` 未检查 | 风格偏好：同上。 |
| 81 | internal/provider/dashscope_test.go:215 | errcheck | `sess.Close()` 未检查 | 风格偏好：同上。 |
| 82 | internal/store/idempotency_test.go:64 | errcheck | `st2.Close()` 未检查 | 风格偏好：测试清理。 |
| 83 | internal/store/idempotency_test.go:79 | errcheck | `st.Close()` 未检查 | 风格偏好：测试清理。 |
| 84 | internal/store/migrate_test.go:64 | errcheck | `st.Close()` 未检查 | 风格偏好：测试清理。 |
| 85 | internal/store/migrate_test.go:108 | errcheck | `st2.Close()` 未检查 | 风格偏好：测试清理。 |
| 86 | internal/provider/dashscope.go:16 | unused | 常量 `dashscopeMaxTokens`（1500）未被引用 | 风格偏好：死代码；默认 max_tokens 实际在别处填，此常量是遗留。M6 删除。 |
| 87 | internal/proxy/handler.go:33 | unused | 常量 `previewLimit`（200）未被引用 | 风格偏好：死代码；preview 截断在 trace 包实现，此处遗留。M6 删除。 |
| 88 | internal/proxy/handler.go:482 | staticcheck | `QF1001`：`!(A && B)` 可写成 De Morgan | 风格偏好：逻辑等价，可简化；不改变行为。 |
| 89 | internal/proxy/sse_test.go:105 | staticcheck | `QF1001`：`!(A && B && C)` 可写成 De Morgan | 风格偏好：测试断言逻辑等价，可简化。 |

---

## 清理计划（M6 执行，本单不执行）

原则：**按 linter 分组，一组一个 commit，每组清完 `go test ./... -count=1` 全绿再进下一组。**
每清完一组，回本台账把对应条目勾掉。

1. **组 A — revive 测试 unused-parameter（#42–#68，27 条）**：测试 handler 的 `r`/`w` 改 `_`。纯机械改动，不改逻辑。清完 `go test ./...`。
2. **组 B — revive 导出符号/包注释（#18–#40，含 idempotency 常量与 blank-import 注释，共 23 条）**：补注释、修注释前缀、给驱动空白导入加说明。清完 `go test ./...`。
3. **组 C — errcheck 测试清理（#69–#85）**：测试里 `defer x.Close()`/`io.WriteString` 统一 `_ =` 或 `t.Cleanup`。清完 `go test ./...`。
4. **组 D — errcheck 生产路径（#1–#17，P0 组）**：保留现有行为，仅对不可恢复路径显式 `_ =` 并加一行注释（body 读完后的 Close、shutdown 期 st.Close、usage 输出）。**不改任何控制流**。清完 `go test ./...`。
5. **组 E — staticcheck + unused + 命名（#41、#86–#89）**：删两个死常量、`backoffSecond` 重命名、两处 De Morgan 简化。清完 `go test ./...`。

全部 5 组清完后，可把 `.golangci.yml` 的 `--new-from-rev` 门禁退化为全量 `golangci-lint run ./...`。

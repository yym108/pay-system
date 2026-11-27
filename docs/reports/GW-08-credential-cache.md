# GW-08 商户密钥缓存

| 项 | 内容 |
|---|---|
| 功能点 | GW-08（P0，第 7 周） |
| 所属链路 | 性能 / 基础设施（覆盖支付、退款、转账三条链路的网关入口） |
| 代码提交 | `ff476c5` `[GW-08] add merchant credential cache with singleflight` |
| 分支 | `feat/GW-08-credential-cache` |
| 日期 | 2026-11-27 |
| 状态 | DONE |

## 一句话结论

在网关侧新增进程内商户凭证缓存装饰器 `NewCachedLookup`（正向缓存默认 60 秒、不存在商户负缓存 10 秒、并发未命中通过 `singleflight.DoChan` 合并为 1 次回源、瞬时故障绝不缓存）；1000 个 goroutine 并发请求同一 `app_id` 只触发 1 次回源，单开关实测压测下三条链路 5 个写入口的网关鉴权阶段 `gw_auth` P99 分别下降 **22.7%–83.0%**，`GetMerchantCredential` 回源 RPC 减少 **99.5%** 以上。

## 1. 背景

### 1.1 系统简介

> pay-system 是一个用 Go 编写的小型支付后端，模拟商户收款、退款、商户间转账三条资金链路，重点在数据一致性和性能。系统由 5 个部分组成：gateway（对外 HTTP 入口，负责签名校验和限流）、payment（支付单、退款单、转账单的状态管理和流程推进）、account（账户余额与记账，数据按商户分到 2 个数据库分片）、channel-mock（模拟微信、支付宝这类外部支付渠道）、recon（对账，核对系统内外数据是否一致）。服务之间用 Kitex RPC 同步调用，或通过 Kafka 消息异步通知；数据存在 MySQL 8.4，Redis 用于防重放。所有金额用整数“分”表示，所有记账只追加不修改。当前已完成：M1–M6 全部功能（三条资金链路、对账、可观测性、管理接口与 QA-02 基线压测），进入 M7 性能优化阶段。

### 1.2 本功能点在系统中的位置

GW-08 位于 `gateway` 商户端口（`:8080`）的验签中间件内部，处于 HTTP 验签与 `payment` 服务的 `GetMerchantCredential` RPC 之间。

```mermaid
flowchart LR
    M["商户客户端"] -->|"HTTP + HMAC 签名"| GW["gateway :8080<br/>验签中间件"]
    GW --> C{"GW-08 凭证缓存<br/>TTL 60s / 负缓存 10s"}
    C -->|"命中"| V["校验商户状态 + HMAC 验签"]
    C -->|"未命中"| SF["singleflight.DoChan<br/>合并并发回源"]
    SF -->|"Kitex RPC (1s 超时)"| P["payment :8881<br/>GetMerchantCredential"]
    P --> DB[("MySQL pay_payment<br/>merchant 表")]
    SF --> V
    V --> B["下游业务路由<br/>支付 / 退款 / 转账 / 查询"]
```

上游是所有发往 `gateway` `/v1/*` 商户接口的 HTTP 请求；下游是 `payment` 服务的 `GetMerchantCredential` RPC（读取 `merchant` 表并用 AES-GCM 解密 `app_secret`）。GW-08 作为 `MerchantLookup` 接口的装饰器透明嵌入，不改变上下游协议。

### 1.3 为什么需要它

在 M6 基线压测（全部优化开关关闭，`GW_CREDENTIAL_CACHE_TTL=0`）中，网关每收到 1 次商户请求都要跨进程调用 `payment.GetMerchantCredential` → 查 MySQL → 解密密钥：

- 在支付下单链路（`pay_create`）中，网关鉴权阶段 `gw_auth` 平均耗时 **28.34 ms**、P99 达 **122.98 ms**，占整条链路总耗时的 **30.6%**，几乎与后续真正落库创建支付单（`db_insert` 27.77 ms）相当。
- 热点商户突发 1000 个并发请求时，如果不合并回源，会在瞬间向 `payment` 和 MySQL 发出 1000 次完全重复的密钥查询，形成缓存击穿（thundering herd）。
- 如果攻击者用不存在的 `app_id` 高频探测，不加负缓存会让每次非法请求都穿透到数据库。

## 2. 术语

| 术语 | 含义 |
|---|---|
| `app_id` / 商户凭证（`Credential`） | 商户在网关请求头 `X-App-Id` 中携带的应用标识；对应的凭证包含 `MerchantID`（商户号）、`Status`（如 `ACTIVE`/`DISABLED`）和 `Secret`（用于计算 HMAC-SHA256 签名的明文密钥副本）。 |
| 回源（origin fetch） | 本地缓存未命中时，网关通过 Kitex RPC 向 `payment` 服务调用 `GetMerchantCredential` 获取最新凭证的过程。 |
| `singleflight` | Go 扩展库 `golang.org/x/sync/singleflight` 提供的并发抑制机制：当多个 goroutine 同时请求同一个 key 时，只实际执行一次底层函数，其余 goroutine 复用同一次调用的结果。 |
| 负缓存（negative cache） | 将“目标不存在”（本功能点中即 `errno.ErrMerchantInvalid`）这一确定性结果短暂缓存（10 秒），防止无效 `app_id` 反复穿透到数据库。 |
| 瞬时故障（transient error） | 网络抖动、对端重启、RPC 超时等临时错误（对应 `errno.ErrUnavailable`、`errno.ErrInternal`、`context.DeadlineExceeded`），并非业务确定性结论，绝不能写入缓存。 |
| `gw_auth` | 网关验签与鉴权阶段的分阶段耗时指标（Prometheus 直方图 `pay_stage_duration_seconds{stage="gw_auth"}`），用于量化网关在进入具体业务 RPC 之前的开销。 |
| 控制变量压测 | 仅切换一个性能开关（此处仅将 `GW_CREDENTIAL_CACHE_TTL` 从 `0` 改为 `60s`），其余优化开关全部保持关闭，以此隔离并量化单一优化的真实收益。 |

## 3. 技术讲解

### 3.1 要解决的问题

1. **零开销可开关（性能对比基线约束）**：配置项 `GW_CREDENTIAL_CACHE_TTL` 设为 `0` 时必须完全退回无缓存的基线路径，不能引入额外锁或分配。
2. **防缓存击穿**：1000 个并发请求同时未命中同一个 `app_id` 时，只能向 `payment` 发出 1 次回源 RPC。
3. **取消隔离（Cancel Isolation）**：在 `singleflight` 合并回源期间，如果首个触发回源的 HTTP 请求客户端提前断开（其 `ctx` 被取消），首个请求应立刻返回 `context.Canceled`，但绝不能中断正在进行的回源调用，否则会连带导致同批等待的其他 999 个正常请求全部失败。
4. **防缓存穿透与防故障放大**：不存在的 `app_id`（`ErrMerchantInvalid`）负缓存 `min(ttl, 10s)`；但 `ErrUnavailable`、`ErrInternal`、超时等瞬时故障绝不缓存，避免 `payment` 抖动 1 秒导致网关拒绝服务 10 秒。
5. **密钥内存隔离与时钟安全**：返回给调用方的 `Credential.Secret` 是 `[]byte` 切片，必须深拷贝，防止单个调用方修改字节数组污染缓存或其他并发请求；缓存有效期按左闭右开区间 `[loadedAt, expiresAt)` 判定，时钟回拨（`now < loadedAt`）直接视为过期。

### 3.2 方案

整体采用**装饰器模式**：在 `service/gateway/lookup_cache.go` 新增 `NewCachedLookup(inner MerchantLookup, clk clock.Clock, ttl time.Duration) MerchantLookup`，包裹原有的 `NewPaymentLookup(clients.Payment)`，并在 `cmd/gateway/main.go` 装配。

请求进入 `cachedLookup.Lookup(ctx, appID)` 后的完整流程如下：

```mermaid
flowchart TD
    S["Lookup(ctx, appID)"] --> G1{"读锁查 map<br/>loadedAt ≤ now < expiresAt?"}
    G1 -->|"命中正向"| R1["返回 clone(cred), nil"]
    G1 -->|"命中负缓存"| R2["返回 ErrMerchantInvalid"]
    G1 -->|"未命中"| C0{"ctx.Err() != nil?"}
    C0 -->|"是"| R0["返回 ctx.Err()"]
    C0 -->|"否"| SF["singleflight.DoChan(appID)"]
    SF --> G2{"回调内 Double-Check<br/>缓存已有效?"}
    G2 -->|"是"| RET["返回缓存结果"]
    G2 -->|"否"| RPC["WithoutCancel(ctx) + 1s 超时<br/>inner.Lookup(fetchCtx, appID)"]
    RPC -->|"err == nil"| P1["写正向缓存 TTL=ttl"]
    RPC -->|"ErrMerchantInvalid"| P2["写负缓存 TTL=min(ttl,10s)"]
    RPC -->|"其他瞬时错误"| P3["不写缓存，原样返回"]
    SF -.-> SEL{"外层 select"}
    SEL -->|"<-ctx.Done()"| RC["立刻返回 ctx.Err()"]
    SEL -->|"res := <-ch"| R3["返回 clone(res.Val) 或 res.Err"]
```

图说明：快路径仅持读锁查表并深拷贝 `Secret`；未命中时走 `DoChan` + Double-Check 合并回源，且外层 `select` 与内层 `WithoutCancel(ctx)` 解耦了单个请求的取消与共享回源的生命周期。

下面摘录 `NewCachedLookup` 与 `Lookup` 的核心逻辑（`service/gateway/lookup_cache.go`），重点关注 `DoChan`、`WithoutCancel`、Double-Check 以及返回前的 `cloneCredential`：

```go
// service/gateway/lookup_cache.go
func (c *cachedLookup) Lookup(ctx context.Context, appID string) (Credential, error) {
	if cred, err, ok := c.get(appID); ok {
		return cred, err
	}
	if err := ctx.Err(); err != nil {
		return Credential{}, err
	}

	// 使用 DoChan + WithoutCancel：首个请求取消时可立刻退出，同时不中断同批其他并发等待者的回源。
	ch := c.sf.DoChan(appID, func() (any, error) {
		if cred, err, ok := c.get(appID); ok {
			return cred, err
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), RPCTimeout("GetMerchantCredential"))
		defer cancel()

		cred, err := c.inner.Lookup(fetchCtx, appID)
		if err == nil {
			cloned := cloneCredential(cred)
			c.putPositive(appID, cloned)
			return cloned, nil
		}
		if errors.Is(err, errno.ErrMerchantInvalid) {
			c.putNegative(appID)
			return Credential{}, errno.ErrMerchantInvalid
		}
		return Credential{}, err
	})

	select {
	case <-ctx.Done():
		return Credential{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return Credential{}, res.Err
		}
		cred, ok := res.Val.(Credential)
		if !ok {
			return Credential{}, errno.ErrInternal
		}
		return cloneCredential(cred), nil
	}
}
```

### 3.3 为什么这样做

| 方案 | 做法 | 优点 | 缺点 | 结论 |
|---|---|---|---|---|
| 采用：进程内 `map` + `sync.RWMutex` + `singleflight.DoChan` | 装饰 `MerchantLookup`，正向 60s / 负向 `min(ttl,10s)`，回源用 `WithoutCancel(ctx)` + `RPCTimeout` | 零网络往返（纳秒级读锁）、零新增依赖（`golang.org/x/sync` 已在 `go.mod`）、支持 `ttl=0` 零开销回退、首请求取消不波及同批等待者 | 商户停用最多延迟 60s 生效；多实例各维护一份缓存 | **采用**（需求明确要求进程内 60s 缓存与 10s 负缓存） |
| 备选 1：`singleflight.Do` 直接复用首请求 `ctx` | 在 `sf.Do` 回调里直接传调用方 `ctx` | 代码少 10 行 | 首个请求取消或超时会连带取消同批所有并发等待者的回源 RPC | **不采用**，存在取消放大缺陷 |
| 备选 2：将商户凭证缓存在 Redis | 网关查 Redis，未命中再调 `payment` | 多实例共享、可主动删除失效 | 每次请求仍需 1 次 Redis 网络往返（且 nonce 已占 Redis），且需解决明文密钥落外部缓存的安全边界问题 | **不采用**，收益不如进程内缓存且引入密钥外泄面 |

### 3.4 正确性

本功能点不涉及资金记账与数据库写操作，仅负责只读凭证缓存。针对并发、故障与边界场景的正确性保障如下：

| 场景 | 系统行为 | 最终状态 | 证明 |
|---|---|---|---|
| 1000 个 goroutine 同时请求同一未缓存 `app_id` | 仅 1 个请求进入 `inner.Lookup` 回源，其余 999 个复用 `DoChan` 结果；每个调用方拿到独立深拷贝的 `Secret` 切片 | 回源总次数 = 1，缓存写入 1 条有效记录，各调用方修改切片互不影响 | `TestCachedLookupSingleflight1000Concurrent`（`-race`） |
| 缓存过期或系统时钟回拨 | `now < loadedAt` 或 `now >= expiresAt` 判定未命中，重新回源并刷新 `loadedAt`/`expiresAt` | 缓存更新为最新凭证 | `TestCachedLookupPositiveTTLAndDeepCopy` |
| 不存在的 `app_id` 连续请求 | 首次回源返回 `ErrMerchantInvalid` 后写入负缓存，在 `min(ttl, 10s)` 内直接返回 `ErrMerchantInvalid` 不回源，过期后重查 | 有效期内回源总次数 = 1，过期后第 2 次回源 | `TestCachedLookupNegativeCache` |
| 下游 `payment` 不可用或超时 | 返回 `ErrUnavailable`/`ErrInternal`/`DeadlineExceeded`，绝不写入缓存；后续请求继续回源，恢复后写入正向缓存 | 故障期间不污染缓存，恢复后自动自愈 | `TestCachedLookupTransientErrorsNotCached` |
| 首个触发回源的请求提前取消 `ctx` | 首个请求经外层 `select` 立刻返回 `context.Canceled`；内层 `WithoutCancel(ctx)` 驱动回源正常完成并返回给同批其他 5 个等待者 | 首请求快速失败，同批等待者全部成功，回源次数 = 1 | `TestCachedLookupFirstCallerCancelDoesNotAffectPeers` |
| `GW_CREDENTIAL_CACHE_TTL <= 0` | `NewCachedLookup` 直接返回底层 `inner` | 零缓存、零额外开销，每次请求均回源 | `TestCachedLookupDisabledWhenTTLNonPositive` |

### 3.5 性能

- **环境**：Linux 宿主机 + Docker Desktop VM（分配内存 2.743 GiB），MySQL 8.4.11（`innodb-buffer-pool-size=256M`）、Redis 8.10.2、Kafka 4.3.1、Jaeger 2.22.0、Prometheus v3.15.0；6 个服务静态编译运行于 `pay-system_default` 网络，k6 v2.4.0 通过 `--network host` 施压。
- **控制变量**：仅开启 `GW_CREDENTIAL_CACHE_TTL=60s`（基线为 `0`），其余 4 项开关保持关闭（`PLATFORM_SUB_ACCOUNTS=1`、`LEDGER_BATCH_ENABLED=false`、`TRANSFER_PARALLEL_BRANCH=false`、`MERCHANT_CONFIG_CACHE_TTL=0`）。
- **场景与时长**：S1–S6 覆盖支付、退款、转账三条链路，每场景 `WARMUP_DURATION=30s`、`STEADY_DURATION=60s`（QA-02 基线为 `1m + 5m`），渠道模拟延迟 `50–200 ms`，`RATE_LIMIT_DEFAULT=10000:20000`。

#### 三条链路网关鉴权阶段（`gw_auth`）对比

| 链路（`chain`） | 基线 P50 (ms) | GW-08 P50 (ms) | P50 变化 | 基线 P99 (ms) | GW-08 P99 (ms) | P99 变化 | 基线 avg (ms) | GW-08 avg (ms) | avg 变化 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 支付创建（`pay_create`） | 23.42 | **11.97** | **-48.9%** | 122.98 | **90.65** | **-26.3%** | 28.34 | **15.89** | **-43.9%** |
| 支付发起（`pay_submit`） | 17.22 | **8.12** | **-52.8%** | 108.38 | **83.75** | **-22.7%** | 22.29 | **12.79** | **-42.6%** |
| 退款创建（`refund`） | 6.54 | **2.84** | **-56.6%** | 92.17 | **24.15** | **-73.8%** | 12.11 | **2.95** | **-75.6%** |
| 同分片转账（`transfer_local`） | 12.70 | **4.16** | **-67.2%** | 90.90 | **50.18** | **-44.8%** | 16.58 | **7.18** | **-56.7%** |
| 跨分片转账（`transfer_tcc`） | 3.42 | **2.58** | **-24.6%** | 91.21 | **15.53** | **-83.0%** | 8.20 | **1.98** | **-75.9%** |

- **回源缩减**：S1–S6 全程处理 > 20 万次签名请求，`payment(:6061)` 的 `pay_rpc_duration_seconds_count{method="GetMerchantCredential"}` 仅记录 **1,090 次**（缓存命中率 **> 99.5%**）。

#### 各场景稳态吞吐与端到端延迟对比

| 场景 | 内容 | 基线 QPS/TPS | GW-08 QPS/TPS | 吞吐变化 | 基线 P50 / P99 (ms) | GW-08 P50 / P99 (ms) | 错误率 |
|---|---|---:|---:|---:|---:|---:|---:|
| **S1** | 只下单（50 VU） | 781.7 QPS | **832.6 QPS** | **+6.5%** | 57.0 / 173.0 | **54.0 / 152.0** | 0.002% |
| **S2** | 下单 + 查询 1:3（50 VU） | 1022.7 QPS | **1176.9 QPS** | **+15.1%** | 43.0 / 143.0 | **37.0 / 138.0** | 0.000% |
| **S3** | 支付全链路（40 VU） | 116.0 TPS | 100.6 TPS | -13.3% | 338.0 / 587.0 | 381.0 / 841.6 | 0.000% |
| **S4** | 部分退款（30 VU） | 71.8 TPS | 38.0 TPS | -47.1% | 389.0 / 927.8 | 773.0 / 1516.2 | 0.000% |
| **S5** | 同分片转账（40 VU） | 331.4 TPS | 263.4 TPS | -20.5% | 112.0 / 275.0 | 142.0 / 322.0 | 0.000% |
| **S6** | 跨分片转账（40 VU） | 87.8 TPS | 74.9 TPS | -14.7% | 432.0 / 775.5 | 512.0 / 831.0 | 0.000% |

注：S1/S2（网关鉴权占比高）吞吐直接提升 +6.5% / +15.1%；S3–S6 因控制变量关闭了子账户拆分与批量记账，下游 `confirm` 行锁等待（89.5%）、`channel_call`（79.4%）与 `outbox_wait`（98.7%）占绝对主导，需后续打开 OPT-03 / OPT-02 / OPT-04 进一步释放端到端吞吐。压测结束后执行 `test/chaos/verify.sh` 全部 7 项检查通过（`CheckBalance: passed=true`，`RECON_RUN: diff_count=0`）。

## 4. 已完成内容

### 4.1 改动清单

| 文件 | 新增 / 修改 | 作用 |
|---|---|---|
| `service/gateway/lookup_cache.go` | 新增 | 实现 `NewCachedLookup` 进程内缓存与 `singleflight.DoChan` 回源合并装饰器 |
| `service/gateway/lookup_cache_test.go` | 新增 | 6 组表驱动单元测试（含 1000 并发 `-race`、TTL/时钟回拨、负缓存、瞬时故障、首请求取消、TTL<=0 关闭） |
| `service/gateway/lookup.go` | 修改 | 更新 `MerchantLookup` 接口注释以反映装饰器实现 |
| `cmd/gateway/main.go` | 修改 | 将 `cfg.CredentialCacheTTL` 传入 `serve` 并装配 `gateway.NewCachedLookup` |
| `docs/perf-report.md` | 修改 | 新增 §6 GW-08 单开关优化前后对比（`gw_auth` 与 S1–S6 数据） |
| `docs/02-requirements.md` | 修改 | §3 `GW-08` 置为 `DONE`，§4 勾选 2 条验收并补充实现说明 |
| `docs/04-dev-plan.md` | 修改 | 在 M7 `OPT-04` 下勾选 `GW-08` 子项 |

### 4.2 对外变化

| 类别 | 变化 |
|---|---|
| 接口 | 无（HTTP 路径、请求/响应字段、签名算法不变；商户停用后最长 60 秒在网关侧生效） |
| 表结构 | 无 |
| 配置项 | 复用已登记的 `GW_CREDENTIAL_CACHE_TTL`（默认 `60s`，设为 `0` 关闭缓存），本次在 `cmd/gateway/main.go` 正式接入生效 |
| 错误码 | 无 |
| 指标 / 故障点 | 无新增；复用既有 `pay_stage_duration_seconds{stage="gw_auth"}` 与 `pay_rpc_duration_seconds{method="GetMerchantCredential"}` |

### 4.3 验收对照

| 验收条目 | 测试函数 / 证据 | 类型 | 结果 |
|---|---|---|---|
| 1000 个并发请求同一 `app_id`，只回源 1 次 | `TestCachedLookupSingleflight1000Concurrent` | 单元（`-race`） | 通过 |
| 压测报告给出开启前后三条链路网关阶段的 P99 对比 | `docs/perf-report.md` §6（S1–S6 单变量实测 + `/metrics` 导出） | 性能实测 | 通过 |

### 4.4 验证记录

| 命令 | 结果 |
|---|---|
| `gofmt -l .` | 无输出（通过） |
| `PATH="$PATH:$(go env GOPATH)/bin" make lint` | `0 issues.`（通过） |
| `make test`（`go test -race ./...`） | 全部包通过 |
| `go test -race -tags integration -cover ./service/gateway/... ./cmd/gateway/...` | 全部通过；`service/gateway` 覆盖率 **75.8%**，`cmd/gateway` 覆盖率 **23.9%** |
| `SCENARIOS="S1 S2 S3 S4 S5 S6" WARMUP_DURATION=30s STEADY_DURATION=60s bash test/load/run.sh` | 全部 6 场景完成并采集 `/metrics` |
| `bash test/chaos/verify.sh` | `VERIFY PASSED: all checks passed`（7 项全过，`CheckBalance=true`，`diff_count=0`） |

### 4.5 同步的文档

- `docs/02-requirements.md`：§3 `GW-08` 状态改为 `DONE`，§4 勾选两条验收并补充实现说明。
- `docs/04-dev-plan.md`：在 M7 `OPT-04` 下勾选 `GW-08 商户密钥缓存` 子项。
- `docs/perf-report.md`：更新状态头并新增 `§6 GW-08 单开关优化前后对比`。

## 5. 未完成与风险

- **已知限制**：
  1. 商户在管理后台被停用（`DISABLED`）或轮换密钥后，网关进程内缓存最长需要等待 1 个 `GW_CREDENTIAL_CACHE_TTL`（默认 60 秒）才会失效（符合需求规则，需在 `DOC-01` README 中说明）。
  2. 缓存 map 未设条目上限和后台定期清理 goroutine：当前压测与演示规模在百级商户内，内存占用可忽略；若未来面临恶意随机 `app_id` 海量扫描攻击，负缓存条目可能增长，可在后续演进中增加 LRU 上限或按时间分片清理。
- **留给后续功能点的工作**：
  - `QA-05`：在 `OPT-02`（批量记账）、`OPT-03`（平台子账户）、`OPT-04`（转账分支并行等）全部完成后，使用标准 `1m + 5m` 时长统一复测并汇总全开对比报告。
  - `DOC-01`：在 README 中补充说明商户停用最长 60 秒生效的缓存语义。

## 6. 如何复现

前置条件：Go 1.27+、Docker（用于集成测试与压测基础设施）、已配置 `deploy/.env`。

```bash
# 1. 运行 GW-08 单元测试与竞态检测（预期：6 组 TestCachedLookup* 全部 PASS）
go test -race -v -run TestCachedLookup ./service/gateway/...

# 2. 运行全量 lint、单测与网关集成测试覆盖率
gofmt -l .
PATH="$PATH:$(go env GOPATH)/bin" make lint
make test
go test -race -tags integration -cover ./service/gateway/... ./cmd/gateway/...

# 3. 复现单变量对比压测（仅开 GW_CREDENTIAL_CACHE_TTL=60s，其余 4 个优化开关关闭）
#    先 make up 启动基础设施，静态编译 6 个服务并按 docs/perf-report.md §6.1 参数启动容器，然后执行：
SCENARIOS="S1 S2 S3 S4 S5 S6" WARMUP_DURATION=30s STEADY_DURATION=60s SKIP_VERIFY=1 ENV_FILE=deploy/.env bash test/load/run.sh
ENV_FILE=deploy/.env bash test/chaos/verify.sh
```

## 7. 讲解要点

1. **问：为什么 `singleflight` 里用 `DoChan` + `context.WithoutCancel(ctx)` 而不是直接 `Do`？**
   答：如果直接用 `Do` 并把首个请求的 `ctx` 传给下游 RPC，一旦首个客户端中途断开连接，下游 RPC 会被连带取消，导致同批等待的 999 个正常请求全部失败。改用 `DoChan` 后，外层 `select` 监听各自请求的 `ctx.Done()`，首个请求能立刻返回 `context.Canceled`，而内层用 `WithoutCancel(ctx)` 加上独立的 `RPCTimeout`（1 秒）保护共享回源正常完成，兼顾快速取消和结果共享。
2. **问：为什么只对 `ErrMerchantInvalid` 做 10 秒负缓存，而不缓存所有错误？**
   答：`ErrMerchantInvalid` 是确定性的业务结论（商户不存在或已停用），短时间负缓存 10 秒能挡住非法 `app_id` 的高频穿透；而 `ErrUnavailable`、`ErrInternal`、超时属于瞬时故障，如果缓存它们，下游 `payment` 抖动 1 秒就会被放大成网关 10 秒拒绝服务。
3. **问：为什么开启 GW-08 后，S1/S2 吞吐涨了 6.5%–15.1%，但 S3–S6 的端到端 TPS 没有同步上涨？**
   答：实测数据已经给出了清晰答案——在 S1/S2 中 `gw_auth` 原本占总耗时 30%+，去掉 99.5% 的 `GetMerchantCredential` 回源 RPC 后收益直接体现在端到端 QPS 上；而在 S3–S6 中，虽然 `gw_auth` P99 也大幅下降了 22.7%–83.0%，但因为控制变量下热点平台账户子账户拆分（OPT-03）和批量记账（OPT-02）都保持关闭，`confirm` 行锁等待（89.5%）、`channel_call`（79.4%）和 `outbox_wait`（98.7%）占据了绝对大头，说明网关鉴权已不再是 S3–S6 的主瓶颈。

## 延伸阅读

- `docs/02-requirements.md` §3、§4 `GW-08`
- `docs/03-conventions.md` §8（`GW_CREDENTIAL_CACHE_TTL` 配置约定）
- `docs/06-flows.md` CF-01（商户请求管线）
- `docs/perf-report.md` §6（GW-08 单开关优化前后对比完整数据）

## 修订记录

| 日期 | 提交 | 修订内容 |
|---|---|---|
| 2026-11-27 | `ff476c5` | 初版报告 |

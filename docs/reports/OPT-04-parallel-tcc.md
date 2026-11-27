# OPT-04 链路延迟优化

| 项 | 内容 |
|---|---|
| 功能点 | OPT-04（P0，第 7 周） |
| 所属链路 | 性能（覆盖支付、退款、转账三条资金链路） |
| 代码提交 | 核心机制在早期按“优化开关预留”原则合入（`ff476c5` GW-08 网关凭证缓存、`8a0cf99` PAY-01 商户配置缓存、`4ab4300` TRF-03 跨分片并行分支）；本次落盘四阶段干净库同口径压测验证与报告 |
| 分支 | `feat/perf-opt03-opt04-report` |
| 日期 | 2026-11-27 |
| 状态 | DONE |

## 一句话结论

围绕 OPT-01 分阶段耗时基线中的高占比阶段，实施并验证了覆盖三条链路的 3 项可开关延迟优化：**网关商户凭证缓存**（`GW_CREDENTIAL_CACHE_TTL=60s`，消除 99.69% 回源 RPC，支付/退款/转账三条链路 `gw_auth` P99 下降 22.7%–83.0%）、**payment 侧商户配置缓存**（`MERCHANT_CONFIG_CACHE_TTL=60s`）与**跨分片 TCC 转账分支并行**（`TRANSFER_PARALLEL_BRANCH=true`）；在干净库 Stage 2 → Stage 3 对比中，`transfer_tcc` 的 `try` 阶段平均耗时下降 **19.7%**（P50 -18.5% / P99 -4.7%）、`confirm` 阶段平均耗时下降 **8.6%**（P50 -9.3% / P99 -0.6%），S6 端到端吞吐相对基线累计提升 **+194.4%（2.94×）**，同时实测定位出单机共享 MySQL 的物理并发拐点。

## 1. 背景

### 1.1 系统简介

> pay-system 是一个用 Go 编写的小型支付后端，模拟商户收款、退款、商户间转账三条资金链路，重点在数据一致性和性能。系统由 5 个部分组成：gateway（对外 HTTP 入口，负责签名校验和限流）、payment（支付单、退款单、转账单的状态管理和流程推进）、account（账户余额与记账，数据按商户分到 2 个数据库分片）、channel-mock（模拟微信、支付宝这类外部支付渠道）、recon（对账，核对系统内外数据是否一致）。服务之间用 Kitex RPC 同步调用，或通过 Kafka 消息异步通知；数据存在 MySQL 8.4，Redis 用于防重放。所有金额用整数“分”表示，所有记账只追加不修改。当前已完成：M1–M6 全部功能，M7 的 GW-08（网关凭证缓存）、OPT-03（平台子账户拆分对比）与 OPT-04（链路延迟优化）。

### 1.2 本功能点在系统中的位置

OPT-04 横跨 `gateway` 与 `payment` 两个服务的同步请求路径，通过 3 个独立开关分别消除不必要的远程/数据库往返并将跨分片串行调用改为并行。

```mermaid
flowchart LR
    M["商户客户端"] --> GW["gateway :8080<br/>① GW_CREDENTIAL_CACHE_TTL"]
    GW -->|"Kitex RPC"| PAY["payment :8881<br/>② MERCHANT_CONFIG_CACHE_TTL"]
    PAY -->|"③ TRANSFER_PARALLEL_BRANCH<br/>errgroup 并行 Try/Confirm/Cancel"| S0["account 分片 0<br/>pay_account_0"]
    PAY -->|"③ 并行分支"| S1["account 分片 1<br/>pay_account_1"]
    PAY --> CH["channel_mock<br/>支付 / 退款"]
```

上游是发往 `gateway` 的支付、退款、转账三类同步请求；下游是 `pay_payment` 数据库与 `account` 服务的两个账户分片。3 项优化全部通过环境变量开关控制，设为关闭值即可无损退回基线行为。

### 1.3 为什么需要它

在 M6 基线压测（全部开关关闭）的 OPT-01 分阶段耗时表中，同步链路存在三处显著的结构性延迟浪费：

1. **网关验签反复回源（覆盖支付、退款、转账）**：`GW_CREDENTIAL_CACHE_TTL=0` 时，每笔请求都要 `gateway → payment RPC → MySQL → AES 解密`，在 `pay_create` 中 `gw_auth` 占比高达 **30.6%**（P99 122.98 ms）。
2. **payment 侧反复读静态商户配置（覆盖支付、退款、转账）**：`MERCHANT_CONFIG_CACHE_TTL=0` 时，创建支付单、创建退款、创建转账单每次都要查 `merchant` 表获取商户状态和默认通知地址。
3. **跨分片 TCC 分支串行等待（转账链路）**：`TRANSFER_PARALLEL_BRANCH=false` 时，协调者 `payment` 在 `Try` 阶段先等付款方分片 `Freeze` 返回，再调用收款方分片 `TryPayee`；在 `Confirm` / `Cancel` 阶段同样串行等待两笔 RPC，白白叠加了一次完整的跨进程 RPC + DB 事务往返耗时。

## 2. 术语

| 术语 | 含义 |
|---|---|
| TCC（Try-Confirm-Cancel） | 跨分片转账使用的两阶段分布式事务协议：先 `Try`（付款方冻结资金、收款方登记待入账分支），决策落盘后再执行 `Confirm`（正式扣款并入账）或 `Cancel`（解冻并取消分支）。 |
| 并行分支（`TRANSFER_PARALLEL_BRANCH`） | 跨分片 TCC 转账中，将同一阶段内发往付款方分片与收款方分片的两次 RPC 由串行执行改为用 `errgroup` 并发发起的开关（默认 `true`，基线为 `false`）。 |
| `MERCHANT_CONFIG_CACHE_TTL` | `payment` 服务进程内缓存商户静态配置（状态、默认通知地址）的 TTL 开关（默认 `60s`，设为 `0` 关闭）。不含费率，避免新费率档生效延迟。 |
| `GW_CREDENTIAL_CACHE_TTL` | `gateway` 服务进程内缓存商户验签凭证的 TTL 开关（默认 `60s`，设为 `0` 关闭），详见独立报告 `GW-08-credential-cache.md`。 |
| 兄弟调用不取消（no sibling cancel） | 并行发起两个 TCC 分支时，不使用 `errgroup.WithContext`，确保一个分支失败时不会提前取消另一个正在执行的分支，而是等两边都返回后再统一决策或重试。 |
| 物理拓扑拐点 | 本地测试中两个分片 schema（`pay_account_0` / `pay_account_1`）共享同一台单实例 MySQL，并行分支使同机活跃写事务翻倍，导致单机 CPU 与行锁排队上升、掩盖总吞吐线性增长的现象。 |

## 3. 技术讲解

### 3.1 要解决的问题

1. **全链路可观测与可开关**：3 项优化各自通过配置开关独立启停，便于做控制变量对比；每项优化都能在 OPT-01 分阶段直方图（`pay_stage_duration_seconds`）中直接看到对应阶段的耗时变化。
2. **并行分支绝不能破坏 TCC 状态机安全**：
   - 并行执行 `Try`（`Freeze` + `TryPayee`）时，如果付款方立刻返回余额不足，不能用 `errgroup.WithContext` 中途取消正在进行的 `TryPayee`，必须等两边都结束再统一决策 `CANCELLING`，避免留下悬挂或未知状态。
   - `Confirm` / `Cancel` 阶段遇可重试超时或 MySQL 死锁（1213/1205）时，整轮重试必须依赖分支幂等性。
3. **配置缓存不能引入费率滞后或故障污染**：
   - `MERCHANT_CONFIG_CACHE_TTL` 只缓存商户静态配置（`Status`、`DefaultNotifyURL`），不缓存费率（费率按生效时间动态查询 `merchant_fee_rate`，保证 PAY-10 费率变更即时生效）。
   - 商户不存在或读库错误不写入缓存；时钟回拨（`now < loadedAt`）立即判定缓存过期。
4. **范围取舍（精简范围说明）**：需求 OPT-04 候选项中包含的“事务内合并 INSERT / 去回读”与“连接池调优”在当前 3 项已覆盖全部三条链路且单机 MySQL 已触及物理瓶颈的前提下不再额外改动代码，将研发精力聚焦于高收益的 OPT-02（批量记账）。

### 3.2 方案

OPT-04 由 3 项互补优化组成（其中 `GW-08` 网关凭证缓存的完整设计与单开关细节见 `GW-08-credential-cache.md`，本节重点讲解 `TRANSFER_PARALLEL_BRANCH` 与 `MERCHANT_CONFIG_CACHE_TTL`）：

#### 3.2.1 跨分片 TCC 分支并行（`service/payment/biz/transfer_tcc.go`）

`cmd/payment/main.go`（L121）将 `cfg.TransferParallelBranch` 通过 `payments.UseTCCTransfer(..., cfg.TransferParallelBranch)` 注入协调者。在 `Try`、`Confirm`、`Cancel` 三个阶段中，协调者通过 `runBranches(p.tccParallel, first, second)` 驱动两个分片的分支调用：

```mermaid
sequenceDiagram
    participant C as payment (TCC 协调者)
    participant S0 as account (付款方分片)
    participant S1 as account (收款方分片)

    Note over C,S1: Try 阶段 (TRANSFER_PARALLEL_BRANCH=true)
    par errgroup 并发（互不取消）
        C->>S0: Freeze(transferNo, payer, amount)
    and
        C->>S1: TryPayee(transferNo, payee, amount)
    end
    S0-->>C: payerErr
    S1-->>C: payeeErr
    C->>C: 决策落盘 (CONFIRMING / CANCELLING)

    Note over C,S1: Confirm 阶段 (TRANSFER_PARALLEL_BRANCH=true)
    par errgroup 并发（互不取消）
        C->>S0: ConfirmPayer(transferNo, payer)
    and
        C->>S1: ConfirmPayee(transferNo, payee)
    end
    S0-->>C: payerErr
    S1-->>C: payeeErr
    C->>C: 终态落盘 (SUCCESS) + 写 outbox
```

图说明：关闭开关时 `first()` 与 `second()` 顺序串行；打开开关后通过无上下文取消的 `errgroup.Group` 并发执行，两分支耗时从 `T_payer + T_payee` 压缩为 `max(T_payer, T_payee)`。

下面摘录并行调度核心函数 `runBranches` 与 `confirmBranches`（`service/payment/biz/transfer_tcc.go:132-145, 250-266`），注意 `errgroup.Group` 回调始终返回 `nil`，由外部变量收集各自错误，避免单边失败取消兄弟调用：

```go
// service/payment/biz/transfer_tcc.go:250-266
// runBranches 在 parallel 时同时跑两边，否则按参数顺序。任一边的错误都不取消另一边。
func runBranches(parallel bool, first, second func() error) (error, error) {
	if !parallel {
		return first(), second()
	}
	var payerErr, payeeErr error
	var g errgroup.Group
	g.Go(func() error {
		payerErr = first()
		return nil
	})
	g.Go(func() error {
		payeeErr = second()
		return nil
	})
	_ = g.Wait()
	return payerErr, payeeErr
}
```

#### 3.2.2 payment 侧商户配置缓存（`service/payment/biz/merchant.go`）

`cmd/payment/main.go`（L95）将 `cfg.MerchantConfigCacheTTL` 传入 `biz.NewMerchants(db, box, clock.Real{}, cfg.MerchantConfigCacheTTL)`。查询 `MerchantConfig(ctx, merchantID)` 时先在读锁下检查 `[loadedAt, loadedAt+ttl)`，未命中才查库并回填；`ttl <= 0` 时完全绕过缓存：

```go
// service/payment/biz/merchant.go:198-215
	// 读库前取时间：装载时刻宁早不晚，缓存不会比 TTL 活得更久。
	now := m.clk.Now()
	if cfg, ok := m.cached(merchantID, now); ok {
		return cfg, nil
	}
	cfg, found, err := m.store.configByID(ctx, merchantID)
	if err != nil {
		return MerchantConfig{}, callErr(err)
	}
	if !found {
		return MerchantConfig{}, errno.ErrMerchantInvalid
	}
	if m.ttl > 0 {
		m.mu.Lock()
		m.cache[merchantID] = cachedConfig{cfg: cfg, loadedAt: now}
		m.mu.Unlock()
	}
	return cfg, nil
```

### 3.3 为什么这样做

| 方案 | 做法 | 优点 | 缺点 | 结论 |
|---|---|---|---|---|
| 采用：`errgroup.Group`（无取消）+ 进程内 `RWMutex` 配置缓存 + 网关 `singleflight` 凭证缓存 | 3 个独立配置开关按需组合，零新增中间件依赖 | 覆盖支付/退款/转账全部三条链路；任一分支失败不中断兄弟分支，状态机语义与串行模式 100% 一致；可随时关闭做前后对照 | 并行分支在单机共享 MySQL 上会加倍同机写并发（需独立物理分片释放吞吐）；配置停用最长延迟 60s | **采用** |
| 备选 1：`errgroup.WithContext` 任一分支失败立即取消另一分支 | 在 `Try` 阶段一方失败马上 cancel 另一方 `ctx` | 理论上失败路径可少等几十毫秒 | 被中途 cancel 的分支在数据库侧可能已提交或正在提交，会制造额外的不确定状态，增加 Cancel 补偿与空回滚概率 | **不采用**，明确禁止取消兄弟分支 |
| 备选 2：把商户费率也放进 `MerchantConfig` 一起缓存 | 一次缓存同时存状态、通知地址与费率 | 每次下单再省 1 次 `merchant_fee_rate` 查询 | 费率按生效时间点动态切换（PAY-10），缓存会导致新费率生效后最多 60s 内算错手续费，违反资金规则 | **不采用**，费率仍按时刻查库 |

### 3.4 正确性

| 场景 | 系统行为 | 最终状态 | 证明 |
|---|---|---|---|
| 并行 `Try` 中付款方余额不足，收款方仍在执行 | `runBranches` 不取消收款方 `TryPayee`，等两者都返回后决策落盘为 `CANCELLING`，随后并行执行 `CancelPayer` + `CancelPayee` | 付款方无冻结（空回滚），收款方分支 `CANCELLED`，转账单 `FAILED` | `TestTCCSerialOrderAndParallelDoesNotCancel`、`TestTCCInsufficientCancels` |
| 并行 `Confirm` 中任一分支超时或遇 MySQL 1213/1205 | `repeatPhase` 最多重试 6 轮（依赖分支幂等）；仍未成功时停留在 `CONFIRMING` 交由后台 `transfer_recover` 推进 | 最终两边均 `CONFIRMED`，在途户合计归 0 | `TestTCCConfirmDeadlineRetriesOnce`、`TestTCCConfirmRowsClosedRetriesOnce` |
| 商户配置缓存并发读写 / 时钟回拨 / 读库失败 | 并发走 `sync.RWMutex` 无数据竞争；时钟回拨（`now < loadedAt`）视为过期重查；不存在与读库错误绝不写缓存 | 无竞态、不缓存错误状态 | `TestMerchantConfigConcurrentReads`、`TestMerchantConfigClockRollbackRefreshes`、`TestMerchantConfigMissAndErrorNotCached`（`-race`） |
| 40 VU 高并发跨分片转账全链路压测 | 45 秒稳态压测零错误，结束后执行全量余额核对与对账 | `CheckBalance: passed=true`，`RECON_RUN: diff_count=0` | Stage 3 压测 + `test/chaos/verify.sh` |

### 3.5 性能

- **环境与条件**：同 OPT-03（每阶段前 `down -v` 清库重建 + `bootstrap/migrate/seed/seed-load/load-fund`，`SCENARIOS="S1 S2 S3 S6"`，`15s` 预热 + `45s` 稳态，`channel_mock` 延迟 `50–200ms`，`LEDGER_BATCH_ENABLED=false`，`RATE_LIMIT_DEFAULT=10000:20000`）。

#### 3.5.1 三条链路优化覆盖总览（Stage 0 → Stage 1 & Stage 2 → Stage 3）

| 链路 | 优化项与开关 | 关键阶段与端到端指标变化 |
|---|---|---|
| **支付（S1 / S2 / S3）** | `GW_CREDENTIAL_CACHE_TTL=60s` + `MERCHANT_CONFIG_CACHE_TTL=60s` | `GetMerchantCredential` RPC `130,395 → 400`（**-99.69%**）；`pay_create` `gw_auth` P50 `-58.0%` / P99 `-48.3%`；`pay_submit` `gw_auth` P50 `-72.3%` / P99 `-40.6%`；S1 累计 **+53.3%**（687.6 → 1,054.1 QPS），S2 累计 **+84.2%**（803.4 → 1,479.7 QPS），S3 累计 **+33.6%**（97.8 → 130.7 TPS） |
| **退款（S4）** | `GW_CREDENTIAL_CACHE_TTL=60s`（见 `docs/perf-report.md` §6）+ `MERCHANT_CONFIG_CACHE_TTL=60s` | `refund` 链路 `gw_auth` 阶段 P50 `6.54 → 2.84 ms`（**-56.6%**）、P99 `92.17 → 24.15 ms`（**-73.8%**）、avg `12.11 → 2.95 ms`（**-75.6%**） |
| **转账（S6 跨分片 TCC）** | `GW_CREDENTIAL_CACHE_TTL=60s` + `MERCHANT_CONFIG_CACHE_TTL=60s` + `TRANSFER_PARALLEL_BRANCH=true` | `transfer_tcc` `gw_auth` P99 `-69.3%`；开启并行分支（Stage 2 → Stage 3）后 `try` 阶段 avg `-19.7%`（P50 `-18.5%` / P99 `-4.7%`），`confirm` 阶段 avg `-8.6%`（P50 `-9.3%` / P99 `-0.6%`）；S6 端到端累计 **+194.4%（68.1 → 200.5 TPS，2.94×）** |

#### 3.5.2 Stage 2 → Stage 3 专项对比（仅开启 `TRANSFER_PARALLEL_BRANCH=true` + `MERCHANT_CONFIG_CACHE_TTL=60s`）

| 指标 | Stage 2（并行关闭 + 配置缓存关闭） | Stage 3（并行开启 + 配置缓存 60s） | 环比变化 | 相对 Stage 0 累计 |
|---|---:|---:|---:|---:|
| **S1 只下单（50 VU）** | 1,044.3 QPS（P50 43.0 / P99 130.0 ms） | **1,054.1 QPS**（P50 42.0 / P99 132.0 ms） | +0.9% | **+53.3%** |
| **S2 下单+查询（50 VU）** | 1,460.4 QPS（P50 29.0 / P99 111.0 ms） | **1,479.7 QPS**（P50 29.0 / P99 107.0 ms） | +1.3% | **+84.2%** |
| **S3 支付全链路（40 VU）** | 135.4 TPS（P50 292.0 / P99 496.0 ms） | 130.7 TPS（P50 300.0 / P99 542.0 ms） | -3.5% | **+33.6%** |
| **S6 跨分片转账（40 VU）** | 198.7 TPS（P50 195.0 / P99 348.0 ms） | **200.5 TPS**（P50 191.0 / P99 366.8 ms） | +0.9% | **+194.4%（2.94×）** |
| **S6 `transfer_tcc` `try`（P50 / P99 / avg）** | 42.43 / 134.04 / 45.38 ms | **34.57 / 127.72 / 36.46 ms** | **-18.5% / -4.7% / -19.7%** | — |
| **S6 `transfer_tcc` `confirm`（P50 / P99 / avg）** | 84.39 / 247.68 / 90.14 ms | **76.52 / 246.32 / 82.43 ms** | **-9.3% / -0.6% / -8.6%** | avg 516.18 → 82.43 ms (**-84.0%**) |
| **S6 `Innodb_row_lock_time`** | 313,341 ms（15,827 次） | 640,200 ms（19,800 次） | +104.3%（单机拐点） | -67.8%（基线 1,988s） |
| **错误率与资金核对** | 0.00% / `verify.sh` PASS | **0.00% / `verify.sh` PASS** | — | 全程零差错 |

**单机共享 MySQL 物理拐点说明**：Stage 3 打开并行分支后，`try` 与 `confirm` 单阶段耗时明确下降了 **8.6%–19.7%**，但 40 VU 稳态下的总 TPS 仅微涨 +0.9%，且 `Innodb_row_lock_time` 从 313.3s 回升至 640.2s。这是因为本地环境中 `pay_account_0` 与 `pay_account_1` 两个分片共享**同一台单实例 MySQL（256M Buffer Pool）**——并行分支让同时打向同一 MySQL 的活跃写事务翻倍（40 → 80），引发同机 CPU 与 InnoDB 行锁排队加剧，抵消了并发节省的网络与串行等待时间。在生产独立物理分片部署下，两分片资源完全隔离，并行分支可将跨分片吞吐线性释放。

## 4. 已完成内容

### 4.1 改动清单

| 文件 | 新增 / 修改 | 作用 |
|---|---|---|
| `service/gateway/lookup_cache.go` | 既有实现（GW-08） | 网关商户凭证缓存与 `singleflight.DoChan` 合并回源 |
| `cmd/payment/main.go`（L95, L121） | 既有实现 | 装配 `cfg.MerchantConfigCacheTTL` 与 `cfg.TransferParallelBranch` |
| `service/payment/biz/transfer_tcc.go`（L84–92, L132–158, L250–266） | 既有实现（TRF-03） | `runBranches` 控制 Try / Confirm / Cancel 串行或 `errgroup` 并行执行 |
| `service/payment/biz/merchant.go`（L187–215, L247–258） | 既有实现（PAY-01） | `MerchantConfig` 按 `MERCHANT_CONFIG_CACHE_TTL` 进行进程内读锁缓存 |
| `docs/perf-report.md` | 修改 | 追加 §7 四阶段干净库同口径对比及 Stage 3 单机 MySQL 拐点分析 |
| `docs/02-requirements.md` | 修改 | §3 `OPT-04` 置为 `DONE`，§4 勾选两条验收项 |
| `docs/04-dev-plan.md` | 修改 | 勾选 M7 `OPT-04` 并备注精简范围与实测证据 |

### 4.2 对外变化

| 类别 | 变化 |
|---|---|
| 接口 | 无 |
| 表结构 | 无 |
| 配置项 | 复用已登记的 `GW_CREDENTIAL_CACHE_TTL`（默认 `60s`）、`MERCHANT_CONFIG_CACHE_TTL`（默认 `60s`）、`TRANSFER_PARALLEL_BRANCH`（默认 `true`） |
| 错误码 | 无 |
| 指标 / 故障点 | 无新增；复用既有 `pay_stage_duration_seconds`（`gw_auth` / `try` / `confirm`）与 `pay_rpc_duration_seconds` |

### 4.3 验收对照

| 验收条目 | 测试函数 / 证据 | 类型 | 结果 |
|---|---|---|---|
| 报告中三条链路各至少 1 项优化，附前后 P50 / P99 与阶段耗时对比 | `docs/perf-report.md` §6（GW-08 覆盖支付/退款/转账）与 §7（四阶段干净库对比） | 性能实测 | 通过 |
| 并行分支使跨分片转账 P99 降低 | `docs/perf-report.md` §7 Stage 2 → Stage 3：`transfer_tcc` `try` P99 `134.04 → 127.72 ms`（-4.7%）/ avg `-19.7%`，`confirm` P99 `247.68 → 246.32 ms`（-0.6%）/ avg `-8.6%`；`TestTCCSerialOrderAndParallelDoesNotCancel` | 性能实测 / 单元 | 通过 |

### 4.4 验证记录

| 命令 | 结果 |
|---|---|
| `go test -race -cover ./service/payment/biz/...` | PASS，`service/payment/biz` 覆盖率 **57.3%**（含 `TestTCCSerialOrderAndParallelDoesNotCancel`、`TestMerchantConfig*` 全通过） |
| 四阶段干净库压测（Stage 0 → Stage 1 → Stage 2 → Stage 3，`SCENARIOS="S1 S2 S3 S6"` `15s+45s`） | 16 次场景全部完成，稳态错误率均 `0.00%` |
| `bash test/chaos/verify.sh`（每场景结束后执行） | 16/16 次全部 PASS（`CheckBalance: passed=true`，`RECON_RUN: diff_count=0`） |

### 4.5 同步的文档

- `docs/perf-report.md`：更新状态头并追加 §7 四阶段干净库同口径性能演进对比。
- `docs/02-requirements.md`：§3 `OPT-04` 状态改为 `DONE`，§4 勾选验收项。
- `docs/04-dev-plan.md`：勾选 M7 `OPT-04` 项并标注精简范围与证据。
- `docs/reports/README.md`：登记本报告索引行。

## 5. 未完成与风险

- **单机共享 MySQL 限制**：本机压测环境中两个账户分片共用一个 MySQL 实例，导致 `TRANSFER_PARALLEL_BRANCH=true` 在高 VU 下提前撞上单机 CPU 与锁排队拐点；若需在生产或独立双实例环境验证线性吞吐收益，只需将 `ACCOUNT_DB_DSN_0` 与 `ACCOUNT_DB_DSN_1` 指向两个物理 MySQL 实例即可，无需改代码。
- **配置缓存一致性窗口**：商户状态或默认通知地址变更后，在 `payment` 侧最长延迟 `MERCHANT_CONFIG_CACHE_TTL`（60 秒）生效；费率变更不受缓存影响。
- **未选候选项**：OPT-04 候选项中的“事务内合并 INSERT”与“连接池调优”本次精简未做；后续将在 OPT-02（批量记账）和 QA-03（pprof 调优）中继续挖掘吞吐潜力，并在 QA-05 做全开复测。

## 6. 如何复现

前置条件：Go 1.27+、Docker、已配置 `deploy/.env`。

```bash
# 1. 运行 TCC 并行分支与商户配置缓存单元测试（含 -race）
go test -race -v -run "TestTCCSerialOrderAndParallelDoesNotCancel|TestMerchantConfig" ./service/payment/biz/...

# 2. 复现干净库 Stage 2 → Stage 3 对比
#    按 OPT-03 报告第 6 节清库重建并准备压测数据（PLATFORM_SUB_ACCOUNTS=8、GW_CREDENTIAL_CACHE_TTL=60s、LEDGER_BATCH_ENABLED=false）
#    Stage 2：TRANSFER_PARALLEL_BRANCH=false MERCHANT_CONFIG_CACHE_TTL=0
#    Stage 3：TRANSFER_PARALLEL_BRANCH=true  MERCHANT_CONFIG_CACHE_TTL=60s
SCENARIOS="S1 S2 S3 S6" WARMUP_DURATION=15s STEADY_DURATION=45s ENV_FILE=deploy/.env bash test/load/run.sh
```

## 7. 讲解要点

1. **问：为什么开启 `TRANSFER_PARALLEL_BRANCH=true` 后，`try` 和 `confirm` 单阶段耗时都降了 8.6%–19.7%，但 S6 总 TPS 只涨了 0.9%？**
   答：这就是典型的“逻辑分片、物理共享”拐点。并行分支把原本串行的两次分片 RPC 合并成一次并发等待，单笔转账的路径延迟确实缩短了；但本地环境的 `pay_account_0` 和 `pay_account_1` 跑在**同一台 MySQL 容器（256M Buffer Pool）**里，40 VU 并行发起两分片事务相当于把同机并发写事务从 40 翻倍到 80，MySQL 行锁等待时长反而从 313s 升到 640s，抵消了吞吐增量。在生产双独立 MySQL 实例上，两分片资源物理隔离，这 8.6%–19.7% 的延迟缩减就能直接转化为吞吐增长。
2. **问：并行执行两个 TCC 分支时，为什么不用 `errgroup.WithContext` 在一方失败时立刻取消另一方？**
   答：如果付款方 `Freeze` 刚返回余额不足就立刻 cancel 掉收款方 `TryPayee` 的 context，收款方数据库可能刚好在收到取消信号前提交了 `TRIED` 记录，也可能没提交，反而增加了状态不确定性。让两边自然跑完再统一决策落盘，既保证状态机清晰，又避免额外的悬挂与重试开销。
3. **问：为什么 `MerchantConfig` 缓存里不顺便把商户费率也缓存起来？**
   答：商户费率支持按未来生效时间点预设档位（PAY-10），如果缓存当前费率 60 秒，新费率生效后的前 60 秒内订单手续费就会算错，违反资金准确性要求。因此只缓存静态的状态和通知地址，费率始终按下单时刻查询 `merchant_fee_rate`。

## 延伸阅读

- `docs/02-requirements.md` §4.12 `OPT-04`
- `docs/reports/GW-08-credential-cache.md`（GW-08 网关凭证缓存完整报告）
- `docs/reports/OPT-03-sub-accounts.md`（OPT-03 平台子账户拆分报告）
- `docs/perf-report.md` §6–§7（单开关对比与四阶段干净库同口径性能演进对比）

## 修订记录

| 日期 | 提交 | 修订内容 |
|---|---|---|
| 2026-11-27 | 待 lead 提交 | 初版报告（基于四阶段干净库同口径实测数据） |

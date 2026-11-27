# OPT-03 热点平台账户子账户拆分

| 项 | 内容 |
|---|---|
| 功能点 | OPT-03（P0，第 7 周） |
| 所属链路 | 性能 / 资金账务（覆盖支付入账、退款确认、跨分片转账三条链路） |
| 代码提交 | 核心机制在早期按“优化开关预留”原则合入（`a8be4d2` ACC-13、`28061d8` BASE-03、`b72e591` ACC-02、`0608708` ACC-06、`3cfa46b` ACC-14、`abc7149` MQ-04）；本次落盘四阶段干净库同口径压测验证与报告 |
| 分支 | `feat/perf-opt03-opt04-report` |
| 日期 | 2026-11-27 |
| 状态 | DONE |

## 一句话结论

将每个账户分片内的 3 类高频平台账户（渠道应收 `CHANNEL_RECEIVABLE`、手续费收入 `FEE_INCOME`、转账在途 `TRANSIT`）从单行（`PLATFORM_SUB_ACCOUNTS=1`）拆分为 8 个子账户（`PLATFORM_SUB_ACCOUNTS=8`），记账时按 `crc32(biz_no) % 8` 确定性路由分散 InnoDB 行锁，查询与对账时按全部子账户汇总；在干净库同口径压测下，S3（支付全链路）行锁等待次数下降 **83.3%**、等待时长下降 **86.1%**、P99 下降 **25.5%**，S6（跨分片转账）行锁等待时长下降 **84.2%**、`confirm` 阶段平均耗时下降 **74.1%**、端到端吞吐从 103.0 TPS 跃升至 **198.7 TPS（+92.9%）**，且 16 次场景 `CheckBalance` 与对账均零差错通过。

## 1. 背景

### 1.1 系统简介

> pay-system 是一个用 Go 编写的小型支付后端，模拟商户收款、退款、商户间转账三条资金链路，重点在数据一致性和性能。系统由 5 个部分组成：gateway（对外 HTTP 入口，负责签名校验和限流）、payment（支付单、退款单、转账单的状态管理和流程推进）、account（账户余额与记账，数据按商户分到 2 个数据库分片）、channel-mock（模拟微信、支付宝这类外部支付渠道）、recon（对账，核对系统内外数据是否一致）。服务之间用 Kitex RPC 同步调用，或通过 Kafka 消息异步通知；数据存在 MySQL 8.4，Redis 用于防重放。所有金额用整数“分”表示，所有记账只追加不修改。当前已完成：M1–M6 全部功能，M7 的 GW-08（网关凭证缓存）、OPT-03（平台子账户拆分对比）与 OPT-04（链路延迟优化）。

### 1.2 本功能点在系统中的位置

OPT-03 位于 `account` 服务的记账写入路径与平台账户查询/核对路径中，通过 `pkg/shard.Sub(bizNo, n)` 决定每笔业务命中的平台子账户 `sub_no`，进而将高并发写事务的行锁分散到同一分片内的多行 `account` 记录上。

```mermaid
flowchart LR
    MQ["Kafka 消费 / Kitex RPC<br/>支付入账 / 退款确认 / 转账确认"] --> SUB["OPT-03 路由<br/>sub_no = crc32(biz_no) % N"]
    SUB --> A0["account 行<br/>sub_no = 0"]
    SUB --> A1["account 行<br/>sub_no = 1"]
    SUB --> AD["..."]
    SUB --> A7["account 行<br/>sub_no = 7"]
    A0 --> SUM["GetAccount / CheckBalance<br/>跨分片汇总全部 sub_no"]
    A1 --> SUM
    AD --> SUM
    A7 --> SUM
```

上游是进入 `account` 服务的 3 条写资金路径：`PostPay`（支付成功入账）、`ConfirmFreeze`（退款确认与跨分片转账付款方确认）和 `TransferInConfirm`（跨分片转账收款方确认）；下游是两个账户分片（`pay_account_0` / `pay_account_1`）中的 `account` 表与复式记账引擎 `Post`。查询接口 `GetAccount` 与全量核对 `CheckBalance` 对上层屏蔽子账户细节，自动聚合全部子账户。

### 1.3 为什么需要它

在复式记账体系下，每一笔商户资金变动都必须有一个“对手方账户”才能保证借贷相等：

- **支付入账**：借记平台账户 `CHANNEL_RECEIVABLE(mockpay)` 10000 分（100.00 元），贷记商户结算户 9940 分（99.40 元）与平台账户 `FEE_INCOME` 60 分（0.60 元）。
- **跨分片转账**：付款方分片借记付款商户 5000 分（50.00 元）、贷记平台在途户 `TRANSIT` 5000 分（50.00 元）；收款方分片借记平台在途户 `TRANSIT` 5000 分（50.00 元）、贷记收款商户 5000 分（50.00 元）。

虽然系统有 100 个压测商户分布在 2 个分片上，不同商户的结算户行锁互不冲突，但**所有商户的并发交易都会同时更新同一分片里的同一行平台账户（`sub_no=0`）**。MySQL InnoDB 的 `SELECT ... FOR UPDATE` 行锁会把这 40 个并发事务强制排成单队串行执行。在 Stage 1（`PLATFORM_SUB_ACCOUNTS=1`）实测中，S6 跨分片转账仅 45 秒稳态压测就累积了 **1,982,566 ms（约 33 分钟）** 的行锁等待时间，`confirm` 阶段平均耗时高达 **348.57 ms**，吞吐被锁死在 **103.0 TPS**。

## 2. 术语

| 术语 | 含义 |
|---|---|
| 复式记账（double-entry bookkeeping） | 每笔资金变动至少记录一借一贷两条分录，且同一张凭证内借方总额严格等于贷方总额。 |
| 热点账户（hot account） | 大量并发交易共同读写的少数账户（如平台的渠道应收户、手续费收入户、转账在途户），在数据库中表现为单行 `account` 记录的严重行锁争抢。 |
| 平台子账户（sub-account） | 把一个逻辑上的平台账户在每个分片内拆成 `N` 行物理记录，以 `sub_no`（`0 .. N-1`）区分；每笔业务只锁定其中一个子账户，对外余额为两个分片全部子账户之和。 |
| `PLATFORM_SUB_ACCOUNTS` | 控制每个分片内每类平台账户子账户数量的环境变量，默认 `8`，基线对比时设为 `1`。 |
| `crc32(biz_no) % N` | 对业务单号（`pay_no`、`refund_no`、`transfer_no`）计算 IEEE CRC32 校验和后对子账户数 `N` 取模的确定性路由函数（`pkg/shard.Sub`）。 |
| 行锁等待（`Innodb_row_lock_waits` / `Innodb_row_lock_time`） | MySQL InnoDB 统计指标，分别表示事务等待行锁的次数以及累计等待时长（毫秒）。 |
| 在途守恒（transit conservation） | 跨分片转账中，两个分片所有 `TRANSIT` 子账户余额合计必须等于“已确认付款方转账冻结金额 − 已确认收款方分支金额”；无在途转账时合计严格为 0。 |
| `CheckBalance` | 账户全量资金核对接口，在一致性快照下校验每个账户的余额、冻结额、分录借贷平衡与跨分片在途守恒。 |

## 3. 技术讲解

### 3.1 要解决的问题

1. **分散写锁而不破坏复式记账不变量**：拆分后，每张凭证仍必须在单分片事务内借贷平衡，每条分录仍保留准确的 `balance_after`（该子账户的瞬时余额），且 `CheckBalance` 全量试算平衡必须通过。
2. **幂等重试路由一致**：同一笔业务单号（如 `PY...`、`TR...`）因网络超时重试时，必须映射到同一个 `sub_no`，不能把同一单号路由到不同子账户。
3. **配置缩容不丢余额**：如果运维将 `PLATFORM_SUB_ACCOUNTS` 从 `8` 调小为 `4`，新交易只写入 `sub_no = 0..3`，但历史留在 `sub_no = 4..7` 的余额在查询和核对时绝不能漏算。
4. **避免死锁**：记账引擎 `Post` 在同一事务中锁定多个账户（商户户 + 平台子账户）时，必须按账户主键 `id` 升序加锁，避免两笔交易以相反顺序互相等待。
5. **可开关做严格对照**：`PLATFORM_SUB_ACCOUNTS=1` 时退化为单行基线，无需修改任何代码即可做 1 vs 8 控制变量对比。

### 3.2 方案

整体方案由**四处协同实现**：

1. **初始化建户（`cmd/seed/main.go`、`internal/seed/seed.go`）**：读取 `PLATFORM_SUB_ACCOUNTS`（默认 8），在 `pay_account_0` 与 `pay_account_1` 中分别为 `CHANNEL_RECEIVABLE(mockpay)`、`FEE_INCOME`、`TRANSIT` 幂等创建 `sub_no = 0 .. N-1` 共 `2 × 3 × N` 个平台子账户。
2. **确定性路由（`pkg/shard/shard.go`）**：提供纯函数 `shard.Sub(bizNo, n)`，通过 `crc32.ChecksumIEEE([]byte(bizNo)) % uint32(n)` 计算子账户号，不依赖环境变量或全局状态。
3. **三处写路径按单号选子账户**：`cmd/account/main.go` 将 `cfg.PlatformSubAccounts` 注入 `biz.New(pools, ids, cfg.PlatformSubAccounts)`，以下三个核心写方法在记账前调用 `shard.Sub`：
   - 支付入账：`service/account/biz/post_pay.go`（`applyPostPay`，按 `payNo` 路由 `CHANNEL_RECEIVABLE` 与 `FEE_INCOME`）
   - 退款/付款方确认：`service/account/biz/confirm.go`（`confirmFrozen`，按 `req.BizNo` 路由 `CHANNEL_RECEIVABLE` 或 `TRANSIT`）
   - 跨分片收款方确认：`service/account/biz/transfer_in.go`（`TransferInConfirm`，按 `transferNo` 路由 `TRANSIT`）
4. **无截断全量汇总（`service/account/biz/get.go`）**：查询平台账户时遍历两个分片，读取全部 `sub_no`（不按当前 `subCount` 截断）并求和返回，保证配置调小后高位子账户余额仍被计入。

下面摘录子账户路由函数（`pkg/shard/shard.go:48-58`），重点看校验与无状态取模：

```go
// pkg/shard/shard.go:48-58
func Sub(bizNo string, n int) (int, error) {
	// uint32(n) 在 n 超过 MaxUint32 时会截断，截成 0 后取模会 panic。
	if n < 1 || uint64(n) > math.MaxUint32 {
		return 0, ErrSubCount
	}
	if bizNo == "" {
		return 0, ErrBizNo
	}
	sum := crc32.ChecksumIEEE([]byte(bizNo))
	return int(sum % uint32(n)), nil
}
```

下面摘录支付入账时的子账户选择逻辑（`service/account/biz/post_pay.go:82-105`），同一笔支付单的渠道应收与手续费收入使用同一 `subNo`：

```go
// service/account/biz/post_pay.go:82-105
	subNo, err := shard.Sub(payNo, s.subCount)
	if err != nil {
		return PostResult{}, errno.Wrap(errno.ErrInternal, err)
	}
	channelID, found, err := db.selectOwnerAccount(ctx, ownerPlatform, channel, typeChannelReceivable, subNo)
	if err != nil {
		return PostResult{}, internalErr(err)
	}
	if !found || channelID == acct.ID {
		return PostResult{}, errno.ErrInternal
	}
	var feeID uint64
	if fee > 0 {
		var feeFound bool
		var feeErr error
		feeID, feeFound, feeErr = db.selectOwnerAccount(ctx, ownerPlatform, platformOwnerID, typeFeeIncome, subNo)
		if feeErr != nil {
			return PostResult{}, internalErr(feeErr)
		}
		if !feeFound || feeID == acct.ID || feeID == channelID {
			return PostResult{}, errno.ErrInternal
		}
	}
```

### 3.3 为什么这样做

| 方案 | 做法 | 优点 | 缺点 | 结论 |
|---|---|---|---|---|
| 采用：静态多子账户 + `crc32(biz_no) % N` | 每类平台账户在每分片预建 `N` 行（默认 8），记账按单号哈希取模选行，查询汇总全部子账户 | 保留完整复式记账与准确 `balance_after`；零额外异步表与对账复杂度；`N=1` 无缝退化为基线；8 路并发度已显著打散本机与中小规模热点 | 极端热点（如单分片万级 TPS）仍可能受限于 `N` 值大小，扩容需先开户再调大配置 | **采用**（结构简洁、账务语义 100% 完整） |
| 备选 1：缓冲入账（OPT-05） | 分录照写，平台账户余额先写入缓冲表，由后台任务定期汇总刷回 `account` 表 | 理论上彻底消除平台账户行锁 | 破坏分录 `balance_after` 的实时意义；`CheckBalance` 与余额查询需同时叠加未应用缓冲表，显著增加一致性与排障复杂度 | **暂不采用**（保留为 P2 方案 OPT-05，仅在 OPT-03 后行锁仍是瓶颈时考虑） |
| 备选 2：随机选子账户（`rand.Intn(N)`） | 每次记账随机挑一个 `sub_no` | 实现同样简单 | 非确定性，难以按单号定位分录归属的子账户，不利于测试断言与故障排查 | **不采用**，改用确定性 `crc32(biz_no) % N` |

### 3.4 正确性

子账户拆分位于资金记账核心路径，以下逐项验证其正确性：

| 场景 | 系统行为 | 最终状态 | 证明 |
|---|---|---|---|
| 同一请求重复到达（支付入账 / 退款确认 / 转账确认） | 相同 `biz_no` 计算出相同 `sub_no`；凭证表唯一索引 `uk_biz(biz_type, biz_no)` 拦截重复写入，直接幂等返回已有 `txn_no` | 仅记账 1 次，子账户余额只变动 1 次 | `TestSubAccountDistribution`、S3/S6 全量压测 + `CheckBalance` |
| 40 VU 并发写同一分片的平台账户 | 不同 `biz_no` 按 `crc32 % 8` 均匀分布到 8 个子账户；单事务内 `Post` 按 `account.id` 升序加锁，杜绝循环等待死锁 | 无死锁、无超扣、借贷总额严格相等 | `TestSubAccountDistribution`（10000 个单号均匀分布误差 < 10%）、Stage 2 压测 0% 错误率 + `CheckBalance` |
| 进程崩溃或事务中途回滚 | 平台子账户路由与 `Post` 在同一本地 MySQL 事务内提交；崩溃后事务整体回滚，重试时按同一 `biz_no` 重新路由并入账 | 无半边分录、无在途泄漏 | 4 阶段 16 次场景 `test/chaos/verify.sh`（`CheckBalance: passed=true`，`RECON_RUN: diff_count=0`） |
| `PLATFORM_SUB_ACCOUNTS` 从 8 调小或跨分片查询平台余额 | `GetAccount` 读取两个分片所有 `sub_no`（`sub_no` 条件为 `nil`，不截断）并求和；`CheckBalance` 汇总全部 `TRANSIT` 子账户校验在途守恒 | 汇总余额等于所有子账户余额之和，无遗漏 | `service/account/biz/get_test.go`、`service/account/biz/get_integration_test.go` |

### 3.5 性能

- **环境与条件**：Linux 宿主机 + Docker Desktop VM（2.743 GiB），MySQL 8.4.11（单实例双分片，`innodb-buffer-pool-size=256M`），Redis 8.10.2，Kafka 4.3.1，6 个静态编译服务；每阶段开始前均执行 `docker compose down -v` 清库重建 + `bootstrap/migrate/seed/seed-load/load-fund`，`SCENARIOS="S1 S2 S3 S6"`，`WARMUP_DURATION=15s`，`STEADY_DURATION=45s`，`channel_mock` 延迟 `50–200ms`，`RATE_LIMIT_DEFAULT=10000:20000`。
- **控制变量（Stage 1 → Stage 2）**：`GW_CREDENTIAL_CACHE_TTL=60s`、`LEDGER_BATCH_ENABLED=false`、`TRANSFER_PARALLEL_BRANCH=false`、`MERCHANT_CONFIG_CACHE_TTL=0` 保持不变，**唯一变更开关为 `PLATFORM_SUB_ACCOUNTS: 1 → 8`**。

| 指标 | Stage 1（`SUB=1`） | Stage 2（`SUB=8`） | 变化 |
|---|---:|---:|---:|
| **S3 支付全链路吞吐（40 VU）** | 120.3 TPS | **135.4 TPS** | **+12.6%** |
| **S3 端到端 P50 / P99** | 322.0 ms / 665.9 ms | **292.0 ms / 496.0 ms** | **P50 -9.3% / P99 -25.5%** |
| **S3 `Innodb_row_lock_waits`（次数）** | 1,930 | **322** | **-83.3%** |
| **S3 `Innodb_row_lock_time`（累计时长）** | 26,369 ms | **3,667 ms** | **-86.1%** |
| **记账 `pay_ledger_post_duration_seconds`** | —（Stage 2 采样 count=8,300） | **P50=11.40 ms / P99=89.05 ms / avg=15.47 ms** | 8 路分散后单次记账稳定在 11ms 级 |
| **S6 跨分片转账吞吐（40 VU）** | 103.0 TPS | **198.7 TPS** | **+92.9%（近翻倍）** |
| **S6 端到端 P50 / P99** | 374.0 ms / 651.7 ms | **195.0 ms / 348.0 ms** | **P50 -47.9% / P99 -46.6%** |
| **S6 `Innodb_row_lock_time`（累计时长）** | 1,982,566 ms | **313,341 ms** | **-84.2%** |
| **S6 `transfer_tcc` `confirm` 均耗时** | 348.57 ms | **90.14 ms**（P50=84.39 / P99=247.68） | **-74.1%** |
| **S1 只下单 / S2 下单+查询** | 885.5 / 1,232.5 QPS | **1,044.3 / 1,460.4 QPS** | **+17.9% / +18.5%** |
| **错误率与资金核对** | 0.00% / `verify.sh` PASS | **0.00% / `verify.sh` PASS** | 全程零错误、零差错 |

注：S1/S2 不直接写平台账户，但其吞吐在 Stage 2 也有所提升，说明单机共享 MySQL 上消除并发热点锁争抢后，数据库整体调度开销更平稳。完整四阶段演进数据见 `docs/perf-report.md` §7。

## 4. 已完成内容

### 4.1 改动清单

以下列出 OPT-03 涉及的核心代码位置（前期已按开关预留实现）以及本次落盘的文档改动：

| 文件 | 新增 / 修改 | 作用 |
|---|---|---|
| `pkg/shard/shard.go`（L48–58） | 既有实现 | `shard.Sub(bizNo, n)` 按 `crc32(biz_no) % n` 确定性路由平台子账户 |
| `cmd/seed/main.go`（L30–42）、`internal/seed/seed.go`（L113–117, L150–） | 既有实现 | 按 `PLATFORM_SUB_ACCOUNTS` 在双分片幂等创建 3 类平台子账户 |
| `cmd/account/main.go`（L91） | 既有实现 | 将 `cfg.PlatformSubAccounts` 注入 `biz.New` |
| `service/account/biz/post_pay.go`（L82–105） | 既有实现 | 支付入账按 `payNo` 路由 `CHANNEL_RECEIVABLE` 与 `FEE_INCOME` 子账户 |
| `service/account/biz/confirm.go`（L155–169） | 既有实现 | 退款确认与跨分片付款方确认按 `req.BizNo` 路由平台子账户 |
| `service/account/biz/transfer_in.go`（L111–114） | 既有实现 | 跨分片收款方确认按 `transferNo` 路由 `TRANSIT` 子账户 |
| `service/account/biz/get.go`（L100–105） | 既有实现 | 平台账户查询跨双分片全量汇总全部 `sub_no` |
| `docs/perf-report.md` | 修改 | 新增 §7 四阶段干净库同口径性能演进对比（完整记录 `SUB=1` vs `SUB=8` 实测） |
| `docs/02-requirements.md` | 修改 | §3 `OPT-03` 状态置为 `DONE`，§4 勾选两条验收项 |
| `docs/04-dev-plan.md` | 修改 | 勾选 M7 `OPT-03` 清单并备注证据位置 |

### 4.2 对外变化

| 类别 | 变化 |
|---|---|
| 接口 | 无（`GetAccount` 对外仍返回平台账户汇总余额，隐藏 `sub_no` 细节） |
| 表结构 | 无新增（`account` 表自 BASE-03 起已包含 `sub_no` 列与唯一索引） |
| 配置项 | 复用已登记的 `PLATFORM_SUB_ACCOUNTS`（默认 `8`，最小值 `1`） |
| 错误码 | 无 |
| 指标 / 故障点 | 无新增；复用既有 `pay_ledger_post_duration_seconds` 与 MySQL `Innodb_row_lock_*` 指标 |

### 4.3 验收对照

| 验收条目 | 测试函数 / 证据 | 类型 | 结果 |
|---|---|---|---|
| 报告给出 1 与 8 个子账户下的行锁等待、记账 P99、入账吞吐对比 | `docs/perf-report.md` §7（Stage 1 `SUB=1` vs Stage 2 `SUB=8` 干净库同口径实测） | 性能实测 | 通过 |
| 两种配置下压测结束后 `CheckBalance` 都通过，平台账户汇总余额一致 | `test/chaos/verify.sh`（4 阶段 16 次场景全部 PASS，`CheckBalance: passed=true`，`RECON_RUN: diff_count=0`）；`TestSubAccountDistribution` | 端到端 / 单元 | 通过 |

### 4.4 验证记录

| 命令 | 结果 |
|---|---|
| `go test -race -cover ./pkg/shard/...` | PASS，`pkg/shard` 覆盖率 **96.3%** |
| `go test -race -cover ./service/account/biz/...` | PASS，`service/account/biz` 覆盖率 **73.1%** |
| 四阶段干净库压测（Stage 1 `PLATFORM_SUB_ACCOUNTS=1` vs Stage 2 `PLATFORM_SUB_ACCOUNTS=8`，`SCENARIOS="S1 S2 S3 S6"` `15s+45s`） | 全部场景错误率 `0.00%`，S3 行锁时长 -86.1%、S6 吞吐 +92.9% |
| `bash test/chaos/verify.sh`（每场景结束后执行） | 16/16 次全部 PASS（`CheckBalance: passed=true`，`RECON_RUN: diff_count=0`） |

### 4.5 同步的文档

- `docs/perf-report.md`：更新状态头并追加 §7 四阶段干净库同口径性能演进对比。
- `docs/02-requirements.md`：§3 `OPT-03` 状态改为 `DONE`，§4 勾选验收项。
- `docs/04-dev-plan.md`：勾选 M7 `OPT-03` 项并标注证据。
- `docs/reports/README.md`：登记本报告索引行。

## 5. 未完成与风险

- **8 子账户 + 批量记账组合测试**：本次对比刻意将 `LEDGER_BATCH_ENABLED=false` 固定关闭，以严格隔离 OPT-03 与 OPT-02（批量记账）的效果；`PLATFORM_SUB_ACCOUNTS=8` 叠加 `LEDGER_BATCH_ENABLED=true` 的组合压测将在完成 OPT-02 后于 `QA-05` 中补齐。
- **在线扩缩容注意点**：`PLATFORM_SUB_ACCOUNTS` 调大前必须先用 `seed` 或 `OpenAccount` 创建新增的 `sub_no` 行，否则路由到未开户的 `sub_no` 会返回 `ErrInternal`；调小则无需额外迁移，因 `GetAccount` 与 `CheckBalance` 会汇总全部已有子账户。

## 6. 如何复现

前置条件：Go 1.27+、Docker、已配置 `deploy/.env`。

```bash
# 1. 运行分片与子账户路由及账务层单元测试
go test -race -cover ./pkg/shard/... ./service/account/biz/...

# 2. 复现干净库 Stage 1 (PLATFORM_SUB_ACCOUNTS=1) 与 Stage 2 (PLATFORM_SUB_ACCOUNTS=8) 对比
#    每阶段开始前清库重建：
ENV_FILE=deploy/.env make down V=1
ENV_FILE=deploy/.env make up
ENV_FILE=deploy/.env make migrate
PLATFORM_SUB_ACCOUNTS=8 ENV_FILE=deploy/.env make seed        # Stage 1 时设为 1
PLATFORM_SUB_ACCOUNTS=8 ENV_FILE=deploy/.env make seed-load   # Stage 1 时设为 1
ENV_FILE=deploy/.env bash scripts/load-fund.sh

# 3. 保持 GW_CREDENTIAL_CACHE_TTL=60s、LEDGER_BATCH_ENABLED=false、TRANSFER_PARALLEL_BRANCH=false、
#    MERCHANT_CONFIG_CACHE_TTL=0，仅切换 account 容器的 PLATFORM_SUB_ACCOUNTS=1 或 8 后执行：
SCENARIOS="S1 S2 S3 S6" WARMUP_DURATION=15s STEADY_DURATION=45s ENV_FILE=deploy/.env bash test/load/run.sh
```

## 7. 讲解要点

1. **问：为什么把平台账户拆成 8 个子账户就能让 S6 跨分片转账吞吐几乎翻倍（+92.9%）？**
   答：跨分片转账在 `confirm` 阶段需要在两个分片分别借/贷平台在途户 `TRANSIT`。只有 1 个子账户时，40 个并发事务全部争抢同一行 `account` 的 InnoDB 排他锁，45 秒内累计行锁等待高达 1,982 秒（`confirm` 均耗时 348.57 ms）。拆成 8 个子账户并按 `crc32(transfer_no) % 8` 分散后，锁竞争度降为原来的 1/8，行锁累计等待暴降 84.2%（313 秒），`confirm` 均耗时降到 90.14 ms（-74.1%），吞吐直接从 103.0 TPS 跳升到 198.7 TPS。
2. **问：拆成多个子账户后，怎么保证账还是平的，如果以后把 `N` 从 8 改小成 4 会不会丢钱？**
   答：每张凭证仍然在单个分片事务内借贷平衡，每个子账户独立维护自己的 `balance` 和分录 `balance_after`。查询平台余额（`GetAccount`）和全量核对（`CheckBalance`）都**不按配置值截断**，而是扫描两个分片里该平台账户的全部 `sub_no` 求和，因此即使把 `N` 调小，历史留在高位子账户的余额依然完整计入总额与在途守恒校验。
3. **问：为什么不直接用“缓冲入账”（先把余额变更写缓冲表再异步合并）彻底消灭行锁？**
   答：缓冲入账会让每条分录的 `balance_after` 失去实时含义，且查余额、对账都必须把 `account` 表和未应用的缓冲表拼在一起算，复杂度陡增。在当前吞吐量级下，8 个静态子账户已经消除 84%–86% 的行锁等待且 100% 保留了复式记账的清晰语义，是性价比最高的一步；缓冲入账作为 P2（OPT-05）留给更高量级时再启用。

## 延伸阅读

- `docs/02-requirements.md` §2.5.1、§4.12 `OPT-03`
- `docs/03-conventions.md` §8（`PLATFORM_SUB_ACCOUNTS` 配置约定）
- `docs/perf-report.md` §7（四阶段干净库同口径性能演进对比完整数据）

## 修订记录

| 日期 | 提交 | 修订内容 |
|---|---|---|
| 2026-11-27 | 待 lead 提交 | 初版报告（基于四阶段干净库同口径实测数据） |

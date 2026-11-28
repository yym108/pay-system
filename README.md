# pay-system

[![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go)](go.mod)
[![CloudWeGo](https://img.shields.io/badge/CloudWeGo-Hertz%20%7C%20Kitex-326CE5)](docs/01-tech-decisions.md)
[![MySQL](https://img.shields.io/badge/MySQL-8.4.11%20(2%20Shards)-4479A1?logo=mysql)](docs/database.md)
[![Kafka](https://img.shields.io/badge/Kafka-4.3.1%20KRaft-231F20?logo=apachekafka)](deploy/docker-compose.yml)

**pay-system** 是一个用 Go 编写的支付核心后端系统，聚焦**支付收款、退款、商户间转账（同分片 / 跨分片 TCC）**三条资金链路的**强一致性设计**与**数据驱动性能优化**。

> **60 秒速览**
> - **技术栈**：Go 1.27 + CloudWeGo（Hertz v0.10.6 / Kitex v0.16.3 + Thrift）+ MySQL 8.4.11（双账户分片 + `sqlx` 手写 SQL）+ Redis 8.10.2 + Apache Kafka 4.3.1（KRaft / `franz-go`）+ OpenTelemetry / Jaeger 2.22.0 + Prometheus v3.15.0。
> - **三条资金链路**：支付收款（Outbox + Kafka 异步复式入账 + 查单补偿）、退款（两层防超退 + 同步 RPC 冻结 + 异步确认/解冻，含空回滚与防悬挂）、商户间转账（同分片本地原子事务 / 跨分片 TCC + 在途账户守恒）。
> - **账务与对账闭环**：复式记账（12 条资金不变量）、全量一致性快照核对（`CheckBalance`）、外（渠道账单）+ 内（双分片凭证）双维度对账与自动差错修复。
> - **控制变量实测性能演进**：基于 `OPT-01` 分阶段埋点定位瓶颈，完成四阶段干净库同口径对比——S1 **+53.3%**、S2 **+84.2%**、S3 行锁等待 **-83.3%** / 等待时长 **-86.1%**、S6 跨分片 TCC 吞吐 **2.94×（+194.4%）**、P99 **-61.6%**、`confirm` 均耗时 **-84.0%**，16 次压测场景全部 `0.00%` 错误率且资金核对与对账零差错。

---

## 1. 系统架构

系统拆分为 5 个核心业务服务 + 1 个商户演示服务，采用**端口职责隔离**、**分库最小权限账号**与**单事务单分片**约束：

```mermaid
flowchart TB
    Client["商户客户端 / paycli"]

    subgraph GW["gateway（三端口隔离）"]
        GW_M["商户与回调端口 :8080<br/>HMAC-SHA256 验签 · Nonce · 限流 · 凭证缓存"]
        GW_A["管理端口 127.0.0.1:8090<br/>Admin Token · 审计日志"]
        GW_O["运维端口 :6060<br/>/healthz · /readyz · /metrics · pprof"]
    end

    subgraph CORE["核心微服务（Kitex Thrift + TTHeader）"]
        PAY["payment (:8881 / :6061)<br/>支付 · 退款 · 转账(TCC 协调者)<br/>查单补偿 · 超时关单 · 恢复任务 · Outbox 投递 · 商户通知"]
        ACC["account (:8882 / :6062)<br/>分片路由 · 复式记账 · 冻结/解冻<br/>同分片转账 · TCC 分支 · Kafka 消费 · 余额核对"]
        REC["recon (:8883 / :6063)<br/>渠道账单导入 · 外部对账<br/>内部双分片对账 · 差错自动修复"]
    end

    subgraph EXT["外部模拟与演示"]
        CH["channel-mock (:9080 / :6064)<br/>渠道受理 · 自动完成 · 异步回调 · 账单与故障注入"]
        MD["merchant-demo (:9100)<br/>商户异步通知验签接收端"]
    end

    subgraph INFRA["数据与中间件"]
        REDIS[("Redis 8.10.2 :6379<br/>Nonce 原子防重放")]
        KAFKA[("Kafka 4.3.1 :9092/:9094<br/>pay.payment/refund/transfer.*")]
        DB_PAY[("MySQL pay_payment<br/>订单 · 渠道流水 · Outbox · 通知")]
        DB_A0[("MySQL pay_account_0<br/>分片 0 账户 · 冻结 · 分支 · 凭证/分录")]
        DB_A1[("MySQL pay_account_1<br/>分片 1 账户 · 冻结 · 分支 · 凭证/分录")]
        DB_REC[("MySQL pay_recon<br/>对账批次 · 账单 · 差错")]
        DB_CH[("MySQL pay_channel_mock<br/>模拟渠道流水")]
        OBS["Jaeger :16686 / :4317<br/>Prometheus :9090"]
    end

    Client -->|"HTTPS/HTTP 签名请求"| GW_M
    Client -->|"管理命令"| GW_A
    GW_M -->|"SET NX EX 600"| REDIS
    GW_M -->|"Kitex RPC"| PAY
    GW_M -->|"查余额 RPC"| ACC
    GW_A -->|"重放 / 核对 / 触发对账"| PAY
    GW_A --> ACC
    GW_A --> REC

    PAY -->|"单库事务 + Outbox"| DB_PAY
    PAY -->|"同步冻结 / 转账分支 RPC"| ACC
    PAY -->|"渠道受理 / 查单 / 关单 / 退款"| CH
    CH -->|"异步回调 /callback/mockpay"| GW_M
    PAY -->|"Outbox 投递"| KAFKA
    KAFKA -->|"account-ledger 消费组"| ACC
    KAFKA -->|"payment-notify 消费组"| PAY
    PAY -->|"签名 HTTP 通知"| MD

    ACC -->|"merchant_id % 2 == 0"| DB_A0
    ACC -->|"merchant_id % 2 == 1"| DB_A1
    CH --> DB_CH
    REC --> DB_REC
    REC -.->|"只读 DSN"| DB_PAY
    REC -.->|"只读 DSN"| DB_A0
    REC -.->|"只读 DSN"| DB_A1
    REC -->|"下载账单"| CH
    REC -->|"SyncChannelTxn / ReplayEvent"| PAY
    GW_O -.-> OBS
    CORE -.-> OBS
```

| 服务 | 业务端口 | 管理 / 运维端口 | 职责边界 |
|---|---:|---:|---|
| `gateway` | `:8080` | `:8090`（管理）/`:6060`（探针） | 商户双向 HMAC-SHA256 验签、±300s 时间窗 + Redis Nonce、进程内限流、凭证缓存（`singleflight`）、渠道回调入口 |
| `payment` | `:8881`（RPC） | `:6061` | 支付/退款/转账状态机、跨分片 TCC 协调者、Outbox 投递、查单补偿、超时关单、卡单恢复、商户异步通知 |
| `account` | `:8882`（RPC） | `:6062` | 双分片账户路由（`merchant_id % 2`）、平台子账户（`crc32(biz_no) % N`）、复式记账、冻结/解冻、TCC 分支、全量余额核对 |
| `recon` | `:8883`（RPC） | `:6063` | 每日定时与手动对账：渠道账单导入、外部按单号比对、内部双分片凭证核对、自动查单同步与事件重放 |
| `channel-mock` | `:9080`（HTTP） | `:6064` | 模拟三方渠道：确定性故障场景（`DROP_NOTIFY`/`DUP_NOTIFY`/`SLOW`/`FAIL` 等）、全局压测延迟、账单下载与注入 |
| `merchant-demo` | `:9100`（HTTP） | — | 接收平台异步通知并校验平台签名，支持 `FAIL_FIRST_N` 模拟重试 |

---

## 2. 三条核心资金链路与一致性保障

### 2.1 支付收款（Outbox + Kafka 异步复式记账）

1. **下单与发起支付**：网关校验签名与 Nonce 后调用 `payment` 创建 `INIT` 支付单（幂等键 `(merchant_id, out_trade_no)`）；发起支付先本地 CAS `INIT → PAYING` 并写 `channel_txn`，**提交事务后再调 `channel-mock`**，避免事务内持锁等外部 HTTP。
2. **回调与查单补偿双兜底**：渠道异步回调经 `gateway /callback/mockpay` 验签后交 `payment` 做 CAS 推进 `SUCCESS` / `FAILED` / `CLOSED`，并在**同一本地事务**写入 `outbox` 事件；回调丢失或超时由后台 `query_compensate`（`FOR UPDATE SKIP LOCKED` + 阶梯退避查单）推进终态。
3. **异步复式入账**：`outbox` 投递器按 30 秒租约抢占并投递 Kafka，`account` 消费 `pay.payment.succeeded` 后按商户分片执行复式记账：借记 `CHANNEL_RECEIVABLE`（金额 `A`），贷记 `MERCHANT_SETTLE`（`A - F`）与 `FEE_INCOME`（手续费 `F`）；凭证唯一索引 `uk_biz(biz_type, biz_no)` 吸收重复投递。

### 2.2 退款（两层防超退 + 同步冻结 + 异步确认/解冻）

1. **两层防超退**：
   - 第一层（`payment`）：同事务条件更新 `payment_order`（`WHERE status='SUCCESS' AND refunded_amount + ? <= amount`）并插入 `INIT` 退款单，从源头杜绝并发超额退款。
   - 第二层（`channel-mock`）：对原支付行 `SELECT ... FOR UPDATE` 并在锁内汇总非 `FAILED` 退款额，模拟真实渠道防超退校验。
2. **简化 TCC 资金控制**：`payment` 在事务外同步调用 `account.Freeze` 冻结商户可用余额（`balance - frozen_amount >= R`），成功后再推进 `PROCESSING` 并提交渠道；渠道异步结果经 `outbox` → Kafka 驱动 `account` 执行 `ConfirmFreeze`（扣余额并减冻结，贷记 `CHANNEL_RECEIVABLE`）或 `ReleaseFreeze`（解冻）。
3. **空回滚与防悬挂**：冻结后崩溃卡在 `INIT` 由 `refund_recover` 接管；若 `ReleaseFreeze` 先于迟到的 `Freeze` 到达，写入 `RELEASED` 墓碑行（空回滚），迟到 `Freeze` 命中 `uk_biz` 见到 `RELEASED` 直接返回 `40004` 拒绝冻结（防悬挂）。

### 2.3 商户间转账（同分片本地事务 & 跨分片 TCC）

按付款方与收款方商户号取模（`shard = numeric(merchant_id) % 2`）自动选择执行模式：
- **同分片（`LOCAL`）**：直接调用 `account.TransferLocal`，在**单个分片本地事务**内按 `account.id` 升序加锁完成复式记账；余额不足时另起事务写入 `transfer_branch(FAILED)` 墓碑，后续重试直接返回一致的 `FAILED`。
- **跨分片（`TCC`）**：遵循“**一个数据库事务只访问一个账户分片**”约束，由 `payment` 作为 TCC 协调者通过平台在途账户 `TRANSIT` 完成资金守恒迁移：

```mermaid
sequenceDiagram
    participant C as payment（TCC 协调者）
    participant S0 as account（付款方分片）
    participant S1 as account（收款方分片）

    C->>C: 创建 transfer_order (TRYING)
    Note over C,S1: Phase 1：Try（支持 errgroup 并行，互不取消兄弟调用）
    par
        C->>S0: Freeze(TRANSFER, transfer_no, 付款方)
    and
        C->>S1: TryPayee(transfer_no, 收款方, 预留分支 TRIED)
    end
    S0-->>C: FROZEN / 余额不足
    S1-->>C: TRIED / 账户异常

    C->>C: 决议落盘 CAS：TRYING → CONFIRMING 或 CANCELLING

    Note over C,S1: Phase 2：Confirm（全部 Try 成功）或 Cancel（任一失败/超时）
    alt 决议为 CONFIRMING
        par
            C->>S0: ConfirmPayer：借付款方 / 贷 TRANSIT (+T)
        and
            C->>S1: ConfirmPayee：借 TRANSIT (-T) / 贷收款方
        end
        C->>C: 终态落盘 CAS：CONFIRMING → SUCCESS + 写 Outbox
    else 决议为 CANCELLING
        par
            C->>S0: ReleaseFreeze（无冻结则写 RELEASED 空回滚墓碑）
        and
            C->>S1: CancelPayee（无分支则写 CANCELLED 空回滚墓碑）
        end
        C->>C: 终态落盘 CAS：CANCELLING → FAILED + 写 Outbox
    end
```

- **在途账户守恒**：确认完成后，付款分片 `TRANSIT` `+T`、收款分片 `TRANSIT` `-T`，无进行中跨分片转账时两个分片全部 `TRANSIT` 子账户余额之和严格等于 **`0`**。
- **任意崩溃点自愈**：无论协调者在 Try 后、决议落盘后还是单边 Confirm 后崩溃，后台 `transfer_recover` 扫描到期非终态记录——`TRYING` 一律转 `CANCELLING` 执行 Cancel（关闭决议窗口防脑裂），`CONFIRMING`/`CANCELLING` 幂等重试直至终态。

### 2.4 资金硬规则速览

| 约束 | 落地方式 |
|---|---|
| **金额仅用 `int64` 分** | 全链路使用 `pkg/money.Amount`（int64），手续费整数四舍五入且防溢出，`golangci-lint` 拦截金额浮点用法 |
| **分录只追加不修改** | `ledger_txn` / `ledger_entry` 无任何 `UPDATE` / `DELETE`；每个账户余额 = 贷/借方分录合计之差，凭证借贷必平 |
| **三层幂等防重** | ① 网关 Redis `SET NX EX 600` Nonce 防重放；② 业务状态机 CAS；③ 数据库唯一索引（`uk_merchant_out_*`、`uk_biz`）兜底 |
| **CAS 状态机** | 所有状态推进均带 `WHERE <pk> AND status = ?` 且 `version = version + 1`，终态不可逆 |
| **事务外调外部系统** | 数据库事务内严禁 HTTP / RPC / MQ 调用，短事务提交后再执行外部 I/O 或通过 Outbox 异步化 |
| **单事务单分片** | `service/account/dal.Pools.ShardDB(shard)` 强制每次 `dbx.WithTx` 只绑定单一分片连接池，跨分片必走协调者 |

---

## 3. 四阶段干净库同口径性能演进

为了排除脏库与 InnoDB Buffer Pool 淘汰噪声，在**每阶段前清库重建**（`down -v` → `bootstrap` → `migrate` → `seed` → `seed-load` → `load-fund`）的严格控制变量条件下，逐层验证 `GW-08`、`OPT-03`、`OPT-04` 的真实增量收益（完整数据与基线 S1–S7 分析见 [docs/perf-report.md](docs/perf-report.md) §7）。

- **测试环境**：Linux + Docker Desktop VM（2.743 GiB 内存），MySQL 8.4.11（单实例双分片，`innodb-buffer-pool-size=256M`），Redis 8.10.2，Kafka 4.3.1（3 分区），k6 v2.4.0。
- **固定参数**：`SCENARIOS="S1 S2 S3 S6"`，`WARMUP_DURATION=15s`，`STEADY_DURATION=45s`，模拟渠道延迟 `50–200 ms`，`LEDGER_BATCH_ENABLED=false`（隔离 OPT-02）。

### 3.1 四阶段演进总表

| 阶段 | 开启的优化开关 | S1 只下单<br/>（50 VU） | S2 下单+查询 1:3<br/>（50 VU） | S3 支付全链路<br/>（40 VU） | S6 跨分片 TCC 转账<br/>（40 VU） | 错误率 & `verify.sh` |
|---|---|---:|---:|---:|---:|---|
| **Stage 0** | 基线（全关：`SUB=1`, 缓存关, 串行分支） | 687.6 QPS<br/>P99 189.0 ms | 803.4 QPS<br/>P99 190.0 ms | 97.8 TPS<br/>P99 685.0 ms<br/>锁等待 1,383 / 25.1 s | 68.1 TPS<br/>P99 955.7 ms<br/>`confirm` avg 516.18 ms<br/>锁等待 8,758 / 1,988.3 s | `0.00%`<br/>**PASS** |
| **Stage 1** | `+GW-08`<br/>（`GW_CREDENTIAL_CACHE_TTL=60s`） | 885.5 QPS（+28.8%）<br/>P99 159.0 ms | 1,232.5 QPS（+53.4%）<br/>P99 136.0 ms | 120.3 TPS（+23.0%）<br/>P99 665.9 ms<br/>锁等待 1,930 / 26.4 s | 103.0 TPS（+51.2%）<br/>P99 651.7 ms<br/>`confirm` avg 348.57 ms<br/>锁等待 12,524 / 1,982.6 s | `0.00%`<br/>**PASS** |
| **Stage 2** | `+OPT-03`<br/>（`PLATFORM_SUB_ACCOUNTS=8`） | 1,044.3 QPS（+51.9%）<br/>P99 130.0 ms | 1,460.4 QPS（+81.8%）<br/>P99 111.0 ms | **135.4 TPS**（+38.4%）<br/>**P99 496.0 ms**<br/>锁等待 **322 (-83.3%)**<br/>时长 **3.7 s (-86.1%)** | 198.7 TPS（+92.9% 环比）<br/>**P99 348.0 ms**<br/>`confirm` avg 90.14 ms<br/>锁等待 **313.3 s (-84.2%)** | `0.00%`<br/>**PASS** |
| **Stage 3** | `+OPT-04`<br/>（`TRANSFER_PARALLEL_BRANCH=true` + `MERCHANT_CONFIG_CACHE_TTL=60s`） | **1,054.1 QPS**<br/>（累计 **+53.3%**）<br/>P99 **132.0 ms** | **1,479.7 QPS**<br/>（累计 **+84.2%**）<br/>P99 **107.0 ms** | 130.7 TPS<br/>（累计 **+33.6%**）<br/>P99 542.0 ms<br/>锁时长 **3.4 s (-87.1%)** | **200.5 TPS**<br/>（**2.94× / +194.4%**）<br/>P99 **366.8 ms (-61.6%)**<br/>`confirm` avg **82.43 ms (-84.0%)** | `0.00%`<br/>**PASS** |

> 4 个阶段合计 **16 次场景压测全部 `0.00%` 错误率**，每次场景结束后 `test/chaos/verify.sh` 7 项检查全部通过（`CheckBalance: passed=true (expect_quiescent=true)`、`RECON_RUN: diff_count=0`）。

### 3.2 三点核心实测洞察

1. **凭证缓存消除 99.69% 回源 RPC，全场景纯正向收益**：打开 `GW-08` 后，`payment.GetMerchantCredential` 调用从 **130,395 次骤降至 400 次**（命中率 **99.78%**），`pay_create` `gw_auth` P50 降 **58.0%**、P99 降 **48.3%**，释放 `payment` 与 MySQL 读压力后连带推高 S3（+23.0%）和 S6（+51.2%）吞吐。
2. **平台子账户拆分击穿热点行锁，S6 单步近翻倍**：`PLATFORM_SUB_ACCOUNTS` 从 `1` 改为 `8` 后，按 `crc32(biz_no) % 8` 分散 `CHANNEL_RECEIVABLE`、`FEE_INCOME`、`TRANSIT` 写锁——S3 行锁等待次数骤降 **83.3%**、时长降 **86.1%**；S6 行锁等待时长降 **84.2%**、`confirm` 均耗时从 348.57 ms 降至 90.14 ms（**-74.1%**），吞吐从 103.0 TPS 跃升至 **198.7 TPS（+92.9%）**。
3. **Stage 3 实测定位“单机共享 MySQL 并发翻倍拐点”**：开启 `TRANSFER_PARALLEL_BRANCH=true` 后，跨分片单笔路径的 `try` 平均耗时继续下降 **19.7%**（`45.38 → 36.46 ms`）、`confirm` 下降 **8.6%**（`90.14 → 82.43 ms`），但 40 VU 稳态总 TPS 仅微涨 `+0.9%` 且行锁等待时长从 `313.3 s` 回升至 `640.2 s`。根因在于本机 `pay_account_0` 与 `pay_account_1` 共处**同一 MySQL 容器（256M Buffer Pool）**，并行分支将同机活跃写事务数从 40 翻倍到 80，同机 CPU 与锁排队抵消了串行 RTT 节省；生产环境只需修改 `ACCOUNT_DB_DSN_0/1` 拆分为两个物理 MySQL 实例，两分片 I/O 与锁完全隔离，并行分支收益将线性释放。

---

## 4. 10 分钟快速启动与全链路演示

### 4.1 环境要求

- Go `1.27+`、Docker & Docker Compose
- 演示与校验常用命令行工具：`curl`、`jq`、`mysql`（仅 `verify.sh` / 压测脚本需要）

### 4.2 第一步：启动基础设施、建表、初始化数据与构建

```bash
# 1. 复制本地演示环境变量
cp deploy/.env.example deploy/.env

# 2. 启动基础设施：MySQL 8.4 + Redis 8 + Kafka 4.3 + Prometheus + Jaeger
#    （若本机内存紧张，可改用 make up-lite 跳过 Prometheus / Jaeger）
make up

# 3. 建库授权 + 执行 5 个 schema 的数据库迁移 + 写入 3 个演示商户与平台子账户
make migrate
make seed

# 4. 构建全部 7 个二进制到 ./bin/（gateway/payment/account/recon/channel-mock/merchant-demo/paycli）
make build
```

`make seed` 会幂等写入以下 3 个演示商户与 `2 × 3 × 8` 个平台子账户：

| 商户号 | 所属分片 | `app_id` | 默认演示 `app_secret` | 费率 | 用途示例 |
|---|---:|---|---|---:|---|
| `M100001` | 分片 1 | `app_m100001` | `demo_secret_M100001_0123456789ab` | 0 bp | 演示收款、退款、转账付款方 |
| `M100002` | 分片 0 | `app_m100002` | `demo_secret_M100002_0123456789ab` | 60 bp (0.6%) | 与 `M100001` 做**跨分片 TCC 转账**、手续费分润演示 |
| `M100003` | 分片 1 | `app_m100003` | `demo_secret_M100003_0123456789ab` | 0 bp | 与 `M100001` 做**同分片 LOCAL 转账** |

### 4.3 第二步：启动 6 个业务服务

> 说明：`deploy/docker-compose.yml` 中的 `--profile apps` 仍为占位定义（服务地址默认为容器内 DNS `payment:8881`、`account:8882`、`recon:8883`、`kafka:9092`）。推荐直接静态编译并在 `pay-system_default` 网络中拉起 6 个轻量容器，无需修改 `/etc/hosts` 或 `deploy/.env`。

```bash
# 静态编译 6 个服务端二进制（含内置 timetzdata）
for app in gateway payment account recon channel-mock merchant-demo; do
  CGO_ENABLED=0 go build -tags timetzdata -o "bin/$app" "./cmd/$app"
done

# 启动 6 个业务服务（开启 MOCK_ALLOW_PARTIAL_BILL=true 以便演示当天即时对账）
docker rm -f account channel-mock payment recon gateway merchant-demo 2>/dev/null || true

docker run -d --name account --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=3 -p 127.0.0.1:8882:8882 -p 127.0.0.1:6062:6062 \
  -v "$PWD/bin/account:/app:ro" alpine:3.22.1 /app

docker run -d --name channel-mock --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=5 -e MOCK_ALLOW_PARTIAL_BILL=true -p 9080:9080 -p 127.0.0.1:6064:6064 \
  -v "$PWD/bin/channel-mock:/app:ro" alpine:3.22.1 /app

docker run -d --name payment --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=2 -p 127.0.0.1:8881:8881 -p 127.0.0.1:6061:6061 \
  -v "$PWD/bin/payment:/app:ro" alpine:3.22.1 /app

docker run -d --name recon --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=4 -p 127.0.0.1:8883:8883 -p 127.0.0.1:6063:6063 \
  -v "$PWD/bin/recon:/app:ro" alpine:3.22.1 /app

docker run -d --name gateway --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=1 -p 8080:8080 -p 127.0.0.1:8090:8090 -p 127.0.0.1:6060:6060 \
  -v "$PWD/bin/gateway:/app:ro" alpine:3.22.1 /app

docker run -d --name merchant-demo --network pay-system_default --env-file deploy/.env \
  -e WORKER_ID=6 -p 9100:9100 \
  -v "$PWD/bin/merchant-demo:/app:ro" alpine:3.22.1 /app

# 检查 5 个核心服务就绪探针（全部返回 200 即就绪）
for port in 6060 6061 6062 6063 6064; do
  printf ":%s -> HTTP %s\n" "$port" "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:${port}/readyz)"
done
```

### 4.4 第三步：用 `bin/paycli` 跑通支付、退款、转账、核对与对账

`bin/paycli` 会自动计算商户请求 HMAC-SHA256 签名并校验平台响应签名：

```bash
# 配置 M100001 演示商户凭据与管理 Token
export PAYCLI_GATEWAY_URL=http://127.0.0.1:8080
export PAYCLI_APP_ID=app_m100001
export PAYCLI_APP_SECRET=demo_secret_M100001_0123456789ab
export PAYCLI_ADMIN_TOKEN=dev-admin-token-not-for-production-00

# 1. 创建支付单（100.00 元 = 10000 分）并提取 pay_no
PAY_NO=$(./bin/paycli create \
  --out-trade-no DEMO_PAY_001 \
  --amount 10000 \
  --subject "demo order" \
  --notify-url "http://merchant-demo:9100/notify" | jq -r '.data.pay_no')
echo "PAY_NO=$PAY_NO"

# 2. 发起支付（渠道 mockpay 将在 200–2000ms 内自动完成并异步回调 + Kafka 入账）
./bin/paycli pay --pay-no "$PAY_NO" --channel mockpay

# 3. 等待约 3 秒后查询支付单状态与商户余额（应看到 status=SUCCESS, balance=10000）
sleep 3
./bin/paycli query --pay-no "$PAY_NO"
./bin/paycli balance

# 4. 发起部分退款（30.00 元 = 3000 分），同步冻结余额并提交渠道退款
./bin/paycli refund \
  --pay-no "$PAY_NO" \
  --out-refund-no DEMO_REF_001 \
  --amount 3000 \
  --reason "partial refund"
sleep 3
./bin/paycli query-refund --out-refund-no DEMO_REF_001
./bin/paycli balance

# 5. 同分片转账（M100001 -> M100003，均在分片 1，10.00 元 = 1000 分）
./bin/paycli transfer \
  --out-transfer-no DEMO_TRF_LOCAL_001 \
  --payee-merchant-id M100003 \
  --amount 1000 \
  --remark "local transfer"

# 6. 跨分片 TCC 转账（M100001 分片 1 -> M100002 分片 0，20.00 元 = 2000 分）
./bin/paycli transfer \
  --out-transfer-no DEMO_TRF_TCC_001 \
  --payee-merchant-id M100002 \
  --amount 2000 \
  --remark "cross-shard tcc"
./bin/paycli query-transfer --out-transfer-no DEMO_TRF_TCC_001
./bin/paycli balance

# 7. 管理端口（:8090）全量余额核对（含双分片在途守恒 = 0）与触发当天对账（diff_count = 0）
./bin/paycli --gateway http://127.0.0.1:8090 admin check --expect-quiescent
./bin/paycli --gateway http://127.0.0.1:8090 admin recon-run \
  --channel mockpay \
  --bill-date "$(TZ=Asia/Shanghai date +%Y-%m-%d)" \
  --operator demo \
  --force
```

- **链路追踪（Jaeger UI）**：访问 `http://127.0.0.1:16686`，可查看单笔跨分片转账从 `gateway` → `payment` → 双分片 `account` 的完整调用链与分阶段耗时属性。
- **监控指标（Prometheus）**：访问 `http://127.0.0.1:9090`，可查询 `pay_stage_duration_seconds`、`pay_rpc_duration_seconds`、`pay_ledger_post_duration_seconds` 等核心指标。

### 4.5 压测复现与研发验证入口

```bash
# 准备 100 个压测商户（M200000–M200099）并通过真实支付链路初始化余额
make seed-load
bash scripts/load-fund.sh

# 运行 k6 压测（示例：快速复现 S1/S2/S3/S6；直接执行 make load 则跑完整 S1–S7 的 1m+5m）
SCENARIOS="S1 S2 S3 S6" WARMUP_DURATION=15s STEADY_DURATION=45s ENV_FILE=deploy/.env bash test/load/run.sh

# 独立执行 7 项资金与状态一致性核验（单据凭证匹配、全量 CheckBalance、当天对账）
ENV_FILE=deploy/.env bash test/chaos/verify.sh

# 常规静态检查与测试
make lint
make test
make test-integration

# 清理演示容器与基础设施（加 V=1 同时删除数据卷）
docker rm -f account channel-mock payment recon gateway merchant-demo 2>/dev/null || true
make down
```

---

## 5. 目录结构

```text
pay-system/
├── cmd/                   # 9 个可执行入口（gateway/payment/account/recon/channel-mock/merchant-demo/paycli/seed/bootstrap）
├── service/
│   ├── gateway/           # Hertz 网关：验签、Nonce、限流、GW-08 凭证缓存、渠道回调、管理接口
│   ├── payment/           # 支付/退款/转账(TCC 协调者)、查单补偿、超时关单、恢复任务、通知、Outbox 定时任务
│   ├── account/           # 双分片连接池、复式记账、冻结/解冻/确认、同分片与 TCC 分支、Kafka 入账消费、余额核对
│   ├── channel_mock/      # 模拟渠道：受理、自动完成调度、异步回调、故障场景、账单生成与注入
│   └── recon/             # 外部对账、内部双分片对账、差错自动修复、定时调度
├── pkg/                   # 公共基础设施：money、idgen、errno、clock、config、dbx、logx、sign、secretbox、shard、outbox、mq、obs、server、fault、accountclient
├── internal/              # 内部工具包：bootstrap 建库授权、dbmigrate、dbschema 分片一致性校验、seed 种子写入、testkit 测试基座
├── idl/ & kitex_gen/      # Thrift IDL 定义（account/payment/recon）与 Kitex v0.16.3 生成代码
├── migrations/            # 5 个 MySQL schema 的版本化 Up/Down SQL 迁移
├── deploy/                # docker-compose.yml、Dockerfile、Kafka Topic 初始化、Prometheus 配置、迁移/种子脚本
├── scripts/               # 压测商户充值脚本（load-fund.sh）、分片表结构对比脚本等
├── test/
│   ├── load/              # k6 压测脚本（S1–S7）、调度脚本（run.sh）与直方图汇总（collect_metrics.py）
│   └── chaos/             # 资金与状态一致性核验脚本（verify.sh）及测试
└── docs/                  # 架构决策、需求规格、全局约定、接口、流程图、表结构、压测报告、面试笔记与逐功能点报告
```

---

## 6. 文档索引

| 文档 | 内容 |
|---|---|
| [docs/01-tech-decisions.md](docs/01-tech-decisions.md) | 技术选型、锁定版本与 23 项核心架构决策（D1–D23） |
| [docs/02-requirements.md](docs/02-requirements.md) | 需求规格说明书、12 条资金不变量、功能点总表与逐项验收标准 |
| [docs/03-conventions.md](docs/03-conventions.md) | 全局约定：单号前缀、金额/手续费、时间、错误码、三层幂等、配置项 |
| [docs/05-api.md](docs/05-api.md) | 对外商户接口、HMAC-SHA256 双向签名规范与测试向量、管理与模拟渠道接口 |
| [docs/06-flows.md](docs/06-flows.md) | 状态机、泳道图与控制流图（支付、退款、转账、补偿、对账） |
| [docs/database.md](docs/database.md) | 5 个 MySQL schema 完整表结构、约束与索引说明 |
| [docs/perf-report.md](docs/perf-report.md) | M6 基线压测（S1–S7）、6 条链路分阶段耗时、GW-08 单开关对比与四阶段干净库演进报告 |
| [docs/interview-notes.md](docs/interview-notes.md) | 逐功能点踩坑实录 + 12 个核心支付后端面试高频问题与代码/实测锚点 |
| [docs/reports/README.md](docs/reports/README.md) | 87 份逐功能点自包含技术报告索引 |

---

## 7. 已知限制与工程取舍

1. **管理接口简化鉴权**：管理端（`:8090`）默认仅绑定 `127.0.0.1` 依赖内网隔离，并采用静态 `X-Admin-Token` + 必填 `X-Admin-Operator` 审计日志，未实现 RBAC 与账号体系。
2. **本地无 TLS**：演示与压测环境使用明文 HTTP / Kitex TTHeader，生产部署应在前置 L7 网关终止 TLS 并为内网 RPC 启用 mTLS。
3. **单节点 Kafka**：本地 compose 使用单节点 KRaft Kafka（副本数 1、3 分区），生产环境需切换 3+ 节点集群与 `min.insync.replicas >= 2`。
4. **双账户分片默认共享 MySQL 实例**：逻辑上 `pay_account_0` 与 `pay_account_1` 使用独立连接池并受单事务单分片约束，但默认共处同一本地 MySQL 容器（如 §3.2 实测所揭示的单机并行拐点）；迁移到独立物理分库只需修改 `ACCOUNT_DB_DSN_0` 与 `ACCOUNT_DB_DSN_1`，无需改代码。
5. **商户缓存失效窗口**：开启 `GW_CREDENTIAL_CACHE_TTL=60s` 与 `MERCHANT_CONFIG_CACHE_TTL=60s` 后，商户停用（`DISABLED`）或密钥轮换最长延迟 60 秒在网关/业务侧生效；商户费率不进缓存，确保新费率按生效时间即时生效。
6. **M7/M8 范围取舍与后续演进方向**：当前已完整交付三条核心资金链路、内外对账、`GW-08` / `OPT-03` / `OPT-04` 四阶段干净库实测对比与全量核验；更高吞吐量级下的**批量记账合并提交（`OPT-02`）**、**平台账户缓冲入账（`OPT-05`）**、跨日账单挂账与人工调账、以及独立物理分库全开复测，已作为清晰定义的演进方向记录在 [docs/interview-notes.md](docs/interview-notes.md) 与 [docs/02-requirements.md](docs/02-requirements.md) 中。

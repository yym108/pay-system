# DOC-01 README 与面试材料

| 项 | 内容 |
|---|---|
| 功能点 | DOC-01（P0，第 8 周） |
| 所属链路 | 文档 / 交付 |
| 代码提交 | 待 lead 提交 |
| 分支 | 当前收尾分支（不修改 Go 源码） |
| 日期 | 2026-11-28 |
| 状态 | DONE |

## 一句话结论

完成了仓库根目录简历级 `README.md` 与 `docs/interview-notes.md` 12 个高频核心问题总览；所有 `Makefile` 目标、`bin/paycli` 子命令与参数、真实代码路径、演示商户凭据及四阶段干净库性能数据均已逐一对照源码与 `docs/perf-report.md` 核实，确保首次接触项目的读者能在 60 秒看懂系统并在 10 分钟内跑通全链路演示。

## 1. 背景

### 1.1 系统简介

> pay-system 是一个用 Go 编写的小型支付后端，模拟商户收款、退款、商户间转账三条资金链路，重点在数据一致性和性能。系统由 5 个部分组成：gateway（对外 HTTP 入口，负责签名校验和限流）、payment（支付单、退款单、转账单的状态管理和流程推进）、account（账户余额与记账，数据按商户分到 2 个数据库分片）、channel-mock（模拟微信、支付宝这类外部支付渠道）、recon（对账，核对系统内外数据是否一致）。服务之间用 Kitex RPC 同步调用，或通过 Kafka 消息异步通知；数据存在 MySQL 8.4，Redis 用于防重放。所有金额用整数“分”表示，所有记账只追加不修改。当前已完成：M1–M6 全部核心功能（三条资金链路、对账、可观测性、管理接口与 QA-02 基线压测）、M7 性能优化实测（GW-08、OPT-03、OPT-04 四阶段干净库对比），以及 M8 收尾文档（DOC-01）。

### 1.2 本功能点在系统中的位置

DOC-01 是项目对外展示与面试复盘的统一入口，不修改运行时 Go 代码，负责将分散在需求、架构决策、压测报告和 86 份功能点报告中的关键信息收拢为“首页 60 秒速览 + 10 分钟可复现演示 + 12 题面试问答锚点”。

### 1.3 为什么需要它

此前仓库根目录没有 `README.md`，`docs/interview-notes.md` 只有按开发顺序记录的碎片化踩坑笔记。初次浏览仓库的面试官或新接手工程师需要翻阅多份长文档才能了解架构拓扑、如何启动 6 个服务、演示商户凭据是什么以及四阶段性能优化取得了哪些量化收益。

## 2. 术语

| 术语 | 含义 |
|---|---|
| `paycli` | 项目自带的命令行客户端（`cmd/paycli`），自动计算商户请求 HMAC-SHA256 签名并校验平台响应签名，支持支付、退款、转账、查余额及管理端口核对/对账/重放命令。 |
| TCC（Try-Confirm-Cancel） | 跨分片转账采用的两阶段业务分布式事务协议：先 `Try`（付款方冻结、收款方预留），决议落盘后再执行 `Confirm` 或 `Cancel`。 |
| 在途守恒（`TRANSIT`） | 跨分片转账经平台在途账户 `TRANSIT` 过渡；没有进行中的跨分片转账时，两个分片全部 `TRANSIT` 子账户余额之和严格为 0。 |
| 干净库同口径对比 | 每个性能阶段压测前均执行 `down -v` 删除旧数据卷并重建库表与种子数据，消除脏库与缓冲池淘汰噪声后再对比 `Stage 0 → Stage 3`。 |

## 3. 技术讲解

### 3.1 要解决的问题

1. **首页可读性与信息密度**：60 秒内让后端面试官看懂技术栈、5 个核心服务边界、三条资金链路一致性保障与四阶段控制变量量化提升。
2. **命令与代码路径 100% 真实可运行**：逐项核实 `Makefile`、`deploy/docker-compose.yml`、`cmd/*/main.go`、`cmd/paycli/command.go` 与 `internal/seed/seed.go`，避免出现不存在的 flag、错误端口、错误主机名或过时路径。
3. **面试材料闭环**：保留 `docs/interview-notes.md` 既有逐功能点记录不删改，完整覆盖 `PROJECT_GOALS.md` §9 的 12 个高频问题，并为每一点绑定真实 Go 源码文件与实测数据。

### 3.2 方案

1. **核实源码与脚本基线**：
   - 核实 `cmd/paycli/command.go` 全部 12 条子命令与参数（如全局参数 `--gateway`/`--app-id`/`--app-secret`/`--admin-token` 须位于子命令前；`admin check` 参数为 `--expect-quiescent`；`admin recon-run` 参数为 `--channel`、`--bill-date`、`--operator`、`--force`）。
   - 核实 `internal/seed/seed.go` 生成的 3 个演示商户（`M100001` 分片 1、`M100002` 分片 0、`M100003` 分片 1，`app_id` 为 `app_m10000x`，密钥格式 `demo_secret_%s_0123456789ab`）。
   - 核实 `deploy/docker-compose.yml` 中 `--profile apps` 为占位容器且 RPC 地址指向容器内 DNS（`payment:8881`、`account:8882`、`recon:8883`、`kafka:9092`），因此在 `README.md` 中给出静态编译后接入 `pay-system_default` 网络的零 `/etc/hosts` 启动命令。
   - 核实全部核心代码文件名（如全量余额核对文件为 `service/account/biz/check.go`，跨分片取消决议状态拼写为 `CANCELLING`）。
2. **编写根目录 `README.md`**：包含 60 秒速览、Mermaid 系统架构图、三条资金链路与跨分片 TCC 时序图、6 条资金硬规则速览、四阶段干净库性能演进总表与 3 点洞察（严格引用 `docs/perf-report.md` §7）、10 分钟快速启动与 `paycli` 全链路演示、目录结构、文档索引及已知限制与工程取舍。
3. **扩展 `docs/interview-notes.md`**：在文末追加 `## 面试总览：12 个高频核心问题与代码/实测锚点`，逐条覆盖复式记账、三层幂等、锁选型、热点账户（子账户拆分 vs 缓冲入账）、批量记账、Outbox/TCC vs XA/Seata、TCC 异常与失败墓碑、单事务单分片与在途守恒、回调重复/丢失/乱序、分阶段耗时与四阶段证明、对账自动修复与跨日/人工调账、以及 Go 工程实战（`WithoutCancel`、`singleflight.DoChan`、信号量、优雅退出、`hmac.Equal` 与 `pprof`）。

### 3.3 为什么这样做

不涉及复杂技术路线选型（文档交付功能点）；关键取舍是把 `docs/interview-notes.md` 采用“保留历史踩坑记录 + 文末追加 12 题总览”的增量结构，既不丢失开发期一线排障细节，又提供面向面试官的结构化速查视图。

### 3.4 正确性

不涉及运行时资金逻辑与数据库变更（未修改任何 Go 源码）。文档中引用的全部命令、参数、代码路径、文件链接与性能数字均通过只读检索与源码核对验证无误。

### 3.5 性能

不涉及新增代码性能变更；`README.md` 与 `docs/interview-notes.md` 中引用的全部四阶段性能数字均严格来自 `docs/perf-report.md` §2、§6、§7 的真实压测记录（16 次场景 `0.00%` 错误率，`test/chaos/verify.sh` 全通过）。

## 4. 已完成内容

### 4.1 改动清单

| 文件 | 新增 / 修改 | 作用 |
|---|---|---|
| `README.md` | 新增 | 仓库首页：架构图、三条链路、四阶段性能演进、10 分钟快速启动与演示、目录与文档索引、已知限制 |
| `docs/interview-notes.md` | 修改 | 保留全部既有逐功能点记录，文末追加 12 个高频核心面试问题与代码/实测锚点 |
| `docs/02-requirements.md` | 修改 | §3 将 `DOC-01` 状态改为 `DONE`，§4 勾选验收项 |
| `docs/04-dev-plan.md` | 修改 | 勾选 M8 清单中的 `DOC-01` |
| `docs/reports/DOC-01-readme-interview.md` | 新增 | 本功能点报告 |
| `docs/reports/README.md` | 修改 | 登记 `DOC-01` 报告索引行 |

### 4.2 对外变化

| 类别 | 变化 |
|---|---|
| 接口 | 无 |
| 表结构 | 无 |
| 配置项 | 无 |
| 错误码 | 无 |
| 指标 / 故障点 | 无 |

### 4.3 验收对照

| 验收条目 | 验证方式 | 类型 | 结果 |
|---|---|---|---|
| 不熟悉项目的人按 README 能在 10 分钟内跑通演示 | 逐条核对 `Makefile`、`deploy/docker-compose.yml`、`cmd/paycli/command.go`、`internal/seed/seed.go` 与文档内相对链接及路径 | 静态核验 / 命令核对 | 通过 |

### 4.4 验证记录

| 命令 | 结果 |
|---|---|
| `gofmt -l .` | 未改 Go 源码，无输出（通过） |
| 路径与链接校验（脚本核验 `README.md` 与 `docs/interview-notes.md` 中所有相对文档链接与源码文件路径均存在） | 全部存在（通过） |
| `make lint` / `make test` / `make test-integration` / `make cover` | 本功能点仅修改 Markdown 文档，未改动任何 Go 代码，详见前序提交验证记录 |

### 4.5 同步的文档

- `docs/02-requirements.md`：§3 `DOC-01` 状态改为 `DONE`，§4 勾选验收条目。
- `docs/04-dev-plan.md`：勾选 M8 `DOC-01` 清单。
- `docs/reports/README.md`：登记 `DOC-01-readme-interview.md` 索引行。

## 5. 未完成与风险

- 仓库 `deploy/docker-compose.yml` 中的 `--profile apps` 仍为占位定义，因此 `README.md` 中的快速启动采用了静态编译 + `docker run --network pay-system_default` 的方式启动 6 个服务，后续若将应用容器正式接入 compose 可同步精简启动步骤。
- `OPT-02`（批量记账）、`QA-01`（故障演练全集）、`QA-03`（pprof 调优记录）等 M7/M8 精简项已在 `README.md` 与 `docs/interview-notes.md` 中如实标注当前状态与演进方案，不虚报已完成。

## 6. 如何复现

按照仓库根目录 `README.md` §4 的步骤依次执行 `cp deploy/.env.example deploy/.env`、`make up`、`make migrate`、`make seed`、`make build`，拉起 6 个服务并用 `bin/paycli` 跑通下单、发起支付、查余额、退款、同/跨分片转账、全量 `admin check --expect-quiescent` 与 `admin recon-run`。

## 延伸阅读

- `README.md`
- `docs/interview-notes.md`
- `docs/perf-report.md`
- `PROJECT_GOALS.md` §9

## 修订记录

| 日期 | 提交 | 修订内容 |
|---|---|---|
| 2026-11-28 | 待 lead 提交 | 初版报告 |

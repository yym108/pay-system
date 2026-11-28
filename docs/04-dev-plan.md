# 开发计划

> 最后更新：2026-10-27
> 周期 8 周。功能点的规则与验收见 `docs/02-requirements.md`（下称“需求”），本文只安排顺序和跟踪进度。
> 进度以需求 §3 功能点总表的“状态”列为准，本文的勾选只用于周内跟踪。
> 2026-10-12：按需求 v3.0 重排，重心放在支付、退款、转账三条链路的一致性与性能对比；对账、通知、网关、运维按简化范围安排。
> 2026-10-27：按需求 §8.2 文档审查第 2 阶段调整：新增 BASE-15 故障注入点（第 3 周）、GW-09 退款与转账路由（第 4 周，GW-02 只留支付与余额）、QA-05 优化后复测（第 7 周，QA-02 只做第 6 周基线）；各周顺序按需求 §3 的新依赖重排。

## 1. 工作方式

按需求 §0.2 推进：一次一个功能点，依赖完成才开始；确认规则 → 写测试 → 实现 → 验证 → 更新状态。完成定义见需求 §0.3，具体编码流程见 `.opencode/skills/pay-feature-dev/SKILL.md`（`/feature <功能点编号>` 启动）。

补充约定：

- 重要取舍记入 `docs/01-tech-decisions.md`；规则变化先改需求文档并在需求 §8.2 记录。
- 面试素材（踩坑、数据、取舍）随手记入 `docs/interview-notes.md`。
- 每个功能点提交后出具报告到 `docs/reports/`（需求 §0.2 第 6 条）。
- 每周最后半天留给回归：`make lint test test-integration`，并检查本周功能点的验收是否都有测试。
- 性能优化项从第一天起保留开关（需求 §4.12）：先写基线实现，优化只在开关打开时生效，方便第 6–7 周做前后对比。

## 2. 周计划

每周按列出的顺序推进，同一行内的功能点可以并行。

### 第 1 周（M1）：工程骨架、分片与记账核心

- [x] BASE-01 工程骨架
- [x] BASE-02 本地环境（基础设施与 kafka-init；应用容器仍是 profile `apps` 占位，等 OPS-01；migrate/seed 已由 BASE-03 换成实际命令，用 `make migrate`、`make seed` 单独执行，不随 `make up` 启动）
- [x] BASE-03 迁移与种子（两个账户分片、平台子账户、3 个演示商户）
- [x] BASE-04 金额
- [x] BASE-05 ID
- [x] BASE-06 错误码
- [x] BASE-07 时钟
- [x] BASE-09 配置
- [x] BASE-10 日志
- [x] BASE-08 数据库访问
- [x] BASE-11 集成测试基座
- [x] BASE-12 IDL 与代码生成
- [x] ACC-13 分片路由
- [x] ACC-01 开户
- [x] ACC-02 账户查询
- [x] ACC-03 通用记账

交付：`make up && make migrate && make test-integration` 跑通；两个分片表结构一致；ACC-03 并发扣款用例通过（A2 的主体）。

### 第 2 周（M2）：冻结、转账分支与核对

- [x] ACC-04 冻结
- [x] ACC-05 解冻（空回滚、防悬挂）
- [x] ACC-06 确认扣款（REFUND、TRANSFER 两种贷方）
- [x] ACC-07 同分片转账（失败墓碑）
- [x] ACC-14 收款方分支（Try / Confirm / Cancel）
- [x] ACC-10 余额核对（分片 + 在途守恒；之后所有资金类测试结束时调用）
- [x] ACC-11 account RPC 服务

交付：A2 全部用例通过；ACC-14 的 Try / Cancel 并发用例通过；`service/account` 覆盖率 ≥ 70%。

### 第 3 周（M3）：支付主链路与模拟渠道

- [x] BASE-13 签名库（`docs/05-api.md` §3.7 测试向量）
- [x] BASE-14 密钥加密
- [x] BASE-15 故障注入点（`pkg/fault`；PAY-03、GW-06 及之后带故障点的功能点依赖它）
- [x] CH-01 渠道受理
- [x] CH-02 渠道查单
- [x] CH-03 渠道关单
- [x] CH-05 回调
- [x] CH-06 的 FAIL、DROP_NOTIFY、DUP_NOTIFY、NEVER_FINISH
- [x] PAY-01 商户与密钥（含配置缓存开关）
- [x] PAY-02 创建支付单
- [x] PAY-03 发起支付
- [x] PAY-10 商户费率变更与订单手续费核对
- [x] MQ-01 outbox 写入
- [x] PAY-04 支付结果推进
- [x] PAY-06 商户关单
- [x] PAY-08 查询
- [x] OPS-01 健康检查与优雅退出
- [x] OPS-05 管理端口
- [x] TL-01 paycli（假服务端验收，GW-01 依赖它）
- [x] GW-01 网关骨架
- [x] GW-03 商户验签
- [x] GW-02 支付与余额路由
- [x] GW-06 渠道回调入口

交付：`paycli create → pay → query`，订单最终 SUCCESS，`channel_txn` 与订单一致，outbox 有 1 条事件；A3 订单层用例通过。

本周功能点最多，落后时 OPS-05 和 GW-03 可顺延到第 4 周前两天；GW-02 依赖 GW-03，随之顺延。

### 第 4 周（M4）：补偿、退款与转账

- [x] CH-06 其余场景：SLOW、ACCEPT_TIMEOUT（CLOSE_RACE 已由 CH-03 完成；BILL_MISSING、BILL_AMOUNT_DIFF 的账单表现在第 6 周 CH-08 验收）；CH-04 渠道退款
- [x] REF-01 创建退款 → REF-02 冻结与提交 → REF-03 结果推进 → REF-04 卡单恢复；REF-05 查询
- [x] PAY-05 查单补偿（依赖 CH-06、REF-03）、PAY-07 超时关单
- [x] TRF-01 创建转账单 → TRF-02 同分片执行 → TRF-03 跨分片 TCC → TRF-04 恢复任务；TRF-05 查询
- [x] GW-09 退款与转账路由（含 paycli 经网关跑通完整流程）

交付：A4；退款与转账主链路跑通（入账消费在第 5 周接入，本周退款测试中用直接调用 account biz 层代替消费）；TRF-03 跨分片并发用例通过（A11 主体）；`service/payment` 覆盖率 ≥ 70%。

本周是三条链路的核心周。落后时 TRF-04 的故障点用例（C9–C11）移到第 7 周和 QA-01 一起做，TRF-04 本身不顺延。

### 第 5 周（M5）：最终一致性、通知、网关安全、埋点

- [x] MQ-03 Kafka 框架 → MQ-02 投递器 → MQ-04 account 消费（逐条模式）→ MQ-05 死信与重放
- [x] NTF-01 通知记录（含转账事件）、TL-02 merchant-demo → NTF-02 固定间隔重试
- [x] GW-04 时间窗口与 nonce、GW-05 商户限流（进程内）
- [x] OPS-02 链路追踪、OPS-03 指标 → OPT-01 分阶段耗时埋点

交付：A3 完整（订单层 + 账务层）、A7；一次跨分片转账在 Jaeger 中可见全部阶段；`pkg/outbox`、`pkg/dbx` 覆盖率 ≥ 70%。

### 第 6 周（M6）：简化对账与压测基线

- [x] CH-07 全局故障配置（压测延迟）
- [x] CH-08 账单下载
- [x] CH-09 账单注入
- [x] REC-01 批次与调度
- [x] REC-02 下载与导入 → REC-03 外部比对（按单号）
- [x] REC-05 内部对账（支付、退款、转账）
- [x] PAY-09 立即同步渠道状态
- [x] REC-06 自动处理
- [x] REC-08 报告
- [x] GW-07 管理接口（重放、核对、触发对账）
- [x] QA-02 基线压测与报告：`make seed-load`、k6 场景 S1–S7、全部优化开关关闭跑基线，导出分阶段耗时；交付 `test/chaos/verify.sh`

交付：A6；`docs/perf-report.md` 基线部分（6 条链路的分阶段耗时表），据此确定第 7 周的优化顺序。

### 第 7 周（M7）：性能优化对比、演练、调优

- [ ] OPT-02 批量记账合并提交（C12）
- [x] OPT-03 子账户拆分对比（1 vs 8；逐条模式干净库同口径对比已记入 `docs/perf-report.md` §7，8 + 批量组合待 OPT-02 后在 QA-05 补充）
- [x] OPT-04 链路延迟优化（精简范围：GW-08 凭证缓存 + `MERCHANT_CONFIG_CACHE_TTL` + `TRANSFER_PARALLEL_BRANCH` 并行分支，覆盖支付/退款/转账三条链路，实测与单机 MySQL 拐点分析见 `docs/perf-report.md` §6–§7）
  - [x] GW-08 商户密钥缓存（`GW_CREDENTIAL_CACHE_TTL`，单变量与四阶段干净库对比已记入 `docs/perf-report.md` §6–§7）
- [ ] QA-05 优化后复测：逐项打开开关重跑，最后全开跑 S7
- [ ] QA-01 故障演练（C1–C13 与优雅退出演练；故障点已由 BASE-15 提供）→ QA-03 pprof 调优记录

交付：A5、A8、A9、A11、A12。

### 第 8 周（M8）：验收与收尾

- [ ] MQ-06 outbox 清理（P1）、TL-03 演示脚本（P1）、TL-04 OpenAPI（P1）、ACC-08 冲正（P1）
- [ ] OPT-05 缓冲入账（P2，仅在 P0、P1 全部完成且 OPT-03 后行锁仍是瓶颈时）
- [ ] QA-04 验收运行（A1、A10 及 A1–A12 复核）
- [x] DOC-01 README 与面试材料（已交付根目录 `README.md`、`docs/interview-notes.md` 12 题面试总览与本功能点报告）

## 3. 风险与应对

| 风险 | 影响 | 应对 |
|---|---|---|
| Go 1.27 与 CloudWeGo 依赖兼容 | 运行时告警或性能回退 | 已验证 sonic v1.15.4 正常；如出现新问题，降级到 Go 1.26.9（镜像 `golang:1.26.9` 可用） |
| 第 3、4 周功能点过多 | 后续周连锁延期 | 按各周说明顺延 OPS-05、GW-03、C9–C11 用例；不压缩测试 |
| 进度落后 | 验收项无法完成 | 削减顺序：P2 → P1（TL-04、ACC-08 优先削减）→ OPT-04 中收益最小的候选项；三条链路的 P0 和 A1–A12 不削减 |
| 本机压测资源有限，优化效果被噪声淹没 | 前后对比不可信 | 同一场景至少跑 3 次取中位数；记录机器负载；对比时只切换一个开关 |
| 两个分片在同一 MySQL 实例 | 跨分片故障不够真实 | 用进程崩溃和 RPC 超时注入（C9–C13）；README 说明换成两个实例只需改 DSN |
| 本机 Docker 内存不足 | compose 启动失败或压测失真 | Kafka 堆 512MB、MySQL `innodb_buffer_pool_size=256M`；`make up-lite` 不启动可观测组件 |
| hertz-contrib OTel 中间件过旧 | 链路断开 | 自写 Hertz tracing 中间件 |
| testcontainers 启动慢 | 测试反馈慢 | 本地复用 `TEST_MYSQL_DSN`，每个测试包独立 schema |

## 4. 新会话接手清单

1. 读仓库根目录的 `AGENTS.md`，了解角色分工、提交规则和资金硬规则。新机器上的工具版本见 `docs/01-tech-decisions.md` §2。远端仓库为 `git@github.com:yym108/pay-system.git`。
2. 在需求 §3 功能点总表中按里程碑顺序找下一个功能点：状态为 `TODO` 或 `DOING`，且“依赖”列全部为 `DONE`（需求 §0.2 第 1 条）。
3. 用 `/feature <功能点编号>` 启动，按 `.opencode/skills/pay-feature-dev/SKILL.md` 的流程推进。

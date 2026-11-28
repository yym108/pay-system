# 功能点报告索引

每个功能点的代码提交后出具一份报告，讲解技术原理和已完成内容，不需要先读其他文档。格式见 `.opencode/skills/pay-feature-dev/report-template.md`。

| 功能点 | 名称 | 所属链路 | 代码提交 | 日期 | 报告 |
|---|---|---|---|---|---|
| BASE-01 | 工程骨架与构建 | 基础设施 | `85f103d` | 2026-10-13 | [BASE-01-skeleton.md](BASE-01-skeleton.md) |
| BASE-02 | 本地环境编排 | 基础设施 | `df47a17` | 2026-10-14 | [BASE-02-local-env.md](BASE-02-local-env.md) |
| BASE-03 | 数据库迁移与种子数据 | 基础设施 | `28061d8` | 2026-10-14 | [BASE-03-migrate-seed.md](BASE-03-migrate-seed.md) |
| BASE-04 | 金额工具 | 基础设施 | `5df4729` | 2026-10-14 | [BASE-04-money.md](BASE-04-money.md) |
| BASE-05 | ID 生成 | 基础设施 | `795cc26` | 2026-10-14 | [BASE-05-idgen.md](BASE-05-idgen.md) |
| BASE-06 | 错误码 | 基础设施 | `d81c442` | 2026-10-15 | [BASE-06-errno.md](BASE-06-errno.md) |
| BASE-07 | 时钟 | 基础设施 | `15e2022` | 2026-10-15 | [BASE-07-clock.md](BASE-07-clock.md) |
| BASE-09 | 配置 | 基础设施 | `cb968f5` | 2026-10-15 | [BASE-09-config.md](BASE-09-config.md) |
| BASE-10 | 日志与脱敏 | 基础设施 | `5d83baf` | 2026-10-15 | [BASE-10-logx.md](BASE-10-logx.md) |
| BASE-08 | 数据库访问与事务 | 基础设施 | `f535462` | 2026-10-15 | [BASE-08-dbx.md](BASE-08-dbx.md) |
| BASE-11 | 集成测试基座 | 基础设施 | `2abe147` | 2026-10-15 | [BASE-11-integration.md](BASE-11-integration.md) |
| BASE-12 | IDL 与代码生成 | 基础设施 | `6763c71` | 2026-10-15 | [BASE-12-idl.md](BASE-12-idl.md) |
| ACC-13 | 账户分片路由 | 基础设施 | `a8be4d2` | 2026-10-15 | [ACC-13-shard.md](ACC-13-shard.md) |
| ACC-01 | 开户 | 基础设施 | `1b2a54b` | 2026-10-15 | [ACC-01-open-account.md](ACC-01-open-account.md) |
| ACC-02 | 账户查询 | 基础设施 | `b72e591` | 2026-10-15 | [ACC-02-get-account.md](ACC-02-get-account.md) |
| ACC-03 | 通用记账 | 基础设施 | `31fff62` | 2026-10-15 | [ACC-03-ledger-post.md](ACC-03-ledger-post.md) |
| PAY-10 | 商户费率变更与订单手续费核对 | 支付 | `9587a08` | 2026-10-19 | [PAY-10-fee-rate.md](PAY-10-fee-rate.md) |
| ACC-04 | 冻结 | 基础设施 | `747a27a` | 2026-10-20 | [ACC-04-freeze.md](ACC-04-freeze.md) |
| ACC-05 | 解冻 | 基础设施 | `1db50ae` | 2026-10-20 | [ACC-05-release.md](ACC-05-release.md) |
| ACC-06 | 确认扣款 | 基础设施 | `0608708` | 2026-10-20 | [ACC-06-confirm.md](ACC-06-confirm.md) |
| ACC-07 | 同分片转账 | 基础设施 | `7138c9f` | 2026-10-21 | [ACC-07-transfer-local.md](ACC-07-transfer-local.md) |
| ACC-14 | 收款方转账分支 | 基础设施 | `3cfa46b` | 2026-10-21 | [ACC-14-transfer-in.md](ACC-14-transfer-in.md) |
| ACC-10 | 余额核对 | 基础设施 | `db8c0db` | 2026-10-21 | [ACC-10-check-balance.md](ACC-10-check-balance.md) |
| ACC-11 | account RPC 服务 | 基础设施 | `5c7e33a` | 2026-10-22 | [ACC-11-account-rpc.md](ACC-11-account-rpc.md) |
| BASE-13 | 签名库 | 基础设施 | `46e1cc4` | 2026-10-23 | [BASE-13-sign.md](BASE-13-sign.md) |
| BASE-14 | 密钥加密 | 基础设施 | `20a5de7` | 2026-10-23 | [BASE-14-secretbox.md](BASE-14-secretbox.md) |
| CH-01 | 渠道支付受理与自动完成 | 支付 | `a3433af` | 2026-10-23 | [CH-01-mock-pay.md](CH-01-mock-pay.md) |
| CH-02 | 渠道查单 | 支付 | `6eec88d` | 2026-10-26 | [CH-02-query.md](CH-02-query.md) |
| CH-03 | 渠道关单 | 支付 | `ffbecce` | 2026-10-26 | [CH-03-close.md](CH-03-close.md) |
| CH-05 | 渠道异步回调 | 支付 | `9ef8bff` | 2026-10-26 | [CH-05-notify.md](CH-05-notify.md) |
| CH-06 | 确定性故障场景 | 支付 | `1245a2f` | 2026-11-02 | [CH-06-scenarios.md](CH-06-scenarios.md) |
| PAY-01 | 商户与密钥 | 支付 | `8a0cf99` | 2026-10-27 | [PAY-01-merchant-credential.md](PAY-01-merchant-credential.md) |
| BASE-15 | 故障注入点 | 基础设施 | `9de0678` | 2026-10-28 | [BASE-15-fault.md](BASE-15-fault.md) |
| PAY-02 | 创建支付单 | 支付 | `8934e12` | 2026-10-28 | [PAY-02-create.md](PAY-02-create.md) |
| PAY-03 | 发起支付 | 支付 | `7a5e19f` | 2026-10-28 | [PAY-03-pay.md](PAY-03-pay.md) |
| MQ-01 | outbox 写入 | 支付 | `917c870` | 2026-11-01 | [MQ-01-outbox.md](MQ-01-outbox.md) |
| PAY-04 | 支付结果推进 | 支付 | `d0f4fe9` | 2026-11-01 | [PAY-04-apply-result.md](PAY-04-apply-result.md) |
| PAY-06 | 商户关单 | 支付 | `24b55db` | 2026-11-01 | [PAY-06-close.md](PAY-06-close.md) |
| PAY-08 | 支付单查询 | 支付 | `ddfe22c` | 2026-11-01 | [PAY-08-query.md](PAY-08-query.md) |
| OPS-01 | 健康检查与优雅退出 | 基础设施 | `7f9b2f6` | 2026-11-01 | [OPS-01-health.md](OPS-01-health.md) |
| OPS-05 | pprof 与管理端口 | 基础设施 | `40792e8` | 2026-11-01 | [OPS-05-pprof.md](OPS-05-pprof.md) |
| TL-01 | paycli | 基础设施 | `0f18bd6` | 2026-11-01 | [TL-01-paycli.md](TL-01-paycli.md) |
| GW-01 | 网关骨架 | 基础设施 | `97b776d` | 2026-11-01 | [GW-01-gateway-skeleton.md](GW-01-gateway-skeleton.md) |
| GW-03 | 商户验签 | 基础设施 | `86379b2` | 2026-11-01 | [GW-03-merchant-sign.md](GW-03-merchant-sign.md) |
| GW-02 | 支付与余额路由 | 基础设施 | `5103705` | 2026-11-01 | [GW-02-payment-routes.md](GW-02-payment-routes.md) |
| GW-06 | 渠道回调入口 | 基础设施 | `34671d0` | 2026-11-02 | [GW-06-channel-callback.md](GW-06-channel-callback.md) |
| GW-09 | 退款与转账路由 | 基础设施 | `1dbe5b0` | 2026-11-08 | [GW-09-merchant-routes.md](GW-09-merchant-routes.md) |
| CH-04 | 渠道退款 | 支付 | `6d6f00b` | 2026-11-03 | [CH-04-refund.md](CH-04-refund.md) |
| REF-01 | 创建退款与额度占用 | 退款 | `e920750` | 2026-11-03 | [REF-01-create-refund.md](REF-01-create-refund.md) |
| REF-02 | 退款冻结与渠道提交 | 退款 | `d9c6b6f` | 2026-11-04 | [REF-02-freeze-submit.md](REF-02-freeze-submit.md) |
| REF-03 | 退款结果推进 | 退款 | `cb5f6e7` | 2026-11-05 | [REF-03-refund-result.md](REF-03-refund-result.md) |
| REF-05 | 退款查询 | 退款 | `83b08fe` | 2026-11-06 | [REF-05-query-refund.md](REF-05-query-refund.md) |
| PAY-05 | 查单补偿 | 支付 | `70319ba` | 2026-11-06 | [PAY-05-query-compensate.md](PAY-05-query-compensate.md) |
| TRF-01 | 创建转账单 | 转账 | `9f69152` | 2026-11-06 | [TRF-01-create-transfer.md](TRF-01-create-transfer.md) |
| TRF-02 | 同分片转账执行 | 转账 | `e09ee63` | 2026-11-06 | [TRF-02-transfer-local.md](TRF-02-transfer-local.md) |
| TRF-03 | 跨分片转账 TCC 协调 | 转账 | `4ab4300` | 2026-11-08 | [TRF-03-transfer-tcc.md](TRF-03-transfer-tcc.md) |
| TRF-04 | 转账恢复任务 | 转账 | `5930324` | 2026-11-08 | [TRF-04-transfer-recover.md](TRF-04-transfer-recover.md) |
| TRF-05 | 转账查询 | 转账 | `7b0d9e2` | 2026-11-06 | [TRF-05-query-transfer.md](TRF-05-query-transfer.md) |
| REF-04 | 退款卡单恢复 | 退款 | `48289b7` | 2026-11-06 | [REF-04-refund-recover.md](REF-04-refund-recover.md) |
| PAY-07 | 超时关单 | 支付 | `ea9733e` | 2026-11-06 | [PAY-07-timeout-close.md](PAY-07-timeout-close.md) |
| MQ-03 | Kafka 生产与消费框架 | 基础设施 | `4a24c7b` | 2026-11-10 | [MQ-03-kafka-framework.md](MQ-03-kafka-framework.md) |
| MQ-02 | outbox 投递器 | 基础设施 | `3df960e` | 2026-11-10 | [MQ-02-outbox-dispatcher.md](MQ-02-outbox-dispatcher.md) |
| MQ-04 | account 事件消费 | 基础设施 | `abc7149` | 2026-11-10 | [MQ-04-account-consume.md](MQ-04-account-consume.md) |
| MQ-05 | 死信与事件重放 | 基础设施 | `d5a2d67` | 2026-11-10 | [MQ-05-replay.md](MQ-05-replay.md) |
| NTF-01 | 通知记录生成 | 支付 | `7676d8f` | 2026-11-10 | [NTF-01-notify-record.md](NTF-01-notify-record.md) |
| TL-02 | 商户演示接收通知 | 基础设施 | `4e0e481` | 2026-11-11 | [TL-02-merchant-demo.md](TL-02-merchant-demo.md) |
| NTF-02 | 通知发送与固定间隔重试 | 支付 | `81d2262` | 2026-11-11 | [NTF-02-notify-send.md](NTF-02-notify-send.md) |
| GW-04 | 时间窗口与 nonce 防重放 | 基础设施 | `70ae1da` | 2026-11-11 | [GW-04-timestamp-nonce.md](GW-04-timestamp-nonce.md) |
| GW-05 | 商户限流（进程内） | 基础设施 | `c00ea8e` | 2026-11-11 | [GW-05-rate-limit.md](GW-05-rate-limit.md) |
| OPS-02 | 链路追踪 | 基础设施 | `b900c82` | 2026-11-11 | [OPS-02-tracing.md](OPS-02-tracing.md) |
| OPS-03 | 业务与运行指标 | 基础设施 | `e391bd8` | 2026-11-11 | [OPS-03-metrics.md](OPS-03-metrics.md) |
| OPT-01 | 分阶段耗时埋点 | 性能 | `a8bf9b8` | 2026-11-11 | [OPT-01-stage-timing.md](OPT-01-stage-timing.md) |
| CH-07 | 全局故障配置 | 支付 | `e23311f` | 2026-11-14 | [CH-07-global-fault-config.md](CH-07-global-fault-config.md) |
| CH-08 | 账单下载 | 支付 | `26a725a` | 2026-11-15 | [CH-08-bill-download.md](CH-08-bill-download.md) |
| CH-09 | 账单注入 | 支付 | `721b4d6` | 2026-11-15 | [CH-09-bill-inject.md](CH-09-bill-inject.md) |
| REC-01 | 对账批次与调度 | 对账 | `5b71f72` | 2026-11-16 | [REC-01-recon-batch.md](REC-01-recon-batch.md) |
| REC-02 | 账单下载与导入 | 对账 | `87dbe01` | 2026-11-16 | [REC-02-bill-import.md](REC-02-bill-import.md) |
| REC-03 | 外部对账比对（按单号） | 对账 | `9c0d738` | 2026-11-16 | [REC-03-external-reconcile.md](REC-03-external-reconcile.md) |
| REC-05 | 内部对账（支付、退款、转账） | 对账 | `2b1c0e5` | 2026-11-16 | [REC-05-internal-reconcile.md](REC-05-internal-reconcile.md) |
| PAY-09 | 立即同步渠道状态 | 支付 | `2ce98f2` | 2026-11-16 | [PAY-09-sync-channel.md](PAY-09-sync-channel.md) |
| REC-06 | 差错自动处理 | 对账 | `9bb68ab` | 2026-11-16 | [REC-06-auto-handle.md](REC-06-auto-handle.md) |
| REC-08 | 对账报告 | 对账 | `8565580` | 2026-11-16 | [REC-08-recon-report.md](REC-08-recon-report.md) |
| GW-07 | 管理接口（重放、核对、触发对账） | 基础设施 | `a04acff` | 2026-11-16 | [GW-07-admin-api.md](GW-07-admin-api.md) |
| GW-08 | 商户密钥缓存 | 性能 | `ff476c5` | 2026-11-27 | [GW-08-credential-cache.md](GW-08-credential-cache.md) |
| OPT-03 | 热点平台账户子账户拆分 | 性能 | `a8be4d2` 等（见报告） | 2026-11-27 | [OPT-03-sub-accounts.md](OPT-03-sub-accounts.md) |
| OPT-04 | 链路延迟优化 | 性能 | `ff476c5` / `8a0cf99` / `4ab4300` | 2026-11-27 | [OPT-04-parallel-tcc.md](OPT-04-parallel-tcc.md) |
| DOC-01 | README 与面试材料 | 文档 / 交付 | 待 lead 提交 | 2026-11-28 | [DOC-01-readme-interview.md](DOC-01-readme-interview.md) |

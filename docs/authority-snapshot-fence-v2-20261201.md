# Authority snapshot fence metadata v2（2026-12-01）

本步闭合了一个实际迁移阻塞：已提交的 replicated migration fence 可以随 Authority snapshot 搬运，恢复时不会因 snapshot 丢掉 source 的停止状态。

`CPFSAIM1` 无 fence 的既有 payload 继续使用 v1 字节格式；带 fence 的 payload 使用 v2。`CPFSAUS1` 无 fence 的既有 payload 继续使用 v2；带 fence 的 payload 使用 v3。解码器保留 v1/v2 读取路径，并拒绝把 fence 字段塞进旧版本或把新版本伪装成无 fence payload。新 metadata 包含：

- 完整 `MigrationFence`，其 source cluster/node/incarnation/epoch/last/committed/applied/head hash 必须与 snapshot image cut 完全相同；
- durable migration control marker 的 engine、operation、migration ID、Raft index/term、fence digest 和 command payload digest；
- control engine 记录产生 fence 的 source consensus engine；它必须是可识别的版本化 engine，digest、格式、版本、canonical identity 和十六进制字段都经过严格校验。恢复到 target 时，fence destination engine 必须匹配本地 engine。

fenced 的 `CreateHashiCorpSnapshot` 和 `CreateLocalSnapshot` 仍要求底层 engine 是 leader、ready，并执行原有 ReadBarrier/VerifyLeader；只放宽了 Authority 因本地 active term 已退休而提前返回 `ErrNotLeader` 的路径，没有绕过多数派或确认边界。capture 从 durable control bucket 读取 marker，缺失或漂移即失败。

HashiCorp restore 在恢复 application cut、Raft FSM watermark、fence bucket 和 control marker 的同一个 bbolt 事务中发布状态；weighted restore 在 native participant 完成后持久化同一 fence，并在检查阶段拒绝本地已有不同 fence。恢复后 runtime 仍保持 fenced，必须经过 consensus `ClearMigrationFence` 才能重新激活。

验证覆盖：旧 weighted/neutral golden 字节回归、fence metadata round-trip、CPFSAUS1 v3、HashiCorp fenced snapshot 真实创建、HashiCorp FSM capture/restore 的 durable fence，以及 authority 全包测试。该步没有实现混合版本 voter capability gate，也没有扩展同机进程测试为跨物理机或掉电证据。

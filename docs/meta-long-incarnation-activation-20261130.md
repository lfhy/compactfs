# Meta 长 Incarnation 激活故障修复（2026-11-30）

合法配置中的 opaque Incarnation 没有 512 字节上限；旧 Meta 将它拼进 `Meta activation generation ...`，传给限制为 512 字节的 writerlease fence reason。716 字节的合法 generation 因此在进入 Authority.Transact 前被拒绝：Authority 已 Active，Files 却始终不发布。错误分支跳过循环底部 ticker，形成快速失败重试；本步没有测 CPU，也没有声称发生持久日志写入风暴。

[`cmd/server/meta_raft.go`](../cmd/server/meta_raft.go) 只将审计 reason 改为有界 `Meta activation term=%d activation=%d`。两个 uint64 的十进制长度有界；完整 Incarnation 仍保留在 Authority identity 和每条 journal entry 中。reason 不用于认证、generation 比较或共识去重。配置兼容、分布式 FenceAll、fresh quorum gate、native admission、Sync 和 RF3 均沿用原路径；无新接口、CLI、TOML、卷格式或依赖。

[`meta_long_incarnation_test.go`](../cmd/server/meta_long_incarnation_test.go) 运行实际 MetaServer.Run、一个 weighted voter、三个 Data service 和动态端口 Gateway，在同一个 Go 测试进程内使用实际 HTTP/RPC。验证 716 字节配置合法、Authority 身份精确、Files ready、认证 SDK create/write/backend Sync/close，以及重新打开后的 176,000 字节完整读回。停止并 join 所有服务后只读检查原 Authority DB：所有 entry 保留完整 generation，恰好一个 activation fence 且 reason 精确匹配 term/activation。它不是三 Meta 独立进程或跨物理机测试。

## 实测

原始隔离目录 `/srv/compactfs-xfs/disk4/cpfs-meta-long-incarnation-20261130.UoVMmB`。相同新测试配旧生产源码真实退出 1：8 秒后 Files 未 ready，Authority Active=true；没有额外 cleanup 失败。修复后定向 normal/race、完整 cmd/server normal/race 均退出 0，原包测试耗时分别为 1.283、2.471、32.109、39.857 秒。命令/环境/源码/日志 SHA256 在 `correctness-receipt.json`；冻结 patch SHA256 `cc030d1d4bbd977715a141a965bb82e283991b76563cd073eacb96093d4e7942`，主树按原 patch 集成，独立只读审核无 blocker。

主树集成基于已提交 Auth 权限修复 `2ceb0318`，完整 QA 记录在该隔离目录的 `main-integration/qa-results.json`。定向回归、cmd/server normal/race、全仓测试、vet、纯 Go trimpath 构建全部实际退出 0；检查 gofmt/空白/新增本地链接。receipt SHA256 为 `b4bdd6381c382491969a2534c7bf27df67e1b69ef208e5b424bfc4e3964ba378`；完整源码与 ELF SHA256 另存 `source-and-elf.json`。正常检查均 CGO_ENABLED=0/GOWORK=off，race 使用 CGO_ENABLED=1。

所有运行数据与 TMPDIR 仅在 disk4 隔离目录，不触碰 /data1 或用户服务。此步消除一个合法配置的启动故障；没有新的吞吐收益、跨物理机或掉电资格。约 20× old/current 写差距、当前正式对比、HashiCorp WAL/native 迁移和 operator drain/fence 仍 OPEN。

# 持久 Writer Lease 与元数据提交 Fence 验证

本次改动把远端 direct 写计划的所有权从进程内 plan 期限提升为 Meta 共识日志中的持久 writer lease。Lease 与 namespace、placement 进入同一个加权 Raft Authority，但使用独立 domain `writer-lease`。Acquire、Renew、Release、Revoke、FenceAll 和 Validate 都是有版本的事件；不同窗口可并行，Exclusive 范围与同 inode 任意窗口冲突。

## 线性化边界

`direct.commit` 仍通过 `core.File.CommitExternal*Admitted` 提交。`replica.Engine.Update` 在 `Authority.Transact` 的 prepare 内、`ReadBarrier` 之后执行 `meta.CommitAdmission`；admission 只在 RAM 中读取已应用的 lease 状态，不递归取得 Authority gate。随后同一 prepare 生成 namespace 事务。因此撤销/换代先成功时旧 writer 无法发布映射；旧 writer 的事务先进入提交时，撤销必须等待该事务完成。follower 的 `Apply` 只重放确定性 namespace 事务，不读取本地墙钟或重新验证 lease。

新 Meta term 激活时，在开放 namespace/file 服务之前持久执行 `FenceAll`，推进 generation 并清空所有旧 token。严格文件服务必须配置 lease manager；`ServerConfig.RequireDurableLeases` 缺少 manager 时拒绝启动，带 admission 的写入缺 durable token 时 fail closed。

## 恢复

`writer-lease` 故意不建立第二个 native DB，状态完全由 Authority WAL 重建。正常启动由 Raft Apply 重放。离线完整/单 namespace 恢复在 `AppendRestoreRecords` 验证历史 watermark 前，调用 `Authority.ReplayDomain` 只重放该 domain 的 committed 事件；不会用伪造的零 watermark 跳过检查。全量恢复和单 namespace 恢复回归均覆盖该路径。

## 2026-11-22 实际执行

环境见[实际验证环境](multiwriter-environment.md)。以下命令全部成功：

```sh
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'TestMetaRaft(FullBackupRestoreGenesisAndFreshReplica|NamespaceBackupRestoreGenesisPreservesOtherTenant)' -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/server ./fs/cluster/writerlease \
  ./fs/cluster/backup ./fs/meta ./fs/replica ./fs/core ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/writerlease -count=1
```

`fs/replica/TestWriterLeaseFenceRejectsExternalCommitAtAuthority` 使用真实单节点 Authority、`replica.Engine`、bbolt namespace 和 core external commit：

1. writer-old 在固定范围取得持久 lease，并写出一版已确认数据；
2. `FenceAll` 持久递增 generation；
3. 旧 writer 带原 token 的 external commit 在 admission 返回 `writerlease.ErrStale`；
4. 目标窗口旧 `Ref`、文件长度和读取内容保持不变；
5. writer-new 取得同一范围后成功发布替换内容。

`Manager` 回归覆盖范围冲突、Renew 替换 epoch、旧 token stale、同 ID 重试幂等、伪造 Fence 拒绝、Release 后范围复用、FenceAll 清空旧 token，以及关闭并重开 Authority 后从 WAL 恢复 lease/fence。

## 计划续租

支持持久 lease 的 Meta 在 volume 握手声明 `writer_renew`。`direct.begin`/`direct.append` 返回 `lease_epoch`、`lease_fence`、新的提交期限和 `renew_after`（到期半程）。客户端在跨窗口上传和最终提交前按需调用不可重放的 `direct.renew`；Meta 同时校验原 handle/session/文件、精确 epoch/fence，先在同一 Authority 中 durable Renew 并更新本地 token，再重签该窗口原不可变前像的读取 STS。下一个 `direct.prepare` 用新期限签 upload/attempt 票据；最终 metadata admission 使用更新后的 token。旧 epoch、伪造 fence、过期或失配计划返回 `ESTALE`，但已上传的不可变对象仍不会改变 inode 映射。

该能力为可选握手位，旧客户端不调用；新客户端在旧服务上保持原 PlanTTL 行为。重连基线拒绝 `writer_renew` 降级，避免同一句柄在续租过程中悄悄失去持久 lease 语义。单元/协议回归覆盖旧 epoch 和伪造 fence、续租后的读取 STS 到期时间前移、客户端安装新计划，以及关闭句柄按新 epoch 释放。

## 尚未完成

- 管理侧精确 Revoke 还没有产品命令入口；慢上传路径已有协议续租，但尚无三进程暂停/选主后的真实端到端故障证明。
- 本轮没有运行三进程“暂停旧 writer、选主、恢复迟到 commit”的真实故障用例；下一步必须保留并在 runner 中执行。
- 数据对象本身不可变，被 fence 的 writer 已上传的孤儿对象仍按现有安全回收边界处理；不能据此宣称跨 leader 物理 GC 已完成。

# GC Freeze 使用复制删除围栏（W4a，2026-12-09）

基线：`ef3de7c0`（W3 已让发布提交在 Authority prepare 内看到围栏）。本步只把
`Store.GC` 的 `Freeze` 接到复制围栏，**不**删除 `--maintenance-gc` 的启动拒绝，也
不声明在线 GC 已可用。

## 一、为什么本地 Quiesce 不够

`Files.Quiesce` 只停止当前 Meta 进程内的 Files 操作。分区中的另一个 Meta 仍可能持旧
activation 发布 mapping/placement，因此 GC 的 roots 捕获、索引 CAS 和网络删除需要
一个所有成员都按同一日志顺序观察到的发布冻结。W3 已证明：`BeginDeletionFence` 返回后，
任何在 prepare 内调用 `generation.Admit` 的提交都会得到确定 `EBUSY`；begin 前已在
prepare 中的发布会先完成。

## 二、实现

`cmd/server/meta_deletion_fence_gc.go`：

```go
freeze := freezeWithDeletionFence(authority, minAge, files.Quiesce)
```

执行顺序固定为：

1. `Authority.BeginDeletionFence(ctx, minAge)`：提交复制 begin，拿到 durable
   fence ID/epoch；
2. `Files.Quiesce(ctx, fn)`：本地排空并执行 roots capture → sweep；
3. `Authority.EndDeletionFence(exactID, exactEpoch)`：无论 `fn`/Quiesce 成功或失败都
   执行。

细节：

- `minAge` 使用 `--maintenance-gc-grace` 的生效值；0 映射为生产默认 24h。请求级
  grace 只能加长，不能短于围栏声明。
- End 使用独立于 GC 请求 context 的有界 30s context；请求被取消时仍尝试清除围栏。
- End 只对 `ErrUnstableCut`（cut 暂不稳定）做 10ms→250ms 有界重试；`not leader`
  （`ErrNotLeader`）、未激活、围栏 mismatch、closed Authority 立即失败，绝不自动
  改写/清除别人的围栏。2026-12-09 之前此处把所有 `ErrNotReady` 当可重试，导致
  leader 丢失后关停被串行阻塞到清理 deadline；分类修复见
  [记录](deletion-fence-end-classification-20261209.md)。
- End 最终失败时返回错误，明确写出 fence ID/epoch “remains active; writes stay
  frozen until an explicit operator end”。没有 TTL、没有进程内 mutex 兜底。
- 没有复制 Authority scope 的旧 Meta 路径不再拿 `Files.Quiesce` 冒充 GC Freeze；
  它会返回 `online GC requires the replicated deletion fence`，fail closed。

## 三、验证

`cmd/server` 真实单节点 weighted Authority（真实 bbolt/WAL/Raft）测试：

- `TestFreezeWithDeletionFenceOrdersQuiesceAndExactEnd`：Quiesce 内断言围栏 active，
  同一在途发布得到 `EBUSY`；成功后围栏清除，发布恢复。
- `TestFreezeWithDeletionFenceEndsAfterSweepFailure`：sweep 返回错误时仍执行 End，
  返回原错误且发布恢复。
- `TestFreezeWithDeletionFenceEndsAfterQuiesceFailure`：Quiesce 直接失败时仍执行
  End，围栏不残留。

结果：`-count=2` PASS 1.360s；focused race PASS 1.890s；`cmd/server` 全包 PASS
47.250s；`go test ./...` exit 0，`go vet ./...` exit 0，纯 Go build 成功
（SHA-256 前缀 `5999479c26fe37bd`）。

## 四、明确未闭合

- `--maintenance-gc` 仍被 `MetaServer.Run` 拒绝，所以生产/三进程还无法通过这个路径
  真正运行在线 GC。
- 若 GC 期间 leader 崩溃且 End 无法完成，围栏会保持 active；当前没有产品级
  operator “查看/清除精确围栏” 命令，也没有三进程分区演练。这是 W4b 的前置条件。
- 跨物理机、物理掉电与 24h retention 演练仍 OPEN。


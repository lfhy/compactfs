# Durable-create direct snapshot reuse（2026-12-02）

## 结论

fixed/raw whole-file create 的 namespace create 与首个 writerlease Acquire 在一个
weighted Authority range 中成功 Apply/Sync 后，Files 的第一次
`direct.begin_prepare` 不再对同一个刚创建、尚为空的 inode 重复执行一次完整
fresh metadata barrier。core 新增可选
`ExternalSnapshotForDirectCreatedWithVersion`，只在精确创建 generation、fresh
Handle 和 replicated durable create proof 同时成立时直接生成 direct snapshot
proof；其余情况回到原 `ExternalSnapshotForDirectWithVersion` 或
`ExternalSnapshotForDirect`。

这项优化只移除 create 后第一次 direct prepare 前的重复 `SyncMetadata` 检查。
create 自身的 Authority quorum/native Apply+Sync、入口 Gate、writerlease 的
Lease/Fencing、后续 placement+namespace range、三个 RF3 PUT、CAS、post-commit
confirmation、final Close 和卷/wire 格式均未改变。

## 精确证明与竞态修复

创建事务成功只证明本次 create 的 dentry 和空 inode 已被 replicated native
commit 持久化。namespace 在创建者注册 Handle 前就已发布名称，并发 `OpenFile`
可能先取得同一 shared Handle 并写入。因此不能让创建者读取“当前 generation”
后无条件标记 durable，否则会把并发写误归入 create barrier，并可能让一次普通
Sync 跳过该写。

实现使用三项绑定：

1. 只有本次 `registerOpenLocked` 新分配的 Handle 才可继承 create barrier；
2. 只有其 `dirtyGeneration == 0` 时才记录 durable generation 0；
3. Handle 保存 `createdGeneration + 1`，不是布尔值；snapshot 在 `opMu` 内消费
   后必须再次与当前 generation 比较，任何写、`markDirty` 或显式
   `invalidateDurability` 都清除或使 proof 失配。

若名称发布后另一个 open 已写、创建者不是 fresh Handle、引擎只提供 local/eventual
持久化、`DurableReplicatedCommitter` 不可用、generation 改变、proof 已消费或
metadata 读取失败，调用方均回退到普通 direct snapshot。取消发生在 proof 消费前时保留
create proof；成功返回后 proof 单次失效。失败只会更保守，不能把旧 proof 重放成较弱同步。

Files 通过 optional interface 探测该 core 方法；旧 core、其他实现、error 和
`ready=false` 保持原 versioned/scalar 顺序，编译期断言保证 `*core.File` 的方法
签名没有静默漂移。

## 测试

新增 core 测试覆盖：

- `PrepareCreateFile.Publish` 与普通 `CreateFile` 的成功直接复用且不重复 metadata
  Sync；
- create 后写入拒绝 proof；
- non-durable engine 不产生 proof；
- 创建者迟到标记不会覆盖先发生的并发写；
- non-fresh Handle 不继承 create barrier；
- generation proof 单次消费，mutation 清除；
- 取消在消费前保留 proof。

Files 测试覆盖 created/versioned 分支选择、created error 不降级、ordinary fallback，
以及真实三 voter + RF3 fixture 中 `CreateDataWithLease` 后的
`direct.begin_prepare` 实际进入 created snapshot lane。

## 验证边界

这是同宿主进程内三 voter/RF3 机制测试和 core 分支证据。它不证明跨物理机、真实
网络分区、SIGKILL/reopen、物理掉电或正式性能收益，也不关闭历史约 20.54×
单 Writer/多 Writer 写差距。绑定 `8a139d59` 的 create/prepare exact-ELF A/B
在第一 baseline case 因 verifier 把合法 c2 `create_lease_fallback` 当作缺失 final
签名而整轮 INVALID；未运行 candidate，不能改写成性能结论。

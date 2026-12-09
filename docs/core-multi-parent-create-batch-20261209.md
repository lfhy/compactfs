# 多目录 Prepared Create Batch（2026-12-09）

本步把已有的 1..8 文件 prepared create batch 从“同一 parent”扩展为“同一
namespace 命令内可跨多个目录”。它只改变规划/编码与本地发布，不改变卷格式、
Authority payload 域、writerlease、RF3 或确认边界。

## 实现

- `meta.CreateBatchItem` 新增 `Parent`；`PrepareSizedBatch` 保持原单目录
  API，新增 `PrepareSizedBatchMultiParent`。多目录形式要求每个 item 显式
  指定 parent，仍受 `MaxPreparedCreateBatch=8` 上限约束。
- 所有不同 parent 的目录锁按 `parent&255` 去重后升序获取，避免多目录
  prepare 之间形成反向锁序。parent dentry 校验、名称冲突与 pending 名称
  检查都在同一 `Namespace.mu` 临界区完成。
- 名称保留按 parent 分桶；inode 仍按 item 输入顺序分配一个连续区间。
  `PreparedCreateBatch` 保存全部 parent 快照与按 parent 的名称列表，
  `Publish`/`Abort`/`AbandonIndeterminate` 逐 parent 释放名称保留。
- `EngineStore.prepareCreatesWithParents` 将每个 distinct parent 的值写入
  同一个 replication payload；parent 顺序固定为输入 parent 集合的排序顺序。
- `recordCreateBatchChangesLocked` 把全部 distinct parent inode 纳入同一条
  change 记录，而不是只记录第一个 parent。
- `core.PrepareCreateFileBatchMultiParent` 在同一个 topology/quota 读门下
  预留全部配额，返回一个 `PreparedCreateFileBatch`；`Publish` 仍只在唯一
  exact sequence 上安装全部 Handle。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core -count=1
```

PASS：`fs/meta 8.878s`、`fs/core 10.118s`。新增测试覆盖跨两个目录的单
payload/连续 inode/精确 sequence 发布与重开、同目录重名拒绝且不残留保留、
不同目录同名允许、以及 core 配额与 Handle 发布。没有性能或跨机结论。

## 未完成

- Files RPC/capability 与 client coalescer 尚未使用该 primitive。
- 写路径吞吐、跨机、掉电、正式性能均为 OPEN。


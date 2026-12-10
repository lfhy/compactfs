2026-12-03 Store.RangeLogs reads one complete inclusive selected interval in an owned read transaction with mandatory record/raw-byte bounds charged before strict decode. Missing, nested, corrupt or canceled records return nil. It does not inspect the whole store or infer commit, snapshot coverage or quorum; the owner must retain Close lifetime. See [cold replay record](../../docs/hashicorp-native-cold-replay-20261203.md).

2026-12-03 Add Store.Observe as one owned read-Tx logical image with mandatory≤65536records/64MiB rawkey+value limits, owned output, zero-on-error/cancel, strict original3-bucket layout and six-field log decoding. Versioned canonical digest excludes raw layout/counters; sparse logs give no snapshot coverage. Caller owns Close lifetime; bbolt acquisition waits are not context-interruptible. Existing writes/format/Sync unchanged. See [record](../../docs/raftstore-consistent-observation-20261203.md).

2026-11-30 VisitLogs iterates actual persisted logs in one read Tx, validates key/order/JSON/index, and gives independent owned decoded records. Callback must not reenter Store/Close; errors release Tx and propagate unchanged. It permits bounded sparse-WAL startup inspection, with unchanged buckets/commit/fsync. See [record](../../docs/hashicorp-snapshot-covered-wal-gap-20261130.md).

2026-11-28 新增 `OpenReadOnly`：bbolt `ReadOnly` 打开既有 store，先确认固定 buckets 存在，不创建文件、不执行 Update；供 HashiCorp fresh staging 离线验收使用。写路径 `Open`、bucket 布局和确认边界不变。
# utils/raftstore：HashiCorp Raft 持久化原语

继承[utils 指南](../AGENTS.md)与[根约定](../../AGENTS.md)。

- 本包只提供 `raft.LogStore`/`raft.StableStore` 的纯 Go bbolt 实现，不拥有 FSM、网络、snapshot、成员配置或产品 Authority 状态机。
- `Store` 以一个 0600 普通文件和一个 bbolt 数据库持有 `raft-logs-v1`、`raft-stable-v1`、`raft-stable-u64-v1`；拒绝 symlink/非普通文件，父目录必须预先存在。新建数据库会在返回前同步父目录。
- `StoreLogs` 全批必须在一个 bbolt 写事务内提交；调用成功依赖文件系统与设备正确执行 bbolt 的 commit fsync。`Set`/`SetUint64` 同样逐调用持久。不能把成功返回扩展为物理掉电或设备缓存重排保证。
- `DeleteRange` 遵循上游闭区间契约删除 `[min,max]`，使用 bucket cursor；单条删除也调用 `DeleteRange(i,i)`。不能为了压缩日志删除快照之后仍需重放的 tail。
- 本包不能替换现有 weighted `utils/raft`，不能读取或原地升级其 journal。生产接入必须先有持久 engine/version 标识、fresh equal-weight 配置和 source-neutral 迁移/回滚。
- 测试必须保持 `GOWORK=off` 与 `CGO_ENABLED=0`；持久化边界变更还要运行 `CGO_ENABLED=1 go test -race`。SIGKILL 回归必须使用独立子进程且不得依赖优雅关闭。
- 三节点 loopback 测试只证明库接口、选主、提交与同机重开，不证明真实多进程/多主机产品集群。

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raftstore -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raftstore -count=1
CGO_ENABLED=0 GOWORK=off go vet ./utils/raftstore
```

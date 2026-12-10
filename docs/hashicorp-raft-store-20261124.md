# HashiCorp Raft 持久化 Store 基础（2026-11-24）

## 结论

`utils/raftstore` 新增了基于 `go.etcd.io/bbolt` 的纯 Go `raft.LogStore` 与 `raft.StableStore`，并已用 `github.com/hashicorp/raft v1.8.0` 在真实 loopback TCP 三节点上完成选主、提交、leader 停止、新 leader 提交和原节点重开追赶。

这一步只建立经过验证的持久化原语，**没有**：

- 替换现有 `utils/raft` weighted 引擎；
- 接入产品 Meta/Authority FSM；
- 读取、迁移或原地升级现有 weighted journal；
- 实现在线 membership、自动 snapshot/log compaction 或跨物理机故障验证。

因此现有产品共识语义和格式没有变化。

## 依赖事实

- HashiCorp Raft `v1.8.0` 的模块下限为 Go 1.25.0，许可证为 MPL-2.0。
- 仓库保持模块最低版本 Go 1.25.0，不引入 `raft-boltdb/v2`，避免其当前 Go 1.26 下限。
- 引入 `go-metrics` 后，模块图中的 Prometheus 组件向现有 Pebble 依赖统一到兼容版本；`go.mod`/`go.sum` 的实际选择以提交内容为准。

## Store 合同

- 一个 `Store` 拥有一个 bbolt 数据库和三个可选 bucket：日志、普通 stable 字节、stable uint64。
- 每个公开写调用使用一个 bbolt 写事务；`StoreLogs` 对整批原子。bbolt 默认在 commit 时 fsync。
- 新建数据库文件后同步父目录；数据库路径拒绝 symlink 和非普通文件，父目录必须已经存在。
- `DeleteRange` 严格删除 `[min,max)`，以 cursor 处理稀疏索引。**2026-12-10 更正：**上游 `raft.LogStore` v1.8.0 的契约是闭区间 `[min,max]`；此处半开实现是真实缺陷，已修复并以单条、尾项和前缀压缩回归覆盖。见 [闭区间修复](raftstore-inclusive-delete-range-20261210.md)。
- 读 getter 复制 stable 字节，避免调用者引用事务生命周期内的 mmap 内存。
- 成功返回只表示当前内核/文件系统接口完成了 bbolt 写入与 fsync；不证明物理市电掉电、设备缓存重排或 torn write。

## 真实测试

1. Store 单元/重开：首尾索引、批量原子失败、范围删除、stable 字节、父目录和 symlink 拒绝。
2. 独立 test-binary 子进程完成 `StoreLogs`、`Set`、`SetUint64` 并写就绪标记；父进程立即 `SIGKILL` 后在同一数据库重开，逐条核对 term、vote、五个日志和最后索引。
3. HashiCorp Raft 三节点 loopback TCP：选主、五次 Apply、三 FSM 追平、停止 leader、剩余多数重新选主并提交、原地址/原数据库重开并追平。

三节点测试仍运行在同一进程内；它证明库组合和真实 TCP 选主/持久重开，不替代后续独立进程、产品 FSM、网络隔离和崩溃恢复验收。

目标包普通测试 `-count=5`、race、`go vet` 与 `./utils/...` 通过。整仓 `go test -p=2 ./...`、`go vet ./...` 和 `CGO_ENABLED=0 go build` 也通过；该整仓运行所在的共享 worktree 同时包含其他代理尚未提交的 files/脚本改动，所以只能作为当前树无构建/测试失败证据，不能把其他改动归因本提交。

## 后续门槛

生产化必须新增持久 engine/version 标识和 fresh `hashicorp-raft-v1` 模式，让旧 weighted journal 在直接切换时显式拒绝；再以现有 Authority Apply 边界接入 FSM，提供 source-neutral 离线迁移、回滚、快照和在线 membership。之后才可运行真实三/五独立进程、多数派丢失、leader 隔离和恢复矩阵。

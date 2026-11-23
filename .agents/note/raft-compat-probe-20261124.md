# Raft 兼容探针交接（2026-11-24）

- 当前父提交：`f66f46f`（HTTP 写代次修复）；本探针不修改产品源码或 `go.mod`。
- 已完成：在 `/srv/compactfs-xfs/disk4/cpfs-raft-version-probe-BiLkIryk/` 用 Go 1.25.0、`CGO_ENABLED=0`、`GOWORK=off` 构建 HashiCorp Raft `v1.7.3` + `raft-boltdb/v2 v2.4.1` + bbolt `v1.5.0`，真实单节点写入、正常关闭、重开重放和再次追加均成功。
- 证据：[兼容探针](../docs/raft-compat-probe-20261124.md)与[精简 JSON](../docs/raft-compat-probe-20261124.json)。产品二进制 SHA `20b53ac...795f`，raft.db SHA `8e04345...b72971`。
- 未完成：`v1.8.0` 与 Go 1.25 兼容 store 的组合、etcd Raft `v3.6.0`、多节点选主/分区、快照/压缩/成员变更、崩溃与掉电、性能对比，以及 CompactFS Authority/WAL 集成和离线迁移。
- 下一步：另建隔离模块验证 `v1.8.0` 与 store 的 MVS/API 兼容，再决定是否有资格进入 CompactFS 的显式版本化新组；不得用本单节点探针替换现行 weighted Raft。
- 隔离根保留为证据所有者，不得当作 `/data1` 清理候选；删除前先确认无进程持有并记录。


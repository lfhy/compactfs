# `/data1` 选择性可恢复清理（2026-11-23，第 l 轮）

本轮按用户继续清理 `/data1` 的要求，只处理已确认无活动进程、无 Git 精确引用、无注册 worktree 重叠、且不属于受保护用户/AI/FPGA/证据数据的叶子测试工件。没有机械清空父目录，也没有触达 `/data1/datanext2-s3-2t-20261118`、`/data1/tiered-vgpu`、AI/checkpoint/models/bench、FPGA/Vivado/XDMA/qz01/Vitis、`cpfs-xfs`、`compactfs-xfstests-full-5yu7jf78`、`cpfs-multiwriter-Racp62`、9 个仍注册的 `/data1` worktree 或既有 disk1/disk2/disk4 归档。

## 归档身份

唯一恢复归档根：

`/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv`

归档 root:root、mode 0700，包含 `payload/data1/` 与 `evidence/`，是当前数据所有者，不得作为 cleanup 删除。归档报告与校验索引：

- `REPORT.md` SHA-256：`dbe2c2fc194509fdde694aeeeb52f34d7740247830da33f88d43e3cb71345178`
- `checksums.sha256` SHA-256：`2cf6f5feaca5bebc9f1756153cd66a3da8efa8ad4ed63fe37c25e073a93cbcc0`
- `evidence/payload-SHA256SUMS` SHA-256：`9b7371f95a6550a66367f897bf6847720eb718b9b26aedde49d6e9651c92bcbc`
- 本轮复核执行 `sha256sum -c checksums.sha256`，67/67 项 OK；`delete-failures.txt` 为空；`selected-paths.txt` 与 `removed-paths.txt` 字节相同；selected roots 46。

## 处理范围

恰好 46 个 leaf root、4,023 个 entry，其中 3,088 个普通文件（3,017 非空、71 空）、935 个目录、0 symlink、0 hard-link group。包括：

- `cleanup-records-20261103-105159`
- `cx27-x8hscftf`
- `locknode-ab-20261116` 与 `locknode-ab-20261116-b`
- 12 个无引用的 `go-fuse-*` / `gofuse-*` 源码测试副本
- `spdk-go-opt-_4c4x7zb` 内 9 个测试 ELF 与 8 个 smoke/temp/cache 目录；保留注册的 `baseline-src` worktree 和 harness/evidence
- `compactfs-meta-lock-audit-nmfqmf7o` 内 3 个 probe ELF；保留注册 worktree 与引用证据
- 10 个空目录

精确源清单见归档 `evidence/selected-paths.txt`。每个 leaf 均先完整复制并验证，再原子发布归档；只有最终归档发布后才删除源。3,088/3,088 普通文件的 SHA-256、size、mode、mtime、UID、GID 全部一致；目录 mode/mtime/UID/GID 一致。过程前后 PID `cwd/root/exe/fd/maps/cmdline`、Git 精确引用、worktree 重叠和 mount 状态检查均为空/不变；9 个 `/data1` worktree 记录在删除后与预检完全一致。

## 空间账目

```text
/data1 used: 2,287,297,347,584 -> 2,286,746,750,976 B
actual decrease: 550,596,608 B (about 525 MiB)
/data1 available: 1,551,583,047,680 -> 1,552,133,644,288 B
inodes used: 354,487 -> 350,464 (decrease 4,023)

disk4 used: 581,551,890,432 -> 582,103,937,024 B
disk4 increase: 552,046,592 B
verified payload allocation: 542,142,464 B
```

这是跨文件系统的可恢复迁移，不是物理销毁。`/data1` 仍是约 2.2867 TB，空间主体是受保护用户/AI/FPGA 数据和既有 CompactFS 证据；当前没有新的、可确认自动安全清理的大块。

## 恢复

```bash
/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv/RESTORE.sh
/srv/compactfs-xfs/disk4/data1-selective-20261123l.kAwyTv/VERIFY_RESTORE.sh
```

`RESTORE.sh` 拒绝覆盖 `/data1` 现有路径；`VERIFY_RESTORE.sh` 用 `evidence/restored-SHA256SUMS` 比较文件类型、mode、UID/GID、mtime 和 SHA-256。恢复脚本只在实际需要恢复时运行。脚本 SHA：

- `RESTORE.sh`：`d5887c824b84b59b4a63b782a7f52c4880f7a415931a12520032224ca72d9133`
- `VERIFY_RESTORE.sh`：`3f2891b8d74af99b54f54f3c340c49130507ee8f31f303a24566992b60176465`
- `restored-SHA256SUMS`：`53bc65a0fedce241fbe3838c42673f7934442d24321bc35e47b7a4e80d0fa3b9`

## 边界

本轮没有执行 `git worktree prune`，没有修改任何源码、卷格式、Raft/Lease/Chunk 语义或运行中的正式对比。复制期间仓库 HEAD 从 `8f8c9b6` 推进到后续文档提交，但 9 个 `/data1` worktree 记录、挂载状态和所选对象身份均未变化，因此未触发取消条件。未读取或输出凭据。

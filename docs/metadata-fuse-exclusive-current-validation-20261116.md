# 当前独占 FUSE 缓存热路径复测

当前主线 `bfb2261` 在合资格的本地独占挂载上重新测量了内核目录页缓存。原始六轮报告为 [`/data1/cpfs-exclusive-current-prewarm-ab-r6-20261116/report.json`](/data1/cpfs-exclusive-current-prewarm-ab-r6-20261116/report.json)，二进制由当前源码构建，卷为 `/data1` 上的 bbolt/raw 测试卷，目录包含 100,000 个空文件。

挂载明确使用 `--writeback=false --cache= --kernel-metadata-cache=true`，关闭 history 和 metadata backup，使用 cached I/O、默认 PLUS 和 directory page size 256。每个测量先完整遍历一次，再等待 1.25 秒，随后测量两次完整遍历；首次填充没有混入热命中结果。FUSE 协议协商为 7.41，`FOPEN_CACHE_DIR|FOPEN_KEEP_CACHE` 已返回。

| 操作 | compactfs 中位 | 同轮 XFS 中位 | compactfs/XFS |
| --- | ---: | ---: | ---: |
| 热 `readdir` | 5,574,372 项/s | 5,127,507 项/s | 108.7% |
| 热 `readdir-stat` | 622,730 项/s | 702,750 项/s | 88.6% |

六轮热测期间 compactfs 的 `READDIRPLUS`、`LOOKUP` 和 `GETATTR` 增量均为 0；daemon 没有参与热测。`readdir` 已达到并超过同轮 XFS，`readdir-stat` 剩余约 11% 差距来自 FUSE VFS 的目录属性系统调用路径。扩大批窗口、改变 reader 数量、使用 `READDIRPLUS_AUTO` 或继续优化 bbolt 不会触及这一段路径，因此不改变默认 PLUS、共享挂载的一致性门禁或独占缓存资格条件。

首次填充仍需单独测量：它要经过约 4,169 个 4 KiB READDIRPLUS 请求，不能与热命中吞吐混报。普通共享挂载继续使用短 TTL，不开启目录页缓存；只有单写者、无 staging/history 的 CLI 挂载可以启用本报告的长租约。

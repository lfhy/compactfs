# FUSE statfs 与 posix_fallocate 小卷诊断

完整 xfstests 基线的 `generic/340`、`344`、`345`、`346`、`354` 在 120 秒超时，清理时 scratch helper 报 EBUSY。此前的日志没有保留 holetest 的阶段输出，不能据此认定死锁。新建独立卷直接执行原版 `src/holetest` 后，确认其中一个共同瓶颈是 glibc 的预分配回退路径。

## 原因与修复

原生 fallocate 尚未实现。glibc 的 [Linux posix_fallocate](https://github.com/bminor/glibc/blob/master/sysdeps/unix/sysv/linux/posix_fallocate.c) 在 EOPNOTSUPP 时调用[通用实现](https://github.com/bminor/glibc/blob/master/sysdeps/posix/posix_fallocate.c)，按 `min(fstatfs.f_bsize, 4096)` 的间隔写一个零字节。此前 FUSE 把 core logical 的单字节容量单位同时填入 `f_bsize` 和 `f_frsize`；16 MiB 预分配因此需要 16,777,216 次单字节写，而非 4096 次。

[FUSE Statfs](../export/fuse/statfs.go) 现在保留 `Bsize=4096` 的首选 I/O 粒度，仅将 core 的统计单位放入 `Frsize`。Blocks/free/available 仍按 Frsize 计数。逻辑用量和 1 字节 quota 保持精确；physical 口径保持 4096。core API、磁盘格式、配额与确认边界均不变。Afero SDK 直接查询 core，NBD 使用卷几何，本步不改变它们的容量语义。没有宣称原生 fallocate 或空间预留保证已实现。

## 真实边界与证据

原 helper SHA `e42d4c86fa34284110018c643f3ce5619ec3a45bb19ee6cdf79756b70068e9e9`，Local/raw、4 MiB chunk、bbolt；新 helper 基于 `a4751e4` 和本步未提交补丁构建。上游 holetest 二进制不变；完整基线仍在另一隔离 namespace 中执行。本次仅使用新建目录/新卷，CPU 16–23，行缓冲输出，每个客户端最多 50 秒；没有执行 `check` 或修改上游。

- 原生 Local 的 1/16 MiB 均完成三阶段、退出 0、各三条 `0 error(s)`。
- 原 FUSE helper 的 1 MiB 完成全部三阶段。16 MiB 的共享 mmap 清零和双线程标记已完成且零错误；进入 posix_fallocate 后，客户端写调用在约 1 秒内从 1,784 增至 96,240，50 秒时为 4,696,076。三次 `/proc` syscall 均为长度 1 的 pwrite64，偏移持续递增；helper 对应系统调用和 CPU 计数增长。没有观测到这一复现中的内核/FUSE死锁。
- 新 FUSE helper 的 1/16 MiB 均完成全部三阶段、退出 0、各三条 `0 error(s)`。合计 4,420 次 core 写请求，queue/chunk errors 均为 0；helper 正常退出 0、最终报告 completed=true。
- 既有真实 Linux statfs/df 回归覆盖 logical/physical、本地/同文件系统 RAID0、4097 字节用量和 1 字节 quota。逻辑 `Bsize=4096, Frsize=1`，`df -B1` Used 和 quota 仍精确；硬链接的容量断言使用同一协议契约。

旧复现为保留 Go 栈，在 50 秒诊断截止时对该新建 helper 发 SIGQUIT，随后停止该客户端、精确核验 source/type/target、普通卸载成功并 join；helper 退出 2 是本次主动诊断行为。新 helper 正常卸载/关闭。两次 source_remaining 均为空。未触碰 `/cpfs` 或完整套件的进程/卷。

这是一组在完整套件并行时完成的功能与进展诊断。脚本存在至少约 1.05 秒的采样等待，不以记录耗时计算吞吐、加速比或延迟收益，也不把 1/16 MiB 通过外推为全部 mmap 用例通过。完整基线原来的超时记录保持不变。

具体源码、二进制和日志 SHA、检查命令、原始证据路径见[配对 JSON](xfstests-fallocate-statfs-20261112.json)。

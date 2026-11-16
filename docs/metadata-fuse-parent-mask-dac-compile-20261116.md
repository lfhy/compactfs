# 父目录权限缓存回归的编译检查（2026-11-16）

父目录 mask 候选的真实权限回归已完成源码审查和一次纯 Go 编译，**尚未运行**。
本轮没有加载模块、打开新设备、挂载或执行降权子进程，没有新增吞吐数据。
生产代码与部署不变；前置候选见[离线验证](metadata-fuse-parent-mask-offline-20261116.md)，
本轮路径、字节数、SHA 和原始终态见[机器记录](metadata-fuse-parent-mask-dac-compile-20261116.json)。

## 待执行的验证范围

测试使用实际 SDK `export/fuse.Mount`，传入具体本地 core、独占元数据缓存、
`DirectMountStrict`、私有 mask 选项和 `default_permissions`，另显式开启
`AllowOther`。这个挂载配置与此前 12 个 CREATE 窗口的无 `AllowOther` 配置分开。
三引擎的元数据放在自有目录，chunk backend 为自有内存对象，raw/4 KiB；
它是权限回归夹具，不用于性能、后端持久化或重开结论。

| 计划范围 | 数量 | 核对内容 |
| --- | ---: | --- |
| 三引擎挂载叶子 | 3 | 新设备 dev_t/sysfs、真实进程 FD、fstype、挂载标志和私有通知 OK |
| 降权子进程阶段 | 51 | MODE、UID owner class、GID group class、父目录 search/write 的允许、拒绝与恢复 |
| ACL set/remove | 12 | 保留 access/default 的 EOPNOTSUPP，不实现 ACL |

每个子进程只通过 `exec.Credential` 使用数字 UID/GID，清空补充组，核对四个
身份值及 effective/permitted/ambient capabilities 为零。先读取挂载外控制文件
和挂载根控制文件，证明执行路径、祖先目录及 `AllowOther` 可达；再用全新 FD
验证目标的精确 `EACCES`。父进程身份不变，不修改系统用户或既有目录权限。

拒绝操作与纯读取前后比较完整权威 Namespace 快照及原文件内容，覆盖 inode
分配水位、名字、时间戳、权限、引用和别名。所有此前写入必须在同一挂载文件
FD 上完成 Write → Sync → Close，避免后台提交被误算成拒绝操作的副作用。
成功 CREATE 另核对 UID/GID/mode、大小、内容和恰好一个新 inode/dentry。

SDK 的 `Wait()` 只等待请求循环。隔离实验增加 Server 内部拥有的只读完成通道，
仅在 FD 关闭和 `OnUnmount` 正常返回后关闭；信号证明可能访问 core 的清理工作
已完成，不声称精确的 goroutine 调度退出。它不是生产 API。SDK 失败返回 nil、
无法取得该信号时，夹具保守保留 core/tree；应急 detach 始终保持失败状态。

## 本轮实际执行

V1/V2 静态稿保留，最终 V3 补齐同步写入和 GID class 探针。两个新文件的一次
`gofmt` 成功，原字节保留。第一次准备因协调者提前创建输出目录而退出 1；
错误发生在复制源码和调用 Go 之前。失败终态及原状态守卫保留，移走本次自建
目录后，以独立授权继续相同准备脚本，没有修改冻结源码或覆盖失败。

随后唯一编译命令为：

```bash
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=8 taskset -c 8-15 \
  /usr/local/go/bin/go test -mod=readonly -c -o <owned>/validation/cpfs-parent-mask-dac.test ./export/fuse
```

编译于 15:58:12.812902–15:58:17.083287 UTC 执行，退出 0，stdout/stderr 均为空。
输出 ELF 为 52,795,702 字节，SHA-256
`80467ff3117c133965adb0b680c76467ee0a9b703a6acdbb86508e81bf2f87ac`。
隔离副本的 1,584 个文件逐项核对通过，两个命令进程组均已退出；模块表和挂载表
前后一致，`cpfs_fuse` 未加载。编译没有执行测试程序或其 init。

这些数量是未来运行计划，不能计为权限通过数。尚缺真实模块身份验证、父目录
晚回复窗口和 DAC 回归，之后才能衡量该候选的 FUSE/XFS 收益。

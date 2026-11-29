# Multi-Writer 写路径热点审查（2026-11-29）

这份记录绑定当前 `c4084307`，只描述 disk4 隔离目录中的本地 direct fixed/raw
诊断。它不改变生产代码，也不把单机 HTTP fixture、CPU profile 或内存 backend
结果当作跨物理机、掉电或正式性能资格。

## 可复现实验

环境为 `CGO_ENABLED=0 GOWORK=off`、Linux amd64、Intel Xeon Gold 6336Y CPU
@ 2.40GHz。测试使用 `BenchmarkDirectFixedRawWriteMiss`，固定 raw codec、4 KiB
窗口、现有 direct begin/prepare/上传/发布/metadata commit/Sync 边界；数据和
profile 只写 `/srv/compactfs-xfs/disk4`，没有访问 `/data1`。

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-hotpath-current-tmp-20261129 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectFixedRawWriteMiss$' -benchtime=200x -count=3 -benchmem
```

三轮原始结果：

```text
bytes=1024:  1,732,376 / 1,639,243 / 1,638,740 ns/op
bytes=4096:  1,723,484 / 1,584,110 / 1,635,588 ns/op
```

4 KiB 三轮中位数为 **1,635,588 ns/op、673,289 B/op、2,477 allocs/op**；1 KiB
三轮中位数为 **1,639,243 ns/op**。这些数值是
短样本微基准，不能替代正式 old/current 矩阵。

CPU profile 使用下列命令生成，原始文件保留在
`/srv/compactfs-xfs/disk4/cpfs-profile-direct-c4084307-20261129.pprof`：

```text
profile=/srv/compactfs-xfs/disk4/cpfs-profile-direct-c4084307-20261129.pprof
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-hotpath-current-tmp-20261129 \
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectFixedRawWriteMiss/bytes=4096$' -benchtime=500x \
  -cpuprofile="$profile"
go tool pprof -top "$profile"
```

该轮报告为 2,079,460 ns/op、1,114,851 B/op、2,467 allocs/op。profile 的主要
累计栈包括：Linux `Syscall6` 15.31%，JSON `Marshal` 累计 15.82%、`Unmarshal`
累计 12.24%，`core.ExternalVersion` 累计 14.29%，`commitExternal` 累计 13.78%，
GC 标记/扫描累计 22.45%。累计栈会重叠，不能相加当作 wall time；它
只说明该 fixture 的 RPC/JSON、版本计算、系统调用和分配都在热路径中。

## 结论与边界

没有找到可以在当前一步安全合入的生产旁路。`direct.publish_commit` 在
`Server.mu` 与 inode gate 下执行 `Store.Publish`，若把 I/O 移到锁外，必须增加
有界 prepared-object owner、pending/quiesce 所有权、durable lease、CAS 和
取消/Close 后的完整重验；直接解锁会破坏现有确认与 fencing 边界。对
`ExternalVersion` 做跨请求缓存或改 hash 也不能安全处理远端 writer 变化和混合
版本节点。该审查因此没有生产 Go 变更、没有新接口、没有新卷格式，也没有关闭
同步、quorum、RF3、Lease 或 CAS。

正式 old/current 的历史写差距约 20× 仍为 **OPEN**。后续若要优化，必须先做
server-side 分段 matched A/B，或完成带所有权转移和失败回收证明的完整锁外设计；
本报告的微基准和 profile 不授予提速结论。

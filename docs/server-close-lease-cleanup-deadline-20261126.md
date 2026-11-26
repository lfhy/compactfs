# Server.Close 等待 Lease 清理的期限与重试

`fs/cluster/files.Server.Close` 以前在 `s.mu` 内直接调用
`releaseWG.Wait()`。真实 `direct.abort`，或 durable Acquire 后构造计划失败，
都会启动独立的最佳努力 Release；其 5 秒 context 与 Close 调用方的期限不同。
因此，即使 Close 的 25ms deadline 已过，调用方仍可能等待该 Release，期间
namespace 状态锁也被占用。

现在 Close 先停止并排空 RPC、等待 reaper 退出，再在 `s.mu` 内标记 closed、
丢弃剩余计划和 lease，并只初始化一次 `releaseDone`。所有 cleanup 的
`releaseWG.Add` 都由状态锁保护；上述生产者已退出，closed 阻止后续 HTTP
准入，因此最终 drop 完成后不会再与 Wait 竞争。

唯一的后台 waiter 只执行 Wait 并关闭 channel，不读取或关闭任何存储。
Close 在状态锁外按调用方 context 等待该 channel，之后以可取消方式重新
取得 `s.mu`，由当前 Close 调用执行既有 reference/file 清理。超时保留文件、
句柄、会话和引用所有权；稍后用新 context 重试会复用同一个 waiter。并发
Close 也共享该 channel，并由状态锁串行消费成功关闭的资源。

本步没有批量 Release、清理队列、新 CLI/TOML 选项、协议或卷格式变更。
FUSE、Afero、NBD 的远端服务均复用该 files 生命周期。该修复不改变 Lease
的共识、Fence、TTL、映射提交或任何持久确认边界。

## 回归与旧版负控

新增 `TestServerCloseDeadlineWhileRealDirectCleanupIsBlocked` 使用真实
HTTP/WebSocket RPC、core、持久 bbolt metadata 与三个内存 Data 后端。
`WriterLeases` 是测试替身：Acquire 保存精确记录，Release 被可控 channel
阻塞。这不是实际共识提交、网络分区、跨物理机或掉电测试。

两条触发路径分别为成功 `direct.begin` 后的 `direct.abort`，以及 Acquire
之后因未知 grant format 失败的 `direct.begin`。测试并发发起两次短期限
Close，再次重复，要求：

- deadline 返回 `context.DeadlineExceeded`，且状态锁可立即取得；
- 文件、句柄与会话仍由服务拥有，文件 CloseLocal 调用数为零；
- 每次 Close 复用同一 `releaseDone`；解除 Release 阻塞后，后台 waiter
  也不能关闭文件；
- 显式并发重试完成关闭，Release 与 CloseLocal 各执行一次；重复成功
  Close 不再关闭同一文件。

负控只把 `Server.Close` 函数恢复为 `a30b97c` 的实现，保留无行为的新增
`releaseDone` 字段以使同一测试编译；其余源码不变。两条路径均在 1 秒保护
时限报 `Close ignored its deadline while durable Release was blocked`，
整次测试 2.079s、exit 1。随后恢复修复源码并逐字节核对，focused 测试
通过，0.126s、exit 0。

修复后的 files 整包验证均 exit 0；根侧全仓 `go test ./...`、`go vet ./...`
与纯 Go `go build -trimpath -o bin/compactfs .` 也均 exit 0，日志位于同一隔离目录：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
ok github.com/lfhy/compactfs/fs/cluster/files 11.736s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1
ok github.com/lfhy/compactfs/fs/cluster/files 29.211s
```

原始日志、退出码、负控范围说明与恢复前源码保存在自有隔离目录
`/srv/compactfs-xfs/disk4/cpfs-release-close-20261126.PGa90O/`。
全部 Go 测试使用短
`TMPDIR=/srv/compactfs-xfs/disk4/t.PwcyZy`、`GOWORK=off`；常规测试
`CGO_ENABLED=0`，race 使用 `CGO_ENABLED=1`。未写入 `/data1`。

## 仍然存在的边界

此处只使等待 `releaseWG` 遵守 Close 的 context。`dropLease` 内的
`Store.ReleasePrepared`，以及取得必要锁之后的 reference.Close 和
CloseLocal，仍可能由底层实现决定是否响应 context；本步不承诺强制中断
它们。Release 自身保持原有独立 5 秒最佳努力策略，失败不构成成功撤销的
证明。没有性能、真实多数派故障、跨物理机或掉电资格结论。

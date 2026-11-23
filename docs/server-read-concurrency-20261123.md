# `Server.handle` 状态只读并发（2026-11-23）

后续更正：本文最初的临时引用方案会让最后句柄关闭误判真实引用数，并可能遗留文件或丢失关闭错误；当前实现已改为在 `s.mu -> f.mu` 下安全固定文件、只持文件锁执行 Stat，不再对临时读取增加 `refs`。确定性失败回归、真实 RPC/Local 重开及仍未解决的 close 等锁取消边界见[生命周期修复](server-stat-lifecycle-20261123.md)。以下历史步骤和测试结果保留其当时范围，不表示所有后继行为仍相同。

## 本步行为

`fs/cluster/files.Server` 的以下请求不再在整个执行期间持有 namespace 的
`s.mu`：

- `volume`、`heartbeat`
- `getattr`、`lookup`、`entry_version`、`readlink`
- `getxattr`、`listxattr`、`readdir`
- 已绑定句柄的 `file.stat`

请求仍先在短时 `s.mu` 临界区内完成 `closed`、session principal 和会话数量检查，
并登记 heartbeat；随后释放状态锁并调用 core/Access。历史实现中 `getattr` 命中
`sharedFile` 时和 `file.stat` 会暂时增加文件引用；当前改用上述文件锁保护，
最后关闭等待已准入 Stat 完成，再按真实句柄数执行正确的关闭边界。

`file.stat` 另外在短锁内核对精确 handle、principal 与 session 绑定，拒绝跨会话
或未知 handle。`file.stat` 不再进入原先通用“取出 handle 后执行整个文件方法表”的
路径；该表与 writer lease、plan、mutation 和同步边界保持不变。

## 保留的边界

本步没有移动以下路径出全局状态锁：

- create/remove/rename/link/unlink/truncate/setattr 等命名空间或文件 mutation；
- `file.sync`、`file.flush`、`file.fsync`、`read.plan`、`write.plan`、句柄关闭和
  HTTP transfer；
- `direct.begin/append/renew/lookup/prepare/publish/commit`；
- session close/reap、Store/Authority/Raft 提交、全局 sync、Quiesce 与 Close。

这些路径仍需单独的 operation pin、对象所有权和生命周期排空设计。完整
`Server.Close` 继续先关闭并等待 RPC handler，再取得状态锁关闭 storage。

旧版 `file.stat`/`getattr` 的临时引用可能让恰好同时关闭最后句柄的共享文件留在
idle map 中并跳过关闭错误，早期全包和 race 测试没有覆盖该问题；不能据此宣称
它们证明了该生命周期正确。当前修复和仍存限制见文首链接；未改磁盘格式、wire
协议或确认等级。

## 确定性回归

`guards_test.go` 新增：

```text
TestStateReadsDoNotSerializeBehindDirectoryRead
```

测试真实启动包内 HTTP/WebSocket fixture，让一次 `readdir` 阻塞在 core
`ReadDirectory`，随后从同一 Server 的独立 RPC 调用 `lookup`；`lookup` 必须在
`readdir` 释放前完成。旧实现会让 `lookup` 等待 `s.mu`，因此能稳定区分。

## 本步验证

证据采集时，disk4 上另有一个 4 KiB/1 KiB 的真实 evidence benchmark 正在运行。
测试只使用 CPU 94–95、`nice 19`、`GOMAXPROCS=1`、`-p=1`，没有启动 FUSE、集群、
RAID/EC、QEMU、NBD 或新的 benchmark：

```bash
taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/cluster/files -run \
  'Test(StateReadsDoNotSerializeBehindDirectoryRead|ServerGateWaitDoesNotHoldStateMutex|ReaderIdentityAndHandleSessionIsolation)$' \
  -count=1
# ok

taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./fs/cluster/files -run \
  'Test(StateReadsDoNotSerializeBehindDirectoryRead|ServerGateWaitDoesNotHoldStateMutex|ReaderIdentityAndHandleSessionIsolation)$' \
  -count=1
# ok

taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/cluster/files -count=1
# ok

taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./fs/cluster/files -count=1
# ok

taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=0 GOWORK=off \
  go vet ./fs/cluster/files
taskset -c 94,95 nice -n 19 env GOMAXPROCS=1 CGO_ENABLED=0 GOWORK=off \
  go build -trimpath -o /tmp/compactfs-readconcurrency .
# ok
```

这些只证明本步并发与 race 安全，不是性能测量。测试与正在运行的 evidence
benchmark 有时间重叠，因此本步不得被描述为干净隔离的吞吐收益，也不能与
benchmark 原始 P50/P95/P99 混用。

## 后续

下一步按行锁审计顺序，为共享 handle/session/plan/file 增加显式 operation pin 和
代次，之后才能移动 `file.sync`、`read.plan`/`write.plan` 和 per-lease
`direct.lookup/prepare/publish`。`direct.commit`、session close/Quiesce 与
Store/Authority 全局提交仍必须最后处理。

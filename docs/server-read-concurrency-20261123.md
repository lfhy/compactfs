# `Server.handle` 状态只读并发（2026-11-23）

## 本步行为

`fs/cluster/files.Server` 的以下请求不再在整个执行期间持有 namespace 的
`s.mu`：

- `volume`、`heartbeat`
- `getattr`、`lookup`、`entry_version`、`readlink`
- `getxattr`、`listxattr`、`readdir`
- 已绑定句柄的 `file.stat`

请求仍先在短时 `s.mu` 临界区内完成 `closed`、session principal 和会话数量检查，
并登记 heartbeat；随后释放状态锁并调用 core/Access。`getattr` 命中
`sharedFile` 时和 `file.stat` 都会暂时增加文件引用，直到 `Stat` 完成才释放；
`closeSession` 只能在引用归零后调用 `CloseLocal`。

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

`file.stat`/`getattr` 的临时引用可能让一个恰好同时关闭最后句柄的共享文件留在有界
idle map 中，直到下一次复用、句柄预算回收或服务器关闭；它不会让已释放文件在
pin 期间被 `CloseLocal`。这个生命周期差异由全包和 race 测试覆盖，未改磁盘格式、
wire 协议或确认等级。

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

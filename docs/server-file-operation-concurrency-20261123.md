# `files.Server` handle-data 操作并发边界（2026-11-23）

## 范围

本步把以下已绑定 handle 的操作从 `Server.mu` 的长时间覆盖中移出：

- `file.setattr`
- `file.truncate`
- `file.discard`
- `file.sync`
- `file.flush`
- `file.fsync`

它们仍需要 session/principal/handle 精确归属、session 容量、活动 writer lease 和共享 DataFile 的互斥。改变的是状态表锁的覆盖范围，不是 core、Store、Authority 或同步边界。

## 锁序与线性化点

新路径保持既有锁序：

```text
s.mu -> f.mu -> core.DataFile
```

1. 在 `s.mu` 下复核 closed、session principal、session 容量和 handle 归属。
2. 在同一 `s.mu` 覆盖内检查 setattr/truncate/discard 的活动 writer lease；冲突仍返回 `EAGAIN`。
3. 尝试取得 `f.mu`。成功时立即释放 `s.mu`，随后只持该 inode 的 `f.mu` 调用 core。
4. 未取得 `f.mu` 时释放 `s.mu`，按 context 等待后重新走完整 admission；取消不会在未重新核对 handle/session 的情况下执行请求。
5. `defer f.mu.Unlock()` 只访问已 pin 的共享文件；函数不再重新取得 `s.mu`，避免反向锁序。

`closeSession`、`file.close*`、`Server.Close`、`Quiesce`、rename/unlink 和 direct 路径仍按 `s.mu -> f.mu`。因此 close 无法在已准入的 core 调用尚未释放 `f.mu` 时 `CloseLocal`。共享文件在等待期间由状态 map 持有，只有 close 路径在取得 `f.mu` 后才删除 map 项，不存在把裸指针留在 map 外的释放窗口。

## 明确未改变

- 普通 `write.plan` 仍检查活动 lease，并在状态路径创建 plan；per-plan 数据上传尚未拆分。
- `direct.*` 仍由直接写租约、Store reservation/canonical Ref、Authority admission、metadata CAS 和 post-commit Sync 串行化。
- `file.close*` 仍先同步/关闭共享 DataFile，再撤销 lease/plan 和 handle；失败仍保留资源供新 context 重试。
- 全局 `sync`、`sync_metadata`、rename/unlink/create/open 和 session close 仍持有原状态锁。
- 确认等级、RF3、RAID/EC、卷格式、wire 协议和缓存一致性语义均未修改。

## 确定性回归

新增测试使用真实 `net/http` + WebSocket 文件服务、真实 core Local backend，并在共享 DataFile 前注入会阻塞的 `Sync`：

- `TestBlockedFileSyncDoesNotHoldServerState`：一个文件的 `file.sync` 阻塞时，另一个文件的 `file.truncate` 必须完成。
- `TestCanceledFileOperationStopsWaitingForFileLock`：同一文件已有阻塞操作时，第二个请求的 context 到期必须停止等待文件锁，不能无限挂起。

这些测试验证状态锁不再覆盖 core 调用和取消路径；它们不是集群吞吐、跨进程故障、Writer Fencing、Store/Raft 或物理持久化证据。

## 验证状态

以下命令在 2026-11-23 当前主机执行；所有 Go 命令使用 `nice -n 19`、单 CPU affinity（CPU 94/95）、`GOMAXPROCS=1`、`-p=1`，并与 disk4 的 formal evidence 运行有时间重叠。该重叠只影响性能解释，不影响功能/race 结果；本轮没有吞吐或隔离峰值声明。

```sh
CGO_ENABLED=0 GOWORK=off go test -p=1 ./fs/cluster/files -run '^(TestBlockedFileSyncDoesNotHoldServerState|TestCanceledFileOperationStopsWaitingForFileLock)$' -count=1 -v
CGO_ENABLED=0 GOWORK=off go test -p=1 ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -p=1 -race ./fs/cluster/files -count=1
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

结果：

- 两个新增确定性测试均 PASS，`ok ... 0.064s`。
- 完整 `fs/cluster/files` PASS，`ok ... 5.485s`。
- 完整目标 race PASS，`ok ... 19.656s`。
- `go vet ./fs/cluster/files` PASS。
- `CGO_ENABLED=0` Pure Go build PASS。

正式吞吐 A/B 仍需在相同数据集、相同三 Meta/RF3 拓扑和干净提交上单独运行。上述测试未启动正式集群，也没有验证 Store/Raft/Authority 的吞吐或故障恢复。

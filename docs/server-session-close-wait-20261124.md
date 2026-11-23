# 远端 session.close 等锁取消、closing 状态与失败重试

## 背景

此前 `session.close` 位于 `Server.handle` 的通用状态路径：整个会话的 epoch 轮换、
reference 关闭、handle 关闭、plan 清理和 session 删除都在持有 `s.mu` 时完成。
关闭过程中只要某个已准入的 Stat/读写持有共享文件的 `f.mu`，关闭就会无限期等待，
同时阻塞同一 namespace 内所有其他会话和 inode 的准入。

本步只改变 `session.close` 的会话级关闭路径。Quiesce、rename/unlink 的零引用清理
以及取得两把服务锁后的 core `Close*` 仍保留原边界。

## 实现

`session` 增加两个字段：

- `closing`：在 `Server.mu` 下设置。一旦开始关闭，该会话的新 `open`、计划签票、
  handle 数据操作、`file.close*`、`metadata.changes`、direct 调用和状态读都返回
  `EBADF`；不会等待关闭完成后又复用同一个会话。
- `closeMu *sync.Mutex`：每个会话一个关闭票据，串行化显式 Close 与 TTL reaper，
  避免两个关闭尝试同时关闭同一 reference/handle/plan。

`session.close` 的处理顺序：

1. 短锁复核 `closed`、session 存在性和 principal，touch 会话，设置 `closing`，
   取得该会话的 `closeMu`，然后释放 `s.mu`。
2. 持有 `closeMu` 后，在短锁内轮换 `sessionEpoch`、撤销 writer lease 和该会话已发布
   plan 的后续使用；任何在关闭前准入的 waiter 在重验 epoch 时得到 `EBADF`。
3. 逐个关闭 `inode.retain` reference；失败项保留在 map 中。
4. 对每个 handle 采用 `s.mu -> f.mu` 原锁序：短锁复核 handle/session/file 身份，
   `TryLock(f.mu)` 失败时释放 `s.mu`、按 context 等待并重试。取得两把锁后按原语义
   在 `refs == 1` 时调用 `CloseLocal`，失败保留 handle/file/refs 供重试。
5. 清理 plans；仅当本轮没有错误时删除 session。

`Server.reap` 不再在持有 `s.mu` 时执行关闭。它先记录过期 session 及其 touched
样本，再在锁外调用 `expireSession`。`expireSession` 在取得关闭票据后重新核对
touched/`closing`，避免把刚被 heartbeat 刷新的会话当成过期会话关闭。

## 语义与边界

- 失败关闭不会消费句柄或文件：session 保持 `closing`，handle、`refs` 和文件仍在，
  重试会回到同一个 `closeMu` 并重新关闭剩余资源。
- 关闭开始后，同一会话不能创建新 handle、发布新 plan 或提交 direct 操作；
  已在 core 中执行的写仍可能完成，关闭会等待其释放 `f.mu` 后再关闭文件。
- 等待 `f.mu` 期间不持有 `s.mu`，因此无关 inode/会话可继续准入。实际测试证明
  `session.close` 被一个已准入的 core `Stat` 挡在 `f.mu` 时，无关 inode 的
  `getattr` 正常返回，而该 closing 会话的新 heartbeat 得到 EBADF。
- 取得 `s.mu -> f.mu` 后调用 core `CloseLocal` 仍可能阻塞，并在此期间持有状态锁；
  reference `Close` 和 `Quiesce` 也未迁移。
- `Server.reap` 逐个串行重试过期会话；单个 core 关闭最坏占用 30 秒关闭期限，
  但不阻塞其他请求。
- 这不是跨 leader 的持久 fencing；HTTP 写计划、direct lease 等服务端代次仍以
  现有内存状态和 Authority/Store 验证为准。

## 回归

新增 `TestSessionCloseWaitRealRPCOtherInodeAndFailureRetry`，使用真实
net/http + WebSocket、真实 core/Local backend 和真实持久化重开：

- 已准入的 `getattr` 暂停在 core `Stat`（持有 `f.mu`）。
- `session.close` 在该暂停期间释放 `s.mu`；无关 inode 的 `getattr` 完成。
- 同一 closing 会话的新 `heartbeat` 返回 `EBADF`。
- 关闭进入 core `CloseLocal` 后取消请求；session/handle/`refs` 保留。
- 重试关闭成功，文件 handler 与 session 删除。
- 关闭 fixture 后重开同一磁盘目录，内容逐字节一致。

同时更新了既有 `TestReadLifecycleLastHandleClose`、`TestWaitingHandleOperationCannotSurviveSessionClose`
和 `TestReadPinRealRPCFailedCloseRetriesAndReopens` 对“关闭已准入”的观测方式；
它们不再依赖关闭操作长时间持有 `s.mu`。

新增 `TestSessionCloseCancellationWhileWaitingFileLockRetainsOwnership` 专门覆盖
取消窗口：已准入的 Stat 持有 `f.mu`，取消正在等锁的 `session.close` 后 handler
退出、core `CloseLocal` 未被进入、session/handle/`refs` 保持原 owner；显式重试
随后完成真实关闭并在磁盘重开后读回原文。

`TestExpireSessionRechecksIdleSampleAfterTicket` 在 reaper 等待会话 closeMu 期间
刷新 touched，证明 `expireSession` 取得票据后会重新核对 idle 样本，不会把活跃
会话误关；`TestExpireSessionFailureRetainsOwnersAndRetrySucceeds` 覆盖过期关闭的
CloseLocal EIO 保留 owner 和随后重试清理。

执行命令与结果（Linux `6.12.0-211.73.1.el10_2.x86_64`，Go `1.26.0 linux/amd64`）：

```text
CGO_ENABLED=0 GOWORK=off go test -p=1 ./fs/cluster/files -count=1 -timeout=180s
ok  github.com/lfhy/compactfs/fs/cluster/files  7.363s

CGO_ENABLED=1 GOWORK=off go test -race -p=1 ./fs/cluster/files -count=1 -timeout=300s
ok  github.com/lfhy/compactfs/fs/cluster/files  25.766s

CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /tmp/compactfs-session-close .
PASS
```

整仓 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test -p=2 ./... -count=1 -timeout=600s`
在同一共享 worktree 上通过；该结果不是隔离性能证据，也不覆盖真实网络分区、
旧 Writer 竞争、物理掉电或正式吞吐。

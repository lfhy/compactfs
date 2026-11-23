# session.close 不再持状态锁等待文件锁（2026-11-24）

提交：`fix(files): close sessions without holding the state lock`。

## 问题

`session.close` 与 TTL 过期回收此前在 `Server.mu` 内逐个关闭参考和句柄。
句柄路径需要 `s.mu → f.mu`，并可能调用 `CloseLocal`；只要有一个客户端文件
的 `CloseLocal` 变慢或被暂停，所有无关 inode 的打开、关闭和状态读取都被
阻塞，且取消请求无法让出状态表。

## 变更

- 会话新增 `closing` 标记与每会话 `closeMu` 票据：
  - `session.close` 先短锁校验 principal 并置 `closing`，随后释放 `s.mu`；
  - 显式关闭与 TTL 过期回收共享同一票据，不会对同一会话并发关闭；
  - 过期回收集中在短锁外逐个尝试，不再持锁 30 秒。
- 所有会话准入路径（控制 RPC、handle-data、file.close、plan、metadata.changes、
  `read.plan`/`write.plan`、HTTP `transfer` 的会话有效性判断）在 `closing`
  时返回 `EBADF`，因此关闭开始后不会被新的 epoch 操作绕过。
- 句柄关闭循环按既有 `s.mu → f.mu` 顺序：`TryLock` 失败时释放 `s.mu`，
  以 1 ms ticker 或 context 取消重试；成功后复核句柄归属、`refs` 与
  `closing`，只有 `refs == 1` 才 `CloseLocal` 并移除文件表项。
- `CloseLocal` 失败保留句柄、引用和会话；会话不删除，下一次显式关闭或过期
  回收按同一票据重试，不会把重试所有权消费掉。
- 参考（`inode.retain`）在短锁外关闭，删除表项时再短锁核对指针与 session
  未变，避免误删替代者。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1        PASS 7.465s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1  PASS 23.929s
```

新增/改写的回归：

- `close_wait_rpc_test.go`：真实 RPC 下关闭等待被暂停的共享文件时，无关
  inode 仍可推进；取消不消耗重试所有权；失败后重试成功。
- `read_pin_rpc_test.go`：在真实 `CloseLocal` 内注入暂停，关闭已准入后
  读请求必须被撤销；取消/失败后重开读回正文。
- `plan_epoch_test.go`、`read_pin_lifecycle_test.go`：等待判定改为观察
  `closing` 标记，不再以“持锁多久”推断已进入关闭路径。

## 边界

- 取得 `s.mu` 与 `f.mu` 之后的 `CloseLocal` 本身仍不响应 context；这是
  core/后端关闭的独立边界，未在本次改变。
- 本次只证真实单机 HTTP/WebSocket + Local 后端的进程内行为；不证明跨节点
  会话、网络分区、物理掉电或跨 leader fencing。
- 目标测试与 disk4 上运行中的 100k evidence 有 CPU 时间重叠，不作为吞吐证据。

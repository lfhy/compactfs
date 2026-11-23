# `direct.read` 状态锁边界（2026-11-24）

## 结果

`direct.read` 现在先在同一把 `Server.mu` 下固定会话、句柄和 `sharedFile`，取得
目标文件 `f.mu` 后释放全局状态锁，再执行 `ExternalSnapshot`、placement 引用解析
和 per-leaf 读授权签名。读授权和 Snapshot 都可能等待真实 Store/Data，但它们不会
改变 namespace、句柄、lease map、plan table 或 write epoch。

`direct.begin` 与 `direct.append` 仍留在状态路径：它们必须在 `Server.mu` 下创建
lease、plan 和分配写 epoch。本改动没有扩大写路径的并发承诺，也没有改变任何持久
确认或 fencing 边界。

## 并发与生命周期

- 会话、principal、handle、session epoch、关闭状态和 Quiesce 拒绝仍在取得
  `f.mu` 前复核；释放 `Server.mu` 前固定了同一 `sharedFile`。
- `direct.read` 是只读操作，不增加 mutation 计数，因此 Quiesce capture 期间仍可
  签发读计划。Quiesce 的逐文件 flush 使用同一 `f.mu`，不会与该读覆盖的正文快照
  并发。
- 读快照被阻塞时，其他文件的 CreateData、getattr 等状态操作可继续。取消会释放
  `f.mu`，同一句柄随后可重新取得读计划。
- 服务关闭会停止 RPC 并等待 RPC goroutine；`Close` 随后仍按原顺序等待
  `Server.mu` 和每个 `f.mu`。本改动没有把关闭流程改成可忽略在途读写。

## 回归

使用真实 WebSocket RPC、placement Store 和三个 Local Data fixture，无 mock。
新增测试暂停实际 `ExternalSnapshot`，验证阻塞期间无关 CreateData/getattr 完成、
取消及时返回、取消后重读成功，以及活动 Quiesce capture 期间读计划仍可返回。

本次提交复核命令：

```bash
CGO_ENABLED=0 GOWORK=off go test -count=3 -run '^TestDirectRead' ./fs/cluster/files/
CGO_ENABLED=1 GOWORK=off go test -race -count=1 -run '^TestDirectRead' ./fs/cluster/files/
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files/
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

结果分别为 `ok 2.172s`、`ok 6.776s`、通过和通过。负向对照在旧路径上让无关
getattr 在 2 秒探针内超时；新路径通过。该测试证明状态锁等待边界，不是吞吐基准，
也不证明跨节点读一致性、Store 故障恢复或物理持久化语义变化。

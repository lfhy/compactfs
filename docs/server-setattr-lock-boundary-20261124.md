# 缓存文件 `setattr` 状态锁边界（2026-11-24）

## 结果

对已有 `sharedFile` 的 inode，`setattr` 现在在 `Server.mu` 下完成会话、关闭状态、
session epoch、writer lease 检查并固定 `sharedFile`；取得 `f.mu` 后登记 mutation，
释放 `Server.mu`，再执行核心 `DataFile.SetAttr`。缓存命中路径的核心调用、同步和
元数据提交不再阻塞其他文件的 Create、Lookup 等状态操作。

没有 `sharedFile` 的 inode 保留原路径：仍在 `Server.mu` 下调用
`FileSystem.SetAttr`，维持与 namespace remove 的原串行关系。当前改动没有改变属性
持久化格式、确认边界、卷格式或 lease admission。

## 并发与生命周期

- 锁序保持 `Server.mu -> f.mu`。等待 `f.mu` 时释放状态锁，每次重试重新核对
  principal、closing 和 session epoch。
- 活动 writer lease 在准入时仍返回 `EAGAIN`，本改动没有放宽 lease 冲突。
- Quiesce 会等待已准入的 `setattr` mutation；活动 capture 下新的缓存命中请求返回
  `EBUSY`。
- remove、rename 和 close 等需要同一 `f.mu` 的生命周期路径会等待本次属性修改；
  本路径在取得 `f.mu` 后不再回头获取 `Server.mu`。
- 取消会释放 mutation 计数并让请求返回；取消后同一 inode 的属性修改可重新进入。

## 回归

测试使用真实 WebSocket RPC、Local backend 和真实 metadata engine，暂停实际
`DataFile.SetAttr`，不得用 mock。覆盖阻塞期间无关 CreateData/Lookup 进展、取消释放
锁和 mutation、取消后 mode 修改成功并读回。

本次提交复核：

```bash
CGO_ENABLED=0 GOWORK=off go test -count=3 -run '^TestSetattr' ./fs/cluster/files/
CGO_ENABLED=1 GOWORK=off go test -race -count=1 -run '^TestSetattr' ./fs/cluster/files/
CGO_ENABLED=0 GOWORK=off go vet ./fs/cluster/files/
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

结果分别为 `ok 0.022s`、`ok 1.046s`、通过和通过。旧路径的真实负向对照曾让无关
CreateData 在 2 秒探针内超时。该测试只证明锁等待边界，不是吞吐基准，也不证明跨节点
缓存失效或物理持久性。

# AcquireAfterRelease 原子清理内核

后续 weighted Files consumer 已完成接线和固定三对诊断 A/B，见 [Files 实现与实测](files-release-acquire-screen-20261129.md)。本报告保留独立内核步骤当时的范围与证据。

本步新增 `writerlease.Manager.AcquireAfterRelease(ctx, req, records)`，把一个新租约的规划与至多 64 个已经完成工作的 exact cleanup token 放入同一条既有 v1 acquire 决策。Files 尚未接线；本步没有文件吞吐或约 20.5397 倍写差距改善结论，正式性能、跨物理机和掉电资格仍 OPEN。

实现位于 [`acquire_after_release.go`](../fs/cluster/writerlease/acquire_after_release.go)，测试位于 [`acquire_after_release_test.go`](../fs/cluster/writerlease/acquire_after_release_test.go)。既有 `Acquire`、`ReleaseBatch`、decoder、stager 和快照实现均未修改。

## 契约与确认边界

- 调用方保有输入切片，仅须在方法初始复制期间不修改；方法不保存调用方切片。超过 `MaxReleaseBatch`（64）立即拒绝。
- Authority 的同一个 serialized prepare 中 clone committed lease state；复用 `ReleaseBatch` 的完整匹配规则：当前 ID、epoch、当前及 token 自带 fence、全部 owner/range 字段、绝对 `Expires` 必须一致。缺失、renew 后、篡改或旧 fence 的 token 忽略；只对匹配项去重，因此 stale-first 不遮蔽后续 exact token。
- 匹配项只从私有 state 移除。原 `planAcquisition` 使用一次 ratchet clock cut，保留冲突、容量、epoch 溢出规则；取得完整计划后，exact cleanup 与原过期清理 ID 合入既有 v1 `Remove` 并排序。
- 整个结果只提交一条 acquire event。conflict、取消及其他确定失败均不独立提交 cleanup，不隐式重试，不以本机状态代替 quorum/fencing。原 Authority proposal/quorum、同步 WAL、Stage/Publish 边界保持。
- 成功只在 durable commit 与 Apply 后返回。仅 `authority.ErrIndeterminate` 可携带 planned exact token，供可能已提交的新租约清理；这不表示成功，旧 cleanup 也可能已被原子清理。其他错误返回零 Record。既有 scalar Acquire 的错误返回行为不变。

paired Authority 同样通过原 `Transact`：从首个 `storeEntry` 起的失败全部经 `block` 加入 `ErrIndeterminate`；prepare/payload/提交前 context 错误为确定失败。新增真实双 Authority RPC 回归在 follower 已 durable Apply 后丢失 decide 响应，核实 planned token 返回、leader blocked/pending 和恢复后的相同结果。

为保持新 API 的可能提交 token 契约，本步也修正 HashiCorp proposal 错误映射：上游同时携带 `ErrClosed` 与 `ErrIndeterminate`/`ErrCommitted` 时，Authority 必须保留自身的 `ErrClosed` 与 `ErrIndeterminate` 两种分类；纯关闭仍为确定失败。旧 mapper 的三个混合错误回归真实失败，修复后 normal/race 通过。这里只验证错误分类；正常 `Authority.Close` 持同一 gate，没有把它描述成已复现的生产 Close 竞态。日志保留于 disk4 的 `cpfs-hashicorp-mixed-error-20261129/`。

## 验证

实现和测试基于 `b7d584b9` 的 disk4 隔离 worktree，所有测试 TMPDIR 在同一隔离根。证据根为：

```text
/srv/compactfs-xfs/disk4/cpfs-acquire-after-release-20261129.S1UaXT/evidence/
```

`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/writerlease -run '^TestAcquireAfterRelease' -count=20 -timeout=3m` 退出 0（30.138s）；对应 `CGO_ENABLED=1 ... go test -race ... -count=20 -timeout=4m` 退出 0（33.285s）。六个测试覆盖：

1. 真实 weighted single-voter Authority 一条 v1 journal/epoch 决策、原输入保留与重开回放。
2. renewed、owner/fence/expiry 篡改、缺失、旧 fence 与 stale-first 重复的 exact 匹配。
3. 64 上限、容量释放与过期清理合并。
4. conflict、invalid、已取消、规划中取消及 closed 不独立提交 cleanup。
5. 真实 Raft WAL commit 后阻住 Stage、取消调用返回 exact possible token，再放行原子 late Apply；旧 token 失效，renew 后的 owner 不被 unknown cleanup 删除。
6. 真实 paired Authority RPC peer durable Apply 后丢响应、`ErrIndeterminate` 身份与恢复。

受影响整个 writerlease 包 normal/race 分别退出 0（13.751s/15.569s）。合入 `6ebdd623` 主树后，使用短路径 disk4 TMPDIR `/srv/compactfs-xfs/disk4/q.xUCT2h` 完成受影响两包 normal（writerlease 13.885s、Authority 56.526s）与串行 race（writerlease 已通过缓存、Authority 95.317s），以及全仓 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、`go build -trimpath -o bin/compactfs .`，均退出 0。

首次根验证错误地并行运行同一 Authority 包的 normal/race 套件，race 的六个 admin migration 用例因 fixture 固定端口 `23001` 被占而失败。确认 normal 已结束、端口释放后串行重跑通过；未删除或跳过失败用例，这次调度失败不记录为 PASS。

机制负控使用私有 Go overlay，未改生产树：去掉 exact `Expires` 比较会让 renewed/altered 测试真实失败；去掉规划后 context 检查会把原本确定的 planning cancellation 交给已取消的 proposal 并返回 unknown token，使取消测试真实失败。两项均退出 1，失败原件保留。

## 独立旧 reader

不是用新方法的自回放冒充旧版本：另建 `b7d584b9` baseline worktree，仅通过 Go test overlay 加入独立 reader，不含本次生产文件。候选 producer 通过真实 weighted Authority 生成五条原 v1 命令：两个待 cleanup token、一个保留 token 及其 renewal、最后同 ID 换 owner 并精确清理两个 token 的 acquire。baseline 的原 `New` + `Replay` 读取原 journal，完整 `SnapshotState`（两条 lease、epoch/applied 均为 5）与 producer 结果一致。

独立 baseline reader normal/race 分别退出 0（0.005s/1.018s）。producer、reader、overlay JSON、journal、期望镜像与原始日志完整保留在 `evidence/legacy-reader/`。该证据证明本步 v1 acquire payload 可被指定 baseline reader 重放；不扩大为任意历史版本、跨机或掉电保证。

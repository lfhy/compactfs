# 测试基建：并行端口抢占重试（2026-12-08）

## 问题

`utils/hashicorpraft` 的 `testTCPAddr` 通过“打开 127.0.0.1:0 监听、取地址、关闭”
来预留端口；从关闭到被测 `Node.Open` 真正 bind 之间存在窗口，并行包/测试可能
抢走该端口。2026-12-08 的全量并行 `go test ./...` 曾在
`TestPrepareFreshStaticSnapshotThreeMemberGroup` 报
`listen tcp 127.0.0.1:37265: bind: address already in use`。

## 修复

只改测试：`TestPrepareFreshStaticSnapshotThreeMemberGroup` 现在在
`errors.Is(err, syscall.EADDRINUSE)` 时关闭本次已打开节点、重新生成三个成员地址、
重建 identity/snapshot 并重试，最多 5 次；其它 Open 错误仍立即失败。
产品代码、监听器所有权、Raft 身份与重放语义不变。

## 验证

`CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -run
TestPrepareFreshStaticSnapshotThreeMemberGroup -count=3` PASS 0.451s；`go vet`
同包通过。该修复不能证明所有并行端口竞争消失，只覆盖已记录用例。

## 边界

- 不改变 `testTCPAddr` 本身；其它使用者的极小窗口仍在。
- 不是生产端口分配保证，也不是跨机证据。

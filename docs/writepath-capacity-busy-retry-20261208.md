# 写路径：Data 容量拒绝的有界重试（2026-12-08）

## 触发

并发整文件矩阵（8 writer × K=8）第一次运行出现
`data HTTP 503: data service capacity exhausted`。这不是数据损坏或慢路径，而是
Data 服务的 16 个操作槽被占满后的明确前置拒绝。原实现把它直接当成写入失败，
即使调用方随后重试同一 immutable 对象也可能成功。

## 拒绝点与安全性

`fs/cluster/data/server.go` 在 `Authorize` 之后、`lockObject`、读取 body 和任何
staging 写入之前检查 `s.slots`。槽满时返回 503、`Retry-After: 1` 和
`ErrBusy`（`data service capacity exhausted`）。因此该响应证明：

- 没有读取或落盘 payload；
- 没有取得对象锁或发布 record；
- 没有产生 receipt 或任何可观察状态。

同一 `Descriptor`/`UploadID`/`AttemptID` 重新提交不会创建第二个对象身份。

## 实现

- `clusterdata.IsCapacityBusy(err)` 只匹配 503 且消息恰为 `ErrBusy`；不匹配
  authority gate 不可用等其它 503，也不匹配通用 5xx。
- `placement.Store.putReplica` 在 RF3 `uploadPrepared` 与维护重平衡的 re-upload
  中共用：最多 10 次尝试，指数退避 10ms 起、250ms 上限、半程抖动；每次重发新建
  `bytes.NewReader(payload)`，ctx 取消立即返回。
- 其它错误、超时、认证失败、未知结果仍单次返回，不重放。abort/cleanup、RF3、
  Sync、Lease/Fence、CAS 和卷格式均未改变。

## 测试

`fs/cluster/placement/busy_retry_test.go` 用真实 `clusterdata.Client` 和真实
placement store，对其中一个成员注入精确的 `ErrBusy` 响应：

- 3 次 busy 后成功：placement 记录含 3 个副本，所有成员 payload 读回一致；
- 持久 busy：10 次后返回最后一次 503（`IsCapacityBusy` 为真），不留下
  placement 记录，注入计数恰好减少 10。

`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement -count=1` PASS 9.78s；
`go test ./fs/cluster/data` PASS 4.44s。

## 证据边界

这是同宿主、进程内 fixture 的容量拒绝重试；不改变确认边界，也不证明跨机、掉电
或正式性能。32 writer × K=8 的整文件矩阵仍超过该 fixture 的可用并发（见
`docs/writepath-whole-file-concurrency-matrix-20261208.md`），保持 OPEN。

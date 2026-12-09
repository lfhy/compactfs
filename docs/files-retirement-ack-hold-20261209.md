# Files generation retirement 等待已提交控制响应（2026-12-09）

## 问题

独立 supervisor 的 HashiCorp serving-drain 生命周期在 focused race 下复现：

- leader 已应用 drain，日志有
  `Meta serving generation retired by drain id=... epoch=...`；
- 同一命令的 CLI 却得到
  `RPC transport: failed to get reader: failed to read frame header: EOF`。

这不是“命令没成功”，而是**记录已提交、响应丢失**。`Files.ServeHTTP` 把
`/v1/control` 交给 Files 自有的 `RPCServer`；Meta runtime 看到 applied drain 后
调用 `closeServices` → `Files.Close` → `RPCServer.Close`。旧 `Close` 立即
cancel 所有连接并 `CloseNow`，会把已经计算好、正在排队或写入中的响应一起丢掉。
对 begin 自动重试是错误修复：记录已经存在，重复 begin 的语义是 conflict，不是
一次新的成功操作。

## 修复

采用**限定在 retirement 窗口的 hold**，不改变通用 RPC close 语义：

- `Files.HoldRetirement()` 返回幂等 release；`Close` 在 cancel RPC 前等待所有
  hold 释放，等待受调用方 deadline 约束；
- `beginMetaServingDrain` 在 `Files.Quiesce` / Authority proposal **之前**取得
  hold，因此即使 runtime 在 apply 后立刻看到 drain 并调用 `Close`，也不会在
  ACK 前关闭连接；
- hold 在 `cluster.RPCResponseWritten(ctx)` 关闭后释放；连接先断开时由
  `ctx.Done()` 释放，不会让关闭永久挂住；
- 非 RPC 调用没有 written 通道时直接 defer release；
- `retirementClosing` 之后的 `HoldRetirement` 是 no-op，避免已经关闭的服务被
  新 hold 拖住；
- 通用 `RPCServer.Close` 保持原有的立即取消语义，`files` 包已有的 close/join
  测试不受影响。

一次全局 `CloseGraceful` 方案曾让所有已接受调用在关闭时等待，但会让无关的
Files close/join 测试等待长调用并超时；该方案已丢弃，最终实现只在“已提交控制
记录、尚未兑现响应”的 retirement 窗口加 barrier。

没有改变 RPC wire 格式、卷格式、Raft/Lease/Fencing、RF3 或 Sync/确认边界。
客户端如果在服务端写入前就断开，仍可能得到“已提交但未收到 ACK”；此时正确做法
是查询 applied `status`，而不是自动重放 begin。

## 实测

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestRetirementHold' -count=5
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1

COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_DRAIN_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' -count=3 -timeout 10m

# 同一命令改用 race 构建
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' -count=3 -timeout 15m
```

- 修复前 external-supervisor focused race 实际得到
  `failed to read frame header: EOF`（记录在 `8ca81397`）。
- `TestRetirementHold*` `-count=5` PASS 0.251s。
- `fs/cluster/files` 包 PASS 120.061s。
- external supervisor normal `-count=3` PASS 20.206s。
- external supervisor focused race `-count=3` PASS 26.271s。
- 产品二进制 SHA-256：
  `34c8dfec631f1f79f2c70ca0c9c3b6263adb98b08de30f61707eb193162268e7`。

## 边界

- 同宿主 loopback/mTLS 与 test-owned supervisor；不是生产 systemd/Kubernetes、
  跨物理机或物理掉电证据。
- 关闭等待受调用方 deadline 约束；超过 deadline 的慢客户端仍会被强制断开，
  其未写完的响应不会得到保证。
- 生产 supervisor、动态 AddVoter/RemoveServer、>3 成员、跨机、掉电、24h
  retention 与正式性能仍 OPEN。


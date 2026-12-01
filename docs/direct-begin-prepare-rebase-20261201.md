# Full-window raw begin/prepare rebase（2026-12-01）

## 范围

历史 `direct.begin_prepare` 候选（2026-11-28，基于 `c44d484`）已经移植到当前
`7e75c4bc`，并在独立 worktree 中通过完整测试。该候选只覆盖 fixed/raw、
`offset==0`、完整单窗口、无 history、显式 capability 的写入；旧 peer、部分/增长
窗口、CDC、append、压缩编码、非 weighted/不支持引擎继续使用原
`direct.begin` + `direct.prepare` 两个请求。

历史筛选曾因 c=1 中位 +4.993% 严格低于 5% 而未采纳；本次移植保留实现与测试，
但**不声称性能已达标**，需要与当前 `direct.publish_commit` 单 range 改动一起做
新的预声明 A/B。

## 行为

- `VolumeInfo.BeginPrepare` 是可选、跨重连不可变的协议能力；只在不启用
  history、启用 `publish_commit`、fixed/raw 且窗口满足条件时由服务端广告为
  true。
- `direct.begin_prepare` 在同一个控制请求中顺序执行原有两段：
  1. 原有的 begin 快照/Gate、durable writerlease Acquire、写窗口计划；
  2. 原有的 `direct.prepare` placement reservation 与 Data 上传票据。
- 只在显式 `busy`（并发计划、清理槽或冲突租约）时由客户端短暂重试；明确的
  `fallback` 才允许回到原两个 RPC。errno、传输错误、丢失 ACK、畸形响应都不
  重放或回落。
- 两段仍各自执行 fresh Gate；Acquire、Lease/Fencing、RF3 receipts、placement、
  mapping CAS、native Sync、quorum 和“确认即持久”边界未改变。
- 资源所有权：失败时只清理该请求安装的精确 lease；未知结果由租约 TTL 回收，
  不做跨请求证明。

## 移植冲突

`git apply -3` 在三个文件产生真实冲突，已手工保留当前分支能力：

- `protocol.go`：同时保留 `PublishBatch` 与新增 `BeginPrepare`。
- `reconnect.go`：能力比较和重连赋值同时保留两者的不可变性。
- `server.go`：volume 回复同时广告两者。

`direct_publish_commit.go` 直接适配到当前 `direct.publish_commit` 单 range 路径
（抽取出 `finishRawWindow`），组合 begin/prepare 成功后仍进入当前已合并的
placement+namespace range。

## 验证

worktree：`/srv/compactfs-xfs/disk4/cpfs-beginprep-rebase-20261201a`，
分支 `feat/begin-prepare-rebase`，基线 `7e75c4bc`。

通过：

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1`
- `CGO_ENABLED=0 GOWORK=off go test ./...`
- `CGO_ENABLED=0 GOWORK=off go vet ./...`
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run
  'TestDirectBeginPrepare|TestDirectPublishCommit|TestDirectFixedRawDedupUsesPrepareCanonicalRef'`

历史五个测试文件全部保留：三个新 begin/prepare 测试文件、`publish_commit`
适配断言和 fixed/raw RPC 计数回归。

## 未完成

- 绑定当前组合实现的预声明三配对 c=1 A/B 与 app commands/file 证明。
- append/CDC/history/HashiCorp 覆盖。
- 跨物理机、物理掉电和正式性能资格继续 OPEN。

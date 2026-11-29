# Files FastCDC publication batch（2026-11-30）

本步把 `Authority.TransactBatch` 和 `placement.Store.PublishBatch` 接入 Files 的
FastCDC 多叶写窗口。它只处理一个 `uploadWindow` 内已经完成 RF3 PUT 的缺失叶对象；
固定 raw、单叶 CDC、旧 peer、paired/HashiCorp capability=false 路径继续逐对象
`direct.publish`。对象发布完成后，原来的 `direct.commit` 仍单独执行 Lease、Fence、
expiry、inode CAS 和 native durable admission。

客户端只在 VolumeInfo 的不可变 `PublishBatch` capability 为 true、卷为 FastCDC 且
窗口包含至少两个叶对象时启用。一个页最多 64 个对象，客户端以包含 session、handle
和 lease 的完整 JSON request 为 256 KiB 上限；服务端在 decode 前检查原始 request，
返回值 marshal 后也检查同一上限。两端既有 RPC 4 MiB authenticated frame limit
仍然生效；当前 Files 握手没有协商通用 RPC limit，因此 256 KiB 不能被解释为 frame
limit 或跨节点协商结果。

每个页先等待三副本 PUT worker 全部返回，再按当前 durable lease 需要续租并发送
`direct.publish_batch`。服务端在调用 Store 前验完整页 receipt，拒绝重复或非本 lease
的 ObjectID；Store 返回整页 canonical 后客户端逐项核对 ID、hash、size、codec、位置
和完整引用，服务端才一次性标记页内对象已发布。任何错误、取消、坏 receipt、坏
canonical 或未知 ACK 都不会 scalar fallback、重放或提前提交 mapping；已经持久化的
对象按原 GC/abort 边界保留。

Append 的窗口续租只合并公共 lease 字段，保留该窗口的 Index、Ref 和叶引用。最后的
`direct.commit` 和旧的 final renewal 未移动。批量 capability 在 reconnect 时必须与
首次握手相同，旧 VolumeInfo 解码器会忽略新增的 `omitempty` 字段并继续 scalar lane。

## 实际验证

隔离源码和数据位于 `/srv/compactfs-xfs/disk4/cpfs-files-cdc-batch-20261130.krsf8oyb`，
主树没有修改 `/data1` 或用户服务。冻结源码清单 SHA256 为
`45e996e6f638e78a3cae2aeeeac217dbe3557eac37456e886c1c6ba6462f44f9`。

- `CGO_ENABLED=0 GOWORK=off go test -p 1 ./fs/cluster/files -run '^TestDirectPublishBatch'`
  通过，12.964819 秒，日志 SHA256
  `a56d7dd27b9057b8c6f8850e9f1253402bf3958302cb214333be1b4ab2410b17`。
- Files 全包 normal 通过，27.482 秒；Files 全包 race 使用 `CGO_ENABLED=1`、真实
  `go test -race` 通过，78.276411 秒，日志 SHA256
  `a76c6e3c8b854fa870e5ae9e17227785d4115dadf95d5cf9d6e504c7b724e21c`。
- 新测试包含单叶 scalar、CDC WriteAt/Append、多页 63/64/65 边界、全页坏回执、
  malformed/lost ACK、旧 typed VolumeInfo、MAC 篡改、低 frame limit、取消等待全部
  PUT、Quiesce/Close join，以及三 voter + 三 Local Data 的真实认证 TCP/WebSocket/HTTP
  机制夹具。三 voter 夹具是单进程测试机制证据，不是跨物理机或掉电资格；三副本
  payload 和 mapping 读回均由测试实际校验。
- 全仓 `CGO_ENABLED=0 GOWORK=off go test -p 1 ./... -count=1` 在 disk4 短 TMPDIR
  下通过。第一次使用过长的隔离 TMPDIR 时，既有 `cmd/blk` Unix socket 测试真实失败
  `bind: invalid argument`；没有改产品或放宽测试，换用短的 disk4 临时目录后重跑通过。

## 性能边界

本步没有运行正式吞吐 A/B，也没有减少固定 4 KiB 四类操作的命令数。静态预声明的
FastCDC screen 按 64 KiB 窗口、8/16/32 KiB bounds、六个 c1/c8 case 的保守上限为
35,336 条记录/ case；已有累计预算 820,180，加上六 case 后为 1,032,196，超过
1,000,000 上限。因此 screen 在生成 commands/READY 前 fail-closed，见
`/srv/compactfs-xfs/disk4/cpfs-cdc-publication-screen-20261130.A4wnL3SX`，没有
性能 PASS、吞吐结论或 20 倍差距闭合声明。现有历史约 20.5397 倍写差距仍 OPEN。

本步没有卷格式、CLI/TOML、导出协议或持久化确认边界变更；FUSE、Afero、NBD 继续
共享同一 Files direct client。生产默认仍需通过后续完整旧/新资格和分布式 rollout
验收，不能把本机 loopback/单进程机制测试当成跨物理机或掉电证据。

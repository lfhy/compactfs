# FUSE Lookup 合并当前属性查询

`Node.Lookup` 原先先调用 `Access.Lookup`，再调用 `GetAttr` 取得未提交写入的大小/时间。远端每次成功 LOOKUP 因此发送两次控制 RPC。现在由共享 `Access.Lookup` 返回当前 inode 属性与所请求的 dentry 名字，FUSE 直接使用这份结果；不改变权限、同步或缓存一致性策略。

[验证摘要](fuse-lookup-performance-20261112.json)记录 `bd972af` 基线、前后源码、原实现失败日志、实际签名 WebSocket 请求计数与上游回归。新测试放到旧产品源码时，会分别发现 Lookup 返回旧 size=0（实际已写到 4103 字节），以及一次 FUSE Lookup 发送两次 RPC；新实现返回正确的 pending 属性，成功与负查询均只发送一次 RPC。

数据为 RAM metadata/Memory backend、CPU raw codec、单客户端串行小请求；网络验证使用真实 localhost HTTP/WebSocket 与生产 files.Server/Client。大 manifest 用例含 65,536 个稀疏引用，热 Lookup 返回 Chunks=nil、零分配且不创建 staged 状态。本轮测量 RPC 数量和边界行为，没有测量业务吞吐或宣称延迟减半。

core/FUSE/files/Afero 测试与 race、全量测试、vet、纯 Go 构建通过。原先已通过的上游 002/006/088/126/245/471/637 在 bbolt/Pebble 上分别重跑，均为 7 PASS，无挂载或后台任务残留；时间戳、symlink、rename flags 和打开删除的后续修复另外记录，不能由这个小列表推导完整兼容性。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core -run '^TestLookup' -count=1
CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run '^TestRemoteLookupUsesOneRPCAndIncludesPendingAttributes$' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./export/fuse ./fs/cluster/files ./export/afero
```

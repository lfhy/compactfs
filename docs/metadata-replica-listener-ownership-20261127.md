# Eventual Meta 重启测试的端口所有权修复（2026-11-27）

修复副本离线／重开期间没有端口所有者的空窗。原全量测试在 eventual/bbolt 副本重启时实际报 `EADDRINUSE`；失败原件保留，未将其他门禁 PASS 作为覆盖它的理由。[机器记录](metadata-replica-listener-ownership-20261127.json)

[Command](../cmd/server/command.go) 新增私有 `metadataReplicaListen`，nil 保持原 `net.Listen`；[replica Run](../cmd/server/meta_eventual_replica.go) 只在原监听点选择 factory，原验证、native 打开、Serve 关闭和 RPC join→receiver/store 顺序不动。没有新增 CLI、公共分布式接口、卷格式或持久化确认等级。

[原 runtime 测试](../cmd/server/meta_eventual_runtime_test.go) 先绑定长期保留的 replica 父 TCP socket，再选 Home 地址；每次真实 Run 拥有 `FileListener` 的复制 FD，临时 File 必须关闭，服务停止并 join 后才释放父所有权。原离线写、outbox 追赶、重开、完整 namespace/RF3 读回断言保留。其余 656 个旧测试文件字节未改。

[新增测试](../cmd/server/meta_eventual_listener_test.go) 通过两轮真实 Run、认证 RPC、child listener 关闭、离线没有 HTTP ACK、父 socket 最终关闭后可重绑来检查所有权。健康探测使用自有超时 client，失败路径有界。父 socket 不 Accept 或生成应用 ACK，但内核仍可握手并排队 TCP；这不证明 endpoint 消失。原失败未记录竞争端口的实际占用者，不补写进程归因。

| 验证 | 结果 |
| --- | --- |
| 定向普通／race，最终相同源码 | PASS；包 0.716s／2.027s，wrapper 2.983s／7.948s |
| 仅忽略 listener factory 的精确负控 | 预期 FAIL，真实 syscall EADDRINUSE，恢复后重新验证 |
| 受影响 cmd/server 全包 | PASS，34.474s |
| `CGO_ENABLED=0 GOWORK=off go test ./...` | PASS，14.128s；54 包，50 cached |
| `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -count=1` | PASS，42.730s |
| `go vet ./...`／纯 Go trimpath build | PASS，0.761s／1.827s |

常规 test/vet/build 均 CGO_ENABLED=0、GOWORK=off；race CGO_ENABLED=1。实际编译器 Go1.26.0，go.mod 最低1.25.0，数据只在 disk4 隔离目录，未写 /data1。V 完整门禁串行执行，没有与产品负载重叠。源码绑定 1378 Go/module 输入、SHA `f3557fe87076af174061264cb764538a5b4c9bb2c716b7b7b4c96f7787ab2b7e`；生产两文件 patch SHA `65d5b2eef422bc8c2444d6de3dd209fbad62dd0dc0b9292517e20384c6af01c6`。

原 U namespace 候选的 affected 与 weighted/Hashi 普通及实际 race 产品曾通过，但首次全量 FAIL 仍使 U 整体资格 INCOMPLETE；截至本修复，U A/B 0 build、0 timed case、0 audit。U 原冻结源和失败证据保留；下一步以 V 独立提交的新 HEAD 新建候选 worktree，恢复原优化后重跑门禁、产品和原门槛的三对筛选。

[原始证据索引](/srv/compactfs-xfs/disk4/cpfs-eventual-listener-ownership-20261127.s4ppie56/final-evidence-index.json) 保存源码、首次失败、负控和门禁绑定；索引不包含未来提交或公开报告以避免循环引用。

本步是测试端口所有权与私有注入边界修复，没有吞吐改善声明，也不授予跨物理机、掉电、正式旧新性能或完整 Multi-Writer 验收资格。其他 fixture 的预选端口空窗仍须按实际失败独立处理。

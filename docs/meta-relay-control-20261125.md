# Meta 进程网络夹具控制面

`cmd/server/meta_network_partition_process_test.go` 的 `metaPartitionRelay` 只属于
Linux opt-in 的真实产品进程回归。它在接受连接后把 backend TCP 拨号放在 relay 状态锁之外；拨号完成后重新检查
`blocked` 与 `closed`，如果故障注入或清理已发生，就关闭两端而不登记连接。

这消除了“慢 backend 拨号持锁，`SetBlocked`/`Close` 等待拨号超时”的控制面串行点。`TestMetaPartitionRelaySetBlockedDoesNotWaitForBackendDial`
用可控的阻塞拨号覆盖该时序，并在纯 Go 与 race 模式重复运行。

该改动只影响测试夹具，不改变 CompactFS 产品网络或持久化语义。relay 仍是同机 loopback 的测试拥有端点；它不能证明
跨物理机、内核 netfilter、交换机故障或掉电行为。

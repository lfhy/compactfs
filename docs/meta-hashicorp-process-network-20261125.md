# HashiCorp Meta 独立进程网络 gate

Linux opt-in `cmd/server/TestMetaHashiCorpNetworkIsolationRealProcess` 启动真实产品二进制的三份 Meta 和三份 Data。
每个 Meta 的 `hashicorp-raft` static member address 都是测试自有 TCP relay，relay backend 才是该进程实际绑定的
mTLS listener；证书、CA、pin、group/generation 和角色 JSON 都由生产命令行组装路径加载。Meta HTTP listener 绑定
独立的 loopback 地址，作为状态和文件控制面，不与 Raft relay 混用。

故障序列是：

1. 写入并读回基线文件；阻断一个 follower 的 HashiCorp relay，确认其 PID 存活且 applied watermark 不推进，另外两
   个 voter 继续提交；同时要求 relay 观察到实际拒绝的连接尝试。恢复 relay 后要求同一 relay 接受新连接，再确认
   follower 追赶。
2. 阻断两个 peer relay，等待所有 Meta 失去 active leader，再对保留的 HTTP endpoint 发起写入；Create/Write/Sync
   必须失败。恢复 relay 后终止旧 leader，剩余 voter 选出新 leader；随后用同一 state、同一 relay 地址重开旧
   Meta，确认 native domain 重建、committed tail 追赶，并读写全部已提交文件。

运行命令（测试数据根默认是 disk4，可用 `CPFS_META_HASHICORP_PROCESS_WORK_ROOT` 指定另一个 disk2/disk4 隔离目录）：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CPFS_META_RESTART_BINARY=$PWD/bin/compactfs \
CPFS_META_HASHICORP_PROCESS=1 \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationRealProcess$' -count=1 -v
```

该 gate 是同机 loopback 上的独立 PID/TCP relay 证据；HTTP 控制面仍可达，不能把它写成整机网络分区、跨物理机、交换机
故障或物理掉电证明。HashiCorp native snapshot/migration、成员动态变更和证书轮换仍由其他 gate/ISSUES 跟踪。

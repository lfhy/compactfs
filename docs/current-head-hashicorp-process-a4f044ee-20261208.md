# 当前 HEAD 的 HashiCorp 产品集群复跑（2026-12-08）

绑定：源码 `a4f044ee`（该提交只含文档；产品代码与 `6d6e75ec` 相同），
`bin/compactfs` SHA-256
`92e2849170fd2d9dd11c1d44d1771f9342f02182b13a214c9c37ff152b006e1c`。
纯 Go 构建：`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`。

## 跑了什么

```text
mkdir -p /srv/compactfs-xfs/disk4/cpfs-goal-20261208
CGO_ENABLED=0 GOWORK=off \
COMPACTFS_META_HASHICORP_PROCESS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208 \
go test ./cmd/server -run '^TestMetaHashiCorpNetworkIsolationRealProcess$' \
  -count=1 -timeout 10m -v
```

结果：`--- PASS: TestMetaHashiCorpNetworkIsolationRealProcess (5.27s)`，
`ok github.com/lfhy/compactfs/cmd/server 5.290s`，日志保留在
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/meta-hashicorp-process-20261208.log`。

## 这次覆盖到的内容

- 三个真实 `compactfs server meta` 进程 + 三个真实 `server data` 进程，全部通过
  `--consensus-engine=hashicorp-raft` 与 mTLS CA/证书/私钥/ServerName/成员 pin
  参数启动；这是产品 CLI 组装，不是测试内直接构造 `Authority`。
- 三个成员各自的 HashiCorp Raft 监听经过 loopback 分区 relay；隔离一个 follower
  后，主多数派仍完成 `CreateData` 写读回，被隔离的 follower 在恢复前不能推进，
  恢复后通过 relay accepted 计数确认追平。
- 同时阻断多数派（两个 peer relay）后，集群不再保留 active leader，`CreateData`
  必须被拒绝；恢复 relay 后重新选出 leader 并可读回先前写入的 `majority.bin`。

## 边界

- 同宿主 loopback relay 分区，不是 veth/netns + iptables 的命名空间级隔离，更不是
  跨物理机网络；不能据此宣称跨机或真实链路故障。
- 无物理掉电、无 torn write、无磁盘热插拔。
- 该测试是 opt-in（需要显式环境变量和已构建二进制），不作为常规 CI 的默认证据。
- 不涉及 offline conversion executor、started rollback 或正式性能；这些仍在五条
  优先线的计划里单列 OPEN。


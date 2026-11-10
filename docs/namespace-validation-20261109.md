# 多用户命名空间隔离回归

本页保留当时源码快照的包名、版本和测量记录；下方当前复现命令与源码导航已按现有目录调整。

本轮验证可选多用户、同空间多组 AK/SK 及完整的授权/恢复边界。[部署与架构](namespace-multiuser.md)描述当前接口；[原始进程报告](namespace-validation-20261109.json)保存命令、目录、二进制摘要及结果。本轮没有跨机吞吐结论。

## 独立进程与真实 FUSE

最终产品二进制 BLAKE2b 为 `3acdb80508495a671ed1617afa6e6896ca5bf73e3658216c1e8b7371d5078325464a6462e4245228fed8b98668b5db4bd6d36e68cd68a21cd2cae2a1ff2c5600`。在 `/data1/compactfs-gateway-regression-0vskbj5a` 的隔离 HOME 运行三网关、独立 Auth、单 Meta、三个 RF3 Data 和真实 FUSE 客户端，全部通过：

- 默认、team-a、team-b 为三个不同 VolumeID；team-a 两组 AK 和 reader 指向同一个卷。
- team-a 两组 AK 互见写入；team-a/team-b 使用相同路径，实际 inode 均为 2，读回内容仍各自正确。reader 可读，truncate/create/rename 拒绝。
- 错 SK、正确 AK/SK 但错误 NamespaceID 预期都在发布 FUSE 前失败，进程返回 1。
- direct 与 proxy 经过不同网关完整读回固定种子不可压缩 4 MiB 数据；raw、1 MiB chunk、backend fsync，最终各 Data 均有 14 个实体。
- SIGKILL Auth 后，新挂载身份查询失败，既有会话的新 STS 失败。使用原代数状态重启 Auth 后，各空间原内容和新写均正确，新连接仍隔离。
- SIGKILL 网关 C 后，不重新 join，从端口实例 TOML 恢复 peers 并重新挂载成功。
- SIGKILL Meta 后，从原 namespace/placement 数据库重启，再分别挂载各空间；文件、隔离和全部 NamespaceID/VolumeID 保持不变。

本轮挂载与进程均由脚本持有并清理。拓扑是单物理主机、回环 TCP、raw CPU；上述进程测试不包含 Meta standby 或硬件加速卡，也不解释为跨物理机吞吐。

## 真实 HTTP、主备及三种导出

`cmd.TestPairedMetaOnlineBackupIndependentRestoreAndRestart/multi-user=true` 使用双 Meta、三个 Data 的生产 runtime 与真实 TCP，在三个空间写入并由多组 AK 交叉读回。管理员协调备份得到 v2 manifest 和全部空间清单；两份在线 Meta 根目录丢失后，离线恢复新目录、提高 epoch、重建同步主备并收齐 Data gate ACK，全部空间内容和新写正常。

`fs/clusterfs` 的三 Data/RF3 回归验证跨空间 inode、伪造 namespace 字段、窃取句柄/会话、HTTP plan 和 Data STS、direct.prepare descriptor 都不能越过归属。`cmd` 额外用签名本身有效但空间不匹配的 Data/Compute 请求验证拒绝，节点注册测试拒绝旧协议。压缩包的真实 HTTP 测试核对非默认 Job v2、签名 proof 和完整解码结果，避免把 CPU 回退当成远程成功。

`fs/option.TestRemoteNamespaceOptionsReachAllExports` 经真实 WS/HTTP stream 验证 Afero 路径读写、blk 同名卷读写/flush、FUSE Node/Handle 访问，以及重连和错误凭据空间断言。它不申请内核 NBD 设备；真实内核 FUSE 由上述进程脚本覆盖。

metadata 在 memory/bbolt/Pebble 上覆盖独立根目录、inode 分配、卷 ID、分页、借用 Close 与持久 catalog。备份还覆盖漏空间、跨空间 placement、缺失引用、隐藏 staged/history journal 的拒绝；旧单卷打开及维护不能把共享库伪装成单卷。

## 验证与复现

全仓纯 Go test、vet、构建通过；涉及身份、文件服务、存储、备份、metadata、SDK 导出和压缩的包级 race 全部通过。

```bash
CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout=240s
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./fs/cluster \
  ./fs/cluster/auth ./fs/cluster/files ./fs/cluster/data ./fs/cluster/placement \
  ./fs/cluster/backup ./fs/meta ./fs/option ./codec/cluster -count=1
python3 scripts/verify-gateway-cluster.py --binary bin/compactfs --mib 4 --namespaces
```

本次身份仍由初始化生成的私有 JSON 管理，不提供在线账户 CRUD 或单 AK 即时撤销；协调备份需另行保留 Auth 身份/代数状态及 Data 实体。

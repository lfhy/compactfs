# 分布式 v1 回归与性能

已接通 Meta 同步主备、RF3 Data 直连/代理、独立 Gateway、远程压缩调度和协调备份恢复。[部署与切换步骤](distributed-runtime.md)描述确认边界，[原始结果](distributed-v1-validation-20261109.json)保存二进制摘要、各轮目录、计时及校验。初始单 Meta stream 实现的[历史报告](distributed-validation-20261109.md)保留原始证据。

## 验证范围

- 实际产品进程、真实 FUSE：两客户端跨 Meta/Gateway 读写、并发不同范围覆盖、rename、稀疏、truncate；杀掉一个 Data 后完整读回，RF3 新写拒绝降级，Meta SIGKILL/重启后新客户端读回。direct 和 proxy 均通过。
- 两 Meta 实际进程：两侧相同 committed/applied/hash；主节点 SIGKILL 后备用不自动服务；执行仅操作本次 PID 的外部 fencer，提升备用；缺替换 standby 时仍 503；空库完整重放 WAL，三个 Data 持久确认新 epoch/incarnation；新 FUSE 客户端读取旧数据并确认新写/rename，新主再次 SIGKILL/重启仍完整读回。8 MiB 样本 seq 38→76。
- 压缩实际进程：CPU gzip 服务发现，direct/proxy 各完成真实远程编码、RF3 确认和完整读回。proxy 客户端仅允许连接 Gateway，观测到 `/nodes/compute-1/v1/compute/encode`。停压缩进程产生真实失败，客户端回退同格式 CPU；旧 STS 在 epoch 更新后被拒绝，新 STS 编码成功，用旧配置重启服务仍保留新 gate。服务二进制与测试同时开启 race 的回归也通过。
- 备份使用两个生产 Meta runtime、三个 Data runtime、真实 TCP/Local/bbolt，在一个测试进程中运行：在线 create、独立发现、移走两套原库、双份新 epoch 恢复、重启、Data gate ACK、完整读回及再次写入；连续三轮通过。损坏镜像、缺失全部对象副本、未排空 raw、未知格式和拒绝覆盖另有失败回归。此项不是五个独立 OS 进程的压测。
- 包级真实 HTTP 验证仅公网入口可达的直连写、签名 HEAD 选择与缓存、快速坏签名不能胜出、完整覆盖只有三个 PUT、旧票据撤销、取消和资源释放。历史开启时，外部写入保留 preimage，历史记录或 namespace 提交失败不替换旧引用。

另有四 Data 延迟启动回归：前三注册后主 Meta 保持初始化且不退出，第四注册并确认门禁后完成 RF3 读写；使用旧的仅等待三节点代码时，该测试明确失败。初始化配置提前失败时也验证注入 codec 恰好关闭一次。

本轮修复了旧 chunk job 在 namespace I/O 后误删新 active job 的竞态，增加了确定性回归；还修正了把全局 WAL 序号误当作单域连续序号的问题，并验证 standby 持久证明和重新激活时的身份。

## 同确认边界对比

Linux 6.12、Go 1.26.0、Xeon Gold 6336Y、96 逻辑 CPU；同一物理主机与磁盘，回环 TCP。每轮新 `/data1` 目录，计时前生成固定种子的 32 MiB 不可压缩数据；raw、1 MiB 窗口、无 staging/编码/解码应用缓存，保留 OS page cache。一个顺序写入者、两个 FUSE 客户端，每个对象三个并行持久上传。

下面是三轮中位数，指标包含 Write 返回、另一个客户端的完整校验读取和随后 backend fsync；各阶段秒数保存在 JSON。A/B 使用冻结的 baseline/optimized 二进制，并保存各自摘要；两组都是单 Meta 的 RF3+本地 namespace/placement 同步，不能作为双 Meta 的对比数字。

| 应用 write 大小 | 优化前 MiB/s | 优化后 MiB/s | 增幅 |
| --- | ---: | ---: | ---: |
| 128 KiB | 22.19 | 27.45 | 23.7% |
| 1 MiB | 59.01 | 75.20 | 27.4% |

优化保留完整性和确认边界：raw fixed 窗口直接借用本次请求拥有的不可变字节直到全部 RF3 上传退出，省去临时 Memory backend 的多次复制；单叶读取直接转移已完整验证的字节；完整覆盖不需要读取旧对象或签发旧对象读票据。压缩/CDC 仍使用现有 chunk.Store 和版本化 manifest。

128 KiB 对 1 MiB 不可变窗口的小写仍有重建/重新上传放大，每次 Write 必须确认后下一次才能继续；三份对象/descriptor 与 namespace/placement 同步、控制 RPC 往返和 Meta 状态全局锁仍有成本。应用 1 MiB write 也可能被 FUSE 拆分，对象计数以 JSON 为准。不同 write 大小不构成同工作负载的优化倍数。

这些结果没有隔离宿主所有其他负载，不代表跨机带宽、冷盘或 FPGA 性能。远程 FPGA 复用既有 worker 接口，本轮实际压缩测试使用 CPU；真实卡和物理多主机的性能需在对应环境测量。S3 备份复用现有 backend，本轮恢复验证使用 Local。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/verify-cluster.py --binary bin/compactfs --mib 32 --data-route direct
python3 scripts/verify-cluster.py --binary bin/compactfs --mib 32 --data-route proxy
python3 scripts/verify-cluster-ha.py --binary bin/compactfs --mib 8
CGO_ENABLED=0 GOWORK=off go test ./cmd/... \
  -run '^TestPairedMetaOnlineBackupIndependentRestoreAndRestart$' -count=3
CPFS_COMPUTE_BINARY="$PWD/bin/compactfs" CPFS_COMPUTE_WORK_ROOT=/data1 \
  CGO_ENABLED=0 GOWORK=off go test ./cmd/... \
  -run '^TestComputeRealProcessesDiscoveryProxyAndFallback$' -count=1 -v
```

并发/生命周期相关的 cmd、codec/cluster、cluster/data/store/fs/meta/backup、core、meta、option 和三个 export 均完成 race；最终全仓 test、vet 和纯 Go build 通过。脚本只操作本次目录、进程和挂载，不变更既有设备或挂载。

v1 没有自动选主、自动物理节点隔离、集群 GC、自动修复或在线迁移。门禁以执行成功的外部 fencer 为前提；Gateway upstream 需要显式切换，客户端重新连接。上述限制与已验证功能分开记录。

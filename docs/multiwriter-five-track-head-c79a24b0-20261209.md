# Multi-Writer 五条线当前 HEAD 复核（`c79a24b0`，2026-12-09）

本记录只报告在本轮写路径/Authority/CLI 提交之后，对既有 scoped 门禁的重新
执行结果；不新增跨机、掉电、24h 或正式性能结论。产品二进制由当前工作树
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 构建，
SHA-256 `dde914d9b43feb8c26eb3f636ae3e9ff8d7c06c26a3852982659a5f868e60043`。

## 1. HashiCorp 生产切换（同宿主外部 supervisor，scoped）

```bash
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_DRAIN_WORK_ROOT=<disk4 隔离根> \
go test ./cmd/server -run TestMetaHashiCorpServingDrainExternalProcessLifecycle -count=1 -v
```

PASS 6.39s。真实三个 `hashicorp-raft` Meta（mTLS、peer pin）加三个 RF3 Data，
由独立 test-owned supervisor 进程持有 start/kill/restart/shutdown：

- 初始 leader `meta-3` term 2 经真实 Files quiesce proof 记录 drain；
- drain 后业务 admission 返回 `EBUSY`；
- SIGKILL 后 `meta-2` term 3 当选，重启的 `meta-3` 追平
  `last=16/applied=16` 并经 replacement 再提交到 `last=22`，保留原 drain；
- 第二次 SIGKILL 后 drained `meta-3` term 4 当选但 `/healthz` 503、
  Files 不发布；
- 精确 End 后 `meta-3` term 4 重新激活，新写/读与 baseline/rejoin 读回成功。

边界：同宿主多进程 + test-owned supervisor，不是 systemd/K8s/operator，
不是跨机、掉电、24h 或正式性能。server 端 follower forwarding、动态成员、
>3 成员仍 OPEN。

## 2. started-rollback 真实生命周期（同宿主产品 ELF，scoped）

```bash
COMPACTFS_META_FIRST_START_SERVING_ROOT=<disk4 隔离根> \
COMPACTFS_META_STARTED_ROLLBACK_FULL=1 \
go test ./cmd/server -run TestMetaFirstStartServingWeightedToHashiCorpProcesses -count=1 -v
```

PASS 8.07s。这是既有 full started-rollback 门禁：真实三 Meta + 三 RF3 Data
产品进程走 `owner_drained → target_stopped + proof → control copies →
control-only Meta → proof-bound quarantine → closed`，并覆盖 target stop 与
target proof 的恢复路径。仍是同宿主、test fixture 持有进程生命周期；
生产 supervisor 编排、>3 成员、跨机、掉电、24h 与正式性能 OPEN。

## 3. 写路径性能（同宿主 fixture，诊断 A/B）

见 `docs/writepath-fused-release-publish-20261209.md` 的 8/32 writer 表：
fused release 把 `proposals/file` 从约 2.27 降到约 2.01，但 `entries/file`
从约 4.27 升到约 5.01，总命令数未降，吞吐在噪声范围（+1.3~4.5%）。
`meta-commits/file 2.000`、`meta-syncs/file 3.000` 不变。结论：proposal
边界收敛已被证明，净性能收益未被证明；不要把它当作“更快”的资格。
产品多进程 direct profile 的 fused/off A/B 仍 OPEN。

## 4. RAID/EC 在线故障与重建期间写入（真实 Local 目录，scoped）

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run TestArrayRealLocalOnlineFaultWritesDuringRebuild -count=3
```

PASS 1.657s（3 次）。覆盖 `raid10` 与 `ec(k=4,m=2)`：替换成员的后台重建
初始化 superblock 后，把 `m2` 整体移走并声明 unavailable；选中 `m2` 的写
必须 `ErrArrayUnavailable` 且无 record，不选 `m2` 的 4-writer 并发写成功并
读回；两故障并存时 18 个 seed 全部读回，重建 `complete/Failed=0` 且
pending 只列 `m2`；恢复 `m2` 后同一 state 目录补齐并逐字节读回。仍是同宿主
真实 `backend.Local` 目录 + 注入 detach，不是物理 EIO/热插拔/撕裂写/跨机/
掉电。

## 5. direct/session 门禁（真实 iptables/netns，scoped）

```bash
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=<disk4 隔离根> \
go test ./cmd/server -run TestMetaHashiCorpIptablesNetworkIsolationNetNS -count=1 -v
```

PASS 8.44s。真实三进程 HashiCorp Meta + 三 RF3 Data + iptables 分区：
旧 session 在 replacement leader 上 `direct.begin`/`direct.commit`/
`direct.publish_commit` 全部 `EBADF`，leases=0；旧 plan 的 fence 从 2 前进到
3，旧 commit `ESTALE`，replacement mapping 读回；随后 native admission 拒绝
fence=3 的旧 live plan（term 4），原 local lookup/mapping/watermark/baseline
不变。仍是同宿主 iptables 隔离；生产 24h retention、动态成员、跨机、掉电与
正式性能 OPEN。

## 结论

本轮可以诚实声明的推进：写路径 fused release 产品接线与 A/B 诊断、serving
drain CLI 配置内 leader 发现、并在当前产品 ELF 上重跑 HashiCorp 外部
supervisor drain、started-rollback full、RAID/EC 在线故障、direct/session
iptables 四个既有 scoped 门禁。不能声明五条线全部完成：生产 supervisor、
server 端 follower forwarding、动态成员/>3、物理 EIO/热插拔/撕裂写、24h、
跨机、物理掉电与正式性能仍是 OPEN 或外部阻塞。


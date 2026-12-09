# 写路径 current-HEAD CPU profile：Meta fsync 与两块 bbolt 事务（2026-12-10）

## 目的与范围

这是 P1 的第一步：先取得 clean `4ebfedb4` 上真实 10k × 4 KiB、8 writer 的
CPU/阻塞证据，再决定改什么。它不是正式性能资格；同宿主 loopback，单次
diagnostic。

## 运行

```bash
python3 -u scripts/benchmark-multiwriter.py \
  --profile writepath --writepath-files 10000 --writepath-writers 8 \
  --pprof --build-binary --work-root /srv/compactfs-xfs/disk4
```

- 产品 ELF：`614395c38d266407f9e5fa6be8796c832590f8df9aec45675b33430c9b5f30bf`
- 报告根：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-qm5qn3ff`
- `report.json` SHA-256：
  `9cb1fd268dbf9426e2b75961fde0d4b32a91b176e66287af40e0696a4211acee`
- summary SHA-256：
  `98a41ea46d48ffe82e638a8d738332051c66ba36e6136d3cb46a896cbae3ad28`
- stage：`writepath-write-n10000-c8`，`ops=10000`、`wall=77.610s`、
  `p50=48652us`、`p95=75214us`、`p99=89888us`、0 failures。
- pprof 监听：meta=`45661,37277,44129`、data=`53373,56827,49321`。
- 采集：leader `meta-1` 与 `data-1` 各 20s CPU profile：
  `/srv/compactfs-xfs/disk4/profile-4ebfedb4/pprof/{meta-1,data-1}-cpu.pb.gz`

## Meta leader profile（20s，22.25s samples，111%）

按 cumulative 排序的主要项：

| 项 | cum% | 说明 |
|---|---:|---|
| `raft.(*Node).applyCommitted` / `runApply` | 24.6% | 本地 FSM apply 总时间 |
| `authority.applyWeightedBatch` | 23.2% | 其中 native range/WAL suffix 路径 |
| `bbolt.(*DB).Update` | 24.8% | 两个 Authority 事务入口 |
| `bbolt.(*Tx).Commit` | 21.3% | 其中 `fdatasync` 14.4% |
| `authority.applyNativeRangeWALSuffix` | 9.6% | placement→namespace→writerlease 尾 |
| `authority.applyNativeWALSuffix` | 8.7% | namespace→writerlease 尾 |
| `raft.(*Node).persistStateLocked` | 7.2% | Raft 自身日志持久化 |
| `raft.(*Node).replicatePeer` | 10.6% | follower 复制 |
| `encoding/json.Unmarshal` | 6.7% | Authority/RPC 解码 |
| GC background (`gcBgMarkWorker`/`gcDrain`) | 18–19% | 分配压力 |

结论：

- Meta 已启用的 native range 仍对每个 range 做 **两次** Authority bbolt 事务：
  `storeCommittedRangeWithStatus`（journal）与 `markAppliedRange`（applied）。
  每个 whole-file 请求跨两个这样的 range，因此 4 次 Authority commit。
- `fdatasync` 是最大的单点可归因成本；Raft 自身 `persistState` 是共识持久化，
  不能去掉。
- Data 侧只用了约 0.2 核（4.09s/20s），`Local.PutImmutable` 32%、
  `os.File.Sync` 24%、`open` 14%；Data 不是当前吞吐瓶颈。
- GC 与 JSON 是次要项；单独优化它们不足以解释约 6ms/文件的串行化成本。

## 候选与边界

**候选 O1（profile 驱动）**：对显式注册的 weighted native range，延迟本地
journal 写入，把“journal + applied”合并成一次 bbolt 事务；native Apply/Sync
与 Raft quorum 不变，确认点仍是 quorum + native Sync + applied 状态持久化。
崩溃前若只完成 native Apply、尚未写 Authority 状态，Raft 日志仍是 quorum
durable 的，重启由 FSM 重放；必须用 SIGKILL 前缀测试证明每个窗口。

**不候选**：

- 关闭 Sync、RF3、Lease/Fencing/CAS 换吞吐。
- 把 namespace native bss 的逐命令 Sync 合并掉。
- 用进程内 mutex/TTL 代替共识。
- 把 Data 的 `os.File.Sync` 去掉。

本 profile 只证明 O1 的动机；O1 的实现、crash-prefix 测试与同 ELF A/B 尚未
完成，不能提前声明收益。

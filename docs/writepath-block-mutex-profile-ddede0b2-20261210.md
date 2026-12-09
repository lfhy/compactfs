# 写路径 block/mutex profile：Server.mu 长临界区是当前最大可归因等待（2026-12-10）

本记录是 P1 的第二步：在 clean `ddede0b2` 上对真实产品 ELF 的 10k×4 KiB c8
写路径同时采集 Meta leader 与 Data-1 的 block/mutex profile。它是同宿主
loopback 诊断，不是正式性能，也不是跨机/掉电证据。

## 运行

```bash
python3 -u scripts/benchmark-multiwriter.py \
  --profile writepath --writepath-files 10000 --writepath-writers 8 \
  --pprof --pprof-runtime --build-binary \
  --work-root /srv/compactfs-xfs/disk4/writepath-block-20261210
```

- 产品 ELF 由 clean `ddede0b2` 构建。
- 集群：三 Meta（weighted）+ 三 RF3 Data；leader 为 `meta-2`。
- stage：`writepath-write-n10000-c8`，`wall=78.455s`、`p50=48,652us`、
  `p95=76,719us`、`p99=89,888us`、0 failures。
- report：`.../cpfs-multiwriter-benchmark-2ghoqq97/report.json`
  SHA-256 `8cfee0a3ce4b17952b4f287c0c8b8984101cc825b5576c59bb0aec70574a305a`。
- profile：
  `.../writepath-block-20261210/profiles/meta-2-{block,mutex}.pb.gz`、
  `data-1-{block,mutex}.pb.gz`（各 15s，写阶段内采集）。

## 结果

Meta-2 mutex（15.02s wall，总 contention 14.47s）：

| 归因 | cum | 说明 |
|---|---:|---|
| `Mutex.Unlock` | 9,925.73ms (68.6%) | 竞争集中在普通 mutex |
| `RWMutex.RUnlock` | 4,254.42ms (29.4%) | 其余为读锁 |
| `Server.handle` → `handleLegacyDirect` | 7,264.61ms (50.2%) | 发布/关闭路径 |
| `Server.handleCreateDataPrepare` | 4,567.32ms (31.6%) | 其中 create-with-lease 4,554ms |
| `publishCommitCloseDirect` | 251ms (1.7%) | 直接采样少，但堆栈归属在 handle 内 |

Meta-2 block（15.01s wall；delay 是累计所有 goroutine 的等待，含空闲 select）：

| 调用点 | delay | 说明 |
|---|---:|---|
| `runtime.selectgo` | 533.83s (95.0%) | 多数为网络/通道空闲等待 |
| `files.lockContext` | 68.77s (12.2%) | **全部为 `s.mu`**，非空闲 |
| └ `Server.handle` | 28.35s | dispatcher/legacy direct |
| └ `handleCreateDataWithLease` | 19.39s | 等 `s.mu` |
| └ `handleDirectPrepare` | 18.40s | 等 `s.mu` |
| └ `directBegin` | 2.12s | 等 `s.mu` |
| `files.(*Server).reap` | 14.94s | 到期清理等待 |
| `leaseTurnover.ReleaseBatch` | 12.83s | 等 `s.mu` |
| `Authority.acquire` | 13.89s | Authority 全局 gate |
| `ProposeBatchInTerm` | 10.69s | 等 Raft proposal gate |
| `metaFileGate.run/Do` | 14.90s/6.62s | serving gate |
| `BoltEngine.syncLoop` | 14.99s | 空闲 select（非瓶颈） |
| `runWriter` | 220.24s | RPC 连接写循环空闲 select |

`grep` 全部 `lockContext` 调用点后可见：除 session ticket 与 `t.file.mu` 外，
绝大多数就是 `&s.mu`。`lockContext` 没有出现在 Data-1（Data-1 block 96% 是
RPC 连接空闲 select，mutex contention 仅约 149ms），所以当前瓶颈不在 Data。

## 结构性事实（源码）

`Server.tryLegacyDirect` 在持有 `s.mu` 时：

1. 校验 session/handle；
2. `f.mu.Lock()`；
3. 在 `defer s.mu.Unlock()` 未执行期间调用 `s.directHandle`。

`directHandle` 对 `direct.publish_commit_close` 会走
`publishCommitCloseDirect` → `Store.PublishBatchWithProof`，包含 Authority
proposal、Raft quorum/fsync、native publish 与 RF3 确认。也就是说，一个 writer
的整个发布关闭过程都在 `s.mu` 下完成；其余 7 个 writer 的 create/prepare/
publish 全在同一条 `s.mu` 队列上。c8 p50 约 48.65ms 与该串行化一致。

此前“把 f.mu 等待移出 s.mu”的候选只减少等待位置，没有改变“持有 s.mu 执行
全部 I/O”的事实，因此中立偏负是合理结果。

## 下一步候选（尚未实现）

**P1-B：legacy direct 的 file pin + 释放 `s.mu` 后执行 I/O。**

- 在 `s.mu` 下完成 session/handle/epoch 校验，增加 file pin（引用计数或
  `pinned` 状态），取得 `f` 后释放 `s.mu`；再获取 `f.mu` 执行 `directHandle`。
- 需要同时证明：session close、handle close、file retire/evict、Quiesce、
  plan 撤销与 generation 拒绝在 pin 期间不会释放 `f`；pin 结束时正确回收。
- 必须保持锁序一致，禁止 `f.mu`→`s.mu` 与 `s.mu`→`f.mu` 互逆；必要时把
  `directHandle` 内对 server 状态的读取拆成“短锁快照 + 释放”。
- 验证：现有 direct/session/quiesce/ESTALE/孤儿测试全跑；新增 close/abort/
  quiesce 与 pin 的竞态测试；SIGKILL 前缀；同 ELF 10k c8 两轮交替 A/B。
- 负收益或任何语义变化则回退并记录。

明确不做：关闭 Sync/RF3/Lease/Fencing/CAS、放宽接收确认、用 TTL 或进程内
mutex 替代共识。

## 不宣称

单次同宿主 profile、15s 窗口、loopback、三进程在同一内核；不代表跨机、
物理掉电、24h 或正式性能。上述阻塞归因是当前实现的结构性事实与 profile
相关性，不是优化收益承诺。


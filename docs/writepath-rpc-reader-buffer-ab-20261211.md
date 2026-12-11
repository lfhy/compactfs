# RPC persistent read buffer mixed c32 A/B（HEAD `ec014e40`，2026-12-11）

本记录比较 clean `f4191803` 与 `ec014e40` 的 RPC 读帧缓冲。测试是同一物理宿主、
loopback TCP、真实三 Meta + 三 RF3 Data 多进程集群上的 mixed 10,000 x 4 KiB、
24 个独立 SDK writer + 8 个独立 kernel-FUSE writer。它不构成跨物理机、物理掉电、
torn-write、24h 或正式性能资格。`/data1` 未触碰；测试数据只写 disk4。

## 1. 变更边界

`fs/cluster/rpc.go` 的 server 主读循环和 client response loop 各自持有一个
`rpcFrameReader`。它通过 `websocket.Conn.Reader` 把完整 text frame 读入可复用
`bytes.Buffer`，避免原 `Conn.Read` 每帧调用 `io.ReadAll`。握手仍使用一次性
`readFrame`。

- WebSocket read limit、最大 RPC message、text-only、JSON 与 protocol version 检查保留；
- binary frame 与旧实现一样先消费完整消息再拒绝；
- HMAC、sequence、deadline、RPC framing、wire bytes、认证、Sync/RF3/Lease/Fencing/CAS
  和确认边界未改；
- frame 超过 64 KiB 后释放 backing buffer，避免异常大 payload 长期 pin 内存；
- 新增测试覆盖正常帧、容量复用、非法 JSON/protocol 后继续、binary/oversize 后继续、
  trim 后小帧和 WebSocket read limit。

## 2. 决策

保留 `ec014e40`。八格（每臂四格）的描述性 paired median：

- wall `74.557832 -> 73.351350 s`，约 `-1.618%`；
- shared effective window `66.137306 -> 65.149646 s`，约 `-1.493%`；
- stage throughput `134.1265 -> 136.3405 files/s`，约 `+1.651%`；
- direct p50/p95/p99 约 `-0.697% / -3.726% / -5.071%`；
- FUSE p50/p95/p99 约 `-1.565% / -0.636% / -3.629%`。

变化幅度小，不是正式性能主张。保留依据是八个 fresh cluster 均完整通过、没有观察到
wall 或尾延迟回退，并且源码路径确定减少了每帧的读缓冲分配。仍不能把该差值外推为跨机、
所有并发形状或长期稳定性收益。

## 3. 精确命令

两个 clean detached source tree 分别位于证据根的 `src-old` 与 `src-new`。
每次由 benchmark runner 从对应 source 构建 ELF：

```bash
EVIDENCE=/srv/compactfs-xfs/disk4/mw-rpc-reader-ab-20261211.VzuiDO
run=1
for mode in old new new old new old old new; do
  if [ "$mode" = old ]; then
    src="$EVIDENCE/src-old"
  else
    src="$EVIDENCE/src-new"
  fi
  bin="$EVIDENCE/runner-$run-$mode"
  CGO_ENABLED=0 GOWORK=off PYTHONDONTWRITEBYTECODE=1 python3 -u -B scripts/benchmark-multiwriter.py \
    --profile mixed \
    --mixed-files 10000 \
    --mixed-direct-writers 24 \
    --mixed-fuse-writers 8 \
    --meta-publish-close-coalesce-auto \
    --source-root "$src" \
    --build-binary \
    --binary "$bin" \
    --work-root /srv/compactfs-xfs/disk4 \
    --report "$EVIDENCE/ab-report-$run-$mode.json" \
    --summary-report "$EVIDENCE/ab-summary-$run-$mode.json" \
    --min-free-gib 100 \
    --max-total-hours 2
  run=$((run + 1))
done
```

首次准备尝试未带 `--build-binary`，runner 在启动集群前按契约拒绝。该失败输出保留为
`report-1-old.json` / `summary-1-old.json`，不计 PASS；上面的成功矩阵使用
`ab-report-*` / `ab-summary-*`。

## 4. 原始结果

| 格 | 版本 | wall s | effective s | stage files/s | direct p50/p95/p99 us | FUSE p50/p95/p99 us |
|---|---|---:|---:|---:|---|---|
| 1 | old | 75.154375 | 66.559579 | 133.059 | 104682 / 154649 / 200803 | 85576 / 1171996 / 1356028 |
| 2 | new | 75.181642 | 66.569423 | 133.011 | 103407 / 150430 / 201168 | 88816 / 1162674 / 1309937 |
| 3 | new | 73.992710 | 65.869648 | 135.148 | 103618 / 157811 / 210176 | 84885 / 1185634 / 1345706 |
| 4 | old | 74.861101 | 66.390945 | 133.581 | 103683 / 158069 / 220835 | 85374 / 1176761 / 1398108 |
| 5 | new | 72.496123 | 64.386684 | 137.938 | 101085 / 147181 / 190692 | 83189 / 1169928 / 1308134 |
| 6 | old | 73.728333 | 65.304095 | 135.633 | 102117 / 147691 / 211633 | 85076 / 1153280 / 1360629 |
| 7 | old | 74.254563 | 65.883667 | 134.672 | 102244 / 154479 / 204308 | 85591 / 1175541 / 1335802 |
| 8 | new | 72.709991 | 64.429644 | 137.533 | 100425 / 143375 / 193681 | 83390 / 1130723 / 1287347 |

描述性 paired median：

| 指标 | old | new | 变化 |
|---|---:|---:|---:|
| wall | 74.557832 s | 73.351350 s | -1.618% |
| effective window | 66.137306 s | 65.149646 s | -1.493% |
| stage throughput | 134.1265 files/s | 136.3405 files/s | +1.651% |
| direct p50 | 102,963.5 us | 102,246.0 us | -0.697% |
| direct p95 | 154,564.0 us | 148,805.5 us | -3.726% |
| direct p99 | 207,970.5 us | 197,424.5 us | -5.071% |
| FUSE p50 | 85,475.0 us | 84,137.5 us | -1.565% |
| FUSE p95 | 1,173,768.5 us | 1,166,301.0 us | -0.636% |
| FUSE p99 | 1,358,328.5 us | 1,307,035.5 us | -3.629% |

八格启动 load average 从左到右为 `2.82, 10.85, 13.36, 10.62, 7.15, 11.92, 9.43,
10.68`。负载并非受控常量；顺序与宿主漂移仍混在描述性中位数中。

## 5. 完整性与清理

八格全部满足：

- `success=true`、`error=null`、stage `failures=0`；
- 每格 `10,000/10,000` success 与 `verified_operations=10,000`、full readback；
- direct 每格 `7,500/7,500` 全为 `combined` + `durable_closed`；
- FUSE 每格 `2,500/2,500` 写与全量读回；
- 每格 shared lane measured window 重叠；
- 每格三 Data 新增并逐对象 SHA-256 关联 `20,000` 个 RF3 object path；
- 每格 `41` 个 owned process 全部退出，`still_running_owned=[]`；
- 结束后独立复查无产品/benchmark 进程和 CompactFS fuse mount；
- 八格共 `80,000` 个逻辑文件完成记录，低于每独立矩阵 1,000,000 上限。

RF3 是 path-set difference 与正文 SHA 内容关联，不是逐成功写 receipt transcript，
也不证明每笔成功写在三副本上均完成持久提交。

## 6. Provenance

- old：`f4191803c6c3623f59a453d880e0aad66e0f017b`，tree
  `9a32980e623cd4159dca9921c6ee229dbbb4d0d4`；
- new：`ec014e40cd34ad0b4ac4956aa0450c025ba1afe1`，tree
  `9b109e56ae65ed530bc0c7ceb699f647a2115d44`；
- 两侧工作树 clean；
- old runner ELF SHA-256
  `3390377a170014ce149a57338233aee225380cfbe62e8bbd92c4583bd794e884`；
- new runner ELF SHA-256
  `b31178cf32a7cbfff77b602e448aac55f513988f490bcd40f94b16ec53f6822e`；
- tracked harness SHA-256
  `b0d46723b31d4742e154447b9ff75971bd0d2b66837442ace06350ae72be095e`；
- Go `go1.26.0 linux/amd64`、`CGO_ENABLED=0 GOWORK=off go build -trimpath`；
- Linux `6.12.0-211.73.1.el10_2.x86_64`、2 sockets / 96 logical CPUs、
  Intel Xeon Gold 6336Y；
- 每格 24 SDK + 8 FUSE writer、raw 4 KiB、`sync-mode=backend`、
  `metadata-engine=bbolt`、无 read cache/writeback；
- 证据根：
  `/srv/compactfs-xfs/disk4/mw-rpc-reader-ab-20261211.VzuiDO`。

## 7. 证据 SHA-256

| report | SHA-256 |
|---|---|
| 1 old | `bfc2c2f6ea56277853f3e45c24f40d9e14860f5290f893fe7b0da176e62e636b` |
| 2 new | `3edbb8db57f5ab640f7ff137e8850f82a89ba95bb0a0421573805058785c997d` |
| 3 new | `41d6decab98a7bad8340b4ddb3359fdbeb45b9c6c3d75940278fed3765f3cf72` |
| 4 old | `52ca27ae9d6fe0e5ebfdd9e483eb8135febb51e04542e6d656b5d3a6ac7426ba` |
| 5 new | `0c56c2a88ab050d0a919c85b18f731980a7fd373a0f5ef1fc14b8dcf0152025c` |
| 6 old | `698a3ddcecf8ba9f0f0268a247b9c01d828acf0a30d11194b8d6229abedb10b7` |
| 7 old | `c13d8fee1f1df7e0d8b5d54b12f3f20787a7f6608e1d07a1cf40cf2a93d72508` |
| 8 new | `6dc61a91be7ab02fc4345b3bb153a582a77a93d62f976f626862aa2b02dcbd8e` |

## 8. 仍未闭合

- 四格每臂仍是同一宿主、顺序 fresh-cluster 诊断，不是随机化重复或置信区间；
- 未覆盖 100k/1M 写路径、跨 Client/FUSE 扩展、32+ writer 长尾和 24h；
- 未覆盖跨物理机、真实网络分区、物理掉电、torn write 或 controller cache 掉电；
- 生产默认与正式性能资格不变；
- 下一次写路径优化应回到共享 Meta apply、bbolt commit/fdatasync 与 native WAL
  的调用聚合，不能再把 RPC 读缓冲微优化重复计作新收益。

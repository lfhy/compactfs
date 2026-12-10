# Clean HEAD 交错写路径 A/B：whole-file coalescing（2026-12-10）

本记录补齐此前“同一 ELF、顺序 fresh-cluster 诊断”的缺口：在 write-path 代码等价的
clean 源码上，用**单个构建产物**交错跑 off/on 各三轮，量化宿主与 leader 漂移。
没有新增协议、卷格式、Sync/RF3/Lease/Fencing/CAS 或确认边界变化；默认仍关闭
whole-file coalescing。

## 1. 源码与构建

- 代码基线与 HEAD `9db32616` 相同；唯一差异是 `c8de999e` 的纯文档提交。
- 为保持主工作树用于并行实现，benchmark 从 detached worktree
  `/srv/compactfs-xfs/disk4/worktree-writepair-c8de999e`（`c8de999e`）运行。该
  worktree 构建不带 Go VCS stamping，因此 ELF 与主树同源构建的
  `36c50243...` 仅构建元数据不同。
- 六次 invocation 全部复用同一 ELF，SHA-256
  `d1e888dda0a3594696d5419e6a0719649767a3a769921d441bb92714a4b6f4f0`，
  由每个 report 的 `binary_sha256` 独立记录。
- 早期在主树干净 `c8de999e` 上跑的一次 off（`x0-off-other-elf`，ELF
  `36c50243...`）一并保留，但不进入下表统计。

## 2. 方法

`scripts/benchmark-multiwriter.py --profile coalesce --coalesce-files 10000
--build-binary`，每格 10,000 个唯一 4 KiB 文件写入同一 flat 父目录并逐文件读回：
一个 SDK 进程内 c=1/2/4/8 个 goroutine 共享一个 Client，每格一个 fresh
三 weighted Meta + 三 RF3 Data + Gateway/Auth 集群。on 使用
`--whole-file-coalesce-window-us 25 --whole-file-coalesce-max 8`。

交错顺序（每对为一次 off、一次 on，均为独立 fresh cluster）：

| pair | 顺序 | 实际 leader |
|---|---|---|
| p1 | on → off | meta-3 / meta-1 |
| p2 | off → on | meta-1 / meta-2 |
| p3 | on → off | meta-1 / meta-1 |

每格 `durable_closed=10000`、`failures=0`、full readback 通过；24 个 cell 共
240,000 次文件创建与读回，低于每个独立矩阵 1,000,000 file/record 上限。
报告明确 `rf3_verification.status=not_run`，因此不声称每个成功写都有 RF3
receipt transcript。隔离根：
`/srv/compactfs-xfs/disk4/writepair-clean-9db32616/{p1,p2,p3}-{off,on}/`。

## 3. 结果（三轮均值，括号为单轮范围）

| client threads | off ops/s | on ops/s | ops/s 变化 | off wall s | on wall s | wall 变化 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 109.44 (108.65–110.56) | 111.30 (110.06–112.17) | **+1.70%** | 130.00 (128.73–131.50) | 126.63 (125.66–127.12) | −2.60% |
| 2 | 147.59 (146.11–150.37) | 146.13 (139.22–149.68) | **−0.99%** | 92.21 (90.52–93.53) | 93.09 (90.76–97.06) | +0.96% |
| 4 | 156.78 (154.24–159.76) | 183.78 (177.16–187.69) | **+17.23%** | 83.37 (81.91–84.82) | 73.51 (72.23–75.71) | −11.83% |
| 8 | 160.75 (158.52–162.57) | 224.48 (217.54–230.27) | **+39.64%** | 77.33 (76.89–77.85) | 59.55 (58.21–61.54) | −22.99% |

延迟（三轮均值，单位 µs）：

| c | off p50 | on p50 | off p99 | on p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 8,920 | 8,920 | 12,835 | 12,246 |
| 2 | 12,909 | 13,169 | 21,769 | 27,412 |
| 4 | 24,979 | 20,902 | 42,659 | 42,116 |
| 8 | 48,016 | 35,349 | 89,900 | 54,811 |

## 4. 结论

- c=8 的最宽并发在 clean 交错重复中稳定保留收益：吞吐 +39.6%，p99 从约 89.9 ms
  降到约 54.8 ms；c=4 吞吐 +17.2%、p50 下降约 16%。两组三轮范围与 off 不重叠。
- c=2 已收敛到噪声内：ops/s 均值 −1.0%，但单轮范围与 off 大量重叠，p99 受一次
  97.1 s 轮次影响偏高；不再复现早期约 9.3% 的系统性退化，也不能宣称 c=2 有收益。
- c=1 的 +1.7% ops/s 与 −2.6% wall 同属单 writer 小差异，方向稳定但不构成容量结论。
- 因此 per-Client whole-file coalescing 仍保持 **opt-in 默认关闭**；它适合明确的高并发
  whole-file 工作负载，不改变服务端每文件持久边界。

## 5. 未闭合

- 稀疏/非同步 c=2 到达分布、32+ writer 尾延迟、跨 Client/进程聚合、真实
  FUSE/Afero/NBD 形态、100k/1M 与正式性能矩阵。
- 服务端每 whole-file 仍存在多个 Authority/Raft 持久边界；任何协议融合必须带
  committed/Pending crash-prefix、SIGKILL 冷重放和同 ELF 交替 A/B，禁止关闭
  Sync/RF3/Lease/Fencing/CAS。
- 同宿主 loopback、同内核、同盘；跨物理机、物理掉电、24h 与正式性能仍 OPEN。

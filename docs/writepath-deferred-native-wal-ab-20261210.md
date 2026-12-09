# Deferred native/WAL journal 同 ELF A/B（2026-12-10）

## 结论

在同一 clean commit `0ea82fe3`、同一产品 ELF
`26f75c13597b81bebb398195bc81e9817b850b1252e50668e465b5897d46d300`
上，对 10,000×4 KiB、c=8 做两组 off/on 配对：

| 配对 | off wall | on wall | off p50 | on p50 | off p95 | on p95 | off p99 | on p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 78.400 s | 76.839 s | 48,652 us | 47,698 us | 76,719 us | 73,739 us | 89,888 us | 88,125 us |
| 2 | 77.605 s | 77.341 s | 48,652 us | 47,698 us | 75,214 us | 75,214 us | 88,125 us | 88,125 us |
| 中位 | 78.003 s | 77.090 s | 48,652 us | 47,698 us | 75,967 us | 74,477 us | 89,006.5 us | 88,125 us |

wall 中位改善约 **1.17%**，p50 约 **1.96%**，p95 约 **1.96%**，p99 约
**0.99%**。两组均 `success=true`、0 failures、全量读回；没有删除或关闭任一
Sync/RF3/Lease/CAS 边界。

这不是足以改变生产默认的收益，也不覆盖跨机、掉电或正式性能。两组配对差异
接近同宿主噪声，因此结论是“未证明有实质吞吐改善”，产品 opt-in 保持默认
关闭。

## 运行

两组均从 clean `0ea82fe3` 使用 `--build-binary`：

```bash
python3 -u scripts/benchmark-multiwriter.py \
  --profile writepath --writepath-files 10000 --writepath-writers 8 \
  --build-binary --work-root /srv/compactfs-xfs/disk4

python3 -u scripts/benchmark-multiwriter.py \
  --profile writepath --writepath-files 10000 --writepath-writers 8 \
  --meta-deferred-native-wal --build-binary \
  --work-root /srv/compactfs-xfs/disk4
```

第二组交换顺序重跑 off/on，报告中的 `environment.binary_sha256` 均相同，
`git_status_clean=true`，`meta_authority_deferred_native_wal` 分别显式为
false/true。

报告与日志：

```text
/srv/compactfs-xfs/disk4/writepath-o1-off.log
/srv/compactfs-xfs/disk4/writepath-o1-on.log
/srv/compactfs-xfs/disk4/writepath-o1-on2.log
/srv/compactfs-xfs/disk4/writepath-o1-off2.log

/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-h9_s8mgl/report.json
/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-v7ly9n54/report.json
/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-0yt5cpl0/report.json
/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-j8gpd8uh/report.json
```

报告 SHA-256：

- off1 `7fece2b2a3ee162e26cf62b1e05e3d74b3f00a7af78becd937c9408acabe5808`
- on1 `fe11e26010ed9bf12cbf1d818ae3c1ed108616eae045ad42c5acd71edf892a8f`
- on2 `62ae7a4b429ab1d0f4479a69cc9f05de3b9e4e24030d3c8e6b1501f39dd50887`
- off2 `cee768c36d150d3c0bba10fb9509c3045b367794fbcf3d14f7c928e3c242ef90`

## 解释与下一步

O1 把每个显式 native range 的 Authority journal+applied 两笔事务合并为一笔，
但 wall time 只轻微变化。CPU profile 已显示 Data 只消耗约 0.2 核，然而其
`File.Sync` 可以在 wall time 上阻塞；主机总吞吐约 126 files/s，接近每文件
RF3 三次同步的串行上限。下一步应先采集 Meta/Data 的 block/off-CPU
profile 与每阶段等待时间，确认 Data fsync/RF3 往返是否是实际墙钟瓶颈；不能
因为 Data CPU 低就假设 Data 不在关键路径。

同宿主 loopback，单次诊断，不是跨机、物理掉电、RAID/EC 或正式性能资格。


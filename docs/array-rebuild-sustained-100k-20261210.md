# RAID10/EC 100k 重建期持续覆写矩阵

日期：2026-12-10

## 结论

在 clean HEAD `8e477ff5` 构建的 `fs/backend.test` 上，真实 `backend.Local` 隔离目录完成了
两个独立 100,000-object 矩阵：RAID10 与 EC(k=4,m=2)。两个矩阵都在后台重建期间由 8 个
writer 持续覆写固定 key 集，均满足：

- `record_operations_rebuild_covered=true`；
- 每个矩阵的 seed + Put 尝试低于 1,000,000 操作上限；
- rebuild `complete`，`Failed=0`，`Repaired=100000`；
- 全部 100,000 个 key 的最终版本逐字节读回。

这是同宿主真实 Local 文件树上的 harness 证据，不是物理磁盘在线故障、物理热插拔、
掉电、跨机或正式性能资格。

## 运行配置

| 项目 | RAID10 | EC |
|---|---|---|
| level | `raid10`，6 members | `ec`，k=4, m=2 |
| seed objects | 100,000 | 100,000 |
| setup workers | 8 | 8 |
| concurrent writers | 8 | 8 |
| rebuild workers | 8 | 8 |
| write interval | 0 | 0 |
| requested write duration | 1h 上限 | 1h 上限 |
| actual write stage | 4m35.284s | 5m20.220s |

`WRITE_DURATION=1h` 是上限；harness 在 rebuild 结束后停止继续覆写，并要求 rebuild 结束
发生在 duration 到期前。实际 evidence 只覆盖上面的 write stage，不能外推为 1h、2–4h
或稳态性能。

测试先把 member 0 的原目录改名为 `.replaced`，创建空 replacement 目录，然后启动真实
`RunRebuild`，同时开始对固定 seed key 集覆写。每个 key 只属于一个 writer，因此最终版本
可确定；读回时按最后版本号重建 payload，不常驻保存 100k 份完整 body。

## RAID10

```text
HEAD                 8e477ff593c901b6a675da860e8ea63f76890112
backend.test SHA-256 de6591cf14c6389c810d408b915c816253080ad70ef2203ea55df455eab880ca
seed                 1m14.907671248s
write                4m35.284250307s
rebuild              4m51.057175785s
readback             10.191975716s
write ops            275,146
matrix operations    375,146  (< 1,000,000)
write throughput     999.5 write-ops/s
seeded + written     1,289 seeded-and-written/s
rebuild state        complete / Failed=0 / Repaired=100000
```

最终 sidecar：

```text
Total:100000 Processed:100000 Repaired:100000 Failed:0
Cursor:seed/099999
UnavailableMembers:[]
PendingRepairs:[]
```

隔离根：

```text
/srv/compactfs-xfs/disk2/array-100k-20261210b.M6aPdD/array-rebuild-sustained-raid10-633956927
```

## EC(k=4,m=2)

```text
HEAD                 8e477ff593c901b6a675da860e8ea63f76890112
backend.test SHA-256 de6591cf14c6389c810d408b915c816253080ad70ef2203ea55df455eab880ca
seed                 1m55.626863983s
write                5m20.220450683s
rebuild              6m15.127785383s
readback             38.042641465s
write ops            177,493
matrix operations    277,493  (< 1,000,000)
write throughput     554.3 write-ops/s
seeded + written     739.7 seeded-and-written/s
rebuild state        complete / Failed=0 / Repaired=100000
```

最终 sidecar：

```text
Total:100000 Processed:100000 Repaired:100000 Failed:0
Cursor:seed/099999
UnavailableMembers:[]
PendingRepairs:[]
```

隔离根：

```text
/srv/compactfs-xfs/disk2/array-100k-20261210b.M6aPdD/array-rebuild-sustained-ec-380913286
```

## 证据边界

- 这是 `fs/backend` benchmark harness 的真实 Local 目录运行，没有修改生产 Put/Get/
  Repair、卷格式、Sync、RF3、Lease 或确认边界。
- 重建的开始条件是一个已经离线并换成空目录的 member；它证明 100k 级别重建期间持续
  覆写和全量最终读回，不证明重建过程中再次发生物理介质 EIO、热插拔、torn write 或
  控制器缓存丢失。
- 此前的短对象 `dm-flakey` EIO、ENOSPC、在线 member fault 和 rebuild record fault
  测试仍是独立证据，不能与本 100k 矩阵互相替代。
- 吞吐是同一台主机、隔离 Local 目录的诊断值；没有 RF3 网络复制，不能当作产品集群或
  正式性能数字。
- 请求写窗口 1h，两个矩阵都在几分钟内完成 rebuild 并停止；没有声称持续运行 1h。
- 1,000,000 上限是每个独立矩阵的 seed + write attempts 数量；两个矩阵分别使用了
  375,146 和 277,493 次矩阵操作。

物理设备 EIO/hot-swap、重建期再次掉盘、torn write、控制器缓存掉电、跨机、24h 和正式
性能仍 OPEN。

# RAID/EC 重建期间并发降级读（2026-12-08）

## 目的

已有证据分别覆盖“后台 rebuild”和“失成员后的并发降级读”，但两者没有同时发生。
本步用真实 `backend.Local` 成员，让读流量贯穿整个重建窗口。

## 方法

- 新增 `fs/backend/array_rebuild_degraded_read_test.go`。
- 布局：raid5（4 成员，替换成员 0）与 ec(k=4,m=2)（6 成员，替换成员 0）。
- 先写入 12 个不同大小对象；把成员 0 的目录整体移走并换成空目录。
- 启动真实 `RunRebuild`，在替换成员 superblock 初始化之后暂停。
- 16 个 reader 各 6 轮读取全部 12 个对象，共 1,152 次完整读；每次都逐字节比较。
- 读完后放行 rebuild，要求 `complete`、`Failed=0`、`Repaired>0`；随后对每个对象
  `Stat` + 读回，并重开数组再读回。

## 结果

| 布局 | 读次数 | 失败 | p50 | p99 |
|---|---|---|---|---|
| raid5（1 失） | 1,152 | 0 | 3.97–4.46 ms | 11.8–21.6 ms |
| ec(k=4,m=2)（1 失） | 1,152 | 0 | 6.33–6.86 ms | 15.7–18.4 ms |

`-count=3` PASS 4.217s；focused race PASS 3.023s；`fs/backend` 全包 PASS 10.766s。
重建完成后 `Stat` 与读回均恢复；EC 只保留 1 个失成员，给 rebuild 自身留出余量。

## 记录的边界：EC 第二个成员缺失时 rebuild 失败关闭

把 EC 的第二个成员在 rebuild 暂停期间移走（总缺失 2，正好等于 m=2，读路径仍可
重建）时，rebuild 在第一个该成员上的对象处直接失败：

```
array rebuild stopped at "chunks/rebuild-read-01": array members unavailable:
open .../member-1/...: not a directory
```

状态为 `failed`，保留可续跑 cursor；恢复成员 1 后同一 state directory 能完成，
全部对象读回且 `Stat` 通过。这说明当前 rebuild 的扫描/修复要求额外成员的路径可读，
即使读路径在 EC 冗余内可以重建。该策略不会被本步改成“缺成员也继续 rebuild”；
它属于单独的在线修复降级设计。

## 边界

- 同宿主、真实 Local 目录；不是物理盘 EIO、热插拔或 torn write。
- 不改变 degraded write（仍默认拒绝）、Sync、RF3、Lease/Fencing 或卷格式。
- 跨物理机、掉电、正式性能仍 OPEN。

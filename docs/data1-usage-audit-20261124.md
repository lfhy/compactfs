# `/data1` 用量复核（2026-11-24）

## 结论

`/data1` 没有可回收的大块垃圾。按 apparent size，卷内 2.05 TB 中有
**99.8%** 属于两个正在运行的工作负载；CompactFS 相关的散落文件合计约 2 MiB。
在不停止这两个服务、或不迁移其数据的前提下，继续“清理”不会释放可观测空间。

本轮只做只读复核，没有删除、移动或改写 `/data1` 上任何条目。

## 实测分布

在 `/data1` 执行 `du -x -s -B1 --apparent-size *` 与 `df -B1 /data1`：

| 路径 | apparent 字节 | 占比 | 状态 |
| --- | --- | --- | --- |
| `datanext2-s3-2t-20261118` | 1,202,595,422,208 | 58.8% | 活动：`archive_simulator.py` PID 2438337 的 `archive_root`/`state_db` |
| `tiered-vgpu` | 837,831,962,624 | 40.9% | 活动：`native-sessions/*` 在 2026-11-24 09:02 仍有写入 |
| `media-gateway` | 3,584,196,608 | 0.18% | 活动：PID 3215800 打开 `results.sqlite3` |
| `jcache` / `jcache-maxread` | 1,098,723,328 / 1,075,322,880 | 0.11% | 活动：PID 2472228 / 3219088 打开 `writeback.dat` |
| 其余 221 个根级普通文件 | 合计约 2 MiB | 0.0001% | 历史报告/备份/脚本，见下 |

`df` 同期为 size 3,838,880,395,264、used 2,119,757,869,056、avail
1,719,122,526,208（56%）。`used` 比 `du` 的 apparent 合计略高，差额是 XFS
元数据与块对齐。

## 活动性证据

- `/srv/compactfs-xfs/disk0/datanext2-s3-2t-20261118/simulator.json` 第 17、23 行
  分别把 `state_db` 和 `archive_root` 指到 `/data1/datanext2-s3-2t-20261118/`；
  该进程 2026-11-18 20:01 启动，已运行 5 天 14 小时，至今持有
  `simulator.db{,-shm,-wal,.lock}` 四个 fd。
- `/data1/tiered-vgpu/native-sessions/` 的最新子目录 mtime 为
  2026-11-24 09:02:20，复核过程中 `du` 合计从 2.046 TB 增长到 2.082 TB，
  说明该目录仍在被写入。
- `/proc/*/fd` 扫描中，`/data1` 前缀的打开项只出现在上述活动目录；root 级
  221 个普通文件没有持有者。

## 根级散落文件

221 个普通文件加 104 个兼容 symlink 是此前审计轮次留下的报告、profile、
A/B 脚本和 `.go` 备份。它们合计约 2 MiB，`104` 个 symlink 全部指向现存
目标（dangling=0）。

其中 116 个名字被本仓库 `docs/` 或 `.agents/note/` 引用，作为历史证据的定位
依据。把它们搬进归档会打断这些引用，收益只有 2 MiB，因此本轮保留原状。
若后续确实要整理根目录，应连同引用一起改，或按“同盘 attic + symlink”的
方式保持路径可用。

## 若要真正回收

只有两条路径能释放 GB 级以上空间，都需要对应服务所有者先停服：

1. `datanext2-s3-2t-20261118`：1.20 TB，需先停 PID 2438337 的
   `archive_simulator.py`，再按既有 scan→copy→verify→remove 流程迁到
   disk4（当前 avail 2.9 TB）。
2. `tiered-vgpu`：838 GB，正在写，迁移必须与写入方协调 stop-write。

两项目前都不在 CompactFS 仓库的验收范围内，本轮不擅自处置。

## 复现命令

```bash
df -B1 /data1
cd /data1 && du -x -s -B1 --apparent-size *
find /data1 -maxdepth 1 -mindepth 1 -type f | wc -l
find /data1 -maxdepth 1 -type l | while read -r l; do [ -e "$l" ] || echo "DANGLING $l"; done
tr '\0' ' ' < /proc/2438337/cmdline
```


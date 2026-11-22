# Weighted Multi-Writer 三节点 local-only 回归（98a6f1c）

日期：2026-11-23。本文记录一次绑定提交的产品二进制回归，不复用旧运行数字，也不把 loopback relay 结果外推为物理网络或吞吐证据。

## 结论

提交 `98a6f1c` 的干净 worktree 构建出的纯 Go 二进制，在同一主机上连续三次执行：

```bash
python3 -B scripts/verify-weighted-cluster.py \
  --binary /srv/compactfs-xfs/disk4/cpfs-src-98a6f1c/bin/compactfs \
  --work-root /srv/compactfs-xfs/disk4/cpfs-weighted-work-98a6f1c-<n> \
  --report /srv/compactfs-xfs/disk4/cpfs-weighted-evidence-98a6f1c-<n>/report.json \
  --local-only --yes
```

三轮均 `success=true`、退出码 0、14 项 checks 全通过，并各自创建、核对和清理 19 个 owned 进程。每轮都真实启动三个 Meta voter、两个 Gateway、Auth、三个 RF3 Data、两个 FUSE 与多个独立 SDK/helper 进程。

| 轮次 | 完整切断后 leader | report SHA-256 | run.log SHA-256 |
|---:|---|---|---|
| 1 | meta-2 | `863752cf98d0009f90e9ceea2284c4e46019436725fcdaf07681636b98e6f66f` | `cf64586210b72246498130269bce9c4a31b7a246c7cb11362e0768f6520f5da5` |
| 2 | meta-1 | `60e808fe43097e9b451c7d5393f8fbca7837e97f0f2d391c155d9da391c5e7aa` | `fe35ea90a3a29cbe8c9d351a2d4a7c9c0044da8464d7428d48ca5ae8680f4f59` |
| 3 | meta-3 | `14e8fd49bf38697c8e198b6eeba8bd41f49e4f83807967aaf162aa7d97cca003` | `77720adde5f0dd71af69e9870cba1e858f01d1fd9884754528ee4acde30e8058` |

产品二进制 SHA-256：

`4a1ac19144dcca790aca1d2bd99e1a00d6f169941809910d0c139dc54b110959`

每条 report 的 `cleanup.status` 为 `clean`，`residual_owned_processes=[]`。运行后另以 `pgrep` 核对没有本 runner 残留进程。

## 每轮真实覆盖

- 三 Meta voter 与两个独立 Gateway 通过 HMAC 鉴权的定向 service route 通信。
- 不同文件写入、同 inode 两个 1 MiB 窗口、原子 append、并发读回。
- 预准备 immutable upload 的续租、RF3 Data PUT、发布前 mapping 不可见、提交后正文一致。
- 精确 writer lease revoke 后，延迟提交返回 stale，旧窗口内容不变。
- 独立 writer 暂停后撤销 lease，恢复的迟到提交被拒绝。
- 活跃 writer 持窗口时 truncate 被拒；释放后 truncate 和空文件读回成功。
- 多数派隔离期间读写失败；新 leader 产生 fence；暂停 writer 无法发布旧窗口。
- 全部 Raft 链路切断时整组拒绝读写；恢复链路后三节点收敛为同 term、单一 active leader。
- SIGKILL 当前 active Meta 后，其余 voter 自动选出新 leader，SDK 读回已确认数据并提交新的 RF3 数据。
- 被杀 Meta 重启后从存活 quorum 恢复；另一个 Meta 的本机 authority 离线后可通过服务历史重建。
- Data 节点故障和 owned spare 加入后，后台 RF3 repair 完成并读回完整正文。

## 修复的真实缺陷

旧 supervisor 在 Meta 失去 leadership 后调用本地 file service 的关闭路径；该路径可能需要 authority 操作。若关闭返回 `metadata authority is not the active leader`，旧代码把 retirement error 当作整个进程的致命错误，Meta 进程退出。完整切断/恢复场景因此可能只剩两个 voter；若随后再 SIGKILL 当前 leader，就失去 quorum，无法自动选主。

提交 `44ae583` 改为：

- 先停止对本机服务的新 admission。
- retirement 失败时保留尚未关闭的 owner，记录错误并在一秒后重试。
- 进程继续作为 Raft voter 接收日志、投票和追赶。
- 在全部本地 owner 真正关闭前禁止重新激活；失败重试期间即使同一 term 再次 active，也继续 retirement。
- 只有干净关闭后才重新打开新的 namespace services。

修复前失败证据原样保留，未改写为 PASS：

- `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-c61128e/report.json`：全断网 300 s 未收敛。
- `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-c61128e-r2/report.json`：恢复后 SIGKILL leader 无新 active leader。
- `/srv/compactfs-xfs/disk4/cpfs-weighted-evidence-c61128e-r3/report.json`：恢复阶段一个 Meta 进程已退出，只剩两个 voter。

## 环境

- 主机：`pve30.ihep.ac.cn`
- 内核：`6.12.0-211.73.1.el10_2.x86_64`
- 架构：`x86_64`
- Python：3.14.8
- 拓扑：全 loopback；每个有向 Raft 链路使用独立 TCP relay，故障为 relay 阻断而不是 mock
- 源码：干净 detached worktree `/srv/compactfs-xfs/disk4/cpfs-src-98a6f1c`
- 工作目录与报告均位于 `/srv/compactfs-xfs/disk4` 的隔离目录

## 边界

- 这是同机多进程/多逻辑节点功能回归，不是两物理主机吞吐或受控跨机网络分区。
- 未执行物理掉电、torn write、宿主崩溃或设备缓存丢失。
- 未覆盖 RAID/EC、NBD、百万级性能或 pprof 优化。
- 三轮 leader 分布覆盖了三个成员，但每轮仍是 loopback relay；不能据此外推生产网络时延和长期稳定性。
- `cleanup` 的本地进程检查由提交 `98a6f1c` 的 harness 新接线；旧 local-only report 的 `not_checked` 不视为清理证据。

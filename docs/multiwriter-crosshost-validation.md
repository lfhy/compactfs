# 两物理主机 Multi-Writer 验收

日期：2026-11-23。结果：**真实 PASS（单次功能运行）**。本次从干净 clone
`34ff102fa982ba3325a0f1786e12069cccbf925e` 构建产品，在 `pve30.ihep.ac.cn`
与 `kvm.3000y.store` 两个不同 boot ID 的物理主机上启动独立进程、Gateway 和
SDK writer。以下是实际报告能支持的结论，不包含吞吐、受控任意网络分区、
跨机 direct 或物理掉电。

## 证据身份

| 项目 | 值 |
|---|---|
| Source commit | `34ff102fa982ba3325a0f1786e12069cccbf925e` |
| Source 状态 | clean；报告 `source.worktree_status=[]` |
| 产品构建 | `CGO_ENABLED=0`、`-trimpath`、`vcs.modified=false` |
| 产品 SHA-256 | `29c83cf9431d0d45f08b751a9e22a236c1c6a9363c85258619d6c1da9063f29e` |
| 本地/远端 binary SHA | 报告均记录上述 SHA；本地 ELF 已独立重算一致 |
| Runner SHA-256 | `711b99a364e0c6a3c82fd9d789db8a87ad83da6c777bc027ddb7097c0e1f438a` |
| 开始 / 结束 UTC | `2026-11-22T17:40:28Z` / `2026-11-22T17:43:12Z` |
| 墙钟时长 | `164 s`（`2m44s`） |
| `report.json` | `/srv/compactfs-xfs/disk4/cpfs-crosshost-run-9Hpx7Pyh/evidence/report.json` |
| Report bytes / SHA-256 | `108,534` / `f818ae62076c54bc3d1e8ad92a5f2b641308c03766d073880b78949d37010980` |
| `run.log` | `/srv/compactfs-xfs/disk4/cpfs-crosshost-run-9Hpx7Pyh/evidence/run.log` |
| Run log bytes / SHA-256 | `2,721` / `c30b21df342dfb704aac82708bde5e7858a59623f16201657736e1bf9e74c146` |
| 本机 work root | `/srv/compactfs-xfs/disk4/cpfs-weighted-crosshost-41ejg7u7` |
| 远端 work root | `/root/cpfs-weighted-crosshost-koxMYywU` |

报告顶层为 `success=true`、`error=null`，
`crosshost_multiwriter.executed=true`、`status=passed`、`failures=[]`。

## 主机、拓扑和同步边界

| Host | boot ID | Kernel |
|---|---|---|
| `pve30.ihep.ac.cn` | `27f346fc-637d-4d0f-9ddc-b23b94a5dcd6` | `6.12.0-211.73.1.el10_2.x86_64` |
| `kvm.3000y.store` | `347ae4ab-70b0-4fdd-80ac-bdb68e8b5062` | `5.10.0-216.0.0.115.oe2203sp4.x86_64` |

Boot ID 不同，排除了两个 SSH 入口落在同一 boot 的伪装。拓扑为两台本机 Meta
加一台远端 Meta（等权 voter，election priority 120/100/80）、单个独立
Auth、两个 Gateway、两台本机 Data 加一台远端 Data，另有一个本机 spare。
Meta private listener、Auth 和 Data private listener 均为各机 loopback；
公开的 Meta member endpoint由各自 Gateway 的 physical-service route承载。
writer 使用 `proxy`；报告记录 codec `raw`、1 MiB chunk、writeback 关闭、
`sync-mode=backend`、decoded read cache/read-ahead/staging 关闭，host page
cache 保留。

确认边界是 RF3 durable Data object 加多数权重 Meta namespace/placement
commit，backend fsync 在成功返回前完成。报告明确把本节定义为功能回归，
不是物理链路吞吐基准。

## 已核实的两机 Multi-Writer 行为

| 项目 | 实际证据 |
|---|---|
| 同 inode 两窗口 | inode `3`；本机 offset `0..1048576`，远端 offset `1048576..2097152`；两进程均 `success`，第三读进程完整读回 2 MiB 并校验 SHA-256 `965331dbb9e678efb4ca859441e1ccca51b6b000144aa10b30e0b9ad600551c2` |
| 两 host 原子 append | 两侧各 4 条、每条 4 KiB，共 `32,768` bytes；`receipts` 为 8 个不重叠 `4 KiB` 范围，offset 为 `0,4096,...,28672`；完整 32 KiB 读回校验 SHA-256 `8dc72fae693c931b9eca62b2624c0f84e64caa1656cc770dfe4b761b8f6ccec3` |
| 远端精确 revoke | 远端 writer 在首个真实 Data PUT 前停住；lease inode `5`、fence `1`、epoch `32` 按精确 `{id,epoch,fence}` 撤销，epoch 变为 `33`，恢复后 commit 返回 `stale`；旧 1 MiB 正文完整读回 |
| leader SIGKILL 与 FenceAll | SIGKILL leader `meta-2`，replacement `meta-1` 持久撤销暂停 lease；fence `1 -> 2`、epoch `36 -> 37`、leases 清空；旧 writer 未发布（`stale`），旧 1 MiB 窗口读回不变；fresh writer 2 MiB 写入与完整读回成功 |
| 恢复后读回 | Meta 重启、远端 authority-only 数据丢失恢复、Data spare 后台 RF3 repair 后，windows `2,097,152` bytes、append `32,768` bytes、revoked body `1,048,576` bytes、fenced body `1,048,576` bytes 四路 `read-full` 均为 `verified=true` |
| 清理 | `cleanup.owned_process_count=19`，19 条 owned 记录均 `stopped=true`，`residual_owned_processes=[]`、`errors=[]`。报告中的本机 PID 已不存活，本机 benchmark Gateway 端口也无监听；远端无残留由报告的同 PID/starttime/PGID/exe 复核支持 |

**Append 计数更正**：runner 的人类可读 check 字符串写了 “16
non-overlapping offsets”，但报告的唯一机器可读 receipts 只有 8 个范围
（2 workers × 4 records × 4096 bytes = 32768 bytes），且 8 个 offset
连续覆盖 0..32768。16×4 KiB 会是 64 KiB，与总字节和 receipts 均矛盾。
本报告采用 receipts 的 8-range 事实；未把该错误的 check 文案当作证据，
本轮没有修改 benchmark 脚本。

## 证伪与边界

- 这是单次真实功能运行，不是多轮稳定性、故障注入矩阵或吞吐/延迟基准。
  报告中的逐 operation `seconds` 不用于计算 MiB/s、p50/p95/p99 或扩展性。
- 未做受控跨机任意网络分区；Meta SIGKILL 只触发 replacement/FenceAll，
  不是网络黑盒、单向丢包或多数派长时间隔离。
- 未验证跨机 `direct` Data 路由；本轮 writer 固定 `proxy`。
- 未做物理掉电、torn write、设备缓存重排或真实 OS crash。
- 未覆盖所有 leader 恢复路径、所有 Meta 组合、Auth crash/HA 恢复、所有
  Data 故障组合或多次 spare repair。单成员 Auth 在本轮没有重启。
- 未证明跨物理主机的性能峰值、可线性扩展、生产网络时延或长期稳定性。
- 恢复读回覆盖的是报告列出的 windows/append/revoked/fenced 四路文件，
  不等于验证了全部历史对象或任意未记录的 speculative PUT。

## 复核命令

以下命令只读现有证据，不启动任何产品或负载：

```bash
EVID=/srv/compactfs-xfs/disk4/cpfs-crosshost-run-9Hpx7Pyh/evidence
sha256sum "$EVID/report.json" "$EVID/run.log"
jq -e '
  .success == true and .error == null and
  .crosshost_multiwriter.executed == true and
  .crosshost_multiwriter.status == "passed" and
  .crosshost_multiwriter.failures == [] and
  .cleanup.status == "clean" and
  .cleanup.owned_process_count == 19 and
  .cleanup.errors == [] and
  .cleanup.residual_owned_processes == [] and
  ([.cleanup.processes[] | .stopped] | all)
' "$EVID/report.json"
jq -e '
  .hosts.local.boot_id != .hosts.remote.boot_id and
  .crosshost_multiwriter.two_host_windows.inode == 3 and
  .crosshost_multiwriter.two_host_windows.readback.verified == true and
  .crosshost_multiwriter.two_host_append.bytes == 32768 and
  (.crosshost_multiwriter.two_host_append.receipts | length) == 8 and
  .crosshost_multiwriter.exact_revoke.result.outcome == "stale" and
  (.crosshost_multiwriter.leader_fence.fenced_state.fence >
   .crosshost_multiwriter.leader_fence.fence_before) and
  .crosshost_multiwriter.leader_fence.old_writer.outcome == "stale" and
  ([.crosshost_multiwriter.recovery[] | .verified] | all)
' "$EVID/report.json"
```

原始 report、run.log、双方 work root 和各自的日志保留在外部分区；Git 只提交
本 Markdown 与摘要索引，不复制凭据、原始日志或大报告。

# Multi-Writer 同步 syscall 诊断（2026-11-30）

唯一固定case成功；没有重跑或替补。实际执行 frozen **6a020de39cb4bcf16ffb54660f2d1dcce2e49a76** baseline产品、同SDK与离线reader；当前主树文档后继不是ELF版本。三weighted Meta+三RF3 Data+Auth/Gateway，同宿主loopback；CGO=0/GOWORK=off、GOMAXPROCS2/GOGC200。无Go构建、未改主树或opDVVw冻结证据、不写/data1。

warm64、c1=64、c8=64，4KiB raw/1MiB chunk，原CreateData→WriteAt→Sync(true)→Close，128个测量文件完整读回。逻辑329=192写+128显式全读+9写内抽样全读。原RF3校验、完整停止journal/native marker、三个Meta最终空lease、资源与payload审计均通过：**34/34**。producer/strace/reader exit0，20个owned进程组无残留，collector线程和tracer已join。

## 实际观察

`strace -ff -ttt -T -yy -e trace=fsync,fdatasync` 捕获整个producer及子树：**27,611**调用（fsync2,578、fdatasync25,033），全部返回0，0解析问题；125条live TID→TGID/PGID/starttime/ELF身份记录。

| 窗口 | 精确SDK wall | 调用数 | 全目标同步区间union | union/window |
|---|---:|---:|---:|---:|
| c1 | 1.655622913s | 8,377 | 0.359601240s | 21.719997% |
| c8 | 1.397678832s | 8,078 | 0.394315000s | 28.212132% |

两测量窗内未知TID、未知路径、失败调用均为0。以下按DB类型跨节点合并区间；类型间仍有重叠，不能将各行相加当wall。

| DB类型 | c1 calls / union ms | c8 calls / union ms |
|---|---:|---:|
| Data-inventory | 384 / 11.675000 | 387 / 17.683000 |
| Data-object-or-directory | 768 / 51.842000 | 768 / 57.246000 |
| Meta-Authority | 3,251 / 149.605240 | 3,112 / 166.825000 |
| Meta-namespace-native | 711 / 22.833000 | 699 / 29.490000 |
| Meta-placement-native | 240 / 12.953000 | 204 / 11.834000 |
| Meta-weighted-Raft | 3,023 / 129.571000 | 2,908 / 143.844000 |

逐进程/DB的count、原duration sum、裁切sum、union、worker-active union和p50/p95/max保留在syscall-profile.json。Meta单调用p50约24–47µs，多数p95<200µs；少数max达毫秒。将窗口内全部跨进程调用除以64个测量文件，得到约130.89/126.22条；窗口可能包含并发后台工作，这不是逐文件因果归账，也不能证明某次落盘可以删除。是否冗余必须逐个验证恢复依赖。

**限制：**完整启动→关闭的69条调用来自一个未获live身份快照的短启动CLI TID2336148，全部在两个测量窗之外；其中20条path在本ART/tmp的bootstrap临时目录（parser按work根归为unknown），其余49条在owned work。raw和unmapped_calls原样保留，不能宣称整个生命周期每条调用都有实际ELF绑定。strace时间戳只有微秒打印精度，-T包含内核、调度和ptrace扰动，不是设备纯延迟。同步区间全局union只说明该时段至少一个目标在同步调用内，不是关键路径因果比例；余下78.28%/71.79%不能直接归因RPC/锁/设备。

## 预算和绑定

原文件/DB/SDK操作口径的停止后累计 **758,407** = prior747,284 +本ART 1,474 regular files +9,320物理bbolt leaf KV +329逻辑记录；前一停止audit cut的758,404原ledger不改，新增三个最终报告文件由final-ledger-complete.json计入。55,000预约未超，trace共27,611观察事件与125身份记录另列，非新增SDK变更请求。

- plan SHA `feb88a99b1b4cf8809cbc00d72ebf83cbedf5ba5d5e0597c5360c78be9e31663`；commands SHA `bbcaf2d802ba066a0f5e3b0d8c0f56569d9e16af2ce807712dffcf51f647eda5`。
- profile SHA `3df6778cdce74f0246db25435e24c958d8d4f507edcc0d3011e2c2f86534a0f0`；audit SHA `7b511bf02f1be94e311847bdaff143ceebd6ba4375cf485ef3bd6ec8f3e6a469`。
- baseline产品 SHA `ffc9c9163e657f2c743e978b4ff4b73bd9d097797ebbb0011ea413a836ebf903`；SDK SHA `99563ac93c2f43bd5253cecf190a4a47651df44b67dbc99f217a9173136eafdc`。
- prior ledger SHA `c0aad56d489bdbed43ef8822a2a66aa75d471b3ec67f44f45621544bcc1cb95a`。

这次只定位真实同步调用数量与受扰动耗时范围，不授吞吐改善、A/B、正式old/current、百万级、跨物理机或掉电资格。后续优化必须仍保持backend Sync、fresh fencing/quorum和RF3确认边界。


后续又追加一个保守观察账本，原audit、报告、receipt和两个原ledger均未重写。新账本把27,611条原始同步观察事件和125条唯一live身份记录也加计，并计账本自身新增的1个常规文件，因此后继诊断必须携带 **786,144** =747,284 prior +1,475常规文件 +9,320物理leaf KV +329逻辑写读 +27,611 trace观察 +125 identity记录。这有意对已计物理/逻辑操作的诊断观察重复收费；上限仍为1,000,000。原raw完整Sync行数、normalized去重事件、唯一(tid,starttime)逐项独立复算相符。

证据根 `/srv/compactfs-xfs/disk4/cpfs-sync-syscall-diagnostic-20261130.3w4dxxn6`；新 `conservative-observation-ledger.json` 为42,824 bytes，SHA `8bf856ab250f057fd445477f2f78df450ce9ec1b6074b881e3ed3da789e7d74f`。原 `diagnostic-report.md` SHA `784ae98416218ee28741ae7e1adfb9fef37d8880f8d525f4d9336aa70d103dd8`，原 `complete-receipt.json` SHA `df3b6573a518f9550e6c07783e86a464cacfa60b0e1cfaff173c3f985a7dd303`。准备期cleanup工具修正了自然退出造成的/proc消失与killpg ESRCH，保留原脚本/commands；计划及工作负载未变，实际只有一次执行。

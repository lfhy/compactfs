# FUSE 固定通知帧真实筛选（2026-11-16）

**固定 40B 通知帧减少了组件分配，但本轮整体未过采前门，运行时和共同测试不合入。** CREATE P1 配对中位 −0.241%、3/6 胜；P16 +4.494%、6/6 胜并通过门。UNLINK/RENAME 四格也通过控制门；这些正结果全部保留，不能抵消 P1 失败。candidate/XFS 配对吞吐仍仅 18.68%–49.21%，整体目标未达。完整六格原值、全部配对、CV、p95、fsync 和哈希见[JSON](metadata-fuse-notify-frame-screen-20261116.json)。

## 候选和证据范围

Linux 具体 `Server.InodeNotify` 的正常路径把 native-endian 16B OutHeader 与 24B NotifyInvalInodeOut 写成连续帧，以一次同步 `syscall.Write` 替代原有一次 `writev`。它不减少通知次数、syscall 数或内核往返，也不改变 prefence-before-delegate、状态/errno、EINTR 不重试及原 partial-success 行为；FD 的 beginIO/endIO 引用覆盖完整 RawConn 回退，冷 helper 按值持有帧。

独立 protocolServer、无 fuseFD 的 Server、nil writer、Debug 和非 Linux 保留原 generic 路径。具体 Server 同时有 fuseFD 和私有非 nil 自定义 writev hook 时会绕过该 hook；这不是公开生产配置，不能笼统称所有 custom hook 不变。本轮未更改 core/WAL、权限、TTL、确认边界或部署。

新资格与正式测试基于 clean `cffd22fbd3811bfd240ee4c804b2e530d3f209e4` archive；候选 patch SHA `8dab4e2a77a98cb072f6ec59d6f19ffad0a54630ba9d7192e0175930191cd515`。实际运行时仅修改 `fuse/fusefd_linux.go`、新增 `fuse/server_notify_linux.go`。完整源清单 B/C 为 1580/1581 项，非测试 Go/mod/sum 为 564/565 项，不扩展为所有外部模块缓存源码清单。Go 1.26.0、CGO0/GOWORK off、trimpath/buildvcs=false；B ELF `5846eaaf…c1d15`，C ELF `3a5ba188…4efac`，均由新构建记录重新绑定。

[首次资格报告](metadata-fuse-notify-frame-qualification-20261116.md)中的首次挂载断言失败原判、输入和日志全部保留。父通知 fixture 的[独立重试修复](metadata-parent-wire-retry-validation-20261116.md)已经提交；受控 EINTR 证明旧的“每 API 恰一次 fence”断言不成立，不能证明原失败实际由 EINTR 造成。新 cohort 与旧 cohort 的生产代码逐项相同，仅已提交测试和文档有差异，因此明确复用旧 escape、共同 normal/race10、Darwin 编译和组件分配证据，没有把旧失败改成通过或重跑旧组件。

历史组件为六对 AB/BA、12 个进程、24 行真实阻塞 socketpair 结果：实际 Server 每次 **176B/5alloc→0B/0alloc**，ProtocolControl 两边仍为 176B/5alloc。计时含 notify、peer.Read 和整帧校验；组件 ns/op 及少分配不等于本轮 FUSE 或 GC CPU 收益。错误注入覆盖 RawConn cerr，不证明真实 direct syscall EINTR/partial。

| 新 candidate QA | PASS 叶 | SKIP 叶 | PASS/SKIP 包 |
| --- | ---: | ---: | ---: |
| 全模块 + 显式 vendored fuse/fs | 2310 | 31 | 52/11 |
| Race vendored fuse/fs + export/fuse | 193 | 28 | 3/0 |
| COMPACTFS_TEST_FUSE=1、全部 ^TestMounted | 180 | 0 | 1/0 |
| 父通知两个 target 的 mounted race | 12 | 0 | 1/0 |

新 cohort 12 条构建/验证命令一次通过，包括 vet。最后两项各有 12 个父通知叶、24 个完整晚 wire/attempt 窗口，合计 48 窗；正例各 12，负控各 12 STALE、0 INCONCLUSIVE，普通清理各 12。新 QA 的源码、ELF 和 mountinfo 前后不变、owned 进程为空；这是资格阶段终态，不代替正式阶段资源记录，也不是完整 xfstests。

## 正式六格结果

独立 smoke 为 32 文件、18 样本、36 个 FUSE 挂载代和 72 份 manifest，全部通过，不进入正式统计。正式窗口为 13:55:48.262616–14:17:59.746482 UTC，每格 100k 空文件，CREATE/UNLINK/RENAME×P1/P16×B/C/XFS×6 block，共 108 样本；每格使用三系统六种全排列，各系统处于每个位置两次、两两先后 3:3。

采前门要求 CREATE P1/P16 的六个逐 block C/B 比值的算术中位数均 ≥1.03，且各至少 5/6 严格胜；UNLINK/RENAME 四格中位数各 ≥0.97，并通过全部正确性、来源和资源检查。这是候选筛选门，不是 XFS 等效门。唯一冻结 analyzer 返回 0；gate 返回 1，表示有效的候选拒绝结果。

B=baseline，C=candidate。吞吐为六样本中位，CV 为样本标准差/均值；配对变化是 median(C_b/B_b)−1，ROM 是 median(C)/median(B)−1。

| 动作 | P | B ops/s | C ops/s | XFS ops/s | CV B/C/XFS |
| --- | ---: | ---: | ---: | ---: | --- |
| CREATE | 1 | 18,369 | 18,192 | 75,540 | 1.72%/1.68%/0.45% |
| CREATE | 16 | 20,844 | 21,297 | 79,654 | 1.76%/1.32%/0.57% |
| UNLINK | 1 | 36,548 | 37,078 | 107,737 | 2.39%/0.82%/0.57% |
| UNLINK | 16 | 30,762 | 33,167 | 67,240 | 6.12%/10.05%/4.46% |
| RENAME | 1 | 16,309 | 17,013 | 89,638 | 7.53%/5.26%/4.20% |
| RENAME | 16 | 16,087 | 16,890 | 68,979 | 2.70%/2.85%/6.10% |

| 动作 | P | 配对变化 C/B | 胜/6 | ROM变化 C/B | paired B/XFS | paired C/XFS | 门 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| CREATE | 1 | -0.241% | 3 | -0.964% | 24.27% | 24.16% | 失败 |
| CREATE | 16 | +4.494% | 6 | +2.172% | 26.01% | 26.76% | 通过 |
| UNLINK | 1 | +2.054% | 6 | +1.451% | 33.94% | 34.47% | 通过 |
| UNLINK | 16 | +3.145% | 5 | +7.816% | 47.48% | 49.21% | 通过 |
| RENAME | 1 | +3.561% | 5 | +4.315% | 17.83% | 18.68% | 通过 |
| RENAME | 16 | +4.737% | 5 | +4.993% | 23.62% | 24.04% | 通过 |

P1 的配对 −0.241% 与 ROM −0.964%、P16 的配对 +4.494% 与 ROM +2.172% 分别保留，不选其中较好的一项。UNLINK P16 的 C 吞吐 CV 为 10.05%，其中一对 C/B=0.8690；全部样本和六个比值保留，未删样、补样或修改门槛。正结果与方差不足以支持单一原因归因。

API p95 是六个 helper 窗口各自 p95 的中位，不是合并全部操作的 p95。后续 entries 目录 fsync-only 单独计时；下表单位均为 µs，完整 open/fsync/close 窗口、guard/root 屏障与各窗原值另存 JSON。

另核源码确认：本轮 native 默认每 50ms 后台同步；目录 fsync 经
[SyncMetadata](../fs/core/access.go) 调用 [NativeEngine.Sync](../fs/meta/native.go)，
先追平已接收事务，再无条件同步本卷 WAL 文件，队列为空也不会跳过。
其范围包含卷内其他元数据，不代表同步所有文件数据。相同目录 fsync 调用边界
不等于相同的剩余脏量或内部工作范围；本轮没有 WAL 同步跟踪，不能仅凭终端
耗时断言 WAL 已干净，或宣称 XFS 持久化成本高出数千倍。

| 动作 | P | API p95 B/C/XFS µs | 后续目录 fsync B/C/XFS µs |
| --- | ---: | --- | --- |
| CREATE | 1 | 59.89/60.24/17.86 | 24.07/22.44/109,690.26 |
| CREATE | 16 | 850.27/820.70/134.84 | 21.79/25.89/111,076.86 |
| UNLINK | 1 | 30.39/29.90/9.29 | 25.37/24.47/135,246.03 |
| UNLINK | 16 | 563.64/504.94/1,823.05 | 32.10/26.11/147,463.80 |
| RENAME | 1 | 76.63/74.17/15.98 | 35.09/35.90/126,984.71 |
| RENAME | 16 | 1,515.37/1,439.65/1,109.71 | 34.39/36.51/142,563.36 |

独立审计通过 216 个 FUSE 挂载代、432 份完整 manifest、28,802,160 字段行、432 次 inode alias 和 108 次 hardlink guard 校验；648 条 fsync 记录、865 条命令、全部流/挂载日志哈希及 seed→before/post→普通 reopen 的字段验证通过。108 个 helper 窗口均为零操作错误。

## 仍存在的往返与测量限制

24 个正式 CREATE 的相邻 daemon 计数窗仍有大量 LOOKUP/GETATTR：

| CREATE P | 系统 | 相邻 LOOKUP 增量范围 | 相邻 GETATTR 增量范围 |
| ---: | --- | ---: | ---: |
| 1 | B | 100,009–100,019 | 100,008–100,018 |
| 1 | C | 100,007–100,013 | 100,006–100,013 |
| 16 | B | 100,041–100,085 | 101,801–105,321 |
| 16 | C | 100,029–100,056 | 102,043–102,385 |

这些窗口内 OPENDIR/READDIR/READDIRPLUS/GETXATTR 增量均为 0。边界是 before.stats→after_return.stats，既非精确 API 窗，也非逐 parent/NodeID 追踪；它只支持“两边仍有大量往返”，不能把差异全部归因于 GC 或父权限，也不预测私有属性 mask 的收益。

所有 helper 在各自 entries 目录中用相同相对 `.` 路径执行，实际 180 次正式调用已由[路径核对](metadata-mutation-timing-audit-20261117.md)验证；进入工作目录发生在 API 时钟前。API 计时是 create-close/unlink/rename 返回，含格式化、逐项时钟、worker 内 latency 追加和 worker 启动；后续延迟合并/排序与进程启动不在 API 时钟内。后续目录 fsync 与 open/fsync/close 分开记录，不拼成逐次持久吞吐。FUSE 的 seed、测量和验证采用三代普通 close/reopen，相同配置和 argv；普通 close 可能 Sync，不能证明 fsync-only crash 或断电恢复。XFS 保持挂载、仅重开路径/FD，没有 cache drop，也不声称冷缓存等价。

空文件不经过压缩数据路径。两份 FUSE 配置同为 native/raw4MiB、local worker、writeback=false、cache 空、kernel metadata cache 开启，default_permissions、UID/GID、umask 和 TTL 一致；XFS 为同 /data1 的 `/dev/nvme3n1`，挂载选项单列 JSON。CPU8–15/GOMAX8、controller CPU0，Go 1.26 默认 GC，GOGC/GOMEMLIMIT/GODEBUG 未设；相邻 NumGC/daemon CPU 不是精确 API GC CPU，也不是 Green Tea A/B。

正式终态检查 1083 个 owned PGID，存活进程、自有挂载和 daemon 均为空，12 项关键输入及完整源码不变。**全局 mountinfo 并未保持不变**：原有 39 行均保留，新增非本 runner 拥有的 `/mnt/full-1g-20261116` 挂载；未操作该外部挂载。宿主非独占，不据此归因性能变化。时间戳门仍受 realtime coarse clock/clock step 限制，结果不外推到远端/共享写入或完整 xfstests。

最终决定为拒绝本候选，保留 P16 与其他四格的正结果、P1 负结果及仍存在的 XFS 差距；不更改运行时、通知、确认边界或部署。

[正式原始报告](/data1/compactfs-notify-frame-cohort-fuse-iujth84g/formal/report.json)、[独立摘要](/data1/compactfs-notify-frame-cohort-fuse-iujth84g/formal/independent-audit/summary.json)、[采前门结果](/data1/compactfs-notify-frame-cohort-fuse-iujth84g/formal/candidate-gate.json)和[完整终态](/data1/compactfs-notify-frame-cohort-fuse-iujth84g/formal-completion.json)均由 JSON 绑定 SHA。raw report 为 `7ad5586f77da7a54542825fdd74c04d8487ecea7b5689e60be2a04374a907ef4`，summary 为 `d624de2f89f024a8dc51bcfee60aa7db0e76d91dfba977555799561b4176f08b`，completion 为 `3eeb31c011ab4f9970907fbede53e80ececdeb561d17e17791ad3200d71139e8`。

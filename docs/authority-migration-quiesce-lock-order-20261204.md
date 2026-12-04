本步在父提交 `16559f758e201d1c17431b056742d59094fa45fc` 上修复迁移 quiesce 反序等待 Authority 所有权。`InstallMigrationFence` 与 weighted `CaptureMigrationSource` 对本地 gate/Apply 争用返回既有 `ErrNotReady`，admin 映射 `Unavailable`，使 callback 释放 native barrier。没有新增公开接口、RPC、全局锁或格式版本；默认 engine、卷格式、proof v1、原共识与确认/Sync 边界保持。

实现位于 [migration_quiesce_lock.go](../fs/cluster/authority/migration_quiesce_lock.go)、[migration_fence.go](../fs/cluster/authority/migration_fence.go)、[weighted_authority.go](../fs/cluster/authority/weighted_authority.go) 和 [migration_source_capture.go](../fs/cluster/authority/migration_source_capture.go)。回归为 [Authority受控争用](../fs/cluster/authority/migration_quiesce_lock_test.go) 与 [实际Auth native/HashiCorp](../fs/cluster/auth/migration_quiesce_hashicorp_lock_order_test.go)。结构化证据见 [JSON](authority-migration-quiesce-lock-order-20261204.json)。

Auth 仍按 mutationMu→原 Gate→applyMu 持有整个 callback，排空 Apply 并保持 `QuiesceProof.Sequence` 稳定。同节点普通 mutation 也持 mutationMu，不能据此编造已发生的普通写入环。本次实际 native 反例为：Quiesce 持 native applyMu；完整 `VerifyHashiCorpNativeState` 已持 Authority gate/Apply，进入原 native Verify 等待 applyMu；fence callback 再取 Authority gate。旧 gate 等待能由 ctx 取消，实际两个入口都等到1.5秒 deadline 后失败，不能称不可取消死锁。

weighted source capture 的另一反序边是持 native 后等待 raw `raftApplyMu.Lock`；raw mutex 不由 ctx 中断。若真实远端 FSM 在 fresh read barrier 和第二次 Active 检查之后抢先持该锁再等待 native，旧路径可成环。新增受控测试以真实三voter TCP weighted Authority、synthetic native participant、明确本地锁 owner 覆盖 gate/Apply 两分支；这不是实际远端 Auth Apply/换主窗口的复现。

新辅助只尝试获取原 gate/Apply，一次争用即返回，不在 native-held callback 内重试。捕获仍要原 fresh quorum/read、首末 term/activation/cut/membership/native 水位校验；fence 仍要原 fresh quorum、精确 cut、native 水位、全员能力与 durable control。普通 View/acquire、FSM 和 Clear 保留原阻塞语义。gate 获取后观测到取消或 closed 时释放；TryLock 后取消会解锁，调用方只有成功获取后才安装原 defer。

本地 gate/Apply 拒绝发生在本次 proposal/term retirement 之前；临时 pending 被原 defer 清掉，不新安装 fence、不退役原 term，已存在 fence 不清除。capture 返回 typed zero，WithQuiesce handler 返回零 proof。此结论只针对该明确本地分支：其他 `Unavailable`、未知 proposal、回包丢失或后续证据错误不能证明未提交，原退休/重试/持久化语义保持。独立请求重试同 canonical fence 必须重新执行原检查；业务推进后旧 cut 仍拒绝，不刷新原ID/time/cut。

支持的 native-held Authority 重入仅本步两条迁移路径；外部自行在 native callback 内调用普通 Check/View/公开 image 或 membership capture 仍是原阻塞 API，不能泛称全部可重入。

实测根 `/srv/compactfs-xfs/disk2/cpfs-auth-quiesce-20261204-y7xilw_f`，短TMPDIR `/srv/compactfs-xfs/disk2/aq.1g6_fb9z`，Go1.26.0/linux-amd64，go.mod最低1.25.0。全部GOWORK=off；普通/构建CGO0，race CGO1；测试数据仅disk2。本步没有性能矩阵、吞吐结论、/data1写入/停服/清理或engine2修改。

旧 `16559f75` 的1,728份Go/module输入全部逐字节保持，只加与最终主树相同的两份回归（共1,730输入）；`old-counterexample-v2` 实际exit1/12.617660s，5个叶子失败（source gate/Apply、fence initial-gate、实际native两入口），取消/关闭正控1叶通过。所有受控owner释放，child ctx取消，独立completion全部join；没有package panic/timeout或join失败。共享fixture首个失败后不继续后续leaf，故不声称旧版同fence其他分支也实际运行。

最终修复共1,731输入、4生产Go与2新增测试Go。相同测试普通exit0/5.210021s、race exit0/16.319602s，各9叶通过；覆盖capture两锁、初次/同fence两锁、public SDK入口、普通View/acquire等待后成功、typed zero、不变pending/activation/cut及取消/关闭优先级。实际native两个入口保持完整原Verify与native digest/proof，争用释放后校验器join，独立exact-cut fence与同canonical proof均成功，已fenced Verify仍零/Fenced。拒绝耗时只是机制诊断，不换算吞吐或倍率。

最终门禁对所有1,731输入逐次核SHA，执行argv/环境/log/归档ELF均保留；普通与race完整8包中新增9叶各直接verbose通过。下表秒数是测试耗时：

| 验证 | exit | 秒 |
| --- | --- | --- |
| CLI产品纯Go预构建 | 0 | 4.221937 |
| 8包普通，含真实source/旧新rollout | 0 | 112.657250 |
| 同8包race | 0 | 215.594831 |
| go test ./... | 0 | 113.061204 |
| go vet ./... | 0 | 1.767131 |
| go build -trimpath -o bin/compactfs . | 0 | 1.368231 |

真实source普通/race共4变体：实际3 weighted Meta+3 RF3 Data、3 weighted Auth，归档测试ELF执行生产Run，产品ELF执行CLI。串行capture→业务推进→旧cut拒绝→fresh fence→业务不获确认→全部Stop/Wait→停后fresh leader公开AtSource保持。18个Run与12个CLI全部Wait/clean exit，30个记录PID已absent，root在全部门禁后实际重绑18个所属监听器。source独审36,773项为字段/文件检查，不是存储操作记录或性能次数。此次启用-v，两个service各normal/race均有直接leaf PASS。测试仍用明确的NativeMigrationID夹具，不是完整native计划/owner drain。

旧/新rollout实际产品与coordinator恢复回归普通/race保持；两组artifact严格检查各148叶、coordinator artifact各14叶，均无失败/跳过。原8变体独审464项，扩展1008项包含前者，不相加；52目标/Data启动spec、8原Auth源spec、60产品与4control监听器、16外部lifecycle Wait；36coordinator全部Wait，其中8次为原Step+Status返回检查点SIGKILL、28clean。原8Auth源spec无保留PID的来源限制仍在；源helper/外部proof/drain夹具不能升级成完整operator。

保留 preliminary focused-v1、native-focused-v1、旧native-v1 的完整源/ELF/log/result；native初稿v1成功后，fixture把ctx.Err改成在返回瞬间记录，避免join完整Verify的耗时造成假失败。最终old-v2与new普通/race使用同字节强化后的测试，原断言没有删除。最终产品是父提交dirty构建，SHA256 `3f41556692cf88428de1fae65a770854b2c1148ea2bcdd5d0ac39e2a688a2d1d`；不是新clean HEAD性能资格。

完整source operator、全员mutable owner drain、Auth raw checkpoint/native计划与离线executor、started-target fenced rollback、真正远端FSM/换主繁忙窗口、正式当前旧新性能、RAID/EC在线重建及剩余direct/session门禁继续OPEN。跨物理机和物理掉电仍为外部资格；同宿主机制/串行产品测试不替代它们。每个独立性能矩阵≤100万文件对象/操作记录，历史累计账本不改。

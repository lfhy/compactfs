# direct.prepare 状态锁边界

本步以 `44d1591` 为基线，将 placement Prepare 与精确授权签发移出文件服务状态锁。
无关 inode 的请求可在慢 Store 或签票期间继续推进。常规写入诊断没有吞吐收益，
耗时中位数观察增加约1%，不能把锁边界修复写成整体性能优化完成。

## 实现与所有权

[handleDirectPrepare](../fs/cluster/files/direct_prepare_operation.go) 在短 `Server.mu` 内
检查关闭/quiesce、认证 session、handle/file、活动 lease、输入 descriptor 和对象预算。
准入后预占 `pendingObjects`，计入 `mutationOps`，捕获 session epoch、file/lease 指针、
lease epoch/fence/durable token 指针及绝对期限，随后释放状态锁。

`Store.Prepare`、随机对象 ID 与写票签发在锁外执行；整个流程不取得 `f.mu`，
避免与其他 direct handler 的 `s.mu → f.mu` 顺序形成反向等待。
尚未安装的 Prepared 仅由当前调用拥有，dropLease 看不到它，也不负责释放它。
签票失败、取消或晚到拒绝时，调用方在状态锁外幂等 ReleasePrepared，之后归还预算。
该释放仅删除有界 RAM capacity reservation，不撤销 descriptor 保护或已上传实体。

最终短锁重验 context、session epoch/closing、handle/file 和 lease 同一性，
同时核对捕获的 durable token、lease epoch/fence/Expires 及 reservation Expires。
并发 renew、abort、session.close 或 handle 关闭后的晚到结果不安装到对象表。
成功安装后对象归 lease 所有，后续 drop/publish/commit 沿用原生命周期。
写票期限取捕获 lease Expires 与 Prepared.Expires 的较早值；安装前两者均须仍有效。

[writeLease 与 lookupContent](../fs/cluster/files/direct.go) 使用
`len(objects)+pendingObjects` 共同约束4096个对象槽；lookup 不能占走在飞 prepare 的预算。
安装把一个 pending 转为一个对象，失败仅归还当前调用持有的 pending。

## 同步、关闭与确认边界

[Quiesce](../fs/cluster/files/quiesce.go) 拒绝新的变更准入，等待已计入 mutationOps
的 prepare 完成安装或清理后再 flush/capture；已准入调用可以在 quiescing 期间完成。
mutation pin 覆盖 Store、签票、晚结果处理及未安装 Prepared 的释放，不能提前归还。

[Server.Close](../fs/cluster/files/server.go) 先关闭并排空 RPC；
[RPCServer](../fs/cluster/rpc.go) 取消活动请求并 join handler，因此 Close 成功前
在飞 prepare 已完成清理，无需另起拥有 reservation 的无人等待清理 goroutine。
取消后的 pending/mutation 归还仍需取得短 `s.mu`，不承诺所有后处理都可被 deadline 强制中断。

`commitDirect → leaseAdmission` 的最终 durable Validate 保留，prepare 本身原先也不执行该校验。
Data PUT、完整 RF3 回执、placement publish、映射提交与 Sync 确认边界保持不变。
没有卷/日志/凭据格式变更，也没有以进程锁代替分布式 Lease/Fencing。

## 真实进程写入诊断

隔离根为 `/srv/compactfs-xfs/disk4/cpfs-prepare-lock-ab-20261126.oyjbqe26/`。
base 从 git archive 44d1591 独立构建；candidate 为该父提交加完整生产补丁，均纯 Go
trimpath。实际 `run.py` 导入 benchmark runner，声明且实跑每轮400文件×c1/c8、
256B raw、新数据；每操作 CreateData+WriteAt+Sync(true)+Close，writeback、read cache
和read ahead关闭。每轮独立3 weighted Meta、3 RF3 Local Data、1外部Auth（仅一个
voter）、1 Gateway，同宿主loopback。顺序 base1→candidate1→base2→candidate2。
保留其他宿主负载，candidate1期间有轻量focused测试；整包/race/full门禁在诊断后运行。

| 运行 | c1 wall s | c1 ops/s | c1 P50/P95/P99 us | c8 wall s | c8 ops/s | c8 P50/P95/P99 us |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| base1 | 5.571094 | 72.386 | 13431/15736/17033 | 4.570103 | 87.802 | 81414/105318/116279 |
| candidate1 | 5.671169 | 71.240 | 13699/15428/16372 | 4.686511 | 85.569 | 83043/107424/120977 |
| base2 | 5.520609 | 72.637 | 13431/15428/16051 | 4.586316 | 87.333 | 81414/111764/123397 |
| candidate2 | 5.520933 | 72.782 | 13431/15428/16372 | 4.570208 | 87.940 | 81414/105318/118605 |

四轮每轮800成功、0失败，各stage三Data新增对象path-set/SHA-256相关性及客户端
抽样完整读回通过，owned cleanup全为空。内容相关性不等于逐成功写入API receipt
transcript。c1/c8 wall中位数观察增加0.91%/1.10%；两个样本没有置信区间，
不宣称吞吐改善或正式无回归资格。依旧保留五个application command和所有持久屏障。

## 验证与证据

真实 HTTP/WebSocket RPC 回归使用 core、bbolt metadata、placement 和三个内存 Data
后端，可控 signer 和 renew 替身；不是共识分区或跨物理机。覆盖签票等待时无关
GetAttr推进、完整RF3 PUT/publish/commit读回、abort/renew/session/file关闭后迟到
拒绝、4095+1和lookup共同预算、Store/签错/取消失败、单reservation重用、Quiesce
安装/失败排空、Close短ctx及重试，以及500ms PrepareTTL票据clamp和已签票迟到ESTALE。
单reservation重用保持descriptor protection，不把不同hash触发保护上限误判为泄漏。

负控只恢复44d1591的direct.go与server.go，并保留无行为pendingObjects字段使同一
锁测试编译。无关GetAttr在1s deadline报超时，整次1.020s、exit1；finally逐文件SHA
确认恢复到A/B候选。旧版失败及中间fixture修正的focused失败日志均保留，未删除测试。

最终全部exit0（GOWORK=off，常规CGO_ENABLED=0、race CGO_ENABLED=1）：

| 检查 | 结果 |
| --- | --- |
| files focused | 0.685s |
| files 整包 count=1 | 12.615s |
| files 整包 race count=1 | 30.800s |
| go test ./... | 通过 |
| go vet ./... | 通过 |
| go build -trimpath -o bin/compactfs . | 通过 |

Go临时目录为 `/srv/compactfs-xfs/disk4/t.PwcyZy`。diagnostic-manifest.json SHA-256
为 `1ea94d1c26fd8672b5dfa717a88e18628081220f6a2934f0c4dcf17efa92db35`，
绑定base commit、双binary、实际wrapper、四轮report/summary与含新增生产文件的完整补丁。
verification-manifest.json SHA-256为
`0923c55ecaf7a9c686984a8cc653a14fc3148760e7625d2d8180cb74a119aeb4`，
另绑定测试补丁、最终门禁日志/退出码、旧版负控与恢复哈希。report内runner argv记录
被导入脚本；实际入口是已绑定run.py，参数与report commands.runner一致。
候选由完整补丁及二进制SHA绑定；主checkout允许本步dirty，只作诊断，不宣称clean
HEAD的正式旧/新性能、跨物理机或掉电资格。Go测试使用短disk4 TMPDIR，未写/data1。

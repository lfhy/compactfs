# Authority 显式跨域批量提交（2026-11-30）

新增 `Authority.TransactBatch`，让一个调用方在一次 prepare 中规划有界的独立命令，并通过现有 expected-term weighted Raft batch 提交。每条保留原 Domain、独立应用序号、legacy Entry 字节和原 hash chain；不改变日志、快照、卷格式或共识协议。该能力尚无自动 Files 消费方，不能声称每文件四类提交已减少或端到端提速。

实现位于 [transact_batch.go](../fs/cluster/authority/transact_batch.go) 和 [transact_batch_types.go](../fs/cluster/authority/transact_batch_types.go)。公开接口为 `DomainPayload{Domain, Payload}`、`PrepareDomainBatchFunc`、`TransactBatch`，上限64条、合计8MiB编码字节；更小的Raft配置可以在实际分配indices前拒绝。HashiCorp和paired在prepare前显式拒绝，不模拟为scalar循环。三种export仍使用原core/Files接口，没有新增CLI/TOML、存储option或默认导出行为。

一次prepare在原Authority gate内执行，必须先通过原stable cut、pending、term/activation与migration fence检查；不能递归调用Authority。依赖组内前序命令时，调用方负责私有虚拟状态，kernel不会反复在未改变的native DB上运行事务闭包。返回payload在方法返回前借用且只读，提案前逐条复制；所有预留/资源仍归调用方，prepare失败或后续验证拒绝都不隐式重跑、释放调用方资源或回滚业务前缀。

尚未分配Raft indices的失败返回nil结果，对本组是确定未提案。已经分配后的任何错误返回所有计划应用身份和 `ErrIndeterminate`；身份不是成功回执，部分或全部命令仍可能在返回后应用，不能自动重试整组或其中一条。成功必须等待整个本地有序Apply完成并复核原激活term。native继续逐条原Apply、真实Sync和原两次Authority journal/applied事务；只有已显式注册的同域WAL-only连续范围使用已有Stage优化。进程内gate只管理本机规划所有权，真正决定仍来自原term-bound quorum和持久日志。

## 实际验证

真实三voter认证TCP/WebSocket用例提交native→WAL-only→native，每副本原Entry/hash/DomainApplied相同，两次native Apply和Sync、五次Authority写事务均保留；稳定leader经两个bbolt meta页header/FNV校验核对本地Raft事务只增加一次，并观察到远端完整tail durable ACK。它是同一进程内三个真实网络Node，不能写成三进程或跨物理机。坏第三后缀只能留下精确合法Applied prefix2，不能吞掉前序native/WAL结果或提前应用坏项。

三个真实单voter子进程分别在第二条native Apply前、第二条真实native Sync后但Authority Applied前、整组完成后SIGKILL；wait/join后native与Authority均冷重开，原Node.Start和原Apply从实际committed tail恢复完整链。另覆盖取消后晚Apply与调用方返回后改写原payload不污染FSM，真实journal Tx→RAM间隙中取消、同term重新激活后新API旧cut prepare调用为0，原scalar/WAL-only分支断言保留。

中途错误分别在native Update前、Update后但调用Sync前注入。后者不是向真实fdatasync注入EIO；该Authority重开测试保留同一个native句柄，不能冒充冷重启。原第三条仍存在已commit Raft tail，失败时journal只到第二条Committed2/Applied1/Pending，后续真实Node.Start补齐。上述SIGKILL测试另行提供冷重开证据，仍不提供物理掉电保证。

原API缺失负控真实exit1，证明新增能力此前不存在，不是旧scalar正确性bug。focused v1失败完整保留：在decorate前只增加activation会形成合法新activation，夹具修为独立正例；重开既有WAL必须直接Node.Start，不重复Initialize。旧断言没有删除，真实重激活负控另外覆盖。新API没有单独用较小MaxBatchEntries实际触发nil-indices拒绝分支；该分支已逐行对照原primitive，原primitive精确事务与边界测试普通/race通过，保留此直接覆盖限制。

## 来源和范围

基线 `22ff46fb85232f806f8feae8c3282a8b0423c614`。七个Go变更：两个新production文件、三个新测试、两个既有测试helper扩展；原scalar/WAL-only断言保留。完整1,458项Go/build输入SHA `5b4ad9a2b6f52d326c59dc09daeea2bf9adf8946365aedbf3cab74fbaaf83b63`；冻结patch SHA `c527308817d099385d05d93942bfdc044f37d5da51604c6ca5c31fd45c427fbe`。原件 `/srv/compactfs-xfs/disk4/cpfs-publish-owner-20261130._w74hmq_`；目录历史名称不代表曾实施publisher锁候选，该方案只读复核后已停止，task-transition记录保留。

focused normal/race实际12.974/18.334秒均exit0，随后独立源码审查无生产阻塞。完整源码清单是focused之后、full QA之前冻结；后续actual全仓normal/race go-list依赖库存也明确此时点，不反称首个focused前已有全部输入捕获。主树应用与冻结1,458项逐字节相同。

九个真实QA角色全部exit0且所有owned PGID/child已joined：focused普通/race12.974/18.334秒，原Raft primitive精确事务普通/race2.362/3.882秒，八个受影响包普通/race198.354/326.346秒，全仓 `go test -p 1 ./... -count=1` 272.612秒，`go vet ./...` 4.978秒，`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 5.274秒。受影响包为authority、utils/raft、replica、placement、Files、cmd/server、cmd/auth、Auth；并发/生命周期普通CGO=0、race CGO=1，均GOWORK=off、短disk4 TMPDIR。

normal/race actual go-list分别819/823包、6807/6963项实际构建/测试输入（含Module.GoMod），在后续QA前capture，结束后逐bytes/hash复核一致。最终 `final-correctness-receipt.json` SHA `d1152f1d83e77161927a60c0fcf97595e2b5c7ff5433b4a87ad4b19440e44397`；`final-source-manifest.json` SHA `6e61f7e20cbde39aa9872a185493b9239883a73b2f3b3151b9fa67ff144a60e5`；`final-export-index.json` SHA `e5d6a95698f1ff51606b599f462943cdfa787dc336afc9229ee53ae4f3e38aca`。原focused schema没有label的两条记录通过index映射角色，原件不改。早期真实失败与后续成功分别保留，未用后续完整QA覆盖旧失败。

主树完成相同输入绑定，并重新实际纯Go trimpath build退出0，产品SHA `1860390e5b290a3275737032252d8cd5ab775752ee49ca796d4d949f3d66f1ca` 与上述完整QA的实际ELF完全一致，VCS为22ff加modified feature。复用的是同一源码/ELF上的完整QA，不宣称未来clean提交号的二进制已另行重建。集成证据 `/srv/compactfs-xfs/disk4/mbi.3hv4b841/integration-proof.json` SHA `f801ea06a4be8530f574ee49c1a42330dccb66fcc473dd512ea180f711f40929`，逐条重验九个原始命令/env/exit/log SHA、1458源码以及ELF一致性。gofmt和diff-check无差异，本地文档链接解析检查通过。

同宿主[同步syscall诊断](multiwriter-sync-syscall-diagnostic-20261130.md)另绑定原6a产品，不是本API吞吐测试；21.72%/28.21%同步区间union也不是关键路径占比。后继诊断预算必须携带保守786,144，包含原trace与identity观察，不新目录重置。正式old/current、历史约20×写差距、生产batch消费方、完整operator迁移/回滚、在线故障重建写、跨机和物理掉电继续OPEN。

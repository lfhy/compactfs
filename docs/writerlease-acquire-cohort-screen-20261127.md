# Acquire production cohort 未采纳筛选报告

本候选 **NOT_ADOPTED**：预声明 c8 中位数增益须≥5%，实际仅+0.518242%，故主树不合入候选代码。候选仅冻结在隔离目录 A/source，基于 clean main `9872754083ae3d582ab14d4fed9a3f59d1d31848`。A 为 `/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue`。权威版本为 final-v3：1392 个 Go/module 输入，724 production/module（720 Go+4 module）、668 test；11 个 owned 文件为6生产+5新测试，663个旧测试零改动、无删除。canonical SHA-256 为 `233a254e2f1d9f6b486b899a46326042a311aa3e386085b439b487935db43e6d`，production map 为 `d11164d9e3117bae6533b59d8bdabab3515ab73c3a0397d1374e38ed020a88d5`。本次只读重核1392个冻结输入均匹配；报告未运行 Go/测试/基准，未改 main/source。

## 六份候选生产源码与本地接口

| 源码位置（A/source） | 本地行为与接口 |
| --- | --- |
| `utils/raft/batch.go:28,125` | 新 `ProposeBatchInTermProof`、`ProposalBatchLimits`；原 `ProposeBatchInTerm` 共用完成路径。 |
| `fs/cluster/authority/wal_only_batch.go:17,22,43` | `BatchPrepareFunc`、`WALOnlyBatchSupported`、`TransactWALOnlyBatch`，上限 `MaxWALOnlyBatch=64`。 |
| `fs/cluster/writerlease/acquire_batch.go:18,37,51` | `AcquireRequest/AcquireResult`、`AcquireBatchSupported/AcquireBatchFunc`，`MaxAcquireBatch=64`。 |
| `fs/cluster/files/lease_acquire.go:10,27,54` | 私有可选 capability、请求 join 与单 worker。 |
| `fs/cluster/files/server.go:306,1018` | NewServer/Close 接线；队列容量为原 MaxPlans。 |
| `fs/cluster/files/direct_begin_operation.go:178` | 原 direct.begin 调用接线，保留原请求的计划安装及清理责任。 |

候选公开新增项都是进程内 Go 接口，没有新增 RPC、CLI、TOML、存储 option、卷/WAL/wire/event/snapshot 格式。FUSE、Afero、NBD 的远端写通过既有 core.Access→files/direct 链可达；旧 direct append 仍走 scalar，不新增导出专属配置。

## 持久边界与所有权

Authority 只接受一个显式注册、能由完整 journal/snapshot 重建的 WAL-only 纯 RAM domain；native、missing、cross-domain、其他 engine 在 prepare 前拒绝。真实公共 gate、migration fence、journal 标量 cut 与 activation/activeTerm 复核，以及稳定 committed/applied prefix 均保留。每项仍是原独立 v1 acquire event，原 sequence/Previous/hash 链连续。weighted Raft 的 whole-tail exact durable ACK、quorum、本机默认同步 Tx 与按序 Apply 保持；每条 FSM entry 仍分别执行原 Authority 同步 journal Tx、Stage/Publish。组是可见的有序 applied prefix，失败不承诺业务回滚。

多请求仅在有界私有虚拟状态依次规划；singleton 只读 committed 状态，不 clone 整图。冲突、owner、TTL、容量或编码失败项不 prune 过期 lease、不推进虚拟 epoch；成功编码后才推进前缀。每个选中有效 caller 的取消都取消整组，并同步复核 Context.Err，短 deadline 不被首项延长。unknown/global error 返回的精确 Record 只供 cleanup，不能安装成功计划或重放为 scalar。

files 在 enqueue 前已持原 pending/MaxPlans、mutation pin、cleanup permit；未 enqueue 的取消无 durable token，enqueue 后原 RPC owner 必须同步 join buffered reply，保留预算直至成功安装或将 late/unknown 精确 token 移交原 cleanup。worker 立即处理首项，无 linger；collector 仅在实际 Authority prepare 中 drain 已存在积压、最多64项，无 overflow goroutine。prepare 前失败未选中的任务保留排队。Close 先 join RPC/reaper 生产者，再最终 drop、seal 两队列，锁外等待 Acquire worker、releaseDone 与 cleanup worker；取消的 Close 留资源供 fresh context 重试。清理移交不等于 durable Release 已完成。

自动能力要求已启动的 weighted runtime、归一化预算 entries≥64/bytes≥8MiB、原始 incarnation≤512B、Manager.max≤DefaultMax4096。较小 engine 预算、513B+ 身份、4096+ manager、HashiCorp/paired/custom 不支持实现，以及缺 Store/既有 cleanup budget 均保留 scalar。原逐 entry/组总字节硬限继续执行；已选组失败不自动重放。

## 已有验证及范围

最终四包 affected normal **49.521s**、actual race **66.192s** 均 exit0。root 额外 replica+cmd **35.300s**、全量 test **10.604s**、vet **1.567s**、build **3.434s** 全 exit0，gofmt 检查无输出；before/after 源码冻结均稳定。QA 的 `race8` 只是兼容标签，实际 race 为 raft/authority/writerlease/files **4包**，CGO_ENABLED=1；普通测试为0，GOWORK=off。

同进程真实认证三 HTTP voter/独立 bbolt 测得3个 Acquire 的 leader Raft Tx.ID **+1**，各 Authority DB **+3**，原逐 entry app Sync 保留。较短500ms caller 在两份真实 durable Append ACK 已产生但暂扣交付时到期，整组 unknown 保留原 indices/精确清理 token，释放后仅原事件 Apply，再 exact ReleaseBatch。组合回归是同进程三 HTTP voter+native namespace bbolt+Memory chunk backend：同组 token→FenceAll→原 `core.CommitExternalBeforeAdmitted` 返回 ErrStale，mapping/version/watermark 不变、900B 完整旧正文读回；没有 Files RF3 上传。files 的认证 control RPC 回归使用受控 lease batch surface，仅证明队列/预算/取消/Close 所有权。

产品六步骤是**2次构建+4次产品/harness执行**，全部 exit0、源码稳定：build-pure 1.276s；weighted-normal 9.927s；Hashi-normal 20.723s；build-race 8.376s；weighted-race 34.931s；Hashi-race 25.911s。weighted 为真实同宿主三 Meta+三 RF3 Data 多进程 snapshot/restart/relay 隔离，两种构建各两份产品报告均成功；Hashi 为同宿主 Linux netns/veth 的多数派、paused-writer/native-admission 回归，Acquire 保持 scalar。最终进程、mount引用及 netns/route 已收尾，Hashi 普通/race 各六端口关闭。**这些产品运行未证明 cohort>1、事务节省或吞吐收益，也不是跨物理机/整机掉电资格。**

有效最终负控有两项：同 gate 改回逐 command proposal 的 final-v4 真实 exit1，打印 Raft 同步 Tx+3、期望+1；省略成功虚拟 put 的 final-v3 真实 exit1，经原 Apply fail closed。两份源码均恢复到精确冻结 SHA。初版 fence fixture FAIL、漏 raft import 的 build FAIL 原件保留；目录冲突的 scalar-negative-final-v3 在 Go 前 FileExistsError，明确为无效 harness，不计负控。files 旧 scalar 路由另有真实失败/恢复记录。AB readiness 首次缺少 `root-gates/race8.json` 的静态 FAIL 也保留：失败前零 clone/Go/build/SDK/timed/audit；修复只是原四包 race result 的 byte-identical alias，没有重跑或改原 QA。

独立审查 v1 对旧 final-v2 为 **REQUIRES_UPDATE**：B1 要求大容量/长身份能力 fallback，N1 建议在 active runtime 验域拒绝。v2 对 final-v3 为 **PASS_STATIC_REVIEW**，两项均关闭；静态保守组上界6,199,128B<8MiB不是大状态运行测量。v1 原结论保留，v2不授予产品或性能资格。

## 实际筛选、整轮核账与维护

原预声明3对、每 case 400×c1/c8 已完成，原 first-and-only 独立审计 **PASS：1562 checks、942 refs、0 issues**。4800次写0失败，原SDK有156次完整抽样读回，不能写成全部4800次完整读回；RF3的28800份证据是路径/字节关联，不另称receipt证明。

| 并发 | base ops/s 中位 | candidate ops/s 中位 | 中位数之比变化 | 配对变化的中位数（独立指标） |
| --- | ---: | ---: | ---: | ---: |
| c1 | 109.958 | 109.321 | −0.579312% | −0.930692% |
| c8 | 135.265 | 135.966 | +0.518242% | +0.462795% |

c8虽3/3配对正向，仍未达到原≥5%必要门槛；c1回退在≤3%内不能补偿该失败。screen为 **NOT_MET**，root决定 **NOT_ADOPTED**。原screen自身只计算必要筛选、不自动作采纳决定，其原字段保持不变。历史709218d百万测试和dcdfbae旧/新对比资格保持各自已验证的范围；本次共享宿主三对短诊断不能将它们升级为当前HEAD资格。

一次只读36DB核账（18 application+18 Raft）显示：每个 application Tx.ID=8399，journal1..4999连续，namespace2533/placement865/writer-lease1601；Lease为800条原v1 acquire、800 release、1 fence。每个Raft保留1..5000、commit5000、1 noop，其余4999项与application逐条完整字段匹配。每case最低Raft Tx.ID在base/candidate均为5007，其他副本因角色/选举/hard-state等约9993..10003。该整轮证据含setup、读回、delete，不能推导timed fsync次数、实际Acquire cohort>1或整轮事务减少；v1事件本来没有组标记，不能拿release形状代替Acquire组计数，也不跨副本累加为唯一命令。

最终封存已出：15 direct refs，不递归膨胀求和；raw证据未改，Go窗口释放。48个owned server退出、48个声明端口无监听，无owned group/mount残留，36DB无FD/mmap泄露。AB封存时main为clean987、1384输入/e5a7ddf…；1392输入/233a254…候选仅留隔离目录。base ELF为66ca82b6…、candidate ELF为5fdf48fd…（与产品pure一致）。

引用小清单（直接路径、bytes、SHA-256）及实际结果见 [writerlease-acquire-cohort-screen-20261127.json](writerlease-acquire-cohort-screen-20261127.json)；分层指南、地图、交接笔记、验收/环境和最终报告在同一步文档提交维护。本步只提交文档拒绝记录；本报告不把候选接口描述为已合入，也不把下一只读选点审查描述为已实现优化。待补的是绑定当前HEAD的百万级与正式旧/新资格，以及完整rollout、全局验收未闭合项、RAID/EC组合、跨物理机与真实掉电；历史已通过项不重判为OPEN。历史范围见[百万级资格](multiwriter-cap1m-709218d-qualification.md)、[拓扑补审](multiwriter-cap1m-topology-erratum-20261126.md)与[旧/新资格](old-singlewriter-dcdfbae-qualification-20261126.md)。

主树文档提交前已复核 gofmt、四受影响包测试、全量测试、vet 与纯 Go build，全部 exit0；使用有效 Go 测试缓存，1384 个 Go/module 输入仍为 e5a7ddf…，结果原件由 JSON 绑定，测试命令时长不作为性能数据。

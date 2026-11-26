2026-11-26 元数据勘误：本报告保留的 current raw/summary 权重误报已逐 startup 配置核实，实际 Meta 为等权 `[1,1,1]`、优先级 `[100,80,60]`。历史数值与原件不改；先前拓扑元数据完整资格撤回，旧 verifier PASS 不证明真实配置权重，新版拒绝该误报。见[勘误与范围](benchmark-topology-reporting-20261126.md)。

# Weighted leader 单条提案的原子落盘

稳定 leader 的原路径先同步追加本机 entry，取得 follower durable ACK，再用第二个 bbolt
事务持久 hard Commit。本步把可用的单条提案暂存为独立 owned pending，先让远端真实持久
Append；当远端有效 ACK 加上待持久的本机权重足够时，在同一默认同步 bbolt 事务中写入
本机 entry 和 hard Commit。事务成功后才形成并发布本机 durable ACK、Last/Commit/match，
通知 Apply；客户端成功仍须等待本机完整 Apply。没有提前把本机权重当作已持久的 ACK。

[实现](../utils/raft/pending.go)仅用于 ProposeInTermProof 普通 command，要求 VotingReady 且
last==Commit==applied；旧 Propose/ProposeInTerm、noop 和恢复中的尾部保持原路径。
不合批多个 command，不减少 Authority committed→native Apply/Sync→Authority applied 的两笔
原事务，也不改变 RF3 receipt、CAS、lease/generation fencing 或事务内的 Sync。HashiCorp
引擎不使用这条 weighted 路径；真正的多 command group commit 仍未实现。

pending 不属于持久 WAL、公开 Last/Commit、正常 match 或 decode cache。现有 per-peer
replication/backoff/InstallSnapshot 负责发送，每个 Call 获得独立 Data，精确 member/config/
term/MatchIndex 的成功 ACK 才能入账，只有 VotingReady voter 的配置权重有效。
唯一活动 pending 由现有 proposal gate 与 Node.mu 管理，数据受 MaxEntryBytes 限制；每个
inflight Call 仍独占其请求副本和对应旧 pending 引用，响应结束才释放，不新增 pending goroutine。

原 term 取消时，必须先把未解决的 pending 同步保存为普通未提交尾部，再释放 proposal gate；
后续 ReadBarrier 或 proposal 会覆盖该 index，不复用已在远端出现的命令位置。取消与完成竞态
仍按原成功/ErrIndeterminate 语义处理，不能重放 mutation。换 term、same-term Append/InstallSnapshot
退位、Close 和 fatal 清除未持久 pending；旧 ACK 不能计入新提案。快照/compaction 只使用
实际 durable applied prefix；晚到 ACK 对应已被 snapshot 覆盖的条目直接丢弃。

persistStateLocked 接收 future hard state，在同步事务成功后才发布至 RAM；默认事务保持
bbolt Sync。两个包内 hook 只供测试分别暂停在事务返回前、同步事务完成后/RAM 发布前，
产品为 nil；它们在 Node.mu 下调用，不得递归 Node API。Call/Apply 的取消与 Close join
契约保持不变；底层同步持久 I/O 仍不是可随 context 中断的操作。

## 正确性与实际产品

真实 HTTP、多 Node 和独立 bbolt WAL 回归通过实际 Tx.ID 确认候选稳定路径一笔 write transaction，
旧 API 仍两笔；远端 Handle 已持久而 ACK 被扣留时，本机没有该 entry/Commit/self match，
ReadBarrier 也不能绕过 proposal owner。覆盖七类坏 ACK、零权重 learner、取消 index 保留、
旧 term 迟到响应、caller/transport Data 独立性、原子事务回滚、same-term snapshot 两个退位分支、
Apply 阻塞及 committed-but-unapplied 的两事务 fallback。Apply fixture 是 RAM machine，
重新创建后从实际 committed WAL 重放；它不是独立 native 应用数据库的持久性证明。

SIGKILL helper 在同一个子进程内拥有三份真实 Node/WAL，transport 调用本地 Handle；三个断点为
entry+Commit 事务提交前、事务成功但尚未发布 RAM、成功 Propose ACK 后。父进程先原始只读检查
bbolt，再两次 Open/Start 重放，验证原先成功的命令及已提交新命令不会丢失，未提交事务整体回滚。
这是进程崩溃原子性，不是跨进程 transport、跨物理机或物理掉电。

独立错误计票负控保留全部 Sync：只忽略 VotingReady=false，或错误赋予 learner 正权重，
两个目标测试均实际收到成功 Proof(Index=2,Term=1,Applied=2)，按目标断言失败；恢复后同组通过，
pending.go SHA 恢复一致。首轮新测试 unused 变量编译失败，以及过度要求异步错误 cause 的断言失败
均保留；后者改为原 API 的 ErrIndeterminate 契约，并继续核对 Status.Error 和实际事务回滚，
没有改变产品错误语义，也没有删除测试。

固定 v2 focused 普通/race package 5.240/6.713 s；主树 affected 37.084 s、full 34.978 s、race 49.952 s、vet 1.157 s、build 1.314 s，全部 exit 0。
现有真实三 weighted Meta/三 RF3 Data 产品门禁普通 14.445 s、实际 race 产品+harness 42.147 s，
覆盖快照、落后 follower 受控重开、TCP relay 隔离、旧 leader SIGSTOP/SIGCONT、替代选主及完整读回；
产品报告、自有 PID/端口/挂载根及源码/ELF 前后校验通过。它不是新增 pending 任意断点的多进程注入。
全部数据在 disk4，CGO=0、race=1，GOWORK=off，未使用 /data1。

## 吞吐诊断与限制

A/B 预先声明 base b75bd57 与同一 base 加 v2 的两组交错 base/candidate，400×c1/c8、256 B raw、
1 MiB fixed chunk、backend 确认；每操作 CreateData+WriteAt+Sync(true)+Close。三 weighted Meta、
三 RF3 Data、单 voter Auth 和 Gateway 均为同宿主 loopback；两侧共享已完成的 SDK setup cache，
GOMAXPROCS=2、GOGC=200，不丢宿主页缓存，保留现有工作负载，测量期间无本任务 Go 构建/测试。
只有每侧两样本，不给统计或正式旧/current、跨机、掉电资格。

实际 generated Meta 配置为 weights=[1,1,1]、priorities=[100,80,60]，Auth 为单 voter
weight=1/priority=100。审计发现既有 benchmark 报告的 meta.voter_weights 被硬编码为
[120,100,80]，与全部十二份 Meta 配置不符。原 raw 和配置保持不变；实际配置的 SHA 与选取字段
绑定在本次摘要及独立审计中。两侧真实拓扑相同，以下只报告观察值，不能将错误的 raw 拓扑字段
当作已验证资格；脚本元数据修复另行提交，也不追认历史报告的权重字段。

| case | c1 ops/s | c8 ops/s |
|---|---:|---:|
| base1 | 97.307 | 123.018 |
| candidate1 | 108.982 | 123.316 |
| base2 | 95.276 | 116.539 |
| candidate2 | 104.561 | 129.204 |

吞吐按所有 worker 第一次操作开始至最后一次完成计算，不相加各 worker 速率。
两样本中位数 c1 96.2915→106.7715 ops/s（观察 +10.88%），c8
119.7785→126.2600 ops/s（观察 +5.41%）；对应阶段 wall 中位数
4.168654→3.793389 s（-9.00%）、3.353168→3.183900 s（-5.05%）。
四 case 3200 次 measured write 全部成功、0 failure，104 次写入抽样完整读回；
另有 3456 次 setup-only cleanup，全部 stage 记录 6656，均远低于一百万上限。
每 case peak 800 文件+64目录，Data physical files 4800，四 case 合计19200。
RF3 每 case 两个显式 checkpoint 的新路径集/内容 SHA 一致，但 raw 仍为
spot_check_content_correlation_only、dataset_coverage_complete=false、
durability_receipt_correlation_supported=false；没有逐成功写入的 receipt/object 对应证明。

候选/main/product archive 的 711 个生产 Go/mod/sum 输入逐项相同；ELF 分别绑定，不声称
带 VCS 信息的主树 ELF 与 archive 或 worktree ELF 相同。最终检查可见 /proc 内执行文件位于
精确 AB 根的进程为空，32 个声明端口关闭，无自有挂载根引用；不代表宿主所有进程为空。
[摘要 JSON](weighted-pending-atomic-commit-20261126.json)记录源码、门禁、四 raw 与审计绑定。 独立审计为 pass_with_metadata_warning，258 项检查无其他问题，绑定548份worker JSON及28份实际配置，保留上述权重警告。最终manifest 111 项，SHA-256 `ff9c729cdc8ba47299be30679fe528e082854e903d1f038997b6ee831c826bb0`。证据根：
`/srv/compactfs-xfs/disk4/cpfs-raft-pending-20261126.pc00mnfs`。

卷/WAL/command/snapshot/wire 格式与公开接口未变，无新增配置项，默认共识引擎仍为 weighted。FUSE/Afero/NBD
仍共用原 core/远程 SDK，weighted Authority 自动走既有 ProposeInTermProof；旧节点的原 Append
协议兼容，未另做 mixed-binary 滚动集群资格。HashiCorp 生产切换、generic/HTTP/background/dirty
owner 的完整代际退役、RAID/EC 故障中写入、跨物理机与物理掉电仍开放；本步不能说已消除
正式 dcdfbae 对照中 current 91.898 与 legacy 2250.352 ops/s 的约 24.5 倍差距。

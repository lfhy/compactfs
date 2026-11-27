# A/C cohort 排队位置短审（0 Go）

结论：不能把“每 case 800 acquire/release”写成“每次 collector 都是 singleton”。当前 main 为 `26ecde08483c13ded72c4b0911e4425ae3eebfc6`。本次只读源码与已发布报告；0 Go/build/test/SDK/product/benchmark、0 DB 读取/解析、0 proc 扫描；不接触 Q 正在运行的 A/B 样本。

A 的 v1 acquire 本来每请求一条，即使多个命令进入同一个 Raft durable proposal，事件仍逐条保留。已发布36DB核账只证明800 acquire/800 release、逐entry app Tx保持，以及整轮最低Raft Tx未观察减少；无 group 标记，不能恢复每次 collect 长度（[报告JSON](/root/compactfs/docs/writerlease-acquire-cohort-screen-20261127.json:783)）。C 的18DB是800个单目标v1 release、0个v2 revoke；它证明已提交payload匹配目标数为1，不能排除 collector 还接到 stale/重复或被期限过滤的任务（[matcher](/srv/compactfs-xfs/disk4/cpfs-cleanup-gate-cohort-20261127.q5cw4des/source/fs/cluster/writerlease/release_batch.go:70)）。没有重新解析这些 DB。

固定 producer 是每worker一个进程/Client，c8不是同一Client串行锁。每个worker严格完成 `CreateData → WriteAt → Sync(true) → Close` 再开始下一次；256B fixed/raw是一窗口、一条direct.begin。`WriteAt`内部是 begin→prepare→RF3 PUT全部join→publish_commit（canonical命中则commit）。参见 [producer启动](/root/compactfs/scripts/benchmark-multiwriter.py:1283)、[逐项操作](/root/compactfs/scripts/benchmark-multiwriter-client.go:610)、[SDK](/root/compactfs/fs/cluster/files/direct_client.go:149)、[RF3 join](/root/compactfs/fs/cluster/files/direct_client.go:648)、[最终提交](/root/compactfs/fs/cluster/files/direct_publish_commit.go:139)。producer/SDK相关四文件在 main、A/source、C/source 的SHA逐一相同。

实际等待与 drain：

- A enqueue 前，RPC先过 original generation fresh Gate；该Gate与事务争用同一Authority semaphore。然后还要取状态锁、占pending/cleanup permit、真实ExternalSnapshot drain及owner重验，才进入 acquireQueue。源点：[入口](/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue/source/fs/cluster/files/server.go:615)、[snapshot到enqueue](/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue/source/fs/cluster/files/direct_begin_operation.go:155)、[fresh Gate](/root/compactfs/cmd/server/meta_service_generation.go:40)、[共享gate/read](/root/compactfs/fs/cluster/authority/weighted_authority.go:244)。
- A worker立即处理first；真实TransactWALOnlyBatch先取gate，prepare才collect，collect只nonblocking drain当时已有积压，最多64，不等未来Acquire。原RPC一直join自己的reply。[worker](/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue/source/fs/cluster/files/lease_acquire.go:54)、[真实prepare](/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue/source/fs/cluster/authority/wal_only_batch.go:47)。
- cleanup的入队更晚：legacy direct持`s.mu`与file gate执行publish/native commit，成功才dropLease、enqueue；其他请求可先等在状态锁/fresh Gate，而非cleanupQueue。[锁](/root/compactfs/fs/cluster/files/server.go:718)、[publish/commit与drop](/root/compactfs/fs/cluster/files/direct_publish_commit.go:51)、[enqueue](/root/compactfs/fs/cluster/files/direct.go:150)。cleanup是异步尝试，Sync/Close返回不等于该token已durably release。
- C worker的first固定原deadline；进入真实Authority prepare后才drain queue/carry，至多扫描64、过滤过期/较早deadline，再做exact matcher/去重。[collector](/srv/compactfs-xfs/disk4/cpfs-cleanup-gate-cohort-20261127.q5cw4des/source/fs/cluster/files/lease_cleanup.go:115)。它只扩大“等gate期间已入queue”的窗口，不能把仍在RPC Gate、snapshot或publish里的工作变成待释放token。

这些上游串行点与worker立即服务，使积压机会有限，是源码可支持的调度推断；没有采样证明它们是实际NOT_MET的因果。每worker至多一个未返回Acquire，不代表8个worker合起来至多一个。A/C worker等Authority时不持状态锁，源码没有collector≤1不变量。

现有局部测试也反证“类型结构不允许多项”：A [RPC测试](/srv/compactfs-xfs/disk4/cpfs-authority-lease-cohort-20261127.vp59mdue/source/fs/cluster/files/lease_acquire_test.go:121)能排入3项，但batch surface是受控替身；C [真实Authority测试](/srv/compactfs-xfs/disk4/cpfs-cleanup-gate-cohort-20261127.q5cw4des/source/fs/cluster/files/lease_cleanup_collect_test.go:41)能collect3项，但测试直接drop已建计划，绕开producer完整publish链。二者都不能代替历史screen的collector轨迹。

本审查不选新的生产优化：没有发现强制singleton的结构阻断，也没有足够因果证据再包装A/C或已拒绝的publish长锁方案。若Q筛选后仍要研究cohort，最小可实现下一步是仅补**真实SDK→原Gate→native snapshot→queue→实际Authority**的确定性组合fixture，先填证据缺口：

1. gate在RPC入口前被占时，断言请求尚未进入worker；删掉fixture的原generation Gate必须真实FAIL。
2. 两个不同文件完成真实snapshot后，仅在测试wrapper暂停返回；占住真实Authority gate，再让这两个现成owner入队，放gate后断言只收集现存任务。没有生产linger、未来Acquire等待或TTL延长。
3. A断言真实Raft组持久事务一次、app仍逐entry；C断言多matched-target payload。collect移到gate外或改逐条proposal必须精确FAIL。
4. 对这些交错加取消/Close/Fence，保留原期限、late exact token cleanup、permit join和unknown不重放；原Sync/quorum/RF3/native admission照旧。

以上只描述未来测试选点，本次未写实现或测试、未运行新负控；未推荐生产采纳或任何提速结论。逐文件SHA、行号、事实/推断分类见同名JSON。


同RPC begin+prepare 选点（仅可行性，0实现）：Q已由root报告筛选为NOT_MET；此处独立评估控制RPC合并，不借用Q的proof接口，不解释A/C的collector轨迹。源码没有发现对**fixed/raw、offset=0、单窗口且完整覆盖当前文件**请求的格式或锁序硬不可能；这只是可实现候选，不是安全实现已完成，也没有预期提速或采纳结论。

client在Dial的`volume`回复中已校验并保存Format/ChunkSize、Encoder、MaxIO和NamespaceID，raw不进入compute encoder替换；不必先begin才能计算本次完整原始字节的hash/descriptor（[配置](/root/compactfs/fs/cluster/files/client.go:104)、[raw初始化](/root/compactfs/fs/cluster/files/compute.go:128)、[descriptor](/root/compactfs/fs/cluster/data/protocol.go:68)）。但`File`只有handle/inode/generation，无权威size；CreateData也未缓存size。不能把调用方给的len或旧Stat当作“完整覆盖当前文件”的证明。服务端原begin已有真实ExternalSnapshot及原owner重验，须在该边界核验offset=0、snapshot.Size与本次len完全相等、长度不超ChunkSize/MaxIO，再允许新的lease/placement；不合格请求保留原路，不能先Acquire后以“未执行”返回fallback（[File](/root/compactfs/fs/cluster/files/client.go:346)、[snapshot及Acquire顺序](/root/compactfs/fs/cluster/files/direct_begin_operation.go:155)）。并发远端改变仍受原lease/CAS/native admission，不能把snapshot称为无限期全局size证明。

现有request已能携带offset/size、descriptor及Reference；现有reply可同时容纳Direct和Object，控制RPC无需承载raw上传体。body/encoded bytes仍由写调用保持到全部RF3 PUT join；服务端回包是计划值与对象值，不能把私有Prepared所有权交给client。新路径还必须沿用完整plan/object响应校验、RF3 receipt与最终publish_commit/native提交，canonical Existing仍走原校验/commit分支（[wire字段](/root/compactfs/fs/cluster/files/protocol.go:82)、[两种回包](/root/compactfs/fs/cluster/files/protocol.go:135)、[字节所有权/PUT join](/root/compactfs/fs/cluster/files/direct_client.go:567)、[最终确认](/root/compactfs/fs/cluster/files/direct_publish_commit.go:126)）。

锁序可复用的前提是begin阶段完成并放开`s.mu/f.mu`，再进入prepare；prepare不取f.mu，Prepare/签票在s.mu外，最后按原session epoch、handle/file、同一lease指针、durable token/epoch/fence/expiry重验。不能持begin的f.mu调用prepare。真正需要补的所有权边界在两阶段之间：begin安装后原defer不再释放lease；若prepare/Gate/签票失败或close/cancel抢先，组合RPC必须接管精确lease/cleanup permit、私有未安装Prepared及mutation生命周期，交还原cleanup且只释放自己的reservation。ReleasePrepared只释放RAM reservation，不能回滚已持久placement；cleanup移交也不等于durable Release已经完成（[begin安装/解锁](/root/compactfs/fs/cluster/files/direct_begin_operation.go:235)、[prepare独占与清理](/root/compactfs/fs/cluster/files/direct_prepare_operation.go:14)、[最终重验](/root/compactfs/fs/cluster/files/direct_prepare_operation.go:136)）。直接顺序调用两个现有handler并把reply拼起来，不能证明这些失败边界已闭合。

另一个明确不安全的捷径是复用`beginDirect`的通用EAGAIN循环：它会重发EAGAIN，而prepare在Store.Prepare及签票之后仍有EAGAIN出口。组合接口必须将可确认的Acquire前busy与可能已获得lease/placement的错误分开；后者、网络错误、lost ACK都不重放、不切回旧写请求。原RPC每阶段fresh generation Gate目前位于dispatch外层，直接调用两个handler只自动经过一次；保守选点须保留原begin与prepare各自的fresh准入，不能把Acquire前的proof借给后续签票。这样评估的是少一次传输，不能据此删quorum/read/sync边界（[重试](/root/compactfs/fs/cluster/files/direct_client.go:465)、[晚EAGAIN](/root/compactfs/fs/cluster/files/direct_prepare_operation.go:147)、[Gate与dispatch](/root/compactfs/fs/cluster/files/server.go:603)）。

这是可选协议能力，需要volume显式协商并绑定重连能力；旧server缺省、partial/非raw/多窗口及History保持原流程。当前VolumeInfo没有明确History声明，不能用HasWriteback、raw或现有PublishCommit位推定History关闭；需服务端按实际运行配置决定是否声明新能力。现有PublishCommit与重连校验可作为接线选点，不能直接借旧能力位改变语义（[能力字段](/root/compactfs/fs/cluster/files/protocol.go:52)、[重连绑定](/root/compactfs/fs/cluster/files/reconnect.go:141)）。这些是未来源码变更的必要条件，本审查未实现新method/能力/owner。

若后续选择此点，最低确定性测试应覆盖：

1. 真实SDK单窗口完整raw写只少一次控制RPC，原两个fresh Gate、durable Acquire、真实RF3 PUT/receipt及最终CAS/Sync仍被执行；这只证明调用形状，不能称提速。
2. partial、旧server、History、并发size改变均在新lease/placement前得到明确原路结果，原preimage保留；伪造完整覆盖条件的负控必须FAIL。
3. 在begin已安装、prepare/签票尚未返回时控制cancel/Close/Fence，断言不回成功计划、私有Prepared只释放一次、exact lease/permit仅移交一次，原quiesce/join闭合。
4. 注入晚EAGAIN或lost ACK，断言没有第二次Acquire、fallback或自动重放；移除该区分的负控必须FAIL。跳过fresh Gate/lease或错误plan/object/receipt也须被原边界拒绝。

以上测试本轮均未编写或执行。候选可行性与A/C的非singleton结构结论彼此独立；Q NOT_MET不因本审查改变。

# Placement native 单 Authority 事务候选筛选（2026-11-27）

结论为 **NOT_ADOPTED**。三对共享宿主 A/B 的 c1/c8 中位吞吐观察分别为 +2.9468407351% / +3.8036584807%；c8 未达测前固定的 5% 门槛。后续确定性重入测试又在候选和 clean17c 原路径复现了 cut 错配，独立阻止把该候选作为正确性已闭合的优化采纳。原始 PASS、FAIL、准备错误和静态审查均保留，不修改门槛或替换样本。

本报告配套 [机器摘要](placement-native-atomic-screen-20261127.json)。私有证据根记作 `R=/srv/compactfs-xfs/disk4/cpfs-placement-native-atomic-20261127.5z2pyucw`；原始配置、身份和凭据日志继续留在隔离目录。

## 候选与回退

基线为 `17c009e036aa78349ea22ddc3cbdd297d9e3d3de`。候选通过实验接口 `Authority.RegisterDurableNative(domain, apply)`，只为 weighted 的 fresh stable-cut placement 选择原 native Apply+Sync 成功后，用一笔默认同步 Authority bbolt Tx 写入原 entry 与 Committed/Applied/DomainApplied，再发布 Authority RAM。它不是跨数据库原子事务，也不是多 command group commit。

候选只涉及以下四份生产文件，源码保留在 `R/source`、冻结 patch 和被拒绝备份中：

- `fs/cluster/authority/authority.go`：显式注册与候选回调。
- `fs/cluster/authority/durable_native.go`：fresh cut 校验、native 成功后的单笔 journal Tx、失败拒绝。
- `fs/cluster/authority/weighted_authority.go`：仅 weighted committed FSM 的候选分派。
- `cmd/server/ha.go`：placement 显式接线。

另有三份新测试：`durable_native_test.go`、`durable_native_crash_linux_test.go`、`cmd/server/placement_native_atomic_test.go`；三份叶子 AGENTS 分别属于 authority/server/placement。共 10 个 owned 文件；656 份旧测试逐字节未改。候选全递归 Go/module 输入为 1380 项，map SHA 为 `43d384181d7523878f9babf8808bfa229b9df0d14ca10e26176805265c0156e1`，生产 patch SHA 为 `8e193adf037341dfe41c7dcac0fb9af94f797b71d2d4a3054443d3a0084c552d`。

原 Register、namespace、WALOnly、pending/duplicate/abort、paired 和 HashiCorp 分派保留原路；原命令编码、卷/entry/快照格式没有变更。native-ahead 恢复仍须依赖实际 committed Raft tail，snapshot/participant 的 exact-cut 与 ahead 拒绝保持，不能用 native marker 推进 Authority。

`R/root-rejection-restore.json` 记录 10 个 owned 文件已从主树撤回或还原，当时恢复到 1376 项输入、clean17c，并与干净 A/B base 相同；R/source 和 A/B 原件未改。该记录 SHA 为 `b4e35c8618dcd5488e9db863d533f655ac00ffc5431488601b27112775ca3cc7`。**RegisterDurableNative 不作为当前生产接口保留**；回退检查点不代表后来独立修复 S 的工作树状态。

## 原门禁的通过范围

根集成记录为 `R/root-integration-v1.json`。下表只报告原冻结候选当时实际执行的检查；它们未覆盖随后复现的取消/重入交错，不能据此宣称总体正确性通过。

| 检查 | 原结果与范围 |
| --- | --- |
| 受影响包 | authority、placement、cmd/server，`-count=1`，exit 0 |
| 全仓测试 | `CGO_ENABLED=0 GOWORK=off go test ./...`，54 个 ok 包，其中 43 个 cached，exit 0 |
| race8 | utils/hashicorpraft、cluster、authority、auth、files、placement、writerlease、cmd/server；CGO=1，exit 0 |
| vet/build | `go vet ./...`、`go build -trimpath -o bin/compactfs .`，CGO=0/GOWORK=off，均 exit 0 |
| 原 focused 普通/race | native/journal 四边界 SIGKILL、旧 Register replay、exact snapshot/tail、journal 错误拒绝、原路径兼容，均在各自声明范围通过 |
| 旧 route 精确负控 | exit 1，两 case 实际 Authority transactions=2、期望 1；原失败保留 |
| 真实产品 | weighted 普通/实际 race 与 HashiCorp 普通/实际 race，四门禁 exit 0、源码前后一致、自有资源清理为空 |

根门禁 manifest SHA 为 `93f5ace18752b26078b12a7de5c1b27bd74009a2bd7f73eb0eb56c722e4c79ed`。产品 manifest 为 409 个引用，SHA `0eeb64b819fac435e9e2ef2907b7c8851e9654b01eae7315319398ead94fb69c`：weighted 覆盖真实 TCP relay、snapshot、SIGSTOP/SIGCONT/reopen；HashiCorp 覆盖 Linux netns/veth 多数派及 paused-writer/native admission，均限同宿主。

产品 pure/race ELF SHA 分别为 `29bae4190f46afbf6c78fe80f5cffda525c4333058159d3c00bfd6cf50f38483`、`af79dd58486d0771031ed759d5e61d50adc283a21b76ddf9471534e99ca62b5f`。根默认 build 另有 VCS/build 输入，ELF 为 `4f0a2c64cd992bbb2309a10c3fa5a872a84235e7aa454e5a60a29936846a167d`，不混称同一产物。

## 预声明 A/B 与独立首审

测前固定顺序为 base1、candidate1、base2、candidate2、base3、candidate3；每 case 新建 3 Meta（weight 1/1/1、priority 100/80/60）、1 Auth、3 RF3 Data、1 Gateway。每侧先 c1 后 c8，各 400 次 write，256B raw、最大 chunk 1MiB、backend，经 Gateway proxy 执行 CreateData+WriteAt+Sync(true)+Close。native Sync、durable Lease、proposal quorum、RF3 都保留。

实测为同一物理宿主 loopback；Linux `6.12.0-211.73.1.el10_2.x86_64`、Go1.26.0 linux/amd64、2 socket/96 logical CPU（Xeon Gold 6336Y 2.40GHz），内存记录 461141080 kB。GOMAXPROCS=2/GOGC=200，CGO=0/GOWORK=off；缓存未清、用户活负载保留，raw 不用 FPGA。metadata=bbolt、三个独立 Local Data 目录、read cache/read ahead/writeback/metadata backup 关闭。数据只在自有 disk4 隔离目录，不写 /data1。

A/B base/candidate 全 Go/module 输入数为 1376/1377，production/module 为 720/721；候选 A/B clone 只移入四份生产变更，三份新增测试未参与产品构建，但原测试保留，生产字节与完整测试候选相同。server build flags 为 `-buildvcs=false -trimpath`，SDK 为 `-trimpath`。base/candidate server SHA 分别为 `dd9b7e615c059ffef43ba86360274781f7acdc4e4a435825f0f8ea5bf7e6c5ef` / `29bae4190f46afbf6c78fe80f5cffda525c4333058159d3c00bfd6cf50f38483`。

实际导入 producer SHA 为 `2130215d34a1a9be85f36530f5881ba2034190284313e36c7e230e32ea6c1221`，通用 SDK 源 SHA 为 `3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7`；各侧 SDK ELF、实际配置和 worker 绑定见 JSON。SDK build flags 从已绑定 producer 重建，不冒充独立 subprocess exec 逐字记录。

| 对次 | base c1 | candidate c1 | c1 配对变化 | base c8 | candidate c8 | c8 配对变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 103.331 | 105.266 | +1.8726229302% | 135.527 | 130.563 | −3.6627387901% |
| 2 | 112.092 | 108.673 | −3.0501730721% | 130.874 | 135.852 | +3.8036584807% |
| 3 | 102.909 | 106.376 | +3.3689959090% | 128.902 | 137.335 | +6.5421793300% |
| 中位数 | 103.331 | 106.376 | +2.9468407351% | 130.874 | 135.852 | +3.8036584807% |

单位为 ops/s。每 stage rate 以实际 worker 的成功数除以最早 measure_start 到最晚 measure_finish 的全局区间秒数，按原规则取三位小数；不是整 case wall，也不是相加各 worker rate。六 case 均 exit 0，12 个 source/ELF/tool guards 通过；coordinator 114.269s 包含启动和收尾，不作为吞吐分母。

`R/adoption-screen-intent.json` 在构建/测量前固定：c8 median≥5%、至少 2/3 对 c8 正向、c1 median 回退≤3%。后两项满足，首项失败，所以性能 screen **NOT_MET**。只有三对同宿主样本，没有置信区间；正向观察不建立稳定收益，也不把拒绝结果解释为稳定回退。完整精度保留在 JSON。

独立冻结审计器只首跑一次、exit 0：**1553 checks、933 artifact refs、0 issues**；随后 933 引用再次重哈 0 mismatch。合计 4800 measured + 5184 setup_only 标签 = 9984 记录，0 失败；setup_only 是非测量标签，不保证都在 timed write 之前。完整读回为原 helper 的 156 次计数；最终三副本共 28800 实体文件核对 path-set 和所有相同路径字节/SHA。

首审覆盖固定源码、ELF、SDK、producer、配置、worker union rate、计数、payload checksum、最终 RF3 和 cleanup，**不作总体正确性或采纳决定**。156 读回不是逐 ACK receipt；每 stage checkpoint 仅保留 label/count/method，最终 retained path-set 复核不补写历史逐 stage 列表、每次成功 mapping 覆盖或 API 持久回执。原 `spot_check_content_correlation_only`、`dataset_coverage_complete=false`、`durability_receipt_correlation_supported=false` 原样保留。

## 整 case Authority Tx 核账

另一个冻结工具首轮且唯一执行，读取六个已停止 case 的 18 份 Meta Authority DB：36 个 bbolt 元页 FNV-1a checksum 全通过；同 case 三副本 current journal 长度帧化摘要与分类相同。整 case 每 DB 的 base TxID=8399，candidate=7534，三对均差 **865**；固定公式为 base `2*(namespace+placement)+writerlease+2`，candidate `2*namespace+placement+writerlease+2`。

每 case journal=4999：namespace2533、placement865、writerlease1601。placement865=800 次对象发布+64 次 c1 volume allocation+1 次 startup init；不是 865 次 timed write。每 case 分解为 startup7 + directory preparation64 + write-owned4064（含异步 release/volume）+ posttiming file/directory delete864。c1/c8 各 400 条单目标 release，共 800 个 target 全释放，最终活 Lease=0，因此本轮 writerlease 合批差项恰为 0。

这是 **whole-case durable TxID/current-Btree 固定公式核账**，不除以 800 写成每 timed-op Tx/Sync 成本；异步 release 不保证 ACK 前完成，目录准备可能位于全局 worker 时间区间内。未统计实际 fsync/fdatasync syscall，也未证明其性能占比、全 freelist/hash-chain 或新持久性保证。源绑定取自冻结 A/B clones；核账运行 0 Go/build/产品/负载，manifest SHA 为 `5286fe814916f32d2951895237381151a5cd378363651fdabff177704c054f0d`。

W/P/F 历史 raw、summary、worker、审计和 manifest 保持字节；R 核账是独立 sidecar，不反向升级旧资格。原 P 核账 17 项文件重哈 0 mismatch，manifest SHA `561283ee1bb66b2025e72199bfab55117811518db3e16347d4bc38763f2f60dd`；P 自有 lease 合批差异不拿 R 的 4999/865 结果覆盖。

## 后续真实重入失败与审查范围撤回

在原 A/B/首审完成后，用独立源码副本、真实单 weighted voter、独立 native bbolt Sync 与真实 Commit 取消，精确暂停第二 Transact 于 scalar status 读取之后、decorate 之前；随后允许前一 FSM 完成并实际同 term reactivation，再恢复第二次 prepare。

| 初始场景 | 首次结果 | 观测 |
| --- | --- | --- |
| native-first 候选，native Sync 后、journal 前 | FAIL/exit 1 | 旧 Last0 与新 active 拼接，第二 prepare seq1，预期 seq2；Raft Commit3/Applied2、histories diverged |
| clean17c 原 Register，同 native gate | PASS/exit 0 | RAM Last 已为1，第二 prepare seq2，Commit3/Applied3；仅证明此 gate |
| clean17c 原 Register，journal 同步 Tx 成功后、RAM publish/native 前 | FAIL/exit 1 | 仍捕获旧 Last0；第二 prepare seq1，Commit3/Applied2、histories diverged |

两次真实 FAIL 均保留了 `metadata commit outcome is indeterminate; recovery required`、关闭错误与 `metadata authority histories diverged`，并检查 usable journal 未能推进。提案只校验 term，旧 Authority cut 可与重新激活的准入状态错配并提交同序不同 payload；这是实际锁可达交错，不是进程内 fake transport 推断。该测试不测生产故障发生率、RF3 故障或跨机多数派。

原 `R/independent-review-v1/final-review.json` 的 `NO_BLOCKING_FINDINGS_STATIC_REVIEW` 及原文完整保留；其把候选总体准入视为无阻断的范围已由这个后来具体交错推翻，撤回说明在 `R/reentry-review-v1/review-scope-retraction.json`。原 review 的局部静态检查和原门禁数据不被改写成从未执行，亦不能继续作总体正确性资格。

后续独立修复根为 `S=/srv/compactfs-xfs/disk4/cpfs-authority-admission-cut-20261127.qpl7pzce`，处理普通 weighted Transact 的 admission cut；其源码和实际根 QA/产品结果见[独立修复报告](authority-admission-cut-20261127.md)。该修复不恢复 R 候选或为其授予采纳资格。

## 限制、错误保留与证据入口

单 voter 四边界 SIGKILL 是进程崩溃重放；Sync 错误在真实调用前注入，不能称真实 fdatasync EIO。native-ahead snapshot 是保留真实 native/Raft tail 的旧 exact export cut fixture，启动 helper 测试不冒充完整 CLI 多进程快照故障。旧 Register 恢复用同 binary 旧 API，Hashi focused 直接 FSM 兼容也不等于历史 ELF 或跨机 rollout。物理掉电、torn write、跨物理机、正式旧/current 对比、RAID/EC 在线重建写入和全项目验收均未因本轮闭合；namespace convoy、长锁及正式性能差距继续开放。

所有原始问题保留：旧 route 精确负控；初始静态 capture 的一行 comment 哈希勘误；首审后只读 shape inspection 对 list 调 keys 的 AttributeError；核账准备对合法 cleanup_errors=null 调 len 的 TypeError、误猜 replication.go 文件名的只读 lookup；以及上述候选/base 首次真实 FAIL。它们不通过修改冻结规则、覆盖结果或复跑审计消除。文档准备另记录一次把 root-integration-v1.json 误当目录的只读 FileNotFoundError，不影响证据或触发任何 Go/负载。

R 最终 [证据索引](/srv/compactfs-xfs/disk4/cpfs-placement-native-atomic-20261127.5z2pyucw/final-evidence-index.json) 含 **405 个直接引用**，SHA `62573b5c2cfbb652539d6a2d75b3a31fe2f787895f367478e06fcfd841493631`；root 当场重哈 0 mismatch。它包含原 focused/负控/根门禁/产品/A-B/首审/核账/回退及最终私有 reentry 交接。409 产品、933 首审等 nested 集合重叠，不能相加称独立 artifact 总数；索引排除未来 S 根 QA/产品和公开 docs，避免循环。

原报告准备记录与选定依赖 SHA 清单保留在 `R/doc-preparation-v1`；未修改冻结工具、ELF、原 case 或历史证据。公开报告最终绑定见配套 JSON。

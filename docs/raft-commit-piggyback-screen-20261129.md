# weighted scalar commit piggyback：固定筛选未采纳

2026-11-29，结论为 **NOT_ADOPTED_FIXED_SCREEN**。固定十二例完成，原 driver terminal exit 0、wall 228.210120628s；`screen-results-v1.json` 的 `success=false`。c1 三对中位数 +4.778374048790468%，低于预声明的 5%，即使有两对正向也不满足采纳条件。没有追加样本、重跑筛选或调整阈值。

候选五份生产源码与六份测试变更始终只在隔离 worktree；主树从未引入 `PiggybackScalarCommit`，无需撤回主树代码。本步只新增本报告及维护文档，全部既有 Go 测试保留。历史 20.5397 倍单 Writer 写差距、当前正式/百万级复验、迁移/operator fence、在线重建写、跨物理机及掉电资格继续 OPEN。

## 固定矩阵与结果

三对 × c1/c8 × baseline/candidate，共十二例；顺序 B/C、C/B、B/C。每例 1,000 个测量文件、64 个 warmup、4,096-byte raw、1 MiB chunk、`backend Sync(true)`、1,000 次完整读回及每 64 文件一次采样。三等权 weighted Meta（priority 100/80/60）、三 RF3 Data、Auth/Gateway 位于同宿主 loopback，产品 `GOMAXPROCS=2/GOGC=200`；不 drop cache。硬件、argv/env、配置、源与执行身份以冻结 plan/runtime admission 和每例 sidecar 为准，不把本机结果外推跨机。

| 并发 | pair 1 gain % | pair 2 gain % | pair 3 gain % | 中位数 % | 原门槛 |
| --- | ---: | ---: | ---: | ---: | --- |
| c1 | −2.2842556613984266 | 4.778374048790468 | 5.764923159469126 | 4.778374048790468 | ≥5 且至少两对正向：FAIL |
| c8 | 5.894090661477258 | −5.801195097532441 | 4.2541902863052705 | 4.2541902863052705 | 中位数 ≥−5：PASS |

十二例均 exit 0；合计 12,000 次测量写、12,000 次 full readback、768 次 warmup、192 次 sample，十二个停止态 reader 均退出 0。RF3 与读回正确性通过不授予端到端提速。独立审计从未舍入整数纳秒作分数复算，c1 中位 `2060501185/431213874`%、c8 中位 `26778689200/6294661827`%，与原拒绝判断一致；浮点末位差异不改变门槛。

## 候选边界与当前实现

候选只对显式开启能力后的 fresh、稳定前缀、单 scalar pending 成功路径省掉冗余 follower commit notification，把 follower commit 推进留给下一真实 append 或普通 heartbeat；ReadID probe 发送 `LeaderCommit=0`。配置默认 false，私有 `cmd/cluster` weighted RuntimeConfig 才设 true；HashiCorp、wire、日志格式及持久化协议未变。noop、batch、普通广播、取消和恢复仍通知。force OR 与 owner-specific pending demand 分开，只有同 term/exact tail 有效 ACK 覆盖该 owner 才可消费其 demand，不能清新 owner 或普通 force；单 self 多数也按原 owner 资格判定。

真实 quorum durable log ACK、本机日志/HardState 同步以及 leader Apply 完成后才成功返回的边界保留。follower 的 ACK 不等于其 native Apply 已完成；不能以延迟 follower commit 描述确认降级或省 Sync。真实 HTTP 三节点覆盖下一 append/heartbeat 推进、ReadID 不依赖 follower commit、取消后 ordinary wake、H 交接、exact tail/nonce/VotingReady，以及旧 leader 成功 ACK 后 SIGKILL、落后 commit 的 follower 选主继承 durable tail/current-term noop。该证据是同宿主进程崩溃，未模拟 fdatasync I/O 故障、物理掉电或跨机。

当前主树仍在 pending publish 与普通 commit 推进处通知复制，ReadID 使用原 LeaderCommit，`replicationWanted` 仍为 `map[string]bool`；没有新 cap API、CLI/TOML 接线或上述六份候选测试。五份私有生产变更为 `cmd/cluster/raft.go` 及 `utils/raft/{types,pending,protocol,read}.go`；六份测试变更（含三个既有测试文件的包装和三个新测试）全部在候选 tar/patch 留存，未删除主树测试。

## 来源、构建与定向证据

全部原件位于 disk4 隔离目录 `P=/srv/compactfs-xfs/disk4/cpfs-raft-commit-piggyback-20261129.6RbJgW`，身份日志与凭据不入仓库。clean baseline 为 `4955b0a13894f8b855891b5940d65c5d6f08ae40`；本步主树 parent 为 `8ca74defe025fd87f03c225c3004ccfc8f3471d1`，两者 Go/module 字节相同，不能把不同 MD HEAD 写成相同 Git commit。

| source cut | Go/module 输入数 | canonical SHA256 | 使用范围 |
| --- | ---: | --- | --- |
| clean baseline / 当前主树 | 1419 | `c27542c5b9479b85ed322b3c558ecd9dbe18a8f430a05bb13a6303062ae106c9` | baseline 产品 / 本步主树六 QA |
| 候选旧测试 cut | 1421 | `812b971756e3d2407cdb37b10b648f8ae49744ca8574394af44d8e3423e71c22` | focused-v4 / qa-v2 |
| 候选最终 cut | 1422 | `ce1e6ad00d21dd1f261151252702ef99e83ca9bbf712687e7cadc5f0dac83a22` | pending-only / qa-v3 / 固定 A/B |

最终 cut 相比 812 只增加 pending-only 测试；五份生产字节不变。`candidate-source-final-v1.json`、`candidate-Go-module-inputs-v1.tar.gz`、`candidate-tracked-Go-diff-v1.patch`、`baseline-binding-v1.json` 绑定全部来源。构建/定向验证使用 Go 1.26.0、Linux amd64、`GOWORK=off/GOMAXPROCS=4`，normal `CGO_ENABLED=0`、race `CGO_ENABLED=1`，TMPDIR 为 disk4/tv32、GOCACHE 为既有 `cpfs-weighted-entry-decode-20261128.ty3_7lpa/go-cache`。本步不触及 /data1。

| 实际 ELF | SHA256 |
| --- | --- |
| baseline-compactfs | `b3547e39aff5cbdeec70ce4e4e7227d5c9b32f2216c98467dec69a5e8c90a5ff` |
| candidate-compactfs / QA Meta normal | `fa80479f3da45a77057e2d4ab9b33489c533a90bdf3983a56a5a3f4c29bcb5ca` |
| QA Meta race | `faee7124e3d289b6a9f49233a205d0275268226680ae28870b73324e9e18c693` |
| QA Auth normal test | `6f61e1a25bee928f71abc787f1efc5988260fd49e0ce3c9b051cdcab3655df56` |
| QA Auth race test | `2f69598ae95d7694ac06839402aa3af75b3480dafc2c5b921b3729f64ece0a5f` |
| 共同 SDK client | `99a603ce85dc3ae9096a544745626a69e3f4ee1dd0714d6ba1c267b96a97a45d` |
| 停止态 journal reader | `9906763c53cbce6a655b64a63b71e3ef7bd806b48514059099c7f722f5a989c3` |

QA 四 ELF 的 readelf/buildinfo 实际均无 `vcs.*` 字段；不虚构 parent stamp。Go/module manifest、真实 build argv/env 和 ELF SHA 是各自独立证据。14 个原 focused ELF 及四个 pending-only ELF 的构建源、overlay 和 readelf 见两份 ledger，不能用 QA 产品 ELF 冒充定向测试 ELF。

focused-v4 normal/race 各三次，分别 219 个 Test PASS events、183 个叶执行、61 个独立叶，0 SKIP/FAIL（每次 35 个新功能叶与 26 个原回归叶）；wall 62.054911692626774/63.346214316785336s。最终 pending-only normal/race 各十次，20 个 PASS，wall 2.985160393/4.134674655s。最终 812 cut 真实旧 leader SIGKILL 各 mode 三次；此前 v2/v3/v4 总计十八次按各来源留存，不能都算最终 cut。

四个 production-only controls 在 normal/race 各一次，八次均 build 0 后真实断言 FAIL：恢复 commit wake、恢复 ReadID LeaderCommit、移除取消后的通知、ACK 错清普通 force。pending-only 补充两个真实 FAIL 则精确修改旧 worker defer，错误消费新 owner demand，暴露 follower WAL 缺失。后者证明该退出交接 cut，不能冒充另一条较早执行的 ACK owner 比较分支覆盖。

## 原失败与覆盖修订

所有原日志及错误版本保留，不用后续 PASS 改写：

- focused-v3 normal 三次通过，race 三次中一个 `TestWeightedRaftPiggybackCancelledCommittedApplyRestoresNotification` 失败：`scalar was notified before the caller cancelled`。夹具曾在原 noop worker 排入 baseline wake 前 park run；v4 先等 idle、只在测试 proposal 前排空 baseline wake，保留全部断言。原 race log SHA 为 `e7eb9e03dc044248c9a28b1d3ddd4730eff8b8396f2509c9d3ebbde9ba3801c4`；没有 DATA RACE 报告，也不把它隐去。
- qa-v1 在准备阶段读取不存在的 N/qa-v2/results.json，`FileNotFoundError`，实际执行零条 QA 命令；`qa-v1/setup-failure-v1.json` 保留。v2 使用已有完整十七项列表、新目录执行；setup FAIL 不是产品运行失败或十七项 PASS。
- `qa-independent-audit-v1.json` 两条错误假设要求 Meta ELF 带 4955 VCS stamp，原审计 FAIL 留存；v2 仅纠正为实际四 ELF 无 stamp，不重跑 Go 或替换 ELF。v1 SHA `68b46943945b85fe459b9907b0d7920df7bebe0c96a345cbf4b027cf4266127f`。
- 最初 H 测试设置 `force=true` 可救援丢失 pending pointer，不能证明 pending-only demand。最终独立测试先 park/idle/清 baseline wake，核 force=false 和新 owner demand，再在 ticker 仍 park 时释放旧 worker；二十次 PASS 与上述两次精确负控闭合该缺口。原 H 结果仍保留各自范围。

## 两代完整 QA 与独立审核

qa-v2 的 812 cut 与 qa-v3 的最终 ce1 cut 各十七项实际 exit 0，wall 分别 393.313456368s / 354.883123953s；before/after 各自稳定。受影响 normal/race 为十一包，不能同本步主树五包六 QA 混计。

| 固定 gate | qa-v2 秒 | qa-v3 秒 |
| --- | ---: | ---: |
| gofmt | 0.424209919 | 0.426435533 |
| affected | 57.995252506 | 53.011114121 |
| full | 84.154901218 | 77.722085537 |
| race | 112.845863253 | 97.624067284 |
| vet | 2.877365450 | 0.624520278 |
| build | 4.192754760 | 0.150403599 |
| race-build | 8.473658387 | 0.155619354 |
| meta-weighted-netns-normal | 23.911552372 | 28.167032981 |
| auth-normal-build | 1.343367244 | 0.187392893 |
| auth-weighted-netns-normal | 4.420932182 | 2.899839165 |
| meta-hashicorp-netns-normal | 15.707034855 | 19.951943422 |
| auth-hashicorp-netns-normal | 5.378380803 | 4.733445058 |
| meta-weighted-netns-race | 31.726706026 | 31.564169090 |
| auth-race-build | 2.430386791 | 0.189018849 |
| auth-weighted-netns-race | 3.987211886 | 4.184204201 |
| meta-hashicorp-netns-race | 25.458583167 | 25.621377494 |
| auth-hashicorp-netns-race | 7.985295549 | 7.670455094 |

八项 normal/race Meta/Auth weighted/HashiCorp netns 均有指定 RUN/PASS，无 SKIP；HashiCorp 保持原路径。`qa-independent-audit-v2.json` 实核 63 checks / 74 refs / 0 fail，SHA `ba92aa3149167a840876fe8d70ea453a2e255b1a0f1774c2508410d4767b6a81`。原 v3 network before 七接口→immediate after 九接口（netns 空，额外两 veth）照留；UTC 2026-11-28T20:28:06.626214+00:00 later 单 cut 回七、netns 空、四精确 QA ELF/owned PID 为零。离散 cut 不代表持续资源清理证明；v2 的旧 7→13→later 7 属另一轮，不能替换 v3。

`audit-screen-v1.json` 独立核 1,887 checks / 526 refs / 0 fail，SHA `efe2e0e3ac72c7939830a7484e96a84765eb551e13a4b0b12537bc7e15f9f4c7`；状态为 `INDEPENDENT_FIXED_SCREEN_EVIDENCE_VALIDATED`、`REJECTED_NOT_QUALIFIED`，`adoption_success=false`。它核十二例 stage/argv/env/源码/实际 ELF、全读 checksum 的 SplitMix64 重算、未舍入增益、144 DB 观察及三十六 Authority/Raft/native cuts。当前 DB 路径/size 与 reader 捕获 hash 引用交叉核对，未独立重开 bbolt 或重 hash 全部 DB；journal verdict 依赖冻结 reader，不是第二套数据库实现。后端 payload 未再扫描，RF3 checkpoint 内容相关不等于逐 API receipt 关联证明。Tx.ID 只观察，不作为整轮门槛或实际分组证明。

独立 later UTC 2026-11-28T20:37:16.690719+00:00 单 cut 核 186 个已知 process identities/PGID，无存活精确 owned identity、PGID member 或产品/SDK/producer path；没有发送信号或启动新负载。该扫描不是历史 census 或连续存活监测。

预算按每组三副本的 Authority 业务序号只计一次：65,460，加 SDK actions 24,960、namespace regular files 12,768、backend object paths 76,608，E2E 合计 179,796；加 focused 保守上界 44,680，总计 224,476，低于预声明 350,000 和绝对 1M cap。Authority physical copies 196,380、含 noop 的 Raft physical entries 196,416；以两者替代逻辑 Authority 后的替代库存口径为 551,812，不能再叠为独立业务操作。44,680 = 新功能 25,960 + 所选既有回归 18,720；每 fixture 最多两条显式 opaque command（batch 按两条）或十四次读 barrier，以 32 个逻辑操作/setup/noop/snapshot 加八个 owned 逻辑文件作保守 allowance。这不是实际内部 append/事务/syscall 行数；既有完整 QA 另列，未伪造 actual operations。

## 本步主树维护验证

主树 parent `8ca74defe025fd87f03c225c3004ccfc8f3471d1`，1419 输入/c275 canonical，before/after 与 baseline manifest 完全相同。按授权执行六项，全部实际退出 0，总 gate wall 215.185218097s；normal CGO0/race CGO1、GOWORKoff/GOMAX4、disk4 TMPDIR/cache。五包为 utils/raft、fs/cluster/authority、cmd/cluster、cmd/server、cmd/auth。

| 主树 gate | wall 秒 | 结果 |
| --- | ---: | --- |
| gofmt | 0.436302307 | exit 0，source stable |
| affected | 56.393060875 | exit 0，source stable |
| full | 66.482166252 | exit 0，source stable |
| race | 90.082913701 | exit 0，source stable |
| vet | 0.509305112 | exit 0，source stable |
| build | 1.281469850 | exit 0，source stable |

构建实际命令 `go build -trimpath -o bin/compactfs .`；保留 ELF SHA `7d17ff4be5a3c31c16629f423814bd51d8c9a4d7b637a005ef1bc14981e9b3ca`，readelf/buildinfo 核 CGO0/trimpath，实际 VCS 字段为 `vcs.revision=8ca74defe025fd87f03c225c3004ccfc8f3471d1`, `vcs.time=2026-11-28T19:57:43Z`, `vcs.modified=true`，与候选 QA 四 ELF 无 stamp 的事实分别陈述。本步没有新 benchmark、显式产品 netns 门禁或 Go 编辑；`P/main-rejection-qa-v1/{results,source-before,source-after,build-binding,completion}.json` 保留 argv/env、逐 log SHA、来源与实际构建证据。

本步 Go/module 与 clean baseline 字节相同，源与 ELF 另行绑定，不用主树六 QA 回填候选旧 cut、原失败或授性能资格。后续优先实际 begin/publish_commit 服务端同步事务与 RPC 子阶段诊断；现无新主树优化，不恢复此候选或其他已拒 R/U/same-cut 候选，不降低 Sync/quorum/RF3。

## 证据入口

冻结 plan SHA `b660c587baa2b7d4e58532c6372079e7a419fbf9ec2bc88a3ca72bf5810c232d`；runtime admission SHA `bb24e5221743fe7a4e5d95704f75e8a2e7f3340c9c7d8b1a2cdc0665a9cc602d`；原 screen results SHA `36013901964fb0f3769170835eb0f3eb09efbdc32df1518ed1a0d72775aa4993`。来源、raw、sidecar、失败和 archive 均留 P；不将大文件或身份日志纳入仓库。

- `focused-ledger-v1.json`：218 refs，SHA `bbd7d21b594e62438f281a603ccb495f5f17017e2b258fc8e9b693baf5ca8fae`。
- `pending-only-supplement-v1.json`：36 refs，SHA `abee317eedc63a16f9b472604554621ca3ccc3e7d7ed8f437b332aa2c1ef44a6`。
- `functional-budget-ledger-v1.json`：SHA `3e5c93e6455d1be5b7d572d7eb813a6e5e2ef68fbbde83dd3c149d0845223f0f`。
- [项目地图](../codemap/README.md)、[验收总表](multiwriter-acceptance-matrix.md)、[验证环境](multiwriter-environment.md)、[交接笔记](../.agents/note/CURRENT.md)。

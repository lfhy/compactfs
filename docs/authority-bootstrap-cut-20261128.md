# Weighted Authority Bootstrap fresh-zero-cut admission

2026-11-28，parent `0a51faf06b0cc3c03ce0eaf7248ecbd2ab53a8f3`。
本步修复 weighted `Bootstrap` 准备首个 seed 时使用旧零 cut 或未完成前缀的问题。
旧源码已真实复现三种额外追加；修复后四个 case 各重复 20 次，normal/race 各 80 PASS。
三项 guard weakening 负控已精确触发各自真实失败；完整 17 项 QA 全部 exit 0、八项网络测试显式 PASS。
本步没有吞吐 A/B；[正式旧/新对比](old-singlewriter-qualification-8cd3639.md)的
20.5397 倍写入差距仍 OPEN，不把正确性修复称性能改善。

## 源码与准入边界

唯一生产改动在 [`weighted_authority.go`](../fs/cluster/authority/weighted_authority.go)
的 `weightedTransactWithPostCommitProof`。一次捕获 engine `Status` 为 `v`，
同时交给 `decorateStatus` 和 fresh-zero Bootstrap 前缀检查，避免读取两份不同本地快照。
所有将进入 prepare 的普通/fresh Bootstrap 分支均重新比较七项 Authority 标量：
Last、Committed、Applied、HeadHash、Pending、Epoch、Incarnation；变化即 `ErrNotReady`。
普通写原有 Activation/activeTerm 检查保持；不隐式重跑可能拥有资源的 prepare callback。

fresh-zero Bootstrap 另要求 Authority 无 Pending 且 Last=Committed=Applied，
并要求同一 `v` 中 Last=Commit=Applied、LeaderID 为本节点；原 leader/Ready 检查保持。
这些只是拒绝本地不安全准备的检查，**不是新的多数派证明**，也不允许用 TTL/本地锁代替共识。
后面的真实 expected-term `ProposeInTermProof`、quorum 提交、本机 Apply、native Sync 均未改。
没有跨 quorum/FSM 等待新增持有 apply mutex；取消与 indeterminate 原契约保持。

Bootstrap 可由初次 activation callback 在 Active=false 时调用，因此未新增 Active-only 门禁；
普通写仍要求 Active。`bootstrap && captured.Last>0` 的旧 existing-history no-op 原样保留，
它不是 fresh read/完整同步证明，也不能据此声称所有 Bootstrap 调用都经过新七项复核。
Entry/WAL/卷格式、公开分布式接口、RPC、CLI/TOML、RF3、Lease/Fencing 均未变。
FUSE/Afero/NBD 仍使用原 core/files 路径；无导出专属设置。

## 真实旧源码反例与正控

新增 [`weighted_bootstrap_cut_test.go`](../fs/cluster/authority/weighted_bootstrap_cut_test.go)
包含四个顶层测试，固定计划先于运行；没有直接改写 Active、journal 或 Raft 水位。

| case | unfixed parent 上的实际结果 |
| --- | --- |
| CutChangedDuringReactivation | Bootstrap 捕获 Last=0 后暂停；第一笔真实 FSM 完成并经原路径同 term 重新激活，再恢复旧 cut。Raft Last/Commit 2→3，追加不同 payload 的 seq1，随后真实 ErrDiverged/fail closed；native 保留第一笔。 |
| UnchangedCutWithCommittedApplyGap | 第一笔 journal Tx 后、RAM/native 发布前暂停；两份 RAM 标量仍为零，而真实 Commit>Applied。第二 Bootstrap 在第一 FSM 仍阻塞时追加，Last 2→3；释放后发现重复 seq1 分歧。 |
| PreservedUncommittedTail | 三 voter 丢多数派后已有 Last=2、Commit=1 的 durable tail，Bootstrap 仍追加至 Last=3、Commit=1，应用 callback 为零；Close/Open 后读取 WAL 确认 Last/Commit 保留。 |
| ActivationBeforeActiveAndExistingHistoryNoop | activation callback 直接 Bootstrap，在发布 Active 前成功 seed；真实 native Update/marker/Sync 后普通写/Check 成功，重复已有历史的 Bootstrap 不新增提案。 |

前两反例及正控使用真实单 weighted voter 与原 Register/native bbolt/显式 Sync。
第三反例为同进程三个独立 voter、认证 TCP，关闭两个 follower 的 RPC/listener 失去多数派；
它不是 netns、跨物理机或物理掉电测试。offline Open 不调用 Start，Applied 此时重置为 0，
只对 durable Last/Commit 作重开断言，不能把 Applied=0 说成持久状态回退或丢数据。

`old-normal-v2.json` 实际 exit 1，精确三 FAIL、一正控 PASS；
`test-freeze-v2.json` 17/17 检查确认失败机制，而非靠编译失败、仅 timeout 计为复现。
old-v1 已看到额外追加，但末尾 offline Open 缺必需 Apply 配置；v2 只补一行
`weightedRaftConfig` 构造，断言未删，v1 原日志/源码及差异均保留。
freeze-tests-v1 对 `go test -json` 拆开的长 Output chunk 逐条解析而失败；
v2 仅离线合并/解析同一日志，没有为修解析重跑 Go，也没有覆盖首次错误。

## 冻结输入与已完成 focused 验证

带身份的配置、日志与测试数据只保存在本机隔离目录，不进入 Git：

```text
/srv/compactfs-xfs/disk4/cpfs-weighted-bootstrap-cut-20261128.b68mi4j9
```

`plan-v1.json`、unfixed source、v1/v2 test、fixture diff、旧运行及 frozen 检查分别留存。
修复 1414 个 Go/module 输入在 focused 前后相同，canonical SHA-256：
`67ed238628c2f12dd832f544b3d0b7cdd24b894817ff2d5f386baee342b1d460`。
生产文件 SHA-256 `f0029323bd2b159f530202e95957a999ba3103d01e98e60f85a53cac25c88833`；
最终测试 SHA-256 `1d949e575210acbb419de0cb55616de2461c479055ff475af631adbaa99aac38`。

| focused 原件 | 实际结果 |
| --- | --- |
| fix-normal-v1.json / jsonl | 4 case ×20，80 PASS，无 FAIL/SKIP；wall 33.221320194s |
| fix-race-v1.json / jsonl | 4 case ×20，80 PASS，无 FAIL/SKIP；wall 37.339470520s |

`runtime-targeted-audit-v1.json` 先核 14/14 checks、33 references，仅覆盖 focused/负控；
其原时点 QA pending 保留，最终 QA/运行绑定另由后面的 completion audit 核验。
命令为 `go test -json [-race] -count=20 -timeout=150s -run '^TestWeightedBootstrap' ./fs/cluster/authority`。
normal 使用 CGO_ENABLED=0、race 使用 1；均 GOWORK=off、Go 1.26.0、GOMAXPROCS=4，
TMPDIR 为 disk4 短路径 `tv32`，GOCACHE 复用 disk4 隔离 cache，无 `/data1` 写入或服务操作。
这里只运行有界确定性测试，不运行文件性能基准；没有百万文件或物理故障资格。

## 机制负控与完整 QA

`negative-v1/results.json` 三项 overlay 均真实 exit 1、expected_mechanism_detected=true：
只取消 Bootstrap scalar 比较触发 case1 duplicate；只删 `v.Commit!=v.Applied` 触发 case2 duplicate；
只删 `v.Last!=v.Commit` 触发 case3 durable tail 追加，分别 wall 3.475914281/3.269407155/4.285436248s。
三者均为预期机制失败，不是编译或 timeout；main 生产/测试 SHA 未改，`fix-ready-v1.json` 单独绑定。
`qa-v1/results.json` 共 **17 项全部 exit 0**：gofmt、八包 affected、full、八包 race、vet、
pure/race 产品 build、normal/race Auth test build 九项，加八项真实网络门禁。
`source-before.json` / `source-after.json` 均为 1414 输入、67ed2386…，前后冻结相同。

| 实际 netns 门禁 | normal wall seconds | race wall seconds |
| --- | ---: | ---: |
| Meta weighted | 24.406503389 | 32.431453127 |
| Auth weighted | 4.287815758 | 4.377461869 |
| Meta HashiCorp | 16.916723330 | 26.146911517 |
| Auth HashiCorp | 5.661924262 | 7.064718461 |

八项均有对应测试名的明确 PASS、无 SKIP；它们是同宿主真实子进程/netns 门禁，时间不是吞吐比较。
`binary-binding.json` 留存四份实际运行的 ELF；Meta 经 `CPFS_META_RESTART_BINARY` 选用，
Auth 直接执行保留的测试 ELF 并以其自身启动服务 helper，均不是仅给外层 harness 加 race。

| ELF | SHA-256 |
| --- | --- |
| compactfs-normal | `3fb3f179d2ac2e0562ff2193087407203cba1c230108ec88f60db50e1d0c3074` |
| compactfs-race | `c0d4dde30e1d0b4418d2e118aa70e453c6e15183af2b64e0919ff8c1b7be5f24` |
| auth-test-normal | `75102d72660c649edbaa02f71fbabd646241635383018a4136e3d48243a25e74` |
| auth-test-race | `2bcb007a5686586b7c3bcd9ced2d6c96290dced0116ea635bc37535460012e87` |

Meta buildinfo 为 parent 0a51faf、vcs.modified=true；race ELF 为 CGO1/-race，normal 为 CGO0。
Auth test ELF 没有 VCS stamp，以实际 build argv、冻结 source、ELF SHA 绑定；不能写成 clean committed ELF。
原 QA network before 为 7 links、after 为 13（多六条 veth），两次 named netns 均空；
`root-live-cut-v1.json` 后来的单次 cut 仍有 `cfspvh267102`，artifact 字面路径扫描仅命中 reader 自身，
未见产品 ELF。不能把这些 cut 合并为原 before/after 相等、连续清理为空或归因为 guardian。
`root-live-cut-v2.json` 于 15:01:09 UTC 的后来单次 cut 已恢复为 7 条 baseline links、
named netns 空，四份 exact runtime ELF 的 `/proc/exe` 无匹配；这不改写原 after13/v1余1 的观测。
`completion-audit-v1.json` 独立核验 18/18 checks、47 references，SHA-256：
`da69bb8f2151d64dca09d015c2ab9af6c288f10224035e90f478478b12fb424e`。
其独立后来 cut 同样为 7 条 baseline links、named netns 空、无四份 exact ELF 的 argv0/exe 匹配，
日志中的 Meta PID 已无存，记录的 Meta HTTP/HashiCorp 与 Auth HTTP endpoint 在 host LISTEN 表无匹配。
这不是原 after-cut 相等或连续/原子所有权证明；端口检查不含未记录 Data 端口或匿名 namespace sockets。
审计只读 source/log/ELF/config 与当前 cut，没有重扫 native DB/payload，没有删除 link 或操作服务。

## 范围与下一步

本步限定 fresh-zero Bootstrap 的准备准入，不能修复已经包含冲突 seq1 的 poisoned WAL，
也不是任意 raw Node.Propose、所有恢复/迁移路径的普遍分布式证明；已有分歧仍 fail closed。
HashiCorp Bootstrap 的并发取消/前缀交错未由本组定向 case 覆盖；八项网络 PASS 不补授该交错，
静态路径观察不是已确认缺陷，也不能称本步已修复 HashiCorp Bootstrap。
下一独立优化优先 weighted 串行同步事务路径，必须重新实现、声明矩阵并真实测量，
保留 native edits+marker 原子性、Sync/quorum、取消/重放/失败恢复；不恢复被拒绝的 R/U 候选。
Hashi WAL/native 转换与 operator fence、RAID/EC 在线重建写、当前完整 1M 资格、
跨物理机和真实掉电继续 OPEN；当前 focused PASS 不撤销或扩展各历史报告的原有资格。

# Weighted Authority prepare 准入 cut 修复（2026-11-27）

本步修复普通 weighted 写入在取消和同任期重新激活之间拼接旧 journal cut 的正确性问题。
changed cut 在 `prepare` 前返回 `ErrNotReady`，不执行 prepare、不追加，也不自动重试。
原 term-bound quorum proposal、本机 Apply 和 native Sync 保持。
这是独立正确性修复，没有吞吐提升结论。

完整 Go 门禁和真实 weighted/HashiCorp 普通及实际 race 产品门禁均已通过。
S 根目录为 `/srv/compactfs-xfs/disk4/cpfs-authority-admission-cut-20261127.qpl7pzce`。
完整机器绑定见[同名 JSON](authority-admission-cut-20261127.json)。

## 已复现的旧窗口

基线是 `17c009e036aa78349ea22ddc3cbdd297d9e3d3de`。
真实单 voter weighted Raft 运行原 `Register` 域及独立 native bbolt Apply/Sync。
包内 nil hook 只确定性暂停原本可被调度的边界，不伪造 quorum、取消或重新激活状态。

1. 第一条命令的默认同步 Authority journal 事务已成功，尚未发布 RAM，也尚未调用 native Apply。
2. 调用者取消，返回含 `context.Canceled` 的 `ErrIndeterminate`，释放 Authority gate；已提交 FSM 仍继续。
3. 第二个调用取得 gate，捕获旧 journal 标量 cut，暂停在动态 `decorate` 之前。
4. 第一 FSM 真正完成 journal RAM 发布、native Apply/Sync；运行时经过原 barrier/水位校验重新激活。
5. 第二调用恢复时，旧代码把旧序号/hash 与新激活状态拼接，prepare 得到重复序号 1。

真实错误 proposal 使用不同 payload，却再次提交应用序号 1。
旧代码最终 Raft Last/Commit 为 3、Applied 为 2，错误为 `metadata authority histories diverged`；
Authority journal 留在第一条完整序号 1。这是已提交冲突后的 fail-closed，不是安全的成功写入。

## 原始执行与负控

以下结果分别保留于 R 的 `reentry-review-v1`，没有以通过轮覆盖失败轮。
R 为 `/srv/compactfs-xfs/disk4/cpfs-placement-native-atomic-20261127.5z2pyucw`。
表中的秒数是各 Go package 输出；wrapper 时长及原始 argv/hash 在同名 JSON。

| 原始执行 | exit | 包时长 | 真实范围 |
| --- | ---: | ---: | --- |
| `base-first-v1` | 0 | 0.321s | 旧 native Sync 门禁控制；RAM Last 已到 1，第二 prepare 得到 2 |
| `candidate-first-v1` | 1 | 0.326s | 已拒绝 R 候选 native→journal 窗口复现重复序号及分歧 |
| `base-journal-first-v1` | 1 | 0.330s | clean 17c 默认 journal→RAM 窗口也复现分歧 |
| `fix-negative-oldguard-v1` | 1 | 0.315s | 仅移除新 guard，保留同一测试、hooks、Sync/quorum；prepare 错误进入序号 1 |
| `fix-final-normal-v1` | 0 | 0.418s | 最终修复及独立 fresh 调用 |
| `fix-final-race-v1` | 0 | 1.440s | 同一修复实际 race |

旧 native Sync 控制 PASS 不能外推 journal→RAM 边界安全。
最初静态审查漏掉“先取 cut，后重新激活”的交错，其范围结论已显式撤回；旧审查和所有原件保留。

## 修复与确认边界

源码位于 [weighted_authority.go](../fs/cluster/authority/weighted_authority.go) 的
`weightedTransactWithPostCommitProof`；原 journal 发布边界位于
[authority.go](../fs/cluster/authority/authority.go) 的 `storeCommittedEntryWithStatusInternal`。

普通 weighted 准入通过后、调用 prepare 前，重新读取 journal 标量：
`Last/Committed/Applied/HeadHash/Pending/Epoch/Incarnation`，并复核已读 `Activation` 与 `activeTerm`。
任一不一致就返回 `ErrNotReady`。
该本机复核防止已证明的 cut 拼接；分布式依据仍是原激活 barrier、term-bound proposal quorum 和本机 Apply。
它没有新增 quorum 或分布式互斥能力，也不把状态读取当作远端多数派证明。

[新增回归](../fs/cluster/authority/weighted_admission_cut_test.go) 保证 stale 调用 prepare 次数为 0，
Raft Last/Commit/Applied 不变、无 poison，第一条 journal 和 native payload 保持完整。
随后由调用者发起一次**独立 fresh 调用**，prepare 恰好一次取得序号 2，
原 native Apply 和显式 `native.Sync()` 真正执行，最终 journal/Raft 完整，`Check` 仍通过。
失败 prepare 可能拥有资源，因此本修复不在内部重放 callback。

新增两个包内调度 hook 在生产均为 nil；不得在 hook 递归调用 Authority。
功能实现涉及两份生产 Go 与一个新测试，叶指南、地图和交接记录同步更新；全部 656 份既有测试文件保持字节。
1377 项 Go/module 输入为 1373 Go + 4 module 元数据；input map SHA 为
`51f32b9046053e90220369b787eff7f9452da4fcac4042af7e891ff949a11ace`。
生产补丁 SHA 为 `eb86e08ea72d9a05880f3cb80d97419607adf19428411497ea8a1dc74411cc65`。

## 实际验证

根所有门禁均 exit 0、1377 输入不变；full 共 54 包，其中 39 cached。

| 门禁 | wrapper 秒数 |
| --- | ---: |
| affected：Authority/replica/cmd/server，`-count=1` | 44.893469 |
| `go test ./...` | 47.532220 |
| 8 包实际 `go test -race ... -count=1` | 63.494825 |
| `go vet ./...` | 1.132484 |
| `go build -trimpath -o bin/compactfs .` | 3.057380 |

根 manifest 为 `S/main-gates-v1/final-manifest.json`，SHA
`c44f50e5d8cd9c2febb8097530a62e8fe552eb8ec5fbc2c9a8d0f27697508fc3`。
根 ELF SHA 为 `3ead5513efb8f58ceca35a2b17192eddc5b7b4d28aa9871ff87514025d74a396`；
其 VCS 是 17c009e 基线加 modified=true，不能当已提交 clean fix binary。

真实三 Meta、三 RF3 Data 产品门禁全部通过，普通产品使用 CGO=0，实际 race 产品和 harness 使用 CGO=1：

| 产品门禁 | wrapper 秒数 | 结果 |
| --- | ---: | --- |
| weighted 普通 | 12.514011 | PASS |
| weighted 实际 race | 38.766812 | PASS |
| HashiCorp netns 普通 | 17.031002 | PASS |
| HashiCorp netns 实际 race | 29.006342 | PASS |

weighted 使用原 TCP relay、snapshot 和暂停/恢复/重开回归；HashiCorp 使用 Linux netns/veth，多数派丢失、替代选主、paused-writer fencing 与 native admission。各门禁源码不变、真实 PASS 非 SKIP，自有进程/网络/端口/挂载清理检查通过。
产品 manifest `S/product-gates-v1/final-manifest.json` 为 409 引用，SHA
`f4fc56d02cb1dbc2fadc32dd79e416eaeeb17adaff93e8461aecaaffbeb4f0e4`。
完整 [S 证据索引](/srv/compactfs-xfs/disk4/cpfs-authority-admission-cut-20261127.qpl7pzce/final-evidence-index.json)
为 73 个直接引用，SHA `bcd720622d68f881e807625e5c4279d8975167689fac23a952b565dd8f75e8c8`；根重哈 73 与产品 409 引用均无差。nested 引用重叠，不能相加称 unique 总数。这些门禁仍限同一物理宿主。

环境为 Linux/amd64、Go 1.26.0（go.mod 最低 1.25.0），常规 `CGO_ENABLED=0 GOWORK=off`，
race 使用 `CGO_ENABLED=1 GOWORK=off`；根 TMPDIR 为 disk4 短目录 `t.PwcyZy`。
数据与证据只在 disk4 隔离目录，本步不写 `/data1`、不改服务或用户数据。

## 兼容与未完成项

Bootstrap、HashiCorp、paired 分支未改，无新增 exported API、分布式接口、wire、卷格式、schema 或 CLI。
任意外部并发 Bootstrap 的安全性仍是独立未证风险 OPEN，不能外推普通 Active 准入证明。
本 guard 不自动修复已分歧的 committed WAL，不授权丢弃已提交命令或跳过恢复。

[R placement-native 筛选](placement-native-atomic-screen-20261127.md)约 3.8% 的观察未满足预声明 5% 门槛，
候选 NOT_ADOPTED 且已回退；其 `RegisterDurableNative` API 不留生产。
R 的性能、核账及产品证据不授予 S 产品资格，S 的正确性修复也不使 R 得以采纳。
namespace durable-native 仅为后续只读选点报告，尚未实现；snapshot 安装与恢复仍须原顺序，禁止 ahead 旁路。

当前 HEAD 百万对象/正式旧新对比、全局 dirty-owner 门禁、完整 rollout、RAID 在线故障重建写、
跨物理机和物理掉电验收仍 OPEN；本步不重跑百万基准，也没有提速或发生率结论。

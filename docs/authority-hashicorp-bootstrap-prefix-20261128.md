# HashiCorp Authority Bootstrap waits for the actual FSM prefix

2026-11-28，parent `6692db32df1369be2d00e7f1252a461924fc6763`。
旧实现已真实复现四个失败叶：此前调用取消后，第二次 Bootstrap 会追加内容不同的
`Sequence=1`；前序 FSM 失败时也能追加新 seed。只读持久 Raft 日志确认的是
`LogCommand`，没有把激活或修复生成的空 `LogBarrier` 索引增长算作重复命令。
修复后五个用例各重复 20 次，normal/race 各 100 个叶用例 PASS；完整 17 项 QA
与八项显式执行的 Meta/Auth normal/race 网络门禁通过。没有文件吞吐 A/B，
[正式旧/新写入差距](old-singlewriter-qualification-8cd3639.md)仍为 20.5397 倍、OPEN。

## 实现与所有权

唯一生产改动是 [`hashicorpTransact`](../fs/cluster/authority/hashicorp_authority.go)
的 Bootstrap 准入：用 [`Node.ReadBarrier`](../utils/hashicorpraft/node.go) 等待真实
upstream Barrier future。旧调用返回 `ErrIndeterminate` 并释放 Authority gate 后，
它已提交的 FSM 仍可能继续；本机 RAM 的 Last=Committed=Applied=0 不能证明没有前序命令。
upstream AppliedIndex 只记录 dispatch，不能当 FSM/native 完成证明。

真实 Barrier 和命令进入同一 upstream apply 队列，future 只在前序 FSM callback 完成后返回；
它仍经过多数派和 durable Raft log。本步没有在等待期间新增持有 apply mutex。
成功 Barrier 不传播此前 callback 的错误，因此等待后另查 caller cancellation 与 runtime poison，
再沿原流程核对 leader/nonzero term/Ready、Authority Pending/完整前缀、已有历史 no-op。
Bootstrap 仍可在 activation callback 的 Active=false 阶段初始化；普通写继续原 VerifyLeader
与 Active 要求，原 expected-term ProposeInTerm、响应 index/term/hash 校验、native Sync 不变。

取消等待可能留下已排队、稍后提交的空 Barrier；本步不保证无晚空日志。通用 adapter 的 Future.Error
等待 goroutine 也不由该夹具显式全部 join，可能等 upstream future 完成或进程退出；
这里只声明 fixture 自己创建的 caller 与实际 Raft/FSM/native owner 顺序。

HashiCorp 没有原子的 expected-term compare-and-append；现有 ProposeInTerm 在 enqueue 前检查 term，
完成后检查实际 log term，期间变化仍可能 indeterminate。本步没有消除该契约中的 TOCTOU，
也不修复已经出现重复命令的 poison WAL。没有新增公共分布式接口、配置、卷/Entry/命令或 snapshot 格式。

## 真实反例与正例

[`hashicorp_bootstrap_prefix_test.go`](../fs/cluster/authority/hashicorp_bootstrap_prefix_test.go)
使用真实单 voter HashiCorp runtime、保留到 Start 的 TCP listener 和默认同步 bbolt native domain；
native callback 写 payload/sequence marker 并显式 Sync。没有伪造 Active、Status 或 watermark。

- 首次 public Commit 与首次 public Bootstrap 两个子用例都在原 journal transaction durable 后、
  RAM 发布前暂停 FSM，取消并等待首调用，观察真实 reactivation Barrier 后再调用不同 seed 的 public Bootstrap。
  旧 WAL 分别留下 index5/index7 两条不同内容的 seq1；修复后第二次调用等真实屏障，看到已有历史即 no-op，
  native 只 Apply/Sync 第一条。日志中的空 Barrier 单独分类。
- 取消第二次 Bootstrap 后，在前序 FSM 仍借用 native owner 时启动 Close；Close 必须等待 callback 完成，
  再关闭 Authority，最后由夹具关闭外部 native DB。旧实现仍留下额外应用命令；修复后仅保留首命令。
  callback 在该夹具中明确不因 shutdown 取消跳过 native Update/Sync，这不是任意业务 callback 的完成保证。
- 直接向真实 node 提交可解码但 bad-hash 的前序命令，用测试持有的原 apply mutex 放大排队窗口。
  释放后实际 FSM 报 ErrCommitted 并 poison，RAM/native 均零；旧实现额外追加合法 seed，修复后 ErrNotReady。
  这个非法命令本身仍保留在真实 WAL，不声称修复或可继续服务。
- 原 activation callback 在 Active=false 时 Bootstrap 成功，已有历史 Bootstrap 不改 native，
  随后普通 Commit 返回 seq2，Check 通过。所有 owned caller 显式 join，失败 cleanup 也先释放暂停再 Close。

旧 normal 一次运行有四失败叶、一正控 PASS，wall 4.462399650s。
同一冻结测试 SHA `8f39944b34b4358a1144cf4e1ce599df60ab29f6bacd253c22ba46ee0e59ab3a`，454 行，旧/新断言相同。
修复 normal/race wall 30.082141012s / 34.658461112s，各 100 个真实叶用例 PASS，
另各 20 个父测试事件不重复计数。三个仅 overlay 的机制负控均真实 FAIL：
恢复 Bootstrap VerifyLeader 导致两个不同 seq1；移除等待后的 poison 检查导致额外 seed；
要求 Bootstrap Active 则原 activation callback 明确 ErrNotReady。无编译失败或 timeout 冒充。

## 冻结输入、全仓与产品门禁

所有记录在 0700 的 `/srv/compactfs-xfs/disk4/cpfs-hashi-bootstrap-prefix-20261128.ngsss8hk/`，原日志、命令、环境、overlay 和摘要保留。
normal `CGO_ENABLED=0 GOWORK=off`，race `CGO_ENABLED=1 GOWORK=off`，GOMAXPROCS=4，
TMPDIR=`/srv/compactfs-xfs/disk4/tv32`；GOCACHE 复用 disk4 隔离缓存。
1415 个 Go/go.mod/go.sum 输入前后相同，canonical SHA `110d4d38ca870bc0538bd9329b55e5b82edadcd8c0ba629b76523a88ea4eca81`；
生产文件 SHA `b2adb22b5a0b731d64f4db809da6301bb909bd2ab41c24bad4927a6f1c471208`。这些 SHA 绑定未提交候选，不能称 clean final-commit ELF。

| Gate | CGO | Wall seconds | Exit |
| --- | ---: | ---: | ---: |
| gofmt | 0 | 0.036377180 | 0 |
| affected | 0 | 55.161513635 | 0 |
| full | 0 | 69.612031734 | 0 |
| race | 1 | 92.991702210 | 0 |
| vet | 0 | 1.456760702 | 0 |
| build | 0 | 3.770689360 | 0 |
| race-build | 1 | 7.702812652 | 0 |
| meta-weighted-netns-normal | 0 | 29.551109032 | 0 |
| auth-normal-build | 0 | 1.253586267 | 0 |
| auth-weighted-netns-normal | 0 | 2.894899743 | 0 |
| meta-hashicorp-netns-normal | 0 | 16.617721321 | 0 |
| auth-hashicorp-netns-normal | 0 | 5.695848366 | 0 |
| meta-weighted-netns-race | 1 | 37.816078867 | 0 |
| auth-race-build | 1 | 2.363570376 | 0 |
| auth-weighted-netns-race | 1 | 4.380507439 | 0 |
| meta-hashicorp-netns-race | 1 | 29.627921086 | 0 |
| auth-hashicorp-netns-race | 1 | 6.075818745 | 0 |

Meta normal/race 实际选择留存的对应 compactfs ELF；Auth 用 `go test -c` 留存普通/race
cmd/auth 测试 ELF，再直接运行，由 helper 以 os.Args[0] 启动实际 netns 子进程。
Auth 测试 ELF 没有 VCS stamp，不称独立发布版 Auth binary。
四份实际 ELF 的 SHA：

- `compactfs-normal`: `ba5d5388cd84fb68a991a41f6410d2a3cf8399a711e7981f1b5d8454ab0ab188`.
- `compactfs-race`: `9f05d6ee1325e2705505cccb644c38acc3ffcd66ce931521ac5a4010a0fdf52d`.
- `auth-test-normal`: `4e3027ae1bf6d696abf02e019482c42847708d798a6e75a2b35fb0092002e932`.
- `auth-test-race`: `f02c2b232eb6d3be0db416e21429e69a5a8b9153c1d3b474a0aea3dbe7214e55`.

Meta ELF 内嵌 parent6692db3 / vcs.modified=true，精确源码 SHA、构建命令和 ELF bytes 单独绑定。
独立只读审查见 `source-review-v1.json`、`targeted-audit-v1.json`；全 QA/四 ELF/八网络记录的
摘要、环境、实际入口和当前资源切点另见 `completion-audit-v1.json`。
前者独立核对 945/945 项、23 引用；后者核对 23/23 项、45 引用，SHA
`fe993b3aec1a035c659fc546514f540409175dded564ba534ae1f4543b80653a`。
原网络 before/after 切点分别 7/8 个接口，
named netns 分别 ''/''；独立 later 切点
7 个接口、named netns empty=True，
exact retained argv0/exe 匹配 0/0，
日志 Meta PID 尚存 []。这仅是离散观测，不证明即时或连续清理；
host listener 检查只覆盖记录的 Meta/Auth endpoint，不外推未记录 Data 端口或匿名 namespace。

## 仍未完成

本步只修 Bootstrap 准入正确性，会为 Bootstrap 增加一个真实 durable Barrier；不是普通写路径提速。
下一步性能候选是 scalar Acquire 免除只读规划前的全 map 复制，及 placement 同一事务的重复卷 decode；
目前仅静态候选，不授性能或正确性 PASS，固定 A/B 门槛不变，也未恢复任何已拒绝候选。
历史 1M/8cd3639 正式对比保持原 commit 范围，不能绑定本步 HEAD。
HashiCorp 多成员 WAL/native 转换与 operator fence、RAID/EC 在线重建期间写入、当前 HEAD 正式性能、
跨物理机与真实掉电仍 OPEN。本步未写 /data1、未停止服务、未删除用户数据；
loopback 和同宿主 netns 多进程证据不能替代跨物理机或掉电资格。

# RENAME 微优化筛选：AVL 复用与最终一次属性发布（2026-11-17）

普通文件 RENAME 最终一次属性发布未通过唯一确认轮的事前门槛，不采用该候选，并停止重复该微方向求正。 AVL 节点复用未形成稳定 RENAME 收益，不采用。UNLINK 的改善来自另外独立验证并已采用的 publication 优化，不能用组合格的 UNLINK 正结果支持 AVL。

本轮仅合入既有冻结数据的筛选记录。观察主线为 `9df24dc5c2caf3fde63537c35d8500d117637877`；以下 ELF 来自各自归档源码，不把历史候选描述为当前主线运行时。完整行、配对、总体 CV（`ddof=0`）、来源与检查计数见[JSON](metadata-rename-micro-screen-20261117.json)。

## 候选和确认边界

第一组是 `324514c` 加 AVL node reuse V2 与 UNLINK publication 的组合对照，未含并发 admission 或 RENAME publication。AVL take 仍按原删除算法处理双子树，返回物理 detached 节点，完整重置后重新插入；失败准入不修改 RAM。它约省一次节点分配，但组件收益不等于 FUSE 收益。

第二组 baseline 为 `324514c` 加纯 UNLINK publication，candidate 只在 `KindFile` 普通 rename 的独占 `mu` 内更新 links/children/AVL 索引，然后发布 source 最终属性一次。它没有 AVL 节点复用，目录、exchange、目标处理、事务准入和持久确认边界保留原路径。

两轮 no-AVL 产品测量使用同一对 ELF。P1 是初轮控制，P16 只做一次独立确认；确认 gate 在运行开始前记录：配对吞吐中位数至少 +3%、至少 5/6 胜、P95 中位数回退不超过 +5%。无论结果如何都不再添加确认轮。

## 真实 FUSE 设置和校验

宿主为 Linux `6.12.0-211.73.1.el10_2.x86_64`，`/data1` 为 NVMe 上 XFS；daemon/helper 绑定 CPU8–15，GOMAXPROCS=8，controller CPU0，Go1.26.0，GOGC/GOMEMLIMIT/GODEBUG 未额外设置。元数据 native，raw codec、4MiB chunk，local worker，workers8、queue128、worker max procs/concurrency4，128MiB 读缓存，backend 同步配置；history、staging/writeback、metadata-backup、编码对象 cache 关闭。本地 cached/write-through，exclusive 元数据缓存开启，默认 PLUS；FUSE noatime、原生XFS relatime，未为对照remount。负载为空文件命名操作，不据此推断数据吞吐。

组合轮每格共20,000文件，no-AVL 初轮/确认每格共100,000文件，均16目录；P1遍历全部目录，P16每worker负责一个目录，P16总文件数没有乘16。helper 使用 `cwd=entries`、`root=.` 的相对路径，rename 由冻结 Go helper 的 `os.Rename` 执行，包含其标准库及内核请求行为，不冒称单一 RENAME RPC 成本。

每动作/并发/版本/轮次使用独立新卷。rename/unlink 在计时前 prepare、完整预遍历和字段校验，并 fsync；FUSE seed 普通关闭、按原配置重挂后测量。计时只覆盖 helper API返回（含格式化、时钟、延迟采集和worker启动），后续16子目录加 entries、guard、root共19次 fsync单独记录；前后两阶段共38次/样本，不把API返回当持久吞吐。随后完整manifest校验，再普通关闭和 fresh 同配置重开复核。

manifest检查路径集合、inode/别名关系、mode/size/nlink/uid/gid/rdev及atime/mtime/ctime纳秒字段；两链接 guard 保留。预遍历已预热命名空间；没有重挂XFS或全局drop_caches，不宣称冷缓存等价。CPU亲和也不等于整机独占，CPU0–3的辅助构建、组件/验证工作及宿主其他活动保留为限制。

## AVL + UNLINK 组合：完整108样本

每项 create/unlink/rename × P1/P16 × base/candidate/XFS × 六个完整ABC排列。全部结果如下；P95越低越好。

| 操作 / 并发 | base ops/s | candidate ops/s | 中位数之比 | 配对中位数 | 胜出 | P95变化 |
|---|---:|---:|---:|---:|---:|---:|
| create P1 | 18,266.29 | 17,915.51 | -1.92% | +0.09% | 3/6 | +4.08% |
| create P16 | 40,293.22 | 40,629.10 | +0.83% | +0.71% | 4/6 | -3.96% |
| unlink P1 | 37,514.59 | 37,672.54 | +0.42% | +1.03% | 4/6 | -0.60% |
| unlink P16 | 52,765.54 | 56,239.99 | +6.58% | +8.33% | 5/6 | -1.59% |
| rename P1 | 19,141.40 | 19,061.86 | -0.42% | -0.03% | 3/6 | -0.16% |
| rename P16 | 25,409.74 | 25,650.31 | +0.95% | +0.23% | 3/6 | +3.25% |

RENAME P1/P16 各仅3/6胜，配对约 -0.03%/+0.23%，P16 P95回退 +3.25%。因此不采用 AVL。UNLINK P16 的组合改善不能区分两个候选，归因必须依据另行完成的纯 publication 对照，不能反过来采用 AVL。

原批次的 XFS 原始 ops 与 CV 保存在JSON；本稿不把该20k组合的 XFS 比值移接到100k no-AVL候选或当前主线，也不据此宣称接近/达到XFS。

## no-AVL RENAME publication：初轮24样本

六组AB/BA交错，P1/P16各12样本。

| 操作 / 并发 | base ops/s | candidate ops/s | 中位数之比 | 配对中位数 | 胜出 | P95变化 |
|---|---:|---:|---:|---:|---:|---:|
| rename P1 | 19,409.81 | 19,445.41 | +0.18% | +0.22% | 6/6 | -0.51% |
| rename P16 | 23,534.24 | 24,741.28 | +5.13% | +6.03% | 4/6 | -10.87% |

P1收益很小但6/6胜；P16吞吐中位数改善较大但只有4/6胜，因此进入唯一事前登记的P16确认，而不是直接采用。

## 唯一独立确认：12个P16样本

| 操作 / 并发 | base ops/s | candidate ops/s | 中位数之比 | 配对中位数 | 胜出 | P95变化 |
|---|---:|---:|---:|---:|---:|---:|
| rename P16 | 23,061.78 | 23,755.48 | +3.01% | +2.58% | 5/6 | +4.86% |

确认 gate：配对吞吐 +2.58%（要求≥+3%，失败）；5/6胜（要求≥5/6，通过）；P95 +4.86%（要求≤+5%，通过）。普通文件 RENAME 最终一次属性发布未通过唯一确认轮的事前门槛，不采用该候选，并停止重复该微方向求正。

## 组件结果完整保留

RAM组件以双方共同的“AVL + UNLINK publication”源码为 baseline，再加 RENAME publication；MemoryEngine、1024文件、单caller，只测 Namespace.RenameEntry 接受/发布，没有持久化、fsync或FUSE。

| 确认 | same-dir吞吐中位数比 | 配对中位数 | 胜出 | cross-dir吞吐中位数比 | 配对中位数 | 胜出 |
|---|---:|---:|---:|---:|---:|---:|
| 500ms短轮，GOMAX4/CPU0–3 | +0.97% | +2.74% | 4/6 | +4.06% | +4.07% | 4/6 |
| 2s预定长轮，GOMAX3/CPU1–3 | +4.52% | +4.41% | 6/6 | +4.03% | +4.10% | 6/6 |

两组原始24行/12配对各自完整保存，短轮混合与长轮正结果不互相覆盖。分配均未减少：same-dir42、cross-dir50 alloc/op。它们解释为什么值得做产品筛选，不能替代本次 no-AVL 端到端证据或用来证明GC因果。

## 身份、正确性与复现材料

- 组合108：432份manifest、216个普通关闭的FUSE挂载代、4104次fsync；全部case、字段/alias/reopen断言和fsync通过，报告终态无自有挂载/daemon残留。原始报告 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/micro-combined-multidir/report.json`，SHA `8376136703e8cf4640631f203e2bd83b3b52dd5cbcb0e431fb4610834e6dd8fc`。
- 独立初轮24：96份manifest、72个普通关闭的FUSE挂载代、912次fsync；全部case、字段/alias/reopen断言和fsync通过，报告终态无自有挂载/daemon残留。原始报告 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/rename-publication-independent/report.json`，SHA `961c1b6a16276dcd6cdc7c63b8beb93caf21be3bf9b23c92478d1af1d62eda59`。
- 独立确认12：48份manifest、36个普通关闭的FUSE挂载代、456次fsync；全部case、字段/alias/reopen断言和fsync通过，报告终态无自有挂载/daemon残留。原始报告 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/rename-publication-confirm/report.json`，SHA `518bd7ca3e4f75bc477581af9af60c1c875bd5d50bb69e431a29998000e78f69`。

组合 baseline ELF SHA `30f410e562d59e252a81ed09310c202a3de1ca7a44e3ee6b34c5523b26ec8818`，candidate ELF SHA `30ffea9ab6849e4fd1f00e5459938684fda408d3ecbb4bc24c2db578ad601d04`。冻结构建记录 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/micro-combined-multidir/provenance/build-record.json`，SHA `362bca4def8067d1ccc44e753dfea426245d6f8b500ff67393a50b60da10f5ca`；该记录绑定具体构建argv、source manifest/content SHA和完整patch，JSON保留引用。

no-AVL（初轮/确认相同） baseline ELF SHA `4d4d39fe7adf1494483d885846c42b928a0614b3bffb7f122fb9ded567b77ef4`，candidate ELF SHA `a3a8b4a6fd1cb09eb41271d1c99559054223aabb7e86fbad0fb53e8c1d556676`。冻结构建记录 `/data1/cpfs-rename-unlink-20261117-tu7pn4ma/rename-publication-independent/provenance/build-record.json`，SHA `c7936f13594f6c9e38359de39afcff9d7900ebe882c3db42ed13d929e2f94323`；该记录绑定具体构建argv、source manifest/content SHA和完整patch，JSON保留引用。

helper ELF SHA `7759187f730cf39ace94f8f04289f581235ef59f46b2b20f9432d2e90cbca6bc`，source SHA `6d5b8eb3ebd2c597e295a7e30a719d8371224372f6769fae3c4d5f06faad2ed6`；runner SHA `265f438768e7694442d48bbf95ec7d81bb5e288dd75cdaf8f4baf37e585654ab`。每卷config SHA与实际argv保存在原始报告；两轮no-AVL读取同一冻结ELF，没有改TOML寻求收益。

相关正常/race meta/core已在CPU0–3通过：组合保留节点所有权与UNLINK tests，另以tests-only overlay覆盖双子树source/target successor exchange、失败准入与普通重开；no-AVL candidate重新完成full normal/race，baseline复用所有non-test Go及go.mod/go.sum逐字一致的既有full结果并重跑rename/unlink/hardlink/cancel专项。构建记录保留具体日志与SHA。此前实际bbolt取消问题的失败日志和独立修复324514c保留在UNLINK publication报告，不将其失败或修复与本次性能候选混为因果。

本稿仅重新计算raw report统计、核对冻结ELF/构建记录/patch/source manifest身份；没有二次扫描所有manifest内容或重跑性能。未采用的候选不改变当前 CLI、格式、确认边界或三个导出。已采纳的 UNLINK 优化及其完整项目检查见[UNLINK 发布验证](metadata-unlink-publication-validation-20261117.md)。

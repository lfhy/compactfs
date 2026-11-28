# Weighted flat Entry decoder screen: NOT_ADOPTED

2026-11-28，固定 baseline `b1887d40f167c826be610da388f623ca3b2ba3b5`。
候选通过兼容性、CPU 微基准和完整 QA，但真实文件写入 c1 三对中位为
**−0.2922779555768473%，仅 1/3 正向**，未达到预声明的 ≥5% 且至少 2/3 正向。
结论为 **NOT_ADOPTED**；没有调整门槛、重跑挑样本或用微基准替代端到端结果。
生产 decoder 已恢复 baseline；全部五个兼容测试和 Fuzz 保留在主树。
[正式旧/新对比](old-singlewriter-qualification-8cd3639.md)记录的 20.5397 倍写入差距仍 OPEN。

## 候选与当前代码

候选只给合法 flat raw Entry 增加一次 typed Decode 成功路径，异常、envelope 及
encoded input 大于 8 MiB 的情况回到原严格 decoder；8 MiB 是候选快路径范围，
不是新增 payload 拒绝上限。原 payload limit、重复/未知/大小写字段、嵌套错误、
EOF、整数精度、null/整数数组 payload、返回数据所有权等语义必须与冻结旧实现一致。
weighted 写入仍使用 `encodeLegacyCommand`；原 Entry/envelope/WAL/卷字节格式未改。

当前 [`command_codec.go`](../fs/cluster/authority/command_codec.go) 与 b188 的生产文件逐字节相同，
SHA-256 `e3a89e61b3d06eb8ad3b563cd48ddae8068151e894bcaa813a786d8cf4d2871e`。
[`command_codec_compatibility_test.go`](../fs/cluster/authority/command_codec_compatibility_test.go)
保留冻结 strict b188 oracle、五个差分/边界测试和 `FuzzAuthorityCommandLegacyCompatibility`；
撤回后仅调整测试名称、注释和文件名，断言未删，不再声称当前存在候选快路径。
无新公共分布式接口、RPC、选项、共识算法或迁移格式；quorum、Apply、Sync、RF3、Lease/Fencing 均保持。
FUSE/Afero/NBD 继续经原 core/files 路径，没有单独导出配置。

## 冻结来源与复现入口

全部带身份的原始证据留在本机隔离目录，不复制凭据、完整配置或日志到 Git：

```text
/srv/compactfs-xfs/disk4/cpfs-weighted-entry-decode-20261128.ty3_7lpa
```

| 输入 | Go/module 文件数 | canonical SHA-256 |
| --- | ---: | --- |
| clean detached b188 baseline | 1412 | `6c7c7983552d9a836a6d7eb26a9090ba0b70898feb9c1d4dacb10fc041141e29` |
| 实跑候选，前后相同 | 1413 | `f0db712d548ab6bb2851067a9bab34a7618d642b53ee32a3389fc64a7d2fa7c4` |
| 撤回生产、保留兼容测试，前后相同 | 1413 | `7f605838c3d3b117320d5cf99a0a4fac5f8cf5896c6cb093181d704a40d41037` |

canonical 算法为排序后的 `path + NUL + file SHA-256 + newline`。候选只改一个生产 Go
文件、新增一个测试 Go 文件；恢复后新增测试路径与候选不同，不能要求恢复为 1412 输入。
原两份候选 Go 文件同时保存在 `withdrawn-candidate/` 和 `candidate-Go-module-inputs.tar.gz`，
tar SHA-256 为 `d154634f96c0e483033bb0fca48145867306a7ba568a670a1f0658abae5adb71`。
baseline/candidate 产品均从本次源码新构建，ELF SHA-256 分别为
`8f53938b5d5a4a6fafd0c60a91bd2a4b7b60d901cfc632ebd19ba8f60aad5030` /
`6369c3459f8d83a4b8cfd92405c7bdf13fb8373f5de0d7f6abbfe629c87b6111`。
共同 SDK 从本次 clean baseline 构建；没有复用历史产品 ELF。

先固定 `plan.json`、预算 supplement/addendum 和 `methodology-v1.json`；`screen.py` 的
freeze/micro、完整 QA、build 阶段均在唯一 e2e 矩阵前完成，QA/build 有并行。命令、源码、配置、ELF、原始 SDK
时间和 sidecar 摘要分别保存在 source/build bindings、`micro-results.json`、
`e2e-commands.json`、`e2e-results.json` 及各 case report 中；冻结脚本不能借重跑改门槛。

## CPU 微基准与真实文件结果

micro 只用既有 `BenchmarkAuthorityCommandInspection` 的 legacy/versioned、128B/4096B、
`/final`，每项 `10000x`，固定三对 baseline→candidate / candidate→baseline / baseline→candidate。
raw 速度提升公式为 `baseline ns/op ÷ candidate ns/op − 1`，两尺寸各需中位 ≥10%；
versioned 成本回归公式为 `candidate ns/op ÷ baseline ns/op − 1`，各需中位 ≤5%。

| micro 中位 | 128B | 4096B |
| --- | ---: | ---: |
| legacy 速度提升 | +71.691988% | +87.955108% |
| versioned ns/op 成本回归 | +1.727191% | +0.363383% |

micro 的时间门槛 PASS 不代表所有分配指标改善：versioned 128B 的 B/op 中位回归
**+11.798680%**，allocs/op 273→285（+12）；4096B 也增加 12 次分配。
这只是 decoder CPU/allocation screen，不是 durable 文件吞吐资格。

真实 A/B 固定三对 c1/c8、每侧每 case 1000 个 4 KiB raw 文件，固定 1 MiB chunk，
三等权 weighted Meta（priority 100/80/60）、三 RF3 Local Data、独立 Auth/Gateway。
Go 1.26.0、普通 CGO0/race CGO1、GOWORK=off、GOMAXPROCS=2、GOGC=200；
同宿主共享缓存、不 drop cache、不停用户负载，原 backend Sync(true)、quorum/native Sync/RF3 不变。
本轮为 **12 个独立 fresh cluster/cell，每 cluster 只测一个 concurrency**；与历史一个
cluster 连测 c1/c8 的形状不同，只比较本轮 matched A/B，不能跨历史归因提速/回退。

| 写吞吐 paired 变化 | pair 1 | pair 2 | pair 3 | 中位 / 正向对数 |
| --- | ---: | ---: | ---: | --- |
| c1 | −0.292277956% | +0.999154284% | −1.026522856% | −0.2922779555768473% / 1 |
| c8 | +0.323100738% | +2.170154216% | +0.297655441% | +0.3231007383716511% / 3 |

每 case 吞吐用 1000 除以原 SDK 最早 start_ns 到最晚 finish_ns 的精确 union wall，
再取同 pair candidate/baseline−1 的三对中位。c8 满足回归不超过 5% 的 guard，
但主 c1 门槛失败；36 stage 全部成功、12000 次测量写和 12000 次完整读回、192 次抽查均零失败。

## 文件对象、资源与持久化证据范围

每 case 另有 64 warmup 文件；每 case final usage 观测为 **1064 regular files +64 新目录**，
即 1128 个非 root entries，不能把 measured stage 的 1000 当 whole namespace 上限。
12 case 累计 12768 regular files；24768 workload records 仅为 12000 measured 写、
12000 full-read 和 768 warmup，不含额外 192 抽查、metadata/Raft 命令，不是全操作计数；
micro 的 240000 次 timed decode 和 fuzz 执行数也分别有界，均未接近 100 万预算。
文件数、操作数和字节数分别记录，不相互替换。

24 个 usage 观测中有 12 个 final：每 case 三 Data 实测各 2128 backend 路径，合计 6384；
12 个保留 roots 累计 **76608 个 backend 路径实例**。6384 是单 case 最终 checkpoint，
不是连续瞬时峰值或全宿主磁盘峰值，也不是用逻辑文件数乘 RF3 推导的计数。
12 次 measured-write RF3 checkpoint 各记 2000 个单副本相对新路径并比较三副本内容；
它不独立关联每次 API ACK receipt。原件没有完整 RF3 路径/hash manifest，
本次审计不能据小清单独立重算所有 payload hash；不将 producer 成功标志升级为完整独立内容审计。

36 个资源 sidecar 的 366 条记录逐项对照独立捕获的 PID/PGID/starttime rawstat，
实得 174 个唯一身份：96 server、78 SDK；不是只由 case 数量推算。
288 条 server 记录 observed、78 条 writer 记录 partial（尾部 stat 缺失）；
366 条 CPU/IO 区间均 observed、至少 4 samples、无不可用/计数回退。
采样算术完整不等于进程全生命周期完整；Linux IO/loopback 计数不能当物理设备流量或全 wall 归因。
后来的单次 live cut 中，174 个记录身份均无存活、96 个记录端口均无监听；不宣称连续观测。

## QA、失败保留与恢复树

候选 `qa-v1/results.json` 的 **15 项全部 exit 0**：gofmt、affected、full、race、vet、
pure build、race build，以及 Meta/Auth × weighted/HashiCorp × normal/race 八项真实 netns 门禁。
Meta race 使用实际保留的 CGO1/race 产品 ELF；Auth race 使用实际 `go test -race`
生成并以自身测试进程 ELF 启动的服务 helper，未另保留/重哈该测试 ELF，不能混称同一种产品签证。
恢复树 `restored-qa-v1/results.json` 独立 **6 项全部 exit 0**：gofmt、Authority affected、
full、Authority race、vet、pure trimpath build；1413 输入 7f605838… 前后相同。
候选八项网络结果绑定候选，不能追授恢复树新一轮产品网络资格。
`final-restore-audit-v1.json` 独立通过 4279 项、0 issues：除保留的新测试外，1412 输入及
728 个 non-test Go 文件与 b188 逐字节相同；测试九个 oracle body 字节相同，改动仅名称/注释/失败描述。
该审计另绑定恢复六门禁与恢复 netns/link 无差异的独立 cut，不改写候选 network after。

fuzz v1 为 10018 次，但默认 Go corpus cache 未全部隔离到 disk4，不能称该轮全 disk4；
v2 为 10000 次，日志明确无 coverage instrumentation，仅随机差分；v3 为 10014 次，
显式 `go test -c -fuzz`、保留真实 instrumented ELF，cwd/fuzzcache/TMPDIR 均在 disk4。
合计 30032 只是执行数；隔离 coverage-guided 资格只归 v3 的 10014 次。
首个 focused 编译失败保留，不计行为回归；seen/EOF/case 三机制负控真实失败、严格对照通过。
负控 manifest-v1 因 JSON 转义解析错误判 FAIL；v2 只解码原 Output 离线确认 40/40，
没有重跑负控，没有覆盖 v1 或把解析修复称生产修复。

候选 QA network before 为 7 links、after 为 8，多出的 `cfspvh090641` 后来已不存在；
不同 cut 原件保留，不能写 before/after 相等，也未证明异步原因或归因为 guardian。
独立 `audit-v1.json` 为 **2499/2499 checks、478 references、0 issues**，
SHA-256 `5a0cb4efb22c76ea0a51dca510bd6151bb7003c801eb06115472dbd289c62b8f`；
它确认有限证据与 NOT_ADOPTED，不授正式旧/新、current-HEAD 1M、跨机或物理掉电资格。

## 后续

写路径串行同步事务成本继续优先。`next-bootstrap-test-plan-v1.json` 的三个 Bootstrap
case 目前仅静态计划：真实旧 cut 完成后恢复、标量未变但 committed Apply 尚未完成、
activation callback 内正常 seed；必须先真实复现、再独立修复，不能写成已验证缺陷或已实现 guard。
后续 native/事务优化必须保留 edits+marker 原子性、真实 Sync、重放/取消/失败恢复及兼容性；
不恢复已拒绝候选，不跳 Sync，也不以本地锁、TTL 或状态快照冒充分布式一致性。
Hashi WAL/native 转换与 operator fence、RAID/EC 在线重建写、当前完整资格、跨物理机及掉电仍 OPEN。

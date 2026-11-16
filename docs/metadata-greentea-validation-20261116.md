# Go 1.26 Green Tea GC 对照（2026-11-16）

当前构建工具链和在线挂载进程均为 Go 1.26.0，默认已启用 Green Tea。
[Go 1.26 官方说明](https://go.dev/doc/go1.26#runtime)中的 10%～40% 指
GC 自身开销的下降，不是整个应用吞吐的提升。`go.mod` 中的 `go 1.25.0`
是最低要求，不意味着用 Go 1.26 构建的 ELF 仍运行旧 GC。

旧筛选的构建来源存在缺口，已撤回其因果结论，保留在下文。本页结论采用
重新冻结源码、独立建卷和进程、平衡配对顺序的 48 次真实 FUSE 测量。

## 构建与测量边界

两份 ELF 从同一 `git archive b1f4ede3ee86b7a859f4fddfcdd99a2f5230588d`
解压树构建；该提交相对 `7a5625d` 只有文档变化。使用
`CGO_ENABLED=0 GOWORK=off go build -trimpath -buildvcs=false`，一份保持
默认实验设置，一份仅设置 `GOEXPERIMENT=nogreenteagc`。源码包逐文件核验，
两份实际 ELF 的 build info 除 GC 实验标记外一致。

证据根为 `/data1/compactfs-greentea-clean-1794815017196451879`，保存
`source.tar`、构建说明、两份 build info、helper 源码与 ELF、`runner-v2.py`、
逐样本 mount 命令/日志和完整报告。SHA-256：

| 产物 | SHA-256 |
| --- | --- |
| source.tar | `19f2b815af51e113724f308c9ea63c553915f83211ea42f0bbe07c2f288a1ecf` |
| green | `5846eaaf1eb6be29860e848b690c14d228caf60db01f87baa5963f83e26c1d15` |
| nogreen | `72ddcde08f5f1ede0d0c4bde773b757a51db22e7386cab8f71801349b06498f5` |
| mutation-ops | `3af59fca2a7ef3cffd0eaa9af0a6f1fd60472d9c0910afd351715e3e41d26c08` |
| runner-v2.py | `82e9801cc4d07e6c8c406c21ef5fe016bbf10cf1945b4168de2f32cad5babc0e` |
| report-v2.json | `e9e7aa94562681fed0b9baf0ba595fcf5082de1bba142e2769d6a8bf76781b57` |
| summary-v2.json | `e13b9ba2530bd5a08059054f37cc67f5d74c70aeca56c870ea5f3183a42ea385` |

Xeon Gold 6336Y，继承 CPU affinity 0–95，未独占 CPU；GOMAXPROCS、GOGC、
GOMEMLIMIT、GODEBUG 均未显式设置。卷位于 `/data1` 的 XFS，raw/4 MiB、
local worker，关闭 writeback 和 metadata backup，没有 chunk 数据或压缩任务。
未清除全局页缓存。每个样本使用独立新卷和进程，bbolt 每次创建 20,000 个
空文件，native 每次 100,000 个；P1/P16 也分别使用独立进程。每格六对，
先后顺序交替为 Green Tea/关闭、关闭/Green Tea。

计时部分为 O_EXCL create-close，名字构造和逐操作延迟采样位于 helper 的
API 时钟内。返回吞吐不代表逐次持久提交；计时结束另执行目录 fsync，
经 Fsyncdir → SyncMetadata → 元数据引擎 Sync 确认。MemoryStats、进程 CPU
和峰值 RSS 在 API 两侧采集，是相邻诊断窗口，不是精确的 GC CPU profile。
之后完整校验名字、唯一性、数量和普通文件类型，再正常卸载。

## 结果

下表“变化”为两组吞吐中位数之比；“配对变化”为六个相邻配对增幅的中位数，
两种汇总口径不同。正向对数按相邻配对计算；p95 变化为各样本 p95 中位数
之比，不是合并全部操作后的总体 p95。

| 引擎 | 并发 | Green Tea ops/s | 关闭 ops/s | 变化 | 配对变化 | 正向对数 | p95 变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bbolt，20k | 1 | 16,561.87 | 16,023.36 | +3.36% | +6.30% | 5/6 | −6.73% |
| bbolt，20k | 16 | 20,376.84 | 17,505.53 | +16.40% | +13.00% | 6/6 | −14.24% |
| native，100k | 1 | 17,365.28 | 14,828.00 | +17.11% | +15.13% | 6/6 | −6.78% |
| native，100k | 16 | 19,442.80 | 17,525.83 | +10.94% | +9.78% | 6/6 | −4.07% |

各组相邻 MemoryStats 窗口中的 GC 次数中位分别为：bbolt P1 两边均 12 次，
P16 均 19 次；native P1 均 13 次，P16 Green Tea/关闭为 13/14 次。
次数接近不代表每次扫描成本接近。记录的进程 CPU 中位也下降，但包含整个
daemon 的工作，不能把其下降比例称为 GC CPU 开销降幅。

48 个样本共 2,880,000 次创建，操作错误为零，完整成员校验通过，目录 fsync
均成功。fsync 后 raw/queue pending、相关错误计数均为零；全部正常卸载，
进程退出码为零。这是本机两种 CREATE 负载的 GC 对照，不是完整 xfstests、
断电恢复、其他平台或 XFS 性能达标证明。每格仅六对，bbolt 的短窗口仍有
明显波动；热目录、读查询和长期驻留大堆没有在本轮重测。

关闭 Green Tea 的纯 Go 相关回归
`CGO_ENABLED=0 GOWORK=off GOEXPERIMENT=nogreenteagc go test ./fs/meta ./fs/core ./export/fuse`
通过。产品配置、在线挂载和运行时默认值未修改。

本轮支持保留默认 Green Tea，并继续减少元数据短命对象和树节点复制。
[此前 native 大规模创建 profile](metadata-native-natural-create-profile-20261116.md)
中的 GC worker 约占 29%～31% CPU 样本，说明应区分创建负载和低分配查询。
不能仅凭目录遍历 profile 或这次 CREATE 结果概括所有元数据路径。

## 历史筛选与更正

旧 `/data1/compactfs-gc-ab.json`（SHA-256
`e1ac3c3b1d021898b6a82ed22fa26a5bb7a160809c30277fc4adb54a68c4b082`）
曾汇总 P1/P16 吞吐中位 +1.81%/+3.25%。复核 mount-command.json 发现，
Green Tea 实际使用 `/data1/compactfs-lock2-base`，其 build info 为
`vcs.modified=true`，不是报告指定的 clean ELF；没有保存足以确认当时源码
相同的 diff。因此撤回这两项差异的 GC 因果归因，原始报告保留，不与新样本合并。

旧 GOGC=100/200 筛选都使用同一个 dirty ELF，曾观察到 +2.38%/+3.41%
差异；这不是新的 clean 源码结果，也不是平衡交错测量。原报告为
`/data1/compactfs-gogc100.json`（SHA-256
`50bffe040a420dfa3d29ac55b28f4b2451631405caeea0799a15af915bbc4df6`）
和 `/data1/compactfs-gogc200.json`（SHA-256
`983d21badf86e14618dc68e717ba9cd120af1d325a20f1d2a5f6de88b721f0b3`）。
本轮没有重测 GOGC，保持默认 100，不据旧值推荐部署调整。

后续独立的[同一 ELF、108 样本 GOGC100/200 对照](metadata-gogc-screen-20261117.md)
已完成：CREATE P1/P16 配对吞吐下降 3.56%/3.08%，拒绝 200，继续保留默认 100。
这项阈值筛选与本页 Green Tea 开关对照分开，不把两次结果叠加。

新测量的首次准备样本在 writeback 关闭时调用 `compactfs sync` 返回 1，
该样本已正常卸载且未纳入正式报告；捕获的 stderr 未保存，不能声称其具体
HTTP 错误码。`preparation-failure.json` 和原 helper 输出保留，正式 runner
改用上述目录 fsync 边界，没有重跑或覆盖正式失败样本。

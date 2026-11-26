# 基准 Meta 权重报告修复与历史勘误

`benchmark-multiwriter.py` 的初始化成员格式是 `ID@HTTP@weight@priority`。
实际命令始终生成 Meta 权重 `[1,1,1]`、选主优先级 `[100,80,60]`，报告却硬编码为
权重 `[120,100,80]`。这是报告错误；本步不修改初始化参数、产品配置、Sync/quorum/RF3、
历史 raw、summary、manifest、verifier 原输出或已记录的吞吐数值。

生产者现在从保留的 `meta-1.json` 的 `consensus.members` 读取 weight/priority，并按正权重
计算 voter 数。报告新增 `configuration.meta.election_priorities`。旧新对比协调器和独立正式
verifier 严格要求实际固定矩阵的等权与优先级；旧误报、缺优先级、错误值/顺序/长度及
bool/float 冒充整数均拒绝。默认 rounds/scales 与 current revision/tree pins 不变。
旧报告不能用新版 verifier 静默重签 PASS，未重跑正式旧/current 矩阵。

## 历史影响

独立只读审计逐条把 startup 的 `--cluster-config` 绑定到保留配置，并前后重哈 151 个输入：
596 checks、0 errors，状态为 `metadata_warning_confirmed`，不是无警告的资格 PASS。

| 报告族 | 错误 current raw / summary | 实际 Meta 配置 | 影响 |
|---|---:|---:|---|
| dcdfbae 旧/current 3×1k/10k | 6 / 6 | 18 | 旧 formal verifier 也硬编码错误权重 |
| direct.publish_commit 四 case | 4 / 4 | 12 | 两组吞吐仍仅诊断观察 |
| weighted pending 四 case | 4 / 4 | 12 | 原报告已有警告，本次复核一致 |

全部 42 份 Meta 配置的权重为 `[1,1,1]`、优先级 `[100,80,60]`；14 份 Auth 为单 voter
weight=1/priority=100，42 份 Data 无 consensus，6 份 legacy raw 不受此字段影响。
历史 verifier 的 PASS 确实曾产生，但它按错误 schema 校验，不能证明实际拓扑权重正确；
先前关于拓扑元数据完整资格的结论撤回。数值链与历史原件保留，本次不重算性能或追加合格结论。

审计：`/srv/compactfs-xfs/disk4/cpfs-voter-metadata-audit-20261126.2r_b2ypy/retained-config-audit.json`，
SHA-256 `b84edcfa8ab98793c6cc9a9b84b5270434e598ae51d299ab18d90c60101c547a`。
逐项绑定和限制见[机器记录](benchmark-topology-reporting-20261126.json)。

## 真实 smoke 与门禁

在 disk4 新隔离根、73d865e 加冻结 producer 补丁上构建纯 Go 产品，启动实际三 weighted Meta、
三 RF3 Data、独立单 voter Auth 和 Gateway；loopback、256 B raw、1 MiB 固定 chunk，
每写执行 CreateData+WriteAt+Sync(true)+Close。c1/c8 各 100 次，共 200 次 measured 写、
0 failure、11 次抽样完整读回；另有 264 次 setup-only cleanup，共 464 条记录，未超过 1M。
最终三 Data 各 400 个物理文件，逐路径/原始 SHA 相等；这不是逐成功 ACK receipt 或掉电证明。

报告与三份真实 Meta 配置逐项一致；新独立 verifier 的 topology 检查接受该真实报告。
711 个生产 Go/mod/sum 输入与主树一致。所有 8 个 server PID/starttime 已结束、8 端口关闭，
当前可见 `/proc` 无自有 ELF 或挂载根引用。含构建/启动的 smoke 用时 17.285 s，不作吞吐比较。
首次审计 helper 递归发现了外层与内层两个 objects 目录，断言失败；已保留原 helper，改用产品
配置的确切根后通过，产品实跑和 raw 未修改。

Python producer/compare/formal 测试分别 37/46/65 项通过；Go full/vet/build 全部 exit 0，
wall 1.920/0.436/1.346 s，其中 full 使用已有测试缓存。本步没有 Go 源码或并发生命周期变化。
测试/构建均 CGO_ENABLED=0、GOWORK=off，TMPDIR 与运行数据在 disk4，未触碰 /data1。
本步修复证据可信度，不构成吞吐提升、完整生产 rollout、跨物理机或物理掉电资格。

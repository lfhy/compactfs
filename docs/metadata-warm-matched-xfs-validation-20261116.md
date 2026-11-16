# 完整预热后的本地 FUSE/XFS 对照（2026-11-16）

同一 `/data1` XFS/NVMe 上，两边进入各自 fixture 后使用相同相对路径查询：
当前本地独占缓存挂载的 10 万文件热 stat 达到 XFS 吞吐的约 99%，
1,024 文件热 stat 仍低约 7%；热目录遍历快约 16%。这是缓存命中体验的验证，
没有改变产品实现、TTL、权限或持久化边界，整体 XFS 目标尚未完成。
[机器可读汇总](metadata-warm-matched-xfs-validation-20261116.json)保留精确比值。

## 测量范围

产品 ELF 为 Go 1.26.0、CGO=0、默认 Green Tea，从 clean `b1f4ede` 源码归档
构建；其中产品 Go 源码、go.mod/go.sum 与本轮主线完全相同。后续提交只有文档、
地图和 benchmark helper 变化。helper 使用顺序预热版本，保存的源码与主线一致。

两边独立准备 stat/lookup 各自的 1,024 与 100,000 文件树，以及独立的 100,000
项 readdir/readdir-stat 树；每边共 402,048 个空文件，0644、Nlink=1、当前
UID/GID。FUSE 使用本地 bbolt、raw/4MiB、local worker、cached I/O，显式
`--writeback=false --cache= --metadata-backup=false --kernel-metadata-cache=true`，
无 history，满足已有独占缓存资格。远端、共享多 writer、staging 不在此范围。

正式窗口固定继承 `taskset -c 8-15`、`GOMAXPROCS=8`，没有 CPU 独占。报告
保留 runner 和 daemon 的实际 CPU allowed list；GOGC、GOMEMLIMIT、GODEBUG
未设置，子进程逐个 affinity 未额外读取。原生各 fixture/子目录和根目录在正式
窗口前完成 13 次 fsync，全部记录耗时。FUSE 由已同步、正常关闭的种子卷重新
挂载；正式读测没有修改数据或混入持久写吞吐。

每个动作使用独立目标，正式样本前用同一动作完整预热：stat/lookup 单独执行
`-query-pattern sequential -operations N -files N`，目录完整遍历一遍。
随后 stat/lookup 用默认随机序列执行 2,000,000 次、关闭逐操作延迟采样；
readdir 重复 20 遍，readdir-stat 重复 4 遍。每格六对，XFS/FUSE 与 FUSE/XFS
顺序各三对，P1/P16 分开计时。每次 helper 独立启动，但复用同一数据集、卷和
挂载；这些是六轮配对重复测量，不是六个独立新卷样本。

冻结的 relative-runner 对每次 helper 设置 `cwd=绝对 fixture`，传 `-root .`，
实际目标均形如 `d000000/f000000000`。chdir 和祖先路径解析位于 helper API
计时外，报告仍保存每行绝对目标及实际 argv。这是进入目录后的相对路径工作负载，
不能等同整个绝对路径的访问延迟。

## 吞吐结果

比值为两组吞吐中位数之比；“配对比值”为六个相邻配对比值的中位数。
二者口径不同，不能混用。目录单位为项/s，其他为次/s。

| 操作 | 并发 | XFS 中位 | FUSE 中位 | FUSE/XFS | 配对比值 | FUSE 正向对数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stat，1,024 | 1 | 1,497,087 | 1,393,336 | 93.07% | 93.06% | 0/6 |
| stat，1,024 | 16 | 9,199,573 | 8,587,761 | 93.35% | 94.10% | 0/6 |
| stat，100,000 | 1 | 957,450 | 951,562 | 99.39% | 99.45% | 2/6 |
| stat，100,000 | 16 | 5,958,442 | 5,905,202 | 99.11% | 99.55% | 2/6 |
| O_PATH+close，1,024 | 1 | 1,045,353 | 1,010,851 | 96.70% | 96.70% | 0/6 |
| O_PATH+close，1,024 | 16 | 2,492,507 | 2,488,512 | 99.84% | 100.39% | 4/6 |
| O_PATH+close，100,000 | 1 | 671,632 | 733,143 | 109.16% | 109.41% | 6/6 |
| O_PATH+close，100,000 | 16 | 2,351,170 | 2,342,524 | 99.63% | 100.11% | 4/6 |
| readdir，100,000 | 1 | 6,018,863 | 6,999,335 | 116.29% | 116.19% | 6/6 |
| readdir+Info，100,000 | 1 | 764,456 | 846,525 | 110.74% | 110.63% | 6/6 |

120 个正式样本共 220,800,000 次操作，120 次预热共 7,249,152 次操作，
均无操作错误或 open EINTR 重试。目录每一遍由 helper 校验完整成员与唯一性。
全部计时窗口的 LOOKUP/GETATTR/READDIR/READDIRPLUS/GETXATTR 增量为零；
readdir 和 readdir-stat 各有 120/24 次 OPENDIR，符合重复遍数。因此热读主要
由内核缓存服务，不能将吞吐解读为用户态 Meta 的服务能力。

60 个 FUSE 计时窗口的 daemon NumGC 增量均为零。这不证明 GC CPU 为零，
也没有测 helper 的 GC CPU，不能把本表与旧表的差异归因于 Green Tea 或某项
代码优化。与[较早热目录对照](metadata-fuse-exclusive-current-validation-20261116.md)
的产品、helper、CPU 和重复窗口不同，历史结果保留，不直接计算版本提速。

相对路径正式测量后正常卸载，额外不 reseed 重挂核对两边全部 804,096 个文件：
完整成员、唯一性、类型、mode、size、Nlink、UID/GID 均通过。它不比较两种文件
系统之间的 inode 编号或创建时间，不是完整 xfstests。最终正常卸载，退出码
为零，测试挂载点已空；生产 `/cpfs` 未参与。

## 绝对路径对照与工具

前一组 formal-report.json 同样完成 120 个样本、完整预热和正常重挂校验，
但 FUSE 的 `…/volume/mnt/动作树` 比 XFS 的 `…/xfs/动作树` 多一层目录。
其小热集 stat 的 FUSE/XFS 比为 89.34%/91.46%，不能把全部差距归因 FUSE
自身。原报告保留，相对路径组是独立追加测量，不能将两组差异称作产品优化，
也不能凭此测量精确分离目录层数、CPU 调度等因素的贡献。绝对路径组与本表
工作负载不同，不混合计算中位数。

第一轮 report.json 是准备运行，第 9 个样本后才补做原生目录 fsync，未合并
到两组正式结果。绝对路径正式组保留 12 次 fsync 耗时及第 13 次成功调用，
相对路径正式组独立记录全部 13 次耗时和完整挂载 argv/运行时环境。

通用 Python runner 新增可选 `--relative-paths`，默认仍为原 absolute 口径。
它只统一路径形状：不自动提供本报告的独立动作树、完整预热或六对交错。
seed 与 ls-ln 保持 absolute，每行分别记录实际 `path_mode` 与绝对
`fixture_directory`。功能 smoke 使用 16/32 文件、4 子目录、32 次查询，
两边共 70 行均成功并正常卸载；短窗数字不作性能证据。

## 证据与限制

证据根 `/data1/compactfs-current-warm-xfs-1794816648783866473` 保存两组
冻结 runner、helper/SDK 源码、报告、完整 mountinfo、逐样本命令/计数和重挂校验。

| 产物 | SHA-256 |
| --- | --- |
| 产品 ELF | `5846eaaf1eb6be29860e848b690c14d228caf60db01f87baa5963f83e26c1d15` |
| helper ELF | `54d294dcdb4a47f81279527dfb3afe44e3d9d0537addb0593fc1c4328f2a4bda` |
| helper 源码 | `a6130ffe818c44716aacb1a5432c057567c2388f6338d77239e6fc9efb1f7fcb` |
| relative-runner.py | `dc3b83729bd1e10e87bea953580e7b32d6199be874aee54f6c5b277431eeaf19` |
| relative-report.json | `3270d07a3d85d97182c13391026281efad5e8b2c80e4c8795c6d249024668f30` |
| relative-summary.json | `527647d0a09fea528c7b679b332bfdfd6473cf0cb8b3fbfd9b44e4f84083bfb1` |
| relative-verification.json | `3d2cc66d2c407363c0a3c8af5932bf697d0f8b28edd2f2c105718a58cbf38e6d` |
| formal-report.json（绝对路径） | `ef00b36d53c062cdf136dbe6317452254adc5d6b60ea9b1783bfd032471faf79` |
| formal-summary.json（绝对路径） | `7f566cc165802cbeec1835d3a9b5654f3f236af45ad33fdf33524deb34fdeaf0` |
| verification.json（绝对路径组后） | `6204733e592995973a7156e1e82b3d4041de5e26fea41adb61db8af4f450bd53` |

smoke 根 `/data1/compactfs-relative-path-smoke-1794818912` 的 compactfs.json
SHA-256 为 `f3d28d9c6c998441360410396b6ca4634e7ec241c086b10834af63226541ce21`。

本轮不覆盖首次填充、冷态、共享挂载、远端强一致及命名修改，也没有实测
所有 inode 的 effective TTL。FUSE 重挂首遍与直接 `/data1` 上 seed 后的 XFS
热 dentry 不构成相同冷态，旧顺序中 stat 预热后的 lookup 也不能作为用户态
LookupAttr 候选证据。后续必须分别测量这些路径，不能用本表目录格子的收益
覆盖仍有差距的小热集 stat 和命名修改。

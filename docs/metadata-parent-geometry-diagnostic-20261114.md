# 单父目录与16父目录对照（2026-11-14）

本轮同盘真实挂载中，CPFS分散目录的吞吐分别为对应共享目录样本的1.52093倍、1.66894倍。但共享目录仍比XFS慢3.64396倍、3.98867倍；XFS分散目录两次样本相差6.66523倍，且四个XFS窗口均短于5秒。全部样本保留，不能以最快一例或一个汇总比值宣称接近XFS。

这是布局敏感性诊断，**没有采用运行时优化、没有部署，整体XFS目标未达到**。它补充了[客户端内核等待](metadata-create-client-wait-diagnostic-20261114.md)，不能单独证明VFS目录锁是全部差距来源。完整指标与SHA见[JSON](metadata-parent-geometry-diagnostic-20261114.json)。

## 相同部分与有意变化

现有Linux `6.12.0-211.73.1.el10_2.x86_64`、`/data1` 单NVMe/XFS。源码基于干净 `30d8572`，产品Go和依赖与上一轮相同，纯Go构建的ELF也完全相同：`c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`。实际Go1.26.0，模块最低版本1.25.0。二进制未嵌入VCS字段，版本由源码冻结和ELF SHA绑定，不冒称内嵌commit。

native、raw/4MiB、worker4/read-worker4、32MiB读缓存、write-queue32、backend同步；history/staging/writeback/元数据备份关闭。本地内核元数据缓存开启、cached/write-through、默认PLUS。CPU0–7、GOMAXPROCS=8，仅helper使用 `GODEBUG=asyncpreemptoff=1`，无forced GC或额外停顿。

每窗独立新数据集、100000个稳定base文件、262144个新文件、16个worker。两布局都在API计时外预建同深度同mode的16个父目录，并按相同顺序正向预热、枚举空目录，不预查目标名字。文件名始终为全局索引 `f%09d`，worker w处理w+k×16；每名字恰一次 `O_CREAT|O_EXCL` open和close，不重放修改。

- shared：所有worker写parent0，共262144个文件，其余15个parent为空。
- split：worker w写parent w，每parent16384个文件。

目录数量和路径深度相同，**单目录基数、父属性失效/交错、锁分片和WAL局部性同时改变**。CPFS只与相同布局的XFS对应比较；不能把布局收益当作某一个锁或引擎优化的收益，也不与上轮少一层目录的样本直接相减。

XFS实际为 `relatime`，CPFS实际为 `noatime`，完整mount flags逐代保留，未改宿主挂载。API只创建关闭空文件，不读文件数据；目录读取和全部属性校验均在计时外，目录digest在工具自身ReadDir/Info完成后取属性，避免校验造成的XFS atime变化混入前后摘要。

## 全部固定窗口

每窗262144次API操作，全部成功。正反顺序在运行前固定，没有校准、补采或删样本。

| 顺序 | 文件系统 | 布局 | API秒 | 短于5秒 | GETATTR增量 |
| --- | --- | --- | ---: | --- | ---: |
| 0 | XFS | shared | 3.564044521 | 是 | — |
| 1 | CPFS native | shared | 12.987241286 | 否 | 335862 |
| 2 | CPFS native | split | 8.538999017 | 否 | 523995 |
| 3 | XFS | split | 0.459089863 | 是 | — |
| 4 | XFS | split | 3.059938068 | 是 | — |
| 5 | CPFS native | split | 8.435407214 | 否 | 523732 |
| 6 | CPFS native | shared | 14.078188339 | 否 | 335053 |
| 7 | XFS | shared | 3.529542572 | 是 | — |

四个CPFS窗口LOOKUP增量均262144；split的GETATTR接近每次创建2次，shared约1.28次。这说明布局同时改变了请求流量，不能只用吞吐变化解释目录锁。下一步验证全局reply stamp是否会因无关目录CREATE而撤销GETATTR租约；当前计数仅支持这一待验证假设。

CPFS/XFS耗时比在shared两轮为3.643961575/3.988672201，split为18.599842221/2.756724818。后两者受XFS短窗大幅波动影响，不合并成稳定差距，也没有确定波动原因。

CPU在JSON逐窗保留：helper为RUSAGE_SELF，native daemon为整个进程的 `/proc` tick差分，均是API邻接观察。XFS没有daemon或metadata counters，明确为null；native helper/daemon与XFS helper-only分列，不把相邻CPU窗口当作精确API CPU或两侧同角色样本。

## 正确性与资源验证

所有动作使用同一个新helper ELF，没有复用旧单目录unlink工具。seed同步base/d000000、base、work、root四目录；创建后严格同步16个parent，再同步job、work、root共19目录，包含15个空parent。完整成员校验拒绝遗漏、重复、错父目录和额外名字，并检查普通/FORCE_SYNC字段、Info及带parent前缀的完整digest。

API计时外完成目录同步和全量验证；native普通卸载后新daemon打开同卷，无reseed重验base/job digest。XFS用新helper验证，不remount宿主或drop caches，不声称冷缓存。目录完整属性也进入前后摘要。

共同helper普通/race各20叶PASS、无SKIP；runner16项Python边界测试通过。四个真实小样本1024次创建、4普通native代通过，独立114项核查通过。产品Go未变，只重新纯Go构建，未重复全仓test/vet；上一轮codec取消用例的全量失败仍保留，不称已清除或完整xfstests通过。

正式共2097152次创建、0错；8个native代均ordinary umount + stockWait + processwait0，不冒称显式ServeDone。56条命令/112份日志、784项绑定及生产二文件SHA、原始 `/cpfs` 和 `/mnt/model` 挂载行、最终自有PID/SID/socket/mount检查通过。独立终态219项、算术45项通过；独立checker核源码与成功的全量验证收据，没有另外遍历数据集或挂载。

静态审查在任何负载前修正了runner结果行P字段和非create动作的旧P1参数。初版版本检查误要求不存在的内嵌VCS字段，保留原错误和version输出，改按源码/ELF绑定，不重构建。root只读汇总初稿未处理XFS的null observer，修正只重新读取JSON，没有重跑负载。

## 证据入口

外部根 `/data1/compactfs-parent-geometry-pcyszefd`；逐输入SHA及全部CPU、配对指标见JSON。

- [固定计划](/data1/compactfs-parent-geometry-pcyszefd/plan.json)、[执行前补充](/data1/compactfs-parent-geometry-pcyszefd/plan-addendum.json)、[源码冻结](/data1/compactfs-parent-geometry-pcyszefd/source-freeze.json)、[采集ready](/data1/compactfs-parent-geometry-pcyszefd/ready-capture.json)。
- [helper普通/race/构建](/data1/compactfs-parent-geometry-pcyszefd/qa/helper-01/receipt.json)、[runner资格](/data1/compactfs-parent-geometry-pcyszefd/qa/runner-01/receipt.json)、[小样本独立核查](/data1/compactfs-parent-geometry-pcyszefd/qa/mounted-qualification-independent.json)。
- [正式八窗](/data1/compactfs-parent-geometry-pcyszefd/capture-run/results.json)：SHA `8252630b8d34215e1938285d2ba905226aeb34d2455e6b97e5c56b61007d1e8a`；[退出收据](/data1/compactfs-parent-geometry-pcyszefd/capture-outer.json)。
- [独立终态](/data1/compactfs-parent-geometry-pcyszefd/qa/capture-independent.json)：SHA `c40c6d5366546f2f1a982610a79501ddb968711b72bbdcdde7ab2648bd91ed16`；[独立算术](/data1/compactfs-parent-geometry-pcyszefd/qa/metrics-independent.json)：SHA `8efc027e99f897d3f29c88b5c4aa25d4f78ef5f790fdcbb500bd454e56492791`。

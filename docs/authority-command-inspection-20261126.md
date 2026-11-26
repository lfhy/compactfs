# Authority legacy command 严格检查结果复用

本步消除 weighted raw Entry 命令重复执行的一次完整 JSON Token 遍历。第一次检查仍完整执行，
必须证明恰好一个顶层对象、所有层级无重复字段且无尾随内容，才能把同一输入的字段集合传给私有
`decodeInspectedLegacyCommandEntry`。字段精确大小写白名单、typed decoder 的
`DisallowUnknownFields`、base64/整数类型检查和 payload 上限均保留。

[实现](../fs/cluster/authority/command_codec.go) 仅改变 raw command 分类后的内部调用；
standalone legacy decoder 和 versioned envelope 内的 Entry 仍自行检查。HashiCorp envelope、
weighted 写出的 legacy bytes、Entry hash、journal/volume/snapshot 格式与部署参数均无变更。
Apply 仍执行原 hash/identity/watermark 校验，没有跳过读盘、quorum、RF3、Sync 或 native Apply。
FUSE/Afero/NBD 继续通过同一 core/Meta，未新增导出配置或接口。

字段集合和输入只在同一同步调用中借用并只读，未引入跨调用缓存；返回 Payload 由 JSON decoder
独立分配，输入与返回值互不别名。没有新增 goroutine、FD、取消或共享状态所有权。

## 验证

新增测试覆盖 raw、standalone、envelope 的同值/异值/转义重复字段、嵌套重复、大小写和未知字段、
无效 base64、无符号整数/类型错误、payload 精确上限、尾随对象/标量/垃圾、截断、null/非对象、
10001 层 JSON，以及输入/Payload 双向不别名。既有 wire golden、重放和损坏验证保持。

隔离负控仅跳过首次完整检查，重复字段和大小写字段被错误接受，新增断言以 exit 1 捕获；
原生产文件逐字节恢复后 focused 测试通过。负控不是产品版本，也未写入主树。

最终 CGO_ENABLED=0/GOWORK=off 全仓 `go test ./... -count=1`、`go vet ./...`、
`go build -trimpath -o bin/compactfs .` 通过；Authority 整包普通和 CGO_ENABLED=1 race 通过。
短 TMPDIR 位于 disk4，未触碰 /data1。

## 固定工作量微基准

Intel Xeon Gold6336Y，Go1.26.0（go.mod最低1.25.0），GOMAXPROCS=2、GOGC=200、
CGO=0/GOWORK=off，同宿主既有负载保留；与新增构建/测试及产品A/B分开运行。
2种payload×legacy/versioned×before/final，10000x×3，共240,000次measured decode，
另24次单次校准，低于百万操作上限。旧参考4函数仅改私有名字，逆替换后与dcdfbae逐字节相同；
5f82ad6仅文档差异，codec基线字节相同。fixture的预编码位于计时外，每次仍完整decode，无decoded缓存。
serialized bytes/s是命令字节速率，不是文件吞吐。

| 路径/payload | before median ns [min,max] | final median ns [min,max] | B/op before→final | alloc/op before→final |
| --- | ---: | ---: | ---: | ---: |
| legacy 128B | 22165 [22150,22334] | 13400 [13346,13425] | 7623→4480 | 217→115 |
| legacy 4KiB | 128912 [128249,129941] | 85403 [85286,85420] | 65751→42816 | 226→121 |
| versioned 128B | 29892 [29857,30060] | 29720 [29689,29786] | 9696→9696 | 273→273 |
| versioned 4KiB | 165377 [165292,165516] | 165327 [165276,165784] | 73616→73616 | 282→282 |

legacy耗时中位数下降39.54%/33.75%；versioned分配不变，耗时差异中性，不宣称该路径收益。
这是独立decoder微基准，不包含磁盘事务、网络、RF3、quorum或持久ACK。

## 真实多进程写入诊断

base为clean detached 5f82ad6（tree f1a05cd425827f76da66b1949343ca31877a63a5），candidate为
同一基线加本步完整生产patch，两者各自纯Go trimpath构建。实际wrapper冻结导入base-src的现有runner。
每case新集群：3 weighted Meta、3 RF3 Local Data、1 Auth（只有1 voter）和1 Gateway；
256B raw、1MiB fixed chunk、backend sync，无writeback/read cache/read ahead。
每阶段400个新文件，c=1/8为独立SDK进程；每操作CreateData+WriteAt+Sync(true)+Close，所有持久确认保留。
GOMAXPROCS=2、GOGC=200，单宿主loopback共享CPU与磁盘、未丢页缓存，既有用户负载保留。
没有新增任务build/test/microbench/pprof与各测量stage重叠；runner自身在stage前构建SDK，准备期间有少量源码编辑/只读检查。

| case | c1 wall s | c1 ops/s | c1 P50/P95/P99 us | c8 wall s | c8 ops/s | c8 P50/P95/P99 us |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| base1 | 4.168863 | 96.473 | 10179/11463/11926 | 3.381782 | 118.720 | 60492/81414/88125 |
| candidate1 | 4.118800 | 97.890 | 9979/11238/11926 | 3.318398 | 120.982 | 60492/78253/88125 |
| base2 | 4.169278 | 96.893 | 9979/11463/11926 | 3.468795 | 116.664 | 61702/79818/88125 |
| candidate2-retry2 | 4.169233 | 96.834 | 10179/11463/11926 | 3.336617 | 120.317 | 60492/78253/83043 |

wall包括stage调度开销，ops/s来自客户端global measurement时间，两者不互为倒数。
四轮leader均meta-1，c1吞吐中位数96.683→97.362（+0.70%），c8为117.692→120.6495（+2.51%）；
c1 P50中位数均10079us。每侧只有两个样本，没有统计区间，不能确认稳定总体吞吐收益，
不能用decoder微基准降幅替代该结果。

每有效case800次写入成功、0失败，两阶段各800条新增backend路径在三Data根逐路径/SHA一致，
客户端分别有10/16次抽样完整读回；这是对象/字节相关性，不是逐成功API receipt transcript。
每case总1664条显式stage记录（800 measured+864 cleanup），四轮6656；文件高水位800、
目录64、namespace entries864，每case物理RF3路径观察峰值4800，均低于百万上限。
所有成功及失败case的owned cleanup均为空。

实际顺序base1→candidate1→base2→candidate2（SDK build180s超时）→candidate2-retry（同样超时）
→candidate2-retry2。两次失败均在任何产品进程/测量stage之前，原始失败报告保留且不进入中位数。
首次重试复用失败轮未填全的Go缓存未解决；最终显式复用成功candidate1的disk4 GOCACHE/GOMODCACHE，
仍正常执行Go build/模块校验，19.074s完成整个case。未改product源码、client源码、矩阵或持久边界；
两次候选成功的client ELF SHA完全相同。缓存属于准备产物，其可变性不被当作冻结原始运行证据。


## 证据与未完成项

完整多进程证据根：`/srv/compactfs-xfs/disk4/cpfs-command-inspection-ab-20261126.sksgwokc`；
`verification-manifest.json` SHA-256为`405a4b67b6b8d5306e6f9757c4a21c44531b9f29c5eaa575e0b7a6b7b1b92c4b`，
独立算术审计另核对全部有效/失败case、配置、源码/ELF记录与RF3/checks。该manifest
绑定4份有效/2份预备失败的raw/summary/log/exit、实际wrapper/协调器/重试计划、两个产品、完整代码patch、
源码一致性审计、全仓门禁与实际ELF身份。candidate与主树最终build的781个tracked生产输入逐字节一致，
无额外untracked生产Go。两者ELF不同：Go自动VCS元数据在主树记录5f82ad6+dirty/pseudoversion，
detached worktree构建为(devel)且无VCS字段；分别保留实际SHA，不宣称字节同一产品。

微基准/负控证据根：`/srv/compactfs-xfs/disk4/cpfs-command-inspection-20261126.gUQv46`；
只读`evidence-manifest.json` SHA-256为`eae028123a7dcd6015ab354d9057b5baf5bc1c422cbe1d8d848865df3ddf0333`，
绑定全部24个bench样本、范围/分配summary、旧参考函数精确核对、坏边界负控、恢复测试和最终源码。
凭据、身份日志、完整report与可变Go缓存留在隔离目录，不提交构建/测试产物。


正式 [dcdfbae 旧/current 3×2](old-singlewriter-dcdfbae-qualification-20261126.md) 中 10k write
91.898 对 2250.352 ops/s 的差距仍保留。本步微基准和小矩阵不能改写该历史结果，也不构成
跨物理机、物理掉电、RAID/EC 或生产迁移资格。后续继续减少 direct 控制 RPC 与持久事务开销，
保持当前持久确认边界。

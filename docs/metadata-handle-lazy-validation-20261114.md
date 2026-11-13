# Handle Entry 延迟分配验证（2026-11-14）

本轮候选未通过预设真实测量采用门槛，不合入 runtime；主线保留 baseline，主线 QA 已独立核对。 完整 XFS 目标仍未达到，未部署。

本轮只把 Handle 内联 `meta.Entry` 改为按需分配的 `*meta.Entry`。首次成功的非空、非 staging 写入分配；后续失效保留指针，重新加载覆盖同一对象。原 `entryLoaded`、`h.mu`、flush/meta 门禁、sticky error、refs0 异步任务和关闭边界不变。未加载过的整块 Discard 跳过 nil 清单，未增加池化或持久化捷径。

冻结外部源码为 1536 项；正式输入绑定数和生产二文件另列，主线事实来自后续 main-validation，不能与外部候选身份混为一谈。

## RAM 生命周期筛选

同源 7 cell、6 个串行进程 B/C/C/B/B/C、42 行、21 pair，350ms、CPU0–7、GOMAXPROCS8、默认 GC。表中时间是三轮 C/B 配对中位变化，组中位原数和每轮均在 JSON 保存。

| cell | 时间变化 | B/op baseline → candidate | allocs/op baseline → candidate | gate |
| --- | ---: | ---: | ---: | --- |
| BenchmarkHandleLifecycle/fresh-open-release | -9.611252% | 496 → 304 | 2 → 2 | PASS |
| BenchmarkHandleLifecycle/alias-overlap | -4.360190% | 544 → 352 | 3 → 3 | PASS |
| BenchmarkHandleLifecycle/read-one-byte | -3.245943% | 840 → 648 | 11 → 11 | PASS |
| BenchmarkHandleLifecycle/write-one-byte-fsync | -0.377946% | 8022 → 8024 | 48 → 49 | PASS |
| BenchmarkOpenFileManifest/refs=0 | -7.579423% | 496 → 304 | 2 → 2 | PASS |
| BenchmarkOpenFileManifest/refs=1024 | -7.637770% | 496 → 304 | 2 → 2 | PASS |
| BenchmarkOpenFileManifest/refs=65536 | -6.238218% | 496 → 304 | 2 → 2 | PASS |

写控制每轮是新 Handle 覆写同一个已存在的 1-byte 对象，并执行真实 RMW/Fsync/Release；backend 对相同数据去重。它不是每轮新建空文件的首次写。空文件首次写仅在计时外资格验证。候选写控制 **增加 1 alloc/op**，其 B/op 和所有时间回退 pair 均保留。其他 read/manifest 控制没有省略数据校验。

## 真实 CREATE / UNLINK

### 环境与计时边界

- 主机 `pve30.ihep.ac.cn`，AlmaLinux 10.2、Linux `6.12.0-211.73.1.el10_2.x86_64`、Intel Xeon Gold 6336Y（可见96逻辑CPU）；Go 1.26.0、CGO0/GOWORKoff、trimpath/buildvcs=false、默认 GC。daemon/helper 同为 GOMAXPROCS8、CPU0–7；仅 helper 设置 `GODEBUG=asyncpreemptoff=1`，daemon 原环境未设置。主机、CPU、内核及 Go VERSION 于文档审查时只读补录，**不是测量前快照**，见[观察记录](/data1/compactfs-lazy-handle-nyc1frrg/qa/documentation-host-observation-01.json)。
- `/data1` 为单 NVMe `/dev/nvme3n1` 上的 XFS，native 元数据、backend 与 XFS 对照目录同盘。配置固定为 native、raw/4MiB、local workers4/read workers4、读缓存32MiB、写队列32、sync=backend；无 staging/history/writeback/metadata backup。开启 kernel 元数据缓存，实际36代挂载均含 `default_permissions`/`noatime`；目录为默认 PLUS（AUTO关闭），数据为 cached/write-through（direct I/O 与 kernel WRITEBACK_CACHE 关闭）。这些是冻结配置和源码/挂载记录，不是新增协商标志测量。
- CREATE wall 只包围 parked workers 放行后的 exclusive open-create+close，UNLINK wall 使用原 helper 每 path 一次 syscall、无重试；前后观察器、完整验证与随后真实目录 fsync 均在 API wall 外。backend 同步、普通关闭和无 reseed fresh reopen 单独核验，API 返回不等于每文件持久完成，目录 fsync 也不单独证明异步 RELEASE 全部 join。

环境/配置依据为测量前冻结的[plan](/data1/cpfs-lazy-handle-fuse-yxyz69ln/plan.json)、[formal ready](/data1/cpfs-lazy-handle-fuse-yxyz69ln/ready-formal.json)、实际 generation 命令/挂载及[main QA](/data1/compactfs-lazy-handle-nyc1frrg/main-validation.json)。本段与 JSON 配置 scope 是文档审查补全；首生成报告已原样封存，未重跑生成器或测量，结果与门槛不变。

单次 6 case / 12 窗校准以 8s 为目标得到共同 N=896,000；正式 18 case / 36 窗完成 32,256,000 次成功、0 API 错误，最短 8.757259574s。校准与 RAM 数据不进入正式分母。

| cell | baseline 组中位 ops/s | candidate 组中位 ops/s | XFS 组中位 ops/s | 配对中位 C/B 吞吐变化 | 配对中位 CPU/op 变化 | 配对中位 XFS/C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create-P1 | 17,969.60 | 16,993.49 | 79,264.55 | -4.632946% | +5.965310% | 4.664407× |
| create-P16 | 18,389.04 | 18,131.63 | 68,812.94 | -1.162412% | -1.688302% | 3.812690× |
| unlink-P1 | 33,780.87 | 32,624.34 | 102,287.11 | -0.302843% | +0.123603% | 3.118354× |
| unlink-P16 | 27,861.76 | 29,235.23 | 60,978.25 | +4.929603% | +0.379139% | 2.076111× |

组中位速率之比不等于配对比值中位数。采用门槛为 CREATE P16 配对中位吞吐至少 +3%，其余三 cell 至少 −2%，每个 pair 至少 −5%，每 cell 配对中位 mixed CPU/op 至多 +5%；全部 API 窗至少 5s，计数、持久验证与生命周期门槛必须同时通过。

| cell | 三轮 C/B 吞吐变化（不丢负值） | 三轮 mixed CPU/op 变化 |
| --- | --- | --- |
| create-P1 | -4.632946% / -8.225040% / +0.504430% | +6.379035% / +5.965310% / -1.787988% |
| create-P16 | +4.799523% / -1.162412% / -6.933673% | -1.782837% / -1.688302% / +4.532109% |
| unlink-P1 | -0.018755% / -0.302843% / -3.930668% | +0.123603% / -0.332209% / +1.691043% |
| unlink-P16 | -6.875525% / +7.755126% / +4.929603% | +1.556484% / +0.379139% / -2.738947% |

**CPU 分母：** native mixed CPU/op 合并 helper API 邻接 RUSAGE 与 daemon ticks 观察增量；包含观察边界差异，不是精确 API-only CPU、offCPU 或分配 profile。XFS 只有 helper CPU，JSON 的 daemon/mixed CPU 为 null，不与 native mixed CPU 当作共同 CPU 分母。

## 正确性与关闭

- 初始 core：base-normal-01 346 PASS/0 skip/0 fail, candidate-normal-01 352 PASS/0 skip/0 fail, candidate-race-01 352 PASS/0 skip/0 fail；全部命令 exit0。
- 完整外部 QA：fullqa-01-normal 2199 PASS/27 skip/0 fail, fullqa-02-race 1130 PASS/25 skip/0 fail；全部命令 exit0。
- 真实 mounted：mounted-normal 93 PASS/0 skip/0 fail, mounted-race 93 PASS/0 skip/0 fail；全部命令 exit0。
- 主线集成 QA：main-01-normal 346 PASS/0 skip/0 fail, main-02-race 346 PASS/0 skip/0 fail；全部命令 exit0。
- Python mock 15/15；初始/core/全仓/race 的测试有重叠，不相加宣称独立覆盖。普通与 race 的 skip 保留，真实 mounted 两组均无 skip。
- 正式 12 个 native case 各三代普通关闭，共 36 代；另 6 个 XFS 新目录使用新 helper 验证，不作宿主 remount。正式 198 命令 / 396 日志与 source/ELF/生产/owned 资源守卫通过。
- CREATE 后真实目录 fsync/full present，再正常卸载与 fresh native 无 reseed 重开；UNLINK 后 fsync/absence/base，再 fresh native 验证最终不存在。全部 fields、Info 范围和摘要以 helper 原规则为准。
- 观察到 ordinary umount + stock Wait + process wait0；没有显式 ServeDone 观测。目录 fsync 单独不证明所有异步 RELEASE 已 join。VmHWM/VmRSS 是整代卸载前观察，不能当 API 分配或每操作内存。

## 时间与证据

- calibration：UTC 2026-11-13T15:47:04+00:00 → 2026-11-13T15:48:57.522702+00:00；CST 2026-11-13T23:47:04+08:00 → 2026-11-13T23:48:57.522702+08:00。
- formal：UTC 2026-11-13T15:51:24+00:00 → 2026-11-13T16:32:56.781067+00:00；CST 2026-11-13T23:51:24+08:00 → 2026-11-14T00:32:56.781067+08:00。

时间起点为首条 utility 的记录，终点为终态 results 文件 mtime 观察；不冒称精确 API 或 Serve 起止。

外部 source 1536、正式绑定 1750、生产二文件分别核验。主线选择 `base`，产品 SHA `c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`；主线 QA 命令与源码/ELF身份单独记录。

完整 36 窗摘要、12 个正式 pair、全部微筛 raw/metrics/pairs、门槛及精选路径/SHA/bytes 见 [metadata-handle-lazy-validation-20261114.json](metadata-handle-lazy-validation-20261114.json)。原始大文件和日志留在 `/data1`，QA receipt 转引日志，不复制全部源码散列。

- [independent-micro-check.json](/data1/compactfs-lazy-handle-nyc1frrg/independent-micro-check.json)：SHA `2bb48f25e8aa94cd61ef75eb6ffa4f016d40cbee12fe21223cb8ebf601aa50e4`，53863 bytes。
- [fullqa-receipt.json](/data1/compactfs-lazy-handle-nyc1frrg/qa/fullqa-receipt.json)：SHA `6d4cb2d3be42176c14c4aff367180d424c1bfb9dfaae810599199214f8e1ef45`，26902 bytes。
- [mounted.json](/data1/compactfs-lazy-handle-nyc1frrg/qa/mounted.json)：SHA `eb95e027038af4e8914e4faecbaa8cf11e2a85c80293218d7a042210093677aa`，7810 bytes。
- [main-validation.json](/data1/compactfs-lazy-handle-nyc1frrg/main-validation.json)：SHA `9bcc40c07b9f4abea3dfdcc6d7f147aa635d4d3d76dc2047b73daaffecb8ea5b`，12013 bytes。
- [results.json](/data1/cpfs-lazy-handle-fuse-yxyz69ln/formal-run/results.json)：SHA `a092bad0bb97a55d8ec6c5b05a694de4d01bafe1b7e4f8f5c0f41d3c9248d0ea`，790496 bytes。
- [root-final-summary.json](/data1/cpfs-lazy-handle-fuse-yxyz69ln/root-final-summary.json)：SHA `62d833da076711484d63cf12152ff5e77bcdad2daa0bfbb110705ef70db5375e`，4416 bytes。
- [independent-final-summary.json](/data1/cpfs-lazy-handle-fuse-yxyz69ln/independent-final-summary.json)：SHA `3da830f2c9e524d72d10df4648f93928b3bbbfc16aa6f13b3c979b48017d103a`，330306 bytes。

本结果只覆盖本机、暖 100k base 后的空文件 CREATE-close 与 UNLINK，不代表所有操作接近 XFS，也不构成完整 xfstests 或远端/分布式语义证明。

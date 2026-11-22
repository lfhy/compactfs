# scripts：构建、基准与恢复验证

继承[根开发约定](../AGENTS.md)。这里是开发工具，不参与产品运行依赖。

> 2026-11-23 NBD runner 后续补充：`verify-nbd-e2e_test.py` 当前为 20 项；构建改从一次性 shared clone 获取 Go VCS stamp，server 启动轮询子进程完成 exec 后再核对 PGID/期望可见 argv（忽略 `/proc` 不保留的空参数），停止 server 后不再要求活动 `connections` 仍为 4，而以 requests/write bytes/flushes/trims/errors 判定。

> 2026-11-23 VM runner 实跑补充：QEMU 10.1 不接受 `-drive` 的 qcow2 块驱动选项 `serial=`；当前 argv 使用 `if=none,id=cpfsdisk`，再由 `virtio-blk-pci,drive=cpfsdisk,serial=...` 暴露 owned serial。guest 内装入产品/helper 后必须 `sync -f` 工具目录再启动 helper，否则硬复位可丢弃未同步的工具页缓存。两次真实失败报告原样保留；修正后的干净 `ea1a7c6` 已完成三轮 PASS，`success=true`、`failures=[]`、`cleanup.safe=true`，详见[证据](../docs/vm-hardreset-ea1a7c6.md)。当前 28 项静态测试覆盖新 argv 与同步顺序。

> 2026-11-23 后续实跑补充：VM hard-reset runner 当前为 28 项静态测试；干净 `ea1a7c6` 已完成三轮真实 PASS，详见[证据](../docs/vm-hardreset-ea1a7c6.md)与[精简 JSON](../docs/vm-hardreset-ea1a7c6-summary.json)。下文“22/27 项”是增补前历史数量。

## 架构与开发思路

- `build-fpga-worker.sh` 通过临时 modfile 连接本地 SDK，不改仓库依赖或全局 Go 环境。
- `benchmark-metadata.go` 与 `benchmark-metadata.py` 测独立文件树的随机 stat/O_PATH lookup、分页目录及 ls，包含原生盘与真实 FUSE；重用目录必须校验归属标记，不调用全局 drop_caches。目录遍历用紧凑位图校验每项名称、去重及完整数量，runner 校验预期操作数；漏项结果不能作为吞吐收益。真实挂载案例记录 fuse_metadata 前后计数，区分独立 lookup/getattr 与 READDIRPLUS 内部属性填充及无效 xattr 查询。
- Go helper 在计时前生成 stat/lookup 路径集，各 worker 独占计数与延迟槽，成功路径没有逐项共享计数器。`-latency=false` 关闭逐项时钟和延迟数组，JSON 明确记录采样与预生成状态；计时仍含 worker 启停、LCG 随机索引及系统调用/Go 分配，不是纯 syscall 延迟。目录用 `-repeats N` 在同一窗口重复完整 open→遍历→close，每一 pass 重新校验全部成员；目录只允许 concurrency=1，其他 action 拒绝 repeats!=1。随机 stat 是有放回抽样，不能代替全量预热；Info 成功不代表逐字段核对。新的工具口径不能与历史 helper 的吞吐直接比较。
- stat/lookup 的 `-query-pattern random|sequential` 默认 random，保留固定种子的原有有放回序列；JSON 的 `query_pattern` 标明查询模式。sequential 用全局操作序号按路径集循环，各 worker 仍按其序号步进，operations=files 可完整覆盖一次目标，operations>files 明确绕回，operations<files 只覆盖前缀。可在正式计时前单独执行同动作的完整 sequential 预热；预热后样本另存，不能把 stat 之后的同序列 lookup 当作首次查询，也不能将 FUSE 重挂后首遍与 XFS seed 后热缓存称为相同冷态。该参数只控制查询顺序，不改变缓存或同步边界。
- Python runner 的 `--relative-paths` 默认关闭，保留原 absolute 查询。启用后仅非 seed 的 Go helper 动作用各自 fixture 作为 subprocess cwd，传 `-root .`，双方计时路径形状相同；chdir 在 helper API 计时外。整体报告和每行记录 `path_mode`，每行 `fixture_directory` 保留绝对目标；seed 创建尚不存在的目录及独立 ls-ln 仍使用 absolute 并逐行标明。relative 与 absolute 是不同工作负载，不能混作产品提速；此开关不提供完整预热、动作隔离或公平冷态。
- `benchmark-metadata.go` 仅对只读 O_PATH openat 的 EINTR 重试，JSON 的 `open_eintr_retries` 记录中断次数，操作延迟包含全部重试。成功打开后拥有 FD，close 只调用一次；真实打开错误、close 和修改操作均不重放。有限注入回归：`CGO_ENABLED=0 GOWORK=off go test scripts/benchmark-metadata.go scripts/benchmark-metadata_test.go`，不运行正式负载或挂载。
- `benchmark-metastore.go/.py` 比较独立 Pebble 与现有 RAM Namespace API，创建仅接受新目录，查询校验归属和确定 inode，保留冷热 block cache 与 RSS/GC 指标；不称作 FUSE 速度。`benchmark-metacache.go` 仅比较不可变测试数据库上的完整属性 L1，额外依赖通过临时 modfile，不接入生产可变元数据。
- `benchmark-sdk.py` 提供共享挂载/fio 工具；其余 benchmark/profile 脚本覆盖特定读写、块模式、FPGA 与缓存场景。
- 2026-11-23 起，`benchmark-multiwriter.py` 的 network 采样已由 `InterfaceSampler` 实现，取代上方旧 bullet 的 `network throughput unsupported`：每个 writer/correctness stage 从 `/sys/class/net/<interface>/statistics` 读取 rx/tx 字节、包、drop 和 error 增量。报告必须标为 host-wide、非按进程或请求归因，loopback 双向重复计数；它不能作为应用 payload 吞吐或干净骨干网结果。Raft commit latency、fencing latency 和 server Go GC 仍未采集并保持 unsupported。
- 2026-11-23 起 `benchmark-multiwriter.py --pprof` 只为本次自有的 3 Meta 和 3 Data 进程各开一个动态 `127.0.0.1` 端口并透传 `--pprof-listen`，启动日志列出实际端口；报告 `environment.pprof` 明确标注采样会扰动延迟、只能作诊断、不是性能资格。默认关闭；开启时仍沿用干净源树、owned PID/清理和所有对象上限。该 flag 不能把 pprof 结果写成验收性能或替代正常基准。
- `benchmark-multiwriter.py` 与 `benchmark-multiwriter-client.go` 在独立 `/data1` 或显式工作盘目录用动态端口启动自有 1 Gateway、独立 Auth、3 Meta Raft voter 和3 个独立 RF3 Local Data；每个并发槽是单独 Go SDK 进程，不用 goroutine/mock 冒充 writer。runner 只向已记录 PID+starttime+PGID 的本次进程发结束信号，启动前要求 source tree clean 且 harness 已跟踪。`smoke` 只作生命周期与数据校验；`evidence` 是资源受限实测矩阵，`cap1m` 是独立的新集群严格上限证据，`full` 更广。严格上限分别约束 live/high-water 普通文件、benchmark 创建目录、namespace entries 和每阶段操作记录；cap 规模使用根目录下平坦1,000,000文件，目录与文件合计不能越过1,000,000。报告记录实际矩阵、未跑项、unsupported RAID/EC/crash/cross-host、P50/P95/P99、确认边界、进程 CPU/RSS/IO、writer Go GC、backend 对象/字节/分配空间。并发单元按一次升序执行，只能报告 `observed_concurrency_cells`；`random_write`/`append` 复用有状态数据集，不能解释成纯并发加速。c=1 是当前分布式产品单 writer，不是旧版单 Writer 对照。list 吞吐单位是 entries/s，延迟单位是 directory page；每个 worker 把严格排序的 little-endian uint64 inode sidecar 留在 stage 目录，runner 归并全部 sidecar 证明跨 worker 全局 inode 唯一，不能把 per-worker 和当作全局唯一。CAS 使用公开 `EntryVersion`+`RenameEntryCAS`，版本观察不计入 CAS RPC 延迟，另以两个独立 SDK 进程竞争同一目标并核对唯一 winner、loser source 和完整 payload。RF3 当前只逐路径/逐对象 SHA-256 关联已执行的 seed 检查点，状态必须标为 `spot_check_content_correlation_only`，不能证明每次成功写的 durability receipt；network throughput、Raft commit latency、fencing latency 和 server Go GC 未采集，必须机器可读地标为 unsupported。聚合吞吐使用所有 writer 的首个计时操作到最后一个计时操作；setup bytes 不进入 Sync MiB/s，Sync worker 先完成全部 Create/Write/`Sync(false)` 并在 setup barrier 后一起开始计时 `Sync(true)`，报告同时保留 `setup_or_untimed_bytes`。payload 为确定性不可压缩字节，读回全量或抽样校验，并包含两个进程写同一32MiB inode不同1MiB窗口、第三方全量 SHA-256；report/summary/manifest 拒绝同路径或默认覆盖，manifest 绑定最终大小/SHA-256。报告保留 loopback/共享主机限制，不能称跨物理机吞吐。
- `profile-storage.go` 与 `diagnose-storage.py` 在新目录对照 native/core/FUSE、Local/Array 的 dat/idx 追加与同步节律；同记录数、同 seed，完整 XXH3 校验，独立 profile。默认仅 24MiB/case 功能 smoke，不能称持续性能或完整业务重放；native 最终目录同步、core Release、跨 worker 延迟重叠和进程 CPU 口径见[定位说明](../docs/storage-bottleneck-diagnosis.md)。
- `verify-native-block-fsync.py` 是 Native checkpoint 目录 fsync 的真实块层验证入口，只允许在 `/srv/compactfs-xfs/disk4` 使用本次 `cpfs-blockfault-<token>` backing/loop/dm-flakey/ext4，进入私有 mount namespace，并在每次删除设备、挂载或 backing 前复核 dev/inode、dm UUID/table/source。`fsync-error` 由 `error_writes` 证明 EIO 传播、poison 和卸载后冷重开；`drop-writes-crash-reset` 仅以 `SIGKILL`、自有 ext4 卸载、dm/loop 删除及同一 backing 换 loop 重建证明“成功返回的 sentinel payload 未持久”，不能声称 fsync 失败、目录项消失、物理掉电、torn write、缓存重排或真实重启。干净 `6c64cc1` 已完成两种场景各 3/3 真实 PASS，六份 report/`commands.jsonl` 路径和 SHA、测试 ELF、boot ID/kernel/Go、observations、失败历史与空设备终态见[验证记录](../docs/native-block-fsync-fault-validation-20261123.md)。运行器要求 `--yes`、在创建任何资源前进入私有 mount namespace，但不探测活动 benchmark；调用方必须先确认没有其他 bench/回环故障占用该盘。它会自动清理自有子进程/mount/dm/loop/backing 并保留证据目录；失败时必须检查 `cleanup_safe` 和 `losetup -a`/`dmsetup ls --tree`，不得用宽泛卸载或 `losetup -D`。普通 `scripts/verify-native-block-fsync_test.py` 的 10 项测试只覆盖表构造、唯一布局、sentinel 判定、事件原子发布、进程记录初始化和清理续行，不加载模块、不创建设备，也不能替代真实报告。
- `verify-nbd-e2e.py` 是真实 `/dev/nbdN` 端到端入口：只选择 size=0、无 kernel owner/holders/partitions/mounts/openers 的设备，在 `/srv/compactfs-xfs/disk4` 自有目录和私有 mount namespace 中从一次性 shared clone 的 detached checkout 构建带 VCS stamp 的纯 Go ELF，启动产品块 NBD，格式化为 ext4，由四个独立进程写入并执行文件/目录 fsync、syncfs、FLUSH、fstrim；卸载停服后禁用 cache、只读重挂、运行 `e2fsck -fn` 并核对完整 SHA-256。linked worktree 的 `.git` 指针文件不会得到 Go VCS stamp，不能用于该构建。服务启动时保存 PID/starttime/PGID/完整 argv/kernel PID，attach 轮询、SIGTERM、超时 SIGKILL 与错误退出均重新核对身份；源码不干净或已知 benchmark/块层/VM 负载活动时在首次设备 I/O 前拒绝。`verify-nbd-e2e_test.py` 的 16 项测试只覆盖设备名、所有权、原子报告、payload、mountinfo、身份和构建失败清理，不加载模块、不打开设备、不挂载；实际运行结果尚待安静窗口。不得把普通 ext4 单主机可写挂载外推为多主机块设备 fencing，也不得外推物理掉电或吞吐。见[验证边界](../docs/nbd-real-device-validation.md)。

- `verify-vm-powerloss.py` 与 `verify-vm-powerloss-client.go` 实现一次性 KVM/VM 硬复位恢复验证：每轮由 controller 建独立 qcow2 overlay、临时 Ed25519 key/NoCloud seed，经 `user,restrict=on` hostfwd 运行真实 Native+Local CompactFS 确认写；helper 输出 receipt 后按启动时登记的完整 `build_qemu_argv`、starttime、host boot ID、UID 和可执行文件复核 QEMU，远端在同一 Python 进程内重复核对并立即 `SIGKILL`，再以同一 overlay/serial 第二次启动并用产品 `format --json` 与 helper 校验正文、inode/size/mode/kind、rename 后元数据和二次重开。prepare、format、verify 均由同一非 root guest 用户执行，并在两次启动后核对 volume/metadata/backend owner 与真实目录类型。`--rounds` 至少 3；报告以 no-replace 原子方式发布，含 source/build/QEMU/guest SHA、boot ID、QEMU/helper PID/cmdline、guest UID、seed/overlay 初始/复位后/终态 hash 与 dev/inode、checks、失败明细、finalization 和 cleanup。QEMU argv 拒绝 `-snapshot`/QMP/HMP/`-action`/`-no-shutdown`/ACPI powerdown，runner 不发 SIGTERM；`dm-flakey`/`drop_writes`/guest shutdown 不能替代。它只证明 VM 进程硬复位和同一 overlay 冷重开，不证明物理机房掉电、宿主重启、torn write 或控制器缓存丢失，也不发现/停止既有 VM（包括 `alma9-250`）。preflight 拒绝已知 benchmark/crosshost 负载；临时 key 在结束删除，远端仅按 token+dev/inode 清理自有工作根。`verify-vm-powerloss_test.py` 的 28 项测试只做源码/临时文件/短命本地 PID 测试，不启动 QEMU/KVM/SSH/网络/挂载；真实三轮结果见[证据](../docs/vm-hardreset-ea1a7c6.md)，不能由静态测试替代。

- `verify-xfstests.py` 的 `--tests` 显式选择实际可执行的数字脚本，拒绝重复/符号链接/非法路径；`--all --suites` 枚举完整 suite。两种选择的 `--list` 只读文件，不执行 check/-n 或构建 helper。每次 attempt 独立卷/source、进程组与增量报告，支持断点续跑并保留历史尝试；subreaper 只收尾本 runner 子孙，挂载核对 source/type/target 后才强制卸载。可选 state-guard 固定 Python before/after argv，恢复失败停止；环境阻断独立记账，不能当 NOTRUN/PASS。可选 discard-volumes 在进程/所有子挂载已清理、挂载证据复制后才删新建 payload。默认无 scratch、不格式化块设备；执行均须外部准备隔离及容量预算，见[runner说明](../docs/xfstests-runner.md)。
- `benchmark-backend.go` 测 Local.PutImmutable 的文件/目录同步和逐对象校验；不得把直接块 I/O、对象持久化或 FUSE 吞吐混为同一边界。
- `benchmark-array-backend.go` 比较真实 Local 与 Array 不可变对象提交：默认 4 MiB 确定随机数据、有界并发、逐对象 XXH3 读回校验；Local 读前按文件 fadvise DONTNEED，保留 diskstats、二进制和配置。`--array-member` 可重复指定独立成员目录，按 `--array-level`/`--array-id` 打开 Array 对象后端，读前遍历成员目录驱逐文件页；Array 的 `temp_dir` 仍须由调用方放在明确的工作盘。该对象持久化测试与原始块 I/O、FUSE/raw 写回排空分别记录，不混用吞吐。
- `benchmark-array-fuse.py` 仅在新目录启动自己拥有的 foreground FUSE，比较 Local 与 Array；禁用 raw/编码缓存，解压缓存容量与 read-workers 显式配置，逐文件 backend fsync 后卸载重挂并做完整 CRC32C 读回。每轮默认新 seed，并断言完整 raw 对象数与字节，防止跨轮去重冒充吞吐。关闭编码缓存传空字符串，不将 `none` 当作禁用标志；保留设备计数和 backend 字节，不操作设备。Array 用可重复的 `--array-member` 指定独立成员，`--array-id` 跨轮固定阵列身份，`--array-parallel` 记录扇出，`--array-temp` 显式指定 spool 盘；报告记录成员目录和 spool 路径，读前遍历成员文件驱逐页缓存。
- FUSE 基准在 fio 计时窗口外读取 `/proc`：用前后 mount 进程 user/system ticks 差记录 CPU 秒和 CPU 秒/GiB，用退出 fio 后的 VmHWM 记录该阶段 mount 进程自启动以来的 RSS 峰值；不混入 fio 进程。fio completion p99 只统计单次数据 I/O 的完成延迟，不作为 fsync 延迟；独立 profile 不进入对比轮次。
- `verify-writeback-recovery.py`、`verify-refill-recovery.py` 验证恢复和回填边界，不用吞吐指标替代数据校验。
- `verify-metadata-transfer.py` 用新隔离目录实际挂载 bbolt/Pebble，核对双向迁移、export/import、跨引擎备份恢复后的内容、inode、权限和目录。每次换原生库使用新 raw owner/cache；结束卸载自有挂载并保存 JSON/日志，不称作冷盘性能。
- 参数化二进制、数据集和工作目录，本机默认大文件工作区使用 `/data1`；在隔离目录保存命令、版本和结果。
- xfstests helper/runner 的 `--engine` 接受 bbolt、pebble、native，保持实际引擎及卷身份匹配；新增选择不代表已执行该引擎的上游套件。
- 明确数据归属，finally/退出处理只清理本脚本创建的进程、挂载、socket 和空闲设备；不得对已有卷自动 mkfs。
- fio 数据生成、write 返回、本地 fsync、backend 排空分别测量；读回校验必须从报告说明的缓存层实际发生。
- 临时文件、编译产物、profile 和大数据留在工作目录，仓库只保留工具及必要的小型报告。

验证：改动 Shell 用 `bash -n`，Python 做语法检查且不生成仓库内缓存；执行脚本前先阅读其挂载/设备操作，按受影响功能选择小规模验证。

- xfstests helper 的预挂载 flags 必须同步产品默认策略：当前 NOSUID/NODEV/NOATIME；runner 的 MOUNT_OPTIONS 必须完整记录 `-o dev,nosuid,noatime` 或 `-o nodev,nosuid,noatime`，使上游配置前置判断与实际策略一致。不能假设交给 `/dev/fd/N` 后 go-fuse 会重写已生效的内核 mount flags。设备用例的 dev 策略需另行显式配置和核验。

- 由脚本拥有进程/PID 的 FUSE 调用必须显式 --foreground，避免 -c 的默认 daemon 让脚本失去生命周期控制。
- 2026-11-22 `verify-array-legacy-writer.sh` 从固定 `94f72f7671cfc6cba5199770877f5dc461120419` 建隔离 worktree，把 `fs/backend/testdata/array_legacy_writer/main.go` 复制进去并用旧模块编译；helper 通过 `-ldflags -X main.buildRevision` 自报 revision，脚本同时核对 worktree HEAD 与二进制 SHA-256。随后以 `CPFS_LEGACY_ARRAY_WRITER`/`CPFS_LEGACY_ARRAY_REV` 运行 opt-in 负控。成功默认清理隔离 worktree，CPFS_LEGACY_KEEP=1 或失败时保留现场；不得使用 `bin/` 旧 artifact。

- verify-arrays.py 只在新目录运行 setup/new、daemon mount、raw/gzip 读写、按组容错丢成员、array repair 和 metadata rebuild；所有卸载后等待 writer 锁释放。所有成员共用本机 NVMe，结果仅验证功能，不能解释为多盘性能或物理拔盘测试。

- verify-history.py 在新卷真实挂载，比较历史开关，验证覆盖/truncate/rename/unlink、raw preimage 不可变、SIGKILL 与独立 cache 的 backup/rebuild；强杀前核对 PID 命令行属于本次配置，finally 卸载自有挂载。计时之外生成数据，报告记录 dedup 首轮/复用差异，不能当成 fio 或纯编码速度。

- verify-history.py --history-mode backend/journal/both 可比较两种历史模式；journal 功能用例先建立不可压缩 raw baseline 再覆盖，不能把 packed 对象的压缩比例误认为原始单次请求的 codec。不同 Write 确认边界单列，不冒充等价持久性倍数。

- history 报告记录 dirty 状态、构建 hash、分阶段 checkpoint、编码字节及 daemon 的堆/分配/GC；排空后、校验读回前采集 stats，避免把读回开销归入写入。重复轮次去重单列，长于日志容量的数据集用于检查持续反压。

- verify-history.py --workers 调整各配置统一的 CPU 并发；--data random 在计时前用固定种子生成同内容，核对不可压缩日志/raw 回退，不能套用可压缩数据的提升倍数。

- verify-history.py 还在独立 /timeline 子树做逐项 checkpoint、改写/改名/删除、按 RFC3339 时间预览与另存/原地恢复；从全新 compactfs cache 实挂载校验字节，并断言时间后新增路径和改名后路径保留。完成计时后才做这些功能步骤，不能将其耗时算作吞吐。

- verify-cluster.py 在新 /data1 目录启动1 Meta、3 Data、Gateway与2 FUSE客户端，核对跨客户端写/rename/稀疏/truncate、RF3缺节点拒绝确认与SIGKILL后重开。只停止本次持有PID和mount；保留日志/JSON，回环网络结果不称跨机吞吐。

- verify-cluster-ha.py 在新 /data1 目录启动双Meta、三Data、Gateway和自有FUSE；用校验归属PID的fencer隔离旧主，测试promotion、替换standby、Data gate更新、新客户端读写及新主重启。Gateway显式换upstream，现有客户端不自动迁移；回环计时不冒充跨机带宽。

- verify-gateway-cluster.py 在隔离HOME和/data1运行三网关/单成员Raft独立Auth与Meta/RF3/双FUSE，从生成配置读取物理ReplicaID核对发现；Data通过Meta owner网关的固定服务路径完成bootstrap，避免默认leader入口等待RF3形成启动循环。始终执行双FUSE重复文件写入，枚举三份Data payload数量/字节并断言不增长，删除首文件后另一文件完整读回；报告不含inventory/元数据库开销。Meta/Auth初次启动及重启后等待真实healthz/quorum以及所有Gateway当前generation/term的leader路由再执行新操作，报告保存各次观察；TCP监听或本机health就绪不代替入口路由收敛，未知修改不重放。另覆盖对等成员和实例TOML、跨入口direct/proxy、Auth故障拒绝/重启和网关重启；只回收Popen与自有mount，配置凭据留测试目录，不把回环读写称跨机吞吐。
- `verify-gateway-cluster.py --codec raw|gzip|zstd --compressible` 复用同一三网关/Auth/Meta/RF3/双 FUSE 拓扑，把 CPU codec 接到 Meta 的 `--codec`。默认仍为 raw 和不可压缩随机数据；compressible 生成每 1 MiB 唯一、含 64 KiB 重复前缀与 4 KiB seed 的确定性正文。runner 对 raw 断言每 Data payload 总字节不小于逻辑正文，对 gzip/zstd 断言各自低于逻辑正文，同时继续断言第二次相同正文不增加对象/字节、删除首文件后幸存正文完整读回。`verify-gateway-cluster_test.py` 只检查 payload 长度、确定性、chunk 唯一与压缩率，不启动产品；真实 codec/FUSE 结果必须另跑并绑定干净 source/binary/report SHA。

- verify-gateway-cluster.py --namespaces 复用相同自有进程/挂载清理，增加静态team-a/team-b及每空间两组AK/SK；真实FUSE断言同空间多AK共享、跨空间同路径/同inode隔离、reader拒绝修改、错误SK/空间声明在发布挂载前失败，并以同一Auth原状态及Meta原库重启后复核隔离。需要Go工具链，临时SDK probe仅构建在工作目录，以认证RPC核对各空间VolumeID持久且不同AK同空间一致；CGO_ENABLED=0/GOWORK=off、不改全局配置。报告只记namespace/volume ID、校验结果和自有路径，不输出SK，不覆盖历史验证文件。

- verify-gateway-cluster.py --accounts增加真实在线空间/AK管理、配额增长拒绝、轮换/禁用的全Data撤销ACK、重新启用、展示名变更持久化及管理员自轮换；--remote-host/--local-address让Data-3在SSH自有持久目录运行，bulk走真实HTTP，SSH仅生命周期控制。finally结束本次进程，远端stdin EOF监督器结束自己的子进程。计时仅功能负载，不称持续带宽基准。
- verify-crosshost-maintenance.py在四节点池上验证RF3故障修复、加权回迁、draining迁出及FUSE重挂校验。普通bytes与页对齐mmap保留相同backend确认边界，报告编码字节放大、实际TCP/tcp6连接归属、二进制hash及缓存条件；只管理本次资源，不为性能改宿主网络/内核设置。
- verify-weighted-cluster.py在本机/data1和SSH远端新/root目录部署3Meta/单成员独立Raft Auth/2GW/3Data及spare；仅GW监听NIC，Meta成员使用固定服务路由，私网服务只loopback。用真实SDK proxy读写、SIGKILL已核对归属的Meta主、远程Meta空盘quorum恢复、仅authority目录丢失而native/marker保留的恢复、Data故障后RF3修复及停机applied副本的只读placement检验；保存两GW自有PID的/proc TCP归属，SSH不隧道bulk。远端stdin EOF只终止自身子进程，os.read避免解释器退出buffer锁；结束只停本次Popen/核对PID，保留日志/数据，不修改宿主网络。等实际files health与GW角色/term收敛后再发起新操作，绝不把结果未知的write重试包装成通过。

- `verify-weighted-cluster.py --crosshost-multiwriter --yes` 是显式两物理主机 Multi-Writer 模式：在既有本机/SSH 双 Meta、双 Data、双 Gateway 与 Auth 上，把独立 `delayed-writer`/`append-client` 分别部署到两台主机并由各自 barrier 协调。覆盖同 inode 两个 1 MiB 窗口、16 条原子 append、远端精确 revoke 后 ESTALE、Meta leader SIGKILL 后 replacement `FenceAll` 与旧 writer 不发布，以及恢复后全部正文读回。报告绑定 source commit/clean worktree、产品/runner/helper SHA-256、两 host/boot、每进程 PID/starttime/PGID/UID、lease/fence/check、失败和按 PID+starttime 复核的清理终态；远端 helper 与 client credentials 逐主机复制并校验 SHA，不共享 barrier 文件系统或伪造远端字段。运行前拒绝活跃 cap1m，默认 proxy；不声称跨机 direct、物理网络分区或吞吐。未执行真实两机时只能引用 [运行说明](../docs/multiwriter-crosshost-validation.md) 的未执行状态。静态回归：`PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-weighted-cluster_test.py`，不启动 SSH/网络/产品进程。
- `verify-eventual-cluster.py` 在两个新建隔离目录运行 eventual Home、3 Data、远端 Gateway 和复制专用副本，要求产品二进制绑定干净 HEAD 并校验传输 hash。覆盖首次离线、已核对 PID/start_ticks/PGID 的副本 SIGKILL、同库重启追平、已ACK/prune后保留旧库改用空库的空闲自动快照重建、重开后的精确HMAC receipt与S+1续传、源无pending确认、精确持久 ACK/回收及正常停止后的完整原始 namespace KV 摘要（包括非 UTF8 xattr）；摘要排除明确列名的复制控制桶，包括快照 receipt 与 offer。SSH 只部署/管理自有进程，复制走真实 NIC Gateway 固定 follower 路由；记录 Home/Gateway/副本的 socket 归属和 loopback listener。mesh key 放私有 TOML；未知写入结果不重放，所有失败尝试保留，关闭先停 Home 再停 Data，SSH EOF 监督器仅回收自身子进程。此工具不挂 FUSE、不改设备/内核，不证明自动切主、断电恢复或跨机吞吐；真实 FUSE 另行验收。

- 白名单新增generic/423（27例范围）：全类型statx、20KiB普通文件及AF_UNIX；字符1:3/块7:123仅stat，184才写入自建null。helper/runner默认MS_NODEV，必须显式--allow-dev才移除此标志并传dev；报告记录requested flags及findmnt实际options并核验策略，不能改上游_notrun或判PASS。范围和脚本/helper源码SHA见docs/xfstests-device-scope-audit-20261112.json。

- `xfstests-mount.go --reuse` 仅重开 `volume.json` 身份完全匹配的自有卷；新建仍拒绝覆盖。`mount.lock` 跨外部卸载、go-fuse join 和 core.Close 持有，后继挂载有界等待上一代排空。外部 mountpoint 必须显式指定，禁止覆盖已有挂载；初次报告位置兼容旧 runner，复挂每代独立目录，完整 JSON 原子发布且拒绝替换历史报告。
- helper/runner 的 `--exclusive-metadata-cache` 默认 false，显式向本地无 staging/history 的 SDK 挂载传 `Options.ExclusiveMetadataCache`；与生产 CLI 默认启用的 `--kernel-metadata-cache` 是不同入口，不能用未传该参数的 helper 证明独占长 TTL 失效正确。策略写入 volume 身份、TEST/SCRATCH registry、run/attempt/ready/final 报告，resume 继承且拒绝改值，adapter 每代原样传递并核对 ready；runner 可用 `--no-exclusive-metadata-cache` 明确拒绝错误 resume。复挂 registry 接受 bbolt/Pebble/native，不能把原生引擎选择丢在 adapter。脚本 Go/Python 测试只验证参数、身份及生命周期，不冒充已跑真实 xfstests。
- `xfstests-mount-adapter.py` 只用作专属 mount namespace 可见的 mount.fuse，不安装宿主 helper。显式环境配置绑定当前 namespace，registry 核对 source/volume/target/engine/helper SHA，所有 argv 和 PID/start_ticks/PGID 分代保留。复挂进程继承 check PGID；runner 必须收集每代最终 helper-report，adapter 的 ready 成功不能替代正常关闭。mount 选项逐项传给 helper，实际 syscall flags 与内核 Statfs 核验；不支持的选项直接报 harness 错误，不能滤掉并冒充通过。接口与限制见[重挂工具](../docs/xfstests-remount-harness.md)。
- helper 预挂成功后的只读 Statfs flags 校验仅对 EINTR 最多尝试 8 次；其他错误立即返回，耗尽明确失败并按原生命周期卸载/join。每代 ready/最终报告保存 mount_statfs_attempts；不得扩大到重放 mount 或写入。注入式边界测试覆盖首次/重试成功、非 EINTR 及耗尽，不把单元测试称为已重跑实际失败用例。

- runner 单元/自有 dummy 进程回归：`PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-xfstests_test.py`，不运行上游/FUSE；真实全集必须另有资源审计、隔离及执行证据。

- `verify-xfstests.py --scratch` 仅显式启用每 attempt 的第二个新 SDK/FUSE 卷；用第二 source/metadata/backend/target，初始真实挂载→普通 umount→join/最终报告成功后才启动 check。namespace 可见 mount.fuse 必须为仓库 adapter；不创建块设备、不伪造 mkfs 或 NOTRUN。两卷所有代际报告分别留证、统一 owned process/整 attempt 子挂载核验；任何残留禁止删除和后继。scratch 模式绑定 run/resume，默认单卷不变；容量与全局资源隔离仍由编排方负责。

- `verify-gateway-cluster.py --append-client` 在原独立 Gateway/Auth/Meta/RF3/FUSE 进程之上启动两个单独的 Native/Afero writer；屏障只控制启动，不排序写入。回执 offset 和全部 payload 由其他 FUSE 端验证，强杀并同库重启 Meta 后读回。原始报告与生成凭据留隔离目录。主测试二进制及 `verify-append-client.go` 用纯 Go 构建。

- `verify-gateway-cluster.py --fuse-append` 由两个独立进程经两个真挂载写同一 inode；每轮仅同步开始，检查 O_APPEND 的 F_SETFL 切换、全部记录与字节、同卷重开。可用旧版作负控，失败不修改预期。NBD 无 append 测项。

- `verify-weighted-cluster.py --local-only` 使用三独立 Meta、两 Gateway、Auth、RF3 与替补 Data；为六个有向 Raft TCP 链路分别创建可断开现有连接的中继，客户端仍走 Gateway 的正常物理路由。先证旧 leader/全组不能确认读写，复联后证实未确认路径不存在，再做 Meta/Data 强杀与 WAL 丢失恢复。runner 还编译 `verify-delayed-writer.go`、`verify-renewed-writer.go` 和 `verify-writerlease-admin.go`：两个独立 writer 在首个真实 Data PUT 前写 marker 并被 SIGSTOP；一个经精确 admin revoke 后必须得到 stale commit，另一个跨多数分区和新 leader `FenceAll` 后不得发布旧窗口。重签 helper 在 unique 1 MiB `direct.prepare` 后经屏障调用 `direct.renew_object`，核对持久 epoch/fence/upload/attempt/三节点并只用新 STS 完成 RF3、publish，再在 publish 后 commit 前用普通 SDK 证明 mapping 仍是旧正文。恢复/清理前先 SIGCONT；旧 writer 的网络失败不能冒充 stale 证据。模拟丢盘只移动本次新目录的数据；主机网络、现有挂载和用户数据保持。

- `verify-weighted-cluster.py` 的同一 local-only 流程还会构建 `verify-open-handle.go`：一个独立 SDK 进程先完整读取远程 inode 并把 inode/Nlink/size/完整 SHA-256 原子发布到私有 0600 状态目录；另一客户端随后 rename 和 unlink 该路径。持有句柄必须在 Nlink 1→0 后仍读到同 inode 的完整正文，最后正常 close；runner 只把结构化状态写进 report，不输出凭据。`scripts/verify-open-handle_test.go` 只覆盖状态原子发布、0600、拒绝覆盖、临时文件清理和 marker 必须为普通文件；真实三 voter/RF3 运行尚待无重负载窗口，静态测试不能外推为原子 rename/delete 证据。

- `verify-gateway-cluster.py --window-client` 使用同一 Go helper 的 `window` 模式，两个独立 writer 在实际 HTTP Data PUT 前暂停，核对两边均有上传计划且另一挂载仍读到空洞；放行后核对两个窗口和 Meta 强杀重开后的完整内容。一次负控失败是并行能力对照，不代表旧版返回了错误内容。

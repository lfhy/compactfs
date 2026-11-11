# 追加写入的瓶颈定位

本轮先交付隔离重放工具和小规模功能验证。用户的原生盘业务压测仍在运行，**尚未执行正式吞吐对照，也没有据此确定线上主要瓶颈**。此前已落地的单 chunk 元数据更新与属性事务见[元数据优化报告](metadata-update-performance-20261111.md)；其微基准不能替代本次端到端测量。

## 本轮验证

[功能证据 JSON](storage-bottleneck-diagnosis-smoke-20261111.json)记录源码 SHA、二进制 SHA、原始报告路径及校验结果。五路径 × 两布局的十例全部通过，每例 payload 24 MiB，所有 dat/idx 完整校验；后台队列排空，自有挂载全部卸载。另验证两轮反转顺序、每轮 seed、同步批次 1/3、拒绝已有 output/非空 member、独立 CPU/block/mutex profile 解析，以及 race 构建下的真实 FUSE + Array 并发校验。

该小样本中，四种 core/FUSE 路径均为 aligned 提交 8 个对象、needle 提交 12 个对象并回读 2 次。backend 提交字节分别为 25,165,926B 与 25,166,358B，只有 432B 差异。它证明偏移确实改变提交/回读路径，不能据此判断存在显著字节放大或解释长时间停顿。证据摘要故意不收录这些短测的吞吐值。

## 重放范围

[profile-storage.go](../scripts/profile-storage.go) 用同一二进制测试以下路径：

| 模式 | 文件操作路径 | 存储 |
| --- | --- | --- |
| `native` | 普通 OS 文件 | 一个目录；直接调用时也可按文件分散到多个目录 |
| `core-local` | core SDK | 一个 Local |
| `core-array` | core SDK | 相同项目 Array RAID0 + 多个 Local |
| `fuse-local` | 普通 OS 文件 → 自有真实 FUSE 挂载 | 一个 Local |
| `fuse-array` | 普通 OS 文件 → 自有真实 FUSE 挂载 | 相同 Array RAID0 + 多个 Local |

core 使用 bbolt、raw、4 MiB chunk、32 写 worker、128 队列、backend 同步、512 MiB 解码缓存、32 读 worker、预读关闭；不启用 staging、编码缓存、历史或备份。这些固定条件写入报告，不代表覆盖所有产品配置。

每个 worker 顺序创建独立 dat/idx 对。dat 包含若干 payload 记录，idx 每条追加 17B；dat 每 N 条调用 Sync，最终不足一批也同步，文件末尾同步 idx 并释放两个句柄。`--files` 是总文件对数。数据与完整预期 XXH3-128 在计时前准备，计时后完整读回两个文件并校验长度和内容。随机缓冲按 worker 复用，每次写改变位置标记；只能用于当前 raw 存储路径，不能用于评价压缩率。

[diagnose-storage.py](../scripts/diagnose-storage.py) 将模式、布局、同步批次组成矩阵。各路径共享每轮 seed、payload 总量和并发；每例独立新 backend，轮间反转执行顺序。`matrix.json` 保存完整参数、二进制 SHA、case 日志/原始报告位置和指标摘要。失败即停止，失败样本不标记完成。

## 与实际应用的对应及差异

只读代码与已有计数显示：应用前端有两路文件写入，单次 4 MiB；应用自身 FUSE 收到的写请求为 1 MiB。客户端本地缓存约按 64 MiB DAT 与 2 KiB 范围索引追加，约 2 GiB 组提交，包含短批次。这一层不能等同服务端写入粒度。

服务端当前 Lite 路径的目标卷容量为 64 MiB，单条 payload 上限 16 MiB，预留空间通常使一个卷容纳三条完整大记录。当前 V3、仅 LastModified 等条件下，完整大记录额外占 40B，默认 idx 记录占 17B。工具的 `needle` 布局采用 8B 初始偏移和每条 40B 偏移增量，观察偏离 4 MiB chunk 的影响；**这些字节不是实际业务记录编码**。

两种布局必须保持记录数一致。16 MiB payload 的三记录对照使用 aligned 容量 48 MiB、needle 容量 64 MiB；needle 若也设置 48 MiB，只容纳两条记录，会改变总数据量。runner 自动设置容量，并检查实际记录数。

以下差异仍需单独验证：

- 实际 Needle.Append 一次 WriteAt 整条记录；工具将 payload 拆成最多 1 MiB，再单独写偏移字节。core/native 对照用于隔离相同调用序列，并非复现业务 syscall。
- 业务 `lite-fsync=false` 仍在异步 volume 批次确认前同步 dat，但实际每批记录数尚未测得。`--sync-batches=1,2,3` 是敏感性对照。`volumeGate` 是共享维护门禁，不能据此推断每次一条或全部写入串行。
- 工具最终强制 idx.Sync 并关闭文件，真实 volume rollover 不立即关闭；native 用 fsync，真实业务 dat 用 fdatasync。这里对齐最终文件/命名确认，不宣称确认频率完全相同。
- 工具独立 worker 没有复现两路前端产生的多路上传、共享 volume 队列、客户端缓存、网络、分配扫描或业务锁。

因此工具可定位 CPFS 内部开销，不能直接解释此前业务的约 80 MiB/s。业务验证需要在同一应用版本、相同缓存与同步设置下另做完整 A/B。

## 运行

构建独立工具，不安装或重启现有服务：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/profile-storage scripts/profile-storage.go
```

默认矩阵仅为功能 smoke：五种路径 × 两种布局，每例两对文件、每对三条 4 MiB payload，即每例 24 MiB：

```bash
python3 scripts/diagnose-storage.py --binary bin/profile-storage --root /data1
```

未提供成员盘时，五个成员目录都在新建工作区中，验证功能，不能声称五盘性能。真实成员使用可重复的 `--member-parent`。工具只创建这些父目录下的全新子目录，不复用现有对象，spool 默认在新工作区。所有数据、日志和挂载路径保留，不自动删除证据。

待现有业务压测结束且主机负载可控后，可扩大数据集并保持相同布局、确认边界；以下是正式测量的起点，**本轮没有执行**：

```bash
python3 scripts/diagnose-storage.py \
  --binary bin/profile-storage --root /data1 \
  --member-parent /srv/compactfs-xfs/disk0 \
  --member-parent /srv/compactfs-xfs/disk1 \
  --member-parent /srv/compactfs-xfs/disk2 \
  --member-parent /srv/compactfs-xfs/disk3 \
  --member-parent /srv/compactfs-xfs/disk4 \
  --batch-mib 16 --records 3 --files 128 --workers 2 \
  --sync-batches 1,2,3 --rounds 3 --label controlled-measurement
```

此例每 case payload 6 GiB，完整矩阵有 90 个 case，数据会保留；应根据空间与持续时间调整，不把默认 smoke 当正式测量。Local/native 使用第一个成员盘；Array 使用全部成员盘。这能对照增加 Array 的总效果，不能直接换算单盘驱动成本。

profile 用单独命令；`--profile` 在未插桩测量和校验后，使用另一套新数据再重放一次。profile 耗时不进入前一轮吞吐：

```bash
bin/profile-storage --mode core-local --output /data1/cpfs-profile-new-case \
  --files 8 --workers 2 --file-mib 64 --batch-mib 16 \
  --file-header 8 --record-overhead 40 --sync-batches 2 --profile
go tool pprof -top bin/profile-storage /data1/cpfs-profile-new-case/profile/cpu.pprof
go tool pprof -top bin/profile-storage /data1/cpfs-profile-new-case/profile/block.pprof
```

output 必须不存在，member/spool 必须全新或为空。FUSE 挂载只归该工具所有，退出按 Unmount、Wait、core.Close 的顺序清理；runner 中断时通知并等待自有子进程退出。无需访问 `/cpfs`，不改设备、驱动或全局缓存。异常卸载失败会使报告失败，保留日志供排查。

## 如何归因

| 对照/指标 | 能检验的问题 | 解释限制 |
| --- | --- | --- |
| native / core-local | core、chunk、不可变对象持久提交与元数据的总增量 | 两者磁盘布局与提交策略不同 |
| core-local / core-array | Array spool、记录提交与多盘分布的总效果 | RAID0 按对象分布，单对象不会同时用满五盘 |
| core / 对应 FUSE | 协议、内核缓存与调用拆分的总效果 | 不能将差值全部称为上下文切换 |
| aligned / needle | 错位是否增加 chunk 提交与旧 chunk 回读 | 次数增加不等于显著字节放大，须看实际计数 |
| dat.sync、idx.sync 分位数与同步批次 | 确认延迟、批处理敏感性 | 批次不能冒充业务真实分布 |
| backend put/get 字节、操作数，设备 diskstats | 对象提交和回读放大、磁盘流量 | core backend 字节不包含 Array 内部 record/spool；diskstats 包含全机其他负载 |
| CPU、block、mutex profile | CPU 热点、调用阻塞与锁竞争 | block 时间和各 worker 调用耗时会重叠，不能相加成 wall 占比 |

`benchmark.wall_seconds` 包含创建、写入、显式 dat/idx Sync、关闭及 native 最终目录同步；生成随机数据、预期哈希、快照、校验和最终 core 关闭均在计时外。计时结束检查后台队列清空且无提交错误。核心适配器显式同步后调用 File.Release，避免 SDK File.Close 额外同步；FUSE/native 使用普通文件关闭。native 最终同步本轮文件所在目录，隔离目录本身的创建在计时外，尚无掉电恢复验证。

主要吞吐看 runner 的 `wall_payload_mib_s`；原始 `wall_user_mib_s` 还包含模拟 framing 和 idx 字节。各操作报告 count、p50/p95/p99/max 与样本；调用时间跨 worker 重叠。core 显式 File.Sync 不增加 Handle.Fsync 的诊断计数，Sync 次数应取 latency，而不是跨模式比较 `fsync_operations`。

进程 CPU、分配和 profile 包含重放调用方及同进程 FUSE daemon，不是 daemon 独占 CPU。pprof stage 标签只包围调用方，已有后台 worker 不自动继承。快照按前后差计算；MaxRSS 是进程生命周期高水位。校验使用同一实例的暖缓存读取，不是冷读、重挂恢复或持续读吞吐测试。

只有正式对照与 profile 一致指向某段路径后，才决定下一项产品优化。候选包括 Array spool 往返、不可变对象提交频率、非对齐尾块更新、元数据持久化与锁等待；不通过跳过哈希或降低同步边界换取数字。

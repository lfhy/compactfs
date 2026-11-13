# 当前版本的热元数据与 XFS 对照

2026-11-13 在现有机器完成六项、三轮、36 个真实挂载样本。**目标仍未达成**：名字遍历超过本轮 XFS，热点 stat 为 XFS 的约 92.6%/93.4%，十万文件宽集 stat 为 89.6%/91.8%，遍历并读取 Info 为 95.7%。[配对 JSON](metadata-warm-read-validation-20261113.json)保留逐行结果、全部配对和外部原始证据的 SHA-256。

## 测量条件

- 产品取干净 `194c79147f2994446171f59e930952f01e636ad8`，SHA-256 为 `1f09b31fbd719eea590575c3217c9314656d6480f7d3ab2d9d2b6a1d5fa7504b`。本轮先提交工具修改 `78abb4f`，产品源码没有变化；本轮不包含外部子树维护候选。
- 产品与 helper 均为 Go 1.26.0、`CGO_ENABLED=0`、`GOWORK=off`、trimpath 默认实验构建。CPU 亲和 0–7、`GOMAXPROCS=8`；亲和不代表独占 CPU。仅 helper 设置 `GODEBUG=asyncpreemptoff=1`，双方一致，daemon 未设置。
- 原生 XFS 与 FUSE 卷均在 `/data1`，同一 `/dev/nvme3n1`；Linux 为 `6.12.0-211.73.1.el10_2.x86_64`。XFS 实际选项为 `rw,relatime,attr2,inode64,logbufs=8,logbsize=32k,noquota`。没有更换机器、全机清缓存或操作块设备。
- FUSE 使用 native 元数据、raw/4 MiB、local worker、4 写 worker、4 读 worker、32 MiB 读缓存、write queue 32、backend sync；无 staging/history/backup，cached/write-through、默认 PLUS、独占内核元数据缓存一小时。这里要求本地挂载是唯一修改入口，不覆盖远端或多 writer 的缓存一致性。
- 每个系统、每轮新建同形的 100,000 个空普通文件，模式 0644、Nlink=1、相同 UID/GID；热点查询仅选同一宽目录中的前 1,024 个名字。双方路径分量深度及字节长度相同，stat 在每个并发度下使用同一固定随机序列。
- 每窗计时前完整校验十万项，再完整遍历并读取 Info 预热，固定暂停 0 秒；计时后再次校验。成员、inode、类型、权限、大小、链接数、UID/GID、三种纳秒时间的 digest 仅在同一数据集前后及重挂代际比较。FUSE 重挂变化的 `st_dev` 不进 digest，不要求两个系统的 inode/时间相同。
- 三轮系统顺序为 native/XFS、XFS/native、native/XFS，工作负载顺序轮转；这不是完全平衡的顺序设计。每个 API 窗口均超过三秒，最短为 3.349688047 秒。目录同步、预热、完整字段校验与重开均在 API 时钟外。

## 工具与固定次数

[维护的 helper](../scripts/benchmark-metadata.go)在 stat/lookup 计时前生成路径集，按 worker 汇总计数；本轮 `-latency=false` 关闭逐项时钟和延迟数组。API 时钟仍含 worker 启停、LCG 索引、Go 分配和系统调用。随机 stat 是有放回抽样，不能充当逐文件首次访问或全量预热。

目录使用 `-repeats` 在一个窗口重复完整 open→遍历→close；每一 pass 重建位图，校验全部名称、唯一性和数量。Names/Info 都串行，分页大小 256；Info 逐项调用 `DirEntry.Info`。这些检查计入双方的 API 时间，完整属性字段另由计时外校验器核对。`first_batch_ns` 只表示第一批 ReadDir 返回耗时，本轮不据此比较首次 PLUS 或冷访问。

一次 12 窗校准使用 stat P1 4M/P16 16M、Names 256 pass、Info 32 pass。四个 P16 窗口不足三秒，全部保留；按预定公式只计算一次共同次数，未重跑校准或补挑正式样本。正式双方三轮均使用：

| 工作负载 | 每窗次数 |
|---|---:|
| 热点 stat P1 | 4,000,000 |
| 热点 stat P16 | 35,466,240 |
| 宽集 stat P1 | 4,000,000 |
| 宽集 stat P16 | 29,265,920 |
| Names | 256 × 100,000 项 |
| Info | 32 × 100,000 项 |

新 helper 移除了旧工具计时内的路径拼接及共享计数争用。因此，下面的绝对吞吐不能直接与旧 b14/helper 表格相减，不能把工具变更写成产品提速。

## 三轮结果

吞吐为操作或目录项/秒。两侧吞吐列分别取组中位数；最后一列先算同轮 native/XFS，再取三个配对的中位数，括号是实际三个配对的范围，不是置信区间。

| 工作负载 | native FUSE | XFS | native/XFS 配对中位数（范围） |
|---|---:|---:|---:|
| 热点 stat P1 | 1,104,018 | 1,190,509 | 92.60%（92.45–93.66%） |
| 热点 stat P16 | 6,727,359 | 7,205,960 | 93.36%（91.66–94.35%） |
| 宽集 stat P1 | 803,704 | 891,572 | 89.62%（89.15–90.80%） |
| 宽集 stat P16 | 5,440,859 | 5,928,924 | 91.77%（89.93–92.24%） |
| Names | 7,083,631 | 6,073,750 | 116.60%（116.49–116.94%） |
| Info | 721,007 | 755,276 | 95.69%（95.46–95.71%） |

正式共完成 436,392,960 次 stat、153,600,000 项 Names、19,200,000 项 Info，零错误、零短窗口。三轮配对不足以证明统计显著性或所有业务场景的表现。

十二个 native stat 窗口的六种协议计数增量全部为零。Names 每窗只有 256 次 OPENDIR，Info 每窗只有 32 次 OPENDIR；均没有独立 LOOKUP/GETATTR 或 READDIR/PLUS。计数来自 API 邻接的诊断快照，独立协议请求和 OPENDIR 内部属性查询有不同口径。

这证明本轮 stat 命中内核缓存，没有进入 Meta 查询路径。剩余 stat 差距发生在应用与内核命中路径，具体函数的 CPU/等待占比仍需另做定位；本轮没有 profile，不能将差距归因某一内核函数或数据库锁。Names 已超过 XFS，不能据此宣称属性查询、首次读取或命名修改全部达标。

## 校验、资源与边界

每轮 native 经 seed、全新测量 daemon、全新最终校验 daemon 三代：共九次普通 umount、stock Wait 与进程 wait=0，三次不 reseed 的完整字段重开校验。这里没有独立观察 ServeDone，也没有模拟断电。XFS 三个自有数据集经过目录 fsync、完整校验和新 helper 验证，没有卸载或重挂宿主 XFS。

正式 174 对 helper 日志、786 项绑定与两项生产文件哈希由 root 和独立审计核对；当前自有 session、PID、socket、mount 均清空，生产二进制、配置与 `/cpfs` mountinfo 未变。校准另有三代 native、58 对日志及独立终值检查，不混入正式分母。

工具普通与 race 各 13 个叶子测试通过、无跳过/失败，vet 通过；字段校验器另有 11 项小型真实目录正负例。它们验证工具行为，本轮没有重新执行完整 xfstests。当前已知的创建、rename、chmod、unlink 差距仍需分别优化，首次宽集/首次 PLUS 的匹配缓存对照也尚未补齐。

原始证据根为 `/data1/compactfs-warm-read-f08xn27l`。配对 JSON 绑定计划、工具与 ELF、校准、36 个正式样本、完整日志索引、root 复算与独立审计；新报告不修改历史基准。

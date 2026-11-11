# 技术选型

这里记录当前实现及其取舍，版本来自 [go.mod](../go.mod)，变更依赖时同步维护。
端到端性能取决于数据、同步边界和缓存，具体数字引用 `docs/` 原始报告。

## 运行时、协议与配置

| 选择 | 当前版本/实现 | 原因与边界 |
| --- | --- | --- |
| Go | `go 1.25` | 公开包复用、单进程/独立 worker；产品保持 CGO_ENABLED=0 |
| FUSE | `github.com/hanwen/go-fuse/v2 v2.12.1` | 纯 Go 协议适配、并发 direct I/O 和 Linux splice；只留在导出/组装层 |
| NBD | `export/blk` 自实现 | Unix/TCP、多连接、FLUSH/FUA/TRIM/WRITE_ZEROES；Linux ioctl 挂接，无 nbd-client 依赖 |
| 应用内文件系统 | `github.com/spf13/afero v1.9.5`，`export/afero` 自有适配 | 直接依赖保持既有版本，复用 core；Fs/File 兼容及 NewIOFS 桥接，不需要挂载 |
| 配置与参数 | `github.com/lfhy/flag v1.1.3` | 顶级 conf 统一 TOML/CLI 原语，各命令包复用；原生 ConfigFiles 提供服务分层配置，默认 ~/.compactfs/config.toml |
| 系统接口 | `golang.org/x/sys v0.30.0`、标准库 | Linux mmap、FD 传递与设备接口；平台差异通过 build constraints 隔离 |
| worker 通信 | 标准库 HTTP over Unix socket，协议版本 1 | 常驻进程、能力协商和有界二进制 body；Linux 可选 SCM_RIGHTS FD 输入/输出 |
| 运行诊断 | `fs/stat`，标准库 HTTP/pprof over Unix socket | 显式借用 core 的统计、日志与同步；保留0600 socket和原定位算法，服务关闭后join请求才释放引擎 |

worker 是可单独替换的算法进程。进程并发与 GOMAXPROCS 可以独立配置；文件系统不需要
为算法单流调整整个 daemon 的调度。HTTP 编解码 body 与可选 FD 能力由协议协商，
不能把局部 mmap/splice 优化描述成所有路径端到端零复制。

## 编码、解码与 FPGA

| 算法/能力 | 实现来源 | 选型说明 |
| --- | --- | --- |
| raw/none | 自有 encoder/decoder | 保存原始内容，用于无压缩与压缩收益不足回退 |
| CPU gzip 编码 | Go 标准库 compress/gzip | 标准 gzip 输出；状态池有界，默认命令级别 1 |
| gzip 解码 | 自有固定 Huffman 快速路径；`github.com/klauspost/compress v1.20.1` 通用解码 | 固定/stored 完整块可走快速路径；动态/混合/大块等走通用路径，保留标准格式兼容 |
| LZ4 | `github.com/pierrec/lz4/v4 v4.1.22` | 纯 Go、带校验独立块帧，偏重低 CPU 开销 |
| Zstd | `github.com/klauspost/compress v1.20.1` | 纯 Go 标准帧，可通过 level 在吞吐与比例间选择 |
| MinLZ | `github.com/minio/minlz v1.2.3` | 带校验独立流，状态池有界，可与其他算法对照 |
| FPGA 基础 SDK | `github.com/lfhy/fpga-gzip v0.0.2` | XDMA 用户态事务和适配；失败按策略回退对应 CPU 算法 |
| FPGA 多算法 | `fpga_multialgo` tag + 本地扩展 SDK | 必须匹配镜像/协议/核能力，用临时 modfile 验证，不改全局依赖 |
| 可压缩性预测 | 自有 predictor，默认 deflate 取样 | 默认 128 KiB 样本、0.94 比率阈值；逐 chunk 判断，跳过时保留原字节 |

gzip 固定码快速解码完整验证成员、ISIZE 与 CRC 后才输出；单次快速输出上限 16 MiB，
四个空闲输出槽最多保留 64 MiB。FPGA gzip 当前负责编码，解码仍由 CPU 完成。
实现与测量见[gzip 解码报告](../docs/gzip-decode-20261102.md)。

## 内容寻址、元数据与对象

| 选择 | 当前实现 | 取舍与约束 |
| --- | --- | --- |
| 内容哈希 | `github.com/zeebo/xxh3 v1.1.0` 的 XXH3-128 | 高吞吐非密码学哈希，32 字符小写十六进制，针对原始内容计算 |
| 分块 | raw 窗口默认 FUSE 4 MiB、blk 64 KiB；backend 可选 fixed/FastCDC | CDC 使用跳过 min、归一化 Gear 切分，默认 min/avg/max 约窗口的 1/32、1/8、1/2；边界限定窗口，保持随机写放大有界 |
| 卷格式 | `fs/format` v2 二进制标记，metadata schema v3、codec registry v2，元数据事务校验和原子发布 | 固定 raw 窗口、chunking/CDC 参数、哈希、格式与 codec 注册表版本；实际压缩格式逐 chunk 记录，未知值显式拒绝 |
| 对象键 | chunks/xxh3-128/ab/cd/hash | 分片目录，raw/压缩共用原始内容标识，Ref.Codec 记录实际表示 |
| 引用校验 | chunk.ValidateHash + codec/manifest 校验 | 元数据历史直接校验 digest，普通叶子不构造路径/叶子副本；CDC 完整校验，格式与校验和不变 |
| 元数据 | 自有 Engine + bbolt/Pebble（auto 新库默认 bbolt） | 实时键空间直接落在事务型 B+tree；inode、目录和 chunk 引用保持独立记录，不重写 JSON manifest；旧 `metadata.log` 不自动迁移 |
| 元数据写入 | 容量 512 的异步队列、单 writer、100 µs 收集窗口、每事务最多 256 条 | 命名空间在队列接收后发布，合并小事务避免每个 FUSE 操作承担一次 B+tree 提交 |
| 默认元数据同步 | SyncInterval，50 ms；显式 Sync/文件 fsync 建立确认边界 | 队列尾部屏障等待此前事务再执行 `db.Sync`；`NoFreelistSync` 避免每次提交复制增长的 freelist，异步写失败毒化引擎 |
| backend | 自有 Backend，Local/Memory/Afero/S3/Array/SPDK/Prefix | Afero 复用现有 v1.9.5 依赖，要求原子 Rename/Sync 与单实例写入；CLI 默认 Local，可选择 S3，支持条件 PUT、校验与分页，无远程元数据协调 |
| S3 SDK | AWS SDK Go v2：core v1.47.5、config v1.33.13、credentials v1.20.13、s3 v1.114.6；smithy-go v1.28.7 | 显式 AK/SK/token 或默认凭据链、SigV4、自定义 endpoint、S3 URI 与 auto/path/virtual 寻址；显式 Content-MD5 避免依赖可选 checksum trailer，单 PUT 上限 5 GiB，非 seek 输入落临时文件而非整对象内存 |
| 文件对象发布 | 原子发布 + 可选 FileImporter/ImmutablePutter | 同盘硬链接复用不可变 inode，跨盘/不支持时流式回退；共享源不可再修改 |

[SPDK 后端](../docs/spdk-backend.md)由纯 Go Unix socket 客户端和独立原生服务组成；后者直接访问 NVMe，不是 Go 模块或 cgo 运行依赖。连接池有界，构造和每条新连接核对持久存储身份。原生服务的构建、提交和回收边界见[native/spdk](../native/spdk/README.md)。[2026-11-05 实验](../docs/spdk-20261105.md)保留当时文件 AIO/XFS/内核 NVMe 的结果，不能替代当前原生对象或 FUSE 测量。

Go SPDK 上传将请求头/key 合并，使用 1 MiB+4 B 的池缓冲将帧前缀和正文一同发送；1 MiB 是原 CSP1 上限，wire/完整 CRC/输入错误与确认边界不变。缓冲归调用独占直至返回，固定上传缓冲比旧 256 KiB 大，具体吞吐和内存成本需实测。

Array 的 SPDK 叶与 Local/S3/Memory 使用相同对象 RAID/EC 实现。五个单盘 SPDK 服务与五个 Local 成员的同层对照保留 SHA-256、spool 和提交记录成本；SPDK 叶另含 Unix socket/CRC32C/原生日志确认，CPU、hugepage 与持久边界需单独记录。[同 Array 实测](../docs/spdk-array-raid0-performance-20261111.md)保留三轮数据与这些资源范围，不把原生服务自身的多盘散列混为同一 RAID0 实现，也不将性能差值直接归给驱动。

后续[原生服务优化实测](../docs/spdk-array-optimization-20261111.md)固定 Go/Array 和五个 store UUID，仅替换原生二进制做三轮交错 A/B；分开单步探索、独立 profile、正式结果及历史 Local 参照，完整校验与持久确认不因优化削减。

原生 SPDK GET 在已提交 extent 的 DATA 区域一次有界读取帧头和 payload，窗口上限 1 MiB+4 KiB，小对象缩小、空对象不请求缓冲；短且不均匀的合法帧仍逐帧按 len 推进并校验所有头/数据/全文 CRC。socket worker 懒分配并复用 GET DMA 工作区，退出释放后才报告 worker 完成。每盘 writer 独占两个固定写槽，BEGIN 同步后 DATA 轮换异步提交，槽与 completion request 等完成后才复用；有效上传直接接收到可用 DMA 槽，按 wire 剩余和槽空间分段并计算本次 CRC，拒绝或故障仍用有界 scratch 排空剩余流。提交或失败都先 drain 全部 DATA，保持原 flush/COMMIT/anchor 确认边界，I/O 错误不被后续坏 CRC 覆盖。所有 worker 退出后才释放写槽和 bdev。不按对象大小分配整对象，恢复与格式化仍独立拥有缓冲；两个 bdev 请求不等于两个物理 NVMe 命令，移除中间复制也不保证固定 socket 系统调用数。wire 和 v1 格式不变，不能省略完整性检查或读入 COMMIT/后续对象。

直接 NVMe 打开时明确无 volatile write cache 的设备可在 worker 本地完成空 flush；先完成全部前序 I/O，不增加无效 reactor 等待。有缓存 NVMe 仍用 passthru FLUSH，其他 bdev 仍沿原路径；打开期间能力固定，设备事件使服务退出重开，不将中间 RAID 的标志外推为物理盘能力。

原生首个 DATA 的帧 CRC 与该边界的全文 rolling CRC 相同，PUT 复用已计算前缀；GET 先重新计算并验证首帧 CRC，再作为全文初值。后续帧与最终全文/trailer 校验保留，不信任未核验的落盘 CRC；wire 与卷格式不变。

单机Local/S3后端没有全局对象GC；集群Data提供需显式启用的有界GC，根包含全部空间当前/历史/备份与有效上传计划。元数据事务、raw clean淘汰和释放引用仍是不同机制。
活动元数据位于本地；CLI 默认启动、每 5 分钟和正常关闭时生成一致 bbolt 快照到 backend，每卷保留 7 份。快照中的 staged 数据上传后才发布，SHA-256 标识快照；显式 compact 回收空闲页，rebuild 校验备份和对象存在性后原子恢复。库用户用 MetadataBackup 显式开启；local fsync 不等待备份。

## 缓存和队列

RAID/EC 位于编码对象 backend 层，使用 `klauspost/reedsolomon v1.12.4`，无需 cgo。
对象条带与组内镜像/校验复用同一 Backend，superblock 固定布局；SHA-256 校验分片、提交记录及重建全文。

Array 的私有 spool 用共享池中固定 1 MiB CopyBuffer 逐段复制和计算原 SHA-256，输入只消费一次，错误删除与 Get Close 所有权不变；并发复制各自独占缓冲，不按对象大小驻留。可重读输入的双 SHA 方案未启用。
临时文件承接大对象，有界 stripe 不随备份体积增长；只有所有选定成员持久化成功才确认写入。详见 [backend 指导](../fs/backend/README.md)。

- 公共存储配置使用 fs/option.Config 与有类型的 With*，在 core.New 统一应用；Afero/FUSE/blk 和 CLI 复用，协议参数留在导出层，不新增转发包；运行时资源上限由组装方quiesce后调用core的显式SetResourceLimits调整，卷格式仍固定。
- raw NVMe writer 与后台压缩分阶段运行，默认 cache 数据预算的 80% 给 raw，20% 给编码对象缓存；脏数据 pin 到元数据确认后才解除。
- 解码 RAM 缓存默认 128 MiB、4 并发加载、4 块预取，支持关闭；回填 raw SSD 是可跳过的低优先级工作。
- Afero backend 可通过 AferoOptions 注入 fs/cache 或设置 CacheRoot/CacheBytes；复用有界磁盘缓存与完整流式发布，不使用无容量约束的 afero CacheOnReadFs。默认关闭，实例间不复用热对象；应用内 afero 导出继续由 core.Config 组装三类缓存。
- 进程内任务使用标准库有界池，后台上传保存磁盘任务描述并重试；不使用每次请求 fork 或无限输入缓冲。
- 复用原始缓冲、分片目录 FD 与合并目录同步降低分配和系统调用，但维持稀疏补零、目录持久化和取消语义。
- 同盘 hardlink 使 cache/backend 的逻辑用量与真实物理占用不同；quota 按文件逻辑长度限额。

验证使用 Go 测试/vet、必要的 race/fuzz，以及隔离工作目录下的 fio、mdtest 和完整读回。
race 使用 cgo 只是测试工具要求；产品及正式构建继续保持无 cgo。

目录索引为 dentries(parent inode + name → inode)，和 inode 同事务更新。bbolt Range 直接 Seek；每页先通过无 fsync 的 Barrier 追平异步写队列，闲置库跳过空事务。FUSE 使用目录 fh 和有界 READDIRPLUS 回复，Lookup 继续由上游登记，Afero 有限数量枚举同样分页；每句柄默认 256、最多 4096 条。跨页不持有长期数据库快照，远处 cookie seek 可有界重扫。

实验 `fs/meta/pebble` 固定 `github.com/cockroachdb/pebble/v2 v2.1.7`：紧凑 I/D、只用 block cache、MemTable、Bloom、WAL/WriteBatch/Snapshot；默认每次修改同步 WAL，NoSync 另行显式选择。原型不承担现有 chunk 与备份契约。FreeCache v1.2.7、Ristretto/v2 v2.4.2 只在临时 modfile 的静态读取基准中比较，没有加入产品依赖或可变元数据缓存；[数据与边界](../docs/metadata-pebble.md)。

生产 bucket 引擎新增 `meta.PebbleEngine`，沿用 Namespace/chunk schema，与 bbolt 实现相同 Engine 合约；默认 128 MiB block cache、16 MiB MemTable、50 ms WAL 同步间隔。公共交换镜像采用二进制 bbolt 容器，保留全部 bucket；可导入两种引擎。当前 RAM Namespace 仍存在，区别于之前的独立 Pebble Store。

CLI `--metadata-engine`/`--metadata-cache-bytes` 对应 storage/block.storage 的 metadata_engine/metadata_cache_bytes；meta.Open 自动识别文件/目录，拒绝类型错配。metadata export/import/migrate 与 backup/rebuild 共用二进制镜像，不转 JSON，不复制 backend 对象；恢复原子交换且保留旧 native 库，Linux 之外目录安装暂不支持。

- 新卷引导使用现有 lfhy/flag 和 go-toml/v2 序列化，无 TUI/cgo 依赖；配置先同步临时文件、硬链接 NOREPLACE 发布并同步目录。daemon 使用 os/exec re-exec + Unix Setsid，专用 FD 做就绪握手；父进程不打开元数据库。Makefile 安装 cpfs 相对链接，未修改全局 Go 配置。

文件历史使用现有 bbolt/Pebble bucket 扩展与 SHA-256 二进制记录，复用内容寻址 chunk；无新数据库或缓存依赖。保留限制针对记录数/年龄/序列化记录字节，本地backend的历史清理不直接回收物理对象；集群GC将保留的历史引用计入根。

历史选项当前采用逐操作同步 backend 的可靠模式，完整 manifest 记录成本随文件 chunk 数增长；不引入 raw 历史 pin/uploader。默认关闭时保留现有吞吐；开启的小写开销须单独测量，不能套用异步 NVMe fio 指标。

历史 CLI/TOML 继续采用 lfhy/flag；无新增依赖或后台服务。显式维护命令不启动 FPGA，只按各 chunk 的 codec 读取，列表无需后端网络。
## 有界历史日志原语

`fs/cache/writer/journal.go` 使用纯 Go 文件 I/O、CRC32C 和随机 epoch 实现有界追加文件，复用 raw cache 的元数据 owner/flock。Append 与 fsync 分离，调用方预留容量后才能改变内存；消费结果和 epoch 提交成功后才能 Reset。重开拒绝完整记录损坏，仅截断不完整尾帧。core 显式 journal 模式使用它，默认 backend 逐次确认仍保持。

历史记录 CPFSHV02 可表示不可变 base + packed-object 范围增量，按序回放，备份校验两类引用。core 恢复先物化受影响窗口再原子发布新 inode；metadata 的 epoch 和版本同事务提交，消费重试幂等。backend 模式保留严格写历史，journal 模式逐次追加，fsync 本地确认、checkpoint 后远端确认。

本地历史日志使用既有 `github.com/minio/minlz` 的 SuperFast block，raw 可关闭，不与 backend minlz stream/chunk 格式混用。记录自带类型，CRC 覆盖已存内容，先验证 decoded length 和原文预算；复用编码/解码缓冲。原文/物理预算及 stat.history 同时保留，压缩不是放大队列的理由。

## 集群开发协议

`github.com/coder/websocket v1.8.14` 提供握手、帧和取消，cluster 以有界 JSON 和 HMAC-SHA256 认证控制消息；bulk 使用已有 XXH3-128。标准 net/http 提供明文 HTTP stream、签名 HEAD 预探测，Nginx 可在入口终止 TLS。Data 利用 Local FileImporter 避免第二次完整写入，持久确认仍包含 RF3 实体/descriptor 和元数据。

独立 `utils/raft` 复用 bbolt/XXH3，实现持久 term/vote/commit、PreVote、冲突尾部修正、严格加权多数、当前 term 提交与新 quorum 读屏障。`fs/cluster/authority` 负责应用 WAL 和 native 水位门禁，具体 meta.Engine 适配由 `fs/replica` 拥有。权重直接影响票份额，priority只控制等待；不是标准单票库外包一层角色判断。native edits与应用marker同事务持久，Raft noop不消耗应用seq。一次性离线投票材料启动前持久消费，丢盘节点必须排除自身取得存活多数证据并追齐才能投票。当前保留全日志，不支持在线票权变更或日志压缩，见[共识说明](../docs/weighted-raft.md)。`fs/cluster/backup` 独立保存协调镜像，备份不替代共识。压缩仍复用codec/worker并可CPU回退。

独立Auth采用已认证Meta到Auth的WebSocket小型RPC，代数状态以独占bbolt保存；角色AK/SK和精确STS继续复用cluster。对等网关以有界HTTP反熵交换成员/服务，不实现Raft；HTTP/WS使用原net/http转发，管理共享key可选、默认可信内网。服务全局、公共、端口实例和显式配置正式使用lfhy/flag v1.1.3的原生ConfigFiles合并，CLI保持最高优先级；表递归合并、数组整体替换，不再维护应用内旧版兼容层或依赖本地replace。

元数据复制适配由fs/replica连接meta.Engine与应用Authority，meta保留同wire的确定批次/原子Apply/marker；本地core不传递依赖共识。空间名称/opaque ID由fs/namespace直接共享。

多用户沿用现有二域WAL：meta.Scope以长度前缀编码bucket，placement.Scope以逻辑key不可出现的NUL前缀编码物理key；view共用数据库、锁、提交器，Close不关闭owner。非默认scope使用descriptor/Job/卷响应v2，ObjectID包含NamespaceID；用户STS以v3绑定OriginAK/revision，旧节点拒绝未知版本，默认v1对象字节保持兼容。多空间manifest v2仍含三镜像，清单覆盖全部catalog与VolumeID/format。在线空间/AK由Auth的类型化bbolt事务管理，静态JSON只首次导入。Meta共享全局缓存/后台许可预算，再按显式预留、weight和每空间上限分配；不是每空间复制一份进程总预算。

Auth身份管理复用bbolt的namespace/credential/revocation typed bucket；事务完成后发布不可变内存快照。Lookup/Issue先经共识读屏障，再查内存并重新核对调用者身份。独立Auth Raft首条完整seed包括退休和撤销前缀，后续管理日志可重建空native DB。严格灾备提高签票代数并永久退休用户AK；离线raft-init生成新GroupID、提高Consensus.Generation和一次性投票材料，服务/admin后续撤销仍需可信对账。

AK撤销表复用bbolt持久化revision floor与disabled墓碑，atomic快照服务热路径；用户票v3绑定具体AK/revision。Meta持有用户操作guard直到最后提交，`--wait`在排空后确认全部配置Data及在线Compute门禁。Data/Compute将feed cursor与签票generation绑定，推进generation时重置cursor但保留旧AK floor/墓碑。

RF3选择先分散region，再按稳定容量/显式weight的weighted rendezvous补齐；FreeBytes只做准入、Draining不承接新副本。repair/rebalance完整读回校验、验新receipt后CAS发布。当前Raft runtime拒绝在线物理GC，跨leader删除fencing尚未实现；底层GC仍要求publication freeze、全空间根及对象/字节/时间预算。备份保护生命周期绑定backend/key/digest，未知发布保守保留，显式reconcile释放确认删除的备份根。

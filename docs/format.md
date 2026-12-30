# compactfs v2 持久格式

compactfs 固定的是卷结构和 codec 标识，不把整卷锁死为一种压缩算法。新建数据由当前
`compression.codec` 选择编码器；每个 chunk 引用保存它实际使用的 wire codec，所以切换
gzip、LZ4、Zstd、MinLZ、FPGA 编码器或 raw 后，旧 chunk 仍按原格式解码。

当前格式为 `compactfs-v2`，codec 注册表为 v3、metadata schema 为 v8。整数采用大端序；下文的 `uvarint` 是
Go `encoding/binary.Uvarint` 所表示的 compact unsigned integer，`varint` 为有符号 `binary.Varint`。字符串统一为
`uvarint 长度 + 原始字节`（名称为 UTF-8/ASCII，manifest 为二进制），不追加 NUL。

## 卷格式标记

标记保存在元数据引擎的 `format` bucket、`volume` key 中，v2 值是以下 64 字节记录：

| 偏移 | 长度 | 内容 | v2 值 |
| ---: | ---: | --- | --- |
| 0 | 8 | magic | ASCII `CFSFRM01`（容器标识） |
| 8 | 2 | volume format version | `2` |
| 10 | 2 | codec registry version | `3` |
| 12 | 8 | raw window size | 1 到 1 GiB |
| 20 | 8 | feature flags | `0` |
| 28 | 2 | chunking ID | fixed `0` / fastcdc `1` |
| 30 | 8 | CDC min | fixed 为 `0` |
| 38 | 8 | CDC avg | fixed 为 `0` |
| 46 | 8 | CDC max | fixed 为 `0` |
| 54 | 2 | hash name length | `8` |
| 56 | 8 | hash algorithm | ASCII `xxh3-128` |

元数据引擎提供事务校验和原子发布，因此标记体不重复保存校验和。读取端必须同时校验
magic、版本、chunk 大小、哈希名、feature flags 和尾随字节。未知版本或 feature 位表示
当前程序不能安全解释该卷，必须拒绝挂载。

`chunk_size` 是文件 chunk 索引的寻址单位。用另一个值打开已有卷会把同一索引解释成不同
文件偏移，所以它和 volume/block 容量一样在创建时固定。`--codec` 可以改变以后写入的
压缩格式；`--chunk-size` 不可以改变已有卷。chunking 模式和 CDC min/avg/max 也固定在卷中；
FastCDC 只对子块定义内容边界，原始缓存和 manifest 顶层 index 仍以 raw window 寻址。

第一次 `core.New` 会在任何 chunk 提交前写入标记并同步元数据。若元数据中已有 chunk 引用
但没有格式标记，程序返回 `meta.ErrLegacyVolume`，不会根据当前配置猜 chunk 大小。需要
继续使用这种旧测试卷时，应新建卷并迁移数据。

## 元数据数据库

CLI 默认 `meta.BoltEngine` 使用 bbolt B+tree 保存实时键空间。`format/volume`、`entries`、
`chunks`、`dentries` 和 `state` 各自是 bucket；inode 与 chunk 键仍按大端序编码，value 沿用本文定义的
二进制记录。打开数据库直接读取当前树，不再重放历史操作。高并发更新由有界异步队列收集，
按 100 µs 窗口、每事务最多 256 条合入 B+tree；内存命名空间在队列接收后发布。默认每
50 ms 合并一次 fsync，显式元数据 `Sync` 会在队列尾部建立屏障，等待此前事务并执行
`db.Sync`；异步写失败会毒化引擎并向后续写和同步返回错误。数据库不在每次事务后复制完整
freelist，而是在打开时从 B+tree 重建空闲页。CLI 不读取或迁移旧的 `metadata.log`。

`meta.LogEngine` 仍作为 `meta.Engine` 的测试和库级实现保留。其记录由 20 字节头和负载组成：

| 偏移 | 长度 | 内容 |
| ---: | ---: | --- |
| 0 | 4 | ASCII `CPLG` |
| 4 | 1 | log version，当前 `1` |
| 5 | 1 | operation：put `1`、delete `2`、batch `3` |
| 6 | 2 | bucket 长度 |
| 8 | 4 | key 长度 |
| 12 | 8 | value 长度 |
| 20 | n | bucket + key + value |
| 20+n | 4 | CRC32-IEEE |

CRC 覆盖 `header[4:20]` 和完整负载，不覆盖 magic。`batch` 的 value 先写 `uvarint`
操作数，再逐项写 `op`、`u16 bucket length`、`u32 key length`、`u64 value length`
和三者内容。读取端只发布 CRC 正确且完整的 batch；崩溃留下的不完整尾部可按配置截断。
compact 会按确定顺序重写当前状态，不改变 key/value 语义。

## 命名空间

当前状态 bucket 和 key 如下：

| bucket | key | value |
| --- | --- | --- |
| `format` | `volume` | 上节的卷格式标记 |
| `state` | `version` | 8 字节 metadata schema version，当前 `8` |
| `state` | `volume_id` | 32 字节小写十六进制卷 ID，用于隔离 backend 备份 |
| `state` | `next_inode` | 8 字节下一 inode |
| `entries` | 8 字节 inode | 目录、普通文件、socket/FIFO、symlink 或设备节点 的共享 inode 属性记录 |
| `dentries` | 8 字节 parent inode + name | 8 字节 child inode |
| `chunks` | 8 字节 inode + 8 字节 index | 一个 chunk 引用 |
| `compactfs.block.v1` | 8 字节卷 inode | block 几何记录 |

entry record 依次为 `inode、parent、kind、mode、uid、gid、size` 七个 `uvarint`，
随后为 mtime、atime、ctime 三条 timestamp、name 字符串、symlink target 字符串、rdev uvarint、chunk count 和内嵌 chunk 引用。
每条 timestamp 用一字节 presence：`0` 表示未设置且不再跟随负载，`1` 后跟有符号 Unix 秒
`varint` 和纳秒 `uvarint`（范围 0..999999999）。这可区分 Go 零值和 Unix epoch，保留负秒、
纳秒精度及 UnixNano 范围以外的年份；其他 presence、无效纳秒、截断或尾随字节均拒绝。
普通当前 inode 记录不内嵌 chunk，而将每个引用保存到独立 `chunks` 记录；历史镜像仍可内嵌完整引用。

kind 为目录 `1`、普通文件 `2`、Unix 路径 socket `3`、FIFO `4`、符号链接 `5`、字符设备 `6`、块设备 `7`；未知 kind 必须拒绝，不能截断成已知类型。
socket/FIFO/设备节点的 size 必须为零，且不允许 chunk 引用；symlink 的 mode 固定 `0777`，size 为 target 的字节长度，target 为 1..4095 字节、不含 NUL 的原始字节，可为相对、绝对或悬空路径。symlink 不含 chunk 或历史数据 patch；其他类型的 target 必须为空。rdev 是 Linux 32 位编码的设备号（major 12 位、minor 20 位），只允许设备类型保存非零值，解码拒绝溢出；既有 inode 的设备号不可修改。
快照、复制、迁移和恢复保留路径属性，不包含内核通信端点、连接或 FIFO 缓冲；
详见[运行边界](setup.md#unix-路径-socket-与-fifo)。

chunk ref record 依次为 `hash 字符串、raw_size uvarint、stored_size uvarint、codec
字符串、content_type 字符串、manifest 二进制字符串、data_volume_id 字符串、encoded_hash 字符串`。`raw_size` 是未压缩长度，`stored_size` 是 backend
对象长度；同一对象的 hash 始终对原始内容计算。CDC 顶层引用的 stored_size 为子块 stored_size 之和，
没有独立顶层 backend 对象；manifest 内联于该条元数据记录。fixed 叶子引用的 manifest 为空。分布式叶子的后两个字段同时为32字节小写hex；本地引用两者为空，staged/CDC父引用禁止携带定位。定位与路由见[DataVolume](data-volume.md)。

block 几何 value 为 20 字节：ASCII `CBV1`、`u64 size`、`u32 chunk size`、
`u32 sector size`。它与其他元数据一起发布，用于拒绝错误容量的重新导出。

## Backend 对象

叶子 backend 不添加 compactfs 私有对象头。本地/S3 backend 的逻辑对象 key 固定为：

```text
chunks/xxh3-128/<hash[0:2]>/<hash[2:4]>/<32 字符小写 hex hash>
```

分布式 placement 将上述逻辑内容键映射到精确 descriptor/ObjectID，Data backend 实际键为 `clusterdata/v1/objects/{ObjectID}`；卷ID不进入内容去重键。

对象字节就是 chunk ref 所选择的 wire format：

| codec ID | 规范格式 | 说明 |
| --- | --- | --- |
| `raw` | 原始字节 | 不压缩，长度必须等于 `raw_size` |
| `gzip` | RFC 1952 gzip | 标准 gzip member |
| `lz4` | LZ4 frame | 标准 LZ4 frame |
| `zstd` | Zstandard frame | 标准 zstd frame |
| `minlz` | MinLZ stream | 当前 MinLZ 实现生成和消费的流格式 |

codec 注册表 v3 同时接受下列生产者名称：`fpga-gzip` 映射到 `gzip`，`fpga-lz4`
映射到 `lz4`，`fpga-zstd` 映射到 `zstd`，`fpga-minlz` 映射到 `minlz`，
`fpga-raw` 映射到 `raw`。前缀表示产生该对象的硬件路径，不代表第二套磁盘格式。
`compactfs-raw-v1` 是尚未上传的本地 raw 引用，必须有匹配的 writeback cache，无法仅靠
backend 解码。

压缩结果不会大于原始 chunk；收益不足时保存 raw。读取时先信任元数据中的 codec，再用
长度、codec 自身的校验和及上层完整性检查验证。分布式去重通过 canonical 内容索引直接恢复实际 codec 和完整定位，不下载表示探测；本地无该索引时，去重发现已有对象可根据对象大小和
标准 frame magic 恢复实际表示；无法识别的压缩 frame 返回错误，不能用当前主 codec
尝试解码。

## CDC manifest v2

`compactfs-cdc-v2` 选择元数据中内联的有序子块列表，而不是压缩算法。
manifest 依次是 8 字节 `CFSCDC02`、大端 u32 子块数，再重复：16 字节 XXH3-128、
大端 u64 raw size、大端 u64 stored size、u8 codec 字符串长度和 codec 字节，再写 u8 data_volume_id 长度及其原始字符串字节、u8 encoded_hash 长度及其原始字符串字节；两个定位字段均为空或均为32字节小写hex。
列表包含 2..65536 个叶子，禁止嵌套 manifest 和 staged 子块。
子块长度之和必须等于顶层 RawSize，StoredSize 之和也必须匹配；子块 raw size 必须正数，
stored size 不超过 raw size。叶子均按原来的对象键保存，原始窗口 hash 用于 raw 缓存与整窗校验。
读出先按顺序解码，检查每个子块长度和 hash，再检查完整窗口 hash，成功后向调用方输出。
单子块窗口直接记录叶子引用。参数与算法边界见[内容分块](chunking.md)。

## 元数据 schema v8 的目录索引

`dentries` bucket 的 key 为大端 u64 parent inode + 原始文件名字节，value 为大端 u64 child inode。
entries/chunks 的编码继续按上文定义；文件名不使用完整路径。Create、rename/replace 和 unlink 的
inode/dentry 更改在同一事务中提交，Snapshot/备份也包含该索引。加载时检查索引完整性和 inode 对应关系。
目录页从 parent 前缀和排他的最后一个名字 Seek，返回有序且无 chunk 列表的属性，默认每页 256 条。

非目录 inode 可以由多个 dentry 引用，硬链接共享 size、属性及 chunk 引用，不复制数据。`Entry.Parent/Name`
只记录一个仍存在的 canonical 名称；Lookup 和目录页返回所查目录项的 parent/name，路径修改必须指定实际目录项。
`Entry.Nlink` 由完整目录项表派生，不增加 inode 二进制字段；目录保持单一父目录，禁止创建目录硬链接。
`Snapshot.Dentries` 保存全部名字，不能只从每个 inode 的 canonical 名称重建快照，否则会丢失别名。

Create、link、unlink、rename 和覆盖 rename 在同一事务更新目录项及受影响父目录的 mtime/ctime。
链接数或名字变化更新对应 inode ctime；同 inode rename、失败请求不更新。显式设置 atime/mtime
保留未指定字段并刷新 ctime，包括设置相同值。空属性同步请求保留所有时间。
非空属性更新在同一 inode 上碰到相同的 UTC 时刻时，会让出执行并重新读取实际时钟，直到读到不同的时刻或请求取消。
普通更新不需要等待时钟。此处理不构造未来时间，也不替代时钟回拨时的操作顺序判断。显式 mtime、atime 和日志记录的原始时刻不受影响。
数据写、截断和打洞更新 mtime/ctime；后台压缩完成或引用表示替换不另取完成时间。

默认读取采用 noatime：FUSE、Afero 和 SDK 的读操作不更新或持久写入 atime；显式 utimens/Chtimes 可准确设置。
未提交写携带当前 Namespace 的运行期顺序，mtime 与 ctime 分别合并，防止旧任务覆盖更晚的显式时间或 link ctime。
票据绑定 Namespace 实例和 Load 代数，不进入持久格式；旧实例或重载前的任务显式拒绝。Load 要求先停止导出和任务；重开无旧进程任务，journal 按已持久化顺序重放准确时间。

## 扩展属性的独立键空间

schema v8 的 `xattrs` bucket 用大端 u64 inode + 原始属性名作为键，value 保存原始字节；live inode 编码不内联属性。属性键与 inode ctime 在同一事务修改，完整镜像、跨引擎备份和复制包含该 bucket。历史 Entry 编码在 chunk 引用之后追加按原始名字节排序的属性数量及 name/value 字节串；历史版本为 CPFSHV07，复制批次为6。加载拒绝损坏键、未知 inode、重复或超限属性。API限制、权限与恢复语义见[扩展属性](xattrs.md)。

## 挂载规则

1. 打开当前 bbolt 键空间，读取 `format/volume`。
2. 请求的 raw window size、chunking/CDC 参数、哈希和格式版本必须与标记一致，否则拒绝打开。
3. `compression.codec` 只决定新 chunk；已有 chunk 由 `Ref.Codec` 选择解码器。
4. 挂载扫描引用时，未知 codec 返回 `chunk.ErrUnknownCodec`；即使绕过该检查，读取也会在写目标前失败。
5. 没有格式标记但已有 chunk 的卷拒绝挂载；没有 chunk 的空元数据可以初始化标记。

检查和实测前，`compactfs format` 会取得同一存储所有权锁。服务正在挂载时该命令会报告
元数据已被占用，停止服务后再执行：

```bash
compactfs format --metadata /data1/compactfs/metadata.db
compactfs format --metadata /data1/compactfs/metadata.db --json
```

输出列出持久结构参数和所有已引用叶子 codec，CDC 引用会展开统计。`decoder_available=false` 表示当前程序没有该
格式的解码器，或元数据引用了未加入固定注册表的名称。

## 兼容和升级

- volume format version 固定 raw 地址窗口、分块策略、哈希及 codec registry；metadata schema version 独立固定 inode、目录索引及引用记录编码。
- codec registry version 控制 `Ref.Codec` 名称到 wire format 的映射。
- 当前只支持 v2 卷、codec registry v3 和 metadata schema v8，不提供旧 schema 兼容或迁移。不能把未知版本回退到“当前默认值”。
- 增加新算法需要固定实现参数、设置新 codec ID/registry 版本，并提供跨版本读取测试。
- 修改已有字段宽度、字节序、哈希、chunk 边界含义或原子发布顺序属于不兼容变更，必须
  升所属格式版本。schema v8 不读取或自动升级现有 schema3/4/5/6/7 卷；历史记录为 CPFSHV07，复制批次为 v6。已有卷继续使用匹配的程序，本次实现仅在新测试卷验证，不安装或改写生产卷。
- 压缩 level、CPU/FPGA 选择、worker 地址、缓存容量和 backend 位置都是运行时配置，
  不属于卷结构标记。

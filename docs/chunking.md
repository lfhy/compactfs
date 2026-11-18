# 固定分块与内容分块

新卷默认 `fixed`，可选 `--chunking fastcdc`，别名 `cdc`。分块策略独立于压缩算法，
可以组合 gzip、FPGA gzip、LZ4、Zstd、MinLZ 或 `none`。

```bash
# 指向新建卷的配置；原有卷的分块模式不能用运行参数改写
compactfs mount --config /etc/compactfs-new.toml \
  --chunking fastcdc --chunk-size 4MiB \
  --chunk-min 64KiB --chunk-avg 256KiB --chunk-max 1MiB \
  --cache /data1/compactfs-new-cache /mnt/compactfs-new
```

```toml
[compression]
codec = "gzip"
chunk_size = "4MiB"
chunking = "fastcdc"
chunk_min = "64KiB"
chunk_avg = "256KiB"
chunk_max = "1MiB"
```

`compactfs blk` 使用相同参数，其 TOML 参数放在 `[block]`。
`config set --key compression.chunking --value fastcdc` 可修改以后创建新卷使用的默认值。
默认配置路径仍为 `~/.compactfs/config.toml`，命令行覆盖文件。

| 配置 | 含义 | 默认 |
| --- | --- | --- |
| chunking | backend 分块策略 | fixed |
| chunk_size | raw 缓存和随机写的聚合/寻址窗口 | FUSE 4 MiB，blk 64 KiB |
| chunk_min | CDC 最小子块 | 目标大小的 1/4 |
| chunk_avg | CDC 目标子块大小，必须为不小于 64 B 的 2 的幂 | 不超过窗口 1/8 的最大 2 的幂；至少 64 B |
| chunk_max | CDC 最大子块 | 目标大小的 4 倍，封顶窗口大小 |

三个 CDC 大小取 `0` 时自动选择，要求 `1 <= min <= avg <= max <= chunk_size`，
窗口至少 64 B，窗口/min 不超过 65536。最后一个子块可以短于 min。
fixed 模式的三个 CDC 大小必须都为 0。
默认 4 MiB 窗口对应 min=128 KiB、avg=512 KiB、max=2 MiB。

库使用：

```go
storage, err := core.New(core.Config{
    Namespace: namespace,
    Chunks: store,
    Staging: rawCache,
    ChunkSize: 4 << 20,
    Chunking: chunk.ChunkingOptions{
        Mode: chunk.FastCDC,
        MinSize: 64 << 10,
        AvgSize: 256 << 10,
        MaxSize: 1 << 20,
    },
})
```

导入路径为 `github.com/lfhy/compactfs/fs/core` 和 `github.com/lfhy/compactfs/fs/chunk`。
不启用内容分块时省略 `Chunking` 或指定 `Mode: chunk.Fixed`。
也可使用 `fs/option.WithChunking` 在 core 创建时设置，Afero、FUSE、blk 复用同一组选项，见[公共选项](../fs/option/README.md)。
直接使用 `chunk.Store` 时，在并发使用前设置已 Normalize 的 `ChunkingOptions`，运行期间不修改它。

## 数据路径与边界

前台写入仍按固定 raw 窗口聚合，经有界队列持久化到 NVMe，不在 FUSE Write 上计算 CDC。
后台取得不可变 raw 后，按归一化 Gear/FastCDC 切出可变长度子块，再对每个子块执行
XXH3-128 去重、编码及 raw 回退。只在全体子块成功上传后，条件替换顶层窗口引用。
固定模式直接沿用原路径，不进行 CDC 扫描。

实现采用 [FastCDC 论文](https://www.usenix.org/conference/atc16/technical-sessions/presentation/xia)
中的跳过 min、Gear 滚动哈希和目标大小前后两阶段判定思路。
compactfs 子块切分固定独立的 SplitMix64 Gear 表、seed、mask 与切点规则，
不是其他 CDC 实现的边界兼容模式。单元测试固定确定性边界和插入后的重新对齐行为。

边界限定在一个 raw 窗口内，每到下一个窗口重置；没有实现跨整个文件的连续 CDC。
这样的局部锚点会减少一部分跨窗口去重收益，同时把随机改写限制在受影响窗口，
避免文件头一次覆盖导致后续全文件重新分块。写请求如何拆分不决定最终内容切点。

顶层引用使用 `compactfs-cdc-v2` 布局，二进制 manifest 内联在 bbolt 的该条 chunk 记录中，
有序保存叶子哈希、实际长度、codec及可选DataVolumeID/EncodedHash；本地引用定位为空，分布式引用保留完整canonical表示，见[逻辑卷](data-volume.md)。backend 只保存叶子对象，不需要逐个窗口单独存一个索引对象。
叶子可跨文件、跨窗口共享。只有一个子块时直接使用叶子引用。
编码失败仍使用已有重试/CPU 回退；压缩无收益的子块保存 raw。
失败上传过的叶子可能留下未引用对象，当前仍没有全局 backend GC。

读取 raw 缓存时继续使用完整窗口 FD/范围读取；缓存未命中时按叶子长度重组窗口，
验证每个叶子及完整窗口的长度/hash 后返回。随机读取、覆盖、truncate、打洞、稀疏扩展、
FUSE/NBD/afero 都复用 core 的窗口语义。冷随机读仍可能加载整个窗口，未实现只解码相交子块。
CDC 会增加哈希扫描、子块请求和元数据开销；不能把下述切分微基准当作端到端吞吐。
子块编码当前使用字节切片，未保留整个 raw 文件输入时的单 FD 编码路径。

`quota` 展开叶子，按叶子 hash 统计去重后的原始/编码字节；BackendBytes 只计 chunk 对象，
不包含 metadata.db、元数据备份或缓存。`format` 展示策略、上下限及实际叶子 codec。
备份会把残留 staged 窗口转换为 backend 叶子，rebuild 展开并检查每个叶子对象，
恢复无需原来的 raw 缓存。

格式升级为 volume/codec registry/metadata schema v2，不读取或迁移旧版。
分块模式、上下限和窗口大小在新卷中固定；已有卷必须使用匹配配置，不在线重新分块历史数据。
具体字节布局见[持久格式](format.md)，备份与恢复见[元数据维护](metadata.md)。

## 2026-11-04 验证

机器为 Xeon Gold 6336Y；产品用 `CGO_ENABLED=0` 构建。
单 CPU 的 4 MiB 随机输入 `BenchmarkFastCDC`（默认 128/512/2048 KiB）为
2.721 ms/窗口，1541 MB/s（十进制），192 B、2 次分配/窗口。
只测分块，未包含 XXH3、压缩、持久化和后台排空；不是 FPGA 性能指标。

实机在 `/data1` 创建独立 FUSE 测试卷，CPU gzip level 1、4 workers、4 MiB raw 窗口、
CDC 16/64/256 KiB、256 MiB cache。写入两个 64 MiB 文件：确定性随机数据中每 128 KiB
替换 32 KiB 重复文本，第二份在文件头插入 1 B 并舍弃末尾 1 B。
以不对齐的 73003 B 请求写入，local fsync 后显式 sync 排空，卸载后统计：

| 指标 | 结果 |
| --- | ---: |
| 总逻辑数据 | 128 MiB |
| 叶子引用 | 1454 |
| 唯一叶子 / backend 对象 | 759 |
| 唯一原始数据 | 69,320,580 B（66.11 MiB） |
| 唯一编码数据 | 54,014,150 B（51.51 MiB） |
| 相对两份逻辑数据的去重节省 | 48.35% |

跨子块和 raw 窗口的范围读取通过；执行 compact、从 backend 快照 rebuild 到新数据库和新缓存目录，
重新挂载后两份文件完整 SHA-256 一致。全部测试挂载已卸载。
自动化测试另覆盖有/无 raw cache 的局部覆盖、打洞、截断再扩展、重启、备份及损坏子块拒绝输出。
compact 回收能力另由创建/删除 4 MiB 大记录的测试确认；本轮少量活跃元数据 compact 前后同为 128 KiB。

原始证据在 `/data1/compactfs-cdc-validation-xrk839lg/result.json`，
源码内摘要为[验证 JSON](validation-cdc-20261104.json)。没有把本轮作为完整 fio/mdtest 性能对照。

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go test ./fs/chunk -run TestFastCDC -bench BenchmarkFastCDC -benchtime=1s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/chunk ./fs/meta ./fs/core ./fs/quota ./cmd/...
```

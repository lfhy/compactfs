# Pebble 元数据原型

可运行的独立 inode/dentry 实现，Pebble 是唯一权威状态，不启动扫描全库，不保留全量 Go map。
**这是实验包，尚未接入 CLI、FUSE、Afero 或 blk 的 chunk 存储流程。**
完整架构、NVMe 百万文件基准、L1 对比及剩余限制见[性能报告](../../../docs/metadata-pebble.md)。

```go
ctx := context.Background()
store, err := pebble.Open("/path/to/new-metadata", pebble.Options{
    CacheBytes: 64 << 20,
    MemTableBytes: 16 << 20,
})
if err != nil { return err }
defer store.Close()
entry, err := store.Create(ctx, 1, "file", pebble.Attr{
    Kind: meta.KindFile,
    Mode: 0644,
})
if err != nil { return err }
attr, err := store.Lookup(ctx, 1, "file")
_ = entry
_ = attr
return err
```

导入 `github.com/lfhy/compactfs/fs/meta/pebble` 与 `github.com/lfhy/compactfs/fs/meta`。
根 inode 固定为 1；Create 自动分配稳定编号，普通文件的名字属于 dentry，目录另存 Parent 用于环检查。
Lookup/GetAttr 返回独立属性值，ReadDir(parent,cursor,limit) 返回至多 4096 项属性及名称；
最后名称作为下一页的独占 cursor。每页短 snapshot，期间发生修改时不承诺跨页快照。

支持 Link、Unlink、Rmdir、原子替换 Rename、Sync、Flush 和 Metrics。默认每个成功修改同步 WAL；
`Options{NoSync:true}` 必须显式选择，调用 Sync 才能承诺之前的异步 WAL 已持久化。
Close 等待正在进行的操作，并且可重复调用。该包没有活动文件句柄层，最后一次 Unlink 会直接删除 inode；
不能因此宣称已支持 POSIX open-unlink 的完整生命周期。

CacheBytes 是 block cache 预算，另有 MemTable、table reader、运行时和缓冲开销，并非 RSS 限额。
默认 MemTable 16 MiB，停止写入阈值 2，文件句柄软限制 256，每层 Bloom filter 10 bits/key。
未添加独立 L1；FreeCache/Ristretto 仅在只读实验工具里比较，不参与可变元数据读取。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta/pebble
CGO_ENABLED=1 GOWORK=off go test -race -tags pebblegozstd ./fs/meta/pebble
# 百万 SST/WAL + SIGKILL 恢复回归（独立临时目录，不操作现有卷）：
COMPACTFS_PEBBLE_CRASH_FILES=1000000 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/meta/pebble -run '^TestWALCrashRecovery$' -v -count=1
```

当前原型不保存 chunk manifest、配额、卷标记，也不提供 backend 快照和 compact/rebuild 接口；
这些能力仍在现有 `meta.Namespace/BoltEngine`。接入三种导出前须补齐这些契约及用户选项，
不能将这里的数据库目录当成当前卷的 metadata.db。开发阶段不提供旧版本迁移。

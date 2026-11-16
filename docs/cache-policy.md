# FUSE 数据缓存策略

本地 FUSE 默认使用内核页缓存和 write-through。Open 与 Create 使用相同策略，普通写入等待 FUSE WRITE 交给共享 core 并接受后返回；没有开启 FUSE writeback-cache。远端始终使用 DIRECT_IO，让数据请求继续经过服务端 Gate。这个选项只属于 FUSE，不改变 core、Afero 或 NBD 的存储配置。

本地CLI独占、无history/staging/direct时另有[内核元数据缓存](metadata-kernel-cache.md)，通过修改前属性版本通知及重叠回复TTL0保持失效；它与本页的数据页策略独立。其他组合和SDK默认保留原元数据TTL。

| 接入 | 配置 | 数据句柄 | 共享 mmap |
| --- | --- | --- | --- |
| 本地默认 | `direct_io = false` | 内核 cached/write-through | 支持 |
| 本地显式 direct | `direct_io = true` | DIRECT_IO | 拒绝，Linux 返回 ENODEV |
| 远端严格模式 | 任意 `direct_io` 值，客户端缓存 TTL=0 | 强制 DIRECT_IO，属性/目录项 TTL 为 0 | 拒绝 |
| 远端 bounded-stale | 任意 `direct_io` 值，显式正 `client-metadata-cache-ttl` | 强制 DIRECT_IO，正属性/目录项租约按配置 TTL | 拒绝 |

## CLI、配置与 SDK

本次挂载强制 direct：

```bash
cpfs mount -c ~/.compactfs/work.toml --direct-io
cpfs mount -c ~/.compactfs/work.toml --direct-io=false
```

配置文件使用同一字段，`cpfs new --direct-io` 会持久保存：

```toml
[fuse]
direct_io = false
```

SDK 在 `export/fuse.Options` 设置 `DirectIO: true`；默认零值为本地 cached。策略在 Mount 时确定并复制到所有新建、Lookup 重建的子节点，不能仅改变根节点或在运行中切换。切换模式须先卸载再重挂。远端即使显式设置 false 仍返回 DIRECT_IO，配置不能绕过权威读门禁。远端正元数据 TTL 只由显式客户端缓存策略提供，不启用数据页缓存或负 dentry 缓存，且允许跨客户端修改在租约到期前保持旧值。

所有模式都禁用 `CAP_WRITEBACK_CACHE` 和 `CAP_DIRECT_IO_ALLOW_MMAP`，即使 SDK 通过 ExtraCapabilities 请求也不会启用。cached Open/Create 返回 0，不设置 KEEP_CACHE 或 PARALLEL_DIRECT_WRITES；direct 仅在 core 有 staging 时追加 PARALLEL_DIRECT_WRITES，保留既有并发所有权。应用自己以 `O_DIRECT` 打开文件仍由 Linux 处理；这与强制每个 FUSE 句柄 DIRECT_IO 是不同的控制点。

## 数据修改路径与确认边界

默认 cached 模式要求这个 FUSE 挂载拥有数据修改路径。共享 core 外部的 SDK、Afero、NBD 或另一个挂载若会修改同一份数据，应为 FUSE 选择 direct 模式；当前没有向内核页缓存传播这些外部修改的失效协议。DIRECT_IO 只绕过数据页缓存，属性和 dentry 缓存仍按各自 TTL 管理，不能把此开关描述为多个导出之间完整的元数据失效协议。

write-through 保留 core 原有确认边界：普通 write ACK 表示 core 已接受这次数据，不额外承诺已经上传 backend。开启 staging、后台上传以及 `fsync local/backend` 的边界仍由共享配置控制；fsync/backend sync 须等待其原有持久化要求。缓存没有省略配额、错误或完整性验证。

普通写入被存储接入层拒绝时，调用方必须得到相应错误；测试覆盖真实 quota ENOSPC 和注入的即时 EIO，检查失败覆盖/扩容没有成功 ACK，没有改变当前/新 FD 的内容与长度，卸载重开后也保留原数据。此验证不把后台提交失败改写成前台写入时已经出现的错误。

共享 mmap 的内存赋值不会逐条向 daemon 发请求，调用方须检查 msync/fsync 的结果。默认 cached 让普通写与 mmap 使用同一内核页视图；这不是异步 writeback-cache 的启用。显式 direct 和远端不协商 direct-I/O shared-mmap，避免两个可变视图混用；不能据此声称 direct 的私有映射组合已兼容。

## 验证范围

`TestCreateAndOpenShareDirectIOPolicy` 覆盖本地/远端、显式 direct 开关和 staging 开关，核对 Open/Create、嵌套目录与 Lookup 重建后的 flags。`TestMountDataCacheCapabilities` 验证 SDK 不能额外开启上述两项能力。CLI/TOML/default、Settings、setup 配置往返和 service 配置解析由命令包测试覆盖。

真实内核测试用独立客户端子进程访问本次自有挂载，父进程只服务 FUSE，客户端 munmap/关闭后才卸载、join 并关闭 core/staging，避免 self-FUSE 页故障阻塞服务 runtime。默认 cached 的两引擎与 staging 开关分别验证：

- 跨 chunk 的 MAP_SHARED 修改、同一页不同 offset 的脏 mmap 与 pwrite 混写、双向读取、msync/fsync，以及关闭后重新打开 core/raw cache 的完整内容。
- 从同 inode MAP_PRIVATE 的另一页取得 pwrite 源缓冲，核对尚未发生 COW 的目标页立即看到已接受的写入，并在 fsync 后重开核对。
- quota/EIO 写拒绝不污染 size 或内容；显式 direct/remote 的 MAP_SHARED 返回 ENODEV；真实受阻 mmap READ 取消后只卸载自有挂载并回收客户端。

```bash
CGO_ENABLED=0 GOWORK=off COMPACTFS_TEST_FUSE=1 go test ./export/fuse \
  -run 'Test(CreateAndOpenShareDirectIOPolicy|MountDataCacheCapabilities|MountedSharedMmap|MountedMmapFaultCancellation|MountedDirectIORejectsSharedMmap|MountedWriteThroughFailures|MountedCreateReadAfterWrite)$' \
  -count=1 -timeout=60s
CGO_ENABLED=1 GOWORK=off COMPACTFS_TEST_FUSE=1 go test -race \
  ./export/fuse ./cmd/storage ./cmd/setup ./cmd/service -count=1 -timeout=120s
```

## 选择与代价

cached 的页缓存和拷贝也有成本。独立策略实验以 f053 加少量 flags 修改做两轮 AB/BA 对照：每轮 4 个 256 MiB 随机文件、1 MiB 普通写、4 并发，Local/raw、4 MiB chunk、无 staging、4 workers、32 MiB decoded cache、8 CPU，统计全部写入到全部 fsync 完成。cached 的该区间吞吐均值低 4.14%，caller+daemon CPU 高 44.55%；四次普通卸载和重挂后的全量 SHA 校验均成功。实验保留 OS backend cache，只有短时 1 GiB burst，daemon RSS 不含内核页缓存；不是本次最终产品、持续吞吐或性能峰值。吞吐敏感或多入口访问可显式选择 direct，并按自己的同步边界实测。

原始实验摘要保留在 `/data1/compactfs-local-cache-perf-3s80z71e/summary.json`，SHA256 `4453206931c413aa9d3a8a4703a101838bb2828c1711789deef69f015ae8b26f`。早期正确性实验还保留一次 Bbolt-staging owner 收尾失败，原因尚未定位；本步测试通过不撤销该失败，也不声称已经修复其生命周期原因。

此前 [f053efa 创建句柄修复](fuse-create-coherence-20261112.md)、[direct-mmap 夹具记录](fuse-mmap-validation-20261112.md)与[完整 generic 基线](xfstests-full-generic-20261112.md)保留当时版本和失败。这次策略变更的单元/内核验证不能回填旧报告，也不代替新版本的上游整项回归；本次最终产品验证没有测量吞吐收益或额外内核页缓存占用。

clean e872f6c发布产品的实际上游29项双引擎、root验收与生产Array小型功能结果见[最终验证](fuse-cache-policy-validation-20261112.md)。该报告与此前完整基线、f053失败和独立性能实验分别绑定版本，不回填历史JSON。

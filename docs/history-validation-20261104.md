# 文件历史实机验证（2026-11-04）

可选逐操作历史已通过真实 FUSE、强杀 daemon、无原元数据库/缓存的 backup/rebuild 恢复测试。共享 SDK 同时覆盖 Afero、FUSE Node/Handle 和 blk，bbolt/Pebble、fixed/CDC 的组合。API 和操作说明见[文件历史](history.md)，[原始 JSON](history-validation-20261104.json)保留全部计时、路径、源码版本及二进制 SHA-256。

## 环境和确认边界

- Xeon Gold 6336Y，96 逻辑 CPU；Go 1.26.0，纯 Go 构建。
- `/data1` 为 `/dev/nvme3n1` 上的 XFS。metadata、raw cache、backend/EC 成员共用这一块 NVMe，未操作原始设备。
- CPU gzip level 1，worker-mode=local，2 workers，4 MiB 固定窗口，256 MiB raw/encoded cache，decoded cache/回填关闭。
- 每轮写 16 MiB 的可压缩预生成数据，单流，每次 pwrite 256 KiB，64 次 core Write。每配置三轮，新文件、同一 backend；后两轮内容重复，命中去重，encode_operations=0。未 drop_caches，不能解释为物理冷盘或大文件持续吞吐。
- Write 吞吐只计写调用；随后单独计 local fsync，再执行 `compactfs sync` 等待 backend。backend 完成吞吐包含整个写入、fsync 和 sync CLI 启动/排空时间，CLI 本身约 9–12 ms。
- 历史关闭时仍走原来的 raw 异步聚合；开启后每次写必须压缩/上传并同步 metadata，持久化保证更强。两者确认边界有区别，不能直接当成同等工作量的排名。

## 性能

中位数，单位 MiB/s：

| 元数据 / backend | 历史 | 优化前 Write | 优化后 Write | 优化前 backend 完成 | 优化后 backend 完成 |
| --- | --- | ---: | ---: | ---: | ---: |
| bbolt / Local | 关闭 | 2295.26 | 2106.91 | 872.13 | 880.09 |
| bbolt / Local | 逐次开启 | 24.33 | 75.36 | 23.87 | 71.18 |
| Pebble / EC 2+1 | 逐次开启 | 64.67 | 92.58 | 62.38 | 88.00 |

首次写入需要实际编码，优化后的 Write/backend 完成分别为：关闭历史 1970.41/644.50，bbolt 开启 32.83/32.15，Pebble+EC 开启 37.56/36.83 MiB/s。开启历史每轮首次产生 64 次编码；关闭只编码最终四个窗口。后续轮次去重命中，不再编码。中位数因此不能当作纯 gzip 编码速度。

优化前源码 `1ea9e70`，优化后 `b98ec11`：干净 preimage 已全部在 backend 时不重复排空 raw；完成 backend flush 后省去同一边界的重复 Sync；bbolt 空队列 Sync 不再提交空 B+tree 事务，仍同步数据库文件并传播 sticky 写错误。bbolt 历史 Write 中位数约提高 3.10 倍，持久化边界未降低。关闭路径的少量差异来自毫秒级小数据集与缓存/调度波动，未据此认定吞吐回归或提升。

Pebble/EC 与 bbolt/Local 同时改变了两项配置，这组数据不能单独证明某引擎或阵列更快。没有执行 FPGA、fio、mdtest 或原生 XFS 对照；它们的已有报告不受本轮替换。

## 恢复和一致性

真实 FUSE 的两个历史开启配置全部通过：

1. 同一文件先写原内容，再覆盖、truncate、rename、unlink，并删除父目录；离线按旧路径找到写前版本，`restore --parents` 后重挂逐字节校验成功。
2. 活动挂载期间调用 history list，被存储所有权锁拒绝。
3. Write 成功、未额外调用用户 fsync 后，SIGKILL 本测试启动的 daemon，卸载断开的 FUSE 再重挂，成功写入的数据完整保留。
4. 创建 backend 备份，保留原 metadata 到另一路径，使用全新空 cache 从 backend rebuild；恢复旧版本并重挂读回，证明历史没有依赖原 raw cache。
5. 额外以 256 KiB 随机不可压缩原文触发 raw backend，再以可压缩内容覆盖；检查保存引用的 codec=raw，并重做上述删除、强杀、备份重建恢复，校验原文 SHA-256。覆盖、硬链接式导入和缓存生命周期没有改坏历史 raw 对象。

测试只操作新建的 `/data1/cpfs-history-*` 目录；结束后全部自有挂载卸载、writer 锁释放。EC 成员共用一块物理盘，这里验证对象条带及恢复路径，不代表物理磁盘容灾。

单元和集成测试还验证：两种元数据引擎间迁移历史、备份缺失历史对象拒绝恢复、记录容量不足时拒绝写/删除、损坏记录校验、逐 inode 并发写的每个中间状态、截断与部分/整块 TRIM、覆盖 rename 的目标保护、恢复新 inode 的块几何及配额边界。大 manifest 列表的 8 MiB 分页保护在后续 `2e9431c` 以单测/race 验证，不改变上述写入指标。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/verify-history.py
# 快速功能检查（吞吐不与上表比较）
python3 scripts/verify-history.py --mib 1 --runs 1
```

脚本要求可用的 `/dev/fuse`、fusermount3 和 `/data1`；默认创建独立临时目录，也可传尚不存在的 `--directory`。报告和运行数据留在该目录，不覆盖现有卷、不清理主机全局缓存，不格式化设备。脚本生成原文在计时之外，逐轮校验哈希；强杀前核对 PID 的命令行包含本次配置路径。

## 当前边界

历史是每文件操作前版本，目录只保存自身属性；恢复需要先停止相关导出和所有句柄。每次实际 core 写等待 backend，频繁小写在大 raw 窗口内会反复提交中间内容，仍明显慢于异步模式。默认关闭，适合愿意用写延迟换取中间版本的场景。

记录容量默认 256 MiB，单文件 64 版本、7 天；测试为保留全部 64×3 次写而设置 512 版本。清理记录暂不回收共享 backend 物理 chunk，历史不计入逻辑 quota。完整 manifest 的序列化随文件 chunk 数增长；没有整卷一致快照、在线 FUSE 缓存失效回滚或 guest 应用事务一致保证。

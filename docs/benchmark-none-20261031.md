# 不压缩模式：10 GiB fio 与 mdtest

2026-10-31 在 `/data1` 测试，功能提交 `81d0d9d`。不压缩模式保留分块、内容哈希去重、NVMe 原始写回、后台提交、配额和重启恢复，跳过压缩预测、算法进程及编码输出缓冲。

## 使用

```bash
bin/compactfs mount --codec none \
  --backend /data1/compactfs/backend \
  --metadata /data1/compactfs/metadata.log \
  --cache /data1/compactfs/cache /mnt/compactfs

# raw 是 none 的别名；保存默认设置使用：
bin/compactfs config set --key compression.codec --value none
```

也可直接在 `~/.compactfs/config.toml` 设置：

```toml
[compression]
codec = "none"
```

作为库使用时将 `chunk.Store.Codec` 设为 `codec.Raw{}`。磁盘引用、日志及 `stat` 中的 codec 名称仍为 `raw`，不引入新的文件格式。

`none` 不启动或连接算法 worker，因此不会出现 `codec_worker` 指标，新块的 `encode_operations`、`encode_bytes` 均为 0。它不会重写已有压缩对象：历史 gzip、FPGA gzip、zstd 继续按引用解码，去重命中历史对象时保留其已有表示。

## 条件

双路 Xeon Gold 6336Y / 96 个逻辑 CPU，Go 1.26.0，产品 `CGO_ENABLED=0`，SDK 保持 v0.0.2。`/data1` 是 `/dev/nvme3n1` 上的 XFS；backend、metadata、cache 均在该 NVMe。

4 MiB chunk，本地写入和后台提交各 8 个 worker，本地队列 128；cache 32 GiB，其中约 25.6 GiB 给原始缓存。FUSE 不限制为单 P，无压缩模式没有算法进程。

fio 3.36，单 job、libaio、direct=1；每组完整 10 GiB，顺序 1 MiB / depth 32，最后执行 fsync。输入为 0% 和 50% 可压缩数据，启用 refill/scramble；每 1 MiB 写入 CRC32C，随后完整读回校验。随机读为 4 KiB / depth 64 / 10 秒，没有测试随机写。

顺序读和随机读命中保留的原始缓存，可能命中 OS page cache，属于热缓存结果；内部 cache/backend 使用缓冲 I/O，未全局清空 page cache。裸文件使用 direct I/O。

## fio

单位为 MiB/s，随机读为 IOPS；以下为本机单轮结果。

| 路径 | fio 输入 | 写入 | 热顺序读 | 热 4 KiB 随机读 |
| --- | --- | ---: | ---: | ---: |
| /data1 裸文件 | 0% | 2464.50 | 5864.83 | 359,201.68 |
| /data1 裸文件 | 50% | 3199.00 | 5988.30 | 341,545.75 |
| compactfs none | 0% | 1118.64 | 6627.83 | 116,731.55 |
| compactfs none | 50% | 1148.11 | 6501.59 | 113,134.17 |

两组 backend 输出/输入均为 100%，没有试压或完整编码。可压缩程度不影响存储格式；不同输入组仍有 fio 数据生成成本和运行波动。

| none 输入 | 最后一次 fsync ms | 本地同步后 pending | 额外 backend 排空 ms | 写入加排空的墙钟吞吐 MiB/s |
| --- | ---: | ---: | ---: | ---: |
| 0% | 3.87 | 0 | 3.58 | 1069.07 |
| 50% | 4.15 | 0 | 3.95 | 1103.35 |

最后一次 fsync 的时间不含前面的数据写入。积压快照是在 fio 返回后立即采集，两组均为 dirty=0、raw pending=0、后台 pending=0。墙钟吞吐包含 fio 启动、统计和 `compactfs sync`，与 fio 内部吞吐口径不同。

[上一轮相同写回配置](benchmark-writeback-20261031.md) 的 50% 输入中，CPU / FPGA 前台本地写入分别为 977.38 / 1122.56 MiB/s，计入 backend 排空的墙钟吞吐分别为 940.76 / 286.94 MiB/s。本轮 none 的前台为 1148.11 MiB/s，后台可以跟上写入；与 FPGA 前台速度接近，也说明此前异步压缩已从前台等待中分离。压缩组没有在本轮重复测试。

不压缩仍会计算内容哈希、持久化原始缓存、写元数据，再把整份原始数据提交 backend；本轮这两份数据共享同一 NVMe。约 1.1 GiB/s 是当前完整存储路径的结果，不能据此推断硬盘、FUSE 或哈希中某一项的独立上限。

## mdtest

mdtest 4.0.0，单进程 `-n 1000 -i 3 -P -u`，三次均值，单位操作/秒。空文件没有数据 payload；stat 包含内核客户端缓存影响。

| 路径 | 目录创建 | 目录 stat | 文件创建 | 文件 stat |
| --- | ---: | ---: | ---: | ---: |
| 裸文件 | 109,213 | 950,992 | 98,644 | 931,125 |
| compactfs none | 23,992 | 946,747 | 17,305 | 927,332 |

关闭压缩没有消除元数据创建和删除开销，空文件基准仍需单独优化。

## 重挂载后从 backend 读回

主基准结束后重新挂载同一 backend/metadata，关闭原始写回以绕过保留的 raw cache，编码对象缓存初始为空。两份文件再分别完整读取 10 GiB 并验证 CRC32C。

| fio 输入 | backend 路径读取 MiB/s | backend 读取字节 | 解码次数 | CRC32C |
| --- | ---: | ---: | ---: | --- |
| 0% | 597.26 | 10,737,418,240 | 0 | 通过 |
| 50% | 565.18 | 10,737,418,240 | 0 | 通过 |

每份文件均实际读取 2560 个 backend 对象，没有原始缓存命中和解压。此路径仍有通用整块读取、复制和对象缓存填充开销；OS page cache 未清空，不能解释为物理冷盘读取速度。它验证 backend 中保存的完整原始内容，也说明热缓存读取与 backend 读取的性能口径不同。

## 校验及复测

CLI/config、raw 存储、去重、切换 codec 后读取历史 gzip/zstd 的单测通过，全量纯 Go 单测、vet 和 chunk/cmd/fs race 检查通过。fio 各文件均完成全量 CRC32C 校验，后台和本地写入错误为 0。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/benchmark-sdk.py --targets raw,none \
  --size-mib 10240 --random-read-seconds 10 --writeback-mode local \
  --mdtest /tmp/ior-4.0.0/src/mdtest
```

脚本的 `raw` target 表示裸文件，`none` 表示不压缩的 compactfs。需要对照每次 fsync 等待 backend 的模式时，将 `--writeback-mode local` 改为 `backend`。

原始证据保存在：

```text
/data1/compactfs-sdk-v0.0.2-20261031-112517-rclos62x/
```

该目录保留实际二进制、build info、fio 命令和 JSON、stat、CPU/RSS、mdtest、iostat、quota 和日志。精简数据见 [benchmark-none-20261031.json](benchmark-none-20261031.json)，大文件不加入 Git。

原始挂载参数和日志为 `none/mount-original-command.json`、`none/mount-original.log`；backend 校验保存在 `none/backend-verification.json`，两组实际 fio 参数在 `none/backend-read-*/read.command.json`。测量二进制为 `compactfs-81d0d9d`，SHA256：`1a1e83d20a8dcf0816796a242bcc4b96ce11e7654d87aeece9560af5b691d2ab`。

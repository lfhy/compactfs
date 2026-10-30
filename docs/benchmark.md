# compactfs 基准测试记录

本记录对应 2026-10-30 在本机执行的一轮挂载基准。结果目录保留在 `/data1/compactfs-benchmark-20261030`，其中包含每个 fio 用例的原始输出、`/proc/mdstat` 前后快照、`iostat -xm` 采样以及 compactfs、jcli、JuiceFS 的诊断输出。

测试机为双路 Intel Xeon Gold 6336Y（96 个逻辑 CPU），Linux 6.12.0-211.68.1.el10_2，`fio-3.36`。`/data1` 是单块 `INTEL SSDPF2KX038XZ`（`/dev/nvme1n1`）上的 XFS，挂载选项为 `noquota`。本轮没有 md RAID：每个用例的 `/proc/mdstat` 都是 `Personalities :` 和 `unused devices: <none>`。

## 测试口径

四组目标使用同一台机器、同一块 `/data1`、同一组 fio 参数：10GiB 文件、每个用例运行 20 秒、单 job、`libaio`、`direct=1`、`iodepth=32`（顺序）或 64（随机）、顺序块 1MiB、随机块 4KiB。裸盘目标是 `/data1` 上的 XFS 文件；compactfs 使用 `zstd level 1`、4MiB raw chunk、8 个 worker、128 深度 write-back 队列，压缩 backend 和 cache 都在 `/data1`；jcli 使用独立的远端前缀 `codex-bench-20261030`，本地 cache/writeback 都在 `/data1`，并开启 `-writeback-full-async=true`；官方 JuiceFS 1.2.4 使用同一认证、HTTPS S3 endpoint、独立卷 `codex-bench-juicefs-20261030`、`--writeback` 和 `/data1` cache。

挂载命令示例：

```bash
CGO_ENABLED=0 go build -trimpath -o /tmp/compactfs .
/tmp/compactfs mount \
  --backend /data1/compactfs-benchmark-20261030/compactfs/backend \
  --metadata /data1/compactfs-benchmark-20261030/compactfs/metadata.log \
  --cache /data1/compactfs-benchmark-20261030/compactfs/cache \
  --cache-bytes 200GiB --chunk-size 4MiB --codec zstd \
  --workers 8 --write-queue 128 /mnt/compactfs-benchmark-20261030

/root/.jcli/bin/jcli mount -f /mnt/jcli-compactfs-bench-20261030 \
  -bucket 20006-model -p codex-bench-20261030 \
  -cache-path /data1/jcli-compactfs-bench-20261030/cache \
  -writeback-path /data1/jcli-compactfs-bench-20261030/writeback \
  -writeback-full-async=true

# 官方 JuiceFS（本轮用临时编译的 /tmp/juicefs 1.2.4）
/tmp/juicefs mount sqlite3:///data1/compactfs-benchmark-20261030/juicefs/meta.db \
  /mnt/juicefs-compactfs-bench-20261030 --writeback \
  --cache-dir /data1/compactfs-benchmark-20261030/juicefs/cache \
  --no-usage-report --no-syslog
```

每个目标依次执行下面四个 fio 用例；读测试使用对应写测试留下的文件：

```bash
fio --name=seqwrite --filename="$TARGET/seq.bin" --size=10G --rw=write \
  --bs=1M --ioengine=libaio --direct=1 --iodepth=32 --time_based --runtime=20 \
  --group_reporting --eta=never
fio --name=seqread --filename="$TARGET/seq.bin" --size=10G --rw=read \
  --bs=1M --ioengine=libaio --direct=1 --iodepth=32 --time_based --runtime=20 \
  --group_reporting --eta=never
fio --name=randwrite --filename="$TARGET/rand.bin" --size=10G --rw=randwrite \
  --bs=4K --ioengine=libaio --direct=1 --iodepth=64 --time_based --runtime=20 \
  --group_reporting --eta=never
fio --name=randread --filename="$TARGET/rand.bin" --size=10G --rw=randread \
  --bs=4K --ioengine=libaio --direct=1 --iodepth=64 --time_based --runtime=20 \
  --group_reporting --eta=never
```

fio 结束后，异步文件系统还要单独观察队列。compactfs 使用 `compactfs stat /mnt/compactfs-benchmark-20261030`，jcli 使用 `jcli mount-stat -detail /mnt/jcli-compactfs-bench-20261030`；jcli 另外执行了 `jcli mount-flush`，返回“写回队列同步完成”。

## 实测吞吐

| 目标 | 1MiB 顺序写 | 1MiB 顺序读 | 4KiB 随机写 | 4KiB 随机读 |
| --- | ---: | ---: | ---: | ---: |
| `/data1` 裸文件 | 4244 MiB/s | 7061 MiB/s | 40.1k IOPS / 157 MiB/s | 452k IOPS / 1766 MiB/s |
| compactfs + zstd | 674 MiB/s | 419 MiB/s | 373 IOPS / 1495 KiB/s | 405 IOPS / 1621 KiB/s |
| jcli + `/data1` cache | 3015 MiB/s | 6739 MiB/s | 22.8k IOPS / 88.9 MiB/s | 173k IOPS / 676 MiB/s |
| JuiceFS 1.2.4 + `/data1` cache | 2834 MiB/s | 1954 MiB/s | 1402 IOPS / 5610 KiB/s | 23.9k IOPS / 93.2 MiB/s |

fio 的写吞吐是应用收到 FUSE 写请求的速度。jcli 的 `mount-stat` 显示顺序写期间 60.66GiB 进入本地 DAT，写回环只发生过 892 次满载等待；flush 后脏 inode、脏分块、上传中和锁范围均为 0。compactfs 这一轮结束时队列也是 0，累计压缩 52.29GiB、backend 写入 21.59GiB、无错误；压缩和 backend 的诊断耗时是并发 worker 的累计值，不能直接当作单流墙钟时间。JuiceFS 使用 `juicefs umount --flush` 结束，返回 `All staging chunks are flushed`；其 Prometheus 端点 `127.0.0.1:9567` 的快照也保存在结果目录。

compactfs 顺序读和 4KiB 随机读会经过 chunk 解码；本轮 `stat` 显示解码约 9.97GiB、耗时 32.83 秒，说明当前读路径的主要瓶颈在 FUSE 读请求和 zstd 解码，而不是 `/data1` 的原始读取能力。随机写需要读取、合并并重新压缩 4MiB chunk，因此会明显低于顺序写。随机读的 fio 文件布局阶段也包含了 compactfs 对 10GiB 逻辑文件的初始化成本，不能与裸盘的纯随机读 IOPS 直接等价。

## JuiceFS 对照说明

本机原先没有 JuiceFS 二进制；我从 Go 代理取得 1.2.4 源码，在 `/tmp/juicefs-src-20261030` 临时编译为 `/tmp/juicefs`。使用 HTTP endpoint 格式化时网关返回“请求中存在未签名的标头”，切换同一 endpoint 的 HTTPS 后格式化和挂载成功。JuiceFS 元数据使用本地 SQLite，数据卷名和对象前缀为 `codex-bench-juicefs-20261030`，没有触碰桶根目录。结果必须和 `--writeback` 语义一起看，卸载时已显式等待 staging flush。

## 结果文件

原始证据位于：

```text
/data1/compactfs-benchmark-20261030/raw/
/data1/compactfs-benchmark-20261030/compactfs/
/data1/compactfs-benchmark-20261030/jcli/
/data1/compactfs-benchmark-20261030/juicefs/
/data1/compactfs-benchmark-20261030/juicefs-mount.log  # jcli 脚本的初始探测记录
```

目录没有加入 Git，因为 fio 输出、10GiB 测试文件和 cache/backend 数据体积较大；文档中的数值均可由这些原始输出复核。

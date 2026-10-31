# compactfs 基准测试记录

2026-10-31 升级 `fpga-gzip v0.0.2`、修补驱动和加入压缩预测后的完整 10 GiB fio / mdtest 结果见[最新基准](benchmark-v0.0.2-20261031.md)。

本记录对应 2026-10-30 重启后在本机执行的一轮挂载基准。结果目录保留在 `/data1/compactfs-benchmark-20261030-reboot`，其中包含 `mdtest`、fio、`iostat -xm` 采样以及 compactfs 的诊断输出；旧的 zstd/JuiceFS fio 对照仍保留在 `/data1/compactfs-benchmark-20261030`。

测试机为双路 Intel Xeon Gold 6336Y（96 个逻辑 CPU），Linux 6.12.0-211.69.1.el10_2，`fio-3.36`。`/data1` 是单块 `INTEL SSDPF2KX038XZ`（`/dev/nvme1n1`）上的 XFS，挂载选项为 `noquota`。本轮没有 md RAID：每个用例的 `/proc/mdstat` 都是 `Personalities :` 和 `unused devices: <none>`。

## 测试口径

上一轮四组目标使用同一台机器、同一块 `/data1`、同一组 fio 参数：10GiB 文件、每个用例运行 20 秒、单 job、`libaio`、`direct=1`、`iodepth=32`（顺序）或 64（随机）、顺序块 1MiB、随机块 4KiB。那一轮的 compactfs 使用 `zstd level 1`；本页后面的修正版改为 gzip，并增加了 mdtest 与 FPGA smoke 证据。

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

fio 结束后，异步文件系统还要单独观察队列。compactfs 使用 `compactfs stat <mountpoint>`；旧的 jcli 对照使用 `jcli mount-stat -detail` 和 `jcli mount-flush`。

## 压缩算法正确性口径

`gzip -t` 只验证 gzip 容器和 deflate 流可以被解析，不能验证解压结果与输入相同。每个 FPGA 或 CPU 压缩样本都必须做完整校验：

```bash
gzip -t output.gz
gzip -dc output.gz | cmp - input.bin
```

本机 2026-10-30 的 FPGA 复测发现，4MiB 全零输入的输出（`/data1/fpga-algorithm-test-20261030/zeros-4M.gz`）虽然 `gzip -t` 通过，但 `gzip -dc ... | cmp ...` 失败，输出大小为 90,781 字节；因此该事务不能算算法正确，也不能用于 FPGA 吞吐基准。SDK 现在还会在返回成功前比较 gzip trailer 的 CRC32/ISIZE，并要求每次 C2H `read()` 精确返回请求长度；挂载路径应把这类结果计为硬件失败并回退 CPU。

## 重启后 mdtest 与 gzip 对照

这次按修正后的口径使用 IOR 4.0.0 自带的单进程 `mdtest`，每个目标执行 `-n 1000 -i 3 -P -u`；`mdtest` 默认创建、stat、打开读取并删除文件和目录，读阶段没有写入 payload，所以它测的是命名空间和 FUSE 元数据路径。所有目标都在 `/data1`，compactfs backend、append-only metadata 和 cache 也都在 `/data1`。

本机仓库没有预装 `mdtest`，测试临时从 IOR 4.0.0 构建，未加入 compactfs 依赖：

```bash
dnf install -y mpich-devel
curl -L https://github.com/hpc/ior/archive/refs/tags/4.0.0.tar.gz -o /tmp/ior-4.0.0.tar.gz
tar -C /tmp -xzf /tmp/ior-4.0.0.tar.gz
cd /tmp/ior-4.0.0
MPICC=/usr/lib64/mpich/bin/mpicc ./configure \
  --with-mpiio=no --with-posix=yes --with-mmap=no --with-aio=no
make -j8
```

```bash
/tmp/ior-4.0.0/src/mdtest -a POSIX -d <target> \
  -n 1000 -i 3 -P -u
```

平均 rates（操作/秒）如下：

| 目标 | 目录创建 | 目录 stat | 文件创建 | 文件 stat |
| --- | ---: | ---: | ---: | ---: |
| `/data1` 裸目录 | 103,504 | 1,047,839 | 102,215 | 1,013,797 |
| compactfs + 纯 CPU gzip level 1 | 26,454 | 1,041,421 | 17,988 | 1,050,172 |
| compactfs + FPGA gzip | 25,545 | 1,030,226 | 17,773 | 1,039,595 |

mdtest 的 FPGA 与 CPU 行几乎相同是预期结果：没有文件 payload 时不会进入 gzip codec。原始输出分别保存在 `mdtest-results/raw.txt`、`cpu-gzip.txt` 和 `fpga-gzip.txt`。

顺序 fio 使用 10GiB 目标、1MiB block、`libaio`、`direct=1`、`iodepth=32`、运行 20 秒。CPU gzip 的结果是：写入 5.80GiB，应用侧 `295.36 MiB/s`；读取 1.96GiB，`100.18 MiB/s`。写入结束后 compactfs 队列排空，累计压缩 5.80GiB、backend 写入 5.24GiB、无错误；读取时 gzip 解码 1.70GiB，耗时约 18.40 秒。

FPGA 路径此前只记录了 4MiB 全零和 4MiB 随机输入的 `gzip -t` smoke；按上面的完整内容校验口径，这些记录不能证明算法正确。把 fio 的默认缓冲模式送入 FPGA gzip 时，shell 还返回了具体的 C2H 协议错误，例如 `C2H packet length mismatch: requested=15944 received=16000`，挂载路径随后记录 `XDMA C2H read (65552 bytes): connection timed out` 并打开 circuit breaker；chunk 随后按设计回退到 CPU gzip。因此这轮没有把 `87.99 MiB/s` 的失败/回退 fio 数值冒充 FPGA 吞吐，FPGA full-fio 结果记为“无有效结果”，需要修正 bitstream packetizer 并通过完整内容校验后再测。`compactfs stat` 会显示 `codec: fpga-gzip health: ...`，可直接区分硬件成功和 CPU 回退。

本轮修复了 compactfs 对 FPGA 的句柄生命周期：`fpga-gzip v0.0.1` 的一次 bounded transaction 结束时会关闭 H2C/C2H stream，compactfs 现在按 chunk 打开 XDMA 句柄，避免后续 chunk 复用已关闭的文件描述符。它不能修复 bitstream 对特定 gzip 输出的 C2H 长度错误；这部分仍需算法/RTL 侧处理。

## 历史 zstd/JuiceFS fio 对照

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

# 重启后 gzip/mdtest 证据
/data1/compactfs-benchmark-20261030-reboot/mdtest-results/
/data1/compactfs-benchmark-20261030-reboot/cpu/
/data1/compactfs-benchmark-20261030-reboot/fpga/
```

目录没有加入 Git，因为 fio 输出、10GiB 测试文件和 cache/backend 数据体积较大；文档中的数值均可由这些原始输出复核。

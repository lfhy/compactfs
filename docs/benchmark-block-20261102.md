# NBD 块设备实机验证（2026-11-02）

本页记录协议及恢复验证。完整 10 GiB、无意外去重的正式 fio / mdtest 数据见[块存储性能实测](benchmark-block-performance-20261102.md)。

验证对象是 `compactfs blk` 的首版块存储入口，代码提交为 `d1fd44b`。服务端、Linux 挂接客户端和算法 worker 均使用 `CGO_ENABLED=0 GOWORK=off` 构建。Go 版本为 1.26.0，内核为 `6.12.0-211.69.1.el10_2.x86_64`，数据、元数据及缓存均放在 `/data1`。

使用新建的独立测试卷，挂接当时空闲的 `/dev/nbd15`，没有格式化宿主机磁盘。测试结束后已卸载并断开测试设备。使用方式见[块存储指导](block.md)。

## 协议、持久化和文件系统

| 检查 | 结果 |
| --- | --- |
| Unix socket 导出，Linux 四连接挂接 | 通过，内核创建四个 I/O queue |
| QEMU `qemu-img info` 访问标准 NBD export | 通过 |
| 新卷建立 ext4、挂载、文件写入及读取 | 通过 |
| fio direct I/O、CRC32C 写后校验 | 块设备及 ext4 文件均通过 |
| 已挂载设备执行 detach | 返回 busy，保留原连接 |
| ext4 `fstrim` | 通过 |
| 32 MiB 文件 fsync，卸载并断开后 SIGKILL 导出进程 | 重新只读导出，`e2fsck -fn` 通过，文件 SHA-256 一致 |
| 连续六次立即 attach / 读取 / detach | 通过，最终挂接实现再次重复六次也通过 |
| TCP，不启用 SSD 缓存，codec=none | 非对齐写、FUA、TRIM、NO_HOLE 零写、越界错误及读回 SHA-256 均通过 |

强杀恢复测试验证的是保留元数据和本地 raw cache 时的服务进程崩溃恢复，没有执行主机断电。普通 WRITE 与 FLUSH/FUA 的持久化边界见[指导文档](block.md#持久化与并发)。

多连接重挂测试还发现并修复了 Linux ioctl 的线程要求：内核使用 `task_struct` 标识 NBD 设置者，Go 的挂接流程必须 `runtime.LockOSThread`；detach 则须等待旧挂接进程释放设备，才能立即再次 attach。

## fio 短写后读校验

参数：CPU gzip、独立 worker、64 KiB chunk、2 GiB 稀疏卷、2 GiB cache 上限、`sync-mode=local`；fio 3.36，`libaio`、QD16、1 MiB 请求、direct I/O、50% 可压缩填充、CRC32C、`end_fsync=1`。块设备请求偏移为 64 MiB。读回时本地 raw cache 仍保留数据。

| 路径 | fio 报告写入 | fio 报告读取 | 实际计入的写 / 读量 | 写 / 读运行时间 |
| --- | ---: | ---: | ---: | ---: |
| `/dev/nbd15` | 1155.66 MiB/s | 4016.39 MiB/s | 各 245 MiB | 212 / 61 ms |
| ext4 上的文件 | 1140.19 MiB/s | 4135.59 MiB/s | 各 244 MiB | 214 / 59 ms |

**这些是很短的功能校验数据，不能作为持续吞吐、物理 NVMe 冷读或 FPGA 压缩速度。** 后台压缩可以在写入返回后继续进行，`end_fsync` 在此配置下只要求本地持久化。

这两次命令配置了 `--size=256MiB`，但该机 fio 的 JSON 实际只计入 245 / 244 MiB 的 I/O；相同 libaio 写后校验在 `/data1` 普通文件上也出现配置 64 MiB、报告 61 MiB 的情况。因此这里按 JSON 的实际字节数和 runtime 原样记录，不将它表述为完整 256 MiB 校验。下面的独立 FPGA 验证使用 psync，并单独确认读回字节数恰为 16 MiB。

复现写后校验的主要参数如下，目标为新建的测试卷：

```bash
fio --name=block-crc --filename=/dev/nbd15 --offset=64MiB \
  --size=256MiB --rw=write --bs=1M --ioengine=libaio --iodepth=16 \
  --direct=1 --verify=crc32c --do_verify=1 --verify_fatal=1 \
  --verify_state_save=0 --refill_buffers=1 --buffer_compress_percentage=50 \
  --dedupe_percentage=0 --end_fsync=1 --output-format=json
```

## FPGA 编码与关闭缓存后的后端读取

另建 256 MiB 逻辑卷，设置 `--codec fpga --fpga-cores 1 --chunk-size 1MiB --worker-check none`，512 MiB cache，仍使用四连接 Linux NBD。使用 psync 写入 16 MiB fio CRC32C 数据，等待 `compactfs sync <state-dir>` 完成后台提交。

| 指标 | 结果 |
| --- | ---: |
| FPGA 编码 chunk 数 | 16 |
| 编码原始字节数 | 16,777,216 |
| backend 提交字节数 | 8,990,083 |
| worker CPU 编码回退 | 0 |
| 编码 / backend 提交错误 | 0 / 0 |

停止导出后，保留同一份 backend 和元数据，以 **`--cache '' --codec gzip --chunk-size 1MiB --read-only`** 重新启动并挂接。新的进程没有旧的内存读缓存，读取经过 backend 和 CPU gzip 解码。

```bash
fio --name=backend-verify --filename=/dev/nbd15 --size=16MiB \
  --rw=read --bs=1M --ioengine=psync --direct=1 \
  --verify=crc32c --verify_only=1 --verify_fatal=1 --verify_state_save=0 \
  --output-format=json
```

结果：实际读回 **16,777,216 字节**，CRC32C 全部一致；backend GET 16 次，解码 16 次，读取和解码错误均为 0。证明块入口实际调用了 FPGA 编码，压缩结果可以离开写缓存后从 backend 恢复，并可由 CPU 解码。这里使用的公开 `fpga-gzip v0.0.2` 为单核 API，本次测试没有测量或声称四核板卡的极限吞吐。

## 自动检查与记录

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=1 GOWORK=off go test -race ./export/blk ./cmd/... ./fs/core ./export/fuse ./fs/meta
```

均通过。race detector 的测试构建使用 cgo，产品构建保持无 cgo。单元测试还覆盖了暂停编码器时的本地 FLUSH/TRIM、跨连接 FLUSH 屏障、FUA 持久化错误、只读拒写、部分 chunk 清零保留邻接数据、卷几何校验及元数据进程锁。

精简机器记录见 [JSON](benchmark-block-20261102.json)。原始日志、fio JSON、脚本及恢复校验记录保留在测试机 `/data1/compactfs-blk-validation-20261102-kgbxkm_c/`。

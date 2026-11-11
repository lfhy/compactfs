# spdk：原生对象 sidecar

继承[根约定](../../AGENTS.md)与 [native 指南](../AGENTS.md)。

- `sidecar.c` 是独立 SPDK 进程，纯 Go 客户端通过 CSP1 Unix socket 接入；不在 Go 构建中引入 CGO。
- 每盘独占 writer，提交数据、COMMIT 和交替 anchor 后才发布索引/确认；恢复只接受 anchor 封存的完整前缀，不能跳过损坏的已提交记录。
- DMA 采用固定大小缓冲；对象流支持未知长度，不随对象大小分配整对象内存。Get 固定 extent 副本，替换/删除不改旧数据；索引锁不跨 socket 等待。
- GET 只在固定 extent 的 DATA 区域合并读头与 payload，窗口不跨 COMMIT/设备尾部，DMA 上限仍为 PAGE+CHUNK，小对象按 DATA 区域缩小，空对象不分配。合法帧可短且不均匀；只按实际 len 推进，保留头/序号/代际、每帧和全文 CRC，不按原文剩余量猜磁盘帧边界。AIO 回归用自有 regular image 验证非均匀布局与运行时损坏拒绝。
- 每个 socket worker 懒分配并复用一个上限 PAGE+CHUNK 的 GET DMA 工作区，扩容成功后才释放旧缓冲，失败不得使用不足容量。跨连接保持缓存，退出先释放工作区再递减 running_clients。128 worker 稳态上限 128.5 MiB/服务，扩容瞬时新旧并存；恢复/格式化仍单独拥有 DMA。
- 每盘额外拥有固定两个 PAGE+CHUNK 的写槽，归该盘 writer 独占。BEGIN 同步完成后 DATA 轮换异步提交，槽内 request/mutex/cond/DMA 必须等 completion 后才能销毁或复用，SPDK -ENOMEM 排队也算 pending。任何错误、坏 CRC、断流都须 drain 两槽再解除 writer；I/O 故障不能被上传校验错误覆盖。全部 DATA 完成后保持原有 flush→COMMIT→flush→anchor→flush→发布/确认。每次 BEGIN 清完整 BEGIN_BYTES，原有头/padding 清零保留；所有 worker 退出后才释放写槽和 bdev，不能从 reactor 阻塞等待 worker 的 pending I/O。
- 有效上传直接 recv 到已等完成的当前写槽 payload，单次 read_exact 同时受 wire 剩余量和 CHUNK-used 限制，CRC 只覆盖本次新收字节；wire 帧可跨 DATA 边界。拒绝或故障请求保留 64 KiB scratch 有界 drain，等槽失败时不能提前消耗当前 wire 字节；短 recv 必须 close_stream 并 drain 旧写。减少中间 memcpy 不代表 socket 系统调用次数固定。
- 首个 DATA 帧提交时，上传 rolling CRC 仅覆盖该帧，可直接作为帧 CRC；读取先独立验证实际帧 CRC，再将首帧实际 CRC 作为全文初值。后续帧仍分别计算帧与全文 CRC，最终 trailer/全文校验保留；不得复用尚未验证的落盘 CRC 字段。已知/未知长度、一个 DATA 对应多个 wire 帧、整 CHUNK 与跨帧边界均须回归。
- v1 为实验性 append-only 格式：删除 tombstone 不回收介质容量，满盘明确 ENOSPC。不可声称已有回收/长期容量管理。
- 格式化必须显式，除显式匹配旧身份的 `--replace-identity` 外拒绝覆盖已识别卷；在全部成员身份/几何验证完成前不修改盘。稳定身份包含卷 UUID；成员有序清单固化于每盘 superblock。
- NVMe VWC 开启时用 passthru FLUSH，不能依赖默认 bdev_nvme flush no-op；无易失缓存设备可省实际 flush。
- 仅直接 NVMe 且打开时无 volatile write cache 时，flush_device 可本地返回，省去原本无操作的 reactor 往返；前序 DATA/COMMIT/anchor I/O 仍必须完成。该能力在打开后固定，设备事件触发停机重开；其他 bdev 与有缓存 NVMe 继续原 flush 路径，不能据 RAID 等中间 bdev 的 cache 标志推断底层盘无缓存。
- 停机取消 socket、join 所有 worker 后再释放 bdev channel/descriptor；SPDK reactor 在 I/O waiters 全部退出前保持运行。

构建：`make -C native/spdk SPDK_ROOT_DIR=/absolute/spdk`。先验证 CRC/wire、独占 AIO 文件的重启/断流/覆盖/删除，再由设备拥有者执行真盘回归；不自动绑定或格式化设备。参数、盘格式与限制见 [README](README.md)。
